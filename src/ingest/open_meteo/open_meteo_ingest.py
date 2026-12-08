"""Ingestão batch do Open-Meteo (Historical Weather API) para a zona raw.

Unidade de trabalho: 1 concelho x 1 ano  ->  278 x 5 = 1390 pedidos.

Boas práticas aplicadas:
- Idempotência: cada pedido grava num caminho fixo; se já existir, salta.
- Carregamento incremental: podemos parar a qualquer momento e retomar depois.
- Limites da API: pausa entre pedidos e paragem limpa quando o limite acaba.
- Retries com backoff exponencial para erros temporários (rede, 5xx).
- Raw imutável: o JSON é gravado exatamente como veio da API.
- Linhagem: ao lado de cada JSON, um ficheiro .meta.json com a origem do dado.
- Validação à chegada: nº de dias, variáveis presentes, nulos.

Uso (na raiz do projeto, com o .venv ativo):
    python src/ingest/open_meteo/open_meteo_ingest.py --destino local --concelhos 1106 --anos 2024
    python src/ingest/open_meteo/open_meteo_ingest.py --destino s3
"""
import argparse
import calendar
import csv
import hashlib
import json
import logging
import os
import random
import sys
import time
import uuid
from datetime import datetime, timezone
from pathlib import Path

import requests

# ---------------------------------------------------------------- configuração
API_URL = "https://archive-api.open-meteo.com/v1/archive"
MODELO = "era5_seamless"
FUSO = "Europe/Lisbon"
VARIAVEIS = [
    "temperature_2m_mean",
    "temperature_2m_max",
    "temperature_2m_min",
    "apparent_temperature_mean",
    "relative_humidity_2m_mean",
    "shortwave_radiation_sum",
    "cloud_cover_mean",
    "wind_speed_10m_max",
    "precipitation_sum",
]
ANOS = [2021, 2022, 2023, 2024, 2025]

RAIZ = Path(__file__).resolve().parents[3]  # src/ingest/open_meteo/ -> raiz trabalho_big_data
CENTROIDES = RAIZ / "src/data/open_meteo/centroides/concelhos_centroides.csv"
PASTA_LOCAL = RAIZ / "src/data/_lake"     # destino "local": imita os buckets (fica no .gitignore)
BUCKET_RAW = "raw"
PREFIXO = "open_meteo/daily"              # raw/open_meteo/daily/ano=2021/concelho=1106.json

# Limites (estimativa): 1 pedido = 1 ano = ~26 "chamadas" (365 dias / 14).
# 5000/hora -> ~190 pedidos/hora -> 1 pedido a cada ~19 s.  10000/dia -> ~380 pedidos/dia.
PAUSA_S = 20
MAX_PEDIDOS = 350          # por execução, com margem abaixo do limite diário
MAX_TENTATIVAS = 5
TIMEOUT_S = 60

log = logging.getLogger("open_meteo")


# ---------------------------------------------------------------- destinos
class DestinoLocal:
    """Grava numa pasta local com a mesma estrutura de um bucket S3."""

    def __init__(self, pasta: Path, bucket: str):
        self.base = pasta / bucket

    def existe(self, chave: str) -> bool:
        return (self.base / chave).exists()

    def gravar(self, chave: str, dados: bytes) -> None:
        caminho = self.base / chave
        caminho.parent.mkdir(parents=True, exist_ok=True)
        tmp = caminho.with_suffix(caminho.suffix + ".tmp")
        tmp.write_bytes(dados)
        tmp.replace(caminho)  # escrita atómica: nunca fica um ficheiro a meio


class DestinoS3:
    """Grava no SeaweedFS (ou qualquer S3) com o boto3."""

    def __init__(self, bucket: str):
        import boto3  # só é preciso no modo s3

        self.bucket = bucket
        self.s3 = boto3.client(
            "s3",
            endpoint_url=os.getenv("S3_ENDPOINT", "http://localhost:8333"),
            aws_access_key_id=os.getenv("AWS_ACCESS_KEY_ID", "any"),
            aws_secret_access_key=os.getenv("AWS_SECRET_ACCESS_KEY", "any"),
            region_name="us-east-1",
        )

    def existe(self, chave: str) -> bool:
        try:
            self.s3.head_object(Bucket=self.bucket, Key=chave)
            return True
        except self.s3.exceptions.ClientError as e:
            if e.response["Error"]["Code"] in ("404", "NoSuchKey", "NotFound"):
                return False
            raise

    def gravar(self, chave: str, dados: bytes) -> None:
        self.s3.put_object(Bucket=self.bucket, Key=chave, Body=dados, ContentType="application/json")


# ---------------------------------------------------------------- API
class LimiteAtingido(Exception):
    """A API disse que acabou a quota (horária ou diária): parar e retomar mais tarde."""


def pedir(sessao: requests.Session, params: dict) -> requests.Response:
    """Faz o pedido com retries e backoff exponencial."""
    for tentativa in range(1, MAX_TENTATIVAS + 1):
        try:
            r = sessao.get(API_URL, params=params, timeout=TIMEOUT_S)
        except (requests.ConnectionError, requests.Timeout) as e:
            motivo = f"erro de rede: {e.__class__.__name__}"
        else:
            if r.status_code == 200:
                return r
            if r.status_code == 429:
                razao = r.json().get("reason", "") if r.headers.get("content-type", "").startswith("application/json") else r.text
                if "inute" in razao:          # limite por minuto: esperar um minuto e tentar de novo
                    log.warning("Limite por minuto (%s). A esperar 60 s.", razao)
                    time.sleep(60)
                    continue
                raise LimiteAtingido(razao)  # limite horário/diário: parar
            if 400 <= r.status_code < 500:   # erro do nosso pedido: não adianta repetir
                r.raise_for_status()
            motivo = f"HTTP {r.status_code}"
        espera = 2 ** tentativa + random.uniform(0, 1)   # 2, 4, 8, 16, 32 s (+ jitter)
        log.warning("Tentativa %d/%d falhou (%s). Nova tentativa em %.1f s.", tentativa, MAX_TENTATIVAS, motivo, espera)
        time.sleep(espera)
    raise RuntimeError(f"Desisti depois de {MAX_TENTATIVAS} tentativas")


# ---------------------------------------------------------------- validação
def validar(dados: dict, ano: int) -> dict:
    """Valida a resposta e devolve estatísticas para os metadados. Lança erro se estiver mal."""
    dias_esperados = 366 if calendar.isleap(ano) else 365
    diario = dados.get("daily")
    if not diario or "time" not in diario:
        raise ValueError("Resposta sem bloco 'daily'")
    n_dias = len(diario["time"])
    if n_dias != dias_esperados:
        raise ValueError(f"Esperava {dias_esperados} dias, vieram {n_dias}")
    em_falta = [v for v in VARIAVEIS if v not in diario]
    if em_falta:
        raise ValueError(f"Variáveis em falta: {em_falta}")
    nulos = {v: diario[v].count(None) for v in VARIAVEIS}
    vazias = [v for v, n in nulos.items() if n == n_dias]
    if vazias:
        raise ValueError(f"Variáveis 100% nulas: {vazias}")
    if diario["time"][0] != f"{ano}-01-01" or diario["time"][-1] != f"{ano}-12-31":
        raise ValueError("Datas fora do intervalo pedido")
    return {"n_dias": n_dias, "nulos": nulos}


# ---------------------------------------------------------------- principal
def ler_concelhos(filtro: set | None) -> list[dict]:
    with open(CENTROIDES, encoding="utf-8") as f:
        linhas = list(csv.DictReader(f))
    if filtro:
        linhas = [c for c in linhas if c["concelho_cod"] in filtro]
    return linhas


def main() -> int:
    ap = argparse.ArgumentParser(description="Ingestão Open-Meteo -> zona raw")
    ap.add_argument("--destino", choices=["local", "s3"], default="local")
    ap.add_argument("--concelhos", nargs="*", help="códigos DTMN (por omissão: todos)")
    ap.add_argument("--anos", nargs="*", type=int, default=ANOS)
    ap.add_argument("--max-pedidos", type=int, default=MAX_PEDIDOS)
    ap.add_argument("--pausa", type=float, default=PAUSA_S)
    args = ap.parse_args()

    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    destino = DestinoS3(BUCKET_RAW) if args.destino == "s3" else DestinoLocal(PASTA_LOCAL, BUCKET_RAW)
    run_id = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ") + "-" + uuid.uuid4().hex[:6]
    concelhos = ler_concelhos(set(args.concelhos) if args.concelhos else None)
    tarefas = [(c, a) for a in args.anos for c in concelhos]
    log.info("Execução %s: %d tarefas (%d concelhos x %d anos), destino=%s",
             run_id, len(tarefas), len(concelhos), len(args.anos), args.destino)

    sessao = requests.Session()
    sessao.headers["User-Agent"] = "projeto-academico-big-data/1.0"
    feitos = saltados = falhados = 0

    for c, ano in tarefas:
        cod = c["concelho_cod"]
        chave = f"{PREFIXO}/ano={ano}/concelho={cod}.json"
        chave_meta = chave.replace(".json", ".meta.json")

        # Idempotência: o .meta.json é escrito no fim, por isso só existe se o pedido terminou bem.
        if destino.existe(chave_meta):
            saltados += 1
            continue
        if feitos >= args.max_pedidos:
            log.info("Atingido o máximo de %d pedidos nesta execução. Corre de novo para continuar.", args.max_pedidos)
            break

        params = {
            "latitude": c["lat"], "longitude": c["lon"],
            "start_date": f"{ano}-01-01", "end_date": f"{ano}-12-31",
            "daily": ",".join(VARIAVEIS), "models": MODELO, "timezone": FUSO,
        }
        try:
            r = pedir(sessao, params)
            dados = r.json()
            stats = validar(dados, ano)
        except LimiteAtingido as e:
            log.warning("A API indicou limite atingido (%s). Paro aqui; retoma mais tarde.", e)
            break
        except Exception as e:  # um concelho falhado não pára os outros
            falhados += 1
            log.error("%s %s (%d) falhou: %s", cod, c["concelho_nome"], ano, e)
            continue

        meta = {
            "run_id": run_id,
            "ingested_at_utc": datetime.now(timezone.utc).isoformat(timespec="seconds"),
            "fonte": "Open-Meteo Historical Weather API",
            "licenca": "CC BY 4.0 (Open-Meteo.com)",
            "url": r.url,
            "http_status": r.status_code,
            "modelo": MODELO,
            "fuso": FUSO,
            "variaveis": VARIAVEIS,
            "concelho_cod": cod,
            "concelho_nome": c["concelho_nome"],
            "ano": ano,
            "lat_pedida": float(c["lat"]), "lon_pedida": float(c["lon"]),
            "lat_celula": dados.get("latitude"), "lon_celula": dados.get("longitude"),
            "elevacao_m": dados.get("elevation"),
            "sha256": hashlib.sha256(r.content).hexdigest(),
            "bytes": len(r.content),
            **stats,
        }
        destino.gravar(chave, r.content)  # 1.º os dados, exatamente como vieram
        destino.gravar(chave_meta, json.dumps(meta, ensure_ascii=False, indent=2).encode("utf-8"))  # 2.º o "recibo"
        feitos += 1
        log.info("OK %s %-25s %d  (%d dias, %d bytes)  [%d feitos]", cod, c["concelho_nome"], ano, stats["n_dias"], len(r.content), feitos)
        time.sleep(args.pausa)

    total = len(tarefas)
    log.info("Fim: %d novos, %d já existiam, %d falhados. Progresso: %d/%d.",
             feitos, saltados, falhados, feitos + saltados, total)
    return 1 if falhados else 0


if __name__ == "__main__":
    sys.exit(main())
