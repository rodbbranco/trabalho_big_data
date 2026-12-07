"""Passo 4: Open-Meteo raw (JSON) -> curated (Parquet).

Lê os JSON da zona raw (1 ficheiro = 1 concelho x 1 ano), transforma-os numa tabela
"longa" (1 linha = 1 concelho x 1 dia), valida o schema e a qualidade e grava Parquet
particionado por ano na zona curated.

Boas práticas aplicadas:
- Schema explícito (pyarrow): tipos definidos por nós, não adivinhados.
- Validação antes de gravar: chave única, completude, intervalos físicos plausíveis.
- Idempotência: cada execução reescreve a partição do ano inteira (mesmo input -> mesmo output).
- Linhagem: cada linha guarda o run_id da ingestão e o hash do JSON de origem.
- Relatório de qualidade gravado ao lado dos dados.

Uso (na raiz do projeto, com o .venv ativo):
    python src/transform/open_meteo_raw_to_curated.py --modo local
    python src/transform/open_meteo_raw_to_curated.py --modo s3
"""
import argparse
import calendar
import io
import json
import logging
import os
import sys
from datetime import datetime, timezone
from pathlib import Path

import pandas as pd
import pyarrow as pa
import pyarrow.parquet as pq

RAIZ = Path(__file__).resolve().parents[2]
PASTA_LOCAL = RAIZ / "src/data/_lake"           # imita os buckets no modo local
PREFIXO_RAW = "open_meteo/daily"                # raw/open_meteo/daily/ano=2021/concelho=0101.json
PREFIXO_CURATED = "open_meteo/daily"            # curated/open_meteo/daily/ano=2021/open_meteo_daily_2021.parquet
N_CONCELHOS = 278

VARIAVEIS = [
    "temperature_2m_mean", "temperature_2m_max", "temperature_2m_min",
    "apparent_temperature_mean", "relative_humidity_2m_mean", "shortwave_radiation_sum",
    "cloud_cover_mean", "wind_speed_10m_max", "precipitation_sum",
]

# Schema da zona curated: definido por nós, é o "contrato" da tabela.
SCHEMA = pa.schema([
    pa.field("concelho_cod", pa.string(), nullable=False),
    pa.field("concelho_nome", pa.string(), nullable=False),
    pa.field("data", pa.date32(), nullable=False),
    # "ano" não entra no ficheiro: já está no caminho (ano=2024/). Se estivesse nos dois sítios,
    # o Spark dava erro de coluna duplicada ao ler a pasta com descoberta de partições.
    pa.field("mes", pa.int8(), nullable=False),
    *[pa.field(v, pa.float64()) for v in VARIAVEIS],
    pa.field("lat_celula", pa.float64()),
    pa.field("lon_celula", pa.float64()),
    pa.field("elevacao_m", pa.float64()),
    pa.field("modelo", pa.string()),
    pa.field("run_id", pa.string()),
    pa.field("raw_sha256", pa.string()),
])

# Intervalos fisicamente plausíveis para Portugal Continental (deteção de valores absurdos).
INTERVALOS = {
    "temperature_2m_mean": (-20, 45), "temperature_2m_max": (-15, 50), "temperature_2m_min": (-25, 40),
    "apparent_temperature_mean": (-30, 50), "relative_humidity_2m_mean": (0, 100),
    "shortwave_radiation_sum": (0, 40), "cloud_cover_mean": (0, 100),
    "wind_speed_10m_max": (0, 200), "precipitation_sum": (0, 500),
}

log = logging.getLogger("raw_to_curated")


# ---------------------------------------------------------------- armazenamento
class ArmazemLocal:
    def __init__(self, base: Path):
        self.base = base

    def listar(self, bucket: str, prefixo: str) -> list[str]:
        raiz = self.base / bucket
        return sorted(str(p.relative_to(raiz)) for p in (raiz / prefixo).rglob("*") if p.is_file())

    def ler(self, bucket: str, chave: str) -> bytes:
        return (self.base / bucket / chave).read_bytes()

    def gravar(self, bucket: str, chave: str, dados: bytes) -> None:
        caminho = self.base / bucket / chave
        caminho.parent.mkdir(parents=True, exist_ok=True)
        tmp = caminho.with_name(caminho.name + ".tmp")
        tmp.write_bytes(dados)
        tmp.replace(caminho)


class ArmazemS3:
    def __init__(self):
        import boto3

        self.s3 = boto3.client(
            "s3",
            endpoint_url=os.getenv("S3_ENDPOINT", "http://localhost:8333"),
            aws_access_key_id=os.getenv("AWS_ACCESS_KEY_ID", "any"),
            aws_secret_access_key=os.getenv("AWS_SECRET_ACCESS_KEY", "any"),
            region_name="us-east-1",
        )

    def listar(self, bucket: str, prefixo: str) -> list[str]:
        chaves = []
        for pagina in self.s3.get_paginator("list_objects_v2").paginate(Bucket=bucket, Prefix=prefixo):
            chaves += [o["Key"] for o in pagina.get("Contents", [])]
        return sorted(chaves)

    def ler(self, bucket: str, chave: str) -> bytes:
        return self.s3.get_object(Bucket=bucket, Key=chave)["Body"].read()

    def gravar(self, bucket: str, chave: str, dados: bytes) -> None:
        self.s3.put_object(Bucket=bucket, Key=chave, Body=dados)


# ---------------------------------------------------------------- transformação
def json_para_linhas(dados: dict, meta: dict) -> pd.DataFrame:
    """Passa do formato da API (uma lista por variável) para formato longo (uma linha por dia)."""
    diario = dados["daily"]
    df = pd.DataFrame({"data": pd.to_datetime(diario["time"]).date, **{v: diario[v] for v in VARIAVEIS}})
    df.insert(0, "concelho_cod", meta["concelho_cod"])
    df.insert(1, "concelho_nome", meta["concelho_nome"])
    df["ano"] = pd.to_datetime(df["data"]).dt.year
    df["mes"] = pd.to_datetime(df["data"]).dt.month
    df["lat_celula"] = dados.get("latitude")
    df["lon_celula"] = dados.get("longitude")
    df["elevacao_m"] = dados.get("elevation")
    df["modelo"] = meta.get("modelo")
    df["run_id"] = meta.get("run_id")
    df["raw_sha256"] = meta.get("sha256")
    return df


def validar(df: pd.DataFrame, ano: int) -> dict:
    """Valida a partição do ano. Devolve o relatório; problemas graves lançam erro."""
    dias = 366 if calendar.isleap(ano) else 365
    rel = {"ano": ano, "linhas": len(df), "concelhos": int(df["concelho_cod"].nunique()),
           "dias_esperados_por_concelho": dias}

    # 1) Chave lógica única: concelho_cod + data
    duplicados = int(df.duplicated(["concelho_cod", "data"]).sum())
    rel["duplicados_chave"] = duplicados
    if duplicados:
        raise ValueError(f"{ano}: {duplicados} linhas com chave (concelho_cod, data) repetida")

    # 2) Completude: cada concelho tem todos os dias do ano
    por_concelho = df.groupby("concelho_cod").size()
    incompletos = por_concelho[por_concelho != dias]
    if len(incompletos):
        raise ValueError(f"{ano}: concelhos com nº de dias errado: {incompletos.to_dict()}")
    rel["concelhos_em_falta"] = N_CONCELHOS - rel["concelhos"]   # aviso, não erro (ingestão pode estar a meio)

    # 3) Nulos por variável
    rel["nulos"] = {v: int(df[v].isna().sum()) for v in VARIAVEIS}

    # 4) Intervalos plausíveis (conta, não apaga: na curated não se escondem problemas)
    rel["fora_do_intervalo"] = {v: int((~df[v].between(lo, hi) & df[v].notna()).sum()) for v, (lo, hi) in INTERVALOS.items()}

    # 5) Coerência: min <= média <= max
    rel["incoerencias_min_med_max"] = int(((df["temperature_2m_min"] > df["temperature_2m_mean"] + 0.05) |
                                           (df["temperature_2m_mean"] > df["temperature_2m_max"] + 0.05)).sum())
    return rel


# ---------------------------------------------------------------- principal
def main() -> int:
    ap = argparse.ArgumentParser(description="Open-Meteo raw (JSON) -> curated (Parquet)")
    ap.add_argument("--modo", choices=["local", "s3"], default="local")
    ap.add_argument("--anos", nargs="*", type=int, default=[2021, 2022, 2023, 2024, 2025])
    args = ap.parse_args()
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")

    armazem = ArmazemS3() if args.modo == "s3" else ArmazemLocal(PASTA_LOCAL)
    agora = datetime.now(timezone.utc).isoformat(timespec="seconds")
    relatorios, erros = [], 0

    for ano in args.anos:
        chaves = [c for c in armazem.listar("raw", f"{PREFIXO_RAW}/ano={ano}/")
                  if c.endswith(".json") and not c.endswith(".meta.json")]
        # Só entram ficheiros com recibo (.meta.json): pedidos que terminaram bem.
        todas = set(armazem.listar("raw", f"{PREFIXO_RAW}/ano={ano}/"))
        chaves = [c for c in chaves if c.replace(".json", ".meta.json") in todas]
        if not chaves:
            log.warning("%d: sem ficheiros na raw, salto", ano)
            continue

        partes = []
        for chave in chaves:
            dados = json.loads(armazem.ler("raw", chave))
            meta = json.loads(armazem.ler("raw", chave.replace(".json", ".meta.json")))
            partes.append(json_para_linhas(dados, meta))
        df = pd.concat(partes, ignore_index=True).sort_values(["concelho_cod", "data"])

        try:
            rel = validar(df, ano)
        except ValueError as e:
            log.error("Validação falhou, não gravo %d: %s", ano, e)
            erros += 1
            continue

        # Schema explícito: se algum tipo não bater certo, o pyarrow dá erro aqui (e não mais tarde no Trino)
        tabela = pa.Table.from_pandas(df.drop(columns="ano"), schema=SCHEMA, preserve_index=False)
        buf = io.BytesIO()
        pq.write_table(tabela, buf, compression="zstd")
        chave_out = f"{PREFIXO_CURATED}/ano={ano}/open_meteo_daily_{ano}.parquet"
        armazem.gravar("curated", chave_out, buf.getvalue())

        rel.update({"ficheiros_raw": len(chaves), "parquet": f"curated/{chave_out}",
                    "bytes_parquet": buf.getbuffer().nbytes, "gerado_em_utc": agora})
        relatorios.append(rel)
        log.info("%d: %d concelhos, %d linhas -> %s (%.1f KB)%s", ano, rel["concelhos"], rel["linhas"], chave_out,
                 rel["bytes_parquet"] / 1024,
                 f"  [AVISO: faltam {rel['concelhos_em_falta']} concelhos]" if rel["concelhos_em_falta"] else "")
        fora = {k: v for k, v in rel["fora_do_intervalo"].items() if v}
        if fora or rel["incoerencias_min_med_max"] or any(rel["nulos"].values()):
            log.warning("%d: qualidade -> nulos=%s fora_intervalo=%s incoerências=%d", ano,
                        {k: v for k, v in rel["nulos"].items() if v}, fora, rel["incoerencias_min_med_max"])

    armazem.gravar("curated", "open_meteo/_qualidade/daily_relatorio.json",
                   json.dumps(relatorios, ensure_ascii=False, indent=2).encode("utf-8"))
    log.info("Fim: %d anos gravados, %d com erro. Relatório em curated/open_meteo/_qualidade/daily_relatorio.json",
             len(relatorios), erros)
    return 1 if erros else 0


if __name__ == "__main__":
    sys.exit(main())
