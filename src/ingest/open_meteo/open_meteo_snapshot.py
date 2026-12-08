"""Partilhar os dados raw do Open-Meteo sem voltar a chamar a API.

exportar: copia tudo o que está em s3://raw/open_meteo/ para um ficheiro .tar.gz,
          com um MANIFEST.json (lista de ficheiros, tamanhos e SHA-256).
importar: lê esse .tar.gz, confirma a integridade de cada ficheiro e carrega-o
          em s3://raw/open_meteo/ do SeaweedFS de quem importa (salta o que já existir).

Uso (na raiz do projeto, com o .venv ativo e o SeaweedFS levantado):
    python src/ingest/open_meteo/open_meteo_snapshot.py exportar
    python src/ingest/open_meteo/open_meteo_snapshot.py importar open_meteo_raw_v1.tar.gz
"""
import argparse
import hashlib
import io
import json
import os
import sys
import tarfile
from datetime import datetime, timezone

import boto3

BUCKET = "raw"
PREFIXO = "open_meteo/"
LICENCA = "Weather data by Open-Meteo.com, CC BY 4.0 (https://open-meteo.com/en/terms)"


def cliente_s3():
    return boto3.client(
        "s3",
        endpoint_url=os.getenv("S3_ENDPOINT", "http://localhost:8333"),
        aws_access_key_id=os.getenv("AWS_ACCESS_KEY_ID", "any"),
        aws_secret_access_key=os.getenv("AWS_SECRET_ACCESS_KEY", "any"),
        region_name="us-east-1",
    )


def sha256(dados: bytes) -> str:
    return hashlib.sha256(dados).hexdigest()


def adicionar(tar: tarfile.TarFile, nome: str, dados: bytes) -> None:
    info = tarfile.TarInfo(nome)
    info.size = len(dados)
    info.mtime = 0  # data fixa nos ficheiros internos (não depende de quando foram descarregados)
    tar.addfile(info, io.BytesIO(dados))


def exportar(saida: str) -> int:
    s3 = cliente_s3()
    chaves = []
    for pagina in s3.get_paginator("list_objects_v2").paginate(Bucket=BUCKET, Prefix=PREFIXO):
        chaves += [o["Key"] for o in pagina.get("Contents", [])]
    chaves.sort()  # ordem fixa dentro do arquivo
    dados_json = [c for c in chaves if c.endswith(".json") and not c.endswith(".meta.json")]
    recibos = {c for c in chaves if c.endswith(".meta.json")}
    sem_recibo = [c for c in dados_json if c.replace(".json", ".meta.json") not in recibos]
    if sem_recibo:
        print(f"ATENÇÃO: {len(sem_recibo)} ficheiros sem .meta.json (pedidos incompletos), não exportados.")

    manifesto = {"criado_em_utc": datetime.now(timezone.utc).isoformat(timespec="seconds"),
                 "origem": f"s3://{BUCKET}/{PREFIXO}", "licenca": LICENCA, "ficheiros": []}
    with tarfile.open(saida, "w:gz") as tar:
        for chave in chaves:
            if chave in sem_recibo or chave.endswith(".tmp"):
                continue
            dados = s3.get_object(Bucket=BUCKET, Key=chave)["Body"].read()
            adicionar(tar, chave, dados)
            manifesto["ficheiros"].append({"chave": chave, "bytes": len(dados), "sha256": sha256(dados)})
        manifesto["n_pedidos"] = sum(1 for f in manifesto["ficheiros"] if f["chave"].endswith(".meta.json"))
        adicionar(tar, "MANIFEST.json", json.dumps(manifesto, ensure_ascii=False, indent=2).encode("utf-8"))

    with open(saida, "rb") as f:
        digest = sha256(f.read())
    print(f"Exportados {manifesto['n_pedidos']} pedidos ({len(manifesto['ficheiros'])} ficheiros) para {saida}")
    print(f"Tamanho: {os.path.getsize(saida) / 1e6:.1f} MB")
    print(f"SHA-256 do arquivo: {digest}  <- publica este valor junto com o ficheiro")
    return 0


def importar(entrada: str) -> int:
    s3 = cliente_s3()
    with tarfile.open(entrada, "r:gz") as tar:
        manifesto = json.loads(tar.extractfile("MANIFEST.json").read())
        print(f"Snapshot de {manifesto['criado_em_utc']}: {manifesto['n_pedidos']} pedidos. {manifesto['licenca']}")
        existentes = set()
        for pagina in s3.get_paginator("list_objects_v2").paginate(Bucket=BUCKET, Prefix=PREFIXO):
            existentes |= {o["Key"] for o in pagina.get("Contents", [])}

        # Primeiro os dados e só depois os recibos (.meta.json), como na ingestão original
        ficheiros = sorted(manifesto["ficheiros"], key=lambda f: f["chave"].endswith(".meta.json"))
        novos = saltados = 0
        for f in ficheiros:
            chave = f["chave"]
            if not chave.startswith(PREFIXO) or ".." in chave:  # nunca escrever fora do prefixo esperado
                raise ValueError(f"Chave inesperada no arquivo: {chave}")
            if chave in existentes:
                saltados += 1
                continue
            dados = tar.extractfile(chave).read()
            if len(dados) != f["bytes"] or sha256(dados) != f["sha256"]:
                raise ValueError(f"Integridade falhou em {chave}: o arquivo está corrompido")
            s3.put_object(Bucket=BUCKET, Key=chave, Body=dados)
            novos += 1
    print(f"Importação concluída: {novos} ficheiros novos, {saltados} já existiam em s3://{BUCKET}/{PREFIXO}")
    return 0


def main() -> int:
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    sub = ap.add_subparsers(dest="acao", required=True)
    e = sub.add_parser("exportar", help="S3 raw -> .tar.gz")
    e.add_argument("--saida", default="open_meteo_raw_v1.tar.gz")
    i = sub.add_parser("importar", help=".tar.gz -> S3 raw")
    i.add_argument("arquivo")
    args = ap.parse_args()
    return exportar(args.saida) if args.acao == "exportar" else importar(args.arquivo)


if __name__ == "__main__":
    sys.exit(main())
