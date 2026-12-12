"""Faz uma cópia local, só para leitura pelo Spark, dos Parquet curated do Open-Meteo no SeaweedFS.

Mesmo padrão do download_e_redes_parquet.py: o Spark lê a pasta src/analytics/input,
montada no contentor em /opt/work/input. A cópia é temporária e não vai para o GitHub.

Uso (na raiz do projeto, com o .venv ativo e o SeaweedFS levantado):
    python src/analytics/download_open_meteo_parquet.py
"""
from pathlib import Path

import boto3

ROOT = Path(__file__).resolve().parent
DEST = ROOT / "input" / "open_meteo" / "daily"
BUCKET = "curated"
PREFIX = "open_meteo/daily/"


def main():
    client = boto3.client("s3", endpoint_url="http://localhost:8333", region_name="us-east-1",
                          aws_access_key_id="any", aws_secret_access_key="any")
    keys = []
    for page in client.get_paginator("list_objects_v2").paginate(Bucket=BUCKET, Prefix=PREFIX):
        keys += [o["Key"] for o in page.get("Contents", []) if o["Key"].endswith(".parquet")]
    if not keys:
        raise SystemExit(f"Não há Parquet em s3://{BUCKET}/{PREFIX}. Correr primeiro open_meteo_raw_to_curated.py --modo s3")
    for key in sorted(keys):
        # Mantém as pastas ano=AAAA: o Spark recupera daí a coluna "ano" (partição Hive)
        dest = DEST / key[len(PREFIX):]
        dest.parent.mkdir(parents=True, exist_ok=True)
        client.download_file(BUCKET, key, str(dest))
        print(f"Cópia de s3://{BUCKET}/{key} -> {dest.relative_to(ROOT.parents[1])} ({dest.stat().st_size} bytes)")
    print(f"{len(keys)} ficheiros copiados")


if __name__ == "__main__":
    main()
