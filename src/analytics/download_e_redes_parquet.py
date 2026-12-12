"""Faz uma copia local, apenas para leitura pelo Spark, do Parquet no SeaweedFS.
A copia e temporaria e nao deve ser enviada ao GitHub.
"""
from pathlib import Path
import boto3

ROOT = Path(__file__).resolve().parent
DEST = ROOT / "input" / "consumo_mensal_2021-2025.parquet"
BUCKET = "curated"
KEY = "e-redes/consumo_mensal_2021-2025.parquet"


def main():
    DEST.parent.mkdir(parents=True, exist_ok=True)
    client = boto3.client("s3", endpoint_url="http://localhost:8333",
                          region_name="us-east-1",
                          aws_access_key_id="any", aws_secret_access_key="any")
    client.download_file(BUCKET, KEY, str(DEST))
    print(f"Copia de s3://{BUCKET}/{KEY} -> {DEST} ({DEST.stat().st_size} bytes)")


if __name__ == "__main__":
    main()
