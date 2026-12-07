from pathlib import Path
import boto3

# Dataset path
ROOT_DIR = Path(__file__).resolve().parent.parent.parent
FILE_PATH = ROOT_DIR / "data" / "pordata" / "populacao_por_municipio_2021-2025.csv"

# S3 configuration
s3 = boto3.client(
    "s3",
    endpoint_url="http://localhost:8333",
    aws_access_key_id="any",
    aws_secret_access_key="any",
    region_name="us-east-1"
)

# Upload dataset
try:
    s3.upload_file(
        str(FILE_PATH),
        "raw",
        "pordata/populacao_por_municipio_2021-2025.csv"
    )

    print("PORDATA ingestion completed successfully.")

except Exception as e:
    print(f"PORDATA ingestion failed: {e}")
    raise