from pathlib import Path
from io import BytesIO
import boto3
import pandas as pd

# S3 connection
s3 = boto3.client(
    "s3",
    endpoint_url="http://localhost:8333",
    aws_access_key_id="any",
    aws_secret_access_key="any",
    region_name="us-east-1"
)

# Get raw dataset
response = s3.get_object(
    Bucket="raw",
    Key="pordata/populacao_por_municipio_2021-2025.csv"
)

# Load dataset into a DataFrame
df = pd.read_csv(response["Body"])

# Filter counties
df = df[df["Âmbito Geográfico"] == "Município"].copy()

# Clear unnecessary cols
df = df.drop(columns=["Âmbito Geográfico"])
df = df.rename(columns={"Zona": "municipality"})

# Convert population values (str > int)
years = ["2021", "2022", "2023", "2024", "2025"]

for year in years:
    df[year] = df[year].str.replace(",", "").astype(int)

# melting (wide to long) 
df = df.melt(
    id_vars=["municipality"],
    value_vars=years,
    var_name="year",
    value_name="population"
)

# convert yeart to int 
df["year"] = df["year"].astype(int)

# centroids
ROOT_DIR = Path(__file__).resolve().parent.parent.parent
CENTROIDES_PATH = ROOT_DIR / "data" / "open_meteo" / "centroides" / "concelhos_centroides.csv"

print(Path(CENTROIDES_PATH).exists())

centroids = pd.read_csv(CENTROIDES_PATH, dtype={"concelho_cod": str})
print(centroids.head())

# Select reference columns
centroids = centroids[
    ["concelho_cod", "concelho_nome"]
]

# Rename columns
centroids = centroids.rename(columns = {"concelho_cod": "municipality_id", "concelho_nome": "municipality"})

# Merge datasets
df = df.merge(centroids, on="municipality", how="left")

# Back to portuguese names
df = df.rename(columns = {
    "municipality_id": "concelho_cod",
    "municipality": "concelho_nome",
    "year": "ano",
    "population": "populacao"
})

# Reorg columns
df = df[["concelho_cod", "concelho_nome", "ano", "populacao"]]

print(df.head())
print(df.shape)
print(df.dtypes)

print("Unmatched municipalities:",
      df["concelho_cod"].isna().sum())

# Data quality checks
print("################ CHECKS ############ ")
print("Total records:", len(df))
print("Unique municipalities:", df["concelho_nome"].nunique())
print("Unique years:", df["ano"].nunique())
print("Null values:", df.isna().sum().sum())
print("Duplicate records:", df.duplicated(subset=["concelho_cod", "ano"]).sum())
print("Invalid population:", (df["populacao"] <= 0).sum())

# Validate data quality
if len(df) != 1390:
    raise ValueError("Unexpected number of records.")

if df["concelho_nome"].nunique() != 278:
    raise ValueError("Unexpected number of municipalities.")

if set(df["ano"]) != set(range(2021, 2026)):
    raise ValueError("Unexpected years.")

if df.isna().any().any():
    raise ValueError("Dataset contains null values.")

if df.duplicated(subset=["concelho_cod", "ano"]).any():
    raise ValueError("Dataset contains duplicate records.")

if (df["populacao"] <= 0).any():
    raise ValueError("Dataset contains invalid population values.")

print("All data quality checks passed.")

# Logic key
# >> concelho_cod + ano

# Convert DataFrame to Parquet

buffer = BytesIO()

df.to_parquet(
    buffer,
    engine="pyarrow",
    compression="snappy",
    index=False
)

buffer.seek(0)

# Upload Parquet to curated bucket
s3.upload_fileobj(
    buffer,
    "curated",
    "pordata/populacao_por_municipio_2021-2025.parquet"
)

print("PORDATA transformation completed successfully.")