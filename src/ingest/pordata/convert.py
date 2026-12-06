from pathlib import Path
import pandas as pd

# File paths
ROOT_DIR = Path(__file__).resolve().parent.parent.parent
DATA_DIR = ROOT_DIR / "data" / "pordata"

INPUT_PATH = DATA_DIR / "pordata_download.xlsx"
OUTPUT_PATH = DATA_DIR / "populacao_por_municipio_2021-2025.csv"

# Read Excel dataset
df = pd.read_excel(
    INPUT_PATH,
    sheet_name="Quadro",
    header=12,
    usecols="A:G",
    nrows=311
)

# Rename columns
df.columns = [
    "Âmbito Geográfico",
    "Zona",
    "2021",
    "2022",
    "2023",
    "2024",
    "2025"
]

# Keep relevant geographical levels
df = df[df["Âmbito Geográfico"].isin([
    "NUTS I",
    "NUTS II",
    "NUTS III",
    "Município"
])].copy()

# Preserve original CSV number formatting
years = ["2021", "2022", "2023", "2024", "2025"]

for year in years:
    df[year] = df[year].map(lambda value: f"{int(value):,}")

# Export to CSV
df.to_csv(
    OUTPUT_PATH,
    index=False,
    encoding="utf-8-sig"
)

print(f"Conversion completed: {OUTPUT_PATH}")
print(df.shape)