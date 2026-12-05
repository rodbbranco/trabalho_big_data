"""Passo 1 da ingestão Open-Meteo: tabela de referência dos concelhos do continente.

Lê a CAOP 2025 (DGT) e gera um CSV com um ponto (lat/lon) por concelho,
que vai ser a "lista de locais" a pedir à API do Open-Meteo.

Estrutura do projeto (trabalho_big_data):
    src/data/open_meteo/caop/Continente_CAOP2025.gpkg        <- entrada (CAOP)
    src/data/open_meteo/centroides/centroides_concelhos.py   <- este script
    src/data/open_meteo/centroides/concelhos_centroides.csv  <- saída

Uso (a partir de qualquer pasta):
    python src/data/open_meteo/centroides/centroides_concelhos.py
    python src/data/open_meteo/centroides/centroides_concelhos.py [outro.gpkg] [outra_saida.csv]
"""
import sys
from pathlib import Path

import geopandas as gpd
import pandas as pd
import pyogrio

ESPERADOS = 278  # concelhos de Portugal continental (área da E-REDES)

# Caminhos relativos à pasta deste script, para funcionar seja qual for a pasta onde o corres
PASTA_SCRIPT = Path(__file__).resolve().parent                  # .../open_meteo/centroides
PASTA_OPEN_METEO = PASTA_SCRIPT.parent                          # .../open_meteo
GPKG_DEFAULT = PASTA_OPEN_METEO / "caop" / "Continente_CAOP2025.gpkg"
SAIDA_DEFAULT = PASTA_SCRIPT / "concelhos_centroides.csv"

gpkg = Path(sys.argv[1]) if len(sys.argv) > 1 else GPKG_DEFAULT
saida = Path(sys.argv[2]) if len(sys.argv) > 2 else SAIDA_DEFAULT
if not gpkg.exists():
    sys.exit(f"Não encontrei o ficheiro da CAOP em {gpkg}")
print("Entrada:", gpkg)
print("Saída:  ", saida)

# 1) Inspecionar antes de assumir: que camadas tem o GeoPackage?
camadas = [nome for nome, _tipo in pyogrio.list_layers(gpkg)]
print("Camadas:", camadas)
camada = next((c for c in camadas if "municip" in c.lower()), None)
if camada is None:
    sys.exit("Não encontrei uma camada de municípios. Escolhe uma das camadas acima e ajusta o script.")
print("A usar a camada:", camada)

gdf = gpd.read_file(gpkg, layer=camada)
print("Colunas:", list(gdf.columns), "| CRS:", gdf.crs, "| linhas:", len(gdf))

# 2) Encontrar as colunas do código (DTMN = distrito+município, 4 dígitos) e do nome
colunas = {c.lower(): c for c in gdf.columns}
col_cod, col_nome = colunas.get("dtmn"), colunas.get("municipio")
if not col_cod or not col_nome:
    sys.exit("Não encontrei as colunas 'dtmn'/'municipio'. Vê a lista de colunas acima e ajusta.")

# 3) Uma linha por concelho (por segurança, junta polígonos repetidos do mesmo código)
gdf = gdf[[col_cod, col_nome, "geometry"]].dissolve(by=col_cod, as_index=False, aggfunc="first")

# 4) Geometria num CRS métrico (PT-TM06/ETRS89 = EPSG:3763): centroides e áreas corretos
gdf = gdf.to_crs(3763)
centroide = gdf.geometry.centroid
dentro = gdf.geometry.contains(centroide)
# O centroide pode cair fora de um polígono côncavo: nesse caso usa um ponto garantidamente dentro
ponto = centroide.where(dentro, gdf.geometry.representative_point())

# 5) Converter para WGS84 (EPSG:4326), que é o que a API espera (latitude/longitude)
ponto_wgs = gpd.GeoSeries(ponto, crs=3763).to_crs(4326)

ref = pd.DataFrame({
    "concelho_cod": gdf[col_cod].astype(str).str.zfill(4),
    "concelho_nome": gdf[col_nome],
    "lat": ponto_wgs.y.round(4),   # 4 casas decimais ~ 11 m, chega e torna o ficheiro determinístico
    "lon": ponto_wgs.x.round(4),
    "metodo_ponto": dentro.map({True: "centroide", False: "ponto_representativo"}),
    "area_km2": (gdf.geometry.area / 1e6).round(1),
    "fonte": "DGT CAOP2025 Continente",
}).sort_values("concelho_cod")

# 6) Validações simples (falhar cedo é melhor do que ingerir lixo)
assert ref["concelho_cod"].is_unique, "Há códigos de concelho repetidos"
assert ref["lat"].between(36.9, 42.2).all() and ref["lon"].between(-9.6, -6.1).all(), "Coordenadas fora do continente"
if len(ref) != ESPERADOS:
    print(f"ATENÇÃO: {len(ref)} concelhos, esperava {ESPERADOS}. Confirma antes de seguir.")

saida.parent.mkdir(parents=True, exist_ok=True)
ref.to_csv(saida, index=False)
print(f"Escrevi {len(ref)} concelhos em {saida}")
print(ref.head())
print(ref["metodo_ponto"].value_counts())
