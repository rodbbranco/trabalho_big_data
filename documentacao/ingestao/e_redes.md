# Ingestão e preparação dos consumos da E-REDES

Usamos dois scripts para poder repetir a preparação a partir da mesma extração.
Na raiz do repositório, com o Docker Desktop em execução e o ambiente Python do projeto ativo, executamos:

```powershell
python -m pip install boto3 pyarrow
docker compose -f src/docker-compose.yml up -d
python src/ingest/e_redes/raw.py
python src/ingest/e_redes/curated.py
```

O primeiro script pede à API o período de janeiro de 2021 a dezembro de 2025, verifica a presença dos 60 meses e guarda o CSV em `s3://raw/e-redes/consumos-2021-2025.csv`. O segundo lê esse objeto, valida a data e conserva os códigos territoriais como texto. Verificamos o código municipal contra a tabela de centroides da CAOP incluída no repositório.

| Objeto em `s3://curated/e-redes/` | Conteúdo | Chave |
|---|---|---|
| `concelhos.parquet` | Distritos e municípios com nomes e códigos | concelho_cod |
| `consumo_mensal_2021-2025.parquet` | Identificação territorial, ano, mês e consumo_kwh somado sobre freguesias e níveis de tensão | concelho_cod, ano, mes |

Usamos decimais exatos em kWh com três casas. Contabilizamos os agregados distritais OUTROS separadamente e verificamos a soma das duas parcelas antes de escrever. Voltamos a ler cada Parquet no SeaweedFS e comparamos o conteúdo com a tabela calculada. Uma repetição escreve nos mesmos caminhos.

Na execução de 6 de dezembro de 2026 obtivemos 278 municípios e 16 680 observações mensais. O consumo municipal totalizou 227 689 752 420,753 kWh, valor que coincide com o controlo do Excel. Os 1 477 registos OUTROS somaram 2 804 599 357,247 kWh. O total do CSV foi 230 494 351 778,000 kWh.
