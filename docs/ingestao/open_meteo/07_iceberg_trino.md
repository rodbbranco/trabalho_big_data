# 07 — Open-Meteo no Apache Iceberg e consulta no Trino

## Objetivo

Levar o Parquet curated do Open-Meteo para tabelas Apache Iceberg no mesmo catálogo REST da E-REDES
(`energia` no Spark, `iceberg` no Trino), para que o clima possa ser consultado em SQL e juntado ao
consumo elétrico. Reutilizamos a stack de `src/docker-compose-analytics.yml` e seguimos o padrão do job
`e_redes_to_iceberg.py`.

## Tabelas criadas

| Tabela (Trino) | Grão | Linhas | Partição |
|---|---|---|---|
| `iceberg.open_meteo.clima_diario` | concelho × dia | 507 628 | `ano` |
| `iceberg.open_meteo.clima_mensal` | concelho × mês | 16 680 | `ano` |

As duas tabelas usam Iceberg v2, ficheiros Parquet com compressão ZSTD e ficam em
`s3://analytics/warehouse/open_meteo/`.

- **`clima_diario`** é uma cópia fiel da zona curated: as 9 variáveis diárias, a célula da grelha
  ERA5 e a linhagem (`run_id`, `raw_sha256`).
- **`clima_mensal`** agrega o diário para a **mesma chave da E-REDES** (`concelho_cod`, `ano`, `mes`).
  Assim, a junção consumo × clima é direta, linha a linha. Colunas: `n_dias`, temperaturas médias,
  máxima e mínima absolutas, temperatura aparente, humidade, radiação total, nebulosidade, vento máximo,
  precipitação total, `dias_max_30c`, `dias_geada` e os **graus-dia**.

### Graus-dia (porque é que os incluímos)

Os graus-dia medem a necessidade de aquecimento ou arrefecimento e são o indicador clássico para
relacionar temperatura e consumo de energia. Usamos a definição do Eurostat, com Tm = temperatura média diária:

- aquecimento (HDD): `18 − Tm` se `Tm ≤ 15 °C`, senão 0;
- arrefecimento (CDD): `Tm − 21` se `Tm ≥ 24 °C`, senão 0.

O valor mensal é a soma dos valores diários.

## Ficheiros

- `src/analytics/download_open_meteo_parquet.py` copia os 5 Parquet anuais de
  `s3://curated/open_meteo/daily/` para `src/analytics/input/open_meteo/daily/ano=AAAA/`, pasta
  que o contentor do Spark vê em `/opt/work/input`. É o mesmo padrão do `download_e_redes_parquet.py`.
  Esta cópia é temporária e está no `.gitignore`.
- `src/analytics/jobs/open_meteo_to_iceberg.py` valida a origem (507 628 linhas, 278 municípios, 0
  duplicados), cria as duas tabelas, volta a contá-las já no Iceberg e termina com
  `VALIDACAO ICEBERG OPEN-METEO: SUCESSO`. Se as tabelas já existirem, não as sobrescreve e apenas
  valida. Para as recriar de propósito, acrescenta-se `--recriar`.
- `src/analytics/sql/validate_open_meteo.sql` reúne 11 consultas só de leitura no Trino.

## Como reproduzir (macOS; no Windows, trocar `/` por `\` e `export` por `set`)

Pré-requisitos: SeaweedFS com a zona curated do Open-Meteo, ou seja, depois de correr
`python src/transform/open_meteo_raw_to_curated.py --modo s3`, e a stack analítica levantada com `SEAWEEDFS_NETWORK` definida.

```bash
mkdir -p logs/validacao
python src/analytics/download_open_meteo_parquet.py
docker compose -p energia-analytics -f src/docker-compose-analytics.yml exec -T spark-iceberg \
    spark-submit /opt/work/jobs/open_meteo_to_iceberg.py
docker compose -p energia-analytics -f src/docker-compose-analytics.yml exec -T trino \
    trino --file /dev/stdin --output-format ALIGNED < src/analytics/sql/validate_open_meteo.sql \
    | tee logs/validacao/open_meteo.txt
```

## Resultados (teste de 12 dez 2026)

Comparar a saída local com a [validação de referência](../../evidencias/evidencia_open_meteo_trino.txt).

- [02] 507 628 linhas, 278 municípios, de 2021-01-01 a 2025-12-31, 1826 dias distintos.
- [03] 0 duplicados, 0 nulos, 0 incoerências entre mínima, média e máxima.
- [04] 278 municípios em cada ano: 365 dias, ou 366 em 2024.
- [05] Tabela mensal com 16 680 linhas, 0 duplicados e 0 meses incompletos; a soma de `n_dias` dá 507 628.
- [06] A precipitação total do diário é igual à do mensal: 1 263 834 mm nos dois casos.
- [08] **Integração com a E-REDES: as 16 680 linhas de consumo têm todas clima correspondente (0 sem par).**
- [09] Correlação entre o consumo nacional mensal e os graus-dia de aquecimento nos 60 meses: **0,52**.
  Com os graus-dia de arrefecimento, a correlação é praticamente nula (0,02).
- [10] O perfil sazonal mostra o consumo mais alto em janeiro (cerca de 4168 GWh) e dezembro, os meses com mais
  graus-dia de aquecimento.

## Limitações e cuidados de interpretação

- Correlação não é causalidade. O consumo também depende da economia, do número de dias úteis, do turismo
  e do autoconsumo solar.
- O consumo da E-REDES é **faturado**, e a faturação pode não coincidir com o mês em que a energia foi
  consumida. Isto atenua a relação mensal com o clima.
- A temperatura de um concelho é a da célula ERA5 (~0,1°) do seu ponto representativo, e não uma média da
  área do concelho.
- A média nacional dá o mesmo peso a todos os concelhos. Uma ponderação pela população (PORDATA) fica para a
  tabela integrada das 3 fontes.
