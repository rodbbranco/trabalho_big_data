# 07 — CP7: Analytics Gold (Trino) — validação de 19/12/2026

## Objetivo

Consolidar as perguntas analíticas e os resultados confirmados no Apache Trino para utilização no Apache Superset. Os dados agregados por município provenientes da E-REDES, do Open-Meteo e da PORDATA encontram-se em `iceberg.analytics.consumo_clima_populacao_mensal`. Os eventos do streaming são **sintéticos** e são mantidos numa tabela separada, `iceberg.analytics.consumo_streaming_janela_1m`.

**Artefacto:** `src/analytics/sql/consultas_gold_parte_II.sql`. Cada instrução SQL pode ser executada isoladamente no Trino ou no SQL Lab do Superset. O script foi preparado a partir de consultas já executadas pelo grupo; o ficheiro está versionado. Para confirmar o conjunto num ambiente independente, executar os comandos do [README](../../readme.md#parte-ii) e comparar com os valores de referência.

O âmbito geográfico abrange os 278 municípios de Portugal continental. Os totais excluem as regiões autónomas.

## Q1 — Evolução anual do consumo continental

| Ano | Municípios | Consumo TWh |
|---|---:|---:|
| 2021 | 278 | 44,038 |
| 2022 | 278 | 44,999 |
| 2023 | 278 | 45,194 |
| 2024 | 278 | 45,966 |
| 2025 | 278 | 47,493 |

O consumo aumentou cerca de 7,84% entre 2021 e 2025, usando os totais originais em kWh antes de arredondar. O gráfico 1 usa barras anuais.

## Q2 — Top 10 municípios em 2025: consumo anual por habitante

Todos os municípios analisados apresentaram 12 meses de registos.

| Município | População 2025 | Consumo GWh | kWh/habitante |
|---|---:|---:|---:|
| Sines | 16 936 | 810,317 | 47 845,86 |
| Vila Velha de Ródão | 3 386 | 123,580 | 36 497,38 |
| Aljustrel | 9 287 | 206,580 | 22 244,01 |
| Estarreja | 27 671 | 580,535 | 20 979,91 |
| Figueira da Foz | 65 598 | 1 207,245 | 18 403,69 |
| Portel | 5 715 | 84,078 | 14 711,86 |
| Nelas | 13 876 | 185,527 | 13 370,32 |
| Constância | 3 991 | 51,335 | 12 862,79 |
| Marinha Grande | 45 502 | 576,594 | 12 671,84 |
| Avis | 3 677 | 40,115 | 10 909,61 |

**Limitação:** a métrica representa consumo elétrico agregado dividido pela população residente, não consumo residencial ou doméstico por pessoa. O peso das atividades económicas pode afetar fortemente o ranking. O gráfico 2 usa barras horizontais.

## Q3 — Clima, sazonalidade e correlações

A consulta sazonal devolveu 12 meses, com 1 390 observações por mês (278 municípios × 5 anos). Janeiro apresentou o maior consumo continental médio mensal (4,168 TWh), abril o menor (3,527 TWh), e julho um aumento sazonal (3,883 TWh). As temperaturas são médias municipais não ponderadas.

Para 60 meses individuais (278 municípios em cada mês), foram observados os seguintes coeficientes de Pearson:

| Relação com consumo continental mensal | Coeficiente |
|---|---:|
| Temperatura média | -0,3650 |
| Graus-dia de aquecimento | +0,5211 |
| Graus-dia de arrefecimento | +0,0164 |

**Interpretação:** existe associação linear negativa moderada com a temperatura média, associação positiva moderada com os graus-dia de aquecimento e associação linear praticamente nula com os graus-dia de arrefecimento. Não é uma demonstração de causalidade. A evolução plurianual, a duração dos meses, a atividade económica e relações não lineares podem alterar a interpretação. Sugestões de visualização: série sazonal e gráfico de dispersão, se aplicável.

## Q4 — Streaming sintético

Na última validação confirmada no Trino: 6 linhas Gold, 3 municípios, 24 eventos sintéticos e soma de consumo de 6 184,086 kWh. A consulta de chaves duplicadas por `(janela_inicio_utc, concelho_cod)` não devolveu linhas. Os números são apenas demonstração do funcionamento do pipeline streaming e não devem ser somados aos consumos oficiais da E-REDES.

## Reprodutibilidade e evidências

- Tabelas: `iceberg.analytics.consumo_clima_populacao_mensal` e `iceberg.analytics.consumo_streaming_janela_1m`.
- Executar as consultas com `docker exec energia-analytics-trino-1 trino --execute "SQL"` ou no SQL Lab do Superset, após configurar a ligação.
- Os valores foram reportados das execuções do utilizador durante a sessão de 19/12/2026.
- Guardar evidências da consolidação SQL no diretório `documentacao/parte_II/evidencias/` após execução.
- O [dashboard publicado](11_dashboard_superset_6_graficos.md) contém seis gráficos. A consulta Q2 mantém 2025 como referência histórica. O gráfico 2 usa o ranking anual dinâmico de `superset_02_top10_ano.sql`.

## Assistência de IA

O assistente ajudou a estruturar e a interpretar as consultas SQL, consolidou os resultados fornecidos pelo grupo e propôs as visualizações. Os valores aqui apresentados provêm das consultas efetivamente executadas pelo utilizador, não de uma execução autónoma do assistente. O script consolidado deve ser testado no ambiente real antes do commit.
