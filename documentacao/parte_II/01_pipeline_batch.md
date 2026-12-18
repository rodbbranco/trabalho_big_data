# Parte II — Atividade 1: pipeline batch PySpark e tabela Gold

## Objetivo

Integrar os dados de energia elétrica E-REDES, clima Open-Meteo e população PORDATA a partir das tabelas Apache Iceberg da Parte I. O resultado deve ter uma linha por `(concelho_cod, ano, mes)` e ser persistido numa nova tabela analítica Gold. Nenhuma tabela de origem é modificada.

## Referências

- Enunciado oficial da Parte II, v2, secção 4.1 (CP4): leitura Iceberg/Parquet, limpeza, join, pelo menos duas métricas, escrita Gold, `explain()` e justificação de uma operação do plano.
- Reutilização da infraestrutura da Parte I, validada em 18/12/2026: `energy-seaweedfs`, `energia-analytics-iceberg-rest-1`, `energia-analytics-spark-iceberg-1` e `energia-analytics-trino-1`.

## Ficheiro novo

`src/analytics/jobs/energia_gold.py`

**Porque se encontra nesta pasta:** o Compose atual monta `./analytics/jobs` do anfitrião em `/opt/work/jobs` dentro do container Spark, em modo de leitura. As pastas `src/parte_II/batch` criadas no CMD não estão montadas no container. Usar a pasta de jobs existente evita alterar o Compose e recriar serviços da Parte I.

## Fontes Iceberg

- `energia.e_redes.consumo_mensal_2021_2025` — 16 680 linhas mensais.
- `energia.open_meteo.clima_mensal` — 16 680 linhas mensais.
- `energia.pordata.populacao_anual` — 1 390 linhas anuais.

As chaves são:

- E-REDES + Open-Meteo: `(concelho_cod, ano, mes)`.
- E-REDES + PORDATA: `(concelho_cod, ano)` — a população anual é repetida como dimensão em cada mês, mas **não** deve ser somada 12 vezes ao produzir valores anuais.

## Regras automáticas de qualidade

O script documenta o número total, válido, inválido, nulos em campos obrigatórios, domínio inválido e chaves de negócio duplicadas para **cada fonte**:

1. Integridade: valores obrigatórios não nulos.
2. Domínio: códigos de município com quatro algarismos; 2021–2025; meses 1–12; valores agregados de energia não negativos; meses climáticos com 28–31 dias; população positiva.
3. Unicidade: sem chaves duplicadas em cada granularidade.

Se qualquer regra falhar, o processo interrompe a escrita em Gold para análise. No caso E-REDES, esta regra de não negatividade aplica-se **aos totais agregados por município/mês**, e não aos registos RAW individuais, que podem representar correções negativas legítimas.

Após os joins, verifica 16 680 registos, 16 680 chaves únicas, 278 municípios e ausência de correspondências em falta para clima e população.

## Indicadores Gold

- `consumo_mwh`: consumo mensal convertido de kWh para MWh.
- `consumo_mensal_kwh_por_habitante`: consumo mensal por população residente anual.
- `variacao_homologa_pct`: evolução percentual face ao mesmo município e mês do ano anterior, quando o denominador é positivo. Para 2021, o indicador é nulo por não existir 2020 na janela de análise.

Adicionalmente, conserva `temp_media_c`, precipitação e graus-dia de aquecimento/arrefecimento para análises posteriores. Correlação não implica causalidade.

## Destino

Tabela nova: `energia.analytics.consumo_clima_populacao_mensal`, consultável por Trino como `iceberg.analytics.consumo_clima_populacao_mensal`.

A tabela é particionada por `ano`, usa Iceberg v2 e Parquet com ZSTD. O script **não substitui** a tabela se já existir: compara primeiro as colunas de negócio e rejeita divergências. O `run_id` e o instante UTC de processamento são metadados de rastreabilidade.

## Execução (CMD do Windows)

Estar na raiz do repositório, na branch `20261218_V2`.

```cmd
cd /d "C:\Users\kk31\Desktop\IPSantarém\MIA\BD\TP\Trabalho_BD"
git status -sb
```

Depois de copiar `energia_gold.py` para `src\analytics\jobs\`:

```cmd
docker exec energia-analytics-spark-iceberg-1 ls -l /opt/work/jobs/energia_gold.py
docker exec energia-analytics-spark-iceberg-1 spark-submit /opt/work/jobs/energia_gold.py > documentacao\parte_II\evidencias\01_batch_gold_20261218.txt 2>&1
echo Codigo Batch Gold: %ERRORLEVEL%
findstr /C:"QUALITY " /C:"GOLD VALIDATION" /C:"GOLD CREATED" /C:"SUCCESS" /C:"Traceback" /C:"Exception" documentacao\parte_II\evidencias\01_batch_gold_20261218.txt
```

Quando o código de saída for 0, confirmar leitura no Trino:

```cmd
docker exec energia-analytics-trino-1 trino --execute "SELECT COUNT(*) AS linhas, COUNT(DISTINCT concelho_cod) AS municipios, MIN(ano) AS ano_inicio, MAX(ano) AS ano_fim FROM iceberg.analytics.consumo_clima_populacao_mensal"
```

## Evidência e interpretação

Guardar `documentacao/parte_II/evidencias/01_batch_gold_20261218.txt`, que contém o plano `explain("formatted")` delimitado por `SPARK EXPLAIN FORMATTED - BEGIN/END`. No relatório, identificar no plano pelo menos um operador de junção, `Exchange`/shuffle, ou um `Window` associado ao cálculo da variação homóloga; explicar as implicações do operador sem afirmar otimizações que não foram medidas.

## Estado da implementação

- [x] Script produzido, inspecionado e compilado sintaticamente em Python 3.13 (sem PySpark instalado no ambiente de criação).
- [x] Script copiado para `src/analytics/jobs/energia_gold.py` e visível em `/opt/work/jobs/energia_gold.py`.
- [x] Job executado no Spark do grupo com código de saída 0; `PART II BATCH GOLD: SUCCESS`.
- [x] Trino confirmou a tabela Gold: 16 680 linhas, 278 municípios, clima e população completos, indicador per capita completo e variação homóloga disponível para 2022–2025.
- [x] Evidência do job guardada em `documentacao/parte_II/evidencias/01_batch_gold_20261218.txt`; plano `explain()` encontrado entre as linhas 1231 e 1391.
- [ ] Guardar a consulta de validação independente do Trino em ficheiro de evidência (passo seguinte).
- [ ] Commit efetuado na branch `20261218_V2` após testes.

## Declaração de IA e validação

Ferramenta de apoio: ChatGPT (OpenAI). Finalidade: preparação do script PySpark, desenho das regras de qualidade, revisão e documentação dos passos. Componentes afetados: `energia_gold.py` e este documento. O código foi executado no Spark real do grupo com exit code 0; as contagens, as métricas, as validações e o plano de execução foram confirmados a partir dos outputs do CMD. A consulta SQL independente no Trino também foi executada. Registar o SQL e respetivo output num ficheiro de evidência antes da entrega. Registar erros encontrados, correções e resultados reais no diário do projeto.


## Registo cronológico — validação efetiva em 18/12/2026

### Execução Spark / Gold

- Comando: `docker exec energia-analytics-spark-iceberg-1 spark-submit /opt/work/jobs/energia_gold.py`.
- Exit code: `0`.
- E-REDES: 16 680 totais, 16 680 válidos, 0 inválidos, 0 nulos obrigatórios, 0 domínios inválidos, 0 chaves duplicadas.
- Open-Meteo: 16 680 totais, 16 680 válidos, 0 inválidos, 0 nulos obrigatórios, 0 domínios inválidos, 0 chaves duplicadas.
- PORDATA: 1 390 totais, 1 390 válidos, 0 inválidos, 0 nulos obrigatórios, 0 domínios inválidos, 0 chaves duplicadas.
- Gold: 16 680 linhas, 16 680 chaves únicas, 278 municípios, 0 registos sem clima e 0 sem população.
- Tabela criada: `energia.analytics.consumo_clima_populacao_mensal` (Trino: `iceberg.analytics.consumo_clima_populacao_mensal`).
- `run_id`: `20261218T230137Z` (conforme stdout recebido).
- Saída: `GOLD ICEBERG WRITE: SUCCESS` e `PART II BATCH GOLD: SUCCESS`.
- Ficheiro de evidência: `documentacao/parte_II/evidencias/01_batch_gold_20261218.txt`.

### Leitura independente pelo Trino

Consulta de verificação efetuada diretamente contra a tabela Gold, com os seguintes resultados:

| Medida | Resultado |
|---|---:|
| Total de linhas | 16 680 |
| Municípios distintos | 278 |
| Linhas sem temperatura | 0 |
| Linhas sem população | 0 |
| Linhas sem indicador de consumo mensal por habitante | 0 |
| Linhas de 2021 sem variação homóloga | 3 336 |
| Linhas de 2022–2025 sem variação homóloga | 0 |

Os valores homólogos de 2021 são nulos por ausência de dados de 2020; não são um erro de qualidade.

### Interpretação do plano `explain(mode="formatted")`

No excerto recebido, o plano contém dois operadores `BroadcastHashJoin LeftOuter BuildRight`, dois `BroadcastExchange`, um `Exchange` e um `Window`.

- **BroadcastHashJoin:** junção `left` da E-REDES com Open-Meteo e PORDATA. Os dados do lado *right* são distribuídos para os executores para permitir joins mais eficientes quando cabem em memória. Não confundir `Join condition: None` na secção do operador com ausência de chaves de igualdade: as igualdades são as chaves do `BroadcastHashJoin`, definidas no código fonte.
- **Exchange:** redistribuição das linhas necessária ao cálculo da função janela por município/mês; pode provocar transferência de dados entre partições (*shuffle*).
- **Window:** aplica `lag(consumo_kwh)` por `(concelho_cod, mes)` ordenado por `ano`, para calcular a variação homóloga.

**Limitação:** a identificação destes operadores não prova uma otimização medida. A Parte II exige a experiência controlada de desempenho 1×/5×/10×, que será implementada posteriormente.

### Ficheiros modificados e utilização de IA

- `src/analytics/jobs/energia_gold.py`: produzido com apoio de ChatGPT, revisto por inspeção e executado pelo grupo.
- `documentacao/parte_II/01_pipeline_batch.md`: documentação de requisitos, decisões, comandos, resultados e validações; atualizar este ficheiro com o presente registo.
- `documentacao/parte_II/evidencias/01_batch_gold_20261218.txt`: log da execução real, não um log simulado.
- Na consulta ao Trino, os valores observados coincidiram com os esperados; não foi necessária correção de código nesta iteração.

### Antes de encerrar a atividade

1. Guardar o resultado da consulta Trino num ficheiro `02_validacao_gold_trino_20261218.txt`.
2. Verificar os ficheiros não versionados com `git status --short --untracked-files=all`.
3. Fazer staging apenas dos ficheiros relevantes depois de os conferir, e efetuar commit na branch `20261218_V2`.
