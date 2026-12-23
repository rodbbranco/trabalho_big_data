# 18 — Evolução anual da população e do consumo

O [job PySpark](../../src/analytics/jobs/pordata_gold_anual.py) transforma a Gold mensal numa linha por concelho e ano. No Spark o catálogo chama-se `energia`. No Trino a mesma tabela é `iceberg.analytics.consumo_populacao_anual`.

## Executar e validar

Usar a raiz do projeto no CMD. Concluir o [processamento mensal](01_pipeline_batch.md). Confirmar no [Compose](../../src/docker-compose-analytics.yml) a montagem de `logs/validacao` em `/opt/work/logs`.

~~~cmd
docker exec energia-analytics-spark-iceberg-1 test -w /opt/work/logs
echo %ERRORLEVEL%
~~~

Se o resultado for diferente de zero, verificar a montagem e a permissão de escrita antes de avançar. Se o serviço for anterior à alteração do Compose, aplicar a configuração do serviço Spark com a rede indicada no [README](../../readme.md).

~~~cmd
docker exec energia-analytics-spark-iceberg-1 spark-submit /opt/work/jobs/pordata_gold_anual.py
echo %ERRORLEVEL%
dir /o-d logs\validacao\pordata_gold_anual_*.log
~~~

Conferir o código zero e o marcador `SUCESSO` no log desta execução. O job exige doze meses distintos de janeiro a dezembro, consumos preenchidos e população positiva constante. Soma os consumos e usa a população uma vez. Por exemplo, doze meses de 1 000 kWh com 100 residentes resultam em 120 kWh por habitante no ano.

Na primeira execução o job cria a tabela Iceberg em Parquet, particionada por ano. Nas seguintes compara as colunas de negócio nos dois sentidos com `exceptAll`. Se faltarem ou sobrarem linhas, preservar a tabela e verificar a versão das fontes. A variação percentual usa o ano imediatamente anterior com base positiva. Em 2021 fica nula.

~~~cmd
docker exec -i energia-analytics-trino-1 trino --output-format ALIGNED < src\analytics\sql\validate_pordata_gold.sql
~~~

O [SQL de validação](../../src/analytics/sql/validate_pordata_gold.sql) verifica quatro aspetos. Esperam-se 1 390 linhas e chaves únicas, 278 concelhos em cada ano, correspondência com os doze meses e concordância com o recálculo independente a partir das fontes. Confirmar zero em todas as colunas de erro. Guardar as quatro saídas juntamente com o log do Spark.

## Consultas e painel

~~~cmd
docker exec -i energia-analytics-trino-1 trino --output-format ALIGNED < src\analytics\sql\consultas_pordata_gold.sql
~~~

As [consultas](../../src/analytics/sql/consultas_pordata_gold.sql) calculam índices de base 100 em 2021, identificam municípios que perderam população e aumentaram o consumo entre os extremos do período e comparam grupos de dimensão populacional em 2025. O rácio continental divide a soma dos consumos pela soma dos residentes. Inclui atividade económica, pelo que não mede apenas o consumo doméstico.

Após [instalar o Superset](08_superset_instalacao.md), importar [dashboard_evolucao.zip](../../src/analytics/superset/dashboard_evolucao.zip) em Dashboards → Import, sem substituir objetos existentes. Verificar a ligação «PORDATA Trino Iceberg» e o acesso a ambos os esquemas, `analytics` e `pordata`. Conferir os cinco gráficos, os índices de 2021 e o top 10 com as duas primeiras consultas. A terceira é complementar. Guardar uma captura do painel e as saídas SQL com a data de execução.

A inspeção local confirmou a integridade do ZIP, cinco gráficos e dois datasets virtuais. A execução Spark, as quatro validações Trino e a importação deste painel aguardam confirmação no ambiente Docker.
