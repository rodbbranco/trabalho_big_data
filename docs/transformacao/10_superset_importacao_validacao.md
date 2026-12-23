# 10 — Importação e validação do dashboard de energia

> **Percurso atual.** Importar [histórico](../../src/analytics/superset/dashboard_historico.zip) e [streaming](../../src/analytics/superset/dashboard_streaming.zip) conforme o [guia 16](16_aceitacao_tecnica.md). Para o terceiro painel, seguir o [guia 18](18_gold_anual_pordata.md). As instruções abaixo reproduzem a exportação original de seis gráficos. Evitar importá-la na mesma instalação dos painéis separados.


## Preparação

A partir da raiz do projeto, seguir a instalação em [08_superset_instalacao.md](08_superset_instalacao.md). Confirmar que o Superset consegue resolver o nome do serviço Trino usado na exportação, `energia-analytics-trino-1`, na porta interna 8080. O catálogo é `iceberg` e o schema é `analytics`. Ajustar a ligação ao ambiente de destino se necessário.

A exportação contém a configuração. Para produzir os dados, executar o processamento Gold, criar a dimensão de concelhos e distritos e executar o streaming seguindo os guias da Parte II. Validar no Trino antes da importação.

```sql
SELECT ano, COUNT(*) AS linhas, COUNT(DISTINCT concelho_cod) AS concelhos
FROM iceberg.analytics.consumo_clima_populacao_mensal
GROUP BY ano ORDER BY ano;

SELECT COUNT(*) AS linhas, COUNT(DISTINCT concelho_cod) AS concelhos,
       COUNT(DISTINCT distrito) AS distritos, COUNT_IF(distrito IS NULL) AS sem_distrito
FROM iceberg.analytics.dim_concelhos_distritos;

SELECT COUNT(*) AS linhas_agregadas, MAX(janela_inicio_utc) AS ultima_janela
FROM iceberg.analytics.consumo_streaming_janela_1m;
```

Esperam-se 3 336 linhas e 278 concelhos em cada ano de 2021 a 2025, 278 concelhos distintos na dimensão, 18 distritos e zero distritos nulos. O streaming deve devolver registos após o processamento das janelas.

## Verificação adicional da Gold

Executar o ficheiro de leitura abaixo no CMD, na raiz do projeto. Conferir os resultados esperados nos comentários de cada consulta. O código de saída indica a execução do SQL. Os valores de qualidade devem ser verificados em separado.

```cmd
docker exec -i energia-analytics-trino-1 trino --output-format ALIGNED < src\analytics\sql\validar_dashboard_gold.sql
echo Codigo Trino: %ERRORLEVEL%
```

## Importação

1. Abrir o Superset em http://127.0.0.1:8088 e aceder a Dashboards.
2. Escolher Import e selecionar `src/analytics/superset/dashboard_energia_portugal_2021_2025.zip` sem o extrair. Em caso de conflito de UUID, confirmar a identidade do objeto e guardar uma cópia antes de autorizar qualquer substituição.
3. Abrir o dashboard e verificar a ligação ao Trino e os seis gráficos. O primeiro gráfico usa a tabela física de consumo mensal. As consultas dos restantes cinco datasets virtuais encontram-se em `src/analytics/sql/`.
4. Confirmar no filtro Ano a seleção única, o valor inicial 2025 e o âmbito dos gráficos 2, 5 e 6. Os números correspondem à ordem visual, da esquerda para a direita.

## Teste de aceitação

| Verificação | Resultado esperado |
|---|---|
| Ano 2025 | Sines em primeiro, 47 845,86 kWh por habitante |
| Ano 2021 | Sines em primeiro, 55 568,02 kWh por habitante |
| Cada ano selecionado | 10 municípios no gráfico 2 e 18 distritos em cada um dos gráficos 5 e 6 |
| Gráficos 1, 3 e 4 | Sem filtro de ano do dashboard |
| Gráfico 4 | Eventos sintéticos, janelas de um minuto. Atualizar manualmente após novos eventos |
| Gráfico 5 | O dataset devolve MWh e a métrica do gráfico divide a soma por 1 000 para apresentar GWh |
| Gráfico 6 | Consumo de todos os municípios do distrito no mês de maior consumo, em GWh |

O indicador por habitante inclui todo o consumo municipal. A temperatura do gráfico 3 é a média simples das temperaturas municipais. O gráfico 5 desempata pelo código de concelho e o 6 pelo primeiro mês cronológico. O teste de importação numa segunda instalação está pendente.

## Incidente do catálogo em 19/12/2026

A API REST e o Trino omitiram a dimensão. A tentativa de registo devolveu HTTP 500 com SQLITE_BUSY_SNAPSHOT. O SeaweedFS conservava cinco objetos e uma leitura independente do SQLite confirmou a entrada original, o modo WAL e a integridade da base. A causa exata ficou por confirmar.

Se voltar a acontecer, comparar o catálogo REST com o SQLite em modo de leitura e verificar a persistência do volume. Se a entrada já existir, evitar repetir o registo. Antes de considerar um reinício, confirmar que não há escritas em curso. Na ocorrência observada, o reinício isolado do serviço REST restabeleceu a visibilidade dos 278 registos.

```cmd
docker restart -t 30 energia-analytics-iceberg-rest-1
docker inspect energia-analytics-iceberg-rest-1 --format "{{.State.Health.Status}}"
```

Aguardar o estado `healthy`. Voltar a executar as validações SQL e confirmar que a API lista as três tabelas.

```cmd
curl.exe -s http://127.0.0.1:18181/v1/namespaces/analytics/tables
```

## Identificação da exportação de referência

SHA-256 do ZIP exportado em 19/12/2026 às 23:59 UTC (antes ou depois da mudança de nome):

```text
0933dc21d3bf531c5f2c195dd57af244faf2f5b4050f3aad8390e60ab91f1ce5
```
