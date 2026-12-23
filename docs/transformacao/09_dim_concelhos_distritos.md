# 09 — Dimensão geográfica de concelhos e distritos — Parte II

## Como cruzar as fontes

Guardar os códigos como texto. Em `0101` (Águeda), o prefixo `01` significa Aveiro. Em `1414` (Rio Maior) e `1416` (Santarém), o prefixo comum `14` identifica o distrito de Santarém. Usar os quatro caracteres para identificar o município.

1. Na [curadoria E-REDES](../../src/ingest/e_redes/curated.py), validar `coddistritoconcelho` contra a lista de concelhos e comparar os dois primeiros caracteres com `coddistrito`.
2. O [ficheiro de centroides](../../src/data/open_meteo/centroides/concelhos_centroides.csv) associa coordenadas e códigos para o Open-Meteo. Na [PORDATA](../../src/ingest/pordata/transform.py), o código é obtido por junção pelo nome do município com essa referência. Conferir os nomes sem correspondência antes de agregar.
3. Na Gold mensal, ligar o clima pelo código, ano e mês e a população pelo código e ano. A população repete-se em cada mês.
4. No [SQL da dimensão](../../src/analytics/sql/criar_dim_concelhos_distritos.sql), `SUBSTR(m.concelho_cod, 1, 2)` extrai o distrito. O `LEFT JOIN` com os 18 pares de código e nome preserva o município se faltar uma correspondência. Um distrito nulo exige investigação.

A comparação local dos 16 680 registos municipais da E-REDES com os prefixos e os nomes definidos no SQL encontrou zero divergências. O teste sobre os Parquet não substitui a validação da tabela Iceberg depois da carga.


## Objetivo

Centralizar a associação dos 278 municípios do continente aos 18 distritos para evitar repetir `VALUES`/`CASE` nas consultas dos Gráficos 5 e 6 do Apache Superset.

## Modelo

`iceberg.analytics.dim_concelhos_distritos`: `concelho_cod` (VARCHAR), `concelho_nome` (VARCHAR), `codigo_distrito` (VARCHAR), `distrito` (VARCHAR).

A tabela é derivada de 278 municípios únicos já presentes na Gold mensal. O código de distrito resulta dos primeiros dois caracteres do código municipal. Os 18 nomes do distrito são definidos uma única vez no SQL de criação. Fonte dos códigos: Código da Divisão Administrativa (INE), Deliberação n.º 660/2025 (Diário da República); informação de município na DGT.

## Preparação

Na raiz do repositório, confirmar a existência da tabela Gold mensal e executar `git status -sb`.

## Criação no Trino, CMD do Windows

```
docker cp src\analytics\sql\criar_dim_concelhos_distritos.sql energia-analytics-trino-1:/tmp/criar_dim_concelhos_distritos.sql
docker exec energia-analytics-trino-1 trino --file /tmp/criar_dim_concelhos_distritos.sql
```

Não usar `DROP TABLE`, `CREATE OR REPLACE` ou `docker compose down -v`. A criação é `IF NOT EXISTS` para evitar apagar uma versão já existente; se houver dados alterados, será necessária uma estratégia de atualização específica.

## Qualidade

```
docker cp src\analytics\sql\validar_dim_concelhos_distritos.sql energia-analytics-trino-1:/tmp/validar_dim_concelhos_distritos.sql
docker exec energia-analytics-trino-1 trino --file /tmp/validar_dim_concelhos_distritos.sql
```

Verificar: 278 registos; 278 concelhos distintos; 18 distritos distintos; 0 distritos nulos; 0 códigos inválidos; 0 concelhos da Gold sem referência. A terceira consulta devolve as contagens dos 18 distritos.

## Utilização no Superset

As consultas `superset_05_municipios_vencedores_distrito.sql` e `superset_06_mes_pico_distrito.sql` já usam a dimensão. Confirmar 90 linhas por consulta e 18 distritos distintos por ano. Antes de interpretar os resultados, verificar a correspondência entre a Gold e a dimensão com `validar_dashboard_gold.sql`. A junção interna pode omitir municípios sem correspondência ou multiplicar os consumos se houver chaves repetidas.

## Evidência e Git

Guardar o output da criação e das validações em `docs/transformacao/evidencias/`. Fazer commit de SQL e documentação na branch de trabalho, **nunca** credenciais, volumes ou checkpoints.

## Nota de manutenção

A dimensão é uma fotografia dos municípios atualmente presentes na Gold. Não é uma ligação automática a uma base externa do INE/DGT, nem é atualizada de forma dinâmica. Verificar correspondências se forem adicionados municípios ou alterada a fonte.
