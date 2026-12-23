# Registo dos testes reais — 13 de dezembro de 2026

> Este registo descreve os testes da Parte I. Para os controlos posteriores, consultar o [mapa de evidências](../../docs/transformacao.md) e a [reconciliação anual](../../docs/transformacao/18_gold_anual_pordata.md).


> Resumo redigido a partir das saídas de terminal enviadas pelo elemento do grupo nesta conversa. **Não substitui os ficheiros de log originais** nem significa que as consultas SQL de validação completas já foram executadas nesta sessão.

## Armazenamento e infraestrutura

- SeaweedFS `energy-seaweedfs`: ativo; buckets `raw`, `curated`, `analytics` confirmados por AWS CLI.
- Em `raw` e `curated`: diretórios `e-redes/`, `open_meteo/`, `pordata`. Em `analytics`: `warehouse/`.
- `energia-analytics-iceberg-rest-1`: saudável; `energia-analytics-trino-1`: saudável; Spark em execução.

## Apache Iceberg / Trino

| Tabela | Contagem confirmada | Origem da confirmação |
|---|---:|---|
| `iceberg.e_redes.consumo_mensal_2021_2025` | 16 680 (validação anterior) | Validações anteriores e junção SQL atual |
| `iceberg.open_meteo.clima_diario` | 507 628 | `SELECT COUNT(*)` no Trino em 13/12 |
| `iceberg.open_meteo.clima_mensal` | 16 680 | `SELECT COUNT(*)` no Trino em 13/12 |
| `iceberg.pordata.populacao_anual` | 1 390 | `SELECT COUNT(*)` no Trino em 13/12 |

- Open-Meteo: job Spark com `VALIDACAO ICEBERG OPEN-METEO: SUCESSO`, 278 municípios e 0 meses incompletos.
- PORDATA: 278 municípios e 278 registos por cada ano de 2021 a 2025.
- Integração E-REDES × clima mensal × população anual, por chaves de município e período: `linhas=16680`, `com_clima=16680`, `com_populacao=16680`, `sem_clima=0`, `sem_populacao=0`.

## MongoDB

- MongoDB 8.0 iniciado com estado `healthy`, volume `energia-nosql_mongodb_data`.
- Importador RAW Open-Meteo: `1390 inseridos, 0 substituídos`, total 1 390 documentos.
- Teste `mongodb_demo.py`: **código de saída 0**, ficheiro real guardado pelo grupo em [docs/evidencias/evidencia_mongodb.txt](../../docs/evidencias/evidencia_mongodb.txt).
- Saída relevante do teste: `Documentos (concelho x ano): 1390`; `Concelhos distintos: 278`; `Anos: [2021, 2022, 2023, 2024, 2025]`; `insert_one` com `_id`; `update_one -> matched: 1 modified: 1`; `delete_many -> apagados: 1`; `etapa=IXSCAN indice=concelho_ano`.

## Por concluir

As quatro rotinas SQL de validação (E-REDES, Open-Meteo, PORDATA e integração de 3 fontes) devem voltar a ser executadas contra o catálogo atual, com registo dos códigos de saída e dos resultados. É também necessária a inspeção final de `git status`, dos ficheiros de evidência e do `git push` para a branch correta.
