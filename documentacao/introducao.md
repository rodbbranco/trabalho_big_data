## Problema:

O consumo de eletricidade varia muito entre os concelhos de Portugal Continental e ao
longo do ano. Hoje não há uma visão integrada que explique se essas diferenças vêm do clima (temperatura e chuva), da
população ou de outros fatores, porque os dados estão dispersos por fontes com formatos e granularidades diferentes:
E-REDES mensal, Open-Meteo horária e PORDATA anual.

O projeto quer integrar as três fontes numa arquitetura Big Data, entre 2021 e 2025, para responder a três perguntas:

- Como evolui o consumo no tempo e no território?
- Que parte da variação se explica pela meteorologia? Por exemplo, os picos de inverno e de verão.
- Que concelhos consomem mais ou menos por residente, e porquê?

## Vs mais relevantes

- Variedade: três fontes com formatos diferentes (CSV, API JSON, tabela estatística) e granularidades distintas (mensal,
  horária, anual).
- Veracidade: nomes e códigos de concelho que não coincidem entre fontes, a meteo de um ponto a representar um concelho
  inteiro e a população anual aplicada a dados mensais.
- Valor: perceber os padrões de consumo e o consumo por residente.

## Arquitetura:

- Ingestão: scripts Python agendados (Airflow ou cron). Fazem download do CSV/API da E-REDES, chamam a API do Open-Meteo
  (uma coordenada por concelho, ~278) e importam o export da PORDATA.
- Armazenamento: SeaweedFS (S3) com tabelas Apache Iceberg em Parquet, organizadas em bronze (dados brutos), silver
  (dados limpos, com códigos de concelho uniformizados e meteo agregada ao mês) e gold (factos consumo × meteo ×
  população).
- Processamento: PySpark, escreve diretamente em Iceberg
- Consulta e visualização SQL: SQL com Trino. Faz queries federadas, ou seja, junta Iceberg e NoSQL na mesma query, e
  isso resolve o ponto seguinte. A alternativa seria Spark SQL, mas o Trino é melhor para consultas interativas e para
  ligar ao Superset.
- Consulta e visualização NoSQL: MongoDB para guardar as respostas JSON em bruto do Open-Meteo, uma por concelho. É um
  caso natural de documentos com o schema da API. Depois, o Trino tem um conector para MongoDB, por isso dá para mostrar
  uma query que junta MongoDB e Iceberg.

## Stack:

- Infra: Docker Compose
    - Instalação e reprodução do ambiente
- Ingestão: Python
    - Recolher dados das três fontes
- Armazenamento/Object Storage: SeaweedFS (S3)
    - Armazenamento compatível com S3
- Formato de ficheiros: Parquet
    - Armazenamento colunar, otimização
- Formato de tabelas: Apache Iceberg
    - Gestão de tabelas analíticas
- Processamento: PySpark
    - Limpeza, transformação e agregação
- SQL: Trino
    - Consulta e visualização
- NoSQL: MongoDB
    - Guardar respostas JSON em bruto

## Fontes:

-
e-redes: https://e-redes.opendatasoft.com/explore/dataset/3-consumos-faturados-por-municipio-ultimos-10-anos/export/?utm_source=chatgpt.com&disjunctive.distrito&disjunctive.concelho
- PORDATA: https://www.pordata.pt/db/municipios/ambiente+de+consulta/tabela/5844635
- histórico temperaturas: https://open-meteo.com/en/docs/historical-weather-api
