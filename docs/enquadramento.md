# Consumo de eletricidade em Portugal Continental (2021–2025)

## Problema e objetivos

Como varia o consumo de eletricidade entre concelhos e ao longo do ano? Para estudar esta questão, reunimos dados de consumo faturado, meteorologia e população residente dos 278 concelhos de Portugal Continental entre janeiro de 2021 e dezembro de 2025.

Escolhemos o concelho e o mês como unidade de análise porque a E-REDES publica o consumo mensal. Na Parte I, preparámos os dados e validámos a integração das três fontes. Esta base permite explorar três questões:

- Como evoluiu o consumo mensal em cada concelho entre 2021 e 2025?
- Que relação existe entre as variações sazonais do consumo e as condições meteorológicas?
- Como muda a comparação entre concelhos quando calculamos o consumo por residente?

## Fontes e preparação dos dados

| Fonte | Dados de origem | Preparação para a análise mensal |
| --- | --- | --- |
| [E-REDES](fontes/e-redes-dataset.md) | Consumo faturado mensal em kWh, em CSV | Somámos os registos de cada concelho e mês. |
| [Open-Meteo](fontes/open-meteo-dataset.md) | Observações meteorológicas diárias em JSON, num ponto por concelho | Agregámos as 507 628 observações diárias por concelho e mês, calculando, por exemplo, a temperatura média e a precipitação acumulada. |
| [PORDATA](fontes/pordata-dataset.md) | População residente anual em XLSX | Convertemos o ficheiro para CSV, selecionámos os municípios e associámos a população de cada ano aos doze meses correspondentes. |

## Variedade, veracidade e valor dos dados

- **Variedade.** As três fontes combinam formatos e frequências diferentes. Para as cruzar, uniformizámos os códigos dos concelhos e preservámos os zeros iniciais.
- **Veracidade.** Verificámos a cobertura temporal, a unicidade das chaves e a correspondência entre fontes. Um único ponto meteorológico pode não representar todo o concelho e o mês de faturação pode diferir do mês de utilização da eletricidade.
- **Valor.** A integração permite comparar padrões sazonais e contextualizar o consumo de concelhos com populações diferentes. As associações observadas, por si só, não demonstram causalidade.

## Arquitetura implementada

Usámos Docker Compose para configurar os serviços e executámos a ingestão em lote com [scripts Python](../src/ingest). Organizámos o armazenamento no SeaweedFS, compatível com S3, em três zonas:

| Zona | Conteúdo |
| --- | --- |
| `raw` | CSV da E-REDES e da PORDATA, respostas JSON do Open-Meteo e respetivos recibos de ingestão. |
| `curated` | Ficheiros Parquet de consumo mensal, meteorologia diária e população anual, além dos relatórios de qualidade do Open-Meteo. |
| `analytics` | Quatro tabelas Apache Iceberg escritas pelos [jobs PySpark](../src/analytics/jobs) em `s3://analytics/warehouse/`. Mantivemos o clima diário e criámos também uma tabela de clima mensal. |

### Integração em SQL

No Trino, juntámos as duas tabelas mensais e a tabela anual do catálogo Iceberg. Cruzámos o consumo com o clima por `concelho_cod`, `ano` e `mes`, e com a população por `concelho_cod` e `ano`.

A [consulta de validação](../src/analytics/sql/validate_integracao_3_fontes.sql) devolveu [16 680 chaves únicas](evidencias/evidencia_integracao_3_fontes.txt), correspondentes a 278 concelhos durante 60 meses. Todos os registos de consumo tiveram correspondência nas duas outras fontes.

### Componente documental

Guardámos no MongoDB as respostas originais do Open-Meteo, com um documento por concelho e ano, num total de 1 390 documentos. Executámos as [operações de leitura, escrita e agregação](evidencias/evidencia_mongodb.txt) diretamente no MongoDB. A consulta de integração no Trino usa exclusivamente as tabelas Iceberg.

## Trabalho previsto para a Parte II

Prevemos materializar o resultado da junção numa tabela analítica, calcular indicadores de consumo por residente e aprofundar a análise dos padrões anuais e sazonais.

## Fontes originais

- [E-REDES — Consumos faturados por município](https://e-redes.opendatasoft.com/explore/dataset/3-consumos-faturados-por-municipio-ultimos-10-anos/export/)
- [PORDATA — População residente](https://www.pordata.pt/db/municipios/ambiente+de+consulta/tabela/5844635)
- [Open-Meteo — Historical Weather API](https://open-meteo.com/en/docs/historical-weather-api)
