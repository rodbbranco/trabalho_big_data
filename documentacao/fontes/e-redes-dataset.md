# E-REDES — Consumo mensal de energia elétrica

## 1. Identificação da fonte

Usamos os dados publicados pela E-REDES – Distribuição de Eletricidade para analisar a energia ativa faturada, em quilowatt-hora (kWh), nos concelhos de Portugal Continental. O ano e o mês identificam o período de consumo. O histórico do portal começa em novembro de 2020. Para o projeto, selecionámos janeiro de 2021 a dezembro de 2025, em alinhamento com os cinco anos de população residente disponíveis no ficheiro da PORDATA. [Ficha oficial da E-REDES](https://e-redes.opendatasoft.com/explore/dataset/3-consumos-faturados-por-municipio-ultimos-10-anos/export/)

## 2. Estrutura dos dados

O ficheiro contém várias linhas por concelho e mês. O detalhe geográfico e o nível de tensão distinguem os registos que contribuem para o consumo municipal.

| Campo original | Tipo de leitura recomendado | Significado |
|---|---|---|
| `ano` | Inteiro | Ano de consumo |
| `mes` | Texto | Mês com dois algarismos |
| `data` | Texto, AAAA-MM | Período mensal de consumo |
| `distrito` | Texto | Nome do distrito |
| `concelho` | Texto | Designação do concelho ou categoria de agregação |
| `freguesia` | Texto | Designação da freguesia ou categoria de agregação |
| `nivel_de_tensao` | Texto | Categoria de tensão a que se refere o consumo |
| `energia_ativa_kwh` | Decimal | Energia ativa faturada no período, em kWh |
| `coddistrito` | Texto | Código do distrito |
| `coddistritoconcelho` | Texto | Código territorial usado na ligação aos municípios da CAOP |
| `coddistritoconcelhofreguesia` | Texto | Código territorial da freguesia |
| `mes_int` | Inteiro | Número do mês |

## 3. Formato e recolha

Obtivemos o ficheiro `e-redes-consumos-2021-2025.csv` em 5 de dezembro de 2026 através da API de exportação. O CSV usa ponto e vírgula como separador de campos e ponto como separador decimal. Lemos os códigos territoriais como texto para conservar zeros iniciais, como em `0606`. A dimensão da extração é 27 309 981 bytes. [Repetir a exportação com o filtro de 2021–2025](https://e-redes.opendatasoft.com/api/explore/v2.1/catalog/datasets/3-consumos-faturados-por-municipio-ultimos-10-anos/exports/csv?where=data%20%3E%3D%20%272021-01%27%20and%20data%20%3C%3D%20%272025-12%27)

## 4. Volume, cobertura e qualidade

| Ano de consumo | Registos no CSV |
|---|---:|
| 2021 | 53 545 |
| 2022 | 53 650 |
| 2023 | 53 744 |
| 2024 | 53 859 |
| 2025 | 54 101 |
| **Total** | **268 899** |

Ao cruzarmos os códigos com a tabela CAOP do grupo, encontrámos registos para os 278 municípios nos 60 meses. Os 267 422 registos associados a municípios abrangem 16 680 pares distintos de concelho e mês. O campo de energia está preenchido em todos os 268 899 registos.

Os restantes 1 477 registos pertencem à categoria `OUTROS`. Por motivos de proteção de dados, a E-REDES divulga parte do consumo apenas ao nível do distrito. Contabilizamos esta parcela em separado. Assim, os totais por concelho representam a energia que conseguimos atribuir a esse território. [Nota metodológica da E-REDES](https://e-redes.opendatasoft.com/explore/dataset/3-consumos-faturados-por-municipio-ultimos-10-anos/export/)

## 5. Periodicidade e revisões

Os valores têm periodicidade mensal. A E-REDES indica que podem ocorrer revisões posteriores. Para reproduzirmos os resultados desta extração, prevemos guardar o CSV original, o filtro e a data de recolha na zona bronze do SeaweedFS. [Informação da fonte](https://e-redes.opendatasoft.com/explore/dataset/3-consumos-faturados-por-municipio-ultimos-10-anos/export/)

## 6. Licenciamento

O portal disponibiliza o conjunto de dados sob licença CC BY 4.0. Na entrega identificamos a E-REDES – Distribuição de Eletricidade como fonte, indicamos a data de acesso e descrevemos o filtro temporal e a agregação municipal aplicados. [Condições de utilização do dataset](https://e-redes.opendatasoft.com/explore/dataset/3-consumos-faturados-por-municipio-ultimos-10-anos/export/)

## 7. Integração proposta

Na zona silver, propomos somar `energia_ativa_kwh` por código de concelho e período, incluindo os diferentes níveis de tensão. A tabela mensal terá os campos `municipality_id`, `year`, `month` e `consumption_kwh`. Para esta extração esperamos 16 680 linhas com chave única. Como teste, a soma do consumo municipal acrescida da energia de `OUTROS` deverá reproduzir a soma do CSV original.

Na zona gold, a chave de concelho, ano e mês permite associar o consumo à meteorologia mensal da Open-Meteo. Para associar a população anual da PORDATA, usamos apenas concelho e ano. O quociente entre os kWh mensais e a população anual mede o consumo elétrico municipal por residente, incluindo os vários níveis de tensão.

## 8. Preparação e verificação do livro Excel do grupo

Na versão recebida em 5 de dezembro, verificámos que a folha original contém 306 632 registos. O grupo já retirou 2020. Conservámos a fonte e restringimos a análise a 2021–2025, excluindo do cálculo os 37 733 registos de 2026.

Para a folha Concelhos, a regra é selecionar as combinações distintas de código de distrito, distrito, código de concelho e concelho, excluindo a categoria OUTROS. Os códigos são apresentados como texto com dois e quatro algarismos, respetivamente. Para a folha Consumo mensal, somamos a energia das freguesias e níveis de tensão por código municipal, ano e mês. Antes da soma, os valores de energia guardados como texto com ponto decimal devem ser convertidos para números.

| Controlo para 2021–2025 | Resultado verificado no ficheiro recebido |
|---|---:|
| Concelhos distintos | 278 |
| Combinações de concelho, ano e mês | 16 680 |
| Consumo atribuído aos concelhos | 227 689 752 420,753 kWh |
| Consumo distrital em OUTROS | 2 804 599 357,247 kWh |
| Energia total do período | 230 494 351 778,000 kWh |

Os somatórios municipais foram confrontados com os obtidos a partir do CSV da API. A soma dos consumos municipais e da parcela distrital recupera o total de energia do período.
