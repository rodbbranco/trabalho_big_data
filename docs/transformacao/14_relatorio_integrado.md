# Consumo de energia elétrica em Portugal continental, 2021–2025

> **Âmbito da revisão de 23/12.** A [Gold anual e o painel de evolução](18_gold_anual_pordata.md) complementam esta versão. Consultar o [mapa de evidências](../transformacao.md) antes de consolidar o relatório final.


> **Atualização de 20/12/2026** — Ver [fecho técnico](17_fecho_tecnico.md) para a persistência após oito reinícios, a validação do filtro em 2021 e 2025, os 18 distritos, a publicação dos painéis e a autenticação MongoDB. O documento abaixo preserva o estado da revisão inicial.

**Projeto integrado de Big Data · Mestrado em Informática Aplicada · 2026/2027**

## Síntese

Nos 278 municípios do continente, o consumo anual passou de 44,038 TWh em 2021 para 47,493 TWh em 2025, um aumento de cerca de 7,84%. O projeto combina consumo faturado, população residente e meteorologia. Mantém separado um fluxo de leituras sintéticas destinado a demonstrar o processamento de eventos. O recorte continental exclui as regiões autónomas e os registos sem atribuição municipal.

Este texto consolida as duas fases. O [relatório da Parte I](../../docs/relatorio/Relatorio.md) integra a documentação técnica de base, incluindo o dicionário de dados (§2.6), as decisões de armazenamento (§7) e os ensaios NoSQL (§5.7). As indicações de trabalho futuro desse relatório referem-se à primeira entrega.

## Perguntas e fontes

O objetivo é comparar o consumo ao longo do tempo, identificar os municípios com maior consumo por residente e avaliar a associação com o clima. A dificuldade central é combinar dados com unidades e granularidades diferentes, mantendo a origem de cada indicador.

| Fonte | Entrada e preparação | Cobertura analítica |
|---|---|---|
| [E-REDES](../../docs/fontes/e-redes-dataset.md) | Exportação CSV, seleção temporal e agregação municipal | 16 680 totais mensais em kWh |
| [Open-Meteo](../../docs/fontes/open-meteo-dataset.md) | Respostas JSON diárias por centroide municipal, agregadas ao mês | 507 628 observações diárias e 16 680 mensais |
| [PORDATA](../../docs/fontes/pordata-dataset.md) | Exportação Excel, conversão para CSV e normalização territorial | 1 390 populações anuais |

A variedade de formatos e a necessidade de conciliar diferentes frequências justificam as transformações. Os volumes reais cabem num computador. O fluxo de eventos permite estudar velocidade e atraso sem atribuir à E-REDES uma frequência de medição que a fonte mensal não fornece.

## Arquitetura consolidada

~~~mermaid
flowchart TD
  A["E-REDES · Open-Meteo · PORDATA"] --> B["Ingestão Python"]
  B --> C["SeaweedFS · RAW"]
  C --> D["Curadoria · Parquet"]
  C -->|"JSON meteorológico"| E["MongoDB · consulta documental"]
  D --> F["Spark · tabelas Iceberg"]
  F --> G["PySpark · qualidade e integração"]
  G --> H["Gold mensal · Iceberg"]
  I["Produtor Python · simulação"] --> J["Redpanda"]
  J --> K["Structured Streaming"]
  K --> L["Gold por janela · Iceberg"]
  H --> M["Trino"]
  L --> M
  M --> N["Superset"]
  O["Catálogo REST · SQLite"] -.-> F
  O -.-> M
  O -.-> K
~~~

Os ficheiros Iceberg residem no armazenamento S3 do SeaweedFS. O catálogo REST mantém referências às tabelas. A dimensão de 278 municípios e 18 distritos é construída por SQL sobre a Gold e utilizada nos rankings. O PostgreSQL do Superset guarda metadados da aplicação. Para repor o ambiente devem preservar-se dados, catálogo, checkpoints e configuração do painel.

MongoDB conserva um documento por município e ano para inspecionar a resposta meteorológica original e realizar consultas geoespaciais. A [evidência](../../docs/evidencias/evidencia_mongodb.txt) regista 1 390 documentos. A instância única e o tópico de replicação 1 limitam a tolerância a falhas. O particionamento anual da Gold mensal favorece a seleção por ano. A tabela de eventos usa o dia de início da janela.

## Qualidade e plano de execução

Na E-REDES foram considerados 268 899 registos de 2021–2025. Os 1 477 registos OUTROS, sem atribuição municipal, foram separados. Os 305 valores negativos foram tratados como possíveis acertos e conservados na reconciliação. O total municipal foi 227 689 752 420,753 kWh. A soma de OUTROS foi 2 804 599 357,247 kWh. Juntas, as parcelas totalizam 230 494 351 778,000 kWh. Os controlos de negativos e OUTROS podem incidir nas mesmas linhas.

O [job batch](../../src/analytics/jobs/energia_gold.py) normaliza códigos e tipos, valida campos obrigatórios, domínio e unicidade e interrompe a escrita em caso de falha. As três fontes passaram as regras, sem chaves repetidas. O contador invalid cobre nulos e domínio. As chaves repetidas são contadas à parte. Os dois left joins preservam o universo de consumo e permitem detetar falhas de correspondência. A meteorologia entra por município, ano e mês. A população entra por município e ano. A Gold tem 16 680 chaves distintas, sem falhas de clima ou população.

No [plano real](evidencias/01_batch_gold_20261218.txt), linhas 1231–1391, BroadcastHashJoin distribui o lado direito das junções. Exchange redistribui linhas para calcular a variação homóloga. Window associa a cada município e mês o valor do ano anterior com lag. A cobertura completa é importante porque lag recupera a observação anterior. Em 2021 os 3 336 valores homólogos ficam nulos por ausência de 2020. A variação percentual só é calculada com denominador positivo.

| Campo derivado | Cálculo e significado |
|---|---|
| consumo_mwh | Consumo mensal em kWh dividido por 1 000 |
| consumo_mensal_kwh_por_habitante | Consumo mensal dividido pela população do ano |
| variacao_homologa_pct | 100 × (consumo atual − consumo anterior) / consumo anterior |
| numero_eventos | Leituras sintéticas aceites por janela e município |
| consumo_total_kwh e consumo_medio_kwh | Soma e média das leituras na janela |

## Eventos e persistência

O [produtor](../../src/streaming/producer_energia.py) publica JSON periodicamente no tópico energia-consumo-eventos. Inclui identificadores de evento e execução, instante UTC, código, nome, energia, origem e tipo. O consumidor valida a chave, a origem e o domínio. As leituras inválidas são filtradas sem quarentena. As janelas fixas de um minuto agrupam por tempo do evento. O watermark de dois minutos acompanha o maior instante observado e permite limitar o estado de janelas antigas. Eventos muito atrasados podem ser descartados.

O job processa os offsets disponíveis e termina. O checkpoint permite retomar a leitura. O MERGE substitui totais por janela e código municipal. Não há deduplicação geral por event_id. A repetição da publicação pode introduzir novos eventos mesmo com valores iguais.

| Consulta Trino | Linhas | Municípios | Eventos | Total simulado (kWh) |
|---|---:|---:|---:|---:|
| [Primeira consulta](evidencias/10_streaming_gold_trino_20261219.txt) | 3 | 3 | 12 | 3 092,043 |
| [Após incremento](evidencias/13_streaming_incremental_trino_20261219.txt) | 6 | 3 | 24 | 6 184,086 |

A mesma semente explica a repetição do total por lote. Os eventos têm identificadores e timestamps distintos. As tentativas falhadas ficaram preservadas. A leitura final pelo Trino complementa a validação do Spark.

## Resultados analíticos

As [consultas Trino](../../src/analytics/sql/consultas_gold_parte_II.sql) e os [resultados registados](07_analytics_gold.md) sustentam as seguintes respostas.

1. **Como evoluiu o consumo?** Os valores anuais foram 44,038, 44,999, 45,194, 45,966 e 47,493 TWh. O valor aumentou em todos os intervalos anuais observados.
2. **Quem liderou por habitante?** Em 2025, Sines registou 47 845,86 kWh por residente, seguido de Vila Velha de Ródão com 36 497,38. Divide-se o total anual pela população de um único ano. A energia de atividades económicas também entra no numerador. A classificação não mede hábitos domésticos.
3. **Como se relacionam clima e consumo?** Janeiro teve a média de consumo mais elevada (4,168 TWh) e abril a mais baixa (3,527 TWh). Nos 60 meses, as correlações com temperatura média, graus-dia de aquecimento e de arrefecimento foram −0,3650, +0,5211 e +0,0164. A média climática dá igual peso aos municípios. Duração dos meses, sazonalidade e composição industrial limitam inferências causais.

A apresentação foi separada num [painel histórico](../../src/analytics/superset/dashboard_historico.zip) com cinco gráficos e numa [demonstração de streaming](../../src/analytics/superset/dashboard_streaming.zip) com três séries municipais. Os dois painéis foram importados e abertos na instalação do grupo. O filtro Ano, inicialmente em 2025, incide no Top 10 e nos dois rankings distritais. Em Lisboa, o município líder em 2025 foi Lisboa e o distrito atingiu o pico em dezembro. Os indicadores comparam um município durante um ano e o conjunto do distrito durante um mês. Ver [configuração e unidades](11_dashboard_superset_6_graficos.md).

## Desempenho, privacidade e conclusão

![Tempos da agregação](evidencias/17_benchmark_v2.png)

A [experiência](12_benchmark_energia.md) comparou 16 680, 83 400 e 166 800 linhas, por duplicação controlada em Parquet. As medianas de 12 observações por escala foram 59,11, 64,73 e 71,78 ms. Com dez vezes mais linhas, a mediana aumentou 21,4%. O pequeno volume, a compressão e os 1 390 grupos constantes limitam a extrapolação. O shuffle é um gargalo possível. A execução preliminar foi excluída devido à reutilização potencial de trabalho após o aquecimento.

A [análise de proteção dos dados](13_qualidade_privacidade_rastreabilidade.md) discute agregação, linhagem, contas técnicas e pedidos de apagamento, incluindo snapshots, ficheiros antigos, cópias e réplicas. A organização municipal permite estudar o território sem identificar consumidores individuais nos indicadores. O ambiente de laboratório utiliza instâncias únicas e não foi avaliado para produção.

A integração responde às três questões com dados persistidos e demonstra separadamente o processamento incremental. A próxima verificação é reproduzir a instalação e a importação do dashboard num segundo ambiente. As referências de cada fonte, a bibliografia técnica da Parte I e o [registo de IA e auditoria](15_auditoria.md) completam esta síntese.
