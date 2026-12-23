# Percurso de execução e evidências

A partir da raiz do projeto, abrir o [README](../readme.md) e usar o CMD do Windows. Este índice liga os requisitos das Partes I e II aos ficheiros de execução, testes e resultados. O [plano inicial](arquivo/plano_parte_II_25feb4e.txt) mantém as propostas originais para consulta histórica. Os comandos desse plano estão desatualizados.

## 1. Identificar o estado do ambiente

Numa máquina nova, começar pela preparação do README. Numa instalação existente, identificar primeiro os contentores, a rede, os volumes e as tabelas presentes. Se as quatro tabelas de origem já existirem, validar a cobertura antes de repetir qualquer ingestão. Os dados locais em `src/analytics/input` e o snapshot meteorológico podem faltar num clone Git.

| Etapa | Onde executar ou consultar | Critério de passagem |
|---|---|---|
| Problema, arquitetura e fontes | [Enquadramento](enquadramento.md) e [relatório parcial](relatorio/Relatorio.md) | Confirmar 2021–2025 e Portugal continental. |
| Consumo | [E-REDES](ingestao/e_redes/e_redes.md) e [Iceberg](ingestao/e_redes/e_redes_iceberg_trino.md) | 16 680 chaves mensais. Reconciliar a energia sem atribuição municipal. |
| Meteorologia | [Centroides](ingestao/open_meteo/01_centroides.md), [snapshot](ingestao/open_meteo/04_partilha_snapshot.md), [curadoria](ingestao/open_meteo/05_curated.md) e [Iceberg](ingestao/open_meteo/07_iceberg_trino.md) | 507 628 chaves diárias e 16 680 mensais. |
| População | [PORDATA](ingestao/pordata/pordata.md) e [Iceberg](ingestao/pordata/pordata_iceberg_trino.md) | 1 390 chaves anuais. Conferir os totais municipais. |
| NoSQL | [MongoDB](ingestao/open_meteo/06_mongodb.md) e [evidência](evidencias/evidencia_mongodb.txt) | Verificar escrita, leitura e índices por município e ano. |
| Integração | [Teste SQL](../src/analytics/sql/validate_integracao_3_fontes.sql) e [resultado](evidencias/evidencia_integracao_3_fontes.txt) | Nenhum mês de consumo sem clima ou população. |

## 2. Processar e explorar

| Etapa | Instruções | Evidência ou teste |
|---|---|---|
| Gold mensal | [01 · PySpark](transformacao/01_pipeline_batch.md) | [Qualidade e plano físico](transformacao/evidencias/01_batch_gold_20261218.txt). Confirmar 16 680 chaves. |
| Geografia | [09 · Dimensão](transformacao/09_dim_concelhos_distritos.md) | [Validação](transformacao/evidencias/16_validacao_dashboard_gold_20261220.txt). Esperar 18 distritos e zero concelhos por associar. |
| Gold anual | [18 · População e consumo](transformacao/18_gold_anual_pordata.md) | Guardar o log do job e os quatro resultados da validação Trino. |
| Eventos | [02 · Redpanda](transformacao/02_redpanda_preparacao.md) e [03 · Produtor](transformacao/03_produtor_eventos.md) | [Leitura do tópico](transformacao/evidencias/04_redpanda_consulta_20261219.txt). Cada publicação acrescenta eventos. |
| Diagnóstico opcional | [04 · Conector](transformacao/04_spark_kafka_conector.md) e [05 · Janelas](transformacao/05_structured_streaming_smoke_windows.md) | Confirmar leitura e agregação antes de investigar falhas de persistência. |
| Streaming | [06 · Gravação e checkpoint](transformacao/06_structured_streaming_gold.md) | Comparar a soma de eventos [antes](transformacao/evidencias/10_streaming_gold_trino_20261219.txt) e [depois](transformacao/evidencias/13_streaming_incremental_trino_20261219.txt). |
| Análise | [07 · SQL](transformacao/07_analytics_gold.md), [08 · Superset](transformacao/08_superset_instalacao.md), [16 · Painéis separados](transformacao/16_aceitacao_tecnica.md) e [18 · Evolução](transformacao/18_gold_anual_pordata.md) | Confrontar valores com Trino e guardar capturas dos filtros. Os guias [10](transformacao/10_superset_importacao_validacao.md) e [11](transformacao/11_dashboard_superset_6_graficos.md) descrevem a exportação original. |
| Desempenho | [12 · Benchmark](transformacao/12_benchmark_energia.md) | Comparar 1×, 5× e 10× nas mesmas condições. Distinguir novas medições dos ensaios arquivados. |
| Qualidade e segurança | [13 · Regras, apagamento e rastreabilidade](transformacao/13_qualidade_privacidade_rastreabilidade.md) | Registar falhas e correções. Retirar credenciais das evidências antes de as publicar. |

## 3. Preparar a entrega consolidada

O [relatório integrado](transformacao/14_relatorio_integrado.md), a [auditoria](transformacao/15_auditoria.md) e o [fecho técnico](transformacao/17_fecho_tecnico.md) documentam revisões anteriores. A entrega de 5 de janeiro de 2027 deve integrar as duas partes. A página web proposta no plano era opcional. O grupo usa o Superset para demonstrar a exploração.

- Repetir a instalação num ambiente independente. Registar o commit, as versões, a rede e as fontes usadas.
- Guardar o resultado dos testes da Gold anual e as capturas dos painéis com os respetivos valores SQL. Explicar a diferença populacional antes de interpretar taxas por habitante.
- Atualizar o diagrama global, a interpretação dos indicadores, as limitações e o registo de apoio de IA. Associar cada afirmação à execução correspondente.

## Verificação local de 23 de dezembro

Na cópia da branch `20261223_FinalRevision` (base `25feb4e`), o comando `python src/tests/auditoria_entrega.py` confirmou a igualdade mensal dos dois CSV históricos, o total municipal de 227 689 752 420,753 kWh e as medianas de 59,11, 64,7275 e 71,782 ms. Verificou a estrutura do ZIP original e a integridade dos ZIPs histórico e streaming. O painel anual foi inspecionado separadamente.

O ChatGPT apoiou a revisão documental, a comparação dos Parquet e a correção de caminhos. A proposta inicial usava pastas entretanto abandonadas. O teste offline passou após corrigir a localização dos logs. O script CMD foi revisto estaticamente. A execução dos serviços Docker e os testes de interface permanecem por repetir nesta revisão.
