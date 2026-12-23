# Revisão técnica de 20 de dezembro de 2026

A equipa testou a revisão `6f9579d` e registou o [ensaio de persistência](evidencias/18_persistencia_docker_20261220.txt) em `8adf2bf` na branch `20261218_V2`. Este registo atualiza a [aceitação inicial](16_aceitacao_tecnica.md). A revisão usa os resultados comunicados pela equipa e os documentos do projeto. Ainda falta repetir a instalação numa segunda máquina.

## Persistência e acesso

O grupo reiniciou sequencialmente SeaweedFS, Iceberg REST, Trino, Redpanda, Spark, MongoDB, PostgreSQL e Superset. A comparação antes e depois produziu os mesmos resultados.

| Indicador | Antes | Depois |
|---|---:|---:|
| Linhas Gold | 16 680 | 16 680 |
| Municípios na Gold | 278 | 278 |
| Linhas da dimensão / distritos distintos | 278 / 18 | 278 / 18 |
| Consumo Gold em kWh | 227 689 752 420,753 | 227 689 752 420,753 |
| Agregados / municípios / eventos sintéticos | 6 / 3 / 24 | 6 / 3 / 24 |
| Consumo sintético em kWh | 6 184,086 | 6 184,086 |
| Último commit do checkpoint Spark | 3 | 3 |
| Documentos MongoDB | 1 390 | 1 390 |

O tópico energia-consumo-eventos permaneceu visível. O ensaio verificou a preservação de indicadores após o reinício dos mesmos contentores. A recuperação de uma cópia de segurança, a igualdade integral dos registos e a retoma com novos eventos são testes distintos.

Após o ensaio, verificar_mongodb.py autenticou sem pedir dados no terminal e devolveu MONGODB CHECK OK. Os ficheiros .env do MongoDB e do Superset estão abrangidos pelas regras de exclusão e ausentes do índice Git. Estes controlos não demonstram por si só a revogação de uma credencial anterior nem inspecionam o histórico integral.

## Superset

Durante o reinício, apenas o painel original estava publicado. Posteriormente, a equipa publicou os dois novos painéis. A consulta SELECT id, published FROM dashboards ORDER BY id devolveu verdadeiro para 1, 3 e 4 na instalação de referência. Os identificadores dependem da instalação. Os ZIPs validados conservam o estado anterior à publicação.

| Verificação visual no painel histórico | 2021 | 2025 |
|---|---:|---:|
| Sines em milhares de kWh por habitante | 55,6 | 47,8 |
| Município de Lisboa em GWh anuais, aproximado | 2 680 | 3 220 |
| Distrito de Lisboa, mês de pico | Janeiro | Dezembro |
| Consumo no pico distrital em GWh | 807,75 | 873,31 |
| Distritos visíveis em cada ranking | 18 | 18 |

O Top 10 e os dois rankings mudaram com o ano. As séries anual e mensal conservaram os cinco anos. A demonstração separada mostrou dois grupos de três barras para Coimbra, Lisboa e Porto, sem filtro anual. Os valores sintéticos ilustram o fluxo de eventos e ficam fora dos totais históricos.

## Conferência dos entregáveis

| Enunciado | Evidência disponível | Ação para a entrega |
|---|---|---|
| Parte I, implementação e documentação | [Relatório parcial](../../docs/relatorio/Relatorio.md), fontes, zonas, NoSQL e testes | Integrar dicionário, metadados, limitações, licenças e decisões de armazenamento. Assinalar a incerteza sobre os termos da PORDATA. |
| Parte II, §4.1 | [Batch](01_pipeline_batch.md) e [plano interpretado](14_relatorio_integrado.md) | Incluir um excerto de explain() e o efeito do shuffle. |
| §§4.2 e 4.3 | [Streaming](06_structured_streaming_gold.md), [README](../../readme.md), Compose e exemplos de configuração | Ensaiar a reprodução independente. Identificar os dados sintéticos. |
| §4.4 | [Qualidade e privacidade](13_qualidade_privacidade_rastreabilidade.md) | Distinguir acertos negativos, exclusões, contagens válidas e inválidas. Tratar apagamento, versões históricas e limitações éticas. |
| §4.5 | [Consultas](07_analytics_gold.md) e verificações acima | Usar o histórico de cinco gráficos como painel principal. Juntar a demonstração de streaming em separado. |
| §4.6 | [Benchmark](12_benchmark_energia.md) | Usar as duas execuções v2 e as medianas de 59,11, 64,73 e 71,78 ms para 1×, 5× e 10×. |
| §§6, 8, 9 e 11 | [Síntese](14_relatorio_integrado.md) e [declaração de IA](15_auditoria.md) | Consolidar o relatório da Parte I com a Parte II, reunir as evidências e rever a declaração de IA com todos os autores até 5 de janeiro de 2027. |

A auditoria offline confirmou a reconciliação dos CSV de referência, as medianas e os controlos das três exportações. Os testes de execução complementam esta verificação estática.

## Apoio de IA a rever pelo grupo

O ChatGPT apoiou a preparação do teste de persistência e a revisão da documentação. A primeira versão do teste parou na leitura do estado Docker. A segunda passou a tratar o campo de saúde como opcional e a identificar o serviço em erro. A equipa executou a segunda versão no ambiente local e comparou os resultados antes e depois. A causa exata da falha inicial não ficou registada.
