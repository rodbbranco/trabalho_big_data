# 12 — Desempenho de uma agregação batch em PySpark

## Questão e execução

Quanto tempo demora a calcular o consumo anual de cada município quando o volume de linhas aumenta e o número de grupos permanece constante? A experiência da secção 4.6 mede uma operação batch. O tempo do pipeline completo, a leitura remota do Iceberg e a escrita Gold ficam fora da medição.

Na raiz do repositório, com SeaweedFS, catálogo REST e Spark ativos e a tabela E-REDES já carregada, executar em CMD:

~~~cmd
src\analytics\benchmark_energia.cmd
~~~

O comando usa o container energia-analytics-spark-iceberg-1 e o volume de leitura /opt/work/jobs. Evitar outras cargas durante o ensaio. Reservar espaço temporário no container. Cada execução concluída cria uma evidência 17_benchmark_energia_*.txt em documentacao/parte_II/evidencias. O log completo permanece na pasta temporária do Windows. O cabeçalho regista o instante UTC, Spark, Python, arquitetura e limites cgroup v2 disponíveis. Após SUCCESS surgem o commit de partida, o hash do script, Java, os processadores visíveis, a memória visível e o modelo de CPU quando disponíveis. Os recursos visíveis na máquina virtual podem exceder as quotas do container.

## Método

A tabela energia.e_redes.consumo_mensal_2021_2025 deve conter 16 680 chaves mensais distintas e somar 227 689 752 420,753 kWh. A projeção conserva município, ano, mês e consumo. Cada linha aparece uma, cinco ou dez vezes com identificador de réplica. As cópias são exclusivas deste teste. As chaves de agrupamento mantêm-se para isolar o efeito de mais linhas com cardinalidade constante.

| Escala | Linhas previstas | Grupos | Linhas por grupo |
|---|---:|---:|---:|
| 1× | 16 680 | 1 390 | 12 |
| 5× | 83 400 | 1 390 | 60 |
| 10× | 166 800 | 1 390 | 120 |

O Spark prepara quatro partições por escala em Parquet local com Snappy, em pasta temporária removida no fim. O tamanho corresponde à soma dos ficheiros Parquet, incluindo colunas que o Spark pode omitir na leitura. Não equivale aos bytes efetivamente lidos. A preparação, as contagens iniciais e o aquecimento de cada consulta ficam fora do cronómetro.

Em local[2], com quatro partições de shuffle e execução adaptativa desligada, cada ação collect() lê os campos necessários, agrupa por ano e município, conta linhas, soma kWh e devolve 1 390 resultados. A ordem roda entre 1/5/10, 5/10/1 e 10/1/5 durante seis rondas. Cada escala ocupa cada posição duas vezes. Após cada ação, o programa compara todas as somas com as da referência multiplicadas pelo fator. Não altera as tabelas do projeto.

## Resultados consolidados de 20 de dezembro de 2026

A mediana passou de **59,11 ms para 71,78 ms** com dez vezes mais linhas (+21,4%). A operação demorou mais em 10× do que em 1× nas 12 rondas emparelhadas. Os dois ensaios foram mantidos separados para mostrar a variação entre sessões.

| Escala | Linhas por ação | Parquet (bytes) | Mediana A (ms) | Mediana B (ms) | Mediana conjunta (ms) | Variação |
|---|---:|---:|---:|---:|---:|---:|
| 1× | 16 680 | 163 045 | 56,33 | 62,13 | 59,11 | Referência |
| 5× | 83 400 | 751 998 | 61,01 | 68,12 | 64,73 | +9,5% |
| 10× | 166 800 | 1 482 551 | 70,99 | 72,56 | 71,78 | +21,4% |

![Medições individuais e medianas dos ensaios A e B](evidencias/17_benchmark_v2.png)

A mediana conjunta usa os 12 tempos individuais por escala, seis de cada sessão. Os rácios foram calculados antes do arredondamento. Os segmentos mostram os extremos, os círculos representam os tempos e os losangos assinalam as medianas. Alguns pontos coincidem visualmente.

- [Ensaio A, 00h45 UTC](evidencias/17_benchmark_energia_27068_22373.txt) — a mediana aumentou 8,3% em 5× e 26,0% em 10×.
- [Ensaio B, 09h48 UTC](evidencias/17_benchmark_energia_24413_28046.txt) — após retomar o computador e confirmar o acesso às tabelas no Trino, os aumentos foram 9,6% e 16,8%.
- [Ensaio preliminar v1](evidencias/17_benchmark_energia_15263_29862.txt) — excluído dos cálculos pelo motivo documentado abaixo.

Ambas as execuções v2 terminaram com BD17 SUCCESS. O contador scanned confirmou o volume previsto nas 36 medições. Os logs identificam o commit de partida 0833709 e o mesmo objeto Git do script local, 6839d12e1bfb0f362a4f9416c507e33d92863037.

### Ambiente e interpretação

Em ambas as sessões, Spark 3.5.5, Python 3.10.16 e OpenJDK 17.0.14 correram em Docker num Intel Core Ultra 9 275HX. O contentor reportou 24 processadores visíveis e 16 073 688 KiB de memória. O Spark usou dois threads locais. Os limites de CPU e memória do cgroup consultado surgiram como max.

A duração aumentou menos do que o volume. Mesmo a maior entrada ocupa apenas 1,48 MB em Parquet. O escalonamento de tarefas e a transferência dos mesmos 1 390 resultados podem representar uma parte importante da duração. A redistribuição por município e ano (shuffle) é um possível gargalo a investigar com métricas de transferência e espera. Os tempos não isolam o custo de cada etapa.

As medianas de B foram superiores às de A em todas as escalas. Em ambas as sessões, a média das três últimas rondas foi inferior à das três primeiras em cada escala. A rotação da ordem reduz o efeito da posição, mas a JVM, a cache e a carga do computador podem influenciar os tempos. Não é possível atribuir a diferença à hibernação. A replicação favorece a compressão e preserva o número de grupos. Estes resultados descrevem apenas a agregação local medida e não permitem prever a duração do pipeline completo ou o desempenho num cluster.

## Validação e apoio de IA

ChatGPT (OpenAI) apoiou o desenho experimental, o código, a revisão da medição, a análise dos registos e a figura. O grupo executou o programa no Spark do projeto. As medianas foram recalculadas a partir dos tempos das rondas e comparadas com os resumos do programa. Diferenças até um microssegundo podem resultar do arredondamento dos tempos apresentados.

## Revisão de 20/12/2026 — ensaio preliminar e correção

O primeiro ensaio sobre E-REDES (00:40:02 UTC, commit de partida 0833709, script 1658a3861023e768aa65924dab8b4a102b219dea) produziu a evidência 17_benchmark_energia_15263_29862.txt. O container reportou Spark 3.5.5, Python 3.10.16, OpenJDK 17.0.14, Intel Core Ultra 9 275HX, 24 processadores visíveis e 16 073 688 KiB de memória visível. O Spark usou dois threads locais. Os limites de CPU e memória do cgroup consultado figuravam como max.

| Volume | Linhas preparadas | Bytes Parquet | Mínimo (ms) | Mediana comunicada (ms) | Máximo (ms) |
|---|---:|---:|---:|---:|---:|
| 1× | 16 680 | 163 045 | 23,425 | 28,032 | 42,009 |
| 5× | 83 400 | 751 998 | 27,146 | 30,060 | 31,117 |
| 10× | 166 800 | 1 482 551 | 26,782 | 29,329 | 32,426 |

As medianas subiram cerca de 7,2% e 4,6% face à referência. Os intervalos sobrepõem-se. Este ensaio é preliminar e deve ser excluído da comparação final. A versão inicial reutilizava o mesmo DataFrame agregado nas ações collect() após o aquecimento. A validação das somas confirmou os valores, mas não garantiu que o Spark voltasse a processar os ficheiros em cada ação.

Num teste de controlo independente com dados sintéticos em Spark 3.5.5, a soma de Input Metrics / Records Read nos eventos SparkListenerTaskEnd foi zero nos 18 jobs cronometrados da versão inicial. O comportamento é compatível com a reutilização das saídas de shuffle. O primeiro log do grupo não registou esta métrica, pelo que a ocorrência local não pode ser verificada retroativamente.

Com apoio de ChatGPT, a versão 2 passou a construir a agregação em cada chamada, a preparar o plano antes do cronómetro e a verificar depois o número de linhas emitidas pelo operador de leitura. O acesso às métricas internas da JVM está orientado para Spark clássico 3.5.5 com AQE desligado. A execução falha se a contagem divergir. No ensaio sintético da versão 2, os eventos Spark confirmaram 18 leituras com os volumes previstos. A cache do sistema operativo continua possível. A métrica scanned indica linhas processadas e não comprova leitura física do disco.

Para a análise final, usar resultados sobre E-REDES identificados por BD17 v2 fresh aggregation, com seis ocorrências de cada valor scanned=16680, scanned=83400 e scanned=166800 e com BD17 SUCCESS. Guardar as novas evidências separadas do ensaio preliminar.
