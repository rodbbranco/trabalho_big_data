# Auditoria à entrega integrada

> **Atualização de 20/12/2026** — Ver [fecho técnico](17_fecho_tecnico.md) para a persistência após oito reinícios, a validação do filtro em 2021 e 2025, os 18 distritos, a publicação dos painéis e a autenticação MongoDB. O documento abaixo preserva o estado da revisão inicial.

Base de análise em 20/12/2026 — branch 20261218_V2, commit 43dbf77f9080d2434b08cc5af89f07977ed66d8e. Conferência com o enunciado da Parte I (§§4.2–4.3) e o enunciado v2 da Parte II (§§4–9). A avaliação distingue evidências de execução do grupo, verificações locais e testes que dependem do Docker de destino.

| Requisito | Evidência verificada | Decisão ou ação |
|---|---|---|
| Parte I · problema, fontes e metadados | [Relatório I](../../docs/relatorio/Relatorio.md), §§1–3 e [fontes](../../docs/fontes) | Manter atribuição e datas. Licença específica da PORDATA por determinar. Não declarar uma licença comum às três fontes. |
| Ingestão e armazenamento | [Registos](../../docs/evidencias) das três fontes e integração SQL | Preservar RAW, Parquet e catálogo. Confirmar acesso dos colegas ao release privado dados-open-meteo-v1 ou recolher pela API. |
| NoSQL, partições e consistência | MongoDB com 1 390 documentos, índices e demonstração de escrita e consulta. Relatório I §§5.7 e 7 | Rever a credencial anterior e testar autenticação. Um serviço parado não invalida a evidência histórica. |
| CP4 · processamento | [01](01_pipeline_batch.md) e log 01, linhas 459, 854, 1230, 1231–1391 e 2814–2816 | Três fontes, dois joins, três métricas, validação antes e depois da escrita. Plano interpretado no [relatório integrado](14_relatorio_integrado.md). |
| CP5 · eventos | [06](06_structured_streaming_gold.md) e consultas 10 e 13 | Produtor periódico, tópico, janela de um minuto, watermark de dois minutos, Iceberg e Trino. Não prometer execução permanente nem entrega exatamente uma vez. |
| CP5 · reprodução | Cinco ficheiros Compose, configurações e [README](../../readme.md) | Fixar os dois latest com os digests locais. Confirmar nova instalação. Redpanda, Trino, Spark, REST, MongoDB, PostgreSQL e Superset já indicam versões. A tag MongoDB 8.0 permite atualizações de correção. |
| CP6 · qualidade | [13](13_qualidade_privacidade_rastreabilidade.md) e [validação 16](evidencias/16_validacao_dashboard_gold_20261220.txt) | Contagens por fonte, regras de rejeição, ausência de falhas na execução de referência, análise de apagamento e risco de inferência. |
| CP7 · exploração | [07](07_analytics_gold.md), SQL e [exportação](../../src/analytics/superset/dashboard_energia_portugal_2021_2025.zip) | Três questões respondidas. A exportação contém seis gráficos. O §4.5 pede 3–5. A [revisão posterior](16_aceitacao_tecnica.md) separou os gráficos 1, 2, 3, 5 e 6 do gráfico 4. A exportação original foi preservada. |
| Desempenho | [12](12_benchmark_energia.md) e registos 17 | 36 ações verificadas em duas execuções v2. Excluir o ensaio preliminar. |
| Relatório, diagrama e IA | [Síntese e diagrama](14_relatorio_integrado.md) e secção abaixo | Rever com os três elementos, integrar na versão de entrega e preparar a defesa individual. |

## Divergências e correções

- Os CSV históricos V1 e V2 têm 306 632 linhas cada, incluindo 37 733 de 2026. A ingestão da API já filtra 2021–2025. Não misturar o total dos ficheiros com o do período. O teste offline leu ambos por posição devido aos cabeçalhos repetidos da V2. Todas as 16 680 chaves mensais e os respetivos totais coincidiram. Os dois CSV derivam da mesma fonte.
- A variação de 2021 a 2025 é 7,844824% antes do arredondamento. Os totais anuais em kWh foram usados para evitar arredondar duas vezes.
- Os cinco SQL virtuais coincidem com o ZIP após normalizar comentários e espaços. Os comentários dos SQL 04 e 06 passam a usar os nomes exportados. O filtro Ano tem valor inicial 2025 e âmbito nos IDs 8, 7 e 6, correspondentes aos gráficos 2, 5 e 6. Confirmar de novo pelos títulos depois da importação. O gráfico 4 usa PT1M. A descrição do filtro deve mencionar também o Top 10.
- O guia docs/transformacao.md organiza os passos atuais. Usar o README integrado para executar esta revisão. A ficha prática dos colegas será atualizada depois do teste de reprodução.
- Os comandos do README partem de uma sessão CMD na raiz. Os nomes de rede e caminhos pessoais dos logs são exemplos históricos. Não criar volumes paralelos para recuperar uma instalação existente.

## Segurança e passos de aceitação

Não foi encontrado um ficheiro .env real na árvore entregue. A ligação Trino exportada não contém palavra-passe. A referência a password na migração Superset descreve a criação de um campo. Os valores any do S3 são valores de laboratório. Não ativam controlo de acessos. O catálogo usa o utilizador root para o volume de laboratório. Não expor estes serviços fora do ambiente controlado.

O Compose e os clientes MongoDB incluíam uma palavra-passe predefinida. A correção remove esse valor e passa a exigir configuração local. A alteração não elimina a credencial de commits anteriores nem atualiza a conta de um volume existente. Se estiver em uso, iniciar o serviço existente, autenticar-se no banco admin com o utilizador autorizado, alterar a palavra-passe interativamente e alinhar o ficheiro local. Não publicar os valores, as saídas completas de docker inspect ou o conteúdo dos ficheiros .env. Rever os caminhos pessoais dos logs antes de divulgação pública.

Para verificar sem alterar as coleções, com MongoDB disponível e o cliente instalado, executar em CMD na raiz:

~~~cmd
python -c "import sys; sys.path.insert(0,'src/nosql'); from mongo_config import mongo_uri; from pymongo import MongoClient; print(MongoClient(mongo_uri(),serverSelectionTimeoutMS=5000).energia.open_meteo_raw.count_documents({}))"
~~~

Esperam-se 1 390 documentos na instalação de referência. Na máquina do segundo elemento, validar ainda os cinco Compose, o acesso ao snapshot, a execução Gold, o incremento de eventos e a importação Superset. Registar o commit, recursos e resultados. Preservar os volumes existentes. A auditoria do ZIP não contém o histórico integral de Git nem demonstra uma instalação limpa.

## Declaração de utilização de IA para revisão do grupo

Na Parte II, o grupo utilizou ChatGPT, da OpenAI, no apoio à programação PySpark, produção de eventos, consultas Trino, configuração do Superset, diagnóstico de erros, documentação e análise do desempenho. A ferramenta apoiou também a comparação entre os dois enunciados, o repositório, os logs e os resultados calculados. Cada elemento deverá confirmar e acrescentar eventuais utilizações próprias, incluindo na Parte I.

O grupo executou os componentes no ambiente Docker e confrontou as contagens do Spark com consultas Trino. Entre as correções documentadas contam-se o uso do volume gravável de checkpoints, a resolução da vista temporária na sessão do microbatch e a reconstrução da agregação em cada ação medida. O benchmark inicial devolvia totais válidos sem garantir uma leitura integral em cada ronda. A v2 passou a verificar o contador de leitura e foi executada duas vezes com os dados do projeto. A revisão estática não substitui os ensaios locais das configurações agora alteradas.
