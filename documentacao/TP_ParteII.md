# Ficha prática — Projeto Integrado de Big Data: Parte II
**Caso de estudo:** Consumo de energia elétrica em Portugal (2021–2025)  
**Entrega:** 5 de janeiro de 2027  
**Guia de implementação (alinhado com enunciado v2)**


## 1. Identificação da ficha prática

Unidade curricular: Big Data | Mestrado em Informática Aplicada | Ano letivo 2026/2027

Projeto: Consumo de energia elétrica em Portugal (2021–2025) | Grupo: 3 estudantes | Entrega: 5 de janeiro de 2027

Documento de trabalho do grupo, elaborado a partir do Enunciado oficial da Parte II (v2), do CP0_2026 e da demonstração Big Data Demo. Não substitui o enunciado do docente; transforma os requisitos num roteiro operacional.


### Objetivo geral

Evoluir a solução da Parte I para um projeto integrado que combine processamento batch com PySpark, um fluxo simples de eventos Kafka/Redpanda + Spark Structured Streaming, persistência de resultados no SeaweedFS, consultas SQL, visualização, qualidade, segurança e uma experiência de desempenho. A solução deverá ser explicável e reproduzível por qualquer elemento do grupo.


### Resultados de aprendizagem

- Ler e transformar tabelas Iceberg/Parquet com DataFrames PySpark; realizar joins, aggregations e analisar explain().
- Publicar eventos sintéticos num tópico Kafka/Redpanda e processá-los com janelas temporais e watermark.
- Persistir resultados Gold e resultados do streaming em armazenamento S3 e disponibilizá-los no Trino.
- Criar um dashboard em Apache Superset e uma página simples de demonstração dos resultados/execuções.
- Aplicar e demonstrar regras automáticas de qualidade, segurança básica, rastreabilidade e reflexão ética.
- Medir e comparar a mesma operação em datasets 1×, 5× e 10×, interpretar gargalos e defender opções técnicas.

### Como utilizar esta ficha

Executar as atividades sequencialmente. Cada etapa inclui: trabalho a realizar, verificação do funcionamento, evidências a conservar e critério de conclusão. Os caminhos propostos para a Parte II são sugestões de organização a criar; não devem ser considerados ficheiros já existentes. Os valores de referência da Parte I foram obtidos em testes anteriores e devem ser reconfirmados no ambiente atual.

> Convenção: [OBRIGATÓRIO] = exigência escrita da Parte II; [DEMONSTRAÇÃO] = funcionalidade adicional da página referida na aula; [OPCIONAL] = extensão não necessária para cumprir o enunciado.


## 2. Estado de partida e limites do trabalho


### 2.1. Componentes que vamos reutilizar

| Componente | Estado de referência (Parte I) | Ação na Parte II |
|---|---|---|
| E-REDES | 16 680 registos município/mês; tabela Iceberg | Ler e cruzar; não repetir ingestão |
| Open-Meteo | 507 628 registos diários; 16 680 mensais | Usar clima_mensal nos joins |
| PORDATA | 1 390 linhas; população anual | Usar população por município/ano |
| SeaweedFS | Buckets raw, curated e analytics | Preservar os volumes e criar saídas Gold/streaming |
| Spark / Iceberg / Trino | Containers e consultas demonstrados | Reutilizar processamento e catálogo existentes |
| MongoDB | 1 390 documentos Open-Meteo; operações validadas | Manter como componente NoSQL da Parte I |

> Na Parte I, a consulta de integração devolveu 16 680 registos, 16 680 chaves únicas e zero correspondências em falta para clima e população. Isto não equivale a um pipeline PySpark com persistência Gold: esse é um dos novos requisitos.


### 2.2. Arquitetura-alvo

FLUXO BATCH: Iceberg/Parquet (E-REDES + Open-Meteo + PORDATA) → PySpark (validação + join + agregações) → SeaweedFS / analytics Gold (preferencialmente Iceberg) → Trino → Superset.

FLUXO STREAMING: Produtor Python (evento sintético de consumo municipal) → Redpanda/Kafka (1 tópico) → Spark Structured Streaming (event time + watermark + janela) → SeaweedFS (Parquet/Iceberg) → registo consultável no Trino → dashboard.

CAMADA DEMO: pequena página web que apresenta indicadores reais e estado dos jobs; pode encaminhar para o Superset. A página é uma melhoria de apresentação inspirada na aula prática, não substituindo por si só o dashboard exigido no enunciado escrito.


### 2.3. Requisitos mínimos e evidências

| CP / domínio | Obrigatório | Evidência principal |
|---|---|---|
| CP4 – Batch | Leitura + limpeza + join ≥2 fontes + ≥2 métricas + Gold + explain() | Log Spark, plano explain, tabela Gold e contagens |
| CP5 – Streaming | 1 produtor, 1 tópico, Structured Streaming, janela, watermark e armazenamento | Mensagens, logs Spark, Parquet/Iceberg, consulta SQL |
| CP5 – Ambiente | Docker Compose, imagens versionadas, .env.example e README | Compose config, .gitignore, teste reprodução |
| CP6 – Qualidade | ≥3 regras automáticas, válidos/inválidos, tratamento | Relatório JSON/CSV + casos rejeitados |
| CP6 – Segurança | Análise de dados pessoais, proteção, eliminação histórica e ética | Secção técnica fundamentada + configuração |
| CP7 – Exploração | ≥3 perguntas SQL no Trino e Superset com 3–5 visualizações | SQL de resultados, capturas e interpretação |
| Desempenho | Mesma operação com 1×, 5× e 10× | Tabela de medidas + gráfico + gargalos |
| Entrega | Projeto I+II, README, relatório, evidências e declaração IA | Commit Git e revisão cruzada |


## 3. Atividade 0 — Preparação do repositório e do ambiente


### 0.1. Verificar a versão e criar uma branch específica [OBRIGATÓRIO]

1. Na pasta do projeto no Windows, confirmar a branch atual e que não existem ficheiros por guardar.
```text
git status -sb
git log -1 --oneline
```

1. Sincronizar com a equipa antes de avançar. Se estiver em main e a árvore estiver limpa, criar uma nova branch de trabalho; ajustar o nome em articulação com os colegas.
```text
git switch main
git pull --ff-only origin main
git switch -c 20261218_parte_II
```

1. Registar a versão base do projeto e abrir um registo de trabalho da Parte II.
- [ ] A0.1 — A branch da Parte II existe e o commit base está registado. Não alterar diretamente o main.

### 0.2. Verificar volumes, redes e serviços sem alterações destrutivas

```text
docker ps -a
docker volume ls
docker network ls
```

Conferir os containers existentes: energy-seaweedfs, energia-analytics-iceberg-rest-1, energia-analytics-spark-iceberg-1, energia-analytics-trino-1 e energy-mongodb. Antes de adicionar Redpanda ou Superset, confirmar portas, redes e volumes. Guardar a saída dos comandos.

> Nunca executar docker compose down -v, docker volume prune, docker system prune -a ou scripts de reset da demo sobre o ambiente da Parte I. Os containers novos da Parte II devem ligar-se à rede correta, sem recriar o SeaweedFS.


### 0.3. Criar uma estrutura mínima de trabalho

```text
src/parte_II/batch/                 (a criar)
src/parte_II/streaming/             (a criar)
src/parte_II/quality/               (a criar)
src/parte_II/web/                   (a criar, demo)
src/analytics/sql/                  (reutilizar)
documentacao/parte_II/evidencias/   (a criar)
documentacao/parte_II/diario.md     (a criar)
```

1. Criar .env.example e confirmar .env no .gitignore; documentar nomes de variáveis, sem publicar segredos.
1. Fixar versões das imagens Docker e criar compose adicional, sem substituir cegamente a configuração da Parte I.
1. Adicionar ao diário: objetivo, autoria, ficheiros, decisão técnica, testes, evidência, problemas e utilização de IA.
- [ ] A0.2 — O projeto atual está preservado; existe um plano de nomes/portas/redes, branch e estrutura de evidências.

## 4. Atividade 1 — Pipeline batch PySpark e Gold [OBRIGATÓRIO]


### 1.1. Definir o objetivo analítico e o esquema final

Questão base: como evoluiu o consumo elétrico dos municípios portugueses entre 2021 e 2025, e como se relaciona com temperatura e população? Definir granularidade final de um registo por (concelho_cod, ano, mes).

| Campo Gold sugerido | Origem / transformação | Utilização |
|---|---|---|
| concelho_cod, concelho_nome | E-REDES | Identificador e dimensão territorial |
| ano, mes | E-REDES / chave temporal | Filtros e séries temporais |
| consumo_kwh | E-REDES curated | Métrica base |
| temp_media_c | Open-Meteo clima_mensal | Análise de temperatura |
| populacao | PORDATA populacao_anual | Normalização per capita |
| consumo_kwh_habitante | consumo_kwh / populacao | Indicador 1 |
| consumo_mwh, consumo_twh | conversões de unidade | Indicador 2/visualização |
| run_id, data_processamento | gerados pelo pipeline | Rastreabilidade |


### 1.2. Ler os dados e realizar as transformações

1. Criar um job proposto src/parte_II/batch/energia_gold.py, com função main() e funções pequenas para leitura, qualidade, integração, métricas e escrita.
1. Ler preferencialmente as tabelas Iceberg existentes no catálogo Spark energia: e_redes.consumo_mensal_2021_2025, open_meteo.clima_mensal e pordata.populacao_anual.
1. Selecionar apenas as colunas necessárias; normalizar tipos e códigos de município; verificar valores nulos e chaves duplicadas antes dos joins.
1. Fazer join de E-REDES com Open-Meteo usando (concelho_cod, ano, mes), e com PORDATA usando (concelho_cod, ano).
1. Aplicar uma política explícita para linhas sem correspondência; conservar o número por motivo e isolar rejeitados quando aplicável.
1. Calcular pelo menos dois indicadores e produzir uma tabela Gold mensal e, idealmente, uma Gold anual agregada.
1. Guardar na zona analytics do SeaweedFS, preferencialmente em tabelas Iceberg separadas do catálogo existente; usar append/overwrite apenas com estratégia explícita de idempotência.
```text
Exemplo de nomes propostos (AINDA A CRIAR):
energia.analytics.consumo_clima_populacao_mensal
energia.analytics.resumo_nacional_anual
```


### 1.3. Analisar um plano de execução explain()

1. Executar explain("formatted") sobre o DataFrame com o join/agregação e guardar a saída num ficheiro de evidência.
1. Identificar um operador significativo: Exchange (shuffle), SortMergeJoin, BroadcastHashJoin, Filter ou Project.
1. Explicar, em 3–5 frases, por que existe esse operador e qual o impacto possível em memória, rede ou CPU.
> Não é obrigatório otimizar o Spark a fundo. O professor pede compreensão de pelo menos um plano, não tuning avançado.


### 1.4. Validação e evidência

- [ ] A1.1 — Pipeline executa com código 0, escreve Gold no SeaweedFS e expõe os resultados ao Trino.
- [ ] A1.2 — Verificar o número de linhas, ausência de duplicados e reconciliação de consumos com a origem.
- [ ] A1.3 — Conservar: log de execução, explain(), contagens, esquema Gold, consulta Trino e captura S3.

## 5. Atividade 2 — Qualidade de dados integrada [OBRIGATÓRIO]


### 2.1. Implementar pelo menos três regras automáticas

| ID | Regra recomendada | Falha / ação |
|---|---|---|
| Q1 | Campos obrigatórios: concelho_cod, ano, mes, consumo_kwh | Rejeitar/isolar e contar |
| Q2 | Unicidade da chave (concelho_cod, ano, mes) | Isolar duplicados; não contar duas vezes |
| Q3 | Domínio temporal: anos 2021–2025, meses 1–12 | Rejeitar e identificar causa |
| Q4 | População anual positiva e correspondência obrigatória | Isolar linhas sem base per capita |
| Q5 | Clima mensal com n_dias adequado / valor plausível | Assinalar e validar com a fonte |

Implementar no mínimo Q1–Q3; Q4–Q5 acrescentam qualidade ao projeto. Cada regra deve produzir total_validos, total_invalidos, motivo, ação aplicada e identificação da execução. É aceitável obter zero inválidos nos dados reais; criar casos de teste controlados para provar que as regras detetam erros, sem contaminar as tabelas originais.

> Importante no domínio E-REDES: algumas leituras RAW negativas podem representar correções/ajustes. Não as classificar automaticamente como dados errados. Validar o sinal segundo a semântica da fonte; distinguir a RAW da métrica agregada Gold.


### 2.2. Isolar e registar falhas

1. Guardar resultados das regras numa saída estruturada (ex.: analytics/quality/run_id=.../validacoes.json).
1. Guardar registos rejeitados em área própria (ex.: analytics/quality/rejected/), indicando o motivo de rejeição.
1. Confirmar: total de entrada = válidos + inválidos distintos; a soma dos erros por regra pode ser superior ao nº de linhas inválidas.
- [ ] A2 — Três regras com contagens, tratamento demonstrado e ficheiros de evidência persistidos.

## 6. Atividade 3 — Produtor de eventos e tópico Kafka/Redpanda [OBRIGATÓRIO]


### 3.1. Definir um evento coerente com o domínio

Proposta: leitura municipal sintética agregada de energia elétrica. Não apresentar os eventos como leituras reais E-REDES. Um produtor Python publica periodicamente eventos num único tópico, por exemplo energia-consumo-eventos.

```text
{
  "event_id": "evt-000001",
  "concelho_cod": "1106",
  "event_time": "2026-12-18T21:00:00Z",
  "consumo_kwh": 125.4,
  "origem": "simulado"
}
```

1. Adicionar Redpanda ou Kafka por um Compose específico da Parte II; definir versão fixa, porta interna e volume persistente quando necessário.
1. Confirmar conectividade com o container Spark e com o produtor. Criar um tópico com nome documentado; uma partição chega ao mínimo, podendo usar mais se houver justificação.
1. Criar src/parte_II/streaming/produtor_eventos.py com uma seed configurável, número de eventos e intervalo entre publicações.
1. Publicar, por exemplo, 30–100 eventos de demonstração e consultar o tópico com ferramenta do broker.
- [ ] A3 — Produtor publica JSON válido e o tópico recebe eventos com identificação e timestamps. Guardar logs e uma amostra anonimizada/sintética.

## 7. Atividade 4 — Spark Structured Streaming [OBRIGATÓRIO]


### 4.1. Ler e transformar eventos

1. Criar src/parte_II/streaming/energia_streaming.py. Ler o tópico via formato kafka e definir um schema JSON explícito.
1. Converter event_time para timestamp UTC, consumo_kwh para tipo numérico e filtrar mensagens sem identificador, timestamp ou valor válido.
1. Aplicar watermark (por exemplo 30 segundos) e janela tumbling (por exemplo 1 minuto), agrupada por código de município.
1. Calcular total_kwh, numero_eventos e, se útil, média_kwh por janela. Documentar o uso de event time e como o watermark controla o tratamento de atrasos.
1. Persistir o resultado agregado no SeaweedFS em Parquet e/ou Iceberg. Configurar checkpoint persistente e um comportamento claro para reexecuções.
1. Disponibilizar resultados ao Trino: se gravar Parquet solto, criar um passo de registo/consolidação para uma tabela Iceberg consultável; não presumir que o Trino consulta qualquer pasta S3 automaticamente.

### 4.2. Demonstrar os efeitos da janela e do watermark

1. Enviar eventos com instantes sucessivos, incluindo alguns atrasados de propósito. Verificar a atribuição correta à janela.
1. Gerar novos timestamps suficientemente posteriores para permitir a conclusão das janelas; em output append as janelas só se tornam visíveis quando o watermark avança.
1. Comparar contagem de eventos enviados, aceites, inválidos e atrasados, com cautela quanto à semântica de entrega.
1. Parar e reiniciar o streaming preservando o checkpoint. Demonstrar que não são republicados resultados já finalizados por simples reinício, ou documentar limitações/idempotência efetivamente observadas.
- [ ] A4 — Um tópico, uma aplicação Structured Streaming, uma janela + watermark e resultados persistidos/consultáveis. Evidência de checkpoint e execução.

## 8. Atividade 5 — Trino, questões analíticas e Superset [OBRIGATÓRIO]


### 5.1. Consultar Gold e streaming através do Trino

1. Confirmar SHOW SCHEMAS / SHOW TABLES do catálogo iceberg. Verificar as tabelas Gold e de eventos agregados.
1. Escrever no mínimo três questões analíticas (e respetivo SQL) que respondam ao problema do projeto.
| Questão | Consulta/resultado esperado |
|---|---|
| A. Evolução temporal | Consumo TWh por ano, 2021–2025; tendência e taxas de crescimento |
| B. Comparação territorial | Top/bottom municípios por consumo por habitante num ano selecionado |
| C. Temperatura e consumo | Agregação por município/mês ou faixas de temperatura; discutir relação sem causalidade |
| D. Streaming (extra) | Consumo simulado por janela temporal e município; volume de eventos |


### 5.2. Criar um dashboard em Apache Superset

1. Adicionar Superset à arquitetura, com ligação funcional ao Trino e às tabelas Gold. Usar persistência da base interna do Superset e não guardar palavras-passe reais no Git.
1. Criar um dashboard com 3 a 5 visualizações; sugestão: consumo nacional anual; consumo por habitante; municípios de maior consumo; consumo vs. temperatura; eventos sintéticos por janela.
1. Criar títulos, unidades corretas e filtros úteis (ano e município). Assinalar explicitamente que o streaming é sintético.
1. Capturar evidência do dashboard e registar a consulta/resultado que sustenta cada gráfico.
- [ ] A5 — Pelo menos 3 questões respondidas em SQL e um dashboard Superset com 3–5 visualizações ligadas aos dados persistidos.

## 9. Atividade 6 — Página web de demonstração [OBJETIVO DA EQUIPA]

A demonstração do professor inclui uma página Resultados e outra Operação/Observabilidade. Para reproduzir essa experiência no nosso domínio, propomos um frontend simples (por exemplo FastAPI + HTML/CSS/JavaScript), sem o confundir com o requisito formal de dashboard Superset. Não é necessário implementar um sistema empresarial.


### 6.1. Página «Resultados»

- Cards de consumo elétrico nacional, municípios cobertos, consumo por habitante e última execução batch.
- Gráficos ligados às consultas Trino; ligação/abertura do dashboard oficial no Superset.
- Tabela ou gráfico das últimas janelas de eventos sintéticos recebidos.
- Resumo de qualidade: linhas válidas/inválidas, última validação e principais motivos.

### 6.2. Página «Operação e observabilidade»

- Estado dos serviços (SeaweedFS, Iceberg, Spark, Trino, MongoDB, broker, Superset) com checks reais.
- Controlos para iniciar uma demo de eventos e, eventualmente, um batch controlado; nunca executar comandos arbitrários.
- Logs das últimas execuções, acesso ao explain() e à tabela 1×/5×/10×.
- Indicadores de eventos produzidos/processados, atraso e hora da última atualização.

### 6.3. Regras de implementação segura

1. Separar backend/API e frontend; expor apenas endpoints específicos e de leitura por defeito.
1. Para ações, validar parâmetros, bloquear execuções concorrentes e registar todas as operações; não aceitar comandos shell enviados pelo navegador.
1. Prever mensagens claras se os serviços estiverem parados; não fabricar métricas ou marcar serviços como healthy sem consulta real.
1. Testar os cenários «sem dados», «erro de ligação», «batch bem-sucedido», «streaming ativo» e «streaming parado».
- [ ] A6 — Página acessível localmente, ligada a dados verdadeiros e capaz de orientar uma demonstração de 5–10 minutos.

## 10. Atividade 7 — Segurança, privacidade, ética e lineage [OBRIGATÓRIO]


### 7.1. Análise dos dados e medidas técnicas

1. Classificar as fontes por nível de sensibilidade. Os dados municipais agregados são, em regra, menos sensíveis do que dados pessoais individualizados; não assumir ausência absoluta de risco sem avaliar os atributos e a granularidade.
1. Aplicar minimização: publicar nas saídas Gold apenas os campos necessários; não colocar credenciais, tokens ou dados pessoais no código ou nos exemplos.
1. Garantir que .env está ignorado pelo Git, que .env.example contém apenas valores fictícios e que as portas são expostas apenas quando necessárias.
1. Registar origem, data de captura, transformações, job, run_id e destino para demonstrar rastreabilidade.

### 7.2. Procedimento conceptual para apagamento

Descrever como localizar e eliminar um dado pessoal se vier a ser introduzido numa fonte: identificar dados no raw, curated, Gold, MongoDB, tópicos, checkpoints, logs, backups e réplicas; restringir o acesso; aplicar eliminação conforme política e base legal; tratar snapshots históricos e ficheiros órfãos do Iceberg; validar e auditar. Não executar operações de eliminação reais no projeto para demonstrar apenas o conceito.


### 7.3. Discussão ética

Exemplos pertinentes: leituras de energia municipal podem refletir correções técnicas; temperaturas de centroides podem não representar microclimas; comparar consumos absolutos ignora dimensão populacional e estrutura económica; correlação temperatura-consumo não demonstra causalidade; eventos sintéticos não são observações reais.

- [ ] A7 — Secção de segurança/privacidade/ética documentada e medidas básicas efetivamente aplicadas e verificadas.

## 11. Atividade 8 — Experiência de desempenho 1×, 5× e 10× [OBRIGATÓRIO]


### 8.1. Preparar conjuntos comparáveis

Partir de uma base mensal de 16 680 registos, se esse for o conjunto de referência escolhido. Gerar cópias sintéticas controladas com chaves técnicas exclusivas para evitar falsos duplicados; conservar as medidas num diretório separado sem alterar a Gold oficial.

| Escala | N.º de linhas teórico | Nota |
|---|---|---|
| 1× | 16 680 | Volume de referência |
| 5× | 83 400 | Ampliação sintética com identificadores controlados |
| 10× | 166 800 | Mesma estrutura e mesma lógica do teste |


### 8.2. Medir a mesma operação

1. Usar exatamente o mesmo job/operação em cada escala: leitura + transformação/agrupamento + ação de materialização. Definir o que o cronómetro inclui.
1. Registar linhas, bytes, duração, versões, CPU/RAM atribuídas, partições e número de repetições.
1. Usar, se possível, um aquecimento e mais do que uma repetição por escala; calcular mediana para reduzir ruído.
1. Comparar tempo observado com fator 5 e fator 10. Justificar efeitos do shuffle, arranque de jobs, caching, disco, S3 ou limitações de memória.
- [ ] A8 — Uma tabela e um gráfico 1×/5×/10×, com interpretação fundamentada e método reproduzível.

## 12. Atividade 9 — Integração e testes ponta a ponta [OBRIGATÓRIO]


### 9.1. Cenário de teste final

1. Partir de um ambiente conhecido, com os dados e volumes persistentes da Parte I intactos.
1. Verificar serviços → executar batch → confirmar qualidade → consultar Gold → iniciar produtor/broker/streaming → confirmar janelas e persistência → consultar eventos em Trino → abrir Superset e página demo.
1. Executar a experiência 1×/5×/10× e repetir o teste de arranque/reinício controlado de streaming.
1. Confirmar que outra pessoa consegue repetir os passos apenas com o README e .env.example.

### 9.2. Registo de evidências sugerido

```text
documentacao/parte_II/evidencias/
  01_compose_status.txt
  02_batch_spark_log.txt
  03_batch_explain.txt
  04_quality_results.json
  05_kafka_topic_e_eventos.txt
  06_streaming_log.txt
  07_s3_gold_streaming.txt
  08_trino_questoes_analiticas.txt
  09_dashboard_superset.png
  10_web_demo.png
  11_desempenho_1x_5x_10x.csv
  12_testes_reproducao.txt
```

- [ ] A9 — Cada requisito obrigatório tem pelo menos uma prova verificável; logs e capturas correspondem a execuções reais.

## 13. Atividade 10 — Relatório, README e entrega [OBRIGATÓRIO]


### 10.1. Estrutura sugerida do relatório final consolidado

- 1. Introdução, problema e objetivos; fontes e questões analíticas (Parte I atualizada).
- 2. Arquitetura final com dois pipelines distintos (batch e streaming), fluxos e decisões.
- 3. Dados e transformação PySpark; indicadores Gold; qualidade; explain().
- 4. Eventos sintéticos, tópico, schema, watermark, janelas, checkpoint e persistência.
- 5. Consultas SQL, dashboard Superset e interpretação; página demo como extensão.
- 6. Segurança, privacidade, ética, lineage e procedimento de apagamento.
- 7. Desempenho 1×/5×/10×, ambiente, tabela/gráfico e discussão de gargalos.
- 8. Reprodutibilidade, testes, limitações, trabalho de grupo, IA e referências.

### 10.2. README e controlo de versões

1. Atualizar README.md com pré-requisitos, versões, portas, .env.example, ordem de arranque e comandos de execução do batch, streaming e consultas.
1. Explicar como consultar Trino, abrir Superset e página web, executar testes e preservar volumes.
1. Adicionar uma secção de diagnóstico: broker não disponível, catálogo Iceberg inacessível, janela sem resultados, conflitos de portas, credenciais S3 e perfis Docker.
1. Incluir declaração concreta da IA usada: ferramenta, finalidade, ficheiro afetado, testes, correções de recomendações inadequadas e revisão humana.
1. Executar git status, git diff e rever dados/confidenciais/capturas. Só depois fazer commit na branch, push e pull request para revisão do grupo.

### 10.3. Critérios de aceitação — checklist final

- [ ] Batch PySpark executado, explicado e persistido em Gold; pelo menos dois indicadores.
- [ ] Plano explain() recolhido e interpretado.
- [ ] Produtor, tópico e Structured Streaming com janela + watermark validados.
- [ ] Resultados streaming escritos no SeaweedFS e consultáveis.
- [ ] No mínimo três regras de qualidade com válidos/inválidos e tratamento.
- [ ] Análise de privacidade, medidas aplicadas, apagamento histórico e risco ético.
- [ ] Pelo menos três perguntas SQL respondidas no Trino.
- [ ] Dashboard Superset com 3–5 visualizações e interpretação.
- [ ] Experiência desempenho 1×/5×/10× com números e limitações.
- [ ] Página web demonstrativa funcional (objetivo adicional alinhado com aula).
- [ ] Compose versionado, .env.example, README reproduzível, evidências, relatório consolidado e IA declarada.

## 14. Organização do grupo e guião de defesa


### Divisão sugerida (sem compartimentar o conhecimento)

| Responsável | Trabalho prioritário | Revisão cruzada |
|---|---|---|
| Elemento A | Pipeline batch, qualidade e tabela Gold | Rever streaming e SQL |
| Elemento B | Broker, produtor, Structured Streaming e persistência | Rever batch/explain |
| Elemento C | Trino, Superset, página demo e desempenho | Rever integração e segurança |

Todos devem participar nos testes de ponta a ponta, na revisão do relatório e na defesa. Antes de finalizar, cada elemento deve executar uma demonstração curta e conseguir alterar um parâmetro, explicar um operador do explain(), justificar watermark, diferenciar RAW/CURATED/Gold e comentar as limitações dos resultados.


### Questões de preparação para a defesa

- Porque é necessário um job PySpark se já existe uma consulta SQL de integração no Trino?
- Qual é a chave de junção entre E-REDES, Open-Meteo e PORDATA e porque não usar apenas ano?
- O que significa Exchange no plano Spark?
- Porque não são reais os eventos do produtor e o que representa o consumo_kwh?
- Como trabalham as janelas e o watermark, e quando aparecem os resultados em append mode?
- Qual é a diferença entre guardar Parquet em S3 e disponibilizar uma tabela no Trino?
- Porque é perigoso apagar um registo apenas na versão atual do Iceberg?
- O teste 1×/5×/10× demonstra escalabilidade horizontal? Porquê?

## 15. Critérios de prioridade e sequência sugerida

| Prioridade | Execução | Razão |
|---|---|---|
| P0 | Branch, infraestrutura, env e preservar volumes | Evita perdas e conflitos |
| P1 | Batch PySpark + qualidade + Gold + explain | Base para os dados analíticos |
| P2 | Redpanda + produtor + Structured Streaming | Maior componente nova |
| P3 | Persistência e consultas de streaming no Trino | Fecha integração de ponta a ponta |
| P4 | Dashboard Superset e 3 perguntas SQL | Cumpre exploração e comunicação |
| P5 | Desempenho e medidas de segurança/ética | Fecha evidências obrigatórias |
| P6 | Página demo, relatório, testes e entrega | Apresentação e consolidação |

> Airflow é opcional; Kubernetes e otimização Spark avançada não são exigidos. A página web é uma melhoria de apresentação pedida oralmente segundo o grupo, e o dashboard Superset continua a ser a via de referência formal do enunciado.


## 16. Fontes de referência e âmbito

- Enunciado_BigData_Parte_II_v2_2026_27.pdf — secções 1–11, com prazo de 5/01/2027.
- CP0_2026.pdf — objetivos e conteúdos CP4–CP7, stack tecnológica e regras de uso de IA.
- Big Data Demo.7z — exemplos de batch_job.py, streaming_job.py, página Resultados e Operação, guia de demonstração e matriz de cobertura.
- Parte I do grupo — evidências reais de E-REDES, Open-Meteo, PORDATA, Iceberg/Trino, MongoDB e SeaweedFS.
> Este guia contém uma proposta de implementação. Os comandos para componentes da Parte II só se tornam executáveis depois de os respetivos ficheiros e serviços serem criados e testados. Não apresenta resultados novos como se já tivessem sido obtidos.



---

## 17. Anexo operacional — comandos CMD e execução passo a passo

Este anexo reúne os comandos de Windows CMD para acompanhar as Atividades 0–10 da ficha. A ordem é pedagógica: iniciar com verificações de leitura; só depois criar novas componentes. Não executar blocos que dependam de ficheiros ainda por desenvolver. Confirmar sempre a saída real antes de avançar.

> **Nota:** Legenda: [JÁ EXISTENTE] = comando aplicável à infraestrutura da Parte I; [APÓS IMPLEMENTAR] = comando-modelo para uma funcionalidade da Parte II que ainda será criada; [CONDICIONAL] = executar apenas se a verificação indicada o permitir. Todos os comandos são CMD, não PowerShell nem Bash.

### 17.1. Preparar o CMD, o Git e a branch (Atividade 0)

**[JÁ EXISTENTE] Entrar na pasta do projeto e identificar branch/commit**

```cmd
cd /d "C:\Users\kk31\Desktop\IPSantarém\MIA\BD\TP\Trabalho_BD"
git status -sb
git log -1 --oneline
git remote -v
```

Se existirem alterações locais, revê-las/guardar antes de mudar de branch. Não fazer reset nem eliminar ficheiros. Como o último trabalho da Parte I foi enviado para main, a nova implementação deve nascer de uma branch própria.

**[CONDICIONAL] Sincronizar e criar branch apenas com árvore limpa**

```cmd
git switch main
git pull --ff-only origin main
git switch -c 20261218_parte_II
git status -sb
```

**[JÁ EXISTENTE] Criar a estrutura inicial de trabalho**

```cmd
if not exist src\parte_II\batch mkdir src\parte_II\batch
if not exist src\parte_II\quality mkdir src\parte_II\quality
if not exist src\parte_II\streaming mkdir src\parte_II\streaming
if not exist src\parte_II\web mkdir src\parte_II\web
if not exist documentacao\parte_II\evidencias mkdir documentacao\parte_II\evidencias
```

> **Nota:** Os diretórios novos não aparecem no Git até conterem ficheiros; o diário documentacao\parte_II\diario.md deverá ser criado e atualizado a cada sessão.

- [ ] A0 — Branch própria criada, estrutura organizada e repositório sem modificações imprevistas.
### 17.2. Inspecionar e reutilizar a infraestrutura existente (Atividade 0)

**[JÁ EXISTENTE] Listar os recursos antes de alterar serviços**

```cmd
docker info --format "{{.ServerVersion}}"
docker ps -a
docker volume ls
docker network ls
```

**[CONDICIONAL] Arrancar containers já existentes da Parte I**

```cmd
docker start energy-seaweedfs
docker start energia-analytics-iceberg-rest-1 energia-analytics-spark-iceberg-1 energia-analytics-trino-1
docker start energy-mongodb
docker ps
```

> **Nota:** Se um container não existir, NÃO executar um novo Compose com nomes de projeto diferentes sem identificar primeiro volumes, redes e configuração. O arranque deve preservar os volumes da Parte I.

**[JÁ EXISTENTE] Confirmar catálogos e tabelas de origem**

```cmd
docker exec energia-analytics-trino-1 trino --execute "SHOW SCHEMAS FROM iceberg"
docker exec energia-analytics-trino-1 trino --execute "SHOW TABLES FROM iceberg.e_redes"
docker exec energia-analytics-trino-1 trino --execute "SHOW TABLES FROM iceberg.open_meteo"
docker exec energia-analytics-trino-1 trino --execute "SHOW TABLES FROM iceberg.pordata"
```

**[JÁ EXISTENTE] Contagens de referência das três fontes**

```cmd
docker exec energia-analytics-trino-1 trino --execute "SELECT COUNT(*) FROM iceberg.e_redes.consumo_mensal_2021_2025"
docker exec energia-analytics-trino-1 trino --execute "SELECT COUNT(*) FROM iceberg.open_meteo.clima_mensal"
docker exec energia-analytics-trino-1 trino --execute "SELECT COUNT(*) FROM iceberg.pordata.populacao_anual"
```

Resultados históricos de referência: 16 680, 16 680 e 1 390 linhas, respetivamente. Se diferirem, investigar em vez de reingestar automaticamente.

- [ ] A0 — SeaweedFS e catálogo Iceberg preservados; Spark e Trino acessíveis.
### 17.3. Confirmar zonas S3 antes de criar a Gold (Atividades 0–1)

**[JÁ EXISTENTE] Listar os buckets no SeaweedFS**

```cmd
docker run --rm --network container:energy-seaweedfs -e AWS_ACCESS_KEY_ID=any -e AWS_SECRET_ACCESS_KEY=any -e AWS_DEFAULT_REGION=us-east-1 public.ecr.aws/aws-cli/aws-cli:latest --endpoint-url http://127.0.0.1:8333 s3 ls
```

**[JÁ EXISTENTE] Verificar as pastas da zona analytics**

```cmd
docker run --rm --network container:energy-seaweedfs -e AWS_ACCESS_KEY_ID=any -e AWS_SECRET_ACCESS_KEY=any -e AWS_DEFAULT_REGION=us-east-1 public.ecr.aws/aws-cli/aws-cli:latest --endpoint-url http://127.0.0.1:8333 s3 ls s3://analytics/warehouse/
```

> **Nota:** O comando de consulta usa os valores de demonstração já utilizados no laboratório da Parte I. Na configuração final, parametrizar credenciais e endpoints em variáveis de ambiente e nunca publicar segredos reais.

### 17.4. Construir e testar o batch PySpark (Atividade 1)

Antes destes comandos, implementar src\parte_II\batch\energia_gold.py com: leitura das três tabelas; seleção de campos e conversões; validação Q1–Q3; joins; indicadores; explain("formatted"); escrita idempotente numa nova tabela energia.analytics.consumo_clima_populacao_mensal; e registos de execução. Incluir testes unitários de funções de limpeza e cálculos.

**[APÓS IMPLEMENTAR] Validar sintaxe e confirmar que o ficheiro existe**

```cmd
dir src\parte_II\batch\energia_gold.py
"%LOCALAPPDATA%\TrabalhoBD_Eredes_venv\Scripts\python.exe" -m py_compile src\parte_II\batch\energia_gold.py
```

**[APÓS IMPLEMENTAR] Copiar o diretório novo para o container Spark**

```cmd
docker cp src\parte_II energia-analytics-spark-iceberg-1:/opt/work/parte_II
docker exec energia-analytics-spark-iceberg-1 ls -l /opt/work/parte_II/batch/energia_gold.py
```

> **Nota:** Para execução reproduzível definitiva, substituir o docker cp por um volume bind mount explícito num Compose versionado. Nunca alterar os volumes de dados do Iceberg/SeaweedFS por engano.

**[APÓS IMPLEMENTAR] Executar o batch e guardar o log integral**

```cmd
docker exec energia-analytics-spark-iceberg-1 spark-submit /opt/work/parte_II/batch/energia_gold.py > documentacao\parte_II\evidencias\batch_gold.txt 2>&1
echo Codigo batch: %ERRORLEVEL%
```

**[APÓS IMPLEMENTAR] Confirmar que a tabela Gold existe e pode ser lida**

```cmd
docker exec energia-analytics-trino-1 trino --execute "SHOW TABLES FROM iceberg.analytics"
docker exec energia-analytics-trino-1 trino --execute "SELECT COUNT(*) AS linhas, COUNT(DISTINCT concelho_cod) AS municipios FROM iceberg.analytics.consumo_clima_populacao_mensal"
```

Aceitação: 16 680 linhas se a política de qualidade preservar todas as chaves da origem; 278 municípios e 60 meses/município; zero duplicados; indicadores calculados; plano explain arquivado. A tabela Gold tem de ser uma criação nova, sem overwrite acidental das tabelas da Parte I.

- [ ] A1 — Batch concluído, dados persistidos e consultáveis; log e explain disponíveis.
### 17.5. Executar regras de qualidade e casos de teste (Atividade 2)

Implementar preferencialmente as regras no pipeline batch e testes com dados artificiais: Q1 campos obrigatórios, Q2 chave única e Q3 intervalo de anos/meses. Registar válidos, inválidos por regra, rejeitados distintos e destino dos rejeitados; não alterar dados brutos para fabricar evidências.

**[APÓS IMPLEMENTAR] Executar testes automatizados de qualidade**

```cmd
"%LOCALAPPDATA%\TrabalhoBD_Eredes_venv\Scripts\python.exe" -m unittest discover -s tests\parte_II -p "test_*.py" -v > documentacao\parte_II\evidencias\testes_qualidade.txt 2>&1
echo Codigo testes qualidade: %ERRORLEVEL%
type documentacao\parte_II\evidencias\testes_qualidade.txt
```

**[APÓS IMPLEMENTAR] Verificar outputs de qualidade no diretório de evidências**

```cmd
dir documentacao\parte_II\evidencias
findstr /I /C:"validos" /C:"invalidos" /C:"rejeitados" documentacao\parte_II\evidencias\batch_gold.txt
```

- [ ] A2 — Três regras com contagens registadas, incluindo pelo menos um teste que injete erros sem contaminar as fontes reais.
### 17.6. Preparar Redpanda, tópico e produtor (Atividade 3)

Criar src\docker-compose-parte2.yml com um serviço redpanda em versão fixa, ligado à rede partilhada apropriada, e uma porta de acesso do host documentada (exemplo: 19092). Não copiar o Compose inteiro da demo; confirmar conflitos de portas e nomes antes de subir serviços. Criar src\parte_II\streaming\produtor_eventos.py com argumentos para broker, número de eventos e seed.

**[APÓS IMPLEMENTAR] Inspecionar a configuração final sem iniciar containers**

```cmd
docker compose -p energia-parte2 -f src\docker-compose-parte2.yml config
docker ps --format "table {{.Names}}\t{{.Ports}}"
```

**[APÓS IMPLEMENTAR] Iniciar o broker e consultar o estado**

```cmd
docker compose -p energia-parte2 -f src\docker-compose-parte2.yml up -d redpanda
docker compose -p energia-parte2 -f src\docker-compose-parte2.yml ps
```

**[APÓS IMPLEMENTAR] Criar e listar o tópico via rpk**

```cmd
docker compose -p energia-parte2 -f src\docker-compose-parte2.yml exec -T redpanda rpk topic create energia-consumo-eventos --partitions 1
docker compose -p energia-parte2 -f src\docker-compose-parte2.yml exec -T redpanda rpk topic list
```

> **Nota:** Se o tópico já existir, confirmar a configuração e não interpretar automaticamente a mensagem como falha. O exemplo assume serviço Compose redpanda e comando rpk disponível na imagem selecionada.

**[APÓS IMPLEMENTAR] Produzir 100 eventos de teste e guardar evidência**

```cmd
"%LOCALAPPDATA%\TrabalhoBD_Eredes_venv\Scripts\python.exe" src\parte_II\streaming\produtor_eventos.py --bootstrap-servers localhost:19092 --count 100 --seed 42 > documentacao\parte_II\evidencias\produtor_eventos.txt 2>&1
echo Codigo produtor: %ERRORLEVEL%
```

- [ ] A3 — Broker ativo, tópico criado, eventos JSON recebidos e logs do produtor guardados.
### 17.7. Structured Streaming: janela, watermark e checkpoint (Atividade 4)

Criar src\parte_II\streaming\energia_streaming.py com schema JSON, conversão UTC, watermark, janela de 1 minuto por município, agregações e escrita Parquet/Iceberg para o SeaweedFS. Configurar checkpoint persistente no armazenamento do projeto. Antes de executar, confirmar se a imagem Spark inclui os conectores kafka necessários; não assumir que o container existente já os tem.

**[JÁ EXISTENTE] Verificar presença de conector Kafka na imagem Spark**

```cmd
docker exec energia-analytics-spark-iceberg-1 sh -lc "ls -1 /opt/spark/jars/*kafka* 2>/dev/null || echo Conector Kafka nao encontrado em /opt/spark/jars"
```

Se faltar o conector, definir o pacote compatível com Spark 3.5.5 no comando spark-submit ou criar uma imagem Spark versionada com as dependências. Validar conectividade à rede do broker. O job só deve ser executado depois desta configuração.

**[APÓS IMPLEMENTAR] Copiar e verificar o script no Spark**

```cmd
docker cp src\parte_II energia-analytics-spark-iceberg-1:/opt/work/parte_II
docker exec energia-analytics-spark-iceberg-1 ls -l /opt/work/parte_II/streaming/energia_streaming.py
```

**[APÓS IMPLEMENTAR] Terminal CMD n.º 1 — iniciar streaming (pode ficar a correr)**

```cmd
docker exec energia-analytics-spark-iceberg-1 spark-submit /opt/work/parte_II/streaming/energia_streaming.py
```

**[APÓS IMPLEMENTAR] Terminal CMD n.º 2 — produzir novas mensagens**

```cmd
"%LOCALAPPDATA%\TrabalhoBD_Eredes_venv\Scripts\python.exe" src\parte_II\streaming\produtor_eventos.py --bootstrap-servers localhost:19092 --count 100 --seed 43
```

> **Nota:** A execução de streaming pode manter o CMD ocupado; abrir um segundo CMD. Em modo append com agregação + watermark, só aparecem janelas finalizadas após avanço suficiente da marca temporal. Confirmar os resultados gravados no S3 antes de parar o job. Não eliminar checkpoints quando parar ou reiniciar.

- [ ] A4 — Evento recebido, janelas e watermark observáveis, agregações persistidas e checkpoint verificado.
### 17.8. Tornar o streaming consultável no Trino (Atividade 4–5)

Se o streaming produzir apenas ficheiros Parquet num prefixo S3, implementar um pequeno passo de materialização/registro em Iceberg. O Trino não consulta automaticamente pastas de objetos sem tabela registada no catálogo. Proposta de tabela: iceberg.analytics.consumo_eventos_janelas; separar claramente eventos sintéticos de dados E-REDES.

**[APÓS IMPLEMENTAR] Verificar tabelas Gold e agregados streaming**

```cmd
docker exec energia-analytics-trino-1 trino --execute "SHOW TABLES FROM iceberg.analytics"
docker exec energia-analytics-trino-1 trino --execute "SELECT COUNT(*) FROM iceberg.analytics.consumo_eventos_janelas"
```

**[APÓS IMPLEMENTAR] Guardar resultado analítico de streaming**

```cmd
docker exec energia-analytics-trino-1 trino --execute "SELECT concelho_cod, janela_inicio, janela_fim, numero_eventos, total_kwh FROM iceberg.analytics.consumo_eventos_janelas ORDER BY janela_inicio DESC LIMIT 20" > documentacao\parte_II\evidencias\streaming_trino.txt 2>&1
echo Codigo consulta streaming: %ERRORLEVEL%
```

> **Nota:** Os nomes de campos janela_inicio, janela_fim, numero_eventos e total_kwh são parte da proposta de esquema; adaptar à implementação efetivamente criada e documentada.

- [ ] A4/A5 — Agregados streaming persistentes e consultáveis em SQL.
### 17.9. Validar SQL e abrir Superset (Atividade 5)

Criar src\analytics\sql\parte_II_perguntas.sql com pelo menos três SELECT de resposta às questões: evolução anual do consumo, comparação de municípios per capita e relação descritiva com temperatura. Criar um quarto SELECT para streaming. Usar as tabelas Gold reais e não valores fixos.

**[APÓS IMPLEMENTAR] Executar o ficheiro SQL no Trino e guardar resultado**

```cmd
docker exec -i energia-analytics-trino-1 trino --file /dev/stdin --output-format ALIGNED < src\analytics\sql\parte_II_perguntas.sql > documentacao\parte_II\evidencias\consultas_analiticas.txt 2>&1
echo Codigo consultas: %ERRORLEVEL%
```

**[APÓS IMPLEMENTAR] Iniciar Superset do Compose novo**

```cmd
docker compose -p energia-parte2 -f src\docker-compose-parte2.yml up -d superset
docker compose -p energia-parte2 -f src\docker-compose-parte2.yml ps
```

No navegador, abrir a porta que for configurada para o Superset (por exemplo http://127.0.0.1:8088), concluir a inicialização inicial, configurar a ligação SQLAlchemy ao Trino, adicionar datasets Gold e criar 3–5 gráficos com filtros e títulos claros. Não guardar passwords reais no README.

- [ ] A5 — Consultas SQL reais e dashboard Superset com 3–5 visualizações, com capturas e interpretação.
### 17.10. Página web de demonstração do projeto (Atividade 6 — adicional)

Implementar src\parte_II\web\app.py com FastAPI; endpoints fixos que consultem Trino, resultados de qualidade, métricas streaming e saúde dos serviços. As ações de processamento devem ser limitadas a comandos internos previamente definidos. Exigir que a página identifique claramente os eventos simulados.

**[APÓS IMPLEMENTAR] Testar sintaxe e iniciar a página local**

```cmd
"%LOCALAPPDATA%\TrabalhoBD_Eredes_venv\Scripts\python.exe" -m py_compile src\parte_II\web\app.py
"%LOCALAPPDATA%\TrabalhoBD_Eredes_venv\Scripts\python.exe" -m uvicorn src.parte_II.web.app:app --host 127.0.0.1 --port 8090
```

Aceder a http://127.0.0.1:8090 num navegador e confirmar valores reais do Trino. Se o servidor estiver noutro container, usar o respetivo Compose e porta publicada. Preferir inicialmente endpoints só de leitura e ligação ao dashboard Superset.

- [ ] A6 — Página funcional, com dados reais e tratamento de erro quando um serviço está indisponível.
### 17.11. Segurança, privacidade e rastreabilidade (Atividade 7)

**[JÁ EXISTENTE] Verificar se .env está ignorado e não está versionado**

```cmd
git check-ignore -v .env
git ls-files .env
git status -sb
```

A segunda linha deve estar vazia. Se o .env real estiver versionado, parar a publicação e corrigir a gestão de segredos antes do push. Criar um .env.example apenas com nomes de variáveis e valores não sensíveis. Registar as fontes, datas, jobs e run_id no diário do projeto.

**[APÓS IMPLEMENTAR] Validar sintaxe dos Compose versionados**

```cmd
docker compose -p energia-parte2 -f src\docker-compose-parte2.yml config
findstr /I /C:".env" .gitignore
```

Redigir o procedimento conceptual de apagamento abrangendo RAW/CURATED/Gold, históricos e snapshots Iceberg, MongoDB, tópicos, checkpoints, logs, backups e réplicas. Não apagar dados reais para provar o conceito.

- [ ] A7 — Segredos ausentes do Git, medidas de proteção justificadas e lineage documentado.
### 17.12. Medir desempenho 1×, 5× e 10× (Atividade 8)

Criar src\parte_II\batch\benchmark.py, reutilizando exatamente a mesma operação PySpark e gerando dados sintéticos controlados sem tocar no dataset oficial. O argumento --factor 1/5/10 e a escrita de CSV são uma interface proposta que o grupo deverá implementar.

**[JÁ EXISTENTE] Registar os recursos do ambiente de execução**

```cmd
docker version
docker stats --no-stream energia-analytics-spark-iceberg-1
```

**[APÓS IMPLEMENTAR] Executar as três escalas e guardar os tempos**

```cmd
docker cp src\parte_II energia-analytics-spark-iceberg-1:/opt/work/parte_II
docker exec energia-analytics-spark-iceberg-1 spark-submit /opt/work/parte_II/batch/benchmark.py --factor 1 > documentacao\parte_II\evidencias\perf_1x.txt 2>&1
echo Codigo 1x: %ERRORLEVEL%
docker exec energia-analytics-spark-iceberg-1 spark-submit /opt/work/parte_II/batch/benchmark.py --factor 5 > documentacao\parte_II\evidencias\perf_5x.txt 2>&1
echo Codigo 5x: %ERRORLEVEL%
docker exec energia-analytics-spark-iceberg-1 spark-submit /opt/work/parte_II/batch/benchmark.py --factor 10 > documentacao\parte_II\evidencias\perf_10x.txt 2>&1
echo Codigo 10x: %ERRORLEVEL%
```

Registar para cada escala: número de linhas, tamanho dos dados (se disponível), tempo medido, CPU/memória, nº de partições, versão dos serviços e interpretação de gargalos. Evitar que a repetição da mesma linha falsifique a prova de unicidade da Gold oficial.

- [ ] A8 — Três medições comparáveis em tabela/gráfico e discussão do comportamento observado.
### 17.13. Validação integrada, evidências e revisão final (Atividades 9–10)

**[APÓS IMPLEMENTAR] Confirmar serviços, tabelas e artefactos**

```cmd
docker ps --format "table {{.Names}}\t{{.Status}}"
docker exec energia-analytics-trino-1 trino --execute "SHOW TABLES FROM iceberg.analytics"
dir documentacao\parte_II\evidencias
```

**[JÁ EXISTENTE] Verificar alterações e ficheiros potencialmente indevidos**

```cmd
git status -sb
git diff --check
git diff --stat
git ls-files "*.env" "*.csv" "*.xlsx" "*.png"
```

Rever manualmente a lista de ficheiros grandes, capturas de ecrã, dados pessoais e tokens. Nem todas as imagens/datasets são indevidos; a exclusão depende da necessidade e da privacidade. Fazer leitura final do README, do relatório consolidado e das evidências efetivamente executadas.

**[CONDICIONAL] Preparar commit sem alterar o main**

```cmd
git add src\parte_II src\analytics\sql documentacao\parte_II README.md .gitignore .env.example
git diff --cached --stat
git diff --cached --check
git status -sb
```

> **Nota:** Se algum destes ficheiros ainda não existir, o git add poderá indicar erro; adicionar apenas os ficheiros efetivamente criados. NÃO fazer push antes de confirmar o conteúdo preparado e de verificar que não existem segredos ou dados privados.

**[CONDICIONAL] Commit e push da branch da Parte II**

```cmd
git commit -m "Implementa Parte II Big Data: batch streaming qualidade e dashboard"
git push -u origin 20261218_parte_II
```

- [ ] A9/A10 — Repo reprodutível, relatório revisto, evidências reais e branch pronta para revisão por Pull Request.
### 17.14. Paragem segura e recuperação de contexto

**[CONDICIONAL] Parar os containers existentes depois de testar**

```cmd
docker stop energy-mongodb energia-analytics-spark-iceberg-1 energia-analytics-trino-1 energia-analytics-iceberg-rest-1 energy-seaweedfs
```

Para serviços novos da Parte II, usar docker compose stop com o ficheiro e nome de projeto correto. Nunca usar down -v. Guardar no diário quais os serviços ativos, último commit, testes efetuados e próximos passos para retomar sem repetir ingestões.

**[APÓS IMPLEMENTAR] Parar serviços da Parte II sem eliminar volumes**

```cmd
docker compose -p energia-parte2 -f src\docker-compose-parte2.yml stop
```

## 18. Checklist de execução rápida (CMD → evidência → aceitação)

- [ ] 0. Git / volumes: branch criada, recursos inventariados, saída docker ps preservada.
- [ ] 1. Batch: script sintaticamente válido, spark-submit concluído, explain guardado, Gold consultável.
- [ ] 2. Qualidade: três regras, contagem válidos/inválidos e testes com entradas defeituosas.
- [ ] 3. Broker: Redpanda/Kafka operativo, tópico e produtor, mensagens demonstradas.
- [ ] 4. Streaming: janela + watermark, estado/checkpoint e resultados no SeaweedFS.
- [ ] 5. Consulta: Gold + streaming visíveis no Trino, três questões SQL respondidas.
- [ ] 6. Dashboard: Superset com 3–5 visualizações ligadas aos datasets Gold.
- [ ] 7. Página demo: resultados/estado reais, sem dados fictícios mostrados como reais.
- [ ] 8. Segurança e IA: segredos ignorados pelo Git, privacidade e tratamento de snapshots.
- [ ] 9. Desempenho: 1×/5×/10× com números, tempos, recursos e interpretação.
- [ ] 10. Entrega: README, relatório consolidado, imagens relevantes, commit e PR revistos.


## 19. Registo de execução e evidências — a preencher pelo grupo

Assinalar apenas depois de executar, validar e guardar evidência real.

| Etapa | Estado / data | Responsável | Evidência / resultado |
|---|---|---|---|
| Preparação Git/Docker | Pendente | — | — |
| Batch Gold + explain | Pendente | — | — |
| Qualidade e rejeitados | Pendente | — | — |
| Redpanda e produtor | Pendente | — | — |
| Streaming + watermark | Pendente | — | — |
| Consulta Trino | Pendente | — | — |
| Dashboard Superset | Pendente | — | — |
| Página demonstrativa | Pendente | — | — |
| Segurança/lineage | Pendente | — | — |
| Desempenho 1×/5×/10× | Pendente | — | — |
| Relatório e entrega Git | Pendente | — | — |
