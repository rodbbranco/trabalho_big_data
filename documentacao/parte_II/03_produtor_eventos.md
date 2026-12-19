# Parte II — Atividade 3: produtor de eventos sintéticos (Redpanda)

## Objetivo
Publicar eventos de consumo elétrico **sintético** no tópico `energia-consumo-eventos`, com três partições e uma réplica, utilizando Python 3.13 no Windows e um broker Redpanda no Docker. Não confundir estes eventos com as séries históricas reais da E-REDES.

## Pré-requisitos
- Branch Git `20261218_V2` e pasta do projeto `Trabalho_BD`.
- Container `energy-redpanda` em execução e tópico `energia-consumo-eventos` já criado.
- Virtualenv `%LOCALAPPDATA%\TrabalhoBD_Eredes_venv`.
- Broker anunciado para o Windows em `localhost:19092` e, para containers Docker, em `energy-redpanda:9092`.

## Ficheiros novos no repositório
- `src/streaming/producer_energia.py` — produtor CLI documentado em inglês.
- `src/streaming/requirements-producer.txt` — dependência fixada.
- `documentacao/parte_II/03_produtor_eventos.md` — esta ficha.
- `documentacao/parte_II/evidencias/03_produtor_20261218.txt` — log da execução real de 19/12/2026, 00:00 UTC.
- `documentacao/parte_II/evidencias/04_redpanda_consulta_20261219.txt` — leitura real de cinco eventos, validada com saída 0.

## 1. Criar pasta de código
```cmd
if not exist src\streaming mkdir src\streaming
```

## 2. Copiar ficheiros descarregados
```cmd
copy "%USERPROFILE%\Downloads\producer_energia.py" "src\streaming\producer_energia.py"
copy "%USERPROFILE%\Downloads\requirements-producer.txt" "src\streaming\requirements-producer.txt"
copy "%USERPROFILE%\Downloads\03_produtor_eventos.md" "documentacao\parte_II\03_produtor_eventos.md"
```

## 3. Instalar dependência no ambiente já existente
```cmd
"%LOCALAPPDATA%\TrabalhoBD_Eredes_venv\Scripts\python.exe" -m pip install -r src\streaming\requirements-producer.txt
"%LOCALAPPDATA%\TrabalhoBD_Eredes_venv\Scripts\python.exe" -c "import confluent_kafka; print('Kafka Python: OK')"
```

## 4. Publicar eventos (primeiro teste)
```cmd
"%LOCALAPPDATA%\TrabalhoBD_Eredes_venv\Scripts\python.exe" src\streaming\producer_energia.py --count 12 --interval 0.2 > documentacao\parte_II\evidencias\03_produtor_20261218.txt 2>&1
echo Codigo produtor: %ERRORLEVEL%
type documentacao\parte_II\evidencias\03_produtor_20261218.txt
```
Resultado esperado: `PRODUCER TEST: SUCCESS`, `delivered=12`, `failed=0`, `pending=0` e exit code 0.

## 5. Consumir mensagens no Redpanda (sem as apagar)
```cmd
docker exec energy-redpanda rpk topic consume energia-consumo-eventos -n 5 -o start -X brokers=localhost:9092 > documentacao\parte_II\evidencias\04_redpanda_consulta_20261219.txt 2>&1
echo Codigo leitura: %ERRORLEVEL%
type documentacao\parte_II\evidencias\04_redpanda_consulta_20261219.txt
```
Resultado esperado: pelo menos cinco mensagens JSON com `origem` igual a `simulacao`, `timestamp`, `concelho_cod` e `consumo_kwh` positivo.

## Validações e evidências
- Confirmar que o número de mensagens publicadas e entregues coincide.
- Confirmar leitura independente por `rpk topic consume` e que as mensagens contêm os campos definidos.
- Confirmar que não se misturam dados sintéticos com a tabela real E-REDES.
- Preservar os dois ficheiros de evidência gerados pelos comandos.
- Não executar `docker compose down -v` nem eliminar o tópico.

## Próxima atividade
Criar um job Spark Structured Streaming que leia este tópico, aplique janela temporal e watermark, persista agregações no SeaweedFS em Parquet e disponibilize os resultados via Trino/Superset. Não confundir a confirmação do produtor com a validação do streaming: são etapas diferentes.

## Uso de IA
O produtor foi preparado com assistência de IA. Verificação preliminar: sintaxe Python. As integrações externas (Redpanda e leitura via `rpk`) devem ser validadas no ambiente do grupo; anexar os resultados reais.

## Resultados reais verificados — 19/12/2026, 00:00 UTC

- Biblioteca Python: `confluent-kafka==2.16.2` instalada no ambiente virtual Python 3.13.
- Comando do produtor terminado com código `0`.
- Identificador da execução: `20261219T000011Z-d3269800`.
- Resultado do produtor: `requested=12`, `delivered=12`, `failed=0`, `pending=0`, `PRODUCER TEST: SUCCESS`.
- As três partições foram utilizadas: 0, 1 e 2 (quatro mensagens confirmadas em cada).
- Consulta independente ao tópico por `rpk topic consume -n 5 -o start`: código de saída `0`; cinco eventos JSON lidos.
- Eventos observados: Porto (`concelho_cod=1312`) e Coimbra (`concelho_cod=0603`), com timestamps UTC e consumo em kWh positivo.
- As leituras são **sintéticas** (`origem=simulacao`); não representam medições oficiais de E-REDES.
- O log do produtor está guardado com o nome `03_produtor_20261218.txt`, mas a execução nele registada ocorreu em **19/12/2026 00:00 UTC**. Conservar o conteúdo original.
- O log contém tentativas de ligação IPv6 a `[::1]:19092` que falharam; o produtor conseguiu depois entregar os 12 eventos. Pode corrigir-se a preferência IPv4 posteriormente.
- A leitura `rpk` não apaga mensagens nem altera o tópico.

**Validação concluída:** Python → Redpanda → leitura independente pelo consumidor CLI.

**Ainda por validar:** integração Spark-Kafka, processamento de janelas/watermark, persistência de agregados no SeaweedFS e consulta Trino.

### Nota sobre assistência de IA
O código e o procedimento de validação foram preparados com assistência de IA e confirmados pelos logs reais apresentados pelo utilizador, incluindo a correção do caminho `src/streaming/`.
