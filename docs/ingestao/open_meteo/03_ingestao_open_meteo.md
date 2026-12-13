# Passo 3: Ingestão batch do Open-Meteo para a zona raw (SeaweedFS)

> Projeto Integrado de Big Data | 2026/2027  
> Análise do Consumo de Energia Elétrica em Portugal: Relação com as Condições Meteorológicas e a População Residente

## 1. Objetivo

Recolher a meteorologia diária de 2021 a 2025 para os 278 concelhos e guardá-la, sem alterações, na zona raw do
Object Storage. A ingestão tem de respeitar os limites da API, sobreviver a falhas e poder parar e retomar sem
duplicar dados.

## 2. Infraestrutura

O `src/docker-compose.yml` levanta dois serviços:

| Serviço | Função |
|---|---|
| `seaweedfs` | Object Storage compatível com S3 (`server -dir=/data -s3`). Portas só em `127.0.0.1` (8333 S3, 8888 filer, 9333 master), volume com nome `seaweedfs_data`. |
| `s3-init` | Contentor `aws-cli` que espera pelo SeaweedFS e cria os buckets `raw`, `curated` e `analytics`. É idempotente (`|| true`) e termina com `Exited (0)`. |

```bash
docker compose -f src/docker-compose.yml up -d
docker compose -f src/docker-compose.yml ps -a
```

Ligar as portas a `127.0.0.1` impede o acesso a partir da rede local. Como o SeaweedFS ainda não tem credenciais
configuradas, isto é aceitável na Parte I; a autenticação (`-s3.config`) fica para a Parte II (segurança).

## 3. Desenho da ingestão

Script: `src/ingest/open_meteo/open_meteo_ingest.py` (Python, `requests` + `boto3`).

| Prática | Como a aplicámos |
|---|---|
| **Unidade de trabalho pequena** | 1 pedido = 1 concelho × 1 ano → 278 × 5 = 1 390 pedidos. Se um falhar, repete-se só esse. |
| **Raw imutável** | O JSON é gravado exatamente como veio da API (`r.content`), sem parsing nem alterações. |
| **Idempotência** | Cada pedido grava numa chave fixa: `raw/open_meteo/daily/ano=AAAA/concelho=CCCC.json`. Correr o script várias vezes dá sempre o mesmo resultado. |
| **Recibo de conclusão** | O `.meta.json` é gravado **depois** do JSON. Só existe se o pedido terminou bem; é ele que o script verifica para saltar trabalho já feito. |
| **Carregamento incremental** | Pode-se parar a qualquer momento (Ctrl+C, falha, limite da API) e retomar com o mesmo comando. |
| **Limites da API** | Pausa configurável entre pedidos (`--pausa`, 20 s) e máximo de pedidos por execução (`--max-pedidos`). |
| **Retries com backoff** | Erros de rede e HTTP 5xx: até 5 tentativas com esperas de 2, 4, 8, 16, 32 s (+ jitter aleatório). Erros 4xx não se repetem. |
| **Quota esgotada** | HTTP 429 por minuto: espera 60 s. Por hora ou por dia: para de forma limpa. |
| **Validação à chegada** | 365/366 dias, de 1/jan a 31/dez, as 9 variáveis presentes e nenhuma 100% nula. Se falhar, não grava. |
| **Isolamento de falhas** | Um concelho que falha é registado e o script continua para o seguinte. |
| **Linhagem** | `.meta.json` com origem, URL, modelo, coordenadas pedidas e da célula, elevação, SHA-256, bytes, dias e nulos por variável. |
| **Destino configurável** | `--destino local` (pasta `src/data/_lake/`, que imita o bucket) ou `--destino s3` (SeaweedFS). A lógica não depende do destino. |

### Exemplo de `.meta.json` (Lisboa, 2024)

```json
{
  "run_id": "20261206T124530Z-cc8952",
  "ingested_at_utc": "2026-12-06T12:45:30+00:00",
  "fonte": "Open-Meteo Historical Weather API",
  "licenca": "CC BY 4.0 (Open-Meteo.com)",
  "url": "https://archive-api.open-meteo.com/v1/archive?latitude=38.7377&longitude=-9.1568&start_date=2024-01-01&end_date=2024-12-31&daily=...&models=era5_seamless&timezone=Europe%2FLisbon",
  "http_status": 200,
  "modelo": "era5_seamless",
  "concelho_cod": "1106", "concelho_nome": "Lisboa", "ano": 2024,
  "lat_pedida": 38.7377, "lon_pedida": -9.1568,
  "lat_celula": 38.699997, "lon_celula": -9.199997,
  "elevacao_m": 70.0,
  "sha256": "edacaef17b914bbfe9c90e7198bb7891abdacd2b9b439cfdda1bd8b83fbcc381",
  "bytes": 20619,
  "n_dias": 366,
  "nulos": { "temperature_2m_mean": 0, "...": 0 }
}
```

## 4. Limites da API e escolha do ritmo

Limites do plano gratuito (por IP): 600 chamadas/minuto, 5 000/hora, 10 000/dia. Um pedido não conta como 1 chamada:

```text
peso = nº locais × (nº dias / 14) × (nº variáveis / 10)
     = 1 × (365 / 14) × (9 / 10) ≈ 23,5   (ou ~26 se as variáveis arredondarem para 1)
```

| Limite | Em pedidos nossos | Pausa mínima |
|---|---|---|
| 600/minuto | ~24/minuto | 2,5 s |
| **5 000/hora** | **~200/hora** | **~18 s** (limite que manda) |
| 10 000/dia | ~400/dia | — |

Escolhemos **20 s** de pausa (~180 pedidos/hora). A API não indica nas respostas quanto da quota já foi gasto.

**Porque não paralelizámos:** cada pedido demora ~0,5 s e a pausa 20 s, por isso ~97% do tempo é espera imposta
pelo limite. Com várias threads chegaríamos mais depressa ao HTTP 429 e arriscávamos o bloqueio do IP. Também
analisámos pedir vários concelhos por pedido (o peso multiplica pelo nº de locais, logo não poupa) e pedir cada
célula da grelha só uma vez (278 concelhos = 271 células, poupança de 2,5%, não compensa).

## 5. Testes

| Teste | Comando / condição | Resultado |
|---|---|---|
| API simulada | Pedido normal, erro 500, 2.ª execução, 429 diário | Retry funciona, 2.ª execução salta tudo, 429 diário para de forma limpa |
| Real, destino local | `--destino local --concelhos 1106 --anos 2024 --pausa 0` | `OK 1106 Lisboa 2024 (366 dias, 20619 bytes)` |
| Real, destino S3 | `--destino s3 --concelhos 1106 --anos 2024 --pausa 0` | `OK 1106 Lisboa 2024 (366 dias, 20619 bytes)` |
| Idempotência | Repetir o mesmo comando | `0 novos, 1 já existiam`, sem pedidos à API |

Os mesmos 20 619 bytes no destino local e no S3 mostram que a API é determinística para o mesmo pedido (o SHA-256
permite confirmá-lo).

## 6. Execução

```bash
mkdir -p logs
caffeinate -i python src/ingest/open_meteo/open_meteo_ingest.py --destino s3 --pausa 20 --max-pedidos 1000 2>&1 | tee logs/ingestao_$(date +%Y%m%d_%H%M).log
```

- `caffeinate -i` impede o macOS de adormecer durante a execução.
- `2>&1 | tee ...` mostra o log no ecrã e grava-o num ficheiro por execução (pasta `logs/`, fora do Git).

### Diário de execução (6 dez 2026)

| Hora | Execução | Pedidos OK | Ocorrências |
|---|---|---:|---|
| 12:53 | 1 | 34 | Das 13:05 às 13:51 a ligação à internet falhou (`ReadTimeout`, `ConnectionError`). Os retries esgotaram-se e 43 concelhos de 2021 (Amares a Góis) ficaram registados como falhados, sem recibo. |
| 13:52 | 2 | 188 | Começou exatamente em Amares (0301): os 43 concelhos falhados foram repetidos automaticamente. |
| 17:03–17:05 | — | 0 | `ModuleNotFoundError: requests`: o ambiente virtual `.venv` não estava ativo. |
| 17:07 | 3 | 210 | Sem ocorrências. |
| 18:18 | 4 | 100 | Teste com `--pausa 10` (~350 pedidos/hora, acima do limite horário calculado): não houve HTTP 429. |
| 20:09 | 5 | 6 | Retomou em Armamar (1801) de 2022; os já feitos foram saltados. Parado com Ctrl+C para voltar à pausa de 20 s. |
| 20:10 | 6 | 420 | Às 22:31, depois de Guarda (0907) de 2024, a API respondeu **HTTP 429: `Daily API request limit exceeded`**. O script parou de forma limpa. Total acumulado: **958 / 1 390**. |
| 22:54 | 7 | 0 | Nova tentativa: 429 diário logo no 1.º pedido, `0 novos, 958 já existiam`. Confirma que a quota é diária e que o script não insiste. |
| 7 dez 00:00 | 8 | 426 | Quota renovada à meia-noite (UTC). 429 diário às 02:26, depois de Tabuaço (1819) de 2025. 426 × (365/14) × (9/10) ≈ **9 995 chamadas**: bate certo com o limite de 10 000/dia e com a fórmula do peso (o fator das variáveis conta 0,9, não arredonda para 1). Total: **1 385 / 1 390**. |
| 7 dez 11:25 | 9–10 | 0 | 429 diário no 1.º pedido: a quota do dia já estava gasta. Faltam 5 pedidos para depois da meia-noite. |
| 8 dez 12:46 | — | 5 | Últimos 5 pedidos (concelhos de 2025 a seguir a Tabuaço, até Vouzela 1824). **Progresso: 1 390 / 1 390.** |

A ingestão ficou completa a 8 de dezembro. Para partilhar os dados sem repetir os pedidos, ver `04_partilha_snapshot.md`.

### O que estas ocorrências demonstram

- **Retries + recibo + idempotência funcionam em conjunto:** uma falha de rede de ~45 minutos não deixou ficheiros
  incompletos nem buracos; bastou correr o mesmo comando outra vez.
- **Limites documentados vs. reais:** o limite diário só foi aplicado ao fim de **~957 pedidos no mesmo dia**
  (~22 500 chamadas pela fórmula do peso), mais do dobro das 10 000 documentadas. No dia seguinte, com a quota
  renovada à meia-noite, o limite chegou ao fim de 426 pedidos, ou seja, ~9 995 chamadas: exatamente o documentado.
  O excesso do primeiro dia não tem explicação pública (talvez a janela de contagem). O ritmo de ~350/hora
  (acima das 5 000/hora calculadas) também não deu 429. Ou a contagem real é mais leve do que a fórmula publicada, ou
  a janela é diferente. Não contamos com isso: mantemos a pausa de 20 s para respeitar os termos de utilização.
- **Paragem limpa no limite diário:** o HTTP 429 diário fez o script parar sem gravar nada a meio; a execução
  seguinte retoma no concelho seguinte a Guarda (0907) de 2024.

## 7. Melhorias identificadas

- **Circuit breaker:** durante a falha de rede, o script tentou cada concelho durante ~64 s antes de passar ao
  seguinte. Seria melhor parar depois de N falhas seguidas.
- **Versões fixas** das imagens Docker (em vez de `:latest`) para garantir a reprodutibilidade.
- **Credenciais no SeaweedFS** e num ficheiro `.env` fora do Git (Parte II).
- **Agendamento** (cron/Airflow) para correr a ingestão sem intervenção manual.

## 8. Evidências

- Commit `dfb6cc6`: script de ingestão.
- Logs das execuções em `logs/` (copiar os relevantes para [docs/evidencias](../../evidencias)).
- _Print da interface do filer: http://localhost:8888/buckets/raw/open_meteo/daily/_
