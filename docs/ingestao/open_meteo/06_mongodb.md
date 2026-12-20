# 06 — MongoDB: armazenamento NoSQL das respostas do Open-Meteo

## Objetivo

O enunciado pede pelo menos uma base de dados NoSQL com escrita e consulta, e a justificação do modelo
de dados e do padrão de acesso. Escolhemos guardar no MongoDB as respostas JSON em bruto do Open-Meteo
(zona raw), uma por concelho e por ano, com a respetiva linhagem.

## Porquê o MongoDB e porquê estes dados

- **Os dados já são documentos.** A API devolve JSON com metadados (coordenadas da célula, elevação,
  fuso, unidades) e listas diárias por variável. Um modelo de documentos guarda-os tal como chegam, sem
  os forçar a uma tabela.
- **O padrão de acesso é por chave.** A pergunta mais frequente é "dá-me o tempo do concelho X no ano Y".
  Com 1 documento = 1 concelho × 1 ano, essa leitura é um `find_one` por `_id`, resolvido por índice.
- **Precisamos de consultas geoespaciais.** O MongoDB tem índices `2dsphere` sobre pontos GeoJSON, o que
  permite perguntas como "concelhos a menos de 15 km de Lisboa".
- **Complementa o resto da arquitetura.** O Parquet/Iceberg serve a análise colunar (Trino, Spark);
  o MongoDB serve o acesso operacional por documento e a consulta ao JSON original com a sua linhagem.

Alternativas consideradas: Redis/chave-valor (sem consultas por campo nem geoespaciais), Cassandra
(boa para escrita massiva por série temporal, mas demasiado pesada para 1390 documentos e sem agregações
flexíveis), base de grafos (os dados não têm relações entre entidades a explorar).

## Modelo de dados

Base de dados `energia`, coleção `open_meteo_raw`. Exemplo (resumido):

```json
{
  "_id": "1106_2024",
  "concelho": {"cod": "1106", "nome": "Lisboa"},
  "ano": 2024,
  "localizacao": {"type": "Point", "coordinates": [-9.199997, 38.699997]},
  "resposta": { "latitude": 38.699997, "longitude": -9.199997, "elevation": 70.0,
                "daily_units": {...}, "daily": {"time": [...366 datas], "temperature_2m_mean": [...], ...} },
  "linhagem": { "fonte": "Open-Meteo Historical Weather API", "licenca": "CC BY 4.0 (Open-Meteo.com)",
                "modelo": "era5_seamless", "run_id": "...", "ingested_at_utc": "...", "url": "...",
                "sha256": "...", "s3": "s3://raw/open_meteo/daily/ano=2024/concelho=1106.json",
                "lat_pedida": 38.7377, "lon_pedida": -9.1568 },
  "carregado_em": "2026-12-12T13:05:40Z"
}
```

Decisões:

- **`_id` natural (`concelho_ano`)**: torna a carga idempotente (voltar a carregar substitui, não duplica).
- **`resposta` sem alterações**: o documento guarda o JSON original. A limpeza e o formato longo ficam no
  Parquet da zona curated (ver `05_curated.md`).
- **Listas embebidas (366 valores por variável)** em vez de 1 documento por dia: cada documento fica com
  cerca de 20 KB (muito abaixo do limite de 16 MB do MongoDB) e a leitura típica (um concelho, um ano)
  é uma única leitura.
- **`localizacao` em GeoJSON `[lon, lat]`** da célula da grelha ERA5 (não do centroide pedido, que fica na linhagem).
- **`linhagem`**: liga cada documento ao ficheiro de origem no S3 e ao seu SHA-256.

## Índices e padrões de acesso

| Padrão de acesso | Consulta | Índice |
|---|---|---|
| Tempo de um concelho num ano | `find_one({"_id": "1106_2024"})` | `_id_` |
| Idem, por campos | `find({"concelho.cod": "1106", "ano": 2024})` | `concelho_ano` (único) |
| Todos os concelhos de um ano (agregações) | `aggregate([{"$match": {"ano": 2025}}, ...])` | `ano` |
| Concelhos perto de um ponto | `$nearSphere` com `$maxDistance` | `localizacao_2dsphere` |

O script de demonstração mostra, com `explain()`, que a consulta por concelho + ano usa `IXSCAN` no índice
`concelho_ano` (e não um varrimento da coleção inteira, `COLLSCAN`).

## Fluxo

```
s3://raw/open_meteo/daily/ano=AAAA/concelho=CCCC.json (+ .meta.json)
        │  open_meteo_to_mongodb.py: verifica SHA-256, monta o documento, upsert em lotes de 100
        ▼
MongoDB energia.open_meteo_raw (1390 documentos)
        │  mongodb_demo.py: leituras, escritas, agregações, geoespacial, explain
        ▼
docs/evidencias/evidencia_mongodb.txt
```

## Como reproduzir

Pré-requisitos: SeaweedFS levantado com os dados em `s3://raw/open_meteo/` (ver `04_partilha_snapshot.md`)
e o `.venv` da raiz ativo. Todos os comandos correm na raiz do projeto.

1. Instalar o cliente Python do MongoDB: `pip install pymongo`
2. Configurar primeiro o ficheiro local segundo o [README](../../../readme.md#mongodb). Levantar o MongoDB com `docker compose --env-file src/nosql/.env -p energia-nosql -f src/docker-compose-nosql.yml up -d`
3. Carregar os documentos: `python src/nosql/open_meteo_to_mongodb.py`
4. Criar a pasta com `mkdir -p logs/validacao` e guardar a saída local para comparar com a [execução de referência](../../evidencias/evidencia_mongodb.txt).
   `python src/nosql/mongodb_demo.py | tee logs/validacao/mongodb.txt`
5. Parar sem apagar dados: `docker compose --env-file src/nosql/.env -p energia-nosql -f src/docker-compose-nosql.yml stop`
   (não usar `down -v`, que apaga o volume `mongodb_data`).

No Windows (CMD), trocar `/` por `\` nos caminhos e, no passo 4, executar `if not exist logs\validacao mkdir logs\validacao` e depois `python src\nosql\mongodb_demo.py > logs\validacao\mongodb.txt 2>&1`.

Resultado esperado: a carga indica `1390 inseridos, 0 substituídos`; uma segunda execução indica
`0 inseridos, 1390 substituídos` e a coleção continua com 1390 documentos (idempotência).

## Resultados (teste de 12 dez 2026 com o snapshot v1)

- 1390 documentos, 278 concelhos, anos 2021–2025, 4 índices. Carga em cerca de 11 s.
- Concelhos mais quentes em 2025 (média anual da temperatura média diária): Vila Real de Santo António
  19,5 °C, Mértola 19,3 °C, Faro 19,0 °C.
- Mais dias com máxima acima de 35 °C em 2024: Alandroal e Moura (45 dias).
- Células a menos de 15 km de Lisboa: Lisboa, Amadora, Odivelas, Oeiras, Moita.
- `explain()`: `IXSCAN` no índice `concelho_ano`.

## Consistência, replicação e particionamento

- **Consistência**: corremos um único nó (`mongod` standalone). Cada escrita num documento é atómica.
  Usamos a escrita por omissão (`w:1`, confirmação do primário). Como a fonte da verdade é o S3 raw, o
  MongoDB pode ser reconstruído a qualquer momento correndo de novo o script de carga.
- **Replicação**: em produção usaríamos um *replica set* de 3 nós (1 primário, 2 secundários), com
  `writeConcern: majority` para não perder escritas confirmadas numa falha do primário, e leituras
  analíticas nos secundários (`readPreference: secondaryPreferred`), aceitando dados ligeiramente atrasados.
- **Particionamento (sharding)**: desnecessário para 1390 documentos (~30 MB). Se o volume crescesse
  (dados horários, mais anos ou mais países), a chave de *shard* seria `{concelho.cod: 1, ano: 1}`:
  distribui os concelhos pelos *shards* e mantém a leitura típica (um concelho, um ano) num só *shard*.
  Evitaríamos `ano` sozinho como chave, porque concentraria as escritas do ano corrente num só *shard*.

## Limitações

- Instância única, sem replicação nem *backups* automáticos.
- Credenciais externas ao código e porta publicada em `127.0.0.1`. Uma alteração do ficheiro local não muda uma conta já inicializada.
- A carga substitui o documento inteiro: campos acrescentados depois (por exemplo `revisto`, na secção 5
  da demonstração) perdem-se se voltarmos a carregar. Anotações do grupo devem ir para uma coleção à parte
  (como a coleção `anotacoes` da secção 4).
- As agregações sobre listas embebidas (`$avg`, `$filter`) funcionam bem a esta escala, mas a análise
  séria por dia é feita no Parquet/Iceberg, que é colunar.
