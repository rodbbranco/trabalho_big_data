# Open-Meteo — Meteorologia histórica diária por concelho

> Projeto Integrado de Big Data | 2026/2027  
> Análise do Consumo de Energia Elétrica em Portugal: Relação com as Condições Meteorológicas e a População Residente

## 1. Identificação da fonte

| Campo | Descrição |
|---|---|
| Fonte | Open-Meteo — Historical Weather API |
| Endpoint | `https://archive-api.open-meteo.com/v1/archive` |
| Dados de base | Reanálises ERA5 e ERA5-Land (Copernicus / ECMWF) |
| Modelo usado | `era5_seamless` (ERA5-Land ~10 km onde existe, ERA5 ~25 km nas restantes variáveis) |
| Granularidade temporal | Diária (dia civil em `Europe/Lisbon`) |
| Granularidade espacial | Um ponto por concelho (centroide da CAOP 2025), ver [ingestao/open_meteo/01_centroides.md](../ingestao/open_meteo/01_centroides.md) |
| Âmbito geográfico | Portugal Continental, 278 concelhos |
| Período | 2021-01-01 a 2025-12-31 |
| Acesso | API REST pública, sem chave |
| Formato da resposta | JSON |
| Documentação | https://open-meteo.com/en/docs/historical-weather-api |

## 2. Variáveis recolhidas

Escolhemos variáveis que ajudam a explicar o consumo de eletricidade, não apenas a temperatura.

| Variável (API) | Unidade | Porque a recolhemos |
|---|---|---|
| `temperature_2m_mean` | °C | Variável principal: aquecimento no inverno e arrefecimento no verão |
| `temperature_2m_max` | °C | Picos de calor (ar condicionado) |
| `temperature_2m_min` | °C | Noites frias (aquecimento) |
| `apparent_temperature_mean` | °C | Temperatura sentida: junta humidade e vento |
| `relative_humidity_2m_mean` | % | Com humidade alta o calor pesa mais no consumo |
| `shortwave_radiation_sum` | MJ/m² | Radiação solar: o autoconsumo fotovoltaico reduz o consumo medido pela rede |
| `cloud_cover_mean` | % | Dias escuros aumentam o consumo em iluminação |
| `wind_speed_10m_max` | km/h | O vento aumenta as perdas de calor dos edifícios |
| `precipitation_sum` | mm | Dias de chuva mudam comportamentos (mais tempo em casa) |

## 3. Estrutura dos dados (zona raw)

Cada ficheiro é a resposta da API **tal como foi recebida** para 1 concelho × 1 ano.

```json
{
  "latitude": 38.699997, "longitude": -9.199997, "elevation": 70.0,
  "timezone": "Europe/Lisbon", "utc_offset_seconds": 0,
  "daily_units": { "time": "iso8601", "temperature_2m_mean": "°C", "...": "..." },
  "daily": {
    "time": ["2024-01-01", "2024-01-02", "..."],
    "temperature_2m_mean": [12.3, 11.8, "..."],
    "...": "..."
  }
}
```

| Campo | Tipo | Descrição |
|---|---|---|
| `latitude`, `longitude` | Float | Centro da célula da grelha usada (não é o ponto pedido) |
| `elevation` | Float | Altitude usada pela API para corrigir a temperatura (m) |
| `timezone` | String | Fuso usado para definir o dia |
| `daily_units` | Objeto | Unidade de cada variável |
| `daily.time` | Lista de datas | Um elemento por dia |
| `daily.<variável>` | Lista de números | Um valor por dia, alinhado com `daily.time` |

Ao lado de cada JSON gravamos um `.meta.json` com a linhagem (ver [ingestao/open_meteo/03_ingestao_open_meteo.md](../ingestao/open_meteo/03_ingestao_open_meteo.md)).

## 4. Formato e organização no Object Storage

| Característica | Descrição |
|---|---|
| Formato original | JSON (orientado a colunas: uma lista por variável) |
| Tipo de dados | Semiestruturados |
| Zona raw | Bucket `raw`, chave `open_meteo/daily/ano=AAAA/concelho=CCCC.json` |
| Metadados | `open_meteo/daily/ano=AAAA/concelho=CCCC.meta.json` |
| Formato proposto na zona curated | Parquet, formato longo (uma linha por concelho e dia) |

A chave usa o padrão `nome=valor` (particionamento "estilo Hive"), que o Spark e o Trino reconhecem como partições.

## 5. Volume

| Métrica | Valor |
|---|---:|
| Pedidos / ficheiros JSON | 278 × 5 = 1 390 |
| Tamanho médio de um JSON | ~20,4 KB |
| Volume na zona raw (JSON + metadados) | ~30 MB |
| Linhas concelho × dia | 278 × 1 826 = 507 628 |
| Valores meteorológicos | 507 628 × 9 = 4 568 652 |

## 6. Frequência de atualização e limites

| Característica | Descrição |
|---|---|
| Atualização da fonte | Diária; o ERA5 chega com ~5 dias de atraso |
| Tipo de ingestão | Batch, incremental e idempotente |
| Limites do plano gratuito | 600 chamadas/minuto, 5 000/hora, 10 000/dia, 300 000/mês, por IP |
| Peso de um pedido | `nº locais × (nº dias / 14) × (nº variáveis / 10)` → ~23,5–26 chamadas por pedido nosso (1 ano) |

## 7. Licenciamento

| Característica | Descrição |
|---|---|
| Licença | CC BY 4.0 (atribuição obrigatória: "Weather data by Open-Meteo.com") |
| Uso permitido no plano gratuito | Apenas não comercial (inclui uso académico) |
| Dados pessoais | Não contém |

## 8. Estrutura proposta para a zona curated

| Campo | Tipo | Descrição |
|---|---|---|
| `concelho_cod` | String | Código DTMN (liga a `coddistritoconcelho` da E-REDES e ao município da PORDATA) |
| `data` | Date | Dia |
| `ano`, `mes` | Integer | Para agregar e particionar |
| 9 variáveis meteorológicas | Double | Ver secção 2 |
| `lat_celula`, `lon_celula`, `elevacao_m` | Double | Linhagem espacial |
| `run_id`, `ingested_at_utc` | String / Timestamp | Linhagem da ingestão |

### Chave lógica

```text
concelho_cod + data
```

## 9. Limitações (Veracidade)

- Um ponto (centroide) representa um concelho inteiro.
- A grelha é de ~10 km (temperatura, humidade) e ~25 km (restantes variáveis): concelhos vizinhos pequenos podem partilhar valores. Os 278 centroides caem em 271 células diferentes.
- Os dados são de reanálise (modelo + observações), não medições de estações.
- O fuso `Europe/Lisbon` na API ignora a mudança de hora; para dados diários o efeito é desprezável.

## Referências

- [Open-Meteo — Historical Weather API](https://open-meteo.com/en/docs/historical-weather-api)
- [Open-Meteo — Termos e licença](https://open-meteo.com/en/terms)
- [Open-Meteo — Preços e contagem de chamadas](https://open-meteo.com/en/pricing)
- [Open-Meteo — Fórmula do peso dos pedidos](https://openmeteo.substack.com/p/weather-data-for-multiple-locations)
