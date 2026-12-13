# Passo 2: Testes à API do Open-Meteo e escolha da configuração

> Projeto Integrado de Big Data | 2026/2027  
> Análise do Consumo de Energia Elétrica em Portugal: Relação com as Condições Meteorológicas e a População Residente

## 1. Objetivo

Antes de automatizarmos 1 390 pedidos, fizemos pedidos manuais para perceber a resposta da API e validar a
configuração. Um erro aqui (por exemplo, uma variável sempre vazia) só seria detetado depois de dias de ingestão.

Usámos sempre o mesmo caso de teste: **Lisboa** (centroide `38.7377, -9.1568`), de 1 a 7 de janeiro de 2024.

## 2. Primeiro pedido: perceber a resposta

```bash
curl -s "https://archive-api.open-meteo.com/v1/archive?latitude=38.7377&longitude=-9.1568&start_date=2024-01-01&end_date=2024-01-07&hourly=temperature_2m&models=era5_land&timezone=GMT" | python3 -m json.tool | head -40
```

| Observação | Resultado | O que concluímos |
|---|---|---|
| Coordenadas devolvidas | `38.699997, -9.199997` | A API devolve o centro da célula da grelha (0,1°) mais próxima, não o ponto pedido. Guardamos as duas. |
| Nº de valores horários | 168 | 7 dias × 24 h: as duas datas são incluídas. Serve de validação automática. |
| Unidade da temperatura | `°C` | As unidades vêm em `hourly_units` / `daily_units` e vão para os metadados. |
| `elevation` | 70 m | Altitude usada pela API para corrigir a temperatura. Plausível para o centro de Lisboa. |

## 3. Validação das variáveis por modelo

Escolhemos 7 variáveis candidatas e contámos os valores nulos em cada modelo.

```bash
curl -s "...&hourly=temperature_2m,apparent_temperature,relative_humidity_2m,shortwave_radiation,cloud_cover,wind_speed_10m,precipitation&models=<modelo>&timezone=GMT" \
  | python3 -c "import json,sys; d=json.load(sys.stdin); h=d['hourly']; [print(v, 'nulos:', h[v].count(None), 'de', len(h[v])) for v in h if v!='time']"
```

| Variável | `era5_land` | `era5_seamless` | `era5` |
|---|---:|---:|---:|
| `temperature_2m` | 0 / 168 | 0 / 168 | 0 / 168 |
| `apparent_temperature` | **168 / 168** | 0 / 168 | 0 / 168 |
| `relative_humidity_2m` | 0 / 168 | 0 / 168 | 0 / 168 |
| `shortwave_radiation` | **168 / 168** | 0 / 168 | 0 / 168 |
| `cloud_cover` | **168 / 168** | 0 / 168 | 0 / 168 |
| `wind_speed_10m` | **168 / 168** | 0 / 168 | 0 / 168 |
| `precipitation` | **168 / 168** | 0 / 168 | 0 / 168 |
| Célula devolvida | 38.70, -9.20 | 38.70, -9.20 | 38.75, -9.25 |

**Conclusão:** no Open-Meteo, o `era5_land` só tem temperatura e humidade; as outras 5 variáveis vêm 100% nulas.
Escolhemos o **`era5_seamless`**: tem todas as variáveis e mantém a grelha fina do ERA5-Land (~10 km) onde ela existe,
usando o ERA5 (~25 km) nas restantes. O `era5` puro usa sempre a grelha de 25 km (célula `38.75, -9.25`, com mais
influência do rio e do mar).

**Limitação aceite:** a temperatura e a humidade vêm de uma grelha de ~10 km e o resto de uma de ~25 km. Como o consumo
da E-REDES é mensal e por concelho, a diferença dilui-se nas médias mensais.

## 4. Horário ou diário

| Critério | Horário | Diário |
|---|---|---|
| Linhas (278 concelhos × 5 anos) | ~12 milhões | ~508 mil |
| Agregação | Feita por nós (PySpark) | Já feita pela API (`_mean`, `_max`, `_min`, `_sum`) |
| Custo na API | Igual (depende do nº de dias) | Igual |
| Graus-dia horários | Possível | Não |

**Decisão:** **diário**, porque a E-REDES é mensal e a simplicidade pesa mais no prazo da Parte I. Validámos as 9
variáveis diárias:

```bash
curl -s "https://archive-api.open-meteo.com/v1/archive?latitude=38.7377&longitude=-9.1568&start_date=2024-01-01&end_date=2024-01-07&daily=temperature_2m_mean,temperature_2m_max,temperature_2m_min,apparent_temperature_mean,relative_humidity_2m_mean,shortwave_radiation_sum,cloud_cover_mean,wind_speed_10m_max,precipitation_sum&models=era5_seamless&timezone=Europe/Lisbon" \
  | python3 -c "import json,sys; d=json.load(sys.stdin); h=d['daily']; [print(v, d['daily_units'][v], 'nulos:', h[v].count(None), 'de', len(h[v])) for v in h if v!='time']"
```

Resultado: as 9 variáveis com `nulos: 0 de 7`. A radiação diária vem em **MJ/m²** (energia acumulada no dia), e não
em W/m² como no horário.

No diário, a API obriga a indicar o fuso (`timezone`), porque precisa de saber onde começa e acaba cada dia. Usamos
`Europe/Lisbon`.

## 5. Configuração final

| Parâmetro | Valor |
|---|---|
| Modelo | `era5_seamless` |
| Granularidade | Diária |
| Variáveis | 9 (ver [ficha da fonte](../../fontes/open-meteo-dataset.md)) |
| Período | 2021-01-01 a 2025-12-31 |
| Fuso | `Europe/Lisbon` |
| Locais | 278 centroides (`concelhos_centroides.csv`) |
