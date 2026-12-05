# Passo 1: Tabela de referência de concelhos (centroides)

> Projeto Integrado de Big Data | 2026/2027  
> Análise do Consumo de Energia Elétrica em Portugal: Relação com as Condições Meteorológicas e a População Residente

## 1. Objetivo

A API do Open-Meteo não aceita nomes de concelhos, só coordenadas (latitude e longitude). Por isso, antes de pedirmos
dados meteorológicos, precisamos de uma tabela com **um ponto por concelho** de Portugal Continental.

Esta tabela é também a nossa **tabela de referência de concelhos**: o código oficial do concelho (DTMN) é a chave que
vamos usar para cruzar o Open-Meteo com a E-REDES e com a PORDATA.

## 2. Fonte: CAOP 2025

Precisamos de uma fonte fiável para passar de concelho para coordenada, e a CAOP é a fonte oficial.

| Campo | Descrição |
|---|---|
| Fonte | Carta Administrativa Oficial de Portugal (CAOP) |
| Entidade responsável | Direção-Geral do Território (DGT) |
| Versão | CAOP2025 (inclui alterações até 31/12/2025) |
| Âmbito geográfico | Portugal Continental |
| Ficheiro | `Continente_CAOP2025.gpkg` |
| Formato | GeoPackage (base de dados SQLite com geometrias) |
| Dimensão | ~188 MB |
| Camada usada | `cont_municipios` |
| Sistema de coordenadas | EPSG:3763 (PT-TM06/ETRS89, em metros) |
| Linhas na camada | 278 (um polígono por município) |
| Download | https://geo2.dgterritorio.gov.pt/caop/CAOP_Continente_2025-gpkg.zip |
| Página da fonte | https://www.dgterritorio.gov.pt/cartografia/cartografia-tematica/caop |
| Data de download | _a preencher_ |
| Licença | _a confirmar na página da DGT_ |

Colunas da camada `cont_municipios`: `dtmn`, `municipio`, `distrito_ilha`, `nuts3_cod`, `nuts3`, `nuts2`, `nuts1`,
`area_ha`, `perimetro_km`, `n_freguesias`, `geometry`.

Usamos apenas Portugal Continental porque a E-REDES não opera nos Açores nem na Madeira.

## 3. Conceitos usados

- **CAOP:** define oficialmente os limites de distritos, concelhos e freguesias. Cada concelho é uma linha com atributos
  (código, nome) e uma geometria (o polígono da fronteira).
- **Centroide:** o "centro de gravidade" do polígono. Usamo-lo como ponto representativo do concelho. Em polígonos
  côncavos o centroide pode cair fora do concelho; nesses casos usamos um *ponto representativo*, que fica garantidamente
  dentro do polígono.
- **EPSG:3763 vs EPSG:4326:** o EPSG:3763 (PT-TM06) é o sistema oficial português, em metros, onde o cálculo de
  centroides e áreas é correto. O EPSG:4326 (WGS84) é o sistema do GPS, em graus de latitude/longitude, e é o que a API
  do Open-Meteo pede. Calculamos em 3763 e convertemos o resultado para 4326.

## 4. Método

Implementámos o script `src/data/open_meteo/centroides/centroides_concelhos.py` (Python, `geopandas` + `pyogrio`), que:

1. Lista as camadas do GeoPackage e escolhe a dos municípios (`cont_municipios`). Inspecionamos antes de assumir.
2. Encontra as colunas do código (`dtmn`) e do nome (`municipio`).
3. Junta (`dissolve`) eventuais polígonos repetidos do mesmo código, para garantir uma linha por concelho.
4. Converte as geometrias para EPSG:3763 e calcula o centroide e a área (km²).
5. Se o centroide cair fora do polígono, usa o ponto representativo.
6. Converte o ponto para EPSG:4326 e arredonda a 4 casas decimais (~11 m), para o resultado ser determinístico.
7. Valida o resultado (secção 7) e escreve o CSV.

Os caminhos de entrada e saída são relativos à pasta do script, por isso o script funciona seja qual for a pasta a
partir da qual o corremos.

## 5. Execução

Na raiz do projeto, com o ambiente virtual ativo:

```bash
pip install geopandas pyogrio
python src/data/open_meteo/centroides/centroides_concelhos.py
```

Output relevante:

```text
Camadas: ['cont_areas_administrativas', 'cont_distritos', 'cont_freguesias', 'cont_municipios', 'cont_nuts1', 'cont_nuts2', 'cont_nuts3', 'cont_trocos', 'layer_styles', 'inf_fonte_troco']
A usar a camada: cont_municipios
Colunas: [...] | CRS: EPSG:3763 | linhas: 278
Escrevi 278 concelhos em .../concelhos_centroides.csv
metodo_ponto
centroide               276
ponto_representativo      2
```

## 6. Resultado

Ficheiro: `src/data/open_meteo/centroides/concelhos_centroides.csv` (CSV, UTF-8, ~20 KB, 278 linhas + cabeçalho).

### Dicionário de dados

| Coluna | Tipo | Descrição | Exemplo |
|---|---|---|---|
| `concelho_cod` | String (4 dígitos) | Código DTMN do concelho (2 dígitos do distrito + 2 do município) | `1106` |
| `concelho_nome` | String | Nome oficial do concelho | `Lisboa` |
| `lat` | Float | Latitude do ponto, WGS84 (EPSG:4326) | `38.7377` |
| `lon` | Float | Longitude do ponto, WGS84 (EPSG:4326) | `-9.1568` |
| `metodo_ponto` | String | `centroide` ou `ponto_representativo` | `centroide` |
| `area_km2` | Float | Área do concelho em km², calculada em EPSG:3763 | `100.1` |
| `fonte` | String | Origem dos dados (linhagem) | `DGT CAOP2025 Continente` |

### Chave lógica

```text
concelho_cod
```

O código é guardado como texto, com zeros à esquerda (`0101`), para não se perder o zero inicial.

### Concelhos com ponto representativo

| Código | Concelho | Motivo |
|---|---|---|
| `0816` | Vila Real de Santo António | Forma recortada: o centroide cai fora do polígono |
| `1708` | Peso da Régua | Forma recortada: o centroide cai fora do polígono |

## 7. Validações

O script falha (ou avisa) se alguma destas condições não se verificar:

| Validação | Resultado |
|---|---|
| Códigos de concelho únicos | ✓ |
| Coordenadas dentro do continente (lat 36,9–42,2; lon -9,6 a -6,1) | ✓ |
| Número de concelhos = 278 | ✓ |

## 8. Decisões e limitações

- **Um ponto representa um concelho inteiro.** O centroide é geométrico e não tem em conta onde vive a população.
  Em concelhos grandes ou montanhosos (por exemplo, Seia), o ponto pode cair numa zona alta e pouco habitada, mais fria
  do que a sede de concelho. Uma melhoria possível seria usar um centroide ponderado pela população.
- **Grelha do ERA5-Land.** O Open-Meteo devolve o valor da célula da grelha (~10 km) mais próxima do ponto. Concelhos
  pequenos e vizinhos (por exemplo, na Área Metropolitana de Lisboa) podem ficar na mesma célula e ter dados iguais.
- **O ficheiro da CAOP não fica no Git.** Tem ~188 MB, acima do limite de 100 MB por ficheiro do GitHub, e é um dado
  público e oficial. No Git fica o script, o CSV resultante e esta documentação. O GeoPackage vai para a zona raw do
  Object Storage (SeaweedFS).

## 9. Evidências

- Commit `8e0e192`: script e CSV gerado.
- _Acrescentar print do output da execução._

## Referências

- [DGT — CAOP](https://www.dgterritorio.gov.pt/cartografia/cartografia-tematica/caop)
- [Open-Meteo — Historical Weather API](https://open-meteo.com/en/docs/historical-weather-api)
- [GeoPandas](https://geopandas.org/)
