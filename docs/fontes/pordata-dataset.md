# Caracterização da fonte de dados

> Projeto Integrado de Big Data | 2026/2027  
> Análise do Consumo de Energia Elétrica em Portugal: Relação com as Condições Meteorológicas e a População Residente

## 1. Identificação da fonte

| Campo | Descrição |
|---|---|
| Fonte | PORDATA — Base de Dados Portugal Contemporâneo |
| Dataset | População residente: total |
| Entidade responsável pela plataforma | Fundação Francisco Manuel dos Santos (FFMS) |
| Entidade produtora | Instituto Nacional de Estatística (INE) |
| Domínio | Demografia |
| Indicador | Número total de residentes |
| Unidade de medida | Indivíduos |
| Âmbito geográfico do ficheiro | Portugal Continental (exclui ilhas) |
| Período temporal | 2021–2025 |
| Ficheiro | `population.csv` |
| Formato | csv |
| Encoding | UTF-8 |
| URL | [PORDATA — População residente: total](https://www.pordata.pt/municipios/populacao+residente+total-359) |

## 2. Estrutura dos dados

O dataset apresenta uma estrutura tabular com sete colunas relevantes, organizadas em **wide format**, em que cada ano corresponde a uma coluna distinta.

### Dicionário de dados original

| Coluna | Tipo de dados | Descrição |
|---|---|---|
| `Âmbito Geográfico` | String | Nível de agregação geográfica |
| `Zona` | String | Nome do município ou região geográfica |
| `2021` | Integer | População residente em 2021 |
| `2022` | Integer | População residente em 2022 |
| `2023` | Integer | População residente em 2023 |
| `2024` | Integer | População residente em 2024 |
| `2025` | Integer | População residente em 2025 |

## 3. Formato dos dados

| Característica | Descrição |
|---|---|
| Formato original | Comma Separated Values File (`.csv`) |
| Tipo de dados | Estruturados |
| Organização | Tabular |
| Representação | Wide format |
| Colunas relevantes | 7 |
| Formato previsto na zona raw | csv |
| Formato proposto na zona curated | Parquet |

## 4. Volume de dados

| Métrica | Valor |
|---|---:|
| Dimensão do ficheiro | 28,01 Kb |
| Linhas de dados | 310 |
| Colunas relevantes | 7 |
| Anos de referência | 5 |
| Observações populacionais (incluindo agregações) | 1550 |
| Municípios | 278 |

### Distribuição por âmbito geográfico

| Âmbito geográfico | Linhas |
|---|---:|
| Município | 278 |
| NUTS III | 24 |
| NUTS II | 7 |
| NUTS I | 1 |
| **Total** | **310** |

### Volume estimado após transformação

Como o projeto abrange exclusivamente os municípios de Portugal Continental, uma vez que a E-REDES não tem cobertura nas ilhas e não opera na Madeira nem nos Açores, serão consideradas apenas as linhas classificadas como `Município`.

Após a transformação para long format:

```text
278 municípios × 5 anos = 1390 registos
```

## 5. Frequência de atualização

| Característica | Descrição |
|---|---|
| Granularidade temporal | Anual |
| Frequência de atualização | Anual |
| Entidade produtora | INE |
| Entidade divulgadora | PORDATA |
| Data de revisão referida na caracterização anterior | 22/06/2026 |
| Método de recolha proposto | Exportação de ficheiro Excel |
| Tipo de ingestão | Batch |

Os dados relativos à população residente são provenientes das estimativas produzidas pelo INE. A classificação geográfica segue a nomenclatura NUTS 2024, segundo a caracterização anterior da fonte. A possibilidade de revisões retroativas justifica a utilização de funcionalidades do Apache Iceberg, nomeadamente snapshots e time travel, para acompanhar diferentes versões das tabelas.

## 6. Licenciamento

| Campo | Descrição |
|---|---|
| Entidade produtora | Instituto Nacional de Estatística (INE) |
| Entidade distribuidora | PORDATA — Fundação Francisco Manuel dos Santos |
| Licença da informação estatística disponibilizada pelo INE | CC BY 4.0 |
| Condições da plataforma | Termos de utilização da PORDATA |
| Atribuição | INE — Estimativas Anuais da População Residente, via PORDATA |
| Finalidade do projeto | Académica e não comercial |
| Dados pessoais | Não contém dados pessoais identificáveis |

Referência: [Termos legais da PORDATA](https://www.pordata.pt/termos+legais).

## 7. Estrutura proposta para a zona curated

| Campo | Tipo | Descrição |
|---|---|---|
| `municipality_id` | String | Código oficial do município (centroide geográfico)|
| `municipality_name` | String | Nome do município |
| `year` | Integer | Ano de referência |
| `population` | Integer | População residente |

### Chave lógica

```text
municipality_id + year
```

Esta estrutura facilitará a integração com os dados da E-REDES e do Open-Meteo. Para associar os dados populacionais anuais aos consumos mensais, será utilizada a população do respetivo município e ano. O indicador de consumo por residente representa o consumo total municipal dividido pela população residente, não necessariamente o consumo doméstico individual.

## Referências

- [PORDATA — População residente: total](https://www.pordata.pt/municipios/populacao+residente+total-359)
- [PORDATA — Termos legais](https://www.pordata.pt/termos+legais)
- [Instituto Nacional de Estatística](https://www.ine.pt/)
