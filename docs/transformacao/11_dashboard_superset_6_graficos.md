# 11 — Dashboard de energia elétrica — seis gráficos

> Os números abaixo identificam os gráficos da exportação original. No [formato separado](16_aceitacao_tecnica.md), o gráfico 4 fica no painel de streaming e os outros cinco no histórico. O [painel anual](18_gold_anual_pordata.md) tem cinco visualizações próprias.


O dashboard **Consumo de Energia Elétrica em Portugal (2021–2025)** foi publicado no Superset do grupo. A análise histórica abrange 278 municípios de Portugal continental. O gráfico 4 mostra apenas dados simulados.

## Como reproduzir

Seguir os guias [08](08_superset_instalacao.md), [09](09_dim_concelhos_distritos.md) e [10](10_superset_importacao_validacao.md). O ZIP importável fica em `src/analytics/superset/dashboard_energia_portugal_2021_2025.zip`. As cinco consultas virtuais estão em `src/analytics/sql/`. A importação numa instalação independente continua por testar.

Para reconstruir manualmente, selecionar **BigData - Energia Portugal** no SQL Lab, executar cada consulta individualmente e guardar como dataset virtual. Para o gráfico 1, usar diretamente a tabela física. A ordem abaixo corresponde às duas linhas do dashboard, da esquerda para a direita.

## 1. Evolução anual

A tabela física `iceberg.analytics.consumo_clima_populacao_mensal` fornece o eixo `ano`. Usar barras verticais e a métrica `SUM(CAST(consumo_kwh AS DOUBLE)) / 1000000000.0` em TWh. O intervalo depende da cobertura da Gold. Na exportação, o gráfico não tem um filtro explícito para o intervalo 2021–2025. Se o horizonte mudar, rever o título e a seleção de anos.

## 2. Top 10 por habitante

- Consulta `superset_02_top10_ano.sql` e dataset `viz_02_top10_municipios_ano`.
- Barras horizontais por `municipio`, ordenadas por `MAX(kwh_por_habitante)` decrescente de cima para baixo.
- O numerador soma o consumo anual de todos os setores. O denominador é a população residente do ano, contabilizada uma vez por município. O indicador inclui a atividade económica.
- A janela SQL desempata pelo código municipal. Esperam-se 50 linhas, dez por ano. Em 2025, Sines liderou com 47 845,86 kWh por habitante, seguido de Vila Velha de Ródão e Aljustrel.
- A contagem de populações distintas ignora nulos. Validar também a presença dos 12 valores mensais de população com o controlo adicional do guia 10.

## 3. Consumo e temperatura

- Consulta `superset_03_consumo_temperatura.sql` e dataset `viz_03_consumo_temperatura_mensal`.
- Gráfico misto mensal por `data_mes`, com barras de `MAX(consumo_twh)` à esquerda e linha de `MAX(temperatura_media_c)` à direita, em °C.
- Esperam-se 60 observações. A temperatura corresponde à média simples dos valores municipais. A comparação é descritiva.

## 4. Streaming sintético

- Consulta `superset_04_streaming_sintetico.sql` e dataset `viz_04_streaming_municipios`.
- Barras agrupadas por `janela_inicio_utc`, com granularidade de um minuto, séries por `municipio` e métrica `SUM(consumo_total_kwh)`.
- O teste de referência totalizou 24 eventos, seis agregados e 6 184,086 kWh. Novas execuções podem alterar estes números. O job termina ao processar os dados disponíveis e o dashboard exportado tem atualização automática desativada.
- Para demonstrar uma atualização, publicar um lote, executar o job do guia 06, confirmar os resultados no Trino e atualizar o dashboard.

## 5. Município líder por distrito

- Consulta `superset_05_municipios_vencedores_distrito.sql` e dataset `municipio_lider_consumo_distrito_anual`.
- Barras horizontais por `distrito_municipio`. O SQL soma os kWh anuais de cada município, seleciona o maior por distrito e ano e desempata pelo menor código municipal.
- A coluna `consumo_anual_mwh` é arredondada a duas casas decimais em MWh. A métrica `SUM(consumo_anual_mwh) / 1000.0` converte para GWh. Aplicar esta conversão apenas no gráfico.
- Esperam-se 90 linhas antes do filtro e 18 depois.

## 6. Mês de pico por distrito

- Consulta `superset_06_mes_pico_distrito.sql` e dataset `viz_06_mes_pico_distrito_ano`.
- Barras horizontais por `rotulo_distrito_mes`. O SQL agrega primeiro todos os municípios do distrito por mês. Em caso de empate, seleciona o mês mais cedo.
- A métrica `MAX(consumo_gwh)` já está em GWh. Esperam-se 90 linhas antes do filtro e 18 depois.
- Em 2025, o distrito de Lisboa registou o pico em dezembro. O gráfico 5 mede o município durante o ano inteiro. As duas barras têm âmbitos geográficos e temporais diferentes.

## Filtro e leitura

O filtro **Ano** usa a coluna `ano` da tabela física, com seleção única obrigatória e valor inicial 2025. Aplicar aos gráficos 2, 5 e 6. Na exportação de referência, os respetivos identificadores são 8, 7 e 6. Ao importar, confirmar o âmbito pelos títulos. A descrição guardada no filtro só menciona os gráficos distritais. Sugestão para a próxima exportação — «Selecione o ano do Top 10 por habitante, dos municípios líderes e dos meses de pico por distrito.»

Manter os três gráficos sem filtro fixo de ano. No editor, a falta de uma seleção anual pode combinar resultados de vários anos. Validar os valores no dashboard com um ano selecionado. Recolher o painel lateral para dar espaço aos rótulos dos 18 distritos.

## Manutenção

Após alterações, exportar o dashboard, conferir as consultas, o filtro e a ligação e atualizar a soma de verificação do guia 10. Guardar as evidências de teste após rever o conteúdo. O grupo executou as consultas e publicou o dashboard. A revisão documental e a comparação com o ZIP tiveram apoio de IA.
