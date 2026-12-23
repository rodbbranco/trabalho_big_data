# Aceitação técnica após be54564

> **Atualização de 20/12/2026** — Ver [fecho técnico](17_fecho_tecnico.md) para a persistência após oito reinícios, a validação do filtro em 2021 e 2025, os 18 distritos, a publicação dos painéis e a autenticação MongoDB. O documento abaixo preserva o estado da revisão inicial.

## Estado de referência

O controlo offline confirmou a reconciliação de 16 680 totais mensais, os dois benchmarks v2 e a integridade da exportação original. O grupo validou os cinco Compose com variáveis descartáveis e obteve no Trino 16 680 linhas Gold, 278 municípios, 278 linhas na dimensão, 18 distritos e 24 eventos. O commit be54564 está sincronizado com a branch 20261218_V2.

## Acesso MongoDB

Na raiz, correr `python src/tests/verificar_mongodb.py` com pymongo instalado. O teste utiliza a configuração do projeto e, se esta não existir, pede as credenciais atuais de forma interativa. A palavra-passe não é gravada. Confirma utilizador autenticado e 1 390 documentos em energia.open_meteo_raw. Não recarregar a coleção para resolver uma falha de ligação.

Para utilizar os restantes clientes, seguir a secção MongoDB do README. A autenticação temporária do teste não configura o ficheiro local. A alteração do código não muda a palavra-passe de uma conta já existente. Se a antiga credencial publicada estiver ativa, alterar a palavra-passe numa sessão autenticada e sincronizar a configuração local, sem guardar segredos na documentação.

## Painéis importados em 20/12/2026

A exportação original de seis gráficos permanece como referência para o teste offline. Os dois ZIPs adicionais reutilizam os gráficos e os datasets originais, com identificadores de dashboard distintos e estado de rascunho. Após a leitura dos YAML, ambos foram importados e abertos no Superset do grupo. Os gráficos e datasets já existiam nessa instalação. A reprodução numa máquina independente continua por testar. A versão de referência para os resultados históricos é 2025.

1. Em Dashboards, importar src/analytics/superset/dashboard_historico.zip e depois dashboard_streaming.zip. Manter a substituição de objetos desativada. Se for exigida, cancelar e usar uma instância de ensaio independente ou duplicar o painel pela interface.
2. Confirmar no histórico cinco gráficos. A primeira fila contém a evolução anual, o Top 10 e a série mensal. A segunda contém os dois rankings distritais, cada um com meia largura e altura de 72 unidades. Verificar os 18 rótulos por gráfico.
3. Aplicar 2025, 2021 e novamente 2025. Em 2025, verificar Sines com cerca de 47,8 mil kWh por habitante e Lisboa com pico em dezembro. Apenas os gráficos funcionais 2, 5 e 6 respondem ao ano. Verificar as unidades dos dois rankings em GWh.
4. Confirmar um gráfico de simulação no segundo painel, sem filtro anual. O gráfico usa janelas de minuto e três municípios. Comparar com a consulta Q4 do ficheiro consultas_gold_parte_II.sql.
5. Registar o resultado e capturas sem dados de conta. Se forem feitas alterações pela interface, exportar as versões aceites e rever o relatório e o README antes da entrega.

## Evidências observadas em 20/12/2026

| Teste | Resultado |
|---|---|
| MongoDB | Primeira tentativa recusada. Nova autenticação interativa bem-sucedida, 1 390 documentos em energia.open_meteo_raw, MONGODB CHECK OK. Configuração permanente e rotação da credencial por confirmar. |
| Importação | Ambos os painéis abriram em Draft. A versão original foi preservada. |
| Histórico, 2025 | Cinco gráficos. Filtro Ano associado a três. Sines lidera com cerca de 47,8 mil kWh por habitante. Lisboa regista o pico em dezembro, 873,31 GWh. |
| Distritos | Duas colunas de igual largura. A captura mostra apenas a parte superior dos rankings. Conferir os 18 rótulos ao deslocar a página. |
| Streaming | Gráfico de largura total com Coimbra, Lisboa e Porto, dois grupos de três barras e sem seletor de ano visível. A captura demonstra a visualização dos dados persistidos. |
| Alteração de ano no novo histórico | Por confirmar na versão separada. |

A exportação original permanece no repositório para rastreabilidade. Os painéis novos partilham objetos com a versão original. Não eliminar gráficos nem datasets para limpar a lista de dashboards.

## Confirmação funcional no ambiente de destino

Em 2021, comparar Sines (cerca de 55,6 mil kWh por habitante), Lisboa enquanto município líder (cerca de 2 680 GWh) e o pico do distrito de Lisboa (cerca de 807,75 GWh) com os valores de 2025. As séries de cinco anos devem manter-se. Repor 2025 após o teste.
