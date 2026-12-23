# 13 — Qualidade, privacidade, ética e rastreabilidade

## Decisão de qualidade

O registo de 18/12/2026 em 01_pipeline_batch.md documenta as validações de energia_gold.py. As regras automáticas verificam campos obrigatórios, domínio e unicidade. O processo interrompe a escrita Gold em caso de falha. A equipa deve localizar a fonte e a chave afetadas, corrigir a preparação quando justificado e repetir as verificações antes de publicar.

| Fonte | Chave | Válidos | Inválidos | Nulos obrigatórios | Domínio inválido | Duplicados |
|---|---|---:|---:|---:|---:|---:|
| E-REDES | Município, ano, mês | 16 680 | 0 | 0 | 0 | 0 |
| Open-Meteo | Município, ano, mês | 16 680 | 0 | 0 | 0 | 0 |
| PORDATA | Município, ano | 1 390 | 0 | 0 | 0 | 0 |

O domínio inclui meses de 1 a 12, anos de 2021 a 2025, população positiva e consumos municipais mensais não negativos. Os 305 valores negativos observados no RAW podem incluir acertos. A regra de não negatividade incide sobre os totais agregados. Remover automaticamente acertos individuais alteraria a reconciliação. A soma de referência é 227 689 752 420,753 kWh.

A validação Trino de 20/12/2026 (evidência 16) apresenta 3 336 linhas e chaves distintas, 278 municípios e 18 distritos em cada ano. Não sinaliza falhas de distrito, mês, clima ou consumo. As consultas complementares não devolveram anomalias de cobertura anual ou correspondência geográfica, nem duplicados por janela e município. A ausência de duplicados, por si só, não prova que existam eventos. A evidência de ingestão e atualização incremental é descrita em 06_structured_streaming_gold.md.

## Percurso e origem dos indicadores

| Origem | Transformação e destino | Utilização |
|---|---|---|
| E-REDES e Open-Meteo mensais, PORDATA anual | Junções em energia_gold.py por concelho e período, Gold consumo_clima_populacao_mensal | Trino e gráficos 1, 2 e 3 |
| Gold mensal e dim_concelhos_distritos | Associação territorial, agregação anual ou mensal e classificação por distrito e ano | Gráficos 5 e 6 |
| producer_energia.py, tópico energia-consumo-eventos | energia_streaming_gold.py, janela de um minuto, watermark de dois minutos e MERGE em consumo_streaming_janela_1m | Gráfico 4, simulação |

O código municipal permite seguir a mesma unidade territorial. A execução batch documentada tem run_id 20261218T230137Z. Os eventos têm identificadores próprios e instante de ocorrência. Para reproduzir um resultado, conservar a revisão Git, o período selecionado, a consulta, o log e, quando disponíveis, os identificadores dos snapshots Iceberg. A população anual repete-se em cada mês. O indicador anual por habitante soma energia e divide uma vez pela população validada do ano.

## Segurança e minimização

Os campos analíticos descritos referem-se a municípios, meteorologia e totais populacionais. Não identificam diretamente consumidores. Os eventos simulados representam municípios. Manter esse nível de agregação e evitar introduzir identificadores de clientes, moradas ou contadores. Rever separadamente contas de administração, caminhos locais, mensagens de erro, exportações e registos de acesso, que podem conter dados pessoais ou segredos.

Na configuração Superset revista, o serviço web publica a porta 8088 em 127.0.0.1 e o PostgreSQL de metadados não publica uma porta no anfitrião. O Git ignora o .env local do Superset. A imagem Superset 6.0.0 e o PostgreSQL 17.6 têm versões definidas. Antes da entrega, verificar os restantes Compose, credenciais em configurações e histórico, ficheiros YAML dentro do ZIP exportado e evidências. A exclusão do .env não cobre esses artefactos.

## Cenário de pedido de apagamento

1. Confirmar a identidade e delimitar o pedido com o responsável pelo tratamento. Procurar os identificadores nas fontes e registos operacionais, evitando recolher informação adicional desnecessária.
2. Quando só existam totais municipais sem ligação individual, documentar essa conclusão. Não subtrair um valor estimado ao município. Se houver dados identificáveis abrangidos, definir com o responsável o âmbito da remoção e as obrigações de conservação.
3. Corrigir a origem e impedir reingestão. Reprocessar as partições afetadas e atualizar derivados, caches e exportações. Rever mensagens retidas e estado do streaming se o fluxo estiver abrangido.
4. Verificar snapshots Iceberg, ficheiros Parquet antigos, réplicas e backups. Planear expiração e limpeza segundo a política de retenção e as dependências. Restringir o acesso às cópias pendentes e reaplicar remoções em caso de restauro.
5. Validar o resultado, registar a decisão e comunicar a conclusão. Este procedimento é conceptual e não implica apagar dados durante a demonstração.

## Limites de interpretação

A cobertura é Portugal continental. Os totais municipais incluem atividades económicas. Um valor elevado em Sines não demonstra consumo doméstico elevado por residente. A evolução conjunta da temperatura e da eletricidade pode refletir sazonalidade e composição setorial. Não permite atribuir causalidade à temperatura. Manter a simulação separada das estatísticas oficiais.

Documento preparado com apoio de ChatGPT (OpenAI) a partir dos registos técnicos 01 e 06, configurações Superset e evidência 16. A revisão integral do repositório e a validação pelo grupo permanecem pendentes.
