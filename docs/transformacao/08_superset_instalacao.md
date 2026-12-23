# 08 — Apache Superset e ligação ao Trino (Parte II)

## Objetivo

Instalar uma aplicação Apache Superset independente, ligar à instância existente do Trino e construir um dashboard de seis visualizações com dados batch reais e eventos de streaming sintéticos claramente identificados.

## Decisões técnicas

- Superset `apache/superset:6.0.0`, PostgreSQL `postgres:17.6` para metadados; versões fixadas.
- Driver `trino[sqlalchemy]==0.339.0` e `psycopg2-binary==2.9.11`, instalados em imagem própria.
- PostgreSQL guarda os dashboards e configurações num volume nomeado `energia-superset_superset_metadata` (não é backup).
- A aplicação está ligada à rede Docker já existente de Trino e exposta apenas em `127.0.0.1:8088` no Windows.
- Os segredos são gerados localmente em `src/superset/.env`, excluídos do Git e do Docker build context.
- Não executar `docker compose down -v`; isso elimina volumes e metadados.
- Separar sempre as métricas reais E-REDES/PORDATA/Open-Meteo dos eventos sintéticos do streaming.

## Estrutura

- `src/docker-compose-superset.yml`
- `src/superset/Dockerfile`
- `src/superset/superset_config.py`
- `src/superset/.env.example`
- `src/superset/generate_env.py`
- `src/superset/.gitignore`
- `src/superset/.dockerignore`

## Fase 1 — Preparação e validação (CMD Windows)

Na raiz do repositório, verificar a branch:

```cmd
git status -sb
```

Gerar segredos localmente (não imprime o seu conteúdo, não substitui um .env existente):

```cmd
"%LOCALAPPDATA%\TrabalhoBD_Eredes_venv\Scripts\python.exe" src\superset\generate_env.py
```

Confirmar que `SEAWEEDFS_NETWORK` em `src/superset/.env` coincide com a rede do Trino. O gerador copia o nome do laboratório de origem. Noutro computador, editar apenas essa linha local. Se o CMD já definir esta variável, confirmar que tem o mesmo valor. Preservar as chaves do ambiente existente.

```cmd
docker inspect energia-analytics-trino-1 --format "{{range $k, $v := .NetworkSettings.Networks}}{{$k}} {{end}}"
findstr /B /C:"SEAWEEDFS_NETWORK=" src\superset\.env
```

Validar a configuração Docker Compose com saída silenciosa.

```cmd
docker compose --env-file src\superset\.env -p energia-superset -f src\docker-compose-superset.yml config --quiet
echo Codigo Compose: %ERRORLEVEL%
```

A execução correta devolve `Codigo Compose: 0`. Não criar os containers antes de rever este teste.

## Fase 2 — Build e bootstrap (após validação)

```cmd
docker compose --env-file src\superset\.env -p energia-superset -f src\docker-compose-superset.yml build superset
docker compose --env-file src\superset\.env -p energia-superset -f src\docker-compose-superset.yml up -d
docker compose --env-file src\superset\.env -p energia-superset -f src\docker-compose-superset.yml exec superset superset db upgrade
docker compose --env-file src\superset\.env -p energia-superset -f src\docker-compose-superset.yml exec superset superset fab create-admin
docker compose --env-file src\superset\.env -p energia-superset -f src\docker-compose-superset.yml exec superset superset init
```

A criação do utilizador admin é interativa para não colocar a palavra-passe nos argumentos da linha de comandos. A aplicação deverá estar disponível em `http://127.0.0.1:8088` após a inicialização.

## Fase 3 — Ligação Trino e importação

Para reproduzir o dashboard, seguir o [guia de importação](10_superset_importacao_validacao.md). A exportação inclui a ligação **BigData - Energia Portugal**. Verificar a ligação importada antes de criar outra. Para configuração manual, usar o URI de referência do laboratório.

```text
trino://trino@energia-analytics-trino-1:8080/iceberg/analytics
```

Ajustar o anfitrião e a autenticação ao ambiente de destino. Na rede local de referência, o Trino aceita esta ligação sem palavra-passe. Confirmar a disponibilidade das tabelas `consumo_clima_populacao_mensal`, `dim_concelhos_distritos` e `consumo_streaming_janela_1m` em `iceberg.analytics`. A criação do administrador destina-se à primeira instalação.

```cmd
curl.exe -fsS http://127.0.0.1:8088/health
```

## Observações e evidências

Registar o código de saída de `docker compose config --quiet`, `docker ps`, verificação `/health`, teste de ligação ao Trino e prints do dashboard. Não preencher antecipadamente resultados ainda não executados.

## Registo de utilização de IA

Assistência à conceção dos ficheiros Docker, configuração sem credenciais no Git e desenho do procedimento de validação. Todo o código e comandos devem ser executados e validados localmente antes de serem dados como concluídos.

## Referências

- Documentação Apache Superset — Docker builds: https://superset.apache.org/admin-docs/installation/docker-builds/
- Documentação Apache Superset — Configuração e SECRET_KEY: https://superset.apache.org/admin-docs/configuration/configuring-superset/
- Documentação Apache Superset — Trino: https://superset.apache.org/user-docs/databases/supported/trino/
