# Ingestão e preparação dos consumos da E-REDES

Usamos dois scripts para poder repetir a preparação a partir da mesma extração.
## Como reproduzir no Windows

Cada elemento pode executar a recolha no seu PC com Python, Docker Desktop e uma cópia atualizada do repositório. Abrimos o PowerShell na raiz do projeto, onde se encontram as pastas `src` e `documentacao`.

Na primeira utilização, preparamos o ambiente Python do projeto.

```powershell
py -m venv .venv
.\.venv\Scripts\python.exe -m pip install boto3 pyarrow
```

Com o Docker Desktop em execução, iniciamos o SeaweedFS. Se já estiver em execução para a PORDATA ou a Open-Meteo, usamos essa mesma instância e passamos diretamente aos scripts.

```powershell
docker compose -f .\src\docker-compose.yml up -d
docker compose -f .\src\docker-compose.yml logs -f s3-init
```

Quando aparecerem os buckets `raw`, `curated` e `analytics`, podemos sair da visualização dos logs com Ctrl+C. Executamos o primeiro comando abaixo e, quando aparecer «Ingestão concluída», executamos o segundo.

```powershell
.\.venv\Scripts\python.exe .\src\ingest\e_redes\raw.py
.\.venv\Scripts\python.exe .\src\ingest\e_redes\curated.py
```

Com o CSV já disponível no bucket `raw`, basta executar o segundo comando para repetir a preparação. Podemos consultar os ficheiros no navegador local em [raw/e-redes](http://localhost:8888/buckets/raw/e-redes/) e [curated/e-redes](http://localhost:8888/buckets/curated/e-redes/).

## Dados e verificações

O primeiro script pede à API o período de janeiro de 2021 a dezembro de 2025, verifica a presença dos 60 meses e guarda o CSV em `s3://raw/e-redes/consumos-2021-2025.csv`. O segundo lê esse objeto, valida a data e conserva os códigos territoriais como texto. Verificamos o código municipal contra a tabela de centroides da CAOP incluída no repositório.

| Objeto em `s3://curated/e-redes/` | Conteúdo | Chave |
|---|---|---|
| `concelhos.parquet` | Distritos e municípios com nomes e códigos | concelho_cod |
| `consumo_mensal_2021-2025.parquet` | Identificação territorial, ano, mês e consumo_kwh somado sobre freguesias e níveis de tensão | concelho_cod, ano, mes |

Usamos decimais exatos em kWh com três casas. Contabilizamos os agregados distritais OUTROS separadamente e verificamos a soma das duas parcelas antes de escrever. Voltamos a ler cada Parquet no SeaweedFS e comparamos o conteúdo com a tabela calculada. Uma repetição escreve nos mesmos caminhos.

Na execução de 6 de dezembro de 2026 obtivemos 278 municípios e 16 680 observações mensais. O consumo municipal totalizou 227 689 752 420,753 kWh, valor que coincide com o controlo do Excel. Os 1 477 registos OUTROS somaram 2 804 599 357,247 kWh. O total do CSV foi 230 494 351 778,000 kWh.

Na comparação com o Excel V2, os quatro campos territoriais coincidiram nos 278 concelhos. As 16 680 combinações de concelho, ano e mês coincidiram nas duas fontes, com o mesmo consumo até 0,001 kWh em cada linha.