# Passo 4: Partilha dos dados raw do Open-Meteo (snapshot)

> Projeto Integrado de Big Data | 2026/2027  
> Análise do Consumo de Energia Elétrica em Portugal: Relação com as Condições Meteorológicas e a População Residente

## 1. Objetivo

A ingestão completa do Open-Meteo demorou cerca de 3 dias por causa do limite diário da API (ver
`03_ingestao_open_meteo.md`). Para que todos os elementos do grupo, e a docente, tenham exatamente os mesmos dados raw
sem voltarem a chamar a API, publicamos um **snapshot versionado** da zona raw.

Assim garantimos:

- **Reprodutibilidade:** qualquer pessoa reconstrói a zona raw do Open-Meteo em minutos.
- **Integridade:** cada ficheiro é verificado com SHA-256 antes de ser carregado.
- **Linhagem:** o snapshot tem versão (`v1`) e está ligado a uma tag do repositório.
- **Respeito pelos termos da API:** não multiplicamos pedidos ao Open-Meteo.

## 2. Alternativas consideradas

| Opção | Porque não a escolhemos |
|---|---|
| Fazer commit dos JSON no Git | Os dados em bruto ficariam no histórico para sempre (mesmo raciocínio que nos levou a deixar a CAOP fora do Git). |
| Partilhar por Google Drive / WeTransfer | Não fica ligado à versão do código e não há forma de verificar se o ficheiro chegou intacto. |
| Copiar o volume Docker do SeaweedFS | Depende do formato interno do SeaweedFS; deixa de servir se mudarmos de versão ou de tecnologia (ex.: MinIO). |
| Cada elemento repetir a ingestão | ~3 dias por pessoa e o triplo da carga na API. |
| **Snapshot + manifesto + GitHub Release** | **Escolhida:** versionado, ligado ao repositório, fora do histórico do Git, com integridade verificável. |

## 3. O snapshot `v1`

| Campo | Valor |
|---|---|
| Ficheiro | `open_meteo_raw_v1.tar.gz` |
| Gerado em | 2026-12-08 12:52 UTC |
| Conteúdo | 1 390 pedidos (278 concelhos × 5 anos) = 2 780 ficheiros (JSON + `.meta.json`) + `MANIFEST.json` |
| Tamanho descomprimido | 30,4 MB |
| Tamanho comprimido | 6,8 MB |
| SHA-256 do arquivo | `cda253dc272d196360e2fe17ce4918ae893db0cce7bbaaca2cf4be232161966f` |
| Publicação | GitHub Release, tag `dados-open-meteo-v1` (https://github.com/rodbbranco/trabalho_big_data/releases/tag/dados-open-meteo-v1) |
| Licença | Weather data by Open-Meteo.com, CC BY 4.0 |

A licença CC BY 4.0 permite redistribuir os dados desde que a fonte seja atribuída. A atribuição vai no
`MANIFEST.json` e na descrição do release. O repositório é privado, por isso só os colaboradores conseguem descarregar
o anexo.

### Conteúdo do `MANIFEST.json`

```json
{
  "criado_em_utc": "2026-12-08T12:52:36+00:00",
  "origem": "s3://raw/open_meteo/",
  "licenca": "Weather data by Open-Meteo.com, CC BY 4.0 (https://open-meteo.com/en/terms)",
  "ficheiros": [
    { "chave": "open_meteo/daily/ano=2021/concelho=0101.json", "bytes": 20363, "sha256": "..." },
    "..."
  ],
  "n_pedidos": 1390
}
```

## 4. Script

`src/ingest/open_meteo/open_meteo_snapshot.py` tem duas ações:

| Ação | O que faz |
|---|---|
| `exportar` | Lê `s3://raw/open_meteo/`, ignora pedidos sem recibo (`.meta.json`), grava tudo num `.tar.gz` com o `MANIFEST.json` e mostra o SHA-256 do arquivo. |
| `importar` | Lê o `.tar.gz`, verifica o tamanho e o SHA-256 de cada ficheiro contra o manifesto e carrega-o em `s3://raw/open_meteo/`. Salta o que já existe (idempotente). Carrega os dados antes dos recibos, como na ingestão original. Recusa caminhos fora de `open_meteo/`. |

## 5. Como publicámos (quem tem os dados)

```bash
# 1. Exportar a zona raw do Open-Meteo
python src/ingest/open_meteo/open_meteo_snapshot.py exportar
```

Resultado: `Exportados 1390 pedidos (2780 ficheiros) para open_meteo_raw_v1.tar.gz` e o SHA-256 do arquivo.

2. No GitHub: **Releases → Draft a new release**.
3. Tag: `dados-open-meteo-v1` ("Create new tag").
4. Título: "Snapshot raw Open-Meteo v1 (2021–2025, 278 concelhos)".
5. Descrição: SHA-256, data de geração e "Weather data by Open-Meteo.com, CC BY 4.0".
6. Anexar `open_meteo_raw_v1.tar.gz` e **Publish release**.

O `.tar.gz` está no `.gitignore`: nunca entra no histórico do Git, só no release.

## 6. Como reproduzir (restantes elementos do grupo)

### Pré-requisitos

- Docker Desktop em execução.
- Repositório atualizado (`git pull`).
- Ambiente Python do projeto ativo, com `boto3` instalado (`pip install boto3`).

### Passos

**1. Descarregar** o `open_meteo_raw_v1.tar.gz` da página do release `dados-open-meteo-v1` e colocá-lo na raiz do
repositório.

**2. Verificar a integridade do arquivo.** O valor tem de ser igual ao SHA-256 da secção 3.

macOS / Linux:

```bash
shasum -a 256 open_meteo_raw_v1.tar.gz
```

Windows (PowerShell):

```powershell
Get-FileHash open_meteo_raw_v1.tar.gz -Algorithm SHA256
```

**3. Levantar o SeaweedFS** (cria também os buckets `raw`, `curated` e `analytics`):

```bash
docker compose -f src/docker-compose.yml up -d
docker compose -f src/docker-compose.yml ps -a
```

Esperado: `energy-seaweedfs` em `Up` e `s3-init` em `Exited (0)`.

**4. Importar o snapshot:**

```bash
python src/ingest/open_meteo/open_meteo_snapshot.py importar open_meteo_raw_v1.tar.gz
```

Esperado:

```text
Snapshot de 2026-12-08T12:52:36+00:00: 1390 pedidos. Weather data by Open-Meteo.com, CC BY 4.0 (...)
Importação concluída: 2780 ficheiros novos, 0 já existiam em s3://raw/open_meteo/
```

Se o comando for repetido, o resultado passa a `0 ficheiros novos, 2780 já existiam`: não há duplicados.
Se algum ficheiro estiver corrompido, o script para com `Integridade falhou em ...` e não carrega esse ficheiro.

**5. Confirmar no browser:** http://localhost:8888/buckets/raw/open_meteo/daily/ deve mostrar as pastas
`ano=2021` a `ano=2025`, cada uma com 556 ficheiros (278 JSON + 278 `.meta.json`).

**6. Continuar o pipeline** normalmente (por exemplo, `src/transform/open_meteo_raw_to_curated.py --modo s3`). Como
o input é igual, o resultado é igual ao de quem fez a ingestão.

## 7. Limitações

- O snapshot é uma fotografia: dados que a API publique depois (por exemplo, correções do ERA5) só entram num
  snapshot `v2`, gerado depois de uma nova ingestão.
- O anexo do release vive no GitHub; se o repositório for apagado, o snapshot também desaparece.
- O `.tar.gz` em si não é reprodutível byte a byte entre exportações (inclui a data de geração), mas o conteúdo de
  cada ficheiro é verificável pelo manifesto.
