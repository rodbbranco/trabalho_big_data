"""Carrega as respostas JSON em bruto do Open-Meteo (zona raw do S3) no MongoDB.

Modelo de dados: 1 documento = 1 concelho x 1 ano (= 1 resposta da API).
  _id            "1106_2024"  (chave natural: concelho_cod + ano)
  concelho       {cod, nome}
  ano            2024
  localizacao    GeoJSON Point da célula da grelha (para consultas geoespaciais)
  resposta       o JSON devolvido pela API, sem alterações (listas por variável)
  linhagem       run_id, ingested_at_utc, url, sha256, chave S3 de origem
  carregado_em   data da carga no MongoDB

Boas práticas: upsert por _id (idempotente), verificação do SHA-256 antes de carregar,
índices criados pelo script, escrita em lotes (bulk_write).

Uso (na raiz do projeto, com o .venv ativo, SeaweedFS e MongoDB levantados):
    python src/nosql/open_meteo_to_mongodb.py
"""
import hashlib
import json
import os
import sys
from datetime import datetime, timezone

import boto3
from pymongo import ASCENDING, GEOSPHERE, MongoClient, ReplaceOne

BUCKET = "raw"
PREFIXO = "open_meteo/daily/"
MONGO_URI = os.getenv("MONGO_URI", "mongodb://admin:admin123@localhost:27017/?authSource=admin")
BASE_DADOS = "energia"
COLECAO = "open_meteo_raw"
LOTE = 100


def cliente_s3():
    return boto3.client(
        "s3",
        endpoint_url=os.getenv("S3_ENDPOINT", "http://localhost:8333"),
        aws_access_key_id=os.getenv("AWS_ACCESS_KEY_ID", "any"),
        aws_secret_access_key=os.getenv("AWS_SECRET_ACCESS_KEY", "any"),
        region_name="us-east-1",
    )


def documento(chave: str, bruto: bytes, meta: dict) -> dict:
    if hashlib.sha256(bruto).hexdigest() != meta["sha256"]:
        raise ValueError(f"SHA-256 não coincide com o .meta.json: {chave}")
    resposta = json.loads(bruto)
    return {
        "_id": f"{meta['concelho_cod']}_{meta['ano']}",
        "concelho": {"cod": meta["concelho_cod"], "nome": meta["concelho_nome"]},
        "ano": meta["ano"],
        "localizacao": {"type": "Point", "coordinates": [resposta["longitude"], resposta["latitude"]]},
        "resposta": resposta,
        "linhagem": {
            "fonte": meta["fonte"], "licenca": meta["licenca"], "modelo": meta["modelo"],
            "run_id": meta["run_id"], "ingested_at_utc": meta["ingested_at_utc"], "url": meta["url"],
            "sha256": meta["sha256"], "s3": f"s3://{BUCKET}/{chave}",
            "lat_pedida": meta["lat_pedida"], "lon_pedida": meta["lon_pedida"],
        },
        "carregado_em": datetime.now(timezone.utc),
    }


def main() -> int:
    s3 = cliente_s3()
    chaves = []
    for pagina in s3.get_paginator("list_objects_v2").paginate(Bucket=BUCKET, Prefix=PREFIXO):
        chaves += [o["Key"] for o in pagina.get("Contents", [])]
    todas = set(chaves)
    dados = sorted(c for c in chaves if c.endswith(".json") and not c.endswith(".meta.json")
                   and c.replace(".json", ".meta.json") in todas)
    print(f"Encontradas {len(dados)} respostas com recibo em s3://{BUCKET}/{PREFIXO}")

    colecao = MongoClient(MONGO_URI)[BASE_DADOS][COLECAO]
    # Índices: o _id já é único. Estes servem os padrões de acesso documentados.
    colecao.create_index([("concelho.cod", ASCENDING), ("ano", ASCENDING)], unique=True, name="concelho_ano")
    colecao.create_index([("ano", ASCENDING)], name="ano")
    colecao.create_index([("localizacao", GEOSPHERE)], name="localizacao_2dsphere")

    operacoes, total = [], {"inseridos": 0, "atualizados": 0, "iguais": 0}
    for i, chave in enumerate(dados, 1):
        bruto = s3.get_object(Bucket=BUCKET, Key=chave)["Body"].read()
        meta = json.loads(s3.get_object(Bucket=BUCKET, Key=chave.replace(".json", ".meta.json"))["Body"].read())
        doc = documento(chave, bruto, meta)
        # Upsert por _id: correr o script outra vez não cria duplicados
        operacoes.append(ReplaceOne({"_id": doc["_id"]}, doc, upsert=True))
        if len(operacoes) == LOTE or i == len(dados):
            r = colecao.bulk_write(operacoes, ordered=False)
            total["inseridos"] += r.upserted_count
            total["atualizados"] += r.modified_count
            operacoes = []
            print(f"  {i}/{len(dados)} processados")

    print(f"Fim: {total['inseridos']} inseridos, {total['atualizados']} substituídos. "
          f"Documentos na coleção {BASE_DADOS}.{COLECAO}: {colecao.count_documents({})}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
