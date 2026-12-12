"""Demonstração das operações no MongoDB (evidência para o relatório).

Mostra: contagens, consulta por chave, consulta com projeção, escrita (insert/update/delete),
agregações e consulta geoespacial, e o plano de execução (uso de índices).

Uso:
    python src/nosql/mongodb_demo.py | tee documentacao/relatorio/evidencia_mongodb.txt
"""
import os
from datetime import datetime, timezone
from pprint import pprint

from pymongo import MongoClient

MONGO_URI = os.getenv("MONGO_URI", "mongodb://admin:admin123@localhost:27017/?authSource=admin")
db = MongoClient(MONGO_URI)["energia"]
col = db["open_meteo_raw"]


def titulo(t):
    print(f"\n{'=' * 80}\n{t}\n{'=' * 80}")


titulo("1. Volume da coleção")
print("Documentos (concelho x ano):", col.count_documents({}))
print("Concelhos distintos:", len(col.distinct("concelho.cod")))
print("Anos:", sorted(col.distinct("ano")))
print("Índices:", [i["name"] for i in col.list_indexes()])

titulo("2. Leitura por chave: Lisboa em 2024 (find_one por _id)")
doc = col.find_one({"_id": "1106_2024"}, {"resposta.daily": 0})
pprint(doc)

titulo("3. Leitura com projeção: primeiros 7 dias de temperatura média de Lisboa em 2024")
doc = col.find_one({"concelho.cod": "1106", "ano": 2024},
                   {"_id": 0, "dias": {"$slice": ["$resposta.daily.time", 7]},
                    "temp_media": {"$slice": ["$resposta.daily.temperature_2m_mean", 7]}})
for d, t in zip(doc["dias"], doc["temp_media"]):
    print(f"  {d}  {t} °C")

titulo("4. Escrita: inserir, atualizar e apagar um documento de anotação")
anot = db["anotacoes"]
r = anot.insert_one({"concelho_cod": "1106", "ano": 2024, "nota": "Verificado manualmente",
                     "autor": "grupo", "criado_em": datetime.now(timezone.utc)})
print("insert_one -> _id:", r.inserted_id)
r = anot.update_one({"_id": r.inserted_id}, {"$set": {"nota": "Verificado e validado"}, "$inc": {"revisoes": 1}})
print("update_one -> matched:", r.matched_count, "modified:", r.modified_count)
pprint(anot.find_one({"concelho_cod": "1106"}, {"_id": 0}))
r = anot.delete_many({"concelho_cod": "1106", "autor": "grupo"})
print("delete_many -> apagados:", r.deleted_count)

titulo("5. Atualização na coleção principal: marcar Lisboa 2024 como revista ($set)")
r = col.update_one({"_id": "1106_2024"}, {"$set": {"revisto": True, "revisto_em": datetime.now(timezone.utc)}})
print("matched:", r.matched_count, "modified:", r.modified_count)
print(col.find_one({"_id": "1106_2024"}, {"_id": 1, "revisto": 1, "revisto_em": 1}))

titulo("6. Agregação: 5 concelhos mais quentes em 2025 (média anual da temperatura média diária)")
for d in col.aggregate([
    {"$match": {"ano": 2025}},
    {"$project": {"_id": 0, "concelho": "$concelho.nome",
                  "temp_media_anual": {"$round": [{"$avg": "$resposta.daily.temperature_2m_mean"}, 2]}}},
    {"$sort": {"temp_media_anual": -1}},
    {"$limit": 5},
]):
    print(f"  {d['concelho']:<30} {d['temp_media_anual']} °C")

titulo("7. Agregação: dias com máxima > 35 °C por ano (todos os concelhos, top 5 em 2024)")
for d in col.aggregate([
    {"$match": {"ano": 2024}},
    {"$project": {"_id": 0, "concelho": "$concelho.nome",
                  "dias_acima_35": {"$size": {"$filter": {"input": "$resposta.daily.temperature_2m_max",
                                                          "as": "t", "cond": {"$gt": ["$$t", 35]}}}}}},
    {"$sort": {"dias_acima_35": -1}},
    {"$limit": 5},
]):
    print(f"  {d['concelho']:<30} {d['dias_acima_35']} dias")

titulo("8. Consulta geoespacial: concelhos cuja célula está a menos de 15 km de Lisboa (2024)")
for d in col.find({"ano": 2024, "localizacao": {"$nearSphere": {
        "$geometry": {"type": "Point", "coordinates": [-9.1568, 38.7377]}, "$maxDistance": 15000}}},
        {"_id": 0, "concelho.nome": 1, "localizacao.coordinates": 1}):
    print(f"  {d['concelho']['nome']:<30} {d['localizacao']['coordinates']}")

titulo("9. Plano de execução: a consulta por concelho + ano usa o índice?")
plano = col.find({"concelho.cod": "1106", "ano": 2024}).explain()["queryPlanner"]["winningPlan"]


def etapas(p):
    yield p.get("stage"), p.get("indexName")
    for k in ("inputStage", "queryPlan"):
        if k in p:
            yield from etapas(p[k])


for etapa, indice in etapas(plano):
    print(f"  etapa={etapa}  indice={indice}")
