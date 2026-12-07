"""Prepara os concelhos e os consumos mensais a partir do CSV no SeaweedFS."""

import csv
from collections import defaultdict
from decimal import Decimal
from io import BytesIO, StringIO
from pathlib import Path

import boto3
import pyarrow as pa
import pyarrow.parquet as pq

from raw import CHAVE


CENTROIDES = (Path(__file__).resolve().parents[2] / "data" / "open_meteo"
              / "centroides" / "concelhos_centroides.csv")


def preparar(linhas, codigos):
    concelhos = {}
    mensal = defaultdict(Decimal)
    total = outros = Decimal(0)
    linhas_outros = 0
    for r in linhas:
        ano, mes = int(r["ano"]), int(r["mes"])
        if not (2021 <= ano <= 2025 and 1 <= mes <= 12
                and r["data"] == f"{ano}-{mes:02}"):
            raise ValueError(f"Período inesperado: {r['data']}")
        energia = Decimal(r["energia_ativa_kwh"])
        if not energia.is_finite() or energia != energia.quantize(Decimal("0.001")):
            raise ValueError(f"Energia inválida: {energia}")
        total += energia
        if r["concelho"].upper().startswith("OUTROS"):
            outros += energia
            linhas_outros += 1
            continue
        codigo = r["coddistritoconcelho"]
        distrito = r["coddistrito"]
        if codigo not in codigos or distrito != codigo[:2]:
            raise ValueError(f"Código territorial inesperado: {distrito}, {codigo}")
        territorio = dict(distrito_cod=distrito, distrito_nome=r["distrito"],
                          concelho_cod=codigo, concelho_nome=r["concelho"])
        if concelhos.setdefault(codigo, territorio) != territorio:
            raise ValueError(f"Designações inconsistentes para {codigo}")
        mensal[codigo, ano, mes] += energia

    if set(concelhos) != codigos or len(codigos) != 278 or len(mensal) != 278 * 60:
        raise ValueError("Cobertura incompleta dos 278 concelhos e 60 meses.")
    municipal = sum(mensal.values())
    if municipal + outros != total:
        raise ValueError("Falhou a reconciliação com o CSV de origem.")
    print(f"Consumo municipal: {municipal} kWh. OUTROS: {outros} kWh "
          f"({linhas_outros} linhas). Total: {total} kWh.")
    dimensao = pa.Table.from_pylist([concelhos[c] for c in sorted(concelhos)])
    esquema = pa.schema(list(dimensao.schema) + [
        pa.field("ano", pa.int32()), pa.field("mes", pa.int32()),
        pa.field("consumo_kwh", pa.decimal128(20, 3))])
    registos = [dict(concelhos[c], ano=a, mes=m, consumo_kwh=v)
                for (c, a, m), v in sorted(mensal.items())]
    return dimensao, pa.Table.from_pylist(registos, schema=esquema)


def guardar(s3, nome, tabela):
    chave = f"e-redes/{nome}.parquet"
    dados = BytesIO()
    pq.write_table(tabela, dados, compression="snappy")
    dados.seek(0)
    s3.upload_fileobj(dados, "curated", chave)
    with s3.get_object(Bucket="curated", Key=chave)["Body"] as resposta:
        guardada = pq.read_table(BytesIO(resposta.read()))
    if not tabela.equals(guardada):
        raise ValueError(f"O Parquet recuperado diverge da tabela: {chave}")
    print(f"Confirmado: s3://curated/{chave} ({len(tabela)} linhas)")


def main():
    s3 = boto3.client("s3", endpoint_url="http://localhost:8333",
                      region_name="us-east-1", aws_access_key_id="any",
                      aws_secret_access_key="any")
    with CENTROIDES.open(encoding="utf-8-sig", newline="") as f:
        codigos = {r["concelho_cod"] for r in csv.DictReader(f)}
    with s3.get_object(Bucket="raw", Key=CHAVE)["Body"] as resposta:
        texto = StringIO(resposta.read().decode("utf-8-sig"), newline="")
        concelhos, mensal = preparar(csv.DictReader(texto, delimiter=";"), codigos)
    guardar(s3, "concelhos", concelhos)
    guardar(s3, "consumo_mensal_2021-2025", mensal)


if __name__ == "__main__":
    main()
