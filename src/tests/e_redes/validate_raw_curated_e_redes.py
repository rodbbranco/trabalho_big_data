"""Confirma a reconciliação RAW -> Curated da E-REDES no SeaweedFS.

Executar na raiz do repositório, com boto3 e pyarrow instalados:
    python tests/e_redes/validate_raw_curated_e_redes.py

Apenas consulta os objetos S3. Não altera qualquer dado.
"""

import csv
import io
from collections import defaultdict
from decimal import Decimal

import boto3
import pyarrow.parquet as pq

ENDPOINT = "http://localhost:8333"
RAW_BUCKET = "raw"
RAW_KEY = "e-redes/consumos-2021-2025.csv"
CURATED_BUCKET = "curated"
CURATED_KEY = "e-redes/consumo_mensal_2021-2025.parquet"


def main():
    s3 = boto3.client(
        "s3",
        endpoint_url=ENDPOINT,
        region_name="us-east-1",
        aws_access_key_id="any",
        aws_secret_access_key="any",
    )

    raw_response = s3.get_object(Bucket=RAW_BUCKET, Key=RAW_KEY)
    dados_raw = raw_response["Body"].read()
    leitor = csv.DictReader(io.StringIO(dados_raw.decode("utf-8-sig")), delimiter=";")

    totais_por_mes = defaultdict(lambda: Decimal("0"))
    total_raw = Decimal("0")
    total_outros = Decimal("0")
    registos_raw = 0
    registos_outros = 0
    registos_negativos = 0

    for linha in leitor:
        registos_raw += 1
        ano, mes = int(linha["ano"]), int(linha["mes"])
        assert 2021 <= ano <= 2025 and 1 <= mes <= 12, f"Periodo inesperado: {ano}-{mes}"
        assert linha["data"] == f"{ano}-{mes:02d}", f"Data inconsistente na linha {registos_raw}"
        energia = Decimal(linha["energia_ativa_kwh"])
        assert energia.is_finite(), f"Energia nao finita na linha {registos_raw}"
        # Valores negativos podem representar acertos/correcoes de faturacao.
        # Sao preservados e conciliados, nao excluidos.
        if energia < 0:
            registos_negativos += 1
        total_raw += energia

        if linha["concelho"].upper().startswith("OUTROS"):
            total_outros += energia
            registos_outros += 1
        else:
            chave = (linha["coddistritoconcelho"], ano, mes)
            totais_por_mes[chave] += energia

    curated_response = s3.get_object(Bucket=CURATED_BUCKET, Key=CURATED_KEY)
    tabela = pq.read_table(io.BytesIO(curated_response["Body"].read()))
    dados_curated = tabela.to_pylist()
    totais_curated = {}
    for linha in dados_curated:
        chave = (linha["concelho_cod"], linha["ano"], linha["mes"])
        assert chave not in totais_curated, f"Chave duplicada no Parquet: {chave}"
        totais_curated[chave] = linha["consumo_kwh"]

    assert set(totais_por_mes) == set(totais_curated), "Chaves municipio/ano/mes diferem entre RAW e Curated"
    divergencias = [
        (chave, consumo, totais_curated[chave])
        for chave, consumo in totais_por_mes.items()
        if consumo != totais_curated[chave]
    ]
    assert not divergencias, f"Consumos divergentes (primeiros 5): {divergencias[:5]}"

    total_municipal = sum(totais_curated.values(), Decimal("0"))
    assert total_municipal + total_outros == total_raw, "Totais RAW e Curated nao reconciliam"

    print(f"Registos RAW: {registos_raw}")
    print(f"Registos OUTROS: {registos_outros}")
    print(f"Registos RAW com energia negativa: {registos_negativos}")
    print(f"Registos Curated: {len(dados_curated)}")
    print(f"Chaves municipio/ano/mes conciliadas: {len(totais_curated)}")
    print(f"Consumo RAW total (kWh): {total_raw}")
    print(f"Consumo OUTROS (kWh): {total_outros}")
    print(f"Consumo municipal Curated (kWh): {total_municipal}")
    print("RECONCILIACAO RAW -> CURATED: SUCESSO")


if __name__ == "__main__":
    main()
