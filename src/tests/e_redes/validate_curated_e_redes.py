"""Validacao de leitura e integridade dos Parquet E-REDES no SeaweedFS.

Uso (a partir da raiz do repositorio):
    python src/ingest/e_redes/validar_curated_e_redes.py

Apenas le objetos S3; nao altera dados nem cria ficheiros.
"""

import io
from collections import Counter
from decimal import Decimal

import boto3
import pyarrow.parquet as pq

ENDPOINT = "http://localhost:8333"
BUCKET = "curated"
PREFIXO = "e-redes/"
ANOS = range(2021, 2026)
MESES = range(1, 13)


def ler_parquet(s3, nome):
    chave = PREFIXO + nome
    resposta = s3.get_object(Bucket=BUCKET, Key=chave)
    dados = resposta["Body"].read()
    tabela = pq.read_table(io.BytesIO(dados))
    print(f"Lido s3://{BUCKET}/{chave}: {tabela.num_rows} linhas")
    return tabela.to_pylist()


def validar():
    s3 = boto3.client(
        "s3",
        endpoint_url=ENDPOINT,
        region_name="us-east-1",
        aws_access_key_id="any",
        aws_secret_access_key="any",
    )

    concelhos = ler_parquet(s3, "concelhos.parquet")
    consumos = ler_parquet(s3, "consumo_mensal_2021-2025.parquet")

    assert len(concelhos) == 278, "Numero inesperado de concelhos"
    codigos = {r["concelho_cod"] for r in concelhos}
    assert len(codigos) == 278, "Codigos de concelho duplicados"

    esperado = {(ano, mes) for ano in ANOS for mes in MESES}
    chaves = [(r["concelho_cod"], r["ano"], r["mes"]) for r in consumos]
    assert len(consumos) == len(codigos) * len(esperado) == 16680, "Numero inesperado de registos"
    assert len(chaves) == len(set(chaves)), "Existem concelho/ano/mes duplicados"

    contagens = Counter(r["concelho_cod"] for r in consumos)
    assert set(contagens) == codigos, "Faltam concelhos ou existem codigos desconhecidos"
    assert all(n == 60 for n in contagens.values()), "Cobertura temporal incompleta"
    assert {(r["ano"], r["mes"]) for r in consumos} == esperado, "Periodo inesperado"

    dimensao = {r["concelho_cod"]: r for r in concelhos}
    for r in consumos:
        d = dimensao[r["concelho_cod"]]
        for campo in ("distrito_cod", "distrito_nome", "concelho_nome"):
            assert r[campo] == d[campo], f"Incoerencia em {campo}: {r['concelho_cod']}"
        valor = r["consumo_kwh"]
        assert isinstance(valor, Decimal) and valor.is_finite() and valor >= 0, (
            f"Consumo invalido em {r['concelho_cod']}/{r['ano']}-{r['mes']:02}"
        )

    total = sum((r["consumo_kwh"] for r in consumos), Decimal(0))
    print("Municipios:", len(codigos))
    print("Meses por municipio:", len(esperado))
    print("Duplicados:", len(chaves) - len(set(chaves)))
    print("Consumo municipal total (kWh):", total)
    print("VALIDACAO E-REDES: SUCESSO")


if __name__ == "__main__":
    validar()
