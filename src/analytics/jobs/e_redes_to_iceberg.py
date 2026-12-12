"""Importa o Parquet CURATED da E-REDES para uma tabela Apache Iceberg (Spark REST catalog).

Execucao (na raiz do projeto):
    docker compose -p energia-analytics -f src/docker-compose-analytics.yml exec -T spark-iceberg spark-submit /opt/work/jobs/e_redes_to_iceberg.py

A leitura e feita de uma copia local do mesmo objeto S3 CURATED; o carregamento escreve
novos ficheiros Iceberg no bucket analytics, sem alterar os objetos RAW e CURATED.
"""
from decimal import Decimal
from pathlib import Path
from pyspark.sql import SparkSession
from pyspark.sql import functions as F

SOURCE = "/opt/work/input/consumo_mensal_2021-2025.parquet"
TARGET = "energia.e_redes.consumo_mensal_2021_2025"
EXPECTED_ROWS = 16680
EXPECTED_TOTAL = Decimal("227689752420.753")


def main():
    if not Path(SOURCE).exists():
        raise FileNotFoundError("Falta o Parquet local. Executar primeiro download_e_redes_parquet.py")
    spark = SparkSession.builder.appName("E-REDES para Apache Iceberg").getOrCreate()
    try:
        frame = spark.read.parquet(SOURCE)
        n = frame.count()
        total = frame.agg(F.sum("consumo_kwh").alias("soma")).first()["soma"]
        municipalities = frame.select("concelho_cod").distinct().count()
        print(f"FONTE: {n} registos, {municipalities} municipios, {total} kWh", flush=True)
        if n != EXPECTED_ROWS or municipalities != 278 or total != EXPECTED_TOTAL:
            raise ValueError("A origem nao corresponde aos valores anteriormente validados.")

        spark.sql("CREATE NAMESPACE IF NOT EXISTS energia.e_redes")
        if spark.catalog.tableExists(TARGET):
            print("A tabela ja existe. Nao foi sobrescrita; apenas vamos validar.", flush=True)
        else:
            (frame.writeTo(TARGET)
             .using("iceberg")
             .tableProperty("format-version", "2")
             .tableProperty("write.format.default", "parquet")
             .partitionedBy("ano")
             .create())
            print(f"TABELA ICEBERG CRIADA: {TARGET}", flush=True)

        stored = spark.table(TARGET)
        result = stored.agg(F.count("*").alias("registos"),
                            F.sum("consumo_kwh").alias("soma")).first()
        print(f"ICEBERG: {result['registos']} registos, {result['soma']} kWh", flush=True)
        if result["registos"] != EXPECTED_ROWS or result["soma"] != EXPECTED_TOTAL:
            raise ValueError("A tabela Iceberg nao coincide com os dados Curated.")
        print("VALIDACAO ICEBERG E-REDES: SUCESSO", flush=True)
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
