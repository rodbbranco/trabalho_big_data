"""Importa o Parquet CURATED da PORDATA para uma tabela Apache Iceberg (Spark REST catalog).

Execucao (na raiz do projeto):
    docker compose -p energia-analytics -f src/docker-compose-analytics.yml exec -T spark-iceberg spark-submit /opt/work/jobs/pordata_to_iceberg.py

A leitura e feita de uma copia local do mesmo objeto S3 CURATED; o carregamento escreve
novos ficheiros Iceberg no bucket analytics, sem alterar os objetos RAW e CURATED.
"""

from pyspark.sql import SparkSession


def main():
    spark = SparkSession.builder.appName("PORDATA para Iceberg").getOrCreate()

    try:
        populacao = spark.read.parquet("/opt/work/input/pordata_populacao.parquet")

        spark.sql("CREATE NAMESPACE IF NOT EXISTS energia.pordata")
        populacao.writeTo("energia.pordata.populacao_anual").using("iceberg").create()

        print("############################## TABELA CRIADA COM SUCESSO: energia.pordata.populacao_anual")
    finally:
        spark.stop()


if __name__ == "__main__":
    main()