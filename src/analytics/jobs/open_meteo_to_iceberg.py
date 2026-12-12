"""Carrega o Parquet curated do Open-Meteo em duas tabelas Apache Iceberg (catálogo REST "energia").

  energia.open_meteo.clima_diario  1 linha por concelho x dia (507 628), partição por ano
  energia.open_meteo.clima_mensal  1 linha por concelho x mês (16 680), partição por ano,
                                   mesma chave da E-REDES (concelho_cod, ano, mes) -> junção direta

Execução (na raiz do projeto, depois de download_open_meteo_parquet.py):
    docker compose -p energia-analytics -f src/docker-compose-analytics.yml exec -T spark-iceberg \
        spark-submit /opt/work/jobs/open_meteo_to_iceberg.py

Por omissão não sobrescreve tabelas que já existam (apenas valida), como o job da E-REDES.
Para recriar de propósito: acrescentar --recriar no fim do comando.
"""
import sys
from pathlib import Path

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

SOURCE = "/opt/work/input/open_meteo/daily"
DIARIO = "energia.open_meteo.clima_diario"
MENSAL = "energia.open_meteo.clima_mensal"
EXPECTED_DAYS = 507628      # 278 concelhos x 1826 dias (2021-2025, 2024 bissexto)
EXPECTED_MONTHS = 16680     # 278 concelhos x 60 meses = linhas da E-REDES
EXPECTED_MUNICIPALITIES = 278


def criar(spark, frame, target, recriar):
    writer = (frame.writeTo(target).using("iceberg")
              .tableProperty("format-version", "2")
              .tableProperty("write.format.default", "parquet")
              .tableProperty("write.parquet.compression-codec", "zstd")
              .partitionedBy("ano"))
    if spark.catalog.tableExists(target) and not recriar:
        print(f"A tabela {target} já existe. Não foi sobrescrita; apenas vamos validar.", flush=True)
    elif spark.catalog.tableExists(target):
        writer.createOrReplace()
        print(f"TABELA ICEBERG RECRIADA: {target}", flush=True)
    else:
        writer.create()
        print(f"TABELA ICEBERG CRIADA: {target}", flush=True)


def mensal(diario):
    tm = F.col("temperature_2m_mean")
    return (diario.groupBy("concelho_cod", "concelho_nome", "ano", "mes")
            .agg(F.count("*").cast("int").alias("n_dias"),
                 F.round(F.avg(tm), 2).alias("temp_media_c"),
                 F.round(F.avg("temperature_2m_max"), 2).alias("temp_max_media_c"),
                 F.round(F.avg("temperature_2m_min"), 2).alias("temp_min_media_c"),
                 F.max("temperature_2m_max").alias("temp_max_abs_c"),
                 F.min("temperature_2m_min").alias("temp_min_abs_c"),
                 F.round(F.avg("apparent_temperature_mean"), 2).alias("temp_aparente_media_c"),
                 F.round(F.avg("relative_humidity_2m_mean"), 1).alias("humidade_media_pct"),
                 F.round(F.sum("shortwave_radiation_sum"), 2).alias("radiacao_total_mj_m2"),
                 F.round(F.avg("cloud_cover_mean"), 1).alias("nebulosidade_media_pct"),
                 F.max("wind_speed_10m_max").alias("vento_max_kmh"),
                 F.round(F.sum("precipitation_sum"), 1).alias("precipitacao_total_mm"),
                 # Graus-dia com a definição do Eurostat (base 18 °C / 21 °C, limiares 15 °C / 24 °C)
                 F.round(F.sum(F.when(tm <= 15, 18 - tm).otherwise(0.0)), 1).alias("graus_dia_aquecimento"),
                 F.round(F.sum(F.when(tm >= 24, tm - 21).otherwise(0.0)), 1).alias("graus_dia_arrefecimento"),
                 F.sum(F.when(F.col("temperature_2m_max") >= 30, 1).otherwise(0)).cast("int").alias("dias_max_30c"),
                 F.sum(F.when(F.col("temperature_2m_min") <= 0, 1).otherwise(0)).cast("int").alias("dias_geada"))
            .withColumn("fonte", F.lit("Open-Meteo era5_seamless, CC BY 4.0")))


def main():
    recriar = "--recriar" in sys.argv[1:]
    if not Path(SOURCE).exists():
        raise FileNotFoundError("Falta a cópia local. Executar primeiro download_open_meteo_parquet.py")
    spark = SparkSession.builder.appName("Open-Meteo para Apache Iceberg").getOrCreate()
    try:
        # A coluna "ano" vem do nome das pastas (ano=AAAA), como no S3 curated
        frame = (spark.read.parquet(SOURCE)
                 .withColumn("ano", F.col("ano").cast("int"))
                 .withColumn("mes", F.col("mes").cast("int")))
        n = frame.count()
        municipalities = frame.select("concelho_cod").distinct().count()
        duplicates = n - frame.select("concelho_cod", "data").distinct().count()
        print(f"FONTE: {n} linhas diárias, {municipalities} municípios, {duplicates} duplicados", flush=True)
        if n != EXPECTED_DAYS or municipalities != EXPECTED_MUNICIPALITIES or duplicates:
            raise ValueError("A origem não corresponde aos valores validados na zona curated.")

        spark.sql("CREATE NAMESPACE IF NOT EXISTS energia.open_meteo")
        criar(spark, frame, DIARIO, recriar)
        criar(spark, mensal(spark.table(DIARIO)), MENSAL, recriar)

        d = spark.table(DIARIO).count()
        m = spark.table(MENSAL)
        nm = m.count()
        incompletos = m.where("n_dias < 28").count()
        print(f"ICEBERG: {DIARIO} = {d} linhas; {MENSAL} = {nm} linhas; meses incompletos = {incompletos}", flush=True)
        if d != EXPECTED_DAYS or nm != EXPECTED_MONTHS or incompletos:
            raise ValueError("As tabelas Iceberg não coincidem com os dados curated.")
        print("VALIDACAO ICEBERG OPEN-METEO: SUCESSO", flush=True)
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
