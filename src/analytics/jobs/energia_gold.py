"""Build the monthly energy, weather, and population Gold Iceberg table.

This job reads the existing Part I Iceberg tables. It validates source keys and
value domains, performs two joins, calculates analytic metrics, shows a Spark
execution plan, and creates a separate Gold table without modifying sources.

Execution inside the existing Spark container:
    spark-submit /opt/work/jobs/energia_gold.py

The job is idempotent: if its Gold target already exists, it verifies the
content instead of overwriting it. Any intentional refresh requires a separate,
reviewed operation; there is no automatic drop or overwrite.
"""

from datetime import datetime, timezone

from pyspark.sql import SparkSession, Window
from pyspark.sql import functions as F

ENERGY_SOURCE = "energia.e_redes.consumo_mensal_2021_2025"
WEATHER_SOURCE = "energia.open_meteo.clima_mensal"
POPULATION_SOURCE = "energia.pordata.populacao_anual"
GOLD_TARGET = "energia.analytics.consumo_clima_populacao_mensal"
EXPECTED_MONTHS = 16_680
EXPECTED_MUNICIPALITIES = 278
GOLD_DATA_COLUMNS = [
    "concelho_cod", "concelho_nome", "ano", "mes", "consumo_kwh",
    "temp_media_c", "precipitacao_total_mm", "graus_dia_aquecimento",
    "graus_dia_arrefecimento", "populacao", "consumo_mwh",
    "consumo_mensal_kwh_por_habitante", "variacao_homologa_pct",
]


def read_sources(spark):
    """Select only the fields required from the three existing Iceberg tables."""
    energy = spark.table(ENERGY_SOURCE).select(
        F.trim(F.col("concelho_cod").cast("string")).alias("concelho_cod"),
        F.col("concelho_nome"),
        F.col("ano").cast("int").alias("ano"),
        F.col("mes").cast("int").alias("mes"),
        F.col("consumo_kwh"),
    )
    weather = spark.table(WEATHER_SOURCE).select(
        F.trim(F.col("concelho_cod").cast("string")).alias("concelho_cod"),
        F.col("ano").cast("int").alias("ano"),
        F.col("mes").cast("int").alias("mes"),
        F.col("temp_media_c"),
        F.col("precipitacao_total_mm"),
        F.col("graus_dia_aquecimento"),
        F.col("graus_dia_arrefecimento"),
        F.col("n_dias"),
    )
    population = spark.table(POPULATION_SOURCE).select(
        F.trim(F.col("concelho_cod").cast("string")).alias("concelho_cod"),
        F.col("ano").cast("int").alias("ano"),
        F.col("populacao"),
    )
    return energy, weather, population


def validate_source(name, frame, key_columns, required_columns, invalid_domain):
    """Report three data quality rules and reject an unsafe source.

    Rules: mandatory values, allowed domains, and unique business keys.
    Invalid records are *not* silently discarded. Any failure stops the job
    before Gold is written, so anomalies can be investigated upstream.
    """
    missing = None
    for column in required_columns:
        test = F.col(column).isNull()
        missing = test if missing is None else (missing | test)

    total = frame.count()
    missing_count = frame.filter(missing).count()
    invalid_domain_count = frame.filter(invalid_domain).count()
    duplicates = (
        frame.groupBy(*key_columns)
        .count()
        .filter(F.col("count") > 1)
        .count()
    )
    invalid_records = frame.filter(missing | invalid_domain).count()
    valid_records = total - invalid_records
    print(
        f"QUALITY {name}: total={total}, valid={valid_records}, "
        f"invalid={invalid_records}, missing={missing_count}, "
        f"invalid_domain={invalid_domain_count}, duplicate_keys={duplicates}",
        flush=True,
    )
    if invalid_records or duplicates:
        raise ValueError(f"Source {name} has invalid records; Gold was not written.")
    return total


def validate_all(energy, weather, population):
    """Validate key and domain constraints before joining any sources."""
    common_code = ~F.col("concelho_cod").rlike(r"^[0-9]{4}$")
    wrong_year = ~F.col("ano").between(2021, 2025)
    wrong_month = ~F.col("mes").between(1, 12)
    energy_count = validate_source(
        "E_REDES", energy, ["concelho_cod", "ano", "mes"],
        ["concelho_cod", "concelho_nome", "ano", "mes", "consumo_kwh"],
        common_code | wrong_year | wrong_month | (F.col("consumo_kwh") < 0),
    )
    validate_source(
        "OPEN_METEO", weather, ["concelho_cod", "ano", "mes"],
        ["concelho_cod", "ano", "mes", "temp_media_c", "n_dias"],
        common_code | wrong_year | wrong_month |
        (~F.col("n_dias").between(28, 31)),
    )
    validate_source(
        "PORDATA", population, ["concelho_cod", "ano"],
        ["concelho_cod", "ano", "populacao"],
        common_code | wrong_year | (F.col("populacao") <= 0),
    )
    return energy_count


def build_gold(energy, weather, population):
    """Join datasets at compatible temporal grains and calculate three metrics."""
    joined = (
        energy.alias("e")
        .join(
            weather.alias("m"),
            (F.col("e.concelho_cod") == F.col("m.concelho_cod")) &
            (F.col("e.ano") == F.col("m.ano")) &
            (F.col("e.mes") == F.col("m.mes")),
            "left",
        )
        .join(
            population.alias("p"),
            (F.col("e.concelho_cod") == F.col("p.concelho_cod")) &
            (F.col("e.ano") == F.col("p.ano")),
            "left",
        )
        .select(
            F.col("e.concelho_cod").alias("concelho_cod"),
            F.col("e.concelho_nome").alias("concelho_nome"),
            F.col("e.ano").alias("ano"),
            F.col("e.mes").alias("mes"),
            F.col("e.consumo_kwh").alias("consumo_kwh"),
            F.col("m.temp_media_c").alias("temp_media_c"),
            F.col("m.precipitacao_total_mm").alias("precipitacao_total_mm"),
            F.col("m.graus_dia_aquecimento").alias("graus_dia_aquecimento"),
            F.col("m.graus_dia_arrefecimento").alias("graus_dia_arrefecimento"),
            F.col("p.populacao").alias("populacao"),
        )
    )

    # The year-over-year comparison matches the *same* municipality and month.
    comparison_window = Window.partitionBy("concelho_cod", "mes").orderBy("ano")
    with_previous = joined.withColumn(
        "consumo_ano_anterior", F.lag("consumo_kwh").over(comparison_window)
    )
    metrics = (
        with_previous
        .withColumn(
            "consumo_mwh", F.round(F.col("consumo_kwh").cast("double") / 1000.0, 3)
        )
        .withColumn(
            "consumo_mensal_kwh_por_habitante",
            F.round(
                F.col("consumo_kwh").cast("double") /
                F.col("populacao").cast("double"), 2
            ),
        )
        .withColumn(
            "variacao_homologa_pct",
            F.when(
                F.col("consumo_ano_anterior") > 0,
                F.round(
                    100.0 *
                    (F.col("consumo_kwh").cast("double") -
                     F.col("consumo_ano_anterior").cast("double")) /
                    F.col("consumo_ano_anterior").cast("double"),
                    2,
                ),
            ),
        )
        .drop("consumo_ano_anterior")
    )
    return metrics


def validate_gold(frame, expected_rows):
    """Check joined coverage and uniqueness before or after a Gold write."""
    count = frame.count()
    distinct_keys = frame.select("concelho_cod", "ano", "mes").distinct().count()
    municipalities = frame.select("concelho_cod").distinct().count()
    no_weather = frame.filter(F.col("temp_media_c").isNull()).count()
    no_population = frame.filter(
        F.col("populacao").isNull() | (F.col("populacao") <= 0)
    ).count()
    print(
        f"GOLD VALIDATION: records={count}, unique_keys={distinct_keys}, "
        f"municipalities={municipalities}, missing_weather={no_weather}, "
        f"missing_population={no_population}",
        flush=True,
    )
    if (
        count != expected_rows or distinct_keys != count or
        municipalities != EXPECTED_MUNICIPALITIES or no_weather or no_population
    ):
        raise ValueError("Gold validation failed; inspect the source joins.")


def write_gold(spark, frame):
    """Create the Gold Iceberg table once and verify later reruns without overwrite."""
    spark.sql("CREATE NAMESPACE IF NOT EXISTS energia.analytics")
    if spark.catalog.tableExists(GOLD_TARGET):
        print(f"GOLD EXISTS: {GOLD_TARGET}; no data was overwritten.", flush=True)
        stored = spark.table(GOLD_TARGET)
        validate_gold(stored, EXPECTED_MONTHS)
        # Compare business data only; run metadata is intentionally excluded.
        difference_a = frame.select(*GOLD_DATA_COLUMNS).exceptAll(
            stored.select(*GOLD_DATA_COLUMNS)
        ).count()
        difference_b = stored.select(*GOLD_DATA_COLUMNS).exceptAll(
            frame.select(*GOLD_DATA_COLUMNS)
        ).count()
        if difference_a or difference_b:
            raise ValueError(
                "Gold exists but differs from sources. Review before any refresh."
            )
        print("GOLD ALREADY MATCHES SOURCE: SUCCESS", flush=True)
        return

    run_id = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ")
    to_write = (
        frame.withColumn("run_id", F.lit(run_id))
        .withColumn("data_processamento_utc", F.current_timestamp())
    )
    (
        to_write.writeTo(GOLD_TARGET)
        .using("iceberg")
        .tableProperty("format-version", "2")
        .tableProperty("write.format.default", "parquet")
        .tableProperty("write.parquet.compression-codec", "zstd")
        .partitionedBy("ano")
        .create()
    )
    print(f"GOLD CREATED: {GOLD_TARGET}; run_id={run_id}", flush=True)
    validate_gold(spark.table(GOLD_TARGET), EXPECTED_MONTHS)
    print("GOLD ICEBERG WRITE: SUCCESS", flush=True)


def main():
    """Run source checks, integration, plan capture, and safe Gold persistence."""
    spark = SparkSession.builder.appName("Big Data Part II - Monthly Energy Gold").getOrCreate()
    try:
        energy, weather, population = read_sources(spark)
        expected = validate_all(energy, weather, population)
        if expected != EXPECTED_MONTHS:
            raise ValueError(f"Expected {EXPECTED_MONTHS} energy rows; got {expected}.")

        gold = build_gold(energy, weather, population)
        print("SPARK EXPLAIN FORMATTED - BEGIN", flush=True)
        gold.explain(mode="formatted")
        print("SPARK EXPLAIN FORMATTED - END", flush=True)
        validate_gold(gold, expected)
        write_gold(spark, gold)
        print("PART II BATCH GOLD: SUCCESS", flush=True)
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
