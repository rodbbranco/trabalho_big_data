"""Validate Spark's Kafka connector against synthetic municipal electricity events.

This is a non-destructive integration test. It reads a bounded snapshot of the
existing topic and does not commit consumer offsets or write analytical data.

Run inside the existing Spark container with the matching Kafka connector:
    spark-submit --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.5 \
        /opt/work/jobs/spark_kafka_smoke.py
"""

from __future__ import annotations

from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import DoubleType, StringType, StructField, StructType


BOOTSTRAP_SERVERS = "energy-redpanda:9092"
TOPIC = "energia-consumo-eventos"

EVENT_SCHEMA = StructType(
    [
        StructField("event_id", StringType()),
        StructField("run_id", StringType()),
        StructField("concelho_cod", StringType()),
        StructField("concelho_nome", StringType()),
        StructField("timestamp", StringType()),
        StructField("consumo_kwh", DoubleType()),
        StructField("origem", StringType()),
        StructField("tipo_evento", StringType()),
    ]
)


def main() -> None:
    """Read Kafka events and validate their format and delivery distribution."""
    spark = SparkSession.builder.appName("EnergyKafkaSmokeTest").getOrCreate()
    spark.sparkContext.setLogLevel("WARN")

    try:
        # Batch source reads the currently available Kafka offsets once.
        kafka_rows = (
            spark.read.format("kafka")
            .option("kafka.bootstrap.servers", BOOTSTRAP_SERVERS)
            .option("subscribe", TOPIC)
            .option("startingOffsets", "earliest")
            .option("endingOffsets", "latest")
            .load()
        )

        events = kafka_rows.select(
            F.col("key").cast("string").alias("kafka_key"),
            F.from_json(F.col("value").cast("string"), EVENT_SCHEMA).alias("event"),
            F.col("partition"),
            F.col("offset"),
        )

        total = events.count()
        invalid = events.filter(
            F.col("event").isNull()
            | F.col("event.event_id").isNull()
            | F.col("event.concelho_cod").isNull()
            | F.col("event.timestamp").isNull()
            | F.col("event.consumo_kwh").isNull()
            | F.col("event.origem").isNull()
            | (F.col("event.consumo_kwh") < 0)
            | (F.col("event.origem") != "simulacao")
            | (F.col("kafka_key") != F.col("event.concelho_cod"))
        ).count()

        print("KAFKA CONNECTOR: OK", flush=True)
        print(f"KAFKA SNAPSHOT: topic={TOPIC} records={total} invalid={invalid}", flush=True)

        for row in events.groupBy("partition").count().orderBy("partition").collect():
            print(f"KAFKA PARTITION: partition={row['partition']} records={row['count']}", flush=True)

        # A small sample proves that Spark decodes the JSON payload correctly.
        events.select(
            "event.event_id",
            "event.concelho_cod",
            "event.concelho_nome",
            "event.consumo_kwh",
            "event.origem",
            "partition",
            "offset",
        ).show(5, truncate=False)

        if total < 12:
            raise AssertionError(f"Expected at least 12 published events; found {total}")
        if invalid:
            raise AssertionError(f"Found {invalid} invalid events")

        print("SPARK KAFKA SMOKE: SUCCESS", flush=True)
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
