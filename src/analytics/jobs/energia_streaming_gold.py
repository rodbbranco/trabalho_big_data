"""Persist synthetic municipal Kafka window updates to an Iceberg analytics table.

This lab pipeline consumes Redpanda messages with Spark Structured Streaming,
parses valid synthetic electricity readings, aggregates one-minute event-time
windows with a two-minute watermark, and performs key-based Iceberg upserts.

Checkpoint data is written to the host-mounted jobs directory and MUST be
excluded from Git. Reuse the same checkpoint when restarting this pipeline;
do not reuse the smoke-test checkpoint for this independent query.

Run inside the existing Spark container:
  spark-submit --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.5 \
    /opt/work/jobs/energia_streaming_gold.py
"""

from __future__ import annotations

import argparse
import json
from typing import Optional

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import DoubleType, StringType, StructField, StructType

DEFAULT_BROKER = "energy-redpanda:9092"
DEFAULT_TOPIC = "energia-consumo-eventos"
DEFAULT_TABLE = "energia.analytics.consumo_streaming_janela_1m"
# This path is inside the existing host-mounted jobs directory.
# Store streaming checkpoints in a persistent writable Docker volume.
DEFAULT_CHECKPOINT = "/opt/work/checkpoints/energia_gold_1m_v1"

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


def parse_args() -> argparse.Namespace:
    """Read configuration while keeping the default lab paths reproducible."""
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--broker", default=DEFAULT_BROKER)
    parser.add_argument("--topic", default=DEFAULT_TOPIC)
    parser.add_argument("--table", default=DEFAULT_TABLE)
    parser.add_argument("--checkpoint", default=DEFAULT_CHECKPOINT)
    return parser.parse_args()


def valid_energy_events(kafka: DataFrame) -> DataFrame:
    """Parse Kafka JSON and select valid, explicitly synthetic readings.

    This step filters malformed/invalid events. A production-quality pipeline
    should additionally store rejected messages in a separate quarantine sink.
    """
    decoded = (
        kafka.select(
            F.col("key").cast("string").alias("kafka_key"),
            F.from_json(F.col("value").cast("string"), EVENT_SCHEMA).alias("event"),
        )
        .withColumn(
            "event_time",
            F.to_timestamp(F.col("event.timestamp"), "yyyy-MM-dd'T'HH:mm:ss.SSSX"),
        )
    )
    valid = decoded.filter(
        F.col("event").isNotNull()
        & F.col("event.event_id").isNotNull()
        & F.col("event_time").isNotNull()
        & F.col("event.concelho_cod").rlike("^[0-9]{4}$")
        & F.col("event.concelho_nome").isNotNull()
        & F.col("event.consumo_kwh").isNotNull()
        & (~F.isnan(F.col("event.consumo_kwh")))
        & (F.col("event.consumo_kwh") >= 0)
        & (F.col("event.consumo_kwh") < float("inf"))
        & (F.col("event.origem") == "simulacao")
        & (F.col("event.tipo_evento") == "leitura_consumo")
        & (F.col("kafka_key") == F.col("event.concelho_cod"))
    )
    return valid.select(
        F.col("event.concelho_cod").alias("concelho_cod"),
        F.col("event.concelho_nome").alias("concelho_nome"),
        F.col("event.consumo_kwh").alias("consumo_kwh"),
        "event_time",
    )


def windowed_aggregates(events: DataFrame) -> DataFrame:
    """Return provisional one-minute municipal aggregates in update mode."""
    return (
        events.withWatermark("event_time", "2 minutes")
        .groupBy(
            F.window("event_time", "1 minute"),
            "concelho_cod",
            "concelho_nome",
        )
        .agg(
            F.count(F.lit(1)).alias("numero_eventos"),
            F.round(F.sum("consumo_kwh"), 3).alias("consumo_total_kwh"),
            F.round(F.avg("consumo_kwh"), 3).alias("consumo_medio_kwh"),
        )
        .select(
            F.col("window.start").alias("janela_inicio_utc"),
            F.col("window.end").alias("janela_fim_utc"),
            "concelho_cod", "concelho_nome", "numero_eventos",
            "consumo_total_kwh", "consumo_medio_kwh",
        )
    )


def create_target(spark: SparkSession, table: str) -> None:
    """Create a distinct Iceberg analytics table without touching Part I/Gold."""
    if table != DEFAULT_TABLE:
        raise ValueError(f"This lab version only permits the target {DEFAULT_TABLE}.")
    spark.sql("CREATE NAMESPACE IF NOT EXISTS energia.analytics")
    spark.sql(
        f"""
        CREATE TABLE IF NOT EXISTS {table} (
            janela_inicio_utc TIMESTAMP,
            janela_fim_utc TIMESTAMP,
            concelho_cod STRING,
            concelho_nome STRING,
            numero_eventos BIGINT,
            consumo_total_kwh DOUBLE,
            consumo_medio_kwh DOUBLE,
            batch_id BIGINT,
            atualizado_em_utc TIMESTAMP
        ) USING iceberg
        PARTITIONED BY (days(janela_inicio_utc))
        TBLPROPERTIES (
            'format-version'='2',
            'write.format.default'='parquet'
        )
        """
    )
    print(f"STREAM GOLD TABLE READY: {table}", flush=True)


def upsert_microbatch(spark: SparkSession, table: str, batch: DataFrame, batch_id: int) -> None:
    """Idempotently upsert each window's absolute totals into Iceberg.

    foreachBatch has at-least-once callback delivery. MERGE assigns totals
    rather than incrementing counters, so replaying the same micro-batch will
    not double-count the measured values. This assumes one source row per
    (window_start, municipality); conflicting names fail the validation.
    """
    batch.persist()
    try:
        count = batch.count()
        print(f"STREAM GOLD MICRO-BATCH: batch_id={batch_id} window_rows={count}", flush=True)
        if count == 0:
            return

        distinct = batch.select("janela_inicio_utc", "concelho_cod").distinct().count()
        if count != distinct:
            raise ValueError(
                "Duplicate window/municipality keys in this micro-batch; "
                "review municipality names before writing."
            )

        updates = (
            batch.withColumn("batch_id", F.lit(int(batch_id)).cast("long"))
            .withColumn("atualizado_em_utc", F.current_timestamp())
        )
        # Register and query the temporary view in the same Spark session.
        updates.createOrReplaceTempView("energia_streaming_gold_updates")
        updates.sparkSession.sql(
            f"""
            MERGE INTO {table} AS target
            USING energia_streaming_gold_updates AS source
            ON target.janela_inicio_utc = source.janela_inicio_utc
               AND target.concelho_cod = source.concelho_cod
            WHEN MATCHED THEN UPDATE SET
                target.janela_fim_utc = source.janela_fim_utc,
                target.concelho_nome = source.concelho_nome,
                target.numero_eventos = source.numero_eventos,
                target.consumo_total_kwh = source.consumo_total_kwh,
                target.consumo_medio_kwh = source.consumo_medio_kwh,
                target.batch_id = source.batch_id,
                target.atualizado_em_utc = source.atualizado_em_utc
            WHEN NOT MATCHED THEN INSERT (
                janela_inicio_utc, janela_fim_utc, concelho_cod, concelho_nome,
                numero_eventos, consumo_total_kwh, consumo_medio_kwh,
                batch_id, atualizado_em_utc
            ) VALUES (
                source.janela_inicio_utc, source.janela_fim_utc,
                source.concelho_cod, source.concelho_nome,
                source.numero_eventos, source.consumo_total_kwh,
                source.consumo_medio_kwh, source.batch_id,
                source.atualizado_em_utc
            )
            """
        )
        print(f"STREAM GOLD UPSERT: batch_id={batch_id} rows={count} SUCCESS", flush=True)
    finally:
        batch.unpersist()


def main() -> None:
    """Process currently available Kafka offsets and persist incremental state."""
    args = parse_args()
    spark = (
        SparkSession.builder.appName("EnergyStructuredStreamingIcebergGold")
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.shuffle.partitions", "3")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")
    try:
        create_target(spark, args.table)
        kafka = (
            spark.readStream.format("kafka")
            .option("kafka.bootstrap.servers", args.broker)
            .option("subscribe", args.topic)
            .option("startingOffsets", "earliest")
            .option("failOnDataLoss", "true")
            .load()
        )
        windows = windowed_aggregates(valid_energy_events(kafka))
        print(
            "STREAM GOLD START: "
            f"broker={args.broker} topic={args.topic} "
            f"table={args.table} checkpoint={args.checkpoint} "
            "window=1minute watermark=2minutes mode=update",
            flush=True,
        )
        query = (
            windows.writeStream.outputMode("update")
            .foreachBatch(lambda batch, batch_id: upsert_microbatch(spark, args.table, batch, batch_id))
            .option("checkpointLocation", args.checkpoint)
            .trigger(availableNow=True)
            .start()
        )
        query.awaitTermination()
        if query.exception() is not None:
            raise RuntimeError(f"Streaming query failed: {query.exception()}")
        for progress in query.recentProgress:
            if isinstance(progress, str):
                progress = json.loads(progress)
            print(
                "STREAM GOLD PROGRESS: "
                f"batch_id={progress.get('batchId')} "
                f"input_rows={progress.get('numInputRows')} "
                f"watermark={progress.get('eventTime', {}).get('watermark')}",
                flush=True,
            )
        # Refresh Iceberg metadata after streaming commits.
        spark.catalog.refreshTable(args.table)

        # Validate the latest visible Gold data.
        result = spark.table(args.table)
        count = result.count()

        if count == 0:
            raise RuntimeError(
                "Gold validation returned zero rows after refreshing Iceberg metadata."
            )

        municipality_count = result.select("concelho_cod").distinct().count()

        print(
            f"STREAM GOLD VALIDATION: rows={count} municipalities={municipality_count}",
            flush=True,
        )
        print("STRUCTURED STREAMING GOLD: SUCCESS", flush=True)
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
