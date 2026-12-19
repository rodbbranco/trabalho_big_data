"""Demonstrate Kafka Structured Streaming event-time windows without data writes.

This non-destructive lab step reads synthetic energy events from Redpanda using
Spark Structured Streaming, applies an event-time watermark and one-minute
window, and prints updated municipal aggregates for inspection.

The local checkpoint is ONLY for this smoke test; the persistent analytical
sink and durable checkpoint are implemented in a later step.

Usage inside the existing Spark container:
    spark-submit --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.5 \
        /opt/work/jobs/energia_streaming_janelas_smoke.py
"""

from __future__ import annotations

import argparse
import json
from typing import Any

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import DoubleType, StringType, StructField, StructType

DEFAULT_BROKER = "energy-redpanda:9092"
DEFAULT_TOPIC = "energia-consumo-eventos"
DEFAULT_CHECKPOINT = "/tmp/energia-streaming-checkpoints/janelas-smoke-v1"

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
    """Accept broker, topic and checkpoint values for repeatable lab runs."""
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--broker", default=DEFAULT_BROKER)
    parser.add_argument("--topic", default=DEFAULT_TOPIC)
    parser.add_argument("--checkpoint", default=DEFAULT_CHECKPOINT)
    return parser.parse_args()


def parse_events(kafka_rows: DataFrame) -> DataFrame:
    """Decode Kafka JSON and select valid synthetic energy readings only.

    This is a read-only smoke test. Invalid rows are filtered, not quarantined;
    monitoring and rejected-event handling belong in the persisted pipeline.
    The earlier batch snapshot check confirmed zero invalid source messages.
    """
    decoded = (
        kafka_rows.select(
            F.col("key").cast("string").alias("kafka_key"),
            F.from_json(F.col("value").cast("string"), EVENT_SCHEMA).alias("event"),
        )
        .withColumn(
            "event_time",
            F.to_timestamp(F.col("event.timestamp"), "yyyy-MM-dd'T'HH:mm:ss.SSSX"),
        )
    )

    return decoded.filter(
        F.col("event").isNotNull()
        & F.col("event.event_id").isNotNull()
        & F.col("event_time").isNotNull()
        & F.col("event.concelho_cod").rlike("^[0-9]{4}$")
        & F.col("event.concelho_nome").isNotNull()
        & F.col("event.consumo_kwh").isNotNull()
        & (~F.isnan(F.col("event.consumo_kwh")))
        & (F.col("event.consumo_kwh") >= 0)
        & (F.col("event.origem") == "simulacao")
        & (F.col("event.tipo_evento") == "leitura_consumo")
        & (F.col("kafka_key") == F.col("event.concelho_cod"))
    ).select(
        F.col("event.concelho_cod").alias("concelho_cod"),
        F.col("event.concelho_nome").alias("concelho_nome"),
        F.col("event.consumo_kwh").alias("consumo_kwh"),
        "event_time",
    )


def aggregate_windows(events: DataFrame) -> DataFrame:
    """Compute one-minute tumbling windows with two-minute allowed lateness.

    Update mode emits provisional results immediately. A watermark affects
    late-event handling and state eviction but does not mean every printed row
    is final. No append-mode finalized windows are expected from only 12 events
    that all occurred in the same minute.
    """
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
            "concelho_cod",
            "concelho_nome",
            "numero_eventos",
            "consumo_total_kwh",
            "consumo_medio_kwh",
        )
    )


def print_microbatch(batch: DataFrame, batch_id: int) -> None:
    """Print every updated window in the bounded smoke-test microbatch."""
    rows = batch.orderBy("janela_inicio_utc", "concelho_cod").collect()
    print(f"STREAM MICRO-BATCH: batch_id={batch_id} window_rows={len(rows)}", flush=True)
    for row in rows:
        print(
            "STREAM WINDOW: "
            f"start={row['janela_inicio_utc']} end={row['janela_fim_utc']} "
            f"municipality={row['concelho_cod']} name={row['concelho_nome']} "
            f"events={row['numero_eventos']} "
            f"total_kwh={row['consumo_total_kwh']} "
            f"average_kwh={row['consumo_medio_kwh']}",
            flush=True,
        )


def main() -> None:
    """Run available Kafka offsets once using an isolated local checkpoint."""
    args = parse_args()
    spark = (
        SparkSession.builder.appName("EnergyStructuredStreamingWindowSmoke")
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.shuffle.partitions", "3")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")

    try:
        kafka = (
            spark.readStream.format("kafka")
            .option("kafka.bootstrap.servers", args.broker)
            .option("subscribe", args.topic)
            .option("startingOffsets", "earliest")
            .option("failOnDataLoss", "true")
            .load()
        )
        windows = aggregate_windows(parse_events(kafka))
        print(
            "STREAM START: "
            f"topic={args.topic} broker={args.broker} "
            "window=1 minute watermark=2 minutes mode=update "
            f"checkpoint={args.checkpoint}",
            flush=True,
        )

        query = (
            windows.writeStream.outputMode("update")
            .foreachBatch(print_microbatch)
            .option("checkpointLocation", args.checkpoint)
            .trigger(availableNow=True)
            .start()
        )
        query.awaitTermination()
        for progress in query.recentProgress:
            if isinstance(progress, str):
                progress = json.loads(progress)
            print(
                "STREAM PROGRESS: "
                f"batch_id={progress.get('batchId')} "
                f"input_rows={progress.get('numInputRows')} "
                f"watermark={progress.get('eventTime', {}).get('watermark')}",
                flush=True,
            )
        if query.exception() is not None:
            raise RuntimeError(f"Streaming query stopped with an error: {query.exception()}")
        print("STRUCTURED STREAMING SMOKE: SUCCESS", flush=True)
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
