"""Measure a local Spark batch aggregation on controlled E-REDES replicas."""
import platform
import statistics
import tempfile
import time
from datetime import datetime, timezone
from decimal import Decimal
from pathlib import Path

from pyspark.sql import SparkSession, functions as F

TABLE = "energia.e_redes.consumo_mensal_2021_2025"
FACTORS = (1, 5, 10)
TOTAL = Decimal("227689752420.753")


def report(message):
    """Mark evidence lines so Spark logs can be kept separate."""
    print("BD17 " + message, flush=True)


def validate(rows, factor):
    """Check all annual groups, their coverage and the exact energy checksum."""
    values = {(int(r.ano), r.concelho_cod): r.kwh for r in rows}
    if len(values) != 1390 or len(rows) != 1390:
        raise ValueError("Expected 1390 annual groups")
    if any(r.n != 12 * factor or r.kwh is None for r in rows):
        raise ValueError("Unexpected monthly coverage or null total")
    if sum(values.values()) != TOTAL * factor:
        raise ValueError("Energy checksum mismatch")
    return values


def measure(data, factor):
    """Build a fresh aggregation and check its physical scan after each action."""
    query = data.groupBy("ano", "concelho_cod").agg(
        F.count("*").alias("n"), F.sum("consumo_kwh").alias("kwh"))
    # Force planning before timing. Spark 3.5.5, classic JVM backend, AQE off.
    plan = query._jdf.queryExecution().executedPlan()
    start = time.perf_counter()
    rows = query.collect()
    elapsed = time.perf_counter() - start
    # A reused shuffle may bypass the scan. Verify the scan operator itself.
    pending = [plan]
    scanned = 0
    while pending:
        node = pending.pop()
        if "scan" in node.nodeName().lower():
            metric = node.metrics().get("numOutputRows")
            if metric.isDefined():
                scanned += metric.get().value()
        children = node.children().iterator()
        while children.hasNext():
            pending.append(children.next())
    if scanned != 16680 * factor:
        raise RuntimeError(f"Unexpected scan count: {scanned} for {factor}x")
    return validate(rows, factor), elapsed, scanned


def run(spark, base, root):
    """Materialize local Parquet once per scale and rotate execution order."""
    inputs, sizes = {}, {}
    samples = {f: [] for f in FACTORS}
    report("v2 fresh aggregation")
    report("UTC " + datetime.now(timezone.utc).isoformat())
    report(f"Spark {spark.version} | Python {platform.python_version()} | {platform.machine()}")
    report(f"Master {spark.sparkContext.master} | shuffle=4 | AQE=false | input={TABLE}")
    for name in ("cpu.max", "memory.max"):
        path = Path("/sys/fs/cgroup") / name
        if path.is_file():
            report(f"{name} {path.read_text().strip()}")
    stats = base.agg(F.count("*"), F.countDistinct("concelho_cod", "ano", "mes"),
                     F.count("consumo_kwh"), F.sum("consumo_kwh")).first()
    if tuple(stats) != (16680, 16680, 16680, TOTAL):
        raise ValueError(f"Unexpected source profile: {stats}")
    for factor in FACTORS:
        folder = root / str(factor)
        # Keep identical business keys to measure a fixed-cardinality aggregation.
        expanded = base.withColumn("replica", F.explode(F.sequence(F.lit(1), F.lit(factor))))
        expanded.repartition(4).write.option("compression", "snappy").parquet(folder.as_uri())
        sizes[factor] = sum(p.stat().st_size for p in folder.glob("*.parquet"))
        data = spark.read.parquet(folder.as_uri())
        if data.count() != 16680 * factor or not sizes[factor]:
            raise ValueError("Invalid materialized volume")
        inputs[factor] = data
        report(f"Prepared {factor}x | rows={16680*factor} | parquet_bytes={sizes[factor]}")
    # Warm each query and verify every annual sum against the reference.
    reference = measure(inputs[1], 1)[0]
    expected = {f: {k: v*f for k, v in reference.items()} for f in FACTORS}
    for factor in FACTORS[1:]:
        if measure(inputs[factor], factor)[0] != expected[factor]:
            raise ValueError("Replica mismatch")
    for i in range(6):
        order = FACTORS[i % 3:] + FACTORS[:i % 3]
        for factor in order:
            actual, elapsed, scanned = measure(inputs[factor], factor)
            if actual != expected[factor]:
                raise ValueError("Measured result differs from reference")
            samples[factor].append(elapsed)
            report(f"Round {i+1} | {factor}x | {elapsed:.6f} s | scanned={scanned}")
    baseline = statistics.median(samples[1])
    report("Volume | Linhas | Bytes Parquet | Min s | Mediana s | Max s | Tempo relativo")
    for f, times in samples.items():
        med = statistics.median(times)
        report(f"{f}x | {16680*f} | {sizes[f]} | {min(times):.6f} | {med:.6f} | "
               f"{max(times):.6f} | {med/baseline:.3f}x")


def main():
    """Read the project table without modifying the catalog or Gold outputs."""
    spark = (SparkSession.builder.appName("EnergiaBenchmark")
             .config("spark.sql.shuffle.partitions", "4")
             .config("spark.sql.adaptive.enabled", "false").getOrCreate())
    try:
        if spark.sparkContext.master != "local[2]":
            raise RuntimeError("Run with --master local[2]")
        spark.sparkContext.setLogLevel("WARN")
        base = spark.table(TABLE).select("ano", "mes", "concelho_cod", "consumo_kwh")
        with tempfile.TemporaryDirectory(prefix="energia_bd17_") as folder:
            run(spark, base, Path(folder).resolve())
    finally:
        spark.stop()
    report("SUCCESS")


if __name__ == "__main__":
    main()
