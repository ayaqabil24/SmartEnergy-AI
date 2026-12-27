"""SmartEnergy AI Spark SQL smoke test, durable stream and Parquet verification."""

import argparse
import json
from pathlib import Path
import signal
from threading import Event
import time
from tempfile import NamedTemporaryFile


PREPARED = Path("/data/prepared")
INBOX = Path("/data/inbox")
CHECKPOINT = "/data/checkpoints/ingestion-v1"
PARQUET = "/data/parquet/indicators"
HEARTBEAT = Path("/tmp/smartenergy-stream-heartbeat")
PUBLIC_HEARTBEAT = Path(CHECKPOINT).parent / "stream-status.json"


def publish_status(query, active):
    with NamedTemporaryFile(dir=PUBLIC_HEARTBEAT.parent, prefix=".stream-status-", delete=False,
                            mode="w", encoding="utf-8") as staging:
        path = Path(staging.name)
        json.dump({"active": active, "observed_at_unix": time.time(), "query_id": str(query.id),
                   "run_id": str(query.runId)}, staging)
    try:
        path.replace(PUBLIC_HEARTBEAT)
    finally:
        path.unlink(missing_ok=True)


def source_schema():
    from pyspark.sql.types import DoubleType, IntegerType, StringType, StructField, StructType

    return StructType([
        StructField("indicator_id", StringType()),
        StructField("indicator", StringType()),
        StructField("section", StringType()),
        StructField("unit", StringType()),
        StructField("period", StringType()),
        StructField("period_type", StringType()),
        StructField("period_order", IntegerType()),
        StructField("value", DoubleType()),
        StructField("quality", StringType()),
        StructField("source_value", StringType()),
        StructField("source_cell", StringType()),
    ])


def report(event, **details):
    print(json.dumps({"project": "SmartEnergy AI", "event": event, **details}), flush=True)


def smoke(spark, manifest):
    from pyspark.ml.clustering import KMeans

    reference = spark.read.schema(source_schema()).json(str(PREPARED / "reference.jsonl"))
    reference.createOrReplaceTempView("historical_reference")
    count = spark.sql("SELECT count(*) FROM historical_reference "
                      "WHERE period_type = 'historical_average'").first()[0]
    if count != manifest["records_per_period"]:
        raise ValueError(f"Nombre inattendu de lignes de référence : {count}")
    estimator = KMeans(k=2)
    report("smoke", spark=spark.version, master=spark.sparkContext.master,
           spark_sql_reference_rows=count, mllib_estimator=type(estimator).__name__)


def stream(spark):
    from pyspark.sql import functions as F

    stop = Event()
    signal.signal(signal.SIGTERM, lambda *_: stop.set())
    signal.signal(signal.SIGINT, lambda *_: stop.set())
    INBOX.mkdir(parents=True, exist_ok=True)
    observations = (
        spark.readStream.schema(source_schema())
        .option("maxFilesPerTrigger", 1)
        .option("pathGlobFilter", "period-*.jsonl")
        .option("mode", "FAILFAST")
        .json(str(INBOX))
        .where(F.col("period_type") == "observation")
        .withColumn("ingested_at_utc", F.current_timestamp())
        .withColumn("input_file", F.regexp_extract(F.input_file_name(), r"([^/]+)$", 1))
    )
    query = (observations.writeStream.format("parquet").outputMode("append")
             .option("checkpointLocation", CHECKPOINT).option("path", PARQUET)
             .trigger(processingTime="2 seconds").start())
    report("stream_started", query_id=str(query.id), run_id=str(query.runId))
    last_batch = -1
    last_heartbeat = 0
    try:
        while not stop.is_set() and query.isActive:
            HEARTBEAT.touch()
            if time.monotonic() - last_heartbeat >= 2:
                publish_status(query, active=True)
                last_heartbeat = time.monotonic()
            for progress in query.recentProgress:
                if progress["batchId"] > last_batch and progress["numInputRows"] > 0:
                    report("micro_batch", query_id=progress["id"], run_id=progress["runId"],
                           batch_id=progress["batchId"], timestamp=progress["timestamp"],
                           input_rows=progress["numInputRows"], duration_ms=progress["durationMs"])
                    last_batch = progress["batchId"]
            stop.wait(0.5)
        if not stop.is_set():
            query.awaitTermination()
            raise RuntimeError("La requête de streaming s’est arrêtée.")
    finally:
        HEARTBEAT.unlink(missing_ok=True)
        query.stop()
        publish_status(query, active=False)


def verify(spark, manifest):
    from pyspark.sql import functions as F

    rows = spark.read.parquet(PARQUET).cache()
    periods = manifest["replay_periods"]
    records_per_period = manifest["records_per_period"]
    expected_files = {f"period-{i:02d}.jsonl": period for i, period in enumerate(periods, 1)}
    per_file = rows.groupBy("input_file", "period").count().orderBy("input_file").collect()
    counts = {(r.input_file, r.period): r["count"] for r in per_file}
    expected = {(file, period): records_per_period for file, period in expected_files.items()}
    total = rows.count()
    unique = rows.select("indicator_id", "period").distinct().count()
    if counts != expected or total != len(periods) * records_per_period or total != unique:
        raise ValueError(f"Résultat inattendu : {counts}, total={total}, clés distinctes={unique}")
    if rows.where(F.col("ingested_at_utc").isNull()).count():
        raise ValueError("Timestamp d’ingestion manquant.")

    schema = source_schema()
    official = (spark.read.schema(schema).json([str(PREPARED / "replay" / name)
                                               for name in expected_files])
                .withColumn("input_file", F.regexp_extract(F.input_file_name(), r"([^/]+)$", 1)))
    observed = rows.select(*official.columns)
    if official.exceptAll(observed).take(1) or observed.exceptAll(official).take(1):
        raise ValueError("Le Parquet diffère des lots préparés, provenance comprise.")

    report("parquet_verified", total_rows=total, duplicates=total - unique,
           by_file=[r.asDict() for r in per_file],
           quality={r.quality: r["count"] for r in rows.groupBy("quality").count().collect()})


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("command", choices=("health", "smoke", "stream", "verify"))
    args = parser.parse_args()
    if args.command == "health":
        return 0 if HEARTBEAT.exists() and time.time() - HEARTBEAT.stat().st_mtime < 15 else 1

    from pyspark.sql import SparkSession

    if args.command == "stream":
        HEARTBEAT.unlink(missing_ok=True)
    spark = (SparkSession.builder.appName(f"SmartEnergy AI - {args.command}")
             .master("local[2]").config("spark.sql.session.timeZone", "UTC")
             .config("spark.sql.shuffle.partitions", "2").config("spark.ui.enabled", "false")
             .getOrCreate())
    spark.sparkContext.setLogLevel("WARN")
    try:
        if args.command == "stream":
            stream(spark)
        else:
            manifest = json.loads((PREPARED / "manifest.json").read_text(encoding="utf-8"))
            action = smoke if args.command == "smoke" else verify
            action(spark, manifest)
    finally:
        spark.stop()
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
