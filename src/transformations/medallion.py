"""Build and verify the SmartEnergy AI Silver and Gold Parquet snapshot."""

from collections import Counter
import hashlib
import json
import math
from pathlib import Path
import re
from statistics import correlation, mean, quantiles, stdev
from tempfile import TemporaryDirectory

from pyspark.sql import SparkSession, functions as F
from pyspark.sql.types import StringType, TimestampType

from src.collection.prepare import FILENAME, PERIODS, SHA256, extract_period, read_cells
from src.streaming.spark_job import PARQUET, PREPARED, report, source_schema
from src.transformations.quality import classify, normalize


OUTPUT = Path("/data/medallion/snapshots")
SQL = Path(__file__).with_name("queries.sql")


def require(condition, message):
    if not condition:
        raise ValueError(message)


def fingerprint(frame):
    # Bounded by the validated 180-cell release. Sort serialized rows, retaining multiplicity.
    digest = hashlib.sha256(frame.schema.simpleString().encode())
    for row in sorted(frame.toJSON().collect()):
        digest.update(row.encode() + b"\n")
    return digest.hexdigest()


def inspect_source(spark, bronze):
    schema = source_schema()
    expected = [(field.name, field.dataType) for field in schema]
    expected += [("ingested_at_utc", TimestampType()), ("input_file", StringType())]
    actual = [(field.name, field.dataType) for field in bronze.schema]
    require(actual == expected, f"Schéma Bronze inattendu : {bronze.schema.simpleString()}")
    bronze.printSchema()

    workbook = (Path("/data/raw") / FILENAME).read_bytes()
    require(hashlib.sha256(workbook).hexdigest() == SHA256, "Empreinte du classeur invalide.")
    manifest = json.loads((PREPARED / "manifest.json").read_text(encoding="utf-8"))
    require(manifest["sha256"] == SHA256 and manifest["reference_period"] == PERIODS[0]
            and manifest["replay_periods"] == list(PERIODS[1:]), "Manifeste incohérent.")
    files = [PREPARED / "reference.jsonl"] + [
        PREPARED / "replay" / f"period-{index:02d}.jsonl" for index in range(1, len(PERIODS))
    ]
    cells = read_cells(workbook)
    original = []
    for index, (file, period, column) in enumerate(zip(files, PERIODS, "CDEFGH", strict=True)):
        extracted = extract_period(cells, column, index, period)
        prepared = [json.loads(line) for line in file.read_text(encoding="utf-8").splitlines()]
        require(prepared == extracted, f"Écart entre le classeur officiel et {file.name}.")
        original.extend(extracted)

    official = (spark.read.schema(schema).json([str(file) for file in files[1:]])
                .withColumn("input_file", F.regexp_extract(F.input_file_name(), r"([^/]+)$", 1)))
    observed = bronze.select(*official.columns)
    require(observed.count() == 180 and not official.exceptAll(observed).take(1)
            and not observed.exceptAll(official).take(1), "Bronze diffère des 180 observations officielles.")
    require(not bronze.where(F.col("ingested_at_utc").isNull()).take(1), "Timestamp Bronze manquant.")
    reference = (spark.read.schema(schema).json(str(files[0]))
                 .withColumn("indicator_normalized", normalize(F.col("indicator"))))
    require(reference.select("indicator_id").distinct().count() == 36, "Références historiques ambiguës.")
    report("source_verified", bronze_rows=180, historical_reference_rows=36, workbook_sha256=SHA256)
    return reference, original


def gold_tables(spark):
    chunks = re.split(r"(?m)^-- name: ([a-z_]+)\s*$", SQL.read_text(encoding="utf-8"))
    for name, statement in zip(chunks[1::2], chunks[2::2], strict=True):
        result = spark.sql(statement.strip().removesuffix(";"))
        result.createOrReplaceTempView(name)
        yield name, result


def validate(accepted, rejected, gold, original):
    require(accepted.count() == 143 and rejected.count() == 37, "Bilan Silver différent de 143 + 37.")
    require(accepted.unionByName(rejected).select("indicator_id", "period").distinct().count() == 180,
            "La clé métier (indicator_id, period) n’est pas unique.")
    reasons = {row.rejection_reasons[0]: row["count"]
               for row in rejected.groupBy("rejection_reasons").count().collect()}
    require(reasons == {"source_blank": 17, "source_excel_error": 20}
            and not rejected.where(F.size("rejection_reasons") != 1).take(1), "Motifs de rejet inattendus.")
    require(not accepted.where("quality != 'valid' OR value IS NULL OR "
                               "(section = 'remplissage_barrages' AND (unit != 'pct' OR value NOT BETWEEN 0 AND 100))")
            .take(1), "Valeur ou unité non conforme dans Silver.")
    require(accepted.where("indicator_id = 'r29' AND value < 0").count() == 1
            and accepted.where("indicator_id IN ('r14', 'r15') AND value = 0").count() == 10,
            "Les valeurs signées ou les zéros publiés ont été perdus.")

    original_cells = {(r["indicator_id"], r["period_order"]): r for r in original}
    counts = Counter(r["period_order"] for r in original if r["quality"] == "valid" and r["period_order"])
    for row in gold["observations_by_period"].collect():
        require(row.observations == 36 and row.accepted == counts[row.period_order]
                and row.accepted + row.rejected == row.observations, "Contrôle par période incohérent.")
    grouped = Counter((r["period_order"], r["section"], r["quality"] == "valid")
                      for r in original if r["period_order"])
    for row in gold["quality_by_period_section"].collect():
        key = (row.period_order, row.section)
        require(row.accepted == grouped[(*key, True)] and row.rejected == grouped[(*key, False)]
                and abs(row.quality_pct - 100 * row.accepted / row.observations) < 1e-6,
                "Contrôle par période et rubrique incohérent.")

    def close(actual, expected):
        return actual is None if expected is None else actual is not None and math.isclose(
            actual, expected, abs_tol=1e-9, rel_tol=1e-10)

    electricity = gold["electricity_trend"].collect()
    require(len(electricity) == 5, "Série électrique incomplète.")
    for row in electricity:
        i = row.period_order
        level = original_cells[("r35", i)]["value"]
        previous = original_cells[("r35", i - 1)]["value"] if i > 1 else None
        change = level - previous if previous is not None else None
        require(close(row.consumption_million_kwh, level) and close(row.previous_million_kwh, previous)
                and close(row.change_million_kwh, change)
                and close(row.change_pct, 100 * change / previous if previous else None),
                "Écart sur la consommation ou sa variation.")

    ids = ("r46", "r47", "r48", "r49")
    dams = gold["dam_trend_and_ranking"].collect()
    require({(r.dam_id, r.period_order) for r in dams} == {(d, i) for d in ids for i in range(1, 6)}
            and len(dams) == gold["dam_analytics"].count() == 20, "Table barrage–période incomplète.")
    for row in dams:
        dam, i = row.dam_id, row.period_order
        level = original_cells[(dam, i)]["value"]
        history = original_cells[(dam, 0)]["value"]
        change = level - original_cells[(dam, i - 1)]["value"] if i > 1 else None
        rank = 1 + len({original_cells[(d, i)]["value"] for d in ids if original_cells[(d, i)]["value"] > level})
        require(close(row.fill_pct, level) and close(row.historical_fill_pct, history)
                and close(row.gap_to_reference_pp, level - history) and close(row.change_pp, change)
                and row.fill_rank == rank, "Écart sur une jointure, variation ou classement hydraulique.")
    summaries = gold["dam_summary"].collect()
    require({row.dam_id for row in summaries} == set(ids), "Synthèse des barrages incomplète.")
    for row in summaries:
        values = [original_cells[(row.dam_id, i)]["value"] for i in range(1, 6)]
        require(row.observations == 5 and close(row.min_fill_pct, min(values))
                and close(row.max_fill_pct, max(values)) and close(row.mean_fill_pct, sum(values) / 5),
                "Écart sur les statistiques par barrage.")
    alerts = {(r.dam_id, r.period_order): r.attention_level for r in gold["dam_attention"].collect()}
    require(alerts == {(r.dam_id, r.period_order): "critical_illustrative" if r.fill_pct < 20 else "low_illustrative"
                       for r in dams if r.fill_pct < 40}, "Classement par seuil incohérent.")
    variables = {
        "fill_pct": [r.fill_pct for r in dams],
        "historical_fill_pct": [r.historical_fill_pct for r in dams],
        "gap_to_reference_pp": [r.gap_to_reference_pp for r in dams],
    }
    distributions = gold["dam_feature_distributions"].collect()
    require({row.feature for row in distributions} == set(variables), "Distributions incomplètes.")
    for row in distributions:
        values = variables[row.feature]
        require(row.observations == len(values) and row.distinct_values == len(set(values))
                and close(row.minimum, min(values)) and close(row.maximum, max(values))
                and close(row.mean, mean(values)) and close(row.sample_stddev, stdev(values))
                and all(close(observed, expected) for observed, expected in
                        zip(row.quartiles, quantiles(values, method="inclusive"), strict=True)),
                "Statistiques des futures variables incohérentes.")
    pearson = gold["dam_feature_correlations"].first()
    require(pearson.observations == 20
            and close(pearson.fill_with_reference, correlation(variables["fill_pct"], variables["historical_fill_pct"]))
            and close(pearson.fill_with_gap, correlation(variables["fill_pct"], variables["gap_to_reference_pp"]))
            and close(pearson.reference_with_gap,
                      correlation(variables["historical_fill_pct"], variables["gap_to_reference_pp"])),
            "Corrélations de Pearson incohérentes.")
    report("quality_verified", accepted=143, rejected=37, reasons=reasons, duplicates=0, dam_observations=20)


def publish(spark, bronze, tables):
    payload = hashlib.sha256(fingerprint(bronze).encode() + SHA256.encode())
    for file in (SQL, Path(__file__), Path(__file__).with_name("quality.py")):
        payload.update(file.read_bytes())
    location = OUTPUT / payload.hexdigest()
    OUTPUT.mkdir(parents=True, exist_ok=True)
    digests = {name: fingerprint(table) for name, table in tables.items()}

    def check(path):
        for name, digest in digests.items():
            require(fingerprint(spark.read.parquet(str(path / name))) == digest,
                    f"Le contenu Parquet diverge pour {name}.")

    reused = location.exists()
    if not reused:
        with TemporaryDirectory(dir=OUTPUT, prefix=".staging-") as temp:
            staging = Path(temp) / "snapshot"
            for name, table in tables.items():
                table.coalesce(1).write.parquet(str(staging / name))
            check(staging)
            (staging / "manifest.json").write_text(json.dumps({
                "project": "SmartEnergy AI", "workbook_sha256": SHA256, "tables_sha256": digests,
            }, indent=2) + "\n", encoding="utf-8")
            try:
                staging.rename(location)
            except OSError:
                if not location.is_dir():
                    raise
                check(location)
                reused = True
    else:
        check(location)
    report("snapshot_verified", path=str(location), reused=reused, tables=len(tables))


def main():
    spark = (SparkSession.builder.appName("SmartEnergy AI - Medallion")
             .master("local[2]").config("spark.sql.session.timeZone", "UTC")
             .config("spark.sql.shuffle.partitions", "2").config("spark.ui.enabled", "false")
             .config("spark.sql.adaptive.enabled", "false").getOrCreate())
    spark.sparkContext.setLogLevel("ERROR")
    try:
        bronze = spark.read.parquet(PARQUET).cache()
        reference, original = inspect_source(spark, bronze)
        reference.createOrReplaceTempView("historical_reference")
        assessed = classify(spark, bronze, reference, PERIODS[1:]).cache()
        assessed.createOrReplaceTempView("classified_observations")
        accepted = assessed.where("size(rejection_reasons) = 0")
        rejected = assessed.where("size(rejection_reasons) > 0")
        accepted.createOrReplaceTempView("accepted_observations")
        gold = dict(gold_tables(spark))
        validate(accepted, rejected, gold, original)
        tables = {"silver/accepted": accepted, "silver/rejected": rejected,
                  "silver/historical_reference": reference}
        tables.update({f"gold/{name}": table for name, table in gold.items()})
        publish(spark, bronze, tables)
        for name, table in gold.items():
            report("sql_result", name=name, rows=[row.asDict() for row in table.collect()])
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
