"""Publish an explicitly reviewed SmartEnergy AI cluster model and Gold tables."""

import argparse
import hashlib
import json
from pathlib import Path
from tempfile import TemporaryDirectory
from time import perf_counter

from pyspark.ml import PipelineModel
from pyspark.sql import functions as F

from src.collection.prepare import SHA256
from src.ml.experiment import CONFIGS, KS, OPTIONS, OUTPUT, SEEDS, experiment_path, fit, input_data, measure, session
from src.streaming.spark_job import report
from src.transformations.medallion import fingerprint, require


EXPERIMENT_SCHEMA = """
configuration STRING, features ARRAY<STRING>, standardized BOOLEAN, k INT, seed INT,
scope STRING, omitted STRING, rows INT, silhouette DOUBLE, training_cost DOUBLE,
centroids ARRAY<STRUCT<cluster:INT,size:INT,original_coordinates:MAP<STRING,DOUBLE>>>,
assignments ARRAY<STRUCT<dam_id:STRING,period:STRING,cluster:INT>>, ari_to_full_seed23 DOUBLE
"""


def gold_tables(spark, model, frame, profiles, selected, experiments, snapshot):
    predicted = model.transform(frame).drop("features", "assembled")
    mean_order = (predicted.groupBy("prediction").avg("fill_pct")
                  .orderBy("avg(fill_pct)", "prediction").collect())
    require(len(mean_order) == len(profiles), "Chaque cluster doit avoir une interprétation revue.")
    lookup = spark.createDataFrame([
        (row.prediction, index, profile["name"], profile["interpretation"], profile["follow_up"])
        for index, (row, profile) in enumerate(zip(mean_order, profiles, strict=True), 1)
    ], "prediction int, cluster_order int, cluster_name string, interpretation string, follow_up string")
    assignments = (predicted.join(lookup.select("prediction", "cluster_order", "cluster_name"), "prediction")
                   .withColumnRenamed("prediction", "cluster_id")
                   .withColumn("threshold_band", F.when(F.col("fill_pct") < 20, "below_20")
                               .when(F.col("fill_pct") < 40, "from_20_to_below_40").otherwise("at_least_40"))
                   .withColumn("gold_snapshot", F.lit(snapshot)))
    summary = (assignments.groupBy("cluster_order", "cluster_id", "cluster_name", "gold_snapshot")
               .agg(F.count("*").alias("observations"), F.round(F.avg("fill_pct"), 10).alias("mean_fill_pct"),
                    F.min("fill_pct").alias("min_fill_pct"), F.max("fill_pct").alias("max_fill_pct"),
                    F.round(F.avg("gap_to_reference_pp"), 10).alias("mean_gap_pp"),
                    F.sort_array(F.collect_set("dam_name")).alias("dams"),
                    F.sort_array(F.collect_set("period")).alias("periods"),
                    F.count_if(F.col("threshold_band") == "below_20").alias("below_20"),
                    F.count_if(F.col("threshold_band") == "from_20_to_below_40").alias("from_20_to_below_40"),
                    F.count_if(F.col("threshold_band") == "at_least_40").alias("at_least_40"))
               .join(lookup.select("cluster_order", "interpretation", "follow_up"), "cluster_order"))
    sizes = {r.cluster_id: r.observations for r in summary.select("cluster_id", "observations").collect()}
    require(sizes == {c["cluster"]: c["size"] for c in selected["centroids"]}
            and sum(sizes.values()) == 20
            and assignments.select("dam_id", "period").distinct().count() == 20,
            "Tables Gold ML incohérentes avec les partitions et la granularité officielle.")
    require(not summary.where("below_20 + from_20_to_below_40 + at_least_40 != observations").take(1),
            "Comptage des seuils illustratifs incohérent.")
    centers = spark.createDataFrame([(c["cluster"], c["original_coordinates"]) for c in selected["centroids"]],
                                    "cluster_id int, centroid_original map<string,double>")
    summary = summary.join(centers, "cluster_id")
    trial_table = (spark.createDataFrame(experiments, EXPERIMENT_SCHEMA)
                   .withColumn("gold_snapshot", F.lit(snapshot)))
    require(trial_table.count() == 108 and trial_table.select("configuration", "k", "seed", "scope", "omitted")
            .distinct().count() == 108, "Grille d’expérimentations Gold incomplète ou dupliquée.")
    return {"dam_cluster_assignments": assignments, "dam_cluster_summary": summary,
            "dam_cluster_experiments": trial_table}


def publish(spark, frame, model, tables, metadata, content_key):
    output = OUTPUT / "snapshots"
    output.mkdir(parents=True, exist_ok=True)
    final = output / content_key
    digests = {name: fingerprint(table) for name, table in tables.items()}
    metadata["tables_sha256"] = digests
    model_results = fingerprint(model.transform(frame).select("dam_id", "period", "prediction", "features"))

    def verify(location):
        loaded = PipelineModel.load(str(location / "model"))
        loaded_rows = loaded.transform(frame).select("dam_id", "period", "prediction", "features")
        require(fingerprint(loaded_rows) == model_results, "Le pipeline rechargé change les vecteurs ou affectations.")
        require(json.loads((location / "manifest.json").read_text(encoding="utf-8")) == metadata,
                "Le manifeste du modèle diffère du snapshot attendu.")
        for name, digest in digests.items():
            require(fingerprint(spark.read.parquet(str(location / "gold" / name))) == digest,
                    f"Table Gold ML non reproductible : {name}.")

    reused = final.exists()
    if not reused:
        with TemporaryDirectory(dir=output, prefix=".staging-") as temporary:
            staging = Path(temporary) / "snapshot"
            model.write().save(str(staging / "model"))
            for name, table in tables.items():
                table.coalesce(1).write.parquet(str(staging / "gold" / name))
            (staging / "manifest.json").write_text(json.dumps(metadata, ensure_ascii=False, indent=2) + "\n",
                                                  encoding="utf-8")
            verify(staging)
            try:
                staging.rename(final)
            except OSError:
                if not final.is_dir():
                    raise
                verify(final)
                reused = True
    else:
        verify(final)
    report("ml_snapshot_verified", path=str(final), reused=reused, pipeline_reloaded=True,
           assignments=20, distinct_assignments=20, experiments=108, clusters=metadata["selection"]["k"])
    return final


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--gold-snapshot", required=True)
    parser.add_argument("--decision", type=Path, default=Path(__file__).with_name("decision.json"))
    args = parser.parse_args()
    decision_bytes = args.decision.read_bytes()
    decision = json.loads(decision_bytes)
    configuration, k, seed = decision["configuration"], decision["k"], decision["seed"]
    require(configuration in CONFIGS and k in KS and seed in SEEDS and len(decision["profiles"]) == k,
            "La sélection revue ne correspond pas à la grille expérimentale.")
    spark = session("K-means publication")
    try:
        frame = input_data(spark, args.gold_snapshot)
        experiments_bytes = experiment_path(args.gold_snapshot).read_bytes()
        results = json.loads(experiments_bytes)
        require(results["gold_snapshot"] == args.gold_snapshot and results["workbook_sha256"] == SHA256
                and results["spark"] == spark.version and results["master"] == spark.sparkContext.master,
                "Registre expérimental incompatible.")
        selected = next(row for row in results["runs"] if row["scope"] == "full"
                        and (row["configuration"], row["k"], row["seed"]) == (configuration, k, seed))
        started = perf_counter()
        model = fit(frame, configuration, k, seed)
        report("ml_fit_timing", seconds=round(perf_counter() - started, 4), configuration=configuration, k=k, seed=seed)
        require(measure(model, frame, configuration, k, seed, "full") == selected,
                "Le réentraînement du pipeline retenu diffère du registre expérimental.")
        tables = gold_tables(spark, model, frame, decision["profiles"], selected, results["runs"], args.gold_snapshot)
        metadata = {"project": "SmartEnergy AI", "source_gold_snapshot": args.gold_snapshot,
                    "workbook_sha256": SHA256, "spark": spark.version, "master": spark.sparkContext.master,
                    "kmeans_parameters": OPTIONS, "seeds_tested": list(SEEDS),
                    "sensitivity_seed": results["sensitivity_seed"], "selection": decision,
                    "selected_experiment": selected, "comparison": results["comparison"]}
        key = hashlib.sha256(experiments_bytes + decision_bytes + Path(__file__).read_bytes()).hexdigest()
        snapshot = publish(spark, frame, model, tables, metadata, key)
        for name in ("dam_cluster_assignments", "dam_cluster_summary"):
            data = spark.read.parquet(str(snapshot / "gold" / name))
            rows = data.orderBy("cluster_order", "dam_id", "period_order") if name.endswith("assignments") else data.orderBy("cluster_order")
            report("ml_gold_result", name=name, rows=[row.asDict(recursive=True) for row in rows.collect()])
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
