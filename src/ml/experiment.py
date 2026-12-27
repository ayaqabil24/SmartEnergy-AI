"""Controlled, descriptive Spark MLlib experiments for SmartEnergy AI."""

import argparse
from collections import Counter
import hashlib
from itertools import combinations
import json
import math
import os
from pathlib import Path
import re
from statistics import mean
from tempfile import TemporaryDirectory

from pyspark.ml import Pipeline
from pyspark.ml.clustering import KMeans
from pyspark.ml.evaluation import ClusteringEvaluator
from pyspark.ml.feature import StandardScaler, VectorAssembler
from pyspark.sql import SparkSession, functions as F

from src.collection.prepare import FILENAME, PERIODS, SHA256
from src.streaming.spark_job import report
from src.transformations.medallion import fingerprint, require


CONFIGS = {"A": ["fill_pct"], "B": ["gap_to_reference_pp"],
           "C": ["fill_pct", "gap_to_reference_pp"]}
SEEDS = (11, 23, 47)
SENSITIVITY_SEED = 23
KS = (2, 3, 4)
OPTIONS = {"maxIter": 40, "tol": 1e-6, "initMode": "k-means||", "initSteps": 2,
           "solver": "row", "distanceMeasure": "euclidean"}
GOLD = Path("/data/medallion/snapshots")
OUTPUT = Path("/data/ml")


def session(action):
    spark = (SparkSession.builder.appName(f"SmartEnergy AI - {action}").master("local[2]")
             .config("spark.ui.enabled", "false").config("spark.sql.shuffle.partitions", "2")
             .config("spark.sql.session.timeZone", "UTC").config("spark.ui.showConsoleProgress", "false")
             .getOrCreate())
    spark.sparkContext.setLogLevel("ERROR")
    return spark


def input_data(spark, snapshot):
    require(re.fullmatch(r"[0-9a-f]{64}", snapshot), "Identifiant de snapshot Gold invalide.")
    directory = GOLD / snapshot
    manifest = json.loads((directory / "manifest.json").read_text(encoding="utf-8"))
    raw = Path("/data/raw") / FILENAME
    require(manifest["workbook_sha256"] == hashlib.sha256(raw.read_bytes()).hexdigest() == SHA256,
            "Empreinte du classeur officiel invalide.")
    gold = spark.read.parquet(str(directory / "gold" / "dam_analytics"))
    require(fingerprint(gold) == manifest["tables_sha256"]["gold/dam_analytics"],
            "Le Parquet Gold diffère du snapshot validé.")
    rows = gold.collect()
    dams = {f"r{index}" for index in range(46, 50)}
    keys = {(d, period, i) for d in dams for i, period in enumerate(PERIODS[1:], 1)}
    require(len(rows) == 20 and {(r.dam_id, r.period, r.period_order) for r in rows} == keys,
            "Les vingt clés barrage–période sont requises sans doublon.")
    for row in rows:
        require(bool(row.dam_name) and all(v is not None and math.isfinite(v) for v in
                    (row.fill_pct, row.historical_fill_pct, row.gap_to_reference_pp))
                and 0 <= row.fill_pct <= 100 and 0 <= row.historical_fill_pct <= 100
                and math.isclose(row.fill_pct - row.historical_fill_pct, row.gap_to_reference_pp, abs_tol=1e-9),
                f"Donnée Gold invalide pour {row.dam_id} / {row.period}.")
    require(all(len({(r.dam_name, r.historical_fill_pct) for r in rows if r.dam_id == dam}) == 1
                for dam in dams), "Nom ou référence historique incohérent par barrage.")
    report("ml_gold_verified", rows=len(rows), dams=sorted(dams), gold_snapshot=snapshot, workbook_sha256=SHA256)
    return gold.orderBy("dam_id", "period_order").coalesce(1).cache()


def fit(frame, configuration, k, seed):
    columns = CONFIGS[configuration]
    scaled = configuration == "C"
    stages = [VectorAssembler(inputCols=columns, outputCol="assembled" if scaled else "features")]
    if scaled:
        stages.append(StandardScaler(inputCol="assembled", outputCol="features", withMean=True, withStd=True))
    stages.append(KMeans(k=k, seed=seed, featuresCol="features", predictionCol="prediction", **OPTIONS))
    return Pipeline(stages=stages).fit(frame)


def measure(model, frame, configuration, k, seed, scope, omitted=None):
    algorithm = model.stages[-1]
    centers = algorithm.clusterCenters()
    columns = CONFIGS[configuration]
    prediction = model.transform(frame).select("dam_id", "period", "features", "prediction").cache()
    try:
        rows = prediction.orderBy("dam_id", "period").collect()
        sizes = Counter(row.prediction for row in rows)
        require(len(centers) == k and len(sizes) == k and len(rows) > k,
                f"Partition dégénérée : {configuration} / {k} / {seed} / {scope} / {omitted}.")
        require(all(len(row.features) == len(columns) and all(math.isfinite(v) for v in row.features)
                    for row in rows), "Vecteur MLlib invalide.")
        silhouette = ClusteringEvaluator(featuresCol="features", predictionCol="prediction",
                                        metricName="silhouette", distanceMeasure="squaredEuclidean").evaluate(prediction)
        cost = algorithm.summary.trainingCost
    finally:
        prediction.unpersist()

    squared = sum(sum((v - c) ** 2 for v, c in zip(row.features, centers[row.prediction], strict=True))
                  for row in rows)
    require(math.isfinite(silhouette) and -1 <= silhouette <= 1 and math.isfinite(cost) and cost >= 0
            and math.isclose(cost, squared, rel_tol=1e-7, abs_tol=1e-9), "Métriques K-means incohérentes.")
    native_centers = centers
    if configuration == "C":
        transform = model.stages[1]
        require(all(math.isfinite(sigma) and sigma > 0 for sigma in transform.std), "Échelle dégénérée.")
        native_centers = [[float(v * sigma + mu) for v, sigma, mu in
                           zip(center, transform.std, transform.mean, strict=True)] for center in centers]
    return {
        "configuration": configuration, "features": columns, "standardized": configuration == "C",
        "k": k, "seed": seed, "scope": scope, "omitted": omitted, "rows": len(rows),
        "silhouette": round(silhouette, 10), "training_cost": round(cost, 10),
        "centroids": [{"cluster": index, "size": sizes[index],
                       "original_coordinates": {column: round(float(v), 10)
                                                for column, v in zip(columns, center, strict=True)}}
                      for index, center in enumerate(native_centers)],
        "assignments": [{"dam_id": r.dam_id, "period": r.period, "cluster": r.prediction} for r in rows],
        "ari_to_full_seed23": None,
    }


def adjusted_rand(left, right):
    """ARI on common official keys, invariant to permutation of cluster numbers."""
    def partition(run):
        return {(r["dam_id"], r["period"]): r["cluster"] for r in run["assignments"]}

    a, b = partition(left), partition(right)
    pairs = [(a[key], b[key]) for key in sorted(a.keys() & b.keys())]
    require(len(pairs) == min(len(a), len(b)) and len(pairs) > 1, "Parties communes de l’ARI invalides.")

    def concordant(counts):
        return sum(math.comb(n, 2) for n in counts.values())

    observed = concordant(Counter(pairs))
    marginal_a = concordant(Counter(x for x, _ in pairs))
    marginal_b = concordant(Counter(y for _, y in pairs))
    expected = marginal_a * marginal_b / math.comb(len(pairs), 2)
    denominator = (marginal_a + marginal_b) / 2 - expected
    return round((observed - expected) / denominator, 10) if denominator else 1.0


def record_runs(frame):
    runs, comparison = [], []
    for configuration in CONFIGS:
        for k in KS:
            full = [measure(fit(frame, configuration, k, seed), frame, configuration, k, seed, "full")
                    for seed in SEEDS]
            baseline = next(row for row in full if row["seed"] == SENSITIVITY_SEED)
            pairwise = [{"seeds": [a["seed"], b["seed"]], "ari": adjusted_rand(a, b)}
                        for a, b in combinations(full, 2)]
            require(adjusted_rand(baseline, baseline) == 1.0, "ARI hors contrat.")
            sensitivity = []
            for field, omissions, remaining in (("period", PERIODS[1:], 16),
                                                 ("dam_id", tuple(f"r{i}" for i in range(46, 50)), 15)):
                for omission in omissions:
                    subset = frame.where(F.col(field) != omission)
                    run = measure(fit(subset, configuration, k, SENSITIVITY_SEED), subset,
                                  configuration, k, SENSITIVITY_SEED, f"omit_{field}", omission)
                    require(run["rows"] == remaining, "Effectif de sensibilité inattendu.")
                    run["ari_to_full_seed23"] = adjusted_rand(baseline, run)
                    sensitivity.append(run)
            stats = {
                "configuration": configuration, "k": k,
                "silhouette_mean": round(mean(r["silhouette"] for r in full), 10),
                "silhouette_min": min(r["silhouette"] for r in full),
                "silhouette_max": max(r["silhouette"] for r in full),
                "cost_min": min(r["training_cost"] for r in full),
                "cost_max": max(r["training_cost"] for r in full),
                "full_min_cluster": min(c["size"] for r in full for c in r["centroids"]),
                "sensitivity_min_cluster": min(c["size"] for r in sensitivity for c in r["centroids"]),
                "seed_pairwise_ari": pairwise,
                "seed_ari_min": min(r["ari"] for r in pairwise),
                "period_ari_min": min(r["ari_to_full_seed23"] for r in sensitivity if r["scope"] == "omit_period"),
                "dam_ari_min": min(r["ari_to_full_seed23"] for r in sensitivity if r["scope"] == "omit_dam_id"),
            }
            runs.extend(full + sensitivity)
            comparison.append(stats)
            report("ml_comparison", **stats)
    return runs, comparison


def experiment_path(snapshot):
    code = hashlib.sha256(Path(__file__).read_bytes()).hexdigest()[:16]
    return OUTPUT / "experiments" / f"{snapshot}-{code}.json"


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--gold-snapshot", required=True)
    args = parser.parse_args()
    spark = session("K-means experiments")
    try:
        frame = input_data(spark, args.gold_snapshot)
        runs, comparison = record_runs(frame)
        require(len(runs) == 108 and len(comparison) == 9, "Grille expérimentale incomplète.")
        data = {"project": "SmartEnergy AI", "gold_snapshot": args.gold_snapshot,
                "gold_table": "gold/dam_analytics", "workbook_sha256": SHA256, "spark": spark.version,
                "master": spark.sparkContext.master, "seeds": SEEDS, "sensitivity_seed": SENSITIVITY_SEED,
                "kmeans_parameters": OPTIONS, "comparison": comparison, "runs": runs}
        path = experiment_path(args.gold_snapshot)
        path.parent.mkdir(parents=True, exist_ok=True)
        content = json.dumps(data, ensure_ascii=False, indent=2, allow_nan=False, sort_keys=True) + "\n"
        with TemporaryDirectory(dir=path.parent, prefix=".staging-") as temporary:
            staging = Path(temporary) / "metrics.json"
            staging.write_text(content, encoding="utf-8")
            try:
                os.link(staging, path)
                reused = False
            except FileExistsError:
                require(path.read_text(encoding="utf-8") == content, "Expérimentations non reproductibles.")
                reused = True
        report("ml_experiments_verified", path=str(path), full_runs=27, sensitivity_runs=81, reused=reused)
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
