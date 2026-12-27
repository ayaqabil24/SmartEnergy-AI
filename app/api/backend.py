"""Single-session Spark analytics for the SmartEnergy AI API."""

from dataclasses import dataclass
from datetime import datetime, timezone
import json
import logging
import math
import os
from pathlib import Path
import re
from threading import BoundedSemaphore
import time
from urllib.parse import unquote, urlsplit

from pyspark.ml import PipelineModel
from pyspark.sql import SparkSession, functions as F


LOG = logging.getLogger("smartenergy.api")
GOLD = Path("/data/medallion/snapshots")
ML = Path("/data/ml/snapshots")
CHECKPOINTS = Path("/data/checkpoints")


class ApiError(Exception):
    def __init__(self, status, code, message):
        super().__init__(message)
        self.status, self.code, self.message = status, code, message


@dataclass(frozen=True)
class Settings:
    gold: str
    ml: str
    wait_seconds: float

    @classmethod
    def from_env(cls):
        wait = float(os.getenv("SMARTENERGY_SPARK_WAIT_SECONDS", "15"))
        if not math.isfinite(wait) or wait <= 0:
            raise ValueError("Délai Spark invalide.")
        return cls(os.getenv("SMARTENERGY_GOLD_SNAPSHOT", ""), os.getenv("SMARTENERGY_ML_SNAPSHOT", ""), wait)


def read_json(path):
    return json.loads(path.read_text(encoding="utf-8"))


def snapshot_path(root, identifier, code, message):
    if not re.fullmatch(r"[a-f0-9]{64}", identifier):
        raise ApiError(503, code, message)
    path = root / identifier
    if not (path / "manifest.json").is_file():
        raise ApiError(503, code, message)
    return path


def rows(frame):
    return [row.asDict(recursive=True) for row in frame.collect()]


class Backend:
    def __init__(self, settings):
        self.settings = settings
        self.gate = BoundedSemaphore(1)
        self.spark = None
        self.checks = {"spark": False, "data": False, "model": False}
        self.error = None
        self.tables = {}

    def start(self):
        self.spark = (SparkSession.builder.appName("SmartEnergy AI - FastAPI").master("local[2]")
                      .config("spark.ui.enabled", "false").config("spark.ui.showConsoleProgress", "false")
                      .config("spark.sql.shuffle.partitions", "2").config("spark.sql.session.timeZone", "UTC")
                      .getOrCreate())
        self.spark.sparkContext.setLogLevel("ERROR")
        self.spark.range(1).count()
        self.checks["spark"] = True
        self.load()

    def load(self):
        gold = snapshot_path(GOLD, self.settings.gold, "snapshot_unavailable", "Le snapshot Gold est indisponible.")
        try:
            manifest = read_json(gold / "manifest.json")
            source = read_json(Path("/data/prepared/manifest.json"))
            self.tables = {name: self.spark.read.parquet(str(gold / "gold" / name)) for name in (
                "observations_by_period", "quality_by_period_section", "electricity_trend",
                "dam_analytics", "dam_trend_and_ranking",
            )}
            self.tables["rejected"] = self.spark.read.parquet(str(gold / "silver" / "rejected"))
            self.periods = source["replay_periods"]
            self.dams = rows(self.tables["dam_analytics"].select("dam_id", "dam_name").distinct().orderBy("dam_id"))
            self.dam_ids = {d["dam_id"] for d in self.dams}
            self.provenance = {"producer": source["producer"], "license": source["license"],
                               "resource_url": source["resource_url"], "sha256": source["sha256"],
                               "historical_reference": source["reference_period"], "periods": self.periods,
                               "gold_snapshot": self.settings.gold, "ml_snapshot": self.settings.ml}
        except Exception as exc:
            raise ApiError(503, "snapshot_unavailable", "Le snapshot Gold est illisible ou incomplet.") from exc
        self.checks["data"] = True
        ml = snapshot_path(ML, self.settings.ml, "model_unavailable", "Le snapshot ML est indisponible.")
        try:
            metadata = read_json(ml / "manifest.json")
        except (OSError, ValueError) as exc:
            raise ApiError(503, "model_unavailable", "Le manifeste ML est illisible.") from exc
        if (metadata.get("source_gold_snapshot") != self.settings.gold or metadata.get("spark") != self.spark.version
                or metadata.get("workbook_sha256") != manifest.get("workbook_sha256")
                or metadata.get("workbook_sha256") != source.get("sha256")):
            raise ApiError(503, "incompatible_artifacts", "Le modèle ML et le snapshot Gold sont incompatibles.")
        try:
            selected = metadata["selected_experiment"]
            self.model = PipelineModel.load(str(ml / "model"))
            self.tables.update({key: self.spark.read.parquet(str(ml / "gold" / name)) for key, name in (
                ("assignments", "dam_cluster_assignments"), ("clusters", "dam_cluster_summary"),
                ("experiments", "dam_cluster_experiments"),
            )})
            clusters = rows(self.tables["clusters"].orderBy("cluster_order"))
        except Exception as exc:
            raise ApiError(503, "model_unavailable", "Le pipeline sauvegardé ou ses tables sont illisibles.") from exc
        model_centers = self.model.stages[-1].clusterCenters()
        self.cluster_map = {c["cluster_id"]: c for c in clusters}
        if (selected["features"] != ["fill_pct"] or len(self.model.stages) != 2
                or self.model.stages[0].getInputCols() != ["fill_pct"]
                or self.model.stages[-1].getSeed() != selected["seed"]
                or len(model_centers) != selected["k"] or set(self.cluster_map) != set(range(selected["k"]))
                or any(c["gold_snapshot"] != self.settings.gold or not math.isclose(
                    c["centroid_original"]["fill_pct"], float(model_centers[c["cluster_id"]][0]), abs_tol=1e-8)
                       for c in clusters)):
            raise ApiError(503, "incompatible_artifacts", "Le pipeline est incompatible avec la classification de taux.")
        self.metrics = {field: selected[field] for field in ("configuration", "k", "seed", "features", "silhouette", "training_cost")}
        self.metrics.update(seeds_tested=metadata["seeds_tested"], gold_snapshot=self.settings.gold,
                            ml_snapshot=self.settings.ml)
        self.comparison = metadata["comparison"]
        bounds = self.tables["dam_analytics"].agg(F.min("fill_pct"), F.max("fill_pct")).first()
        self.observed_min, self.observed_max = bounds
        self.checks["model"] = True

    def readiness(self):
        checks = self.checks.copy()
        if checks["spark"]:
            try:
                checks["spark"] = bool(self.spark.version)
            except Exception:
                checks["spark"] = False
        return checks

    def run(self, action):
        if self.error:
            raise self.error
        if not self.gate.acquire(timeout=self.settings.wait_seconds):
            raise ApiError(503, "spark_busy", "Spark traite une autre requête. Réessaie dans un instant.")
        try:
            return action()
        finally:
            self.gate.release()

    def filtered(self, table, dam_id=None, period=None):
        frame = self.tables[table]
        for column, value, allowed in (("dam_id", dam_id, self.dam_ids), ("period", period, self.periods)):
            if value is not None:
                if value not in allowed:
                    raise ApiError(422, f"invalid_{column}", "Le filtre ne correspond pas aux données publiées.")
                frame = frame.where(F.col(column) == value)
        return frame

    def totals(self):
        return self.tables["observations_by_period"].agg(*[
            F.sum(column).alias(column) for column in ("observations", "accepted", "rejected")
        ]).first().asDict()

    def quality(self):
        by_period = rows(self.tables["observations_by_period"].orderBy("period_order"))
        return {"totals": {key: sum(r[key] for r in by_period) for key in ("observations", "accepted", "rejected")},
                "by_period": by_period,
                "by_period_section": rows(self.tables["quality_by_period_section"].orderBy("period_order", "section")),
                "rejection_reasons": rows(self.tables["rejected"].select(F.explode("rejection_reasons").alias("reason"))
                                          .groupBy("reason").count().orderBy("reason"))}

    def overview(self):
        totals = self.totals()
        return {**totals, "project": "SmartEnergy AI", "provenance": self.provenance,
                "acceptance_pct": 100 * totals["accepted"] / totals["observations"],
                "dam_count": len(self.dams), "assignments": self.tables["assignments"].count(),
                "experiments": self.tables["experiments"].count(), "silhouette": self.metrics["silhouette"]}

    def classify(self, fill_pct):
        source = self.spark.createDataFrame([(fill_pct,)], "fill_pct double")
        cluster_id = self.model.transform(source).select("prediction").first().prediction
        cluster = self.cluster_map[cluster_id]
        return {"fill_pct": fill_pct, "cluster_id": cluster_id, "cluster_order": cluster["cluster_order"],
                "cluster_name": cluster["cluster_name"], "centroid_fill_pct": cluster["centroid_original"]["fill_pct"],
                "observed_min_pct": self.observed_min, "observed_max_pct": self.observed_max,
                "outside_observed_range": not self.observed_min <= fill_pct <= self.observed_max,
                "interpretation": "Affectation exploratoire fondée sur les taux observés. "
                                  "Elle ne constitue ni une prévision ni une classe officielle de risque hydrique."}

    def experiments(self, configuration, k):
        frame = self.tables["experiments"].drop("assignments", "gold_snapshot")
        comparison = self.comparison
        for column, value in (("configuration", configuration), ("k", k)):
            if value is not None:
                frame = frame.where(F.col(column) == value)
                comparison = [row for row in comparison if row[column] == value]
        return {"total_experiments": len(data := rows(frame.orderBy("configuration", "k", "scope", "seed", "omitted"))),
                "comparison": comparison, "experiments": data}

    def streaming_status(self):
        # Match committed query batches to the native file-source log offsets.
        checkpoint = CHECKPOINTS / "ingestion-v1"
        stat = {}
        if Path("/data/parquet/indicators/_spark_metadata").is_dir():
            bronze = self.spark.read.parquet("/data/parquet/indicators")
            stat = {r.input_file: r for r in bronze.groupBy("input_file", "period").agg(
                F.count("*").alias("parquet_rows"), F.min("ingested_at_utc").alias("ingested_at_utc")
            ).collect()}
        batches = []
        for commit in sorted((p for p in (checkpoint / "commits").glob("*") if p.name.isascii() and p.name.isdecimal()),
                             key=lambda p: int(p.name)):
            offset_lines = (checkpoint / "offsets" / commit.name).read_text(encoding="utf-8").splitlines()
            if offset_lines[-1] == "-":
                continue
            offset = json.loads(offset_lines[-1])["logOffset"]
            source = checkpoint / "sources" / "0" / str(offset)
            for path in (source, source.with_suffix(".compact")):
                if not path.is_file():
                    continue
                for entry in map(json.loads, path.read_text(encoding="utf-8").splitlines()[1:]):
                    name = Path(unquote(urlsplit(entry["path"]).path)).name
                    if entry["batchId"] == offset and name in stat:
                        row = stat[name]
                        batches.append({"batch_id": int(commit.name), "period": row.period, "input_file": name,
                                        "parquet_rows": row.parquet_rows,
                                        "ingested_at_utc": row.ingested_at_utc.replace(tzinfo=timezone.utc)})
                break
        current, heartbeat = "unknown", None
        try:
            status = read_json(CHECKPOINTS / "stream-status.json")
            age = time.time() - status["observed_at_unix"]
            heartbeat = datetime.fromtimestamp(status["observed_at_unix"], timezone.utc)
            if status["active"] is False:
                current = "stopped"
            elif status["active"] is True and 0 <= age < 15:
                current = "active"
        except (OSError, ValueError, KeyError, TypeError):
            pass
        return {"current_state": current, "last_heartbeat_utc": heartbeat,
                "history": {"committed_micro_batches": len({r["batch_id"] for r in batches}),
                            "parquet_rows": sum(r.parquet_rows for r in stat.values()), "batches": batches}}
