"""Public contracts for the SmartEnergy AI API."""

from datetime import datetime
from typing import Annotated, Literal

from pydantic import BaseModel, ConfigDict, Field


class ServiceStatus(BaseModel):
    status: str


class Readiness(ServiceStatus):
    checks: dict[str, bool]


class ErrorDetail(BaseModel):
    field: str
    type: str


class ErrorBody(BaseModel):
    code: str
    message: str
    details: list[ErrorDetail] = []


class ErrorResponse(BaseModel):
    error: ErrorBody


class Provenance(BaseModel):
    producer: str
    license: str
    resource_url: str
    sha256: str
    historical_reference: str
    periods: list[str]
    gold_snapshot: str
    ml_snapshot: str


class Counts(BaseModel):
    observations: int
    accepted: int
    rejected: int


class Overview(Counts):
    project: str
    acceptance_pct: float
    dam_count: int
    assignments: int
    experiments: int
    silhouette: float
    provenance: Provenance


class PeriodRow(BaseModel):
    period: str
    period_order: int


class EnergyRow(PeriodRow):
    consumption_million_kwh: float | None
    previous_million_kwh: float | None
    change_million_kwh: float | None
    change_pct: float | None


class EnergyResponse(BaseModel):
    unit: Literal["million_kwh"] = "million_kwh"
    observations: list[EnergyRow]


class Dam(BaseModel):
    dam_id: str
    dam_name: str


class DamDeviation(PeriodRow, Dam):
    fill_pct: float
    historical_fill_pct: float
    gap_to_reference_pp: float


class DamHistory(DamDeviation):
    change_pp: float | None


class DamRanking(DamHistory):
    fill_rank: int


class PeriodQuality(PeriodRow, Counts):
    pass


class SectionQuality(PeriodQuality):
    section: str
    quality_pct: float


class RejectionReason(BaseModel):
    reason: str
    count: int


class QualityResponse(BaseModel):
    totals: Counts
    by_period: list[PeriodQuality]
    by_period_section: list[SectionQuality]
    rejection_reasons: list[RejectionReason]


class MicroBatch(BaseModel):
    batch_id: int
    period: str
    input_file: str
    parquet_rows: int
    ingested_at_utc: datetime


class StreamingHistory(BaseModel):
    committed_micro_batches: int
    parquet_rows: int
    batches: list[MicroBatch]


class StreamingStatus(BaseModel):
    current_state: Literal["active", "stopped", "unknown"]
    last_heartbeat_utc: datetime | None
    history: StreamingHistory


class Metrics(BaseModel):
    configuration: str
    k: int
    seed: int
    features: list[str]
    silhouette: float
    training_cost: float
    evaluation: Literal["internal_training"] = "internal_training"
    seeds_tested: list[int]
    gold_snapshot: str
    ml_snapshot: str


class Cluster(BaseModel):
    cluster_id: int
    cluster_order: int
    cluster_name: str
    observations: int
    mean_fill_pct: float
    min_fill_pct: float
    max_fill_pct: float
    mean_gap_pp: float
    centroid_original: dict[str, float]
    dams: list[str]
    periods: list[str]
    interpretation: str
    follow_up: str
    below_20: int
    from_20_to_below_40: int
    at_least_40: int


class Assignment(DamDeviation):
    cluster_id: int
    cluster_order: int
    cluster_name: str
    threshold_band: str


class Centroid(BaseModel):
    cluster: int
    size: int
    original_coordinates: dict[str, float]


class Experiment(BaseModel):
    configuration: str
    features: list[str]
    standardized: bool
    k: int
    seed: int
    scope: str
    omitted: str | None
    rows: int
    silhouette: float
    training_cost: float
    centroids: list[Centroid]
    ari_to_full_seed23: float | None


class SeedComparison(BaseModel):
    seeds: list[int]
    ari: float


class ExperimentComparison(BaseModel):
    configuration: str
    k: int
    silhouette_mean: float
    silhouette_min: float
    silhouette_max: float
    cost_min: float
    cost_max: float
    full_min_cluster: int
    sensitivity_min_cluster: int
    seed_pairwise_ari: list[SeedComparison]
    seed_ari_min: float
    period_ari_min: float
    dam_ari_min: float


class ExperimentsResponse(BaseModel):
    total_experiments: int
    comparison: list[ExperimentComparison]
    experiments: list[Experiment]


class ClassificationInput(BaseModel):
    model_config = ConfigDict(extra="forbid")
    fill_pct: Annotated[float, Field(strict=True, ge=0, le=100, allow_inf_nan=False)]


class Classification(BaseModel):
    fill_pct: float
    cluster_id: int
    cluster_order: int
    cluster_name: str
    centroid_fill_pct: float
    observed_min_pct: float
    observed_max_pct: float
    outside_observed_range: bool
    scope: Literal["exploratory_assignment"] = "exploratory_assignment"
    interpretation: str
