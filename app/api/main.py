"""FastAPI entry point for SmartEnergy AI."""

from contextlib import asynccontextmanager
import logging
from time import perf_counter
from typing import Annotated, Literal

from fastapi import APIRouter, Depends, FastAPI, Query, Request
from fastapi.exceptions import RequestValidationError
from fastapi.responses import JSONResponse
from starlette.exceptions import HTTPException

from app.api import schemas as s
from app.api.backend import ApiError, Backend, Settings, rows


LOG = logging.getLogger("uvicorn.error")
ERRORS = {422: {"model": s.ErrorResponse}, 503: {"model": s.ErrorResponse}}
DamFilter = Annotated[str | None, Query(max_length=12, description="Identifiant publié par GET /api/v1/dams.")]
PeriodFilter = Annotated[str | None, Query(max_length=7, description="Période observée, par exemple 2019/20.")]


@asynccontextmanager
async def lifespan(app):
    backend = Backend(Settings.from_env())
    app.state.backend = backend
    try:
        backend.start()
    except ApiError as exc:
        backend.error = exc
        LOG.warning("SmartEnergy AI unavailable code=%s", exc.code)
    except Exception:
        backend.error = ApiError(503, "backend_unavailable", "Le moteur analytique est indisponible.")
        LOG.exception("SmartEnergy AI startup failed")
    try:
        yield
    finally:
        if backend.spark is not None:
            backend.spark.stop()


app = FastAPI(title="SmartEnergy AI", version="1.0.0", lifespan=lifespan,
              description="Historique officiel, contrôle qualité et affectation exploratoire Spark MLlib.")
router = APIRouter(prefix="/api/v1", responses=ERRORS)


def error_response(status, code, message, details=None):
    payload = s.ErrorResponse(error=s.ErrorBody(code=code, message=message, details=details or []))
    return JSONResponse(status_code=status, content=payload.model_dump())


@app.exception_handler(ApiError)
async def service_error(request, exc):
    return error_response(exc.status, exc.code, exc.message)


@app.exception_handler(RequestValidationError)
async def validation_error(request, exc):
    details = [s.ErrorDetail(field=".".join(map(str, error["loc"])), type=error["type"]) for error in exc.errors()]
    return error_response(422, "invalid_request", "Les paramètres de la requête sont invalides.", details)


@app.exception_handler(HTTPException)
async def protocol_error(request, exc):
    return error_response(exc.status_code, "http_error", "La requête HTTP ne peut pas être traitée.")


@app.exception_handler(Exception)
async def unexpected_error(request, exc):
    LOG.error("SmartEnergy AI request failed (%s)", type(exc).__name__)
    return error_response(500, "internal_error", "Le traitement a échoué.")


@app.middleware("http")
async def telemetry(request, call_next):
    start = perf_counter()
    status = 500
    try:
        response = await call_next(request)
        status = response.status_code
        response.headers["Server-Timing"] = f"app;dur={(perf_counter() - start) * 1000:.2f}"
        return response
    finally:
        route = request.scope.get("route")
        LOG.info("SmartEnergy AI method=%s route=%s status=%d duration_ms=%.2f", request.method,
                 getattr(route, "path", "unmatched"), status, (perf_counter() - start) * 1000)


def backend(request: Request):
    return request.app.state.backend


Engine = Annotated[Backend, Depends(backend)]


@app.get("/health", response_model=s.ServiceStatus, tags=["Service"])
def health():
    return {"status": "ok"}


@app.get("/ready", response_model=s.Readiness, responses={503: {"model": s.Readiness}}, tags=["Service"])
def ready(engine: Engine):
    checks = engine.readiness()
    if not all(checks.values()) or engine.error:
        return JSONResponse(status_code=503, content={"status": "unavailable", "checks": checks})
    return {"status": "ready", "checks": checks}


@router.get("/overview", response_model=s.Overview, tags=["Projet"])
def overview(engine: Engine):
    return engine.run(engine.overview)


@router.get("/energy/consumption", response_model=s.EnergyResponse, tags=["Énergie"])
def consumption(engine: Engine, period: PeriodFilter = None):
    return engine.run(lambda: {"observations": rows(engine.filtered("electricity_trend", period=period).orderBy("period_order"))})


@router.get("/dams", response_model=list[s.Dam], tags=["Barrages"])
def dams(engine: Engine):
    return engine.run(lambda: engine.dams)


@router.get("/dams/history", response_model=list[s.DamHistory], tags=["Barrages"])
def dam_history(engine: Engine, dam_id: DamFilter = None, period: PeriodFilter = None):
    return engine.run(lambda: rows(engine.filtered("dam_trend_and_ranking", dam_id, period).orderBy("period_order", "dam_id")))


@router.get("/dams/ranking", response_model=list[s.DamRanking], tags=["Barrages"])
def dam_ranking(engine: Engine, period: PeriodFilter = None):
    return engine.run(lambda: rows(engine.filtered("dam_trend_and_ranking", period=period).orderBy("period_order", "fill_rank", "dam_id")))


@router.get("/dams/deviations", response_model=list[s.DamDeviation], tags=["Barrages"])
def dam_deviations(engine: Engine, dam_id: DamFilter = None, period: PeriodFilter = None):
    return engine.run(lambda: rows(engine.filtered("dam_analytics", dam_id, period).orderBy("period_order", "dam_id")))


@router.get("/quality", response_model=s.QualityResponse, tags=["Projet"])
def quality(engine: Engine):
    return engine.run(engine.quality)


@router.get("/streaming/status", response_model=s.StreamingStatus, tags=["Streaming"])
def streaming_status(engine: Engine):
    return engine.run(engine.streaming_status)


@router.get("/ml/metrics", response_model=s.Metrics, tags=["MLlib"])
def metrics(engine: Engine):
    return engine.run(lambda: engine.metrics)


@router.get("/ml/clusters", response_model=list[s.Cluster], tags=["MLlib"])
def clusters(engine: Engine):
    return engine.run(lambda: sorted(engine.cluster_map.values(), key=lambda row: row["cluster_order"]))


@router.get("/ml/assignments", response_model=list[s.Assignment], tags=["MLlib"])
def assignments(engine: Engine, dam_id: DamFilter = None, period: PeriodFilter = None):
    return engine.run(lambda: rows(engine.filtered("assignments", dam_id, period).orderBy("period_order", "dam_id")))


@router.get("/ml/experiments", response_model=s.ExperimentsResponse, tags=["MLlib"])
def experiments(engine: Engine, configuration: Literal["A", "B", "C"] | None = None,
                k: Annotated[int | None, Query(ge=2, le=4)] = None):
    return engine.run(lambda: engine.experiments(configuration, k))


@router.post("/ml/classify", response_model=s.Classification, tags=["MLlib"])
def classify(engine: Engine, payload: s.ClassificationInput):
    """Affecter un taux fourni avec le pipeline sauvegardé, sans persister l’entrée."""
    return engine.run(lambda: engine.classify(payload.fill_pct))


app.include_router(router)
