"""Exercise the running Docker API over HTTP, including the public schemas."""

import argparse
import json
import math
from statistics import median
from time import perf_counter, sleep
from urllib.error import HTTPError, URLError
from urllib.parse import urlencode
from urllib.request import Request, urlopen

from pydantic import TypeAdapter

from app.api import schemas as s


BASE = "http://127.0.0.1:8000"
PREFIX = "/api/v1"


def call(path, schema, expected=200, raw=None):
    start = perf_counter()
    request = Request(BASE + path, data=raw, headers={"Content-Type": "application/json"} if raw is not None else {})
    try:
        response = urlopen(request, timeout=25)
    except HTTPError as exc:
        response = exc
    with response:
        body = response.read()
        assert response.status == expected, (path, response.status, body)
        assert "application/json" in response.headers["Content-Type"], path
        private = (b"/data/medallion/", b"/data/ml/", b"/data/checkpoints/", b"/data/parquet/",
                   b"Traceback", b"Py4JJavaError")
        assert not any(marker in body for marker in private), path
        parsed = TypeAdapter(schema).validate_json(body)
        return parsed, (perf_counter() - start) * 1000


def check_unavailable(code):
    for _ in range(90):
        try:
            health, _ = call("/health", s.ServiceStatus)
            break
        except (URLError, ConnectionError):
            sleep(1)
    else:
        raise AssertionError("Le serveur dégradé n’a pas démarré.")
    assert health.status == "ok"
    readiness, _ = call("/ready", s.Readiness, 503)
    assert readiness.status == "unavailable" and not readiness.checks["model"]
    assert readiness.checks["data"] == (code == "model_unavailable")
    error, _ = call(PREFIX + "/overview", s.ErrorResponse, 503)
    assert error.error.code == code
    return {"test": "degraded", "code": code, "state": readiness.model_dump()}


def check_api():
    elapsed = {}

    def get(path, schema, expected=200, raw=None):
        actual, ms = call(path, schema, expected, raw)
        elapsed[path] = round(ms, 2)
        return actual

    assert get("/health", s.ServiceStatus).status == "ok"
    assert all(get("/ready", s.Readiness).checks.values())
    overview = get(PREFIX + "/overview", s.Overview)
    assert (overview.observations, overview.accepted, overview.rejected) == (180, 143, 37)
    assert (overview.dam_count, overview.assignments, overview.experiments) == (4, 20, 108)
    energy = get(PREFIX + "/energy/consumption", s.EnergyResponse)
    assert [row.period for row in energy.observations] == overview.provenance.periods
    assert len(energy.observations) == 5 and energy.observations[0].change_pct is None
    assert len(get(PREFIX + "/dams", list[s.Dam])) == 4
    assert len(get(PREFIX + "/dams/history", list[s.DamHistory])) == 20
    assert len(get(PREFIX + "/dams/ranking?period=2019%2F20", list[s.DamRanking])) == 4
    deviation = get(PREFIX + "/dams/deviations?dam_id=r47&period=2019%2F20", list[s.DamDeviation])
    assert len(deviation) == 1 and math.isclose(deviation[0].gap_to_reference_pp, -78.35)
    quality = get(PREFIX + "/quality", s.QualityResponse)
    assert quality.totals.model_dump() == {"observations": 180, "accepted": 143, "rejected": 37}
    assert {r.reason: r.count for r in quality.rejection_reasons} == {"source_blank": 17, "source_excel_error": 20}
    stream = get(PREFIX + "/streaming/status", s.StreamingStatus)
    assert stream.history.committed_micro_batches == 5 and stream.history.parquet_rows == 180
    assert [r.parquet_rows for r in stream.history.batches] == [36] * 5
    metrics = get(PREFIX + "/ml/metrics", s.Metrics)
    assert (metrics.configuration, metrics.k, metrics.seed, metrics.features) == ("A", 3, 23, ["fill_pct"])
    assert math.isclose(metrics.silhouette, 0.8326, abs_tol=0.00005)
    clusters = get(PREFIX + "/ml/clusters", list[s.Cluster])
    assert [r.observations for r in clusters] == [6, 11, 3]
    assignments = get(PREFIX + "/ml/assignments", list[s.Assignment])
    assert len(assignments) == len({(r.dam_id, r.period) for r in assignments}) == 20
    query = urlencode({"dam_id": "r47", "period": "2019/20"})
    assert len(get(PREFIX + f"/ml/assignments?{query}", list[s.Assignment])) == 1
    assert get(PREFIX + "/dams/history?dam_id=unknown", s.ErrorResponse, 422).error.code == "invalid_dam_id"
    assert get(PREFIX + "/energy/consumption?period=1900", s.ErrorResponse, 422).error.code == "invalid_period"
    assert get(PREFIX + "/ml/experiments?k=5", s.ErrorResponse, 422).error.code == "invalid_request"
    full = get(PREFIX + "/ml/experiments", s.ExperimentsResponse)
    assert len(full.experiments) == full.total_experiments == 108 and len(full.comparison) == 9
    filtered = get(PREFIX + "/ml/experiments?configuration=A&k=3", s.ExperimentsResponse)
    assert filtered.total_experiments == 12 and len(filtered.comparison) == 1

    def classify(value):
        return call(PREFIX + "/ml/classify", s.Classification, raw=json.dumps({"fill_pct": value}).encode())

    predictions = []
    for cluster in clusters:
        result, _ = classify(cluster.centroid_original["fill_pct"])
        assert result.cluster_id == cluster.cluster_id and not result.outside_observed_range
        predictions.append(result.model_dump())
    for value, outside, order in ((0, True, 1), (12, False, 1), (82.5, False, 3), (100, True, 3)):
        result, _ = classify(value)
        assert result.outside_observed_range is outside and result.cluster_order == order
        predictions.append(result.model_dump())
    for payload in (b'{"fill_pct": -1}', b'{"fill_pct": 101}', b'{}', b'{"fill_pct":"42"}',
                    b'{"fill_pct":"no"}', b'{"fill_pct":null}', b'{"fill_pct":NaN}',
                    b'{"fill_pct":Infinity}', b'{"fill_pct":true}', b'{"fill_pct":50,"extra":1}'):
        assert get(PREFIX + "/ml/classify", s.ErrorResponse, 422, raw=payload).error.code == "invalid_request"
    assert get(PREFIX + "/ml/assignments", list[s.Assignment]) == assignments
    openapi = get("/openapi.json", dict)
    assert len(openapi["paths"]) == 15 and openapi["info"]["title"] == "SmartEnergy AI"
    with urlopen(BASE + "/docs", timeout=5) as swagger:
        assert swagger.status == 200 and b"Swagger UI" in swagger.read()
    warm = [classify(45)[1] for _ in range(5)]
    return {"test": "http_suite", "overview": overview.model_dump(), "energy_sample": energy.observations[0].model_dump(),
            "metrics": metrics.model_dump(), "cluster_sizes": [r.observations for r in clusters],
            "streaming": stream.model_dump(mode="json"), "classifications": predictions,
            "elapsed_ms": elapsed, "classify_warm_ms": {"samples": [round(v, 2) for v in warm],
            "median": round(median(warm), 2), "max": round(max(warm), 2)}}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--unavailable", choices=["model_unavailable", "snapshot_unavailable"])
    parser.add_argument("--stream-state", choices=["active", "stopped"])
    args = parser.parse_args()
    if args.stream_state:
        result, _ = call(PREFIX + "/streaming/status", s.StreamingStatus)
        assert result.current_state == args.stream_state and result.history.committed_micro_batches == 5
        evidence = {"test": "stream_state", **result.model_dump(mode="json")}
    else:
        evidence = check_unavailable(args.unavailable) if args.unavailable else check_api()
    print(json.dumps(evidence, ensure_ascii=True, allow_nan=False))


if __name__ == "__main__":
    main()
