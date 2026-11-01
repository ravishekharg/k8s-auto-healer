from types import SimpleNamespace as NS

from healer.outliers import OutlierDetector, metrics_spec, parse_counts

EXPOSITION = """# HELP http_requests_total Requests
# TYPE http_requests_total counter
http_requests_total{code="200",path="/work"} 950
http_requests_total{code="503",path="/work"} 40
http_requests_total{code="500",path="/other"} 10
http_requests_total{code="404",path="/work"} 5
http_request_duration_seconds_count{code="500"} 999
process_cpu_seconds_total 12.5
"""


def test_parse_counts_sums_all_series_and_5xx():
    assert parse_counts(EXPOSITION, "http_requests_total", "code") == (1005.0, 50.0)
    assert parse_counts("", "http_requests_total", "code") == (0.0, 0.0)
    assert parse_counts('x{status="502"} 3\nx{status="200"} 7', "x", "status") == (10.0, 3.0)


def pod(annotations, ports=(8080,)):
    return NS(metadata=NS(annotations=annotations),
              spec=NS(containers=[NS(ports=[NS(container_port=p) for p in ports])]))


def test_metrics_spec_opt_in():
    assert metrics_spec(pod({})) is None
    s = metrics_spec(pod({"autohealer.io/metrics-path": "metrics"}))
    assert (s.path, s.port, s.metric, s.code_label) == ("/metrics", 8080, "http_requests_total", "code")
    s = metrics_spec(pod({"autohealer.io/metrics-path": "/m", "autohealer.io/metrics-port": "9000",
                          "autohealer.io/requests-metric": "reqs", "autohealer.io/code-label": "status"}))
    assert (s.port, s.metric, s.code_label) == (9000, "reqs", "status")


def feed(det, t, pods):
    """pods: uid -> (requests per second, error ratio); one scrape every 10 s for t seconds."""
    totals = {u: [0.0, 0.0] for u in pods}
    for now in range(0, t + 1, 10):
        for u, (rps, ratio) in pods.items():
            det.observe(u, float(now), totals[u][0], totals[u][1])
            totals[u][0] += rps * 10
            totals[u][1] += rps * 10 * ratio


def test_one_bad_replica_stands_out():
    det = OutlierDetector(window=60)
    feed(det, 120, {"a": (5, 0.01), "b": (5, 0.02), "c": (5, 0.5)})
    found, systemic = det.outliers({"shop": ["a", "b", "c"]})
    assert list(found) == ["c"] and "50%" in found["c"] and systemic == []


def test_everyone_failing_is_systemic_not_an_outlier():
    det = OutlierDetector(window=60)
    feed(det, 120, {"a": (5, 0.6), "b": (5, 0.55), "c": (5, 0.65)})
    found, systemic = det.outliers({"shop": ["a", "b", "c"]})
    assert found == {} and systemic == ["shop"]


def test_needs_enough_traffic_and_siblings():
    det = OutlierDetector(window=60, min_requests=20)
    feed(det, 120, {"a": (0.1, 0.0), "b": (0.1, 0.0), "c": (0.1, 1.0)})      # 6 requests per window: too few
    assert det.outliers({"shop": ["a", "b", "c"]}) == ({}, [])
    det = OutlierDetector(window=60)
    feed(det, 120, {"a": (5, 0.0), "c": (5, 1.0)})                          # one sibling: can't compare
    assert det.outliers({"shop": ["a", "c"]}) == ({}, [])


def test_small_differences_are_not_outliers():
    det = OutlierDetector(window=60)
    feed(det, 120, {"a": (5, 0.04), "b": (5, 0.05), "c": (5, 0.12)})      # 12% vs 5%: under 3x + 5 points
    assert det.outliers({"shop": ["a", "b", "c"]})[0] == {}


def test_window_only_counts_recent_errors():
    det = OutlierDetector(window=60)
    totals = {"a": 0.0, "b": 0.0, "c": 0.0}
    errors = {"a": 0.0, "b": 0.0, "c": 0.0}
    for now in range(0, 301, 10):
        for u in totals:
            det.observe(u, float(now), totals[u], errors[u])
            totals[u] += 50
            if u == "c" and now < 100:                  # c was bad early on, healthy for the last 200 s
                errors[u] += 40
    assert det.outliers({"shop": ["a", "b", "c"]})[0] == {}


def test_counter_reset_starts_the_series_over():
    det = OutlierDetector(window=60)
    det.observe("a", 0, 1000, 500)
    det.observe("a", 10, 5, 0)                          # container restarted: counters back near zero
    assert det.rate("a") is None
    det.observe("a", 20, 105, 0)
    assert det.rate("a") == (100, 0.0)


def test_forget_missing():
    det = OutlierDetector()
    det.observe("gone", 0, 1, 0)
    det.forget_missing(set())
    assert det.rate("gone") is None
