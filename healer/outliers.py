"""Error-rate outlier detection: is one replica failing much more than its siblings?

Some failures never hang a pod: a corrupted local cache, one bad connection in a pool, a node with a broken disk.
The pod answers /health, often even passes a single functional check, and returns errors for a share of real
traffic. The pod's own request counters show it, so the healer reads them straight from the pod's /metrics
(Prometheus text format; no Prometheus server needed) and compares each pod with the other replicas of its
workload, the way Envoy's outlier ejection does:

  ratio(pod)  = errors / requests over the last `window` seconds (from counter deltas between scrapes)
  outlier if  requests >= min_requests
          and ratio >= min_ratio
          and ratio >= factor * median(ratio of the other replicas) + margin

Comparing with siblings is what makes it safe: when every replica errors (a shared dependency is down) none of them
stands out, so nothing is evicted; that case is a job for a human, like the pod circuit breaker's.

Opt-in per pod template:
  autohealer.io/metrics-path: /metrics
  autohealer.io/metrics-port: "8080"             (default: the first container port)
  autohealer.io/requests-metric: http_requests_total   (a counter with a status-code label)
  autohealer.io/code-label: code                 (label holding the status code; 5xx counts as an error)
"""
from __future__ import annotations

import re
import statistics
from collections import deque
from dataclasses import dataclass, field

from . import pods as P

SAMPLE = re.compile(r'^([a-zA-Z_:][a-zA-Z0-9_:]*)(\{[^}]*\})?\s+([0-9.eE+-]+|NaN|\+Inf|-Inf)')
LABEL = re.compile(r'([a-zA-Z_][a-zA-Z0-9_]*)="((?:[^"\\]|\\.)*)"')


@dataclass
class MetricsSpec:
    path: str
    port: int
    metric: str
    code_label: str
    threshold: int | None = None       # loops in a row as an outlier before acting (default: the global one)


def metrics_spec(pod) -> MetricsSpec | None:
    ann = pod.metadata.annotations or {}
    path = ann.get(P.ANNOTATION_PREFIX + "metrics-path")
    if not path:
        return None
    port = ann.get(P.ANNOTATION_PREFIX + "metrics-port")
    if port is None:
        ports = [p.container_port for c in pod.spec.containers for p in (c.ports or [])]
        if not ports:
            return None
        port = ports[0]
    threshold = ann.get(P.ANNOTATION_PREFIX + "failure-threshold")
    return MetricsSpec(path if path.startswith("/") else "/" + path, int(port),
                       ann.get(P.ANNOTATION_PREFIX + "requests-metric", "http_requests_total"),
                       ann.get(P.ANNOTATION_PREFIX + "code-label", "code"), int(threshold) if threshold else None)


def parse_counts(text: str, metric: str, code_label: str) -> tuple[float, float]:
    """(all requests, 5xx requests) summed over every series of `metric` in a Prometheus text exposition."""
    total = errors = 0.0
    for line in text.splitlines():
        m = SAMPLE.match(line)
        if not m or m.group(1) != metric:
            continue
        value = float(m.group(3))
        labels = dict(LABEL.findall(m.group(2) or ""))
        total += value
        if labels.get(code_label, "").startswith("5"):
            errors += value
    return total, errors


@dataclass
class _Series:
    samples: deque = field(default_factory=deque)       # (time, total, errors), oldest first


class OutlierDetector:
    def __init__(self, window: float = 60.0, min_requests: int = 20, min_ratio: float = 0.1, factor: float = 3.0,
                 margin: float = 0.05):
        self.window, self.min_requests, self.min_ratio = window, min_requests, min_ratio
        self.factor, self.margin = factor, margin
        self.series: dict[str, _Series] = {}

    def observe(self, uid: str, now: float, total: float, errors: float) -> None:
        # Prometheus counters only ever go up, so the activity in a window is "latest value minus the value at
        # the start of the window". We keep a short history of samples per pod to have that starting point.
        s = self.series.setdefault(uid, _Series())
        if s.samples and total < s.samples[-1][1]:       # counter reset (container restarted): start over
            s.samples.clear()
        s.samples.append((now, total, errors))
        # Sliding window: drop the oldest sample while the SECOND oldest is still old enough to start the window,
        # so samples[0] is always the newest sample at or before (now - window).
        while len(s.samples) > 2 and now - s.samples[1][0] >= self.window:
            s.samples.popleft()                          # keep the oldest sample at or before now - window

    def rate(self, uid: str) -> tuple[float, float] | None:
        """(requests, error ratio) over the window, or None without two samples."""
        s = self.series.get(uid)
        if not s or len(s.samples) < 2:
            return None
        # tuples are (time, total, errors): t0/t1 here are request TOTALS, e0/e1 error totals
        (_, t0, e0), (_, t1, e1) = s.samples[0], s.samples[-1]
        n = t1 - t0                                      # requests served during the window
        return (n, (e1 - e0) / n if n > 0 else 0.0)

    def forget_missing(self, live: set[str]) -> None:
        for uid in list(self.series):
            if uid not in live:
                del self.series[uid]

    def outliers(self, groups: dict[str, list[str]]) -> tuple[dict[str, str], list[str]]:
        """For workload -> pod uids: ({outlier uid: reason}, [workloads where every replica is failing])."""
        found, systemic = {}, []
        for workload, uids in groups.items():
            # ignore pods with too little traffic: 1 error out of 2 requests is 50% but means nothing
            rates = {u: r for u in uids if (r := self.rate(u)) and r[0] >= self.min_requests}
            if len(rates) < 3:                           # need at least two siblings to compare with
                continue
            bad = []
            for u, (n, ratio) in rates.items():
                # Compare each pod with the MEDIAN of its siblings (not the mean): one other bad pod can't drag
                # the baseline up and hide this one. The +margin stops tiny baselines (0.1% vs 0.4%) counting.
                others = [r for v, (_, r) in rates.items() if v != u]
                baseline = statistics.median(others)
                if ratio >= self.min_ratio and ratio >= self.factor * baseline + self.margin:
                    bad.append(u)
                    found[u] = (f"{ratio:.0%} of {int(n)} requests failed in the last {int(self.window)}s, "
                                f"siblings' median {baseline:.0%}")
            # Every replica bad, so none stands out from the others: a shared cause (dependency down, bad config
            # rollout). Report it, don't evict: restarting all replicas wouldn't fix it.
            if not bad and all(r >= self.min_ratio for _, r in rates.values()):
                systemic.append(workload)
        return found, systemic
