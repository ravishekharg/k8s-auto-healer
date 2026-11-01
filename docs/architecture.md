# k8s-auto-healer: architecture

The safety rules and the reasoning behind each are in [`design.md`](design.md). This page is the system view.

## 1. Context

Kubernetes restarts what its probes tell it is broken. Many production failures don't show up in probes:
- a deadlocked worker behind a healthy `/health`;
- a leaked connection pool;
- one replica returning errors for a share of its traffic;
- a node that stopped answering while its pods still look Running.

These pods keep receiving traffic until a person notices. The healer finds them by looking at what the pod actually does, and replaces them with the same care a person would take: one at a time, within budgets, and never during a shared outage.

```mermaid
flowchart LR
  subgraph cluster["Kubernetes cluster"]
    subgraph healer["healer (2 replicas, one leader via Lease)"]
      loop["reconcile loop<br/>every INTERVAL"]
      pol["Policy<br/>streaks, one per workload,<br/>cooldown, hourly budget"]
      brk["circuit breakers<br/>pods / nodes"]
      out["OutlierDetector<br/>error ratio vs siblings"]
    end
    api["API server"]
    pods["opted-in pods<br/>/work, /metrics"]
    nodes["nodes"]
  end
  loop -- list pods / nodes --> api
  loop -- "GET check-path" --> pods
  loop -- "GET /metrics" --> out
  out & loop --> pol --> brk
  brk -- "Eviction API (PDB-aware),<br/>force delete, cordon/drain" --> api
  loop --> ev["Events, metrics,<br/>webhook"]
```

## 2. Detection signals

| Signal | Opt-in | Detects | Action |
|---|---|---|---|
| Functional check | `autohealer.io/check-path` | The pod can't do its real work (hang, deadlock, pool exhaustion) | Evict after N failures in a row |
| **Error-rate outlier** | `autohealer.io/metrics-path` | One replica returns far more 5xx than its siblings, while staying responsive | Evict after N loops in a row as an outlier |
| Stuck Terminating | always (ReplicaSet pods) | A pod past its grace period on a node that stopped responding | Force delete; never for StatefulSets (identity) |
| CrashLoopBackOff | always | A container that keeps crashing | **Report only**: a restart can't fix it |
| Node health | `nodeRemediation.enabled` | NotReady or under pressure past a threshold | Cordon and drain one node at a time; uncordon only nodes it cordoned |

### Outlier detection, in detail

- **Data.** The healer scrapes each opted-in pod's `/metrics` itself, Prometheus text format, so no Prometheus server is needed. It sums the request counter (default `http_requests_total`) and the series whose status-code label starts with 5.
- **Rate.** Counter deltas over a sliding window give each pod's request count and error ratio. A counter reset (container restart) starts the series again.
- **Outlier rule:**
  - at least `minRequests` in the window;
  - at least 3 replicas with data, so every pod has 2 or more siblings to compare with;
  - error ratio ≥ `minRatio`, **and** ≥ `factor × median(siblings) + 5 points`.
- **Shared failures.** When every replica is over `minRatio`, none stands out, so nothing is evicted. The workload is reported once an hour as a shared cause.
- **Why siblings, not a fixed threshold:** a fixed "evict above 10% errors" would evict every replica during a database outage. Comparing with siblings separates "this pod is broken" from "this service is broken".

## 3. Safety model, in one table

| Rule | Prevents |
|---|---|
| Opt-in annotations | Touching workloads whose owners didn't ask |
| N in a row (failures or outlier loops) | Acting on noise |
| Startup grace | Judging pods still warming up |
| One remediation per workload + cooldown | Taking several replicas down together |
| Eviction API, not delete | Breaking PodDisruptionBudgets |
| Hourly budget, global and per node | Churning the cluster during a systemic problem |
| Circuit breakers (pods, nodes) | Acting when failures look shared, or when the API itself errors |
| Sibling comparison for outliers | Evicting healthy pods during a dependency outage |
| Leader election (Lease) | Two replicas acting on the same pod |
| Dry-run mode | Surprises on rollout |

## 4. Deployment

Helm chart:
- 2 replicas with leader election;
- least-privilege RBAC: a ClusterRole for all namespaces, or Roles only in `watchNamespaces`;
- non-root, read-only root filesystem, seccomp `RuntimeDefault`;
- Prometheus metrics on 9100.

It needs network access from its pod to the watched pods' check and metrics ports. If NetworkPolicies are default-deny, allow it explicitly.

## 5. Observability

| Metric | Meaning |
|---|---|
| `healer_checks_total{result}` | Functional checks |
| `healer_remediations_total{reason,result}` | `functional_check_failed`, `error_rate_outlier`, `stuck_terminating` |
| `healer_outliers_detected_total` | Outlier evictions |
| `healer_systemic_errors_total` | Loops where every replica of a workload was failing |
| `healer_suppressed_total{reason}` | Actions held back, by rule |
| `healer_circuit_open{scope}`, `healer_is_leader`, `healer_loop_seconds` | State and health |

Every action leaves a Kubernetes Event on the pod with the reason, for example *"52% of 96 requests failed in the last 30s, siblings' median 0%; evicted so its controller replaces it"*.

## 6. Testing

| Level | What |
|---|---|
| Unit (44) | Policy streaks, guard, budget; pod parsing; leader election with resourceVersion conflicts; circuit breaker; node remediation; outliers: exposition parsing, sibling rule, shared failures, minimum traffic, window, counter resets |
| MTTR experiment (kind, CI) | A hung replica: Kubernetes alone never recovers; the healer stops failures in about 16 s |
| **Outlier experiment** (kind, CI) | A replica failing 50% of requests: Kubernetes alone never replaces it; the healer does; every replica failing: the healer evicts nothing |
| Node experiment (kind, CI) | Frozen worker: cordon, drain, uncordon on recovery; breaker when too many nodes are unhealthy |

## 7. Limits and next steps

- Polls the API every interval. For very large clusters, use informers (watches).
- Scraping pods directly suits per-pod counters; for many pods, query Prometheus once per loop instead (same detector, different data source).
- Replace nodes rather than only drain them (delete the Node so Karpenter or the node group replaces the instance).
- A `HealingPolicy` CRD instead of annotations, and per-namespace budgets.
