# k8s-auto-healer

A small Kubernetes controller that finds pods which are **Running and Ready but no longer doing
their job**, and replaces them safely. Kubernetes restarts containers whose liveness probe fails,
but a pod whose worker is deadlocked, whose connection pool has leaked, or whose event loop is
stuck behind a passing `/health` endpoint keeps receiving traffic and failing requests
indefinitely. This controller checks the path that does real work, and when a pod fails it
repeatedly, evicts it so its Deployment starts a fresh one, one replica at a time, within the
workload's PodDisruptionBudget, under a global action budget.

It's a personal project rebuilding, in the open, the kind of Python tooling I wrote for
production Kubernetes platforms (proactive health checks and automated pod recovery to cut MTTR).
It isn't code from a former employer.

## Result

`scripts/mttr-experiment.sh`: 3 replicas behind a Service, traffic every 0.2 s from inside the
cluster, one pod made to hang (its worker is stuck; `/health` and `/ready` keep passing).
Measured 2026-10-13 on a kind cluster (Kubernetes 1.34); CI runs the same experiment on every push.

| Same failure | Requests (120 s) | Failed | Failures stopped after |
|---|---|---|---|
| Kubernetes alone | 260 | 65 (25%) | **never**: still failing at 120 s, pod `1/1 Running`, 0 restarts |
| With the healer (check every 5 s, threshold 3) | 512 | **10** | **16 s** |

The event the healer left on the pod: `failed functional check /work on port 8080 3 times in a
row; evicted so its controller replaces it`.

## Error-rate outliers (opt-in: `autohealer.io/metrics-path`)

Some broken replicas never hang: a corrupted local cache or one bad connection makes a pod fail a share of
real requests while `/health`, readiness and often a single functional check still pass. The healer reads each
opted-in pod's request counters straight from its `/metrics` (no Prometheus server needed), computes its 5xx
ratio over a window, and evicts a pod only when it is **far worse than its sibling replicas** (at least 10%, and
at least 3× the siblings' median + 5 points, three loops in a row). When every replica fails at once, none
stands out, so nothing is evicted: that's a shared cause, and it is reported for a human.

`scripts/outlier-experiment.sh` (kind, 3 replicas, traffic every 0.1 s, one or all pods switched to fail 50% of
`/work` with `POST /degrade`; CI, 2026-11-01):

| Same failure, 90 s window | Requests | Failed | Error rate in the last 20 s | Pods replaced |
|---|---|---|---|---|
| One bad replica, Kubernetes alone | 855 | 152 (18%) | 19%: never recovers | 0 |
| One bad replica, with the healer | 849 | **24 (3%)** | **0%** | 1 |
| Every replica bad (shared cause), with the healer | 852 | 411 | 51% | **0**: correctly left alone |

Design: [`docs/architecture.md`](docs/architecture.md#outlier-detection-in-detail). Code walkthrough for explaining it: [`docs/code-walkthrough.md`](docs/code-walkthrough.md).

## Node remediation (opt-in: `nodeRemediation.enabled=true`)
Nodes NotReady or under memory/disk/PID pressure past a threshold are cordoned and drained
(Eviction API, PDB-aware), one node at a time under a separate hourly budget, and uncordoned when
healthy again, but only nodes the healer cordoned itself. A circuit breaker stops all node
actions when more than a third of worker nodes are unhealthy at once (a shared cause such as the
network or control plane); a second breaker stops pod evictions when over half the checked pods
fail together. Details: [`docs/design.md`](docs/design.md#node-remediation-opt-in).

`scripts/node-failure-experiment.sh` (kind, 1 control plane + 3 workers; a worker running a
replica is frozen with `docker pause`; the demo pods run without functional checks so only node
remediation can act). Measured 2026-10-14:

| Same node failure | All 3 replicas Ready on healthy nodes after |
|---|---|
| Kubernetes alone (pods evicted after the 300 s not-ready toleration) | 362 s |
| With node remediation (NotReady 20 s -> cordon + drain) | **74 s** (cordoned at 74 s, node NotReady at 52 s) |
| Node back | uncordoned by the healer ~30 s after Ready (`recoverySeconds=30`) |

Circuit breaker: unit-tested (`tests/test_breaker.py`, `tests/test_nodes.py`). In the live run,
nothing was cordoned with 2 of 3 workers frozen, but the breaker's log line couldn't be confirmed:
both healer replicas were likely on the frozen workers. The experiment now runs the healer on the
control plane; CI's `node-experiment` job checks it.

## How it works

```
every interval (leader only, via a coordination.k8s.io Lease):
  list pods in the watched namespaces
  for each opted-in pod that is Running, past its startup grace and owned by a controller:
      GET http://<pod IP>:<port><check-path>   (in parallel, with a timeout)
      Policy: N consecutive failures?
              another replica of this workload being replaced, or in cooldown?  → hold back
              global hourly budget spent?                                        → hold back
              otherwise → Eviction API (PDB-aware) + Event + webhook
  ReplicaSet pods stuck Terminating long past their grace period → force delete
  pods in CrashLoopBackOff → report (Event + webhook, with the last exit reason), never restart
```

Opt-in, per pod template:
```yaml
metadata:
  annotations:
    autohealer.io/check-path: /work        # a path that exercises the real work
    autohealer.io/check-port: "8080"       # default: first container port
    autohealer.io/failure-threshold: "3"   # default: chart value
    autohealer.io/timeout-seconds: "2"
```

| File | What's in it |
|---|---|
| [`healer/policy.py`](healer/policy.py) | Pure decision logic: consecutive-failure tracking, one remediation per workload + cooldown, sliding-window global budget |
| [`healer/pods.py`](healer/pods.py) | Reading opt-in annotations, the owning workload (ReplicaSet → Deployment), timings, crash loops and last exit reasons |
| [`healer/actions.py`](healer/actions.py) | Eviction (429 = blocked by the PDB, respected), force delete, Kubernetes Events, webhook |
| [`healer/leader.py`](healer/leader.py) | Lease-based leader election with optimistic concurrency (409 = someone else won) |
| [`healer/main.py`](healer/main.py) | The reconcile loop and Prometheus metrics |
| [`chart/`](chart/k8s-auto-healer) | Helm chart: 2 replicas, least-privilege RBAC (ClusterRole for all namespaces, or Roles only in `watchNamespaces`), non-root, read-only filesystem |
| [`demo/`](demo) | The hangable demo service and its manifests (Deployment, Service, PDB) |
| [`docs/design.md`](docs/design.md) | Why not a liveness probe, the safety model, what it deliberately doesn't do, alternatives |

Metrics: `healer_checks_total{result}`, `healer_remediations_total{reason,result}`,
`healer_suppressed_total{reason}`, `healer_crashloops_detected_total`, `healer_is_leader`,
`healer_loop_seconds`.

## Run it

```bash
python -m pytest -q tests                      # 44 unit tests
kind create cluster --name healer
docker build -t healer:local . && docker build -t healer-demo-app:local demo/app
kind load docker-image healer:local healer-demo-app:local --name healer
KUBE_CONTEXT=kind-healer scripts/mttr-experiment.sh

# Install in a cluster (start in dry-run: it logs and records events without acting)
helm install healer chart/k8s-auto-healer -n healer-system --create-namespace --set dryRun=true
```

## Status
| Part | Status |
|---|---|
| Unit tests | 44 passing (policy, pods, leader election, circuit breaker, node remediation, outliers) |
| Functional-check remediation | Verified by the experiment above (local kind and CI) |
| Error-rate outliers | Verified by the outlier experiment (CI): bad replica replaced, shared failure left alone |
| Leader election | Unit-tested against a fake Lease API with resourceVersion conflicts |
| Stuck-Terminating and CrashLoop reporting | Implemented and unit-tested at the parsing level; not exercised in the experiment |
| Node remediation | NotReady -> cordon/drain/uncordon verified live (table above); circuit breaker unit-tested, live check in CI |
| Scale | Polls the API every interval; for very large clusters use watches/informers (see design notes) |
