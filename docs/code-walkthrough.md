# k8s-auto-healer: code walkthrough

How to explain this project in an interview, from a 30-second summary down to individual lines. Read it next to
the code; [architecture.md](architecture.md) and [design.md](design.md) have the diagrams and trade-offs.

## 1. The 30-second version

> "Kubernetes restarts a container when its liveness probe fails, but a pod whose worker is deadlocked behind a
> passing `/health` endpoint stays Running and Ready and keeps failing real requests forever. I wrote a small
> Python controller that calls the path that does real work, and when a pod fails it N times in a row it evicts
> it through the Eviction API, so the PodDisruptionBudget is respected and the Deployment replaces it. It's built
> to be safe first: one pod per workload at a time, a cooldown, an hourly budget, circuit breakers that stop
> everything when failures look shared, and leader election so only one replica acts. In a kind experiment a hung
> pod failed 25% of requests forever with Kubernetes alone; with the healer, failures stopped after 16 seconds."

## 2. File map (read in this order)

| File | What it does | Talk about it as |
|---|---|---|
| `healer/policy.py` | Pure decision logic: N failures in a row → one pod per workload + cooldown → hourly budget | "the safety rules" |
| `healer/main.py` | The reconcile loop: list pods, check, decide, act; Prometheus metrics | "the controller" |
| `healer/outliers.py` | Error-rate outliers: compare each pod's 5xx ratio with its siblings' median | "the smart part" |
| `healer/breaker.py` | Circuit breaker (closed / open / half-open) | "stop when it's systemic" |
| `healer/leader.py` | Leader election on a Lease with optimistic concurrency | "HA without double actions" |
| `healer/nodes.py` | Cordon and drain unhealthy nodes, uncordon on recovery | "node remediation" |
| `healer/actions.py` | Every cluster write: evict, force delete, cordon, Events, webhook | "the only side effects" |
| `healer/pods.py` | Pure helpers reading the Pod object (annotations, owner, timings) | |
| `tests/` | 44 unit tests; all logic is pure, so it's tested without a cluster | |
| `scripts/*-experiment.sh` | The kind experiments behind the README numbers (also run in CI) | |

Design point to say out loud: *decisions (`policy`, `breaker`, `outliers`, `nodes`) never call Kubernetes; the
API is injected or passed in.* That's why every rule is unit-tested, and why there's exactly one place
(`actions.py`) that changes the cluster.

## 3. One loop traced through the code (`Healer.run` → `run_once`)

1. **`run`**: every replica loops; `LeaderElector.try_acquire_or_renew()` decides if *this* one acts.
2. **`run_once`**:
   1. List pods; forget state for pods that disappeared; mark a workload's remediation finished once the evicted
      pod is gone.
   2. Pick candidates (opted in, Running, past startup grace, owned by a controller) and check them **in
      parallel** on a thread pool (`functional_check`: HTTP GET with a timeout; anything but 2xx = fail).
   3. **Pod breaker:** if more than half of ≥4 checked pods fail at once, open the breaker and alert.
   4. For each result: `Policy.decide` → `REMEDIATE` (unless the breaker vetoes) → `remediate()` →
      `Actions.evict()` → Event + webhook. Held-back actions are counted in `healer_suppressed_total{reason}`.
   5. `check_outliers` (see deep dive), stuck-Terminating cleanup, crash-loop reporting, node remediation.
3. Sleep for whatever is left of the interval.

## 4. Deep dives (pick one when asked "explain the most interesting part")

### a) The safety model (`policy.py`, `breaker.py`)

Automation that acts during an outage makes it worse, so an eviction needs **all** of:
1. N consecutive failures (one failure is noise; a pass resets the streak);
2. no other replica of the same workload in progress or in cooldown (never take down two replicas at once);
3. hourly budget left (a sliding-window deque of action timestamps);
4. the circuit breaker closed. It opens on a systemic signal (most pods failing together) or 3 failed actions in a
   row; after the timeout it goes **half-open** and lets exactly one trial action through.

Plus the Eviction API itself refuses (HTTP 429) if the PDB would be violated, and that refusal is respected, not retried
with a delete.

### b) Error-rate outliers (`outliers.py`)

- Read each pod's own Prometheus counters from `/metrics` (no Prometheus server needed).
- Counters only go up, so the activity in a window = last sample − first sample in the window. A counter that
  goes *down* means the container restarted, so the history is cleared.
- A pod is an outlier when: enough requests, ratio ≥ 10%, and ratio ≥ 3 × **median of its siblings** + 5 points,
  for N loops in a row (it reuses the same Policy).
- **Median, not mean**, so one other bad replica can't raise the baseline and hide this one.
- If **every** replica is bad, nobody stands out: that's a shared cause, so it's reported and nothing is evicted.
  CI proves both cases: one bad replica dropped errors from 19% to 0%, and an all-bad workload had 0 evictions.

### c) Leader election (`leader.py`)

- A `coordination.k8s.io` Lease holds `holderIdentity` and `renewTime`. The leader renews every loop.
- A follower takes over only if the lease has **expired** (not renewed within its duration).
- Races are settled by **optimistic concurrency**: the write carries the `resourceVersion` that was read, so if
  two followers race, the API server accepts one and returns **409 Conflict** to the other.

## 5. Questions you'll likely get (with short answers)

| Question | Answer |
|---|---|
| Why not just a better liveness probe? | A liveness probe restarts the *container* in place with no workload-level safety (no cooldown, no PDB, no budget). And a deep check in liveness can restart every pod at once when a dependency is down: a classic outage amplifier. Details in design.md. |
| Why evict instead of delete? | Eviction honours PodDisruptionBudgets; a delete would ignore them. |
| What if the database is down and every pod fails? | The pod breaker opens at >50% failing together, so no evictions; a human is alerted. |
| Why polling, not watches/informers? | Simplicity at this scale (one list per interval). For very large clusters I'd switch to informers. It's noted as a limit. |
| Why force-delete only ReplicaSet pods? | A StatefulSet pod keeps its identity and volume; force-deleting it while the old process may still run risks two pods with one identity. |
| How do you test it without a cluster? | All logic is pure with time passed in; the Lease API and node/pod listing are faked. 44 tests. The kind experiments are the integration test and run in CI. |
| HA? | 2 replicas, leader election on a Lease; a dead leader is replaced within the lease duration (30 s). |
| What would you add next? | Informers instead of polling; per-namespace budgets; a "recommend only" mode that opens a ticket. |

## 6. Practise before the interview

1. `pip install -r requirements.txt pytest && python -m pytest -q tests` (44 tests).
2. Read `tests/test_policy.py` and `tests/test_breaker.py`: each test is one safety rule in executable form.
3. Run `scripts/mttr-experiment.sh` on kind and watch `kubectl get events -w` while a pod gets evicted.
4. **Small change to make yourself:** add a `SUPPRESSED_DRY_RUN`-style metric label, or make the pod breaker's
   minimum sample size (the hard-coded `4` in `run_once`) an environment variable with a unit test.
