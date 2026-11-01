"""Demo service with failure modes Kubernetes can't see.

/work does the service's real job and needs the (single) worker resource, like a database
connection or a lock. POST /hang grabs that resource and never releases it, the way a deadlock or
a leaked connection pool does. From then on /work times out, but /health (liveness) and /ready
(readiness) still answer, because they don't touch the worker. The pod stays Running and Ready,
keeps receiving traffic, and fails a share of requests until something replaces it.

POST /degrade?ratio=0.5 is the quieter failure: from then on that share of /work requests return
500 (a corrupted local cache, one bad connection in a pool). The pod never hangs and a single check
of /work often passes; only its request counters, at /metrics, show it.
"""
import os
import random
import socket
import threading

from fastapi import FastAPI, Response
from prometheus_client import CONTENT_TYPE_LATEST, Counter, generate_latest

app = FastAPI()
worker = threading.Lock()
HOST = socket.gethostname()
WORK_TIMEOUT = float(os.environ.get("WORK_TIMEOUT_SECONDS", "1"))
REQUESTS = Counter("http_requests_total", "Requests to /work", ["code"])
degraded = {"ratio": 0.0}


@app.get("/health")
def health():
    return {"status": "ok"}


@app.get("/ready")
def ready():
    return {"ready": True}


@app.get("/metrics")
def metrics():
    return Response(generate_latest(), media_type=CONTENT_TYPE_LATEST)


@app.get("/work")
def work(response: Response):
    if random.random() < degraded["ratio"]:
        response.status_code = 500
        REQUESTS.labels("500").inc()
        return {"host": HOST, "error": "internal error"}
    if not worker.acquire(timeout=WORK_TIMEOUT):
        response.status_code = 503
        REQUESTS.labels("503").inc()
        return {"host": HOST, "error": "worker unavailable"}
    try:
        REQUESTS.labels("200").inc()
        return {"host": HOST, "result": "done"}
    finally:
        worker.release()


@app.post("/hang")
def hang():
    acquired = worker.acquire(timeout=0.1)
    return {"host": HOST, "hung": acquired}


@app.post("/degrade")
def degrade(ratio: float = 0.5):
    degraded["ratio"] = max(0.0, min(1.0, ratio))
    return {"host": HOST, "error_ratio": degraded["ratio"]}
