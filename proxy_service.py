# proxy_service.py
import os
import time
import asyncio
import logging
from typing import Optional, Any, Dict, Tuple
from dataclasses import dataclass, field
import json

import aiohttp
from fastapi import FastAPI, HTTPException, Query
from fastapi.responses import JSONResponse, PlainTextResponse
from prometheus_client import Counter, Histogram, Gauge, generate_latest, CONTENT_TYPE_LATEST
from prometheus_client import start_http_server
from collections import deque

# ========== Config ==========
UPSTREAM_URL = os.getenv("UPSTREAM_URL", "https://score.hsborges.dev/score")
RATE = float(os.getenv("RATE", "1.0"))  # requests per second to upstream
QUEUE_MAX = int(os.getenv("QUEUE_MAX", "200"))  # max queue items
QUEUE_POLICY = os.getenv("QUEUE_POLICY", "fifo")  # fifo | priority
QUEUE_TTL = float(os.getenv("QUEUE_TTL", "10"))  # seconds
CB_FAIL_THRESHOLD = int(os.getenv("CB_FAIL_THRESHOLD", "5"))
CB_WINDOW_SEC = int(os.getenv("CB_WINDOW_SEC", "60"))
CB_OPEN_SEC = int(os.getenv("CB_OPEN_SEC", "30"))
PENALTY_LATENCY_THRESHOLD = float(os.getenv("PENALTY_LATENCY_THRESHOLD", "2.5"))  # detect +2s penalty
ADAPTIVE_BACKOFF_MAX = float(os.getenv("ADAPTIVE_BACKOFF_MAX", "5.0"))
CACHE_TTL = int(os.getenv("CACHE_TTL", "60"))
UPSTREAM_TIMEOUT = float(os.getenv("UPSTREAM_TIMEOUT", "8.0"))

# ========== Logging ==========
logging.basicConfig(level=logging.INFO, format='%(message)s')
logger = logging.getLogger("proxy")

# ========== Metrics ==========
M_REQ_RECEIVED = Counter("proxy_requests_received_total", "Total proxy requests received")
M_REQ_ENQUEUED = Counter("proxy_requests_enqueued_total", "Total requests enqueued")
M_REQ_DROPPED = Counter("proxy_requests_dropped_total", "Total requests dropped due to full queue")
M_UPSTREAM = Counter("proxy_upstream_requests_total", "Total upstream requests made")
M_UPSTREAM_ERRORS = Counter("proxy_upstream_errors_total", "Upstream error count")
M_PENALTIES = Counter("proxy_penalties_detected_total", "Detected upstream penalties (+2s)")
M_PENALTIES_AVOIDED = Counter("proxy_penalties_avoided_total", "Penalties avoided while proxy active")
M_QUEUE_SIZE = Gauge("proxy_queue_size", "Current queue size")
M_QUEUE_MAX_SEEN = Gauge("proxy_queue_max_seen", "Max queue size seen")
M_LATENCY = Histogram("proxy_upstream_latency_seconds", "Upstream latency histogram")

# ========== Data Structures ==========
@dataclass(order=True)
class QueueItem:
    priority: int
    arrival: float = field(compare=False)
    ttl: float = field(compare=False)
    params: Dict[str, Any] = field(compare=False)
    future: asyncio.Future = field(compare=False, default=None)
    id: int = field(compare=False, default=0)

class RequestQueue:
    def __init__(self, maxsize=QUEUE_MAX, policy=QUEUE_POLICY):
        self.maxsize = maxsize
        self.policy = policy
        self._counter = 0
        # For simplicity: priority -> use list of deques for different priorities,
        # but here we implement a simple list and sort on extract when priority used.
        self._items = []
        self._max_seen = 0
        self._lock = asyncio.Lock()

    async def put(self, item: QueueItem) -> bool:
        async with self._lock:
            if len(self._items) >= self.maxsize:
                # try to shed / drop lowest-priority if priority policy, else drop new
                if self.policy == "priority":
                    # drop item with highest priority value (lowest importance)
                    worst_idx = max(range(len(self._items)), key=lambda i: self._items[i].priority)
                    dropped = self._items.pop(worst_idx)
                    M_REQ_DROPPED.inc()
                    logger.info(json.dumps({"event":"drop","reason":"queue_full_priority","dropped_id":dropped.id}))
                    self._items.append(item)  # add new
                else:
                    # fifo: drop incoming
                    M_REQ_DROPPED.inc()
                    logger.info(json.dumps({"event":"drop","reason":"queue_full_fifo","incoming_id":item.id}))
                    return False
            else:
                self._items.append(item)
            if len(self._items) > self._max_seen:
                self._max_seen = len(self._items)
                M_QUEUE_MAX_SEEN.set(self._max_seen)
            M_QUEUE_SIZE.set(len(self._items))
            M_REQ_ENQUEUED.inc()
            return True

    async def get(self) -> Optional[QueueItem]:
        async with self._lock:
            # purge expired TTLs
            now = time.time()
            while self._items and any((now - it.arrival) > it.ttl for it in self._items):
                # find first expired
                for i, it in enumerate(self._items):
                    if (now - it.arrival) > it.ttl:
                        logger.info(json.dumps({"event":"ttl_drop","id":it.id}))
                        self._items.pop(i)
                        M_REQ_DROPPED.inc()
                        break
            if not self._items:
                M_QUEUE_SIZE.set(0)
                return None
            if self.policy == "fifo":
                item = self._items.pop(0)
            else:
                # priority: smallest priority value first
                self._items.sort(key=lambda x: (x.priority, x.arrival))
                item = self._items.pop(0)
            M_QUEUE_SIZE.set(len(self._items))
            return item

    def size(self) -> int:
        return len(self._items)

# ========== Simple Cache ==========
class SimpleCache:
    def __init__(self):
        self._store = {}
        self._lock = asyncio.Lock()

    async def get(self, key):
        async with self._lock:
            entry = self._store.get(key)
            if not entry:
                return None
            ts, ttl, val = entry
            if time.time() - ts > ttl:
                del self._store[key]
                return None
            return val

    async def set(self, key, val, ttl=CACHE_TTL):
        async with self._lock:
            self._store[key] = (time.time(), ttl, val)

cache = SimpleCache()
queue = RequestQueue(maxsize=QUEUE_MAX, policy=QUEUE_POLICY)

# ========== Circuit Breaker (very simple sliding window) ==========
class CircuitBreaker:
    def __init__(self, fail_threshold=CB_FAIL_THRESHOLD, window=CB_WINDOW_SEC, open_seconds=CB_OPEN_SEC):
        self.fail_threshold = fail_threshold
        self.window = window
        self.open_seconds = open_seconds
        self.fail_times = deque()
        self.open_until = 0
        self._lock = asyncio.Lock()

    async def record_failure(self):
        async with self._lock:
            self.fail_times.append(time.time())
            # purge old
            while self.fail_times and (time.time() - self.fail_times[0]) > self.window:
                self.fail_times.popleft()
            if len(self.fail_times) >= self.fail_threshold:
                self.open_until = time.time() + self.open_seconds
                logger.info(json.dumps({"event":"circuit_open","until":self.open_until}))

    async def record_success(self):
        async with self._lock:
            self.fail_times.clear()

    async def is_open(self):
        async with self._lock:
            if time.time() < self.open_until:
                return True
            return False

cb = CircuitBreaker()

# ========== Scheduler / Worker ==========
# adaptive interval state
adaptive_interval = 1.0 / RATE if RATE > 0 else 1.0

async def upstream_call(session: aiohttp.ClientSession, params: Dict[str, Any]) -> Tuple[int, Any, float]:
    start = time.time()
    try:
        async with session.get(UPSTREAM_URL, params=params, timeout=UPSTREAM_TIMEOUT) as resp:
            text = await resp.text()
            latency = time.time() - start
            return resp.status, text, latency
    except asyncio.TimeoutError:
        raise
    except Exception as e:
        raise

async def scheduler_loop():
    global adaptive_interval
    logger.info(json.dumps({"event":"scheduler_start","rate":RATE}))
    async with aiohttp.ClientSession() as session:
        while True:
            # get next queued item
            item = await queue.get()
            if item is None:
                await asyncio.sleep(0.1)
                continue

            # circuit breaker check
            if await cb.is_open():
                # return fallback or cached
                key = json.dumps(item.params, sort_keys=True)
                cached = await cache.get(key)
                if cached is not None:
                    # fulfill
                    if item.future and not item.future.done():
                        item.future.set_result({"status":200,"from_cache":True,"body":cached})
                    M_PENALTIES_AVOIDED.inc()
                    await asyncio.sleep(0)  # immediate
                    continue
                else:
                    # respond with service unavailable
                    if item.future and not item.future.done():
                        item.future.set_result({"status":503,"error":"upstream_unavailable_circuit_open"})
                    continue

            # call upstream
            try:
                M_UPSTREAM.inc()
                status, body, latency = await upstream_call(session, item.params)
                M_LATENCY.observe(latency)
                # detect penalty (latency spike)
                if latency >= PENALTY_LATENCY_THRESHOLD:
                    M_PENALTIES.inc()
                    # adaptive backoff: increase interval temporarily
                    adaptive_interval = min(adaptive_interval + 1.0, ADAPTIVE_BACKOFF_MAX)
                    logger.info(json.dumps({"event":"penalty_detected","latency":latency,"new_interval":adaptive_interval}))
                    # record as failure to CB? maybe
                    await cb.record_failure()
                else:
                    # successful fast response -> reduce adaptive backoff gradually
                    adaptive_interval = max(1.0/RATE, adaptive_interval - 0.1)

                # success on status codes <500
                if status < 500:
                    await cb.record_success()
                    # cache response for fallback
                    await cache.set(json.dumps(item.params, sort_keys=True), body, ttl=CACHE_TTL)
                else:
                    M_UPSTREAM_ERRORS.inc()
                    await cb.record_failure()

                # deliver response to requester via future
                if item.future and not item.future.done():
                    item.future.set_result({"status":status,"body":body,"latency":latency})
            except Exception as exc:
                M_UPSTREAM_ERRORS.inc()
                await cb.record_failure()
                if item.future and not item.future.done():
                    item.future.set_result({"status":504,"error":str(exc)})
            # wait to respect rate (adaptive_interval seconds between calls)
            await asyncio.sleep(adaptive_interval)

# ========== FastAPI app ==========
app = FastAPI(title="Proxy Service")

@app.on_event("startup")
async def startup_event():
    # start scheduler
    loop = asyncio.get_event_loop()
    loop.create_task(scheduler_loop())
    logger.info(json.dumps({"event":"startup"}))

@app.get("/proxy/score")
async def proxy_score(q: Optional[str] = Query(None), priority: int = Query(10), ttl: Optional[float] = Query(None)):
    """
    RF1: accepts params for upstream. Example: /proxy/score?q=...&priority=1
    """
    M_REQ_RECEIVED.inc()
    params = {}
    if q is not None:
        params["q"] = q
    # add other query params as needed
    item_id = int(time.time()*1000)  # simple id
    fut = asyncio.get_event_loop().create_future()
    item = QueueItem(priority=priority, arrival=time.time(), ttl=ttl or QUEUE_TTL, params=params, future=fut, id=item_id)

    ok = await queue.put(item)
    if not ok:
        # queue refused new item (fifo mode drop)
        return JSONResponse(status_code=503, content={"error":"queue_full","reason":"dropped_incoming"})
    # await result (with timeout)
    try:
        res = await asyncio.wait_for(fut, timeout=UPSTREAM_TIMEOUT + 10)
        # normalize response
        return JSONResponse(status_code=res.get("status",200), content=res)
    except asyncio.TimeoutError:
        M_REQ_DROPPED.inc()
        return JSONResponse(status_code=504, content={"error":"timeout_waiting_in_queue"})

@app.get("/metrics")
def metrics():
    return PlainTextResponse(generate_latest(), media_type=CONTENT_TYPE_LATEST)

@app.get("/health")
def health():
    # readiness: queue under some high threshold and circuit not open
    ready = queue.size() < (QUEUE_MAX * 0.9) and (not asyncio.get_event_loop().run_until_complete(cb.is_open()))
    return {"status":"ok" if ready else "degraded", "queue_size": queue.size(), "circuit_open": asyncio.get_event_loop().run_until_complete(cb.is_open())}

# Entrypoint for uvicorn if run as script
if __name__ == "__main__":
    import uvicorn
    uvicorn.run("proxy_service:app", host="0.0.0.0", port=8000, log_level="info")
