"""Workload for every experiment: buyers send POST /orders to the Order API.

Buyers arrive on a schedule (expconfig.arrival_offsets): each one starts at its
arrival time whether or not earlier buyers are done, and retries on its own per
the configured policy. When the system slows down, buyers keep arriving and
retries add to the load, as with real users. Every HTTP attempt is written to
requests.csv, so the order_ids the client saw accepted (HTTP 202) are on record
for reconciliation.

Each Locust process runs one dispatcher (Shape asks for one user per process)
that starts every buyer as its own greenlet. At most workload.max_in_flight
requests per process are in flight; a buyer arriving when that is full waits in
the client, and wait_ms records how long. A large wait_ms means the load
generator, not the system, was the limit.

Config:  LOADTEST_CONFIG=experiments/<name>.toml   (no file = defaults in expconfig.py)
Output:  LOADTEST_OUT=<dir>   requests.csv (requests-<pid>.csv with several processes),
         load-<pid>.json (exact counts of this process, e.g. the most requests in flight)

Normally started by harness/run_experiment.py. By hand, against a seeded stack:
  LOADTEST_CONFIG=experiments/smoke.toml locust -f harness/locustfile.py --headless --only-summary

requests.csv columns:
  ts             when the request was sent, Unix seconds (microseconds, so overlaps count right)
  user_id        the buyer (<run tag>-<buyer number>, unique across processes)
  sku_id
  attempt        1 = first try, 2.. = retries
  idem_key       Idempotency-Key header sent
  http_status    0 = no answer (timeout or connection error)
  error_code     from the response body, "" on success; with http_status 0:
                 TIMEOUT or CONNECTION_ERROR (the latter usually means the
                 client ran out of connections or ports)
  order_id       from the response body (also present on most rejections)
  latency_ms     send to answer
  wait_ms        due to sent: how late the client sent it. Due = the buyer's
                 arrival time (attempt 1) or the end of the backoff (retries).
  final          1 on the buyer's last attempt
  buyer_outcome  on the final row: accepted | sold_out | limit_exceeded |
                 sku_not_found | gave_up (still retryable when attempts ran out,
                 or policy "none") | error (any other answer)
"""

import csv
import json
import os
import random
import time
import uuid

import gevent
import gevent.lock
import gevent.pool
from locust import FastHttpUser, LoadTestShape, constant, events, task
from locust.runners import MasterRunner, WorkerRunner

import expconfig

CFG = expconfig.load(os.environ.get("LOADTEST_CONFIG"))
WORK = CFG["workload"]
SKUS = CFG["stock"]["skus"]
OUT_DIR = os.environ.get("LOADTEST_OUT", ".")
RUN_TAG = os.environ.get("LOADTEST_RUN_TAG") or uuid.uuid4().hex[:6]
PROCESSES = WORK["processes"]

# Safety net only: buyers arrive for planned_duration_s, then the run waits for
# the last ones to finish. If that takes longer than this, stop anyway.
HARD_LIMIT_S = (expconfig.planned_duration_s(CFG)
                + WORK["max_attempts"] * (WORK["timeout_s"] + WORK["backoff_s"]) + 300)

FINAL_OUTCOMES = ("accepted", "sold_out", "limit_exceeded", "sku_not_found")
LOG_COLUMNS = ["ts", "user_id", "sku_id", "attempt", "idem_key", "http_status", "error_code",
               "order_id", "latency_ms", "wait_ms", "final", "buyer_outcome"]


def classify(status, code):
    """What one answer means for the buyer."""
    if status == 202:
        return "accepted"
    if status == 409 and code == "SOLD_OUT":
        return "sold_out"
    if status == 409 and code == "LIMIT_EXCEEDED":
        return "limit_exceeded"
    if status == 404 and code == "SKU_NOT_FOUND":
        return "sku_not_found"
    # No answer, rate limited, downstream unavailable, or the same key still in
    # flight: the Order API says to retry with the same Idempotency-Key.
    if status in (0, 429, 503) or (status == 409 and code == "REQUEST_IN_PROGRESS"):
        return "retryable"
    return "error"


def no_answer_code(error):
    if isinstance(error, (TimeoutError, gevent.Timeout)):
        return "TIMEOUT"
    return "CONNECTION_ERROR"


class Counters:
    """This process's numbers, for the progress line and the end of the run."""

    def __init__(self):
        self.arrived = 0
        self.active = 0  # buyers arrived and not done yet
        self.in_flight = 0  # requests sent, no answer yet
        self.max_in_flight = 0
        self.waiting = 0  # requests due but held back by max_in_flight
        self.requests = 0
        self.retries = 0
        self.finished = False  # every buyer of this process is done
        self.outcomes = dict.fromkeys(FINAL_OUTCOMES + ("gave_up", "error"), 0)

    def done(self):
        return sum(self.outcomes.values())


STATS = Counters()
DONE_WORKERS = set()  # master only: workers whose buyers are all done


class RequestLog:
    """Buffered CSV writer, opened on the first row (the master process never writes)."""

    def __init__(self):
        self._file = None
        self._writer = None

    def write(self, row):
        if self._writer is None:
            os.makedirs(OUT_DIR, exist_ok=True)
            name = "requests.csv" if PROCESSES == 1 else f"requests-{os.getpid()}.csv"
            self._file = open(os.path.join(OUT_DIR, name), "w", newline="", buffering=1 << 20)
            self._writer = csv.writer(self._file)
            self._writer.writerow(LOG_COLUMNS)
        self._writer.writerow(row)

    def flush(self):
        if self._file:
            self._file.flush()

    def close(self):
        if self._file:
            self._file.close()
            self._file = None


LOG = RequestLog()


class Buyers(FastHttpUser):
    """The dispatcher: one per process. Its single task starts every buyer of
    this process at its arrival time, then waits until all are done."""

    connection_timeout = WORK["timeout_s"]
    network_timeout = WORK["timeout_s"]
    concurrency = WORK["max_in_flight"]  # the HTTP pool must not be a tighter limit
    wait_time = constant(0)

    def on_start(self):
        self._dispatched = False
        self._slots = gevent.lock.BoundedSemaphore(WORK["max_in_flight"])

    @task
    def dispatch(self):
        if self._dispatched:
            gevent.sleep(1)  # done; idle until the shape ends the run
            return
        self._dispatched = True
        runner = self.environment.runner
        index = getattr(runner, "worker_index", 0)
        buyers = gevent.pool.Group()
        t0 = time.time()
        for n, offset in enumerate(expconfig.arrival_offsets(CFG)):
            if n % PROCESSES != index:
                continue
            due = t0 + offset
            delay = due - time.time()
            if delay > 0:
                gevent.sleep(delay)
            STATS.arrived += 1
            buyers.spawn(self.buy, n, due)
        buyers.join()
        STATS.finished = True
        LOG.flush()
        # Exact counts for the summary (requests.csv timestamps can only approximate
        # how many requests were in flight at once).
        with open(os.path.join(OUT_DIR, f"load-{os.getpid()}.json"), "w") as f:
            json.dump({"arrived": STATS.arrived, "requests": STATS.requests,
                       "max_in_flight": STATS.max_in_flight}, f)
        if isinstance(runner, WorkerRunner):
            runner.send_message("buyers_done", {"index": index})

    def buy(self, n, due):
        user_id = f"{RUN_TAG}-{n}"
        sku_id = f"sku-{random.randint(1, SKUS)}"
        key = uuid.uuid4().hex
        STATS.active += 1
        try:
            for attempt in range(1, WORK["max_attempts"] + 1):
                if attempt > 1:
                    STATS.retries += 1
                    if WORK["retry"] == "new_key":
                        key = uuid.uuid4().hex
                    if WORK["backoff_s"]:
                        gevent.sleep(WORK["backoff_s"])
                    due = time.time()
                STATS.waiting += 1
                with self._slots:
                    STATS.waiting -= 1
                    ts = time.time()
                    status, code, order_id, latency_ms = self._post(user_id, sku_id, key, attempt)
                outcome = classify(status, code)
                final = outcome != "retryable" or WORK["retry"] == "none" or attempt == WORK["max_attempts"]
                buyer_outcome = ""
                if final:
                    buyer_outcome = "gave_up" if outcome == "retryable" else outcome
                    STATS.outcomes[buyer_outcome] += 1
                LOG.write([f"{ts:.6f}", user_id, sku_id, attempt, key, status, code, order_id,
                           f"{latency_ms:.3f}", f"{max(0.0, ts - due) * 1000:.1f}", int(final), buyer_outcome])
                if final:
                    return
        finally:
            STATS.active -= 1

    def _post(self, user_id, sku_id, key, attempt):
        STATS.requests += 1
        STATS.in_flight += 1
        STATS.max_in_flight = max(STATS.max_in_flight, STATS.in_flight)
        name = "POST /orders" if attempt == 1 else "POST /orders [retry]"
        start = time.perf_counter()
        try:
            with self.client.post("/orders", json={"sku_id": sku_id, "user_id": user_id},
                                  headers={"Idempotency-Key": key}, name=name, catch_response=True) as resp:
                latency_ms = (time.perf_counter() - start) * 1000
                status = resp.status_code or 0
                try:
                    body = resp.json() if status else {}
                except Exception:
                    body = {}
                code = body.get("error_code", "") if status else no_answer_code(getattr(resp, "error", None))
                # Locust's own failure count = anything that is not a final business
                # answer (429, 503, timeouts, unexpected codes). The full picture is
                # in requests.csv.
                if classify(status, code) in FINAL_OUTCOMES:
                    resp.success()
                else:
                    resp.failure(f"{status} {code}".strip())
        finally:
            STATS.in_flight -= 1
        return status, code, body.get("order_id", ""), latency_ms


class Shape(LoadTestShape):
    """One dispatcher per process until every buyer is done."""

    def tick(self):
        if isinstance(self.runner, MasterRunner):
            done = len(DONE_WORKERS) >= PROCESSES
        else:
            done = STATS.finished
        if done:
            return None
        if self.get_run_time() > HARD_LIMIT_S:
            print(f"[load] WARNING: buyers still unfinished after {HARD_LIMIT_S:.0f} s; stopping", flush=True)
            return None
        return PROCESSES, PROCESSES


@events.init.add_listener
def _on_init(environment, **_):
    if isinstance(environment.runner, MasterRunner):
        environment.runner.register_message(
            "buyers_done", lambda msg, **__: DONE_WORKERS.add(msg.data["index"]))


@events.test_start.add_listener
def _start_progress(environment, **_):
    if isinstance(environment.runner, MasterRunner):
        return
    gevent.spawn(_progress)


def _progress():
    """One short line every 5 s, so a long run shows where it is."""
    t0 = time.time()
    while True:
        gevent.sleep(5)
        o = STATS.outcomes
        print(f"[load] t={time.time() - t0:5.0f}s arrived={STATS.arrived} done={STATS.done()} "
              f"in_flight={STATS.in_flight} waiting={STATS.waiting} max_in_flight={STATS.max_in_flight} "
              f"accepted={o['accepted']} sold_out={o['sold_out']} limit={o['limit_exceeded']} "
              f"gave_up={o['gave_up']} error={o['error']} requests={STATS.requests} retries={STATS.retries}",
              flush=True)
        LOG.flush()


@events.quitting.add_listener
def _close_log(**_):
    LOG.close()
