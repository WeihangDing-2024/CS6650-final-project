"""Run one experiment configuration end to end, following the run protocol
(report Section 5), so every experiment is measured the same way:

  1. reset Redis, Postgres and the queues, then seed the stock (scripts/seed.py)
  2. record the start time and run Locust: buyers arrive on the configured
     schedule; every answer the client gets, with its order_id, goes to
     requests.csv
  3. wait until the main and retry queues are empty
  4. export Prometheus metrics for the run window to CSV, then reconciliation:
     stock sold, orders in Postgres and the order_ids the clients got 202 for
     must agree (harness/reconcile.py)
  5. repeat (default 3 times) and write the median and range

Optional: [services] sets environment variables on the services for this
configuration; [fault] stops or kills one service in the middle of each run.

Reconciliation reads the remaining stock from the store the Inventory strategy
uses. The strategy is the one in the config ([services.inventory]
INVENTORY_STRATEGY, default lua); if the running Inventory container says
otherwise (for example a strategy set from the shell), the experiment stops
before it changes a service setting or starts a run.

Usage (stack running: make up):
  python harness/run_experiment.py experiments/smoke.toml [--repeats 1]

On AWS (deploy/aws): python deploy/aws/experiment.py experiments/<name>.toml
applies the config's [services] and [replicas] with Terraform and runs this
script on the load generator with HARNESS_TARGET=aws (harness/aws.py).

Output, under results/<name>/<UTC start time>/:
  config.toml            the config as run
  meta.json              git commit, versions, container state
  run-<i>/requests.csv   one row per HTTP attempt (columns: harness/locustfile.py)
  run-<i>/rate.csv       per second: buyers planned vs sent, retries, in flight
                         (estimated from timestamps), client wait (to check the
                         load was actually applied)
  run-<i>/load-<pid>.json  exact counts from each Locust process
  run-<i>/locust_*.csv   Locust's own stats;  run-<i>/locust.log
  run-<i>/metrics.csv    Prometheus, run window (columns: harness/export_metrics.py)
  run-<i>/run.json       timestamps, fault events, drain time, reconciliation
                         (with per-sku numbers), per-run numbers
  summary.csv            one row per run, then median / min / max
"""

import argparse
import base64
import csv
import importlib.metadata
import json
import math
import os
import platform
import shutil
import socket
import statistics
import subprocess
import sys
import threading
import time
import urllib.error
import urllib.parse
import urllib.request
import uuid
from collections import Counter
from datetime import datetime, timezone
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT / "scripts"))

import aws  # noqa: E402  (harness/aws.py: the AWS deployment)
import expconfig  # noqa: E402
import export_metrics  # noqa: E402
import reconcile  # noqa: E402
import seed  # noqa: E402  (scripts/seed.py)

MAIN_QUEUE, RETRY_QUEUE, DLQ = seed.QUEUES  # order.reserved, .retry, .dlq
WORKER_URL = os.getenv("WORKER_URL", "http://localhost:8083")
INVENTORY_ADDR = os.getenv("INVENTORY_ADDR", "localhost:8082")
# LOADTEST_DOCKER=1 runs Locust in a container on the stack's docker network
# instead of on this machine. Every request in flight holds one local port, and
# a container has its own port range, so the range of this machine no longer
# limits the load (net.ipv4.ip_local_port_range: 4,096 ports on a WSL laptop,
# and widening it there cut the WSL session off). The requests also skip the
# published port. Everything else in this script still runs here. Build once:
#   docker build -t cs6650-loadgen -f harness/Dockerfile scripts
LOADGEN_DOCKER = os.getenv("LOADTEST_DOCKER", "") not in ("", "0")
LOADGEN_IMAGE = os.getenv("LOADTEST_IMAGE", "cs6650-loadgen")
LOADGEN_PORTS = os.getenv("LOADTEST_PORT_RANGE", "10000 65000")
# An attempt sent more than LATE_MS after it was due counts as late; when more
# than LATE_SHARE of the attempts are late, the client, not the system, limited
# the load and the run says so.
LATE_MS = 100
LATE_SHARE = 0.01


def log(msg):
    print(f"[run] {msg}", flush=True)


# ---- docker compose ------------------------------------------------------------

def compose(args, override=None):
    if aws.ENABLED:  # only [fault] gets here on AWS: a data host service
        aws.compose(args)
        return
    cmd = ["docker", "compose"]
    if override:
        cmd += ["-f", str(ROOT / "docker-compose.yml"), "-f", str(override)]
    subprocess.run(cmd + args, cwd=ROOT, check=True)


def stop_unless_started_with(addon, config_path):
    """A configuration with `compose` measures a stack that has one more compose
    file on top of docker-compose.yml. The harness does not start it; it checks.
    Stops unless (1) that file is in COMPOSE_FILE, so every docker compose
    command here sees it, and (2) every service runs as the files describe
    (docker compose's config hash, which it also stores on each container)."""
    how = f"Run it as:\n  harness/with_compose.sh {addon} python harness/run_experiment.py {config_path}"
    if aws.ENABLED:
        sys.exit(f"compose = {addon!r} applies to local docker compose only")
    files = os.getenv("COMPOSE_FILE", "").split(os.getenv("COMPOSE_PATH_SEPARATOR") or os.pathsep)
    if (ROOT / addon).resolve() not in [(ROOT / f).resolve() for f in files if f]:
        sys.exit(f"this configuration needs the stack started with {addon}, and COMPOSE_FILE does not have it: "
                 f"the default stack would run instead and be stored under this name. {how}")

    def docker(*args):
        p = subprocess.run(["docker", *args], cwd=ROOT, capture_output=True, text=True)
        if p.returncode != 0:
            sys.exit(f"could not check the running stack against {addon} (docker {' '.join(args[:3])}): "
                     f"{p.stderr.strip()}")
        return p.stdout

    want = dict(line.split() for line in docker("compose", "config", "--hash", "*").splitlines() if line.strip())
    ids = docker("compose", "ps", "-q").split()
    labels = '{{index .Config.Labels "com.docker.compose.service"}} {{index .Config.Labels "com.docker.compose.config-hash"}}'
    have = dict(line.split() for line in docker("inspect", "--format", labels, *ids).splitlines()) if ids else {}
    off = sorted(svc for svc, h in want.items() if have.get(svc) != h)
    if off:
        sys.exit(f"the running stack is not the one {addon} describes (not running, or running with other "
                 f"settings: {', '.join(off)}). {how}")


def write_override(services, path):
    """docker compose override that sets environment variables per service.
    JSON is valid YAML, so compose reads it as is."""
    doc = {"services": {svc: {"environment": {k: str(v) for k, v in env.items()}}
                        for svc, env in services.items()}}
    path.write_text(json.dumps(doc, indent=2) + "\n")


def running_strategy():
    """INVENTORY_STRATEGY of the running inventory container; None when it
    cannot be read (e.g. Inventory does not run under this docker compose).
    On AWS: of the Inventory service on ECS."""
    if aws.ENABLED:
        return aws.inventory_strategy(aws.state())

    def out(cmd):
        return subprocess.run(cmd, cwd=ROOT, capture_output=True, text=True, timeout=30, check=True).stdout
    try:
        container = out(["docker", "compose", "ps", "-q", "inventory"]).split()[0]
        env = out(["docker", "inspect", "--format", "{{range .Config.Env}}{{println .}}{{end}}", container])
    except (OSError, subprocess.SubprocessError, IndexError):
        return None
    for line in env.splitlines():
        if line.startswith("INVENTORY_STRATEGY="):
            return line.split("=", 1)[1]
    return reconcile.DEFAULT_STRATEGY  # not set: Inventory uses its default


def configured_strategy(cfg):
    """The Inventory strategy of this configuration. Stops on a name Inventory
    does not know, before a container is started with it."""
    want = reconcile.configured_strategy(cfg)
    if want not in reconcile.STRATEGIES:
        sys.exit(f"[services.inventory] INVENTORY_STRATEGY is {want!r}, want one of {reconcile.STRATEGIES}")
    return want


def stop_on_other_strategy(want, have):
    """Stops if the running Inventory uses another strategy than the
    configuration: reconciliation would read the remaining stock from the wrong
    store, and config.toml would describe a run that did not happen.
    have: running_strategy(); None (it could not be read) passes."""
    if have is not None and have != want:
        sys.exit(f"Inventory is running with INVENTORY_STRATEGY={have}, but this configuration says {want} "
                 f"(the default when [services.inventory] does not set it). Set it in the config:\n"
                 f"  [services]\n  inventory = {{ INVENTORY_STRATEGY = \"{have}\" }}\n"
                 f"or start Inventory again without the variable (`make up`).")


# ---- reachability ------------------------------------------------------------

def http_get(url, timeout=3, auth=False):
    headers = {}
    if auth:
        token = base64.b64encode(f"{seed.RABBITMQ_USER}:{seed.RABBITMQ_PASSWORD}".encode()).decode()
        headers["Authorization"] = f"Basic {token}"
    with urllib.request.urlopen(urllib.request.Request(url, headers=headers), timeout=timeout) as resp:
        return json.loads(resp.read() or b"null")


def reachable(fn):
    try:
        fn()
        return True
    except (OSError, urllib.error.URLError, ValueError):
        return False


def preflight(cfg, refresher=None):
    """refresher: aws.TargetRefresher on AWS, else None."""
    checks = {
        f"Order API {cfg['host']}/healthz": lambda: http_get(cfg["host"] + "/healthz"),
        f"RabbitMQ API {seed.RABBITMQ_API}": lambda: http_get(seed.RABBITMQ_API + "/api/overview", auth=True),
        f"Prometheus {export_metrics.PROMETHEUS_URL}": lambda: urllib.request.urlopen(
            export_metrics.PROMETHEUS_URL + "/-/ready", timeout=3).close(),
    }
    if not aws.ENABLED:  # on AWS, Inventory and the Worker are checked through ECS below
        host, port = INVENTORY_ADDR.rsplit(":", 1)
        checks[f"Inventory {INVENTORY_ADDR} (port open)"] = \
            lambda: socket.create_connection((host, int(port)), 3).close()
        checks[f"Worker {WORKER_URL}/healthz"] = lambda: http_get(WORKER_URL + "/healthz")
    down = [name for name, fn in checks.items() if not reachable(fn)]
    if down:
        sys.exit("not reachable: " + "; ".join(down) + (
            "\nCheck the deployment: `terraform -chdir=deploy/aws output`, then `python scripts/smoke.py --aws`."
            if aws.ENABLED else
            "\nStart the stack with `make up`. If inventory exited at startup (RabbitMQ was not ready yet), "
            "run `make up` again."))
    if aws.ENABLED:
        problems = aws.check(cfg, aws.state())
        if problems:
            sys.exit("the AWS deployment does not match this configuration:\n  " + "\n  ".join(problems)
                     + "\nStart the experiment with deploy/aws/experiment.py: it applies the configuration "
                       "with Terraform first.")
        docs = refresher.refresh()
        aws.wait_until_scraped(export_metrics.PROMETHEUS_URL, docs, log)
    try:
        targets = http_get(export_metrics.PROMETHEUS_URL + "/api/v1/targets")["data"]["activeTargets"]
        bad = sorted(t["labels"]["job"] for t in targets if t["health"] != "up")
        if bad:
            log(f"WARNING: Prometheus cannot scrape {', '.join(bad)}; their metrics will be empty")
    except Exception as e:
        log(f"WARNING: could not read Prometheus targets: {e}")


def queue_depth(name):
    """Ready + unacked messages. Management stats refresh every ~5 s."""
    q = http_get(f"{seed.RABBITMQ_API}/api/queues/%2F/{urllib.parse.quote(name, safe='')}", auth=True)
    return q.get("messages", 0) or 0


# ---- fault injection ---------------------------------------------------------

class Fault(threading.Thread):
    """Stop (or kill) one service at at_s and start it again duration_s later.
    Skipped if the load ends before at_s."""

    def __init__(self, spec, t0):
        super().__init__(daemon=True)
        self.spec, self.t0 = spec, t0
        self.load_ended = threading.Event()
        self.events = []  # (what, unix time)
        self.down = False

    def run(self):
        s = self.spec
        if self.load_ended.wait(max(0, self.t0 + s["at_s"] - time.time())):
            self.events.append(("skipped: load ended before at_s", time.time()))
            return
        log(f"fault: {s['action']} {s['service']} for {s['duration_s']} s")
        compose([s["action"], s["service"]])
        self.down = True
        self.events.append((f"{s['action']} {s['service']}", time.time()))
        time.sleep(s["duration_s"])
        self.restore()

    def restore(self):
        if self.down:
            compose(["start", self.spec["service"]])
            self.down = False
            self.events.append((f"start {self.spec['service']}", time.time()))
            log(f"fault: started {self.spec['service']} again")


# ---- one run -----------------------------------------------------------------

def loadgen_target(cfg):
    """LOADTEST_DOCKER: the Order API as a container on the stack's network
    reaches it, as (network, URL). The URL holds the container's address, not
    the service name, so Locust looks up no name per connection (see
    run_locust). Read before every run: applying [services] starts the Order
    API again and its address can change. The port is the one in `host`:
    docker-compose.yml publishes 8081 as 8081."""
    def out(cmd):
        return subprocess.run(cmd, cwd=ROOT, capture_output=True, text=True, timeout=30, check=True).stdout
    container = out(["docker", "compose", "ps", "-q", "order-api"]).split()[0]
    networks = json.loads(out(["docker", "inspect", "--format", "{{json .NetworkSettings.Networks}}", container]))
    network, info = next(iter(networks.items()))
    return network, f"http://{info['IPAddress']}:{urllib.parse.urlsplit(cfg['host']).port or 80}"


def loadgen_info():
    """Where Locust runs, for meta.json and the log. In LOADTEST_DOCKER mode this
    also checks the image: a missing one should stop the experiment before the
    first reset, not in the middle of run 1."""
    if not LOADGEN_DOCKER:
        return {"where": "this machine"}
    p = subprocess.run(["docker", "run", "--rm", "--sysctl", f"net.ipv4.ip_local_port_range={LOADGEN_PORTS}",
                        LOADGEN_IMAGE, "python", "-c",
                        "import importlib.metadata as m; print(m.version('locust'));"
                        "print(*open('/proc/sys/net/ipv4/ip_local_port_range').read().split())"],
                       capture_output=True, text=True, timeout=120)
    if p.returncode != 0:
        sys.exit(f"LOADTEST_DOCKER is set, but the image {LOADGEN_IMAGE} does not run:\n{p.stderr.strip()}\n"
                 f"Build it with: docker build -t {LOADGEN_IMAGE} -f harness/Dockerfile scripts")
    version, ports = p.stdout.strip().splitlines()
    return {"where": "container", "image": LOADGEN_IMAGE, "locust": version, "local_ports": ports.split()}


def run_locust(cfg, cfg_path, run_dir, tag):
    # When the shape ends, buyers in the middle of a purchase finish it (all
    # attempts) instead of being cut off: a request cut off in flight can still
    # create an order on the server that the client never logged.
    w = cfg["workload"]
    stop_timeout = math.ceil(w["max_attempts"] * (w["timeout_s"] + w["backoff_s"])) + 1
    network, host = loadgen_target(cfg) if LOADGEN_DOCKER else (None, cfg["host"])
    locust = ["-m", "locust", "-f", str(ROOT / "harness" / "locustfile.py"),
              "--headless", "--only-summary", "--host", host, "--stop-timeout", str(stop_timeout),
              "--csv", str(run_dir / "locust"), "--exit-code-on-error", "0"]
    if cfg["workload"]["processes"] > 1:
        locust += ["--processes", str(cfg["workload"]["processes"])]
    run_env = {"LOADTEST_CONFIG": str(cfg_path), "LOADTEST_OUT": str(run_dir), "LOADTEST_RUN_TAG": tag}
    env = {**os.environ, **run_env}
    # Every new connection looks up the host name. gevent's default lookup goes
    # through a small thread pool whose answers wait behind everything else when
    # the client is busy: measured locally, the first 1,000 requests of a spike
    # had a median latency of 3.5 s instead of 0.13 s. A direct lookup is
    # immediate for localhost or an IP address, and for a name in a local DNS
    # cache (the AWS load generator: deploy/aws/loadgen.sh). While a lookup
    # waits, the whole process waits: a slow resolver stalls the client, which
    # the dns_drops column catches on AWS.
    env.setdefault("GEVENT_RESOLVER", "block")
    cmd = [sys.executable] + locust
    if LOADGEN_DOCKER:
        # The repo is mounted at the same path, so the config and the run
        # directory are the same files inside; --user keeps the output ours.
        cmd = ["docker", "run", "--rm", "--init", "--name", f"cs6650-loadgen-{tag}", "--network", network,
               "--sysctl", f"net.ipv4.ip_local_port_range={LOADGEN_PORTS}",
               "--user", f"{os.getuid()}:{os.getgid()}", "-v", f"{ROOT}:{ROOT}", "-w", str(ROOT),
               "-e", "HOME=/tmp", "-e", "PYTHONDONTWRITEBYTECODE=1", "-e", f"GEVENT_RESOLVER={env['GEVENT_RESOLVER']}"]
        for k, v in run_env.items():
            cmd += ["-e", f"{k}={v}"]
        cmd += [LOADGEN_IMAGE, "python"] + locust
    with open(run_dir / "locust.log", "w") as out:
        p = subprocess.Popen(cmd, cwd=ROOT, env=env, stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True)
        try:
            for line in p.stdout:
                print(line, end="", flush=True)
                out.write(line)
            return p.wait()
        finally:
            if p.poll() is None:
                p.terminate()
                p.wait()


def wait_for_drain(timeout_s):
    """Seconds until main + retry are empty (three zero readings in a row, 2 s
    apart, so at least one management stats refresh falls inside), or None."""
    start = time.time()
    first_zero, zeros, last_print = None, 0, 0
    while time.time() - start < timeout_s:
        try:
            main, retry, dlq = queue_depth(MAIN_QUEUE), queue_depth(RETRY_QUEUE), queue_depth(DLQ)
        except (OSError, urllib.error.URLError) as e:
            # Right after an overload the management API can be slower than
            # the request timeout; skip this reading instead of ending the run.
            log(f"draining: queue depth not readable ({e}), trying again")
            first_zero, zeros = None, 0
            time.sleep(2)
            continue
        if main + retry == 0:
            first_zero = first_zero or time.time()
            zeros += 1
            if zeros >= 3:
                return first_zero - start
        else:
            first_zero, zeros = None, 0
            if time.time() - last_print >= 10:
                log(f"draining: main={main} retry={retry} dlq={dlq} ({time.time() - start:.0f} s)")
                last_print = time.time()
        time.sleep(2)
    return None


def one_run(cfg, cfg_path, out_dir, i, strategy):
    run_dir = out_dir / f"run-{i}"
    run_dir.mkdir(parents=True)
    tag = f"r{i}-{uuid.uuid4().hex[:6]}"

    log(f"run {i}/{cfg['repeats']}: reset and seed ({cfg['stock']['skus']} sku x {cfg['stock']['per_sku']})")
    skus = seed.sku_ids(cfg["stock"]["skus"])
    seed.purge_queues()
    seed.reset_postgres(skus, cfg["stock"]["per_sku"])
    seed.reset_redis(skus, cfg["stock"]["per_sku"])

    dns_drops_before = aws.dns_drops() if aws.ENABLED else None
    t0 = time.time()
    fault = Fault(cfg["fault"], t0) if cfg["fault"] else None
    if fault:
        fault.start()
    try:
        log(f"run {i}: load ({cfg['shape']['kind']}: buyers arrive for {expconfig.planned_duration_s(cfg)} s, "
            f"then the run waits for the last ones to finish)")
        run_locust(cfg, cfg_path, run_dir, tag)
        t_load_end = time.time()
        dns_drops_after = aws.dns_drops() if aws.ENABLED else None
        if fault:
            fault.load_ended.set()
            fault.join()  # a stopped service comes back at its planned time
    finally:
        if fault:
            fault.restore()

    log(f"run {i}: waiting for the main and retry queues to empty (timeout {cfg['drain']['timeout_s']} s)")
    drain_s = wait_for_drain(cfg["drain"]["timeout_s"])
    t_drained = time.time()
    dlq_end = queue_depth(DLQ)
    log(f"run {i}: " + (f"drained {drain_s:.0f} s after the load ended" if drain_s is not None
                         else "queues did NOT empty before the timeout") + f"; dlq={dlq_end}")

    time.sleep(10)  # let Prometheus scrape the end of the window
    t_end = time.time()
    counts = export_metrics.export(t0 - 15, t_end, run_dir / "metrics.csv",
                                   extra={**(aws.EXTRA_QUERIES if aws.ENABLED else {}), **cfg["metrics"]["extra"]},
                                   step=cfg["metrics"]["step_s"], t0=t0)
    empty = sorted(k for k, n in counts.items() if n == 0)
    if empty:
        log(f"run {i}: no Prometheus data for {', '.join(empty)}")

    requests = read_requests(run_dir)
    start = schedule_start(requests)
    if start is not None:
        write_rate(requests, cfg, start, run_dir / "rate.csv")
    numbers = client_numbers(run_dir, requests, cfg, start)
    if dns_drops_before is not None and dns_drops_after is not None:
        numbers["dns_drops"] = dns_drops_after - dns_drops_before
    warnings = load_warnings(numbers)
    for w in warnings:
        log(f"run {i}: WARNING: {w}")
    row = {"run": i, **numbers, "load_s": round(t_load_end - t0, 1),
           "drain_s": None if drain_s is None else round(drain_s, 1), "dlq_end": dlq_end,
           **queue_peaks(run_dir / "metrics.csv")}
    row["req_per_s"] = round(row["requests"] / row["load_s"], 1) if row["load_s"] else 0

    try:
        recon = reconcile.reconcile(skus, cfg["stock"]["per_sku"], strategy, requests, reconcile.queue_depths())
    except Exception as e:  # a store that cannot be read must not lose the rest of the run
        recon = {"status": "failed", "error": f"{type(e).__name__}: {e}"}
    recon["queues_emptied"] = drain_s is not None
    log(f"run {i}: reconciliation {reconcile.describe(recon)}"
        + ("" if drain_s is not None else " (the queues had not emptied: these numbers can still change)"))
    row.update({k: recon.get(k) for k in reconcile.NUMBERS})

    (run_dir / "run.json").write_text(json.dumps({
        "tag": tag, "t_start": t0, "t_load_end": t_load_end, "t_drained": t_drained, "t_export_end": t_end,
        "fault_events": [{"what": w, "t": t, "t_rel_s": round(t - t0, 1)} for w, t in (fault.events if fault else [])],
        "drain_timed_out": drain_s is None, "reconciliation": recon, "warnings": warnings,
        "numbers": row,
    }, indent=2) + "\n")
    return row, recon["status"]


# ---- numbers -----------------------------------------------------------------

def read_requests(run_dir):
    rows = []
    for path in sorted(run_dir.glob("requests*.csv")):
        with open(path, newline="") as f:
            rows.extend(csv.DictReader(f))
    return rows


def schedule_start(rows):
    """When the first buyer was due (Unix s): the t = 0 of the arrival schedule."""
    due = [float(r["ts"]) - float(r["wait_ms"]) / 1000 for r in rows if r["attempt"] == "1"]
    return min(due) if due else None


def client_numbers(run_dir, rows, cfg, start):
    """Counts, latency and client wait from what the client saw (requests*.csv)."""
    outcomes, statuses, latencies, waits = Counter(), Counter(), [], []
    retries = no_connection = 0
    for r in rows:
        retries += r["attempt"] != "1"
        no_connection += r["error_code"] == "CONNECTION_ERROR"
        statuses[r["http_status"]] += 1
        latencies.append(float(r["latency_ms"]))
        waits.append(float(r["wait_ms"]))
        if r["final"] == "1":
            outcomes[r["buyer_outcome"]] += 1
    latencies.sort()
    waits.sort()
    out = {"buyers": sum(outcomes.values())}
    for k in ("accepted", "sold_out", "limit_exceeded", "sku_not_found", "gave_up", "error"):
        out[k] = outcomes.get(k, 0)
    out.update(requests=len(rows), retries=retries,
               client_p50_ms=percentile(latencies, 50), client_p99_ms=percentile(latencies, 99))
    out.update(new_buyer_rates(rows, cfg, start))
    out.update(max_in_flight=max_in_flight(run_dir, rows, start), late_attempts=sum(w > LATE_MS for w in waits),
               p99_wait_ms=percentile(waits, 99), no_connection=no_connection)
    out.update({f"http_{s}": n for s, n in sorted(statuses.items())})
    return out


def new_buyer_rates(rows, cfg, start):
    """New buyers actually sent per second: over the arrival window (soak), per
    step (step), or until the last one was sent (spike). Compare with the config."""
    sent = [float(r["ts"]) - start for r in rows if r["attempt"] == "1"]
    if not sent:
        return {}
    s = cfg["shape"]
    if s["kind"] == "spike":
        return {"new_per_s": round(len(sent) / max(sent), 1) if max(sent) > 0 else None}
    if s["kind"] == "soak":
        return {"new_per_s": round(sum(t < s["duration_s"] for t in sent) / s["duration_s"], 1)}
    out = {}
    for k in range(s["steps"]):
        lo = k * s["step_s"]
        out[f"step{k + 1}_new_per_s"] = round(sum(lo <= t < lo + s["step_s"] for t in sent) / s["step_s"], 1)
    return out


def max_in_flight(run_dir, rows, start):
    """Most requests in flight at once in one Locust process (compare with
    workload.max_in_flight), counted exactly by the process itself; estimated
    from requests.csv if a process did not finish normally."""
    counts = [json.loads(p.read_text())["max_in_flight"] for p in run_dir.glob("load-*.json")]
    return max(counts) if counts else in_flight(rows, start or 0)[0]


def in_flight(rows, start):
    """(highest number of requests in flight at once, {second: highest in that second})."""
    events = []
    for r in rows:
        t = float(r["ts"])
        events += [(t, 1), (t + float(r["latency_ms"]) / 1000, -1)]
    events.sort()  # at the same instant, an answer (-1) comes before a send (+1)
    level = peak = 0
    by_second, level_at_end = {}, {}
    for t, d in events:
        level += d
        peak = max(peak, level)
        sec = int(t - start)
        by_second[sec] = max(by_second.get(sec, 0), level)
        level_at_end[sec] = level
    # A second with no sends or answers still has the requests left from before.
    carried = 0
    for sec in range(0, max(by_second, default=-1) + 1):
        by_second[sec] = max(by_second.get(sec, 0), carried)
        carried = level_at_end.get(sec, carried)
    return peak, by_second


def write_rate(rows, cfg, start, path):
    planned = Counter(int(t) for t in expconfig.arrival_offsets(cfg))
    new, retry, wait = Counter(), Counter(), {}
    for r in rows:
        sec = int(float(r["ts"]) - start)
        (new if r["attempt"] == "1" else retry)[sec] += 1
        wait[sec] = max(wait.get(sec, 0.0), float(r["wait_ms"]))
    _, flying = in_flight(rows, start)
    last = max(max(planned, default=0), max(new, default=0), max(retry, default=0))
    with open(path, "w", newline="") as f:
        w = csv.writer(f)
        w.writerow(["t_s", "planned_new", "sent_new", "sent_retry", "max_in_flight", "max_wait_ms"])
        for sec in range(last + 1):
            w.writerow([sec, planned[sec], new[sec], retry[sec], flying.get(sec, 0), round(wait.get(sec, 0.0), 1)])


def load_warnings(n):
    out = []
    if n["requests"] and n["late_attempts"] > LATE_SHARE * n["requests"]:
        out.append(f"the load generator fell behind: {n['late_attempts']} of {n['requests']} requests were sent "
                   f"more than {LATE_MS} ms late, so the load applied was lower than configured "
                   f"(rate.csv shows when); client latencies then include time the busy client "
                   f"took to read answers, so compare with the Order API's own latency in metrics.csv")
    if n.get("dns_drops"):
        out.append(f"{n['dns_drops']} packets to the VPC DNS resolver were dropped during the load "
                   f"(linklocal_allowance_exceeded): each dropped lookup stops a Locust process for "
                   f"seconds, so the load applied and the client latencies of this run are not reliable")
    if n["no_connection"]:
        out.append(f"{n['no_connection']} requests got no connection: the Order API was down, "
                   f"or the client ran out of connections or ports")
    return out


def percentile(sorted_values, p):
    if not sorted_values:
        return None
    # nearest rank: the smallest value with at least p% of values at or below it
    k = max(0, min(len(sorted_values) - 1, math.ceil(p / 100 * len(sorted_values)) - 1))
    return round(sorted_values[k], 1)


def queue_peaks(metrics_csv):
    peaks = {f"peak_{q}": 0 for q in ("main_queue", "retry_queue")}
    names = {f"queue={MAIN_QUEUE}": "peak_main_queue", f"queue={RETRY_QUEUE}": "peak_retry_queue"}
    with open(metrics_csv, newline="") as f:
        for r in csv.DictReader(f):
            # metrics.csv starts 15 s before the run; peaks count from t = 0 only
            if r["metric"] == "queue_messages" and r["series"] in names and float(r["t_rel_s"]) >= 0:
                key = names[r["series"]]
                peaks[key] = max(peaks[key], int(float(r["value"])))
    return peaks


# None in these columns means "not known" (the queues never emptied, the
# reconciliation could not run): left out of median / min / max, not counted as 0.
NOT_KNOWN = {"drain_s", *reconcile.NUMBERS}


def write_summary(rows, path):
    cols = list(dict.fromkeys(k for r in rows for k in r))
    with open(path, "w", newline="") as f:
        w = csv.DictWriter(f, fieldnames=cols)
        w.writeheader()
        for r in rows:
            w.writerow(r)
        for label, fn in (("median", statistics.median), ("min", min), ("max", max)):
            agg = {"run": label}
            for c in cols[1:]:
                vals = [r.get(c) or 0 for r in rows if not (c in NOT_KNOWN and r.get(c) is None)]
                agg[c] = _tidy(fn(vals)) if vals else None
            w.writerow(agg)


def _tidy(x):
    x = round(x, 1)
    return int(x) if float(x).is_integer() else x


def meta(cfg, loadgen):
    def out(cmd):
        try:
            return subprocess.run(cmd, cwd=ROOT, capture_output=True, text=True, timeout=30).stdout.strip()
        except Exception as e:
            return f"error: {e}"
    if aws.ENABLED:
        # The load generator has a copy of the files, not the repository:
        # deploy/aws/experiment.py passes the commit along.
        git_commit, git_dirty = os.getenv("GIT_COMMIT", "unknown"), os.getenv("GIT_DIRTY") == "1"
        deployment = {"target": "aws", **aws.meta()}
    else:
        git_commit, git_dirty = out(["git", "rev-parse", "HEAD"]), bool(out(["git", "status", "--porcelain"]))
        deployment = {"target": "local", "containers": out(["docker", "compose", "ps", "--format", "json"])}
    return {
        "started_utc": datetime.now(timezone.utc).isoformat(timespec="seconds"),
        "git_commit": git_commit,
        "git_dirty": git_dirty,
        "python": platform.python_version(),
        # not `import locust`: that would gevent-patch this process, threads included
        "locust": importlib.metadata.version("locust"),
        "loadgen": loadgen,  # where Locust ran; in a container its own Locust version is here
        "host_os": platform.platform(),
        **deployment,
        "config": cfg,
    }


# ---- main --------------------------------------------------------------------

def main():
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("config", help="experiments/<name>.toml")
    ap.add_argument("--repeats", type=int, help="override the config's repeats (e.g. 1 for a quick try)")
    ap.add_argument("--host", help="override the config's host (the Order API), e.g. the AWS load balancer")
    args = ap.parse_args()

    cfg = expconfig.load(args.config)
    if args.repeats:
        cfg["repeats"] = args.repeats
    if args.host:
        cfg["host"] = args.host.rstrip("/")
    if cfg["replicas"] and not aws.ENABLED:
        sys.exit("[replicas] applies on AWS only (deploy/aws/experiment.py); locally each service runs once")
    if cfg["compose"]:
        stop_unless_started_with(cfg["compose"], args.config)
    strategy = configured_strategy(cfg)
    out_dir = ROOT / "results" / cfg["name"] / datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ")
    out_dir.mkdir(parents=True)
    cfg_path = out_dir / "config.toml"
    shutil.copyfile(args.config, cfg_path)
    log(f"{cfg['name']}: {cfg['repeats']} run(s) -> {out_dir.relative_to(ROOT)}")

    refresher = aws.TargetRefresher(log) if aws.ENABLED else None
    preflight(cfg, refresher)
    loadgen = loadgen_info()
    if LOADGEN_DOCKER:
        log(f"load generator: Locust {loadgen['locust']} in a container ({loadgen['image']}), "
            f"local ports {'-'.join(loadgen['local_ports'])}")
    override = None
    if cfg["services"] and not aws.ENABLED:  # on AWS, Terraform applied them (preflight checked)
        if "INVENTORY_STRATEGY" not in cfg["services"].get("inventory", {}):
            # Applying the settings below starts Inventory again with the
            # compose default, so a strategy set from the shell would be
            # replaced without a word and the check after it would pass.
            stop_on_other_strategy(strategy, running_strategy())
        override = out_dir / "compose.override.yml"
        write_override(cfg["services"], override)
        log(f"service settings for this experiment: {cfg['services']}")
        compose(["up", "-d", "--wait"], override)
    (out_dir / "meta.json").write_text(json.dumps(meta(cfg, loadgen), indent=2) + "\n")

    rows, not_ok = [], []
    if refresher:
        refresher.start()
    try:
        have = running_strategy()
        if have is None:
            log(f"WARNING: could not read INVENTORY_STRATEGY from the inventory container; "
                f"reconciliation assumes {strategy}, as configured")
        stop_on_other_strategy(strategy, have)
        for i in range(1, cfg["repeats"] + 1):
            r, recon_status = one_run(cfg, cfg_path, out_dir, i, strategy)
            rows.append(r)
            if recon_status != "ok":
                not_ok.append(f"run {i} {recon_status}")
            log(f"run {i}: buyers={r['buyers']} accepted={r['accepted']} sold_out={r['sold_out']} "
                f"gave_up={r['gave_up']} error={r['error']} requests={r['requests']} ({r['req_per_s']}/s) "
                f"p99={r['client_p99_ms']} ms max_in_flight={r['max_in_flight']} late={r['late_attempts']} "
                f"drain={r['drain_s']} s peak_main_queue={r['peak_main_queue']}")
            if i < cfg["repeats"]:
                time.sleep(cfg["cooldown_s"])
    finally:
        if refresher:
            refresher.stop()
        if rows:
            write_summary(rows, out_dir / "summary.csv")
        if override:
            log("restoring the default service settings")
            compose(["up", "-d", "--wait"])
    log(f"done: {out_dir.relative_to(ROOT)}/summary.csv  (reconciliation: "
        + ("ok in every run" if not not_ok else "NOT ok: " + ", ".join(not_ok) + "; see run-<i>/run.json") + ")")


if __name__ == "__main__":
    main()
