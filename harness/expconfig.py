"""Experiment configuration: one TOML file per configuration (experiments/*.toml).

load(path) fills every field the file leaves out from DEFAULTS, so the
locustfile and the run script always read the same values. Unknown keys are
an error, so a typo cannot silently run a different experiment.
Field reference with comments: experiments/smoke.toml.
"""

import copy
import math
import os
import tomllib

DEFAULTS = {
    "name": "",  # results/<name>/...; defaults to the file name
    "repeats": 3,  # PDF run protocol: each configuration three times
    "host": "http://localhost:8081",  # Order API; ORDER_API_URL in the environment wins over the file
    "cooldown_s": 15,  # pause between repeats, so Prometheus rate windows don't overlap
    "stock": {
        "skus": 1,  # sku-1 .. sku-N; 1 = one hot item
        "per_sku": 1000,  # starting stock of every sku
    },
    "workload": {
        "buyers": 1000,  # distinct user_ids, each tries to buy once; 0 = no limit (step / soak)
        "retry": "same_key",  # none | same_key | new_key
        "max_attempts": 5,  # per buyer, first try included
        "backoff_s": 0.2,  # wait before each retry; 0 = retry at once (aggressive)
        "timeout_s": 2.0,  # client timeout per request
        # Requests one Locust process keeps in flight at most. Buyers who arrive
        # when it is full wait in the client; requests.csv records the wait (wait_ms).
        "max_in_flight": 1000,
        "processes": 1,  # Locust processes; raise it when one CPU core can't generate the load
    },
    # When buyers arrive. Each buyer arrives at its time whether or not earlier
    # buyers are done, and retries on its own, so retries add to the load.
    "shape": {
        "kind": "spike",  # spike | step | soak
        # spike: all `buyers` arrive evenly spread over duration_s; 0 = all at t = 0
        # soak: a steady `rps` buyers per second for duration_s
        "duration_s": 60,
        # step: buyers per second = rps_start, + rps_step every step_s seconds, `steps` steps
        "rps_start": 100,
        "rps_step": 100,
        "step_s": 60,
        "steps": 5,
        "rps": 100,  # soak
    },
    # Environment variables for the services during this configuration, e.g.
    # {"order-api": {"RATE_LIMIT_MODE": "off"}}. Applied with a docker compose
    # override file; the defaults are restored when the experiment ends.
    "services": {},
    # Local only: a compose file this configuration needs on top of
    # docker-compose.yml, e.g. "experiments/compose/e4-step-2workers.yml" (more
    # Worker containers). harness/with_compose.sh starts the stack with it; the
    # experiment stops if the running stack is not that one, because the plain
    # stack would run too and its result would carry this configuration's name.
    "compose": "",
    # AWS only (deploy/aws/experiment.py): replicas per ECS service, e.g.
    # {"order-api": 4, "inventory": 2}. A service left out runs the Terraform
    # default (variables.tf: order_api_count, inventory_count, worker_count).
    "replicas": {},
    # Optional: stop or kill one compose service in the middle of each run.
    # {"service": "postgres", "action": "stop", "at_s": 10, "duration_s": 60}
    "fault": {},
    "drain": {
        "timeout_s": 300,  # give up waiting for the main + retry queues to empty
    },
    "metrics": {
        "step_s": 5,  # = Prometheus scrape interval
        "extra": {},  # name = "PromQL": exported next to the default queries
    },
}

RETRY_POLICIES = ("none", "same_key", "new_key")
SHAPES = ("spike", "step", "soak")
FAULT_ACTIONS = ("stop", "kill")
FAULT_KEYS = {"service", "action", "at_s", "duration_s"}
REPLICA_SERVICES = ("order-api", "inventory", "worker")


def load(path=None):
    """Read a TOML config (None = defaults only) and return the full config."""
    cfg = copy.deepcopy(DEFAULTS)
    if path:
        with open(path, "rb") as f:
            user = tomllib.load(f)
        _merge(cfg, user, "")
        if not cfg["name"]:
            cfg["name"] = os.path.splitext(os.path.basename(path))[0]
    cfg["name"] = cfg["name"] or "default"
    # Same as the other addresses (PROMETHEUS_URL, REDIS_URL, ...): when the
    # harness runs on another machine than the stack, the config files stay as they are.
    cfg["host"] = os.getenv("ORDER_API_URL") or cfg["host"]
    _validate(cfg)
    return cfg


def planned_duration_s(cfg):
    """How long buyers keep arriving. The run goes on until every buyer is done."""
    s = cfg["shape"]
    if s["kind"] == "step":
        return s["steps"] * s["step_s"]
    return s["duration_s"]


def step_rates(cfg):
    """step: buyers per second in each step."""
    s = cfg["shape"]
    return [s["rps_start"] + k * s["rps_step"] for k in range(s["steps"])]


def arrival_offsets(cfg):
    """Seconds after the start at which each buyer arrives, in order, for all
    Locust processes together (process k of N takes every N-th buyer). Stops
    early when workload.buyers is used up (0 = no limit)."""
    s, limit = cfg["shape"], cfg["workload"]["buyers"]
    if s["kind"] == "spike":
        times = (i * s["duration_s"] / limit for i in range(limit))
    else:
        if s["kind"] == "soak":
            windows = [(0, s["duration_s"], s["rps"])]
        else:
            windows = [(k * s["step_s"], s["step_s"], r) for k, r in enumerate(step_rates(cfg))]
        times = (start + j / rate for start, length, rate in windows
                 for j in range(math.ceil(length * rate - 1e-9)))
    for i, t in enumerate(times):
        if limit and i >= limit:
            return
        yield t


def _merge(base, user, where):
    for key, value in user.items():
        if key not in base:
            raise ValueError(f"unknown config key {where}{key!r}")
        # Free-form tables: take them as given.
        if key in ("services", "replicas", "fault", "extra"):
            base[key] = value
        elif isinstance(base[key], dict):
            if not isinstance(value, dict):
                raise ValueError(f"config key {where}{key!r} must be a table")
            _merge(base[key], value, f"{where}{key}.")
        else:
            base[key] = value


def _validate(cfg):
    w, s, f = cfg["workload"], cfg["shape"], cfg["fault"]
    problems = []
    if w["retry"] not in RETRY_POLICIES:
        problems.append(f"workload.retry must be one of {RETRY_POLICIES}")
    if s["kind"] not in SHAPES:
        problems.append(f"shape.kind must be one of {SHAPES}")
    if cfg["stock"]["skus"] < 1 or cfg["stock"]["per_sku"] < 0:
        problems.append("stock.skus must be >= 1 and stock.per_sku >= 0")
    if w["buyers"] < 0 or w["max_attempts"] < 1 or w["processes"] < 1 or w["max_in_flight"] < 1:
        problems.append("workload.buyers >= 0, max_attempts >= 1, processes >= 1, max_in_flight >= 1")
    if s["kind"] == "spike" and (w["buyers"] < 1 or s["duration_s"] < 0):
        problems.append("spike needs workload.buyers >= 1 and shape.duration_s >= 0")
    if s["kind"] == "soak" and (s["rps"] <= 0 or s["duration_s"] <= 0):
        problems.append("soak needs shape.rps > 0 and shape.duration_s > 0")
    if s["kind"] == "step" and (s["steps"] < 1 or s["step_s"] <= 0 or min(step_rates(cfg)) <= 0):
        problems.append("step needs steps >= 1, step_s > 0 and every step's rate > 0")
    if not isinstance(cfg["compose"], str):
        problems.append("compose must be the path of one compose file")
    elif cfg["compose"] and cfg["services"]:
        # [services] are applied with docker-compose.yml + an override file only,
        # which would start those services again without the compose file.
        problems.append("compose and [services] cannot be combined: put the service settings in the compose file")
    for svc, n in cfg["replicas"].items():
        if svc not in REPLICA_SERVICES or not isinstance(n, int) or isinstance(n, bool) or n < 1:
            problems.append(f"replicas: want {{service = count >= 1}} for services in {REPLICA_SERVICES}, "
                            f"got {svc} = {n!r}")
    if f:
        if set(f) != FAULT_KEYS:
            problems.append(f"fault needs exactly the keys {sorted(FAULT_KEYS)}")
        elif f["action"] not in FAULT_ACTIONS:
            problems.append(f"fault.action must be one of {FAULT_ACTIONS}")
    if problems:
        raise ValueError("bad experiment config: " + "; ".join(problems))
