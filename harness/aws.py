"""Run the experiment harness against the AWS deployment (deploy/aws).

On AWS the harness runs on the load generator (deploy/aws/loadgen.tf), started
by deploy/aws/experiment.py, which sets HARNESS_TARGET=aws and the variables
below. Run locally (docker compose), the harness uses nothing in this module.

What is different on AWS, and where it is handled:
  Redis, Postgres, RabbitMQ API, Prometheus
      the same code as locally, at the data host's private address
      (REDIS_URL, POSTGRES_DSN, RABBITMQ_API, PROMETHEUS_URL)
  [services] and [replicas] of order-api, inventory and worker
      deploy/aws/experiment.py applies them with Terraform before the harness
      starts. check() compares the running ECS services with the config and
      the harness stops on any difference, so config.toml always describes
      what ran.
  [fault] on a data host service (redis, rabbitmq, postgres, ...)
      `docker compose` on the data host over ssh (compose())
  Prometheus scraping the ECS replicas
      their addresses come from ECS and are written to the data host
      (TargetRefresher; infra/prometheus/prometheus.aws.yml reads them)

Environment (set by deploy/aws/experiment.py):
  HARNESS_TARGET=aws
  AWS_REGION, AWS_DEFAULT_REGION   region of the deployment
  ECS_CLUSTER                      cluster of the three services
  DATA_HOST                        private IP of the data host
  DATA_SSH_KEY                     private key for ec2-user@DATA_HOST
  Credentials: the load generator's instance profile (LabInstanceProfile).

By hand on the load generator, with the same variables:
  python harness/aws.py state      # replicas and settings as ECS runs them
  python harness/aws.py targets    # write the Prometheus target files once
"""

import json
import os
import shlex
import subprocess
import sys
import threading
import time
import urllib.request

ENABLED = os.getenv("HARNESS_TARGET") == "aws"

# The services on ECS and the port each serves /metrics on.
GO_SERVICES = {"order-api": 8081, "inventory": 8082, "worker": 8083}

CLUSTER = os.getenv("ECS_CLUSTER", "flashsale")
DATA_HOST = os.getenv("DATA_HOST", "")
DATA_SSH_KEY = os.path.expanduser(os.getenv("DATA_SSH_KEY", "~/.ssh/data_host.pem"))
REMOTE_DIR = "/opt/flashsale"  # compose files on the data host (deploy/aws/data-host.sh.tftpl)

# Exported next to export_metrics.DEFAULT_QUERIES on AWS only: cAdvisor and
# the file-discovered replicas exist only there (deploy/aws/compose.aws.yml).
EXTRA_QUERIES = {
    # CPU cores and memory of each container on the data host
    "container_cpu_cores_by_name": 'sum by (name) (rate(container_cpu_usage_seconds_total{name!=""}[15s]))',
    "container_memory_bytes_by_name": 'sum by (name) (container_memory_working_set_bytes{name!=""})',
    # replicas Prometheus could scrape, per service
    "replicas_up_by_job": 'sum by (job) (up{job=~"order-api|inventory|worker"})',
}


# ---- ECS ---------------------------------------------------------------------

_client = None


def ecs():
    global _client
    if _client is None:
        import boto3  # installed on the load generator only (deploy/aws/experiment.py)
        _client = boto3.client("ecs")
    return _client


def state():
    """How ECS runs each service now:
    {service: {desired, running, pending, deployments, task_definition, image, cpu, memory, env}}.
    deployments > 1 means a rollout is still in progress."""
    resp = ecs().describe_services(cluster=CLUSTER, services=list(GO_SERVICES))
    if resp.get("failures"):
        raise RuntimeError(f"ECS cluster {CLUSTER}: {resp['failures']}")
    out = {}
    for s in resp["services"]:
        td = ecs().describe_task_definition(taskDefinition=s["taskDefinition"])["taskDefinition"]
        c = td["containerDefinitions"][0]
        out[s["serviceName"]] = {
            "desired": s["desiredCount"],
            "running": s["runningCount"],
            "pending": s["pendingCount"],
            "deployments": len(s["deployments"]),
            "task_definition": s["taskDefinition"],
            "image": c["image"],
            "cpu": td.get("cpu"),
            "memory": td.get("memory"),
            "env": {e["name"]: e["value"] for e in c.get("environment", [])},
        }
    return out


def inventory_strategy(st):
    """INVENTORY_STRATEGY of the running Inventory service (st = state())."""
    return st["inventory"]["env"].get("INVENTORY_STRATEGY", "lua")


def check(cfg, st):
    """What in the running deployment differs from the config; [] = it matches.
    st = state()."""
    problems = []
    for svc, env in cfg["services"].items():
        if svc not in GO_SERVICES:
            problems.append(f"[services] {svc}: on AWS only {', '.join(GO_SERVICES)} can be set; "
                            f"the data host's services keep their docker-compose.yml settings")
            continue
        have = st[svc]["env"]
        for k, v in env.items():
            if have.get(k) != str(v):
                problems.append(f"{svc}: {k} is {have.get(k)!r} on ECS, the config says {str(v)!r}")
    for svc, n in cfg["replicas"].items():
        if st[svc]["desired"] != n:
            problems.append(f"{svc}: {st[svc]['desired']} replicas on ECS, the config says {n}")
    for svc, s in st.items():
        if s["desired"] < 1:
            problems.append(f"{svc}: 0 replicas")
        elif s["running"] != s["desired"] or s["deployments"] > 1:
            problems.append(f"{svc}: {s['running']} of {s['desired']} replicas running, "
                            f"{s['deployments']} deployments (a rollout is still in progress)")
    f = cfg["fault"]
    if f and f["service"] in GO_SERVICES:
        problems.append(f"[fault] {f['service']}: on AWS only the data host's services can be "
                        f"stopped or killed, not the ECS services")
    return problems


def task_addresses(svc):
    """Private IPs of the running replicas of one service."""
    arns = []
    for page in ecs().get_paginator("list_tasks").paginate(cluster=CLUSTER, serviceName=svc,
                                                           desiredStatus="RUNNING"):
        arns += page["taskArns"]
    ips = []
    for i in range(0, len(arns), 100):  # describe_tasks takes at most 100
        for t in ecs().describe_tasks(cluster=CLUSTER, tasks=arns[i:i + 100])["tasks"]:
            if t["lastStatus"] != "RUNNING":
                continue
            for a in t.get("attachments", []):
                ips += [d["value"] for d in a.get("details", []) if d["name"] == "privateIPv4Address"]
    return sorted(ips)


# ---- load generator ------------------------------------------------------------

def dns_drops():
    """Packets to link-local services (the VPC DNS resolver, instance metadata)
    that this instance's network interface dropped for going past the 1024/s
    allowance (ENA counter linklocal_allowance_exceeded). Read before and after
    the load: a dropped DNS lookup blocks a whole Locust process for seconds
    (deploy/aws/loadgen.sh). None when it cannot be read."""
    try:
        route = subprocess.run(["ip", "-o", "route", "show", "default"], capture_output=True, text=True,
                               timeout=5, check=True).stdout.split()
        dev = route[route.index("dev") + 1]
        stats = subprocess.run(["ethtool", "-S", dev], capture_output=True, text=True, timeout=5,
                               check=True).stdout
    except (OSError, subprocess.SubprocessError, ValueError, IndexError):
        return None
    for line in stats.splitlines():
        name, _, value = line.strip().partition(":")
        if name == "linklocal_allowance_exceeded":
            return int(value)
    return None


# ---- data host ---------------------------------------------------------------

def data_host(cmd, input=None, capture=False, timeout=60):
    """Run a shell command in /opt/flashsale on the data host."""
    if not DATA_HOST:
        raise RuntimeError("DATA_HOST is not set (deploy/aws/experiment.py sets it)")
    argv = ["ssh", "-i", DATA_SSH_KEY, "-o", "BatchMode=yes", "-o", "StrictHostKeyChecking=accept-new",
            "-o", "ConnectTimeout=10", f"ec2-user@{DATA_HOST}", f"cd {REMOTE_DIR} && {cmd}"]
    return subprocess.run(argv, input=input, capture_output=capture, text=True, check=True, timeout=timeout)


def compose(args):
    """docker compose on the data host. Its .env adds compose.aws.yml, as for every
    compose command run there."""
    data_host(shlex.join(["docker", "compose", *args]), timeout=180)


# Writes each file under a temporary name first: Prometheus may reread a file
# at any moment and must not see it half written.
_WRITE_TARGETS = (
    "import json, os, sys\n"
    "for name, doc in json.load(sys.stdin).items():\n"
    "    with open(name + '.tmp', 'w') as f:\n"
    "        json.dump(doc, f)\n"
    "    os.replace(name + '.tmp', name)\n"
)


def targets():
    """Prometheus file_sd documents, one per service: {"<service>.json": [...]}."""
    return {f"{svc}.json": [{"targets": [f"{ip}:{port}" for ip in task_addresses(svc)]}]
            for svc, port in GO_SERVICES.items()}


def write_targets(docs):
    data_host(f"cd prom-targets && python3 -c {shlex.quote(_WRITE_TARGETS)}", input=json.dumps(docs))


class TargetRefresher(threading.Thread):
    """Keeps the Prometheus target files current while an experiment runs, so a
    replica that ECS starts in place of a failed one is scraped too."""

    def __init__(self, log, interval_s=15):
        super().__init__(daemon=True)
        self.log, self.interval_s = log, interval_s
        self.stopped = threading.Event()
        self.last = None

    def refresh(self):
        docs = targets()
        if docs != self.last:
            write_targets(docs)
            self.last = docs
            self.log("prometheus targets: " + ", ".join(
                f"{name[:-5]} x{len(doc[0]['targets'])}" for name, doc in docs.items()))
        return docs

    def run(self):
        while not self.stopped.wait(self.interval_s):
            try:
                self.refresh()
            except Exception as e:  # a missed refresh must not stop the run
                self.log(f"WARNING: could not refresh the Prometheus targets: {e}")

    def stop(self):
        self.stopped.set()


def wait_until_scraped(prometheus_url, docs, log, timeout_s=60):
    """Waits until Prometheus scrapes every replica in docs (= targets()):
    file_sd picks up a changed file within seconds, the first scrape follows."""
    want = {name[:-5]: len(doc[0]["targets"]) for name, doc in docs.items()}
    deadline = time.time() + timeout_s
    while True:
        with urllib.request.urlopen(prometheus_url + "/api/v1/targets?state=active", timeout=5) as resp:
            active = json.load(resp)["data"]["activeTargets"]
        up = {svc: sum(t["labels"]["job"] == svc and t["health"] == "up" for t in active) for svc in want}
        if up == want:
            return
        if time.time() > deadline:
            log(f"WARNING: Prometheus scrapes {up} replicas, ECS runs {want}; metrics of the missing ones will be empty")
            return
        time.sleep(3)


def meta():
    """What ran, for meta.json: the ECS services and the data host's containers."""
    try:
        containers = data_host("docker compose ps --format json", capture=True).stdout.strip()
    except Exception as e:
        containers = f"error: {e}"
    return {"ecs": state(), "data_host_containers": containers}


def main():
    cmd = sys.argv[1] if len(sys.argv) > 1 else ""
    if cmd == "state":
        print(json.dumps(state(), indent=2))
    elif cmd == "targets":
        docs = targets()
        write_targets(docs)
        print(json.dumps(docs, indent=2))
    else:
        sys.exit(__doc__)


if __name__ == "__main__":
    main()
