"""Run experiment configurations on the AWS deployment, from this machine.

  python deploy/aws/experiment.py experiments/smoke.toml [more.toml ...] [--repeats 1]

For each configuration, in order:
  1. Terraform applies the config: [services] of order-api, inventory and worker
     become order_api_env / inventory_env / worker_env, [replicas] the counts.
     A service the config leaves out gets the defaults (ecs.tf, variables.tf),
     so every run is set up by its own config only. The plan is applied only
     when it deletes or replaces nothing but task definitions, images and the
     load generator; otherwise this stops, so that you review it (terraform
     apply by hand).
  2. Copies harness/, scripts/ and experiments/ to the load generator
     (loadgen.tf) and installs the Python packages there; once per call.
  3. Runs harness/run_experiment.py there with HARNESS_TARGET=aws
     (harness/aws.py) and prints its log here. The run does not depend on
     this connection: if it drops, this script reconnects; after Ctrl+C the run
     goes on and this prints how to follow, stop or fetch it.
  4. Copies results/<name>/<UTC time>/ back into results/ here.

Stops at the first configuration whose run fails.

Needs on this machine: terraform, docker (running: Terraform builds the images),
ssh, the Learner Lab credentials in ~/.aws/credentials, and a deployment made
with `terraform -chdir=deploy/aws apply` (deploy/aws/README.md).
"""

import argparse
import io
import json
import re
import shlex
import subprocess
import sys
import tarfile
import tempfile
import time
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
TF_DIR = ROOT / "deploy" / "aws"
sys.path.insert(0, str(ROOT / "harness"))

import expconfig  # noqa: E402

REMOTE = "flashsale"  # ~ec2-user/flashsale on the load generator
VENV_PYTHON = "/opt/loadgen/venv/bin/python"  # made at first boot (loadgen.sh)
SYNCED = ("harness", "scripts", "experiments")
DATA_KEY = "~/.ssh/data_host.pem"  # on the load generator: for [fault] on the data host

# Terraform variables per ECS service: (environment, replica count).
SERVICE_VARS = {
    "order-api": ("order_api_env", "order_api_count"),
    "inventory": ("inventory_env", "inventory_count"),
    "worker": ("worker_env", "worker_count"),
}
# What a plan may delete or replace without a review: a changed setting
# replaces a task definition, changed Go code replaces the images.
REPLACEABLE = {"aws_ecs_task_definition", "docker_image", "docker_registry_image"}
# ... and the load generator, which keeps nothing (results are copied back
# after every run): a changed loadgen.sh replaces the instance, and a new public
# IP (new instance, Learner Lab restart) replaces the ALB rule that names it.
REPLACEABLE_ADDRESSES = ("aws_instance.loadgen[", "aws_vpc_security_group_ingress_rule.alb_public_from_loadgen[")


def log(msg):
    print(f"[aws] {msg}", flush=True)


# ---- Terraform ---------------------------------------------------------------

def terraform(*args, capture=False):
    r = subprocess.run(["terraform", f"-chdir={TF_DIR}", *args], text=True, capture_output=capture)
    if r.returncode != 0:
        sys.exit(f"terraform {args[0]} failed" + (f":\n{r.stderr}" if capture else ""))
    return r.stdout


def tf_vars(cfg):
    """Terraform variables for one config."""
    other = sorted(set(cfg["services"]) - set(SERVICE_VARS))
    if other:
        sys.exit(f"[services] {', '.join(other)}: on AWS only {', '.join(SERVICE_VARS)} can be set")
    out = {}
    for svc, (env_var, count_var) in SERVICE_VARS.items():
        out[env_var] = {k: str(v) for k, v in cfg["services"].get(svc, {}).items()}
        if svc in cfg["replicas"]:
            out[count_var] = cfg["replicas"][svc]
    return out


def deploy(cfg, tmp):
    """Plan and apply the config's settings; returns `terraform output`."""
    tfvars = tf_vars(cfg)
    var_file, plan = tmp / "experiment.tfvars.json", tmp / "tfplan"
    var_file.write_text(json.dumps(tfvars, indent=2))
    log(f"terraform plan with {json.dumps(tfvars)}")
    terraform("plan", "-input=false", f"-var-file={var_file}", f"-out={plan}")
    changes = json.loads(terraform("show", "-json", str(plan), capture=True)).get("resource_changes", [])
    risky = [f"{c['address']} ({'/'.join(c['change']['actions'])})" for c in changes
             if "delete" in c["change"]["actions"] and c["type"] not in REPLACEABLE
             and not c["address"].startswith(REPLACEABLE_ADDRESSES)]
    if risky:
        sys.exit("the plan deletes or replaces more than task definitions, images and the load generator:\n  "
                 + "\n  ".join(risky)
                 + "\nReview it and apply it yourself (terraform -chdir=deploy/aws apply), then run this again. "
                   f"Settings of this config: {json.dumps(tfvars)}")
    log("terraform apply (returns once the replicas pass their health checks)")
    terraform("apply", "-input=false", str(plan))
    return {k: v["value"] for k, v in json.loads(terraform("output", "-json", capture=True)).items()}


# ---- load generator ----------------------------------------------------------

class Loadgen:
    def __init__(self, ip, key):
        self.ip, self.key = ip, key

    def argv(self, cmd):
        return ["ssh", "-i", self.key, "-o", "BatchMode=yes", "-o", "StrictHostKeyChecking=accept-new",
                "-o", "ConnectTimeout=15", "-o", "ServerAliveInterval=30", f"ec2-user@{self.ip}", cmd]

    def run(self, cmd, input=None, check=True):
        """Runs cmd there; returns (exit code, stdout as text)."""
        r = subprocess.run(self.argv(cmd), input=input, capture_output=True)
        if check and r.returncode != 0:
            sys.exit(f"on the load generator, `{cmd}` failed:\n{r.stderr.decode(errors='replace')}")
        return r.returncode, r.stdout.decode(errors="replace")


def pack(configs):
    """harness/, scripts/, experiments/ and the configs, as a .tar.gz."""
    def skip(info):
        return None if "__pycache__" in info.name else info
    buf = io.BytesIO()
    with tarfile.open(fileobj=buf, mode="w:gz") as tar:
        for d in SYNCED:
            tar.add(ROOT / d, arcname=d, filter=skip)
        for c in configs:
            if c.parts[0] not in SYNCED:
                tar.add(ROOT / c, arcname=c.as_posix())
    return buf.getvalue()


def sync(lg, configs, ssh_key):
    log(f"copying {', '.join(SYNCED)} to the load generator {lg.ip}")
    lg.run("cloud-init status --wait > /dev/null")  # a new instance may still be installing Python
    lg.run(f"mkdir -p {REMOTE} && cd {REMOTE} && rm -rf {' '.join(SYNCED)} && tar -xzf -", input=pack(configs))
    lg.run(f"umask 077 && cat > {DATA_KEY}", input=Path(ssh_key).read_bytes())
    log("installing the Python packages there")
    lg.run(f"{VENV_PYTHON} -m pip install -q -r {REMOTE}/scripts/requirements.txt boto3")


def git_state():
    def out(*args):
        return subprocess.run(["git", *args], cwd=ROOT, capture_output=True, text=True).stdout.strip()
    return out("rev-parse", "HEAD") or "unknown", "1" if out("status", "--porcelain") else "0"


def start_run(lg, config, outputs, repeats):
    """Starts the harness in the background there; returns the run id."""
    ip = outputs["data_host_private_ip"]
    commit, dirty = git_state()
    env = {
        "HARNESS_TARGET": "aws",
        "AWS_REGION": outputs["region"], "AWS_DEFAULT_REGION": outputs["region"],
        "ECS_CLUSTER": outputs["ecs_cluster"],
        "DATA_HOST": ip, "DATA_SSH_KEY": DATA_KEY,
        "REDIS_URL": f"redis://{ip}:6379/0",
        "POSTGRES_DSN": f"postgresql://postgres:postgres@{ip}:5432/orders",
        "RABBITMQ_API": f"http://{ip}:15672",
        "PROMETHEUS_URL": f"http://{ip}:9090",
        "GIT_COMMIT": commit, "GIT_DIRTY": dirty,
    }
    args = [config.as_posix(), "--host", outputs["api_url"]] + (["--repeats", str(repeats)] if repeats else [])
    run_id = time.strftime("%Y%m%dT%H%M%S")
    inner = (" ".join(f"{k}={shlex.quote(v)}" for k, v in env.items())
             + f" {VENV_PYTHON} harness/run_experiment.py {shlex.join(args)}; echo $? > runs/{run_id}.exit")
    # setsid + nohup: the run survives this ssh session ending.
    lg.run(f"cd {REMOTE} && mkdir -p runs && ulimit -n 65536 && "
           f"(setsid nohup bash -c {shlex.quote(inner)} > runs/{run_id}.log 2>&1 < /dev/null & "
           f"echo $! > runs/{run_id}.pid)")
    return run_id


def follow(lg, run_id):
    """Prints the run's log until it ends; returns (exit code, results directory or None)."""
    offset, results, head = 0, None, b""
    while True:
        p = subprocess.Popen(lg.argv(f"cd {REMOTE} && tail -c +{offset + 1} -F --pid=$(cat runs/{run_id}.pid) "
                                     f"runs/{run_id}.log 2>/dev/null"), stdout=subprocess.PIPE)
        for chunk in iter(lambda: p.stdout.read1(65536), b""):
            sys.stdout.buffer.write(chunk)
            sys.stdout.flush()
            offset += len(chunk)
            if results is None:  # run_experiment.py names it in one of its first lines
                head += chunk
                m = re.search(rb"-> (results/\S+)", head)
                if m:
                    results = m.group(1).decode()
        p.wait()
        code, out = lg.run(f"cat {REMOTE}/runs/{run_id}.exit 2>/dev/null", check=False)
        if code == 0 and out.strip():
            return int(out.strip()), results
        log("lost the connection to the load generator; reconnecting in 10 s (the run goes on there)")
        time.sleep(10)


def fetch(lg, results):
    log(f"copying {results} back")
    p = subprocess.Popen(lg.argv(f"cd {REMOTE} && tar -czf - {shlex.quote(results)}"), stdout=subprocess.PIPE)
    with tarfile.open(fileobj=p.stdout, mode="r|gz") as tar:
        try:
            tar.extractall(ROOT, filter="data")
        except TypeError:  # Python without extraction filters (before 3.11.4)
            tar.extractall(ROOT)
    if p.wait() != 0:
        sys.exit(f"copying {results} back failed; it is still on the load generator under ~/{REMOTE}/")


# ---- main --------------------------------------------------------------------

def relative_config(path):
    p = Path(path).resolve()
    try:
        rel = p.relative_to(ROOT)
    except ValueError:
        sys.exit(f"{path}: put the config inside the repository (e.g. experiments/), so it is copied along")
    expconfig.load(p)  # stop on a bad config before anything is deployed
    return rel


def main():
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("configs", nargs="+", help="experiments/<name>.toml, run in this order")
    ap.add_argument("--repeats", type=int, help="override each config's repeats (e.g. 1 for a quick try)")
    args = ap.parse_args()
    configs = [relative_config(c) for c in args.configs]

    lg = None
    with tempfile.TemporaryDirectory() as tmp:
        for i, config in enumerate(configs, 1):
            log(f"=== {i}/{len(configs)}: {config.as_posix()}")
            outputs = deploy(expconfig.load(ROOT / config), Path(tmp))
            if not outputs.get("loadgen_public_ip"):
                sys.exit("the load generator has no public IP. Learner Lab stops the instances when a session "
                         "ends; start them, then run this again:\n  aws ec2 start-instances --region "
                         f"{outputs.get('region', 'us-west-2')} --instance-ids <data host> <load generator>\n"
                         "(their ids: terraform -chdir=deploy/aws state show aws_instance.data / 'aws_instance.loadgen[0]'). "
                         "With loadgen_count = 0 there is no load generator at all.")
            if lg is None or lg.ip != outputs["loadgen_public_ip"]:
                lg = Loadgen(outputs["loadgen_public_ip"], outputs["ssh_key_path"])
                sync(lg, configs, outputs["ssh_key_path"])
            run_id = start_run(lg, config, outputs, args.repeats)
            log(f"run {run_id} started on the load generator")
            try:
                code, results = follow(lg, run_id)
            except KeyboardInterrupt:
                ssh = f"ssh -i {lg.key} ec2-user@{lg.ip}"
                sys.exit(f"\nThe run goes on on the load generator. Follow it: {ssh} tail -f {REMOTE}/runs/{run_id}.log\n"
                         f"Stop it: {ssh} 'kill $(cat {REMOTE}/runs/{run_id}.pid)'\n"
                         f"Its results stay in ~/{REMOTE}/results/ there.")
            if results:
                fetch(lg, results)
            if code != 0:
                sys.exit(f"{config.as_posix()}: the run failed (exit code {code}); log above"
                         + (f", partial results in {results}" if results else ""))
            log(f"done: {results}/summary.csv")


if __name__ == "__main__":
    main()
