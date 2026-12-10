"""Smoke test: one order through the whole path, Order API -> Inventory ->
RabbitMQ -> Worker -> Postgres, on local compose or on the AWS deployment (#32).

  python scripts/smoke.py          # local compose (make up first)
  python scripts/smoke.py --aws    # AWS: addresses from `terraform output` in deploy/aws
  python scripts/smoke.py --api http://<alb> --ssh ec2-user@<data host ip> --key <private key>

It leaves existing data alone: every run seeds its own sku (stock 1) and uses
new user ids, so it can run right after a deploy or right before an
experiment. Unlike scripts/e2e.sh (#14) it does not reset anything or stop
services. Seeding and the Redis / Postgres checks go through
`docker compose exec` where the stack runs (over ssh on AWS).

Standard library only. Exits 1 if a check fails, 2 if it cannot start.
"""

import argparse
import json
import secrets
import shlex
import subprocess
import sys
import time
import urllib.error
import urllib.request
import uuid
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
TF_DIR = ROOT / "deploy" / "aws"
REMOTE_DIR = "/opt/flashsale"  # where the data host keeps the compose files (deploy/aws/data-host.sh.tftpl)


class Stack:
    """Runs a command in one of the stack's containers: here, or on the data host over ssh."""

    def __init__(self, ssh=None, key=None):
        self.ssh, self.key = ssh, key

    def exec(self, service, *cmd):
        argv = ["docker", "compose", "exec", "-T", service, *cmd]
        cwd = ROOT
        if self.ssh:
            argv = ["ssh", "-o", "BatchMode=yes", "-o", "StrictHostKeyChecking=accept-new",
                    "-o", "ConnectTimeout=10", *(["-i", str(self.key)] if self.key else []),
                    self.ssh, f"cd {REMOTE_DIR} && {shlex.join(argv)}"]
            cwd = None
        r = subprocess.run(argv, cwd=cwd, capture_output=True, text=True, timeout=60)
        if r.returncode != 0:
            raise RuntimeError(f"`{' '.join(cmd)}` in {service} failed: {r.stderr.strip() or r.stdout.strip()}")
        return r.stdout.strip()

    def redis(self, *args):
        return self.exec("redis", "redis-cli", *args)

    def sql(self, query):
        return self.exec("postgres", "psql", "-U", "postgres", "-d", "orders", "-tAc", query)


def http(method, url, body=None, headers=None, timeout=10):
    """-> (status, headers, JSON body or {}). Raises only when nothing answered."""
    data = json.dumps(body).encode() if body is not None else None
    req = urllib.request.Request(url, data=data, method=method,
                                 headers={"Content-Type": "application/json", **(headers or {})})
    try:
        with urllib.request.urlopen(req, timeout=timeout) as resp:
            return resp.status, resp.headers, _json(resp.read())
    except urllib.error.HTTPError as e:
        return e.code, e.headers, _json(e.read())


def _json(raw):
    try:
        out = json.loads(raw)
        return out if isinstance(out, dict) else {}
    except ValueError:
        return {}


def wait_healthy(api, seconds):
    """Behind the ALB, /healthz answers 502/503 until a replica passes its health check."""
    deadline = time.time() + seconds
    while True:
        try:
            if http("GET", f"{api}/healthz", timeout=5)[0] == 200:
                return True
        except OSError:
            pass
        if time.time() > deadline:
            return False
        time.sleep(2)


def wait_status(api, order_id, want, seconds):
    deadline = time.time() + seconds
    status = None
    while time.time() < deadline:
        status = http("GET", f"{api}/orders/{order_id}")[2].get("status")
        if status == want:
            break
        time.sleep(0.5)
    return status


def terraform_outputs():
    try:
        r = subprocess.run(["terraform", f"-chdir={TF_DIR}", "output", "-json"],
                           capture_output=True, text=True, timeout=60)
    except FileNotFoundError:
        sys.exit("smoke: terraform not found")
    out = json.loads(r.stdout or "{}") if r.returncode == 0 else {}
    if "api_url" not in out:
        sys.exit(f"smoke: no deployment in {TF_DIR} (terraform -chdir=deploy/aws apply first): {r.stderr.strip()}")
    return {k: v["value"] for k, v in out.items()}


class Report:
    def __init__(self):
        self.passed = self.failed = 0

    def check(self, got, want, what):
        if got == want:
            self.passed += 1
            print(f"  PASS  {what} ({got})")
        else:
            self.failed += 1
            print(f"  FAIL  {what}: got {got!r}, want {want!r}")
        return got == want


def main():
    ap = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    ap.add_argument("--aws", action="store_true", help="target the deployment in deploy/aws (terraform output)")
    ap.add_argument("--api", default="http://localhost:8081", help="Order API base URL")
    ap.add_argument("--ssh", help="user@host of the data host; without it, docker compose runs here")
    ap.add_argument("--key", type=Path, help="SSH private key (default with --aws: the one Terraform made, output ssh_key_path)")
    ap.add_argument("--wait", type=float, default=90, help="seconds to wait for /healthz (default 90)")
    ap.add_argument("--confirm-timeout", type=float, default=20,
                    help="seconds to wait for the Worker to confirm the order (default 20)")
    args = ap.parse_args()

    api, ssh, key = args.api, args.ssh, args.key
    if args.aws:
        out = terraform_outputs()
        api, ssh = out["api_url"], ssh or f"ec2-user@{out['data_host_public_ip']}"
        key = key or Path(out["ssh_key_path"])
    if key and not key.is_file():
        sys.exit(f"smoke: no SSH key at {key} (pass --key)")
    api = api.rstrip("/")
    stack = Stack(ssh, key)

    if not wait_healthy(api, args.wait):
        print(f"smoke: {api}/healthz did not answer 200 within {args.wait:.0f} s")
        return 2

    run = f"{int(time.time())}-{secrets.token_hex(3)}"
    sku, buyer, other = f"smoke-{run}", f"smoke-{run}-a", f"smoke-{run}-b"
    print(f"== smoke test: {api}, sku {sku} (stock 1)")
    try:
        if stack.redis("SET", f"stock:{sku}", "1") != "OK":
            raise RuntimeError("SET did not answer OK")
    except (RuntimeError, OSError, subprocess.SubprocessError) as e:
        print(f"smoke: cannot seed through {'ssh ' + ssh if ssh else 'local docker compose'}: {e}")
        return 2

    def order(n, sku_id, user_id):
        return http("POST", f"{api}/orders", {"sku_id": sku_id, "user_id": user_id},
                    {"Idempotency-Key": f"smoke-{run}-{n}"})

    rep = Report()
    code, hdr, body = order(1, sku, buyer)
    order_id = body.get("order_id", "")
    if not rep.check(code, 202, "order accepted"):
        print(f"        body: {body}")
    try:
        uuid.UUID(order_id)  # it goes into SQL below
    except ValueError:
        rep.check(order_id, "<a UUID>", "order_id in the answer")
        print(f"== {rep.passed} passed, {rep.failed} failed")
        return 1
    rep.check(hdr.get("Idempotent-Replayed"), None, "first answer not marked replayed")

    # Behind the ALB the retry may reach another Order API replica: the
    # idempotency record is in the shared Redis, so it must still match.
    code, hdr, body = order(1, sku, buyer)
    rep.check(code, 202, "retry with the same Idempotency-Key accepted")
    rep.check(body.get("order_id"), order_id, "retry gets the same order_id")
    rep.check(hdr.get("Idempotent-Replayed"), "true", "retry marked Idempotent-Replayed")

    code, _, body = order(2, sku, other)
    rep.check((code, body.get("error_code")), (409, "SOLD_OUT"), "another buyer: sold out")
    code, _, body = order(3, sku, buyer)
    rep.check((code, body.get("error_code")), (409, "LIMIT_EXCEEDED"), "same buyer, new key: limit 1")
    code, _, body = order(4, f"smoke-{run}-missing", buyer)
    rep.check((code, body.get("error_code")), (404, "SKU_NOT_FOUND"), "unknown sku")

    status = wait_status(api, order_id, "confirmed", args.confirm_timeout)
    rep.check(status, "confirmed", "Worker confirmed the order (GET /orders/{id})")
    try:
        rep.check(stack.sql(f"SELECT count(*) FROM orders WHERE order_id = '{order_id}' AND sku_id = '{sku}'"),
                  "1", "one row in Postgres")
        rep.check(stack.redis("GET", f"stock:{sku}"), "0", "stock deducted once")
    except (RuntimeError, OSError, subprocess.SubprocessError) as e:
        rep.check(str(e), "", "read Postgres and Redis")

    print(f"== {rep.passed} passed, {rep.failed} failed")
    return 0 if rep.failed == 0 else 1


if __name__ == "__main__":
    sys.exit(main())
