# AWS deployment (Learner Lab)

Terraform for running the system on AWS (#32). Local development stays on docker compose.

```
                  internet
                     |
        public ALB :80 ------------------> order-api x N   (ECS Fargate)
                                                |
        internal ALB :8082 <--------------------+
                     |
                     +-------------------> inventory x M   (ECS Fargate)
                                                                worker x K (ECS Fargate, no ALB: consumes the queue)
                                                |                    |
        data host (one EC2, docker compose) <---+--------------------+
          redis, rabbitmq, postgres, prometheus, grafana, exporters, cadvisor
                     ^
                     |  seed, reconcile, queues, metrics, [fault]
        load generator (one EC2): experiment harness + Locust --> public ALB
```

- **Order API, Inventory, Worker** run on ECS Fargate, one ECS service each. The replica counts
  (`order_api_count`, `inventory_count`, `worker_count`) are the knob for the horizontal-scaling
  experiment; the ALBs pick up new replicas by themselves.
- **Storage and monitoring** run on one EC2 instance from the same `docker-compose.yml` and `infra/`
  as locally, plus [compose.aws.yml](compose.aws.yml) (Redis `maxmemory`, restart after the
  instance restarts). One Redis, as in R1–R3 of `design_docs/design-decisions.md`.
- Learner Lab cannot create IAM roles: tasks use `LabRole`. SSH uses an existing key pair. Everything
  sits in the default VPC.
- As in album-store, `terraform apply` also builds the three images on this machine (Docker provider)
  and pushes them to ECR; ECS pins each image by digest, so changed code rolls out on the next apply.
- **Load generator** ([loadgen.tf](loadgen.tf)): one EC2 instance in the VPC that runs the experiment
  harness and Locust, so client latency has no internet in it. It reaches the data host's storage
  ports, which are not public, and reads ECS through `LabInstanceProfile`. `loadgen_count = 0`
  leaves it out; `loadgen_instance_type` (default `c5.large`) sets its size.

## Deploy

Once per machine: `aws`, `terraform`, `docker` (running). Windows: run the commands from Git Bash.

1. Start the Learner Lab session. Under **AWS Details → AWS CLI**, copy the block into
   `~/.aws/credentials`. It expires with the session; copy it again next time.
2. SSH key for the data host (smoke test, `sync.sh`). Learner Lab creates the `vockey` key pair
   only in us-east-1: there, download its PEM under **AWS Details** as `~/.ssh/labsuser.pem`
   (`chmod 400` it on macOS/Linux). In us-west-2, use a key pair of your own, in
   `deploy/aws/terraform.tfvars` (git-ignored):

   ```hcl
   key_name     = "my-key"
   ssh_key_path = "D:/path/my-key.pem"
   ```
3. Deploy. Shows the plan and asks before applying; returns once the replicas pass their health
   checks (first time about 5–10 minutes):

   ```bash
   terraform -chdir=deploy/aws init      # once
   terraform -chdir=deploy/aws apply
   ```

4. Check the whole path:

   ```bash
   python scripts/smoke.py --aws
   ```

   The outputs (`terraform -chdir=deploy/aws output`) give the public `api_url`, the data host IP,
   and Grafana / Prometheus / RabbitMQ UI addresses. Those are open only to the IP you last applied
   from (looked up on every apply).

## Run an experiment

From this machine, with the deployment up (steps above):

```bash
python deploy/aws/experiment.py experiments/smoke.toml --repeats 1    # check that it all works
python deploy/aws/experiment.py experiments/a.toml experiments/b.toml  # several, in order
```

For each config, [experiment.py](experiment.py):

1. applies its `[services]` (order-api, inventory, worker) and `[replicas]` with Terraform. A service
   the config leaves out gets the defaults, so a run is set up by its own config only. It applies only
   when the plan deletes or replaces nothing but task definitions, images and the load generator
   (it keeps nothing; a changed `loadgen.sh` replaces it); otherwise it stops so you can review the plan. A changed setting rolls the replicas: about 2–4 minutes.
2. copies `harness/`, `scripts/` and `experiments/` to the load generator and installs the Python
   packages (once per call), plus the SSH key, so `[fault]` can stop a service on the data host.
3. runs `harness/run_experiment.py` there with `HARNESS_TARGET=aws` ([harness/aws.py](../../harness/aws.py)),
   against the public ALB, and prints its log here. The run does not depend on this connection: it
   reconnects when the connection drops, and after Ctrl+C prints how to follow, stop or fetch the run.
4. copies `results/<name>/<UTC time>/` back into `results/` here. Same files as locally; `meta.json`
   also records each ECS service's task definition, image, settings and replica counts.

What is different from a local run:

| | Locally | On AWS |
|---|---|---|
| `[services]` | docker compose override, restored at the end | Terraform, before the run; stays until the next config |
| `[replicas]` | not allowed (one of each) | ECS replica counts |
| `[fault]` | any compose service | data host services only (redis, rabbitmq, postgres, ...), not the ECS services |
| Order API and Inventory metrics | Prometheus scrapes the containers | the harness writes the replicas' addresses from ECS to `/opt/flashsale/prom-targets/` on the data host every 15 s ([prometheus.aws.yml](../../infra/prometheus/prometheus.aws.yml)) |
| extra in `metrics.csv` | | `container_cpu_cores_by_name` and `container_memory_bytes_by_name` (cAdvisor, data host), `replicas_up_by_job` |
| extra in `summary.csv` | | `dns_drops`: lookups the VPC resolver dropped during the load; not 0 = the client stalled and the run is not reliable (the load generator resolves through a local cache, [loadgen.sh](loadgen.sh), so it should stay 0) |

The harness checks before it starts that ECS runs exactly what the config says (settings, replica
counts, no rollout in progress) and stops otherwise, so `config.toml` always describes what ran.

On the load generator by hand (`terraform -chdir=deploy/aws output -raw loadgen_ssh`): the files are in
`~/flashsale`, each run's log in `~/flashsale/runs/`. Grafana shows the replicas only while the target
files are current; outside an experiment, write them with the variables `experiment.py` sets
(`HARNESS_TARGET`, `AWS_REGION`, `ECS_CLUSTER`, `DATA_HOST`, `DATA_SSH_KEY`) and
`/opt/loadgen/venv/bin/python harness/aws.py targets`.

## Change something

| What | How |
|------|-----|
| Go code | `terraform -chdir=deploy/aws apply` again: rebuilds, pushes, rolls the replicas |
| Replicas | `terraform -chdir=deploy/aws apply -var order_api_count=4` |
| A service setting | `-var 'inventory_env={INVENTORY_STRATEGY="db-lock"}'` (also `order_api_env`, `worker_env`) |
| `docker-compose.yml`, `infra/`, `compose.aws.yml` | `deploy/aws/sync.sh`: copies them to the data host and restarts what changed; its data stays. (Terraform puts them there only at first boot.) |

Logs of the Go services: CloudWatch Logs group `/ecs/flashsale`. On the data host:
`terraform -chdir=deploy/aws output -raw ssh` gives the command, then `cd /opt/flashsale && docker compose ps`
(first boot log: `/var/log/cloud-init-output.log`).

## Stop paying

```bash
terraform -chdir=deploy/aws destroy   # everything, including ECR images and the data host's data
```

Between sessions without losing the data: set the three counts to 0 (Fargate is billed while tasks
run; Learner Lab stops the EC2 instance by itself when the session ends, and the containers come
back when it starts). The data host's public IP changes after a restart; run
`terraform -chdir=deploy/aws refresh` before `smoke.py --aws` or `sync.sh`.

Terraform state is local (`deploy/aws/terraform.tfstate`, git-ignored): whoever deployed is the one
who updates and destroys.

## Not done yet

- `[fault]` on the ECS services (stopping or killing an Order API, Inventory or Worker replica).
- More than one load generator: one instance keeps about `processes` x `max_in_flight` requests in flight.
