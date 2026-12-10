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
          redis, rabbitmq, postgres, prometheus, grafana, exporters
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

- Running the harness against AWS: a load generator inside the VPC (the storage ports are not
  public), `[services]` and `[fault]` through the ECS API for the Go services.
- Prometheus scraping the Fargate replicas (their IPs change; `prometheus.yml` still lists
  `order-api:8081` etc.).
