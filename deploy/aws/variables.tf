variable "region" {
  description = "Learner Lab allows us-east-1 and us-west-2."
  type        = string
  default     = "us-west-2"
}

variable "name" {
  description = "Prefix for every resource name."
  type        = string
  default     = "flashsale"
}

variable "admin_cidr" {
  description = "Who may reach SSH, Grafana, Prometheus and the RabbitMQ UI on the data host. Default: the public IP of the machine running terraform, looked up on every apply."
  type        = string
  default     = null
}

variable "public_cidrs" {
  description = "Who may reach the public ALB (the Order API). Open by default so classmates can load test it."
  type        = list(string)
  default     = ["0.0.0.0/0"]
}

# ---- SSH into the data host (smoke test, sync.sh) ----------------------------
# Learner Lab creates the vockey key pair only in us-east-1 (its PEM is under
# AWS Details). In us-west-2, set your own key pair in terraform.tfvars
# (git-ignored).

variable "key_name" {
  description = "EC2 key pair of the data host."
  type        = string
  default     = "vockey"
}

variable "ssh_key_path" {
  description = "Private key of key_name on this machine. Only passed on to the outputs, for scripts/smoke.py and sync.sh."
  type        = string
  default     = "~/.ssh/labsuser.pem"
}

# ---- data host ---------------------------------------------------------------

variable "data_instance_type" {
  description = "Runs Redis, RabbitMQ, Postgres, Prometheus and Grafana."
  type        = string
  default     = "t3.large"
}

variable "redis_maxmemory" {
  description = "Redis maxmemory on the data host. Without it, maxmemory-policy noeviction never applies. Leave room for Postgres and RabbitMQ on the same host."
  type        = string
  default     = "3gb"
}

# ---- load generator (loadgen.tf) ---------------------------------------------

variable "loadgen_count" {
  description = "1 = create the load generator that runs the experiment harness (deploy/aws/experiment.py); 0 = none."
  type        = number
  default     = 1
  validation {
    condition     = contains([0, 1], var.loadgen_count)
    error_message = "loadgen_count must be 0 or 1."
  }
}

variable "loadgen_instance_type" {
  description = "Runs Locust. Each Locust process uses one core (workload.processes in the experiment config)."
  type        = string
  default     = "c5.large"
}

variable "loadgen_instance_profile" {
  description = "Instance profile of the load generator: the harness reads the ECS services with it. Learner Lab provides LabInstanceProfile (LabRole)."
  type        = string
  default     = "LabInstanceProfile"
}

# ---- services on ECS ---------------------------------------------------------
# Replica counts are the knob for the horizontal-scaling experiment. Set all
# three to 0 to stop paying for Fargate between sessions without destroying.

variable "order_api_count" {
  type    = number
  default = 2
}

variable "inventory_count" {
  type    = number
  default = 1
}

variable "worker_count" {
  type    = number
  default = 1
}

variable "task_cpu" {
  description = "Fargate CPU units per task (1024 = 1 vCPU)."
  type        = number
  default     = 512
}

variable "task_memory" {
  description = "Fargate memory per task, MiB. Must be valid for task_cpu."
  type        = number
  default     = 1024
}

# Extra or overriding environment variables per service, e.g.
#   -var 'inventory_env={INVENTORY_STRATEGY="db-lock"}'
variable "order_api_env" {
  type    = map(string)
  default = {}
}

variable "inventory_env" {
  type    = map(string)
  default = {}
}

variable "worker_env" {
  type    = map(string)
  default = {}
}
