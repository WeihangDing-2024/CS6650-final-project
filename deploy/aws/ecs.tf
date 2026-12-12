# The three Go services on ECS Fargate, one ECS service each, so each one
# scales on its own (order_api_count, inventory_count, worker_count).
# Learner Lab cannot create IAM roles: tasks use the existing LabRole.

data "aws_iam_role" "lab" {
  name = "LabRole"
}

locals {
  ports = { order-api = 8081, inventory = 8082, worker = 8083 }

  data_ip      = aws_instance.data.private_ip
  redis_url    = "redis://${local.data_ip}:6379/0"
  amqp_url     = "amqp://guest:guest@${local.data_ip}:5672/"
  postgres_dsn = "postgres://postgres:postgres@${local.data_ip}:5432/orders"

  # Same variables and defaults as docker-compose.yml, plus the *_env overrides.
  env = {
    order-api = merge({
      REDIS_URL         = local.redis_url
      INVENTORY_URL     = "http://${aws_lb.internal.dns_name}:8082"
      INVENTORY_TIMEOUT = "2s" # agreed in #19, also the code default since #33
      RATE_LIMIT_MODE   = "local"
      RATE_LIMIT_RPS    = "1000" # local mode: per replica, so the cluster allows RPS x replicas
      RATE_LIMIT_BURST  = "2000"
    }, var.order_api_env)
    inventory = merge({
      REDIS_URL          = local.redis_url
      AMQP_URL           = local.amqp_url
      POSTGRES_DSN       = local.postgres_dsn
      INVENTORY_STRATEGY = "lua"
    }, var.inventory_env)
    worker = merge({
      AMQP_URL     = local.amqp_url
      POSTGRES_DSN = local.postgres_dsn
      REDIS_URL    = local.redis_url
    }, var.worker_env)
  }

  counts = {
    order-api = var.order_api_count
    inventory = var.inventory_count
    worker    = var.worker_count
  }

  target_groups = {
    order-api = aws_lb_target_group.svc["order-api"].arn
    inventory = aws_lb_target_group.svc["inventory"].arn
  }
}

resource "aws_ecs_cluster" "main" {
  name = var.name
}

resource "aws_cloudwatch_log_group" "svc" {
  name              = "/ecs/${var.name}"
  retention_in_days = 3
}

resource "aws_ecs_task_definition" "svc" {
  for_each                 = local.ports
  family                   = "${var.name}-${each.key}"
  requires_compatibilities = ["FARGATE"]
  network_mode             = "awsvpc"
  cpu                      = var.task_cpu
  memory                   = var.task_memory
  execution_role_arn       = data.aws_iam_role.lab.arn
  task_role_arn            = data.aws_iam_role.lab.arn

  runtime_platform {
    operating_system_family = "LINUX"
    cpu_architecture        = "X86_64"
  }

  container_definitions = jsonencode([{
    name         = each.key
    image        = "${aws_ecr_repository.svc[each.key].repository_url}@${docker_registry_image.svc[each.key].sha256_digest}"
    essential    = true
    portMappings = [{ containerPort = each.value, protocol = "tcp" }]
    environment  = [for k, v in local.env[each.key] : { name = k, value = v }]
    # Same check as docker-compose.yml. A task that exits (Inventory or the
    # Worker losing RabbitMQ) is replaced by ECS, like restart: on-failure.
    healthCheck = {
      command     = ["CMD-SHELL", "wget -qO- http://localhost:${each.value}/healthz || exit 1"]
      interval    = 10
      timeout     = 5
      retries     = 3
      startPeriod = 15
    }
    logConfiguration = {
      logDriver = "awslogs"
      options = {
        awslogs-group         = aws_cloudwatch_log_group.svc.name
        awslogs-region        = var.region
        awslogs-stream-prefix = each.key
      }
    }
  }])
}

resource "aws_ecs_service" "svc" {
  for_each        = local.ports
  name            = each.key
  cluster         = aws_ecs_cluster.main.id
  task_definition = aws_ecs_task_definition.svc[each.key].arn
  desired_count   = local.counts[each.key]
  launch_type     = "FARGATE"

  network_configuration {
    subnets          = local.subnet_ids
    security_groups  = [aws_security_group.tasks.id]
    assign_public_ip = true # pulls from ECR without a NAT gateway
  }

  dynamic "load_balancer" {
    for_each = contains(keys(local.target_groups), each.key) ? [local.target_groups[each.key]] : []
    content {
      target_group_arn = load_balancer.value
      container_name   = each.key
      container_port   = each.value
    }
  }

  health_check_grace_period_seconds = contains(keys(local.target_groups), each.key) ? 30 : null

  # apply returns once the replicas run and pass their health checks, so a
  # task that keeps failing shows up as an apply error, not later.
  wait_for_steady_state = true

  depends_on = [aws_lb_listener.public, aws_lb_listener.internal]
}
