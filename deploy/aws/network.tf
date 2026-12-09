# The default VPC and its public subnets: Learner Lab has one in each region,
# and public subnets let Fargate tasks pull from ECR without a NAT gateway.

# use1-az3 (us-east-1e in most accounts) has no t3 instances and no Fargate.
data "aws_availability_zones" "usable" {
  state            = "available"
  exclude_zone_ids = ["use1-az3"]
}

data "aws_vpc" "default" {
  default = true
}

data "aws_subnets" "default" {
  filter {
    name   = "vpc-id"
    values = [data.aws_vpc.default.id]
  }
  filter {
    name   = "default-for-az"
    values = ["true"]
  }
  filter {
    name   = "availability-zone"
    values = data.aws_availability_zones.usable.names
  }
}

locals {
  subnet_ids = sort(data.aws_subnets.default.ids)
  admin_cidr = coalesce(var.admin_cidr, "${trimspace(data.http.my_ip.response_body)}/32")
}

# This machine's public IP. Looked up on every plan, so after moving to another
# network the next apply updates the data host's rules.
data "http" "my_ip" {
  url = "https://checkip.amazonaws.com"
}

# ---- security groups -----------------------------------------------------------
# public ALB -> order-api (8081) -> internal ALB -> inventory (8082)
# tasks -> data host (6379 Redis, 5672 AMQP, 5432 Postgres)
# data host (Prometheus) -> tasks (8081-8083 /metrics), for when scraping ECS is added

resource "aws_security_group" "alb_public" {
  name        = "${var.name}-alb-public"
  description = "Public ALB in front of the Order API"
  vpc_id      = data.aws_vpc.default.id
}

resource "aws_security_group" "alb_internal" {
  name        = "${var.name}-alb-internal"
  description = "Internal ALB in front of Inventory"
  vpc_id      = data.aws_vpc.default.id
}

resource "aws_security_group" "tasks" {
  name        = "${var.name}-tasks"
  description = "ECS tasks: order-api, inventory, worker"
  vpc_id      = data.aws_vpc.default.id
}

resource "aws_security_group" "data" {
  name        = "${var.name}-data"
  description = "Data host: Redis, RabbitMQ, Postgres, monitoring"
  vpc_id      = data.aws_vpc.default.id
}

resource "aws_vpc_security_group_ingress_rule" "alb_public_http" {
  for_each          = toset(var.public_cidrs)
  security_group_id = aws_security_group.alb_public.id
  cidr_ipv4         = each.value
  ip_protocol       = "tcp"
  from_port         = 80
  to_port           = 80
}

resource "aws_vpc_security_group_ingress_rule" "alb_internal_from_tasks" {
  security_group_id            = aws_security_group.alb_internal.id
  referenced_security_group_id = aws_security_group.tasks.id
  ip_protocol                  = "tcp"
  from_port                    = 8082
  to_port                      = 8082
}

resource "aws_vpc_security_group_ingress_rule" "tasks_from_alb_public" {
  security_group_id            = aws_security_group.tasks.id
  referenced_security_group_id = aws_security_group.alb_public.id
  ip_protocol                  = "tcp"
  from_port                    = 8081
  to_port                      = 8081
}

resource "aws_vpc_security_group_ingress_rule" "tasks_from_alb_internal" {
  security_group_id            = aws_security_group.tasks.id
  referenced_security_group_id = aws_security_group.alb_internal.id
  ip_protocol                  = "tcp"
  from_port                    = 8082
  to_port                      = 8082
}

resource "aws_vpc_security_group_ingress_rule" "tasks_from_data" {
  security_group_id            = aws_security_group.tasks.id
  referenced_security_group_id = aws_security_group.data.id
  ip_protocol                  = "tcp"
  from_port                    = 8081
  to_port                      = 8083
}

resource "aws_vpc_security_group_ingress_rule" "data_from_tasks" {
  for_each                     = { redis = 6379, amqp = 5672, postgres = 5432 }
  security_group_id            = aws_security_group.data.id
  referenced_security_group_id = aws_security_group.tasks.id
  ip_protocol                  = "tcp"
  from_port                    = each.value
  to_port                      = each.value
}

resource "aws_vpc_security_group_ingress_rule" "data_from_admin" {
  for_each          = { ssh = 22, grafana = 3000, prometheus = 9090, rabbitmq_ui = 15672 }
  security_group_id = aws_security_group.data.id
  cidr_ipv4         = local.admin_cidr
  ip_protocol       = "tcp"
  from_port         = each.value
  to_port           = each.value
}

resource "aws_vpc_security_group_egress_rule" "all" {
  for_each = {
    alb_public   = aws_security_group.alb_public.id
    alb_internal = aws_security_group.alb_internal.id
    tasks        = aws_security_group.tasks.id
    data         = aws_security_group.data.id
  }
  security_group_id = each.value
  cidr_ipv4         = "0.0.0.0/0"
  ip_protocol       = "-1"
}
