# Public ALB -> Order API replicas; internal ALB -> Inventory replicas
# (design_docs/order-api.md: INVENTORY_URL is the Inventory ALB). Target type
# ip because Fargate tasks in awsvpc mode register by their own IP.

resource "aws_lb" "public" {
  name               = "${var.name}-public"
  load_balancer_type = "application"
  internal           = false
  security_groups    = [aws_security_group.alb_public.id]
  subnets            = local.subnet_ids
}

resource "aws_lb" "internal" {
  name               = "${var.name}-internal"
  load_balancer_type = "application"
  internal           = true
  security_groups    = [aws_security_group.alb_internal.id]
  subnets            = local.subnet_ids
}

resource "aws_lb_target_group" "svc" {
  for_each             = { order-api = 8081, inventory = 8082 }
  name                 = "${var.name}-${each.key}"
  port                 = each.value
  protocol             = "HTTP"
  target_type          = "ip"
  vpc_id               = data.aws_vpc.default.id
  deregistration_delay = 15 # replicas drain in-flight requests within 10 s (internal/platform graceful shutdown)

  health_check {
    path                = "/healthz"
    matcher             = "200"
    interval            = 10
    timeout             = 5
    healthy_threshold   = 2
    unhealthy_threshold = 3
  }
}

resource "aws_lb_listener" "public" {
  load_balancer_arn = aws_lb.public.arn
  port              = 80
  protocol          = "HTTP"
  default_action {
    type             = "forward"
    target_group_arn = aws_lb_target_group.svc["order-api"].arn
  }
}

resource "aws_lb_listener" "internal" {
  load_balancer_arn = aws_lb.internal.arn
  port              = 8082
  protocol          = "HTTP"
  default_action {
    type             = "forward"
    target_group_arn = aws_lb_target_group.svc["inventory"].arn
  }
}
