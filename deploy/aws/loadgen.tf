# The load generator: one EC2 instance inside the VPC that runs the experiment
# harness (harness/run_experiment.py) and Locust. From here it reaches the data
# host's Redis, Postgres, RabbitMQ API and Prometheus on their private address,
# the public ALB without a trip over the internet, and the ECS API through
# LabInstanceProfile (harness/aws.py reads the services' settings and replica
# addresses). deploy/aws/experiment.py copies the harness here and runs it.

resource "aws_security_group" "loadgen" {
  count       = var.loadgen_count
  name        = "${var.name}-loadgen"
  description = "Load generator: runs the experiment harness and Locust"
  vpc_id      = data.aws_vpc.default.id
}

resource "aws_vpc_security_group_ingress_rule" "loadgen_ssh_from_admin" {
  count             = var.loadgen_count
  security_group_id = aws_security_group.loadgen[0].id
  cidr_ipv4         = local.admin_cidr
  ip_protocol       = "tcp"
  from_port         = 22
  to_port           = 22
}

resource "aws_vpc_security_group_egress_rule" "loadgen_all" {
  count             = var.loadgen_count
  security_group_id = aws_security_group.loadgen[0].id
  cidr_ipv4         = "0.0.0.0/0"
  ip_protocol       = "-1"
}

# The harness resets and seeds Redis and Postgres, reads the queues through the
# RabbitMQ API, exports from Prometheus, and stops data services over SSH for [fault].
resource "aws_vpc_security_group_ingress_rule" "data_from_loadgen" {
  for_each = var.loadgen_count > 0 ? {
    ssh = 22, redis = 6379, postgres = 5432, rabbitmq_api = 15672, prometheus = 9090
  } : {}
  security_group_id            = aws_security_group.data.id
  referenced_security_group_id = aws_security_group.loadgen[0].id
  ip_protocol                  = "tcp"
  from_port                    = each.value
  to_port                      = each.value
}

# Traffic to the public ALB leaves through the internet gateway with the
# instance's public IP, so it needs its own rule when public_cidrs is narrowed.
resource "aws_vpc_security_group_ingress_rule" "alb_public_from_loadgen" {
  count             = var.loadgen_count
  security_group_id = aws_security_group.alb_public.id
  cidr_ipv4         = "${aws_instance.loadgen[0].public_ip}/32"
  ip_protocol       = "tcp"
  from_port         = 80
  to_port           = 80
}

resource "aws_instance" "loadgen" {
  count                       = var.loadgen_count
  ami                         = data.aws_ami.al2023.id
  instance_type               = var.loadgen_instance_type
  subnet_id                   = local.subnet_ids[0] # same AZ as the data host
  vpc_security_group_ids      = [aws_security_group.loadgen[0].id]
  key_name                    = var.key_name
  iam_instance_profile        = var.loadgen_instance_profile
  associate_public_ip_address = true

  root_block_device {
    volume_size = 30 # requests.csv of a large run is a few hundred MB
    volume_type = "gp3"
  }

  user_data_base64 = base64gzip(replace(file("${path.module}/loadgen.sh"), "\r\n", "\n"))
  # loadgen.sh runs only at first boot, so a changed script needs a new
  # instance. Nothing is lost: experiment.py copies the results back after
  # every run and copies the harness over again.
  user_data_replace_on_change = true

  # associate_public_ip_address: as for the data host (data_host.tf), a stopped
  # instance would otherwise be replaced.
  lifecycle {
    ignore_changes = [ami, associate_public_ip_address]
  }

  tags = { Name = "${var.name}-loadgen" }
}
