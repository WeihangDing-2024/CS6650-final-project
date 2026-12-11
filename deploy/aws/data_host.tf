# One EC2 instance runs the storage and monitoring half of docker-compose.yml
# (R1: Redis in its own container on AWS, not ElastiCache, not on the service
# hosts). docker-compose.yml, compose.aws.yml and infra/ travel in the user
# data (gzipped, well under the 16 KB limit): cloud-init writes them to
# /opt/flashsale on first boot and runs data-host.sh.tftpl. After changing
# any of them, deploy/aws/sync.sh copies them over without replacing the host.

locals {
  repo_root = "${path.module}/../.."

  # The Go services run on ECS, so only these start here.
  data_services = "redis rabbitmq postgres prometheus grafana redis-exporter postgres-exporter cadvisor"

  data_files = merge(
    {
      "docker-compose.yml" = "${local.repo_root}/docker-compose.yml"
      "compose.aws.yml"    = "${path.module}/compose.aws.yml"
    },
    { for f in fileset(local.repo_root, "infra/**") : f => "${local.repo_root}/${f}" },
  )

  # Checked out on Windows with core.autocrlf the files have CRLF line
  # endings; the Linux host gets LF.
  cloud_config = {
    write_files = concat(
      [for name, src in local.data_files : {
        path    = "/opt/flashsale/${name}"
        content = replace(file(src), "\r\n", "\n")
      }],
      [{
        path        = "/opt/flashsale/setup.sh"
        permissions = "0755"
        content = replace(templatefile("${path.module}/data-host.sh.tftpl", {
          redis_maxmemory = var.redis_maxmemory
          services        = local.data_services
        }), "\r\n", "\n")
      }],
    )
    runcmd = [["/opt/flashsale/setup.sh"]]
  }
}

data "aws_ami" "al2023" {
  most_recent = true
  owners      = ["amazon"]
  filter {
    name   = "name"
    values = ["al2023-ami-2023.*-x86_64"]
  }
}

resource "aws_instance" "data" {
  ami                         = data.aws_ami.al2023.id
  instance_type               = var.data_instance_type
  subnet_id                   = local.subnet_ids[0]
  vpc_security_group_ids      = [aws_security_group.data.id]
  key_name                    = var.key_name
  associate_public_ip_address = true

  root_block_device {
    volume_size = 30
    volume_type = "gp3"
  }

  user_data_base64 = base64gzip("#cloud-config\n${yamlencode(local.cloud_config)}")

  # Changed files reach the host through sync.sh, not by replacing it (that
  # would throw away the Postgres and Redis data). A stopped instance (Learner
  # Lab stops it when a session ends) has no public IP, and the provider then
  # reads associate_public_ip_address as false and plans a replacement.
  lifecycle {
    ignore_changes = [ami, user_data_base64, associate_public_ip_address]
  }

  tags = { Name = "${var.name}-data" }
}
