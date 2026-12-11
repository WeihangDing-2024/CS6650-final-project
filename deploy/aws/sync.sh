#!/usr/bin/env bash
# Copy docker-compose.yml, compose.aws.yml and infra/ to the data host and
# restart what changed there; the Postgres / Redis / RabbitMQ data stays.
# Only needed after changing those files: Terraform puts them on the host once,
# at its first boot (data_host.tf).
#
#   deploy/aws/sync.sh
set -euo pipefail
cd "$(dirname "$0")/../.."
ip=$(terraform -chdir=deploy/aws output -raw data_host_public_ip)
SSH_KEY=$(terraform -chdir=deploy/aws output -raw ssh_key_path)   # terraform.tfvars: ssh_key_path

# The host strips the CRLF line endings a Windows checkout has.
tar -cf - docker-compose.yml infra -C deploy/aws compose.aws.yml |
  ssh -i "$SSH_KEY" -o StrictHostKeyChecking=accept-new "ec2-user@$ip" '
    set -e
    cd /opt/flashsale
    tar -xf -
    find docker-compose.yml compose.aws.yml infra -type f -exec sed -i "s/\r$//" {} +
    mkdir -p prom-targets
    set -a; . ./.env; set +a
    docker compose up -d --wait $DATA_SERVICES'
