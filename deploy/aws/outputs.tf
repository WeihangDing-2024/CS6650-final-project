# scripts/smoke.py --aws and sync.sh read api_url, data_host_public_ip and ssh_key_path from here.

output "region" {
  value = var.region
}

output "api_url" {
  description = "Order API through the public ALB: the endpoint for Locust and classmates."
  value       = "http://${aws_lb.public.dns_name}"
}

output "inventory_url" {
  description = "Inventory through the internal ALB (reachable only inside the VPC)."
  value       = "http://${aws_lb.internal.dns_name}:8082"
}

output "data_host_public_ip" {
  description = "Changes each time Learner Lab restarts the instance; run terraform refresh to update it."
  value       = aws_instance.data.public_ip
}

output "data_host_private_ip" {
  value = aws_instance.data.private_ip
}

output "ssh_key_path" {
  value = pathexpand(var.ssh_key_path)
}

output "ssh" {
  value = "ssh -i ${pathexpand(var.ssh_key_path)} ec2-user@${aws_instance.data.public_ip}"
}

output "grafana_url" {
  value = "http://${aws_instance.data.public_ip}:3000"
}

output "prometheus_url" {
  value = "http://${aws_instance.data.public_ip}:9090"
}

output "rabbitmq_ui_url" {
  value = "http://${aws_instance.data.public_ip}:15672"
}

output "loadgen_public_ip" {
  description = "Load generator (deploy/aws/experiment.py). Changes after a Learner Lab restart, like the data host's."
  value       = var.loadgen_count > 0 ? aws_instance.loadgen[0].public_ip : null
}

output "loadgen_ssh" {
  value = var.loadgen_count > 0 ? "ssh -i ${pathexpand(var.ssh_key_path)} ec2-user@${aws_instance.loadgen[0].public_ip}" : null
}

output "ecs_cluster" {
  value = aws_ecs_cluster.main.name
}

output "ecr_repositories" {
  value = { for k, r in aws_ecr_repository.svc : k => r.repository_url }
}
