# Build the three service images from the repo and push them to ECR, so one
# `terraform apply` deploys code changes too. ECS references each image by
# the pushed digest: a new image changes the task definition (ECS rolls the
# replicas) and ECS waits until the push has finished.

locals {
  # Rebuild when any Go source changes. One hash for all three: they share internal/.
  # (Separate patterns: on Windows fileset cannot mix {a,b} with **.)
  src_files = sort(concat(
    tolist(fileset(local.repo_root, "go.*")),
    tolist(fileset(local.repo_root, "cmd/**")),
    tolist(fileset(local.repo_root, "internal/**")),
  ))
  src_hash = sha1(join("", [for f in local.src_files : filesha1("${local.repo_root}/${f}")]))
}

resource "aws_ecr_repository" "svc" {
  for_each     = local.ports
  name         = "${var.name}/${each.key}"
  force_delete = true # old images are kept on push, so destroy must delete a non-empty repo
}

resource "aws_ecr_lifecycle_policy" "svc" {
  for_each   = aws_ecr_repository.svc
  repository = each.value.name
  policy = jsonencode({
    rules = [{
      rulePriority = 1
      description  = "Keep the last 5 images"
      selection    = { tagStatus = "any", countType = "imageCountMoreThan", countNumber = 5 }
      action       = { type = "expire" }
    }]
  })
}

resource "docker_image" "svc" {
  for_each = local.ports
  name     = "${aws_ecr_repository.svc[each.key].repository_url}:latest"

  build {
    context    = abspath(local.repo_root)
    dockerfile = "cmd/${each.key}/Dockerfile" # relative to the context, as in `docker build -f`
    platform   = "linux/amd64"                # Fargate tasks run X86_64 (ecs.tf)
  }

  triggers = { src_hash = local.src_hash }
}

resource "docker_registry_image" "svc" {
  for_each = local.ports
  name     = docker_image.svc[each.key].name

  triggers = { image_id = docker_image.svc[each.key].image_id }

  # Keep the previous image in ECR so running tasks still have it during a rollout.
  keep_remotely = true
}
