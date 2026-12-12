# Locust in a container, for LOADTEST_DOCKER=1 (harness/run_experiment.py).
# The harness code is mounted when it runs, so only a change to
# scripts/requirements.txt needs a rebuild. The build context is scripts/,
# because the repo's .dockerignore leaves that directory out:
#   docker build -t cs6650-loadgen -f harness/Dockerfile scripts
FROM python:3.12-slim
COPY requirements.txt /tmp/requirements.txt
RUN pip install --no-cache-dir -r /tmp/requirements.txt
