#!/usr/bin/env bash
# Run a command against the stack with one more compose file added, then put
# the default stack back (also when the command fails or is interrupted).
#
#   harness/with_compose.sh experiments/compose/e4-step-2workers.yml \
#       python harness/run_experiment.py experiments/e4-step-2workers.toml
#
# The files in experiments/compose/ add what one experiment needs and the
# harness cannot set through [services]: more Worker containers, and the
# Prometheus config that scrapes them. COMPOSE_FILE is exported, so every
# docker compose command the harness runs ([fault], meta.json) sees the same
# stack. An experiment config names its file with `compose = "..."`; the
# harness then stops unless the stack was started with it (as here), and such
# a config cannot have [services]: the harness applies them without the file.
set -euo pipefail
cd "$(dirname "$0")/.."

usage="usage: harness/with_compose.sh <compose file> <command> [args...]"
addon=${1:?$usage}
shift
[ -f "$addon" ] || { echo "no such file: $addon" >&2; exit 2; }
[ $# -gt 0 ] || { echo "$usage" >&2; exit 2; }
PROMETHEUS_URL=${PROMETHEUS_URL:-http://localhost:9090}

restore() {
  unset COMPOSE_FILE COMPOSE_PATH_SEPARATOR
  echo "[with_compose] back to the default stack"
  docker compose up -d --wait --remove-orphans
}
trap restore EXIT

export COMPOSE_PATH_SEPARATOR=:
export COMPOSE_FILE=docker-compose.yml:$addon
echo "[with_compose] starting the stack with $addon"
docker compose up -d --wait --remove-orphans
docker compose ps --format '{{.Service}} {{.State}} {{.Health}}' | grep -E '^worker' | tr '\n' ';'
echo

# Prometheus was started again with the added targets. Wait for its first
# scrape of each, or the first seconds of the run have no Worker metrics.
for _ in $(seq 30); do
  targets=$(curl -s "$PROMETHEUS_URL/api/v1/targets?state=active" || true)
  if [ -n "$targets" ] && ! grep -q -E '"health":"(unknown|down)"' <<<"$targets"; then
    break
  fi
  sleep 2
done
echo "[with_compose] Prometheus targets up: $(grep -o '"health":"up"' <<<"$targets" | wc -l)," \
     "not up: $(grep -o -E '"health":"(unknown|down)"' <<<"$targets" | wc -l)"

"$@"
