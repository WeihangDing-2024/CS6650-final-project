#!/usr/bin/env bash
# End-to-end checks on the compose stack: Order API -> Inventory -> RabbitMQ
# -> Worker -> Postgres, with the real services (issue #14).
#
#   make e2e                       # all sections
#   scripts/e2e.sh basic oversell  # only some
#
# Sections: basic oversell samekey ratelimit outage rollback metrics
# Needs: docker compose stack up (make up), curl, jq. Inventory must run the
# default lua strategy: stock is checked in Redis. Each section re-seeds, so
# it wipes whatever data the stack had. Exits 1 if any check fails.
set -u
cd "$(dirname "$0")/.."
API=http://localhost:8081
INV=http://localhost:8082
PASS=0; FAILS=0
ok()   { PASS=$((PASS+1)); echo "  PASS  $*"; }
bad()  { FAILS=$((FAILS+1)); echo "  FAIL  $*"; }
check(){ if [ "$1" = "$2" ]; then ok "$3 ($1)"; else bad "$3: got '$1', want '$2'"; fi; }

for cmd in docker curl jq; do
  command -v $cmd >/dev/null || { echo "e2e: $cmd not found"; exit 2; }
done

# seed <stock>: the same resets as scripts/seed.py, done through the containers
# so the script needs no Python packages.
seed() {
  for q in order.reserved order.reserved.retry order.reserved.dlq; do
    docker compose exec -T rabbitmq rabbitmqctl -q purge_queue "$q" >/dev/null
  done
  docker compose exec -T postgres psql -q -U postgres -d orders -c \
    "TRUNCATE orders, inventory, stock_baseline; INSERT INTO stock_baseline VALUES ('sku-1', $1); INSERT INTO inventory (sku_id, stock) VALUES ('sku-1', $1);" >/dev/null
  docker compose exec -T redis redis-cli FLUSHDB >/dev/null
  docker compose exec -T redis redis-cli SET stock:sku-1 "$1" >/dev/null
}
rcli() { docker compose exec -T redis redis-cli "$@" | tr -d '\r'; }
pg()   { docker compose exec -T postgres psql -U postgres -d orders -tAc "$1" | tr -d '\r '; }

# post <key> <sku> <user>  -> prints "code order_id error_code replayed"
post() {
  local hdr body code rep
  hdr=$(mktemp); body=$(mktemp)
  local args=(-s -o "$body" -D "$hdr" -w '%{http_code}' -X POST "$API/orders"
              -H 'Content-Type: application/json' -d "{\"sku_id\":\"$2\",\"user_id\":\"$3\"}")
  [ -n "$1" ] && args+=(-H "Idempotency-Key: $1")
  code=$(curl "${args[@]}")
  rep=$(grep -i '^Idempotent-Replayed' "$hdr" | tr -d '\r' | awk '{print $2}')
  echo "$code $(jq -r '.order_id // "-"' "$body" 2>/dev/null || echo -) $(jq -r '.error_code // "-"' "$body" 2>/dev/null || echo -) ${rep:--}"
  rm -f "$hdr" "$body"
}
export -f post; export API

wait_confirmed() { # <order_id>
  for _ in $(seq 1 50); do
    [ "$(curl -s "$API/orders/$1" | jq -r .status)" = confirmed ] && return 0; sleep 0.2
  done; return 1
}
wait_drained() { # <expected postgres rows>
  for _ in $(seq 1 100); do
    [ "$(pg 'SELECT count(*) FROM orders')" = "$1" ] && return 0; sleep 0.2
  done; return 1
}
wait_healthz() { # <url>
  for _ in $(seq 1 60); do curl -sf "$1/healthz" >/dev/null && return 0; sleep 0.5; done; return 1
}

basic() {
  echo "== basic: happy path, replay, 422, limit, 404, 400"
  seed 5
  read -r code id _ rep <<<"$(post key-basic-01 sku-1 alice)"
  check "$code" 202 "first order accepted"
  check "$rep" - "first order not marked replayed"
  if wait_confirmed "$id"; then ok "Worker confirmed it in Redis"; else bad "order $id never confirmed"; fi
  check "$(pg "SELECT count(*) FROM orders WHERE order_id='$id'")" 1 "row in Postgres"
  read -r code id2 _ rep <<<"$(post key-basic-01 sku-1 alice)"
  check "$code" 202 "replay accepted"; check "$id2" "$id" "replay keeps order_id"; check "$rep" true "Idempotent-Replayed header"
  check "$(rcli GET stock:sku-1)" 4 "replay did not deduct again"
  read -r code _ err _ <<<"$(post key-basic-01 sku-2 alice)"
  check "$code $err" "422 IDEMPOTENCY_KEY_REUSED" "same key, other body"
  read -r code _ err _ <<<"$(post key-basic-02 sku-1 alice)"
  check "$code $err" "409 LIMIT_EXCEEDED" "second purchase by same user"
  read -r code _ err _ <<<"$(post key-basic-03 nope bob)"
  check "$code $err" "404 SKU_NOT_FOUND" "unknown sku"
  read -r code _ err _ <<<"$(post key-basic-03 nope bob)"
  check "$code $err" "404 SKU_NOT_FOUND" "unknown sku replay (remembered)"
  read -r code _ err _ <<<"$(post '' sku-1 carl)"
  check "$code $err" "400 INVALID_REQUEST" "missing Idempotency-Key"
  check "$(curl -s -o /dev/null -w '%{http_code}' "$API/orders/0193a000-0000-7000-8000-000000000000")" 404 "GET unknown order"
}

oversell() {
  local stock=50 users=300 out; out=$(mktemp)
  echo "== oversell: $users buyers, $stock in stock, 50 in parallel"
  seed $stock
  seq 1 $users | xargs -P 50 -I{} bash -c 'post key-over-{} sku-1 user-{}' > "$out"
  check "$(awk '$1==202' "$out" | wc -l | tr -d ' ')" $stock "accepted = stock"
  check "$(awk '$1==409 && $3=="SOLD_OUT"' "$out" | wc -l | tr -d ' ')" $((users-stock)) "the rest sold out"
  check "$(awk '$1!=202 && $1!=409' "$out" | wc -l | tr -d ' ')" 0 "no other answers"
  check "$(rcli GET stock:sku-1)" 0 "Redis stock is 0"
  if wait_drained $stock; then ok "Postgres has $stock orders"; else bad "Postgres has $(pg 'SELECT count(*) FROM orders') orders"; fi
  check "$(( $(rcli GET stock:sku-1) + $(pg 'SELECT count(*) FROM orders') ))" $stock "conservation: stock + orders = initial"
  check "$(pg 'SELECT count(*) FROM (SELECT user_id FROM orders GROUP BY user_id HAVING count(*)>1) x')" 0 "nobody bought twice"
  check "$(rcli SCARD buyers:sku-1)" $stock "buyers set size"
  rm -f "$out"
}

samekey() {
  local out; out=$(mktemp)
  echo "== samekey: 30 parallel requests with one Idempotency-Key"
  seed 10
  seq 1 30 | xargs -P 30 -I{} bash -c 'post key-same-0001 sku-1 bob' > "$out"
  echo "  answers: $(awk '{print $1, $3}' "$out" | sort | uniq -c | tr '\n' ';')"
  check "$(awk '$1!=202 && !($1==409 && $3=="REQUEST_IN_PROGRESS")' "$out" | wc -l | tr -d ' ')" 0 "only 202 or 409 REQUEST_IN_PROGRESS"
  check "$(awk '{print $2}' "$out" | sort -u | wc -l | tr -d ' ')" 1 "one order_id for all"
  check "$(rcli GET stock:sku-1)" 9 "stock deducted once"
  wait_drained 1 >/dev/null; check "$(pg "SELECT count(*) FROM orders WHERE user_id='bob'")" 1 "one row in Postgres"
  check "$(rcli KEYS 'inflight:*' | grep -c .)" 0 "no lock left behind"
  rm -f "$out"
}

# One run of ratelimit_mode <mode> <rps> <burst>: restarts order-api with that
# config, sends 100 requests at once, then restores the defaults.
ratelimit_mode() {
  local out a r; out=$(mktemp)
  echo "== ratelimit: mode=$1 rps=$2 burst=$3, 100 requests at once"
  RATE_LIMIT_MODE=$1 RATE_LIMIT_RPS=$2 RATE_LIMIT_BURST=$3 docker compose up -d --wait order-api >/dev/null 2>&1
  seed 1000
  seq 1 100 | xargs -P 50 -I{} bash -c "post key-rl-$1-{} sku-1 rl-$1-{}" > "$out"
  a=$(awk '$1==202' "$out" | wc -l | tr -d ' ')
  r=$(awk '$1==429 && $3=="RATE_LIMITED"' "$out" | wc -l | tr -d ' ')
  echo "  202=$a 429=$r other=$((100-a-r))"
  if [ "$r" -gt 0 ] && [ $((a+r)) -eq 100 ]; then ok "$1: limiter rejects with 429"; else bad "$1: expected 429s and nothing else"; fi
  # Requests can span two one-second windows, hence 2*rps.
  if [ "$a" -le $(( $2 * 2 + $3 )) ]; then ok "$1: admitted ($a) within the limit"; else bad "$1: admitted $a, more than the limit allows"; fi
  docker compose up -d --wait order-api >/dev/null 2>&1
  rm -f "$out"
}
ratelimit() { ratelimit_mode redis 20 0; ratelimit_mode local 20 20; }

outage() {
  echo "== outage: Inventory down, then Redis down"
  seed 5
  docker compose stop inventory >/dev/null 2>&1
  read -r code id err _ <<<"$(post key-out-0001 sku-1 dora)"
  check "$code $err" "503 INVENTORY_UNAVAILABLE" "Inventory down"
  docker compose start inventory >/dev/null 2>&1
  wait_healthz $INV || bad "Inventory did not come back"
  read -r code id2 _ _ <<<"$(post key-out-0001 sku-1 dora)"
  check "$code" 202 "retry after Inventory is back"; check "$id2" "$id" "retry keeps order_id"
  check "$(rcli GET stock:sku-1)" 4 "deducted once"
  docker compose stop redis >/dev/null 2>&1
  read -r code _ err _ <<<"$(post key-out-0002 sku-1 eve)"
  check "$code $err" "503 REDIS_UNAVAILABLE" "Redis down"
  docker compose start redis >/dev/null 2>&1
  for _ in $(seq 1 30); do [ "$(rcli PING 2>/dev/null)" = PONG ] && break; sleep 0.5; done
  read -r code _ _ _ <<<"$(post key-out-0002 sku-1 eve)"
  check "$code" 202 "retry after Redis is back"
}

# MQ publish definitely fails -> Inventory rolls back -> retry with the same
# key succeeds. Steps and expected values from B's comment on #14.
rollback() {
  echo "== rollback: RabbitMQ down, stock given back, retry succeeds"
  seed 5
  docker compose stop rabbitmq >/dev/null 2>&1
  read -r code id err _ <<<"$(post key-rb-0001 sku-1 erin)"
  check "$code $err" "503 INVENTORY_UNAVAILABLE" "publish failed"
  check "$(rcli GET stock:sku-1)" 5 "stock rolled back"
  check "$(rcli SISMEMBER buyers:sku-1 erin)" 0 "erin removed from buyers"
  check "$(rcli HGET "order:$id" status)" released "order marked released"
  # The Inventory publisher does not reconnect yet (publisher.go TODO), so
  # restart it once RabbitMQ is back. The Worker exits and is restarted by
  # compose; --wait covers both.
  docker compose start rabbitmq >/dev/null 2>&1
  docker compose up -d --wait rabbitmq >/dev/null 2>&1
  docker compose restart inventory >/dev/null 2>&1
  docker compose up -d --wait inventory worker >/dev/null 2>&1
  read -r code id2 _ _ <<<"$(post key-rb-0001 sku-1 erin)"
  check "$code" 202 "retry accepted"; check "$id2" "$id" "retry keeps order_id"
  if wait_confirmed "$id"; then ok "Worker confirmed it"; else bad "order $id never confirmed"; fi
  check "$(rcli GET stock:sku-1)" 4 "deducted once in the end"
  check "$(pg "SELECT count(*) FROM orders WHERE order_id='$id'")" 1 "one row in Postgres"
}

metrics() {
  echo "== metrics: orders_total exported with outcomes"
  local m; m=$(curl -s "$API/metrics" | grep '^orders_total')
  echo "$m" | sed 's/^/  /'
  if echo "$m" | grep -q 'outcome="reserved"'; then ok "orders_total{outcome=\"reserved\"} present"; else bad "orders_total has no reserved outcome"; fi
}

wait_healthz $API || { echo "e2e: Order API not reachable at $API (make up first)"; exit 2; }
sections=("$@")
[ ${#sections[@]} -eq 0 ] && sections=(basic oversell samekey ratelimit outage rollback metrics)
for s in "${sections[@]}"; do
  case $s in
    basic|oversell|samekey|ratelimit|outage|rollback|metrics) $s ;;
    *) echo "e2e: unknown section $s"; exit 2 ;;
  esac
done
echo "== $PASS passed, $FAILS failed"
[ "$FAILS" -eq 0 ]
