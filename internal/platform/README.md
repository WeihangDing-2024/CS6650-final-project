# Service template (owner: A)

Every Go service (`order-api`, `inventory`, `worker`) starts from
`platform.New(name, defaultPort)`. You get, for free:

| What | Details |
|------|---------|
| `GET /healthz` | `{"status":"ok","service":"<name>"}` — point the ALB / ECS health check here |
| `GET /metrics` | Prometheus. `http_requests_total{service,method,endpoint,status}`, `http_request_duration_seconds{service,method,endpoint}` (histogram → p50/p99), `http_requests_in_flight{service}` |
| Request ID | Reads `X-Request-ID` or creates a UUID, echoes it back. Get it with `platform.RequestID(c)`. It is valid **inside one service only** (its logs and its response); it is not forwarded to other services or MQ messages. Across services, trace an order by `order_id` |
| JSON logs | `slog` JSON to stdout, one `"msg":"request"` line per request with `request_id`, `endpoint`, `status`, `latency_ms` |
| Graceful shutdown | SIGTERM (ECS scale-in) stops accepting, waits up to 10 s for in-flight requests |
| Config helpers | `platform.Env`, `EnvInt`, `EnvDuration` with defaults. Unset or empty gives the default; a value that does not parse (`INVENTORY_TIMEOUT=2`, no unit) logs `bad config` and exits, so a typo never runs an experiment with the default instead |

## New service in 4 steps

```go
// cmd/inventory/main.go
package main

import (
	"github.com/gin-gonic/gin"
	"flashsale/internal/platform"
)

func main() {
	// 1. name = "service" label in metrics/logs; 2. default port (PORT env overrides)
	srv := platform.New("inventory", "8082")
	srv.Router.POST("/reservations", func(c *gin.Context) { // 3. your routes
		c.JSON(200, gin.H{"request_id": platform.RequestID(c)})
	})
	srv.Run()                                   // 4. blocks until SIGTERM
}
```

Then copy `cmd/order-api/Dockerfile`, change the `./cmd/order-api` path and
the `EXPOSE` port, and add the service to `docker-compose.yml`.

For a service with no HTTP API (the worker), still call `platform.New` and
`Run` so it serves `/healthz` and `/metrics` on 8083; run the consumer loop in
a goroutine before `srv.Run()`.

## Redis

The template does not touch Redis. Each service keeps its own Redis code:
the Order API's is in `internal/orderapi/store.go`. Key layout:
`design_docs/redis-keys.md` (B's keys) and `design_docs/order-api-redis-keys.md` (A's keys).
