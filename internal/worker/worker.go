// worker.go: what to do with one message. No RabbitMQ code here, so the
// decision table in mq-contract.md can be unit tested with fakes.
package worker

import (
	"context"
	"errors"
	"log/slog"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promauto"

	"flashsale/internal/messages"
)

// MaxRetries: mq-contract.md, x-retry-count >= 12 goes to the DLQ (M3, provisional).
const MaxRetries = 12

// Action is what the consumer does with the delivery.
type Action int

const (
	Ack   Action = iota // done (new or duplicate)
	DLQ                 // nack requeue=false -> order.reserved.dlq
	Retry               // copy to order.reserved.retry with x-retry-count+1, then ack
)

func (a Action) String() string { return [...]string{"ack", "dlq", "retry"}[a] }

// OrderWriter / StatusWriter are implemented by PostgresOrders / RedisStatus.
type OrderWriter interface {
	InsertOrder(ctx context.Context, m messages.OrderReserved) (inserted bool, err error)
}
type StatusWriter interface {
	Confirm(ctx context.Context, orderID string) (existed bool, err error)
}

var (
	messagesTotal = promauto.NewCounterVec(prometheus.CounterOpts{
		Name: "worker_messages_total",
		Help: "OrderReserved messages by result: inserted, duplicate, malformed, permanent_error, retry, retries_exhausted.",
	}, []string{"result"})
	redisKeyMissing = promauto.NewCounter(prometheus.CounterOpts{
		Name: "worker_redis_key_missing_total",
		Help: "Messages whose order:{order_id} hash did not exist in Redis (written to Postgres, Redis left alone).",
	})
)

// Handler processes one message.
type Handler struct {
	Orders OrderWriter
	Status StatusWriter
	Log    *slog.Logger
}

// Handle runs the decision table in mq-contract.md and returns what to do with
// the delivery. retryCount is the x-retry-count header (0 if absent).
func (h *Handler) Handle(ctx context.Context, body []byte, retryCount int) Action {
	log := h.Log.With("retry_count", retryCount)

	m, err := ParseOrderReserved(body)
	if err != nil {
		messagesTotal.WithLabelValues("malformed").Inc()
		log.Error("malformed message, to DLQ", "err", err, "order_id", orderIDOf(body))
		return DLQ
	}
	log = log.With("order_id", m.OrderID, "sku_id", m.SKUID, "user_id", m.UserID)

	inserted, err := h.Orders.InsertOrder(ctx, m)
	if err != nil {
		return h.failed(log, "postgres", err, retryCount)
	}
	existed, err := h.Status.Confirm(ctx, m.OrderID)
	if err != nil {
		return h.failed(log, "redis", err, retryCount)
	}
	if !existed {
		redisKeyMissing.Inc()
		log.Warn("order key missing in redis, status not written")
	}

	result := "inserted"
	if !inserted {
		result = "duplicate"
	}
	messagesTotal.WithLabelValues(result).Inc()
	log.Info("order confirmed", "result", result)
	return Ack
}

func (h *Handler) failed(log *slog.Logger, step string, err error, retryCount int) Action {
	log = log.With("step", step, "err", err)
	switch {
	case errors.Is(err, ErrPermanent):
		messagesTotal.WithLabelValues("permanent_error").Inc()
		log.Error("permanent error, to DLQ")
		return DLQ
	case retryCount >= MaxRetries:
		messagesTotal.WithLabelValues("retries_exhausted").Inc()
		log.Error("retries exhausted, to DLQ")
		return DLQ
	default:
		messagesTotal.WithLabelValues("retry").Inc()
		log.Warn("transient error, to retry queue")
		return Retry
	}
}
