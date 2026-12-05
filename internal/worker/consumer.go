// consumer.go: the RabbitMQ side. Reads order.reserved with N goroutines,
// hands each delivery to Handler, and acks / nacks / retries per mq-contract.md.
package worker

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"sync"
	"time"

	amqp "github.com/rabbitmq/amqp091-go"

	"flashsale/internal/messages"
)

// The exchange name comes from internal/messages. The rest is the Worker's own:
// it consumes by queue name (messages only has the routing key Inventory
// publishes with) and is the only one that uses the retry queue.
const (
	MainQueue       = "order.reserved"
	RetryRoutingKey = "order.reserved.retry"
	RetryHeader     = "x-retry-count"
)

// Consumer owns one AMQP connection with two channels: one to consume, one in
// confirm mode for publishing retry copies.
type Consumer struct {
	Conn        *amqp.Connection
	Handler     *Handler
	Concurrency int
	OpTimeout   time.Duration // per message: Postgres + Redis; separately, again for a retry copy and its confirm
	Log         *slog.Logger

	consume *amqp.Channel
	publish *amqp.Channel

	// Set by Run; tests replace them.
	retry func(ctx context.Context, d amqp.Delivery, next int) error // publishRetry
	stop  func()                                                     // ends Run: closes the connection
}

// Run consumes until the connection or channel closes, then returns an error.
// The caller exits the process and the container restarts (simplified: no
// in-process reconnect yet).
func (c *Consumer) Run() error {
	var err error
	if c.consume, err = c.Conn.Channel(); err != nil {
		return fmt.Errorf("open consume channel: %w", err)
	}
	// Prefetch = concurrency: RabbitMQ never hands this process more unacked
	// messages than it has goroutines to work on.
	if err = c.consume.Qos(c.Concurrency, 0, false); err != nil {
		return fmt.Errorf("qos: %w", err)
	}
	if c.publish, err = c.Conn.Channel(); err != nil {
		return fmt.Errorf("open publish channel: %w", err)
	}
	if err = c.publish.Confirm(false); err != nil {
		return fmt.Errorf("confirm mode: %w", err)
	}
	deliveries, err := c.consume.Consume(MainQueue, "", false, false, false, false, nil)
	if err != nil {
		return fmt.Errorf("consume %s: %w", MainQueue, err)
	}
	if c.retry == nil {
		c.retry = c.publishRetry
	}
	if c.stop == nil {
		c.stop = func() { _ = c.Conn.Close() }
	}
	c.Log.Info("consuming", "queue", MainQueue, "concurrency", c.Concurrency)

	var wg sync.WaitGroup
	for i := 0; i < c.Concurrency; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for d := range deliveries {
				c.process(d)
			}
		}()
	}
	wg.Wait() // deliveries closes when the channel or connection goes away
	return fmt.Errorf("delivery channel closed")
}

func (c *Consumer) process(d amqp.Delivery) {
	retryCount := headerInt(d.Headers, RetryHeader)

	ctx, cancel := context.WithTimeout(context.Background(), c.OpTimeout)
	action := c.Handler.Handle(ctx, d.Body, retryCount)
	cancel()

	switch action {
	case Ack:
		c.must(d.Ack(false), "ack", d)
	case DLQ:
		c.must(d.Nack(false, false), "nack", d)
	case Retry:
		c.retryOrRequeue(d, retryCount)
	}
}

// retryOrRequeue: copy first, ack the original only after RabbitMQ confirms
// the copy (mq-contract.md, 重试流程).
func (c *Consumer) retryOrRequeue(d amqp.Delivery, retryCount int) {
	// The copy gets a deadline of its own. The handler may have used all of
	// its time (a Postgres that is down makes the insert wait until the
	// deadline); a copy sent with that context fails at once.
	ctx, cancel := context.WithTimeout(context.Background(), c.OpTimeout)
	defer cancel()
	err := c.retry(ctx, d, retryCount+1)
	if err == nil {
		c.must(d.Ack(false), "ack", d)
		return
	}
	// No confirmed copy: put the original back on the main queue. Holding it
	// unacked is not safe: RabbitMQ only redelivers it when the channel
	// closes, and once `Concurrency` (= prefetch) messages are held, no new
	// ones arrive and the Worker stops for good. If the copy did reach the
	// retry queue after all, the extra message is a duplicate, which the
	// Worker already handles.
	c.Log.Error("retry publish failed, original requeued", "err", err, "order_id", orderIDOf(d.Body))
	c.must(d.Nack(false, true), "nack requeue", d)

	// A closed publish channel is never reopened, so every later copy would
	// fail too and requeued messages would loop. End Run: the process exits
	// and the container restarts with fresh channels.
	if errors.Is(err, amqp.ErrClosed) {
		c.Log.Error("publish channel closed, stopping the consumer")
		c.stop()
	}
}

func (c *Consumer) publishRetry(ctx context.Context, d amqp.Delivery, next int) error {
	headers := amqp.Table{}
	for k, v := range d.Headers {
		headers[k] = v
	}
	headers[RetryHeader] = int32(next)

	conf, err := c.publish.PublishWithDeferredConfirmWithContext(ctx, messages.Exchange, RetryRoutingKey, false, false, amqp.Publishing{
		Headers:         headers,
		ContentType:     d.ContentType,
		ContentEncoding: d.ContentEncoding,
		DeliveryMode:    amqp.Persistent,
		Priority:        d.Priority,
		CorrelationId:   d.CorrelationId,
		MessageId:       d.MessageId,
		Timestamp:       d.Timestamp,
		Type:            d.Type,
		AppId:           d.AppId,
		Body:            d.Body,
	})
	if err != nil {
		return err
	}
	ok, err := conf.WaitContext(ctx)
	if err != nil {
		return err
	}
	if !ok {
		return fmt.Errorf("broker nacked the retry copy")
	}
	return nil
}

func (c *Consumer) must(err error, op string, d amqp.Delivery) {
	if err != nil {
		// The channel is gone; RabbitMQ will redeliver. Run() returns soon after.
		c.Log.Error(op+" failed", "err", err, "delivery_tag", d.DeliveryTag)
	}
}

// headerInt reads an integer header whatever integer type the publisher used
// (Go sends int32, Python clients may send int64 or others). Missing = 0.
func headerInt(h amqp.Table, key string) int {
	switch v := h[key].(type) {
	case int:
		return v
	case int8:
		return int(v)
	case int16:
		return int(v)
	case int32:
		return int(v)
	case int64:
		return int(v)
	case uint8:
		return int(v)
	case uint16:
		return int(v)
	case uint32:
		return int(v)
	case uint64:
		return int(v)
	default:
		return 0
	}
}
