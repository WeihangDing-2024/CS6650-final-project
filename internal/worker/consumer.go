// consumer.go: the RabbitMQ side. Reads order.reserved with N goroutines,
// hands each delivery to Handler, and acks / nacks / retries per mq-contract.md.
package worker

import (
	"context"
	"fmt"
	"log/slog"
	"sync"
	"time"

	amqp "github.com/rabbitmq/amqp091-go"
)

const (
	Exchange        = "orders"
	MainQueue       = "order.reserved"
	RetryRoutingKey = "order.reserved.retry"
	RetryHeader     = "x-retry-count"
	RequestIDHeader = "X-Request-ID"
)

// Consumer owns one AMQP connection with two channels: one to consume, one in
// confirm mode for publishing retry copies.
type Consumer struct {
	Conn        *amqp.Connection
	Handler     *Handler
	Concurrency int
	OpTimeout   time.Duration // per message: Postgres + Redis, and waiting for a retry confirm
	Log         *slog.Logger

	consume *amqp.Channel
	publish *amqp.Channel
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
	requestID, _ := d.Headers[RequestIDHeader].(string)

	ctx, cancel := context.WithTimeout(context.Background(), c.OpTimeout)
	defer cancel()

	switch c.Handler.Handle(ctx, d.Body, retryCount, requestID) {
	case Ack:
		c.must(d.Ack(false), "ack", d)
	case DLQ:
		c.must(d.Nack(false, false), "nack", d)
	case Retry:
		// Copy first, ack only after RabbitMQ confirms the copy. If the copy
		// fails, leave the original unacked: it is redelivered when this
		// process exits or the channel closes (mq-contract.md, 重试流程).
		if err := c.publishRetry(ctx, d, retryCount+1); err != nil {
			c.Log.Error("retry publish failed, original left unacked", "err", err, "request_id", requestID)
			return
		}
		c.must(d.Ack(false), "ack", d)
	}
}

func (c *Consumer) publishRetry(ctx context.Context, d amqp.Delivery, next int) error {
	headers := amqp.Table{}
	for k, v := range d.Headers {
		headers[k] = v
	}
	headers[RetryHeader] = int32(next)

	conf, err := c.publish.PublishWithDeferredConfirmWithContext(ctx, Exchange, RetryRoutingKey, false, false, amqp.Publishing{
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
