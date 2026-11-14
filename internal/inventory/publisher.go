package inventory

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"sync"
	"time"

	amqp "github.com/rabbitmq/amqp091-go"

	"flashsale/internal/messages"
)

// The two ways a publish can fail. They need different handling
// (design_docs/inventory-api.md):
//   - ErrMQUnavailable: the message definitely did NOT reach RabbitMQ, so the
//     stock can safely be given back (rollback, step 5).
//   - ErrMQTimeout: we don't know. The message may already be queued, so we
//     must NOT give the stock back, or it could be sold twice.
var (
	ErrMQUnavailable = errors.New("mq unavailable")
	ErrMQTimeout     = errors.New("mq confirm timeout")
)

// Publisher sends OrderReserved messages. An interface so handler tests can
// use a fake instead of a real RabbitMQ.
type Publisher interface {
	// PublishOrderReserved returns nil only after RabbitMQ confirmed it stored
	// the message. Errors wrap ErrMQUnavailable or ErrMQTimeout.
	PublishOrderReserved(ctx context.Context, m messages.OrderReserved) error
}

// RabbitPublisher publishes to RabbitMQ on one channel in confirm mode.
//
// TODO: it does not reconnect. If the connection drops, every publish fails
// with ErrMQUnavailable until the service is restarted.
type RabbitPublisher struct {
	conn           *amqp.Connection
	ch             *amqp.Channel
	mu             sync.Mutex // serializes publishes on the shared channel
	confirmTimeout time.Duration
}

// NewRabbitPublisher connects to url and puts a channel into confirm mode:
// from then on RabbitMQ answers every message with an ack (stored) or a nack.
func NewRabbitPublisher(url string, confirmTimeout time.Duration) (*RabbitPublisher, error) {
	conn, err := amqp.Dial(url)
	if err != nil {
		return nil, fmt.Errorf("connect to rabbitmq: %w", err)
	}
	ch, err := conn.Channel()
	if err != nil {
		conn.Close()
		return nil, fmt.Errorf("open channel: %w", err)
	}
	if err := ch.Confirm(false); err != nil {
		conn.Close()
		return nil, fmt.Errorf("enable publisher confirms: %w", err)
	}
	return &RabbitPublisher{conn: conn, ch: ch, confirmTimeout: confirmTimeout}, nil
}

func (p *RabbitPublisher) Close() error {
	return p.conn.Close()
}

func (p *RabbitPublisher) PublishOrderReserved(ctx context.Context, m messages.OrderReserved) error {
	body, err := json.Marshal(m)
	if err != nil {
		return fmt.Errorf("%w: encode message: %v", ErrMQUnavailable, err)
	}

	// Upper bound for publish + waiting for the confirm.
	ctx, cancel := context.WithTimeout(ctx, p.confirmTimeout)
	defer cancel()

	msg := amqp.Publishing{
		ContentType:  "application/json",
		DeliveryMode: amqp.Persistent, // written to disk, survives a broker restart
		MessageId:    m.OrderID,       // same id on every re-publish, so the consumer can dedupe
		Timestamp:    time.Now(),
		Headers:      amqp.Table{"x-request-id": m.RequestID},
		Body:         body,
	}

	// mandatory=false: if no queue were bound to the routing key, RabbitMQ would
	// drop the message and still ack. The binding comes from definitions.json.
	p.mu.Lock()
	confirm, err := p.ch.PublishWithDeferredConfirmWithContext(ctx,
		messages.Exchange, messages.RoutingKeyOrderReserved, false, false, msg)
	p.mu.Unlock()
	if err != nil {
		// Nothing was sent (closed channel / connection, or ctx already done).
		return fmt.Errorf("%w: %v", ErrMQUnavailable, err)
	}

	acked, err := confirm.WaitContext(ctx)
	switch {
	case err != nil:
		// No answer in time. The message may or may not be queued.
		return fmt.Errorf("%w: %v", ErrMQTimeout, err)
	case !acked && p.ch.IsClosed():
		// The channel died after sending: same uncertainty as a timeout.
		return fmt.Errorf("%w: channel closed before the confirm arrived", ErrMQTimeout)
	case !acked:
		// RabbitMQ explicitly refused the message.
		return fmt.Errorf("%w: broker nacked the message", ErrMQUnavailable)
	}
	return nil
}
