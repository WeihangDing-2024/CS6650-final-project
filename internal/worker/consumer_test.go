package worker

import (
	"bytes"
	"context"
	"errors"
	"io"
	"log/slog"
	"strings"
	"sync"
	"testing"
	"time"

	amqp "github.com/rabbitmq/amqp091-go"

	"flashsale/internal/messages"
)

// fakeAck records what the consumer did with a delivery.
type fakeAck struct {
	mu      sync.Mutex
	acks    int
	nacks   int
	requeue bool
}

func (f *fakeAck) Ack(uint64, bool) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.acks++
	return nil
}

func (f *fakeAck) Nack(_ uint64, _ bool, requeue bool) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.nacks++
	f.requeue = requeue
	return nil
}

func (f *fakeAck) Reject(uint64, bool) error { return nil }

// hangingOrders is Postgres while it is down: the insert blocks until the
// handler's deadline and fails with a transient error.
type hangingOrders struct{}

func (hangingOrders) InsertOrder(ctx context.Context, _ messages.OrderReserved) (bool, error) {
	<-ctx.Done()
	return false, ctx.Err()
}

func newRetryingConsumer(retry func(context.Context, amqp.Delivery, int) error) (*Consumer, *bool) {
	stopped := false
	c := &Consumer{
		Handler: &Handler{
			Orders: hangingOrders{},
			Status: &fakeStatus{existed: true},
			Log:    slog.New(slog.NewTextHandler(io.Discard, nil)),
		},
		OpTimeout: 50 * time.Millisecond,
		Log:       slog.New(slog.NewTextHandler(io.Discard, nil)),
		retry:     retry,
		stop:      func() { stopped = true },
	}
	return c, &stopped
}

func delivery(ack *fakeAck) amqp.Delivery {
	return amqp.Delivery{Acknowledger: ack, DeliveryTag: 1, Body: []byte(goodBody), Headers: amqp.Table{}}
}

// Postgres down used up the handler's whole deadline; the retry copy must
// still get time of its own. Before the fix it got the same, already expired
// context, failed at once, and the original stayed unacked for good.
func TestRetryCopyGetsItsOwnDeadline(t *testing.T) {
	var ctxErr error
	c, stopped := newRetryingConsumer(func(ctx context.Context, _ amqp.Delivery, next int) error {
		ctxErr = ctx.Err()
		if next != 1 {
			t.Errorf("x-retry-count of the copy = %d, want 1", next)
		}
		return nil
	})
	ack := &fakeAck{}
	c.process(delivery(ack))

	if ctxErr != nil {
		t.Fatalf("retry copy got an expired context: %v", ctxErr)
	}
	if ack.acks != 1 || ack.nacks != 0 {
		t.Fatalf("acks=%d nacks=%d, want the original acked once the copy is confirmed", ack.acks, ack.nacks)
	}
	if *stopped {
		t.Fatal("consumer stopped on a successful retry")
	}
}

// If the copy cannot be published, the original goes back to the main queue
// instead of being held: held messages fill the prefetch and stop the consumer.
func TestRetryPublishFailureRequeuesOriginal(t *testing.T) {
	c, stopped := newRetryingConsumer(func(context.Context, amqp.Delivery, int) error {
		return errors.New("confirm timeout")
	})
	var logged bytes.Buffer
	c.Log = slog.New(slog.NewJSONHandler(&logged, nil))
	ack := &fakeAck{}
	c.process(delivery(ack))

	if ack.nacks != 1 || !ack.requeue || ack.acks != 0 {
		t.Fatalf("acks=%d nacks=%d requeue=%v, want one nack with requeue", ack.acks, ack.nacks, ack.requeue)
	}
	if !strings.Contains(logged.String(), `"order_id":"019a6f1e-7c2b-7d3e-9a10-2b4c6d8e0f12"`) {
		t.Fatalf("the log line does not name the order: %s", logged.String())
	}
	if *stopped {
		t.Fatal("one failed publish must not stop the consumer")
	}
}

// A closed publish channel is never reopened, so every retry would fail and
// the requeued messages would spin: stop, so the process exits and restarts.
func TestRetryPublishOnClosedChannelStops(t *testing.T) {
	c, stopped := newRetryingConsumer(func(context.Context, amqp.Delivery, int) error {
		return amqp.ErrClosed
	})
	ack := &fakeAck{}
	c.process(delivery(ack))

	if ack.nacks != 1 || !ack.requeue {
		t.Fatalf("nacks=%d requeue=%v, want the original requeued", ack.nacks, ack.requeue)
	}
	if !*stopped {
		t.Fatal("consumer kept running with a closed publish channel")
	}
}
