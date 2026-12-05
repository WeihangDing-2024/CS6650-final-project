package worker

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"strings"
	"testing"

	"github.com/alicebob/miniredis/v2"
	amqp "github.com/rabbitmq/amqp091-go"
	"github.com/redis/go-redis/v9"

	"flashsale/internal/messages"
)

const goodBody = `{"order_id":"019a6f1e-7c2b-7d3e-9a10-2b4c6d8e0f12","user_id":"alice","sku_id":"sku-1","quantity":1,"reserved_at":1794076312353}`

func TestParseOrderReserved(t *testing.T) {
	m, err := ParseOrderReserved([]byte(goodBody))
	if err != nil {
		t.Fatal(err)
	}
	if m.ReservedAt != 1794076312353 || m.UserID != "alice" || m.SKUID != "sku-1" || m.Quantity != 1 {
		t.Fatalf("got %+v", m)
	}

	bad := map[string]string{
		"not json":          `{`,
		"missing order_id":  `{"user_id":"a","sku_id":"s","quantity":1,"reserved_at":1}`,
		"missing reserved":  `{"order_id":"019a6f1e-7c2b-7d3e-9a10-2b4c6d8e0f12","user_id":"a","sku_id":"s","quantity":1}`,
		"order_id not uuid": `{"order_id":"abc","user_id":"a","sku_id":"s","quantity":1,"reserved_at":1}`,
		"reserved_at float": `{"order_id":"019a6f1e-7c2b-7d3e-9a10-2b4c6d8e0f12","user_id":"a","sku_id":"s","quantity":1,"reserved_at":1.5}`,
		"reserved_at str":   `{"order_id":"019a6f1e-7c2b-7d3e-9a10-2b4c6d8e0f12","user_id":"a","sku_id":"s","quantity":1,"reserved_at":"1"}`,
		"empty user":        `{"order_id":"019a6f1e-7c2b-7d3e-9a10-2b4c6d8e0f12","user_id":"","sku_id":"s","quantity":1,"reserved_at":1}`,
		"missing sku_id":    `{"order_id":"019a6f1e-7c2b-7d3e-9a10-2b4c6d8e0f12","user_id":"a","quantity":1,"reserved_at":1}`,
		"missing quantity":  `{"order_id":"019a6f1e-7c2b-7d3e-9a10-2b4c6d8e0f12","user_id":"a","sku_id":"s","reserved_at":1}`,
		"quantity 0":        `{"order_id":"019a6f1e-7c2b-7d3e-9a10-2b4c6d8e0f12","user_id":"a","sku_id":"s","quantity":0,"reserved_at":1}`,
		"quantity 2":        `{"order_id":"019a6f1e-7c2b-7d3e-9a10-2b4c6d8e0f12","user_id":"a","sku_id":"s","quantity":2,"reserved_at":1}`,
		"quantity str":      `{"order_id":"019a6f1e-7c2b-7d3e-9a10-2b4c6d8e0f12","user_id":"a","sku_id":"s","quantity":"1","reserved_at":1}`,
	}
	for name, body := range bad {
		if _, err := ParseOrderReserved([]byte(body)); !errors.Is(err, ErrMalformed) {
			t.Errorf("%s: want ErrMalformed, got %v", name, err)
		}
	}
}

// The body Inventory publishes is the JSON encoding of messages.OrderReserved
// (internal/inventory/publisher.go), so that encoding must parse back unchanged.
func TestParseAcceptsWhatInventoryPublishes(t *testing.T) {
	sent := messages.OrderReserved{
		OrderID: "019a6f1e-7c2b-7d3e-9a10-2b4c6d8e0f12", SKUID: "sku-1", UserID: "alice",
		Quantity: 1, ReservedAt: 1794076312353,
	}
	body, err := json.Marshal(sent)
	if err != nil {
		t.Fatal(err)
	}
	got, err := ParseOrderReserved(body)
	if err != nil || got != sent {
		t.Fatalf("got %+v, err %v; want %+v", got, err, sent)
	}
}

type fakeOrders struct {
	inserted bool
	err      error
	calls    int
}

func (f *fakeOrders) InsertOrder(context.Context, messages.OrderReserved) (bool, error) {
	f.calls++
	return f.inserted, f.err
}

type fakeStatus struct {
	existed bool
	err     error
	calls   int
}

func (f *fakeStatus) Confirm(context.Context, string) (bool, error) {
	f.calls++
	return f.existed, f.err
}

func TestHandleDecisionTable(t *testing.T) {
	transient := errors.New("connection refused")
	permanent := errors.Join(ErrPermanent, errors.New("unique violation"))
	cases := []struct {
		name        string
		body        string
		orders      fakeOrders
		status      fakeStatus
		retry       int
		want        Action
		redisCalled bool
	}{
		{"new order", goodBody, fakeOrders{inserted: true}, fakeStatus{existed: true}, 0, Ack, true},
		{"duplicate still confirms", goodBody, fakeOrders{inserted: false}, fakeStatus{existed: true}, 0, Ack, true},
		{"redis key missing still acks", goodBody, fakeOrders{inserted: true}, fakeStatus{existed: false}, 0, Ack, true},
		{"malformed to DLQ", `{`, fakeOrders{}, fakeStatus{}, 0, DLQ, false},
		{"constraint violation to DLQ", goodBody, fakeOrders{err: permanent}, fakeStatus{}, 0, DLQ, false},
		{"postgres down retries", goodBody, fakeOrders{err: transient}, fakeStatus{}, 0, Retry, false},
		{"redis down retries", goodBody, fakeOrders{inserted: true}, fakeStatus{err: transient}, 11, Retry, true},
		{"retries exhausted to DLQ", goodBody, fakeOrders{err: transient}, fakeStatus{}, MaxRetries, DLQ, false},
	}
	log := slog.New(slog.NewTextHandler(io.Discard, nil))
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			h := &Handler{Orders: &tc.orders, Status: &tc.status, Log: log}
			if got := h.Handle(context.Background(), []byte(tc.body), tc.retry); got != tc.want {
				t.Fatalf("action = %v, want %v", got, tc.want)
			}
			if (tc.status.calls > 0) != tc.redisCalled {
				t.Fatalf("redis called = %v, want %v", tc.status.calls > 0, tc.redisCalled)
			}
		})
	}
}

// A refused message still names its order in the log when the body has an
// order_id: tracing is by order_id, and a DLQ entry has to be found again.
func TestMalformedLogNamesTheOrder(t *testing.T) {
	var buf bytes.Buffer
	h := &Handler{Orders: &fakeOrders{}, Status: &fakeStatus{}, Log: slog.New(slog.NewJSONHandler(&buf, nil))}
	body := strings.Replace(goodBody, `"quantity":1`, `"quantity":2`, 1)
	if got := h.Handle(context.Background(), []byte(body), 0); got != DLQ {
		t.Fatalf("action = %v, want %v", got, DLQ)
	}
	var line struct {
		OrderID string `json:"order_id"`
	}
	if err := json.Unmarshal(buf.Bytes(), &line); err != nil || line.OrderID != "019a6f1e-7c2b-7d3e-9a10-2b4c6d8e0f12" {
		t.Fatalf("log line %q: order_id = %q, err %v", buf.String(), line.OrderID, err)
	}
	if got := orderIDOf([]byte(`{`)); got != "" {
		t.Fatalf("orderIDOf(bad json) = %q, want empty", got)
	}
}

func TestRedisConfirmOnlyTouchesStatus(t *testing.T) {
	mr := miniredis.RunT(t)
	rdb := redis.NewClient(&redis.Options{Addr: mr.Addr()})
	s := &RedisStatus{RDB: rdb}
	ctx := context.Background()

	mr.HSet("order:o1", "status", "reserved", "sku_id", "sku-1", "user_id", "alice", "reserved_at", "1794076312353")
	existed, err := s.Confirm(ctx, "o1")
	if err != nil || !existed {
		t.Fatalf("existed=%v err=%v", existed, err)
	}
	if got := mr.HGet("order:o1", "status"); got != "confirmed" {
		t.Fatalf("status = %q", got)
	}
	if got := mr.HGet("order:o1", "reserved_at"); got != "1794076312353" {
		t.Fatalf("reserved_at overwritten: %q", got)
	}

	existed, err = s.Confirm(ctx, "missing")
	if err != nil || existed {
		t.Fatalf("missing key: existed=%v err=%v", existed, err)
	}
	if mr.Exists("order:missing") {
		t.Fatal("confirm created a key that did not exist")
	}
}

func TestHeaderInt(t *testing.T) {
	for _, v := range []any{int8(3), int16(3), int32(3), int64(3), uint8(3), 3} {
		if got := headerInt(amqp.Table{"k": v}, "k"); got != 3 {
			t.Errorf("%T: got %d", v, got)
		}
	}
	if got := headerInt(amqp.Table{}, "k"); got != 0 {
		t.Errorf("missing: got %d", got)
	}
}
