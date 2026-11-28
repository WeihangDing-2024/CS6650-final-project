package inventory

import (
	"context"
	"fmt"
	"net/http"
	"testing"

	"github.com/alicebob/miniredis/v2"
	"github.com/redis/go-redis/v9"
)

var errMQDown = fmt.Errorf("%w: connection closed", ErrMQUnavailable)

// expectReleased checks that alice's order on sku-1 was rolled back: stock is
// back to want, alice can buy again, and the order hash says released.
func expectReleased(t *testing.T, mr *miniredis.Miniredis, wantStock string) {
	t.Helper()
	if got, _ := mr.Get(stockKey("sku-1")); got != wantStock {
		t.Errorf("stock = %s, want %s", got, wantStock)
	}
	if ok, _ := mr.IsMember(buyersKey("sku-1"), "alice"); ok {
		t.Error("alice still in buyers:sku-1")
	}
	if got := mr.HGet(orderKey(order1), "status"); got != "released" {
		t.Errorf("status = %q, want released", got)
	}
	if mr.HGet(orderKey(order1), "reserved_at") == "" {
		t.Error("reserved_at was removed, want it kept for debugging")
	}
}

func TestMQUnavailableRollsBack(t *testing.T) {
	for _, strategy := range []Strategy{StrategyLua, StrategyNaive} {
		t.Run(string(strategy), func(t *testing.T) {
			mr, r := setupConfig(t, "10", &fakePublisher{err: errMQDown}, Config{Strategy: strategy})
			expectError(t, post(t, r, body(order1, "alice", "sku-1")), http.StatusServiceUnavailable, CodeMQUnavailable)
			expectReleased(t, mr, "10")
		})
	}
}

func TestRetryAfterRollbackReservesAgain(t *testing.T) {
	pub := &fakePublisher{err: errMQDown}
	mr, r := setupWithPub(t, "10", pub)
	post(t, r, body(order1, "alice", "sku-1"))

	pub.err = nil // MQ is back
	if w := post(t, r, body(order1, "alice", "sku-1")); w.Code != http.StatusCreated {
		t.Fatalf("retry status = %d, want 201; body = %s", w.Code, w.Body)
	}
	if got, _ := mr.Get(stockKey("sku-1")); got != "9" {
		t.Errorf("stock = %s, want 9", got)
	}
	if got := mr.HGet(orderKey(order1), "status"); got != "reserved" {
		t.Errorf("status = %q, want reserved", got)
	}
}

// On ALREADY_RESERVED the stock was deducted by an earlier call whose message
// may be queued, so a failed re-publish must not give it back.
func TestMQUnavailableOnRetryDoesNotRollBack(t *testing.T) {
	pub := &fakePublisher{}
	mr, r := setupWithPub(t, "10", pub)
	post(t, r, body(order1, "alice", "sku-1")) // published fine

	pub.err = errMQDown
	expectError(t, post(t, r, body(order1, "alice", "sku-1")), http.StatusServiceUnavailable, CodeMQUnavailable)
	if got, _ := mr.Get(stockKey("sku-1")); got != "9" {
		t.Errorf("stock = %s, want 9 (no rollback)", got)
	}
	if got := mr.HGet(orderKey(order1), "status"); got != "reserved" {
		t.Errorf("status = %q, want reserved", got)
	}
}

// If Redis is gone by the time of the rollback, the stock stays deducted and
// the caller still gets MQ_UNAVAILABLE (retryable).
func TestRollbackFailureStillReturnsMQUnavailable(t *testing.T) {
	pub := &fakePublisher{err: errMQDown}
	mr, r := setupWithPub(t, "10", pub)
	pub.onPublish = mr.Close
	expectError(t, post(t, r, body(order1, "alice", "sku-1")), http.StatusServiceUnavailable, CodeMQUnavailable)
}

// releaseStock called directly, for the states the handler cannot easily reach.
func TestReleaseOnlyTouchesReservedOrders(t *testing.T) {
	cases := map[string]func(mr *miniredis.Miniredis){
		"confirmed": func(mr *miniredis.Miniredis) {
			mr.HSet(orderKey(order1), "status", "confirmed", "sku_id", "sku-1", "user_id", "alice")
		},
		"released": func(mr *miniredis.Miniredis) {
			mr.HSet(orderKey(order1), "status", "released", "sku_id", "sku-1", "user_id", "alice")
		},
		"missing": func(mr *miniredis.Miniredis) {},
		"other user": func(mr *miniredis.Miniredis) {
			mr.HSet(orderKey(order1), "status", "reserved", "sku_id", "sku-1", "user_id", "bob")
		},
		"other sku": func(mr *miniredis.Miniredis) {
			mr.HSet(orderKey(order1), "status", "reserved", "sku_id", "sku-2", "user_id", "alice")
		},
	}
	for name, prepare := range cases {
		t.Run(name, func(t *testing.T) {
			mr := miniredis.RunT(t)
			mr.Set(stockKey("sku-1"), "9")
			mr.SAdd(buyersKey("sku-1"), "alice")
			prepare(mr)
			before := mr.HGet(orderKey(order1), "status")

			rdb := redis.NewClient(&redis.Options{Addr: mr.Addr()})
			t.Cleanup(func() { rdb.Close() })
			got, err := New(rdb, nil, Config{}).releaseStock(context.Background(), reserveRequest{OrderID: order1, UserID: "alice", SKUID: "sku-1"})
			if err != nil || got != releaseNotReserved {
				t.Fatalf("releaseStock = %q, %v; want %q", got, err, releaseNotReserved)
			}
			if s, _ := mr.Get(stockKey("sku-1")); s != "9" {
				t.Errorf("stock = %s, want 9 (unchanged)", s)
			}
			if ok, _ := mr.IsMember(buyersKey("sku-1"), "alice"); !ok {
				t.Error("alice removed from buyers, want unchanged")
			}
			if s := mr.HGet(orderKey(order1), "status"); s != before {
				t.Errorf("status = %q, want %q (unchanged)", s, before)
			}
		})
	}
}

func TestReleaseTwiceGivesBackOnce(t *testing.T) {
	mr, r := setupWithPub(t, "10", &fakePublisher{})
	post(t, r, body(order1, "alice", "sku-1")) // stock 9, reserved

	rdb := redis.NewClient(&redis.Options{Addr: mr.Addr()})
	t.Cleanup(func() { rdb.Close() })
	s := New(rdb, nil, Config{})
	req := reserveRequest{OrderID: order1, UserID: "alice", SKUID: "sku-1"}
	for i, want := range []string{releaseReleased, releaseNotReserved} {
		if got, err := s.releaseStock(context.Background(), req); err != nil || got != want {
			t.Fatalf("release %d = %q, %v; want %q", i+1, got, err, want)
		}
	}
	expectReleased(t, mr, "10")
}

// The caller may have given up already (canceled context); the rollback must
// still run, since the message was not sent.
func TestReleaseIgnoresCanceledRequest(t *testing.T) {
	mr, r := setupWithPub(t, "10", &fakePublisher{})
	post(t, r, body(order1, "alice", "sku-1"))

	rdb := redis.NewClient(&redis.Options{Addr: mr.Addr()})
	t.Cleanup(func() { rdb.Close() })
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	got, err := New(rdb, nil, Config{}).releaseStock(ctx, reserveRequest{OrderID: order1, UserID: "alice", SKUID: "sku-1"})
	if err != nil || got != releaseReleased {
		t.Fatalf("releaseStock = %q, %v; want %q", got, err, releaseReleased)
	}
	expectReleased(t, mr, "10")
}
