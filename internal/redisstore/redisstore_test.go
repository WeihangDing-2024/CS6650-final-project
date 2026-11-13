package redisstore

import (
	"context"
	"fmt"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/alicebob/miniredis/v2"
	"github.com/redis/go-redis/v9"
)

func newTestStore(t *testing.T) *Store {
	t.Helper()
	mr := miniredis.RunT(t)
	return New(redis.NewClient(&redis.Options{Addr: mr.Addr()}))
}

// The rules in design_docs/redis-keys.md, in order.
func TestReserveRules(t *testing.T) {
	ctx := context.Background()
	s := newTestStore(t)
	_ = s.Seed(ctx, "sku-1", 1)

	steps := []struct {
		name, order, sku, user, want string
		wantStatus                   Status
	}{
		{"first buy succeeds", "o1", "sku-1", "u1", ReserveOK, StatusReserved},
		{"retry of the same order changes nothing", "o1", "sku-1", "u1", ReserveAlreadyReserved, StatusReserved},
		{"same user, new order hits the limit", "o2", "sku-1", "u1", ReserveLimitExceeded, ""},
		{"another user finds it sold out", "o3", "sku-1", "u2", ReserveSoldOut, ""},
		{"unknown sku", "o4", "nope", "u3", ReserveSKUNotFound, ""},
	}
	for _, st := range steps {
		got, status, err := s.Reserve(ctx, st.order, st.sku, st.user)
		if err != nil || got != st.want || status != st.wantStatus {
			t.Fatalf("%s: got %q/%q, %v; want %q/%q", st.name, got, status, err, st.want, st.wantStatus)
		}
	}
	if inv, _ := s.Check(ctx, "sku-1"); inv != (Invariant{Stock: 0, Buyers: 1}) {
		t.Fatalf("invariant after reserve: %+v", inv)
	}

	// Release gives the unit back exactly once.
	if got, _ := s.Release(ctx, "o1", "sku-1", "u1"); got != "RELEASED" {
		t.Fatalf("release: %q", got)
	}
	if got, _ := s.Release(ctx, "o1", "sku-1", "u1"); got != "NOT_RESERVED" {
		t.Fatalf("second release must be a no-op, got %q", got)
	}
	if inv, _ := s.Check(ctx, "sku-1"); inv != (Invariant{Stock: 1, Buyers: 0}) {
		t.Fatalf("invariant after release: %+v", inv)
	}

	// A released order can be reserved again with the same order_id.
	if got, _, _ := s.Reserve(ctx, "o1", "sku-1", "u1"); got != ReserveOK {
		t.Fatalf("re-reserve after release: %q", got)
	}
	// A confirmed order counts as already reserved, and can't be released.
	_ = s.SetStatus(ctx, "o1", StatusConfirmed)
	if got, status, _ := s.Reserve(ctx, "o1", "sku-1", "u1"); got != ReserveAlreadyReserved || status != StatusConfirmed {
		t.Fatalf("reserve after confirm: %q %q", got, status)
	}
	if got, _ := s.Release(ctx, "o1", "sku-1", "u1"); got != "NOT_RESERVED" {
		t.Fatalf("release of a confirmed order: %q", got)
	}
}

// 3000 different users race for 1000 tickets: exactly 1000 win.
func TestNoOversellUnderConcurrency(t *testing.T) {
	ctx := context.Background()
	s := newTestStore(t)
	const stock, users = 1000, 3000
	_ = s.Seed(ctx, "hot", stock)

	var wg sync.WaitGroup
	var wins atomic.Int64
	for i := range users {
		wg.Add(1)
		go func() {
			defer wg.Done()
			r, _, err := s.Reserve(ctx, fmt.Sprintf("o%d", i), "hot", fmt.Sprintf("u%d", i))
			if err != nil {
				t.Error(err)
			} else if r == ReserveOK {
				wins.Add(1)
			}
		}()
	}
	wg.Wait()

	inv, _ := s.Check(ctx, "hot")
	if wins.Load() != stock || inv != (Invariant{Stock: 0, Buyers: stock}) {
		t.Fatalf("wins=%d invariant=%+v, want %d sold and stock 0", wins.Load(), inv, stock)
	}
}

func TestClaimKey(t *testing.T) {
	ctx := context.Background()
	s := newTestStore(t)

	c, err := s.ClaimKey(ctx, "u1", "key-1", "order-A", "h1", time.Hour)
	if err != nil || !c.IsNew || c.OrderID != "order-A" {
		t.Fatalf("first claim: %+v %v", c, err)
	}
	// Same key again with a different candidate: the original comes back.
	c, _ = s.ClaimKey(ctx, "u1", "key-1", "order-B", "h2", time.Hour)
	if c.IsNew || c.OrderID != "order-A" || c.ReqHash != "h1" || c.Result != "" {
		t.Fatalf("second claim: %+v", c)
	}
	// A remembered rejection comes back too.
	_ = s.RememberResult(ctx, "u1", "key-1", "SOLD_OUT")
	if c, _ = s.ClaimKey(ctx, "u1", "key-1", "order-C", "h1", time.Hour); c.Result != "SOLD_OUT" {
		t.Fatalf("remembered result: %+v", c)
	}
	// Same key, different user: independent.
	if c, _ = s.ClaimKey(ctx, "u2", "key-1", "order-D", "h1", time.Hour); !c.IsNew {
		t.Fatal("keys must be scoped per user")
	}
	// Claiming never touches B's order: key.
	if st, _ := s.OrderStatus(ctx, "order-A"); st != StatusNone {
		t.Fatalf("claim must not create order:<id>, got %q", st)
	}
}
