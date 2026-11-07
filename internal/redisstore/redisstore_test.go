package redisstore

import (
	"context"
	"fmt"
	"sync"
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

func TestReserveRules(t *testing.T) {
	ctx := context.Background()
	s := newTestStore(t)
	if err := s.Seed(ctx, "sku-1", 1); err != nil {
		t.Fatal(err)
	}

	steps := []struct {
		name, order, sku, user, want string
	}{
		{"first buy succeeds", "o1", "sku-1", "u1", ReserveOK},
		{"retry of same order changes nothing", "o1", "sku-1", "u1", ReserveAlreadyReserved},
		{"same user, new order hits the limit", "o2", "sku-1", "u1", ReserveLimitExceeded},
		{"other user finds it sold out", "o3", "sku-1", "u2", ReserveSoldOut},
		{"unknown sku", "o4", "nope", "u3", ReserveSKUNotFound},
	}
	for _, st := range steps {
		got, err := s.Reserve(ctx, st.order, st.sku, st.user)
		if err != nil || got != st.want {
			t.Fatalf("%s: got %q, %v; want %q", st.name, got, err, st.want)
		}
	}

	inv, _ := s.Check(ctx, "sku-1")
	if inv != (Invariant{Stock: 0, Reserved: 1, Buyers: 1}) {
		t.Fatalf("invariant after reserve: %+v", inv)
	}

	// Release gives the unit back, exactly once.
	if got, _ := s.Release(ctx, "o1", "sku-1", "u1"); got != "RELEASED" {
		t.Fatalf("release: %q", got)
	}
	if got, _ := s.Release(ctx, "o1", "sku-1", "u1"); got != "NOT_RESERVED" {
		t.Fatalf("second release: %q", got)
	}
	inv, _ = s.Check(ctx, "sku-1")
	if inv != (Invariant{Stock: 1, Reserved: 0, Buyers: 0}) {
		t.Fatalf("invariant after release: %+v", inv)
	}
	o, _, _ := s.GetOrder(ctx, "o1")
	if o.Status != StatusReleased {
		t.Fatalf("order status after release: %q", o.Status)
	}
}

// 3000 different users race for 1000 tickets: exactly 1000 must win.
func TestNoOversellUnderConcurrency(t *testing.T) {
	ctx := context.Background()
	s := newTestStore(t)
	const stock, users = 1000, 3000
	_ = s.Seed(ctx, "hot", stock)

	var wg sync.WaitGroup
	var mu sync.Mutex
	wins := 0
	for i := range users {
		wg.Add(1)
		go func() {
			defer wg.Done()
			r, err := s.Reserve(ctx, fmt.Sprintf("o%d", i), "hot", fmt.Sprintf("u%d", i))
			if err != nil {
				t.Error(err)
				return
			}
			if r == ReserveOK {
				mu.Lock()
				wins++
				mu.Unlock()
			}
		}()
	}
	wg.Wait()

	inv, _ := s.Check(ctx, "hot")
	if wins != stock || inv.Stock != 0 || inv.Reserved != stock || inv.Buyers != stock {
		t.Fatalf("wins=%d invariant=%+v, want %d sold and stock 0", wins, inv, stock)
	}
}

func TestClaimIsIdempotent(t *testing.T) {
	ctx := context.Background()
	s := newTestStore(t)

	id, isNew, err := s.Claim(ctx, "u1", "key-1", "order-A", "sku-1", "h", time.Hour)
	if err != nil || !isNew || id != "order-A" {
		t.Fatalf("first claim: %q %v %v", id, isNew, err)
	}
	// Same key again with a different candidate id: must get the original back.
	id, isNew, _ = s.Claim(ctx, "u1", "key-1", "order-B", "sku-1", "h", time.Hour)
	if isNew || id != "order-A" {
		t.Fatalf("second claim: %q %v", id, isNew)
	}
	// Same key, different user: independent.
	if _, isNew, _ = s.Claim(ctx, "u2", "key-1", "order-C", "sku-1", "h", time.Hour); !isNew {
		t.Fatal("key should be scoped per user")
	}
	o, found, _ := s.GetOrder(ctx, "order-A")
	if !found || o.Status != StatusPending || o.SKUID != "sku-1" {
		t.Fatalf("order after claim: %+v", o)
	}
	if _, found, _ = s.GetOrder(ctx, "order-B"); found {
		t.Fatal("losing claim must not create an order")
	}
}
