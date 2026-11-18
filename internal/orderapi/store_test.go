package orderapi

import (
	"context"
	"testing"
	"time"

	"github.com/alicebob/miniredis/v2"
	"github.com/redis/go-redis/v9"
)

func newTestStore(t *testing.T) *Store {
	t.Helper()
	mr := miniredis.RunT(t)
	return NewStore(redis.NewClient(&redis.Options{Addr: mr.Addr()}))
}

func TestClaimKey(t *testing.T) {
	ctx := context.Background()
	s := newTestStore(t)

	c, err := s.ClaimKey(ctx, "u1", "key-1", "order-A", "h1", "order-A", time.Hour, time.Second)
	if err != nil || !c.IsNew || c.OrderID != "order-A" {
		t.Fatalf("first claim: %+v %v", c, err)
	}
	// Same key again with a different candidate: the original comes back.
	c, _ = s.ClaimKey(ctx, "u1", "key-1", "order-B", "h2", "order-B", time.Hour, time.Second)
	if c.IsNew || c.OrderID != "order-A" || c.ReqHash != "h1" || c.Result != "" {
		t.Fatalf("second claim: %+v", c)
	}
	_ = s.ReleaseLock(ctx, "u1", "key-1", "order-A")
	// A remembered rejection comes back too.
	_ = s.RememberResult(ctx, "u1", "key-1", "SOLD_OUT")
	if c, _ = s.ClaimKey(ctx, "u1", "key-1", "order-C", "h1", "order-C", time.Hour, time.Second); c.Result != "SOLD_OUT" {
		t.Fatalf("remembered result: %+v", c)
	}
	// Same key, different user: independent.
	if c, _ = s.ClaimKey(ctx, "u2", "key-1", "order-D", "h1", "order-D", time.Hour, time.Second); !c.IsNew {
		t.Fatal("keys must be scoped per user")
	}
	// The key expires.
	if ttl := s.RDB.TTL(ctx, IdemKey("u1", "key-1")).Val(); ttl <= 0 || ttl > time.Hour {
		t.Fatalf("ttl=%v", ttl)
	}
	// Claiming never touches Inventory's order: key.
	if n := s.RDB.Exists(ctx, OrderKey("order-A")).Val(); n != 0 {
		t.Fatal("claim must not create order:<id>")
	}
}

// order:<id> is a Hash owned by Inventory (design_docs/redis-keys.md, R4);
// the Order API reads only its status field.
func TestOrderStatus(t *testing.T) {
	ctx := context.Background()
	s := newTestStore(t)

	if st, err := s.OrderStatus(ctx, "missing"); err != nil || st != StatusNone {
		t.Fatalf("missing: %q %v", st, err)
	}
	s.RDB.HSet(ctx, OrderKey("o1"), "status", "reserved", "sku_id", "sku-1", "user_id", "u1", "reserved_at", 1)
	if st, err := s.OrderStatus(ctx, "o1"); err != nil || st != StatusReserved {
		t.Fatalf("reserved: %q %v", st, err)
	}
	s.RDB.HSet(ctx, OrderKey("o1"), "status", "confirmed")
	if st, _ := s.OrderStatus(ctx, "o1"); st != StatusConfirmed {
		t.Fatalf("confirmed: %q", st)
	}
}

func TestIncrWindow(t *testing.T) {
	ctx := context.Background()
	s := newTestStore(t)
	for want := int64(1); want <= 3; want++ {
		if n, err := s.IncrWindow(ctx, RateKey("100"), 2*time.Second); err != nil || n != want {
			t.Fatalf("incr %d: got %d %v", want, n, err)
		}
	}
	if ttl := s.RDB.TTL(ctx, RateKey("100")).Val(); ttl <= 0 || ttl > 2*time.Second {
		t.Fatalf("ttl=%v", ttl)
	}
}

// At most one request per key holds the in-flight lock; only its owner can
// release it, and a lock left behind by a dead request expires.
func TestInflightLock(t *testing.T) {
	ctx := context.Background()
	mr := miniredis.RunT(t)
	s := NewStore(redis.NewClient(&redis.Options{Addr: mr.Addr()}))
	claim := func(token, hash string) Claim {
		t.Helper()
		c, err := s.ClaimKey(ctx, "u1", "key-1", token, hash, token, time.Hour, 2*time.Second)
		if err != nil {
			t.Fatal(err)
		}
		return c
	}

	if c := claim("req-1", "h1"); !c.IsNew || c.Lock != LockHeld {
		t.Fatalf("new key must take the lock: %+v", c)
	}
	if c := claim("req-2", "h1"); c.Lock != LockBusy || c.OrderID != "req-1" {
		t.Fatalf("second request while the first is in flight: %+v", c)
	}
	if c := claim("req-3", "h2"); c.Lock != LockNotNeeded {
		t.Fatalf("a different body is answered 422 and needs no lock: %+v", c)
	}
	_ = s.ReleaseLock(ctx, "u1", "key-1", "req-2") // not the owner: no effect
	if c := claim("req-4", "h1"); c.Lock != LockBusy {
		t.Fatalf("a non-owner must not release the lock: %+v", c)
	}
	_ = s.ReleaseLock(ctx, "u1", "key-1", "req-1")
	if c := claim("req-5", "h1"); c.Lock != LockHeld {
		t.Fatalf("after release the next request takes it: %+v", c)
	}
	mr.FastForward(3 * time.Second) // req-5 died without releasing
	if c := claim("req-6", "h1"); c.Lock != LockHeld {
		t.Fatalf("an abandoned lock must expire: %+v", c)
	}
	_ = s.ReleaseLock(ctx, "u1", "key-1", "req-6")
	_ = s.RememberResult(ctx, "u1", "key-1", "SOLD_OUT")
	if c := claim("req-7", "h1"); c.Lock != LockNotNeeded || c.Result != "SOLD_OUT" {
		t.Fatalf("a remembered rejection needs no lock: %+v", c)
	}
	if mr.Exists(InflightKey("u1", "key-1")) {
		t.Fatal("no lock may be left behind")
	}
}
