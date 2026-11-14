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
