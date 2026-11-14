package orderapi

import (
	"context"
	"testing"

	"github.com/alicebob/miniredis/v2"
	"github.com/redis/go-redis/v9"
)

// order:{id} is a Hash owned by Inventory (design_docs/redis-keys.md, R4);
// the Order API reads only its status field.
func TestOrderStatus(t *testing.T) {
	ctx := context.Background()
	mr := miniredis.RunT(t)
	s := NewStore(redis.NewClient(&redis.Options{Addr: mr.Addr()}))

	if st, err := s.OrderStatus(ctx, "missing"); err != nil || st != StatusNone {
		t.Fatalf("missing: %q %v", st, err)
	}
	mr.HSet(OrderKey("o1"), "status", "reserved", "sku_id", "sku-1", "user_id", "u1", "reserved_at", "1")
	if st, err := s.OrderStatus(ctx, "o1"); err != nil || st != StatusReserved {
		t.Fatalf("reserved: %q %v", st, err)
	}
	mr.HSet(OrderKey("o1"), "status", "confirmed")
	if st, _ := s.OrderStatus(ctx, "o1"); st != StatusConfirmed {
		t.Fatalf("confirmed: %q", st)
	}
}
