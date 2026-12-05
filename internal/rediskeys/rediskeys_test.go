package rediskeys

import "testing"

// The names are a contract with the Lua scripts, scripts/seed.py and the
// harness, which spell them out themselves: a change here must fail a test.
func TestNames(t *testing.T) {
	for got, want := range map[string]string{
		Stock("sku-1"):         "stock:sku-1",
		Buyers("sku-1"):        "buyers:sku-1",
		Order("o1"):            "order:o1",
		Idem("alice", "k1"):    "idem:alice:k1",
		Inflight("alice", "k"): "inflight:alice:k",
		Rate("1794076312"):     "ratelimit:1794076312",
		FieldStatus:            "status",
		StatusReserved:         "reserved",
		StatusReleased:         "released",
		StatusConfirmed:        "confirmed",
	} {
		if got != want {
			t.Errorf("got %q, want %q", got, want)
		}
	}
}
