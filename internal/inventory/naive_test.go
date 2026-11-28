package inventory

import (
	"fmt"
	"net/http"
	"strconv"
	"sync"
	"testing"
	"time"

	"github.com/alicebob/miniredis/v2"
)

func TestParseStrategy(t *testing.T) {
	for _, s := range []string{"lua", "naive", "db-lock", "db-optimistic"} {
		if got, err := ParseStrategy(s); err != nil || string(got) != s {
			t.Errorf("ParseStrategy(%q) = %q, %v", s, got, err)
		}
	}
	for _, s := range []string{"", "LUA", "atomic", "db"} {
		if _, err := ParseStrategy(s); err == nil {
			t.Errorf("ParseStrategy(%q) succeeded, want an error", s)
		}
	}
}

// One request (sequential) and the HTTP status it must get.
type step struct {
	orderID, userID, skuID string
	want                   int
}

// Without concurrency every strategy must behave exactly like reserve.lua, so
// the experiment compares only where the stock lives and how it is kept atomic.
func TestStrategiesAgreeSequentially(t *testing.T) {
	cases := []struct {
		name      string
		stock     string
		prepare   func(mr *miniredis.Miniredis)
		steps     []step
		wantStock string
	}{
		{name: "ok", stock: "10",
			steps:     []step{{order1, "alice", "sku-1", http.StatusCreated}},
			wantStock: "9"},
		{name: "retry deducts once", stock: "10",
			steps:     []step{{order1, "alice", "sku-1", http.StatusCreated}, {order1, "alice", "sku-1", http.StatusOK}},
			wantStock: "9"},
		{name: "confirmed order retry", stock: "10",
			prepare: func(mr *miniredis.Miniredis) {
				mr.HSet(orderKey(order1), "status", "confirmed", "sku_id", "sku-1", "user_id", "alice", "reserved_at", "1794076312353")
			},
			steps:     []step{{order1, "alice", "sku-1", http.StatusOK}},
			wantStock: "10"},
		{name: "released order reserves again", stock: "10",
			prepare: func(mr *miniredis.Miniredis) {
				mr.HSet(orderKey(order1), "status", "released", "sku_id", "sku-1", "user_id", "alice")
			},
			steps:     []step{{order1, "alice", "sku-1", http.StatusCreated}},
			wantStock: "9"},
		{name: "limit exceeded", stock: "10",
			steps:     []step{{order1, "alice", "sku-1", http.StatusCreated}, {order2, "alice", "sku-1", http.StatusConflict}},
			wantStock: "9"},
		{name: "sold out", stock: "1",
			steps:     []step{{order1, "alice", "sku-1", http.StatusCreated}, {order2, "bob", "sku-1", http.StatusConflict}},
			wantStock: "0"},
		{name: "sku not found", stock: "10",
			steps:     []step{{order1, "alice", "sku-404", http.StatusNotFound}},
			wantStock: "10"},
	}
	for _, strategy := range []Strategy{StrategyLua, StrategyNaive, StrategyDBLock, StrategyDBOptimistic} {
		for _, tc := range cases {
			t.Run(string(strategy)+"/"+tc.name, func(t *testing.T) {
				cfg := Config{Strategy: strategy}
				var db *fakeDB
				if strategy.UsesPostgres() {
					db = newFakeDB(tc.stock)
					cfg.DB = db
				}
				mr, r := setupConfig(t, tc.stock, &fakePublisher{}, cfg)
				if tc.prepare != nil {
					tc.prepare(mr)
				}
				for i, s := range tc.steps {
					if w := post(t, r, body(s.orderID, s.userID, s.skuID)); w.Code != s.want {
						t.Fatalf("request %d: status = %d, want %d; body = %s", i+1, w.Code, s.want, w.Body)
					}
				}
				got, _ := mr.Get(stockKey("sku-1"))
				if db != nil {
					got = strconv.Itoa(db.get("sku-1"))
				}
				if got != tc.wantStock {
					t.Errorf("stock = %s, want %s", got, tc.wantStock)
				}
			})
		}
	}
}

func TestNaiveRedisDown(t *testing.T) {
	mr, r := setupConfig(t, "10", &fakePublisher{}, Config{Strategy: StrategyNaive})
	mr.Close()
	expectError(t, post(t, r, body(order1, "alice", "sku-1")), http.StatusServiceUnavailable, CodeRedisUnavailable)
}

// rush sends n concurrent requests from n different users for sku-1 and
// returns how many got 201.
func rush(t *testing.T, cfg Config, stock string, n int) (sold int, mr *miniredis.Miniredis) {
	t.Helper()
	mr, r := setupConfig(t, stock, &fakePublisher{}, cfg)
	var (
		wg sync.WaitGroup
		mu sync.Mutex
	)
	for i := range n {
		wg.Add(1)
		go func() {
			defer wg.Done()
			orderID := fmt.Sprintf("019a6f1e-2da5-74ce-b9b4-%012d", i)
			if w := post(t, r, body(orderID, "user-"+strconv.Itoa(i), "sku-1")); w.Code == http.StatusCreated {
				mu.Lock()
				sold++
				mu.Unlock()
			}
		}()
	}
	wg.Wait()
	return sold, mr
}

func TestLuaNeverOversellsUnderConcurrency(t *testing.T) {
	sold, mr := rush(t, Config{Strategy: StrategyLua}, "5", 20)
	if sold != 5 {
		t.Errorf("sold %d, want exactly 5", sold)
	}
	if got, _ := mr.Get(stockKey("sku-1")); got != "0" {
		t.Errorf("stock = %s, want 0", got)
	}
}

// With a 50 ms pause inside the race window, all 20 requests pass the stock
// check before any of them DECRs, so naive must oversell.
func TestNaiveOversellsWithDelay(t *testing.T) {
	sold, mr := rush(t, Config{Strategy: StrategyNaive, NaiveDelay: 50 * time.Millisecond}, "5", 20)
	stock, _ := mr.Get(stockKey("sku-1"))
	if sold <= 5 {
		t.Errorf("sold %d of 5 (stock left %s), want an oversell", sold, stock)
	}
}
