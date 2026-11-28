package inventory

import (
	"context"
	"fmt"
	"net/http"
	"strconv"
	"sync"
	"testing"
	"time"

	"github.com/alicebob/miniredis/v2"
	"github.com/gin-gonic/gin"
)

// fakeDB is an in-memory StockDB. Deduct is atomic (one mutex), like both real
// db strategies; the real SQL is tested against Postgres in postgres_test.go.
type fakeDB struct {
	mu         sync.Mutex
	stock      map[string]int
	deductErr  error
	restoreErr error
	onDeduct   func() // runs after a successful deduction (e.g. to take Redis down)
}

func newFakeDB(sku1Stock string) *fakeDB {
	n, _ := strconv.Atoi(sku1Stock)
	return &fakeDB{stock: map[string]int{"sku-1": n}}
}

func (f *fakeDB) Deduct(_ context.Context, sku string) (string, error) {
	f.mu.Lock()
	if f.deductErr != nil {
		f.mu.Unlock()
		return "", f.deductErr
	}
	n, ok := f.stock[sku]
	switch {
	case !ok:
		f.mu.Unlock()
		return resultSKUNotFound, nil
	case n <= 0:
		f.mu.Unlock()
		return resultSoldOut, nil
	}
	f.stock[sku] = n - 1
	f.mu.Unlock()
	if f.onDeduct != nil {
		f.onDeduct()
	}
	return resultOK, nil
}

func (f *fakeDB) Restore(_ context.Context, sku string) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.restoreErr != nil {
		return f.restoreErr
	}
	f.stock[sku]++
	return nil
}

func (f *fakeDB) get(sku string) int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.stock[sku]
}

func setupDB(t *testing.T, strategy Strategy, db *fakeDB, pub Publisher) (*miniredis.Miniredis, *gin.Engine) {
	t.Helper()
	return setupConfig(t, "10", pub, Config{Strategy: strategy, DB: db})
}

var dbStrategies = []Strategy{StrategyDBLock, StrategyDBOptimistic}

func TestDBStrategyKeepsRedisStockUntouched(t *testing.T) {
	db := newFakeDB("5")
	mr, r := setupDB(t, StrategyDBLock, db, &fakePublisher{})
	if w := post(t, r, body(order1, "alice", "sku-1")); w.Code != http.StatusCreated {
		t.Fatalf("status = %d, want 201; body = %s", w.Code, w.Body)
	}
	if got := db.get("sku-1"); got != 4 {
		t.Errorf("postgres stock = %d, want 4", got)
	}
	if got, _ := mr.Get(stockKey("sku-1")); got != "10" {
		t.Errorf("redis stock = %s, want 10 (db strategies do not use it)", got)
	}
	if ok, _ := mr.IsMember(buyersKey("sku-1"), "alice"); !ok {
		t.Error("alice not in buyers:sku-1")
	}
	if got := mr.HGet(orderKey(order1), "status"); got != "reserved" {
		t.Errorf("status = %q, want reserved", got)
	}
}

// A rejected request must not leave the user's claim in buyers, or they could
// never buy this sku.
func TestDBRejectionUndoesBuyersClaim(t *testing.T) {
	cases := []struct {
		name, sku, stock string
		status           int
		code             string
	}{
		{"sold out", "sku-1", "0", http.StatusConflict, CodeSoldOut},
		{"sku not found", "sku-404", "10", http.StatusNotFound, CodeSKUNotFound},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			mr, r := setupDB(t, StrategyDBLock, newFakeDB(tc.stock), &fakePublisher{})
			expectError(t, post(t, r, body(order1, "alice", tc.sku)), tc.status, tc.code)
			if ok, _ := mr.IsMember(buyersKey(tc.sku), "alice"); ok {
				t.Error("alice left in buyers after a rejection")
			}
			if mr.Exists(orderKey(order1)) {
				t.Error("order hash written for a rejected request")
			}
		})
	}
}

func TestDBErrorsMapTo503(t *testing.T) {
	cases := []struct {
		err  error
		code string
	}{
		{fmt.Errorf("%w: connection refused", ErrDBUnavailable), CodeDBUnavailable},
		{fmt.Errorf("%w: sku sku-1, 11 attempts", ErrTooManyConflicts), CodeTooManyConflicts},
	}
	for _, tc := range cases {
		t.Run(tc.code, func(t *testing.T) {
			db := newFakeDB("10")
			db.deductErr = tc.err
			mr, r := setupDB(t, StrategyDBOptimistic, db, &fakePublisher{})
			expectError(t, post(t, r, body(order1, "alice", "sku-1")), http.StatusServiceUnavailable, tc.code)
			if ok, _ := mr.IsMember(buyersKey("sku-1"), "alice"); ok {
				t.Error("alice left in buyers after a failed deduction")
			}
		})
	}
}

// Redis fails after Postgres deducted (step 4): the unit must go back.
func TestDBGivesStockBackWhenOrderHashFails(t *testing.T) {
	db := newFakeDB("10")
	mr, r := setupDB(t, StrategyDBLock, db, &fakePublisher{})
	db.onDeduct = mr.Close
	expectError(t, post(t, r, body(order1, "alice", "sku-1")), http.StatusServiceUnavailable, CodeRedisUnavailable)
	if got := db.get("sku-1"); got != 10 {
		t.Errorf("postgres stock = %d, want 10 (given back)", got)
	}
}

// SADD claims the user atomically: two orders from one user, even concurrent,
// cannot both pass the limit (unlike naive, whose check is a separate command).
func TestDBLimitHoldsUnderConcurrency(t *testing.T) {
	db := newFakeDB("10")
	db.onDeduct = func() { time.Sleep(20 * time.Millisecond) } // widen the window
	_, r := setupDB(t, StrategyDBLock, db, &fakePublisher{})

	var wg sync.WaitGroup
	codes := make([]int, 2)
	for i, id := range []string{order1, order2} {
		wg.Add(1)
		go func() {
			defer wg.Done()
			codes[i] = post(t, r, body(id, "alice", "sku-1")).Code
		}()
	}
	wg.Wait()
	created := 0
	for _, c := range codes {
		if c == http.StatusCreated {
			created++
		}
	}
	if created != 1 {
		t.Errorf("codes = %v, want exactly one 201", codes)
	}
	if got := db.get("sku-1"); got != 9 {
		t.Errorf("postgres stock = %d, want 9", got)
	}
}

func TestDBMQUnavailableRollsBackToPostgres(t *testing.T) {
	for _, strategy := range dbStrategies {
		t.Run(string(strategy), func(t *testing.T) {
			db := newFakeDB("10")
			mr, r := setupDB(t, strategy, db, &fakePublisher{err: errMQDown})
			expectError(t, post(t, r, body(order1, "alice", "sku-1")), http.StatusServiceUnavailable, CodeMQUnavailable)
			if got := db.get("sku-1"); got != 10 {
				t.Errorf("postgres stock = %d, want 10 (rolled back)", got)
			}
			if got, _ := mr.Get(stockKey("sku-1")); got != "10" {
				t.Errorf("redis stock = %s, want 10 (untouched)", got)
			}
			if ok, _ := mr.IsMember(buyersKey("sku-1"), "alice"); ok {
				t.Error("alice still in buyers:sku-1")
			}
			if got := mr.HGet(orderKey(order1), "status"); got != "released" {
				t.Errorf("status = %q, want released", got)
			}
		})
	}
}

func TestDBRollbackRestoreFailureStillReturnsMQUnavailable(t *testing.T) {
	db := newFakeDB("10")
	db.restoreErr = fmt.Errorf("%w: connection refused", ErrDBUnavailable)
	mr, r := setupDB(t, StrategyDBLock, db, &fakePublisher{err: errMQDown})
	expectError(t, post(t, r, body(order1, "alice", "sku-1")), http.StatusServiceUnavailable, CodeMQUnavailable)
	// Released in Redis (no double release possible), unit left unsold in Postgres.
	if got := mr.HGet(orderKey(order1), "status"); got != "released" {
		t.Errorf("status = %q, want released", got)
	}
	if got := db.get("sku-1"); got != 9 {
		t.Errorf("postgres stock = %d, want 9 (restore failed)", got)
	}
}
