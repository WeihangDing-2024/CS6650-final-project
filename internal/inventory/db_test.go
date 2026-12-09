package inventory

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/alicebob/miniredis/v2"
	"github.com/gin-gonic/gin"
	"github.com/redis/go-redis/v9"

	"flashsale/internal/messages"
)

// fakeDB is an in-memory StockDB. Deduct is atomic (one mutex), like both real
// db strategies; the real SQL is tested against Postgres in postgres_test.go.
type fakeDB struct {
	mu         sync.Mutex
	stock      map[string]int
	deductErr  error
	restoreErr error
	onDeduct   func()                    // runs after a successful deduction (e.g. to take Redis down)
	onEnter    func(ctx context.Context) // runs first, with the ctx Deduct was given
}

func newFakeDB(sku1Stock string) *fakeDB {
	n, _ := strconv.Atoi(sku1Stock)
	return &fakeDB{stock: map[string]int{"sku-1": n}}
}

func (f *fakeDB) Deduct(ctx context.Context, sku string) (string, error) {
	if f.onEnter != nil {
		f.onEnter(ctx)
	}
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

// Redis is gone after Postgres deducted (step 4), so it cannot even be checked
// whether the order was written. The unit and the claim are kept: giving the
// unit back could oversell if the order was written; keeping it can only
// undersell one.
func TestDBOrderWriteUncheckableKeepsDeduction(t *testing.T) {
	db := newFakeDB("10")
	mr, r := setupDB(t, StrategyDBLock, db, &fakePublisher{})
	db.onDeduct = mr.Close
	expectError(t, post(t, r, body(order1, "alice", "sku-1")), http.StatusServiceUnavailable, CodeRedisUnavailable)
	if got := db.get("sku-1"); got != 9 {
		t.Errorf("postgres stock = %d, want 9 (kept)", got)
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

// ctxPublisher behaves like the real publisher on a canceled context: nothing
// is sent, ErrMQUnavailable. before, if set, runs first (e.g. the caller
// leaving just before the publish).
type ctxPublisher struct {
	before    func()
	published int
}

func (p *ctxPublisher) PublishOrderReserved(ctx context.Context, _ messages.OrderReserved) error {
	if p.before != nil {
		p.before()
	}
	if err := ctx.Err(); err != nil {
		return fmt.Errorf("%w: %v", ErrMQUnavailable, err)
	}
	p.published++
	return nil
}

// postCancelable sends POST /reservations with a context the test can cancel,
// as the Order API's disconnect does.
func postCancelable(t *testing.T, r *gin.Engine, ctx context.Context, b string) *httptest.ResponseRecorder {
	t.Helper()
	req := httptest.NewRequest(http.MethodPost, "/reservations", strings.NewReader(b)).WithContext(ctx)
	req.Header.Set("Content-Type", "application/json")
	w := httptest.NewRecorder()
	r.ServeHTTP(w, req)
	return w
}

// The caller gives up while the deduction runs, and the write finishes anyway
// (PostgresStock does not let the cancel cut it off; postgres_test.go checks
// that against a real Postgres). The order is then finished, not undone: the
// HSET and the publish do not use the canceled context, so no Restore is
// needed (under load it would queue for the row lock and often fail, PR #30).
func TestDBCallerCancelDuringDeductFinishesOrder(t *testing.T) {
	db := newFakeDB("10")
	pub := &ctxPublisher{}
	mr, r := setupConfig(t, "10", pub, Config{Strategy: StrategyDBLock, DB: db})
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	db.onEnter = func(context.Context) { cancel() }

	if w := postCancelable(t, r, ctx, body(order1, "alice", "sku-1")); w.Code != http.StatusCreated {
		t.Fatalf("status = %d, want 201; body = %s", w.Code, w.Body)
	}
	expectFinished(t, mr, db, pub)
}

// The caller leaves after the order is written, just before the publish. With
// a db strategy the message is still sent; lua keeps the old behavior (the
// publish fails on the canceled context and release.lua gives the unit back,
// which is one Redis script and does not fail under load).
func TestCallerCancelBeforePublish(t *testing.T) {
	t.Run("db-lock", func(t *testing.T) {
		db := newFakeDB("10")
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		pub := &ctxPublisher{before: cancel}
		mr, r := setupConfig(t, "10", pub, Config{Strategy: StrategyDBLock, DB: db})
		if w := postCancelable(t, r, ctx, body(order1, "alice", "sku-1")); w.Code != http.StatusCreated {
			t.Fatalf("status = %d, want 201; body = %s", w.Code, w.Body)
		}
		expectFinished(t, mr, db, pub)
	})
	t.Run("lua", func(t *testing.T) {
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		pub := &ctxPublisher{before: cancel}
		mr, r := setupConfig(t, "10", pub, Config{Strategy: StrategyLua})
		expectError(t, postCancelable(t, r, ctx, body(order1, "alice", "sku-1")), http.StatusServiceUnavailable, CodeMQUnavailable)
		expectReleased(t, mr, "10")
	})
}

// expectFinished checks that alice's order on sku-1 went through on a db
// strategy: one unit taken in Postgres, order reserved, claim kept, published.
func expectFinished(t *testing.T, mr *miniredis.Miniredis, db *fakeDB, pub *ctxPublisher) {
	t.Helper()
	if got := db.get("sku-1"); got != 9 {
		t.Errorf("postgres stock = %d, want 9", got)
	}
	if got := mr.HGet(orderKey(order1), "status"); got != "reserved" {
		t.Errorf("status = %q, want reserved", got)
	}
	if ok, _ := mr.IsMember(buyersKey("sku-1"), "alice"); !ok {
		t.Error("alice not in buyers:sku-1, want the claim kept")
	}
	if pub.published != 1 {
		t.Errorf("published %d messages, want 1", pub.published)
	}
}

// lostReply is a go-redis hook that makes the first command matching `match`
// return an error. With run, the command is sent and executed first and only
// its reply is replaced (a read timeout after Redis applied it); without, it
// never reaches Redis. meanwhile, if set, runs before the error is returned:
// what other requests do while this one still waits for the reply.
type lostReply struct {
	match     func(redis.Cmder) bool
	run       bool
	meanwhile func()
	fired     atomic.Bool
}

func (h *lostReply) DialHook(next redis.DialHook) redis.DialHook { return next }
func (h *lostReply) ProcessPipelineHook(next redis.ProcessPipelineHook) redis.ProcessPipelineHook {
	return next
}
func (h *lostReply) ProcessHook(next redis.ProcessHook) redis.ProcessHook {
	return func(ctx context.Context, cmd redis.Cmder) error {
		if !h.match(cmd) || h.fired.Load() {
			return next(ctx, cmd)
		}
		if h.run {
			// A NOSCRIPT answer to EVALSHA means nothing ran yet; let go-redis
			// fall back to EVAL and fire on that one.
			if err := next(ctx, cmd); err != nil && strings.HasPrefix(err.Error(), "NOSCRIPT") {
				return err
			}
		}
		h.fired.Store(true)
		if h.meanwhile != nil {
			h.meanwhile()
		}
		err := errors.New("i/o timeout (injected)")
		cmd.SetErr(err)
		return err
	}
}

func isOrderHSet(cmd redis.Cmder) bool {
	return cmd.Name() == "hset" && len(cmd.Args()) > 1 && cmd.Args()[1] == orderKey(order1)
}

// isRelease matches release.lua, run as EVALSHA or, if Redis lacks it, EVAL.
func isRelease(cmd redis.Cmder) bool {
	a := cmd.Args()
	return len(a) > 1 && ((cmd.Name() == "evalsha" && a[1] == releaseScript.Hash()) || (cmd.Name() == "eval" && a[1] == releaseSrc))
}

// setupHooked is setupConfig with a hook on the Redis client.
func setupHooked(t *testing.T, cfg Config, pub Publisher, hook redis.Hook) (*miniredis.Miniredis, *gin.Engine) {
	t.Helper()
	mr := miniredis.RunT(t)
	mr.Set(stockKey("sku-1"), "10")
	rdb := redis.NewClient(&redis.Options{Addr: mr.Addr()})
	rdb.AddHook(hook)
	t.Cleanup(func() { rdb.Close() })
	gin.SetMode(gin.TestMode)
	r := gin.New()
	New(rdb, pub, cfg).Routes(r)
	return mr, r
}

// #26 item 2: the order HSET was applied but its reply was lost. Undoing would
// oversell, so the request carries on as a success.
func TestDBOrderWriteReplyLostButApplied(t *testing.T) {
	db := newFakeDB("10")
	pub := &fakePublisher{}
	mr, r := setupHooked(t, Config{Strategy: StrategyDBLock, DB: db}, pub, &lostReply{match: isOrderHSet, run: true})
	if w := post(t, r, body(order1, "alice", "sku-1")); w.Code != http.StatusCreated {
		t.Fatalf("status = %d, want 201; body = %s", w.Code, w.Body)
	}
	if got := db.get("sku-1"); got != 9 {
		t.Errorf("postgres stock = %d, want 9 (kept)", got)
	}
	if got := mr.HGet(orderKey(order1), "status"); got != "reserved" {
		t.Errorf("status = %q, want reserved", got)
	}
	if ok, _ := mr.IsMember(buyersKey("sku-1"), "alice"); !ok {
		t.Error("alice removed from buyers, want the claim kept")
	}
	if len(pub.sent) != 1 {
		t.Errorf("published %d messages, want 1", len(pub.sent))
	}
}

// #31: same, but while the first request waits for the lost reply, the Order
// API gives up and retries with the same order_id; the retry publishes and the
// Worker confirms the order. The first request then finds "confirmed", not
// "reserved", and must still treat the order as written: giving the unit back
// would sell it twice.
func TestDBOrderWriteReplyLostAndConfirmedMeanwhile(t *testing.T) {
	db := newFakeDB("10")
	pub := &fakePublisher{}
	var r *gin.Engine
	var mr *miniredis.Miniredis
	hook := &lostReply{match: isOrderHSet, run: true, meanwhile: func() {
		if w := post(t, r, body(order1, "alice", "sku-1")); w.Code != http.StatusOK {
			t.Errorf("retry status = %d, want 200 (ALREADY_RESERVED); body = %s", w.Code, w.Body)
		}
		mr.HSet(orderKey(order1), "status", "confirmed") // the Worker
	}}
	mr, r = setupHooked(t, Config{Strategy: StrategyDBLock, DB: db}, pub, hook)

	if w := post(t, r, body(order1, "alice", "sku-1")); w.Code != http.StatusCreated {
		t.Fatalf("status = %d, want 201; body = %s", w.Code, w.Body)
	}
	if got := db.get("sku-1"); got != 9 {
		t.Errorf("postgres stock = %d, want 9 (one order, one unit)", got)
	}
	if got := mr.HGet(orderKey(order1), "status"); got != "confirmed" {
		t.Errorf("status = %q, want confirmed", got)
	}
	if ok, _ := mr.IsMember(buyersKey("sku-1"), "alice"); !ok {
		t.Error("alice removed from buyers, want the claim kept")
	}
}

// The HSET never reached Redis: nothing recorded, so the unit goes back.
func TestDBOrderWriteNotAppliedIsUndone(t *testing.T) {
	db := newFakeDB("10")
	mr, r := setupHooked(t, Config{Strategy: StrategyDBLock, DB: db}, &fakePublisher{}, &lostReply{match: isOrderHSet})
	expectError(t, post(t, r, body(order1, "alice", "sku-1")), http.StatusServiceUnavailable, CodeRedisUnavailable)
	if got := db.get("sku-1"); got != 10 {
		t.Errorf("postgres stock = %d, want 10 (given back)", got)
	}
	if mr.Exists(orderKey(order1)) {
		t.Error("order hash exists, want none")
	}
	if ok, _ := mr.IsMember(buyersKey("sku-1"), "alice"); ok {
		t.Error("alice still in buyers:sku-1")
	}
}

// #26 item 4: release.lua ran but its reply was lost. The rollback must still
// finish: for the db strategies that means giving the unit back to Postgres.
func TestRollbackReplyLostStillCompletes(t *testing.T) {
	for _, strategy := range []Strategy{StrategyLua, StrategyDBLock} {
		t.Run(string(strategy), func(t *testing.T) {
			cfg := Config{Strategy: strategy}
			var db *fakeDB
			if strategy.UsesPostgres() {
				db = newFakeDB("10")
				cfg.DB = db
			}
			mr, r := setupHooked(t, cfg, &fakePublisher{err: errMQDown}, &lostReply{match: isRelease, run: true})
			expectError(t, post(t, r, body(order1, "alice", "sku-1")), http.StatusServiceUnavailable, CodeMQUnavailable)

			got, _ := mr.Get(stockKey("sku-1"))
			if db != nil {
				got = strconv.Itoa(db.get("sku-1"))
			}
			if got != "10" {
				t.Errorf("stock = %s, want 10 (rolled back)", got)
			}
			if st := mr.HGet(orderKey(order1), "status"); st != "released" {
				t.Errorf("status = %q, want released", st)
			}
		})
	}
}

// release.lua never ran: the order stays reserved and the stock deducted.
func TestRollbackNotRunKeepsDeduction(t *testing.T) {
	db := newFakeDB("10")
	mr, r := setupHooked(t, Config{Strategy: StrategyDBLock, DB: db}, &fakePublisher{err: errMQDown}, &lostReply{match: isRelease})
	expectError(t, post(t, r, body(order1, "alice", "sku-1")), http.StatusServiceUnavailable, CodeMQUnavailable)
	if got := db.get("sku-1"); got != 9 {
		t.Errorf("postgres stock = %d, want 9 (not rolled back)", got)
	}
	if st := mr.HGet(orderKey(order1), "status"); st != "reserved" {
		t.Errorf("status = %q, want reserved", st)
	}
}
