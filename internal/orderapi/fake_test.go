// fake_test.go: what the handler tests share -- a fake Inventory, a test
// server on miniredis, and helpers to send requests.
package orderapi

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/alicebob/miniredis/v2"
	"github.com/redis/go-redis/v9"

	"flashsale/internal/platform"
)

// fakeInventory answers like POST /reservations (design_docs/inventory-api.md)
// from plain Go state. It only exists to exercise the Order API; it is not a
// model of Inventory's Lua. Like the real Inventory it writes the status field
// of the order:{order_id} hash, which the Order API reads.
type fakeInventory struct {
	mu       sync.Mutex    // the concurrency test calls it from several goroutines
	delay    time.Duration // how long each call takes (outside mu, so calls can overlap)
	inFlight atomic.Int32
	maxSeen  atomic.Int32 // most calls ever running at the same time
	rdb      *redis.Client
	stock    int
	buyers   map[string]bool
	reserved map[string]bool // order_ids holding a unit of stock
	calls    int
	deducted int // how many times stock was actually taken
	orderIDs []string
	reqIDs   []string
	// next-call mode: "" normal | "down" (no answer, nothing done) |
	// "lost_reply" (work done, no answer) | "lost_reply_confirmed" (work done
	// and already confirmed, no answer) | "mq_fail" (rolled back, 503) |
	// "mq_timeout" (kept, 503) | "bad_request" (400: contract mismatch)
	mode string
}

func newFakeInventory(rdb *redis.Client, stock int) *fakeInventory {
	return &fakeInventory{rdb: rdb, stock: stock, buyers: map[string]bool{}, reserved: map[string]bool{}}
}

func (f *fakeInventory) setStatus(id string, st Status) {
	f.rdb.HSet(context.Background(), OrderKey(id), "status", string(st))
}

func (f *fakeInventory) Reserve(_ context.Context, r ReserveRequest, requestID string) (ReserveReply, error) {
	n := f.inFlight.Add(1)
	defer f.inFlight.Add(-1)
	for {
		if m := f.maxSeen.Load(); n <= m || f.maxSeen.CompareAndSwap(m, n) {
			break
		}
	}
	time.Sleep(f.delay)
	f.mu.Lock()
	defer f.mu.Unlock()
	f.calls++
	f.orderIDs = append(f.orderIDs, r.OrderID)
	f.reqIDs = append(f.reqIDs, requestID)
	mode := f.mode
	f.mode = ""
	switch mode {
	case "down":
		return ReserveReply{}, context.DeadlineExceeded
	case "bad_request":
		return ReserveReply{HTTPStatus: 400, ErrorCode: "INVALID_REQUEST"}, nil
	}

	already := f.reserved[r.OrderID]
	switch {
	case already:
	case f.buyers[r.UserID]:
		return ReserveReply{HTTPStatus: 409, ErrorCode: CodeLimitExceeded}, nil
	case r.SKUID != "sku-1":
		return ReserveReply{HTTPStatus: 404, ErrorCode: CodeSKUNotFound}, nil
	case f.stock <= 0:
		return ReserveReply{HTTPStatus: 409, ErrorCode: CodeSoldOut}, nil
	default:
		f.stock--
		f.deducted++
		f.buyers[r.UserID] = true
		f.reserved[r.OrderID] = true
		f.setStatus(r.OrderID, StatusReserved)
	}

	switch mode {
	case "mq_fail":
		if !already {
			f.stock++
			delete(f.buyers, r.UserID)
			delete(f.reserved, r.OrderID)
			f.setStatus(r.OrderID, StatusReleased)
		}
		return ReserveReply{HTTPStatus: 503, ErrorCode: "MQ_UNAVAILABLE"}, nil
	case "mq_timeout":
		return ReserveReply{HTTPStatus: 503, ErrorCode: "MQ_TIMEOUT"}, nil
	case "lost_reply":
		return ReserveReply{}, errors.New("timeout")
	case "lost_reply_confirmed":
		f.setStatus(r.OrderID, StatusConfirmed)
		return ReserveReply{}, errors.New("timeout")
	}
	if already {
		return ReserveReply{HTTPStatus: 200, Status: string(StatusReserved)}, nil
	}
	return ReserveReply{HTTPStatus: 201, Status: string(StatusReserved)}, nil
}

type env struct {
	mr    *miniredis.Miniredis
	store *Store
	inv   *fakeInventory
	srv   *platform.Server
}

func setup(t *testing.T, stock int) *env {
	mr := miniredis.RunT(t)
	rdb := redis.NewClient(&redis.Options{Addr: mr.Addr(), MaxRetries: -1})
	e := &env{mr: mr, store: NewStore(rdb), inv: newFakeInventory(rdb, stock)}
	e.mount(offLimiter{})
	return e
}

func (e *env) mount(lim Limiter) {
	e.srv = platform.New("order-api-test", "0")
	cfg := Config{RedisTimeout: 200 * time.Millisecond, InventoryTimeout: time.Second, IdemTTL: time.Hour, LockTTL: 2 * time.Second}
	New(cfg, e.store, e.inv, lim).Register(e.srv.Router)
}

type resp struct {
	code int
	hdr  http.Header
	body map[string]any
}

func (e *env) do(method, path, idemKey, body string) resp {
	req := httptest.NewRequest(method, path, strings.NewReader(body))
	req.Header.Set("Content-Type", "application/json")
	if idemKey != "" {
		req.Header.Set(IdempotencyKeyHeader, idemKey)
	}
	w := httptest.NewRecorder()
	e.srv.Router.ServeHTTP(w, req)
	var m map[string]any
	_ = json.Unmarshal(w.Body.Bytes(), &m)
	return resp{w.Code, w.Header(), m}
}

func (e *env) post(idemKey, body string) resp { return e.do(http.MethodPost, "/orders", idemKey, body) }

func (r resp) errCode() string { s, _ := r.body["error_code"].(string); return s }

const alice = `{"sku_id":"sku-1","user_id":"alice"}`
