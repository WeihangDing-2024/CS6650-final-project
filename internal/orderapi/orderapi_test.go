package orderapi

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/alicebob/miniredis/v2"
	"github.com/google/uuid"
	"github.com/prometheus/client_golang/prometheus/testutil"
	"github.com/redis/go-redis/v9"

	"flashsale/internal/platform"
)

// fakeInventory answers like POST /reservations (design_docs/inventory-api.md)
// from plain Go state. It only exists to exercise the Order API; it is not a
// model of Inventory's Lua. Like the real Inventory it writes the status field
// of the order:{order_id} hash, which the Order API reads.
type fakeInventory struct {
	mu       sync.Mutex // the concurrency test calls it from several goroutines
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
	cfg := Config{RedisTimeout: 200 * time.Millisecond, InventoryTimeout: time.Second, IdemTTL: time.Hour}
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

func TestValidation(t *testing.T) {
	e := setup(t, 10)
	for _, c := range []struct{ key, body string }{
		{"", alice},
		{"short", alice},
		{"key-12345", `{"user_id":"alice"}`},
		{"key-12345", `{"sku_id":"sku-1"}`},
		{"key-12345", `{"sku_id":"a:b","user_id":"alice"}`},
		{"key-12345", `not json`},
	} {
		if r := e.post(c.key, c.body); r.code != 400 || r.errCode() != CodeInvalidRequest || r.body["message"] == "" {
			t.Errorf("key=%q body=%s: got %d %v", c.key, c.body, r.code, r.body)
		}
	}
	if e.inv.calls != 0 {
		t.Fatal("invalid requests must not reach Inventory")
	}
}

func TestHappyPathAndReplay(t *testing.T) {
	e := setup(t, 10)
	r1 := e.post("key-00000001", alice)
	if r1.code != 202 || r1.body["status"] != "reserved" || r1.hdr.Get("Idempotent-Replayed") != "" || r1.hdr.Get("X-Request-ID") == "" {
		t.Fatalf("first: %d %v %v", r1.code, r1.body, r1.hdr)
	}
	id := r1.body["order_id"].(string)

	// Retry while reserved: Inventory is asked again with the same order_id.
	r2 := e.post("key-00000001", alice)
	if r2.code != 202 || r2.body["order_id"] != id || r2.hdr.Get("Idempotent-Replayed") != "true" || e.inv.calls != 2 {
		t.Fatalf("replay while reserved: %d %v calls=%d", r2.code, r2.body, e.inv.calls)
	}
	// Once confirmed, a retry is answered from Redis alone.
	e.inv.setStatus(id, StatusConfirmed)
	r3 := e.post("key-00000001", alice)
	if r3.code != 202 || r3.body["status"] != "confirmed" || e.inv.calls != 2 {
		t.Fatalf("replay when confirmed: %d %v calls=%d", r3.code, r3.body, e.inv.calls)
	}
	if e.inv.deducted != 1 {
		t.Fatalf("all retries must carry the same order_id; deducted=%d", e.inv.deducted)
	}

	if r := e.post("key-00000001", `{"sku_id":"sku-2","user_id":"alice"}`); r.code != 422 || r.errCode() != CodeKeyReused {
		t.Fatalf("key reuse: %d %v", r.code, r.body)
	}
	if r := e.post("key-00000002", alice); r.code != 409 || r.errCode() != CodeLimitExceeded {
		t.Fatalf("limit: %d %v", r.code, r.body)
	}
}

func TestGetOrder(t *testing.T) {
	e := setup(t, 10)
	id := e.post("key-00000001", alice).body["order_id"].(string)
	if r := e.do(http.MethodGet, "/orders/"+id, "", ""); r.code != 200 || r.body["status"] != "reserved" || r.body["order_id"] != id {
		t.Fatalf("get: %d %v", r.code, r.body)
	}
	if r := e.do(http.MethodGet, "/orders/0193a000-0000-7000-8000-000000000000", "", ""); r.code != 404 || r.errCode() != CodeOrderNotFound {
		t.Fatalf("get unknown: %d %v", r.code, r.body)
	}
	if r := e.do(http.MethodGet, "/orders/not-a-uuid", "", ""); r.code != 400 {
		t.Fatalf("get bad id: %d", r.code)
	}
}

func TestRejectionIsRemembered(t *testing.T) {
	e := setup(t, 0)
	if r := e.post("key-00000001", alice); r.code != 409 || r.errCode() != CodeSoldOut {
		t.Fatalf("sold out: %d %v", r.code, r.body)
	}
	r := e.post("key-00000001", alice)
	if r.code != 409 || r.errCode() != CodeSoldOut || e.inv.calls != 1 || r.hdr.Get("Idempotent-Replayed") != "true" {
		t.Fatalf("retry of sold out must not call Inventory: %d %v calls=%d", r.code, r.body, e.inv.calls)
	}
	if r := e.post("key-00000002", `{"sku_id":"nope","user_id":"alice"}`); r.code != 404 || r.errCode() != CodeSKUNotFound {
		t.Fatalf("unknown sku: %d %v", r.code, r.body)
	}
}

// Inventory did the work but its reply was lost. "reserved" alone can't prove
// the MQ publish happened, so the client is told to retry; the retry makes
// Inventory re-publish (inventory-api.md: re-publish on "already reserved").
func TestLostReply(t *testing.T) {
	e := setup(t, 10)
	e.inv.mode = "lost_reply"
	if r := e.post("key-00000001", alice); r.code != 503 || r.errCode() != CodeInventoryUnavailable || r.hdr.Get("Retry-After") != "1" {
		t.Fatalf("lost reply: %d %v", r.code, r.body)
	}
	if r := e.post("key-00000001", alice); r.code != 202 || e.inv.deducted != 1 {
		t.Fatalf("retry: %d %v deducted=%d", r.code, r.body, e.inv.deducted)
	}
	// If it is already confirmed, the timeout path can say yes at once.
	e.inv.mode = "lost_reply_confirmed"
	if r := e.post("key-00000002", `{"sku_id":"sku-1","user_id":"bob"}`); r.code != 202 || r.body["status"] != "confirmed" {
		t.Fatalf("lost reply, confirmed: %d %v", r.code, r.body)
	}
}

func TestInventoryDownThenRetry(t *testing.T) {
	e := setup(t, 10)
	e.inv.mode = "down"
	r := e.post("key-00000001", alice)
	if r.code != 503 || r.errCode() != CodeInventoryUnavailable {
		t.Fatalf("down: %d %v", r.code, r.body)
	}
	first := r.body["order_id"]
	if r = e.post("key-00000001", alice); r.code != 202 || r.body["order_id"] != first {
		t.Fatalf("retry must reuse the order_id: %d %v", r.code, r.body)
	}
}

// Both of Inventory's MQ 503s are retried with the same order_id.
func TestInventory503ThenRetry(t *testing.T) {
	for _, mode := range []string{"mq_fail", "mq_timeout"} {
		t.Run(mode, func(t *testing.T) {
			e := setup(t, 1)
			e.inv.mode = mode
			r := e.post("key-00000001", alice)
			if r.code != 503 || r.errCode() != CodeInventoryUnavailable || r.hdr.Get("Retry-After") != "1" {
				t.Fatalf("%s: %d %v", mode, r.code, r.body)
			}
			first := r.body["order_id"]
			if r = e.post("key-00000001", alice); r.code != 202 || r.body["order_id"] != first {
				t.Fatalf("retry: %d %v", r.code, r.body)
			}
		})
	}
}

func TestRedisDownIs503(t *testing.T) {
	e := setup(t, 10)
	e.mr.Close()
	r := e.post("key-00000001", alice)
	if r.code != 503 || r.errCode() != CodeRedisUnavailable || r.hdr.Get("Retry-After") != "1" {
		t.Fatalf("redis down: %d %v", r.code, r.body)
	}
	if e.inv.calls != 0 {
		t.Fatal("must not reach Inventory without an idempotency record")
	}
}

func TestRateLimitModes(t *testing.T) {
	for _, tc := range []struct {
		mode string
		rps  float64
	}{{"local", 1}, {"redis", 2}} { // both let exactly 2 through right away
		t.Run(tc.mode, func(t *testing.T) {
			e := setup(t, 1000)
			lim, err := NewLimiter(tc.mode, tc.rps, 2, e.store)
			if err != nil {
				t.Fatal(err)
			}
			if rl, ok := lim.(*redisLimiter); ok { // one fixed second, so the test can't straddle two windows
				rl.now = func() time.Time { return time.Unix(1_800_000_000, 0) }
			}
			e.mount(lim)
			var got []int
			for _, k := range []string{"key-0000000a", "key-0000000b", "key-0000000c"} {
				r := e.post(k, `{"sku_id":"sku-1","user_id":"`+k+`"}`)
				got = append(got, r.code)
				if r.code == 429 && (r.hdr.Get("Retry-After") == "" || r.errCode() != CodeRateLimited) {
					t.Errorf("bad 429: %v %v", r.hdr, r.body)
				}
			}
			if got[0] != 202 || got[1] != 202 || got[2] != 429 {
				t.Fatalf("codes=%v, want [202 202 429]", got)
			}
		})
	}
	if _, err := NewLimiter("bogus", 1, 1, nil); err == nil {
		t.Fatal("unknown mode must be rejected")
	}
}

// What the Order API sends to Inventory: a UUIDv7 order_id and the request id.
func TestSentToInventory(t *testing.T) {
	e := setup(t, 10)
	r := e.post("key-00000001", alice)
	if r.code != 202 || len(e.inv.orderIDs) != 1 {
		t.Fatalf("got %d %v", r.code, r.body)
	}
	if id, err := uuid.Parse(e.inv.orderIDs[0]); err != nil || id.Version() != 7 || id.String() != r.body["order_id"] {
		t.Fatalf("order_id %q must be the UUIDv7 returned to the client (%v)", e.inv.orderIDs[0], r.body["order_id"])
	}
	if got := e.inv.reqIDs[0]; got == "" || got != r.hdr.Get(platform.RequestIDHeader) {
		t.Fatalf("request id not forwarded: sent %q, returned %q", got, r.hdr.Get(platform.RequestIDHeader))
	}
}

// Inventory answering 400 means the two sides disagree on the contract.
func TestInventoryContractMismatch(t *testing.T) {
	e := setup(t, 10)
	e.inv.mode = "bad_request"
	if r := e.post("key-00000001", alice); r.code != 500 || r.errCode() != CodeInternal {
		t.Fatalf("got %d %v", r.code, r.body)
	}
}

// Concurrent requests with one key (a client that retries before the first
// answer arrives) all get the same order_id, and stock is taken once.
func TestConcurrentSameKey(t *testing.T) {
	e := setup(t, 10)
	const n = 20
	ids := make([]any, n)
	var wg sync.WaitGroup
	for i := range n {
		wg.Add(1)
		go func() {
			defer wg.Done()
			ids[i] = e.post("key-00000001", alice).body["order_id"]
		}()
	}
	wg.Wait()
	for _, id := range ids {
		if id == nil || id != ids[0] {
			t.Fatalf("order_ids differ: %v", ids)
		}
	}
	if e.inv.deducted != 1 {
		t.Fatalf("deducted=%d, want 1", e.inv.deducted)
	}
}

func TestOrdersTotal(t *testing.T) {
	e := setup(t, 1)
	before := map[string]float64{}
	outcomes := []string{"reserved", "replayed", "sold_out", "key_reused", "invalid"}
	for _, o := range outcomes {
		before[o] = testutil.ToFloat64(ordersTotal.WithLabelValues(o))
	}
	e.post("key-00000001", alice)                                  // reserved
	e.post("key-00000001", alice)                                  // replayed
	e.post("key-00000002", `{"sku_id":"sku-1","user_id":"bob"}`)   // sold_out
	e.post("key-00000001", `{"sku_id":"sku-2","user_id":"alice"}`) // key_reused
	e.post("", alice)                                              // invalid
	for _, o := range outcomes {
		if d := testutil.ToFloat64(ordersTotal.WithLabelValues(o)) - before[o]; d != 1 {
			t.Errorf("orders_total{outcome=%q} rose by %v, want 1", o, d)
		}
	}
}
