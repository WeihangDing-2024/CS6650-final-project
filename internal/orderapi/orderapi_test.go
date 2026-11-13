package orderapi

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/alicebob/miniredis/v2"
	"github.com/redis/go-redis/v9"

	"flashsale/internal/platform"
	rs "flashsale/internal/redisstore"
)

// fakeInventory follows design_docs/inventory-api.md on the same Redis, and
// can be told to misbehave on its next call.
type fakeInventory struct {
	store *rs.Store
	calls int
	// next-call mode: "" normal | "down" (does nothing, no answer) |
	// "lost_reply" (does the work, no answer) | "lost_reply_confirmed" (work
	// done and Worker already confirmed, no answer) | "mq_fail" | "mq_timeout"
	mode string
}

func (f *fakeInventory) Reserve(ctx context.Context, r ReserveRequest, _ string) (ReserveReply, error) {
	f.calls++
	mode := f.mode
	f.mode = ""
	if mode == "down" {
		return ReserveReply{}, context.DeadlineExceeded
	}
	res, st, err := f.store.Reserve(ctx, r.OrderID, r.SKUID, r.UserID)
	if err != nil {
		return ReserveReply{HTTPStatus: 503, ErrorCode: CodeRedisUnavailable}, nil
	}
	switch res {
	case rs.ReserveSoldOut, rs.ReserveLimitExceeded:
		return ReserveReply{HTTPStatus: 409, ErrorCode: res}, nil
	case rs.ReserveSKUNotFound:
		return ReserveReply{HTTPStatus: 404, ErrorCode: res}, nil
	}
	switch mode {
	case "mq_fail":
		if res == rs.ReserveOK {
			_, _ = f.store.Release(ctx, r.OrderID, r.SKUID, r.UserID)
		}
		return ReserveReply{HTTPStatus: 503, ErrorCode: CodeMQUnavailable}, nil
	case "mq_timeout":
		return ReserveReply{HTTPStatus: 503, ErrorCode: CodeMQTimeout}, nil
	case "lost_reply":
		return ReserveReply{}, errors.New("timeout")
	case "lost_reply_confirmed":
		_ = f.store.SetStatus(ctx, r.OrderID, rs.StatusConfirmed)
		return ReserveReply{}, errors.New("timeout")
	}
	code := 201
	if res == rs.ReserveAlreadyReserved {
		code = 200
	}
	return ReserveReply{HTTPStatus: code, Status: string(st)}, nil
}

type env struct {
	mr    *miniredis.Miniredis
	store *rs.Store
	inv   *fakeInventory
	srv   *platform.Server
}

func setup(t *testing.T, stock int) *env {
	mr := miniredis.RunT(t)
	store := rs.New(redis.NewClient(&redis.Options{Addr: mr.Addr(), MaxRetries: -1}))
	_ = store.Seed(context.Background(), "sku-1", stock)
	e := &env{mr: mr, store: store, inv: &fakeInventory{store: store}}
	e.mount(offLimiter{})
	return e
}

func (e *env) mount(lim Limiter) {
	e.srv = platform.New("order-api-test")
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

func (e *env) stock(t *testing.T) rs.Invariant {
	t.Helper()
	inv, err := e.store.Check(context.Background(), "sku-1")
	if err != nil {
		t.Fatal(err)
	}
	return inv
}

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
	if r1.code != 202 || r1.body["status"] != "reserved" || r1.hdr.Get("Idempotent-Replayed") != "" {
		t.Fatalf("first: %d %v", r1.code, r1.body)
	}
	id := r1.body["order_id"].(string)

	// Retry while reserved: Inventory is asked again (it re-publishes), same order.
	r2 := e.post("key-00000001", alice)
	if r2.code != 202 || r2.body["order_id"] != id || r2.hdr.Get("Idempotent-Replayed") != "true" || e.inv.calls != 2 {
		t.Fatalf("replay while reserved: %d %v calls=%d", r2.code, r2.body, e.inv.calls)
	}
	// Once the Worker confirmed, a retry is answered from Redis alone.
	_ = e.store.SetStatus(context.Background(), id, rs.StatusConfirmed)
	r3 := e.post("key-00000001", alice)
	if r3.code != 202 || r3.body["status"] != "confirmed" || e.inv.calls != 2 {
		t.Fatalf("replay when confirmed: %d %v calls=%d", r3.code, r3.body, e.inv.calls)
	}
	if inv := e.stock(t); inv.Stock != 9 {
		t.Fatalf("stock=%d, want 9 (one deduction for all retries)", inv.Stock)
	}

	if r := e.post("key-00000001", `{"sku_id":"sku-2","user_id":"alice"}`); r.code != 422 || r.errCode() != CodeKeyReused {
		t.Fatalf("key reuse: %d %v", r.code, r.body)
	}
	if r := e.post("key-00000002", alice); r.code != 409 || r.errCode() != CodeLimitExceeded {
		t.Fatalf("limit: %d %v", r.code, r.body)
	}

	// GET /orders/{id}
	if r := e.do(http.MethodGet, "/orders/"+id, "", ""); r.code != 200 || r.body["status"] != "confirmed" {
		t.Fatalf("get: %d %v", r.code, r.body)
	}
	if r := e.do(http.MethodGet, "/orders/0193a000-0000-7000-8000-000000000000", "", ""); r.code != 404 {
		t.Fatalf("get unknown: %d", r.code)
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

// The Lucidchart's "timed out, not failed" risk: Inventory did the work but
// its reply was lost. "reserved" alone can't prove the MQ publish happened,
// so the client is told to retry; the retry makes Inventory re-publish.
func TestLostReply(t *testing.T) {
	e := setup(t, 10)
	e.inv.mode = "lost_reply"
	if r := e.post("key-00000001", alice); r.code != 503 || r.errCode() != CodeInventoryUnavailable || r.hdr.Get("Retry-After") != "1" {
		t.Fatalf("lost reply: %d %v", r.code, r.body)
	}
	if r := e.post("key-00000001", alice); r.code != 202 {
		t.Fatalf("retry: %d %v", r.code, r.body)
	}
	if inv := e.stock(t); inv.Stock != 9 {
		t.Fatalf("stock=%d, want 9", inv.Stock)
	}

	// If the Worker already confirmed it, the timeout path can say yes at once.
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
		t.Fatalf("retry: %d %v", r.code, r.body)
	}
	if inv := e.stock(t); inv.Stock != 9 {
		t.Fatalf("stock=%d, want 9", inv.Stock)
	}
}

// MQ_UNAVAILABLE: Inventory rolled back, so the ticket is free again.
func TestMQFailureRollsBackThenRetrySucceeds(t *testing.T) {
	e := setup(t, 1)
	e.inv.mode = "mq_fail"
	if r := e.post("key-00000001", alice); r.code != 503 || r.errCode() != CodeInventoryUnavailable {
		t.Fatalf("mq fail: %d %v", r.code, r.body)
	}
	if inv := e.stock(t); inv != (rs.Invariant{Stock: 1, Buyers: 0}) {
		t.Fatalf("not rolled back: %+v", inv)
	}
	if r := e.post("key-00000001", alice); r.code != 202 {
		t.Fatalf("retry: %d %v", r.code, r.body)
	}
}

// MQ_TIMEOUT: no rollback (the message may be queued). The retry must not
// take a second ticket.
func TestMQTimeoutKeepsReservation(t *testing.T) {
	e := setup(t, 1)
	e.inv.mode = "mq_timeout"
	if r := e.post("key-00000001", alice); r.code != 503 {
		t.Fatalf("mq timeout: %d %v", r.code, r.body)
	}
	if inv := e.stock(t); inv != (rs.Invariant{Stock: 0, Buyers: 1}) {
		t.Fatalf("after timeout: %+v", inv)
	}
	if r := e.post("key-00000001", alice); r.code != 202 {
		t.Fatalf("retry: %d %v", r.code, r.body)
	}
	if inv := e.stock(t); inv != (rs.Invariant{Stock: 0, Buyers: 1}) {
		t.Fatalf("retry must not deduct again: %+v", inv)
	}
}

func TestRedisDownIs503(t *testing.T) {
	e := setup(t, 10)
	e.mr.Close()
	r := e.post("key-00000001", alice)
	if r.code != 503 || r.errCode() != CodeRedisUnavailable || r.hdr.Get("Retry-After") != "1" {
		t.Fatalf("redis down: %d %v", r.code, r.body)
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
