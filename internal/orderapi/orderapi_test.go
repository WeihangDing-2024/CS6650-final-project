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

// fakeInventory behaves like the real Inventory (runs reserve.lua on the same
// Redis) and can be told to misbehave on the next call.
type fakeInventory struct {
	store *rs.Store
	calls int
	// mode for the NEXT call: "" normal, "lost_reply" (does the work, then
	// errors like a timeout), "down" (does nothing, errors), "mq_fail".
	mode string
}

func (f *fakeInventory) Reserve(ctx context.Context, r ReserveRequest, _ string) (string, error) {
	f.calls++
	mode := f.mode
	f.mode = ""
	if mode == "down" {
		return "", context.DeadlineExceeded
	}
	res, err := f.store.Reserve(ctx, r.OrderID, r.SKUID, r.UserID)
	if err != nil {
		return "", err
	}
	if res != rs.ReserveOK && res != rs.ReserveAlreadyReserved {
		return res, nil
	}
	if mode == "mq_fail" {
		_, _ = f.store.Release(ctx, r.OrderID, r.SKUID, r.UserID)
		return ResultReleased, nil
	}
	_ = f.store.SetStatus(ctx, r.OrderID, rs.StatusQueued, "")
	if mode == "lost_reply" {
		return "", errors.New("timeout")
	}
	return ResultQueued, nil
}

type env struct {
	t     *testing.T
	mr    *miniredis.Miniredis
	store *rs.Store
	inv   *fakeInventory
	srv   *platform.Server
}

func setup(t *testing.T, stock int) *env {
	mr := miniredis.RunT(t)
	store := rs.New(redis.NewClient(&redis.Options{Addr: mr.Addr(), MaxRetries: -1}))
	_ = store.Seed(context.Background(), "sku-1", stock)
	inv := &fakeInventory{store: store}
	srv := platform.New("order-api-test")
	cfg := Config{RedisTimeout: 200 * time.Millisecond, InventoryTimeout: time.Second, IdemTTL: time.Hour}
	New(cfg, store, inv, offLimiter{}).Register(srv.Router)
	return &env{t, mr, store, inv, srv}
}

type resp struct {
	code int
	hdr  http.Header
	body map[string]any
}

func (e *env) post(idemKey, body string) resp {
	req := httptest.NewRequest(http.MethodPost, "/orders", strings.NewReader(body))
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

func errCode(r resp) string {
	if e, ok := r.body["error"].(map[string]any); ok {
		return e["code"].(string)
	}
	return ""
}

const body1 = `{"sku_id":"sku-1","user_id":"u1"}`

func TestValidation(t *testing.T) {
	e := setup(t, 10)
	cases := []struct{ key, body, code string }{
		{"", body1, "INVALID_IDEMPOTENCY_KEY"},
		{"short", body1, "INVALID_IDEMPOTENCY_KEY"},
		{"key-12345", `{"user_id":"u1"}`, "INVALID_SKU_ID"},
		{"key-12345", `{"sku_id":"sku-1"}`, "INVALID_USER_ID"},
		{"key-12345", `{"sku_id":"a:b","user_id":"u1"}`, "INVALID_SKU_ID"},
		{"key-12345", `not json`, "INVALID_BODY"},
	}
	for _, c := range cases {
		r := e.post(c.key, c.body)
		if r.code != 400 || errCode(r) != c.code {
			t.Errorf("key=%q body=%s: got %d %s, want 400 %s", c.key, c.body, r.code, errCode(r), c.code)
		}
	}
	if e.inv.calls != 0 {
		t.Fatal("invalid requests must not reach Inventory")
	}
}

func TestHappyPathAndReplay(t *testing.T) {
	e := setup(t, 10)
	r1 := e.post("key-00000001", body1)
	if r1.code != 202 || r1.body["status"] != "QUEUED" {
		t.Fatalf("first: %d %v", r1.code, r1.body)
	}
	r2 := e.post("key-00000001", body1)
	if r2.code != 202 || r2.body["order_id"] != r1.body["order_id"] || r2.hdr.Get("Idempotent-Replayed") != "true" {
		t.Fatalf("replay: %d %v", r2.code, r2.body)
	}
	if e.inv.calls != 1 {
		t.Fatalf("replay must not call Inventory again, calls=%d", e.inv.calls)
	}
	// Same key, different body -> 422
	if r := e.post("key-00000001", `{"sku_id":"sku-2","user_id":"u1"}`); r.code != 422 {
		t.Fatalf("key reuse: %d %v", r.code, r.body)
	}
	// Same user, new key -> limit
	if r := e.post("key-00000002", body1); r.code != 409 || errCode(r) != "LIMIT_EXCEEDED" {
		t.Fatalf("limit: %d %v", r.code, r.body)
	}
}

func TestSoldOutIsRemembered(t *testing.T) {
	e := setup(t, 0)
	r := e.post("key-00000001", body1)
	if r.code != 409 || errCode(r) != "SOLD_OUT" {
		t.Fatalf("sold out: %d %v", r.code, r.body)
	}
	r = e.post("key-00000001", body1)
	if r.code != 409 || errCode(r) != "SOLD_OUT" || e.inv.calls != 1 {
		t.Fatalf("retry of sold out: %d %v calls=%d", r.code, r.body, e.inv.calls)
	}
	if r := e.post("key-00000002", `{"sku_id":"nope","user_id":"u1"}`); r.code != 404 {
		t.Fatalf("unknown sku: %d", r.code)
	}
}

// The Lucidchart's "TBD" box: Inventory deducted stock but its reply was lost.
func TestLostReplyIsResolvedFromRedis(t *testing.T) {
	e := setup(t, 10)
	e.inv.mode = "lost_reply"
	r := e.post("key-00000001", body1)
	if r.code != 202 { // Order API looked at Redis, saw QUEUED
		t.Fatalf("lost reply: %d %v", r.code, r.body)
	}
	inv, _ := e.store.Check(context.Background(), "sku-1")
	if inv.Stock != 9 {
		t.Fatalf("stock=%d, want 9", inv.Stock)
	}
}

func TestInventoryDownThenRetry(t *testing.T) {
	e := setup(t, 10)
	e.inv.mode = "down"
	r := e.post("key-00000001", body1)
	if r.code != 503 || r.hdr.Get("Retry-After") == "" || errCode(r) != "INVENTORY_UNAVAILABLE" {
		t.Fatalf("down: %d %v", r.code, r.body)
	}
	first := r.body["order_id"]
	r = e.post("key-00000001", body1) // same key: same order, deducted once
	if r.code != 202 || r.body["order_id"] != first {
		t.Fatalf("retry: %d %v", r.code, r.body)
	}
	if inv, _ := e.store.Check(context.Background(), "sku-1"); inv.Stock != 9 {
		t.Fatalf("stock=%d, want 9", inv.Stock)
	}
}

func TestMQFailureReleasesThenRetrySucceeds(t *testing.T) {
	e := setup(t, 1)
	e.inv.mode = "mq_fail"
	r := e.post("key-00000001", body1)
	if r.code != 503 || errCode(r) != "ORDER_NOT_QUEUED" {
		t.Fatalf("mq fail: %d %v", r.code, r.body)
	}
	if inv, _ := e.store.Check(context.Background(), "sku-1"); inv.Stock != 1 {
		t.Fatalf("stock not returned: %+v", inv)
	}
	if r = e.post("key-00000001", body1); r.code != 202 {
		t.Fatalf("retry after release: %d %v", r.code, r.body)
	}
}

func TestRedisDownIs503(t *testing.T) {
	e := setup(t, 10)
	e.mr.Close()
	r := e.post("key-00000001", body1)
	if r.code != 503 || errCode(r) != "REDIS_UNAVAILABLE" || r.hdr.Get("Retry-After") != "1" {
		t.Fatalf("redis down: %d %v", r.code, r.body)
	}
}

func TestRateLimitModes(t *testing.T) {
	for _, mode := range []string{"local", "redis"} {
		t.Run(mode, func(t *testing.T) {
			e := setup(t, 1000)
			// local: rps 1, burst 2 -> 2 pass. redis: 2 per one-second window -> 2 pass.
			lim, err := NewLimiter(mode, 2, 2, e.store)
			if mode == "local" {
				lim, err = NewLimiter(mode, 1, 2, e.store)
			}
			if err != nil {
				t.Fatal(err)
			}
			srv := platform.New("order-api-rl")
			New(Config{RedisTimeout: time.Second, InventoryTimeout: time.Second, IdemTTL: time.Hour}, e.store, e.inv, lim).Register(srv.Router)
			e.srv = srv
			var got []int
			for _, k := range []string{"key-0000000a", "key-0000000b", "key-0000000c"} {
				r := e.post(k, `{"sku_id":"sku-1","user_id":"`+k+`"}`)
				got = append(got, r.code)
				if r.code == 429 && r.hdr.Get("Retry-After") == "" {
					t.Error("429 without Retry-After")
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
