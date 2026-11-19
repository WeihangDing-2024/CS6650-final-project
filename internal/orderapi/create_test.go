// create_test.go: POST /orders -- validation, idempotency and replay,
// Inventory and Redis failures, rate limiting, the in-flight lock, metrics.
package orderapi

import (
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/prometheus/client_golang/prometheus/testutil"

	"flashsale/internal/platform"
)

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
// answer arrives): only one at a time reaches Inventory, the others get 409
// REQUEST_IN_PROGRESS, all carry the same order_id, and stock is taken once.
func TestConcurrentSameKey(t *testing.T) {
	e := setup(t, 10)
	e.inv.delay = 50 * time.Millisecond // keep the first call open while the rest arrive
	const n = 20
	rs := make([]resp, n)
	var wg sync.WaitGroup
	for i := range n {
		wg.Add(1)
		go func() {
			defer wg.Done()
			rs[i] = e.post("key-00000001", alice)
		}()
	}
	wg.Wait()
	accepted := 0
	for _, r := range rs {
		switch {
		case r.code == 202:
			accepted++
		case r.code == 409 && r.errCode() == CodeInProgress && r.hdr.Get("Retry-After") == "1":
		default:
			t.Fatalf("want 202 or 409 REQUEST_IN_PROGRESS, got %d %v", r.code, r.body)
		}
		if r.body["order_id"] != rs[0].body["order_id"] {
			t.Fatalf("order_ids differ: %v vs %v", r.body["order_id"], rs[0].body["order_id"])
		}
	}
	if accepted == 0 || e.inv.calls != accepted {
		t.Fatalf("accepted=%d inventory calls=%d: every 202 is one Inventory call", accepted, e.inv.calls)
	}
	if m := e.inv.maxSeen.Load(); m != 1 {
		t.Fatalf("%d Inventory calls ran at once for one key, want 1", m)
	}
	if e.inv.deducted != 1 {
		t.Fatalf("deducted=%d, want 1", e.inv.deducted)
	}
	if e.mr.Exists(InflightKey("alice", "key-00000001")) {
		t.Fatal("lock left behind")
	}
}

// A request that finds the lock taken does not call Inventory; once the lock
// is gone (released, or expired after its holder died) the retry goes through.
func TestInProgress(t *testing.T) {
	e := setup(t, 10)
	first := e.post("key-00000001", alice)
	if first.code != 202 {
		t.Fatalf("first: %d %v", first.code, first.body)
	}
	e.mr.Set(InflightKey("alice", "key-00000001"), "someone-else") // a request still in flight
	e.mr.SetTTL(InflightKey("alice", "key-00000001"), 2*time.Second)
	r := e.post("key-00000001", alice)
	if r.code != 409 || r.errCode() != CodeInProgress || r.hdr.Get("Retry-After") != "1" || r.body["order_id"] != first.body["order_id"] {
		t.Fatalf("busy: %d %v %v", r.code, r.body, r.hdr)
	}
	if e.inv.calls != 1 {
		t.Fatalf("a busy key must not reach Inventory: calls=%d", e.inv.calls)
	}
	if !e.mr.Exists(InflightKey("alice", "key-00000001")) {
		t.Fatal("a 409 must not release someone else's lock")
	}
	e.mr.FastForward(3 * time.Second)
	if r := e.post("key-00000001", alice); r.code != 202 || e.inv.calls != 2 {
		t.Fatalf("after the lock expired: %d %v calls=%d", r.code, r.body, e.inv.calls)
	}
}

// The lock is released on every way out: success, rejection, Inventory error.
func TestLockReleased(t *testing.T) {
	e := setup(t, 1)
	e.inv.mode = "down"
	e.post("key-00000001", alice)                                // 503
	e.post("key-00000002", `{"sku_id":"sku-1","user_id":"bob"}`) // 202, takes the last unit
	e.post("key-00000003", `{"sku_id":"sku-1","user_id":"cat"}`) // 409 sold out
	for _, k := range []string{InflightKey("alice", "key-00000001"), InflightKey("bob", "key-00000002"), InflightKey("cat", "key-00000003")} {
		if e.mr.Exists(k) {
			t.Fatalf("%s left behind", k)
		}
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
