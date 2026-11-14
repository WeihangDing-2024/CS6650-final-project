package inventory

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/alicebob/miniredis/v2"
	"github.com/gin-gonic/gin"
	"github.com/redis/go-redis/v9"
)

const (
	order1 = "019a6f1e-2da5-74ce-b9b4-c84d614f637d"
	order2 = "019a6f1e-2da5-74ce-b9b4-c84d614f6380"
)

// setup starts an in-memory Redis (miniredis, it can also run Lua) seeded with
// stock:sku-1 = stock, and a router with Inventory's routes on it.
func setup(t *testing.T, stock string) (*miniredis.Miniredis, *gin.Engine) {
	t.Helper()
	mr := miniredis.RunT(t) // stopped automatically when the test ends
	if err := mr.Set(stockKey("sku-1"), stock); err != nil {
		t.Fatal(err)
	}
	rdb := redis.NewClient(&redis.Options{Addr: mr.Addr()})
	t.Cleanup(func() { rdb.Close() })

	gin.SetMode(gin.TestMode)
	r := gin.New()
	New(rdb).Routes(r)
	return mr, r
}

// post sends body to POST /reservations without starting a real server and
// returns the recorded response.
func post(t *testing.T, r *gin.Engine, body string) *httptest.ResponseRecorder {
	t.Helper()
	req := httptest.NewRequest(http.MethodPost, "/reservations", strings.NewReader(body))
	req.Header.Set("Content-Type", "application/json")
	w := httptest.NewRecorder()
	r.ServeHTTP(w, req)
	return w
}

func body(orderID, userID, skuID string) string {
	return `{"order_id":"` + orderID + `","user_id":"` + userID + `","sku_id":"` + skuID + `"}`
}

// expectError checks the HTTP status and the error_code in the body.
func expectError(t *testing.T, w *httptest.ResponseRecorder, status int, code string) {
	t.Helper()
	if w.Code != status {
		t.Fatalf("status = %d, want %d; body = %s", w.Code, status, w.Body)
	}
	var got errorBody
	if err := json.Unmarshal(w.Body.Bytes(), &got); err != nil {
		t.Fatalf("body is not JSON: %s", w.Body)
	}
	if got.ErrorCode != code {
		t.Fatalf("error_code = %q, want %q", got.ErrorCode, code)
	}
}

func TestReserveInvalidRequests(t *testing.T) {
	_, r := setup(t, "10")
	cases := map[string]string{
		"malformed JSON":      `{"order_id":`,
		"missing order_id":    `{"user_id":"alice","sku_id":"sku-1"}`,
		"order_id not a UUID": body("abc", "alice", "sku-1"),
		"missing user_id":     `{"order_id":"` + order1 + `","sku_id":"sku-1"}`,
		"empty sku_id":        body(order1, "alice", ""),
	}
	for name, b := range cases {
		t.Run(name, func(t *testing.T) {
			expectError(t, post(t, r, b), http.StatusBadRequest, CodeInvalidRequest)
		})
	}
}

func TestReserveOK(t *testing.T) {
	mr, r := setup(t, "10")

	w := post(t, r, body(order1, "alice", "sku-1"))
	if w.Code != http.StatusCreated {
		t.Fatalf("status = %d, want 201; body = %s", w.Code, w.Body)
	}

	// All three keys were written.
	if got, _ := mr.Get(stockKey("sku-1")); got != "9" {
		t.Errorf("stock = %s, want 9", got)
	}
	if ok, _ := mr.IsMember(buyersKey("sku-1"), "alice"); !ok {
		t.Error("alice not in buyers:sku-1")
	}
	for field, want := range map[string]string{"status": "reserved", "sku_id": "sku-1", "user_id": "alice"} {
		if got := mr.HGet(orderKey(order1), field); got != want {
			t.Errorf("order hash %s = %q, want %q", field, got, want)
		}
	}
	if mr.HGet(orderKey(order1), "reserved_at") == "" {
		t.Error("order hash reserved_at is empty")
	}
}

func TestReserveRetrySameOrderDeductsOnce(t *testing.T) {
	mr, r := setup(t, "10")
	post(t, r, body(order1, "alice", "sku-1"))

	w := post(t, r, body(order1, "alice", "sku-1"))
	if w.Code != http.StatusOK {
		t.Fatalf("retry status = %d, want 200; body = %s", w.Code, w.Body)
	}
	if got, _ := mr.Get(stockKey("sku-1")); got != "9" {
		t.Errorf("stock = %s after retry, want 9 (deducted once)", got)
	}
}

func TestReserveReleasedOrderCanReserveAgain(t *testing.T) {
	mr, r := setup(t, "10")
	// An earlier attempt was rolled back: status released, stock and buyers restored.
	mr.HSet(orderKey(order1), "status", "released", "sku_id", "sku-1", "user_id", "alice")

	w := post(t, r, body(order1, "alice", "sku-1"))
	if w.Code != http.StatusCreated {
		t.Fatalf("status = %d, want 201; body = %s", w.Code, w.Body)
	}
	if got := mr.HGet(orderKey(order1), "status"); got != "reserved" {
		t.Errorf("status = %q, want reserved", got)
	}
}

func TestReserveLimitExceeded(t *testing.T) {
	mr, r := setup(t, "10")
	post(t, r, body(order1, "alice", "sku-1"))

	// Same user, different order.
	expectError(t, post(t, r, body(order2, "alice", "sku-1")), http.StatusConflict, CodeLimitExceeded)
	if got, _ := mr.Get(stockKey("sku-1")); got != "9" {
		t.Errorf("stock = %s, want 9", got)
	}
}

func TestReserveSoldOut(t *testing.T) {
	mr, r := setup(t, "1")
	post(t, r, body(order1, "alice", "sku-1"))

	expectError(t, post(t, r, body(order2, "bob", "sku-1")), http.StatusConflict, CodeSoldOut)
	if got, _ := mr.Get(stockKey("sku-1")); got != "0" {
		t.Errorf("stock = %s, want 0 (never negative)", got)
	}
}

func TestReserveSKUNotFound(t *testing.T) {
	_, r := setup(t, "10")
	expectError(t, post(t, r, body(order1, "alice", "sku-404")), http.StatusNotFound, CodeSKUNotFound)
}

func TestReserveRedisDown(t *testing.T) {
	mr, r := setup(t, "10")
	mr.Close()
	expectError(t, post(t, r, body(order1, "alice", "sku-1")), http.StatusServiceUnavailable, CodeRedisUnavailable)
}
