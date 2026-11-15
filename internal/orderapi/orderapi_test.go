package orderapi

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/alicebob/miniredis/v2"
	"github.com/google/uuid"
	"github.com/redis/go-redis/v9"

	"flashsale/internal/platform"
)

// fakeInventory answers POST /reservations with whatever the test sets, and
// records what it was sent.
type fakeInventory struct {
	reply ReserveReply
	err   error
	calls []ReserveRequest
	reqID string
}

func (f *fakeInventory) Reserve(_ context.Context, r ReserveRequest, requestID string) (ReserveReply, error) {
	f.calls = append(f.calls, r)
	f.reqID = requestID
	return f.reply, f.err
}

type env struct {
	mr  *miniredis.Miniredis
	inv *fakeInventory
	srv *platform.Server
}

func setup(t *testing.T) *env {
	mr := miniredis.RunT(t)
	store := NewStore(redis.NewClient(&redis.Options{Addr: mr.Addr(), MaxRetries: -1}))
	inv := &fakeInventory{reply: ReserveReply{HTTPStatus: 201, Status: "reserved"}}
	srv := platform.New("order-api-test", "0")
	New(Config{RedisTimeout: 200 * time.Millisecond, InventoryTimeout: time.Second}, store, inv).Register(srv.Router)
	return &env{mr: mr, inv: inv, srv: srv}
}

type resp struct {
	code int
	hdr  http.Header
	body map[string]any
}

func (e *env) do(method, path, body string) resp {
	req := httptest.NewRequest(method, path, strings.NewReader(body))
	req.Header.Set("Content-Type", "application/json")
	w := httptest.NewRecorder()
	e.srv.Router.ServeHTTP(w, req)
	var m map[string]any
	_ = json.Unmarshal(w.Body.Bytes(), &m)
	return resp{w.Code, w.Header(), m}
}

func (e *env) post(body string) resp { return e.do(http.MethodPost, "/orders", body) }

func (r resp) errCode() string { s, _ := r.body["error_code"].(string); return s }

const amy = `{"sku_id":"sku-1","user_id":"amy"}`

func TestValidation(t *testing.T) {
	e := setup(t)
	for _, body := range []string{
		`not json`,
		`{"user_id":"amy"}`,
		`{"sku_id":"sku-1"}`,
		`{"sku_id":"","user_id":"amy"}`,
		`{"sku_id":"a:b","user_id":"amy"}`, // ':' would break Redis key names
	} {
		if r := e.post(body); r.code != 400 || r.errCode() != CodeInvalidRequest || r.body["message"] == "" {
			t.Errorf("body=%s: got %d %v", body, r.code, r.body)
		}
	}
	if len(e.inv.calls) != 0 {
		t.Fatal("invalid requests must not reach Inventory")
	}
}

// The end-to-end path: what goes to Inventory and what comes back.
func TestReserved(t *testing.T) {
	e := setup(t)
	r := e.post(amy)
	if r.code != 202 || r.body["status"] != "reserved" || r.body["sku_id"] != "sku-1" || r.body["user_id"] != "amy" {
		t.Fatalf("got %d %v", r.code, r.body)
	}
	if len(e.inv.calls) != 1 {
		t.Fatalf("Inventory called %d times", len(e.inv.calls))
	}
	sent := e.inv.calls[0]
	if sent.OrderID != r.body["order_id"] || sent.SKUID != "sku-1" || sent.UserID != "amy" {
		t.Fatalf("sent %+v, answered %v", sent, r.body)
	}
	if id, err := uuid.Parse(sent.OrderID); err != nil || id.Version() != 7 {
		t.Fatalf("order_id %q must be a UUIDv7", sent.OrderID)
	}
	if e.inv.reqID == "" || e.inv.reqID != r.hdr.Get(platform.RequestIDHeader) {
		t.Fatalf("request id not forwarded: sent %q, returned %q", e.inv.reqID, r.hdr.Get(platform.RequestIDHeader))
	}
	// 200 ("already reserved") is a success too.
	e.inv.reply = ReserveReply{HTTPStatus: 200, Status: "reserved"}
	if r := e.post(amy); r.code != 202 {
		t.Fatalf("200 from Inventory: got %d", r.code)
	}
}

func TestInventoryAnswers(t *testing.T) {
	for _, tc := range []struct {
		name      string
		reply     ReserveReply
		err       error
		wantCode  int
		wantError string
	}{
		{"sold out", ReserveReply{HTTPStatus: 409, ErrorCode: CodeSoldOut}, nil, 409, CodeSoldOut},
		{"limit", ReserveReply{HTTPStatus: 409, ErrorCode: CodeLimitExceeded}, nil, 409, CodeLimitExceeded},
		{"unknown sku", ReserveReply{HTTPStatus: 404, ErrorCode: CodeSKUNotFound}, nil, 404, CodeSKUNotFound},
		{"mq unavailable", ReserveReply{HTTPStatus: 503, ErrorCode: "MQ_UNAVAILABLE"}, nil, 503, CodeInventoryUnavailable},
		{"mq timeout", ReserveReply{HTTPStatus: 503, ErrorCode: "MQ_TIMEOUT"}, nil, 503, CodeInventoryUnavailable},
		{"contract mismatch", ReserveReply{HTTPStatus: 400, ErrorCode: "INVALID_REQUEST"}, nil, 500, CodeInternal},
		{"no answer", ReserveReply{}, context.DeadlineExceeded, 503, CodeInventoryUnavailable},
	} {
		t.Run(tc.name, func(t *testing.T) {
			e := setup(t)
			e.inv.reply, e.inv.err = tc.reply, tc.err
			r := e.post(amy)
			if r.code != tc.wantCode || r.errCode() != tc.wantError || r.body["order_id"] == nil {
				t.Fatalf("got %d %v", r.code, r.body)
			}
			if r.code == 503 && r.hdr.Get("Retry-After") != "1" {
				t.Fatal("503 must carry Retry-After")
			}
		})
	}
}

func TestGetOrder(t *testing.T) {
	e := setup(t)
	id := "019a6f1e-2da5-74ce-b9b4-c84d614f637d"
	// Inventory writes order:{id} as a hash (design-decisions.md R4).
	e.mr.HSet(OrderKey(id), "status", "reserved", "sku_id", "sku-1", "user_id", "amy")
	if r := e.do(http.MethodGet, "/orders/"+id, ""); r.code != 200 || r.body["status"] != "reserved" || r.body["order_id"] != id {
		t.Fatalf("get: %d %v", r.code, r.body)
	}
	if r := e.do(http.MethodGet, "/orders/0193a000-0000-7000-8000-000000000000", ""); r.code != 404 || r.errCode() != CodeOrderNotFound {
		t.Fatalf("unknown: %d %v", r.code, r.body)
	}
	if r := e.do(http.MethodGet, "/orders/not-a-uuid", ""); r.code != 400 {
		t.Fatalf("bad id: %d", r.code)
	}
	e.mr.Close()
	if r := e.do(http.MethodGet, "/orders/"+id, ""); r.code != 503 || r.errCode() != CodeRedisUnavailable {
		t.Fatalf("redis down: %d %v", r.code, r.body)
	}
}
