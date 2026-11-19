package orderapi

import (
	"net/http"
	"testing"
)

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
