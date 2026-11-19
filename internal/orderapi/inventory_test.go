package orderapi

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"
)

// HTTPInventory sends only the reservation body: request ids stay inside one
// service, and order_id is what traces an order across services.
func TestHTTPInventoryRequest(t *testing.T) {
	var got ReserveRequest
	var hdr http.Header
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		hdr = r.Header
		if r.Method != http.MethodPost || r.URL.Path != "/reservations" {
			t.Errorf("got %s %s", r.Method, r.URL.Path)
		}
		_ = json.NewDecoder(r.Body).Decode(&got)
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusConflict)
		_, _ = w.Write([]byte(`{"error_code":"SOLD_OUT"}`))
	}))
	defer srv.Close()

	inv := &HTTPInventory{BaseURL: srv.URL, Client: srv.Client()}
	req := ReserveRequest{OrderID: "0193a000-0000-7000-8000-000000000000", UserID: "alice", SKUID: "sku-1"}
	reply, err := inv.Reserve(context.Background(), req)
	if err != nil || reply.HTTPStatus != 409 || reply.ErrorCode != CodeSoldOut {
		t.Fatalf("reply %+v, err %v", reply, err)
	}
	if got != req {
		t.Fatalf("sent %+v, want %+v", got, req)
	}
	if v := hdr.Get("X-Request-ID"); v != "" {
		t.Fatalf("X-Request-ID must not be forwarded, got %q", v)
	}
}
