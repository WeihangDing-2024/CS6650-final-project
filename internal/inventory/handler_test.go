package inventory

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/gin-gonic/gin"
)

// post sends body to POST /reservations on a fresh router, without starting a
// real server, and returns the recorded response.
func post(t *testing.T, body string) *httptest.ResponseRecorder {
	t.Helper()
	gin.SetMode(gin.TestMode)
	r := gin.New()
	New().Routes(r)

	req := httptest.NewRequest(http.MethodPost, "/reservations", strings.NewReader(body))
	req.Header.Set("Content-Type", "application/json")
	w := httptest.NewRecorder()
	r.ServeHTTP(w, req)
	return w
}

func TestReserveValidRequest(t *testing.T) {
	w := post(t, `{"order_id":"019a6f1e-2da5-74ce-b9b4-c84d614f637d","user_id":"alice","sku_id":"sku-1"}`)
	if w.Code != http.StatusCreated {
		t.Fatalf("status = %d, want 201; body = %s", w.Code, w.Body)
	}
}

func TestReserveInvalidRequests(t *testing.T) {
	cases := map[string]string{
		"malformed JSON":      `{"order_id":`,
		"missing order_id":    `{"user_id":"alice","sku_id":"sku-1"}`,
		"order_id not a UUID": `{"order_id":"abc","user_id":"alice","sku_id":"sku-1"}`,
		"missing user_id":     `{"order_id":"019a6f1e-2da5-74ce-b9b4-c84d614f637d","sku_id":"sku-1"}`,
		"empty sku_id":        `{"order_id":"019a6f1e-2da5-74ce-b9b4-c84d614f637d","user_id":"alice","sku_id":""}`,
	}
	for name, body := range cases {
		t.Run(name, func(t *testing.T) {
			w := post(t, body)
			if w.Code != http.StatusBadRequest {
				t.Fatalf("status = %d, want 400; body = %s", w.Code, w.Body)
			}
			var got errorBody
			if err := json.Unmarshal(w.Body.Bytes(), &got); err != nil {
				t.Fatalf("body is not JSON: %s", w.Body)
			}
			if got.ErrorCode != CodeInvalidRequest {
				t.Fatalf("error_code = %q, want %q", got.ErrorCode, CodeInvalidRequest)
			}
		})
	}
}
