package tests

import (
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"vyshmarket/internal/orders"
	"vyshmarket/internal/payments"
)

func TestInvalidRequests(t *testing.T) {
	orderAPI := orders.Service{}.Handler()
	paymentAPI := payments.Service{}.Handler()
	cases := []struct {
		name, method, path, user, contentType, body string
		code                                        int
	}{
		{"missing user", "GET", "/orders", "", "", "", 400},
		{"bad user", "GET", "/accounts/balance", "a b", "", "", 400},
		{"bad uuid", "GET", "/orders/123", "id", "", "", 400},
		{"bad limit", "GET", "/orders?limit=101", "id", "", "", 400},
		{"bad offset", "GET", "/orders?offset=-1", "id", "", "", 400},
		{"no amount", "POST", "/orders", "id", "application/json", "{}", 400},
		{"zero", "POST", "/orders", "id", "application/json", `{"amount":0}`, 400},
		{"negative", "POST", "/accounts/top-up", "id", "application/json", `{"amount":-2}`, 400},
		{"fractional", "POST", "/orders", "id", "application/json", `{"amount":1.5}`, 400},
		{"overflow", "POST", "/orders", "id", "application/json", `{"amount":9223372036854775808}`, 400},
		{"unknown field", "POST", "/orders", "id", "application/json", `{"amount":2,"user_id":"other"}`, 400},
		{"two values", "POST", "/orders", "id", "application/json", `{"amount":2}{}`, 400},
		{"long description", "POST", "/orders", "id", "application/json", `{"amount":2,"description":"` + strings.Repeat("я", 501) + `"}`, 400},
		{"large body", "POST", "/orders", "id", "application/json", strings.Repeat(" ", 17000), 413},
		{"wrong content type", "POST", "/orders", "id", "text/plain", `{"amount":2}`, 415},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			req := httptest.NewRequest(tc.method, "/api/v1"+tc.path, strings.NewReader(tc.body))
			req.Header.Set("X-User-ID", tc.user)
			req.Header.Set("Content-Type", tc.contentType)
			w := httptest.NewRecorder()
			var h http.Handler = orderAPI
			if strings.HasPrefix(tc.path, "/accounts") {
				h = paymentAPI
			}
			h.ServeHTTP(w, req)
			if w.Code != tc.code {
				t.Fatalf("got %d %s, want %d", w.Code, w.Body.String(), tc.code)
			}
		})
	}
}
