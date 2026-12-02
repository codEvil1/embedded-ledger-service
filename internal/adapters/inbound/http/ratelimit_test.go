package http_test

import (
	"net/http"
	"net/http/httptest"
	"testing"

	inboundhttp "github.com/bruno/embedded-ledger-service/internal/adapters/inbound/http"
)

func TestTokenBucketRateLimiter(t *testing.T) {
	rl := inboundhttp.NewRateLimiter(1, 2, nil)
	handler := rl.Middleware(true)(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusOK)
	}))

	// Burst of 2 must pass.
	for i := 0; i < 2; i++ {
		req := httptest.NewRequest(http.MethodGet, "/v1/accounts/123/balance", nil)
		req.RemoteAddr = "10.0.0.1:12345"
		rec := httptest.NewRecorder()
		handler.ServeHTTP(rec, req)
		if rec.Code != http.StatusOK {
			t.Fatalf("request %d expected 200, got %d", i+1, rec.Code)
		}
	}

	// 3rd immediate request from same IP must be throttled with 429.
	req := httptest.NewRequest(http.MethodGet, "/v1/accounts/123/balance", nil)
	req.RemoteAddr = "10.0.0.1:12345"
	rec := httptest.NewRecorder()
	handler.ServeHTTP(rec, req)
	if rec.Code != http.StatusTooManyRequests {
		t.Fatalf("expected 429 Too Many Requests, got %d", rec.Code)
	}
	if rec.Header().Get("Retry-After") == "" {
		t.Fatalf("expected Retry-After header on 429")
	}

	// Healthz bypasses rate limiting.
	req = httptest.NewRequest(http.MethodGet, "/healthz", nil)
	req.RemoteAddr = "10.0.0.1:12345"
	rec = httptest.NewRecorder()
	handler.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("healthz should bypass rate limiter, got %d", rec.Code)
	}
}
