package erpclient_test

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"
	"time"

	"github.com/sony/gobreaker/v2"

	"github.com/bruno/embedded-ledger-service/internal/adapters/outbound/erpclient"
	"github.com/bruno/embedded-ledger-service/internal/platform/security"
)

func TestHTTPClientSignsHMACAndTripsCircuitBreaker(t *testing.T) {
	var hits atomic.Int32
	var verifiedHMAC atomic.Bool

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		hits.Add(1)
		if r.Header.Get(security.HeaderSignature) != "" && r.Header.Get(security.HeaderTimestamp) != "" {
			verifiedHMAC.Store(true)
		}
		w.WriteHeader(http.StatusInternalServerError)
	}))
	defer srv.Close()

	client := erpclient.NewHTTPClientWithOptions(erpclient.Options{
		Endpoint:                srv.URL,
		Timeout:                 2 * time.Second,
		HMACSecret:              "test-erp-secret",
		CircuitBreakerThreshold: 2,
		CircuitBreakerTimeout:   5 * time.Second,
	})

	payload := json.RawMessage(`{"event_id":"evt-cb-1"}`)

	// 2 consecutive 500s should trip the circuit breaker to OPEN.
	_ = client.SendPaymentNotification(context.Background(), payload, nil)
	_ = client.SendPaymentNotification(context.Background(), payload, nil)

	if !verifiedHMAC.Load() {
		t.Fatalf("expected outbound HMAC signature headers to be sent")
	}
	if client.State() != gobreaker.StateOpen {
		t.Fatalf("expected circuit breaker OPEN after 2 consecutive failures, got %s", client.State())
	}

	// 3rd call must fail fast without hitting the server.
	_ = client.SendPaymentNotification(context.Background(), payload, nil)
	if hits.Load() != 2 {
		t.Fatalf("expected fail-fast (2 total server hits), got %d", hits.Load())
	}
}
