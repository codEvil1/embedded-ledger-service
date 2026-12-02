package erpclient

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"strconv"
	"time"

	"github.com/sony/gobreaker/v2"
	"go.opentelemetry.io/contrib/instrumentation/net/http/otelhttp"

	"github.com/bruno/embedded-ledger-service/internal/application"
	"github.com/bruno/embedded-ledger-service/internal/platform/observability"
	"github.com/bruno/embedded-ledger-service/internal/platform/security"
)

type Options struct {
	Endpoint                string
	Timeout                 time.Duration
	HMACSecret              string
	CircuitBreakerThreshold uint32
	CircuitBreakerTimeout   time.Duration
	Metrics                 *observability.Metrics
}

type HTTPClient struct {
	endpoint   string
	hmacSecret string
	client     *http.Client
	cb         *gobreaker.CircuitBreaker[struct{}]
	metrics    *observability.Metrics
}

func NewHTTPClient(endpoint string, timeout time.Duration) *HTTPClient {
	return NewHTTPClientWithOptions(Options{
		Endpoint:                endpoint,
		Timeout:                 timeout,
		CircuitBreakerThreshold: 5,
		CircuitBreakerTimeout:   15 * time.Second,
	})
}

func NewHTTPClientWithOptions(opts Options) *HTTPClient {
	if opts.Timeout <= 0 {
		opts.Timeout = 3 * time.Second
	}
	threshold := opts.CircuitBreakerThreshold
	if threshold == 0 {
		threshold = 5
	}
	cbTimeout := opts.CircuitBreakerTimeout
	if cbTimeout <= 0 {
		cbTimeout = 15 * time.Second
	}

	cb := gobreaker.NewCircuitBreaker[struct{}](gobreaker.Settings{
		Name:        "legacy-erp-webhook-cb",
		MaxRequests: 2,
		Interval:    30 * time.Second,
		Timeout:     cbTimeout,
		ReadyToTrip: func(counts gobreaker.Counts) bool {
			return counts.ConsecutiveFailures >= threshold
		},
		OnStateChange: func(_ string, _ gobreaker.State, to gobreaker.State) {
			if opts.Metrics != nil {
				opts.Metrics.CircuitBreakerState.Set(stateToFloat(to))
			}
		},
	})

	if opts.Metrics != nil {
		opts.Metrics.CircuitBreakerState.Set(0)
	}

	return &HTTPClient{
		endpoint:   opts.Endpoint,
		hmacSecret: opts.HMACSecret,
		client: &http.Client{
			Timeout:   opts.Timeout,
			Transport: otelhttp.NewTransport(http.DefaultTransport),
		},
		cb:      cb,
		metrics: opts.Metrics,
	}
}

func (c *HTTPClient) State() gobreaker.State {
	return c.cb.State()
}

func (c *HTTPClient) SendPaymentNotification(
	ctx context.Context,
	payload json.RawMessage,
	simulationHeaders map[string]string,
) error {
	_, err := c.cb.Execute(func() (struct{}, error) {
		return struct{}{}, c.doSend(ctx, payload, simulationHeaders)
	})
	if err != nil {
		if errors.Is(err, gobreaker.ErrOpenState) || errors.Is(err, gobreaker.ErrTooManyRequests) {
			return &application.RetryableError{
				StatusCode: http.StatusServiceUnavailable,
				Err:        fmt.Errorf("erp circuit breaker open: %w", err),
				Retryable:  true,
			}
		}
		return err
	}
	return nil
}

func (c *HTTPClient) doSend(
	ctx context.Context,
	payload json.RawMessage,
	simulationHeaders map[string]string,
) error {
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, c.endpoint, bytes.NewReader(payload))
	if err != nil {
		return &application.RetryableError{Err: fmt.Errorf("build erp request: %w", err), Retryable: false}
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("User-Agent", "embedded-ledger-worker/1.0")

	if c.hmacSecret != "" {
		ts := time.Now().UTC().Unix()
		sig := security.SignPayload(c.hmacSecret, ts, payload)
		req.Header.Set(security.HeaderTimestamp, strconv.FormatInt(ts, 10))
		req.Header.Set(security.HeaderSignature, "sha256="+sig)
	}

	for k, v := range simulationHeaders {
		if v != "" {
			req.Header.Set(k, v)
		}
	}

	resp, err := c.client.Do(req)
	if err != nil {
		return &application.RetryableError{
			Err:       fmt.Errorf("send erp webhook: %w", err),
			Retryable: ctx.Err() == nil,
		}
	}
	defer resp.Body.Close()

	bodyBytes, _ := io.ReadAll(io.LimitReader(resp.Body, 2048))

	if resp.StatusCode >= 200 && resp.StatusCode < 300 {
		return nil
	}

	retryable := resp.StatusCode >= 500 || resp.StatusCode == http.StatusTooManyRequests || resp.StatusCode == http.StatusRequestTimeout
	return &application.RetryableError{
		StatusCode: resp.StatusCode,
		Err:        fmt.Errorf("unexpected status %d: %s", resp.StatusCode, string(bodyBytes)),
		Retryable:  retryable,
	}
}

func stateToFloat(s gobreaker.State) float64 {
	switch s {
	case gobreaker.StateHalfOpen:
		return 1
	case gobreaker.StateOpen:
		return 2
	default:
		return 0
	}
}
