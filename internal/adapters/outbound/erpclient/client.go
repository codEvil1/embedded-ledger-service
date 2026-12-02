package erpclient

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"time"

	"go.opentelemetry.io/contrib/instrumentation/net/http/otelhttp"

	"github.com/bruno/embedded-ledger-service/internal/application"
)

type HTTPClient struct {
	endpoint string
	client   *http.Client
}

func NewHTTPClient(endpoint string, timeout time.Duration) *HTTPClient {
	if timeout <= 0 {
		timeout = 3 * time.Second
	}
	return &HTTPClient{
		endpoint: endpoint,
		client: &http.Client{
			Timeout:   timeout,
			Transport: otelhttp.NewTransport(http.DefaultTransport),
		},
	}
}

func (c *HTTPClient) SendPaymentNotification(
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

	for k, v := range simulationHeaders {
		if v != "" {
			req.Header.Set(k, v)
		}
	}

	resp, err := c.client.Do(req)
	if err != nil {
		// Timeout or transient network failure -> retryable.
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
