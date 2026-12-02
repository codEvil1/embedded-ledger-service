package application_test

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"sync"
	"testing"
	"time"

	"github.com/bruno/embedded-ledger-service/internal/application"
	"github.com/bruno/embedded-ledger-service/internal/domain"
)

type stubERPClient struct {
	mu       sync.Mutex
	attempts int
	fn       func(attempt int) error
}

func (c *stubERPClient) SendPaymentNotification(_ context.Context, _ json.RawMessage, _ map[string]string) error {
	c.mu.Lock()
	c.attempts++
	attempt := c.attempts
	c.mu.Unlock()
	return c.fn(attempt)
}

type publishedMessage struct {
	Topic   string
	Key     string
	Payload json.RawMessage
	Headers map[string]string
}

type stubPublisher struct {
	mu       sync.Mutex
	messages []publishedMessage
	err      error
}

func (p *stubPublisher) Publish(_ context.Context, topic, key string, payload json.RawMessage, headers map[string]string) error {
	if p.err != nil {
		return p.err
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	p.messages = append(p.messages, publishedMessage{
		Topic:   topic,
		Key:     key,
		Payload: payload,
		Headers: headers,
	})
	return nil
}

type stubFailedRepo struct {
	mu    sync.Mutex
	items []*domain.FailedWebhook
}

func (r *stubFailedRepo) Create(_ context.Context, fw *domain.FailedWebhook) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.items = append(r.items, fw)
	return nil
}

func (r *stubFailedRepo) List(_ context.Context, _ string, _ int) ([]domain.FailedWebhook, error) {
	return nil, nil
}

func (r *stubFailedRepo) Reprocess(_ context.Context, _ string, _ string, _ map[string]string) (*domain.FailedWebhook, error) {
	return nil, nil
}

func (r *stubFailedRepo) ReprocessBatch(_ context.Context, _ int, _ string, _ map[string]string) (int, error) {
	return 0, nil
}

func discardLogger() *slog.Logger {
	return slog.New(slog.NewTextHandler(io.Discard, nil))
}

func TestWebhookDeliveryRetriesThenSucceeds(t *testing.T) {
	erp := &stubERPClient{
		fn: func(attempt int) error {
			if attempt < 3 {
				return &application.RetryableError{
					StatusCode: 500,
					Err:        errors.New("simulated 500"),
					Retryable:  true,
				}
			}
			return nil
		},
	}
	pub := &stubPublisher{}
	failedRepo := &stubFailedRepo{}

	svc := application.NewWebhookDeliveryService(
		erp, pub, failedRepo,
		"finance.payment.settled.dlq",
		3, 100*time.Millisecond, 1*time.Second,
		discardLogger(), nil,
	)

	var slept []time.Duration
	svc.WithSleepFunc(func(_ context.Context, d time.Duration) error {
		slept = append(slept, d)
		return nil
	})

	payload, _ := json.Marshal(domain.PaymentSettledEvent{
		EventID:     "evt-retry-ok",
		AccountID:   "acc-1",
		AmountCents: 1000,
	})

	if err := svc.DeliverPaymentSettled(context.Background(), payload, nil); err != nil {
		t.Fatalf("expected eventual success, got %v", err)
	}
	if erp.attempts != 3 {
		t.Fatalf("expected 3 attempts, got %d", erp.attempts)
	}
	if len(slept) != 2 {
		t.Fatalf("expected 2 backoff sleeps, got %d", len(slept))
	}
	if len(pub.messages) != 0 || len(failedRepo.items) != 0 {
		t.Fatalf("expected zero DLQ writes on success")
	}
}

func TestWebhookDeliveryExhaustsRetriesAndRoutesToDLQ(t *testing.T) {
	erp := &stubERPClient{
		fn: func(_ int) error {
			return &application.RetryableError{
				StatusCode: 503,
				Err:        errors.New("service unavailable"),
				Retryable:  true,
			}
		},
	}
	pub := &stubPublisher{}
	failedRepo := &stubFailedRepo{}

	svc := application.NewWebhookDeliveryService(
		erp, pub, failedRepo,
		"finance.payment.settled.dlq",
		3, 100*time.Millisecond, 1*time.Second,
		discardLogger(), nil,
	)
	svc.WithSleepFunc(func(_ context.Context, _ time.Duration) error { return nil })

	payload, _ := json.Marshal(domain.PaymentSettledEvent{
		EventID:     "evt-dlq-001",
		AccountID:   "acc-99",
		AmountCents: 2500,
	})

	if err := svc.DeliverPaymentSettled(context.Background(), payload, nil); err != nil {
		t.Fatalf("expected nil after DLQ handoff, got %v", err)
	}
	if erp.attempts != 3 {
		t.Fatalf("expected 3 attempts, got %d", erp.attempts)
	}
	if len(pub.messages) != 1 {
		t.Fatalf("expected 1 DLQ message, got %d", len(pub.messages))
	}
	if pub.messages[0].Topic != "finance.payment.settled.dlq" {
		t.Fatalf("unexpected DLQ topic: %s", pub.messages[0].Topic)
	}
	if pub.messages[0].Headers["x-dlq-attempts"] != "3" {
		t.Fatalf("expected x-dlq-attempts=3, got %q", pub.messages[0].Headers["x-dlq-attempts"])
	}
	if len(failedRepo.items) != 1 {
		t.Fatalf("expected 1 persisted failed_webhook, got %d", len(failedRepo.items))
	}
	if failedRepo.items[0].EventID != "evt-dlq-001" || failedRepo.items[0].Attempts != 3 {
		t.Fatalf("unexpected failed_webhook record: %+v", failedRepo.items[0])
	}
}

func TestWebhookDeliveryNonRetryable4xxGoesDirectlyToDLQ(t *testing.T) {
	erp := &stubERPClient{
		fn: func(_ int) error {
			return &application.RetryableError{
				StatusCode: 400,
				Err:        errors.New("bad request"),
				Retryable:  false,
			}
		},
	}
	pub := &stubPublisher{}
	failedRepo := &stubFailedRepo{}

	svc := application.NewWebhookDeliveryService(
		erp, pub, failedRepo,
		"finance.payment.settled.dlq",
		3, 100*time.Millisecond, 1*time.Second,
		discardLogger(), nil,
	)
	svc.WithSleepFunc(func(_ context.Context, _ time.Duration) error {
		t.Fatal("should not sleep on non-retryable 4xx error")
		return nil
	})

	payload, _ := json.Marshal(domain.PaymentSettledEvent{EventID: "evt-400", AccountID: "acc-1"})

	if err := svc.DeliverPaymentSettled(context.Background(), payload, nil); err != nil {
		t.Fatalf("expected nil after DLQ handoff, got %v", err)
	}
	if erp.attempts != 1 {
		t.Fatalf("expected 1 attempt on non-retryable error, got %d", erp.attempts)
	}
	if len(failedRepo.items) != 1 || len(pub.messages) != 1 {
		t.Fatalf("expected immediate DLQ routing")
	}
}

func TestWebhookDeliveryAsyncRetrySchedulesRetryTopic(t *testing.T) {
	erp := &stubERPClient{
		fn: func(_ int) error {
			return &application.RetryableError{StatusCode: 500, Err: errors.New("boom"), Retryable: true}
		},
	}
	pub := &stubPublisher{}
	failedRepo := &stubFailedRepo{}

	svc := application.NewWebhookDeliveryService(
		erp, pub, failedRepo,
		"finance.payment.settled.dlq",
		3, 100*time.Millisecond, 1*time.Second,
		discardLogger(), nil,
	)
	svc.WithAsyncRetry("finance.payment.settled.retry", true)
	svc.WithSleepFunc(func(_ context.Context, _ time.Duration) error { return nil })

	payload, _ := json.Marshal(domain.PaymentSettledEvent{EventID: "evt-async-1", AccountID: "acc-1"})

	// Attempt 1 fails -> schedules attempt 2 on retry topic (non-blocking, zero DLQ).
	if err := svc.DeliverPaymentSettled(context.Background(), payload, nil); err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if len(pub.messages) != 1 || pub.messages[0].Topic != "finance.payment.settled.retry" {
		t.Fatalf("expected message on retry topic, got %+v", pub.messages)
	}
	if pub.messages[0].Headers["x-retry-attempt"] != "2" {
		t.Fatalf("expected x-retry-attempt=2, got %q", pub.messages[0].Headers["x-retry-attempt"])
	}
	if len(failedRepo.items) != 0 {
		t.Fatalf("expected zero DLQ items on attempt 1")
	}

	// Attempt 3 fails -> routes to DLQ + persists failed_webhook.
	if err := svc.DeliverPaymentSettled(context.Background(), payload, map[string]string{"x-retry-attempt": "3"}); err != nil {
		t.Fatalf("unexpected error on final attempt: %v", err)
	}
	if len(failedRepo.items) != 1 || pub.messages[1].Topic != "finance.payment.settled.dlq" {
		t.Fatalf("expected DLQ routing on final attempt")
	}
}
