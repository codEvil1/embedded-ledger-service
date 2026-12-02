package application

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"math"
	"math/rand/v2"
	"strconv"
	"time"

	"github.com/google/uuid"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/trace"

	"github.com/bruno/embedded-ledger-service/internal/domain"
	"github.com/bruno/embedded-ledger-service/internal/platform/observability"
)

// RetryableError signals whether a webhook delivery failure should be retried.
type RetryableError struct {
	StatusCode int
	Err        error
	Retryable  bool
}

func (e *RetryableError) Error() string {
	if e.StatusCode > 0 {
		return fmt.Sprintf("erp webhook http %d: %v", e.StatusCode, e.Err)
	}
	return e.Err.Error()
}

func (e *RetryableError) Unwrap() error {
	return e.Err
}

type SleepFunc func(ctx context.Context, d time.Duration) error

type WebhookDeliveryService struct {
	erpClient   domain.ERPWebhookClient
	publisher   domain.EventPublisher
	failedRepo  domain.FailedWebhookRepository
	retryTopic  string
	asyncRetry  bool
	dlqTopic    string
	maxAttempts int
	backoffBase time.Duration
	backoffMax  time.Duration
	sleepFn     SleepFunc
	logger      *slog.Logger
	metrics     *observability.Metrics
}

func NewWebhookDeliveryService(
	erpClient domain.ERPWebhookClient,
	publisher domain.EventPublisher,
	failedRepo domain.FailedWebhookRepository,
	dlqTopic string,
	maxAttempts int,
	backoffBase time.Duration,
	backoffMax time.Duration,
	logger *slog.Logger,
	metrics *observability.Metrics,
) *WebhookDeliveryService {
	if maxAttempts < 1 {
		maxAttempts = 3
	}
	if backoffBase <= 0 {
		backoffBase = 500 * time.Millisecond
	}
	if backoffMax <= 0 {
		backoffMax = 5 * time.Second
	}
	return &WebhookDeliveryService{
		erpClient:   erpClient,
		publisher:   publisher,
		failedRepo:  failedRepo,
		dlqTopic:    dlqTopic,
		maxAttempts: maxAttempts,
		backoffBase: backoffBase,
		backoffMax:  backoffMax,
		sleepFn:     defaultSleep,
		logger:      logger,
		metrics:     metrics,
	}
}

func (s *WebhookDeliveryService) WithSleepFunc(fn SleepFunc) {
	if fn != nil {
		s.sleepFn = fn
	}
}

func (s *WebhookDeliveryService) WithAsyncRetry(retryTopic string, enabled bool) {
	s.retryTopic = retryTopic
	s.asyncRetry = enabled && retryTopic != ""
}

func (s *WebhookDeliveryService) DeliverPaymentSettled(
	ctx context.Context,
	rawPayload json.RawMessage,
	headers map[string]string,
) error {
	parentCtx := observability.ExtractTraceContext(ctx, headers)
	consumeCtx, span := otel.Tracer("worker.webhook_delivery").Start(
		parentCtx,
		"WebhookDelivery.DeliverPaymentSettled",
		trace.WithSpanKind(trace.SpanKindConsumer),
	)
	defer span.End()

	var settled domain.PaymentSettledEvent
	_ = json.Unmarshal(rawPayload, &settled)

	eventID := settled.EventID
	if eventID == "" {
		eventID = uuid.NewString()
	}

	span.SetAttributes(
		attribute.String("event.id", eventID),
		attribute.String("account.id", settled.AccountID),
		attribute.Int("webhook.max_attempts", s.maxAttempts),
		attribute.Bool("webhook.async_retry", s.asyncRetry),
	)

	log := observability.LoggerWithTrace(consumeCtx, s.logger).With(
		"event_id", eventID,
		"account_id", settled.AccountID,
	)

	// Non-blocking async retry mode: attempt once per Kafka delivery and schedule delayed retries via retry topic.
	if s.asyncRetry {
		return s.deliverAsyncSingleAttempt(consumeCtx, span, eventID, settled, rawPayload, headers, log)
	}

	var lastErr error
	attempts := 0

	for attempt := 1; attempt <= s.maxAttempts; attempt++ {
		attempts = attempt
		start := time.Now()
		err := s.erpClient.SendPaymentNotification(consumeCtx, rawPayload, settled.SimulationHeaders)
		duration := time.Since(start).Seconds()

		if err == nil {
			if s.metrics != nil {
				s.metrics.WebhookDeliveryTotal.WithLabelValues("success").Inc()
				s.metrics.WebhookDeliveryDuration.WithLabelValues("success").Observe(duration)
			}
			log.Info("erp webhook delivered successfully", "attempt", attempt)
			return nil
		}

		lastErr = err
		retryable := isRetryable(err)
		if s.metrics != nil {
			s.metrics.WebhookDeliveryTotal.WithLabelValues("failed_attempt").Inc()
			s.metrics.WebhookDeliveryDuration.WithLabelValues("failed").Observe(duration)
		}

		log.Warn("erp webhook delivery attempt failed",
			"attempt", attempt,
			"max_attempts", s.maxAttempts,
			"retryable", retryable,
			"error", err,
		)

		if !retryable || attempt == s.maxAttempts {
			break
		}

		backoff := s.calculateBackoffWithJitter(attempt)
		log.Info("waiting exponential backoff before retry", "backoff", backoff.String(), "next_attempt", attempt+1)
		if sleepErr := s.sleepFn(consumeCtx, backoff); sleepErr != nil {
			return sleepErr
		}
	}

	span.RecordError(lastErr)
	span.SetStatus(codes.Error, "webhook delivery exhausted retries; routing to DLQ")

	return s.routeToDLQ(consumeCtx, eventID, settled.AccountID, rawPayload, lastErr, attempts, log)
}

func (s *WebhookDeliveryService) deliverAsyncSingleAttempt(
	ctx context.Context,
	span trace.Span,
	eventID string,
	settled domain.PaymentSettledEvent,
	rawPayload json.RawMessage,
	headers map[string]string,
	log *slog.Logger,
) error {
	attempt := 1
	if rawAttempt, ok := headers["x-retry-attempt"]; ok {
		if parsed, err := strconv.Atoi(rawAttempt); err == nil && parsed > 0 {
			attempt = parsed
		}
	}

	// Honor scheduled delay on retry topic messages.
	if rawNotBefore, ok := headers["x-retry-not-before"]; ok {
		if notBeforeMs, err := strconv.ParseInt(rawNotBefore, 10, 64); err == nil {
			wait := time.Until(time.UnixMilli(notBeforeMs))
			if wait > 0 {
				if sleepErr := s.sleepFn(ctx, wait); sleepErr != nil {
					return sleepErr
				}
			}
		}
	}

	start := time.Now()
	err := s.erpClient.SendPaymentNotification(ctx, rawPayload, settled.SimulationHeaders)
	duration := time.Since(start).Seconds()

	if err == nil {
		if s.metrics != nil {
			s.metrics.WebhookDeliveryTotal.WithLabelValues("success").Inc()
			s.metrics.WebhookDeliveryDuration.WithLabelValues("success").Observe(duration)
		}
		log.Info("erp webhook delivered successfully", "attempt", attempt)
		return nil
	}

	retryable := isRetryable(err)
	if s.metrics != nil {
		s.metrics.WebhookDeliveryTotal.WithLabelValues("failed_attempt").Inc()
		s.metrics.WebhookDeliveryDuration.WithLabelValues("failed").Observe(duration)
	}

	log.Warn("erp webhook delivery attempt failed",
		"attempt", attempt,
		"max_attempts", s.maxAttempts,
		"retryable", retryable,
		"error", err,
	)

	if retryable && attempt < s.maxAttempts {
		backoff := s.calculateBackoffWithJitter(attempt)
		notBefore := time.Now().UTC().Add(backoff).UnixMilli()

		retryHeaders := observability.InjectTraceContext(ctx)
		if retryHeaders == nil {
			retryHeaders = map[string]string{}
		}
		retryHeaders["x-retry-attempt"] = strconv.Itoa(attempt + 1)
		retryHeaders["x-retry-not-before"] = strconv.FormatInt(notBefore, 10)
		retryHeaders["x-last-error"] = err.Error()

		key := settled.AccountID
		if key == "" {
			key = eventID
		}
		if pubErr := s.publisher.Publish(ctx, s.retryTopic, key, rawPayload, retryHeaders); pubErr != nil {
			return fmt.Errorf("publish to async retry topic: %w", pubErr)
		}
		if s.metrics != nil {
			s.metrics.WebhookDeliveryTotal.WithLabelValues("scheduled_retry").Inc()
		}
		log.Info("scheduled non-blocking async retry",
			"retry_topic", s.retryTopic,
			"next_attempt", attempt+1,
			"backoff", backoff.String(),
		)
		return nil
	}

	span.RecordError(err)
	span.SetStatus(codes.Error, "webhook delivery exhausted retries; routing to DLQ")
	return s.routeToDLQ(ctx, eventID, settled.AccountID, rawPayload, err, attempt, log)
}

func (s *WebhookDeliveryService) routeToDLQ(
	ctx context.Context,
	eventID, aggregateKey string,
	rawPayload json.RawMessage,
	lastErr error,
	attempts int,
	log *slog.Logger,
) error {
	dlqHeaders := observability.InjectTraceContext(ctx)
	if dlqHeaders == nil {
		dlqHeaders = map[string]string{}
	}
	dlqHeaders["x-original-event-id"] = eventID
	dlqHeaders["x-dlq-reason"] = lastErr.Error()
	dlqHeaders["x-dlq-attempts"] = strconv.Itoa(attempts)

	key := aggregateKey
	if key == "" {
		key = eventID
	}

	if err := s.publisher.Publish(ctx, s.dlqTopic, key, rawPayload, dlqHeaders); err != nil {
		log.Error("failed to publish webhook event to kafka DLQ", "error", err)
		return fmt.Errorf("publish to dlq: %w", err)
	}

	fw := &domain.FailedWebhook{
		ID:        uuid.NewString(),
		EventID:   eventID,
		Payload:   rawPayload,
		LastError: lastErr.Error(),
		Attempts:  attempts,
		Status:    domain.FailedWebhookStatusFailed,
		CreatedAt: time.Now().UTC(),
	}
	if err := s.failedRepo.Create(ctx, fw); err != nil {
		log.Error("failed to persist failed_webhook record", "error", err)
		return fmt.Errorf("persist failed_webhook: %w", err)
	}

	if s.metrics != nil {
		s.metrics.WebhookDeliveryTotal.WithLabelValues("dlq").Inc()
		s.metrics.WebhookDLQTotal.Inc()
	}

	log.Error("webhook routed to DLQ and persisted in failed_webhooks",
		"failed_webhook_id", fw.ID,
		"dlq_topic", s.dlqTopic,
		"attempts", attempts,
		"last_error", lastErr.Error(),
	)
	return nil
}

func (s *WebhookDeliveryService) calculateBackoffWithJitter(attempt int) time.Duration {
	exp := float64(s.backoffBase) * math.Pow(2, float64(attempt-1))
	capped := math.Min(exp, float64(s.backoffMax))
	// Full/equal jitter: [50% .. 100%] of capped exponential backoff to avoid thundering herd.
	half := capped / 2
	jittered := half + rand.Float64()*half
	return time.Duration(jittered)
}

func isRetryable(err error) bool {
	var re *RetryableError
	if errors.As(err, &re) {
		return re.Retryable
	}
	// Network errors, timeouts, EOFs are retryable unless context was explicitly cancelled.
	return !errors.Is(err, context.Canceled)
}

func defaultSleep(ctx context.Context, d time.Duration) error {
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-t.C:
		return nil
	}
}
