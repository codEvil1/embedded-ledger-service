package application

import (
	"context"
	"log/slog"
	"time"

	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/trace"

	"github.com/bruno/embedded-ledger-service/internal/domain"
	"github.com/bruno/embedded-ledger-service/internal/platform/observability"
)

type OutboxRelayService struct {
	outboxRepo   domain.OutboxRepository
	publisher    domain.EventPublisher
	pollInterval time.Duration
	batchSize    int
	logger       *slog.Logger
	metrics      *observability.Metrics
}

func NewOutboxRelayService(
	outboxRepo domain.OutboxRepository,
	publisher domain.EventPublisher,
	pollInterval time.Duration,
	batchSize int,
	logger *slog.Logger,
	metrics *observability.Metrics,
) *OutboxRelayService {
	if pollInterval <= 0 {
		pollInterval = 500 * time.Millisecond
	}
	if batchSize <= 0 {
		batchSize = 20
	}
	return &OutboxRelayService{
		outboxRepo:   outboxRepo,
		publisher:    publisher,
		pollInterval: pollInterval,
		batchSize:    batchSize,
		logger:       logger,
		metrics:      metrics,
	}
}

func (s *OutboxRelayService) RelayOnce(ctx context.Context) (int, error) {
	return s.outboxRepo.ProcessPendingBatch(ctx, s.batchSize, func(txCtx context.Context, evt domain.OutboxEvent) error {
		// Restore original request trace context so Kafka message continues the same distributed trace.
		parentCtx := observability.ExtractTraceContext(txCtx, evt.TraceContext)
		pubCtx, span := otel.Tracer("worker.outbox_relay").Start(
			parentCtx,
			"OutboxRelay.Publish",
			trace.WithSpanKind(trace.SpanKindProducer),
		)
		defer span.End()

		span.SetAttributes(
			attribute.String("messaging.system", "kafka"),
			attribute.String("messaging.destination.name", evt.Topic),
			attribute.String("outbox.event_id", evt.ID),
			attribute.String("outbox.aggregate_id", evt.AggregateID),
		)

		headers := observability.InjectTraceContext(pubCtx)
		if headers == nil {
			headers = map[string]string{}
		}
		headers["x-outbox-id"] = evt.ID

		if err := s.publisher.Publish(pubCtx, evt.Topic, evt.AggregateID, evt.Payload, headers); err != nil {
			span.RecordError(err)
			span.SetStatus(codes.Error, err.Error())
			if s.metrics != nil {
				s.metrics.OutboxPublishedTotal.WithLabelValues(evt.Topic, "error").Inc()
			}
			return err
		}

		if s.metrics != nil {
			s.metrics.OutboxPublishedTotal.WithLabelValues(evt.Topic, "published").Inc()
		}
		observability.LoggerWithTrace(pubCtx, s.logger).Info("outbox event published to kafka",
			"outbox_id", evt.ID,
			"topic", evt.Topic,
			"aggregate_id", evt.AggregateID,
		)
		return nil
	})
}

func (s *OutboxRelayService) Run(ctx context.Context) {
	ticker := time.NewTicker(s.pollInterval)
	defer ticker.Stop()

	s.logger.Info("outbox relay started",
		"poll_interval", s.pollInterval.String(),
		"batch_size", s.batchSize,
	)

	for {
		select {
		case <-ctx.Done():
			s.logger.Info("outbox relay shutting down")
			return
		case <-ticker.C:
			count, err := s.RelayOnce(ctx)
			if err != nil && ctx.Err() == nil {
				s.logger.Error("outbox relay batch failed", "error", err)
			} else if count > 0 {
				s.logger.Debug("outbox relay batch completed", "published", count)
			}
			s.collectLagMetrics(ctx)
		}
	}
}

func (s *OutboxRelayService) collectLagMetrics(ctx context.Context) {
	if s.metrics == nil {
		return
	}
	stats, err := s.outboxRepo.GetStats(ctx)
	if err != nil {
		return
	}
	s.metrics.OutboxPendingCount.Set(float64(stats.PendingCount))
	s.metrics.OutboxOldestPendingAgeSec.Set(stats.OldestPendingAgeSec)
}

func (s *OutboxRelayService) RunRetentionCleanup(ctx context.Context, retentionHours int, interval time.Duration) {
	if retentionHours <= 0 {
		retentionHours = 168
	}
	if interval <= 0 {
		interval = 10 * time.Minute
	}
	ticker := time.NewTicker(interval)
	defer ticker.Stop()

	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			cutoff := time.Now().UTC().Add(-time.Duration(retentionHours) * time.Hour)
			deleted, err := s.outboxRepo.CleanPublishedOlderThan(ctx, cutoff, 500)
			if err != nil && ctx.Err() == nil {
				s.logger.Error("outbox retention cleanup failed", "error", err)
				continue
			}
			if deleted > 0 {
				if s.metrics != nil {
					s.metrics.OutboxCleanedTotal.Add(float64(deleted))
				}
				s.logger.Info("purged old published outbox events", "deleted", deleted, "cutoff", cutoff.Format(time.RFC3339))
			}
		}
	}
}
