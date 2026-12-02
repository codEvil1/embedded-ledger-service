package application

import (
	"context"

	"github.com/bruno/embedded-ledger-service/internal/domain"
	"github.com/bruno/embedded-ledger-service/internal/platform/observability"
)

type AdminDLQService struct {
	repo         domain.FailedWebhookRepository
	settledTopic string
	metrics      *observability.Metrics
}

func NewAdminDLQService(
	repo domain.FailedWebhookRepository,
	settledTopic string,
	metrics *observability.Metrics,
) *AdminDLQService {
	return &AdminDLQService{
		repo:         repo,
		settledTopic: settledTopic,
		metrics:      metrics,
	}
}

func (s *AdminDLQService) ListFailedWebhooks(ctx context.Context, status string, limit int) ([]domain.FailedWebhook, error) {
	return s.repo.List(ctx, status, limit)
}

func (s *AdminDLQService) Reprocess(ctx context.Context, id string) (*domain.FailedWebhook, error) {
	traceCtx := observability.InjectTraceContext(ctx)
	fw, err := s.repo.Reprocess(ctx, id, s.settledTopic, traceCtx)
	if err != nil {
		return nil, err
	}
	if s.metrics != nil {
		s.metrics.DLQReprocessedTotal.Inc()
	}
	return fw, nil
}
