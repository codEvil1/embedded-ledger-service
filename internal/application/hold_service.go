package application

import (
	"context"
	"strings"

	"github.com/bruno/embedded-ledger-service/internal/domain"
	"github.com/bruno/embedded-ledger-service/internal/platform/observability"
)

type HoldService struct {
	repo         domain.HoldRepository
	settledTopic string
	metrics      *observability.Metrics
}

func NewHoldService(repo domain.HoldRepository, settledTopic string, metrics *observability.Metrics) *HoldService {
	return &HoldService{
		repo:         repo,
		settledTopic: settledTopic,
		metrics:      metrics,
	}
}

func (s *HoldService) CreateHold(ctx context.Context, accountID, referenceID string, amountCents int64, reason string) (*domain.AccountHold, error) {
	if strings.TrimSpace(accountID) == "" {
		return nil, domain.ErrInvalidAccountID
	}
	if strings.TrimSpace(referenceID) == "" {
		return nil, domain.ErrInvalidHoldReference
	}
	if amountCents <= 0 {
		return nil, domain.ErrInvalidAmount
	}

	hold, err := s.repo.CreateHold(ctx, accountID, strings.TrimSpace(referenceID), amountCents, strings.TrimSpace(reason))
	if err != nil {
		return nil, err
	}
	if s.metrics != nil {
		s.metrics.HoldsTotal.WithLabelValues("created").Inc()
	}
	return hold, nil
}

func (s *HoldService) CaptureHold(ctx context.Context, accountID, holdID string) (*domain.AccountHold, error) {
	traceCtx := observability.InjectTraceContext(ctx)
	hold, err := s.repo.CaptureHold(ctx, accountID, holdID, s.settledTopic, traceCtx)
	if err != nil {
		return nil, err
	}
	if s.metrics != nil {
		s.metrics.HoldsTotal.WithLabelValues("captured").Inc()
	}
	return hold, nil
}

func (s *HoldService) ReleaseHold(ctx context.Context, accountID, holdID string) (*domain.AccountHold, error) {
	hold, err := s.repo.ReleaseHold(ctx, accountID, holdID)
	if err != nil {
		return nil, err
	}
	if s.metrics != nil {
		s.metrics.HoldsTotal.WithLabelValues("released").Inc()
	}
	return hold, nil
}

func (s *HoldService) ListHolds(ctx context.Context, accountID string) ([]domain.AccountHold, error) {
	if strings.TrimSpace(accountID) == "" {
		return nil, domain.ErrInvalidAccountID
	}
	return s.repo.ListHolds(ctx, accountID)
}
