package application

import (
	"context"
	"log/slog"
	"time"

	"github.com/bruno/embedded-ledger-service/internal/domain"
	"github.com/bruno/embedded-ledger-service/internal/platform/observability"
)

type ReconciliationService struct {
	repo    domain.ReconciliationRepository
	logger  *slog.Logger
	metrics *observability.Metrics
}

func NewReconciliationService(repo domain.ReconciliationRepository, logger *slog.Logger, metrics *observability.Metrics) *ReconciliationService {
	return &ReconciliationService{
		repo:    repo,
		logger:  logger,
		metrics: metrics,
	}
}

func (s *ReconciliationService) RunOnce(ctx context.Context) (*domain.ReconciliationReport, error) {
	report, err := s.repo.RunReconciliation(ctx)
	if err != nil {
		return nil, err
	}

	discrepancies := float64(len(report.AccountDiscrepancies))
	if !report.DoubleEntryBalanced {
		discrepancies += 1
	}
	if s.metrics != nil {
		s.metrics.ReconciliationDiscrepancies.Set(discrepancies)
	}

	if !report.Healthy && s.logger != nil {
		s.logger.Error("accounting reconciliation mismatch detected",
			"account_discrepancies", len(report.AccountDiscrepancies),
			"double_entry_balanced", report.DoubleEntryBalanced,
			"total_debit", report.TotalDoubleEntryDebit,
			"total_credit", report.TotalDoubleEntryCredit,
		)
	}
	return report, nil
}

func (s *ReconciliationService) RunPeriodic(ctx context.Context, interval time.Duration) {
	if interval <= 0 {
		interval = 30 * time.Second
	}
	ticker := time.NewTicker(interval)
	defer ticker.Stop()

	if _, err := s.RunOnce(ctx); err != nil && s.logger != nil {
		s.logger.Warn("initial reconciliation check failed", "error", err)
	}

	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			if _, err := s.RunOnce(ctx); err != nil && ctx.Err() == nil && s.logger != nil {
				s.logger.Error("periodic reconciliation failed", "error", err)
			}
		}
	}
}
