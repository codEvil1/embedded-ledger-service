package mysql

import (
	"context"
	"database/sql"
	"fmt"
	"time"

	"go.opentelemetry.io/otel"

	"github.com/bruno/embedded-ledger-service/internal/domain"
)

type ReconciliationRepository struct {
	db *sql.DB
}

func NewReconciliationRepository(db *sql.DB) *ReconciliationRepository {
	return &ReconciliationRepository{db: db}
}

func (r *ReconciliationRepository) RunReconciliation(ctx context.Context) (*domain.ReconciliationReport, error) {
	ctx, span := otel.Tracer("mysql.reconciliation_repo").Start(ctx, "ReconciliationRepository.RunReconciliation")
	defer span.End()

	report := &domain.ReconciliationReport{
		CheckedAt:            time.Now().UTC(),
		AccountDiscrepancies: make([]domain.AccountDiscrepancy, 0),
	}

	if err := r.db.QueryRowContext(ctx, `SELECT COUNT(*) FROM accounts`).Scan(&report.AccountsChecked); err != nil {
		return nil, fmt.Errorf("count accounts: %w", err)
	}

	// 1. Check account balances (available + pending) vs immutable ledger_entries net sum.
	const accountAuditQuery = `
		SELECT
			a.id,
			(a.balance_cents + a.pending_cents) AS stored_total,
			COALESCE(SUM(CASE WHEN l.entry_type = 'CREDIT' THEN l.amount_cents WHEN l.entry_type = 'DEBIT' THEN -l.amount_cents ELSE 0 END), 0) AS computed_total
		FROM accounts a
		LEFT JOIN ledger_entries l ON l.account_id = a.id
		GROUP BY a.id, a.balance_cents, a.pending_cents
		HAVING stored_total <> computed_total
	`
	rows, err := r.db.QueryContext(ctx, accountAuditQuery)
	if err != nil {
		return nil, fmt.Errorf("run account reconciliation query: %w", err)
	}
	defer rows.Close()

	for rows.Next() {
		var d domain.AccountDiscrepancy
		if err := rows.Scan(&d.AccountID, &d.StoredTotalCents, &d.ComputedLedgerCents); err != nil {
			return nil, fmt.Errorf("scan discrepancy: %w", err)
		}
		d.DifferenceCents = d.StoredTotalCents - d.ComputedLedgerCents
		report.AccountDiscrepancies = append(report.AccountDiscrepancies, d)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("iterate discrepancies: %w", err)
	}

	// 2. Check global double-entry accounting invariant: SUM(DEBIT) == SUM(CREDIT).
	const doubleEntryQuery = `
		SELECT
			COALESCE(SUM(CASE WHEN direction = 'DEBIT' THEN amount_cents ELSE 0 END), 0),
			COALESCE(SUM(CASE WHEN direction = 'CREDIT' THEN amount_cents ELSE 0 END), 0)
		FROM double_entry_postings
	`
	if err := r.db.QueryRowContext(ctx, doubleEntryQuery).Scan(
		&report.TotalDoubleEntryDebit,
		&report.TotalDoubleEntryCredit,
	); err != nil {
		return nil, fmt.Errorf("check double entry balance: %w", err)
	}

	report.DoubleEntryBalanced = report.TotalDoubleEntryDebit == report.TotalDoubleEntryCredit
	report.Healthy = report.DoubleEntryBalanced && len(report.AccountDiscrepancies) == 0

	return report, nil
}
