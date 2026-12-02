package mysql

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	mysqldriver "github.com/go-sql-driver/mysql"
	"github.com/google/uuid"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"

	"github.com/bruno/embedded-ledger-service/internal/domain"
)

func insertDoubleEntryPair(
	ctx context.Context,
	tx *sql.Tx,
	txID, accountID, eventID, debitLedgerCode, creditLedgerCode string,
	amountCents int64,
	createdAt time.Time,
) error {
	const q = `
		INSERT INTO double_entry_postings (id, transaction_id, account_id, ledger_code, direction, amount_cents, event_id, created_at)
		VALUES (?, ?, ?, ?, 'DEBIT', ?, ?, ?), (?, ?, ?, ?, 'CREDIT', ?, ?, ?)
	`
	_, err := tx.ExecContext(ctx, q,
		uuid.NewString(), txID, accountID, debitLedgerCode, amountCents, eventID, createdAt,
		uuid.NewString(), txID, accountID, creditLedgerCode, amountCents, eventID, createdAt,
	)
	if err != nil {
		return fmt.Errorf("insert double_entry_postings: %w", err)
	}
	return nil
}

type HoldRepository struct {
	db *sql.DB
}

func NewHoldRepository(db *sql.DB) *HoldRepository {
	return &HoldRepository{db: db}
}

func (r *HoldRepository) CreateHold(ctx context.Context, accountID, referenceID string, amountCents int64, reason string) (*domain.AccountHold, error) {
	ctx, span := otel.Tracer("mysql.hold_repo").Start(ctx, "HoldRepository.CreateHold")
	defer span.End()
	span.SetAttributes(attribute.String("account.id", accountID), attribute.Int64("amount.cents", amountCents))

	tx, err := r.db.BeginTx(ctx, &sql.TxOptions{Isolation: sql.LevelReadCommitted})
	if err != nil {
		return nil, fmt.Errorf("begin hold tx: %w", err)
	}
	defer func() { _ = tx.Rollback() }()

	var balance, pending int64
	var status string
	err = tx.QueryRowContext(ctx,
		`SELECT balance_cents, pending_cents, status FROM accounts WHERE id = ? FOR UPDATE`,
		accountID,
	).Scan(&balance, &pending, &status)
	if err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			return nil, domain.ErrAccountNotFound
		}
		return nil, fmt.Errorf("lock account for hold: %w", err)
	}

	if domain.AccountStatus(status) != domain.AccountStatusActive {
		return nil, domain.ErrAccountNotActive
	}
	if balance < amountCents {
		return nil, domain.ErrInsufficientFunds
	}

	now := time.Now().UTC()
	hold := &domain.AccountHold{
		ID:          uuid.NewString(),
		AccountID:   accountID,
		ReferenceID: referenceID,
		AmountCents: amountCents,
		Status:      domain.HoldStatusActive,
		Reason:      reason,
		CreatedAt:   now,
	}

	_, err = tx.ExecContext(ctx,
		`INSERT INTO account_holds (id, account_id, reference_id, amount_cents, status, reason, created_at)
		 VALUES (?, ?, ?, ?, 'ACTIVE', ?, ?)`,
		hold.ID, hold.AccountID, hold.ReferenceID, hold.AmountCents, hold.Reason, now,
	)
	if err != nil {
		var mysqlErr *mysqldriver.MySQLError
		if errors.As(err, &mysqlErr) && mysqlErr.Number == 1062 {
			return nil, domain.ErrDuplicateHoldReference
		}
		return nil, fmt.Errorf("insert account_hold: %w", err)
	}

	_, err = tx.ExecContext(ctx,
		`UPDATE accounts SET balance_cents = ?, pending_cents = ?, updated_at = ? WHERE id = ?`,
		balance-amountCents, pending+amountCents, now, accountID,
	)
	if err != nil {
		return nil, fmt.Errorf("update account for hold: %w", err)
	}

	if err := insertDoubleEntryPair(ctx, tx, hold.ID, accountID, "hold-create-"+hold.ID, "MERCHANT_AVAILABLE", "MERCHANT_PENDING", amountCents, now); err != nil {
		return nil, err
	}

	if err := tx.Commit(); err != nil {
		return nil, fmt.Errorf("commit hold tx: %w", err)
	}
	return hold, nil
}

func (r *HoldRepository) CaptureHold(ctx context.Context, accountID, holdID, topic string, traceContext map[string]string) (*domain.AccountHold, error) {
	ctx, span := otel.Tracer("mysql.hold_repo").Start(ctx, "HoldRepository.CaptureHold")
	defer span.End()

	tx, err := r.db.BeginTx(ctx, &sql.TxOptions{Isolation: sql.LevelReadCommitted})
	if err != nil {
		return nil, fmt.Errorf("begin capture hold tx: %w", err)
	}
	defer func() { _ = tx.Rollback() }()

	var balance, pending int64
	if err := tx.QueryRowContext(ctx,
		`SELECT balance_cents, pending_cents FROM accounts WHERE id = ? FOR UPDATE`,
		accountID,
	).Scan(&balance, &pending); err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			return nil, domain.ErrAccountNotFound
		}
		return nil, fmt.Errorf("lock account for capture: %w", err)
	}

	var hold domain.AccountHold
	var status string
	err = tx.QueryRowContext(ctx,
		`SELECT id, account_id, reference_id, amount_cents, status, reason, created_at
		 FROM account_holds WHERE id = ? AND account_id = ? FOR UPDATE`,
		holdID, accountID,
	).Scan(&hold.ID, &hold.AccountID, &hold.ReferenceID, &hold.AmountCents, &status, &hold.Reason, &hold.CreatedAt)
	if err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			return nil, domain.ErrHoldNotFound
		}
		return nil, fmt.Errorf("lock hold for capture: %w", err)
	}
	hold.Status = domain.HoldStatus(status)
	if hold.Status != domain.HoldStatusActive {
		return nil, domain.ErrHoldNotActive
	}

	now := time.Now().UTC()
	_, err = tx.ExecContext(ctx,
		`UPDATE accounts SET pending_cents = ?, updated_at = ? WHERE id = ?`,
		pending-hold.AmountCents, now, accountID,
	)
	if err != nil {
		return nil, fmt.Errorf("update account pending on capture: %w", err)
	}

	_, err = tx.ExecContext(ctx,
		`UPDATE account_holds SET status = 'CAPTURED', resolved_at = ? WHERE id = ?`,
		now, hold.ID,
	)
	if err != nil {
		return nil, fmt.Errorf("mark hold captured: %w", err)
	}

	eventID := "hold-capture-" + hold.ID
	entry, err := domain.NewLedgerEntry(accountID, eventID, domain.EntryTypeDebit, hold.AmountCents, balance)
	if err != nil {
		return nil, err
	}
	_, err = tx.ExecContext(ctx,
		`INSERT INTO ledger_entries (id, account_id, event_id, entry_type, amount_cents, balance_after_cents, created_at)
		 VALUES (?, ?, ?, 'DEBIT', ?, ?, ?)`,
		entry.ID, entry.AccountID, entry.EventID, entry.AmountCents, entry.BalanceAfterCents, now,
	)
	if err != nil {
		return nil, fmt.Errorf("insert ledger entry on capture: %w", err)
	}

	if err := insertDoubleEntryPair(ctx, tx, entry.ID, accountID, eventID, "MERCHANT_PENDING", "PSP_CLEARING", hold.AmountCents, now); err != nil {
		return nil, err
	}

	// Emit outbox event so ERP receives the captured settlement.
	settledEvent := domain.PaymentSettledEvent{
		EventType:         "payment.settled",
		EventID:           eventID,
		AccountID:         accountID,
		EntryID:           entry.ID,
		EntryType:         domain.EntryTypeDebit,
		AmountCents:       hold.AmountCents,
		BalanceAfterCents: balance,
		SettledAt:         now,
	}
	payloadBytes, _ := json.Marshal(settledEvent)
	var traceCtxJSON any
	if len(traceContext) > 0 {
		if b, err := json.Marshal(traceContext); err == nil {
			traceCtxJSON = string(b)
		}
	}
	_, err = tx.ExecContext(ctx,
		`INSERT INTO outbox_events (id, topic, aggregate_id, payload, trace_context, status, created_at)
		 VALUES (?, ?, ?, ?, ?, 'PENDING', ?)`,
		uuid.NewString(), topic, accountID, string(payloadBytes), traceCtxJSON, now,
	)
	if err != nil {
		return nil, fmt.Errorf("insert outbox on capture: %w", err)
	}

	if err := tx.Commit(); err != nil {
		return nil, fmt.Errorf("commit capture tx: %w", err)
	}

	hold.Status = domain.HoldStatusCaptured
	hold.ResolvedAt = &now
	return &hold, nil
}

func (r *HoldRepository) ReleaseHold(ctx context.Context, accountID, holdID string) (*domain.AccountHold, error) {
	ctx, span := otel.Tracer("mysql.hold_repo").Start(ctx, "HoldRepository.ReleaseHold")
	defer span.End()

	tx, err := r.db.BeginTx(ctx, &sql.TxOptions{Isolation: sql.LevelReadCommitted})
	if err != nil {
		return nil, fmt.Errorf("begin release hold tx: %w", err)
	}
	defer func() { _ = tx.Rollback() }()

	var balance, pending int64
	if err := tx.QueryRowContext(ctx,
		`SELECT balance_cents, pending_cents FROM accounts WHERE id = ? FOR UPDATE`,
		accountID,
	).Scan(&balance, &pending); err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			return nil, domain.ErrAccountNotFound
		}
		return nil, fmt.Errorf("lock account for release: %w", err)
	}

	var hold domain.AccountHold
	var status string
	err = tx.QueryRowContext(ctx,
		`SELECT id, account_id, reference_id, amount_cents, status, reason, created_at
		 FROM account_holds WHERE id = ? AND account_id = ? FOR UPDATE`,
		holdID, accountID,
	).Scan(&hold.ID, &hold.AccountID, &hold.ReferenceID, &hold.AmountCents, &status, &hold.Reason, &hold.CreatedAt)
	if err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			return nil, domain.ErrHoldNotFound
		}
		return nil, fmt.Errorf("lock hold for release: %w", err)
	}
	hold.Status = domain.HoldStatus(status)
	if hold.Status != domain.HoldStatusActive {
		return nil, domain.ErrHoldNotActive
	}

	now := time.Now().UTC()
	_, err = tx.ExecContext(ctx,
		`UPDATE accounts SET balance_cents = ?, pending_cents = ?, updated_at = ? WHERE id = ?`,
		balance+hold.AmountCents, pending-hold.AmountCents, now, accountID,
	)
	if err != nil {
		return nil, fmt.Errorf("update account on release: %w", err)
	}

	_, err = tx.ExecContext(ctx,
		`UPDATE account_holds SET status = 'RELEASED', resolved_at = ? WHERE id = ?`,
		now, hold.ID,
	)
	if err != nil {
		return nil, fmt.Errorf("mark hold released: %w", err)
	}

	if err := insertDoubleEntryPair(ctx, tx, hold.ID, accountID, "hold-release-"+hold.ID, "MERCHANT_PENDING", "MERCHANT_AVAILABLE", hold.AmountCents, now); err != nil {
		return nil, err
	}

	if err := tx.Commit(); err != nil {
		return nil, fmt.Errorf("commit release tx: %w", err)
	}

	hold.Status = domain.HoldStatusReleased
	hold.ResolvedAt = &now
	return &hold, nil
}

func (r *HoldRepository) ListHolds(ctx context.Context, accountID string) ([]domain.AccountHold, error) {
	rows, err := r.db.QueryContext(ctx, `
		SELECT id, account_id, reference_id, amount_cents, status, reason, created_at, resolved_at
		FROM account_holds
		WHERE account_id = ?
		ORDER BY created_at DESC
		LIMIT 100
	`, accountID)
	if err != nil {
		return nil, fmt.Errorf("list holds: %w", err)
	}
	defer rows.Close()

	holds := make([]domain.AccountHold, 0)
	for rows.Next() {
		var h domain.AccountHold
		var st string
		var resolved sql.NullTime
		if err := rows.Scan(&h.ID, &h.AccountID, &h.ReferenceID, &h.AmountCents, &st, &h.Reason, &h.CreatedAt, &resolved); err != nil {
			return nil, fmt.Errorf("scan hold: %w", err)
		}
		h.Status = domain.HoldStatus(st)
		if resolved.Valid {
			t := resolved.Time
			h.ResolvedAt = &t
		}
		holds = append(holds, h)
	}
	return holds, rows.Err()
}
