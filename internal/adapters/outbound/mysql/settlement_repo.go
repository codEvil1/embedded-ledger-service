package mysql

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	"github.com/google/uuid"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"

	"github.com/bruno/embedded-ledger-service/internal/domain"
)

type LedgerSettlementRepository struct {
	db *sql.DB
}

func NewLedgerSettlementRepository(db *sql.DB) *LedgerSettlementRepository {
	return &LedgerSettlementRepository{db: db}
}

func (r *LedgerSettlementRepository) SettlePayment(ctx context.Context, cmd domain.PaymentWebhookCommand) (*domain.SettlementResult, error) {
	ctx, span := otel.Tracer("mysql.settlement_repo").Start(ctx, "LedgerSettlementRepository.SettlePayment")
	defer span.End()
	span.SetAttributes(
		attribute.String("event.id", cmd.EventID),
		attribute.String("account.id", cmd.AccountID),
		attribute.String("entry.type", string(cmd.EntryType)),
		attribute.Int64("amount.cents", cmd.AmountCents),
	)

	tx, err := r.db.BeginTx(ctx, &sql.TxOptions{Isolation: sql.LevelReadCommitted})
	if err != nil {
		return nil, fmt.Errorf("begin tx: %w", err)
	}
	defer func() {
		_ = tx.Rollback()
	}()

	now := time.Now().UTC()

	// 1. Idempotency check inside the same ACID transaction.
	res, err := tx.ExecContext(ctx,
		`INSERT IGNORE INTO processed_events (event_id, payload_hash, processed_at) VALUES (?, ?, ?)`,
		cmd.EventID, cmd.PayloadHash, now,
	)
	if err != nil {
		return nil, fmt.Errorf("insert processed_event: %w", err)
	}

	affected, err := res.RowsAffected()
	if err != nil {
		return nil, fmt.Errorf("check processed_event rows affected: %w", err)
	}
	if affected == 0 {
		// Already processed: return existing balance without mutating state.
		var balance int64
		err = tx.QueryRowContext(ctx, `SELECT balance_cents FROM accounts WHERE id = ?`, cmd.AccountID).Scan(&balance)
		if err != nil && !errors.Is(err, sql.ErrNoRows) {
			return nil, fmt.Errorf("read balance for idempotent event: %w", err)
		}
		if err := tx.Commit(); err != nil {
			return nil, fmt.Errorf("commit idempotent tx: %w", err)
		}
		span.SetAttributes(attribute.Bool("idempotent.duplicate", true))
		return &domain.SettlementResult{
			AlreadyProcessed:  true,
			BalanceAfterCents: balance,
		}, nil
	}

	// 2. Pessimistic lock on the target account row to prevent negative balances or lost updates.
	const lockAccountQuery = `
		SELECT id, merchant_name, document, balance_cents, status, created_at, updated_at
		FROM accounts
		WHERE id = ?
		FOR UPDATE
	`
	var acc domain.Account
	var status string
	err = tx.QueryRowContext(ctx, lockAccountQuery, cmd.AccountID).Scan(
		&acc.ID,
		&acc.MerchantName,
		&acc.Document,
		&acc.BalanceCents,
		&status,
		&acc.CreatedAt,
		&acc.UpdatedAt,
	)
	if err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			return nil, domain.ErrAccountNotFound
		}
		return nil, fmt.Errorf("lock account for update: %w", err)
	}
	acc.Status = domain.AccountStatus(status)

	// 3. Apply domain rule (validates ACTIVE status, positive amount, non-negative balance).
	newBalance, err := acc.ApplyEntry(cmd.EntryType, cmd.AmountCents)
	if err != nil {
		return nil, err
	}

	// 4. Update account balance.
	_, err = tx.ExecContext(ctx,
		`UPDATE accounts SET balance_cents = ?, updated_at = ? WHERE id = ?`,
		newBalance, acc.UpdatedAt.UTC(), acc.ID,
	)
	if err != nil {
		return nil, fmt.Errorf("update account balance: %w", err)
	}

	// 5. Append immutable ledger entry.
	entry, err := domain.NewLedgerEntry(acc.ID, cmd.EventID, cmd.EntryType, cmd.AmountCents, newBalance)
	if err != nil {
		return nil, err
	}

	_, err = tx.ExecContext(ctx,
		`INSERT INTO ledger_entries (id, account_id, event_id, entry_type, amount_cents, balance_after_cents, created_at)
		 VALUES (?, ?, ?, ?, ?, ?, ?)`,
		entry.ID, entry.AccountID, entry.EventID, string(entry.EntryType),
		entry.AmountCents, entry.BalanceAfterCents, entry.CreatedAt.UTC(),
	)
	if err != nil {
		return nil, fmt.Errorf("insert ledger_entry: %w", err)
	}

	// 5b. Record balanced Double-Entry Accounting postings (SUM(debits) == SUM(credits)).
	debitCode, creditCode := "PSP_CLEARING", "MERCHANT_AVAILABLE"
	if entry.EntryType == domain.EntryTypeDebit {
		debitCode, creditCode = "MERCHANT_AVAILABLE", "PSP_CLEARING"
	}
	if err := insertDoubleEntryPair(ctx, tx, entry.ID, acc.ID, entry.EventID, debitCode, creditCode, entry.AmountCents, entry.CreatedAt.UTC()); err != nil {
		return nil, err
	}

	// 6. Insert transactional outbox event in the same ACID transaction.
	settledEvent := domain.PaymentSettledEvent{
		EventType:         "payment.settled",
		EventID:           cmd.EventID,
		AccountID:         acc.ID,
		EntryID:           entry.ID,
		EntryType:         entry.EntryType,
		AmountCents:       entry.AmountCents,
		BalanceAfterCents: entry.BalanceAfterCents,
		SettledAt:         entry.CreatedAt.UTC(),
		SimulationHeaders: cmd.SimulationHeaders,
	}
	payloadBytes, err := json.Marshal(settledEvent)
	if err != nil {
		return nil, fmt.Errorf("marshal outbox payload: %w", err)
	}

	var traceCtxJSON any
	if len(cmd.TraceContext) > 0 {
		tcBytes, err := json.Marshal(cmd.TraceContext)
		if err != nil {
			return nil, fmt.Errorf("marshal trace context: %w", err)
		}
		traceCtxJSON = string(tcBytes)
	}

	outboxID := uuid.NewString()
	_, err = tx.ExecContext(ctx,
		`INSERT INTO outbox_events (id, topic, aggregate_id, payload, trace_context, status, created_at)
		 VALUES (?, ?, ?, ?, ?, ?, ?)`,
		outboxID, cmd.Topic, acc.ID, string(payloadBytes), traceCtxJSON, string(domain.OutboxStatusPending), now,
	)
	if err != nil {
		return nil, fmt.Errorf("insert outbox_event: %w", err)
	}

	if err := tx.Commit(); err != nil {
		return nil, fmt.Errorf("commit settlement tx: %w", err)
	}

	span.SetAttributes(
		attribute.String("ledger.entry_id", entry.ID),
		attribute.String("outbox.id", outboxID),
		attribute.Int64("balance.after_cents", newBalance),
	)

	return &domain.SettlementResult{
		AlreadyProcessed:  false,
		Entry:             entry,
		BalanceAfterCents: newBalance,
	}, nil
}
