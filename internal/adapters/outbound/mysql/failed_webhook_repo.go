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

type FailedWebhookRepository struct {
	db *sql.DB
}

func NewFailedWebhookRepository(db *sql.DB) *FailedWebhookRepository {
	return &FailedWebhookRepository{db: db}
}

func (r *FailedWebhookRepository) Create(ctx context.Context, fw *domain.FailedWebhook) error {
	ctx, span := otel.Tracer("mysql.failed_webhook_repo").Start(ctx, "FailedWebhookRepository.Create")
	defer span.End()

	if fw.ID == "" {
		fw.ID = uuid.NewString()
	}
	if fw.Status == "" {
		fw.Status = domain.FailedWebhookStatusFailed
	}
	if fw.CreatedAt.IsZero() {
		fw.CreatedAt = time.Now().UTC()
	}

	const query = `
		INSERT INTO failed_webhooks (id, event_id, payload, last_error, attempts, status, created_at)
		VALUES (?, ?, ?, ?, ?, ?, ?)
	`
	_, err := r.db.ExecContext(ctx, query,
		fw.ID,
		fw.EventID,
		string(fw.Payload),
		fw.LastError,
		fw.Attempts,
		string(fw.Status),
		fw.CreatedAt.UTC(),
	)
	if err != nil {
		return fmt.Errorf("insert failed_webhook: %w", err)
	}
	span.SetAttributes(
		attribute.String("failed_webhook.id", fw.ID),
		attribute.String("event.id", fw.EventID),
	)
	return nil
}

func (r *FailedWebhookRepository) List(ctx context.Context, status string, limit int) ([]domain.FailedWebhook, error) {
	ctx, span := otel.Tracer("mysql.failed_webhook_repo").Start(ctx, "FailedWebhookRepository.List")
	defer span.End()

	if limit <= 0 || limit > 100 {
		limit = 50
	}

	var rows *sql.Rows
	var err error
	if status != "" {
		rows, err = r.db.QueryContext(ctx, `
			SELECT id, event_id, payload, last_error, attempts, status, created_at, reprocessed_at
			FROM failed_webhooks
			WHERE status = ?
			ORDER BY created_at DESC
			LIMIT ?
		`, status, limit)
	} else {
		rows, err = r.db.QueryContext(ctx, `
			SELECT id, event_id, payload, last_error, attempts, status, created_at, reprocessed_at
			FROM failed_webhooks
			ORDER BY created_at DESC
			LIMIT ?
		`, limit)
	}
	if err != nil {
		return nil, fmt.Errorf("query failed_webhooks: %w", err)
	}
	defer rows.Close()

	items := make([]domain.FailedWebhook, 0)
	for rows.Next() {
		var fw domain.FailedWebhook
		var payloadBytes []byte
		var st string
		var reprocessedAt sql.NullTime
		if err := rows.Scan(
			&fw.ID,
			&fw.EventID,
			&payloadBytes,
			&fw.LastError,
			&fw.Attempts,
			&st,
			&fw.CreatedAt,
			&reprocessedAt,
		); err != nil {
			return nil, fmt.Errorf("scan failed_webhook: %w", err)
		}
		fw.Payload = json.RawMessage(payloadBytes)
		fw.Status = domain.FailedWebhookStatus(st)
		if reprocessedAt.Valid {
			t := reprocessedAt.Time
			fw.ReprocessedAt = &t
		}
		items = append(items, fw)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("iterate failed_webhooks: %w", err)
	}
	return items, nil
}

func (r *FailedWebhookRepository) Reprocess(
	ctx context.Context,
	id, topic string,
	traceContext map[string]string,
) (*domain.FailedWebhook, error) {
	ctx, span := otel.Tracer("mysql.failed_webhook_repo").Start(ctx, "FailedWebhookRepository.Reprocess")
	defer span.End()
	span.SetAttributes(attribute.String("failed_webhook.id", id))

	tx, err := r.db.BeginTx(ctx, &sql.TxOptions{Isolation: sql.LevelReadCommitted})
	if err != nil {
		return nil, fmt.Errorf("begin reprocess tx: %w", err)
	}
	defer func() {
		_ = tx.Rollback()
	}()

	const selectQuery = `
		SELECT id, event_id, payload, last_error, attempts, status, created_at, reprocessed_at
		FROM failed_webhooks
		WHERE id = ?
		FOR UPDATE
	`
	var fw domain.FailedWebhook
	var payloadBytes []byte
	var st string
	var reprocessedAt sql.NullTime
	err = tx.QueryRowContext(ctx, selectQuery, id).Scan(
		&fw.ID,
		&fw.EventID,
		&payloadBytes,
		&fw.LastError,
		&fw.Attempts,
		&st,
		&fw.CreatedAt,
		&reprocessedAt,
	)
	if err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			return nil, domain.ErrFailedWebhookNotFound
		}
		return nil, fmt.Errorf("select failed_webhook for update: %w", err)
	}
	fw.Payload = json.RawMessage(payloadBytes)
	fw.Status = domain.FailedWebhookStatus(st)
	if reprocessedAt.Valid {
		t := reprocessedAt.Time
		fw.ReprocessedAt = &t
	}

	if fw.Status == domain.FailedWebhookStatusReprocessed {
		return nil, domain.ErrWebhookAlreadyReprocessed
	}

	// Clear any one-off failure simulation headers so reprocessing can succeed cleanly.
	aggregateID := fw.ID
	cleanPayload := fw.Payload
	var settled domain.PaymentSettledEvent
	if err := json.Unmarshal(fw.Payload, &settled); err == nil {
		if len(settled.AccountID) == 36 {
			aggregateID = settled.AccountID
		}
		if len(settled.SimulationHeaders) > 0 {
			settled.SimulationHeaders = nil
			if remarshaled, err := json.Marshal(settled); err == nil {
				cleanPayload = remarshaled
			}
		}
	}

	var traceCtxJSON any
	if len(traceContext) > 0 {
		if tcBytes, err := json.Marshal(traceContext); err == nil {
			traceCtxJSON = string(tcBytes)
		}
	}

	now := time.Now().UTC()
	outboxID := uuid.NewString()
	_, err = tx.ExecContext(ctx,
		`INSERT INTO outbox_events (id, topic, aggregate_id, payload, trace_context, status, created_at)
		 VALUES (?, ?, ?, ?, ?, 'PENDING', ?)`,
		outboxID, topic, aggregateID, string(cleanPayload), traceCtxJSON, now,
	)
	if err != nil {
		return nil, fmt.Errorf("enqueue outbox event for reprocess: %w", err)
	}

	_, err = tx.ExecContext(ctx,
		`UPDATE failed_webhooks SET status = 'REPROCESSED', reprocessed_at = ? WHERE id = ?`,
		now, fw.ID,
	)
	if err != nil {
		return nil, fmt.Errorf("update failed_webhook status: %w", err)
	}

	if err := tx.Commit(); err != nil {
		return nil, fmt.Errorf("commit reprocess tx: %w", err)
	}

	fw.Status = domain.FailedWebhookStatusReprocessed
	fw.ReprocessedAt = &now
	return &fw, nil
}

func (r *FailedWebhookRepository) ReprocessBatch(
	ctx context.Context,
	limit int,
	topic string,
	traceContext map[string]string,
) (int, error) {
	ctx, span := otel.Tracer("mysql.failed_webhook_repo").Start(ctx, "FailedWebhookRepository.ReprocessBatch")
	defer span.End()

	if limit <= 0 || limit > 200 {
		limit = 50
	}

	tx, err := r.db.BeginTx(ctx, &sql.TxOptions{Isolation: sql.LevelReadCommitted})
	if err != nil {
		return 0, fmt.Errorf("begin reprocess batch tx: %w", err)
	}
	defer func() { _ = tx.Rollback() }()

	rows, err := tx.QueryContext(ctx, `
		SELECT id, payload
		FROM failed_webhooks
		WHERE status = 'FAILED'
		ORDER BY created_at ASC
		LIMIT ?
		FOR UPDATE SKIP LOCKED
	`, limit)
	if err != nil {
		return 0, fmt.Errorf("select failed webhooks batch: %w", err)
	}

	type item struct {
		id      string
		payload json.RawMessage
	}
	var batch []item
	for rows.Next() {
		var it item
		var payloadBytes []byte
		if err := rows.Scan(&it.id, &payloadBytes); err != nil {
			_ = rows.Close()
			return 0, fmt.Errorf("scan failed webhook batch: %w", err)
		}
		it.payload = json.RawMessage(payloadBytes)
		batch = append(batch, it)
	}
	if err := rows.Err(); err != nil {
		_ = rows.Close()
		return 0, err
	}
	_ = rows.Close()

	if len(batch) == 0 {
		_ = tx.Commit()
		return 0, nil
	}

	var traceCtxJSON any
	if len(traceContext) > 0 {
		if tcBytes, err := json.Marshal(traceContext); err == nil {
			traceCtxJSON = string(tcBytes)
		}
	}

	now := time.Now().UTC()
	for _, it := range batch {
		aggregateID := it.id
		cleanPayload := it.payload
		var settled domain.PaymentSettledEvent
		if err := json.Unmarshal(it.payload, &settled); err == nil {
			if len(settled.AccountID) == 36 {
				aggregateID = settled.AccountID
			}
			if len(settled.SimulationHeaders) > 0 {
				settled.SimulationHeaders = nil
				if remarshaled, err := json.Marshal(settled); err == nil {
					cleanPayload = remarshaled
				}
			}
		}

		if _, err := tx.ExecContext(ctx,
			`INSERT INTO outbox_events (id, topic, aggregate_id, payload, trace_context, status, created_at)
			 VALUES (?, ?, ?, ?, ?, 'PENDING', ?)`,
			uuid.NewString(), topic, aggregateID, string(cleanPayload), traceCtxJSON, now,
		); err != nil {
			return 0, fmt.Errorf("enqueue batch outbox (%s): %w", it.id, err)
		}

		if _, err := tx.ExecContext(ctx,
			`UPDATE failed_webhooks SET status = 'REPROCESSED', reprocessed_at = ? WHERE id = ?`,
			now, it.id,
		); err != nil {
			return 0, fmt.Errorf("update batch failed_webhook (%s): %w", it.id, err)
		}
	}

	if err := tx.Commit(); err != nil {
		return 0, fmt.Errorf("commit reprocess batch tx: %w", err)
	}
	return len(batch), nil
}
