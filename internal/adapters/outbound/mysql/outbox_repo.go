package mysql

import (
	"context"
	"database/sql"
	"encoding/json"
	"fmt"
	"time"

	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"

	"github.com/bruno/embedded-ledger-service/internal/domain"
)

type OutboxRepository struct {
	db *sql.DB
}

func NewOutboxRepository(db *sql.DB) *OutboxRepository {
	return &OutboxRepository{db: db}
}

func (r *OutboxRepository) ProcessPendingBatch(
	ctx context.Context,
	batchSize int,
	publishFn func(ctx context.Context, evt domain.OutboxEvent) error,
) (int, error) {
	ctx, span := otel.Tracer("mysql.outbox_repo").Start(ctx, "OutboxRepository.ProcessPendingBatch")
	defer span.End()

	tx, err := r.db.BeginTx(ctx, &sql.TxOptions{Isolation: sql.LevelReadCommitted})
	if err != nil {
		return 0, fmt.Errorf("begin outbox tx: %w", err)
	}
	defer func() {
		_ = tx.Rollback()
	}()

	const selectQuery = `
		SELECT id, topic, aggregate_id, payload, trace_context, status, created_at
		FROM outbox_events
		WHERE status = 'PENDING'
		ORDER BY created_at ASC
		LIMIT ?
		FOR UPDATE SKIP LOCKED
	`
	rows, err := tx.QueryContext(ctx, selectQuery, batchSize)
	if err != nil {
		return 0, fmt.Errorf("select pending outbox events: %w", err)
	}

	events := make([]domain.OutboxEvent, 0, batchSize)
	for rows.Next() {
		var evt domain.OutboxEvent
		var payloadBytes []byte
		var traceCtxRaw sql.NullString
		var status string

		if err := rows.Scan(
			&evt.ID,
			&evt.Topic,
			&evt.AggregateID,
			&payloadBytes,
			&traceCtxRaw,
			&status,
			&evt.CreatedAt,
		); err != nil {
			_ = rows.Close()
			return 0, fmt.Errorf("scan outbox event: %w", err)
		}
		evt.Payload = json.RawMessage(payloadBytes)
		evt.Status = domain.OutboxStatus(status)

		if traceCtxRaw.Valid && traceCtxRaw.String != "" {
			var tc map[string]string
			if err := json.Unmarshal([]byte(traceCtxRaw.String), &tc); err == nil {
				evt.TraceContext = tc
			}
		}
		events = append(events, evt)
	}
	if err := rows.Err(); err != nil {
		_ = rows.Close()
		return 0, fmt.Errorf("iterate outbox events: %w", err)
	}
	if err := rows.Close(); err != nil {
		return 0, fmt.Errorf("close outbox rows: %w", err)
	}

	if len(events) == 0 {
		if err := tx.Commit(); err != nil {
			return 0, fmt.Errorf("commit empty outbox tx: %w", err)
		}
		return 0, nil
	}

	published := 0
	var firstErr error
	for _, evt := range events {
		if err := publishFn(ctx, evt); err != nil {
			firstErr = err
			break
		}

		now := time.Now().UTC()
		if _, err := tx.ExecContext(ctx,
			`UPDATE outbox_events SET status = 'PUBLISHED', published_at = ? WHERE id = ?`,
			now, evt.ID,
		); err != nil {
			return published, fmt.Errorf("mark outbox event published (%s): %w", evt.ID, err)
		}
		published++
	}

	if err := tx.Commit(); err != nil {
		return 0, fmt.Errorf("commit outbox tx: %w", err)
	}

	span.SetAttributes(
		attribute.Int("outbox.fetched", len(events)),
		attribute.Int("outbox.published", published),
	)
	return published, firstErr
}

func (r *OutboxRepository) GetStats(ctx context.Context) (domain.OutboxStats, error) {
	var stats domain.OutboxStats
	var oldestAge sql.NullFloat64

	const query = `
		SELECT
			COUNT(*),
			COALESCE(TIMESTAMPDIFF(MICROSECOND, MIN(created_at), UTC_TIMESTAMP(6)) / 1000000.0, 0)
		FROM outbox_events
		WHERE status = 'PENDING'
	`
	if err := r.db.QueryRowContext(ctx, query).Scan(&stats.PendingCount, &oldestAge); err != nil {
		return stats, fmt.Errorf("query outbox stats: %w", err)
	}
	if oldestAge.Valid && oldestAge.Float64 > 0 {
		stats.OldestPendingAgeSec = oldestAge.Float64
	}
	return stats, nil
}

func (r *OutboxRepository) CleanPublishedOlderThan(ctx context.Context, cutoff time.Time, limit int) (int64, error) {
	if limit <= 0 {
		limit = 500
	}
	res, err := r.db.ExecContext(ctx,
		`DELETE FROM outbox_events WHERE status = 'PUBLISHED' AND published_at < ? LIMIT ?`,
		cutoff.UTC(), limit,
	)
	if err != nil {
		return 0, fmt.Errorf("clean published outbox events: %w", err)
	}
	return res.RowsAffected()
}
