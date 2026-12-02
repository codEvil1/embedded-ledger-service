package domain

import (
	"context"
	"encoding/json"
	"time"
)

// PaymentWebhookCommand is the input to settle a payment from a PSP webhook.
type PaymentWebhookCommand struct {
	EventID           string
	AccountID         string
	EntryType         EntryType
	AmountCents       int64
	PayloadHash       string
	Topic             string
	TraceContext      map[string]string
	SimulationHeaders map[string]string
}

// SettlementResult represents the outcome of processing a payment webhook.
type SettlementResult struct {
	AlreadyProcessed  bool         `json:"already_processed"`
	Entry             *LedgerEntry `json:"entry,omitempty"`
	BalanceAfterCents int64        `json:"balance_after_cents"`
}

type AccountRepository interface {
	Create(ctx context.Context, account *Account) error
	GetByID(ctx context.Context, id string) (*Account, error)
	GetStatement(ctx context.Context, accountID string, page, pageSize int) (*StatementPage, error)
}

type LedgerSettlementRepository interface {
	// SettlePayment executes idempotency check, pessimistic lock on account,
	// balance update, ledger entry insertion, balanced double-entry postings,
	// and outbox event creation in a single ACID transaction.
	SettlePayment(ctx context.Context, cmd PaymentWebhookCommand) (*SettlementResult, error)
}

type HoldRepository interface {
	CreateHold(ctx context.Context, accountID, referenceID string, amountCents int64, reason string) (*AccountHold, error)
	CaptureHold(ctx context.Context, accountID, holdID, topic string, traceContext map[string]string) (*AccountHold, error)
	ReleaseHold(ctx context.Context, accountID, holdID string) (*AccountHold, error)
	ListHolds(ctx context.Context, accountID string) ([]AccountHold, error)
}

type ReconciliationRepository interface {
	RunReconciliation(ctx context.Context) (*ReconciliationReport, error)
}

type OutboxRepository interface {
	// ProcessPendingBatch selects PENDING outbox rows using SELECT ... FOR UPDATE SKIP LOCKED,
	// invokes publishFn for each event, and marks successfully published events as PUBLISHED within the transaction.
	ProcessPendingBatch(ctx context.Context, batchSize int, publishFn func(ctx context.Context, evt OutboxEvent) error) (int, error)
	GetStats(ctx context.Context) (OutboxStats, error)
	CleanPublishedOlderThan(ctx context.Context, cutoff time.Time, limit int) (int64, error)
}

type FailedWebhookRepository interface {
	Create(ctx context.Context, fw *FailedWebhook) error
	List(ctx context.Context, status string, limit int) ([]FailedWebhook, error)
	// Reprocess atomically marks a failed webhook as REPROCESSED and enqueues a new outbox event.
	Reprocess(ctx context.Context, id, topic string, traceContext map[string]string) (*FailedWebhook, error)
	// ReprocessBatch atomically re-enqueues up to limit FAILED webhooks into outbox_events.
	ReprocessBatch(ctx context.Context, limit int, topic string, traceContext map[string]string) (int, error)
}

type EventPublisher interface {
	Publish(ctx context.Context, topic, key string, payload json.RawMessage, headers map[string]string) error
}

type ERPWebhookClient interface {
	SendPaymentNotification(ctx context.Context, payload json.RawMessage, simulationHeaders map[string]string) error
}

type HealthChecker interface {
	Check(ctx context.Context) error
}
