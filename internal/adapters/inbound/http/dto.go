package http

import (
	"time"

	"github.com/bruno/embedded-ledger-service/internal/domain"
)

type CreateAccountRequest struct {
	MerchantName string `json:"merchant_name" example:"Loja Exemplo LTDA"`
	Document     string `json:"document" example:"12345678000199"`
}

type AccountResponse struct {
	ID           string    `json:"id" example:"550e8400-e29b-41d4-a716-446655440000"`
	MerchantName string    `json:"merchant_name" example:"Loja Exemplo LTDA"`
	Document     string    `json:"document" example:"12345678000199"`
	BalanceCents int64     `json:"balance_cents" example:"15000"`
	PendingCents int64     `json:"pending_cents" example:"0"`
	Status       string    `json:"status" example:"ACTIVE"`
	CreatedAt    time.Time `json:"created_at"`
	UpdatedAt    time.Time `json:"updated_at"`
}

type BalanceResponse struct {
	AccountID    string    `json:"account_id" example:"550e8400-e29b-41d4-a716-446655440000"`
	MerchantName string    `json:"merchant_name" example:"Loja Exemplo LTDA"`
	BalanceCents int64     `json:"balance_cents" example:"15000"`
	PendingCents int64     `json:"pending_cents" example:"2000"`
	Status       string    `json:"status" example:"ACTIVE"`
	UpdatedAt    time.Time `json:"updated_at"`
}

type CreateHoldRequest struct {
	ReferenceID string `json:"reference_id" example:"hold-pix-payout-001"`
	AmountCents int64  `json:"amount_cents" example:"2500"`
	Reason      string `json:"reason" example:"Reserva de saque Pix pendente"`
}

type HoldsListResponse struct {
	Items []domain.AccountHold `json:"items"`
	Count int                  `json:"count"`
}

type ReprocessBatchRequest struct {
	Limit int `json:"limit" example:"50"`
}

type ReprocessBatchResponse struct {
	ReprocessedCount int    `json:"reprocessed_count" example:"12"`
	Message          string `json:"message" example:"failed webhooks re-enqueued into transactional outbox"`
}

type PaymentWebhookRequest struct {
	EventID     string `json:"event_id" example:"evt_psp_2026_0001"`
	AccountID   string `json:"account_id" example:"550e8400-e29b-41d4-a716-446655440000"`
	EntryType   string `json:"entry_type" enums:"CREDIT,DEBIT" example:"CREDIT"`
	AmountCents int64  `json:"amount_cents" example:"10000"`
}

type PaymentWebhookResponse struct {
	EventID           string              `json:"event_id" example:"evt_psp_2026_0001"`
	Status            string              `json:"status" example:"SETTLED"`
	AlreadyProcessed  bool                `json:"already_processed" example:"false"`
	BalanceAfterCents int64               `json:"balance_after_cents" example:"10000"`
	Entry             *domain.LedgerEntry `json:"entry,omitempty"`
}

type StatementResponse struct {
	AccountID    string               `json:"account_id"`
	BalanceCents int64                `json:"balance_cents"`
	Entries      []domain.LedgerEntry `json:"entries"`
	Page         int                  `json:"page" example:"1"`
	PageSize     int                  `json:"page_size" example:"20"`
	TotalItems   int64                `json:"total_items" example:"1"`
	TotalPages   int                  `json:"total_pages" example:"1"`
}

type FailedWebhooksListResponse struct {
	Items []domain.FailedWebhook `json:"items"`
	Count int                    `json:"count"`
}

type ReprocessResponse struct {
	ID            string     `json:"id"`
	EventID       string     `json:"event_id"`
	Status        string     `json:"status" example:"REPROCESSED"`
	ReprocessedAt *time.Time `json:"reprocessed_at,omitempty"`
	Message       string     `json:"message" example:"webhook re-enqueued into transactional outbox"`
}

type HealthResponse struct {
	Status       string            `json:"status" example:"ok"`
	Dependencies map[string]string `json:"dependencies,omitempty"`
	Timestamp    time.Time         `json:"timestamp"`
}

type ErrorResponse struct {
	Error   string `json:"error" example:"insufficient_funds"`
	Message string `json:"message" example:"insufficient funds for debit operation"`
}
