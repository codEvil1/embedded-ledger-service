package domain

import (
	"encoding/json"
	"time"
)

type OutboxStatus string

const (
	OutboxStatusPending   OutboxStatus = "PENDING"
	OutboxStatusPublished OutboxStatus = "PUBLISHED"
)

type OutboxEvent struct {
	ID           string            `json:"id"`
	Topic        string            `json:"topic"`
	AggregateID  string            `json:"aggregate_id"`
	Payload      json.RawMessage   `json:"payload" swaggertype:"object"`
	TraceContext map[string]string `json:"trace_context,omitempty"`
	Status       OutboxStatus      `json:"status"`
	CreatedAt    time.Time         `json:"created_at"`
	PublishedAt  *time.Time        `json:"published_at,omitempty"`
}

type PaymentSettledEvent struct {
	EventType         string            `json:"event_type"`
	EventID           string            `json:"event_id"`
	AccountID         string            `json:"account_id"`
	EntryID           string            `json:"entry_id"`
	EntryType         EntryType         `json:"entry_type"`
	AmountCents       int64             `json:"amount_cents"`
	BalanceAfterCents int64             `json:"balance_after_cents"`
	SettledAt         time.Time         `json:"settled_at"`
	SimulationHeaders map[string]string `json:"simulation_headers,omitempty"`
}

type FailedWebhookStatus string

const (
	FailedWebhookStatusFailed      FailedWebhookStatus = "FAILED"
	FailedWebhookStatusReprocessed FailedWebhookStatus = "REPROCESSED"
)

type FailedWebhook struct {
	ID            string              `json:"id"`
	EventID       string              `json:"event_id"`
	Payload       json.RawMessage     `json:"payload" swaggertype:"object"`
	LastError     string              `json:"last_error"`
	Attempts      int                 `json:"attempts"`
	Status        FailedWebhookStatus `json:"status"`
	CreatedAt     time.Time           `json:"created_at"`
	ReprocessedAt *time.Time          `json:"reprocessed_at,omitempty"`
}
