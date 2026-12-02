package domain

import (
	"strings"
	"time"

	"github.com/google/uuid"
)

type EntryType string

const (
	EntryTypeCredit EntryType = "CREDIT"
	EntryTypeDebit  EntryType = "DEBIT"
)

func ParseEntryType(raw string) (EntryType, error) {
	switch EntryType(strings.ToUpper(strings.TrimSpace(raw))) {
	case EntryTypeCredit:
		return EntryTypeCredit, nil
	case EntryTypeDebit:
		return EntryTypeDebit, nil
	default:
		return "", ErrInvalidEntryType
	}
}

type LedgerEntry struct {
	ID                string    `json:"id"`
	AccountID         string    `json:"account_id"`
	EventID           string    `json:"event_id"`
	EntryType         EntryType `json:"entry_type"`
	AmountCents       int64     `json:"amount_cents"`
	BalanceAfterCents int64     `json:"balance_after_cents"`
	CreatedAt         time.Time `json:"created_at"`
}

func NewLedgerEntry(accountID, eventID string, entryType EntryType, amountCents, balanceAfterCents int64) (*LedgerEntry, error) {
	if strings.TrimSpace(accountID) == "" {
		return nil, ErrInvalidAccountID
	}
	if strings.TrimSpace(eventID) == "" {
		return nil, ErrInvalidEventID
	}
	if entryType != EntryTypeCredit && entryType != EntryTypeDebit {
		return nil, ErrInvalidEntryType
	}
	if amountCents <= 0 {
		return nil, ErrInvalidAmount
	}

	return &LedgerEntry{
		ID:                uuid.NewString(),
		AccountID:         accountID,
		EventID:           eventID,
		EntryType:         entryType,
		AmountCents:       amountCents,
		BalanceAfterCents: balanceAfterCents,
		CreatedAt:         time.Now().UTC(),
	}, nil
}

type ProcessedEvent struct {
	EventID     string    `json:"event_id"`
	PayloadHash string    `json:"payload_hash"`
	ProcessedAt time.Time `json:"processed_at"`
}

type StatementPage struct {
	AccountID    string        `json:"account_id"`
	BalanceCents int64         `json:"balance_cents"`
	Entries      []LedgerEntry `json:"entries"`
	Page         int           `json:"page"`
	PageSize     int           `json:"page_size"`
	TotalItems   int64         `json:"total_items"`
	TotalPages   int           `json:"total_pages"`
}
