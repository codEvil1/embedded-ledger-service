package domain

import (
	"strings"
	"time"
	"unicode"

	"github.com/google/uuid"
)

type AccountStatus string

const (
	AccountStatusActive    AccountStatus = "ACTIVE"
	AccountStatusSuspended AccountStatus = "SUSPENDED"
	AccountStatusClosed    AccountStatus = "CLOSED"
)

type Account struct {
	ID           string        `json:"id"`
	MerchantName string        `json:"merchant_name"`
	Document     string        `json:"document"`
	BalanceCents int64         `json:"balance_cents"`
	PendingCents int64         `json:"pending_cents"`
	Status       AccountStatus `json:"status"`
	CreatedAt    time.Time     `json:"created_at"`
	UpdatedAt    time.Time     `json:"updated_at"`
}

func NewAccount(merchantName, document string) (*Account, error) {
	name := strings.TrimSpace(merchantName)
	if len(name) < 2 || len(name) > 150 {
		return nil, ErrInvalidMerchantName
	}

	cleanDoc := normalizeDocument(document)
	if len(cleanDoc) < 11 || len(cleanDoc) > 32 {
		return nil, ErrInvalidDocument
	}

	now := time.Now().UTC()
	return &Account{
		ID:           uuid.NewString(),
		MerchantName: name,
		Document:     cleanDoc,
		BalanceCents: 0,
		Status:       AccountStatusActive,
		CreatedAt:    now,
		UpdatedAt:    now,
	}, nil
}

// ApplyEntry validates and applies a CREDIT or DEBIT entry to the account, returning the resulting balance.
func (a *Account) ApplyEntry(entryType EntryType, amountCents int64) (int64, error) {
	if a.Status != AccountStatusActive {
		return a.BalanceCents, ErrAccountNotActive
	}
	if amountCents <= 0 {
		return a.BalanceCents, ErrInvalidAmount
	}

	switch entryType {
	case EntryTypeCredit:
		a.BalanceCents += amountCents
	case EntryTypeDebit:
		if a.BalanceCents < amountCents {
			return a.BalanceCents, ErrInsufficientFunds
		}
		a.BalanceCents -= amountCents
	default:
		return a.BalanceCents, ErrInvalidEntryType
	}

	a.UpdatedAt = time.Now().UTC()
	return a.BalanceCents, nil
}

func normalizeDocument(doc string) string {
	var b strings.Builder
	for _, r := range strings.TrimSpace(doc) {
		if unicode.IsDigit(r) || unicode.IsLetter(r) {
			b.WriteRune(r)
		}
	}
	return b.String()
}
