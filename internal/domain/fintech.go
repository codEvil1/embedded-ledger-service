package domain

import "time"

type HoldStatus string

const (
	HoldStatusActive   HoldStatus = "ACTIVE"
	HoldStatusCaptured HoldStatus = "CAPTURED"
	HoldStatusReleased HoldStatus = "RELEASED"
)

type AccountHold struct {
	ID          string     `json:"id"`
	AccountID   string     `json:"account_id"`
	ReferenceID string     `json:"reference_id"`
	AmountCents int64      `json:"amount_cents"`
	Status      HoldStatus `json:"status"`
	Reason      string     `json:"reason"`
	CreatedAt   time.Time  `json:"created_at"`
	ResolvedAt  *time.Time `json:"resolved_at,omitempty"`
}

type OutboxStats struct {
	PendingCount       int64
	OldestPendingAgeSec float64
}

type AccountDiscrepancy struct {
	AccountID           string `json:"account_id"`
	StoredTotalCents    int64  `json:"stored_total_cents"`
	ComputedLedgerCents int64  `json:"computed_ledger_cents"`
	DifferenceCents     int64  `json:"difference_cents"`
}

type ReconciliationReport struct {
	CheckedAt             time.Time            `json:"checked_at"`
	AccountsChecked       int64                `json:"accounts_checked"`
	TotalDoubleEntryDebit int64                `json:"total_double_entry_debit_cents"`
	TotalDoubleEntryCredit int64               `json:"total_double_entry_credit_cents"`
	DoubleEntryBalanced   bool                 `json:"double_entry_balanced"`
	AccountDiscrepancies  []AccountDiscrepancy `json:"account_discrepancies"`
	Healthy               bool                 `json:"healthy"`
}
