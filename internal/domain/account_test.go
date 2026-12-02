package domain_test

import (
	"errors"
	"testing"

	"github.com/bruno/embedded-ledger-service/internal/domain"
)

func TestNewAccountValidation(t *testing.T) {
	acc, err := domain.NewAccount("  Padaria Central LTDA ", "12.345.678/0001-99")
	if err != nil {
		t.Fatalf("expected no error, got %v", err)
	}
	if acc.MerchantName != "Padaria Central LTDA" {
		t.Fatalf("unexpected merchant name: %q", acc.MerchantName)
	}
	if acc.Document != "12345678000199" {
		t.Fatalf("expected normalized document, got %q", acc.Document)
	}
	if acc.BalanceCents != 0 || acc.Status != domain.AccountStatusActive {
		t.Fatalf("unexpected initial state: balance=%d status=%s", acc.BalanceCents, acc.Status)
	}

	if _, err := domain.NewAccount("A", "12345678000199"); !errors.Is(err, domain.ErrInvalidMerchantName) {
		t.Fatalf("expected ErrInvalidMerchantName, got %v", err)
	}
	if _, err := domain.NewAccount("Loja OK", "123"); !errors.Is(err, domain.ErrInvalidDocument) {
		t.Fatalf("expected ErrInvalidDocument, got %v", err)
	}
}

func TestAccountApplyEntry(t *testing.T) {
	acc, err := domain.NewAccount("Loja Alpha", "12345678000199")
	if err != nil {
		t.Fatalf("new account: %v", err)
	}

	bal, err := acc.ApplyEntry(domain.EntryTypeCredit, 5000)
	if err != nil || bal != 5000 {
		t.Fatalf("expected 5000, got bal=%d err=%v", bal, err)
	}

	bal, err = acc.ApplyEntry(domain.EntryTypeDebit, 2000)
	if err != nil || bal != 3000 {
		t.Fatalf("expected 3000, got bal=%d err=%v", bal, err)
	}

	// Attempting to overdraw must fail without mutating balance.
	bal, err = acc.ApplyEntry(domain.EntryTypeDebit, 3001)
	if !errors.Is(err, domain.ErrInsufficientFunds) {
		t.Fatalf("expected ErrInsufficientFunds, got %v", err)
	}
	if bal != 3000 || acc.BalanceCents != 3000 {
		t.Fatalf("balance must remain 3000 after rejected debit, got %d", acc.BalanceCents)
	}

	if _, err := acc.ApplyEntry(domain.EntryTypeCredit, 0); !errors.Is(err, domain.ErrInvalidAmount) {
		t.Fatalf("expected ErrInvalidAmount, got %v", err)
	}

	acc.Status = domain.AccountStatusSuspended
	if _, err := acc.ApplyEntry(domain.EntryTypeCredit, 100); !errors.Is(err, domain.ErrAccountNotActive) {
		t.Fatalf("expected ErrAccountNotActive, got %v", err)
	}
}
