package http_test

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	inboundhttp "github.com/bruno/embedded-ledger-service/internal/adapters/inbound/http"
	"github.com/bruno/embedded-ledger-service/internal/application"
	"github.com/bruno/embedded-ledger-service/internal/domain"
)

type memAccountRepo struct {
	accounts map[string]*domain.Account
}

func (m *memAccountRepo) Create(_ context.Context, account *domain.Account) error {
	for _, a := range m.accounts {
		if a.Document == account.Document {
			return domain.ErrDuplicateDocument
		}
	}
	m.accounts[account.ID] = account
	return nil
}

func (m *memAccountRepo) GetByID(_ context.Context, id string) (*domain.Account, error) {
	a, ok := m.accounts[id]
	if !ok {
		return nil, domain.ErrAccountNotFound
	}
	return a, nil
}

func (m *memAccountRepo) GetStatement(_ context.Context, accountID string, page, pageSize int) (*domain.StatementPage, error) {
	a, ok := m.accounts[accountID]
	if !ok {
		return nil, domain.ErrAccountNotFound
	}
	return &domain.StatementPage{
		AccountID:    a.ID,
		BalanceCents: a.BalanceCents,
		Entries:      []domain.LedgerEntry{},
		Page:         page,
		PageSize:     pageSize,
		TotalItems:   0,
		TotalPages:   0,
	}, nil
}

type memSettlementRepo struct {
	processed map[string]bool
	balance   int64
}

func (m *memSettlementRepo) SettlePayment(_ context.Context, cmd domain.PaymentWebhookCommand) (*domain.SettlementResult, error) {
	if m.processed[cmd.EventID] {
		return &domain.SettlementResult{
			AlreadyProcessed:  true,
			BalanceAfterCents: m.balance,
		}, nil
	}
	if cmd.EntryType == domain.EntryTypeDebit && m.balance < cmd.AmountCents {
		return nil, domain.ErrInsufficientFunds
	}
	if cmd.EntryType == domain.EntryTypeCredit {
		m.balance += cmd.AmountCents
	} else {
		m.balance -= cmd.AmountCents
	}
	m.processed[cmd.EventID] = true
	entry, _ := domain.NewLedgerEntry(cmd.AccountID, cmd.EventID, cmd.EntryType, cmd.AmountCents, m.balance)
	return &domain.SettlementResult{
		AlreadyProcessed:  false,
		Entry:             entry,
		BalanceAfterCents: m.balance,
	}, nil
}

type stubDLQRepo struct{}

func (s *stubDLQRepo) Create(_ context.Context, _ *domain.FailedWebhook) error { return nil }
func (s *stubDLQRepo) List(_ context.Context, _ string, _ int) ([]domain.FailedWebhook, error) {
	return []domain.FailedWebhook{}, nil
}
func (s *stubDLQRepo) Reprocess(_ context.Context, id, _ string, _ map[string]string) (*domain.FailedWebhook, error) {
	if id == "missing" {
		return nil, domain.ErrFailedWebhookNotFound
	}
	now := time.Now().UTC()
	return &domain.FailedWebhook{
		ID:            id,
		EventID:       "evt-1",
		Status:        domain.FailedWebhookStatusReprocessed,
		ReprocessedAt: &now,
	}, nil
}

func (s *stubDLQRepo) ReprocessBatch(_ context.Context, _ int, _ string, _ map[string]string) (int, error) {
	return 2, nil
}

type stubHealth struct{ err error }

func (h stubHealth) Check(_ context.Context) error { return h.err }

func TestHTTPHandlersEndpoints(t *testing.T) {
	accRepo := &memAccountRepo{accounts: map[string]*domain.Account{}}
	settleRepo := &memSettlementRepo{processed: map[string]bool{}}
	logger := slog.New(slog.NewTextHandler(io.Discard, nil))

	h := inboundhttp.NewHandler(
		application.NewAccountService(accRepo),
		application.NewPaymentWebhookService(settleRepo, "finance.payment.settled", nil),
		application.NewAdminDLQService(&stubDLQRepo{}, "finance.payment.settled", nil),
		stubHealth{},
		stubHealth{},
		logger,
	)
	router := inboundhttp.NewRouter(h, nil, logger)

	// 1. Create account
	body := `{"merchant_name":"Tech Store LTDA","document":"11.222.333/0001-81"}`
	req := httptest.NewRequest(http.MethodPost, "/v1/accounts", bytes.NewBufferString(body))
	rec := httptest.NewRecorder()
	router.ServeHTTP(rec, req)
	if rec.Code != http.StatusCreated {
		t.Fatalf("expected 201, got %d: %s", rec.Code, rec.Body.String())
	}
	var created inboundhttp.AccountResponse
	_ = json.Unmarshal(rec.Body.Bytes(), &created)

	// 2. Duplicate document returns 409 Conflict
	req = httptest.NewRequest(http.MethodPost, "/v1/accounts", bytes.NewBufferString(body))
	rec = httptest.NewRecorder()
	router.ServeHTTP(rec, req)
	if rec.Code != http.StatusConflict {
		t.Fatalf("expected 409 on duplicate document, got %d", rec.Code)
	}

	// 3. Payment webhook credit + duplicate idempotent replay
	whBody, _ := json.Marshal(inboundhttp.PaymentWebhookRequest{
		EventID:     "evt-100",
		AccountID:   created.ID,
		EntryType:   "CREDIT",
		AmountCents: 10000,
	})
	req = httptest.NewRequest(http.MethodPost, "/v1/webhooks/payments", bytes.NewReader(whBody))
	rec = httptest.NewRecorder()
	router.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("expected 200, got %d: %s", rec.Code, rec.Body.String())
	}

	req = httptest.NewRequest(http.MethodPost, "/v1/webhooks/payments", bytes.NewReader(whBody))
	rec = httptest.NewRecorder()
	router.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("expected 200 on idempotent replay, got %d", rec.Code)
	}
	var replayResp inboundhttp.PaymentWebhookResponse
	_ = json.Unmarshal(rec.Body.Bytes(), &replayResp)
	if !replayResp.AlreadyProcessed || replayResp.BalanceAfterCents != 10000 {
		t.Fatalf("expected already_processed=true and balance=10000, got %+v", replayResp)
	}

	// 4. Insufficient funds returns 422
	debitBody, _ := json.Marshal(inboundhttp.PaymentWebhookRequest{
		EventID:     "evt-101",
		AccountID:   created.ID,
		EntryType:   "DEBIT",
		AmountCents: 99999,
	})
	req = httptest.NewRequest(http.MethodPost, "/v1/webhooks/payments", bytes.NewReader(debitBody))
	rec = httptest.NewRecorder()
	router.ServeHTTP(rec, req)
	if rec.Code != http.StatusUnprocessableEntity {
		t.Fatalf("expected 422 on insufficient funds, got %d", rec.Code)
	}

	// 5. Readyz healthy returns 200
	req = httptest.NewRequest(http.MethodGet, "/readyz", nil)
	rec = httptest.NewRecorder()
	router.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("expected 200 on readyz, got %d", rec.Code)
	}

	// 6. Readyz unhealthy returns 503
	unhealthyHandler := inboundhttp.NewHandler(
		application.NewAccountService(accRepo),
		application.NewPaymentWebhookService(settleRepo, "finance.payment.settled", nil),
		application.NewAdminDLQService(&stubDLQRepo{}, "finance.payment.settled", nil),
		stubHealth{},
		stubHealth{err: errors.New("kafka unreachable")},
		logger,
	)
	unhealthyRouter := inboundhttp.NewRouter(unhealthyHandler, nil, logger)
	req = httptest.NewRequest(http.MethodGet, "/readyz", nil)
	rec = httptest.NewRecorder()
	unhealthyRouter.ServeHTTP(rec, req)
	if rec.Code != http.StatusServiceUnavailable {
		t.Fatalf("expected 503 when kafka unhealthy, got %d", rec.Code)
	}
}
