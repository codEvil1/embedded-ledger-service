package application

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"strings"

	"github.com/bruno/embedded-ledger-service/internal/domain"
	"github.com/bruno/embedded-ledger-service/internal/platform/observability"
)

type PaymentWebhookInput struct {
	EventID           string
	AccountID         string
	EntryType         string
	AmountCents       int64
	RawPayload        []byte
	SimulationHeaders map[string]string
}

type PaymentWebhookService struct {
	settlementRepo domain.LedgerSettlementRepository
	settledTopic   string
	metrics        *observability.Metrics
}

func NewPaymentWebhookService(
	settlementRepo domain.LedgerSettlementRepository,
	settledTopic string,
	metrics *observability.Metrics,
) *PaymentWebhookService {
	return &PaymentWebhookService{
		settlementRepo: settlementRepo,
		settledTopic:   settledTopic,
		metrics:        metrics,
	}
}

func (s *PaymentWebhookService) ProcessPaymentWebhook(ctx context.Context, input PaymentWebhookInput) (*domain.SettlementResult, error) {
	eventID := strings.TrimSpace(input.EventID)
	if eventID == "" {
		return nil, domain.ErrInvalidEventID
	}
	accountID := strings.TrimSpace(input.AccountID)
	if accountID == "" {
		return nil, domain.ErrInvalidAccountID
	}
	entryType, err := domain.ParseEntryType(input.EntryType)
	if err != nil {
		return nil, err
	}
	if input.AmountCents <= 0 {
		return nil, domain.ErrInvalidAmount
	}

	hashInput := input.RawPayload
	if len(hashInput) == 0 {
		hashInput = []byte(fmt.Sprintf("%s|%s|%s|%d", eventID, accountID, entryType, input.AmountCents))
	}
	sum := sha256.Sum256(hashInput)

	cmd := domain.PaymentWebhookCommand{
		EventID:           eventID,
		AccountID:         accountID,
		EntryType:         entryType,
		AmountCents:       input.AmountCents,
		PayloadHash:       hex.EncodeToString(sum[:]),
		Topic:             s.settledTopic,
		TraceContext:      observability.InjectTraceContext(ctx),
		SimulationHeaders: input.SimulationHeaders,
	}

	res, err := s.settlementRepo.SettlePayment(ctx, cmd)
	if err != nil {
		if s.metrics != nil {
			outcome := "error"
			if errors.Is(err, domain.ErrInsufficientFunds) || errors.Is(err, domain.ErrAccountNotFound) || errors.Is(err, domain.ErrAccountNotActive) {
				outcome = "rejected"
			}
			s.metrics.PaymentsProcessedTotal.WithLabelValues(string(entryType), outcome).Inc()
		}
		return nil, err
	}

	if s.metrics != nil {
		outcome := "settled"
		if res.AlreadyProcessed {
			outcome = "duplicate"
		}
		s.metrics.PaymentsProcessedTotal.WithLabelValues(string(entryType), outcome).Inc()
	}

	return res, nil
}
