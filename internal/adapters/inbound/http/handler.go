package http

import (
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"net/http"
	"strconv"
	"strings"
	"time"

	"github.com/go-chi/chi/v5"

	"github.com/bruno/embedded-ledger-service/internal/application"
	"github.com/bruno/embedded-ledger-service/internal/domain"
	"github.com/bruno/embedded-ledger-service/internal/platform/observability"
	"github.com/bruno/embedded-ledger-service/internal/platform/security"
)

type Handler struct {
	accounts            *application.AccountService
	payments            *application.PaymentWebhookService
	holds               *application.HoldService
	adminDLQ            *application.AdminDLQService
	reconciliation      *application.ReconciliationService
	mysqlCheck          domain.HealthChecker
	kafkaCheck          domain.HealthChecker
	webhookHMACSecret   string
	webhookHMACRequired bool
	metrics             *observability.Metrics
	logger              *slog.Logger
}

func NewHandler(
	accounts *application.AccountService,
	payments *application.PaymentWebhookService,
	adminDLQ *application.AdminDLQService,
	mysqlCheck domain.HealthChecker,
	kafkaCheck domain.HealthChecker,
	logger *slog.Logger,
) *Handler {
	return &Handler{
		accounts:   accounts,
		payments:   payments,
		adminDLQ:   adminDLQ,
		mysqlCheck: mysqlCheck,
		kafkaCheck: kafkaCheck,
		logger:     logger,
	}
}

func (h *Handler) WithFintechServices(
	holds *application.HoldService,
	reconciliation *application.ReconciliationService,
	hmacSecret string,
	hmacRequired bool,
	metrics *observability.Metrics,
) *Handler {
	h.holds = holds
	h.reconciliation = reconciliation
	h.webhookHMACSecret = hmacSecret
	h.webhookHMACRequired = hmacRequired
	h.metrics = metrics
	return h
}

// CreateAccount godoc
// @Summary      Criar conta digital de lojista
// @Description  Cria uma nova conta digital no Embedded Ledger com saldo inicial zerado e documento único.
// @Tags         Accounts
// @Accept       json
// @Produce      json
// @Param        request  body      CreateAccountRequest  true  "Dados do lojista"
// @Success      201      {object}  AccountResponse
// @Failure      400      {object}  ErrorResponse
// @Failure      409      {object}  ErrorResponse
// @Failure      500      {object}  ErrorResponse
// @Router       /v1/accounts [post]
func (h *Handler) CreateAccount(w http.ResponseWriter, r *http.Request) {
	var req CreateAccountRequest
	if err := json.NewDecoder(io.LimitReader(r.Body, 1<<20)).Decode(&req); err != nil {
		writeJSONError(w, http.StatusBadRequest, "invalid_json", "request body must be valid JSON")
		return
	}

	acc, err := h.accounts.CreateAccount(r.Context(), req.MerchantName, req.Document)
	if err != nil {
		h.handleDomainError(w, r, err)
		return
	}

	writeJSON(w, http.StatusCreated, AccountResponse{
		ID:           acc.ID,
		MerchantName: acc.MerchantName,
		Document:     acc.Document,
		BalanceCents: acc.BalanceCents,
		PendingCents: acc.PendingCents,
		Status:       string(acc.Status),
		CreatedAt:    acc.CreatedAt,
		UpdatedAt:    acc.UpdatedAt,
	})
}

// GetBalance godoc
// @Summary      Consultar saldo disponível e reservado (pending) da conta digital
// @Description  Retorna o saldo disponível (balance_cents), o saldo reservado em holds (pending_cents) e o status da conta.
// @Tags         Accounts
// @Produce      json
// @Param        id   path      string  true  "ID da conta (UUID)"
// @Success      200  {object}  BalanceResponse
// @Failure      404  {object}  ErrorResponse
// @Failure      500  {object}  ErrorResponse
// @Router       /v1/accounts/{id}/balance [get]
func (h *Handler) GetBalance(w http.ResponseWriter, r *http.Request) {
	accountID := chi.URLParam(r, "id")
	acc, err := h.accounts.GetBalance(r.Context(), accountID)
	if err != nil {
		h.handleDomainError(w, r, err)
		return
	}

	writeJSON(w, http.StatusOK, BalanceResponse{
		AccountID:    acc.ID,
		MerchantName: acc.MerchantName,
		BalanceCents: acc.BalanceCents,
		PendingCents: acc.PendingCents,
		Status:       string(acc.Status),
		UpdatedAt:    acc.UpdatedAt,
	})
}

// GetStatement godoc
// @Summary      Consultar extrato paginado do Ledger
// @Description  Retorna os lançamentos imutáveis (CREDIT/DEBIT) da conta ordenados do mais recente para o mais antigo.
// @Tags         Accounts
// @Produce      json
// @Param        id         path      string  true   "ID da conta (UUID)"
// @Param        page       query     int     false  "Número da página (padrão 1)"
// @Param        page_size  query     int     false  "Itens por página (padrão 20, máx 100)"
// @Success      200        {object}  StatementResponse
// @Failure      404        {object}  ErrorResponse
// @Failure      500        {object}  ErrorResponse
// @Router       /v1/accounts/{id}/statement [get]
func (h *Handler) GetStatement(w http.ResponseWriter, r *http.Request) {
	accountID := chi.URLParam(r, "id")
	page, _ := strconv.Atoi(r.URL.Query().Get("page"))
	pageSize, _ := strconv.Atoi(r.URL.Query().Get("page_size"))

	statement, err := h.accounts.GetStatement(r.Context(), accountID, page, pageSize)
	if err != nil {
		h.handleDomainError(w, r, err)
		return
	}

	writeJSON(w, http.StatusOK, StatementResponse{
		AccountID:    statement.AccountID,
		BalanceCents: statement.BalanceCents,
		Entries:      statement.Entries,
		Page:         statement.Page,
		PageSize:     statement.PageSize,
		TotalItems:   statement.TotalItems,
		TotalPages:   statement.TotalPages,
	})
}

// CreateHold godoc
// @Summary      Criar reserva de saldo (Hold)
// @Description  Move valor de balance_cents (disponível) para pending_cents (reservado) com lock pessimista e partida dobrada.
// @Tags         Balance Holds
// @Accept       json
// @Produce      json
// @Param        id       path      string             true  "ID da conta (UUID)"
// @Param        request  body      CreateHoldRequest  true  "Dados da reserva"
// @Success      201      {object}  domain.AccountHold
// @Failure      400      {object}  ErrorResponse
// @Failure      404      {object}  ErrorResponse
// @Failure      409      {object}  ErrorResponse
// @Failure      422      {object}  ErrorResponse
// @Router       /v1/accounts/{id}/holds [post]
func (h *Handler) CreateHold(w http.ResponseWriter, r *http.Request) {
	if h.holds == nil {
		writeJSONError(w, http.StatusNotImplemented, "not_configured", "hold service not configured")
		return
	}
	accountID := chi.URLParam(r, "id")
	var req CreateHoldRequest
	if err := json.NewDecoder(io.LimitReader(r.Body, 1<<20)).Decode(&req); err != nil {
		writeJSONError(w, http.StatusBadRequest, "invalid_json", "request body must be valid JSON")
		return
	}
	hold, err := h.holds.CreateHold(r.Context(), accountID, req.ReferenceID, req.AmountCents, req.Reason)
	if err != nil {
		h.handleDomainError(w, r, err)
		return
	}
	writeJSON(w, http.StatusCreated, hold)
}

// ListHolds godoc
// @Summary      Listar reservas de saldo (Holds) da conta
// @Description  Lista holds ativos, capturados e liberados da conta digital.
// @Tags         Balance Holds
// @Produce      json
// @Param        id   path      string  true  "ID da conta (UUID)"
// @Success      200  {object}  HoldsListResponse
// @Router       /v1/accounts/{id}/holds [get]
func (h *Handler) ListHolds(w http.ResponseWriter, r *http.Request) {
	if h.holds == nil {
		writeJSONError(w, http.StatusNotImplemented, "not_configured", "hold service not configured")
		return
	}
	accountID := chi.URLParam(r, "id")
	items, err := h.holds.ListHolds(r.Context(), accountID)
	if err != nil {
		h.handleDomainError(w, r, err)
		return
	}
	writeJSON(w, http.StatusOK, HoldsListResponse{Items: items, Count: len(items)})
}

// CaptureHold godoc
// @Summary      Capturar (liquidar) reserva de saldo
// @Description  Efetiva um hold ativo como DEBIT definitivo no Ledger, registrando partida dobrada e evento Outbox.
// @Tags         Balance Holds
// @Produce      json
// @Param        id       path      string  true  "ID da conta (UUID)"
// @Param        hold_id  path      string  true  "ID do hold (UUID)"
// @Success      200      {object}  domain.AccountHold
// @Failure      404      {object}  ErrorResponse
// @Failure      409      {object}  ErrorResponse
// @Router       /v1/accounts/{id}/holds/{hold_id}/capture [post]
func (h *Handler) CaptureHold(w http.ResponseWriter, r *http.Request) {
	if h.holds == nil {
		writeJSONError(w, http.StatusNotImplemented, "not_configured", "hold service not configured")
		return
	}
	hold, err := h.holds.CaptureHold(r.Context(), chi.URLParam(r, "id"), chi.URLParam(r, "hold_id"))
	if err != nil {
		h.handleDomainError(w, r, err)
		return
	}
	writeJSON(w, http.StatusOK, hold)
}

// ReleaseHold godoc
// @Summary      Liberar (cancelar) reserva de saldo
// @Description  Devolve o valor reservado de pending_cents para balance_cents.
// @Tags         Balance Holds
// @Produce      json
// @Param        id       path      string  true  "ID da conta (UUID)"
// @Param        hold_id  path      string  true  "ID do hold (UUID)"
// @Success      200      {object}  domain.AccountHold
// @Failure      404      {object}  ErrorResponse
// @Failure      409      {object}  ErrorResponse
// @Router       /v1/accounts/{id}/holds/{hold_id}/release [post]
func (h *Handler) ReleaseHold(w http.ResponseWriter, r *http.Request) {
	if h.holds == nil {
		writeJSONError(w, http.StatusNotImplemented, "not_configured", "hold service not configured")
		return
	}
	hold, err := h.holds.ReleaseHold(r.Context(), chi.URLParam(r, "id"), chi.URLParam(r, "hold_id"))
	if err != nil {
		h.handleDomainError(w, r, err)
		return
	}
	writeJSON(w, http.StatusOK, hold)
}

// ReceivePaymentWebhook godoc
// @Summary      Receber webhook de pagamento (PSP -> Go)
// @Description  Processa confirmação de pagamento (CREDIT ou DEBIT) com assinatura HMAC-SHA256, idempotência transacional, lock pessimista (FOR UPDATE), Double-Entry Accounting e Transactional Outbox.
// @Tags         Webhooks
// @Accept       json
// @Produce      json
// @Param        X-Signature-HMAC-SHA256  header    string                 false  "Assinatura HMAC-SHA256 sobre <timestamp>.<raw_body> (obrigatório se WEBHOOK_HMAC_REQUIRED=true)"
// @Param        X-Webhook-Timestamp      header    string                 false  "Unix timestamp em segundos (proteção anti-replay 5 min)"
// @Param        X-Simulate-Failure-Rate  header    string                 false  "Opcional: propaga taxa de erro (0.0 a 1.0) para o simulador PHP ERP"
// @Param        X-Simulate-Delay-Ms      header    string                 false  "Opcional: propaga atraso em ms para o simulador PHP ERP"
// @Param        request                  body      PaymentWebhookRequest  true   "Payload do evento PSP"
// @Success      200                      {object}  PaymentWebhookResponse
// @Failure      400                      {object}  ErrorResponse
// @Failure      401                      {object}  ErrorResponse
// @Failure      404                      {object}  ErrorResponse
// @Failure      422                      {object}  ErrorResponse
// @Failure      429                      {object}  ErrorResponse
// @Failure      500                      {object}  ErrorResponse
// @Router       /v1/webhooks/payments [post]
func (h *Handler) ReceivePaymentWebhook(w http.ResponseWriter, r *http.Request) {
	rawBody, err := io.ReadAll(io.LimitReader(r.Body, 1<<20))
	if err != nil {
		writeJSONError(w, http.StatusBadRequest, "invalid_body", "failed to read request body")
		return
	}

	// Enforce HMAC signature verification when required OR whenever signature header is supplied.
	sigHeader := r.Header.Get(security.HeaderSignature)
	if h.webhookHMACSecret != "" && (h.webhookHMACRequired || sigHeader != "") {
		tsHeader := r.Header.Get(security.HeaderTimestamp)
		if err := security.VerifyWebhookSignature(h.webhookHMACSecret, sigHeader, tsHeader, rawBody, time.Now().UTC(), security.DefaultMaxSkew); err != nil {
			if h.metrics != nil {
				h.metrics.WebhookSignatureRejected.Inc()
			}
			writeJSONError(w, http.StatusUnauthorized, "invalid_webhook_signature", err.Error())
			return
		}
	}

	var req PaymentWebhookRequest
	if err := json.Unmarshal(rawBody, &req); err != nil {
		writeJSONError(w, http.StatusBadRequest, "invalid_json", "request body must be valid JSON")
		return
	}

	simHeaders := map[string]string{}
	if v := strings.TrimSpace(r.Header.Get("X-Simulate-Failure-Rate")); v != "" {
		simHeaders["X-Simulate-Failure-Rate"] = v
	}
	if v := strings.TrimSpace(r.Header.Get("X-Simulate-Delay-Ms")); v != "" {
		simHeaders["X-Simulate-Delay-Ms"] = v
	}
	if len(simHeaders) == 0 {
		simHeaders = nil
	}

	res, err := h.payments.ProcessPaymentWebhook(r.Context(), application.PaymentWebhookInput{
		EventID:           req.EventID,
		AccountID:         req.AccountID,
		EntryType:         req.EntryType,
		AmountCents:       req.AmountCents,
		RawPayload:        rawBody,
		SimulationHeaders: simHeaders,
	})
	if err != nil {
		h.handleDomainError(w, r, err)
		return
	}

	status := "SETTLED"
	if res.AlreadyProcessed {
		status = "ALREADY_PROCESSED"
	}

	writeJSON(w, http.StatusOK, PaymentWebhookResponse{
		EventID:           req.EventID,
		Status:            status,
		AlreadyProcessed:  res.AlreadyProcessed,
		BalanceAfterCents: res.BalanceAfterCents,
		Entry:             res.Entry,
	})
}

// ListFailedWebhooks godoc
// @Summary      Listar webhooks na DLQ
// @Description  Lista registros da tabela failed_webhooks para diagnóstico operacional e reprocessamento.
// @Tags         Admin Ops
// @Produce      json
// @Param        X-Admin-API-Key  header    string  false  "API Key administrativa (obrigatória se ADMIN_AUTH_ENABLED=true)"
// @Param        status           query     string  false  "Filtro por status (FAILED ou REPROCESSED)"
// @Param        limit            query     int     false  "Limite de registros (padrão 50)"
// @Success      200              {object}  FailedWebhooksListResponse
// @Failure      401              {object}  ErrorResponse
// @Failure      500              {object}  ErrorResponse
// @Router       /v1/admin/dlq [get]
func (h *Handler) ListFailedWebhooks(w http.ResponseWriter, r *http.Request) {
	status := strings.ToUpper(strings.TrimSpace(r.URL.Query().Get("status")))
	limit, _ := strconv.Atoi(r.URL.Query().Get("limit"))

	items, err := h.adminDLQ.ListFailedWebhooks(r.Context(), status, limit)
	if err != nil {
		h.handleDomainError(w, r, err)
		return
	}

	writeJSON(w, http.StatusOK, FailedWebhooksListResponse{
		Items: items,
		Count: len(items),
	})
}

// ReprocessFailedWebhook godoc
// @Summary      Reprocessar webhook individual da DLQ
// @Description  Marca o webhook falho como REPROCESSED e o reinsere atomicamente na tabela outbox_events para nova publicação no Kafka.
// @Tags         Admin Ops
// @Produce      json
// @Param        X-Admin-API-Key  header    string  false  "API Key administrativa"
// @Param        id               path      string  true   "ID do registro em failed_webhooks (UUID)"
// @Success      202              {object}  ReprocessResponse
// @Failure      401              {object}  ErrorResponse
// @Failure      404              {object}  ErrorResponse
// @Failure      409              {object}  ErrorResponse
// @Failure      500              {object}  ErrorResponse
// @Router       /v1/admin/dlq/{id}/reprocess [post]
func (h *Handler) ReprocessFailedWebhook(w http.ResponseWriter, r *http.Request) {
	id := chi.URLParam(r, "id")
	fw, err := h.adminDLQ.Reprocess(r.Context(), id)
	if err != nil {
		h.handleDomainError(w, r, err)
		return
	}

	writeJSON(w, http.StatusAccepted, ReprocessResponse{
		ID:            fw.ID,
		EventID:       fw.EventID,
		Status:        string(fw.Status),
		ReprocessedAt: fw.ReprocessedAt,
		Message:       "webhook re-enqueued into transactional outbox",
	})
}

// ReprocessDLQBatch godoc
// @Summary      Reprocessar webhooks da DLQ em lote
// @Description  Reinsere atomicamente até N webhooks com status FAILED na tabela outbox_events (usando FOR UPDATE SKIP LOCKED).
// @Tags         Admin Ops
// @Accept       json
// @Produce      json
// @Param        X-Admin-API-Key  header    string                 false  "API Key administrativa"
// @Param        request          body      ReprocessBatchRequest  false  "Limite de itens no lote (padrão 50)"
// @Success      202              {object}  ReprocessBatchResponse
// @Failure      401              {object}  ErrorResponse
// @Failure      500              {object}  ErrorResponse
// @Router       /v1/admin/dlq/reprocess-batch [post]
func (h *Handler) ReprocessDLQBatch(w http.ResponseWriter, r *http.Request) {
	var req ReprocessBatchRequest
	_ = json.NewDecoder(io.LimitReader(r.Body, 1<<16)).Decode(&req)
	if req.Limit <= 0 {
		req.Limit = 50
	}

	count, err := h.adminDLQ.ReprocessBatch(r.Context(), req.Limit)
	if err != nil {
		h.handleDomainError(w, r, err)
		return
	}

	writeJSON(w, http.StatusAccepted, ReprocessBatchResponse{
		ReprocessedCount: count,
		Message:          "failed webhooks re-enqueued into transactional outbox",
	})
}

// RunReconciliation godoc
// @Summary      Executar auditoria de reconciliação contábil
// @Description  Audita se o saldo de cada conta (disponível + pendente) bate exatamente com o somatório de ledger_entries e se as partidas dobradas (DEBIT == CREDIT) estão balanceadas.
// @Tags         Admin Ops
// @Produce      json
// @Param        X-Admin-API-Key  header    string  false  "API Key administrativa"
// @Success      200              {object}  domain.ReconciliationReport
// @Failure      401              {object}  ErrorResponse
// @Failure      500              {object}  ErrorResponse
// @Router       /v1/admin/reconciliation [get]
func (h *Handler) RunReconciliation(w http.ResponseWriter, r *http.Request) {
	if h.reconciliation == nil {
		writeJSONError(w, http.StatusNotImplemented, "not_configured", "reconciliation service not configured")
		return
	}
	report, err := h.reconciliation.RunOnce(r.Context())
	if err != nil {
		h.handleDomainError(w, r, err)
		return
	}
	writeJSON(w, http.StatusOK, report)
}

// Healthz godoc
// @Summary      Liveness probe
// @Description  Indica se o processo HTTP da API está ativo.
// @Tags         Health
// @Produce      json
// @Success      200  {object}  HealthResponse
// @Router       /healthz [get]
func (h *Handler) Healthz(w http.ResponseWriter, _ *http.Request) {
	writeJSON(w, http.StatusOK, HealthResponse{
		Status:    "ok",
		Timestamp: time.Now().UTC(),
	})
}

// Readyz godoc
// @Summary      Readiness probe (MySQL e Kafka)
// @Description  Verifica conectividade real com MySQL 8.4 e Apache Kafka antes de aceitar tráfego.
// @Tags         Health
// @Produce      json
// @Success      200  {object}  HealthResponse
// @Failure      503  {object}  HealthResponse
// @Router       /readyz [get]
func (h *Handler) Readyz(w http.ResponseWriter, r *http.Request) {
	deps := map[string]string{}
	healthy := true

	if h.mysqlCheck != nil {
		if err := h.mysqlCheck.Check(r.Context()); err != nil {
			deps["mysql"] = "unhealthy: " + err.Error()
			healthy = false
		} else {
			deps["mysql"] = "ok"
		}
	}

	if h.kafkaCheck != nil {
		if err := h.kafkaCheck.Check(r.Context()); err != nil {
			deps["kafka"] = "unhealthy: " + err.Error()
			healthy = false
		} else {
			deps["kafka"] = "ok"
		}
	}

	statusCode := http.StatusOK
	status := "ready"
	if !healthy {
		statusCode = http.StatusServiceUnavailable
		status = "not_ready"
	}

	writeJSON(w, statusCode, HealthResponse{
		Status:       status,
		Dependencies: deps,
		Timestamp:    time.Now().UTC(),
	})
}

func (h *Handler) handleDomainError(w http.ResponseWriter, r *http.Request, err error) {
	switch {
	case errors.Is(err, domain.ErrInvalidMerchantName),
		errors.Is(err, domain.ErrInvalidDocument),
		errors.Is(err, domain.ErrInvalidAmount),
		errors.Is(err, domain.ErrInvalidEntryType),
		errors.Is(err, domain.ErrInvalidEventID),
		errors.Is(err, domain.ErrInvalidAccountID),
		errors.Is(err, domain.ErrInvalidHoldReference):
		writeJSONError(w, http.StatusBadRequest, "validation_error", err.Error())
	case errors.Is(err, domain.ErrAccountNotFound),
		errors.Is(err, domain.ErrFailedWebhookNotFound),
		errors.Is(err, domain.ErrHoldNotFound):
		writeJSONError(w, http.StatusNotFound, "not_found", err.Error())
	case errors.Is(err, domain.ErrDuplicateDocument),
		errors.Is(err, domain.ErrDuplicateHoldReference):
		writeJSONError(w, http.StatusConflict, "conflict", err.Error())
	case errors.Is(err, domain.ErrWebhookAlreadyReprocessed),
		errors.Is(err, domain.ErrHoldNotActive):
		writeJSONError(w, http.StatusConflict, "invalid_state", err.Error())
	case errors.Is(err, domain.ErrInsufficientFunds):
		writeJSONError(w, http.StatusUnprocessableEntity, "insufficient_funds", err.Error())
	case errors.Is(err, domain.ErrAccountNotActive):
		writeJSONError(w, http.StatusUnprocessableEntity, "account_not_active", err.Error())
	default:
		observability.LoggerWithTrace(r.Context(), h.logger).Error("internal server error", "error", err)
		writeJSONError(w, http.StatusInternalServerError, "internal_error", "an unexpected internal error occurred")
	}
}

func writeJSON(w http.ResponseWriter, status int, data any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(data)
}

func writeJSONError(w http.ResponseWriter, status int, code, message string) {
	writeJSON(w, status, ErrorResponse{
		Error:   code,
		Message: message,
	})
}
