//go:build integration

package mysql_test

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/google/uuid"

	outboundmysql "github.com/bruno/embedded-ledger-service/internal/adapters/outbound/mysql"
	"github.com/bruno/embedded-ledger-service/internal/domain"
)

func openTestDB(t *testing.T) *sql.DB {
	t.Helper()

	dsn := os.Getenv("TEST_MYSQL_DSN")
	if dsn == "" {
		t.Skip("TEST_MYSQL_DSN not set; skipping MySQL integration test")
	}

	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()

	db, err := outboundmysql.Open(ctx, dsn)
	if err != nil {
		t.Fatalf("open test mysql: %v", err)
	}
	t.Cleanup(func() { _ = db.Close() })

	migrationsDir, err := filepath.Abs("../../../../migrations")
	if err != nil {
		t.Fatalf("resolve migrations dir: %v", err)
	}
	migrationsURL := "file://" + filepath.ToSlash(migrationsDir)
	if err := outboundmysql.RunMigrations(db, migrationsURL); err != nil {
		t.Fatalf("run migrations: %v", err)
	}

	// Clean tables for deterministic test isolation.
	for _, tbl := range []string{"account_holds", "double_entry_postings", "failed_webhooks", "outbox_events", "processed_events", "ledger_entries", "accounts"} {
		if _, err := db.ExecContext(ctx, "DELETE FROM "+tbl); err != nil {
			t.Fatalf("clean table %s: %v", tbl, err)
		}
	}

	return db
}

// TestConcurrency20GoroutinesOnSameAccount verifies pessimistic row locking (SELECT ... FOR UPDATE),
// transactional idempotency, and transactional outbox integrity under 20 simultaneous goroutines
// operating on the same account in real MySQL 8.4.
func TestConcurrency20GoroutinesOnSameAccount(t *testing.T) {
	db := openTestDB(t)
	ctx := context.Background()

	accountRepo := outboundmysql.NewAccountRepository(db)
	settlementRepo := outboundmysql.NewLedgerSettlementRepository(db)

	acc, err := domain.NewAccount("Loja Concorrencia LTDA", "98765432000110")
	if err != nil {
		t.Fatalf("new account: %v", err)
	}
	if err := accountRepo.Create(ctx, acc); err != nil {
		t.Fatalf("create account: %v", err)
	}

	// Seed initial balance of 10,000 cents (R$ 100.00) so all 10 concurrent debits of 1,000 cents can succeed.
	const initialBalance int64 = 10000
	_, err = settlementRepo.SettlePayment(ctx, domain.PaymentWebhookCommand{
		EventID:     "evt-seed-" + uuid.NewString(),
		AccountID:   acc.ID,
		EntryType:   domain.EntryTypeCredit,
		AmountCents: initialBalance,
		PayloadHash: "0000000000000000000000000000000000000000000000000000000000000000",
		Topic:       "finance.payment.settled",
	})
	if err != nil {
		t.Fatalf("seed credit: %v", err)
	}

	// Launch 20 goroutines simultaneously: 10 CREDIT (+1500 each) + 10 DEBIT (-1000 each).
	// Expected exact final balance = 10,000 + 15,000 - 10,000 = 15,000 cents.
	const totalWorkers = 20
	startCh := make(chan struct{})
	var wg sync.WaitGroup
	errCh := make(chan error, totalWorkers)

	for i := 0; i < totalWorkers; i++ {
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			<-startCh

			entryType := domain.EntryTypeCredit
			var amount int64 = 1500
			if idx%2 == 1 {
				entryType = domain.EntryTypeDebit
				amount = 1000
			}

			_, err := settlementRepo.SettlePayment(ctx, domain.PaymentWebhookCommand{
				EventID:     fmt.Sprintf("evt-concurrent-%02d-%s", idx, uuid.NewString()),
				AccountID:   acc.ID,
				EntryType:   entryType,
				AmountCents: amount,
				PayloadHash: fmt.Sprintf("%064d", idx),
				Topic:       "finance.payment.settled",
			})
			if err != nil {
				errCh <- fmt.Errorf("worker %d (%s): %w", idx, entryType, err)
			}
		}(i)
	}

	close(startCh)
	wg.Wait()
	close(errCh)

	for err := range errCh {
		t.Fatalf("unexpected concurrent settlement error: %v", err)
	}

	updated, err := accountRepo.GetByID(ctx, acc.ID)
	if err != nil {
		t.Fatalf("get updated account: %v", err)
	}
	const expectedBalance int64 = 15000
	if updated.BalanceCents != expectedBalance {
		t.Fatalf("expected exact final balance %d, got %d", expectedBalance, updated.BalanceCents)
	}

	// Verify transactional consistency across all 3 tables (1 seed + 20 concurrent = 21).
	var ledgerCount, processedCount, outboxCount int
	_ = db.QueryRowContext(ctx, `SELECT COUNT(*) FROM ledger_entries WHERE account_id = ?`, acc.ID).Scan(&ledgerCount)
	_ = db.QueryRowContext(ctx, `SELECT COUNT(*) FROM processed_events`).Scan(&processedCount)
	_ = db.QueryRowContext(ctx, `SELECT COUNT(*) FROM outbox_events WHERE aggregate_id = ?`, acc.ID).Scan(&outboxCount)

	if ledgerCount != 21 || processedCount != 21 || outboxCount != 21 {
		t.Fatalf("expected 21 rows in ledger/processed/outbox, got ledger=%d processed=%d outbox=%d",
			ledgerCount, processedCount, outboxCount)
	}

	// Phase 2: Stress test preventing negative balance!
	// Balance is 15,000. Launch 20 goroutines each trying to DEBIT 2,000 cents (total requested = 40,000).
	// Exactly 7 must succeed (7 * 2000 = 14,000), leaving exact balance 1,000; 13 must fail with ErrInsufficientFunds.
	startOverdraw := make(chan struct{})
	var succeeded, rejected atomic.Int32
	var wg2 sync.WaitGroup

	for i := 0; i < totalWorkers; i++ {
		wg2.Add(1)
		go func(idx int) {
			defer wg2.Done()
			<-startOverdraw

			_, err := settlementRepo.SettlePayment(ctx, domain.PaymentWebhookCommand{
				EventID:     fmt.Sprintf("evt-overdraw-%02d-%s", idx, uuid.NewString()),
				AccountID:   acc.ID,
				EntryType:   domain.EntryTypeDebit,
				AmountCents: 2000,
				PayloadHash: fmt.Sprintf("%064d", 100+idx),
				Topic:       "finance.payment.settled",
			})
			if err == nil {
				succeeded.Add(1)
			} else if errors.Is(err, domain.ErrInsufficientFunds) {
				rejected.Add(1)
			} else {
				t.Errorf("unexpected error on overdraw worker %d: %v", idx, err)
			}
		}(i)
	}

	close(startOverdraw)
	wg2.Wait()

	if succeeded.Load() != 7 || rejected.Load() != 13 {
		t.Fatalf("expected 7 succeeded and 13 rejected debits, got succeeded=%d rejected=%d",
			succeeded.Load(), rejected.Load())
	}

	finalAcc, err := accountRepo.GetByID(ctx, acc.ID)
	if err != nil {
		t.Fatalf("get final account: %v", err)
	}
	if finalAcc.BalanceCents != 1000 {
		t.Fatalf("expected exact remaining balance 1000 (never negative), got %d", finalAcc.BalanceCents)
	}

	// Phase 3: Concurrent idempotency test — 10 goroutines sending the exact same event_id.
	dupEventID := "evt-idempotent-" + uuid.NewString()
	startDup := make(chan struct{})
	var settledCount, dupCount atomic.Int32
	var wg3 sync.WaitGroup

	for i := 0; i < 10; i++ {
		wg3.Add(1)
		go func() {
			defer wg3.Done()
			<-startDup
			res, err := settlementRepo.SettlePayment(ctx, domain.PaymentWebhookCommand{
				EventID:     dupEventID,
				AccountID:   acc.ID,
				EntryType:   domain.EntryTypeCredit,
				AmountCents: 500,
				PayloadHash: "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",
				Topic:       "finance.payment.settled",
			})
			if err != nil {
				t.Errorf("idempotent replay error: %v", err)
				return
			}
			if res.AlreadyProcessed {
				dupCount.Add(1)
			} else {
				settledCount.Add(1)
			}
		}()
	}
	close(startDup)
	wg3.Wait()

	if settledCount.Load() != 1 || dupCount.Load() != 9 {
		t.Fatalf("expected 1 settled and 9 idempotent duplicates, got settled=%d dup=%d",
			settledCount.Load(), dupCount.Load())
	}
	afterDup, _ := accountRepo.GetByID(ctx, acc.ID)
	if afterDup.BalanceCents != 1500 {
		t.Fatalf("expected balance 1500 after single credit of 500, got %d", afterDup.BalanceCents)
	}
}

// TestOutboxSkipLockedConcurrency verifies multiple relay workers never publish the same event twice.
func TestOutboxSkipLockedConcurrency(t *testing.T) {
	db := openTestDB(t)
	ctx := context.Background()

	accountRepo := outboundmysql.NewAccountRepository(db)
	settlementRepo := outboundmysql.NewLedgerSettlementRepository(db)
	outboxRepo := outboundmysql.NewOutboxRepository(db)

	acc, _ := domain.NewAccount("Outbox Store", "11122233000144")
	if err := accountRepo.Create(ctx, acc); err != nil {
		t.Fatalf("create account: %v", err)
	}

	const totalEvents = 20
	for i := 0; i < totalEvents; i++ {
		_, err := settlementRepo.SettlePayment(ctx, domain.PaymentWebhookCommand{
			EventID:     fmt.Sprintf("evt-outbox-%02d", i),
			AccountID:   acc.ID,
			EntryType:   domain.EntryTypeCredit,
			AmountCents: 100,
			PayloadHash: fmt.Sprintf("%064d", i),
			Topic:       "finance.payment.settled",
		})
		if err != nil {
			t.Fatalf("settle %d: %v", i, err)
		}
	}

	var mu sync.Mutex
	seen := map[string]int{}
	start := make(chan struct{})
	var wg sync.WaitGroup

	for w := 0; w < 4; w++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			<-start
			for {
				n, err := outboxRepo.ProcessPendingBatch(ctx, 5, func(_ context.Context, evt domain.OutboxEvent) error {
					mu.Lock()
					seen[evt.ID]++
					mu.Unlock()
					return nil
				})
				if err != nil {
					t.Errorf("process outbox batch: %v", err)
					return
				}
				if n == 0 {
					return
				}
			}
		}()
	}

	close(start)
	wg.Wait()

	if len(seen) != totalEvents {
		t.Fatalf("expected %d unique published outbox events, got %d", totalEvents, len(seen))
	}
	for id, count := range seen {
		if count != 1 {
			t.Fatalf("outbox event %s was published %d times (expected exactly 1)", id, count)
		}
	}
}

// TestFailedWebhookReprocessIntegration validates DLQ persistence and atomic outbox re-enqueue.
func TestFailedWebhookReprocessIntegration(t *testing.T) {
	db := openTestDB(t)
	ctx := context.Background()

	failedRepo := outboundmysql.NewFailedWebhookRepository(db)
	payload, _ := json.Marshal(domain.PaymentSettledEvent{
		EventID:           "evt-failed-01",
		AccountID:         uuid.NewString(),
		EntryType:         domain.EntryTypeCredit,
		AmountCents:       4200,
		SimulationHeaders: map[string]string{"X-Simulate-Failure-Rate": "1.0"},
	})

	fw := &domain.FailedWebhook{
		ID:        uuid.NewString(),
		EventID:   "evt-failed-01",
		Payload:   payload,
		LastError: "erp webhook http 500: simulated failure",
		Attempts:  3,
		Status:    domain.FailedWebhookStatusFailed,
	}
	if err := failedRepo.Create(ctx, fw); err != nil {
		t.Fatalf("create failed webhook: %v", err)
	}

	reprocessed, err := failedRepo.Reprocess(ctx, fw.ID, "finance.payment.settled", map[string]string{"traceparent": "00-abc-def-01"})
	if err != nil {
		t.Fatalf("reprocess failed webhook: %v", err)
	}
	if reprocessed.Status != domain.FailedWebhookStatusReprocessed || reprocessed.ReprocessedAt == nil {
		t.Fatalf("unexpected reprocessed state: %+v", reprocessed)
	}

	// Second reprocess must return conflict error.
	if _, err := failedRepo.Reprocess(ctx, fw.ID, "finance.payment.settled", nil); !errors.Is(err, domain.ErrWebhookAlreadyReprocessed) {
		t.Fatalf("expected ErrWebhookAlreadyReprocessed, got %v", err)
	}

	// Outbox should have 1 PENDING event without the old failure simulation headers.
	var rawOutboxPayload string
	if err := db.QueryRowContext(ctx, `SELECT payload FROM outbox_events WHERE status = 'PENDING' LIMIT 1`).Scan(&rawOutboxPayload); err != nil {
		t.Fatalf("read reprocessed outbox event: %v", err)
	}
	var decoded domain.PaymentSettledEvent
	if err := json.Unmarshal([]byte(rawOutboxPayload), &decoded); err != nil {
		t.Fatalf("unmarshal outbox payload: %v", err)
	}
	if len(decoded.SimulationHeaders) != 0 {
		t.Fatalf("expected simulation headers cleared on reprocess, got %+v", decoded.SimulationHeaders)
	}
}

// TestHoldsDoubleEntryAndReconciliation validates balance holds (create/capture/release),
// balanced double-entry postings, batch DLQ reprocessing, and zero reconciliation discrepancies.
func TestHoldsDoubleEntryAndReconciliation(t *testing.T) {
	db := openTestDB(t)
	ctx := context.Background()

	accountRepo := outboundmysql.NewAccountRepository(db)
	settlementRepo := outboundmysql.NewLedgerSettlementRepository(db)
	holdRepo := outboundmysql.NewHoldRepository(db)
	reconcileRepo := outboundmysql.NewReconciliationRepository(db)
	failedRepo := outboundmysql.NewFailedWebhookRepository(db)

	acc, _ := domain.NewAccount("Fintech Hold Store", "55666777000188")
	if err := accountRepo.Create(ctx, acc); err != nil {
		t.Fatalf("create account: %v", err)
	}

	// Credit 10,000 cents.
	_, err := settlementRepo.SettlePayment(ctx, domain.PaymentWebhookCommand{
		EventID:     "evt-hold-seed",
		AccountID:   acc.ID,
		EntryType:   domain.EntryTypeCredit,
		AmountCents: 10000,
		PayloadHash: "1111111111111111111111111111111111111111111111111111111111111111",
		Topic:       "finance.payment.settled",
	})
	if err != nil {
		t.Fatalf("seed credit: %v", err)
	}

	// Create two holds: 3,000 (to capture) and 2,000 (to release).
	h1, err := holdRepo.CreateHold(ctx, acc.ID, "ref-hold-capture", 3000, "Pix payout")
	if err != nil {
		t.Fatalf("create hold 1: %v", err)
	}
	h2, err := holdRepo.CreateHold(ctx, acc.ID, "ref-hold-release", 2000, "Card pre-auth")
	if err != nil {
		t.Fatalf("create hold 2: %v", err)
	}

	midAcc, _ := accountRepo.GetByID(ctx, acc.ID)
	if midAcc.BalanceCents != 5000 || midAcc.PendingCents != 5000 {
		t.Fatalf("expected available=5000 pending=5000, got avail=%d pending=%d", midAcc.BalanceCents, midAcc.PendingCents)
	}

	if _, err := holdRepo.CaptureHold(ctx, acc.ID, h1.ID, "finance.payment.settled", nil); err != nil {
		t.Fatalf("capture hold 1: %v", err)
	}
	if _, err := holdRepo.ReleaseHold(ctx, acc.ID, h2.ID); err != nil {
		t.Fatalf("release hold 2: %v", err)
	}

	finalAcc, _ := accountRepo.GetByID(ctx, acc.ID)
	if finalAcc.BalanceCents != 7000 || finalAcc.PendingCents != 0 {
		t.Fatalf("expected final available=7000 pending=0, got avail=%d pending=%d", finalAcc.BalanceCents, finalAcc.PendingCents)
	}

	// Automated Reconciliation must confirm 0 discrepancies and balanced double-entry postings.
	report, err := reconcileRepo.RunReconciliation(ctx)
	if err != nil {
		t.Fatalf("run reconciliation: %v", err)
	}
	if !report.Healthy || !report.DoubleEntryBalanced || len(report.AccountDiscrepancies) != 0 {
		t.Fatalf("expected healthy balanced reconciliation, got %+v", report)
	}
	if report.TotalDoubleEntryDebit == 0 || report.TotalDoubleEntryDebit != report.TotalDoubleEntryCredit {
		t.Fatalf("expected non-zero balanced double-entry totals, got debit=%d credit=%d",
			report.TotalDoubleEntryDebit, report.TotalDoubleEntryCredit)
	}

	// Batch DLQ Reprocess test.
	for i := 0; i < 3; i++ {
		_ = failedRepo.Create(ctx, &domain.FailedWebhook{
			EventID:   fmt.Sprintf("evt-batch-%d", i),
			Payload:   json.RawMessage(`{"event_id":"evt-batch"}`),
			LastError: "timeout",
			Attempts:  3,
			Status:    domain.FailedWebhookStatusFailed,
		})
	}
	n, err := failedRepo.ReprocessBatch(ctx, 10, "finance.payment.settled", nil)
	if err != nil || n != 3 {
		t.Fatalf("expected 3 batch reprocessed webhooks, got n=%d err=%v", n, err)
	}
}
