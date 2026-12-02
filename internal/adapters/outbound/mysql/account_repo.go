package mysql

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"math"

	mysqldriver "github.com/go-sql-driver/mysql"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"

	"github.com/bruno/embedded-ledger-service/internal/domain"
)

type AccountRepository struct {
	db *sql.DB
}

func NewAccountRepository(db *sql.DB) *AccountRepository {
	return &AccountRepository{db: db}
}

func (r *AccountRepository) Create(ctx context.Context, account *domain.Account) error {
	ctx, span := otel.Tracer("mysql.account_repo").Start(ctx, "AccountRepository.Create")
	defer span.End()

	const query = `
		INSERT INTO accounts (id, merchant_name, document, balance_cents, status, created_at, updated_at)
		VALUES (?, ?, ?, ?, ?, ?, ?)
	`
	_, err := r.db.ExecContext(ctx, query,
		account.ID,
		account.MerchantName,
		account.Document,
		account.BalanceCents,
		string(account.Status),
		account.CreatedAt.UTC(),
		account.UpdatedAt.UTC(),
	)
	if err != nil {
		var mysqlErr *mysqldriver.MySQLError
		if errors.As(err, &mysqlErr) && mysqlErr.Number == 1062 {
			return domain.ErrDuplicateDocument
		}
		return fmt.Errorf("insert account: %w", err)
	}
	span.SetAttributes(attribute.String("account.id", account.ID))
	return nil
}

func (r *AccountRepository) GetByID(ctx context.Context, id string) (*domain.Account, error) {
	ctx, span := otel.Tracer("mysql.account_repo").Start(ctx, "AccountRepository.GetByID")
	defer span.End()
	span.SetAttributes(attribute.String("account.id", id))

	const query = `
		SELECT id, merchant_name, document, balance_cents, pending_cents, status, created_at, updated_at
		FROM accounts
		WHERE id = ?
	`
	var acc domain.Account
	var status string
	err := r.db.QueryRowContext(ctx, query, id).Scan(
		&acc.ID,
		&acc.MerchantName,
		&acc.Document,
		&acc.BalanceCents,
		&acc.PendingCents,
		&status,
		&acc.CreatedAt,
		&acc.UpdatedAt,
	)
	if err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			return nil, domain.ErrAccountNotFound
		}
		return nil, fmt.Errorf("select account by id: %w", err)
	}
	acc.Status = domain.AccountStatus(status)
	return &acc, nil
}

func (r *AccountRepository) GetStatement(ctx context.Context, accountID string, page, pageSize int) (*domain.StatementPage, error) {
	ctx, span := otel.Tracer("mysql.account_repo").Start(ctx, "AccountRepository.GetStatement")
	defer span.End()
	span.SetAttributes(
		attribute.String("account.id", accountID),
		attribute.Int("page", page),
		attribute.Int("page_size", pageSize),
	)

	acc, err := r.GetByID(ctx, accountID)
	if err != nil {
		return nil, err
	}

	var totalItems int64
	if err := r.db.QueryRowContext(ctx, `SELECT COUNT(*) FROM ledger_entries WHERE account_id = ?`, accountID).Scan(&totalItems); err != nil {
		return nil, fmt.Errorf("count ledger entries: %w", err)
	}

	offset := (page - 1) * pageSize
	const listQuery = `
		SELECT id, account_id, event_id, entry_type, amount_cents, balance_after_cents, created_at
		FROM ledger_entries
		WHERE account_id = ?
		ORDER BY created_at DESC, id DESC
		LIMIT ? OFFSET ?
	`
	rows, err := r.db.QueryContext(ctx, listQuery, accountID, pageSize, offset)
	if err != nil {
		return nil, fmt.Errorf("query ledger entries: %w", err)
	}
	defer rows.Close()

	entries := make([]domain.LedgerEntry, 0)
	for rows.Next() {
		var e domain.LedgerEntry
		var entryType string
		if err := rows.Scan(
			&e.ID,
			&e.AccountID,
			&e.EventID,
			&entryType,
			&e.AmountCents,
			&e.BalanceAfterCents,
			&e.CreatedAt,
		); err != nil {
			return nil, fmt.Errorf("scan ledger entry: %w", err)
		}
		e.EntryType = domain.EntryType(entryType)
		entries = append(entries, e)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("iterate ledger entries: %w", err)
	}

	totalPages := 0
	if totalItems > 0 {
		totalPages = int(math.Ceil(float64(totalItems) / float64(pageSize)))
	}

	return &domain.StatementPage{
		AccountID:    acc.ID,
		BalanceCents: acc.BalanceCents,
		Entries:      entries,
		Page:         page,
		PageSize:     pageSize,
		TotalItems:   totalItems,
		TotalPages:   totalPages,
	}, nil
}
