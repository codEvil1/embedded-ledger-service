package application

import (
	"context"

	"github.com/bruno/embedded-ledger-service/internal/domain"
)

type AccountService struct {
	repo domain.AccountRepository
}

func NewAccountService(repo domain.AccountRepository) *AccountService {
	return &AccountService{repo: repo}
}

func (s *AccountService) CreateAccount(ctx context.Context, merchantName, document string) (*domain.Account, error) {
	acc, err := domain.NewAccount(merchantName, document)
	if err != nil {
		return nil, err
	}
	if err := s.repo.Create(ctx, acc); err != nil {
		return nil, err
	}
	return acc, nil
}

func (s *AccountService) GetBalance(ctx context.Context, accountID string) (*domain.Account, error) {
	if accountID == "" {
		return nil, domain.ErrInvalidAccountID
	}
	return s.repo.GetByID(ctx, accountID)
}

func (s *AccountService) GetStatement(ctx context.Context, accountID string, page, pageSize int) (*domain.StatementPage, error) {
	if accountID == "" {
		return nil, domain.ErrInvalidAccountID
	}
	if page < 1 {
		page = 1
	}
	if pageSize < 1 {
		pageSize = 20
	}
	if pageSize > 100 {
		pageSize = 100
	}
	return s.repo.GetStatement(ctx, accountID, page, pageSize)
}
