package domain

import "errors"

var (
	ErrAccountNotFound           = errors.New("account not found")
	ErrDuplicateDocument         = errors.New("merchant document already registered")
	ErrInvalidMerchantName       = errors.New("merchant name is required and must be between 2 and 150 characters")
	ErrInvalidDocument           = errors.New("document is required and must have between 11 and 32 characters")
	ErrInvalidAmount             = errors.New("amount_cents must be greater than zero")
	ErrInvalidEntryType          = errors.New("entry_type must be CREDIT or DEBIT")
	ErrInvalidEventID            = errors.New("event_id is required")
	ErrInvalidAccountID          = errors.New("account_id is required")
	ErrInsufficientFunds         = errors.New("insufficient funds for debit operation")
	ErrAccountNotActive          = errors.New("account is not active")
	ErrFailedWebhookNotFound     = errors.New("failed webhook not found")
	ErrWebhookAlreadyReprocessed = errors.New("failed webhook has already been reprocessed")
	ErrHoldNotFound              = errors.New("balance hold not found")
	ErrHoldNotActive             = errors.New("balance hold is no longer active")
	ErrDuplicateHoldReference    = errors.New("hold reference_id already exists")
	ErrInvalidHoldReference      = errors.New("hold reference_id is required")
)
