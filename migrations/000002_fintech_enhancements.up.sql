ALTER TABLE accounts
    ADD COLUMN pending_cents BIGINT NOT NULL DEFAULT 0 AFTER balance_cents,
    ADD CONSTRAINT chk_accounts_pending_non_negative CHECK (pending_cents >= 0);

CREATE TABLE IF NOT EXISTS double_entry_postings (
    id CHAR(36) NOT NULL,
    transaction_id CHAR(36) NOT NULL,
    account_id CHAR(36) NOT NULL,
    ledger_code VARCHAR(40) NOT NULL,
    direction VARCHAR(10) NOT NULL,
    amount_cents BIGINT NOT NULL,
    event_id VARCHAR(128) NOT NULL,
    created_at TIMESTAMP(6) NOT NULL DEFAULT CURRENT_TIMESTAMP(6),
    PRIMARY KEY (id),
    KEY idx_postings_tx (transaction_id),
    KEY idx_postings_account_created (account_id, created_at DESC),
    KEY idx_postings_direction (direction),
    CONSTRAINT fk_postings_account FOREIGN KEY (account_id) REFERENCES accounts(id),
    CONSTRAINT chk_postings_direction CHECK (direction IN ('DEBIT', 'CREDIT')),
    CONSTRAINT chk_postings_amount_positive CHECK (amount_cents > 0)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci;

CREATE TABLE IF NOT EXISTS account_holds (
    id CHAR(36) NOT NULL,
    account_id CHAR(36) NOT NULL,
    reference_id VARCHAR(128) NOT NULL,
    amount_cents BIGINT NOT NULL,
    status VARCHAR(20) NOT NULL DEFAULT 'ACTIVE',
    reason VARCHAR(255) NOT NULL DEFAULT '',
    created_at TIMESTAMP(6) NOT NULL DEFAULT CURRENT_TIMESTAMP(6),
    resolved_at TIMESTAMP(6) NULL DEFAULT NULL,
    PRIMARY KEY (id),
    UNIQUE KEY uk_account_holds_reference (reference_id),
    KEY idx_account_holds_account_status (account_id, status),
    CONSTRAINT fk_account_holds_account FOREIGN KEY (account_id) REFERENCES accounts(id),
    CONSTRAINT chk_account_holds_amount_positive CHECK (amount_cents > 0),
    CONSTRAINT chk_account_holds_status CHECK (status IN ('ACTIVE', 'CAPTURED', 'RELEASED'))
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci;
