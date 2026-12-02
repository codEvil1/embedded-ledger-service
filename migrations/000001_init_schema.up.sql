CREATE TABLE IF NOT EXISTS accounts (
    id CHAR(36) NOT NULL,
    merchant_name VARCHAR(150) NOT NULL,
    document VARCHAR(32) NOT NULL,
    balance_cents BIGINT NOT NULL DEFAULT 0,
    status VARCHAR(20) NOT NULL DEFAULT 'ACTIVE',
    created_at TIMESTAMP(6) NOT NULL DEFAULT CURRENT_TIMESTAMP(6),
    updated_at TIMESTAMP(6) NOT NULL DEFAULT CURRENT_TIMESTAMP(6) ON UPDATE CURRENT_TIMESTAMP(6),
    PRIMARY KEY (id),
    UNIQUE KEY uk_accounts_document (document),
    CONSTRAINT chk_accounts_balance_non_negative CHECK (balance_cents >= 0),
    CONSTRAINT chk_accounts_status CHECK (status IN ('ACTIVE', 'SUSPENDED', 'CLOSED'))
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci;

CREATE TABLE IF NOT EXISTS ledger_entries (
    id CHAR(36) NOT NULL,
    account_id CHAR(36) NOT NULL,
    event_id VARCHAR(128) NOT NULL,
    entry_type VARCHAR(10) NOT NULL,
    amount_cents BIGINT NOT NULL,
    balance_after_cents BIGINT NOT NULL,
    created_at TIMESTAMP(6) NOT NULL DEFAULT CURRENT_TIMESTAMP(6),
    PRIMARY KEY (id),
    UNIQUE KEY uk_ledger_entries_event_id (event_id),
    KEY idx_ledger_entries_account_created (account_id, created_at DESC),
    CONSTRAINT fk_ledger_entries_account FOREIGN KEY (account_id) REFERENCES accounts(id),
    CONSTRAINT chk_ledger_entries_type CHECK (entry_type IN ('CREDIT', 'DEBIT')),
    CONSTRAINT chk_ledger_entries_amount_positive CHECK (amount_cents > 0),
    CONSTRAINT chk_ledger_entries_balance_non_negative CHECK (balance_after_cents >= 0)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci;

CREATE TABLE IF NOT EXISTS processed_events (
    event_id VARCHAR(128) NOT NULL,
    payload_hash CHAR(64) NOT NULL,
    processed_at TIMESTAMP(6) NOT NULL DEFAULT CURRENT_TIMESTAMP(6),
    PRIMARY KEY (event_id)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci;

CREATE TABLE IF NOT EXISTS outbox_events (
    id CHAR(36) NOT NULL,
    topic VARCHAR(128) NOT NULL,
    aggregate_id CHAR(36) NOT NULL,
    payload JSON NOT NULL,
    trace_context JSON NULL,
    status VARCHAR(20) NOT NULL DEFAULT 'PENDING',
    created_at TIMESTAMP(6) NOT NULL DEFAULT CURRENT_TIMESTAMP(6),
    published_at TIMESTAMP(6) NULL DEFAULT NULL,
    PRIMARY KEY (id),
    KEY idx_outbox_events_status_created (status, created_at ASC),
    KEY idx_outbox_events_aggregate (aggregate_id),
    CONSTRAINT chk_outbox_events_status CHECK (status IN ('PENDING', 'PUBLISHED'))
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci;

CREATE TABLE IF NOT EXISTS failed_webhooks (
    id CHAR(36) NOT NULL,
    event_id VARCHAR(128) NOT NULL,
    payload JSON NOT NULL,
    last_error TEXT NOT NULL,
    attempts INT NOT NULL DEFAULT 1,
    status VARCHAR(20) NOT NULL DEFAULT 'FAILED',
    created_at TIMESTAMP(6) NOT NULL DEFAULT CURRENT_TIMESTAMP(6),
    reprocessed_at TIMESTAMP(6) NULL DEFAULT NULL,
    PRIMARY KEY (id),
    KEY idx_failed_webhooks_status_created (status, created_at DESC),
    KEY idx_failed_webhooks_event_id (event_id),
    CONSTRAINT chk_failed_webhooks_status CHECK (status IN ('FAILED', 'REPROCESSED'))
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci;
