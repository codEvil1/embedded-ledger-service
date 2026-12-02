DROP TABLE IF EXISTS account_holds;
DROP TABLE IF EXISTS double_entry_postings;

ALTER TABLE accounts
    DROP CHECK chk_accounts_pending_non_negative,
    DROP COLUMN pending_cents;
