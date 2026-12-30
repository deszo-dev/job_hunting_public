ALTER TABLE telegram_account ADD COLUMN next_rpc_not_before timestamptz NOT NULL DEFAULT 'epoch';
