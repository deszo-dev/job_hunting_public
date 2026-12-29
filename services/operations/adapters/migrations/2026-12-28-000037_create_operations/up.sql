-- База Operations, единственный вид операции в первой версии — telegram/load.
CREATE TABLE operations (
    operation_id uuid PRIMARY KEY,
    request_id text NOT NULL UNIQUE CHECK (request_id <> ''),
    registry_version text NOT NULL CHECK (registry_version <> ''),
    message_id uuid NOT NULL UNIQUE,
    created_at timestamptz NOT NULL,
    expires_at timestamptz NOT NULL CHECK (expires_at = created_at + interval '24 hours'),
    command_published_at timestamptz,
    status text NOT NULL DEFAULT 'PENDING' CHECK (status IN
        ('PENDING','RUNNING','COMPLETED','PARTIALLY_COMPLETED','FAILED','INTERRUPTED')),
    revision numeric(20,0) NOT NULL DEFAULT 0 CHECK (revision BETWEEN 0 AND 18446744073709551615),
    observed_at timestamptz NOT NULL,
    started_at timestamptz,
    finished_at timestamptz,
    processed numeric(20,0) NOT NULL DEFAULT 0 CHECK (processed BETWEEN 0 AND 18446744073709551615),
    total numeric(20,0) CHECK (total BETWEEN 0 AND 18446744073709551615),
    details_type text,
    details_value bytea,
    error_code integer,
    error_message text,
    CHECK ((details_type IS NULL) = (details_value IS NULL)),
    CHECK ((error_code IS NULL) = (error_message IS NULL)),
    CHECK ((status IN ('PENDING','RUNNING')) = (finished_at IS NULL))
);

CREATE UNIQUE INDEX one_active_telegram_load ON operations ((true))
    WHERE status IN ('PENDING','RUNNING');
CREATE INDEX operation_history ON operations (created_at DESC, operation_id DESC);
