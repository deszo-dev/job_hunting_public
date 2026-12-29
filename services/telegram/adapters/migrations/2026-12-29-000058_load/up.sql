-- Запрет и принятие конкурируют за один первичный ключ.
CREATE TABLE telegram_load (
    operation_id uuid PRIMARY KEY,
    state text NOT NULL CHECK (state IN ('prevented','running','completed','partial','failed','interrupted')),
    accepted_at timestamptz,
    registry_version text,
    expires_at timestamptz,
    report jsonb NOT NULL DEFAULT '[]',
    processed bigint NOT NULL DEFAULT 0 CHECK (processed >= 0),
    retries integer NOT NULL DEFAULT 0,
    waited_seconds bigint NOT NULL DEFAULT 0,
    revision bigint NOT NULL DEFAULT 0,
    published_revision bigint NOT NULL DEFAULT 0,
    message_id uuid UNIQUE,
    snapshot bytea,
    CHECK (0 <= published_revision AND published_revision <= revision),
    CHECK ((state = 'prevented' AND revision = 0 AND accepted_at IS NULL AND snapshot IS NULL)
        OR (state <> 'prevented' AND revision > 0 AND accepted_at IS NOT NULL
            AND expires_at IS NOT NULL AND accepted_at < expires_at
            AND registry_version IS NOT NULL AND message_id IS NOT NULL AND snapshot IS NOT NULL))
);
CREATE UNIQUE INDEX telegram_one_running ON telegram_load (state) WHERE state = 'running';
CREATE INDEX telegram_unpublished ON telegram_load (accepted_at) WHERE published_revision < revision;
