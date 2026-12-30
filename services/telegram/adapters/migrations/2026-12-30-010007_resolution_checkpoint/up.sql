-- Только локальное состояние закреплённой версии реестра.
-- Успешная связь адреса с ID не перезаписывается при смене владельца.
CREATE TABLE telegram_resolution_lookup (
    registry_version text NOT NULL CHECK (btrim(registry_version) <> ''),
    target text NOT NULL CHECK (btrim(target) <> ''),
    result jsonb NOT NULL CHECK (jsonb_typeof(result) = 'object'),
    bound_channel_id bigint CHECK (bound_channel_id > 0),
    checked_at timestamptz NOT NULL,
    needs_refresh boolean NOT NULL,
    PRIMARY KEY(registry_version,target)
);
