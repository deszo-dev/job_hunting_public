-- Наличие строки означает завершённую инициализацию. У пустого канала нет ID.
CREATE TABLE telegram_channel (
    source_id bigint PRIMARY KEY CHECK (source_id > 0),
    latest_message_id integer CHECK (latest_message_id > 0),
    history_cursor bigint CHECK (history_cursor BETWEEN 1 AND 2147483648),
    history_completed boolean NOT NULL,
    last_sync_at timestamptz NOT NULL,
    CHECK (history_completed = (history_cursor IS NULL)),
    CHECK (history_completed OR latest_message_id IS NOT NULL)
);

-- Журнал по страницам без текста сообщений. Один снимок может подтвердить
-- часть страницы без продвижения позиции (долгая обработка).
CREATE TABLE telegram_page (
    operation_id uuid NOT NULL REFERENCES telegram_load,
    revision bigint NOT NULL,
    source_id bigint NOT NULL,
    phase text NOT NULL CHECK (phase IN ('fresh','history')),
    outcomes jsonb NOT NULL,
    PRIMARY KEY(operation_id, revision)
);
