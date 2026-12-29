-- В первой версии одна очередь аккаунта на БД Telegram Service.
-- Ограничение переживает смену operation_id и не содержит данных сессии.
CREATE TABLE telegram_account (
    singleton boolean PRIMARY KEY CHECK (singleton),
    retry_not_before timestamptz NOT NULL
);
INSERT INTO telegram_account VALUES (true, 'epoch');
