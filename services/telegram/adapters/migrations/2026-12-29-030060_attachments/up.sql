-- Повтор ConfirmAttachment после обрыва использует тот же file_id.
-- После подтверждения оставляем только ключ дедупликации.
CREATE TABLE telegram_attachment (
    original_id uuid NOT NULL,
    document_id bigint NOT NULL,
    source_id bigint,
    message_id integer,
    pending_confirmation bytea,
    CHECK ((source_id IS NULL) = (pending_confirmation IS NULL)),
    CHECK ((message_id IS NULL) = (pending_confirmation IS NULL)),
    PRIMARY KEY (original_id, document_id)
);
CREATE INDEX telegram_attachment_pending ON telegram_attachment (source_id, message_id)
    WHERE pending_confirmation IS NOT NULL;
