-- Только подтверждённые связи. Временные ссылки и попытки загрузки сюда не попадают.
CREATE TABLE original_attachments (
    id uuid PRIMARY KEY DEFAULT gen_random_uuid(),
    original_id uuid NOT NULL REFERENCES originals(id),
    file_id text NOT NULL UNIQUE CHECK (btrim(file_id) <> ''),
    filename text,
    content_type text,
    hash bytea NOT NULL CHECK (octet_length(hash) = 32),
    size bigint NOT NULL CHECK (size >= 0)
);
CREATE INDEX original_attachments_owner ON original_attachments(original_id);
