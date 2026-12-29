CREATE TABLE originals (
 id uuid PRIMARY KEY DEFAULT gen_random_uuid(),
 platform text NOT NULL CHECK (btrim(platform) <> ''),
 source text NOT NULL CHECK (btrim(source) <> ''),
 external_id text CHECK (btrim(external_id) <> ''),
 url text CHECK (btrim(url) <> ''),
 type text NOT NULL,
 content_type text NOT NULL,
 published_at timestamptz,
 source_updated_at timestamptz,
 created_at timestamptz NOT NULL DEFAULT statement_timestamp(),
 updated_at timestamptz NOT NULL DEFAULT statement_timestamp(),
 hash bytea NOT NULL CHECK (length(hash)=32),
 size bigint NOT NULL CHECK (size>=0),
 update_count bigint NOT NULL DEFAULT 0 CHECK (update_count>=0),
 CHECK (external_id IS NOT NULL OR (platform <> 'telegram' AND url IS NOT NULL))
);
CREATE UNIQUE INDEX originals_external ON originals(platform,source,external_id) WHERE external_id IS NOT NULL;
CREATE UNIQUE INDEX originals_url ON originals(platform,source,url) WHERE external_id IS NULL;
CREATE INDEX originals_published ON originals(platform,source,published_at,id);
CREATE INDEX originals_updated ON originals(updated_at,id);
CREATE TABLE original_contents (
 original_id uuid PRIMARY KEY REFERENCES originals(id),
 content bytea NOT NULL
);
