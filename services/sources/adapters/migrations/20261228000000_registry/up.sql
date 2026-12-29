CREATE TABLE registry_versions (
    version text PRIMARY KEY CHECK (btrim(version) <> ''),
    publication bigint GENERATED ALWAYS AS IDENTITY UNIQUE,
    size integer NOT NULL CHECK (size > 0),
    UNIQUE (version, size)
);

CREATE TABLE registry_entries (
    version text NOT NULL,
    size integer NOT NULL,
    position integer NOT NULL CHECK (position >= 0 AND position < size),
    platform text NOT NULL CHECK (btrim(platform) <> ''),
    address text NOT NULL CHECK (btrim(address) <> ''),
    source_id text CHECK (btrim(source_id) <> ''),
    PRIMARY KEY (version, position),
    FOREIGN KEY (version, size) REFERENCES registry_versions(version, size)
);

CREATE VIEW platforms AS SELECT DISTINCT platform FROM registry_entries;
CREATE VIEW sources AS
    SELECT DISTINCT platform, source_id FROM registry_entries WHERE source_id IS NOT NULL;

CREATE FUNCTION reject_registry_change() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    RAISE EXCEPTION 'immutable registry';
END;
$$;

CREATE TRIGGER immutable_version BEFORE UPDATE OR DELETE OR TRUNCATE ON registry_versions
    FOR EACH STATEMENT EXECUTE FUNCTION reject_registry_change();
CREATE TRIGGER immutable_entry BEFORE UPDATE OR DELETE OR TRUNCATE ON registry_entries
    FOR EACH STATEMENT EXECUTE FUNCTION reject_registry_change();
