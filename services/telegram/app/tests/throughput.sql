-- Только в пустой БД одноразового стенда. Миграция originals подставляется
-- тестом после SET. Один писатель, только неизменяемые синтетические тела.
CREATE SCHEMA experiment;
SET search_path = experiment, pg_catalog;
-- MIGRATION
CREATE TABLE input (seq integer GENERATED ALWAYS AS IDENTITY PRIMARY KEY, raw text NOT NULL);
COPY input(raw) FROM STDIN;
-- FIXTURE
\.
CREATE TABLE receipt (first_seq integer PRIMARY KEY, last_seq integer NOT NULL);
CREATE TABLE timings (width integer, phase text, us double precision);

-- Ключ, тело и подтверждение фиксируются одной транзакцией. Повтор
-- проверяет уже сохранённые байты и диапазон, не маскирует конфликт.
CREATE FUNCTION store_range(lo integer, hi integer) RETURNS void LANGUAGE plpgsql AS $$
DECLARE matched integer;
BEGIN
    IF NOT EXISTS (SELECT FROM receipt WHERE first_seq=lo AND last_seq=hi) THEN
        IF lo <> COALESCE((SELECT max(last_seq) FROM receipt),0)+1 THEN
            RAISE EXCEPTION 'not a continuous prefix';
        END IF;
        WITH batch AS MATERIALIZED (
            SELECT (raw::jsonb->'message'->>'id') AS k, convert_to(raw,'UTF8') AS b,
                   to_timestamp((raw::jsonb->'message'->>'date')::bigint) AS published
            FROM input WHERE seq BETWEEN lo AND hi
        ), inserted AS (
            INSERT INTO originals(platform, source, external_id, type, content_type, published_at, hash, size)
            SELECT 'telegram','1001',k,'message','application/json',published,sha256(b),octet_length(b) FROM batch
            RETURNING id, external_id
        )
        INSERT INTO original_contents(original_id,content)
        SELECT id,b FROM inserted JOIN batch ON external_id=k;
        INSERT INTO receipt VALUES (lo,hi);
    END IF;
    SELECT count(*) INTO matched FROM input i JOIN originals o
        ON o.platform='telegram' AND o.source='1001' AND o.external_id=(i.raw::jsonb->'message'->>'id')
        JOIN original_contents c ON c.original_id=o.id
        WHERE i.seq BETWEEN lo AND hi AND c.content=convert_to(i.raw,'UTF8')
          AND o.hash=sha256(c.content) AND o.size=octet_length(c.content);
    IF matched <> hi-lo+1 OR hi<lo THEN RAISE EXCEPTION 'mismatch'; END IF;
END $$;
ANALYZE input;

-- Инъекция сбоя после записи и до фиксации. Затем COMMIT без использования
-- результата клиентом. Следующий вызов обязан распознать уже принятый диапазон.
BEGIN;
SELECT store_range(1,100);
ROLLBACK;
DO $$ BEGIN
    IF EXISTS (SELECT FROM originals) OR EXISTS (SELECT FROM original_contents)
      OR EXISTS (SELECT FROM receipt) THEN RAISE EXCEPTION 'partial write'; END IF;
END $$;
BEGIN;
SELECT store_range(1,100);
COMMIT;
-- RECONNECT
SET search_path = experiment, pg_catalog;
DO $$ DECLARE owner uuid;
BEGIN
    SELECT id INTO STRICT owner FROM originals ORDER BY external_id LIMIT 1;
    PERFORM store_range(1,100);
    IF (SELECT count(*) FROM originals)<>100 OR NOT EXISTS(SELECT FROM originals WHERE id=owner)
        THEN RAISE EXCEPTION 'ambiguous commit'; END IF;
    BEGIN
        PERFORM store_range(201,300);
        RAISE EXCEPTION 'accepted gap';
    EXCEPTION WHEN raise_exception THEN
        IF SQLERRM <> 'not a continuous prefix' THEN RAISE; END IF;
    END;
    BEGIN
        UPDATE input SET raw=jsonb_set(raw::jsonb,'{message,text}','"different"')::text WHERE seq=1;
        PERFORM store_range(1,100);
        RAISE EXCEPTION 'accepted different content';
    EXCEPTION WHEN raise_exception THEN
        IF SQLERRM <> 'mismatch' THEN RAISE; END IF;
    END;
END $$;

-- Считаем время через COMMIT. Метрика предыдущего шага попадает в
-- следующую транзакцию, её INSERT выполняется до старта таймера.
DO $$
DECLARE w integer; p text; started timestamptz;
BEGIN
    FOREACH w IN ARRAY ARRAY[1,100] LOOP
        TRUNCATE originals, original_contents, receipt;
        COMMIT;
        FOREACH p IN ARRAY ARRAY['create','replay'] LOOP
            FOR first_row IN 1..10000 BY w LOOP
                started := clock_timestamp();
                PERFORM store_range(first_row,first_row+w-1);
                COMMIT;
                INSERT INTO timings VALUES (w,p,1e6*extract(epoch FROM clock_timestamp()-started));
            END LOOP;
            IF (SELECT count(*) FROM originals)<>10000 OR (SELECT count(*) FROM original_contents)<>10000
              OR (SELECT count(*) FROM receipt)<>10000/w OR (SELECT max(last_seq) FROM receipt)<>10000
                THEN RAISE EXCEPTION 'integrity'; END IF;
        END LOOP;
    END LOOP;
END $$;
SELECT json_build_object('batch',width,'phase',phase,'count',count(*),'us',sum(us),
    'p50_us',percentile_disc(0.50) WITHIN GROUP(ORDER BY us),
    'p95_us',percentile_disc(0.95) WITHIN GROUP(ORDER BY us))
FROM timings GROUP BY width,phase ORDER BY width,phase;
