CREATE TABLE IF NOT EXISTS chunks (
    hash         text PRIMARY KEY,
    size         integer NOT NULL,
    last_touched timestamptz NOT NULL DEFAULT now()
);

CREATE TABLE IF NOT EXISTS snapshots (
    id           bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    source       text NOT NULL,
    created_at   timestamptz NOT NULL DEFAULT now(),
    retain_until timestamptz NOT NULL,
    file_count   integer NOT NULL,
    total_bytes  bigint NOT NULL,
    suspicious   boolean NOT NULL,
    verdict      jsonb NOT NULL,
    files        jsonb NOT NULL
);
CREATE INDEX IF NOT EXISTS snapshots_source ON snapshots (source, id DESC);

-- The foreign key is the last line of defence: PostgreSQL itself refuses to forget a chunk that
-- any snapshot still needs, whatever the garbage collector believes.
CREATE TABLE IF NOT EXISTS snapshot_chunks (
    snapshot_id bigint NOT NULL REFERENCES snapshots ON DELETE CASCADE,
    hash        text   NOT NULL REFERENCES chunks,
    PRIMARY KEY (snapshot_id, hash)
);
CREATE INDEX IF NOT EXISTS snapshot_chunks_hash ON snapshot_chunks (hash);

-- Retention lock, enforced below the application so a bug or a stolen API token cannot get
-- around it: a snapshot cannot be deleted early, and nothing about it can be changed but a
-- later expiry.
CREATE OR REPLACE FUNCTION protect_snapshot() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    IF TG_OP = 'DELETE' THEN
        IF OLD.retain_until > now() THEN
            RAISE EXCEPTION 'snapshot % is locked until %', OLD.id, OLD.retain_until
                USING ERRCODE = 'SR001';
        END IF;
        RETURN OLD;
    END IF;
    IF NEW.retain_until < OLD.retain_until
       OR (to_jsonb(NEW) - 'retain_until') IS DISTINCT FROM (to_jsonb(OLD) - 'retain_until') THEN
        RAISE EXCEPTION 'snapshot % is immutable', OLD.id USING ERRCODE = 'SR001';
    END IF;
    RETURN NEW;
END $$;
CREATE OR REPLACE TRIGGER protect_snapshot BEFORE UPDATE OR DELETE ON snapshots
    FOR EACH ROW EXECUTE FUNCTION protect_snapshot();
