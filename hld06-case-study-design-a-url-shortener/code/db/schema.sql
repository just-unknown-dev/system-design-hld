-- HLD06: a URL shortener's data model (PostgreSQL 16).
-- pg_stat_statements counts how many times each query ran: the "database queries a second" in the video.
CREATE EXTENSION IF NOT EXISTS pg_stat_statements;

-- One row per short link.
CREATE TABLE links (
    code        text PRIMARY KEY,                    -- the short code ('k3Tq9Zb') or a custom alias ('summer-sale')
    long_url    text NOT NULL,                       -- where it redirects to
    created_at  timestamptz NOT NULL DEFAULT now(),
    expires_at  timestamptz,                         -- the change request: NULL = never
    custom      boolean NOT NULL DEFAULT false       -- chosen by a person, not generated
);
-- The cleanup job finds expired links without reading the whole table.
CREATE INDEX links_expiring ON links (expires_at) WHERE expires_at IS NOT NULL;

-- One row per click, written by the redirect itself (CLICKS=sync) or by the click writer from the queue (CLICKS=queue).
CREATE TABLE clicks (
    event_id    text PRIMARY KEY,                    -- the queue's message id: a replayed batch can't count a click twice
    code        text NOT NULL,
    clicked_at  timestamptz NOT NULL,                -- when the redirect happened
    written_at  timestamptz NOT NULL DEFAULT clock_timestamp()  -- when the row was written (the queue's delay)
);

-- ID generation, three ways.
-- 1. A counter: one number after another, written in base62.
CREATE SEQUENCE link_ids;

CREATE FUNCTION base62(n bigint) RETURNS text LANGUAGE plpgsql IMMUTABLE AS $$
DECLARE
    digits constant text := '0123456789abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ';
    out text := '';
BEGIN
    LOOP
        out := substr(digits, (n % 62)::int + 1, 1) || out;
        n := n / 62;
        EXIT WHEN n = 0;
    END LOOP;
    RETURN out;
END $$;

-- 3. Pre-generated keys: random 7-character codes made ahead of time; creating a link claims (deletes) one.
CREATE TABLE key_pool (
    key text PRIMARY KEY
);
