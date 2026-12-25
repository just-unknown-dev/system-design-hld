-- HLD19: keeping search in sync. Added after the first full copy (the snapshot) is in OpenSearch.
-- Every change to a booking leaves a note in the outbox in the same transaction as the change itself (episode 18's
-- transactional outbox), and wakes the sync worker with NOTIFY. If the worker is down, the notes wait for it.
CREATE TABLE search_outbox (
    seq         bigserial PRIMARY KEY,
    booking_id  bigint NOT NULL,
    at          timestamptz NOT NULL DEFAULT clock_timestamp()
);

CREATE FUNCTION note_change() RETURNS trigger AS $$
BEGIN
    INSERT INTO search_outbox (booking_id) VALUES (COALESCE(NEW.id, OLD.id));
    PERFORM pg_notify('search_outbox', COALESCE(NEW.id, OLD.id)::text);   -- delivered when the transaction commits
    RETURN NULL;
END
$$ LANGUAGE plpgsql;

CREATE TRIGGER bookings_to_search
    AFTER INSERT OR UPDATE OR DELETE ON bookings
    FOR EACH ROW EXECUTE FUNCTION note_change();
