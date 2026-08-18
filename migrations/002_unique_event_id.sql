-- Deduplication relies on the database refusing a second row for an event_id,
-- which the plain lookup index in 001 does not do.

-- A database that has been running with the defect already holds duplicates,
-- and the unique index cannot be built until they are gone. Keep the earliest
-- row for each event_id, which is the delivery whose side effects were applied
-- first. Empty on a fresh volume.
DELETE FROM events e
      USING events dup
      WHERE e.event_id = dup.event_id
        AND e.id > dup.id;

DROP INDEX IF EXISTS idx_events_event_id;

CREATE UNIQUE INDEX IF NOT EXISTS idx_events_event_id ON events (event_id);
