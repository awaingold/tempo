-- 0001_init: the two tables milestone 1 needs.
--
-- `events` is the SOURCE OF TRUTH. Everything about a workflow run can be
-- reconstructed from its rows here, in `seq` order.
--
-- `runs` is a PROJECTION: a denormalized summary row so that "list all failed
-- runs" doesn't require scanning event logs. It also carries `last_seq`, the
-- counter that makes optimistic concurrency work (see store.AppendEvents).

CREATE TABLE runs (
    id            text        PRIMARY KEY,           -- client-suppliable => idempotent starts
    workflow_type text        NOT NULL,
    status        text        NOT NULL
                  CHECK (status IN ('running', 'completed', 'failed', 'cancelled')),
    input         jsonb       NOT NULL DEFAULT 'null',
    result        jsonb,
    error         text,
    last_seq      bigint      NOT NULL DEFAULT 0,    -- seq of the newest event in this run's log
    created_at    timestamptz NOT NULL DEFAULT now(),
    closed_at     timestamptz
);

CREATE INDEX runs_status_created_idx ON runs (status, created_at DESC);

CREATE TABLE events (
    run_id     text        NOT NULL REFERENCES runs (id),
    seq        bigint      NOT NULL,                 -- 1, 2, 3, ... per run, no gaps
    type       text        NOT NULL,
    payload    jsonb       NOT NULL,
    created_at timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (run_id, seq)                        -- also our last line of defense against duplicate seqs
);

-- "Events are never updated or deleted" is a core invariant, so we make the
-- DATABASE enforce it rather than trusting application code to behave.
-- (TRUNCATE bypasses row-level triggers, which is handy for test cleanup.)
CREATE FUNCTION events_are_immutable() RETURNS trigger AS $$
BEGIN
    RAISE EXCEPTION 'events are append-only (% on events is not allowed)', TG_OP;
END;
$$ LANGUAGE plpgsql;

CREATE TRIGGER events_no_update_or_delete
    BEFORE UPDATE OR DELETE ON events
    FOR EACH ROW EXECUTE FUNCTION events_are_immutable();
