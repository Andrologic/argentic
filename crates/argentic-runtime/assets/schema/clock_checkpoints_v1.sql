CREATE TABLE IF NOT EXISTS engine_flow030_clock_deltas_v1 (
    system_id TEXT NOT NULL, invocation_id TEXT NOT NULL,
    revision INTEGER NOT NULL CHECK(revision > 0), event_id TEXT NOT NULL,
    PRIMARY KEY(system_id, invocation_id, revision),
    UNIQUE(system_id, invocation_id, event_id),
    FOREIGN KEY(system_id, invocation_id, event_id)
        REFERENCES engine_flow030_clock_events(system_id, invocation_id, event_id)
) WITHOUT ROWID;
CREATE TRIGGER IF NOT EXISTS engine_flow030_clock_delta_v1_immutable
    BEFORE UPDATE ON engine_flow030_clock_deltas_v1
BEGIN SELECT RAISE(ABORT,'immutable clock event index'); END;
CREATE TRIGGER IF NOT EXISTS engine_flow030_clock_delta_v1_retained
    BEFORE DELETE ON engine_flow030_clock_deltas_v1
BEGIN SELECT RAISE(ABORT,'retained clock event index'); END;
CREATE TABLE IF NOT EXISTS engine_flow030_clock_checkpoints_v1 (
    system_id TEXT NOT NULL, invocation_id TEXT NOT NULL,
    revision INTEGER NOT NULL, checkpoint_json TEXT NOT NULL CHECK(json_valid(checkpoint_json)),
    PRIMARY KEY(system_id, invocation_id),
    FOREIGN KEY(system_id, invocation_id, revision)
        REFERENCES engine_flow030_clock_deltas_v1(system_id, invocation_id, revision)
) WITHOUT ROWID;
CREATE INDEX IF NOT EXISTS engine_flow030_live_clock_works_v1
    ON engine_flow030_clock_works(system_id, invocation_id, activation_id) WHERE retired=0;
CREATE INDEX IF NOT EXISTS engine_flow030_live_clock_requests_v1
    ON engine_flow030_human_requests(system_id, invocation_id, request_id)
    WHERE resolution_json IS NULL OR delivery != 'acknowledged';
CREATE INDEX IF NOT EXISTS engine_flow030_clock_answers_v1
    ON engine_flow030_human_submissions(system_id, invocation_id, request_id);
