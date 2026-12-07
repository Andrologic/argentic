CREATE TABLE IF NOT EXISTS engine_flow030_event_records_v1 (
    system_id TEXT NOT NULL, invocation_id TEXT NOT NULL, event_id TEXT NOT NULL,
    event_sha256 TEXT NOT NULL CHECK(length(event_sha256) = 64),
    receipt_json TEXT NOT NULL CHECK(json_valid(receipt_json)),
    PRIMARY KEY(system_id, invocation_id, event_id),
    FOREIGN KEY(system_id, invocation_id, event_id)
        REFERENCES engine_flow030_events(system_id, invocation_id, event_id)
) WITHOUT ROWID;
CREATE TRIGGER IF NOT EXISTS engine_flow030_event_record_v1_immutable
    BEFORE UPDATE ON engine_flow030_event_records_v1
BEGIN SELECT RAISE(ABORT,'immutable flow event record'); END;
CREATE TRIGGER IF NOT EXISTS engine_flow030_event_record_v1_retained
    BEFORE DELETE ON engine_flow030_event_records_v1
BEGIN SELECT RAISE(ABORT,'retained flow event record'); END;
CREATE INDEX IF NOT EXISTS engine_flow030_diagnostics_v1
    ON engine_flow030_events(system_id, invocation_id) WHERE diagnostic_json IS NOT NULL;
