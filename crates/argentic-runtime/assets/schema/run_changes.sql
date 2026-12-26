-- A bounded invalidation log for observers. It carries no authority and
-- never copies prompts, outputs, tool arguments, answers or provider IDs.
-- The source tables and their replay checks remain the durable evidence.
CREATE TABLE engine_run_changes (
    system_id TEXT NOT NULL,
    sequence INTEGER NOT NULL CHECK(sequence > 0),
    stamp TEXT NOT NULL DEFAULT (lower(hex(randomblob(16)))),
    recorded_ms INTEGER NOT NULL DEFAULT (CAST(unixepoch('subsec') * 1000 AS INTEGER)),
    kind TEXT NOT NULL,
    activation_id TEXT,
    request_id TEXT,
    PRIMARY KEY(system_id, sequence)
) WITHOUT ROWID;

-- Writers already hold SQLite's write lock. Allocate a dense per-run number
-- and rotate the log atomically, even for multiple changes in one commit.
CREATE VIEW engine_run_change_input AS
    SELECT system_id, kind, activation_id, request_id FROM engine_run_changes WHERE 0;
CREATE TRIGGER engine_run_change_append INSTEAD OF INSERT ON engine_run_change_input
BEGIN
    INSERT INTO engine_run_changes(system_id, sequence, kind, activation_id, request_id)
        SELECT NEW.system_id, coalesce(max(sequence), 0) + 1, NEW.kind,
               NEW.activation_id, NEW.request_id
        FROM engine_run_changes WHERE system_id = NEW.system_id;
END;
CREATE TRIGGER engine_run_change_trim AFTER INSERT ON engine_run_changes
WHEN NEW.sequence > 4096
BEGIN
    DELETE FROM engine_run_changes
        WHERE system_id = NEW.system_id AND sequence <= NEW.sequence - 4096;
END;

-- Existing starts have no historical feed. Their first read is a snapshot.
INSERT INTO engine_run_change_input(system_id, kind)
    SELECT system_id, 'snapshot' FROM engine_start030_requests;

CREATE TRIGGER engine_change_start AFTER INSERT ON engine_start030_requests
BEGIN
    INSERT INTO engine_run_change_input VALUES(NEW.system_id, 'started', NULL, NULL);
END;
CREATE TRIGGER engine_change_flow AFTER INSERT ON engine_flow030_events
BEGIN
    INSERT INTO engine_run_change_input VALUES(NEW.system_id,
        CASE
            WHEN NEW.diagnostic_json IS NOT NULL THEN 'diagnostic'
            WHEN NEW.event_json ->> '$.kind' = 'Stop' THEN 'stopping'
            WHEN json_type(NEW.event_json, '$.kind.Operator') IS NOT NULL THEN 'control'
            WHEN json_type(NEW.event_json, '$.kind.Wake') IS NOT NULL THEN 'waitElapsed'
            WHEN json_type(NEW.event_json, '$.kind.Deliver') IS NOT NULL THEN 'delivery'
            WHEN json_type(NEW.event_json, '$.kind.Prepared') IS NOT NULL THEN 'route'
            WHEN json_type(NEW.event_json, '$.kind.WorkResult.result.Completed') IS NOT NULL THEN 'completed'
            WHEN json_type(NEW.event_json, '$.kind.WorkResult.result.Failed') IS NOT NULL THEN 'failed'
            WHEN json_type(NEW.event_json, '$.kind.PhysicalEnded') IS NOT NULL THEN 'ended'
            ELSE 'flow' END,
        coalesce(NEW.event_json ->> '$.kind.WorkResult.work.activationId',
                 NEW.event_json ->> '$.kind.Wake.activation_id',
                 NEW.event_json ->> '$.kind.PhysicalEnded.work.activationId',
                 NEW.event_json ->> '$.kind.Prepared.reference.activationId'), NULL);
END;
CREATE TRIGGER engine_change_handoff AFTER INSERT ON engine_flow030_handoffs
BEGIN
    INSERT INTO engine_run_change_input VALUES(NEW.system_id, 'handoff', NULL, NULL);
END;
CREATE TRIGGER engine_change_admission AFTER INSERT ON engine_flow030_work_admissions
BEGIN
    INSERT INTO engine_run_change_input VALUES(NEW.system_id, 'admitted', NEW.activation_id, NULL);
END;
CREATE TRIGGER engine_change_work AFTER UPDATE OF revision ON engine_flow030_work_state
WHEN OLD.revision <> NEW.revision
BEGIN
    INSERT INTO engine_run_change_input VALUES(NEW.system_id, 'work', NEW.activation_id, NULL);
END;
CREATE TRIGGER engine_change_call AFTER UPDATE OF status ON engine_flow030_calls
BEGIN
    INSERT INTO engine_run_change_input VALUES(NEW.system_id, 'call', NEW.activation_id, NULL);
END;
CREATE TRIGGER engine_change_private_call AFTER UPDATE OF intent_ms, result ON engine_flow030_private_mcp
BEGIN
    INSERT INTO engine_run_change_input
        SELECT system_id, 'call', activation_id, NULL FROM engine_flow030_calls WHERE call_id = NEW.call_id;
END;
CREATE TRIGGER engine_change_usage AFTER INSERT ON engine_argentic_usage
BEGIN
    INSERT INTO engine_run_change_input VALUES(NEW.system_id, 'usage', NEW.activation_id, NULL);
END;
CREATE TRIGGER engine_change_request AFTER INSERT ON engine_flow030_human_requests
BEGIN
    INSERT INTO engine_run_change_input VALUES(NEW.system_id, 'humanOpened', NULL, NEW.request_id);
END;
CREATE TRIGGER engine_change_resolution
AFTER UPDATE OF revision, work_ids_json, deadline_json, resolution_json, delivery ON engine_flow030_human_requests
WHEN OLD.revision IS NOT NEW.revision OR OLD.work_ids_json IS NOT NEW.work_ids_json
  OR OLD.deadline_json IS NOT NEW.deadline_json OR OLD.resolution_json IS NOT NEW.resolution_json
  OR OLD.delivery IS NOT NEW.delivery
BEGIN
    INSERT INTO engine_run_change_input VALUES(NEW.system_id, 'humanChanged', NULL, NEW.request_id);
END;
CREATE TRIGGER engine_change_submission AFTER INSERT ON engine_flow030_human_submissions
BEGIN
    INSERT INTO engine_run_change_input VALUES(NEW.system_id, 'answerSubmitted', NULL, NEW.request_id);
END;
CREATE TRIGGER engine_change_answer AFTER UPDATE OF accepted ON engine_flow030_human_submissions
WHEN OLD.accepted IS NOT NEW.accepted
BEGIN
    INSERT INTO engine_run_change_input VALUES(NEW.system_id, 'answerDecided', NULL, NEW.request_id);
END;
CREATE TRIGGER engine_change_interrupted AFTER INSERT ON engine_flow030_interruptions
BEGIN
    INSERT INTO engine_run_change_input VALUES(NEW.system_id, 'interrupted', NULL, NULL);
END;
CREATE TRIGGER engine_change_owner AFTER UPDATE OF status, owner_epoch ON engine_flow030_owners
WHEN OLD.status <> NEW.status OR OLD.owner_epoch <> NEW.owner_epoch
BEGIN
    INSERT INTO engine_run_change_input VALUES(NEW.system_id, 'ownership', NULL, NULL);
END;
CREATE TRIGGER engine_change_quarantine AFTER INSERT ON engine_stop_quarantine
BEGIN
    INSERT INTO engine_run_change_input VALUES(NEW.system_id, 'quarantined', NULL, NULL);
END;
CREATE TRIGGER engine_change_stop_resolution AFTER INSERT ON engine_flow030_stop_resolutions
BEGIN
    INSERT INTO engine_run_change_input VALUES(NEW.system_id, 'stopResolved', NULL, NULL);
END;
