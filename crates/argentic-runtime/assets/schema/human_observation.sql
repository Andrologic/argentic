-- Optional standalone projection indexes. This metadata grants no authority.
-- Within a fixed scope SQLite appends rowid to nonunique index keys.
CREATE INDEX engine_human_observation_requests
    ON engine_flow030_human_requests(system_id, invocation_id);
CREATE INDEX engine_human_observation_submissions
    ON engine_flow030_human_submissions(system_id, invocation_id, request_id);
CREATE TABLE engine_human_observation (
    system_id TEXT NOT NULL,
    invocation_id TEXT NOT NULL,
    request_count INTEGER NOT NULL,
    revision INTEGER NOT NULL,
    PRIMARY KEY(system_id, invocation_id)
);
CREATE TRIGGER engine_human_observation_insert_request
AFTER INSERT ON engine_flow030_human_requests
BEGIN
    INSERT INTO engine_human_observation VALUES(NEW.system_id, NEW.invocation_id, 1, 1)
    ON CONFLICT(system_id, invocation_id) DO UPDATE SET
        request_count = request_count + 1, revision = revision + 1;
END;
CREATE TRIGGER engine_human_observation_update_request
AFTER UPDATE OF revision, work_ids_json, deadline_json, resolution_json, delivery ON engine_flow030_human_requests
BEGIN
    UPDATE engine_human_observation SET revision = revision + 1
        WHERE system_id = NEW.system_id AND invocation_id = NEW.invocation_id;
END;
CREATE TRIGGER engine_human_observation_insert_submission
AFTER INSERT ON engine_flow030_human_submissions
BEGIN
    UPDATE engine_human_observation SET revision = revision + 1
        WHERE system_id = NEW.system_id AND invocation_id = NEW.invocation_id;
END;
CREATE TRIGGER engine_human_observation_update_submission
AFTER UPDATE OF accepted ON engine_flow030_human_submissions
BEGIN
    UPDATE engine_human_observation SET revision = revision + 1
        WHERE system_id = NEW.system_id AND invocation_id = NEW.invocation_id;
END;
