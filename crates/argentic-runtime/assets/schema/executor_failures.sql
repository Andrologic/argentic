-- Optional operational evidence. The closed AgSDL work result, its decisions
-- and the replay verdict are independent of this diagnostic.
CREATE TABLE engine_executor_failures (
    system_id TEXT NOT NULL,
    invocation_id TEXT NOT NULL,
    activation_id TEXT NOT NULL,
    code TEXT NOT NULL CHECK(length(code) BETWEEN 1 AND 96 AND code NOT GLOB '*[^A-Z0-9_]*'),
    PRIMARY KEY(system_id, invocation_id, activation_id),
    FOREIGN KEY(system_id, invocation_id, activation_id)
        REFERENCES engine_flow030_work_admissions(system_id, invocation_id, activation_id)
) WITHOUT ROWID;

CREATE TRIGGER engine_change_executor_failure AFTER INSERT ON engine_executor_failures
BEGIN
    INSERT INTO engine_run_change_input VALUES(NEW.system_id, 'diagnostic', NEW.activation_id, NULL);
END;
