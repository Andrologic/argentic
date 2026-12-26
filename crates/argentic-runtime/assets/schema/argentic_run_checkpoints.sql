-- Ordered independently of the per-instance histories and physical-end events.
-- A reserved request prevents a snapshot, but still occupies its ordinal.
CREATE TABLE engine_argentic_run_checkpoints (
    system_id TEXT NOT NULL,
    invocation_id TEXT NOT NULL,
    activation_id TEXT NOT NULL,
    ordinal INTEGER NOT NULL CHECK(typeof(ordinal) = 'integer' AND ordinal > 0),
    budget_json TEXT CHECK(budget_json IS NULL OR (
        typeof(budget_json) = 'text' AND length(budget_json) <= 128
        AND json_valid(budget_json) AND json_type(budget_json) = 'object'
    )),
    digest TEXT NOT NULL CHECK(length(digest) = 64 AND digest NOT GLOB '*[^0-9a-f]*'),
    PRIMARY KEY(system_id, invocation_id, ordinal),
    UNIQUE(system_id, invocation_id, activation_id),
    FOREIGN KEY(system_id, invocation_id, activation_id)
        REFERENCES engine_flow030_work_admissions(system_id, invocation_id, activation_id)
) WITHOUT ROWID;

CREATE TRIGGER engine_argentic_run_checkpoints_immutable
    BEFORE UPDATE ON engine_argentic_run_checkpoints
BEGIN SELECT RAISE(ABORT, 'immutable Argentic run checkpoint'); END;
CREATE TRIGGER engine_argentic_run_checkpoints_retained
    BEFORE DELETE ON engine_argentic_run_checkpoints
BEGIN SELECT RAISE(ABORT, 'retained Argentic run checkpoint'); END;
