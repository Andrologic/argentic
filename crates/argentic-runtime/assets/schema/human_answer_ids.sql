CREATE TABLE engine_human_answer_ids (
    system_id TEXT NOT NULL,
    invocation_id TEXT NOT NULL,
    answer_id TEXT NOT NULL,
    payload_sha256 TEXT NOT NULL CHECK(length(payload_sha256) = 64),
    receipt_id TEXT NOT NULL,
    PRIMARY KEY(system_id, answer_id),
    FOREIGN KEY(system_id, invocation_id, receipt_id)
        REFERENCES engine_flow030_human_submissions(system_id, invocation_id, receipt_id)
) WITHOUT ROWID;
CREATE TRIGGER engine_human_answer_id_immutable
    BEFORE UPDATE ON engine_human_answer_ids
BEGIN SELECT RAISE(ABORT,'immutable human answer id'); END;
CREATE TRIGGER engine_human_answer_id_retained
    BEFORE DELETE ON engine_human_answer_ids
BEGIN SELECT RAISE(ABORT,'retained human answer id'); END;
