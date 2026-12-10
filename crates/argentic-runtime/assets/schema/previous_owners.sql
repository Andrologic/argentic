CREATE TABLE IF NOT EXISTS engine_flow030_previous_owners (
    system_id TEXT NOT NULL, invocation_id TEXT NOT NULL,
    owner_epoch TEXT NOT NULL, generation TEXT NOT NULL,
    PRIMARY KEY(system_id, invocation_id, owner_epoch),
    FOREIGN KEY(system_id, invocation_id) REFERENCES engine_flow030_runs(system_id, invocation_id)
);
CREATE TRIGGER engine_flow030_previous_owner_immutable
BEFORE UPDATE ON engine_flow030_previous_owners
BEGIN SELECT RAISE(ABORT,'immutable previous flow owner'); END;
