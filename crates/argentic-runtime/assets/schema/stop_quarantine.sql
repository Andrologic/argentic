CREATE TABLE engine_stop_quarantine (
    system_id TEXT PRIMARY KEY NOT NULL,
    invocation_id TEXT NOT NULL,
    FOREIGN KEY(system_id, invocation_id)
        REFERENCES engine_flow030_runs(system_id, invocation_id)
);
