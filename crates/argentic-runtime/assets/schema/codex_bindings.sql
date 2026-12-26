CREATE TABLE engine_codex_thread_bindings (
    system_id TEXT NOT NULL,
    invocation_id TEXT NOT NULL,
    activation_id TEXT NOT NULL,
    instance_id TEXT NOT NULL,
    thread_digest BLOB NOT NULL CHECK(typeof(thread_digest)='blob' AND length(thread_digest)=32),
    binding_digest BLOB NOT NULL CHECK(typeof(binding_digest)='blob' AND length(binding_digest)=32),
    PRIMARY KEY(system_id, invocation_id, activation_id),
    UNIQUE(system_id, invocation_id, instance_id),
    UNIQUE(system_id, invocation_id, thread_digest),
    FOREIGN KEY(system_id, invocation_id, activation_id)
        REFERENCES engine_flow030_work_admissions(system_id, invocation_id, activation_id)
);
