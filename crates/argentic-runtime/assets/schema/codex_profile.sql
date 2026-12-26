-- Version 1 hashes included the run ID. Keep them verifiable on upgrade.
ALTER TABLE engine_codex_thread_bindings ADD COLUMN digest_version INTEGER
    NOT NULL DEFAULT 1 CHECK(digest_version IN (1,2));
CREATE UNIQUE INDEX engine_codex_profile_thread
    ON engine_codex_thread_bindings(digest_version,thread_digest);
