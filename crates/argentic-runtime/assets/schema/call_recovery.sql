CREATE TABLE IF NOT EXISTS engine_flow030_call_recovery (
       call_id TEXT NOT NULL PRIMARY KEY REFERENCES engine_flow030_calls(call_id),
       executor_json TEXT CHECK(json_valid(executor_json)),
       physical_end TEXT CHECK(physical_end IN ('transportJoined','linuxReaper'))
     )
