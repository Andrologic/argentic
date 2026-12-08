CREATE TABLE IF NOT EXISTS engine_flow030_stop_resolutions (
       system_id TEXT NOT NULL PRIMARY KEY, invocation_id TEXT NOT NULL,
       stop_request_id TEXT NOT NULL REFERENCES engine_flow030_system_stop_requests(request_id),
       resolution_json TEXT NOT NULL CHECK(json_valid(resolution_json)),
       FOREIGN KEY(system_id,invocation_id) REFERENCES engine_flow030_runs(system_id,invocation_id)
     )
