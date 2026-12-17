CREATE TABLE IF NOT EXISTS engine_flow030_private_mcp (
    call_id TEXT PRIMARY KEY NOT NULL REFERENCES engine_flow030_calls(call_id),
    request_json TEXT NOT NULL CHECK(json_valid(request_json)),
    opened_ms INTEGER NOT NULL,
    prompt_state TEXT NOT NULL CHECK(prompt_state IN (
        'checking','awaiting','vault','supplied','declined','expired','revoked','unavailable','interrupted'
    )),
    closed_ms INTEGER,
    intent_ms INTEGER,
    result TEXT CHECK(result IN ('passed','failed')),
    result_ms INTEGER
)
