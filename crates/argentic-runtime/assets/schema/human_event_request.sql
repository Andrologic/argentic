-- Match openings and receipts to their original request, including tickets
-- still awaiting a clock decision. Historical unreadable envelopes have no key.
CREATE INDEX engine_flow030_human_event_request_v1
    ON engine_flow030_clock_events(system_id, invocation_id, CAST(CASE WHEN json_valid(ticket_json ->> '$.eventJson')
        THEN json_extract(ticket_json ->> '$.eventJson', '$.event.requestId')
    END AS TEXT))
    WHERE CAST(CASE WHEN json_valid(ticket_json ->> '$.eventJson')
        THEN json_extract(ticket_json ->> '$.eventJson', '$.event.requestId')
    END AS TEXT) IS NOT NULL;
