-- A committed clock transition can change a request's projected status
-- without changing the request itself. In particular a reserved response
-- becomes uncertain once the matching withdrawal proof commits.
CREATE TRIGGER engine_change_human_clock
AFTER UPDATE OF revision, observed_ms ON engine_flow030_clock
WHEN (OLD.revision IS NOT NEW.revision OR OLD.observed_ms IS NOT NEW.observed_ms)
  AND EXISTS (SELECT 1 FROM engine_flow030_human_requests
              WHERE system_id=NEW.system_id AND invocation_id=NEW.invocation_id)
BEGIN
    INSERT INTO engine_run_change_input VALUES(NEW.system_id, 'humanChanged', NULL, NULL);
END;

-- An observer may still have a cursor from before the clock was monitored.
-- One invalidation suffices for all requests in its run.
INSERT INTO engine_run_change_input(system_id,kind)
    SELECT DISTINCT r.system_id,'humanChanged'
    FROM engine_flow030_human_requests r JOIN engine_start030_requests s USING(system_id,invocation_id);

-- Opening a private prompt changes the call facts used by the projection
-- before intent or transport settlement is known. Keep prompt details private.
CREATE TRIGGER engine_change_private_call_open AFTER INSERT ON engine_flow030_private_mcp
BEGIN
    INSERT INTO engine_run_change_input
        SELECT system_id, 'call', activation_id, NULL FROM engine_flow030_calls WHERE call_id = NEW.call_id;
END;

INSERT INTO engine_run_change_input(system_id,kind,activation_id)
    SELECT c.system_id, 'call', c.activation_id FROM engine_flow030_calls c
    JOIN engine_flow030_private_mcp p USING(call_id)
    JOIN engine_start030_requests s USING(system_id,invocation_id)
    WHERE p.intent_ms IS NULL;
