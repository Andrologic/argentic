CREATE TRIGGER engine_flow030_previous_owner_retained
BEFORE DELETE ON engine_flow030_previous_owners
BEGIN SELECT RAISE(ABORT,'retained previous flow owner'); END;
