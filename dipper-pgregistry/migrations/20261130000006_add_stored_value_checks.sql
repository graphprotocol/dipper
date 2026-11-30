-- no-transaction
-- Add each check on stored values, in a transaction of its own, so a busy table can't make it hold
-- locks on the others; one that stays busy fails this start, and the next start runs all of it
-- again. A check that a stored row breaks isn't added, and that is logged at each start: added, it
-- would refuse any later write to that row.
DO
$$
DECLARE
    added RECORD;
BEGIN
    FOR added IN SELECT * FROM dipper_stored_value_checks()
        LOOP
            PERFORM set_config('lock_timeout', '5s', TRUE);
            BEGIN
                EXECUTE format('ALTER TABLE %1$I DROP CONSTRAINT IF EXISTS %2$I, ADD CONSTRAINT %2$I CHECK (%3$s)',
                               added.tbl, added.name, added.rule);
            EXCEPTION
                WHEN check_violation THEN
                    RAISE WARNING 'dipper: rows stored in % break %, so it was not added', added.tbl, added.name;
            END;
            COMMIT;
        END LOOP;
END
$$;
