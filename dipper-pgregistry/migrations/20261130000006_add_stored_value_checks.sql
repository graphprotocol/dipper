-- no-transaction
-- Adds the checks that dipper_stored_value_checks() lists, so the database refuses values dipper
-- couldn't read back. A check that a stored row breaks isn't added, since it would refuse any later
-- write to that row; that is logged here and at each start.
--
-- Each check has a transaction of its own, so a busy table can't make it hold locks on the others.
-- One that stays busy fails this start, and the next start runs all of it again.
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
