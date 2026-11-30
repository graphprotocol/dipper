-- no-transaction
-- Prove the checks on stored values against the rows stored before them. A row that breaks one
-- could no longer be changed at all, so such a check is taken off again, and logged, rather than
-- fail dipper's later writes to that row. Each check has a transaction of its own.
DO
$$
DECLARE
    unproven RECORD;
BEGIN
    FOR unproven IN SELECT c.conrelid::regclass AS tbl, c.conname
                    FROM pg_constraint c
                             JOIN pg_namespace s ON s.oid = c.connamespace
                    WHERE s.nspname = current_schema()
                      AND c.contype = 'c'
                      AND NOT c.convalidated
                      AND c.conname ~ '^dipper_.*_(known|bytes|has_request)$'
        LOOP
            PERFORM set_config('lock_timeout', '5s', TRUE);
            BEGIN
                EXECUTE format('ALTER TABLE %s VALIDATE CONSTRAINT %I', unproven.tbl, unproven.conname);
            EXCEPTION
                WHEN check_violation THEN
                    EXECUTE format('ALTER TABLE %s DROP CONSTRAINT %I', unproven.tbl, unproven.conname);
                    RAISE WARNING 'dipper: rows stored in % break %, so it was taken off: correct them, then add it again',
                        unproven.tbl, unproven.conname;
            END;
            COMMIT;
        END LOOP;
END
$$;
