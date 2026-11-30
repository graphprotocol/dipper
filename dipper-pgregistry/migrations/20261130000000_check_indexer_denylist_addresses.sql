-- Stops a mistyped address from breaking the denylist, the indexers dipper must not pick. Dipper
-- reads that list all at once, so 1 row that isn't a 20-byte address failed every read of it, and
-- every reassessment with it. Removes such rows and refuses new ones. Has both procedures say what
-- is wrong with an address, deny_indexer read an end without a time zone as UTC, and undeny_indexer
-- say so when there is no denial to remove.

SET LOCAL lock_timeout = '5s'; -- a busy table fails this start, rather than hang it

-- A row of another length names no indexer, so dropping it lifts no denial. Each is logged.
DO
$$
DECLARE
    dropped RECORD;
BEGIN
    FOR dropped IN DELETE FROM dipper_indexer_denylist
                   WHERE octet_length(indexer_id) <> 20
                   RETURNING indexer_id, reason, created_by, created_at, expires_at
        LOOP
            RAISE WARNING 'dipper: dropped a denylist row that names no indexer: %, reason %, by %, from % until %',
                dropped.indexer_id, dropped.reason, dropped.created_by, dropped.created_at,
                dropped.expires_at;
        END LOOP;
END
$$;

ALTER TABLE dipper_indexer_denylist
    ADD CONSTRAINT dipper_indexer_denylist_indexer_id_20_bytes
        CHECK (octet_length(indexer_id) = 20);

-- The bytes of an indexer's address given as 40 hex characters, with or without 0x before them.
CREATE FUNCTION dipper_indexer_address(address TEXT) RETURNS BYTEA
    LANGUAGE plpgsql
    IMMUTABLE AS
$$
BEGIN
    IF address IS NULL OR address !~ '^(0x)?[0-9a-fA-F]{40}$' THEN
        RAISE EXCEPTION 'dipper: not an indexer address: %', coalesce(quote_literal(address), 'NULL')
            USING ERRCODE = 'invalid_parameter_value',
                HINT = 'Give its 40 hex characters, with or without 0x before them.';
    END IF;
    RETURN decode(right(address, 40), 'hex');
END
$$;

-- Add an indexer to the denylist, or replace its denial.
-- Usage: CALL deny_indexer('0x1234...', 'reason', 'admin@example.com', '30 days');
--        CALL deny_indexer('0x1234...', 'reason', 'admin@example.com', '3000-01-01');
CREATE OR REPLACE PROCEDURE deny_indexer(
    address TEXT,
    reason TEXT,
    created_by TEXT,
    expires_in TEXT -- interval like '30 days' or timestamp like '3000-01-01', in UTC
)
    LANGUAGE plpgsql
    SET timezone = 'UTC' AS
$$
DECLARE
    indexer_bytes BYTEA := dipper_indexer_address(address);
    lasts         INTERVAL;
    expiry        TIMESTAMPTZ;
BEGIN
    -- Try the expiry as an interval first, then as a timestamp. Read as an interval, a date is
    -- either badly written or, in December, out of range: '2026-12-31' is 2026 years, 12 months.
    BEGIN
        lasts := expires_in::interval;
    EXCEPTION
        WHEN invalid_datetime_format OR interval_field_overflow THEN
            expiry := expires_in::timestamptz;
    END;
    IF lasts IS NOT NULL THEN
        expiry := now() + lasts;
    END IF;

    INSERT INTO dipper_indexer_denylist (indexer_id, reason, created_by, expires_at)
    VALUES (indexer_bytes, reason, created_by, expiry)
    ON CONFLICT (indexer_id) DO UPDATE SET reason     = EXCLUDED.reason,
                                           created_by = EXCLUDED.created_by,
                                           expires_at = EXCLUDED.expires_at,
                                           updated_at = now();
END
$$;

-- Remove an indexer from the denylist.
-- Usage: CALL undeny_indexer('0x1234...');
CREATE OR REPLACE PROCEDURE undeny_indexer(address TEXT)
    LANGUAGE plpgsql AS
$$
BEGIN
    DELETE FROM dipper_indexer_denylist WHERE indexer_id = dipper_indexer_address(address);
    IF NOT FOUND THEN
        RAISE EXCEPTION 'dipper: indexer % is not on the denylist', address
            USING ERRCODE = 'no_data_found';
    END IF;
END
$$;
