-- no-transaction
-- Makes the times that the database fills in by itself right in any session's time zone. They
-- defaulted to timezone('UTC', now()), the UTC clock reading without its zone, so a session in
-- another zone, as an operator's can be, stored a time that was off by that zone's offset. now() is
-- the same moment in every session.
--
-- Each table has a transaction of its own, so a busy one can't make it hold locks on the others.
-- One that stays busy fails this start, and the next start runs all of it again.
BEGIN;
SET LOCAL lock_timeout = '5s';
ALTER TABLE dipper_indexer_denylist
    ALTER COLUMN created_at SET DEFAULT now(),
    ALTER COLUMN updated_at SET DEFAULT now();
COMMIT;

BEGIN;
SET LOCAL lock_timeout = '5s';
ALTER TABLE dipper_chain_listener_state
    ALTER COLUMN created_at SET DEFAULT now(),
    ALTER COLUMN updated_at SET DEFAULT now();
COMMIT;

BEGIN;
SET LOCAL lock_timeout = '5s';
ALTER TABLE dipper_kafka_consumer_offsets
    ALTER COLUMN created_at SET DEFAULT now(),
    ALTER COLUMN updated_at SET DEFAULT now();
COMMIT;

BEGIN;
SET LOCAL lock_timeout = '5s';
ALTER TABLE dipper_indexer_dips_info_missing
    ALTER COLUMN updated_at SET DEFAULT now();
COMMIT;

BEGIN;
SET LOCAL lock_timeout = '5s';
ALTER TABLE dipper_chain_listener_set_aside_changes
    ALTER COLUMN set_aside_at SET DEFAULT now();
COMMIT;
