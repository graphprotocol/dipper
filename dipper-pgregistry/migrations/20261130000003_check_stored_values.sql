-- no-transaction
-- Refuse values dipper couldn't read back: a status it doesn't know, an id, address or hash of the
-- wrong length, or an agreement with no request. A migration that adds a status must widen its
-- check. A later migration proves each check against the rows already stored.
--
-- Each table has a transaction of its own, so a busy one can't make it hold locks on the others.
-- One that stays busy fails this start, and the next start runs all of it again.
BEGIN;
SET LOCAL lock_timeout = '5s';
ALTER TABLE dipper_reg_indexing_requests
    DROP CONSTRAINT IF EXISTS dipper_reg_indexing_requests_status_known,
    ADD CONSTRAINT dipper_reg_indexing_requests_status_known
        CHECK (status IN (0, 1)) NOT VALID,
    DROP CONSTRAINT IF EXISTS dipper_reg_indexing_requests_requested_by_20_bytes,
    ADD CONSTRAINT dipper_reg_indexing_requests_requested_by_20_bytes
        CHECK (octet_length(requested_by) = 20) NOT VALID,
    DROP CONSTRAINT IF EXISTS dipper_reg_indexing_requests_chain_id_8_bytes,
    ADD CONSTRAINT dipper_reg_indexing_requests_chain_id_8_bytes
        CHECK (octet_length(deployment_chain_id) = 8) NOT VALID;
COMMIT;

BEGIN;
SET LOCAL lock_timeout = '5s';
ALTER TABLE dipper_reg_indexing_agreements
    DROP CONSTRAINT IF EXISTS dipper_reg_indexing_agreements_status_known,
    ADD CONSTRAINT dipper_reg_indexing_agreements_status_known
        CHECK (status IN (-1, 1, 3, 4, 5, 6, 7, 8, 9)) NOT VALID,
    DROP CONSTRAINT IF EXISTS dipper_reg_indexing_agreements_id_16_bytes,
    ADD CONSTRAINT dipper_reg_indexing_agreements_id_16_bytes
        CHECK (octet_length(id) = 16) NOT VALID,
    DROP CONSTRAINT IF EXISTS dipper_reg_indexing_agreements_indexer_id_20_bytes,
    ADD CONSTRAINT dipper_reg_indexing_agreements_indexer_id_20_bytes
        CHECK (octet_length(indexer_id) = 20) NOT VALID,
    DROP CONSTRAINT IF EXISTS dipper_reg_indexing_agreements_offer_tx_hash_32_bytes,
    ADD CONSTRAINT dipper_reg_indexing_agreements_offer_tx_hash_32_bytes
        CHECK (octet_length(offer_tx_hash) = 32) NOT VALID,
    DROP CONSTRAINT IF EXISTS dipper_reg_indexing_agreements_terms_version_hash_32_bytes,
    ADD CONSTRAINT dipper_reg_indexing_agreements_terms_version_hash_32_bytes
        CHECK (octet_length(terms_version_hash) = 32) NOT VALID,
    DROP CONSTRAINT IF EXISTS dipper_reg_indexing_agreements_has_request,
    ADD CONSTRAINT dipper_reg_indexing_agreements_has_request
        CHECK (indexing_request_id IS NOT NULL) NOT VALID;
COMMIT;

BEGIN;
SET LOCAL lock_timeout = '5s';
ALTER TABLE dipper_reg_request_signing_times
    DROP CONSTRAINT IF EXISTS dipper_reg_request_signing_times_requested_by_20_bytes,
    ADD CONSTRAINT dipper_reg_request_signing_times_requested_by_20_bytes
        CHECK (octet_length(requested_by) = 20) NOT VALID,
    DROP CONSTRAINT IF EXISTS dipper_reg_request_signing_times_chain_id_8_bytes,
    ADD CONSTRAINT dipper_reg_request_signing_times_chain_id_8_bytes
        CHECK (octet_length(deployment_chain_id) = 8) NOT VALID;
COMMIT;

BEGIN;
SET LOCAL lock_timeout = '5s';
ALTER TABLE dipper_studio_set_aside_requests
    DROP CONSTRAINT IF EXISTS dipper_studio_set_aside_requests_requested_by_20_bytes,
    ADD CONSTRAINT dipper_studio_set_aside_requests_requested_by_20_bytes
        CHECK (octet_length(requested_by) = 20) NOT VALID,
    DROP CONSTRAINT IF EXISTS dipper_studio_set_aside_requests_chain_id_8_bytes,
    ADD CONSTRAINT dipper_studio_set_aside_requests_chain_id_8_bytes
        CHECK (octet_length(deployment_chain_id) = 8) NOT VALID;
COMMIT;

BEGIN;
SET LOCAL lock_timeout = '5s';
ALTER TABLE dipper_chain_listener_state
    DROP CONSTRAINT IF EXISTS dipper_chain_listener_state_last_processed_id_16_bytes,
    ADD CONSTRAINT dipper_chain_listener_state_last_processed_id_16_bytes
        CHECK (octet_length(last_processed_id) = 16) NOT VALID;
COMMIT;

BEGIN;
SET LOCAL lock_timeout = '5s';
ALTER TABLE dipper_chain_listener_set_aside_changes
    DROP CONSTRAINT IF EXISTS dipper_chain_listener_set_aside_agreement_id_16_bytes,
    ADD CONSTRAINT dipper_chain_listener_set_aside_agreement_id_16_bytes
        CHECK (octet_length(agreement_id) = 16) NOT VALID;
COMMIT;

BEGIN;
SET LOCAL lock_timeout = '5s';
ALTER TABLE dipper_indexer_dips_info_missing
    DROP CONSTRAINT IF EXISTS dipper_indexer_dips_info_missing_indexer_id_20_bytes,
    ADD CONSTRAINT dipper_indexer_dips_info_missing_indexer_id_20_bytes
        CHECK (octet_length(indexer_id) = 20) NOT VALID;
COMMIT;
