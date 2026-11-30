-- Refuse values dipper couldn't read back: a status it doesn't know, an id, address or hash of the
-- wrong length, or an agreement with no request. A migration that adds a status must widen its
-- check. Each check is added first for new writes only, then proven against the rows already
-- stored, so a stored row that breaks one is logged and can't stop dipper from starting.
ALTER TABLE dipper_reg_indexing_requests
    ADD CONSTRAINT dipper_reg_indexing_requests_status_known
        CHECK (status IN (0, 1)) NOT VALID,
    ADD CONSTRAINT dipper_reg_indexing_requests_requested_by_20_bytes
        CHECK (octet_length(requested_by) = 20) NOT VALID,
    ADD CONSTRAINT dipper_reg_indexing_requests_chain_id_8_bytes
        CHECK (octet_length(deployment_chain_id) = 8) NOT VALID;

ALTER TABLE dipper_reg_indexing_agreements
    ADD CONSTRAINT dipper_reg_indexing_agreements_status_known
        CHECK (status IN (-1, 1, 3, 4, 5, 6, 7, 8, 9)) NOT VALID,
    ADD CONSTRAINT dipper_reg_indexing_agreements_id_16_bytes
        CHECK (octet_length(id) = 16) NOT VALID,
    ADD CONSTRAINT dipper_reg_indexing_agreements_indexer_id_20_bytes
        CHECK (octet_length(indexer_id) = 20) NOT VALID,
    ADD CONSTRAINT dipper_reg_indexing_agreements_offer_tx_hash_32_bytes
        CHECK (octet_length(offer_tx_hash) = 32) NOT VALID,
    ADD CONSTRAINT dipper_reg_indexing_agreements_terms_version_hash_32_bytes
        CHECK (octet_length(terms_version_hash) = 32) NOT VALID,
    ADD CONSTRAINT dipper_reg_indexing_agreements_has_request
        CHECK (indexing_request_id IS NOT NULL) NOT VALID;

ALTER TABLE dipper_reg_request_signing_times
    ADD CONSTRAINT dipper_reg_request_signing_times_requested_by_20_bytes
        CHECK (octet_length(requested_by) = 20) NOT VALID,
    ADD CONSTRAINT dipper_reg_request_signing_times_chain_id_8_bytes
        CHECK (octet_length(deployment_chain_id) = 8) NOT VALID;

ALTER TABLE dipper_studio_set_aside_requests
    ADD CONSTRAINT dipper_studio_set_aside_requests_requested_by_20_bytes
        CHECK (octet_length(requested_by) = 20) NOT VALID,
    ADD CONSTRAINT dipper_studio_set_aside_requests_chain_id_8_bytes
        CHECK (octet_length(deployment_chain_id) = 8) NOT VALID;

ALTER TABLE dipper_chain_listener_state
    ADD CONSTRAINT dipper_chain_listener_state_last_processed_id_16_bytes
        CHECK (octet_length(last_processed_id) = 16) NOT VALID;

ALTER TABLE dipper_chain_listener_set_aside_changes
    ADD CONSTRAINT dipper_chain_listener_set_aside_agreement_id_16_bytes
        CHECK (octet_length(agreement_id) = 16) NOT VALID;

ALTER TABLE dipper_indexer_dips_info_missing
    ADD CONSTRAINT dipper_indexer_dips_info_missing_indexer_id_20_bytes
        CHECK (octet_length(indexer_id) = 20) NOT VALID;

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
        LOOP
            BEGIN
                EXECUTE format('ALTER TABLE %s VALIDATE CONSTRAINT %I', unproven.tbl, unproven.conname);
            EXCEPTION
                WHEN check_violation THEN
                    RAISE WARNING 'dipper: rows stored in % break %, which now holds for new writes only',
                        unproven.tbl, unproven.conname;
            END;
        END LOOP;
END
$$;
