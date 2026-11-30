-- Lists the rules stored values must keep for dipper to read them back: a status it knows, the
-- right length for each byte id, address and hash, and a request for every agreement. There is no
-- rule for an agreement's URL or a subgraph's id, which are text. Migration 20261130000006 adds a
-- check for each rule that the rows already stored keep, and each start lists any that are missing.
-- A migration that adds a status must replace this function, and the check, to widen its rule.
CREATE FUNCTION dipper_stored_value_checks()
    RETURNS TABLE
            (
                tbl  TEXT,
                name TEXT,
                rule TEXT
            )
    LANGUAGE sql
    IMMUTABLE AS
$$
VALUES ('dipper_reg_indexing_requests',
        'dipper_reg_indexing_requests_status_known',
        'status IN (0, 1)'),
       ('dipper_reg_indexing_requests',
        'dipper_reg_indexing_requests_requested_by_20_bytes',
        'octet_length(requested_by) = 20'),
       ('dipper_reg_indexing_requests',
        'dipper_reg_indexing_requests_chain_id_8_bytes',
        'octet_length(deployment_chain_id) = 8'),
       ('dipper_reg_indexing_agreements',
        'dipper_reg_indexing_agreements_status_known',
        'status IN (-1, 1, 3, 4, 5, 6, 7, 8, 9)'),
       ('dipper_reg_indexing_agreements',
        'dipper_reg_indexing_agreements_id_16_bytes',
        'octet_length(id) = 16'),
       ('dipper_reg_indexing_agreements',
        'dipper_reg_indexing_agreements_indexer_id_20_bytes',
        'octet_length(indexer_id) = 20'),
       ('dipper_reg_indexing_agreements',
        'dipper_reg_indexing_agreements_offer_tx_hash_32_bytes',
        'octet_length(offer_tx_hash) = 32'),
       ('dipper_reg_indexing_agreements',
        'dipper_reg_indexing_agreements_terms_version_hash_32_bytes',
        'octet_length(terms_version_hash) = 32'),
       ('dipper_reg_indexing_agreements',
        'dipper_reg_indexing_agreements_has_request',
        'indexing_request_id IS NOT NULL'),
       ('dipper_reg_request_signing_times',
        'dipper_reg_request_signing_times_requested_by_20_bytes',
        'octet_length(requested_by) = 20'),
       ('dipper_reg_request_signing_times',
        'dipper_reg_request_signing_times_chain_id_8_bytes',
        'octet_length(deployment_chain_id) = 8'),
       ('dipper_studio_set_aside_requests',
        'dipper_studio_set_aside_requests_requested_by_20_bytes',
        'octet_length(requested_by) = 20'),
       ('dipper_studio_set_aside_requests',
        'dipper_studio_set_aside_requests_chain_id_8_bytes',
        'octet_length(deployment_chain_id) = 8'),
       ('dipper_chain_listener_state',
        'dipper_chain_listener_state_last_processed_id_16_bytes',
        'octet_length(last_processed_id) = 16'),
       ('dipper_chain_listener_set_aside_changes',
        'dipper_chain_listener_set_aside_agreement_id_16_bytes',
        'octet_length(agreement_id) = 16'),
       ('dipper_indexer_dips_info_missing',
        'dipper_indexer_dips_info_missing_indexer_id_20_bytes',
        'octet_length(indexer_id) = 20')
$$;
