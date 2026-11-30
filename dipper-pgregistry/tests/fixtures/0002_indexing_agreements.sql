-- Test data for reading agreements: 1 open request with 11 agreements under it. Together they have
-- every status dipper writes, and 1 it doesn't know, which must be read as unknown.

-- Insert an indexing request
INSERT INTO dipper_reg_indexing_requests (id,
                                          created_at,
                                          updated_at,
                                          status,
                                          requested_by,
                                          deployment_id,
                                          deployment_chain_id,
                                          num_candidates)
VALUES ('019300ce-4751-780e-b58c-bf696b67eb23'::uuid,
        timezone('UTC', now()),
        timezone('UTC', now()),
        0, -- IndexingRequestStatus::Open
        '\x442a24985444cdc6a4db9503d354918d27b5ea97'::bytea,
        'QmUzRg2HHMpbgf6Q4VHKNDbtBEJnyp5JWCh2gUX9AV6jXv',
        '\x000000000000a4b1'::bytea, -- arbitrum-one (chain_id: 42161)
        3);

-- Insert multiple indexing agreements
-- Indexing agreement #1: CREATED
INSERT INTO dipper_reg_indexing_agreements (id,
                                            nonce_uuid,
                                            created_at,
                                            updated_at,
                                            status,
                                            indexing_request_id,
                                            deployment_id,
                                            indexer_id,
                                            indexer_url,
                                            terms)
VALUES ('\x00000000000000000000000000000001'::bytea,
        '019300d4-65e3-7d2d-8736-7ba90cee9b69'::uuid,
        timezone('UTC', now()),
        timezone('UTC', now()),
        -1, -- IndexingAgreementStatus::Created
        '019300ce-4751-780e-b58c-bf696b67eb23'::uuid,
        'QmUzRg2HHMpbgf6Q4VHKNDbtBEJnyp5JWCh2gUX9AV6jXv',
        '\xc509d8fdd5bd42d4915167b49375cc5680c3c604'::bytea,
        'https://qyxrksoqsm.com/yrmgcijervj',
        '{
            "payer": "0x442a24985444cdc6a4db9503d354918d27b5ea97",
            "service_provider": "0xc509d8fdd5bd42d4915167b49375cc5680c3c604",
            "data_service": "0x442a24985444cdc6a4db9503d354918d27b5ea97",
            "deadline": 1700000300,
            "ends_at": 1700086400,
            "max_initial_tokens": "4096",
            "max_ongoing_tokens_per_second": "1",
            "min_seconds_per_collection": 86400,
            "max_seconds_per_collection": 2419200,
            "metadata": {
                "tokens_per_second": "1",
                "tokens_per_entity_per_second": "1",
                "subgraph_deployment_id": "QmUzRg2HHMpbgf6Q4VHKNDbtBEJnyp5JWCh2gUX9AV6jXv",
                "protocol_network": 42161,
                "chain_id": 42161
            }
        }'::json);

-- Indexing agreement #2: UNRESPONSIVE
INSERT INTO dipper_reg_indexing_agreements (id,
                                            nonce_uuid,
                                            created_at,
                                            updated_at,
                                            status,
                                            indexing_request_id,
                                            deployment_id,
                                            indexer_id,
                                            indexer_url,
                                            terms)
VALUES ('\x00000000000000000000000000000002'::bytea,
        '019300db-ffea-7e1f-95f2-2561bcfeecf3'::uuid,
        timezone('UTC', now()),
        timezone('UTC', now()),
        1, -- IndexingAgreementStatus::Unresponsive
        '019300ce-4751-780e-b58c-bf696b67eb23'::uuid,
        'QmUzRg2HHMpbgf6Q4VHKNDbtBEJnyp5JWCh2gUX9AV6jXv',
        '\xc509d8fdd5bd42d4915167b49375cc5680c3c604'::bytea,
        'https://qyxrksoqsm.com/yrmgcijervj',
        '{
            "payer": "0x442a24985444cdc6a4db9503d354918d27b5ea97",
            "service_provider": "0xc509d8fdd5bd42d4915167b49375cc5680c3c604",
            "data_service": "0x442a24985444cdc6a4db9503d354918d27b5ea97",
            "deadline": 1700000300,
            "ends_at": 1700086400,
            "max_initial_tokens": "4096",
            "max_ongoing_tokens_per_second": "1",
            "min_seconds_per_collection": 86400,
            "max_seconds_per_collection": 2419200,
            "metadata": {
                "tokens_per_second": "1",
                "tokens_per_entity_per_second": "1",
                "subgraph_deployment_id": "QmUzRg2HHMpbgf6Q4VHKNDbtBEJnyp5JWCh2gUX9AV6jXv",
                "protocol_network": 42161,
                "chain_id": 42161
            }
        }'::json);

-- Indexing agreement #3: ACCEPTED_ON_CHAIN (different indexer to comply with unique constraint)
INSERT INTO dipper_reg_indexing_agreements (id,
                                            nonce_uuid,
                                            created_at,
                                            updated_at,
                                            status,
                                            indexing_request_id,
                                            deployment_id,
                                            indexer_id,
                                            indexer_url,
                                            terms)
VALUES ('\x00000000000000000000000000000003'::bytea,
        '019300e1-0c52-72b0-ae96-5eed9a9bd77a'::uuid,
        timezone('UTC', now()),
        timezone('UTC', now()),
        6, -- IndexingAgreementStatus::AcceptedOnChain
        '019300ce-4751-780e-b58c-bf696b67eb23'::uuid,
        'QmUzRg2HHMpbgf6Q4VHKNDbtBEJnyp5JWCh2gUX9AV6jXv',
        '\xd609e9fdd6ce53e5a26278c50486dd6791d4d705'::bytea,
        'https://indexer2.example.com/graphql',
        '{
            "payer": "0x442a24985444cdc6a4db9503d354918d27b5ea97",
            "service_provider": "0xd609e9fdd6ce53e5a26278c50486dd6791d4d705",
            "data_service": "0x442a24985444cdc6a4db9503d354918d27b5ea97",
            "deadline": 1700000300,
            "ends_at": 1700086400,
            "max_initial_tokens": "4096",
            "max_ongoing_tokens_per_second": "1",
            "min_seconds_per_collection": 86400,
            "max_seconds_per_collection": 2419200,
            "metadata": {
                "tokens_per_second": "1",
                "tokens_per_entity_per_second": "1",
                "subgraph_deployment_id": "QmUzRg2HHMpbgf6Q4VHKNDbtBEJnyp5JWCh2gUX9AV6jXv",
                "protocol_network": 42161,
                "chain_id": 42161
            }
        }'::json);

-- Indexing agreement #4: CANCELED_BY_INDEXER
INSERT INTO dipper_reg_indexing_agreements (id,
                                            nonce_uuid,
                                            created_at,
                                            updated_at,
                                            status,
                                            indexing_request_id,
                                            deployment_id,
                                            indexer_id,
                                            indexer_url,
                                            terms)
VALUES ('\x00000000000000000000000000000004'::bytea,
        '019300e1-4527-7dd5-a3af-07c84c929cc2'::uuid,
        timezone('UTC', now()),
        timezone('UTC', now()),
        4, -- IndexingAgreementStatus::CanceledByIndexer
        '019300ce-4751-780e-b58c-bf696b67eb23'::uuid,
        'QmUzRg2HHMpbgf6Q4VHKNDbtBEJnyp5JWCh2gUX9AV6jXv',
        '\xc509d8fdd5bd42d4915167b49375cc5680c3c604'::bytea,
        'https://qyxrksoqsm.com/yrmgcijervj',
        '{
            "payer": "0x442a24985444cdc6a4db9503d354918d27b5ea97",
            "service_provider": "0xc509d8fdd5bd42d4915167b49375cc5680c3c604",
            "data_service": "0x442a24985444cdc6a4db9503d354918d27b5ea97",
            "deadline": 1700000300,
            "ends_at": 1700086400,
            "max_initial_tokens": "4096",
            "max_ongoing_tokens_per_second": "1",
            "min_seconds_per_collection": 86400,
            "max_seconds_per_collection": 2419200,
            "metadata": {
                "tokens_per_second": "1",
                "tokens_per_entity_per_second": "1",
                "subgraph_deployment_id": "QmUzRg2HHMpbgf6Q4VHKNDbtBEJnyp5JWCh2gUX9AV6jXv",
                "protocol_network": 42161,
                "chain_id": 42161
            }
        }'::json);

-- Indexing agreement #5: CANCELED_BY_INDEXER
INSERT INTO dipper_reg_indexing_agreements (id,
                                            nonce_uuid,
                                            created_at,
                                            updated_at,
                                            status,
                                            indexing_request_id,
                                            deployment_id,
                                            indexer_id,
                                            indexer_url,
                                            terms)
VALUES ('\x00000000000000000000000000000005'::bytea,
        '019300e1-6568-751d-b006-420bb5dc1b9e'::uuid,
        timezone('UTC', now()),
        timezone('UTC', now()),
        4, -- IndexingAgreementStatus::CanceledByIndexer
        '019300ce-4751-780e-b58c-bf696b67eb23'::uuid,
        'QmUzRg2HHMpbgf6Q4VHKNDbtBEJnyp5JWCh2gUX9AV6jXv',
        '\xc509d8fdd5bd42d4915167b49375cc5680c3c604'::bytea,
        'https://qyxrksoqsm.com/yrmgcijervj',
        '{
            "payer": "0x442a24985444cdc6a4db9503d354918d27b5ea97",
            "service_provider": "0xc509d8fdd5bd42d4915167b49375cc5680c3c604",
            "data_service": "0x442a24985444cdc6a4db9503d354918d27b5ea97",
            "deadline": 1700000300,
            "ends_at": 1700086400,
            "max_initial_tokens": "4096",
            "max_ongoing_tokens_per_second": "1",
            "min_seconds_per_collection": 86400,
            "max_seconds_per_collection": 2419200,
            "metadata": {
                "tokens_per_second": "1",
                "tokens_per_entity_per_second": "1",
                "subgraph_deployment_id": "QmUzRg2HHMpbgf6Q4VHKNDbtBEJnyp5JWCh2gUX9AV6jXv",
                "protocol_network": 42161,
                "chain_id": 42161
            }
        }'::json);

-- Indexing agreement #6: EXPIRED
INSERT INTO dipper_reg_indexing_agreements (id,
                                            nonce_uuid,
                                            created_at,
                                            updated_at,
                                            status,
                                            indexing_request_id,
                                            deployment_id,
                                            indexer_id,
                                            indexer_url,
                                            terms)
VALUES ('\x00000000000000000000000000000006'::bytea,
        '019300e1-9458-7f60-a9d6-39921e0647d9'::uuid,
        timezone('UTC', now()),
        timezone('UTC', now()),
        5, -- IndexingAgreementStatus::Expired
        '019300ce-4751-780e-b58c-bf696b67eb23'::uuid,
        'QmUzRg2HHMpbgf6Q4VHKNDbtBEJnyp5JWCh2gUX9AV6jXv',
        '\xc509d8fdd5bd42d4915167b49375cc5680c3c604'::bytea,
        'https://qyxrksoqsm.com/yrmgcijervj',
        '{
            "payer": "0x442a24985444cdc6a4db9503d354918d27b5ea97",
            "service_provider": "0xc509d8fdd5bd42d4915167b49375cc5680c3c604",
            "data_service": "0x442a24985444cdc6a4db9503d354918d27b5ea97",
            "deadline": 1700000300,
            "ends_at": 1700086400,
            "max_initial_tokens": "4096",
            "max_ongoing_tokens_per_second": "1",
            "min_seconds_per_collection": 86400,
            "max_seconds_per_collection": 2419200,
            "metadata": {
                "tokens_per_second": "1",
                "tokens_per_entity_per_second": "1",
                "subgraph_deployment_id": "QmUzRg2HHMpbgf6Q4VHKNDbtBEJnyp5JWCh2gUX9AV6jXv",
                "protocol_network": 42161,
                "chain_id": 42161
            }
        }'::json);

-- Indexing agreement #7: Random state (should map to UNKNOWN), as a newer release whose migrations
-- widened the check could have stored
DO
$do$
DECLARE
    known TEXT := (SELECT pg_get_constraintdef(oid) FROM pg_constraint WHERE conname = 'dipper_reg_indexing_agreements_status_known');
BEGIN
ALTER TABLE dipper_reg_indexing_agreements DROP CONSTRAINT dipper_reg_indexing_agreements_status_known;
INSERT INTO dipper_reg_indexing_agreements (id,
                                            nonce_uuid,
                                            created_at,
                                            updated_at,
                                            status,
                                            indexing_request_id,
                                            deployment_id,
                                            indexer_id,
                                            indexer_url,
                                            terms)
VALUES ('\x00000000000000000000000000000007'::bytea,
        '019300e5-ce09-77b8-a7cd-ae9d0d347a8f'::uuid,
        timezone('UTC', now()),
        timezone('UTC', now()),
        666, -- IndexingAgreementStatus::Unknown
        '019300ce-4751-780e-b58c-bf696b67eb23'::uuid,
        'QmUzRg2HHMpbgf6Q4VHKNDbtBEJnyp5JWCh2gUX9AV6jXv',
        '\xc509d8fdd5bd42d4915167b49375cc5680c3c604'::bytea,
        'https://qyxrksoqsm.com/yrmgcijervj',
        '{
            "payer": "0x442a24985444cdc6a4db9503d354918d27b5ea97",
            "service_provider": "0xc509d8fdd5bd42d4915167b49375cc5680c3c604",
            "data_service": "0x442a24985444cdc6a4db9503d354918d27b5ea97",
            "deadline": 1700000300,
            "ends_at": 1700086400,
            "max_initial_tokens": "4096",
            "max_ongoing_tokens_per_second": "1",
            "min_seconds_per_collection": 86400,
            "max_seconds_per_collection": 2419200,
            "metadata": {
                "tokens_per_second": "1",
                "tokens_per_entity_per_second": "1",
                "subgraph_deployment_id": "QmUzRg2HHMpbgf6Q4VHKNDbtBEJnyp5JWCh2gUX9AV6jXv",
                "protocol_network": 42161,
                "chain_id": 42161
            }
        }'::json);
EXECUTE format('ALTER TABLE dipper_reg_indexing_agreements ADD CONSTRAINT dipper_reg_indexing_agreements_status_known %s NOT VALID', known);
END
$do$;

-- Indexing agreement #8: CANCELED_BY_REQUESTER
INSERT INTO dipper_reg_indexing_agreements (id,
                                            nonce_uuid,
                                            created_at,
                                            updated_at,
                                            status,
                                            indexing_request_id,
                                            deployment_id,
                                            indexer_id,
                                            indexer_url,
                                            terms)
VALUES ('\x00000000000000000000000000000008'::bytea,
        '019300e6-1b04-7c1e-9d25-0f6b7a3c8d08'::uuid,
        timezone('UTC', now()),
        timezone('UTC', now()),
        3, -- IndexingAgreementStatus::CanceledByRequester
        '019300ce-4751-780e-b58c-bf696b67eb23'::uuid,
        'QmUzRg2HHMpbgf6Q4VHKNDbtBEJnyp5JWCh2gUX9AV6jXv',
        '\xc509d8fdd5bd42d4915167b49375cc5680c3c604'::bytea,
        'https://qyxrksoqsm.com/yrmgcijervj',
        '{
            "payer": "0x442a24985444cdc6a4db9503d354918d27b5ea97",
            "service_provider": "0xc509d8fdd5bd42d4915167b49375cc5680c3c604",
            "data_service": "0x442a24985444cdc6a4db9503d354918d27b5ea97",
            "deadline": 1700000300,
            "ends_at": 1700086400,
            "max_initial_tokens": "4096",
            "max_ongoing_tokens_per_second": "1",
            "min_seconds_per_collection": 86400,
            "max_seconds_per_collection": 2419200,
            "metadata": {
                "tokens_per_second": "1",
                "tokens_per_entity_per_second": "1",
                "subgraph_deployment_id": "QmUzRg2HHMpbgf6Q4VHKNDbtBEJnyp5JWCh2gUX9AV6jXv",
                "protocol_network": 42161,
                "chain_id": 42161
            }
        }'::json);

-- Indexing agreement #9: REJECTED
INSERT INTO dipper_reg_indexing_agreements (id,
                                            nonce_uuid,
                                            created_at,
                                            updated_at,
                                            status,
                                            indexing_request_id,
                                            deployment_id,
                                            indexer_id,
                                            indexer_url,
                                            terms)
VALUES ('\x00000000000000000000000000000009'::bytea,
        '019300e6-2c15-7d2f-8e36-1a7c8b4d9e09'::uuid,
        timezone('UTC', now()),
        timezone('UTC', now()),
        7, -- IndexingAgreementStatus::Rejected
        '019300ce-4751-780e-b58c-bf696b67eb23'::uuid,
        'QmUzRg2HHMpbgf6Q4VHKNDbtBEJnyp5JWCh2gUX9AV6jXv',
        '\xc509d8fdd5bd42d4915167b49375cc5680c3c604'::bytea,
        'https://qyxrksoqsm.com/yrmgcijervj',
        '{
            "payer": "0x442a24985444cdc6a4db9503d354918d27b5ea97",
            "service_provider": "0xc509d8fdd5bd42d4915167b49375cc5680c3c604",
            "data_service": "0x442a24985444cdc6a4db9503d354918d27b5ea97",
            "deadline": 1700000300,
            "ends_at": 1700086400,
            "max_initial_tokens": "4096",
            "max_ongoing_tokens_per_second": "1",
            "min_seconds_per_collection": 86400,
            "max_seconds_per_collection": 2419200,
            "metadata": {
                "tokens_per_second": "1",
                "tokens_per_entity_per_second": "1",
                "subgraph_deployment_id": "QmUzRg2HHMpbgf6Q4VHKNDbtBEJnyp5JWCh2gUX9AV6jXv",
                "protocol_network": 42161,
                "chain_id": 42161
            }
        }'::json);

-- Indexing agreement #10: ABANDONED_BY_INDEXER
INSERT INTO dipper_reg_indexing_agreements (id,
                                            nonce_uuid,
                                            created_at,
                                            updated_at,
                                            status,
                                            indexing_request_id,
                                            deployment_id,
                                            indexer_id,
                                            indexer_url,
                                            terms)
VALUES ('\x0000000000000000000000000000000a'::bytea,
        '019300e6-3d26-7e30-9f47-2b8d9c5eaf0a'::uuid,
        timezone('UTC', now()),
        timezone('UTC', now()),
        8, -- IndexingAgreementStatus::AbandonedByIndexer
        '019300ce-4751-780e-b58c-bf696b67eb23'::uuid,
        'QmUzRg2HHMpbgf6Q4VHKNDbtBEJnyp5JWCh2gUX9AV6jXv',
        '\xc509d8fdd5bd42d4915167b49375cc5680c3c604'::bytea,
        'https://qyxrksoqsm.com/yrmgcijervj',
        '{
            "payer": "0x442a24985444cdc6a4db9503d354918d27b5ea97",
            "service_provider": "0xc509d8fdd5bd42d4915167b49375cc5680c3c604",
            "data_service": "0x442a24985444cdc6a4db9503d354918d27b5ea97",
            "deadline": 1700000300,
            "ends_at": 1700086400,
            "max_initial_tokens": "4096",
            "max_ongoing_tokens_per_second": "1",
            "min_seconds_per_collection": 86400,
            "max_seconds_per_collection": 2419200,
            "metadata": {
                "tokens_per_second": "1",
                "tokens_per_entity_per_second": "1",
                "subgraph_deployment_id": "QmUzRg2HHMpbgf6Q4VHKNDbtBEJnyp5JWCh2gUX9AV6jXv",
                "protocol_network": 42161,
                "chain_id": 42161
            }
        }'::json);

-- Indexing agreement #11: CANCELLING
INSERT INTO dipper_reg_indexing_agreements (id,
                                            nonce_uuid,
                                            created_at,
                                            updated_at,
                                            status,
                                            indexing_request_id,
                                            deployment_id,
                                            indexer_id,
                                            indexer_url,
                                            terms)
VALUES ('\x0000000000000000000000000000000b'::bytea,
        '019300e6-4e37-7f41-8a58-3c9ead6fb00b'::uuid,
        timezone('UTC', now()),
        timezone('UTC', now()),
        9, -- IndexingAgreementStatus::Cancelling
        '019300ce-4751-780e-b58c-bf696b67eb23'::uuid,
        'QmUzRg2HHMpbgf6Q4VHKNDbtBEJnyp5JWCh2gUX9AV6jXv',
        '\xc509d8fdd5bd42d4915167b49375cc5680c3c604'::bytea,
        'https://qyxrksoqsm.com/yrmgcijervj',
        '{
            "payer": "0x442a24985444cdc6a4db9503d354918d27b5ea97",
            "service_provider": "0xc509d8fdd5bd42d4915167b49375cc5680c3c604",
            "data_service": "0x442a24985444cdc6a4db9503d354918d27b5ea97",
            "deadline": 1700000300,
            "ends_at": 1700086400,
            "max_initial_tokens": "4096",
            "max_ongoing_tokens_per_second": "1",
            "min_seconds_per_collection": 86400,
            "max_seconds_per_collection": 2419200,
            "metadata": {
                "tokens_per_second": "1",
                "tokens_per_entity_per_second": "1",
                "subgraph_deployment_id": "QmUzRg2HHMpbgf6Q4VHKNDbtBEJnyp5JWCh2gUX9AV6jXv",
                "protocol_network": 42161,
                "chain_id": 42161
            }
        }'::json);
