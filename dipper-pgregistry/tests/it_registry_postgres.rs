#![cfg(feature = "fake")]

use std::{
    collections::{HashMap, HashSet},
    time::Duration,
};

use dipper_core::ids::{IndexingAgreementId, IndexingRequestId};
use dipper_pgregistry::{
    CancelKind, EndCorrection, Error, IndexingAgreementStatus, IndexingAgreementTerms,
    IndexingRequestStatus, NewAgreementParams, PgRegistry, Reconciliation, ReconciliationAudit,
    ReconciliationItem, RecordedEnd, SetAsideChange, SetAsideRequest, WithheldIndexers,
    writer_fence,
};
use fake::{Fake, Faker};
use pgtemp::{PgTempDB, PgTempDBBuilder};
use sqlx::{
    ConnectOptions as _, Executor as _, Pool, Postgres,
    postgres::{PgConnectOptions, PgPoolOptions},
};
use thegraph_core::{
    DeploymentId, IndexerId,
    alloy::primitives::{ChainId, address},
    deployment_id,
    fake_impl::alloy::Alloy as FakeAlloy,
    indexer_id,
};
use url::Url;
use uuid::uuid;

/// A temporary Postgres for a test, reached through its Unix socket only: pgtemp picks a free TCP
/// port before starting Postgres on it, and in a parallel run another process can take the port in
/// between, leaving the test waiting on a server that never started.
fn temp_postgres() -> (PgTempDB, PgConnectOptions) {
    let temp_db = PgTempDBBuilder::new()
        .with_config_param("listen_addresses", "")
        .start();
    let options = PgConnectOptions::new()
        .socket(temp_db.data_dir())
        .port(temp_db.db_port())
        .username(temp_db.db_user())
        .password(temp_db.db_pass())
        .database(temp_db.db_name());
    (temp_db, options)
}

/// A temporary database as dipper's start leaves it, with its guard: the migrations run, every
/// table fenced by an operator's session, and a pool whose sessions belong to the writer, so every
/// test here runs through the writer fence.
#[expect(
    clippy::expect_used,
    reason = "test setup; a failure should stop the test"
)]
async fn temp_registry_db() -> (Pool<Postgres>, PgTempDB) {
    let (temp_db, base) = temp_postgres();
    let mut operator = writer_fence::operator_options(base.clone())
        .connect()
        .await
        .expect("Failed to connect to temporary database");
    dipper_pgregistry::run_db_migrations(&mut operator)
        .await
        .expect("Failed to run DB migrations");
    for table in writer_fence::unfenced(&mut operator)
        .await
        .expect("Failed to list the unfenced tables")
    {
        let fenced = writer_fence::attach(&mut operator, &table, Duration::from_secs(5))
            .await
            .expect("Failed to fence a table");
        assert!(fenced, "{table} is free to fence");
    }
    let writer = uuid::Uuid::now_v7();
    let took_over = writer_fence::take(&mut operator, writer, "test", Duration::ZERO)
        .await
        .expect("Failed to take over as the writer");
    assert!(took_over, "a new database has no writer to wait for");
    let db = PgPoolOptions::new()
        .connect_with(writer_fence::writer_options(base, writer))
        .await
        .expect("Failed to connect to temporary database");
    (db, temp_db)
}

/// Execute SQL fixture statements
async fn run_fixture(db: &Pool<Postgres>, sql: &str) -> Result<(), sqlx::Error> {
    let mut conn = db.acquire().await?;
    // The fixtures are this repository's own SQL files.
    conn.execute(sqlx::AssertSqlSafe(sql.to_owned())).await?;
    Ok(())
}

#[tokio::test]
async fn set_indexing_target_candidates_inserts_when_no_open_row_exists() {
    //* Given
    let requested_by = FakeAlloy.fake();
    let deployment_id = deployment_id!("QmUzRg2HHMpbgf6Q4VHKNDbtBEJnyp5JWCh2gUX9AV6jXv");
    let deployment_chain_id = Faker.fake::<ChainId>();

    let (db, _temp_db) = temp_registry_db().await;
    let registry = PgRegistry::new(db);

    //* When
    let outcome = registry
        .set_indexing_target_candidates(requested_by, deployment_id, deployment_chain_id, 3)
        .await
        .expect("Failed to set indexing target candidates");

    //* Then
    assert!(matches!(
        outcome,
        dipper_pgregistry::IndexingRequestSetTargetOutcome::Inserted { .. }
    ));
}

#[tokio::test]
async fn set_indexing_target_candidates_refuses_a_negative_count() {
    //* Given
    let requested_by = FakeAlloy.fake();
    let deployment_id = deployment_id!("QmUzRg2HHMpbgf6Q4VHKNDbtBEJnyp5JWCh2gUX9AV6jXv");
    let deployment_chain_id = Faker.fake::<ChainId>();

    let (db, _temp_db) = temp_registry_db().await;
    let registry = PgRegistry::new(db);

    //* When
    let result = registry
        .set_indexing_target_candidates(requested_by, deployment_id, deployment_chain_id, -1)
        .await;

    //* Then
    assert!(
        result.is_err(),
        "a negative count must not be stored: {result:?}"
    );
}

#[tokio::test]
async fn set_indexing_target_candidates_updates_when_count_changes() {
    //* Given
    let requested_by = FakeAlloy.fake();
    let deployment_id = deployment_id!("QmUzRg2HHMpbgf6Q4VHKNDbtBEJnyp5JWCh2gUX9AV6jXv");
    let deployment_chain_id = Faker.fake::<ChainId>();

    let (db, _temp_db) = temp_registry_db().await;
    let registry = PgRegistry::new(db);
    let initial = registry
        .set_indexing_target_candidates(requested_by, deployment_id, deployment_chain_id, 3)
        .await
        .expect("seed insert failed");
    let dipper_pgregistry::IndexingRequestSetTargetOutcome::Inserted { id: initial_id } = initial
    else {
        panic!("seed insert did not produce an Inserted outcome");
    };

    //* When
    let outcome = registry
        .set_indexing_target_candidates(requested_by, deployment_id, deployment_chain_id, 5)
        .await
        .expect("update call failed");

    //* Then
    match outcome {
        dipper_pgregistry::IndexingRequestSetTargetOutcome::Updated {
            id,
            new_num_candidates,
        } => {
            assert_eq!(id, initial_id);
            assert_eq!(new_num_candidates, 5);
        }
        other => panic!("expected Updated, got {other:?}"),
    }
}

#[tokio::test]
async fn set_indexing_target_candidates_noop_when_count_unchanged() {
    //* Given
    let requested_by = FakeAlloy.fake();
    let deployment_id = deployment_id!("QmUzRg2HHMpbgf6Q4VHKNDbtBEJnyp5JWCh2gUX9AV6jXv");
    let deployment_chain_id = Faker.fake::<ChainId>();

    let (db, _temp_db) = temp_registry_db().await;
    let registry = PgRegistry::new(db);
    let initial = registry
        .set_indexing_target_candidates(requested_by, deployment_id, deployment_chain_id, 3)
        .await
        .expect("seed insert failed");
    let dipper_pgregistry::IndexingRequestSetTargetOutcome::Inserted { id: initial_id } = initial
    else {
        panic!("seed insert did not produce an Inserted outcome");
    };

    //* When
    let outcome = registry
        .set_indexing_target_candidates(requested_by, deployment_id, deployment_chain_id, 3)
        .await
        .expect("no-op call failed");

    //* Then
    match outcome {
        dipper_pgregistry::IndexingRequestSetTargetOutcome::NoOp { id } => {
            assert_eq!(id, initial_id)
        }
        other => panic!("expected NoOp, got {other:?}"),
    }
}

#[tokio::test]
async fn set_indexing_target_candidates_cancels_on_zero() {
    //* Given
    let requested_by = FakeAlloy.fake();
    let deployment_id = deployment_id!("QmUzRg2HHMpbgf6Q4VHKNDbtBEJnyp5JWCh2gUX9AV6jXv");
    let deployment_chain_id = Faker.fake::<ChainId>();

    let (db, _temp_db) = temp_registry_db().await;
    let registry = PgRegistry::new(db);
    let initial = registry
        .set_indexing_target_candidates(requested_by, deployment_id, deployment_chain_id, 3)
        .await
        .expect("seed insert failed");
    let dipper_pgregistry::IndexingRequestSetTargetOutcome::Inserted { id: initial_id } = initial
    else {
        panic!("seed insert did not produce an Inserted outcome");
    };

    //* When
    let outcome = registry
        .set_indexing_target_candidates(requested_by, deployment_id, deployment_chain_id, 0)
        .await
        .expect("cancel call failed");

    //* Then
    match outcome {
        dipper_pgregistry::IndexingRequestSetTargetOutcome::Canceled { id } => {
            assert_eq!(id, initial_id);
            let request = registry
                .get_indexing_request_by_id(&initial_id)
                .await
                .expect("get by id failed")
                .expect("request should still exist");
            assert_eq!(
                request.status,
                dipper_pgregistry::IndexingRequestStatus::Canceled
            );
        }
        other => panic!("expected Canceled, got {other:?}"),
    }
}

#[tokio::test]
async fn set_indexing_target_candidates_noop_when_zero_against_empty_key() {
    //* Given
    let requested_by = FakeAlloy.fake();
    let deployment_id = deployment_id!("QmUzRg2HHMpbgf6Q4VHKNDbtBEJnyp5JWCh2gUX9AV6jXv");
    let deployment_chain_id = Faker.fake::<ChainId>();

    let (db, _temp_db) = temp_registry_db().await;
    let registry = PgRegistry::new(db);

    //* When
    let outcome = registry
        .set_indexing_target_candidates(requested_by, deployment_id, deployment_chain_id, 0)
        .await
        .expect("empty-key cancel call failed");

    //* Then
    assert!(matches!(
        outcome,
        dipper_pgregistry::IndexingRequestSetTargetOutcome::NoOpAlreadyEmpty
    ));
}

#[tokio::test]
async fn set_indexing_target_candidates_reinsert_after_cancel() {
    //* Given: open then cancel
    let requested_by = FakeAlloy.fake();
    let deployment_id = deployment_id!("QmUzRg2HHMpbgf6Q4VHKNDbtBEJnyp5JWCh2gUX9AV6jXv");
    let deployment_chain_id = Faker.fake::<ChainId>();

    let (db, _temp_db) = temp_registry_db().await;
    let registry = PgRegistry::new(db);
    let _ = registry
        .set_indexing_target_candidates(requested_by, deployment_id, deployment_chain_id, 3)
        .await
        .expect("seed insert failed");
    let _ = registry
        .set_indexing_target_candidates(requested_by, deployment_id, deployment_chain_id, 0)
        .await
        .expect("cancel call failed");

    //* When: re-register the same key
    let outcome = registry
        .set_indexing_target_candidates(requested_by, deployment_id, deployment_chain_id, 5)
        .await
        .expect("re-register call failed");

    //* Then: produces a fresh Open row
    assert!(matches!(
        outcome,
        dipper_pgregistry::IndexingRequestSetTargetOutcome::Inserted { .. }
    ));
}

#[tokio::test]
async fn accept_request_signed_at_refuses_a_request_no_newer_than_the_newest() {
    //* Given
    let requested_by = FakeAlloy.fake();
    let deployment_id = deployment_id!("QmUzRg2HHMpbgf6Q4VHKNDbtBEJnyp5JWCh2gUX9AV6jXv");
    let deployment_chain_id = Faker.fake::<ChainId>();

    let (db, _temp_db) = temp_registry_db().await;
    let registry = PgRegistry::new(db);
    let accept = |signed_at| {
        registry.accept_request_signed_at(
            requested_by,
            deployment_id,
            deployment_chain_id,
            signed_at,
        )
    };

    //* When
    let first = accept(1_000).await.expect("first request failed");
    let older = accept(999).await.expect("older request failed");
    let same = accept(1_000).await.expect("same-time request failed");
    let newer = accept(1_001).await.expect("newer request failed");
    let first_again = accept(1_000).await.expect("replayed request failed");

    //* Then
    assert!(first, "the first request for a key is recorded");
    assert!(!older, "a request older than the newest is refused");
    assert!(!same, "a request signed at the newest time is refused");
    assert!(newer, "a newer request is recorded");
    assert!(
        !first_again,
        "the first request is refused once a newer one is in"
    );
}

#[tokio::test]
async fn accept_request_signed_at_keeps_each_key_apart() {
    //* Given
    let requested_by = FakeAlloy.fake();
    let other_requester = FakeAlloy.fake();
    let deployment_id = deployment_id!("QmUzRg2HHMpbgf6Q4VHKNDbtBEJnyp5JWCh2gUX9AV6jXv");
    let other_deployment = deployment_id!("QmQ5w3LqJdBGZvHNYTWq7np2B1qbBQMpHP77ZKQPzGVTrg");

    let (db, _temp_db) = temp_registry_db().await;
    let registry = PgRegistry::new(db);
    registry
        .accept_request_signed_at(requested_by, deployment_id, 1, 1_000)
        .await
        .expect("seed request failed");

    //* When: older requests that differ in the requester, the deployment or the chain
    let by_other_requester = registry
        .accept_request_signed_at(other_requester, deployment_id, 1, 500)
        .await
        .expect("other requester failed");
    let for_other_deployment = registry
        .accept_request_signed_at(requested_by, other_deployment, 1, 500)
        .await
        .expect("other deployment failed");
    let on_other_chain = registry
        .accept_request_signed_at(requested_by, deployment_id, 2, 500)
        .await
        .expect("other chain failed");

    //* Then
    assert!(by_other_requester);
    assert!(for_other_deployment);
    assert!(on_other_chain);
}

#[tokio::test]
async fn indexing_requests_are_read_a_page_at_a_time_in_the_order_they_were_created() {
    //* Given
    let (db, _temp_db) = temp_registry_db().await;
    run_fixture(&db, include_str!("fixtures/0001_indexing_requests.sql"))
        .await
        .expect("Failed to run fixture");
    // A request with an older id, stored last. Rows read in the order they were stored would
    // put it last, so only sorting by id puts it first.
    run_fixture(
        &db,
        r#"
        INSERT INTO dipper_reg_indexing_requests
            (id, created_at, updated_at, status, requested_by, deployment_id, deployment_chain_id)
        VALUES ('01000000-0000-7000-8000-000000000000'::uuid,
                timezone('UTC', now()),
                timezone('UTC', now()),
                1, -- IndexingRequestStatus::Canceled
                '\x442a24985444cdc6a4db9503d354918d27b5ea97'::bytea,
                'QmUzRg2HHMpbgf6Q4VHKNDbtBEJnyp5JWCh2gUX9AV6jXv',
                '\x000000000000a4b1'::bytea);
        "#,
    )
    .await
    .expect("Failed to insert the older request");
    let registry = PgRegistry::new(db);
    // Oldest first: the request stored last, then the fixture's 3, which are open, cancelled,
    // and in no known status.
    let ids: Vec<IndexingRequestId> = [
        "01000000-0000-7000-8000-000000000000",
        "019300ce-4751-780e-b58c-bf696b67eb23",
        "01930105-d664-79ad-8535-5b82b0ad1aab",
        "01930108-5942-7515-bd5e-2cba9c7027b7",
    ]
    .into_iter()
    .map(|id| id.parse::<uuid::Uuid>().expect("a fixture id").into())
    .collect();
    let page =
        |after: Option<IndexingRequestId>, status: Option<IndexingRequestStatus>, limit: i64| {
            let registry = &registry;
            async move {
                let requests = registry
                    .get_indexing_requests_page(after, status, limit)
                    .await
                    .expect("Failed to get a page of indexing requests");
                requests.into_iter().map(|r| r.id).collect::<Vec<_>>()
            }
        };

    //* Then
    // The first page starts at the oldest request and holds no more than was asked for.
    assert_eq!(page(None, None, 3).await, ids[..3]);
    // A page starts after the id it is given, and the last page is short.
    assert_eq!(page(Some(ids[2]), None, 3).await, ids[3..]);
    assert!(page(Some(ids[3]), None, 3).await.is_empty());
    // A status keeps only the requests in it.
    assert_eq!(
        page(None, Some(IndexingRequestStatus::Open), 10).await,
        ids[1..2]
    );
    assert_eq!(
        page(None, Some(IndexingRequestStatus::Canceled), 10).await,
        [ids[0], ids[2]]
    );
    assert!(
        page(Some(ids[1]), Some(IndexingRequestStatus::Open), 10)
            .await
            .is_empty()
    );
}

#[tokio::test]
async fn indexing_request_get_by_id() {
    //* Given
    // Indexing request #1: OPEN
    let indexing_request_id = uuid!("019300ce-4751-780e-b58c-bf696b67eb23").into();

    let (db, _temp_db) = temp_registry_db().await;
    run_fixture(&db, include_str!("fixtures/0001_indexing_requests.sql"))
        .await
        .expect("Failed to run fixture");
    let registry = PgRegistry::new(db);

    //* When
    let indexing_request = registry
        .get_indexing_request_by_id(&indexing_request_id)
        .await
        .expect("Failed to get indexing request by ID");

    //* Then
    let indexing_request = indexing_request.expect("No indexing request with the given ID");

    assert_eq!(indexing_request.id, indexing_request_id);
    assert_eq!(indexing_request.status, IndexingRequestStatus::Open);
    assert_eq!(
        indexing_request.requested_by,
        address!("442a24985444cdc6a4db9503d354918d27b5ea97")
    );
    assert_eq!(
        indexing_request.deployment_id,
        deployment_id!("QmUzRg2HHMpbgf6Q4VHKNDbtBEJnyp5JWCh2gUX9AV6jXv")
    );
}

#[tokio::test]
async fn indexing_request_get_by_id_not_found() {
    //* Given
    // Non-existent indexing request
    let indexing_request_id = uuid!("01930119-9a0e-7ea2-8dad-691515451655").into();

    let (db, _temp_db) = temp_registry_db().await;
    run_fixture(&db, include_str!("fixtures/0001_indexing_requests.sql"))
        .await
        .expect("Failed to run fixture");
    let registry = PgRegistry::new(db);

    //* When
    let indexing_request = registry
        .get_indexing_request_by_id(&indexing_request_id)
        .await
        .expect("Failed to get indexing request by ID");

    //* Then
    assert!(indexing_request.is_none());
}

#[tokio::test]
async fn indexing_request_get_by_id_unknown_status() {
    //* Given
    // Indexing request #3: Random state (should map to UNKNOWN)
    let indexing_request_id = uuid!("01930108-5942-7515-bd5e-2cba9c7027b7").into();

    let (db, _temp_db) = temp_registry_db().await;
    run_fixture(&db, include_str!("fixtures/0001_indexing_requests.sql"))
        .await
        .expect("Failed to run fixture");
    let registry = PgRegistry::new(db);

    //* When
    let indexing_request = registry
        .get_indexing_request_by_id(&indexing_request_id)
        .await
        .expect("Failed to get indexing request by ID");

    //* Then
    let indexing_request = indexing_request.expect("No indexing request with the given ID");

    assert_eq!(indexing_request.id, indexing_request_id);
    assert_eq!(indexing_request.status, IndexingRequestStatus::Unknown);
    assert_eq!(
        indexing_request.requested_by,
        address!("be00782710cdf47168a386dfa79299729f076df6")
    );
    assert_eq!(
        indexing_request.deployment_id,
        deployment_id!("QmZ5EcVesbdDidvgdMtd4h5xugVkEQWBgJ84CEouZrHGEq")
    );
}

#[tokio::test]
async fn register_new_indexing_agreement_no_indexing_request() {
    //* Given
    // Indexing agreement
    let indexing_request_id = IndexingRequestId::new(); // Random ID
    let deployment_id = Faker.fake::<DeploymentId>();
    let indexer_id = Faker.fake::<IndexerId>();
    let indexer_url = Faker.fake::<Url>();

    let agreement_terms = Faker.fake::<IndexingAgreementTerms>();

    let (db, _temp_db) = temp_registry_db().await;
    let registry = PgRegistry::new(db);

    //* When
    let res = registry
        .register_new_indexing_agreement(NewAgreementParams {
            agreement_id: Faker.fake::<IndexingAgreementId>(),
            nonce_uuid: uuid::Uuid::now_v7(),
            request_id: indexing_request_id,
            deployment_id,
            indexer_id,
            indexer_url,
            terms: agreement_terms,
            terms_version_hash: None,
        })
        .await;

    //* Then
    let _error = res.expect_err("Expected error when registering agreement");
}

#[tokio::test]
async fn register_new_indexing_agreement() {
    //* Given
    // Indexing request
    let requested_by = address!("8f8c426f956876325b1e037c6eae9b189952994c");
    let deployment_id = deployment_id!("QmUzRg2HHMpbgf6Q4VHKNDbtBEJnyp5JWCh2gUX9AV6jXv");
    let deployment_chain_id = 42161; // arbitrum-one (0xa4b1)

    // Indexing agreement
    let indexer_id = indexer_id!("3c584ee1d89f43c6ccee17e886a001de2bb4d8a9");
    let indexer_url = "http://localhost:8020".parse().expect("Invalid URL");

    // Indexing agreement terms
    let agreement_terms = Faker.fake::<IndexingAgreementTerms>();

    let (db, _temp_db) = temp_registry_db().await;
    let registry = PgRegistry::new(db);

    // Register a new indexing request
    let indexing_request_id = match registry
        .set_indexing_target_candidates(requested_by, deployment_id, deployment_chain_id, 3)
        .await
        .expect("Failed to set indexing target candidates")
    {
        dipper_pgregistry::IndexingRequestSetTargetOutcome::Inserted { id } => id,
        other => panic!("seed insert did not produce an Inserted outcome: {other:?}"),
    };

    //* When
    let res = registry
        .register_new_indexing_agreement(NewAgreementParams {
            agreement_id: Faker.fake::<IndexingAgreementId>(),
            nonce_uuid: uuid::Uuid::now_v7(),
            request_id: indexing_request_id,
            deployment_id,
            indexer_id,
            indexer_url,
            terms: agreement_terms,
            terms_version_hash: None,
        })
        .await;

    //* Then
    let _indexing_agreement_id = res.expect("Failed to register new indexing agreement");
}

#[sqlx::test]
async fn register_new_and_get_indexing_agreement_by_id() {
    //* Given
    let (db, _temp_db) = temp_registry_db().await;
    let registry = PgRegistry::new(db);

    // Indexing request
    let requested_by = address!("8f8c426f956876325b1e037c6eae9b189952994c");
    let deployment_id = deployment_id!("QmUzRg2HHMpbgf6Q4VHKNDbtBEJnyp5JWCh2gUX9AV6jXv");
    let deployment_chain_id = 42161; // arbitrum-one (0xa4b1)

    // Indexing agreement
    let indexer_id = indexer_id!("3c584ee1d89f43c6ccee17e886a001de2bb4d8a9");
    let indexer_url = "http://localhost:8020".parse().expect("Invalid URL");
    let agreement_terms = {
        let mut terms = Faker.fake::<IndexingAgreementTerms>();
        terms.metadata.subgraph_deployment_id = deployment_id;
        terms
    };

    // Register a new indexing request
    let indexing_request_id = match registry
        .set_indexing_target_candidates(requested_by, deployment_id, deployment_chain_id, 3)
        .await
        .expect("Failed to set indexing target candidates")
    {
        dipper_pgregistry::IndexingRequestSetTargetOutcome::Inserted { id } => id,
        other => panic!("seed insert did not produce an Inserted outcome: {other:?}"),
    };

    // Register a new indexing agreement
    let indexing_agreement_id = registry
        .register_new_indexing_agreement(NewAgreementParams {
            agreement_id: Faker.fake::<IndexingAgreementId>(),
            nonce_uuid: uuid::Uuid::now_v7(),
            request_id: indexing_request_id,
            deployment_id,
            indexer_id,
            indexer_url,
            terms: agreement_terms,
            terms_version_hash: None,
        })
        .await
        .expect("Failed to register new indexing agreement");

    //* When
    let indexing_agreement = registry
        .get_indexing_agreement_by_id(&indexing_agreement_id)
        .await
        .expect("Failed to get indexing agreement by ID")
        .expect("Agreement not found");

    //* Then
    assert_eq!(indexing_agreement.id, indexing_agreement_id);
    assert_eq!(indexing_agreement.indexing_request_id, indexing_request_id);
    assert_eq!(indexing_agreement.status, IndexingAgreementStatus::Created);
    assert_eq!(indexing_agreement.indexer.id, indexer_id);
    assert_eq!(
        indexing_agreement.terms.metadata.subgraph_deployment_id,
        deployment_id
    );
}

/// An agreement stored with a status this release doesn't know, as a newer release could store,
/// reads as Unknown by id and in a batch, rather than failing the read for every row in it.
#[tokio::test]
async fn indexing_agreement_with_an_unknown_status_reads_as_unknown() {
    //* Given
    let (db, _temp_db) = temp_registry_db().await;
    run_fixture(&db, include_str!("fixtures/0002_indexing_agreements.sql"))
        .await
        .expect("Failed to run fixture");
    let registry = PgRegistry::new(db);
    let agreement_id = |n: u8| {
        let mut bytes = [0; 16];
        bytes[15] = n;
        IndexingAgreementId::from_bytes(bytes)
    };
    // Indexing agreement #7 is stored with status 666; #1 with a status this release knows.
    let (unknown, known) = (agreement_id(7), agreement_id(1));

    //* When
    let by_id = registry
        .get_indexing_agreement_by_id(&unknown)
        .await
        .expect("the read by id succeeds");
    let batch = registry
        .get_indexing_agreements_by_ids(&[unknown, known])
        .await
        .expect("the batch read succeeds");

    //* Then
    let by_id = by_id.expect("the agreement is there");
    assert_eq!(by_id.status, IndexingAgreementStatus::Unknown);
    assert_eq!(batch[&unknown].status, IndexingAgreementStatus::Unknown);
    assert!(batch.contains_key(&known));
}

#[tokio::test]
async fn get_indexing_agreements_by_indexing_request_id() {
    //* Given
    let (db, _temp_db) = temp_registry_db().await;
    run_fixture(&db, include_str!("fixtures/0002_indexing_agreements.sql"))
        .await
        .expect("Failed to run fixture");
    let registry = PgRegistry::new(db);

    let indexing_request_id = uuid!("019300ce-4751-780e-b58c-bf696b67eb23").into();

    //* When
    let res = registry
        .get_active_indexing_agreements_by_indexing_request_id(&indexing_request_id)
        .await;

    //* Then
    let agreements = res.expect("Failed to get indexing agreements by indexing request ID");
    assert_eq!(agreements.len(), 2);

    // Assert the agreements are in the expected state
    assert!(
        agreements
            .iter()
            .all(|agreement| { agreement.indexing_request_id == indexing_request_id }),
        "Expected all agreements to be associated with the given indexing request"
    );
    assert!(
        agreements.iter().all(|agreement| {
            matches!(
                agreement.status,
                IndexingAgreementStatus::Created | IndexingAgreementStatus::AcceptedOnChain
            )
        }),
        "Expected all agreements to be in CREATED or ACCEPTED_ON_CHAIN state"
    );
}

/// Apply `sql` to the fixture, then count the short requests the cancel sweep would reassess.
#[expect(
    clippy::expect_used,
    reason = "a test helper: a failed step should fail the test that called it"
)]
async fn short_requests_after(db: &Pool<Postgres>, registry: &PgRegistry, sql: &str) -> usize {
    run_fixture(db, sql)
        .await
        .expect("Failed to apply the change");
    registry
        .get_short_requests_on_deployments_with_ended_agreements(600, 10)
        .await
        .expect("Failed to query")
        .len()
}

/// Only an open, short request is found, and only once dipper has just finished cancelling an
/// agreement on its deployment.
#[tokio::test]
async fn finds_short_requests_on_deployments_with_recently_ended_agreements() {
    //* Given
    let (db, _temp_db) = temp_registry_db().await;
    run_fixture(&db, include_str!("fixtures/0002_indexing_agreements.sql"))
        .await
        .expect("Failed to run fixture");
    let registry = PgRegistry::new(db.clone());
    let ended_long_ago = "UPDATE dipper_reg_indexing_requests SET shortfall_active = true; \
         UPDATE dipper_reg_indexing_agreements \
         SET status = 3, updated_at = timezone('UTC', now()) - interval '1 hour';";

    //* When
    let long_ago = short_requests_after(&db, &registry, ended_long_ago).await;
    let just_ended = short_requests_after(
        &db,
        &registry,
        "UPDATE dipper_reg_indexing_agreements SET updated_at = timezone('UTC', now());",
    )
    .await;
    let not_short = short_requests_after(
        &db,
        &registry,
        "UPDATE dipper_reg_indexing_requests SET shortfall_active = false;",
    )
    .await;
    let ended_by_indexer = short_requests_after(
        &db,
        &registry,
        "UPDATE dipper_reg_indexing_requests SET shortfall_active = true; \
         UPDATE dipper_reg_indexing_agreements SET status = 4;",
    )
    .await;
    let request_cancelled = short_requests_after(
        &db,
        &registry,
        "UPDATE dipper_reg_indexing_agreements SET status = 3; \
         UPDATE dipper_reg_indexing_requests SET status = 1;",
    )
    .await;

    //* Then
    assert_eq!(long_ago, 0, "a cancel that ended long ago");
    assert_eq!(just_ended, 1, "a cancel that just ended");
    assert_eq!(not_short, 0, "a request that isn't short");
    assert_eq!(ended_by_indexer, 0, "an agreement the indexer ended");
    assert_eq!(request_cancelled, 0, "a cancelled request");
}

/// Every open request flagged short is listed, however new, and nothing else is.
#[tokio::test]
async fn lists_open_requests_flagged_short_whatever_their_age() {
    //* Given
    let (db, _temp_db) = temp_registry_db().await;
    run_fixture(&db, include_str!("fixtures/0002_indexing_agreements.sql"))
        .await
        .expect("Failed to run fixture");
    let registry = PgRegistry::new(db.clone());
    let short_after = |sql: &'static str| {
        let (db, registry) = (db.clone(), &registry);
        async move {
            run_fixture(&db, sql)
                .await
                .expect("Failed to apply the change");
            registry
                .get_short_open_indexing_requests(10)
                .await
                .expect("Failed to query")
                .len()
        }
    };

    //* When
    let not_short =
        short_after("UPDATE dipper_reg_indexing_requests SET shortfall_active = false;").await;
    let short_and_new = short_after(
        "UPDATE dipper_reg_indexing_requests \
         SET shortfall_active = true, created_at = timezone('UTC', now());",
    )
    .await;
    let short_but_closed = short_after("UPDATE dipper_reg_indexing_requests SET status = 1;").await;

    //* Then
    assert_eq!(not_short, 0, "a request that isn't short");
    assert_eq!(short_and_new, 1, "a short request made just now");
    assert_eq!(short_but_closed, 0, "a closed request");
}

#[tokio::test]
async fn get_pending_agreement_indexers_by_deployment_aggregation() {
    //* Given
    let (db, _temp_db) = temp_registry_db().await;
    run_fixture(
        &db,
        include_str!("fixtures/0003_multi_indexer_agreements.sql"),
    )
    .await
    .expect("Failed to run fixture");
    let registry = PgRegistry::new(db);

    // Indexer IDs from the fixture
    let indexer_a = indexer_id!("1111111111111111111111111111111111111111");
    let indexer_b = indexer_id!("2222222222222222222222222222222222222222");
    let indexer_c = indexer_id!("3333333333333333333333333333333333333333");

    //* When
    let result = registry
        .get_pending_agreement_indexers_by_deployment(&[indexer_a, indexer_b, indexer_c])
        .await
        .expect("Failed to get aggregated agreements");

    //* Then
    // Only the 3 deployments with an active agreement: QmAAAAAA...1a (indexer A, Created),
    // QmBBBBBB...2b (indexer A, AcceptedOnChain) and QmDDDDDD...4d (indexer B, Created).
    assert_eq!(result.len(), 3);

    // Verify specific deployments
    let deployment_a: DeploymentId = "QmAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA1a"
        .parse()
        .unwrap();
    let deployment_b: DeploymentId = "QmBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBB2b"
        .parse()
        .unwrap();
    let deployment_d: DeploymentId = "QmDDDDDDDDDDDDDDDDDDDDDDDDDDDDDDDDDDDDDDDDDD4d"
        .parse()
        .unwrap();

    assert!(result.contains_key(&deployment_a));
    assert!(result.contains_key(&deployment_b));
    assert!(result.contains_key(&deployment_d));

    // Verify indexers per deployment (use HashSet for order-independent comparison)
    let to_set = |v: &Vec<IndexerId>| v.iter().copied().collect::<HashSet<_>>();
    assert_eq!(
        to_set(result.get(&deployment_a).unwrap()),
        HashSet::from([indexer_a])
    );
    assert_eq!(
        to_set(result.get(&deployment_b).unwrap()),
        HashSet::from([indexer_a])
    );
    assert_eq!(
        to_set(result.get(&deployment_d).unwrap()),
        HashSet::from([indexer_b])
    );
}

#[tokio::test]
async fn get_pending_agreement_indexers_by_deployment_empty_input() {
    //* Given
    let (db, _temp_db) = temp_registry_db().await;
    let registry = PgRegistry::new(db);

    //* When
    let result = registry
        .get_pending_agreement_indexers_by_deployment(&[])
        .await
        .expect("Failed to get agreements for empty input");

    //* Then
    assert!(result.is_empty(), "Empty input should return empty HashMap");
}

#[tokio::test]
async fn get_pending_agreement_indexers_by_deployment_no_active_agreements() {
    //* Given
    let (db, _temp_db) = temp_registry_db().await;
    run_fixture(
        &db,
        include_str!("fixtures/0003_multi_indexer_agreements.sql"),
    )
    .await
    .expect("Failed to run fixture");
    let registry = PgRegistry::new(db);

    // Indexer C only has expired agreements
    let indexer_c = indexer_id!("3333333333333333333333333333333333333333");

    //* When
    let result = registry
        .get_pending_agreement_indexers_by_deployment(&[indexer_c])
        .await
        .expect("Failed to get agreements");

    //* Then
    // Indexer C has no active agreements, only expired
    assert!(
        result.is_empty(),
        "Indexer with only expired agreements should return empty HashMap"
    );
}

// =============================================================================
// get_declined_indexers_by_deployment tests
// =============================================================================

#[tokio::test]
async fn get_declined_indexers_by_deployment_returns_rejected() {
    //* Given
    let (db, _temp_db) = temp_registry_db().await;
    run_fixture(
        &db,
        include_str!("fixtures/0003_multi_indexer_agreements.sql"),
    )
    .await
    .expect("Failed to run fixture");
    let registry = PgRegistry::new(db);

    //* When
    // Use 30 days lookback (agreements were created "now")
    let result = registry
        .get_declined_indexers_by_deployment(30, 1, 5, 1)
        .await
        .expect("Failed to get declined indexers");

    //* Then
    // Indexer A has CanceledByIndexer for deployment QmCCCC...3c
    // Indexer C has Expired for deployment QmEEEE...5e
    assert_eq!(
        result.len(),
        2,
        "Should have 2 deployments with declined indexers (CanceledByIndexer + Expired)"
    );

    // Check CanceledByIndexer
    let deployment_3c: DeploymentId = "QmCCCCCCCCCCCCCCCCCCCCCCCCCCCCCCCCCCCCCCCCCC3c"
        .parse()
        .unwrap();
    let indexer_a = indexer_id!("1111111111111111111111111111111111111111");
    let declined_3c = result.get(&deployment_3c).expect("Deployment 3c not found");
    assert_eq!(declined_3c.len(), 1);
    assert!(declined_3c.contains(&indexer_a));

    // Check Expired
    let deployment_5e: DeploymentId = "QmEEEEEEEEEEEEEEEEEEEEEEEEEEEEEEEEEEEEEEEEEE5e"
        .parse()
        .unwrap();
    let indexer_c = indexer_id!("3333333333333333333333333333333333333333");
    let declined_5e = result.get(&deployment_5e).expect("Deployment 5e not found");
    assert_eq!(declined_5e.len(), 1);
    assert!(declined_5e.contains(&indexer_c));
}

#[tokio::test]
async fn get_declined_indexers_by_deployment_includes_an_indexer_that_abandoned_it() {
    // Otherwise the reassessment that replaces it could pick the same indexer straight back.
    let (db, _temp_db) = temp_registry_db().await;
    run_fixture(&db, include_str!("fixtures/0002_indexing_agreements.sql"))
        .await
        .expect("Failed to run fixture");
    let registry = PgRegistry::new(db);
    // Fixture 0002's accepted agreement.
    let agreement_id =
        IndexingAgreementId::from_bytes([0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 3]);
    let deployment: DeploymentId = "QmUzRg2HHMpbgf6Q4VHKNDbtBEJnyp5JWCh2gUX9AV6jXv"
        .parse()
        .unwrap();
    let indexer = indexer_id!("d609e9fdd6ce53e5a26278c50486dd6791d4d705");
    registry
        .mark_indexing_agreement_as_abandoning(&agreement_id)
        .await
        .expect("abandon");
    registry
        .mark_indexing_agreement_as_abandoned_by_indexer(&agreement_id)
        .await
        .expect("ended abandoned");

    let within = registry
        .get_declined_indexers_by_deployment(30, 1, 5, 1)
        .await
        .expect("Failed to get declined indexers");
    let past = registry
        .get_declined_indexers_by_deployment(0, 1, 5, 1)
        .await
        .expect("Failed to get declined indexers");

    assert!(
        within
            .get(&deployment)
            .is_some_and(|ids| ids.contains(&indexer))
    );
    assert!(
        !past
            .get(&deployment)
            .is_some_and(|ids| ids.contains(&indexer)),
        "only for the standard lookback"
    );
}

#[tokio::test]
async fn get_declined_indexers_by_deployment_empty_when_no_declines() {
    //* Given
    let (db, _temp_db) = temp_registry_db().await;
    // Use fixture without any rejected/canceled agreements
    run_fixture(&db, include_str!("fixtures/0001_indexing_requests.sql"))
        .await
        .expect("Failed to run fixture");
    let registry = PgRegistry::new(db);

    //* When
    let result = registry
        .get_declined_indexers_by_deployment(30, 1, 5, 1)
        .await
        .expect("Failed to get declined indexers");

    //* Then
    assert!(
        result.is_empty(),
        "No declined agreements should return empty HashMap"
    );
}

#[tokio::test]
async fn get_declined_indexers_by_deployment_respects_lookback() {
    //* Given
    let (db, _temp_db) = temp_registry_db().await;
    run_fixture(
        &db,
        include_str!("fixtures/0003_multi_indexer_agreements.sql"),
    )
    .await
    .expect("Failed to run fixture");
    let registry = PgRegistry::new(db);

    //* When
    // Use 0 days lookback - should exclude everything
    let result = registry
        .get_declined_indexers_by_deployment(0, 0, 0, 0)
        .await
        .expect("Failed to get declined indexers");

    //* Then
    // With 0 days lookback, nothing should match (agreements were created "now", not in the future)
    assert!(
        result.is_empty(),
        "0 day lookback should return empty HashMap"
    );
}

#[tokio::test]
async fn get_declined_indexers_by_deployment_excludes_old_rejections() {
    //* Given
    let (db, _temp_db) = temp_registry_db().await;
    run_fixture(
        &db,
        include_str!("fixtures/0003_multi_indexer_agreements.sql"),
    )
    .await
    .expect("Failed to run fixture");

    // Update the canceled-by-indexer agreement to be 31 days old
    sqlx::query(
        r#"
        UPDATE dipper_reg_indexing_agreements
        SET updated_at = timezone('UTC', now()) - interval '31 days'
        WHERE id = $1
        "#,
    )
    .bind(IndexingAgreementId::from_bytes([
        0xaa, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 3,
    ]))
    .execute(&db)
    .await
    .expect("Failed to update CanceledByIndexer agreement timestamp");

    // Also update the expired agreement to be 31 days old
    // (declined_indexers query now includes both CanceledByIndexer and Expired)
    sqlx::query(
        r#"
        UPDATE dipper_reg_indexing_agreements
        SET updated_at = timezone('UTC', now()) - interval '31 days'
        WHERE id = $1
        "#,
    )
    .bind(IndexingAgreementId::from_bytes([
        0xcc, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 1,
    ]))
    .execute(&db)
    .await
    .expect("Failed to update Expired agreement timestamp");

    let registry = PgRegistry::new(db);

    //* When
    // Use 30 days lookback - should NOT include the 31-day-old rejection
    let result = registry
        .get_declined_indexers_by_deployment(30, 1, 5, 1)
        .await
        .expect("Failed to get declined indexers");

    //* Then
    // Both CanceledByIndexer and Expired agreements are now 31 days old, outside the 30-day window
    assert!(
        result.is_empty(),
        "Rejections older than lookback period should not be returned"
    );
}

// =============================================================================
// mark_indexing_agreement_as_rejected tests
// =============================================================================

#[tokio::test]
async fn mark_indexing_agreement_as_rejected_transitions_created_to_rejected() {
    //* Given
    let (db, _temp_db) = temp_registry_db().await;
    run_fixture(
        &db,
        include_str!("fixtures/0003_multi_indexer_agreements.sql"),
    )
    .await
    .expect("Failed to run fixture");
    let registry = PgRegistry::new(db);

    // Agreement in Created status
    let agreement_id =
        IndexingAgreementId::from_bytes([0xaa, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 1]);

    //* When
    let result = registry
        .mark_indexing_agreement_as_rejected(&agreement_id, None)
        .await;

    //* Then
    result.expect("Should successfully mark as rejected");

    let agreement = registry
        .get_indexing_agreement_by_id(&agreement_id)
        .await
        .expect("Failed to get agreement")
        .expect("Agreement not found");
    assert_eq!(
        agreement.status,
        IndexingAgreementStatus::Rejected,
        "Status should be Rejected"
    );
}

#[tokio::test]
async fn mark_indexing_agreement_as_rejected_fails_if_not_created() {
    //* Given
    let (db, _temp_db) = temp_registry_db().await;
    run_fixture(
        &db,
        include_str!("fixtures/0003_multi_indexer_agreements.sql"),
    )
    .await
    .expect("Failed to run fixture");
    let registry = PgRegistry::new(db);

    // Agreement in AcceptedOnChain status (not Created)
    let agreement_id =
        IndexingAgreementId::from_bytes([0xaa, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 2]);

    //* When
    let result = registry
        .mark_indexing_agreement_as_rejected(&agreement_id, Some("OTHER"))
        .await;

    //* Then
    let err = result.expect_err("Should fail for non-Created agreement");
    assert!(matches!(err, Error::NoRecordsUpdated));
    let agreement = registry
        .get_indexing_agreement_by_id(&agreement_id)
        .await
        .expect("Failed to get agreement")
        .expect("Agreement not found");
    assert_eq!(agreement.status, IndexingAgreementStatus::AcceptedOnChain);
    assert_eq!(
        agreement.rejection_reason, None,
        "A refused row must not take the reason"
    );
}

#[tokio::test]
async fn mark_indexing_agreement_as_rejected_fails_if_not_found() {
    //* Given
    let (db, _temp_db) = temp_registry_db().await;
    let registry = PgRegistry::new(db);

    // Non-existent agreement
    let agreement_id =
        IndexingAgreementId::from_bytes([0xff, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0xff]);

    //* When
    let result = registry
        .mark_indexing_agreement_as_rejected(&agreement_id, None)
        .await;

    //* Then
    let err = result.expect_err("Should fail for non-existent agreement");
    assert!(matches!(err, Error::NoRecordsUpdated));
}

#[tokio::test]
async fn get_declined_indexers_includes_rejected_status() {
    //* Given
    let (db, _temp_db) = temp_registry_db().await;
    run_fixture(
        &db,
        include_str!("fixtures/0003_multi_indexer_agreements.sql"),
    )
    .await
    .expect("Failed to run fixture");

    // Mark one agreement as Rejected
    let agreement_id =
        IndexingAgreementId::from_bytes([0xbb, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 1]);
    sqlx::query(
        r#"
        UPDATE dipper_reg_indexing_agreements
        SET status = 7
        WHERE id = $1
        "#,
    )
    .bind(agreement_id)
    .execute(&db)
    .await
    .expect("Failed to update agreement to Rejected");

    let registry = PgRegistry::new(db);

    //* When
    let result = registry
        .get_declined_indexers_by_deployment(30, 1, 5, 1)
        .await
        .expect("Failed to get declined indexers");

    //* Then
    // Should include CanceledByIndexer, Expired, AND Rejected
    assert_eq!(
        result.len(),
        3,
        "Should have 3 deployments with declined indexers"
    );

    // Check Rejected is included
    let deployment_4d: DeploymentId = "QmDDDDDDDDDDDDDDDDDDDDDDDDDDDDDDDDDDDDDDDDDD4d"
        .parse()
        .unwrap();
    let indexer_b = indexer_id!("2222222222222222222222222222222222222222");
    let declined_4d = result.get(&deployment_4d).expect("Deployment 4d not found");
    assert!(
        declined_4d.contains(&indexer_b),
        "Rejected indexer should be in declined list"
    );
}

// =============================================================================
// get_unresponsive_indexers tests
// =============================================================================

#[tokio::test]
async fn get_unresponsive_indexers_returns_unresponsive() {
    //* Given
    let (db, _temp_db) = temp_registry_db().await;
    run_fixture(
        &db,
        include_str!("fixtures/0003_multi_indexer_agreements.sql"),
    )
    .await
    .expect("Failed to run fixture");

    // 0003 has no Unresponsive (status 1) rows; mark indexer 2222's agreement
    // Unresponsive so exactly that indexer comes back for the request's chain.
    let agreement_id =
        IndexingAgreementId::from_bytes([0xbb, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 1]);
    sqlx::query(
        r#"
        UPDATE dipper_reg_indexing_agreements
        SET status = 1, updated_at = timezone('UTC', now())
        WHERE id = $1
        "#,
    )
    .bind(agreement_id)
    .execute(&db)
    .await
    .expect("Failed to mark agreement Unresponsive");

    let registry = PgRegistry::new(db);

    //* When
    let result = registry
        .get_unresponsive_indexers(1, 42161)
        .await
        .expect("Failed to get unresponsive indexers");

    //* Then
    let indexer_b = indexer_id!("2222222222222222222222222222222222222222");
    assert_eq!(result.len(), 1, "only the unresponsive indexer is returned");
    assert!(
        result.contains(&indexer_b),
        "the unresponsive indexer should be returned"
    );
}

#[tokio::test]
async fn get_unresponsive_indexers_excludes_old() {
    //* Given
    let (db, _temp_db) = temp_registry_db().await;
    run_fixture(
        &db,
        include_str!("fixtures/0003_multi_indexer_agreements.sql"),
    )
    .await
    .expect("Failed to run fixture");

    // Mark indexer 2222 Unresponsive but 31 days ago, outside a 30-day window.
    let agreement_id =
        IndexingAgreementId::from_bytes([0xbb, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 1]);
    sqlx::query(
        r#"
        UPDATE dipper_reg_indexing_agreements
        SET status = 1, updated_at = timezone('UTC', now()) - interval '31 days'
        WHERE id = $1
        "#,
    )
    .bind(agreement_id)
    .execute(&db)
    .await
    .expect("Failed to age the Unresponsive agreement");

    let registry = PgRegistry::new(db);

    //* When
    let result = registry
        .get_unresponsive_indexers(30, 42161)
        .await
        .expect("Failed to get unresponsive indexers");

    //* Then
    assert!(
        result.is_empty(),
        "an Unresponsive row older than the lookback window is excluded"
    );
}

#[tokio::test]
async fn get_unresponsive_indexers_is_scoped_to_chain() {
    //* Given
    let (db, _temp_db) = temp_registry_db().await;
    run_fixture(
        &db,
        include_str!("fixtures/0003_multi_indexer_agreements.sql"),
    )
    .await
    .expect("Failed to run fixture");

    // The fixture's request is on chain 42161; mark indexer 2222 Unresponsive there.
    let agreement_id =
        IndexingAgreementId::from_bytes([0xbb, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 1]);
    sqlx::query(
        r#"
        UPDATE dipper_reg_indexing_agreements
        SET status = 1, updated_at = timezone('UTC', now())
        WHERE id = $1
        "#,
    )
    .bind(agreement_id)
    .execute(&db)
    .await
    .expect("Failed to mark agreement Unresponsive");

    let registry = PgRegistry::new(db);

    //* Then - querying the same chain returns the indexer
    let same_chain = registry
        .get_unresponsive_indexers(1, 42161)
        .await
        .expect("query same chain");
    assert_eq!(
        same_chain.len(),
        1,
        "an indexer unresponsive on the queried chain is returned"
    );

    //* Then - querying a different chain returns nothing
    let other_chain = registry
        .get_unresponsive_indexers(1, 1)
        .await
        .expect("query other chain");
    assert!(
        other_chain.is_empty(),
        "an indexer unresponsive on another chain is not returned"
    );
}

// =============================================================================
// get_indexers_to_withhold_offers_from tests
// =============================================================================

/// The indexer whose offers these tests record. Fixture 0003 has none for it.
const QUIET_INDEXER: IndexerId = indexer_id!("4444444444444444444444444444444444444444");

/// Load fixture 0003 with its agreements retired 2 days ago, so none of its indexers is held back
/// or counted as offered to.
#[expect(
    clippy::expect_used,
    reason = "test setup; a failure should stop the test"
)]
async fn registry_with_retired_fixture() -> (Pool<Postgres>, PgTempDB) {
    let (db, temp_db) = temp_registry_db().await;
    run_fixture(
        &db,
        include_str!("fixtures/0003_multi_indexer_agreements.sql"),
    )
    .await
    .expect("Failed to run fixture");
    run_fixture(
        &db,
        "UPDATE dipper_reg_indexing_agreements SET status = 3, \
         created_at = timezone('UTC', now()) - interval '2 days', \
         updated_at = timezone('UTC', now()) - interval '2 days';",
    )
    .await
    .expect("Failed to retire the fixture's agreements");
    (db, temp_db)
}

/// Record an offer to [`QUIET_INDEXER`]; see [`record_offer_to`].
async fn record_offer(
    db: &Pool<Postgres>,
    status: IndexingAgreementStatus,
    made_mins_ago: i32,
    changed_mins_ago: i32,
    accepted_mins_ago: Option<i32>,
) -> Vec<u8> {
    record_offer_to(
        db,
        QUIET_INDEXER,
        status,
        made_mins_ago,
        changed_mins_ago,
        accepted_mins_ago,
    )
    .await
}

/// Record an offer to `indexer` with an offer transaction, made `made_mins_ago` and last changed
/// `changed_mins_ago`, accepted on-chain `accepted_mins_ago` if given. Copies the rest from a
/// fixture row and returns the new row's id.
#[expect(
    clippy::expect_used,
    reason = "test setup; a failure should stop the test"
)]
async fn record_offer_to(
    db: &Pool<Postgres>,
    indexer: IndexerId,
    status: IndexingAgreementStatus,
    made_mins_ago: i32,
    changed_mins_ago: i32,
    accepted_mins_ago: Option<i32>,
) -> Vec<u8> {
    let (id,): (Vec<u8>,) = sqlx::query_as(
        r#"
        INSERT INTO dipper_reg_indexing_agreements
            (id, nonce_uuid, created_at, updated_at, status, indexing_request_id, deployment_id,
             indexer_id, indexer_url, terms, offer_tx_hash, accepted_at)
        SELECT
            decode(replace(gen_random_uuid()::text, '-', ''), 'hex'),
            gen_random_uuid(),
            timezone('UTC', now()) - make_interval(mins => $1),
            timezone('UTC', now()) - make_interval(mins => $2),
            $3,
            indexing_request_id,
            deployment_id,
            $4,
            indexer_url,
            terms,
            offer_tx_hash,
            (EXTRACT(EPOCH FROM now()) - $5::int * 60)::bigint
        FROM dipper_reg_indexing_agreements
        WHERE id = '\xcc000000000000000000000000000001'::bytea
        RETURNING id
        "#,
    )
    .bind(made_mins_ago)
    .bind(changed_mins_ago)
    .bind(status)
    .bind(indexer.as_slice())
    .bind(accepted_mins_ago)
    .fetch_one(db)
    .await
    .expect("Failed to record the offer");
    id
}

/// Those held back with a 60-minute test interval, and the count of indexers offered to.
#[expect(
    clippy::expect_used,
    reason = "test helper; a failure should stop the test"
)]
async fn withheld(db: &Pool<Postgres>) -> WithheldIndexers {
    PgRegistry::new(db.clone())
        .get_indexers_to_withhold_offers_from(60)
        .await
        .expect("Failed to get the indexers to withhold offers from")
}

/// The indexers held back with a 60-minute test interval.
async fn held_back(db: &Pool<Postgres>) -> Vec<IndexerId> {
    withheld(db).await.indexers
}

/// A round of offers that all expire before the next is made is what a brief agent restart
/// costs, so it isn't enough to hold the indexer back.
#[tokio::test]
async fn missing_1_round_of_offers_does_not_hold_an_indexer_back() {
    //* Given
    let (db, _temp_db) = registry_with_retired_fixture().await;
    for made in [17, 16, 15] {
        record_offer(&db, IndexingAgreementStatus::Expired, made, 1, None).await;
    }

    //* When
    let held = held_back(&db).await;

    //* Then
    assert!(held.is_empty(), "{held:?}");
}

#[tokio::test]
async fn an_indexer_that_missed_2_rounds_is_held_back() {
    //* Given
    let (db, _temp_db) = registry_with_retired_fixture().await;
    record_offer(&db, IndexingAgreementStatus::Expired, 35, 20, None).await;
    // Made after the first round had expired, and missed as well.
    record_offer(&db, IndexingAgreementStatus::Expired, 18, 2, None).await;

    //* When
    let held = held_back(&db).await;

    //* Then
    assert_eq!(held, vec![QUIET_INDEXER]);
}

/// Without an offer in the last 60 minutes the indexer's test is due, so it is let through until
/// that test offer is made.
#[tokio::test]
async fn an_indexer_held_back_gets_a_test_offer_after_60_minutes_with_none() {
    //* Given
    let (db, _temp_db) = registry_with_retired_fixture().await;
    record_offer(&db, IndexingAgreementStatus::Expired, 150, 135, None).await;
    record_offer(&db, IndexingAgreementStatus::Expired, 130, 115, None).await;

    //* When
    let test_due = held_back(&db).await;
    record_offer(&db, IndexingAgreementStatus::Created, 1, 1, None).await;
    let test_made = held_back(&db).await;

    //* Then
    assert!(test_due.is_empty(), "{test_due:?}");
    assert_eq!(test_made, vec![QUIET_INDEXER]);
}

/// Only misses from the last 24 hours count. A held-back indexer's missed test offers keep its
/// record fresh, so this only lets go of one nobody has offered anything for a day.
#[tokio::test]
async fn missed_offers_that_ended_over_24_hours_ago_do_not_hold_an_indexer_back() {
    //* Given
    let (db, _temp_db) = registry_with_retired_fixture().await;
    record_offer(&db, IndexingAgreementStatus::Expired, 1_560, 1_545, None).await;
    record_offer(&db, IndexingAgreementStatus::Expired, 1_540, 1_525, None).await;
    record_offer(&db, IndexingAgreementStatus::Created, 1, 1, None).await;

    //* When
    let held = held_back(&db).await;

    //* Then
    assert!(held.is_empty(), "{held:?}");
}

/// The count a caller weighs those held back against: every indexer with an offer on-chain in the
/// last 24 hours, whether still open, missed or accepted, including a miss made just before that.
#[tokio::test]
async fn counts_every_indexer_offered_to_in_the_last_24_hours() {
    //* Given
    let (db, _temp_db) = registry_with_retired_fixture().await;
    record_offer(&db, IndexingAgreementStatus::Expired, 35, 20, None).await;
    record_offer(&db, IndexingAgreementStatus::Expired, 18, 2, None).await;
    let open = indexer_id!("5555555555555555555555555555555555555555");
    record_offer_to(&db, open, IndexingAgreementStatus::Created, 5, 5, None).await;
    let missed_at_the_edge = indexer_id!("6666666666666666666666666666666666666666");
    record_offer_to(
        &db,
        missed_at_the_edge,
        IndexingAgreementStatus::Expired,
        1_450,
        1_430,
        None,
    )
    .await;
    let long_ago = indexer_id!("7777777777777777777777777777777777777777");
    record_offer_to(
        &db,
        long_ago,
        IndexingAgreementStatus::Expired,
        3_000,
        2_985,
        None,
    )
    .await;

    //* When
    let withheld = withheld(&db).await;

    //* Then
    assert_eq!(withheld.indexers, vec![QUIET_INDEXER]);
    assert_eq!(withheld.offered, 3);
}

#[tokio::test]
async fn an_acceptance_after_the_missed_offers_lets_the_indexer_back_in() {
    //* Given
    let (db, _temp_db) = registry_with_retired_fixture().await;
    let accepted = record_offer(
        &db,
        IndexingAgreementStatus::AcceptedOnChain,
        50,
        40,
        Some(40),
    )
    .await;
    record_offer(&db, IndexingAgreementStatus::Expired, 35, 20, None).await;
    record_offer(&db, IndexingAgreementStatus::Expired, 18, 2, None).await;

    //* When
    let accepted_before = held_back(&db).await;
    sqlx::query(
        "UPDATE dipper_reg_indexing_agreements \
         SET accepted_at = EXTRACT(EPOCH FROM now())::bigint - 60 WHERE id = $1",
    )
    .bind(accepted)
    .execute(&db)
    .await
    .expect("Failed to move the acceptance");
    let accepted_after = held_back(&db).await;

    //* Then
    assert_eq!(
        accepted_before,
        vec![QUIET_INDEXER],
        "an acceptance before the misses"
    );
    assert!(accepted_after.is_empty(), "{accepted_after:?}");
}

// =============================================================================
// Deadline expiration tests
// =============================================================================

#[tokio::test]
async fn get_expired_created_agreements_returns_past_deadline() {
    //* Given
    let (db, _temp_db) = temp_registry_db().await;
    run_fixture(
        &db,
        include_str!("fixtures/0003_multi_indexer_agreements.sql"),
    )
    .await
    .expect("Failed to run fixture");

    // The fixture has deadline=1700000300 which is in the past
    // Agreement 01930100-0001-7000-8000-000000000001 is Created with past deadline
    // Agreement 01930100-0002-7000-8000-000000000001 is Created with past deadline

    let registry = PgRegistry::new(db);

    //* When
    let result = registry
        .get_expired_created_agreements(100, 1800000000)
        .await
        .expect("Failed to get expired agreements");

    //* Then
    // Should return the 2 Created agreements (both have past deadlines)
    assert_eq!(
        result.len(),
        2,
        "Should return 2 expired Created agreements"
    );

    let agreement_ids: Vec<_> = result.iter().map(|a| a.id).collect();
    let expected_id_1 =
        IndexingAgreementId::from_bytes([0xaa, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 1]);
    let expected_id_2 =
        IndexingAgreementId::from_bytes([0xbb, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 1]);
    assert!(
        agreement_ids.contains(&expected_id_1),
        "Should include first Created agreement"
    );
    assert!(
        agreement_ids.contains(&expected_id_2),
        "Should include second Created agreement"
    );
}

/// The chain listener sets aside an on-chain change it kept failing to save, and that change may
/// be the offer's accept, so the offer isn't expired while it waits.
#[tokio::test]
async fn get_expired_created_agreements_skips_agreements_with_a_set_aside_change() {
    //* Given
    let (db, _temp_db) = temp_registry_db().await;
    run_fixture(
        &db,
        include_str!("fixtures/0003_multi_indexer_agreements.sql"),
    )
    .await
    .expect("Failed to run fixture");
    let registry = PgRegistry::new(db);
    let set_aside =
        IndexingAgreementId::from_bytes([0xaa, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 1]);
    let waiting =
        IndexingAgreementId::from_bytes([0xbb, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 1]);
    registry
        .record_set_aside_changes(&[SetAsideChange {
            agreement_id: set_aside,
            block: 10,
        }])
        .await
        .expect("Failed to set the change aside");

    //* When
    let expired = registry
        .get_expired_created_agreements(100, 1800000000)
        .await
        .expect("Failed to get expired agreements");

    //* Then
    let ids: Vec<_> = expired.iter().map(|a| a.id).collect();
    assert_eq!(ids, vec![waiting]);
}

#[tokio::test]
async fn get_expired_created_agreements_excludes_future_deadline() {
    //* Given
    let (db, _temp_db) = temp_registry_db().await;
    run_fixture(
        &db,
        include_str!("fixtures/0003_multi_indexer_agreements.sql"),
    )
    .await
    .expect("Failed to run fixture");

    // Update one agreement to have a future deadline (year 2100)
    let future_deadline: i64 = 4102444800; // 2100-01-01
    sqlx::query(
        r#"
        UPDATE dipper_reg_indexing_agreements
        SET terms = jsonb_set(terms::jsonb, '{deadline}', to_jsonb($1::bigint))
        WHERE id = $2
        "#,
    )
    .bind(future_deadline)
    .bind(IndexingAgreementId::from_bytes([
        0xaa, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 1,
    ]))
    .execute(&db)
    .await
    .expect("Failed to update deadline");

    let registry = PgRegistry::new(db);

    //* When
    let result = registry
        .get_expired_created_agreements(100, 1800000000)
        .await
        .expect("Failed to get expired agreements");

    //* Then
    // Should only return 1 agreement (the one with past deadline)
    assert_eq!(
        result.len(),
        1,
        "Should return only 1 expired Created agreement"
    );
    let expected_id =
        IndexingAgreementId::from_bytes([0xbb, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 1]);
    assert_eq!(
        result[0].id, expected_id,
        "Should return the past-deadline agreement"
    );
}

#[tokio::test]
async fn get_expired_created_agreements_respects_batch_size() {
    //* Given
    let (db, _temp_db) = temp_registry_db().await;
    run_fixture(
        &db,
        include_str!("fixtures/0003_multi_indexer_agreements.sql"),
    )
    .await
    .expect("Failed to run fixture");

    let registry = PgRegistry::new(db);

    //* When
    let result = registry
        .get_expired_created_agreements(1, 1800000000) // Only request 1
        .await
        .expect("Failed to get expired agreements");

    //* Then
    assert_eq!(result.len(), 1, "Should respect batch_size limit");
}

#[tokio::test]
async fn get_expired_created_agreements_excludes_non_created_status() {
    //* Given
    let (db, _temp_db) = temp_registry_db().await;
    run_fixture(
        &db,
        include_str!("fixtures/0003_multi_indexer_agreements.sql"),
    )
    .await
    .expect("Failed to run fixture");

    // The fixture also has AcceptedOnChain (status=6) and Expired (status=5) agreements
    // with past deadlines - these should NOT be returned

    let registry = PgRegistry::new(db);

    //* When
    let result = registry
        .get_expired_created_agreements(100, 1800000000)
        .await
        .expect("Failed to get expired agreements");

    //* Then
    // Verify none of the returned agreements have non-Created status
    for agreement in &result {
        assert_eq!(
            agreement.status,
            IndexingAgreementStatus::Created,
            "Should only return Created agreements"
        );
    }
}

#[tokio::test]
async fn mark_indexing_agreement_as_expired_transitions_created_to_expired() {
    //* Given
    let (db, _temp_db) = temp_registry_db().await;
    run_fixture(
        &db,
        include_str!("fixtures/0003_multi_indexer_agreements.sql"),
    )
    .await
    .expect("Failed to run fixture");
    let registry = PgRegistry::new(db);

    // Agreement in Created status
    let agreement_id =
        IndexingAgreementId::from_bytes([0xaa, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 1]);

    //* When
    let result = registry
        .mark_indexing_agreement_as_expired(&agreement_id)
        .await;

    //* Then
    result.expect("Should successfully mark as expired");

    let agreement = registry
        .get_indexing_agreement_by_id(&agreement_id)
        .await
        .expect("Failed to get agreement")
        .expect("Agreement not found");
    assert_eq!(
        agreement.status,
        IndexingAgreementStatus::Expired,
        "Status should be Expired"
    );
}

#[tokio::test]
async fn mark_indexing_agreement_as_expired_fails_if_not_created() {
    //* Given
    let (db, _temp_db) = temp_registry_db().await;
    run_fixture(
        &db,
        include_str!("fixtures/0003_multi_indexer_agreements.sql"),
    )
    .await
    .expect("Failed to run fixture");
    let registry = PgRegistry::new(db);

    // Agreement in AcceptedOnChain status (not Created)
    let agreement_id =
        IndexingAgreementId::from_bytes([0xaa, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 2]);

    //* When
    let result = registry
        .mark_indexing_agreement_as_expired(&agreement_id)
        .await;

    //* Then
    let err = result.expect_err("Should fail for non-Created agreement");
    assert!(matches!(err, Error::NoRecordsUpdated));
}

#[tokio::test]
async fn mark_indexing_agreement_as_expired_fails_if_not_found() {
    //* Given
    let (db, _temp_db) = temp_registry_db().await;
    let registry = PgRegistry::new(db);

    // Non-existent agreement
    let agreement_id =
        IndexingAgreementId::from_bytes([0xff, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0xff]);

    //* When
    let result = registry
        .mark_indexing_agreement_as_expired(&agreement_id)
        .await;

    //* Then
    let err = result.expect_err("Should fail for non-existent agreement");
    assert!(matches!(err, Error::NoRecordsUpdated));
}

#[tokio::test]
async fn mark_indexing_agreement_as_unresponsive_transitions_created_to_unresponsive() {
    //* Given
    let (db, _temp_db) = temp_registry_db().await;
    run_fixture(
        &db,
        include_str!("fixtures/0003_multi_indexer_agreements.sql"),
    )
    .await
    .expect("Failed to run fixture");
    let registry = PgRegistry::new(db);

    // Agreement in Created status
    let agreement_id =
        IndexingAgreementId::from_bytes([0xaa, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 1]);

    //* When
    let result = registry
        .mark_indexing_agreement_as_unresponsive(&agreement_id)
        .await;

    //* Then
    result.expect("Should successfully mark as unresponsive");

    let agreement = registry
        .get_indexing_agreement_by_id(&agreement_id)
        .await
        .expect("Failed to get agreement")
        .expect("Agreement not found");
    assert_eq!(
        agreement.status,
        IndexingAgreementStatus::Unresponsive,
        "Status should be Unresponsive"
    );
}

#[tokio::test]
async fn mark_indexing_agreement_as_unresponsive_fails_if_not_created() {
    //* Given
    let (db, _temp_db) = temp_registry_db().await;
    run_fixture(
        &db,
        include_str!("fixtures/0003_multi_indexer_agreements.sql"),
    )
    .await
    .expect("Failed to run fixture");
    let registry = PgRegistry::new(db);

    // Agreement in AcceptedOnChain status (not Created)
    let agreement_id =
        IndexingAgreementId::from_bytes([0xaa, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 2]);

    //* When
    let result = registry
        .mark_indexing_agreement_as_unresponsive(&agreement_id)
        .await;

    //* Then
    let err = result.expect_err("Should fail for non-Created agreement");
    assert!(matches!(err, Error::NoRecordsUpdated));
    let agreement = registry
        .get_indexing_agreement_by_id(&agreement_id)
        .await
        .expect("Failed to get agreement")
        .expect("Agreement not found");
    assert_eq!(
        agreement.status,
        IndexingAgreementStatus::AcceptedOnChain,
        "A refused row keeps its status"
    );
}

// =============================================================================
// Chain listener state tests
// =============================================================================

#[tokio::test]
async fn get_chain_listener_state_returns_none_when_not_exists() {
    //* Given
    let (db, _temp_db) = temp_registry_db().await;
    let registry = PgRegistry::new(db);

    //* When
    let result = registry.get_chain_listener_state(42161).await;

    //* Then
    let state = result.expect("Should not error");
    assert!(state.is_none(), "Should return None for non-existent chain");
}

#[tokio::test]
async fn update_chain_listener_state_creates_new_record() {
    //* Given
    let (db, _temp_db) = temp_registry_db().await;
    let registry = PgRegistry::new(db);
    let cursor_id = IndexingAgreementId::from_bytes([7u8; 16]);

    //* When
    registry
        .update_chain_listener_state(
            42161,
            12345678,
            Some(cursor_id),
            Some(1700000000),
            Some(1700000600),
        )
        .await
        .expect("Should create state");

    //* Then
    let state = registry
        .get_chain_listener_state(42161)
        .await
        .expect("Should not error")
        .expect("State should exist");
    assert_eq!(state.chain_id, 42161, "Chain ID should match");
    assert_eq!(
        state.last_processed_block, 12345678,
        "Block number should match"
    );
    assert_eq!(
        state.last_processed_id,
        Some(cursor_id),
        "Cursor id should match"
    );
    assert_eq!(
        state.last_processed_block_timestamp,
        Some(1700000000),
        "Timestamp should match"
    );
    assert_eq!(
        state.last_seen_block_timestamp,
        Some(1700000600),
        "Newest block time read should match"
    );
}

#[tokio::test]
async fn update_chain_listener_state_upserts_existing() {
    //* Given
    let (db, _temp_db) = temp_registry_db().await;
    let registry = PgRegistry::new(db);

    // Create initial state
    registry
        .update_chain_listener_state(42161, 1000, None, Some(1700000000), Some(1700000000))
        .await
        .expect("Should create state");

    //* When
    let new_id = IndexingAgreementId::from_bytes([9u8; 16]);
    registry
        .update_chain_listener_state(
            42161,
            2000,
            Some(new_id),
            Some(1700001000),
            Some(1700001600),
        )
        .await
        .expect("Should update state");

    //* Then
    let state = registry
        .get_chain_listener_state(42161)
        .await
        .expect("Should not error")
        .expect("State should exist");
    assert_eq!(
        state.last_processed_block, 2000,
        "Block number should be updated"
    );
    assert_eq!(
        state.last_processed_id,
        Some(new_id),
        "Cursor id should be updated"
    );
    assert_eq!(
        state.last_processed_block_timestamp,
        Some(1700001000),
        "Timestamp should be updated"
    );
    assert_eq!(
        state.last_seen_block_timestamp,
        Some(1700001600),
        "Newest block time read should be updated"
    );
}

#[tokio::test]
async fn set_aside_changes_are_listed_longest_set_aside_first_until_deleted() {
    //* Given
    let (db, _temp_db) = temp_registry_db().await;
    let registry = PgRegistry::new(db);
    let early = IndexingAgreementId::from_bytes([0xbb; 16]);
    let later = IndexingAgreementId::from_bytes([0xaa; 16]);
    let last = IndexingAgreementId::from_bytes([0xcc; 16]);
    registry
        .record_set_aside_changes(&[SetAsideChange {
            agreement_id: early,
            block: 10,
        }])
        .await
        .expect("Failed to record the first change");
    registry
        .record_set_aside_changes(&[
            SetAsideChange {
                agreement_id: later,
                block: 20,
            },
            SetAsideChange {
                agreement_id: last,
                block: 30,
            },
        ])
        .await
        .expect("Failed to record the later changes");

    //* When
    let listed = registry
        .get_set_aside_changes()
        .await
        .expect("Failed to list set-aside changes");
    registry
        .delete_set_aside_changes(&[early, last])
        .await
        .expect("Failed to delete set-aside changes");
    let after = registry
        .get_set_aside_changes()
        .await
        .expect("Failed to list set-aside changes");

    //* Then
    assert_eq!(
        listed,
        vec![
            SetAsideChange {
                agreement_id: early,
                block: 10,
            },
            SetAsideChange {
                agreement_id: later,
                block: 20,
            },
            SetAsideChange {
                agreement_id: last,
                block: 30,
            },
        ],
        "the first set aside comes first, though its id sorts after the next"
    );
    assert_eq!(
        after,
        vec![SetAsideChange {
            agreement_id: later,
            block: 20,
        }]
    );
}

#[tokio::test]
async fn a_change_set_aside_again_keeps_the_later_block() {
    //* Given
    let (db, _temp_db) = temp_registry_db().await;
    let registry = PgRegistry::new(db);
    let agreement_id = IndexingAgreementId::from_bytes([0xaa; 16]);
    let change_at = |block| SetAsideChange {
        agreement_id,
        block,
    };
    registry
        .record_set_aside_changes(&[change_at(20)])
        .await
        .expect("Failed to record the change");

    //* When
    registry
        .record_set_aside_changes(&[change_at(10)])
        .await
        .expect("Failed to record an earlier block");
    let after_earlier = registry
        .get_set_aside_changes()
        .await
        .expect("Failed to list set-aside changes");
    registry
        .record_set_aside_changes(&[change_at(30), change_at(40)])
        .await
        .expect("Failed to record later blocks");
    let after_later = registry
        .get_set_aside_changes()
        .await
        .expect("Failed to list set-aside changes");
    registry
        .record_set_aside_changes(&[])
        .await
        .expect("Recording nothing should not error");
    registry
        .delete_set_aside_changes(&[])
        .await
        .expect("Deleting nothing should not error");

    //* Then
    assert_eq!(after_earlier, vec![change_at(20)]);
    assert_eq!(after_later, vec![change_at(40)]);
}

// =============================================================================
// Indexer denylist tests
// =============================================================================

#[tokio::test]
async fn indexer_denylist_returns_denied_indexers() {
    //* Given
    let (db, _temp_db) = temp_registry_db().await;
    let registry = PgRegistry::new(db.clone());

    let indexer_a = indexer_id!("aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa");
    let indexer_b = indexer_id!("bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb");

    // Insert directly via SQL (simulating admin operations via kubectl)
    sqlx::query("INSERT INTO dipper_indexer_denylist (indexer_id, reason, created_by, expires_at) VALUES ($1, $2, $3, $4)")
        .bind(indexer_a.as_slice())
        .bind("Malicious behavior")
        .bind("test@example.com")
        .bind(time::OffsetDateTime::parse("3000-01-01T00:00:00Z", &time::format_description::well_known::Rfc3339).unwrap())
        .execute(&db)
        .await
        .expect("Failed to insert indexer A");
    sqlx::query("INSERT INTO dipper_indexer_denylist (indexer_id, reason, created_by, expires_at) VALUES ($1, $2, $3, $4)")
        .bind(indexer_b.as_slice())
        .bind("Poor performance")
        .bind("test@example.com")
        .bind(time::OffsetDateTime::parse("3000-01-01T00:00:00Z", &time::format_description::well_known::Rfc3339).unwrap())
        .execute(&db)
        .await
        .expect("Failed to insert indexer B");

    //* When
    let denylist = registry
        .get_indexer_denylist()
        .await
        .expect("Failed to get denylist");

    //* Then
    assert_eq!(denylist.len(), 2);
    assert!(denylist.contains(&indexer_a));
    assert!(denylist.contains(&indexer_b));
}

#[tokio::test]
async fn indexer_denylist_returns_empty_when_none_denied() {
    //* Given
    let (db, _temp_db) = temp_registry_db().await;
    let registry = PgRegistry::new(db);

    //* When
    let denylist = registry
        .get_indexer_denylist()
        .await
        .expect("Failed to get denylist");

    //* Then
    assert!(denylist.is_empty());
}

#[tokio::test]
async fn indexer_denylist_excludes_expired_entries() {
    //* Given
    let (db, _temp_db) = temp_registry_db().await;
    let registry = PgRegistry::new(db.clone());

    let active_indexer = indexer_id!("aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa");
    let expired_indexer = indexer_id!("bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb");

    // Insert an active denial (expires in year 3000)
    sqlx::query("INSERT INTO dipper_indexer_denylist (indexer_id, reason, created_by, expires_at) VALUES ($1, $2, $3, $4)")
        .bind(active_indexer.as_slice())
        .bind("Active denial")
        .bind("test@example.com")
        .bind(time::OffsetDateTime::parse("3000-01-01T00:00:00Z", &time::format_description::well_known::Rfc3339).unwrap())
        .execute(&db)
        .await
        .expect("Failed to insert active denial");

    // Insert an expired denial (expired yesterday)
    sqlx::query("INSERT INTO dipper_indexer_denylist (indexer_id, reason, created_by, expires_at) VALUES ($1, $2, $3, $4)")
        .bind(expired_indexer.as_slice())
        .bind("Expired denial")
        .bind("test@example.com")
        .bind(time::OffsetDateTime::now_utc() - time::Duration::days(1))
        .execute(&db)
        .await
        .expect("Failed to insert expired denial");

    //* When
    let denylist = registry
        .get_indexer_denylist()
        .await
        .expect("Failed to get denylist");

    //* Then
    assert_eq!(denylist.len(), 1, "Only active denial should be returned");
    assert!(denylist.contains(&active_indexer));
    assert!(
        !denylist.contains(&expired_indexer),
        "Expired denial should not be returned"
    );
}

/// Deny the indexer at `address` the way an operator does.
async fn deny(db: &Pool<Postgres>, address: &str, expires_in: &str) -> Result<(), sqlx::Error> {
    sqlx::query("CALL deny_indexer($1, 'slow', 'test@example.com', $2)")
        .bind(address)
        .bind(expires_in)
        .execute(db)
        .await
        .map(drop)
}

/// Take the indexer at `address` off the denylist the way an operator does.
async fn undeny(db: &Pool<Postgres>, address: &str) -> Result<(), sqlx::Error> {
    sqlx::query("CALL undeny_indexer($1)")
        .bind(address)
        .execute(db)
        .await
        .map(drop)
}

/// Deny the indexer at `address` from a session in the time zone `zone`.
#[expect(
    clippy::expect_used,
    reason = "test helper; a failure should stop the test"
)]
async fn deny_in_zone(db: &Pool<Postgres>, zone: &str, address: &str, expires_in: &str) {
    let mut tx = db.begin().await.expect("Failed to begin");
    sqlx::query("SELECT set_config('TimeZone', $1, true)")
        .bind(zone)
        .execute(&mut *tx)
        .await
        .expect("Failed to set the time zone");
    sqlx::query("CALL deny_indexer($1, 'slow', 'test@example.com', $2)")
        .bind(address)
        .bind(expires_in)
        .execute(&mut *tx)
        .await
        .expect("Failed to deny");
    tx.commit().await.expect("Failed to commit");
}

/// When the denial of `indexer` ends.
#[expect(
    clippy::expect_used,
    reason = "test helper; a failure should stop the test"
)]
async fn denied_until(db: &Pool<Postgres>, indexer: IndexerId) -> time::OffsetDateTime {
    let (expires_at,) =
        sqlx::query_as("SELECT expires_at FROM dipper_indexer_denylist WHERE indexer_id = $1")
            .bind(indexer.as_slice())
            .fetch_one(db)
            .await
            .expect("Failed to read the denial");
    expires_at
}

/// Whether `time` is within a minute of `from_now` from now.
fn is_about(time: time::OffsetDateTime, from_now: time::Duration) -> bool {
    (time - time::OffsetDateTime::now_utc() - from_now).abs() < time::Duration::minutes(1)
}

#[tokio::test]
async fn deny_indexer_adds_an_indexer_however_its_address_is_written() {
    //* Given
    let (db, _temp_db) = temp_registry_db().await;
    let registry = PgRegistry::new(db.clone());

    //* When
    deny(&db, "0xaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa", "30 days")
        .await
        .expect("Failed to deny an address with its 0x");
    deny(&db, "BBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBB", "30 days")
        .await
        .expect("Failed to deny an upper case address without its 0x");

    //* Then
    let denylist = registry
        .get_indexer_denylist()
        .await
        .expect("Failed to get denylist");
    assert_eq!(denylist.len(), 2);
    assert!(denylist.contains(&indexer_id!("aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa")));
    assert!(denylist.contains(&indexer_id!("bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb")));
}

#[tokio::test]
async fn deny_indexer_takes_an_interval_or_a_timestamp_and_replaces_an_earlier_denial() {
    //* Given
    let (db, _temp_db) = temp_registry_db().await;
    let address = "0xaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa";
    let indexer = indexer_id!("aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa");

    //* When
    deny(&db, address, "30 days").await.expect("an interval");
    let first = denied_until(&db, indexer).await;
    deny(&db, address, "3000-01-01").await.expect("a timestamp");
    let second = denied_until(&db, indexer).await;
    let neither = deny(&db, address, "soon").await;
    let too_long = deny(&db, address, "10000000 years").await;

    //* Then
    assert!(is_about(first, time::Duration::days(30)), "{first}");
    assert_eq!(second, time::macros::datetime!(3000-01-01 00:00 UTC));
    assert!(neither.is_err(), "an expiry that is neither is refused");
    assert_eq!(
        denied_until(&db, indexer).await,
        second,
        "a refused call changes nothing"
    );
    let too_long = too_long.expect_err("it ends too late").to_string();
    assert!(too_long.contains("out of range"), "{too_long}");
}

/// Postgres reads most dates as badly written intervals, and those in December as out of range.
#[tokio::test]
async fn deny_indexer_takes_a_date_in_any_month() {
    //* Given
    let (db, _temp_db) = temp_registry_db().await;
    let address = "0xaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa";
    let indexer = indexer_id!("aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa");

    for (date, until) in [
        ("2999-11-30", time::macros::datetime!(2999-11-30 00:00 UTC)),
        ("2999-12-31", time::macros::datetime!(2999-12-31 00:00 UTC)),
        (
            "2999-12-31 10:00",
            time::macros::datetime!(2999-12-31 10:00 UTC),
        ),
        ("12-31-2999", time::macros::datetime!(2999-12-31 00:00 UTC)),
    ] {
        //* When
        deny(&db, address, date).await.expect(date);

        //* Then
        assert_eq!(denied_until(&db, indexer).await, until, "{date}");
    }
}

#[tokio::test]
async fn deny_indexer_ends_a_denial_at_the_same_time_in_any_session_time_zone() {
    //* Given
    let (db, _temp_db) = temp_registry_db().await;

    //* When
    for (zone, address) in [
        ("Asia/Tokyo", "0xaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"),
        (
            "America/New_York",
            "0xbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb",
        ),
    ] {
        deny_in_zone(&db, zone, address, "2 hours").await;
    }

    //* Then
    let rows: Vec<(
        time::OffsetDateTime,
        time::OffsetDateTime,
        time::OffsetDateTime,
    )> = sqlx::query_as("SELECT created_at, updated_at, expires_at FROM dipper_indexer_denylist")
        .fetch_all(&db)
        .await
        .expect("Failed to read the denials");
    assert_eq!(rows.len(), 2);
    for (created_at, updated_at, expires_at) in rows {
        assert!(is_about(created_at, time::Duration::ZERO), "{created_at}");
        assert!(is_about(updated_at, time::Duration::ZERO), "{updated_at}");
        assert!(
            is_about(expires_at, time::Duration::hours(2)),
            "{expires_at}"
        );
    }
}

#[tokio::test]
async fn deny_indexer_reads_a_timestamp_without_a_zone_as_utc_in_any_session_time_zone() {
    //* Given
    let (db, _temp_db) = temp_registry_db().await;

    for zone in ["Asia/Tokyo", "America/New_York"] {
        //* When
        deny_in_zone(
            &db,
            zone,
            "0xaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",
            "3000-01-01",
        )
        .await;

        //* Then
        assert_eq!(
            denied_until(&db, indexer_id!("aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa")).await,
            time::macros::datetime!(3000-01-01 00:00 UTC),
            "{zone}"
        );
    }
}

/// Dipper reads the whole denylist at once, so a row it can't read would fail every read of it.
#[tokio::test]
async fn the_denylist_refuses_what_is_not_an_address() {
    //* Given
    let (db, _temp_db) = temp_registry_db().await;
    let registry = PgRegistry::new(db.clone());

    for not_an_address in [
        "",
        "0x1234",
        "0xaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",
        "0xaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",
        "0xzzaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",
    ] {
        //* When
        let denied = deny(&db, not_an_address, "30 days").await;
        let undenied = undeny(&db, not_an_address).await;

        //* Then
        for refused in [denied, undenied] {
            let refusal = refused.expect_err("it is refused").to_string();
            assert!(refusal.contains("not an indexer address"), "{refusal}");
        }
    }
    let inserted = sqlx::query(
        "INSERT INTO dipper_indexer_denylist (indexer_id, reason, created_by, expires_at) \
         VALUES ('\\x1234', 'slow', 'test@example.com', '3000-01-01')",
    )
    .execute(&db)
    .await;
    assert!(inserted.is_err(), "nor is one inserted by hand allowed");
    assert!(
        registry
            .get_indexer_denylist()
            .await
            .expect("the denylist can still be read")
            .is_empty()
    );
}

#[tokio::test]
async fn undeny_indexer_removes_a_denial_and_says_so_when_there_is_none() {
    //* Given
    let (db, _temp_db) = temp_registry_db().await;
    let registry = PgRegistry::new(db.clone());
    let address = "0xaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa";
    deny(&db, address, "30 days").await.expect("Failed to deny");

    //* When
    let other = undeny(&db, "0xbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb").await;
    let removed = undeny(&db, address).await;
    let again = undeny(&db, address).await;

    //* Then
    removed.expect("a denied indexer is removed");
    for missing in [other, again] {
        let refusal = missing.expect_err("there was none").to_string();
        assert!(refusal.contains("not on the denylist"), "{refusal}");
    }
    assert!(
        registry
            .get_indexer_denylist()
            .await
            .expect("Failed to get denylist")
            .is_empty()
    );
}

// =============================================================================
// Reassessment query tests
// =============================================================================

#[tokio::test]
async fn get_open_indexing_requests_for_reassessment_filters_by_age_and_status() {
    //* Given
    let (db, _temp_db) = temp_registry_db().await;
    run_fixture(&db, include_str!("fixtures/0004_reassessment_requests.sql"))
        .await
        .expect("Failed to run fixture");
    let registry = PgRegistry::new(db);

    //* When
    // Use 1 hour (3600 seconds) min age
    let requests = registry
        .get_open_indexing_requests_for_reassessment(3600, 0)
        .await
        .expect("Failed to get requests for reassessment");

    //* Then
    // Should return 3 requests: #1, #2, #5 (all OPEN and older than 1 hour)
    // Should NOT include #3 (too new) or #4 (canceled status)
    assert_eq!(requests.len(), 3, "Expected 3 eligible requests");

    // All should be OPEN status
    assert!(
        requests
            .iter()
            .all(|r| r.status == IndexingRequestStatus::Open),
        "All requests should have OPEN status"
    );

    // Request #3 (created 5 min ago) should NOT be included
    let new_request_id: IndexingRequestId = uuid!("01940003-0003-7000-0003-000000000003").into();
    assert!(
        !requests.iter().any(|r| r.id == new_request_id),
        "New request should not be included"
    );

    // Request #4 (canceled) should NOT be included
    let canceled_request_id: IndexingRequestId =
        uuid!("01940004-0004-7000-0004-000000000004").into();
    assert!(
        !requests.iter().any(|r| r.id == canceled_request_id),
        "Canceled request should not be included"
    );
}

#[tokio::test]
async fn get_open_indexing_requests_for_reassessment_orders_by_updated_at() {
    //* Given
    let (db, _temp_db) = temp_registry_db().await;
    run_fixture(&db, include_str!("fixtures/0004_reassessment_requests.sql"))
        .await
        .expect("Failed to run fixture");
    let registry = PgRegistry::new(db);

    //* When
    let requests = registry
        .get_open_indexing_requests_for_reassessment(3600, 0)
        .await
        .expect("Failed to get requests for reassessment");

    //* Then
    // Oldest update first: request #5 (3 hours ago), #2 (2 hours ago), then #1 (30 minutes ago).
    let expected_order: Vec<IndexingRequestId> = vec![
        uuid!("01940005-0005-7000-0005-000000000005").into(),
        uuid!("01940002-0002-7000-0002-000000000002").into(),
        uuid!("01940001-0001-7000-0001-000000000001").into(),
    ];

    let actual_order: Vec<IndexingRequestId> = requests.iter().map(|r| r.id).collect();
    assert_eq!(
        actual_order, expected_order,
        "Requests should be ordered by updated_at ASC"
    );
}

#[tokio::test]
async fn get_open_indexing_requests_for_reassessment_respects_batch_size() {
    //* Given
    let (db, _temp_db) = temp_registry_db().await;
    run_fixture(&db, include_str!("fixtures/0004_reassessment_requests.sql"))
        .await
        .expect("Failed to run fixture");
    let registry = PgRegistry::new(db);

    //* When
    // Request batch size of 2
    let requests = registry
        .get_open_indexing_requests_for_reassessment(3600, 2)
        .await
        .expect("Failed to get requests for reassessment");

    //* Then
    // Should return exactly 2 requests (limited by batch size)
    assert_eq!(requests.len(), 2, "Expected 2 requests (batch size limit)");

    // Should be the 2 oldest by updated_at
    let expected_ids: HashSet<IndexingRequestId> = [
        uuid!("01940005-0005-7000-0005-000000000005").into(),
        uuid!("01940002-0002-7000-0002-000000000002").into(),
    ]
    .into_iter()
    .collect();

    let actual_ids: HashSet<IndexingRequestId> = requests.iter().map(|r| r.id).collect();
    assert_eq!(
        actual_ids, expected_ids,
        "Should return the 2 oldest eligible requests"
    );
}

#[tokio::test]
async fn get_open_indexing_requests_for_reassessment_returns_empty_when_none_eligible() {
    //* Given
    let (db, _temp_db) = temp_registry_db().await;
    run_fixture(&db, include_str!("fixtures/0004_reassessment_requests.sql"))
        .await
        .expect("Failed to run fixture");
    let registry = PgRegistry::new(db);

    //* When
    // Use very long min age (1 week = 604800 seconds) so nothing qualifies
    let requests = registry
        .get_open_indexing_requests_for_reassessment(604800, 0)
        .await
        .expect("Failed to get requests for reassessment");

    //* Then
    assert!(
        requests.is_empty(),
        "No requests should be old enough for reassessment"
    );
}

#[tokio::test]
async fn get_open_indexing_requests_for_reassessment_zero_batch_returns_all() {
    //* Given
    let (db, _temp_db) = temp_registry_db().await;
    run_fixture(&db, include_str!("fixtures/0004_reassessment_requests.sql"))
        .await
        .expect("Failed to run fixture");
    let registry = PgRegistry::new(db);

    //* When
    // batch_size = 0 should return all eligible
    let requests = registry
        .get_open_indexing_requests_for_reassessment(3600, 0)
        .await
        .expect("Failed to get requests for reassessment");

    //* Then
    assert_eq!(requests.len(), 3, "Expected all 3 eligible requests");
}

// =============================================================================
// DIPs info watcher DB operation tests
// =============================================================================

#[tokio::test]
async fn get_indexers_with_accepted_agreements_lists_each_holder_once() {
    //* Given
    let (db, _temp_db) = temp_registry_db().await;
    run_fixture(
        &db,
        include_str!("fixtures/0003_multi_indexer_agreements.sql"),
    )
    .await
    .expect("Failed to run fixture");
    // Indexer 0x1111 holds 2 accepted agreements and indexer 0x2222 holds 1; indexer 0x3333's
    // only agreement expired.
    run_fixture(
        &db,
        r#"
        UPDATE dipper_reg_indexing_agreements SET status = 6
        WHERE id IN ('\xaa000000000000000000000000000001'::bytea,
                     '\xbb000000000000000000000000000001'::bytea);
        "#,
    )
    .await
    .expect("Failed to set up accepted agreements");
    let registry = PgRegistry::new(db);

    //* When
    let indexers: HashSet<IndexerId> = registry
        .get_indexers_with_accepted_agreements()
        .await
        .expect("Failed to get indexers with accepted agreements")
        .into_iter()
        .collect();

    //* Then
    assert_eq!(
        indexers,
        HashSet::from([
            indexer_id!("1111111111111111111111111111111111111111"),
            indexer_id!("2222222222222222222222222222222222222222"),
        ])
    );
}

#[tokio::test]
async fn record_dips_info_checks_adds_up_missing_time_until_an_indexer_answers() {
    //* Given
    let (db, _temp_db) = temp_registry_db().await;
    let registry = PgRegistry::new(db);
    let indexer_a = indexer_id!("aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa");
    let indexer_b = indexer_id!("bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb");

    //* When
    registry
        .record_dips_info_checks(&[indexer_a, indexer_b], 300)
        .await
        .expect("Failed to record first cycle");
    let second = registry
        .record_dips_info_checks(&[indexer_a, indexer_b], 600)
        .await
        .expect("Failed to record second cycle");
    let third = registry
        .record_dips_info_checks(&[indexer_a], 300)
        .await
        .expect("Failed to record third cycle");

    //* Then
    assert_eq!(second.missing.get(&indexer_a), Some(&900));
    assert_eq!(second.missing.get(&indexer_b), Some(&900));
    assert!(second.cleared.is_empty());
    assert_eq!(third.missing, HashMap::from([(indexer_a, 1200)]));
    assert_eq!(
        third.cleared,
        HashMap::from([(indexer_b, 900)]),
        "indexer B answered, so its count is forgotten"
    );
}

#[tokio::test]
async fn record_dips_info_checks_with_no_indexer_missing_forgets_them_all() {
    //* Given
    let (db, _temp_db) = temp_registry_db().await;
    let registry = PgRegistry::new(db);
    let indexer_a = indexer_id!("aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa");
    registry
        .record_dips_info_checks(&[indexer_a], 300)
        .await
        .expect("Failed to record first cycle");

    //* When
    let checks = registry
        .record_dips_info_checks(&[], 300)
        .await
        .expect("Failed to record second cycle");
    let after = registry
        .record_dips_info_checks(&[indexer_a], 0)
        .await
        .expect("Failed to record third cycle");

    //* Then
    assert!(checks.missing.is_empty());
    assert_eq!(checks.cleared, HashMap::from([(indexer_a, 300)]));
    assert_eq!(
        after.missing,
        HashMap::from([(indexer_a, 0)]),
        "a forgotten indexer starts again from 0"
    );
}

#[tokio::test]
async fn a_dips_info_block_denies_an_indexer_until_it_lapses_or_the_indexer_answers() {
    //* Given
    let (db, _temp_db) = temp_registry_db().await;
    let registry = PgRegistry::new(db);
    let blocked = indexer_id!("aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa");
    let lapsed = indexer_id!("bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb");
    let answered = indexer_id!("cccccccccccccccccccccccccccccccccccccccc");
    registry
        .record_dips_info_checks(&[blocked, lapsed, answered], 48 * 3600)
        .await
        .expect("Failed to record missing DIPs info");

    //* When
    let first = registry
        .block_missing_dips_info(&[blocked, answered], 900)
        .await
        .expect("Failed to block");
    let renewed = registry
        .block_missing_dips_info(&[blocked], 1200)
        .await
        .expect("Failed to renew the block");
    registry
        .block_missing_dips_info(&[lapsed], 0)
        .await
        .expect("Failed to set a block already over");
    let while_missing = registry
        .get_indexer_denylist()
        .await
        .expect("Failed to get the denylist");
    let blocks = registry
        .get_dips_info_blocks()
        .await
        .expect("Failed to get the blocks");
    registry
        .record_dips_info_checks(&[blocked, lapsed], 300)
        .await
        .expect("Failed to record the answer");
    let after_answer = registry
        .get_indexer_denylist()
        .await
        .expect("Failed to get the denylist");
    let lapsed_renewed = registry
        .block_missing_dips_info(&[lapsed], 900)
        .await
        .expect("Failed to renew a lapsed block");
    let unknown = registry
        .block_missing_dips_info(&[answered], 900)
        .await
        .expect("Failed to block an indexer with no missing row");

    //* Then
    assert_eq!(
        first.into_iter().collect::<HashSet<_>>(),
        HashSet::from([blocked, answered])
    );
    assert!(renewed.is_empty(), "renewing a block isn't a new one");
    assert_eq!(
        while_missing.into_iter().collect::<HashSet<_>>(),
        HashSet::from([blocked, answered]),
        "a block already over denies nobody"
    );
    assert_eq!(
        blocks.into_iter().collect::<HashSet<_>>(),
        HashSet::from([blocked, answered])
    );
    assert_eq!(
        after_answer,
        vec![blocked],
        "answering removes the row and its block"
    );
    assert!(
        lapsed_renewed.is_empty(),
        "renewing a lapsed block isn't a new one either"
    );
    assert!(
        unknown.is_empty(),
        "only an indexer still missing its DIPs info is blocked"
    );
}

// =============================================================================
// Liveness checker DB operation tests
// =============================================================================

#[tokio::test]
async fn test_get_accepted_on_chain_agreements() {
    //* Given
    let (db, _temp_db) = temp_registry_db().await;
    run_fixture(&db, include_str!("fixtures/0002_indexing_agreements.sql"))
        .await
        .expect("Failed to run fixture");
    let registry = PgRegistry::new(db);

    //* When
    let agreements = registry
        .get_accepted_on_chain_agreements(10)
        .await
        .expect("Failed to get AcceptedOnChain agreements");

    //* Then
    assert_eq!(
        agreements.len(),
        1,
        "Expected exactly 1 AcceptedOnChain agreement"
    );
    let agreement = &agreements[0];
    assert_eq!(
        agreement.status,
        IndexingAgreementStatus::AcceptedOnChain,
        "Status should be AcceptedOnChain"
    );
    assert!(
        agreement.last_block_height.is_none(),
        "last_block_height should be None before first liveness check"
    );
    assert!(
        agreement.last_progress_at.is_none(),
        "last_progress_at should be None before first liveness check"
    );
}

#[tokio::test]
async fn get_accepted_on_chain_agreements_adds_1_of_each_indexer_the_batch_leaves_out() {
    //* Given
    let (db, _temp_db) = temp_registry_db().await;
    run_fixture(
        &db,
        include_str!("fixtures/0003_multi_indexer_agreements.sql"),
    )
    .await
    .expect("Failed to run fixture");
    // Indexer A holds 2 accepted agreements that stalled days ago; indexer B holds 1 that
    // progressed a minute ago.
    run_fixture(
        &db,
        r#"
        UPDATE dipper_reg_indexing_agreements
        SET status = 6, last_block_height = 1, last_progress_at = now() - interval '3 days'
        WHERE id = '\xaa000000000000000000000000000001'::bytea;
        UPDATE dipper_reg_indexing_agreements
        SET last_block_height = 1, last_progress_at = now() - interval '2 days'
        WHERE id = '\xaa000000000000000000000000000002'::bytea;
        UPDATE dipper_reg_indexing_agreements
        SET status = 6, last_block_height = 1, last_progress_at = now() - interval '1 minute'
        WHERE id = '\xbb000000000000000000000000000001'::bytea;
        "#,
    )
    .await
    .expect("Failed to set up accepted agreements");
    let registry = PgRegistry::new(db);

    //* When
    let agreements = registry
        .get_accepted_on_chain_agreements(1)
        .await
        .expect("Failed to get AcceptedOnChain agreements");

    //* Then
    let ids: Vec<IndexingAgreementId> = agreements.iter().map(|a| a.id).collect();
    assert_eq!(
        ids,
        vec![
            IndexingAgreementId::from_bytes([0xaa, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 1]),
            IndexingAgreementId::from_bytes([0xbb, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 1]),
        ],
        "the batch of 1 stalest, then 1 of indexer B, which the batch left out"
    );
}

#[tokio::test]
async fn test_update_agreement_sync_progress() {
    //* Given
    let (db, _temp_db) = temp_registry_db().await;
    run_fixture(&db, include_str!("fixtures/0002_indexing_agreements.sql"))
        .await
        .expect("Failed to run fixture");
    let registry = PgRegistry::new(db);

    // AcceptedOnChain agreement from fixture 0002
    let agreement_id =
        IndexingAgreementId::from_bytes([0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 3]);
    let now = time::OffsetDateTime::now_utc();

    //* When
    registry
        .update_agreement_sync_progress(&agreement_id, 99999, now)
        .await
        .expect("Failed to update sync progress");

    //* Then
    let agreement = registry
        .get_indexing_agreement_by_id(&agreement_id)
        .await
        .expect("Failed to re-fetch agreement")
        .expect("Agreement not found");

    assert_eq!(
        agreement.last_block_height,
        Some(99999),
        "last_block_height should be updated"
    );
    assert!(
        agreement.last_progress_at.is_some(),
        "last_progress_at should be set"
    );
}

#[tokio::test]
async fn test_count_active_agreements_by_deployment() {
    //* Given
    // Fixture 0002 has 1 Created + 1 AcceptedOnChain for the same deployment
    let (db, _temp_db) = temp_registry_db().await;
    run_fixture(&db, include_str!("fixtures/0002_indexing_agreements.sql"))
        .await
        .expect("Failed to run fixture");
    let registry = PgRegistry::new(db);

    //* When
    let counts = registry
        .count_active_agreements_by_deployment()
        .await
        .expect("Failed to count active agreements by deployment");

    //* Then
    let deployment: DeploymentId = "QmUzRg2HHMpbgf6Q4VHKNDbtBEJnyp5JWCh2gUX9AV6jXv"
        .parse()
        .unwrap();
    let count = counts.get(&deployment).copied().unwrap_or(0);
    assert_eq!(
        count, 2,
        "Expected 2 active agreements (1 Created + 1 AcceptedOnChain)"
    );
}

/// Start abandoning fixture 0002's accepted agreement, then end it the way `end` does.
#[expect(
    clippy::expect_used,
    reason = "a test helper fails its test on any error"
)]
async fn abandon_then_end<F>(end: F) -> (Result<(), Error>, IndexingAgreementStatus)
where
    F: AsyncFnOnce(&PgRegistry, &IndexingAgreementId),
{
    let (db, _temp_db) = temp_registry_db().await;
    run_fixture(&db, include_str!("fixtures/0002_indexing_agreements.sql"))
        .await
        .expect("Failed to run fixture");
    let registry = PgRegistry::new(db);
    let agreement_id =
        IndexingAgreementId::from_bytes([0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 3]);
    registry
        .mark_indexing_agreement_as_abandoning(&agreement_id)
        .await
        .expect("an accepted agreement can be abandoned");
    let listed = registry
        .get_cancelling_agreements(100, 10, 0)
        .await
        .expect("cancelling query");
    let marked = listed
        .iter()
        .find(|cancelling| cancelling.agreement.id == agreement_id)
        .expect("the abandoned agreement is being cancelled");
    assert!(marked.abandoned);

    end(&registry, &agreement_id).await;

    let again = registry
        .mark_indexing_agreement_as_abandoning(&agreement_id)
        .await;
    let ended = registry
        .get_indexing_agreement_by_id(&agreement_id)
        .await
        .expect("agreement query")
        .expect("agreement");
    (again, ended.status)
}

#[tokio::test]
async fn an_abandoned_agreement_dipper_cancels_ends_abandoned() {
    let (again, status) = abandon_then_end(async |registry, id| {
        registry
            .mark_indexing_agreement_as_abandoned_by_indexer(id)
            .await
            .expect("dipper's cancel confirmed");
    })
    .await;

    assert_eq!(status, IndexingAgreementStatus::AbandonedByIndexer);
    assert!(
        matches!(again, Err(Error::NoRecordsUpdated)),
        "got {again:?}"
    );
}

#[tokio::test]
async fn the_requester_mark_writes_its_own_status_whatever_the_abandoned_flag() {
    // The caller picks the end status, so it logs the one written.
    let (_, status) = abandon_then_end(async |registry, id| {
        registry
            .mark_indexing_agreement_as_canceled_by_requester(id)
            .await
            .expect("marked");
    })
    .await;

    assert_eq!(status, IndexingAgreementStatus::CanceledByRequester);
}

#[tokio::test]
async fn an_abandoned_agreement_the_listener_sees_cancelled_in_a_batch_ends_abandoned() {
    let (_, status) = abandon_then_end(async |registry, id| {
        let items = [ReconciliationItem {
            agreement_id: *id,
            change: Reconciliation::Cancel(CancelKind::ByRequester),
            audit: ReconciliationAudit::default(),
        }];
        let outcomes = registry
            .apply_reconciliation_batch(&items)
            .await
            .expect("reconciliation");
        assert!(outcomes[id].did_cancel);
    })
    .await;

    assert_eq!(status, IndexingAgreementStatus::AbandonedByIndexer);
}

#[tokio::test]
async fn an_abandoned_agreement_the_listener_sees_cancelled_ends_abandoned() {
    let (_, status) = abandon_then_end(async |registry, id| {
        let outcome = registry
            .apply_reconciliation(id, Reconciliation::Cancel(CancelKind::ByRequester))
            .await
            .expect("reconciliation");
        assert!(outcome.did_cancel);
    })
    .await;

    assert_eq!(status, IndexingAgreementStatus::AbandonedByIndexer);
}

// =============================================================================
// Rejection reason storage tests
// =============================================================================

#[tokio::test]
async fn mark_indexing_agreement_as_rejected_stores_price_too_low_reason() {
    //* Given
    let (db, _temp_db) = temp_registry_db().await;
    run_fixture(
        &db,
        include_str!("fixtures/0003_multi_indexer_agreements.sql"),
    )
    .await
    .expect("Failed to run fixture");
    let registry = PgRegistry::new(db);

    // Agreement in Created status
    let agreement_id =
        IndexingAgreementId::from_bytes([0xaa, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 1]);

    //* When
    let result = registry
        .mark_indexing_agreement_as_rejected(&agreement_id, Some("PRICE_TOO_LOW"))
        .await;

    //* Then
    result.expect("Should successfully mark as rejected");

    let agreement = registry
        .get_indexing_agreement_by_id(&agreement_id)
        .await
        .expect("Failed to get agreement")
        .expect("Agreement not found");
    assert_eq!(
        agreement.status,
        IndexingAgreementStatus::Rejected,
        "Status should be Rejected"
    );
    assert_eq!(
        agreement.rejection_reason.as_deref(),
        Some("PRICE_TOO_LOW"),
        "Rejection reason should be stored"
    );
}

#[tokio::test]
async fn mark_indexing_agreement_as_rejected_stores_other_reason() {
    //* Given
    let (db, _temp_db) = temp_registry_db().await;
    run_fixture(
        &db,
        include_str!("fixtures/0003_multi_indexer_agreements.sql"),
    )
    .await
    .expect("Failed to run fixture");
    let registry = PgRegistry::new(db);

    // Agreement in Created status
    let agreement_id =
        IndexingAgreementId::from_bytes([0xaa, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 1]);

    //* When
    let result = registry
        .mark_indexing_agreement_as_rejected(&agreement_id, Some("OTHER"))
        .await;

    //* Then
    result.expect("Should successfully mark as rejected");

    let agreement = registry
        .get_indexing_agreement_by_id(&agreement_id)
        .await
        .expect("Failed to get agreement")
        .expect("Agreement not found");
    assert_eq!(
        agreement.status,
        IndexingAgreementStatus::Rejected,
        "Status should be Rejected"
    );
    assert_eq!(
        agreement.rejection_reason.as_deref(),
        Some("OTHER"),
        "Rejection reason should be stored"
    );
}

// =============================================================================
// Differentiated lookback window tests
// =============================================================================

#[tokio::test]
async fn get_declined_indexers_price_too_low_excluded_after_1_day() {
    //* Given
    let (db, _temp_db) = temp_registry_db().await;
    run_fixture(
        &db,
        include_str!("fixtures/0003_multi_indexer_agreements.sql"),
    )
    .await
    .expect("Failed to run fixture");

    // Mark an agreement as rejected with PRICE_TOO_LOW and set updated_at to 2 days ago
    let agreement_id =
        IndexingAgreementId::from_bytes([0xaa, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 1]);
    sqlx::query(
        r#"
        UPDATE dipper_reg_indexing_agreements
        SET status = 7, rejection_reason = 'PRICE_TOO_LOW', updated_at = timezone('UTC', now()) - interval '2 days'
        WHERE id = $1
        "#,
    )
    .bind(agreement_id)
    .execute(&db)
    .await
    .expect("Failed to update agreement");

    let registry = PgRegistry::new(db);

    //* When
    // With 30-day default lookback and 1-day price lookback, the 2-day-old PRICE_TOO_LOW
    // rejection should NOT be included (it's outside the 1-day window)
    let result = registry
        .get_declined_indexers_by_deployment(30, 1, 5, 1)
        .await
        .expect("Failed to get declined indexers");

    //* Then
    // The PRICE_TOO_LOW rejection is 2 days old, which is outside the 1-day window
    // Only CanceledByIndexer (for deployment 3c) and Expired (for deployment 5e) remain
    let deployment_1a: DeploymentId = "QmAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA1a"
        .parse()
        .unwrap();
    assert!(
        !result.contains_key(&deployment_1a),
        "2-day-old PRICE_TOO_LOW rejection should not be in declined list (outside 1-day window)"
    );
}

#[tokio::test]
async fn get_declined_indexers_price_too_low_included_within_1_day() {
    //* Given
    let (db, _temp_db) = temp_registry_db().await;
    run_fixture(
        &db,
        include_str!("fixtures/0003_multi_indexer_agreements.sql"),
    )
    .await
    .expect("Failed to run fixture");

    // Mark an agreement as rejected with PRICE_TOO_LOW (just now, so within 1-day window)
    let agreement_id =
        IndexingAgreementId::from_bytes([0xaa, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 1]);
    sqlx::query(
        r#"
        UPDATE dipper_reg_indexing_agreements
        SET status = 7, rejection_reason = 'PRICE_TOO_LOW', updated_at = timezone('UTC', now())
        WHERE id = $1
        "#,
    )
    .bind(agreement_id)
    .execute(&db)
    .await
    .expect("Failed to update agreement");

    let registry = PgRegistry::new(db);

    //* When
    let result = registry
        .get_declined_indexers_by_deployment(30, 1, 5, 1)
        .await
        .expect("Failed to get declined indexers");

    //* Then
    // The PRICE_TOO_LOW rejection is fresh (within the 1-day window)
    let deployment_1a: DeploymentId = "QmAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA1a"
        .parse()
        .unwrap();
    let indexer_a = indexer_id!("1111111111111111111111111111111111111111");
    assert!(
        result.contains_key(&deployment_1a),
        "Fresh PRICE_TOO_LOW rejection should be in declined list"
    );
    let declined = result.get(&deployment_1a).expect("Deployment not found");
    assert!(
        declined.contains(&indexer_a),
        "Indexer A should be in declined list for deployment 1a"
    );
}

#[tokio::test]
async fn get_declined_indexers_other_reason_uses_30_day_window() {
    //* Given
    let (db, _temp_db) = temp_registry_db().await;
    run_fixture(
        &db,
        include_str!("fixtures/0003_multi_indexer_agreements.sql"),
    )
    .await
    .expect("Failed to run fixture");

    // Mark an agreement as rejected with OTHER and set updated_at to 15 days ago
    let agreement_id =
        IndexingAgreementId::from_bytes([0xaa, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 1]);
    sqlx::query(
        r#"
        UPDATE dipper_reg_indexing_agreements
        SET status = 7, rejection_reason = 'OTHER', updated_at = timezone('UTC', now()) - interval '15 days'
        WHERE id = $1
        "#,
    )
    .bind(agreement_id)
    .execute(&db)
    .await
    .expect("Failed to update agreement");

    let registry = PgRegistry::new(db);

    //* When
    // With 30-day default lookback, the 15-day-old OTHER rejection should be included
    let result = registry
        .get_declined_indexers_by_deployment(30, 1, 5, 1)
        .await
        .expect("Failed to get declined indexers");

    //* Then
    let deployment_1a: DeploymentId = "QmAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA1a"
        .parse()
        .unwrap();
    let indexer_a = indexer_id!("1111111111111111111111111111111111111111");
    assert!(
        result.contains_key(&deployment_1a),
        "15-day-old OTHER rejection should be in declined list (within 30-day window)"
    );
    let declined = result.get(&deployment_1a).expect("Deployment not found");
    assert!(
        declined.contains(&indexer_a),
        "Indexer A should be in declined list"
    );
}

#[tokio::test]
async fn get_declined_indexers_other_reason_excluded_after_30_days() {
    //* Given
    let (db, _temp_db) = temp_registry_db().await;
    run_fixture(
        &db,
        include_str!("fixtures/0003_multi_indexer_agreements.sql"),
    )
    .await
    .expect("Failed to run fixture");

    // Mark an agreement as rejected with OTHER and set updated_at to 31 days ago
    let agreement_id =
        IndexingAgreementId::from_bytes([0xaa, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 1]);
    sqlx::query(
        r#"
        UPDATE dipper_reg_indexing_agreements
        SET status = 7, rejection_reason = 'OTHER', updated_at = timezone('UTC', now()) - interval '31 days'
        WHERE id = $1
        "#,
    )
    .bind(agreement_id)
    .execute(&db)
    .await
    .expect("Failed to update agreement");

    // Also move the existing CanceledByIndexer and Expired agreements outside the window
    sqlx::query(
        r#"
        UPDATE dipper_reg_indexing_agreements
        SET updated_at = timezone('UTC', now()) - interval '31 days'
        WHERE status IN (4, 5)
        "#,
    )
    .execute(&db)
    .await
    .expect("Failed to update agreements");

    let registry = PgRegistry::new(db);

    //* When
    let result = registry
        .get_declined_indexers_by_deployment(30, 1, 5, 1)
        .await
        .expect("Failed to get declined indexers");

    //* Then
    // All rejections are now 31 days old, outside both windows
    assert!(
        result.is_empty(),
        "31-day-old OTHER rejection should not be in declined list (outside 30-day window)"
    );
}

/// A dipper-caused expiry moves to the 5 minute window rather than out of the query entirely,
/// so inside that window the indexer still counts as declined and a reassessment seconds later
/// does not hand them the same deployment while our submission path is still failing.
#[tokio::test]
async fn get_declined_indexers_expiry_without_offer_tx_included_within_5_minutes() {
    //* Given
    let (db, _temp_db) = temp_registry_db().await;
    run_fixture(
        &db,
        include_str!("fixtures/0003_multi_indexer_agreements.sql"),
    )
    .await
    .expect("Failed to run fixture");

    // Age everything the fixture provides out of every window, so only the row under test
    // can appear in the result.
    sqlx::query(
        r#"
        UPDATE dipper_reg_indexing_agreements
        SET updated_at = timezone('UTC', now()) - interval '31 days'
        "#,
    )
    .execute(&db)
    .await
    .expect("Failed to age the fixture agreements");

    let agreement_id =
        IndexingAgreementId::from_bytes([0xaa, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 1]);
    sqlx::query(
        r#"
        UPDATE dipper_reg_indexing_agreements
        SET status = 5, rejection_reason = NULL, offer_tx_hash = NULL,
            updated_at = timezone('UTC', now()) - interval '1 minute'
        WHERE id = $1
        "#,
    )
    .bind(agreement_id)
    .execute(&db)
    .await
    .expect("Failed to update agreement");

    let registry = PgRegistry::new(db);

    //* When
    let result = registry
        .get_declined_indexers_by_deployment(30, 1, 5, 1)
        .await
        .expect("Failed to get declined indexers");

    //* Then
    let deployment_1a: DeploymentId = "QmAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA1a"
        .parse()
        .unwrap();
    let indexer_a = indexer_id!("1111111111111111111111111111111111111111");
    let declined = result
        .get(&deployment_1a)
        .expect("Deployment 1a should be in the declined list");
    assert!(
        declined.contains(&indexer_a),
        "an expiry we caused should still count within the 5 minute window, got {declined:?}"
    );
}

/// An expiry with no offer transaction means we never landed the offer, so the indexer never
/// had one to accept and must not be benched for a month over it. On 2026-07-29 exactly this
/// benched a willing indexer for 30 days because our RPC provider answered HTTP 500.
#[tokio::test]
async fn get_declined_indexers_expiry_without_offer_tx_excluded_after_5_minutes() {
    //* Given
    let (db, _temp_db) = temp_registry_db().await;
    run_fixture(
        &db,
        include_str!("fixtures/0003_multi_indexer_agreements.sql"),
    )
    .await
    .expect("Failed to run fixture");

    // Age everything the fixture provides out of every window, so only the row under test
    // can appear in the result.
    sqlx::query(
        r#"
        UPDATE dipper_reg_indexing_agreements
        SET updated_at = timezone('UTC', now()) - interval '31 days'
        "#,
    )
    .execute(&db)
    .await
    .expect("Failed to age the fixture agreements");

    let agreement_id =
        IndexingAgreementId::from_bytes([0xaa, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 1]);
    sqlx::query(
        r#"
        UPDATE dipper_reg_indexing_agreements
        SET status = 5, rejection_reason = NULL, offer_tx_hash = NULL,
            updated_at = timezone('UTC', now()) - interval '1 hour'
        WHERE id = $1
        "#,
    )
    .bind(agreement_id)
    .execute(&db)
    .await
    .expect("Failed to update agreement");

    let registry = PgRegistry::new(db);

    //* When
    let result = registry
        .get_declined_indexers_by_deployment(30, 1, 5, 1)
        .await
        .expect("Failed to get declined indexers");

    //* Then
    assert!(
        result.is_empty(),
        "an expiry we caused must not bench the indexer, got {result:?}"
    );
}

/// The mirror case: the offer did land, so the indexer had one on chain and let the window
/// close, which is their decision and earns a missed-offer bench (1 day for a 1st miss).
#[tokio::test]
async fn get_declined_indexers_expiry_with_offer_tx_benches_the_indexer() {
    //* Given
    let (db, _temp_db) = temp_registry_db().await;
    run_fixture(
        &db,
        include_str!("fixtures/0003_multi_indexer_agreements.sql"),
    )
    .await
    .expect("Failed to run fixture");

    sqlx::query(
        r#"
        UPDATE dipper_reg_indexing_agreements
        SET updated_at = timezone('UTC', now()) - interval '31 days'
        "#,
    )
    .execute(&db)
    .await
    .expect("Failed to age the fixture agreements");

    let agreement_id =
        IndexingAgreementId::from_bytes([0xaa, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 1]);
    sqlx::query(
        r#"
        UPDATE dipper_reg_indexing_agreements
        SET status = 5, rejection_reason = NULL,
            offer_tx_hash = decode(repeat('11', 32), 'hex'),
            updated_at = timezone('UTC', now()) - interval '1 hour'
        WHERE id = $1
        "#,
    )
    .bind(agreement_id)
    .execute(&db)
    .await
    .expect("Failed to update agreement");

    let registry = PgRegistry::new(db);

    //* When
    let result = registry
        .get_declined_indexers_by_deployment(30, 1, 5, 1)
        .await
        .expect("Failed to get declined indexers");

    //* Then
    let deployment_1a: DeploymentId = "QmAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA1a"
        .parse()
        .unwrap();
    let indexer_a = indexer_id!("1111111111111111111111111111111111111111");
    let declined = result
        .get(&deployment_1a)
        .expect("Deployment 1a should be in the declined list");
    assert!(
        declined.contains(&indexer_a),
        "an expiry after the offer landed should still bench the indexer, got {declined:?}"
    );
}

/// A registry holding only the agreements a missed-offer test adds: the fixture's rows are moved
/// out of every bench, and serve only as the template new rows copy their terms from.
#[expect(
    clippy::expect_used,
    reason = "a test helper: a failed step should fail the test that called it"
)]
async fn missed_offer_registry() -> (PgRegistry, Pool<Postgres>, PgTempDB) {
    let (db, temp_db) = temp_registry_db().await;
    run_fixture(
        &db,
        include_str!("fixtures/0003_multi_indexer_agreements.sql"),
    )
    .await
    .expect("Failed to run fixture");
    sqlx::query("UPDATE dipper_reg_indexing_agreements SET status = 3")
        .execute(&db)
        .await
        .expect("Failed to retire the fixture agreements");
    (PgRegistry::new(db.clone()), db, temp_db)
}

/// Indexer A, whose benches the missed-offer tests check.
const MISS_INDEXER: &str = "1111111111111111111111111111111111111111";
/// The subgraph the missed offers are for, and another one indexer A takes offers on.
const MISS_DEPLOYMENT: &str = "QmAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA1a";
const OTHER_DEPLOYMENT: &str = "QmBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBB2b";

/// Add an offer to indexer A on `deployment` that landed on chain and expired with no reason given,
/// last updated `minutes_ago`: made 10 minutes before that, with its deadline 5 minutes before, as
/// dipper marks an offer expired a grace after its deadline.
async fn add_missed_offer(db: &Pool<Postgres>, n: u8, deployment: &str, minutes_ago: i32) {
    add_offer(db, n, deployment, 5, minutes_ago, None).await;
}

/// Add an offer to indexer A on `deployment` that it accepted on chain `minutes_ago`. It is
/// cancelled now, so it holds no active slot and benches no one.
async fn add_accepted_offer(db: &Pool<Postgres>, n: u8, deployment: &str, minutes_ago: i32) {
    add_offer(db, n, deployment, 3, minutes_ago, Some(minutes_ago)).await;
}

/// The id of the `n`th offer a missed-offer test adds.
fn offer_id(n: u8) -> Vec<u8> {
    let mut id = vec![0xdd; 16];
    id[15] = n;
    id
}

#[expect(
    clippy::expect_used,
    reason = "a test helper: a failed step should fail the test that called it"
)]
async fn add_offer(
    db: &Pool<Postgres>,
    n: u8,
    deployment: &str,
    status: i32,
    minutes_ago: i32,
    accepted_minutes_ago: Option<i32>,
) {
    sqlx::query(
        r#"
        INSERT INTO dipper_reg_indexing_agreements
            (id, nonce_uuid, created_at, updated_at, status, indexing_request_id, deployment_id,
             indexer_id, indexer_url, terms, offer_tx_hash, accepted_at)
        SELECT $1, gen_random_uuid(),
               timezone('UTC', now()) - make_interval(mins => $4 + 10),
               timezone('UTC', now()) - make_interval(mins => $4),
               $3, indexing_request_id, $2, decode($5, 'hex'), indexer_url,
               jsonb_set(terms::jsonb, '{deadline}',
                         to_jsonb(extract(epoch FROM now() - make_interval(mins => $4 + 5))::bigint))::json,
               decode(repeat('11', 32), 'hex'),
               CASE WHEN $6::int IS NULL THEN NULL
                    ELSE extract(epoch FROM now() - make_interval(mins => $6::int))::bigint END
        FROM dipper_reg_indexing_agreements
        WHERE id = '\xaa000000000000000000000000000001'::bytea
        "#,
    )
    .bind(offer_id(n))
    .bind(deployment)
    .bind(status)
    .bind(minutes_ago)
    .bind(MISS_INDEXER)
    .bind(accepted_minutes_ago)
    .execute(db)
    .await
    .expect("Failed to add offer");
}

/// Whether indexer A is benched on the missed-offer subgraph, with a 30-day standard bench.
#[expect(
    clippy::expect_used,
    reason = "a test helper: a failed step should fail the test that called it"
)]
async fn benched_on_missed_subgraph(registry: &PgRegistry) -> bool {
    let deployment: DeploymentId = MISS_DEPLOYMENT.parse().expect("valid deployment id");
    let indexer: IndexerId = indexer_id!("1111111111111111111111111111111111111111");
    registry
        .get_declined_indexers_by_deployment(30, 1, 5, 1)
        .await
        .expect("Failed to get declined indexers")
        .get(&deployment)
        .is_some_and(|indexers| indexers.contains(&indexer))
}

const HOUR: i32 = 60;
const DAY: i32 = 24 * HOUR;

/// 1 missed offer is often a blip on the indexer's side, so it benches for 1 day, not 30.
#[tokio::test]
async fn a_first_missed_offer_benches_the_indexer_for_a_day() {
    let (registry, db, _temp_db) = missed_offer_registry().await;
    add_missed_offer(&db, 1, MISS_DEPLOYMENT, 23 * HOUR).await;
    assert!(
        benched_on_missed_subgraph(&registry).await,
        "benched within the day"
    );

    sqlx::query(
        "UPDATE dipper_reg_indexing_agreements SET updated_at = updated_at - interval '2 hours' \
         WHERE id = $1",
    )
    .bind(offer_id(1))
    .execute(&db)
    .await
    .expect("Failed to age the miss");
    assert!(
        !benched_on_missed_subgraph(&registry).await,
        "free once the day is over"
    );
}

/// A 2nd miss in a row on the same subgraph benches for 7 days.
#[tokio::test]
async fn a_second_missed_offer_in_a_row_benches_the_indexer_for_7_days() {
    let (registry, db, _temp_db) = missed_offer_registry().await;
    add_missed_offer(&db, 1, MISS_DEPLOYMENT, 10 * DAY).await;
    add_missed_offer(&db, 2, MISS_DEPLOYMENT, 6 * DAY).await;
    assert!(
        benched_on_missed_subgraph(&registry).await,
        "benched within 7 days"
    );

    let (registry, db, _temp_db) = missed_offer_registry().await;
    add_missed_offer(&db, 1, MISS_DEPLOYMENT, 10 * DAY).await;
    add_missed_offer(&db, 2, MISS_DEPLOYMENT, 8 * DAY).await;
    assert!(
        !benched_on_missed_subgraph(&registry).await,
        "free after 7 days"
    );
}

/// A 3rd miss in a row benches for the standard 30 days.
#[tokio::test]
async fn a_third_missed_offer_in_a_row_benches_the_indexer_for_30_days() {
    let (registry, db, _temp_db) = missed_offer_registry().await;
    add_missed_offer(&db, 1, MISS_DEPLOYMENT, 40 * DAY).await;
    add_missed_offer(&db, 2, MISS_DEPLOYMENT, 35 * DAY).await;
    add_missed_offer(&db, 3, MISS_DEPLOYMENT, 29 * DAY).await;
    assert!(
        benched_on_missed_subgraph(&registry).await,
        "benched within 30 days"
    );

    let (registry, db, _temp_db) = missed_offer_registry().await;
    add_missed_offer(&db, 1, MISS_DEPLOYMENT, 40 * DAY).await;
    add_missed_offer(&db, 2, MISS_DEPLOYMENT, 35 * DAY).await;
    add_missed_offer(&db, 3, MISS_DEPLOYMENT, 31 * DAY).await;
    assert!(
        !benched_on_missed_subgraph(&registry).await,
        "free after 30 days"
    );
}

/// Accepting an offer on the subgraph wipes the misses before it, so the next miss is a 1st.
#[tokio::test]
async fn accepting_on_the_subgraph_starts_the_misses_again() {
    let (registry, db, _temp_db) = missed_offer_registry().await;
    add_missed_offer(&db, 1, MISS_DEPLOYMENT, 20 * DAY).await;
    add_missed_offer(&db, 2, MISS_DEPLOYMENT, 15 * DAY).await;
    add_accepted_offer(&db, 3, MISS_DEPLOYMENT, 10 * DAY).await;
    add_missed_offer(&db, 4, MISS_DEPLOYMENT, 2 * DAY).await;
    assert!(
        !benched_on_missed_subgraph(&registry).await,
        "a miss after an acceptance is a 1st miss, whose day has passed"
    );
}

/// Accepting any offer after a 1st miss shows the blip is over, so that bench comes off.
#[tokio::test]
async fn a_first_miss_bench_lifts_once_the_indexer_accepts_elsewhere() {
    let (registry, db, _temp_db) = missed_offer_registry().await;
    add_missed_offer(&db, 1, MISS_DEPLOYMENT, HOUR).await;
    add_accepted_offer(&db, 2, OTHER_DEPLOYMENT, 2 * HOUR).await;
    assert!(
        benched_on_missed_subgraph(&registry).await,
        "an acceptance before the miss says nothing about recovery"
    );

    add_accepted_offer(&db, 3, OTHER_DEPLOYMENT, 30).await;
    assert!(
        !benched_on_missed_subgraph(&registry).await,
        "an acceptance after the miss lifts the 1st-miss bench"
    );
}

/// An indexer that recovers in the gap between the deadline and dipper marking the offer expired
/// has still recovered after missing it, so the 1st-miss bench lifts.
#[tokio::test]
async fn a_first_miss_bench_lifts_on_an_acceptance_before_dipper_marks_the_miss() {
    let (registry, db, _temp_db) = missed_offer_registry().await;
    add_missed_offer(&db, 1, MISS_DEPLOYMENT, HOUR).await;
    add_accepted_offer(&db, 2, OTHER_DEPLOYMENT, HOUR + 2).await;
    assert!(
        !benched_on_missed_subgraph(&registry).await,
        "accepted after the deadline, though before the miss was marked"
    );
}

/// Misses from long ago don't count towards the next one, so a fresh miss after months without
/// an offer on the subgraph is a 1st miss again.
#[tokio::test]
async fn misses_from_long_ago_do_not_lengthen_a_new_bench() {
    let (registry, db, _temp_db) = missed_offer_registry().await;
    add_missed_offer(&db, 1, MISS_DEPLOYMENT, 90 * DAY).await;
    add_missed_offer(&db, 2, MISS_DEPLOYMENT, 80 * DAY).await;
    add_missed_offer(&db, 3, MISS_DEPLOYMENT, 2 * DAY).await;
    assert!(
        !benched_on_missed_subgraph(&registry).await,
        "the old misses are past counting, so this 1st miss's day is over"
    );
}

/// Only a 1st-miss bench lifts early. Otherwise an indexer could reset its longer benches on 1
/// subgraph forever by accepting offers on others.
#[tokio::test]
async fn a_second_miss_bench_holds_when_the_indexer_accepts_elsewhere() {
    let (registry, db, _temp_db) = missed_offer_registry().await;
    add_missed_offer(&db, 1, MISS_DEPLOYMENT, 2 * DAY).await;
    add_missed_offer(&db, 2, MISS_DEPLOYMENT, HOUR).await;
    add_accepted_offer(&db, 3, OTHER_DEPLOYMENT, 30).await;
    assert!(
        benched_on_missed_subgraph(&registry).await,
        "the 7-day bench holds"
    );
}

#[tokio::test]
async fn get_declined_indexers_capacity_exceeded_included_within_5_minutes() {
    //* Given
    let (db, _temp_db) = temp_registry_db().await;
    run_fixture(
        &db,
        include_str!("fixtures/0003_multi_indexer_agreements.sql"),
    )
    .await
    .expect("Failed to run fixture");

    // Mark an agreement as rejected with CAPACITY_EXCEEDED (just now, within 5-min window)
    let agreement_id =
        IndexingAgreementId::from_bytes([0xaa, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 1]);
    sqlx::query(
        r#"
        UPDATE dipper_reg_indexing_agreements
        SET status = 7, rejection_reason = 'CAPACITY_EXCEEDED', updated_at = timezone('UTC', now())
        WHERE id = $1
        "#,
    )
    .bind(agreement_id)
    .execute(&db)
    .await
    .expect("Failed to update agreement");

    let registry = PgRegistry::new(db);

    //* When
    let result = registry
        .get_declined_indexers_by_deployment(30, 1, 5, 1)
        .await
        .expect("Failed to get declined indexers");

    //* Then
    let deployment_1a: DeploymentId = "QmAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA1a"
        .parse()
        .unwrap();
    let indexer_a = indexer_id!("1111111111111111111111111111111111111111");
    assert!(
        result.contains_key(&deployment_1a),
        "Fresh CAPACITY_EXCEEDED rejection should be in declined list"
    );
    let declined = result.get(&deployment_1a).expect("Deployment not found");
    assert!(
        declined.contains(&indexer_a),
        "Indexer A should be in declined list for deployment 1a"
    );
}

#[tokio::test]
async fn get_declined_indexers_capacity_exceeded_excluded_after_5_minutes() {
    //* Given
    let (db, _temp_db) = temp_registry_db().await;
    run_fixture(
        &db,
        include_str!("fixtures/0003_multi_indexer_agreements.sql"),
    )
    .await
    .expect("Failed to run fixture");

    // Mark an agreement as rejected with CAPACITY_EXCEEDED, set updated_at to 10 minutes ago
    let agreement_id =
        IndexingAgreementId::from_bytes([0xaa, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 1]);
    sqlx::query(
        r#"
        UPDATE dipper_reg_indexing_agreements
        SET status = 7, rejection_reason = 'CAPACITY_EXCEEDED', updated_at = timezone('UTC', now()) - interval '10 minutes'
        WHERE id = $1
        "#,
    )
    .bind(agreement_id)
    .execute(&db)
    .await
    .expect("Failed to update agreement");

    let registry = PgRegistry::new(db);

    //* When
    // With 5-minute transient lookback, the 10-minute-old CAPACITY_EXCEEDED
    // rejection should NOT be included (it's outside the 5-minute window)
    let result = registry
        .get_declined_indexers_by_deployment(30, 1, 5, 1)
        .await
        .expect("Failed to get declined indexers");

    //* Then
    let deployment_1a: DeploymentId = "QmAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA1a"
        .parse()
        .unwrap();
    assert!(
        !result.contains_key(&deployment_1a),
        "10-minute-old CAPACITY_EXCEEDED rejection should not be in declined list (outside 5-minute window)"
    );
}

#[tokio::test]
async fn get_declined_indexers_invalid_signature_included_within_5_minutes() {
    //* Given
    let (db, _temp_db) = temp_registry_db().await;
    run_fixture(
        &db,
        include_str!("fixtures/0003_multi_indexer_agreements.sql"),
    )
    .await
    .expect("Failed to run fixture");

    // Mark an agreement as rejected with INVALID_SIGNATURE (just now, within 5-min window)
    let agreement_id =
        IndexingAgreementId::from_bytes([0xaa, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 1]);
    sqlx::query(
        r#"
        UPDATE dipper_reg_indexing_agreements
        SET status = 7, rejection_reason = 'INVALID_SIGNATURE', updated_at = timezone('UTC', now())
        WHERE id = $1
        "#,
    )
    .bind(agreement_id)
    .execute(&db)
    .await
    .expect("Failed to update agreement");

    let registry = PgRegistry::new(db);

    //* When
    let result = registry
        .get_declined_indexers_by_deployment(30, 1, 5, 1)
        .await
        .expect("Failed to get declined indexers");

    //* Then
    let deployment_1a: DeploymentId = "QmAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA1a"
        .parse()
        .unwrap();
    let indexer_a = indexer_id!("1111111111111111111111111111111111111111");
    assert!(
        result.contains_key(&deployment_1a),
        "Fresh INVALID_SIGNATURE rejection should be in declined list"
    );
    let declined = result.get(&deployment_1a).expect("Deployment not found");
    assert!(
        declined.contains(&indexer_a),
        "Indexer A should be in declined list for deployment 1a"
    );
}

#[tokio::test]
async fn get_declined_indexers_invalid_signature_excluded_after_5_minutes() {
    //* Given
    let (db, _temp_db) = temp_registry_db().await;
    run_fixture(
        &db,
        include_str!("fixtures/0003_multi_indexer_agreements.sql"),
    )
    .await
    .expect("Failed to run fixture");

    // Mark an agreement as rejected with INVALID_SIGNATURE, set updated_at to 10 minutes ago.
    // A dipper-side signing fault clears once dipper is fixed, so the freeze is short.
    let agreement_id =
        IndexingAgreementId::from_bytes([0xaa, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 1]);
    sqlx::query(
        r#"
        UPDATE dipper_reg_indexing_agreements
        SET status = 7, rejection_reason = 'INVALID_SIGNATURE', updated_at = timezone('UTC', now()) - interval '10 minutes'
        WHERE id = $1
        "#,
    )
    .bind(agreement_id)
    .execute(&db)
    .await
    .expect("Failed to update agreement");

    let registry = PgRegistry::new(db);

    //* When
    let result = registry
        .get_declined_indexers_by_deployment(30, 1, 5, 1)
        .await
        .expect("Failed to get declined indexers");

    //* Then
    let deployment_1a: DeploymentId = "QmAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA1a"
        .parse()
        .unwrap();
    assert!(
        !result.contains_key(&deployment_1a),
        "10-minute-old INVALID_SIGNATURE rejection should not be in declined list (outside 5-minute window)"
    );
}

#[tokio::test]
async fn get_declined_indexers_replay_detected_excluded_after_5_minutes() {
    //* Given
    let (db, _temp_db) = temp_registry_db().await;
    run_fixture(
        &db,
        include_str!("fixtures/0003_multi_indexer_agreements.sql"),
    )
    .await
    .expect("Failed to run fixture");

    // Mark an agreement as rejected with REPLAY_DETECTED, set updated_at to 10 minutes ago.
    // Like INVALID_SIGNATURE this is a dipper-side fault, so the freeze is short.
    let agreement_id =
        IndexingAgreementId::from_bytes([0xaa, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 1]);
    sqlx::query(
        r#"
        UPDATE dipper_reg_indexing_agreements
        SET status = 7, rejection_reason = 'REPLAY_DETECTED', updated_at = timezone('UTC', now()) - interval '10 minutes'
        WHERE id = $1
        "#,
    )
    .bind(agreement_id)
    .execute(&db)
    .await
    .expect("Failed to update agreement");

    let registry = PgRegistry::new(db);

    //* When
    let result = registry
        .get_declined_indexers_by_deployment(30, 1, 5, 1)
        .await
        .expect("Failed to get declined indexers");

    //* Then
    let deployment_1a: DeploymentId = "QmAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA1a"
        .parse()
        .unwrap();
    assert!(
        !result.contains_key(&deployment_1a),
        "10-minute-old REPLAY_DETECTED rejection should not be in declined list (outside 5-minute window)"
    );
}

#[tokio::test]
async fn get_declined_indexers_leaves_out_a_fresh_sender_not_trusted_rejection() {
    //* Given
    let (db, _temp_db) = temp_registry_db().await;
    run_fixture(
        &db,
        include_str!("fixtures/0003_multi_indexer_agreements.sql"),
    )
    .await
    .expect("Failed to run fixture");

    // SENDER_NOT_TRUSTED 10 minutes ago. It benches the indexer on every subgraph instead, through
    // get_indexers_benched_for_not_trusting_dipper, so no per-subgraph window covers it.
    let agreement_id =
        IndexingAgreementId::from_bytes([0xaa, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 1]);
    sqlx::query(
        r#"
        UPDATE dipper_reg_indexing_agreements
        SET status = 7, rejection_reason = 'SENDER_NOT_TRUSTED', updated_at = timezone('UTC', now()) - interval '10 minutes'
        WHERE id = $1
        "#,
    )
    .bind(agreement_id)
    .execute(&db)
    .await
    .expect("Failed to update agreement");

    let registry = PgRegistry::new(db);

    //* When
    let result = registry
        .get_declined_indexers_by_deployment(30, 1, 5, 1)
        .await
        .expect("Failed to get declined indexers");

    //* Then
    let deployment_1a: DeploymentId = "QmAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA1a"
        .parse()
        .unwrap();
    assert!(
        !result.contains_key(&deployment_1a),
        "a 10-minute-old SENDER_NOT_TRUSTED rejection should not be in the declined list"
    );
}

#[tokio::test]
async fn get_declined_indexers_leaves_out_an_old_sender_not_trusted_rejection() {
    //* Given
    let (db, _temp_db) = temp_registry_db().await;
    run_fixture(
        &db,
        include_str!("fixtures/0003_multi_indexer_agreements.sql"),
    )
    .await
    .expect("Failed to run fixture");

    // SENDER_NOT_TRUSTED 2 days ago. The 30-day catch-all would include it, so this proves the
    // catch-all leaves it out too.
    let agreement_id =
        IndexingAgreementId::from_bytes([0xaa, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 1]);
    sqlx::query(
        r#"
        UPDATE dipper_reg_indexing_agreements
        SET status = 7, rejection_reason = 'SENDER_NOT_TRUSTED', updated_at = timezone('UTC', now()) - interval '2 days'
        WHERE id = $1
        "#,
    )
    .bind(agreement_id)
    .execute(&db)
    .await
    .expect("Failed to update agreement");

    let registry = PgRegistry::new(db);

    //* When
    let result = registry
        .get_declined_indexers_by_deployment(30, 1, 5, 1)
        .await
        .expect("Failed to get declined indexers");

    //* Then
    let deployment_1a: DeploymentId = "QmAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA1a"
        .parse()
        .unwrap();
    assert!(
        !result.contains_key(&deployment_1a),
        "2-day-old SENDER_NOT_TRUSTED rejection should not be in declined list (not in the 30-day catch-all)"
    );
}

// =============================================================================
// get_indexers_benched_for_not_trusting_dipper tests
// =============================================================================

/// The indexers whose answers these tests record. Fixture 0003 has no agreement for either.
const UNTRUSTING: IndexerId = indexer_id!("8888888888888888888888888888888888888888");
const OTHER_UNTRUSTING: IndexerId = indexer_id!("9999999999999999999999999999999999999999");

/// Subgraphs from fixture 0003, for offers to several subgraphs in 1 round.
const SUBGRAPHS: [&str; 3] = [
    "QmAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA1a",
    "QmBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBB2b",
    "QmCCCCCCCCCCCCCCCCCCCCCCCCCCCCCCCCCCCCCCCCCC3c",
];

/// Record an offer to `indexer` on `subgraph`, made a second before `mins_ago` and answered
/// `mins_ago` with `status` and `reason`, with an offer transaction only if `offered_on_chain`.
/// Copies the rest from a fixture row.
#[expect(
    clippy::expect_used,
    reason = "test setup; a failure should stop the test"
)]
async fn record_answer(
    db: &Pool<Postgres>,
    indexer: IndexerId,
    subgraph: &str,
    status: IndexingAgreementStatus,
    reason: Option<&str>,
    offered_on_chain: bool,
    mins_ago: i32,
) {
    sqlx::query(
        r#"
        INSERT INTO dipper_reg_indexing_agreements
            (id, nonce_uuid, created_at, updated_at, status, indexing_request_id, deployment_id,
             indexer_id, indexer_url, terms, rejection_reason, offer_tx_hash)
        SELECT
            decode(replace(gen_random_uuid()::text, '-', ''), 'hex'),
            gen_random_uuid(),
            timezone('UTC', now()) - make_interval(mins => $1) - interval '1 second',
            timezone('UTC', now()) - make_interval(mins => $1),
            $2,
            indexing_request_id,
            $3,
            $4,
            indexer_url,
            terms,
            $5,
            CASE WHEN $6 THEN offer_tx_hash END
        FROM dipper_reg_indexing_agreements
        WHERE id = '\xcc000000000000000000000000000001'::bytea
        "#,
    )
    .bind(mins_ago)
    .bind(status)
    .bind(subgraph)
    .bind(indexer.as_slice())
    .bind(reason)
    .bind(offered_on_chain)
    .execute(db)
    .await
    .expect("Failed to record the answer");
}

/// Record `indexer` refusing an offer on `subgraph` as `SENDER_NOT_TRUSTED` `mins_ago`.
async fn record_untrusted(db: &Pool<Postgres>, indexer: IndexerId, subgraph: &str, mins_ago: i32) {
    record_answer(
        db,
        indexer,
        subgraph,
        IndexingAgreementStatus::Rejected,
        Some("SENDER_NOT_TRUSTED"),
        false,
        mins_ago,
    )
    .await;
}

/// The indexers benched for not trusting dipper's key, in address order.
#[expect(
    clippy::expect_used,
    reason = "test helper; a failure should stop the test"
)]
async fn benched_for_not_trusting(db: &Pool<Postgres>) -> Vec<IndexerId> {
    let mut benched = PgRegistry::new(db.clone())
        .get_indexers_benched_for_not_trusting_dipper()
        .await
        .expect("Failed to get the indexers benched for not trusting dipper");
    benched.sort();
    benched
}

#[tokio::test]
async fn a_1st_untrusted_refusal_benches_the_indexer_for_1_hour() {
    //* Given
    let (db, _temp_db) = registry_with_retired_fixture().await;
    record_untrusted(&db, UNTRUSTING, SUBGRAPHS[0], 50).await;
    record_untrusted(&db, OTHER_UNTRUSTING, SUBGRAPHS[0], 70).await;

    //* When
    let benched = benched_for_not_trusting(&db).await;

    //* Then
    assert_eq!(
        benched,
        vec![UNTRUSTING],
        "benched at 50 minutes, not at 70"
    );
}

#[tokio::test]
async fn a_2nd_attempt_refused_benches_the_indexer_for_6_hours() {
    //* Given
    let (db, _temp_db) = registry_with_retired_fixture().await;
    // 5 hours after the 2nd attempt.
    record_untrusted(&db, UNTRUSTING, SUBGRAPHS[0], 420).await;
    record_untrusted(&db, UNTRUSTING, SUBGRAPHS[1], 300).await;
    // 6 hours and 20 minutes after the 2nd attempt.
    record_untrusted(&db, OTHER_UNTRUSTING, SUBGRAPHS[0], 500).await;
    record_untrusted(&db, OTHER_UNTRUSTING, SUBGRAPHS[1], 380).await;

    //* When
    let benched = benched_for_not_trusting(&db).await;

    //* Then
    assert_eq!(benched, vec![UNTRUSTING]);
}

#[tokio::test]
async fn a_3rd_attempt_refused_benches_the_indexer_for_1_day_and_no_longer() {
    //* Given
    let (db, _temp_db) = registry_with_retired_fixture().await;
    // 23 hours after the 3rd attempt.
    for (subgraph, mins_ago) in SUBGRAPHS.into_iter().zip([2_000, 1_800, 1_380]) {
        record_untrusted(&db, UNTRUSTING, subgraph, mins_ago).await;
    }
    // 25 hours after the 4th attempt, each begun after the bench before it had ended.
    for (subgraph, mins_ago) in SUBGRAPHS.into_iter().zip([4_000, 3_900, 3_400]) {
        record_untrusted(&db, OTHER_UNTRUSTING, subgraph, mins_ago).await;
    }
    record_untrusted(&db, OTHER_UNTRUSTING, SUBGRAPHS[0], 1_500).await;

    //* When
    let benched = benched_for_not_trusting(&db).await;

    //* Then
    assert_eq!(benched, vec![UNTRUSTING]);
}

/// Offers sent before an indexer was benched can be refused while it is. A refusal before the bench
/// ends, counted from the latest refusal so far, joins that attempt; only a later one starts the next.
#[tokio::test]
async fn refusals_while_benched_join_the_attempt_and_extend_it() {
    //* Given
    let (db, _temp_db) = registry_with_retired_fixture().await;
    // Each refusal 50 minutes after the last, within its 1-hour bench: 1 attempt, whose bench is over.
    for (subgraph, mins_ago) in SUBGRAPHS.into_iter().zip([170, 120, 70]) {
        record_untrusted(&db, UNTRUSTING, subgraph, mins_ago).await;
    }
    // A refusal 110 minutes after the 1st, once its bench was over: a 2nd attempt, still benched.
    record_untrusted(&db, OTHER_UNTRUSTING, SUBGRAPHS[0], 200).await;
    record_untrusted(&db, OTHER_UNTRUSTING, SUBGRAPHS[1], 90).await;

    //* When
    let benched = benched_for_not_trusting(&db).await;

    //* Then
    assert_eq!(benched, vec![OTHER_UNTRUSTING]);
}

#[tokio::test]
async fn untrusted_refusals_over_7_days_ago_do_not_count() {
    //* Given
    let (db, _temp_db) = registry_with_retired_fixture().await;
    record_untrusted(&db, UNTRUSTING, SUBGRAPHS[0], 8 * 24 * 60).await;
    record_untrusted(&db, UNTRUSTING, SUBGRAPHS[1], 7 * 24 * 60 + 60).await;
    // Only this one counts, so it earns the 1-hour bench, which is over.
    record_untrusted(&db, UNTRUSTING, SUBGRAPHS[2], 90).await;

    //* When
    let benched = benched_for_not_trusting(&db).await;

    //* Then
    assert!(benched.is_empty(), "{benched:?}");
}

/// Each indexer is refused in 3 attempts, gives another answer, and is refused once more 90
/// minutes ago: benched for a day within the 3rd attempt, or not at all as a 1st.
async fn record_streak_around(
    db: &Pool<Postgres>,
    indexer: IndexerId,
    status: IndexingAgreementStatus,
    reason: Option<&str>,
    offered_on_chain: bool,
) {
    for (subgraph, mins_ago) in SUBGRAPHS.into_iter().zip([2_000, 1_800, 600]) {
        record_untrusted(db, indexer, subgraph, mins_ago).await;
    }
    record_answer(
        db,
        indexer,
        SUBGRAPHS[0],
        status,
        reason,
        offered_on_chain,
        500,
    )
    .await;
    record_untrusted(db, indexer, SUBGRAPHS[1], 90).await;
}

#[tokio::test]
async fn an_acceptance_ends_the_untrusted_streak() {
    //* Given
    let (db, _temp_db) = registry_with_retired_fixture().await;
    // Accepted off-chain, so dipper put the offer on chain, where it is still open.
    record_streak_around(
        &db,
        UNTRUSTING,
        IndexingAgreementStatus::Created,
        None,
        true,
    )
    .await;
    // Accepted on-chain, with no offer transaction on record.
    record_streak_around(
        &db,
        OTHER_UNTRUSTING,
        IndexingAgreementStatus::AcceptedOnChain,
        None,
        false,
    )
    .await;
    sqlx::query(
        "UPDATE dipper_reg_indexing_agreements \
         SET accepted_at = EXTRACT(EPOCH FROM now())::bigint - 500 * 60 \
         WHERE indexer_id = $1 AND status = $2",
    )
    .bind(OTHER_UNTRUSTING.as_slice())
    .bind(IndexingAgreementStatus::AcceptedOnChain)
    .execute(&db)
    .await
    .expect("Failed to record the acceptance");

    //* When
    let benched = benched_for_not_trusting(&db).await;

    //* Then
    assert!(benched.is_empty(), "{benched:?}");
}

#[tokio::test]
async fn a_refusal_for_another_reason_ends_the_untrusted_streak() {
    //* Given
    let (db, _temp_db) = registry_with_retired_fixture().await;
    record_streak_around(
        &db,
        UNTRUSTING,
        IndexingAgreementStatus::Rejected,
        Some("PRICE_TOO_LOW"),
        false,
    )
    .await;

    //* When
    let benched = benched_for_not_trusting(&db).await;

    //* Then
    assert!(benched.is_empty(), "{benched:?}");
}

/// A refusal for a bad signature, or because the indexer was unavailable, may have come before or
/// from its check of dipper's key, so it says nothing about whether it trusts the key.
#[tokio::test]
async fn a_refusal_that_does_not_show_trust_leaves_the_untrusted_streak() {
    //* Given
    let (db, _temp_db) = registry_with_retired_fixture().await;
    record_streak_around(
        &db,
        UNTRUSTING,
        IndexingAgreementStatus::Rejected,
        Some("INDEXER_UNAVAILABLE"),
        false,
    )
    .await;
    record_streak_around(
        &db,
        OTHER_UNTRUSTING,
        IndexingAgreementStatus::Rejected,
        Some("INVALID_SIGNATURE"),
        false,
    )
    .await;

    //* When
    let benched = benched_for_not_trusting(&db).await;

    //* Then
    assert_eq!(benched, vec![UNTRUSTING, OTHER_UNTRUSTING]);
}

/// An offer still awaiting an answer, or one the indexer never answered, says nothing about
/// whether it trusts dipper's key.
#[tokio::test]
async fn an_offer_awaiting_an_answer_or_never_answered_leaves_the_untrusted_streak() {
    //* Given
    let (db, _temp_db) = registry_with_retired_fixture().await;
    record_streak_around(
        &db,
        UNTRUSTING,
        IndexingAgreementStatus::Created,
        None,
        false,
    )
    .await;
    record_streak_around(
        &db,
        OTHER_UNTRUSTING,
        IndexingAgreementStatus::Unresponsive,
        None,
        false,
    )
    .await;

    //* When
    let benched = benched_for_not_trusting(&db).await;

    //* Then
    assert_eq!(benched, vec![UNTRUSTING, OTHER_UNTRUSTING]);
}

/// Trust covers the whole indexer, so a refusal on 1 subgraph benches it on every subgraph: the
/// bench names the indexer alone, and the per-subgraph declines leave the refusal to it.
#[tokio::test]
async fn an_untrusted_refusal_on_1_subgraph_benches_the_indexer_on_every_subgraph() {
    //* Given
    let (db, _temp_db) = registry_with_retired_fixture().await;
    record_untrusted(&db, UNTRUSTING, SUBGRAPHS[0], 10).await;
    let registry = PgRegistry::new(db.clone());

    //* When
    let benched = benched_for_not_trusting(&db).await;
    let declined = registry
        .get_declined_indexers_by_deployment(30, 1, 5, 1)
        .await
        .expect("Failed to get declined indexers");

    //* Then
    assert_eq!(benched, vec![UNTRUSTING]);
    let declined_somewhere: Vec<_> = declined
        .iter()
        .filter(|(_, indexers)| indexers.contains(&UNTRUSTING))
        .map(|(deployment, _)| *deployment)
        .collect();
    assert!(declined_somewhere.is_empty(), "{declined_somewhere:?}");
}

// =============================================================================
// get_indexers_benched_for_being_busy tests
// =============================================================================

/// The indexers whose answers these tests record. Fixture 0003 has no agreement for either.
const BUSY: IndexerId = indexer_id!("aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa");
const OTHER_BUSY: IndexerId = indexer_id!("bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb");

/// Record `indexer`'s DIPs server being too busy to take an offer on `subgraph` `mins_ago`.
async fn record_busy(db: &Pool<Postgres>, indexer: IndexerId, subgraph: &str, mins_ago: i32) {
    record_answer(
        db,
        indexer,
        subgraph,
        IndexingAgreementStatus::Rejected,
        Some("INDEXER_BUSY"),
        false,
        mins_ago,
    )
    .await;
}

/// Record `indexer` busy in 1 attempt for each of `mins_ago`, each on the next subgraph.
async fn record_busy_attempts(db: &Pool<Postgres>, indexer: IndexerId, mins_ago: &[i32]) {
    for (subgraph, mins_ago) in SUBGRAPHS.into_iter().cycle().zip(mins_ago) {
        record_busy(db, indexer, subgraph, *mins_ago).await;
    }
}

/// The indexers benched for being too busy, in address order.
#[expect(
    clippy::expect_used,
    reason = "test helper; a failure should stop the test"
)]
async fn benched_for_being_busy(db: &Pool<Postgres>) -> Vec<IndexerId> {
    let mut benched = PgRegistry::new(db.clone())
        .get_indexers_benched_for_being_busy()
        .await
        .expect("Failed to get the indexers benched for being busy");
    benched.sort();
    benched
}

#[tokio::test]
async fn a_1st_busy_attempt_benches_the_indexer_for_5_minutes() {
    //* Given
    let (db, _temp_db) = registry_with_retired_fixture().await;
    record_busy_attempts(&db, BUSY, &[4]).await;
    record_busy_attempts(&db, OTHER_BUSY, &[6]).await;

    //* When
    let benched = benched_for_being_busy(&db).await;

    //* Then
    assert_eq!(benched, vec![BUSY], "benched at 4 minutes, not at 6");
}

#[tokio::test]
async fn a_2nd_busy_attempt_benches_the_indexer_for_30_minutes() {
    //* Given
    let (db, _temp_db) = registry_with_retired_fixture().await;
    // 25 minutes after the 2nd attempt.
    record_busy_attempts(&db, BUSY, &[40, 25]).await;
    // 35 minutes after the 2nd attempt.
    record_busy_attempts(&db, OTHER_BUSY, &[45, 35]).await;

    //* When
    let benched = benched_for_being_busy(&db).await;

    //* Then
    assert_eq!(benched, vec![BUSY]);
}

#[tokio::test]
async fn a_3rd_busy_attempt_benches_the_indexer_for_2_hours() {
    //* Given
    let (db, _temp_db) = registry_with_retired_fixture().await;
    // 100 minutes after the 3rd attempt.
    record_busy_attempts(&db, BUSY, &[200, 150, 100]).await;
    // 130 minutes after the 3rd attempt.
    record_busy_attempts(&db, OTHER_BUSY, &[250, 200, 130]).await;

    //* When
    let benched = benched_for_being_busy(&db).await;

    //* Then
    assert_eq!(benched, vec![BUSY]);
}

#[tokio::test]
async fn a_4th_busy_attempt_benches_the_indexer_for_1_day_and_no_longer() {
    //* Given
    let (db, _temp_db) = registry_with_retired_fixture().await;
    // 23 hours after the 4th attempt.
    record_busy_attempts(&db, BUSY, &[2_000, 1_800, 1_600, 1_380]).await;
    // 25 hours after the 5th attempt, each begun after the bench before it had ended.
    record_busy_attempts(&db, OTHER_BUSY, &[5_000, 4_900, 4_800, 4_600, 1_500]).await;

    //* When
    let benched = benched_for_being_busy(&db).await;

    //* Then
    assert_eq!(benched, vec![BUSY]);
}

/// Offers queued before an indexer's 1st busy answer are still sent while it is benched. Busy
/// answers to them, 3 minutes apart over 9 minutes, are 1 attempt, benched until 5 minutes after
/// the last.
#[tokio::test]
async fn busy_answers_to_offers_queued_before_the_bench_are_1_attempt() {
    //* Given
    let (db, _temp_db) = registry_with_retired_fixture().await;
    // The last 6 minutes ago, so the bench is over.
    record_busy_attempts(&db, BUSY, &[15, 12, 9, 6]).await;
    // The last 4 minutes ago, so still benched.
    record_busy_attempts(&db, OTHER_BUSY, &[13, 10, 7, 4]).await;

    //* When
    let benched = benched_for_being_busy(&db).await;

    //* Then
    assert_eq!(benched, vec![OTHER_BUSY]);
}

#[tokio::test]
async fn a_busy_answer_after_the_bench_ends_starts_a_2nd_attempt() {
    //* Given
    let (db, _temp_db) = registry_with_retired_fixture().await;
    // 10 minutes apart, after the 5-minute bench ended: a 2nd attempt, benched for 30 minutes.
    record_busy_attempts(&db, BUSY, &[20, 10]).await;
    // 4 minutes apart, within the bench: 1 attempt, whose bench is over.
    record_busy_attempts(&db, OTHER_BUSY, &[20, 16]).await;

    //* When
    let benched = benched_for_being_busy(&db).await;

    //* Then
    assert_eq!(benched, vec![BUSY]);
}

/// Each indexer is busy in 4 attempts, gives another answer, and is busy once more 10 minutes ago:
/// benched for a day within the 4th attempt, or not at all as a 1st.
async fn record_busy_streak_around(
    db: &Pool<Postgres>,
    indexer: IndexerId,
    status: IndexingAgreementStatus,
    reason: Option<&str>,
    offered_on_chain: bool,
) {
    record_busy_attempts(db, indexer, &[2_000, 1_800, 1_600, 600]).await;
    record_answer(
        db,
        indexer,
        SUBGRAPHS[0],
        status,
        reason,
        offered_on_chain,
        500,
    )
    .await;
    record_busy(db, indexer, SUBGRAPHS[1], 10).await;
}

#[tokio::test]
async fn an_acceptance_ends_the_busy_streak() {
    //* Given
    let (db, _temp_db) = registry_with_retired_fixture().await;
    // Accepted off-chain, so dipper put the offer on chain, where it is still open.
    record_busy_streak_around(&db, BUSY, IndexingAgreementStatus::Created, None, true).await;
    // Accepted on-chain, with no offer transaction on record.
    record_busy_streak_around(
        &db,
        OTHER_BUSY,
        IndexingAgreementStatus::AcceptedOnChain,
        None,
        false,
    )
    .await;
    sqlx::query(
        "UPDATE dipper_reg_indexing_agreements \
         SET accepted_at = EXTRACT(EPOCH FROM now())::bigint - 500 * 60 \
         WHERE indexer_id = $1 AND status = $2",
    )
    .bind(OTHER_BUSY.as_slice())
    .bind(IndexingAgreementStatus::AcceptedOnChain)
    .execute(&db)
    .await
    .expect("Failed to record the acceptance");

    //* When
    let benched = benched_for_being_busy(&db).await;

    //* Then
    assert!(benched.is_empty(), "{benched:?}");
}

/// Any refusal other than a busy one shows the indexer had room to answer, even one with no
/// reason, or one refusing dipper's key.
#[tokio::test]
async fn a_refusal_for_another_reason_or_none_ends_the_busy_streak() {
    //* Given
    let (db, _temp_db) = registry_with_retired_fixture().await;
    record_busy_streak_around(&db, BUSY, IndexingAgreementStatus::Rejected, None, false).await;
    record_busy_streak_around(
        &db,
        OTHER_BUSY,
        IndexingAgreementStatus::Rejected,
        Some("SENDER_NOT_TRUSTED"),
        false,
    )
    .await;

    //* When
    let benched = benched_for_being_busy(&db).await;

    //* Then
    assert!(benched.is_empty(), "{benched:?}");
}

#[tokio::test]
async fn an_offer_awaiting_an_answer_or_never_answered_leaves_the_busy_streak() {
    //* Given
    let (db, _temp_db) = registry_with_retired_fixture().await;
    record_busy_streak_around(&db, BUSY, IndexingAgreementStatus::Created, None, false).await;
    record_busy_streak_around(
        &db,
        OTHER_BUSY,
        IndexingAgreementStatus::Unresponsive,
        None,
        false,
    )
    .await;

    //* When
    let benched = benched_for_being_busy(&db).await;

    //* Then
    assert_eq!(benched, vec![BUSY, OTHER_BUSY]);
}

#[tokio::test]
async fn busy_answers_over_7_days_ago_do_not_count() {
    //* Given
    let (db, _temp_db) = registry_with_retired_fixture().await;
    // Only the last counts, so it earns the 5-minute bench, which is over.
    record_busy_attempts(
        &db,
        BUSY,
        &[8 * 24 * 60, 7 * 24 * 60 + 60, 7 * 24 * 60 + 30, 10],
    )
    .await;

    //* When
    let benched = benched_for_being_busy(&db).await;

    //* Then
    assert!(benched.is_empty(), "{benched:?}");
}

/// The request limit covers the indexer's whole DIPs server, so a busy answer on 1 subgraph
/// benches it on every subgraph: the bench names the indexer alone, and the per-subgraph declines
/// leave the busy answer to it.
#[tokio::test]
async fn a_busy_answer_on_1_subgraph_benches_the_indexer_on_every_subgraph() {
    //* Given
    let (db, _temp_db) = registry_with_retired_fixture().await;
    record_busy(&db, BUSY, SUBGRAPHS[0], 1).await;
    let registry = PgRegistry::new(db.clone());

    //* When
    let benched = benched_for_being_busy(&db).await;
    let declined = registry
        .get_declined_indexers_by_deployment(30, 1, 5, 1)
        .await
        .expect("Failed to get declined indexers");

    //* Then
    assert_eq!(benched, vec![BUSY]);
    let declined_somewhere: Vec<_> = declined
        .iter()
        .filter(|(_, indexers)| indexers.contains(&BUSY))
        .map(|(deployment, _)| *deployment)
        .collect();
    assert!(declined_somewhere.is_empty(), "{declined_somewhere:?}");
}

/// A busy answer comes from the indexer's limit on requests, before it checks dipper's key, so it
/// says nothing about whether the indexer trusts the key.
#[tokio::test]
async fn a_busy_answer_leaves_the_untrusted_streak() {
    //* Given
    let (db, _temp_db) = registry_with_retired_fixture().await;
    record_streak_around(
        &db,
        UNTRUSTING,
        IndexingAgreementStatus::Rejected,
        Some("INDEXER_BUSY"),
        false,
    )
    .await;

    //* When
    let benched = benched_for_not_trusting(&db).await;

    //* Then
    assert_eq!(benched, vec![UNTRUSTING]);
}

#[tokio::test]
async fn get_declined_indexers_unspecified_included_within_1_day() {
    //* Given
    let (db, _temp_db) = temp_registry_db().await;
    run_fixture(
        &db,
        include_str!("fixtures/0003_multi_indexer_agreements.sql"),
    )
    .await
    .expect("Failed to run fixture");

    // UNSPECIFIED 12 hours ago: the catch-all (also the no-outcome path) shares
    // the 1-day uncertain window, so a fresh one is still excluded from selection.
    let agreement_id =
        IndexingAgreementId::from_bytes([0xaa, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 1]);
    sqlx::query(
        r#"
        UPDATE dipper_reg_indexing_agreements
        SET status = 7, rejection_reason = 'UNSPECIFIED', updated_at = timezone('UTC', now()) - interval '12 hours'
        WHERE id = $1
        "#,
    )
    .bind(agreement_id)
    .execute(&db)
    .await
    .expect("Failed to update agreement");

    let registry = PgRegistry::new(db);

    //* When
    let result = registry
        .get_declined_indexers_by_deployment(30, 1, 5, 1)
        .await
        .expect("Failed to get declined indexers");

    //* Then
    let deployment_1a: DeploymentId = "QmAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA1a"
        .parse()
        .unwrap();
    let indexer_a = indexer_id!("1111111111111111111111111111111111111111");
    assert!(
        result.contains_key(&deployment_1a),
        "12-hour-old UNSPECIFIED rejection should be in declined list (within 1-day window)"
    );
    let declined = result.get(&deployment_1a).expect("Deployment not found");
    assert!(
        declined.contains(&indexer_a),
        "Indexer A should be in declined list for deployment 1a"
    );
}

#[tokio::test]
async fn get_declined_indexers_unspecified_excluded_after_1_day() {
    //* Given
    let (db, _temp_db) = temp_registry_db().await;
    run_fixture(
        &db,
        include_str!("fixtures/0003_multi_indexer_agreements.sql"),
    )
    .await
    .expect("Failed to run fixture");

    // UNSPECIFIED 2 days ago: outside the 1-day window. A 30-day window would
    // still include it, so this proves the shorter uncertain tier applies.
    let agreement_id =
        IndexingAgreementId::from_bytes([0xaa, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 1]);
    sqlx::query(
        r#"
        UPDATE dipper_reg_indexing_agreements
        SET status = 7, rejection_reason = 'UNSPECIFIED', updated_at = timezone('UTC', now()) - interval '2 days'
        WHERE id = $1
        "#,
    )
    .bind(agreement_id)
    .execute(&db)
    .await
    .expect("Failed to update agreement");

    let registry = PgRegistry::new(db);

    //* When
    let result = registry
        .get_declined_indexers_by_deployment(30, 1, 5, 1)
        .await
        .expect("Failed to get declined indexers");

    //* Then
    let deployment_1a: DeploymentId = "QmAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA1a"
        .parse()
        .unwrap();
    assert!(
        !result.contains_key(&deployment_1a),
        "2-day-old UNSPECIFIED rejection should not be in declined list (outside 1-day window)"
    );
}

#[tokio::test]
async fn get_declined_indexers_indexer_unavailable_excluded_after_5_minutes() {
    //* Given
    let (db, _temp_db) = temp_registry_db().await;
    run_fixture(
        &db,
        include_str!("fixtures/0003_multi_indexer_agreements.sql"),
    )
    .await
    .expect("Failed to run fixture");

    // INDEXER_UNAVAILABLE 10 minutes ago: a transient reason, so outside the
    // 5-minute window it is dropped and the indexer becomes selectable again.
    let agreement_id =
        IndexingAgreementId::from_bytes([0xaa, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 1]);
    sqlx::query(
        r#"
        UPDATE dipper_reg_indexing_agreements
        SET status = 7, rejection_reason = 'INDEXER_UNAVAILABLE', updated_at = timezone('UTC', now()) - interval '10 minutes'
        WHERE id = $1
        "#,
    )
    .bind(agreement_id)
    .execute(&db)
    .await
    .expect("Failed to update agreement");

    let registry = PgRegistry::new(db);

    //* When
    let result = registry
        .get_declined_indexers_by_deployment(30, 1, 5, 1)
        .await
        .expect("Failed to get declined indexers");

    //* Then
    let deployment_1a: DeploymentId = "QmAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA1a"
        .parse()
        .unwrap();
    assert!(
        !result.contains_key(&deployment_1a),
        "10-minute-old INDEXER_UNAVAILABLE rejection should not be in declined list (outside 5-minute window)"
    );
}

#[tokio::test]
async fn get_declined_indexers_manifest_too_large_uses_30_day_window() {
    //* Given
    let (db, _temp_db) = temp_registry_db().await;
    run_fixture(
        &db,
        include_str!("fixtures/0003_multi_indexer_agreements.sql"),
    )
    .await
    .expect("Failed to run fixture");

    // MANIFEST_TOO_LARGE 15 days ago: a structural reason kept in the 30-day
    // window, so a 15-day-old rejection is still excluded from selection.
    let agreement_id =
        IndexingAgreementId::from_bytes([0xaa, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 1]);
    sqlx::query(
        r#"
        UPDATE dipper_reg_indexing_agreements
        SET status = 7, rejection_reason = 'MANIFEST_TOO_LARGE', updated_at = timezone('UTC', now()) - interval '15 days'
        WHERE id = $1
        "#,
    )
    .bind(agreement_id)
    .execute(&db)
    .await
    .expect("Failed to update agreement");

    let registry = PgRegistry::new(db);

    //* When
    let result = registry
        .get_declined_indexers_by_deployment(30, 1, 5, 1)
        .await
        .expect("Failed to get declined indexers");

    //* Then
    let deployment_1a: DeploymentId = "QmAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA1a"
        .parse()
        .unwrap();
    let indexer_a = indexer_id!("1111111111111111111111111111111111111111");
    assert!(
        result.contains_key(&deployment_1a),
        "15-day-old MANIFEST_TOO_LARGE rejection should be in declined list (within 30-day window)"
    );
    let declined = result.get(&deployment_1a).expect("Deployment not found");
    assert!(
        declined.contains(&indexer_a),
        "Indexer A should be in declined list for deployment 1a"
    );
}

// =============================================================================
// apply_reconciliation_batch tests
// =============================================================================

// The chain listener's own tests use a MockRegistry whose batch falls back to the per-row default,
// so only these run the batch SQL that its loop drives every poll.

#[tokio::test]
async fn apply_reconciliation_batch_handles_all_four_item_shapes() {
    //* Given
    let (db, _temp_db) = temp_registry_db().await;
    run_fixture(
        &db,
        include_str!("fixtures/0003_multi_indexer_agreements.sql"),
    )
    .await
    .expect("Failed to run fixture");
    let registry = PgRegistry::new(db);

    let accept_only_id =
        IndexingAgreementId::from_bytes([0xaa, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 1]);
    let cancel_by_indexer_id =
        IndexingAgreementId::from_bytes([0xaa, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 2]);
    let paired_id =
        IndexingAgreementId::from_bytes([0xbb, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 1]);
    let recover_expired_id =
        IndexingAgreementId::from_bytes([0xcc, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 1]);

    let items = vec![
        // accept-only: Created -> AcceptedOnChain
        ReconciliationItem {
            agreement_id: accept_only_id,
            change: Reconciliation::Accept,
            audit: ReconciliationAudit::default(),
        },
        // cancel-only by indexer: AcceptedOnChain -> CanceledByIndexer
        ReconciliationItem {
            agreement_id: cancel_by_indexer_id,
            change: Reconciliation::Cancel(CancelKind::ByIndexer),
            audit: ReconciliationAudit::default(),
        },
        // paired accept+cancel-by-requester: Created -> AcceptedOnChain -> CanceledByRequester
        ReconciliationItem {
            agreement_id: paired_id,
            change: Reconciliation::AcceptThenCancel(CancelKind::ByRequester),
            audit: ReconciliationAudit::default(),
        },
        // accept-only recovery from Expired
        ReconciliationItem {
            agreement_id: recover_expired_id,
            change: Reconciliation::Accept,
            audit: ReconciliationAudit::default(),
        },
    ];

    //* When
    let outcomes = registry
        .apply_reconciliation_batch(&items)
        .await
        .expect("batch should succeed");

    //* Then
    // Every input id appears in the outcome map.
    assert_eq!(
        outcomes.len(),
        items.len(),
        "outcome map covers every input"
    );

    let accept_only = outcomes.get(&accept_only_id).copied().unwrap_or_default();
    assert!(accept_only.did_accept);
    assert!(!accept_only.did_cancel);

    let cancel_only = outcomes
        .get(&cancel_by_indexer_id)
        .copied()
        .unwrap_or_default();
    assert!(!cancel_only.did_accept);
    assert!(cancel_only.did_cancel);

    let paired = outcomes.get(&paired_id).copied().unwrap_or_default();
    assert!(paired.did_accept);
    assert!(paired.did_cancel);

    let recover = outcomes
        .get(&recover_expired_id)
        .copied()
        .unwrap_or_default();
    assert!(recover.did_accept);
    assert!(!recover.did_cancel);

    // Final on-disk statuses match the outcomes.
    let final_status = |id: &IndexingAgreementId| {
        let registry = registry.clone();
        let id = *id;
        async move {
            registry
                .get_indexing_agreement_by_id(&id)
                .await
                .expect("get failed")
                .expect("agreement missing")
                .status
        }
    };
    assert_eq!(
        final_status(&accept_only_id).await,
        IndexingAgreementStatus::AcceptedOnChain
    );
    assert_eq!(
        final_status(&cancel_by_indexer_id).await,
        IndexingAgreementStatus::CanceledByIndexer
    );
    assert_eq!(
        final_status(&paired_id).await,
        IndexingAgreementStatus::CanceledByRequester
    );
    assert_eq!(
        final_status(&recover_expired_id).await,
        IndexingAgreementStatus::AcceptedOnChain
    );
}

#[tokio::test]
async fn recording_a_missed_accept_announces_the_agreement_once() {
    // The chain listener records the accept and cancel of an agreement dipper had
    // already cancelled locally, on every read of its cancelled snapshot. The first
    // values must stick and, once announced, a later read must not announce again.
    let (db, _temp_db) = temp_registry_db().await;
    run_fixture(
        &db,
        include_str!("fixtures/0003_multi_indexer_agreements.sql"),
    )
    .await
    .expect("Failed to run fixture");
    let registry = PgRegistry::new(db);
    let id = IndexingAgreementId::from_bytes([0xbb, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 1]);
    registry
        .mark_indexing_agreement_as_canceled_by_requester(&id)
        .await
        .expect("dipper cancels it locally");

    for (at, by) in [(1_700_000_002, "0xchain"), (1_800_000_000, "0xlater")] {
        registry
            .record_cancel_audit(&id, at, by, Some("0xcxltx"))
            .await
            .expect("cancel record");
        registry
            .record_accepted_audit(&id, at - 1, "0xacc")
            .await
            .expect("accept record");
    }

    let accepted = registry
        .get_agreements_pending_accepted_emission(100)
        .await
        .expect("accepted query");
    let accepted: Vec<_> = accepted.iter().filter(|p| p.agreement_id == id).collect();
    assert_eq!(accepted.len(), 1);
    assert_eq!(accepted[0].accepted_at, 1_700_000_001);
    let terminated = registry
        .get_agreements_pending_terminated_emission(100)
        .await
        .expect("terminated query");
    let terminated: Vec<_> = terminated.iter().filter(|p| p.agreement_id == id).collect();
    assert_eq!(terminated.len(), 1);
    assert_eq!(terminated[0].canceled_at, Some(1_700_000_002));
    assert_eq!(terminated[0].canceled_by.as_deref(), Some("0xchain"));

    registry
        .mark_accepted_event_emitted(&id)
        .await
        .expect("mark accepted");
    registry
        .mark_terminated_event_emitted(&id)
        .await
        .expect("mark terminated");
    registry
        .record_cancel_audit(&id, 1_900_000_000, "0xagain", Some("0xcxltx"))
        .await
        .expect("cancel record");
    registry
        .record_accepted_audit(&id, 1_899_999_999, "0xacc")
        .await
        .expect("accept record");
    assert!(
        !registry
            .get_agreements_pending_accepted_emission(100)
            .await
            .expect("accepted query")
            .iter()
            .any(|p| p.agreement_id == id)
    );
    assert!(
        !registry
            .get_agreements_pending_terminated_emission(100)
            .await
            .expect("terminated query")
            .iter()
            .any(|p| p.agreement_id == id)
    );
}

#[tokio::test]
async fn pending_emission_queries_cover_the_paired_accept_then_cancel() {
    // An agreement accepted and cancelled in 1 snapshot, as when dipper was behind, must still
    // surface for both the accepted and the terminated sweep, though it is no longer
    // AcceptedOnChain.
    let (db, _temp_db) = temp_registry_db().await;
    run_fixture(
        &db,
        include_str!("fixtures/0003_multi_indexer_agreements.sql"),
    )
    .await
    .expect("Failed to run fixture");
    let registry = PgRegistry::new(db);

    let paired_id =
        IndexingAgreementId::from_bytes([0xbb, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 1]);

    // Paired accept+cancel with the on-chain audit populated, as the chain_listener
    // does from the observed snapshot.
    let items = vec![ReconciliationItem {
        agreement_id: paired_id,
        change: Reconciliation::AcceptThenCancel(CancelKind::ByRequester),
        audit: ReconciliationAudit {
            accepted_at: Some(1_700_000_001),
            accepted_tx: Some("0xacc".to_string()),
            canceled_at: Some(1_700_000_002),
            canceled_by: Some("0xcxl".to_string()),
            canceled_tx: Some("0xcxltx".to_string()),
        },
    }];
    let outcomes = registry
        .apply_reconciliation_batch(&items)
        .await
        .expect("batch should succeed");
    let paired = outcomes.get(&paired_id).copied().unwrap_or_default();
    assert!(
        paired.did_accept && paired.did_cancel,
        "paired accept+cancel applied"
    );

    // The row is now CanceledByRequester, yet it must appear in BOTH pending sets.
    let pending_accepted = registry
        .get_agreements_pending_accepted_emission(100)
        .await
        .expect("accepted query");
    assert!(
        pending_accepted.iter().any(|p| p.agreement_id == paired_id),
        "accepted event must NOT be lost for an accepted-then-cancelled agreement"
    );
    let pending_terminated = registry
        .get_agreements_pending_terminated_emission(100)
        .await
        .expect("terminated query");
    assert!(
        pending_terminated
            .iter()
            .any(|p| p.agreement_id == paired_id),
        "terminated event must surface for the cancelled agreement"
    );

    // After stamping each marker, neither query returns the row again (emit-once).
    registry
        .mark_accepted_event_emitted(&paired_id)
        .await
        .expect("mark accepted");
    registry
        .mark_terminated_event_emitted(&paired_id)
        .await
        .expect("mark terminated");
    assert!(
        !registry
            .get_agreements_pending_accepted_emission(100)
            .await
            .expect("accepted query")
            .iter()
            .any(|p| p.agreement_id == paired_id),
        "accepted marker prevents re-emit"
    );
    assert!(
        !registry
            .get_agreements_pending_terminated_emission(100)
            .await
            .expect("terminated query")
            .iter()
            .any(|p| p.agreement_id == paired_id),
        "terminated marker prevents re-emit"
    );
}

#[tokio::test]
async fn apply_reconciliation_batch_no_op_cas_miss_present_with_default_outcome() {
    // The chain listener tells "the row's status didn't match" (a default outcome) from "the whole
    // batch failed" (no outcome) by this. Without the pre-fill it would count every no-op as a
    // failed batch.

    //* Given
    let (db, _temp_db) = temp_registry_db().await;
    run_fixture(
        &db,
        include_str!("fixtures/0003_multi_indexer_agreements.sql"),
    )
    .await
    .expect("Failed to run fixture");
    let registry = PgRegistry::new(db);

    // Already in CanceledByIndexer; cancel-by-indexer's allowed_from is
    // [AcceptedOnChain] so this UPDATE will not match.
    let already_canceled_id =
        IndexingAgreementId::from_bytes([0xaa, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 3]);
    let items = vec![ReconciliationItem {
        agreement_id: already_canceled_id,
        change: Reconciliation::Cancel(CancelKind::ByIndexer),
        audit: ReconciliationAudit::default(),
    }];

    //* When
    let outcomes = registry
        .apply_reconciliation_batch(&items)
        .await
        .expect("batch should succeed even with CAS no-op rows");

    //* Then
    let outcome = outcomes
        .get(&already_canceled_id)
        .copied()
        .expect("CAS no-op id must be present in outcome map (default), not absent");
    assert!(!outcome.did_accept);
    assert!(!outcome.did_cancel);
}

#[tokio::test]
async fn apply_reconciliation_batch_empty_input_is_ok() {
    let (db, _temp_db) = temp_registry_db().await;
    let registry = PgRegistry::new(db);

    let outcomes = registry
        .apply_reconciliation_batch(&[])
        .await
        .expect("empty batch is a fast-path Ok");
    assert!(outcomes.is_empty());
}

#[tokio::test]
async fn apply_reconciliation_batch_paired_rolls_back_on_unmatched_cancel() {
    // If the accept landed but its paired cancel matched no row, a commit would show other readers
    // an AcceptedOnChain row without its cancel, so the batch must roll back and not let the
    // accept land alone.

    //* Given
    let (db, _temp_db) = temp_registry_db().await;
    run_fixture(
        &db,
        include_str!("fixtures/0003_multi_indexer_agreements.sql"),
    )
    .await
    .expect("Failed to run fixture");
    let registry = PgRegistry::new(db);

    let created_id =
        IndexingAgreementId::from_bytes([0xaa, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 1]);
    // Both cancel kinds allow AcceptedOnChain, so a paired accept that lands always permits the
    // cancel and the rollback can't be reached from valid input: this asserts the success.
    let items = vec![ReconciliationItem {
        agreement_id: created_id,
        change: Reconciliation::AcceptThenCancel(CancelKind::ByIndexer),
        audit: ReconciliationAudit::default(),
    }];

    //* When
    let outcomes = registry
        .apply_reconciliation_batch(&items)
        .await
        .expect("paired accept+cancel on Created row succeeds end-to-end");

    //* Then
    let outcome = outcomes.get(&created_id).copied().expect("id present");
    assert!(outcome.did_accept);
    assert!(outcome.did_cancel);
    let final_status = registry
        .get_indexing_agreement_by_id(&created_id)
        .await
        .expect("get failed")
        .expect("agreement missing")
        .status;
    assert_eq!(final_status, IndexingAgreementStatus::CanceledByIndexer);
}

#[tokio::test]
#[expect(
    clippy::too_many_lines,
    reason = "predates this lint; fix when next touched"
)]
async fn count_created_agreements_by_indexer_counts_only_created() {
    //* Given
    let (db, _temp_db) = temp_registry_db().await;
    let registry = PgRegistry::new(db);

    let requested_by = address!("8f8c426f956876325b1e037c6eae9b189952994c");
    let deployments = [
        deployment_id!("QmUzRg2HHMpbgf6Q4VHKNDbtBEJnyp5JWCh2gUX9AV6jXv"),
        deployment_id!("QmXbNL4EMkQ6DAPUcBjYSDXZJdpu1Kb1XkKvNvS8JdT7Hs"),
        deployment_id!("QmYbNL4EMkQ6DAPUcBjYSDXZJdpu1Kb1XkKvNvS8JdT7Hs"),
        deployment_id!("QmZbNL4EMkQ6DAPUcBjYSDXZJdpu1Kb1XkKvNvS8JdT7Hs"),
    ];
    let indexer_a = indexer_id!("3c584ee1d89f43c6ccee17e886a001de2bb4d8a9");
    let indexer_b = indexer_id!("aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa");
    let indexer_c = indexer_id!("bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb");
    let indexer_url: Url = "http://localhost:8020".parse().expect("Invalid URL");

    // Register one agreement per (indexer, deployment) and return its id, so
    // each is a distinct Created row respecting the per-pair unique index.
    async fn seed(
        registry: &PgRegistry,
        requested_by: thegraph_core::alloy::primitives::Address,
        deployment_id: DeploymentId,
        indexer_id: IndexerId,
        indexer_url: Url,
    ) -> IndexingAgreementId {
        let request_id = match registry
            .set_indexing_target_candidates(requested_by, deployment_id, 42161, 3)
            .await
            .expect("set target candidates")
        {
            dipper_pgregistry::IndexingRequestSetTargetOutcome::Inserted { id }
            | dipper_pgregistry::IndexingRequestSetTargetOutcome::Updated { id, .. }
            | dipper_pgregistry::IndexingRequestSetTargetOutcome::NoOp { id } => id,
            other => panic!("unexpected set-target outcome: {other:?}"),
        };
        let mut terms = Faker.fake::<IndexingAgreementTerms>();
        terms.metadata.subgraph_deployment_id = deployment_id;
        registry
            .register_new_indexing_agreement(NewAgreementParams {
                agreement_id: Faker.fake::<IndexingAgreementId>(),
                nonce_uuid: uuid::Uuid::now_v7(),
                request_id,
                deployment_id,
                indexer_id,
                indexer_url,
                terms,
                terms_version_hash: None,
            })
            .await
            .expect("register agreement")
    }

    // Indexer A: 2 Created (deployments 0,1). Indexer B: 1 Created + 1 that
    // we flip to AcceptedOnChain (deployments 0,1). Indexer C: 1 that we flip
    // to Expired (deployment 0). Only Created rows should be counted.
    let _a0 = seed(
        &registry,
        requested_by,
        deployments[0],
        indexer_a,
        indexer_url.clone(),
    )
    .await;
    let _a1 = seed(
        &registry,
        requested_by,
        deployments[1],
        indexer_a,
        indexer_url.clone(),
    )
    .await;
    let _b0 = seed(
        &registry,
        requested_by,
        deployments[0],
        indexer_b,
        indexer_url.clone(),
    )
    .await;
    let b1 = seed(
        &registry,
        requested_by,
        deployments[1],
        indexer_b,
        indexer_url.clone(),
    )
    .await;
    let c0 = seed(
        &registry,
        requested_by,
        deployments[0],
        indexer_c,
        indexer_url.clone(),
    )
    .await;

    registry
        .apply_reconciliation(&b1, Reconciliation::Accept)
        .await
        .expect("flip b1 to AcceptedOnChain");
    registry
        .mark_indexing_agreement_as_expired(&c0)
        .await
        .expect("flip c0 to Expired");

    //* When
    let (per_indexer, global) = registry
        .count_created_agreements_by_indexer()
        .await
        .expect("count created agreements");

    //* Then
    assert_eq!(
        per_indexer.get(&indexer_a).copied(),
        Some(2),
        "A has 2 Created"
    );
    assert_eq!(
        per_indexer.get(&indexer_b).copied(),
        Some(1),
        "B has 1 Created"
    );
    assert_eq!(
        per_indexer.get(&indexer_c).copied(),
        None,
        "C's only row is Expired, so it should be absent"
    );
    assert_eq!(global, 3, "global counts only the 3 Created rows");
}

#[tokio::test]
async fn kafka_consumer_offsets_roundtrip_and_upsert() {
    //* Given
    let (db, _temp_db) = temp_registry_db().await;
    let registry = PgRegistry::new(db);

    let topic = "studio.subgraph.indexing.requests";

    //* When / Then - no offset recorded yet
    let offset = registry
        .get_kafka_consumer_offset(topic, 0)
        .await
        .expect("get offset");
    assert_eq!(offset, None, "a fresh partition has no recorded offset");

    //* When / Then - first write inserts
    registry
        .set_kafka_consumer_offset(topic, 0, 5)
        .await
        .expect("set offset");
    let offset = registry
        .get_kafka_consumer_offset(topic, 0)
        .await
        .expect("get offset");
    assert_eq!(offset, Some(5));

    //* When / Then - second write updates in place
    registry
        .set_kafka_consumer_offset(topic, 0, 42)
        .await
        .expect("update offset");
    let offset = registry
        .get_kafka_consumer_offset(topic, 0)
        .await
        .expect("get offset");
    assert_eq!(offset, Some(42));

    //* When / Then - partitions and topics are independent keys
    registry
        .set_kafka_consumer_offset(topic, 7, 1)
        .await
        .expect("set offset on another partition");
    registry
        .set_kafka_consumer_offset("another.topic", 0, 9)
        .await
        .expect("set offset on another topic");
    assert_eq!(
        registry
            .get_kafka_consumer_offset(topic, 0)
            .await
            .expect("get offset"),
        Some(42)
    );
    assert_eq!(
        registry
            .get_kafka_consumer_offset(topic, 7)
            .await
            .expect("get offset"),
        Some(1)
    );
    assert_eq!(
        registry
            .get_kafka_consumer_offset("another.topic", 0)
            .await
            .expect("get offset"),
        Some(9)
    );
}

/// The topic the set-aside tests read requests from.
const STUDIO_TOPIC: &str = "studio.subgraph.indexing.requests";

/// A Studio request for 3 indexers on chain 1, read from partition 2 of [`STUDIO_TOPIC`] at
/// `record_offset`, whose manifest IPFS could not find.
fn studio_request_at(record_offset: i64) -> SetAsideRequest {
    SetAsideRequest {
        requested_by: address!("8f8c426f956876325b1e037c6eae9b189952994c"),
        deployment_id: deployment_id!("QmUzRg2HHMpbgf6Q4VHKNDbtBEJnyp5JWCh2gUX9AV6jXv"),
        deployment_chain_id: 1,
        num_candidates: 3,
        topic: STUDIO_TOPIC.to_string(),
        partition_id: 2,
        record_offset,
        event_id: format!("event-{record_offset}"),
        reason: "IPFS has no subgraph manifest for this deployment (HTTP 404)".to_string(),
        attempts: 0,
        waited_secs: 0,
    }
}

/// Every set-aside request of [`STUDIO_TOPIC`] due a manifest read, without how long each waited.
async fn due_studio_requests(registry: &PgRegistry) -> Vec<SetAsideRequest> {
    let due = registry
        .get_due_set_aside_studio_requests(STUDIO_TOPIC)
        .await
        .unwrap_or_else(|err| panic!("Failed to list the requests due a manifest read: {err}"));
    due.into_iter().map(without_wait).collect()
}

/// The set-aside requests of partition 2 of [`STUDIO_TOPIC`] whose manifest could be read.
async fn ready_studio_requests(registry: &PgRegistry) -> Vec<SetAsideRequest> {
    let ready = registry
        .get_ready_set_aside_studio_requests(STUDIO_TOPIC, 2)
        .await
        .unwrap_or_else(|err| panic!("Failed to list the ready requests: {err}"));
    ready.into_iter().map(without_wait).collect()
}

/// `request` with its wait cleared, as the wait depends on how long the test took.
fn without_wait(request: SetAsideRequest) -> SetAsideRequest {
    SetAsideRequest {
        waited_secs: 0,
        ..request
    }
}

#[tokio::test]
async fn a_studio_request_set_aside_is_kept_whole_and_due_after_its_wait() {
    //* Given
    let (db, _temp_db) = temp_registry_db().await;
    let registry = PgRegistry::new(db);
    let waiting = studio_request_at(10);
    let due_now = SetAsideRequest {
        deployment_chain_id: 42161,
        ..studio_request_at(11)
    };

    //* When
    let stored = registry
        .set_aside_studio_request(&waiting, 300)
        .await
        .expect("Failed to set the request aside");
    registry
        .set_aside_studio_request(&due_now, 0)
        .await
        .expect("Failed to set the 2nd request aside");

    //* Then
    assert!(stored, "a record not set aside before is reported as new");
    assert_eq!(
        due_studio_requests(&registry).await,
        vec![due_now],
        "every field comes back, and a request is not due before its wait is over"
    );
    assert!(ready_studio_requests(&registry).await.is_empty());
    let other_topic = registry
        .get_due_set_aside_studio_requests("another.topic")
        .await
        .expect("Failed to list another topic's requests");
    assert!(other_topic.is_empty(), "requests are listed by topic");
}

#[tokio::test]
async fn a_newer_record_replaces_a_set_aside_request_and_the_same_record_changes_nothing() {
    //* Given - a request that was read again once and alerted on as still waiting
    let (db, _temp_db) = temp_registry_db().await;
    let registry = PgRegistry::new(db.clone());
    let older = studio_request_at(10);
    registry
        .set_aside_studio_request(&older, 0)
        .await
        .expect("Failed to set the request aside");
    registry
        .retry_set_aside_studio_request_later(&older, "IPFS is down", 0)
        .await
        .expect("Failed to count the attempt");
    sqlx::query(
        "UPDATE dipper_studio_set_aside_requests SET set_aside_at = now() - interval '25 hours'",
    )
    .execute(&db)
    .await
    .expect("Failed to age the request");
    let claimed = registry
        .claim_still_waiting_studio_requests(STUDIO_TOPIC, 24 * 3_600)
        .await
        .expect("Failed to claim the alert");
    assert_eq!(claimed.len(), 1);

    //* When - the same record is read again, then a newer one for the same deployment and chain
    let again = registry
        .set_aside_studio_request(&older, 0)
        .await
        .expect("Failed to set the same record aside again");
    let after_same = due_studio_requests(&registry).await;
    let newer = SetAsideRequest {
        num_candidates: 5,
        ..studio_request_at(11)
    };
    let replaced = registry
        .set_aside_studio_request(&newer, 0)
        .await
        .expect("Failed to set the newer record aside");
    let after_newer = registry
        .get_due_set_aside_studio_requests(STUDIO_TOPIC)
        .await
        .expect("Failed to list the requests due a manifest read");
    let claimed_again = registry
        .claim_still_waiting_studio_requests(STUDIO_TOPIC, 24 * 3_600)
        .await
        .expect("Failed to claim the alert");

    //* Then
    assert!(!again, "the same record is not a new set-aside request");
    assert_eq!(
        after_same,
        vec![SetAsideRequest {
            reason: "IPFS is down".to_string(),
            attempts: 1,
            ..older
        }],
        "it keeps its attempts and its last reason"
    );
    assert!(replaced, "a newer record is a new set-aside request");
    assert_eq!(
        after_newer.len(),
        1,
        "1 row for each requester, deployment and chain"
    );
    assert!(
        after_newer[0].waited_secs < 3_600,
        "the newer request's wait starts when it is set aside: {after_newer:?}"
    );
    assert_eq!(without_wait(after_newer[0].clone()), newer);
    assert!(
        claimed_again.is_empty(),
        "and it is not yet due the alert the older one had"
    );
}

/// A topic that is deleted and made again starts its offsets over, so the record of another
/// event can sit where the record of a request set aside sat. It is not that record again.
#[tokio::test]
async fn another_event_at_the_offset_of_a_set_aside_request_takes_its_place() {
    //* Given
    let (db, _temp_db) = temp_registry_db().await;
    let registry = PgRegistry::new(db);
    let kept = studio_request_at(10);
    registry
        .set_aside_studio_request(&kept, 0)
        .await
        .expect("Failed to set the request aside");
    let another_event = SetAsideRequest {
        num_candidates: 5,
        event_id: "another-event".to_string(),
        ..studio_request_at(10)
    };

    //* When - a manifest read for the request kept ends after the other event took its place
    let replaced = registry
        .set_aside_studio_request(&another_event, 0)
        .await
        .expect("Failed to set the other event's request aside");
    registry
        .mark_set_aside_studio_request_ready(&kept)
        .await
        .expect("Failed to mark the request ready");
    registry
        .retry_set_aside_studio_request_later(&kept, "IPFS is down", 3_600)
        .await
        .expect("Failed to count the attempt");

    //* Then
    assert!(
        replaced,
        "another event is a new request, whatever its offset"
    );
    assert_eq!(due_studio_requests(&registry).await, vec![another_event]);
}

#[tokio::test]
async fn a_set_aside_studio_request_is_forgotten_by_requester_deployment_and_chain() {
    //* Given
    let (db, _temp_db) = temp_registry_db().await;
    let registry = PgRegistry::new(db);
    let request = studio_request_at(10);
    let on_another_chain = SetAsideRequest {
        deployment_chain_id: 42161,
        ..studio_request_at(11)
    };
    for request in [&request, &on_another_chain] {
        registry
            .set_aside_studio_request(request, 0)
            .await
            .expect("Failed to set the request aside");
    }

    //* When
    let forget = || {
        registry.forget_set_aside_studio_request(
            request.requested_by,
            request.deployment_id,
            request.deployment_chain_id,
        )
    };
    let forgotten = forget().await.expect("Failed to forget the request");
    let forgotten_again = forget().await.expect("Failed to forget the request again");

    //* Then
    assert!(forgotten);
    assert!(!forgotten_again, "there was nothing left to forget");
    assert_eq!(due_studio_requests(&registry).await, vec![on_another_chain]);
}

#[tokio::test]
async fn a_set_aside_studio_request_is_forgotten_as_a_record_only_while_it_is_that_record() {
    //* Given - a request that a later record for the same subgraph replaced
    let (db, _temp_db) = temp_registry_db().await;
    let registry = PgRegistry::new(db);
    let listed = studio_request_at(10);
    let newer = studio_request_at(11);
    for request in [&listed, &newer] {
        registry
            .set_aside_studio_request(request, 0)
            .await
            .expect("Failed to set the request aside");
    }

    //* When
    let forgotten_as_listed = registry
        .forget_set_aside_studio_record(&listed)
        .await
        .expect("Failed to forget the request as it was listed");
    let kept = due_studio_requests(&registry).await;
    let forgotten_as_newer = registry
        .forget_set_aside_studio_record(&newer)
        .await
        .expect("Failed to forget the newer request");

    //* Then
    assert!(!forgotten_as_listed, "the newer request took its place");
    assert_eq!(kept, vec![newer], "and is not removed in its stead");
    assert!(forgotten_as_newer);
    assert!(due_studio_requests(&registry).await.is_empty());
}

#[tokio::test]
async fn a_studio_request_marked_ready_is_listed_for_its_partition_until_it_must_wait_again() {
    //* Given
    let (db, _temp_db) = temp_registry_db().await;
    let registry = PgRegistry::new(db);
    let request = studio_request_at(10);
    registry
        .set_aside_studio_request(&request, 0)
        .await
        .expect("Failed to set the request aside");

    //* When
    registry
        .mark_set_aside_studio_request_ready(&request)
        .await
        .expect("Failed to mark the request ready");
    let ready = ready_studio_requests(&registry).await;
    let due_while_ready = due_studio_requests(&registry).await;
    let ready_on_another_partition = registry
        .get_ready_set_aside_studio_requests(STUDIO_TOPIC, 3)
        .await
        .expect("Failed to list another partition's ready requests");
    registry
        .retry_set_aside_studio_request_later(&request, "IPFS is down", 3_600)
        .await
        .expect("Failed to put the request back to waiting");
    let ready_after = ready_studio_requests(&registry).await;
    let due_after = due_studio_requests(&registry).await;
    registry
        .retry_set_aside_studio_request_later(&request, "IPFS is still down", 0)
        .await
        .expect("Failed to count the 2nd attempt");
    let due_at_last = due_studio_requests(&registry).await;

    //* Then
    assert_eq!(ready, vec![request.clone()]);
    assert!(
        due_while_ready.is_empty(),
        "a ready request is read no more"
    );
    assert!(ready_on_another_partition.is_empty());
    assert!(ready_after.is_empty(), "back to waiting, it is not ready");
    assert!(due_after.is_empty(), "nor due before its wait is over");
    assert_eq!(
        due_at_last,
        vec![SetAsideRequest {
            reason: "IPFS is still down".to_string(),
            attempts: 2,
            ..request
        }]
    );
}

#[tokio::test]
async fn a_manifest_read_for_a_replaced_record_leaves_the_newer_request_alone() {
    //* Given - the read was for the record at 10, replaced by the one at 11 in the meantime
    let (db, _temp_db) = temp_registry_db().await;
    let registry = PgRegistry::new(db);
    let replaced = studio_request_at(10);
    let newer = studio_request_at(11);
    for request in [&replaced, &newer] {
        registry
            .set_aside_studio_request(request, 0)
            .await
            .expect("Failed to set the request aside");
    }

    //* When
    registry
        .retry_set_aside_studio_request_later(&replaced, "IPFS is down", 3_600)
        .await
        .expect("Failed to count the attempt");
    let after_a_failed_read = due_studio_requests(&registry).await;
    registry
        .mark_set_aside_studio_request_ready(&replaced)
        .await
        .expect("Failed to mark the request ready");

    //* Then
    assert_eq!(after_a_failed_read, vec![newer.clone()]);
    assert_eq!(due_studio_requests(&registry).await, vec![newer]);
    assert!(ready_studio_requests(&registry).await.is_empty());
}

#[tokio::test]
async fn the_still_waiting_alert_is_claimed_once_for_each_set_aside_request() {
    //* Given - 1 request set aside 25 hours ago and 1 just now
    let (db, _temp_db) = temp_registry_db().await;
    let registry = PgRegistry::new(db.clone());
    let old = studio_request_at(10);
    let fresh = SetAsideRequest {
        deployment_chain_id: 42161,
        ..studio_request_at(11)
    };
    for request in [&old, &fresh] {
        registry
            .set_aside_studio_request(request, 300)
            .await
            .expect("Failed to set the request aside");
    }
    sqlx::query(
        "UPDATE dipper_studio_set_aside_requests SET set_aside_at = now() - interval '25 hours' \
         WHERE record_offset = 10",
    )
    .execute(&db)
    .await
    .expect("Failed to age the request");

    //* When
    let claim = || registry.claim_still_waiting_studio_requests(STUDIO_TOPIC, 24 * 3_600);
    let other_topic = registry
        .claim_still_waiting_studio_requests("another.topic", 24 * 3_600)
        .await
        .expect("Failed to claim another topic's alerts");
    let first = claim().await.expect("Failed to claim the alerts");
    let second = claim().await.expect("Failed to claim the alerts again");

    //* Then
    assert!(other_topic.is_empty());
    assert_eq!(first.len(), 1, "only the request waiting over 24 hours");
    assert!(
        first[0].waited_secs >= 25 * 3_600,
        "the claim says how long it has waited: {first:?}"
    );
    assert_eq!(without_wait(first[0].clone()), old);
    assert!(
        second.is_empty(),
        "claimed once, it is not handed out again"
    );
}

/// Whether `conn` takes the lock within 5 seconds: Postgres ends a session a moment after its
/// client has gone, so a lock that was just given up is not free at once.
async fn takes_the_lock_within_5_seconds(
    conn: &mut dipper_pgregistry::AdvisoryLockConnection,
) -> Result<bool, Error> {
    for _ in 0..50 {
        if conn.try_lock().await? {
            return Ok(true);
        }
        tokio::time::sleep(std::time::Duration::from_millis(100)).await;
    }
    Ok(false)
}

#[tokio::test]
async fn an_advisory_lock_is_held_by_1_connection_until_that_connection_is_gone() {
    //* Given
    let (db, _temp_db) = temp_registry_db().await;
    let registry = PgRegistry::new(db);
    let minute = std::time::Duration::from_secs(60);
    let connect = async |key| {
        registry
            .advisory_lock_connection(key, "dipper-test-lock", minute)
            .await
            .expect("open a connection for the lock")
    };
    let (mut first, mut second, mut third) =
        (connect(42).await, connect(42).await, connect(42).await);
    let mut other_key = connect(43).await;

    //* When / Then - 1 connection holds a key at a time, and another key is another lock
    assert!(first.try_lock().await.expect("try the lock"));
    assert!(
        !second.try_lock().await.expect("try the lock"),
        "the 1st connection holds it"
    );
    assert!(other_key.try_lock().await.expect("try the lock"));
    assert!(first.is_alive().await);

    //* When / Then - closing the holder's connection gives the lock up
    first.close().await.expect("close the 1st connection");
    let taken = takes_the_lock_within_5_seconds(&mut second).await;
    assert!(
        taken.expect("try the lock"),
        "the lock is free once its holder has closed"
    );

    //* When / Then - so does a holder whose connection is lost without a goodbye
    assert!(!third.try_lock().await.expect("try the lock"));
    drop(second);
    let taken = takes_the_lock_within_5_seconds(&mut third).await;
    assert!(
        taken.expect("try the lock"),
        "the lock is free once its holder's connection is gone"
    );
}

/// A holder whose machine or network vanishes sends no goodbye, so the database goes on
/// believing in its session and its lock. The idle timeout is what ends such a session.
#[tokio::test]
async fn a_lock_connection_that_goes_quiet_is_ended_by_the_database_and_its_lock_freed() {
    use std::time::Duration;

    //* Given
    let (db, _temp_db) = temp_registry_db().await;
    let registry = PgRegistry::new(db);
    let connect = async |key, idle_timeout| {
        registry
            .advisory_lock_connection(key, "dipper-test-lock", idle_timeout)
            .await
            .expect("open a connection for the lock")
    };
    let mut waiting = connect(42, Duration::from_secs(60)).await;
    let mut waiting_for_the_other = connect(43, Duration::from_secs(60)).await;
    let mut quiet = connect(42, Duration::from_secs(2)).await;
    assert_eq!(quiet.idle_timeout_refused(), None);
    assert!(quiet.try_lock().await.expect("try the lock"));
    let mut spoken_on = connect(43, Duration::from_secs(2)).await;
    assert!(spoken_on.try_lock().await.expect("try the lock"));
    assert!(!waiting.try_lock().await.expect("try the lock"));

    //* When - 4 seconds pass in which only 1 of the 2 holders is asked anything
    for _ in 0..16 {
        tokio::time::sleep(Duration::from_millis(250)).await;
        assert!(
            spoken_on.is_alive().await,
            "a check every 250 ms keeps a session with a 2 second idle timeout"
        );
    }

    //* Then - the quiet holder's session is gone and its lock is free
    let taken = takes_the_lock_within_5_seconds(&mut waiting).await;
    assert!(
        taken.expect("try the lock"),
        "the database ended the quiet session and freed its lock"
    );
    assert!(!quiet.is_alive().await, "the quiet session was ended");

    //* Then - the holder that kept being asked still has its session and its lock
    assert!(spoken_on.is_alive().await);
    assert!(
        !waiting_for_the_other
            .try_lock()
            .await
            .expect("try the lock"),
        "the lock of the session that was spoken on is still held"
    );
}

/// The database refuses the idle timeout when it is older than Postgres 14, which does not
/// know the setting. It refuses a value past the setting's range the same way, as done here.
#[tokio::test]
async fn a_database_that_refuses_the_idle_timeout_still_gives_a_connection_for_the_lock() {
    //* Given
    let (db, _temp_db) = temp_registry_db().await;
    let registry = PgRegistry::new(db);
    let more_than_the_database_allows = std::time::Duration::from_secs(30 * 24 * 3_600);

    //* When
    let mut conn = registry
        .advisory_lock_connection(42, "dipper-test-lock", more_than_the_database_allows)
        .await
        .expect("open a connection for the lock");

    //* Then - the refusal is kept to be reported, and the lock works without the timeout
    let refusal = conn.idle_timeout_refused().map(str::to_owned);
    assert!(
        refusal.as_deref().is_some_and(|said| !said.is_empty()),
        "the database's refusal is kept: {refusal:?}"
    );
    assert!(conn.try_lock().await.expect("try the lock"));
    assert!(conn.is_alive().await);
}

/// The lock's session has a name of its own, so it can be told from the pool's in
/// `pg_stat_activity` when someone has to end it by hand. The name follows the pool's, so a
/// takeover by another dipper process ends it with the rest.
#[tokio::test]
async fn a_lock_connection_is_listed_by_the_database_under_its_name() {
    //* Given
    let (db, _temp_db) = temp_registry_db().await;
    let registry = PgRegistry::new(db.clone());
    let pool_name = db
        .connect_options()
        .get_application_name()
        .map(str::to_owned)
        .expect("the pool's sessions are named for their process");
    let named = async || {
        sqlx::query_scalar::<_, i64>(
            "SELECT count(*) FROM pg_stat_activity WHERE application_name = $1",
        )
        .bind(format!("{pool_name}/dipper-test-lock"))
        .fetch_one(&db)
        .await
        .expect("read pg_stat_activity")
    };
    assert_eq!(
        named().await,
        0,
        "the pool's sessions do not carry the name"
    );

    //* When
    let conn = registry
        .advisory_lock_connection(42, "dipper-test-lock", std::time::Duration::from_secs(60))
        .await
        .expect("open a connection for the lock");

    //* Then
    assert_eq!(named().await, 1);
    conn.close().await.expect("close the connection");
}

#[tokio::test]
async fn count_created_agreements_by_indexer_counts_offers_being_withdrawn() {
    //* Given
    let (db, _temp_db) = temp_registry_db().await;
    let registry = PgRegistry::new(db);
    let requested_by = address!("8f8c426f956876325b1e037c6eae9b189952994c");
    let indexer = indexer_id!("cccccccccccccccccccccccccccccccccccccccc");
    let now = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_secs();
    // 3 agreements being cancelled: an offer still open, 1 accepted, 1 past its deadline.
    let mut ids = Vec::new();
    for (deployment_id, deadline) in [
        (
            deployment_id!("QmUzRg2HHMpbgf6Q4VHKNDbtBEJnyp5JWCh2gUX9AV6jXv"),
            now + 3_600,
        ),
        (
            deployment_id!("QmXbNL4EMkQ6DAPUcBjYSDXZJdpu1Kb1XkKvNvS8JdT7Hs"),
            now + 3_600,
        ),
        (
            deployment_id!("QmYbNL4EMkQ6DAPUcBjYSDXZJdpu1Kb1XkKvNvS8JdT7Hs"),
            now - 60,
        ),
    ] {
        let request_id = match registry
            .set_indexing_target_candidates(requested_by, deployment_id, 42161, 3)
            .await
            .expect("set target candidates")
        {
            dipper_pgregistry::IndexingRequestSetTargetOutcome::Inserted { id } => id,
            other => panic!("unexpected set-target outcome: {other:?}"),
        };
        let mut terms = Faker.fake::<IndexingAgreementTerms>();
        terms.metadata.subgraph_deployment_id = deployment_id;
        terms.deadline = deadline;
        let id = registry
            .register_new_indexing_agreement(NewAgreementParams {
                agreement_id: Faker.fake::<IndexingAgreementId>(),
                nonce_uuid: uuid::Uuid::now_v7(),
                request_id,
                deployment_id,
                indexer_id: indexer,
                indexer_url: "http://localhost:8020".parse().expect("Invalid URL"),
                terms,
                terms_version_hash: None,
            })
            .await
            .expect("register agreement");
        registry
            .mark_indexing_agreement_as_cancelling(&id)
            .await
            .expect("mark cancelling");
        ids.push(id);
    }
    registry
        .record_accepted_audit(&ids[1], now, "0xacc")
        .await
        .expect("accept record");

    //* When
    let (per_indexer, global) = registry
        .count_created_agreements_by_indexer()
        .await
        .expect("count in-flight offers");

    //* Then
    assert_eq!(
        per_indexer.get(&indexer).copied(),
        Some(1),
        "only the open offer can still be accepted"
    );
    assert_eq!(global, 1);
}

#[tokio::test]
async fn an_abandoned_agreement_holds_its_slot_while_it_may_still_be_paid() {
    //* Given
    let (db, _temp_db) = temp_registry_db().await;
    let registry = PgRegistry::new(db);
    let deployment_id = deployment_id!("QmUzRg2HHMpbgf6Q4VHKNDbtBEJnyp5JWCh2gUX9AV6jXv");
    let request_id = match registry
        .set_indexing_target_candidates(
            address!("8f8c426f956876325b1e037c6eae9b189952994c"),
            deployment_id,
            42161,
            3,
        )
        .await
        .expect("set target candidates")
    {
        dipper_pgregistry::IndexingRequestSetTargetOutcome::Inserted { id } => id,
        other => panic!("unexpected set-target outcome: {other:?}"),
    };
    let mut ids = Vec::new();
    for indexer_id in [
        indexer_id!("aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"),
        indexer_id!("bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb"),
    ] {
        let mut terms = Faker.fake::<IndexingAgreementTerms>();
        terms.metadata.subgraph_deployment_id = deployment_id;
        let id = registry
            .register_new_indexing_agreement(NewAgreementParams {
                agreement_id: Faker.fake::<IndexingAgreementId>(),
                nonce_uuid: uuid::Uuid::now_v7(),
                request_id,
                deployment_id,
                indexer_id,
                indexer_url: "http://localhost:8020".parse().expect("Invalid URL"),
                terms,
                terms_version_hash: None,
            })
            .await
            .expect("register agreement");
        registry
            .apply_reconciliation(&id, Reconciliation::Accept)
            .await
            .expect("accept");
        ids.push(id);
    }
    let (abandoned, unwanted) = (ids[0], ids[1]);
    registry
        .mark_indexing_agreement_as_abandoning(&abandoned)
        .await
        .expect("abandon");
    registry
        .mark_indexing_agreement_as_cancelling(&unwanted)
        .await
        .expect("cancel");
    let held = || async {
        registry
            .get_abandoned_indexers_holding_slots(&request_id)
            .await
            .expect("held slots")
            .len()
    };

    //* Then
    assert_eq!(held().await, 1, "only the abandoned one holds its slot");
    registry
        .record_cancel_check(&abandoned, 0, Some(true))
        .await
        .expect("seen ended");
    assert_eq!(held().await, 0, "not once the chain shows it ended");
    registry
        .record_cancel_check(&abandoned, 0, Some(false))
        .await
        .expect("seen live again");
    assert_eq!(held().await, 1);
    registry
        .mark_replacement_queued(&abandoned)
        .await
        .expect("replacement queued");
    assert_eq!(held().await, 0, "not once its replacement is queued");
}

fn fixture_agreement(prefix: u8) -> IndexingAgreementId {
    let mut bytes = [0u8; 16];
    bytes[0] = prefix;
    bytes[15] = 1;
    IndexingAgreementId::from_bytes(bytes)
}

#[tokio::test]
async fn cancelling_agreements_are_listed_until_their_cancel_fails_too_often() {
    let (db, _temp_db) = temp_registry_db().await;
    run_fixture(
        &db,
        include_str!("fixtures/0003_multi_indexer_agreements.sql"),
    )
    .await
    .expect("Failed to run fixture");
    let created = fixture_agreement(0xaa);
    let registry = PgRegistry::new(db.clone());
    let accepted =
        IndexingAgreementId::from_bytes([0xaa, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 2]);
    let ended =
        IndexingAgreementId::from_bytes([0xaa, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 3]);
    let expired = fixture_agreement(0xcc);

    for id in [created, accepted, expired] {
        registry
            .mark_indexing_agreement_as_cancelling(&id)
            .await
            .expect("an agreement that may be live can be marked cancelling");
    }
    let result = registry.mark_indexing_agreement_as_cancelling(&ended).await;
    assert!(
        matches!(result, Err(Error::NoRecordsUpdated)),
        "got {result:?}"
    );
    registry
        .mark_indexing_agreement_as_canceled_by_requester(&expired)
        .await
        .expect("leave 2 cancelling");
    registry
        .record_accepted_audit(&accepted, 1_700_000_000, "0xacc")
        .await
        .expect("accept record");

    let just_marked = registry
        .get_cancelling_agreements(100, 2, 5)
        .await
        .expect("cancelling query");
    assert!(
        just_marked.is_empty(),
        "one just marked waits for the cancel sent with the mark to be mined"
    );

    let listed = registry
        .get_cancelling_agreements(100, 2, 0)
        .await
        .expect("cancelling query");
    let mut seen: Vec<_> = listed
        .iter()
        .map(|row| {
            (
                row.agreement.id,
                row.accepted_on_chain,
                row.agreement.status,
            )
        })
        .collect();
    seen.sort_by_key(|(id, ..)| *id);
    assert_eq!(
        seen,
        vec![
            (created, false, IndexingAgreementStatus::Cancelling),
            (accepted, true, IndexingAgreementStatus::Cancelling),
        ]
    );

    for attempts in [1, 2] {
        let counted = registry.record_cancel_check(&created, 1, None).await;
        assert_eq!(counted.unwrap(), attempts);
    }
    let listed = registry
        .get_cancelling_agreements(100, 2, 0)
        .await
        .expect("cancelling query");
    let ids: Vec<_> = listed.iter().map(|row| row.agreement.id).collect();
    assert_eq!(
        ids,
        vec![accepted],
        "one that failed too often waits an hour between checks"
    );

    sqlx::query(
        "UPDATE dipper_reg_indexing_agreements \
         SET cancel_checked_at = cancel_checked_at - INTERVAL '2 hours' WHERE id = $1",
    )
    .bind(created)
    .execute(&db)
    .await
    .expect("Failed to age the check");
    let listed = registry
        .get_cancelling_agreements(100, 2, 0)
        .await
        .expect("cancelling query");
    assert!(
        listed.iter().any(|row| row.agreement.id == created),
        "and is tried again after it"
    );

    let not_cancelling = registry
        .record_cancel_check(&fixture_agreement(0xbb), 1, None)
        .await;
    assert!(matches!(not_cancelling, Err(Error::NoRecordsUpdated)));
}

#[tokio::test]
async fn cancelling_agreements_that_may_be_paying_go_first() {
    let (db, _temp_db) = temp_registry_db().await;
    run_fixture(
        &db,
        include_str!("fixtures/0003_multi_indexer_agreements.sql"),
    )
    .await
    .expect("Failed to run fixture");
    let offer = fixture_agreement(0xaa);
    // An offer still open to acceptance, so only the accepted agreement can be paying.
    sqlx::query(
        "UPDATE dipper_reg_indexing_agreements \
         SET terms = jsonb_set(terms::jsonb, '{deadline}', to_jsonb(4102444800::bigint)) \
         WHERE id = $1",
    )
    .bind(offer)
    .execute(&db)
    .await
    .expect("Failed to update deadline");
    let registry = PgRegistry::new(db.clone());
    let accepted =
        IndexingAgreementId::from_bytes([0xaa, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 2]);
    registry
        .record_accepted_audit(&accepted, 1_700_000_000, "0xacc")
        .await
        .expect("accept record");
    for id in [accepted, offer] {
        registry
            .mark_indexing_agreement_as_cancelling(&id)
            .await
            .expect("mark cancelling");
    }
    let order = async || -> Vec<IndexingAgreementId> {
        let listed = registry
            .get_cancelling_agreements(100, 2, 0)
            .await
            .expect("cancelling query");
        listed.iter().map(|row| row.agreement.id).collect()
    };

    registry
        .record_cancel_check(&accepted, 0, None)
        .await
        .unwrap();
    assert_eq!(
        order().await,
        vec![accepted, offer],
        "one accepted on-chain may be paying its indexer, so it goes ahead of an offer newly \
         marked, which counts as checked when it was marked"
    );

    registry.record_cancel_check(&offer, 0, None).await.unwrap();
    assert_eq!(order().await, vec![accepted, offer]);

    sqlx::query(
        "UPDATE dipper_reg_indexing_agreements \
         SET cancel_checked_at = cancel_checked_at - INTERVAL '2 hours' WHERE id = $1",
    )
    .bind(offer)
    .execute(&db)
    .await
    .expect("Failed to age the check");
    assert_eq!(
        order().await,
        vec![offer, accepted],
        "an offer unchecked for over an hour isn't held back for ever"
    );
}

#[tokio::test]
async fn a_cancelling_agreement_keeps_when_it_was_first_found_ended() {
    let (db, _temp_db) = temp_registry_db().await;
    run_fixture(
        &db,
        include_str!("fixtures/0003_multi_indexer_agreements.sql"),
    )
    .await
    .expect("Failed to run fixture");
    let registry = PgRegistry::new(db);
    let id = fixture_agreement(0xaa);
    registry
        .mark_indexing_agreement_as_cancelling(&id)
        .await
        .expect("mark cancelling");
    let ended_seen_at = async || {
        registry
            .get_cancelling_agreements(100, 10, 0)
            .await
            .expect("cancelling query")[0]
            .ended_seen_at
    };

    registry
        .record_cancel_check(&id, 0, Some(true))
        .await
        .unwrap();
    let first = ended_seen_at().await.expect("found ended");
    registry
        .record_cancel_check(&id, 0, Some(true))
        .await
        .unwrap();
    registry.record_cancel_check(&id, 0, None).await.unwrap();
    assert_eq!(
        ended_seen_at().await,
        Some(first),
        "kept from the first time"
    );

    registry
        .record_cancel_check(&id, 0, Some(false))
        .await
        .unwrap();
    assert_eq!(ended_seen_at().await, None, "found live again");
}

#[tokio::test]
async fn an_ended_agreement_found_live_on_chain_goes_back_to_cancelling() {
    let (db, _temp_db) = temp_registry_db().await;
    run_fixture(
        &db,
        include_str!("fixtures/0003_multi_indexer_agreements.sql"),
    )
    .await
    .expect("Failed to run fixture");
    let registry = PgRegistry::new(db.clone());
    let ended = fixture_agreement(0xaa);
    let accepted =
        IndexingAgreementId::from_bytes([0xaa, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 2]);
    registry
        .mark_indexing_agreement_as_cancelling(&ended)
        .await
        .expect("mark cancelling");
    // The withdrawal of its offer, recorded as its end before the offer landed after all.
    registry
        .record_cancel_audit(&ended, 1_700_000_000, "0xpayer", Some("0xwithdrawal"))
        .await
        .expect("cancel record");
    assert_eq!(
        registry.record_cancel_check(&ended, 2, None).await.unwrap(),
        2
    );
    registry
        .mark_indexing_agreement_as_canceled_by_requester(&ended)
        .await
        .expect("mark ended");

    registry
        .reopen_indexing_agreement_cancel(&ended, true)
        .await
        .expect("an ended agreement can be reopened");
    let (canceled_tx,): (Option<String>,) =
        sqlx::query_as("SELECT canceled_tx FROM dipper_reg_indexing_agreements WHERE id = $1")
            .bind(ended)
            .fetch_one(&db)
            .await
            .expect("cancel record query");
    assert_eq!(
        canceled_tx, None,
        "the end on record no longer stands once the chain shows it live"
    );

    // Reopening sends no cancel, so there is none to wait on being mined.
    let listed = registry
        .get_cancelling_agreements(100, 1, 5)
        .await
        .expect("cancelling query");
    let ids: Vec<_> = listed.iter().map(|row| row.agreement.id).collect();
    assert_eq!(ids, vec![ended], "its cancel attempts start afresh");
    let still_wanted = registry
        .reopen_indexing_agreement_cancel(&accepted, true)
        .await;
    assert!(
        matches!(still_wanted, Err(Error::NoRecordsUpdated)),
        "got {still_wanted:?}"
    );
}

#[tokio::test]
async fn an_end_recorded_before_the_accept_gives_way_to_the_real_one() {
    // An offer withdrawn, then accepted when it landed after all: the withdrawal can't be the
    // end of an agreement accepted later, however the agreement came back to be cancelled.
    let (db, _temp_db) = temp_registry_db().await;
    run_fixture(
        &db,
        include_str!("fixtures/0003_multi_indexer_agreements.sql"),
    )
    .await
    .expect("Failed to run fixture");
    let registry = PgRegistry::new(db.clone());
    let id = fixture_agreement(0xaa);
    // The time, canceller and transaction of the end on record, which must all be from 1 end.
    let end = async || -> (Option<i64>, Option<String>, Option<String>) {
        sqlx::query_as(
            "SELECT canceled_at, canceled_by, canceled_tx \
             FROM dipper_reg_indexing_agreements WHERE id = $1",
        )
        .bind(id)
        .fetch_one(&db)
        .await
        .expect("cancel record query")
    };
    let recorded =
        |at: i64, by: &str, tx: &str| (Some(at), Some(by.to_owned()), Some(tx.to_owned()));
    registry
        .record_cancel_audit(&id, 1_000, "0xwithdrawer", Some("0xwithdrawal"))
        .await
        .expect("cancel record");
    assert_eq!(end().await, recorded(1_000, "0xwithdrawer", "0xwithdrawal"));
    registry
        .record_accepted_audit(&id, 2_000, "0xaccept")
        .await
        .expect("accept record");

    registry
        .record_cancel_audit(&id, 3_000, "0xpayer", Some("0xcancel"))
        .await
        .expect("cancel record");
    assert_eq!(end().await, recorded(3_000, "0xpayer", "0xcancel"));

    registry
        .record_cancel_audit(&id, 4_000, "0xlater", Some("0xlater"))
        .await
        .expect("cancel record");
    assert_eq!(
        end().await,
        recorded(3_000, "0xpayer", "0xcancel"),
        "a real end, after the accept, is kept"
    );
}

/// Each write that can change an agreement's end reports a change to an end already announced,
/// whose `terminated` event then goes out again, and nothing otherwise.
#[tokio::test]
async fn a_change_to_an_announced_end_is_reported() {
    let (db, _temp_db) = temp_registry_db().await;
    run_fixture(
        &db,
        include_str!("fixtures/0003_multi_indexer_agreements.sql"),
    )
    .await
    .expect("Failed to run fixture");
    let registry = PgRegistry::new(db.clone());
    let announce = async |id: IndexingAgreementId| {
        registry
            .mark_terminated_event_emitted(&id)
            .await
            .expect("announce");
    };
    let end = |at: u64, by: &str, tx: &str| RecordedEnd {
        canceled_at: Some(at),
        canceled_by: Some(by.to_owned()),
        canceled_tx: Some(tx.to_owned()),
    };

    // An offer withdrawn and announced, then accepted after all, so its real end replaces it.
    let id = fixture_agreement(0xaa);
    let first = registry
        .record_cancel_audit(&id, 1_000, "0xwithdrawer", Some("0xwithdrawal"))
        .await
        .expect("cancel record");
    assert_eq!(first, None, "nothing was announced yet");
    announce(id).await;
    registry
        .record_accepted_audit(&id, 2_000, "0xaccept")
        .await
        .expect("accept record");
    let replaced = registry
        .record_cancel_audit(&id, 3_000, "0xpayer", Some("0xcancel"))
        .await
        .expect("cancel record");
    assert_eq!(
        replaced,
        Some(EndCorrection {
            old: end(1_000, "0xwithdrawer", "0xwithdrawal"),
            new: end(3_000, "0xpayer", "0xcancel"),
        })
    );
    announce(id).await;
    let kept = registry
        .record_cancel_audit(&id, 4_000, "0xlater", Some("0xlater"))
        .await
        .expect("cancel record");
    assert_eq!(kept, None, "an end kept is no change");

    // Found live on-chain after its announced end, which no longer stands.
    registry
        .mark_indexing_agreement_as_canceled_by_requester(&id)
        .await
        .expect("mark ended");
    let unread = registry
        .reopen_indexing_agreement_cancel(&id, false)
        .await
        .expect("reopen");
    assert_eq!(
        unread, None,
        "an unread chain keeps the end and its announcement"
    );
    registry
        .mark_indexing_agreement_as_canceled_by_requester(&id)
        .await
        .expect("mark ended");
    let reopened = registry
        .reopen_indexing_agreement_cancel(&id, true)
        .await
        .expect("reopen");
    assert_eq!(
        reopened,
        Some(EndCorrection {
            old: end(3_000, "0xpayer", "0xcancel"),
            new: RecordedEnd::default(),
        })
    );

    // The chain's accept and end, read together, replace an announced withdrawal the same way.
    let other =
        IndexingAgreementId::from_bytes([0xaa, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 2]);
    sqlx::query(
        "UPDATE dipper_reg_indexing_agreements SET canceled_at = 50, canceled_by = '0xwd', \
         canceled_tx = '0xwd', terminated_event_emitted_at = now() WHERE id = $1",
    )
    .bind(other)
    .execute(&db)
    .await
    .expect("withdraw");
    let read = async || {
        registry
            .record_accept_and_cancel_audit(&other, 100, "0xacc", 200, "0xpayer", Some("0xend"))
            .await
            .expect("record")
    };
    assert_eq!(
        read().await,
        Some(EndCorrection {
            old: end(50, "0xwd", "0xwd"),
            new: end(200, "0xpayer", "0xend"),
        })
    );
    announce(other).await;
    assert_eq!(read().await, None, "a replay changes nothing");
}

#[tokio::test]
async fn a_cancelling_agreement_stays_live_and_unannounced_until_it_ends() {
    let (db, _temp_db) = temp_registry_db().await;
    run_fixture(
        &db,
        include_str!("fixtures/0003_multi_indexer_agreements.sql"),
    )
    .await
    .expect("Failed to run fixture");
    let registry = PgRegistry::new(db);
    let cancelling =
        IndexingAgreementId::from_bytes([0xaa, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 2]);
    let by_indexer = fixture_agreement(0xbb);
    registry
        .mark_indexing_agreement_as_canceled_by_requester(&fixture_agreement(0xaa))
        .await
        .expect("cancel the other live agreement");
    for id in [cancelling, by_indexer] {
        registry
            .mark_indexing_agreement_as_cancelling(&id)
            .await
            .expect("mark cancelling");
    }
    registry
        .record_accepted_audit(&cancelling, 1_700_000_000, "0xacc")
        .await
        .expect("accept record");
    registry
        .record_cancel_audit(&cancelling, 1_700_000_001, "0xmgr", Some("0xcxl"))
        .await
        .expect("cancel record");

    assert!(
        !registry.exists_active_agreements().await.unwrap(),
        "agreements being cancelled don't keep the listener polling fast; their retry \
         runs on its own timer"
    );
    let fee_rates = registry
        .get_agreement_fee_rates()
        .await
        .expect("fee rates query");
    assert!(
        fee_rates.iter().any(|(id, ..)| *id == cancelling),
        "its fees still count until the cancel lands"
    );
    let terminated = registry
        .get_agreements_pending_terminated_emission(100)
        .await
        .expect("terminated query");
    assert!(
        terminated.iter().all(|p| p.agreement_id != cancelling),
        "not announced as ended while still cancelling"
    );

    let outcome = registry
        .apply_reconciliation(&by_indexer, Reconciliation::Cancel(CancelKind::ByIndexer))
        .await
        .expect("indexer's cancel read from the chain");
    assert!(outcome.did_cancel);
    registry
        .mark_indexing_agreement_as_canceled_by_requester(&cancelling)
        .await
        .expect("dipper's cancel confirmed");

    let terminated = registry
        .get_agreements_pending_terminated_emission(100)
        .await
        .expect("terminated query");
    assert!(terminated.iter().any(|p| p.agreement_id == cancelling));
}

/// Reassess can mark an agreement `Cancelling` while its offer is mining, and the offer can
/// still land, so its hash is worth keeping. Once the agreement has ended it isn't.
#[tokio::test]
async fn an_offer_mined_after_the_cancel_began_keeps_its_hash() {
    let (db, _temp_db) = temp_registry_db().await;
    run_fixture(
        &db,
        include_str!("fixtures/0003_multi_indexer_agreements.sql"),
    )
    .await
    .expect("Failed to run fixture");
    let registry = PgRegistry::new(db.clone());
    let id = fixture_agreement(0xaa);
    registry
        .mark_indexing_agreement_as_cancelling(&id)
        .await
        .expect("mark cancelling");
    let stored = async || {
        sqlx::query_as::<_, (Option<Vec<u8>>, time::OffsetDateTime)>(
            "SELECT offer_tx_hash, updated_at FROM dipper_reg_indexing_agreements WHERE id = $1",
        )
        .bind(id)
        .fetch_one(&db)
        .await
        .expect("read the agreement")
    };
    let (_, marked_at) = stored().await;

    registry
        .update_offer_tx_hash(&id, &[0x11; 32])
        .await
        .expect("a cancelling agreement takes the hash");
    assert_eq!(
        stored().await,
        (Some(vec![0x11; 32]), marked_at),
        "hash stored, and the time it was marked kept"
    );

    sqlx::query("UPDATE dipper_reg_indexing_agreements SET status = 5 WHERE id = $1")
        .bind(id)
        .execute(&db)
        .await
        .expect("expire the agreement");
    let err = registry
        .update_offer_tx_hash(&id, &[0x22; 32])
        .await
        .expect_err("an ended agreement doesn't take the hash");
    assert!(matches!(err, Error::NoRecordsUpdated));
}

/// An agreement whose indexer stopped serving it is replaced only once it can't be paid, and
/// only once, whatever ended it.
#[tokio::test]
async fn an_abandoned_agreement_awaits_replacement_once_ended_until_queued() {
    let (db, _temp_db) = temp_registry_db().await;
    run_fixture(
        &db,
        include_str!("fixtures/0003_multi_indexer_agreements.sql"),
    )
    .await
    .expect("Failed to run fixture");
    let id = fixture_agreement(0xaa);
    sqlx::query("UPDATE dipper_reg_indexing_agreements SET status = $1 WHERE id = $2")
        .bind(IndexingAgreementStatus::AcceptedOnChain)
        .bind(id)
        .execute(&db)
        .await
        .expect("accept the agreement");
    let registry = PgRegistry::new(db);
    registry
        .mark_indexing_agreement_as_abandoning(&id)
        .await
        .expect("mark abandoning");
    let awaiting = async || {
        registry
            .get_ended_agreements_awaiting_replacement(10)
            .await
            .expect("awaiting query")
            .into_iter()
            .map(|agreement| agreement.id)
            .collect::<Vec<_>>()
    };
    assert!(
        awaiting().await.is_empty(),
        "still cancelling, so maybe paid"
    );

    registry
        .mark_indexing_agreement_as_abandoned_by_indexer(&id)
        .await
        .expect("end it");
    assert_eq!(awaiting().await, vec![id]);

    registry
        .mark_replacement_queued(&id)
        .await
        .expect("note it queued");
    assert!(awaiting().await.is_empty());
}

/// The accept and end of an agreement replayed from the chain go in together: an end already
/// known stays, unless it came before the accept, and then the replayed end is announced.
#[tokio::test]
async fn an_accept_and_end_from_the_chain_are_recorded_in_1_write() {
    let (db, _temp_db) = temp_registry_db().await;
    run_fixture(
        &db,
        include_str!("fixtures/0003_multi_indexer_agreements.sql"),
    )
    .await
    .expect("Failed to run fixture");
    let id = fixture_agreement(0xaa);
    let registry = PgRegistry::new(db.clone());
    let record = async |accepted_at: u64, canceled_at: u64, tx: &str| {
        registry
            .record_accept_and_cancel_audit(
                &id,
                accepted_at,
                "0xacc",
                canceled_at,
                "payer",
                Some(tx),
            )
            .await
            .expect("record");
    };
    let recorded = async || {
        sqlx::query_as::<_, (Option<i64>, Option<i64>, Option<String>, bool)>(
            "SELECT accepted_at, canceled_at, canceled_tx, terminated_event_emitted_at IS NULL \
             FROM dipper_reg_indexing_agreements WHERE id = $1",
        )
        .bind(id)
        .fetch_one(&db)
        .await
        .expect("read")
    };

    // Its offer was withdrawn at 50, already announced, before an accept at 100 came to light.
    sqlx::query(
        "UPDATE dipper_reg_indexing_agreements SET canceled_at = 50, canceled_tx = '0xwd', \
         terminated_event_emitted_at = now() WHERE id = $1",
    )
    .bind(id)
    .execute(&db)
    .await
    .expect("withdraw");
    record(100, 200, "0xend").await;
    assert_eq!(
        recorded().await,
        (Some(100), Some(200), Some("0xend".to_owned()), true),
        "the end before the accept gives way, to be announced again"
    );

    record(300, 400, "0xlater").await;
    assert_eq!(
        recorded().await,
        (Some(100), Some(200), Some("0xend".to_owned()), true),
        "what is already known stays"
    );

    registry
        .mark_terminated_event_emitted(&id)
        .await
        .expect("announce the end");
    record(100, 200, "0xend").await;
    assert_eq!(
        recorded().await,
        (Some(100), Some(200), Some("0xend".to_owned()), false),
        "the chain listener reading the same change again doesn't announce it again"
    );
}

/// An end dipper records itself when the chain listener is slow, with no transaction, is an
/// estimate: the chain's end replaces it whole, never mixed with it, and is announced again.
#[tokio::test]
async fn an_estimated_end_gives_way_whole_to_the_chains() {
    let (db, _temp_db) = temp_registry_db().await;
    run_fixture(
        &db,
        include_str!("fixtures/0003_multi_indexer_agreements.sql"),
    )
    .await
    .expect("Failed to run fixture");
    let registry = PgRegistry::new(db.clone());
    // The end on record, and whether it is yet to be announced.
    let end = async |id: IndexingAgreementId| {
        sqlx::query_as::<_, (Option<i64>, Option<String>, Option<String>, bool)>(
            "SELECT canceled_at, canceled_by, canceled_tx, terminated_event_emitted_at IS NULL \
             FROM dipper_reg_indexing_agreements WHERE id = $1",
        )
        .bind(id)
        .fetch_one(&db)
        .await
        .expect("cancel record query")
    };
    let chains = |unannounced: bool| {
        (
            Some(5_000),
            Some("0xprovider".to_owned()),
            Some("0xend".to_owned()),
            unannounced,
        )
    };

    let id = fixture_agreement(0xaa);
    registry
        .mark_indexing_agreement_as_cancelling(&id)
        .await
        .expect("mark cancelling");
    registry
        .record_accepted_audit(&id, 1_000, "0xacc")
        .await
        .expect("accept record");
    registry
        .record_cancel_audit(&id, 9_000, "0xindexer", None)
        .await
        .expect("estimated end");
    let marked = registry
        .apply_reconciliation(&id, Reconciliation::Cancel(CancelKind::ByIndexer))
        .await
        .expect("mark ended by the indexer");
    assert!(marked.did_cancel);
    // Its terminated event waited an hour for a transaction, then went out with the estimate.
    registry
        .mark_terminated_event_emitted(&id)
        .await
        .expect("announce");

    let read_from_chain = async || {
        registry
            .record_accept_and_cancel_audit(&id, 1_000, "0xacc", 5_000, "0xprovider", Some("0xend"))
            .await
            .expect("the chain's end");
    };
    read_from_chain().await;
    assert_eq!(
        end(id).await,
        chains(true),
        "the chain's end replaces the estimate whole, to be announced again"
    );
    registry
        .mark_terminated_event_emitted(&id)
        .await
        .expect("announce again");
    read_from_chain().await;
    assert_eq!(end(id).await, chains(false), "a replay changes nothing");
    registry
        .record_cancel_audit(&id, 9_500, "0xindexer", None)
        .await
        .expect("another estimate");
    assert_eq!(
        end(id).await,
        chains(false),
        "an estimate never replaces the chain's end"
    );

    // The other writer of an end follows the same rule.
    let other =
        IndexingAgreementId::from_bytes([0xaa, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 2]);
    registry
        .record_accepted_audit(&other, 1_000, "0xacc")
        .await
        .expect("accept record");
    registry
        .record_cancel_audit(&other, 9_000, "0xindexer", None)
        .await
        .expect("estimated end");
    registry
        .record_cancel_audit(&other, 5_000, "0xprovider", Some("0xend"))
        .await
        .expect("end with its transaction");
    assert_eq!(end(other).await, chains(true));
}

/// An ended agreement's `terminated` event waits for the transaction that ended it, which the
/// chain listener can record after dipper marks it ended, but not for ever.
#[tokio::test]
async fn an_end_is_announced_once_its_transaction_is_known_or_after_an_hour() {
    let (db, _temp_db) = temp_registry_db().await;
    run_fixture(
        &db,
        include_str!("fixtures/0003_multi_indexer_agreements.sql"),
    )
    .await
    .expect("Failed to run fixture");
    let id = fixture_agreement(0xaa);
    let registry = PgRegistry::new(db.clone());
    registry
        .mark_indexing_agreement_as_canceled_by_requester(&id)
        .await
        .expect("dipper ends it");
    registry
        .record_accepted_audit(&id, 1_700_000_000, "0xacc")
        .await
        .expect("its accept is known");
    let pending = async || {
        registry
            .get_agreements_pending_terminated_emission(100)
            .await
            .expect("terminated query")
            .iter()
            .any(|p| p.agreement_id == id)
    };
    assert!(!pending().await, "waits for its transaction");

    sqlx::query(
        "UPDATE dipper_reg_indexing_agreements \
         SET updated_at = timezone('UTC', now()) - interval '61 minutes' WHERE id = $1",
    )
    .bind(id)
    .execute(&db)
    .await
    .expect("age it");
    assert!(pending().await, "goes out without one after an hour");

    sqlx::query(
        "UPDATE dipper_reg_indexing_agreements SET updated_at = timezone('UTC', now()) WHERE id = $1",
    )
    .bind(id)
    .execute(&db)
    .await
    .expect("make it recent again");
    registry
        .record_cancel_audit(&id, 1_700_000_100, "0xmgr", Some("0xend"))
        .await
        .expect("its transaction is recorded");
    assert!(
        pending().await,
        "goes out as soon as its transaction is known"
    );
}

// =============================================================================
// Schema checks
// =============================================================================

/// A check that left out a status dipper writes would fail every write of it.
#[tokio::test]
async fn every_status_dipper_writes_can_be_stored() {
    use num_traits::FromPrimitive as _;

    //* Given
    let (db, _temp_db) = temp_registry_db().await;
    run_fixture(
        &db,
        include_str!("fixtures/0003_multi_indexer_agreements.sql"),
    )
    .await
    .expect("Failed to run fixture");
    let agreement_statuses: Vec<i32> = (-100..1_000)
        .filter(|n| IndexingAgreementStatus::from_i32(*n).is_some())
        .collect();
    let request_statuses: Vec<i32> = (-100..1_000)
        .filter(|n| IndexingRequestStatus::from_i32(*n).is_some())
        .collect();
    assert_eq!(agreement_statuses.len(), 9, "{agreement_statuses:?}");
    assert_eq!(request_statuses.len(), 2, "{request_statuses:?}");

    //* Then
    for status in agreement_statuses {
        sqlx::query("UPDATE dipper_reg_indexing_agreements SET status = $1 WHERE id = $2")
            .bind(status)
            .bind(fixture_agreement(0xcc))
            .execute(&db)
            .await
            .unwrap_or_else(|err| panic!("agreement status {status} is refused: {err}"));
    }
    for status in request_statuses {
        sqlx::query("UPDATE dipper_reg_indexing_requests SET status = $1")
            .bind(status)
            .execute(&db)
            .await
            .unwrap_or_else(|err| panic!("request status {status} is refused: {err}"));
    }
}

#[tokio::test]
async fn values_dipper_could_not_read_back_are_refused() {
    //* Given
    let (db, _temp_db) = temp_registry_db().await;
    run_fixture(
        &db,
        include_str!("fixtures/0003_multi_indexer_agreements.sql"),
    )
    .await
    .expect("Failed to run fixture");

    for (check, bad_write) in [
        (
            "dipper_reg_indexing_requests_status_known",
            "UPDATE dipper_reg_indexing_requests SET status = 22",
        ),
        (
            "dipper_reg_indexing_requests_requested_by_20_bytes",
            "UPDATE dipper_reg_indexing_requests SET requested_by = '\\x1234'",
        ),
        (
            "dipper_reg_indexing_requests_chain_id_8_bytes",
            "UPDATE dipper_reg_indexing_requests SET deployment_chain_id = '\\x01'",
        ),
        (
            "dipper_reg_indexing_agreements_status_known",
            "UPDATE dipper_reg_indexing_agreements SET status = 2",
        ),
        (
            "dipper_reg_indexing_agreements_id_16_bytes",
            "UPDATE dipper_reg_indexing_agreements SET id = id || '\\x00'::bytea",
        ),
        (
            "dipper_reg_indexing_agreements_indexer_id_20_bytes",
            "UPDATE dipper_reg_indexing_agreements SET indexer_id = indexer_id || '\\x00'::bytea",
        ),
        (
            "dipper_reg_indexing_agreements_offer_tx_hash_32_bytes",
            "UPDATE dipper_reg_indexing_agreements SET offer_tx_hash = '\\x1234'",
        ),
        (
            "dipper_reg_indexing_agreements_terms_version_hash_32_bytes",
            "UPDATE dipper_reg_indexing_agreements SET terms_version_hash = '\\x1234'",
        ),
        (
            "dipper_reg_indexing_agreements_has_request",
            "UPDATE dipper_reg_indexing_agreements SET indexing_request_id = NULL",
        ),
        (
            "dipper_chain_listener_state_last_processed_id_16_bytes",
            "INSERT INTO dipper_chain_listener_state \
             (chain_id, last_processed_block, last_processed_id) VALUES (1, 1, '\\x1234')",
        ),
        (
            "dipper_chain_listener_set_aside_agreement_id_16_bytes",
            "INSERT INTO dipper_chain_listener_set_aside_changes (agreement_id, change_block) \
         VALUES ('\\x1234', 1)",
        ),
        (
            "dipper_indexer_dips_info_missing_indexer_id_20_bytes",
            "INSERT INTO dipper_indexer_dips_info_missing (indexer_id, missing_secs) \
         VALUES ('\\x1234', 1)",
        ),
        (
            "dipper_reg_request_signing_times_requested_by_20_bytes",
            "INSERT INTO dipper_reg_request_signing_times \
             (requested_by, deployment_id, deployment_chain_id, newest_signed_at) \
         VALUES ('\\x1234', 'Qm', '\\x000000000000a4b1', 1)",
        ),
        (
            "dipper_reg_request_signing_times_chain_id_8_bytes",
            "INSERT INTO dipper_reg_request_signing_times \
             (requested_by, deployment_id, deployment_chain_id, newest_signed_at) \
         VALUES ('\\x442a24985444cdc6a4db9503d354918d27b5ea97', 'Qm', '\\x01', 1)",
        ),
        (
            "dipper_studio_set_aside_requests_requested_by_20_bytes",
            "INSERT INTO dipper_studio_set_aside_requests \
             (requested_by, deployment_id, deployment_chain_id, num_candidates, topic, \
              partition_id, record_offset, event_id, reason, next_attempt_at) \
         VALUES ('\\x1234', 'Qm', '\\x000000000000a4b1', 1, 't', 0, 0, 'e', 'r', now())",
        ),
        (
            "dipper_studio_set_aside_requests_chain_id_8_bytes",
            "INSERT INTO dipper_studio_set_aside_requests \
             (requested_by, deployment_id, deployment_chain_id, num_candidates, topic, \
              partition_id, record_offset, event_id, reason, next_attempt_at) \
         VALUES ('\\x442a24985444cdc6a4db9503d354918d27b5ea97', 'Qm', '\\x01', 1, 't', 0, 0, \
                 'e', 'r', now())",
        ),
    ] {
        //* When
        let written = sqlx::query(bad_write).execute(&db).await;

        //* Then
        let refused_by = match &written {
            Err(sqlx::Error::Database(err)) => err.constraint(),
            _ => None,
        };
        assert_eq!(refused_by, Some(check), "{bad_write}: {written:?}");
    }
}

/// Every time column's default must mean the same in an operator's session, whatever its time
/// zone, as in dipper's.
#[tokio::test]
async fn no_column_default_depends_on_the_session_time_zone() {
    let (db, _temp_db) = temp_registry_db().await;

    let depending: Vec<(String,)> = sqlx::query_as(
        "SELECT table_name || '.' || column_name FROM information_schema.columns \
         WHERE table_schema = current_schema() AND column_default IS NOT NULL \
           AND (data_type = 'timestamp without time zone' \
                OR (data_type = 'timestamp with time zone' \
                    AND column_default NOT IN ('now()', 'CURRENT_TIMESTAMP', 'clock_timestamp()')))",
    )
    .fetch_all(&db)
    .await
    .expect("Failed to list the defaults");

    assert!(depending.is_empty(), "{depending:?}");
}

#[tokio::test]
async fn agreements_are_indexed_by_their_request() {
    let (db, _temp_db) = temp_registry_db().await;

    let (indexed,): (bool,) = sqlx::query_as(
        "SELECT EXISTS (SELECT 1 FROM pg_index i \
                        JOIN pg_attribute a ON a.attrelid = i.indrelid AND a.attnum = i.indkey[0] \
                        WHERE i.indrelid = 'dipper_reg_indexing_agreements'::regclass \
                          AND a.attname = 'indexing_request_id' \
                          AND i.indpred IS NULL AND i.indisvalid)",
    )
    .fetch_one(&db)
    .await
    .expect("Failed to list the indexes");

    assert!(indexed);
}

/// A connection as migrations use, to a database with only those before the checks applied.
#[expect(
    clippy::expect_used,
    reason = "test helper; a failure should stop the test"
)]
async fn before_the_checks(base: &PgConnectOptions) -> sqlx::PgConnection {
    let mut operator = writer_fence::operator_options(base.clone())
        .connect()
        .await
        .expect("Failed to connect to temporary database");
    let mut earlier = sqlx::migrate!("./migrations");
    earlier.migrations = earlier
        .iter()
        .filter(|migration| migration.version < 20_261_130_000_000)
        .cloned()
        .collect();
    earlier
        .run(&mut operator)
        .await
        .expect("Failed to run the earlier migrations");
    operator
}

/// The names of the checks on stored values that the database enforces.
#[expect(
    clippy::expect_used,
    reason = "test helper; a failure should stop the test"
)]
async fn stored_value_checks(db: &mut sqlx::PgConnection) -> Vec<String> {
    sqlx::query_scalar(
        "SELECT conname::text FROM pg_constraint \
         WHERE contype = 'c' AND conname ~ '^dipper_.*_(known|bytes|has_request)$' ORDER BY 1",
    )
    .fetch_all(db)
    .await
    .expect("Failed to list the checks")
}

/// A row stored before a check was added must not stop dipper from starting, or fail dipper's
/// later writes to it.
#[tokio::test]
async fn the_migrations_apply_over_rows_the_checks_would_refuse() {
    //* Given
    let (_temp_db, base) = temp_postgres();
    let mut operator = before_the_checks(&base).await;
    operator
        .execute(
            r"
            INSERT INTO dipper_indexer_denylist (indexer_id, reason, created_by, expires_at)
            VALUES ('\x1234', 'slow', 'test@example.com', '3000-01-01'),
                   ('\xaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa', 'slow', 'test@example.com',
                    '3000-01-01');
            INSERT INTO dipper_reg_indexing_requests
                (id, created_at, updated_at, status, requested_by, deployment_id,
                 deployment_chain_id)
            VALUES (gen_random_uuid(), now(), now(), 22, '\x1234', 'Qm', '\x01');
            ",
        )
        .await
        .expect("Failed to store the earlier rows");

    //* When
    dipper_pgregistry::run_db_migrations(&mut operator)
        .await
        .expect("the later migrations apply");

    //* Then
    let denied: Vec<(Vec<u8>,)> = sqlx::query_as("SELECT indexer_id FROM dipper_indexer_denylist")
        .fetch_all(&mut operator)
        .await
        .expect("Failed to read the denylist");
    assert_eq!(
        denied,
        [(vec![0xaa; 20],)],
        "only a row naming no indexer is dropped"
    );
    let checks = stored_value_checks(&mut operator).await;
    assert_eq!(checks.len(), 14, "{checks:?}");
    assert!(
        !checks
            .iter()
            .any(|name| name.starts_with("dipper_reg_indexing_requests_")),
        "the 3 checks the stored request breaks aren't added: {checks:?}"
    );
    let missing = dipper_pgregistry::missing_stored_value_checks(&mut operator)
        .await
        .expect("Failed to list the missing checks");
    assert_eq!(missing.len(), 3, "each start names them: {missing:?}");
    operator
        .execute("UPDATE dipper_reg_indexing_requests SET updated_at = now()")
        .await
        .expect("the stored request can still be written");
}

/// A table that stays busy must not keep the others locked, and a start it fails can be repeated.
#[tokio::test]
async fn a_start_failed_by_a_busy_table_is_finished_by_the_next() {
    //* Given
    let (_temp_db, base) = temp_postgres();
    let mut first_start = before_the_checks(&base).await;
    let mut busy = writer_fence::operator_options(base.clone())
        .connect()
        .await
        .expect("Failed to connect to temporary database");
    busy.execute("BEGIN; SELECT 1 FROM dipper_reg_indexing_agreements")
        .await
        .expect("Failed to keep a table busy");

    //* When
    let failed = dipper_pgregistry::run_db_migrations(&mut first_start).await;
    let mut other = writer_fence::operator_options(base.clone())
        .connect()
        .await
        .expect("Failed to connect to temporary database");
    let checks_so_far = stored_value_checks(&mut other).await;
    let other_table = other
        .execute("SET lock_timeout = '1s'; LOCK TABLE dipper_reg_indexing_requests IN SHARE MODE")
        .await;
    sqlx::Connection::close(first_start)
        .await
        .expect("Failed to disconnect");
    busy.execute("ROLLBACK").await.expect("Failed to roll back");
    let mut second_start = writer_fence::operator_options(base)
        .connect()
        .await
        .expect("Failed to connect to temporary database");
    let finished = dipper_pgregistry::run_db_migrations(&mut second_start).await;

    //* Then
    let failure = failed.expect_err("the busy table fails it").to_string();
    assert!(failure.contains("lock timeout"), "{failure}");
    assert_eq!(
        checks_so_far.len(),
        4,
        "those on the tables before the busy one: {checks_so_far:?}"
    );
    other_table.expect("a table done before it isn't held");
    finished.expect("the next start finishes the rest");
    let checks = stored_value_checks(&mut second_start).await;
    assert_eq!(checks.len(), 17, "{checks:?}");
    let missing = dipper_pgregistry::missing_stored_value_checks(&mut second_start)
        .await
        .expect("Failed to list the missing checks");
    assert!(missing.is_empty(), "{missing:?}");
}

/// On a new database every check is added, and holds for every row.
#[tokio::test]
async fn every_check_is_proven_on_a_new_database() {
    let (db, _temp_db) = temp_registry_db().await;

    let unproven: Vec<(String,)> =
        sqlx::query_as("SELECT conname::text FROM pg_constraint WHERE NOT convalidated")
            .fetch_all(&db)
            .await
            .expect("Failed to list the checks");

    assert!(unproven.is_empty(), "{unproven:?}");
}
