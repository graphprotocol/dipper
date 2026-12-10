//! PostgreSQL implementation of the registry

use std::collections::HashMap;

use dipper_core::ids::{IndexingAgreementId, IndexingRequestId};
use sqlx::{Pool, Postgres, types::Json};
use thegraph_core::{
    DeploymentId, IndexerId,
    alloy::primitives::{Address, ChainId},
};
use url::Url;

/// Parameters for registering a new indexing agreement.
pub struct NewAgreementParams {
    pub agreement_id: IndexingAgreementId,
    pub nonce_uuid: uuid::Uuid,
    pub request_id: IndexingRequestId,
    pub deployment_id: DeploymentId,
    pub indexer_id: IndexerId,
    pub indexer_url: Url,
    pub terms: crate::IndexingAgreementTerms,
    pub terms_version_hash: Option<Vec<u8>>,
}

use self::common::{PgAddress, PgDeploymentId, PgIndexerId, PgU64, PgUrl};
use super::{
    indexing_agreement::{IndexingAgreement, Status as IndexingAgreementStatus},
    indexing_request::{
        IndexingRequest, SetTargetOutcome as IndexingRequestSetTargetOutcome,
        Status as IndexingRequestStatus,
    },
    rejection_reason,
    result::Error,
};

mod advisory_lock;
pub(crate) mod common;
mod indexing_agreement;
mod indexing_request;
mod set_aside_request;

pub use self::{advisory_lock::AdvisoryLockConnection, set_aside_request::SetAsideRequest};

/// Chain listener state row from the database.
#[derive(Debug, Clone)]
pub struct ChainListenerStateRow {
    pub chain_id: u64,
    pub last_processed_block: u64,
    /// `id` of the last consumed entity at `last_processed_block`. `None`
    /// means the cursor sits at a block boundary (genesis or after a
    /// strict block advance). Stored as `BYTEA` and surfaced here as the
    /// strongly-typed `IndexingAgreementId`.
    pub last_processed_id: Option<dipper_core::ids::IndexingAgreementId>,
    pub last_processed_block_timestamp: Option<u64>,
}

/// An on-chain change to an agreement the chain listener set aside after it kept failing to apply:
/// the agreement, and the block the change was seen at.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct SetAsideChange {
    pub agreement_id: IndexingAgreementId,
    pub block: u64,
}

/// Which party cancelled an agreement, for the atomic reconciliation
/// transition written by `apply_reconciliation`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CancelKind {
    /// The reconciliation initiator (dipper's configured signer) cancelled.
    ByRequester,
    /// The indexer cancelled.
    ByIndexer,
}

/// Outcome of an atomic `apply_reconciliation` call. The two booleans
/// report which transitions actually affected a row, so the caller can
/// gate post-commit side effects (e.g. running pending-cancellation
/// bookkeeping only when a fresh `AcceptedOnChain` write happened).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct ReconciliationOutcome {
    pub did_accept: bool,
    pub did_cancel: bool,
}

/// One row's reconciliation request inside a batched apply.
#[derive(Debug, Clone)]
pub struct ReconciliationItem {
    pub agreement_id: dipper_core::ids::IndexingAgreementId,
    pub apply_accept: bool,
    pub cancel: Option<CancelKind>,
    /// On-chain payload observed for this transition, persisted alongside the
    /// status change so a later emission sweep can rebuild the lifecycle event
    /// from the row alone. Only the fields relevant to the applied transition
    /// are populated.
    pub audit: ReconciliationAudit,
}

/// Audit payload captured at reconcile time for later event emission.
///
/// Timestamps are chain seconds; tx hashes and `canceled_by` are the 0x hex
/// string form matching the event wire representation.
#[derive(Debug, Clone, Default)]
pub struct ReconciliationAudit {
    pub accepted_at: Option<u64>,
    pub accepted_tx: Option<String>,
    pub canceled_at: Option<u64>,
    pub canceled_by: Option<String>,
    pub canceled_tx: Option<String>,
}

/// An agreement's end as recorded: when, in chain seconds, who ended it, and in which transaction.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct RecordedEnd {
    pub canceled_at: Option<u64>,
    pub canceled_by: Option<String>,
    pub canceled_tx: Option<String>,
}

/// The indexers to withhold offers from, and how many indexers had an offer on-chain in the same
/// 24 hours, so a caller can tell indexers that stopped accepting from a fault on dipper's side.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct WithheldIndexers {
    pub indexers: Vec<IndexerId>,
    pub offered: i64,
}

/// What recording a cycle of DIPs info checks left, in seconds without a readable answer: each
/// indexer still missing its DIPs info, and each one forgotten, with the time it had built up.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct DipsInfoChecks {
    pub missing: HashMap<IndexerId, i64>,
    pub cleared: HashMap<IndexerId, i64>,
}

/// An announced end that a write replaced or cleared, so its `terminated` event goes out again.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct EndCorrection {
    pub old: RecordedEnd,
    pub new: RecordedEnd,
}

/// What a write that can replace an end returns: whether it cleared that end's announcement, then
/// the end before and after it. The end before is read under a row lock, so it is the one replaced.
type EndChangeRow = (
    bool,
    Option<i64>,
    Option<String>,
    Option<String>,
    Option<i64>,
    Option<String>,
    Option<String>,
);

fn end_correction(row: EndChangeRow) -> Option<EndCorrection> {
    let (announcement_cleared, old_at, old_by, old_tx, new_at, new_by, new_tx) = row;
    let end = |at: Option<i64>, canceled_by, canceled_tx| RecordedEnd {
        canceled_at: at.and_then(|at| u64::try_from(at).ok()),
        canceled_by,
        canceled_tx,
    };
    announcement_cleared.then(|| EndCorrection {
        old: end(old_at, old_by, old_tx),
        new: end(new_at, new_by, new_tx),
    })
}

/// A row that needs a `terminated` lifecycle event emitted. Sourced entirely
/// from the agreement row so the emission sweep is a pure DB -> broker drain.
#[derive(Debug, Clone)]
pub struct PendingTerminatedEvent {
    pub agreement_id: IndexingAgreementId,
    pub indexer_id: IndexerId,
    pub deployment_id: DeploymentId,
    pub protocol_network: ChainId,
    /// Chain seconds of the on-chain cancel; `None` if the cancel audit was
    /// never recorded (the sweep falls back to `updated_at`).
    pub canceled_at: Option<u64>,
    /// 0x address that cancelled; `None` -> the sweep falls back to the manager.
    pub canceled_by: Option<String>,
    /// 0x hex of the cancel tx; `None` -> emitted empty.
    pub canceled_tx: Option<String>,
    /// When the row was marked terminal; the `terminated_at` fallback.
    pub updated_at: time::OffsetDateTime,
}

impl sqlx::FromRow<'_, sqlx::postgres::PgRow> for PendingTerminatedEvent {
    #[expect(
        clippy::cast_sign_loss,
        reason = "predates this lint; fix when next touched"
    )]
    fn from_row(row: &sqlx::postgres::PgRow) -> Result<Self, sqlx::Error> {
        use sqlx::Row as _;
        let agreement_id = row.try_get("id")?;
        let PgIndexerId(indexer_id) = row.try_get("indexer_id")?;
        let sqlx::types::Json(terms): sqlx::types::Json<crate::indexing_agreement::Terms> =
            row.try_get("terms")?;
        let canceled_at: Option<i64> = row.try_get("canceled_at")?;
        let canceled_by: Option<String> = row.try_get("canceled_by")?;
        let canceled_tx: Option<String> = row.try_get("canceled_tx")?;
        let updated_at = row.try_get("updated_at")?;
        Ok(Self {
            agreement_id,
            indexer_id,
            deployment_id: terms.metadata.subgraph_deployment_id,
            protocol_network: terms.metadata.protocol_network,
            canceled_at: canceled_at.map(|v| v as u64),
            canceled_by,
            canceled_tx,
            updated_at,
        })
    }
}

/// A row that needs an `accepted` lifecycle event emitted. Sourced entirely from
/// the agreement row so the emission sweep is a pure DB -> broker drain.
#[derive(Debug, Clone)]
pub struct PendingAcceptedEvent {
    pub agreement_id: IndexingAgreementId,
    pub indexer_id: IndexerId,
    pub deployment_id: DeploymentId,
    pub protocol_network: ChainId,
    /// Chain seconds of the on-chain accept (always present -- the query gates on
    /// `accepted_at IS NOT NULL`).
    pub accepted_at: u64,
    /// 0x hex of the accept tx; empty if unset.
    pub accepted_tx: String,
    /// Agreement end timestamp, from the row's terms.
    pub ends_at: u64,
    /// Payer address, from the row's terms.
    pub payer: Address,
}

impl sqlx::FromRow<'_, sqlx::postgres::PgRow> for PendingAcceptedEvent {
    #[expect(
        clippy::cast_sign_loss,
        reason = "predates this lint; fix when next touched"
    )]
    fn from_row(row: &sqlx::postgres::PgRow) -> Result<Self, sqlx::Error> {
        use sqlx::Row as _;
        let agreement_id = row.try_get("id")?;
        let PgIndexerId(indexer_id) = row.try_get("indexer_id")?;
        let sqlx::types::Json(terms): sqlx::types::Json<crate::indexing_agreement::Terms> =
            row.try_get("terms")?;
        let accepted_at: i64 = row.try_get("accepted_at")?;
        let accepted_tx: Option<String> = row.try_get("accepted_tx")?;
        Ok(Self {
            agreement_id,
            indexer_id,
            deployment_id: terms.metadata.subgraph_deployment_id,
            protocol_network: terms.metadata.protocol_network,
            accepted_at: accepted_at as u64,
            accepted_tx: accepted_tx.unwrap_or_default(),
            ends_at: terms.ends_at,
            payer: terms.payer,
        })
    }
}

/// An agreement dipper is still cancelling on-chain.
#[derive(Debug, Clone)]
pub struct CancellingAgreement {
    pub agreement: IndexingAgreement,
    /// Whether dipper saw it accepted on-chain, so its end is announced.
    pub accepted_on_chain: bool,
    /// When a check first found it no longer live on-chain, if one has.
    pub ended_seen_at: Option<time::OffsetDateTime>,
    /// Whether it is being cancelled because its indexer stopped serving it.
    pub abandoned: bool,
}

impl sqlx::FromRow<'_, sqlx::postgres::PgRow> for CancellingAgreement {
    fn from_row(row: &sqlx::postgres::PgRow) -> Result<Self, sqlx::Error> {
        use sqlx::Row as _;
        let accepted_at: Option<i64> = row.try_get("accepted_at")?;
        Ok(Self {
            agreement: IndexingAgreement::from_row(row)?,
            accepted_on_chain: accepted_at.is_some(),
            ended_seen_at: row.try_get("ended_seen_at")?,
            abandoned: row.try_get("abandoned")?,
        })
    }
}

/// How long an ended agreement's `terminated` event waits for the transaction that ended it.
/// Dipper can mark an agreement ended before the chain listener records that transaction, so
/// the wait lets the event carry it; after this the event goes out without one.
const TERMINATED_TX_WAIT_MINUTES: i32 = 60;

/// How far back missed offers count when deciding whether an indexer has stopped accepting them.
const NON_ACCEPTING_LOOKBACK_HOURS: i32 = 24;

/// How long a missed offer benches the indexer on that subgraph when it is the 1st miss in a
/// row there, and when it is the 2nd. A 3rd or later earns the standard bench.
const FIRST_MISS_BENCH_DAYS: i32 = 1;
const SECOND_MISS_BENCH_DAYS: i32 = 7;

/// How long an indexer that refused an offer as `SENDER_NOT_TRUSTED` is benched on every subgraph,
/// after its 1st attempt refused in a row, its 2nd, and its 3rd or later. A refusal within an hour
/// of the key's grant earns [`NEW_KEY_BENCH`] instead.
const FIRST_UNTRUSTED_BENCH_HOURS: i32 = 1;
const SECOND_UNTRUSTED_BENCH_HOURS: i32 = 6;
const LATER_UNTRUSTED_BENCH_HOURS: i32 = 24;

/// How far back refusals count towards a bench that grows with the attempts refused in a row.
const REFUSAL_STREAK_LOOKBACK_DAYS: i32 = 7;

/// A bench on every subgraph of an indexer that grows with its attempts refused in a row for 1
/// reason; [`PgRegistry::get_indexers_benched_for_refusing`] reads it.
struct RefusalBench {
    /// The rejection reason that marks a refusal.
    reason: &'static str,
    /// Other rejection reasons that leave a streak running. Any other answer ends it.
    leave_running: &'static [&'static str],
    /// Whether a rejection with no reason ends a streak.
    no_reason_ends: bool,
    /// The bench in minutes after the 1st attempt in a row, the 2nd and so on. The last step holds
    /// for every later attempt. A refusal while the bench runs joins the attempt and extends it.
    ladder_minutes: &'static [i32],
}

const UNTRUSTED_BENCH: RefusalBench = RefusalBench {
    reason: rejection_reason::SENDER_NOT_TRUSTED,
    // A refusal for one of these may come before or from the indexer's check of dipper's key, so
    // it says nothing about whether the indexer trusts the key. So does one with no reason.
    leave_running: &[
        rejection_reason::INVALID_SIGNATURE,
        rejection_reason::INDEXER_UNAVAILABLE,
        rejection_reason::UNSPECIFIED,
        rejection_reason::INDEXER_BUSY,
        // A refusal of a key too new for the indexer to know yet is benched on its own.
        rejection_reason::SENDER_NOT_YET_TRUSTED,
    ],
    no_reason_ends: false,
    ladder_minutes: &[
        FIRST_UNTRUSTED_BENCH_HOURS * 60,
        SECOND_UNTRUSTED_BENCH_HOURS * 60,
        LATER_UNTRUSTED_BENCH_HOURS * 60,
    ],
};

/// How long an indexer that refused dipper's key while it was new is benched on every subgraph:
/// about as often as an indexer with indexer-rs's defaults re-reads who holds the role.
const NEW_KEY_BENCH_MINUTES: i32 = 5;

const NEW_KEY_BENCH: RefusalBench = RefusalBench {
    reason: rejection_reason::SENDER_NOT_YET_TRUSTED,
    // As for UNTRUSTED_BENCH: these say nothing about trust, and the full bench covers the last.
    leave_running: &[
        rejection_reason::INVALID_SIGNATURE,
        rejection_reason::INDEXER_UNAVAILABLE,
        rejection_reason::UNSPECIFIED,
        rejection_reason::INDEXER_BUSY,
        rejection_reason::SENDER_NOT_TRUSTED,
    ],
    no_reason_ends: false,
    ladder_minutes: &[NEW_KEY_BENCH_MINUTES],
};

/// How long an indexer whose DIPs server was too busy to take an offer is benched on every
/// subgraph, after its 1st busy attempt in a row, its 2nd, its 3rd, and its 4th or later. An
/// indexer is usually overloaded only briefly, so the 1st bench is short.
const BUSY_BENCH_MINUTES: [i32; 4] = [5, 30, 120, 1_440];

const BUSY_BENCH: RefusalBench = RefusalBench {
    reason: rejection_reason::INDEXER_BUSY,
    // Any other answer, a refusal with no reason included, shows the indexer had room for it.
    leave_running: &[],
    no_reason_ends: true,
    ladder_minutes: &BUSY_BENCH_MINUTES,
};

/// Statuses an on-chain cancel by dipper ends.
const CANCEL_BY_REQUESTER_FROM: &[IndexingAgreementStatus] = &[
    IndexingAgreementStatus::Created,
    IndexingAgreementStatus::AcceptedOnChain,
    IndexingAgreementStatus::Rejected,
    IndexingAgreementStatus::Cancelling,
];

/// Statuses an on-chain cancel by the indexer ends.
const CANCEL_BY_INDEXER_FROM: &[IndexingAgreementStatus] = &[
    IndexingAgreementStatus::AcceptedOnChain,
    IndexingAgreementStatus::Cancelling,
];

/// A row that needs a `request.expired` lifecycle event emitted. Sourced from
/// the agreement row alone; `request_expired_at` is the terms deadline (the true
/// expiry instant), so the sweep needs no chain-time snapshot.
#[derive(Debug, Clone)]
pub struct PendingExpiredEvent {
    pub agreement_id: IndexingAgreementId,
    pub indexer_id: IndexerId,
    pub deployment_id: DeploymentId,
    pub protocol_network: ChainId,
    /// Proposal time (terms `proposed_at`, or the row `created_at` for
    /// pre-`proposed_at` rows).
    pub request_proposed_at: u64,
    /// The deadline that passed -- the true expiry instant.
    pub request_expired_at: u64,
}

impl sqlx::FromRow<'_, sqlx::postgres::PgRow> for PendingExpiredEvent {
    #[expect(
        clippy::cast_sign_loss,
        reason = "predates this lint; fix when next touched"
    )]
    fn from_row(row: &sqlx::postgres::PgRow) -> Result<Self, sqlx::Error> {
        use sqlx::Row as _;
        let agreement_id = row.try_get("id")?;
        let PgIndexerId(indexer_id) = row.try_get("indexer_id")?;
        let created_at: time::OffsetDateTime = row.try_get("created_at")?;
        let sqlx::types::Json(terms): sqlx::types::Json<crate::indexing_agreement::Terms> =
            row.try_get("terms")?;
        let request_proposed_at = match terms.metadata.proposed_at {
            0 => created_at.unix_timestamp().max(0) as u64,
            ts => ts,
        };
        Ok(Self {
            agreement_id,
            indexer_id,
            deployment_id: terms.metadata.subgraph_deployment_id,
            protocol_network: terms.metadata.protocol_network,
            request_proposed_at,
            request_expired_at: terms.deadline,
        })
    }
}

/// A registry that stores indexing requests and agreements in a PostgreSQL database.
#[derive(Clone)]
pub struct PgRegistry {
    pool: Pool<Postgres>,
}

impl PgRegistry {
    /// Create a new instance of the registry with the given PostgreSQL connection pool.
    pub fn new(pool: Pool<Postgres>) -> Self {
        Self { pool }
    }
}

impl PgRegistry {
    /// Set the target number of indexer candidates for the key
    /// `(requested_by, deployment_id, deployment_chain_id)`.
    ///
    /// Atomic upsert: a fresh key inserts a new Open row; an existing Open row
    /// has its `num_candidates` adjusted (or transitions to Canceled when the
    /// new target is zero). See [`IndexingRequestSetTargetOutcome`] for the
    /// returned discriminator.
    pub async fn set_indexing_target_candidates(
        &self,
        requested_by: Address,
        deployment_id: DeploymentId,
        deployment_chain_id: ChainId,
        num_candidates: i32,
    ) -> Result<IndexingRequestSetTargetOutcome, Error> {
        let mut tx = self.pool.begin().await?;

        let existing: Option<(IndexingRequestId, i32)> = sqlx::query_as(
            r#"
            SELECT id, num_candidates
            FROM dipper_reg_indexing_requests
            WHERE requested_by = $1
              AND deployment_id = $2
              AND deployment_chain_id = $3
              AND status = $4
            FOR UPDATE
            "#,
        )
        .bind(PgAddress(requested_by))
        .bind(PgDeploymentId(deployment_id))
        .bind(PgU64(deployment_chain_id))
        .bind(IndexingRequestStatus::Open)
        .fetch_optional(&mut *tx)
        .await?;

        let outcome = match existing {
            None if num_candidates == 0 => IndexingRequestSetTargetOutcome::NoOpAlreadyEmpty,
            None => {
                let new_id = IndexingRequestId::new();
                sqlx::query(
                    r#"
                    INSERT INTO dipper_reg_indexing_requests (
                        id, created_at, updated_at, status,
                        requested_by, deployment_id, deployment_chain_id, num_candidates
                    )
                    VALUES (
                        $1, timezone('UTC', now()), timezone('UTC', now()), $2,
                        $3, $4, $5, $6
                    )
                    "#,
                )
                .bind(new_id)
                .bind(IndexingRequestStatus::Open)
                .bind(PgAddress(requested_by))
                .bind(PgDeploymentId(deployment_id))
                .bind(PgU64(deployment_chain_id))
                .bind(num_candidates)
                .execute(&mut *tx)
                .await?;
                IndexingRequestSetTargetOutcome::Inserted { id: new_id }
            }
            Some((id, existing_count)) if existing_count == num_candidates => {
                IndexingRequestSetTargetOutcome::NoOp { id }
            }
            Some((id, _)) if num_candidates == 0 => {
                sqlx::query(
                    r#"
                    UPDATE dipper_reg_indexing_requests
                    SET status = $1, updated_at = timezone('UTC', now())
                    WHERE id = $2
                    "#,
                )
                .bind(IndexingRequestStatus::Canceled)
                .bind(id)
                .execute(&mut *tx)
                .await?;
                IndexingRequestSetTargetOutcome::Canceled { id }
            }
            Some((id, _)) => {
                sqlx::query(
                    r#"
                    UPDATE dipper_reg_indexing_requests
                    SET num_candidates = $1, updated_at = timezone('UTC', now())
                    WHERE id = $2
                    "#,
                )
                .bind(num_candidates)
                .bind(id)
                .execute(&mut *tx)
                .await?;
                IndexingRequestSetTargetOutcome::Updated {
                    id,
                    new_num_candidates: num_candidates,
                }
            }
        };

        tx.commit().await?;
        Ok(outcome)
    }

    /// Record `signed_at` (seconds since the Unix epoch) as the newest signing time accepted for
    /// the key `(requested_by, deployment_id, deployment_chain_id)`. Returns `false`, recording
    /// nothing, when a request signed at or after it was already recorded for that key.
    ///
    /// The check and the write are 1 statement, so of 2 requests racing for the same key the
    /// older can never be recorded after the newer.
    pub async fn accept_request_signed_at(
        &self,
        requested_by: Address,
        deployment_id: DeploymentId,
        deployment_chain_id: ChainId,
        signed_at: i64,
    ) -> Result<bool, Error> {
        let result = sqlx::query(
            r#"
            INSERT INTO dipper_reg_request_signing_times
                (requested_by, deployment_id, deployment_chain_id, newest_signed_at)
            VALUES ($1, $2, $3, $4)
            ON CONFLICT (requested_by, deployment_id, deployment_chain_id)
            DO UPDATE SET newest_signed_at = EXCLUDED.newest_signed_at
            WHERE dipper_reg_request_signing_times.newest_signed_at < EXCLUDED.newest_signed_at
            "#,
        )
        .bind(PgAddress(requested_by))
        .bind(PgDeploymentId(deployment_id))
        .bind(PgU64(deployment_chain_id))
        .bind(signed_at)
        .execute(&self.pool)
        .await?;
        Ok(result.rows_affected() == 1)
    }

    /// Up to `limit` indexing requests with an id above `after`, in id order, which is the order
    /// they were created in, as ids are time-ordered. `status` keeps only those in that status.
    ///
    /// With no `after` the page starts at the first request: every id is above the all-zero one.
    pub async fn get_indexing_requests_page(
        &self,
        after: Option<IndexingRequestId>,
        status: Option<IndexingRequestStatus>,
        limit: i64,
    ) -> Result<Vec<IndexingRequest>, Error> {
        let after = after.unwrap_or_else(|| uuid::Uuid::nil().into());
        sqlx::query_as(
            r#"
            SELECT
                id,
                created_at,
                updated_at,
                status,
                requested_by,
                deployment_id,
                deployment_chain_id,
                num_candidates
            FROM dipper_reg_indexing_requests
            WHERE id > $1
              AND ($2::int IS NULL OR status = $2)
            ORDER BY id
            LIMIT $3
            "#,
        )
        .bind(after)
        .bind(status)
        .bind(limit)
        .fetch_all(&self.pool)
        .await
        .map_err(Into::into)
    }

    pub async fn get_indexing_request_by_id(
        &self,
        request_id: &IndexingRequestId,
    ) -> Result<Option<IndexingRequest>, Error> {
        sqlx::query_as(
            r#"
            SELECT
                id,
                created_at,
                updated_at,
                status,
                requested_by,
                deployment_id,
                deployment_chain_id,
                num_candidates
            FROM dipper_reg_indexing_requests
            WHERE id = $1
            "#,
        )
        .bind(request_id)
        .fetch_optional(&self.pool)
        .await
        .map_err(Into::into)
    }

    pub async fn get_indexing_requests_by_deployment_id(
        &self,
        deployment_id: &DeploymentId,
    ) -> Result<Vec<IndexingRequest>, Error> {
        sqlx::query_as(
            r#"
            SELECT
                id,
                created_at,
                updated_at,
                status,
                requested_by,
                deployment_id,
                deployment_chain_id,
                num_candidates
            FROM dipper_reg_indexing_requests
            WHERE deployment_id = $1
            "#,
        )
        .bind(PgDeploymentId(*deployment_id))
        .fetch_all(&self.pool)
        .await
        .map_err(Into::into)
    }

    /// Returns all indexing agreements associated with an indexing request that are in an active
    /// state: `CREATED` or `ACCEPTED_ON_CHAIN`.
    pub async fn get_active_indexing_agreements_by_indexing_request_id(
        &self,
        request_id: &IndexingRequestId,
    ) -> Result<Vec<IndexingAgreement>, Error> {
        sqlx::query_as(
            r#"
            SELECT
                id,
                nonce_uuid,
                created_at,
                updated_at,
                status,
                indexing_request_id,
                deployment_id,
                indexer_id,
                indexer_url,
                terms,
                last_block_height,
                last_progress_at,
                rejection_reason,
                terms_version_hash
            FROM dipper_reg_indexing_agreements
            WHERE indexing_request_id = $1 AND status IN ($2, $3)
            "#,
        )
        .bind(request_id)
        .bind(IndexingAgreementStatus::Created)
        .bind(IndexingAgreementStatus::AcceptedOnChain)
        .fetch_all(&self.pool)
        .await
        .map_err(Into::into)
    }

    /// Counts the indexing agreements for a deployment that are accepted on-chain.
    ///
    /// Used to populate `remaining_accepted_indexing_agreements` on the
    /// `terminated` lifecycle event: the number of still-active accepted
    /// agreements left on the Subgraph (deployment) after a cancellation.
    pub async fn count_accepted_agreements_by_deployment(
        &self,
        deployment_id: &DeploymentId,
    ) -> Result<i64, Error> {
        let (count,): (i64,) = sqlx::query_as(
            r#"
            SELECT COUNT(*)
            FROM dipper_reg_indexing_agreements
            WHERE deployment_id = $1 AND status = $2
            "#,
        )
        .bind(PgDeploymentId(*deployment_id))
        .bind(IndexingAgreementStatus::AcceptedOnChain)
        .fetch_one(&self.pool)
        .await?;
        Ok(count)
    }

    pub async fn register_new_indexing_agreement(
        &self,
        params: NewAgreementParams,
    ) -> Result<IndexingAgreementId, Error> {
        let NewAgreementParams {
            agreement_id,
            nonce_uuid,
            request_id,
            deployment_id,
            indexer_id,
            indexer_url,
            terms,
            terms_version_hash,
        } = params;
        sqlx::query_as(
            r#"
            INSERT INTO dipper_reg_indexing_agreements (
                id,
                nonce_uuid,
                created_at,
                updated_at,
                status,
                indexing_request_id,
                deployment_id,
                indexer_id,
                indexer_url,
                terms,
                terms_version_hash
            )
            VALUES (
                $1, $2, timezone('UTC', now()), timezone('UTC', now()), $3, $4, $5, $6,
                $7, $8, $9
            )
            RETURNING id
            "#,
        )
        .bind(agreement_id)
        .bind(nonce_uuid)
        .bind(IndexingAgreementStatus::default())
        .bind(request_id)
        .bind(PgDeploymentId(deployment_id))
        .bind(PgIndexerId(indexer_id))
        .bind(PgUrl(indexer_url))
        .bind(Json(terms))
        .bind(terms_version_hash)
        .fetch_one(&self.pool)
        .await
        .map(|(id,)| id)
        .map_err(Into::into)
    }

    pub async fn get_indexing_agreement_by_id(
        &self,
        agreement_id: &IndexingAgreementId,
    ) -> Result<Option<IndexingAgreement>, Error> {
        sqlx::query_as(
            r#"
            SELECT
                id,
                nonce_uuid,
                created_at,
                updated_at,
                status,
                indexing_request_id,
                deployment_id,
                indexer_id,
                indexer_url,
                terms,
                last_block_height,
                last_progress_at,
                rejection_reason,
                terms_version_hash
            FROM dipper_reg_indexing_agreements
            WHERE id = $1
            "#,
        )
        .bind(agreement_id)
        .fetch_optional(&self.pool)
        .await
        .map_err(Into::into)
    }

    /// Batch lookup of agreements by id. Missing ids are absent from the
    /// returned map. Single round-trip (`WHERE id = ANY($1)`) so the
    /// chain listener's per-page reconcile prep doesn't issue one SELECT
    /// per snapshot.
    pub async fn get_indexing_agreements_by_ids(
        &self,
        agreement_ids: &[IndexingAgreementId],
    ) -> Result<HashMap<IndexingAgreementId, IndexingAgreement>, Error> {
        if agreement_ids.is_empty() {
            return Ok(HashMap::new());
        }
        let rows: Vec<IndexingAgreement> = sqlx::query_as(
            r#"
            SELECT
                id,
                nonce_uuid,
                created_at,
                updated_at,
                status,
                indexing_request_id,
                deployment_id,
                indexer_id,
                indexer_url,
                terms,
                last_block_height,
                last_progress_at,
                rejection_reason,
                terms_version_hash
            FROM dipper_reg_indexing_agreements
            WHERE id = ANY($1)
            "#,
        )
        .bind(agreement_ids)
        .fetch_all(&self.pool)
        .await?;

        Ok(rows.into_iter().map(|a| (a.id, a)).collect())
    }

    pub async fn get_indexing_agreements_by_deployment_id(
        &self,
        deployment_id: &DeploymentId,
    ) -> Result<Vec<IndexingAgreement>, Error> {
        sqlx::query_as(
            r#"
            SELECT
                id,
                nonce_uuid,
                created_at,
                updated_at,
                status,
                indexing_request_id,
                deployment_id,
                indexer_id,
                indexer_url,
                terms,
                last_block_height,
                last_progress_at,
                rejection_reason,
                terms_version_hash
            FROM dipper_reg_indexing_agreements
            WHERE deployment_id = $1
            "#,
        )
        .bind(PgDeploymentId(*deployment_id))
        .fetch_all(&self.pool)
        .await
        .map_err(Into::into)
    }

    pub async fn get_indexing_agreements_by_indexer_id(
        &self,
        indexer_id: &IndexerId,
    ) -> Result<Vec<IndexingAgreement>, Error> {
        sqlx::query_as(
            r#"
            SELECT
                id,
                nonce_uuid,
                created_at,
                updated_at,
                status,
                indexing_request_id,
                deployment_id,
                indexer_id,
                indexer_url,
                terms,
                last_block_height,
                last_progress_at,
                rejection_reason,
                terms_version_hash
            FROM dipper_reg_indexing_agreements
            WHERE indexer_id = $1
            "#,
        )
        .bind(PgIndexerId(*indexer_id))
        .fetch_all(&self.pool)
        .await
        .map_err(Into::into)
    }

    /// Get aggregated deployment-to-indexers mapping for active agreements.
    ///
    /// Returns agreements that are in `CREATED` or `ACCEPTED_ON_CHAIN` status
    /// for any of the provided indexer IDs, grouped by deployment. This performs database-side
    /// aggregation, returning only the deployment IDs and their associated indexer IDs rather
    /// than full agreement objects.
    ///
    /// Returns a map where keys are deployment IDs and values are lists of indexer IDs
    /// that have active agreements for that deployment.
    pub async fn get_pending_agreement_indexers_by_deployment(
        &self,
        indexer_ids: &[IndexerId],
    ) -> Result<HashMap<DeploymentId, Vec<IndexerId>>, Error> {
        if indexer_ids.is_empty() {
            return Ok(HashMap::new());
        }

        let pg_indexer_ids: Vec<PgIndexerId> =
            indexer_ids.iter().map(|id| PgIndexerId(*id)).collect();

        let rows: Vec<(PgDeploymentId, Vec<PgIndexerId>)> = sqlx::query_as(
            r#"
            SELECT
                deployment_id,
                array_agg(indexer_id) as indexer_ids
            FROM dipper_reg_indexing_agreements
            WHERE indexer_id = ANY($1) AND status IN ($2, $3)
            GROUP BY deployment_id
            "#,
        )
        .bind(&pg_indexer_ids[..])
        .bind(IndexingAgreementStatus::Created)
        .bind(IndexingAgreementStatus::AcceptedOnChain)
        .fetch_all(&self.pool)
        .await?;

        Ok(rows
            .into_iter()
            .map(|(deployment, indexers)| {
                (deployment.0, indexers.into_iter().map(|i| i.0).collect())
            })
            .collect())
    }

    /// The query behind [`Self::get_declined_indexers_by_deployment`], kept beside it so its
    /// placeholders sit near the binds that fill them; the method's doc says what each window is
    /// for.
    const DECLINED_INDEXERS_SQL: &str = r#"
            -- Misses count towards a bench for 2 standard benches, so 1 from months ago doesn't
            -- lengthen the bench for a fresh one.
            WITH missed AS (
                SELECT deployment_id, indexer_id, created_at, updated_at,
                       CAST(terms->>'deadline' AS bigint) AS deadline
                FROM dipper_reg_indexing_agreements
                WHERE status = $2 AND offer_tx_hash IS NOT NULL AND rejection_reason IS NULL
                  AND updated_at >= timezone('UTC', now()) - make_interval(days => 2 * $5)
            ),
            -- accepted_at is chain seconds; read it the way updated_at is written, through
            -- timezone('UTC', ...), so the 2 compare like for like. Only acceptances after the
            -- oldest counted miss can matter, so older ones are left out to keep this small.
            accepted AS (
                SELECT deployment_id, indexer_id, accepted_at,
                       timezone('UTC', to_timestamp(accepted_at)) AS at
                FROM dipper_reg_indexing_agreements
                WHERE accepted_at >= EXTRACT(EPOCH FROM now() - make_interval(days => 2 * $5 + 1))
            ),
            -- The misses on each subgraph since the indexer last accepted an offer there.
            streaks AS (
                SELECT m.deployment_id, m.indexer_id, count(*) AS misses,
                       max(m.updated_at) AS last_miss, max(m.deadline) AS last_deadline
                FROM missed m
                WHERE NOT EXISTS (
                    SELECT 1 FROM accepted a
                    WHERE a.deployment_id = m.deployment_id
                      AND a.indexer_id = m.indexer_id
                      AND a.at > m.created_at
                )
                GROUP BY m.deployment_id, m.indexer_id
            ),
            benched_for_missing AS (
                SELECT s.deployment_id, s.indexer_id
                FROM streaks s
                WHERE (s.misses = 1
                       AND s.last_miss >= timezone('UTC', now()) - make_interval(days => LEAST($21, $5))
                       -- Only a 1st-miss bench lifts on an acceptance elsewhere, or accepting
                       -- other subgraphs would wipe every longer bench on this one. Both times
                       -- are chain seconds, and dipper marks a miss only a grace after its
                       -- deadline, so the deadline is when the indexer missed it.
                       AND NOT EXISTS (
                           SELECT 1 FROM accepted a
                           WHERE a.indexer_id = s.indexer_id AND a.accepted_at > s.last_deadline
                       ))
                   OR (s.misses = 2
                       AND s.last_miss >= timezone('UTC', now()) - make_interval(days => LEAST($22, $5)))
                   OR (s.misses >= 3
                       AND s.last_miss >= timezone('UTC', now()) - make_interval(days => $5))
            ),
            declined AS (
            SELECT deployment_id, indexer_id
            FROM dipper_reg_indexing_agreements
            WHERE status IN ($1, $2, $3, $20)
              AND (
                -- PRICE_TOO_LOW: shorter lookback (until next IISA refresh)
                (rejection_reason = $6
                 AND updated_at >= timezone('UTC', now()) - make_interval(days => $4))
                OR
                -- Transient, not-indexer's-fault, or dipper-side faults that
                -- clear once dipper is fixed: very short lookback
                (rejection_reason IN ($8, $9, $10, $11, $12, $13, $14, $15, $16)
                 AND updated_at >= timezone('UTC', now()) - make_interval(mins => $7))
                OR
                -- An unspecified or unknown reason: may clear within about a day, so a 1-day
                -- lookback. SENDER_NOT_TRUSTED ($18), INDEXER_BUSY ($23) and SENDER_NOT_YET_TRUSTED
                -- ($24) are left out here and below: each benches the indexer on every subgraph
                -- instead, by its own query.
                (rejection_reason = $19
                 AND updated_at >= timezone('UTC', now()) - make_interval(days => $17))
                OR
                -- An expiry with no offer transaction and no rejection reason means we never
                -- landed the offer, so the indexer never had one to accept: our fault, so it
                -- gets the short dipper-side lookback. An expiry that does carry a reason keeps
                -- the window that reason earns. The catch-all below excludes exactly this set.
                -- Read the empty hash as strong evidence, not proof. It is also empty when the
                -- write recording it failed, and when the transaction confirmed after this row
                -- had already expired, which both let off an indexer that could have accepted:
                -- the harmless direction. The column's own migration calls it observability
                -- only, so note that this query is what makes it load-bearing.
                (status = $2 AND offer_tx_hash IS NULL AND rejection_reason IS NULL
                 AND updated_at >= timezone('UTC', now()) - make_interval(mins => $7))
                OR
                -- All other rejections/expirations/cancellations: standard lookback. A missed
                -- offer, an expiry with no reason, is benched by benched_for_missing instead.
                (COALESCE(rejection_reason, '') NOT IN ($6, $8, $9, $10, $11, $12, $13, $14, $15, $16, $18, $19, $23, $24)
                 AND NOT (status = $2 AND rejection_reason IS NULL)
                 AND updated_at >= timezone('UTC', now()) - make_interval(days => $5))
              )
            )
            SELECT deployment_id, array_agg(DISTINCT indexer_id) AS indexer_ids
            FROM (
                SELECT deployment_id, indexer_id FROM declined
                UNION ALL
                SELECT deployment_id, indexer_id FROM benched_for_missing
            ) benched
            GROUP BY deployment_id
            "#;

    /// Get declined `CanceledByIndexer`/`Expired`/`Rejected` indexers, and those whose agreement
    /// dipper ended `AbandonedByIndexer`, grouped by deployment (deployment id -> indexer ids).
    /// Each rejection reason gets its own exclusion window, as does an expiry that never had an
    /// offer transaction.
    ///
    /// An offer that landed on chain and expired with no reason given is a missed offer: the
    /// indexer had one to accept and didn't. Its bench grows with the misses in a row on that
    /// subgraph since the indexer last accepted there: 1 day, then 7 days, then
    /// `default_lookback_days`, and never longer than that standard bench. A 1st miss is often a
    /// blip on the indexer's side, so its bench also lifts once the indexer accepts any offer
    /// after it.
    pub async fn get_declined_indexers_by_deployment(
        &self,
        default_lookback_days: i32,
        price_lookback_days: i32,
        transient_lookback_minutes: i32,
        uncertain_lookback_days: i32,
    ) -> Result<HashMap<DeploymentId, Vec<IndexerId>>, Error> {
        use crate::rejection_reason::{
            AGREEMENT_EXPIRED, CAPACITY_EXCEEDED, DEADLINE_EXPIRED, INDEXER_BUSY,
            INDEXER_UNAVAILABLE, INVALID_SIGNATURE, PRICE_TOO_LOW, REPLAY_DETECTED,
            SENDER_NOT_TRUSTED, SENDER_NOT_YET_TRUSTED, SUBGRAPH_MANIFEST_UNAVAILABLE,
            UNEXPECTED_SERVICE_PROVIDER, UNSPECIFIED, UNSUPPORTED_METADATA_VERSION,
        };

        let rows: Vec<(PgDeploymentId, Vec<PgIndexerId>)> =
            sqlx::query_as(Self::DECLINED_INDEXERS_SQL)
                .bind(IndexingAgreementStatus::CanceledByIndexer) // $1
                .bind(IndexingAgreementStatus::Expired) // $2
                .bind(IndexingAgreementStatus::Rejected) // $3
                .bind(price_lookback_days) // $4
                .bind(default_lookback_days) // $5
                .bind(PRICE_TOO_LOW) // $6
                .bind(transient_lookback_minutes) // $7
                .bind(DEADLINE_EXPIRED) // $8
                .bind(SUBGRAPH_MANIFEST_UNAVAILABLE) // $9
                .bind(UNEXPECTED_SERVICE_PROVIDER) // $10
                .bind(AGREEMENT_EXPIRED) // $11
                .bind(UNSUPPORTED_METADATA_VERSION) // $12
                .bind(CAPACITY_EXCEEDED) // $13
                .bind(INDEXER_UNAVAILABLE) // $14
                .bind(INVALID_SIGNATURE) // $15
                .bind(REPLAY_DETECTED) // $16
                .bind(uncertain_lookback_days) // $17
                .bind(SENDER_NOT_TRUSTED) // $18
                .bind(UNSPECIFIED) // $19
                .bind(IndexingAgreementStatus::AbandonedByIndexer) // $20
                .bind(FIRST_MISS_BENCH_DAYS) // $21
                .bind(SECOND_MISS_BENCH_DAYS) // $22
                .bind(INDEXER_BUSY) // $23
                .bind(SENDER_NOT_YET_TRUSTED) // $24
                .fetch_all(&self.pool)
                .await?;

        Ok(rows
            .into_iter()
            .map(|(deployment, indexers)| {
                (deployment.0, indexers.into_iter().map(|i| i.0).collect())
            })
            .collect())
    }

    /// Get indexers with a recent `Unresponsive` agreement on a given chain. Used
    /// to skip an unresponsive indexer for that chain's deployments for
    /// `lookback_days` after it last failed to respond there.
    pub async fn get_unresponsive_indexers(
        &self,
        lookback_days: i32,
        chain_id: ChainId,
    ) -> Result<Vec<IndexerId>, Error> {
        let rows: Vec<(PgIndexerId,)> = sqlx::query_as(
            r#"
            SELECT DISTINCT a.indexer_id
            FROM dipper_reg_indexing_agreements a
            JOIN dipper_reg_indexing_requests r ON a.indexing_request_id = r.id
            WHERE a.status = $1
              AND a.updated_at >= timezone('UTC', now()) - make_interval(days => $2)
              AND r.deployment_chain_id = $3
            "#,
        )
        .bind(IndexingAgreementStatus::Unresponsive)
        .bind(lookback_days)
        .bind(PgU64(chain_id))
        .fetch_all(&self.pool)
        .await?;

        Ok(rows.into_iter().map(|(id,)| id.0).collect())
    }

    /// Indexers that, since their last on-chain acceptance, missed an offer made after an earlier
    /// missed offer had already expired: 2 rounds unanswered, counting misses that ended in the
    /// last 24 hours. Each gets 1 test offer once `test_interval_minutes` pass with none made.
    pub async fn get_indexers_to_withhold_offers_from(
        &self,
        test_interval_minutes: i32,
    ) -> Result<WithheldIndexers, Error> {
        let rows: Vec<(PgIndexerId,)> = sqlx::query_as(
            r#"
            WITH missed AS (
                -- An expiry with an offer transaction and no rejection is an offer the
                -- indexer had on-chain and let lapse.
                SELECT m.indexer_id, m.created_at, m.updated_at
                FROM dipper_reg_indexing_agreements m
                WHERE m.status = $1
                  AND m.offer_tx_hash IS NOT NULL
                  AND m.rejection_reason IS NULL
                  AND m.updated_at >= timezone('UTC', now()) - make_interval(hours => $3)
                  AND NOT EXISTS (
                      SELECT 1
                      FROM dipper_reg_indexing_agreements a
                      WHERE a.indexer_id = m.indexer_id
                        AND a.accepted_at IS NOT NULL
                        AND timezone('UTC', to_timestamp(a.accepted_at)) >= m.created_at
                  )
            )
            SELECT missed.indexer_id
            FROM missed
            GROUP BY missed.indexer_id
            HAVING MAX(missed.created_at) >= MIN(missed.updated_at)
               AND EXISTS (
                   SELECT 1
                   FROM dipper_reg_indexing_agreements o
                   WHERE o.indexer_id = missed.indexer_id
                     AND o.created_at >= timezone('UTC', now()) - make_interval(mins => $2)
               )
            "#,
        )
        .bind(IndexingAgreementStatus::Expired)
        .bind(test_interval_minutes)
        .bind(NON_ACCEPTING_LOOKBACK_HOURS)
        .fetch_all(&self.pool)
        .await?;

        // The second branch takes in every miss counted above, even one made before the window.
        let (offered,): (i64,) = sqlx::query_as(
            r#"
            SELECT COUNT(DISTINCT indexer_id)
            FROM dipper_reg_indexing_agreements
            WHERE offer_tx_hash IS NOT NULL
              AND (created_at >= timezone('UTC', now()) - make_interval(hours => $2)
                   OR (status = $1
                       AND updated_at >= timezone('UTC', now()) - make_interval(hours => $2)))
            "#,
        )
        .bind(IndexingAgreementStatus::Expired)
        .bind(NON_ACCEPTING_LOOKBACK_HOURS)
        .fetch_one(&self.pool)
        .await?;

        Ok(WithheldIndexers {
            indexers: rows.into_iter().map(|(id,)| id.0).collect(),
            offered,
        })
    }

    /// Indexers benched on every subgraph and chain for refusing dipper's key, as trust covers the
    /// whole indexer: for `SENDER_NOT_TRUSTED`, 1 hour after its 1st attempt refused in a row, 6
    /// after its 2nd, 1 day after each later one; for `SENDER_NOT_YET_TRUSTED`, 5 minutes.
    pub async fn get_indexers_benched_for_not_trusting_dipper(
        &self,
    ) -> Result<Vec<IndexerId>, Error> {
        let mut benched = self
            .get_indexers_benched_for_refusing(&UNTRUSTED_BENCH)
            .await?;
        for indexer in self
            .get_indexers_benched_for_refusing(&NEW_KEY_BENCH)
            .await?
        {
            if !benched.contains(&indexer) {
                benched.push(indexer);
            }
        }
        Ok(benched)
    }

    /// Indexers benched on every subgraph and chain because their DIPs server was too busy to take
    /// an offer: from the latest such answer, 5 minutes after the 1st busy attempt in a row, 30
    /// after the 2nd, 2 hours after the 3rd, 1 day after each later one.
    pub async fn get_indexers_benched_for_being_busy(&self) -> Result<Vec<IndexerId>, Error> {
        self.get_indexers_benched_for_refusing(&BUSY_BENCH).await
    }

    /// Indexers `bench` benches on every subgraph and chain, from their latest refusal for its
    /// reason, for the step of its ladder their attempts refused in a row reach.
    async fn get_indexers_benched_for_refusing(
        &self,
        bench: &RefusalBench,
    ) -> Result<Vec<IndexerId>, Error> {
        let rows: Vec<(PgIndexerId,)> = sqlx::query_as(
            r#"
            -- The refusals of the last 7 days. A row's updated_at is when its refusal was recorded,
            -- as nothing changes it while the row stays Rejected.
            WITH RECURSIVE refused AS (
                SELECT indexer_id, created_at, updated_at AS refused_at
                FROM dipper_reg_indexing_agreements
                WHERE status = $1
                  AND rejection_reason = $2
                  AND updated_at >= timezone('UTC', now()) - make_interval(days => $3)
            ),
            -- Each indexer's latest offer in the window whose answer ends its streak. Dipper puts an
            -- offer on chain only once the indexer accepts it, so an offer transaction marks an
            -- acceptance as surely as an on-chain one does. A refusal ends it unless its reason is
            -- the bench's own or 1 that leaves a streak running ($5), or it has none and $6 is false.
            answered_otherwise AS (
                SELECT a.indexer_id, max(a.created_at) AS created_at
                FROM dipper_reg_indexing_agreements a
                WHERE a.indexer_id IN (SELECT indexer_id FROM refused)
                  AND a.created_at >= timezone('UTC', now()) - make_interval(days => $3)
                  AND (a.offer_tx_hash IS NOT NULL
                       OR a.accepted_at IS NOT NULL
                       OR (a.status = $1
                           AND CASE WHEN a.rejection_reason IS NULL THEN $6
                                    ELSE a.rejection_reason <> $2
                                         AND a.rejection_reason <> ALL($5) END))
                GROUP BY a.indexer_id
            ),
            -- The refusals of offers made since then, numbered in order for each indexer.
            streak AS (
                SELECT r.indexer_id, r.refused_at,
                       row_number() OVER (
                           PARTITION BY r.indexer_id ORDER BY r.refused_at
                       ) AS n
                FROM refused r
                LEFT JOIN answered_otherwise o ON o.indexer_id = r.indexer_id
                WHERE o.created_at IS NULL OR r.created_at > o.created_at
            ),
            -- Each indexer's refusals in order. Offers sent before a bench began can be refused
            -- during it, so a refusal before the bench ends, counted from the latest refusal so
            -- far, joins the current attempt. Only one after the bench has ended starts the next.
            walk AS (
                SELECT indexer_id, n, refused_at AS last_refused_at, 1 AS attempt_count
                FROM streak
                WHERE n = 1
                UNION ALL
                SELECT w.indexer_id, s.n, s.refused_at,
                       CASE WHEN s.refused_at > w.last_refused_at + make_interval(
                                mins => ($4::int4[])[LEAST(w.attempt_count, cardinality($4::int4[]))]
                            )
                            THEN w.attempt_count + 1
                            ELSE w.attempt_count
                       END
                FROM walk w
                JOIN streak s ON s.indexer_id = w.indexer_id AND s.n = w.n + 1
            )
            SELECT indexer_id
            FROM (
                SELECT DISTINCT ON (indexer_id) indexer_id, last_refused_at, attempt_count
                FROM walk
                ORDER BY indexer_id, n DESC
            ) latest
            WHERE last_refused_at >= timezone('UTC', now()) - make_interval(
                mins => ($4::int4[])[LEAST(attempt_count, cardinality($4::int4[]))]
            )
            "#,
        )
        .bind(IndexingAgreementStatus::Rejected) // $1
        .bind(bench.reason) // $2
        .bind(REFUSAL_STREAK_LOOKBACK_DAYS) // $3
        .bind(bench.ladder_minutes) // $4
        .bind(bench.leave_running) // $5
        .bind(bench.no_reason_ends) // $6
        .fetch_all(&self.pool)
        .await?;

        Ok(rows.into_iter().map(|(id,)| id.0).collect())
    }

    pub async fn get_indexing_agreements_by_indexing_request_id(
        &self,
        request_id: &IndexingRequestId,
    ) -> Result<Vec<IndexingAgreement>, Error> {
        sqlx::query_as(
            r#"
            SELECT
                id,
                nonce_uuid,
                created_at,
                updated_at,
                status,
                indexing_request_id,
                deployment_id,
                indexer_id,
                indexer_url,
                terms,
                last_block_height,
                last_progress_at,
                rejection_reason,
                terms_version_hash
            FROM dipper_reg_indexing_agreements
            WHERE indexing_request_id = $1
            "#,
        )
        .bind(request_id)
        .fetch_all(&self.pool)
        .await
        .map_err(Into::into)
    }

    pub async fn mark_indexing_agreement_as_unresponsive(
        &self,
        agreement_id: &IndexingAgreementId,
    ) -> Result<(), Error> {
        let record: Option<(IndexingAgreementId,)> = sqlx::query_as(
            r#"
            UPDATE dipper_reg_indexing_agreements
            SET
                status = $1,
                updated_at = timezone('UTC', now())
            WHERE id = $2 AND status = $3
            RETURNING id
            "#,
        )
        .bind(IndexingAgreementStatus::Unresponsive)
        .bind(agreement_id)
        .bind(IndexingAgreementStatus::Created)
        .fetch_optional(&self.pool)
        .await?;

        if record.is_none() {
            return Err(Error::NoRecordsUpdated);
        }

        Ok(())
    }

    /// Record the hash of the latest `offer()` transaction, unless the agreement has ended. A
    /// `Cancelling` row keeps its `updated_at`, which says when it was marked and paces its
    /// cancel retry. Returns [`Error::NoRecordsUpdated`] when no row took the hash.
    pub async fn update_offer_tx_hash(
        &self,
        agreement_id: &IndexingAgreementId,
        tx_hash: &[u8; 32],
    ) -> Result<(), Error> {
        let updated = sqlx::query(
            r#"
            UPDATE dipper_reg_indexing_agreements
            SET
                offer_tx_hash = $1,
                updated_at = CASE WHEN status = $5 THEN updated_at
                                  ELSE timezone('UTC', now()) END
            WHERE id = $2 AND status IN ($3, $4, $5)
            "#,
        )
        .bind(&tx_hash[..])
        .bind(agreement_id)
        .bind(IndexingAgreementStatus::Created)
        .bind(IndexingAgreementStatus::AcceptedOnChain)
        .bind(IndexingAgreementStatus::Cancelling)
        .execute(&self.pool)
        .await?;
        if updated.rows_affected() == 0 {
            return Err(Error::NoRecordsUpdated);
        }
        Ok(())
    }

    /// End an agreement dipper no longer wants `CanceledByRequester`.
    pub async fn mark_indexing_agreement_as_canceled_by_requester(
        &self,
        agreement_id: &IndexingAgreementId,
    ) -> Result<(), Error> {
        self.set_status_from(
            agreement_id,
            IndexingAgreementStatus::CanceledByRequester,
            CANCEL_BY_REQUESTER_FROM,
        )
        .await
    }

    /// End an agreement dipper was cancelling because its indexer stopped serving it, once the
    /// chain confirms dipper's cancel.
    pub async fn mark_indexing_agreement_as_abandoned_by_indexer(
        &self,
        agreement_id: &IndexingAgreementId,
    ) -> Result<(), Error> {
        self.set_status_from(
            agreement_id,
            IndexingAgreementStatus::AbandonedByIndexer,
            &[IndexingAgreementStatus::Cancelling],
        )
        .await
    }

    /// Mark an agreement that may be live on-chain `Cancelling`, before dipper sends its
    /// on-chain cancel. One marked `Expired` may have been accepted unseen by a lagging listener.
    pub async fn mark_indexing_agreement_as_cancelling(
        &self,
        agreement_id: &IndexingAgreementId,
    ) -> Result<(), Error> {
        self.set_status_from(
            agreement_id,
            IndexingAgreementStatus::Cancelling,
            &[
                IndexingAgreementStatus::Created,
                IndexingAgreementStatus::AcceptedOnChain,
                IndexingAgreementStatus::Rejected,
                IndexingAgreementStatus::Expired,
            ],
        )
        .await
    }

    /// Start ending an accepted agreement whose indexer stopped serving it: `Cancelling`, and
    /// noted as abandoned, so the chain confirming dipper's cancel ends it `AbandonedByIndexer`.
    pub async fn mark_indexing_agreement_as_abandoning(
        &self,
        agreement_id: &IndexingAgreementId,
    ) -> Result<(), Error> {
        let updated = sqlx::query(
            r#"
            UPDATE dipper_reg_indexing_agreements
            SET
                status = $1,
                abandoned = true,
                replacement_pending = true,
                updated_at = timezone('UTC', now())
            WHERE id = $2 AND status = $3
            "#,
        )
        .bind(IndexingAgreementStatus::Cancelling)
        .bind(agreement_id)
        .bind(IndexingAgreementStatus::AcceptedOnChain)
        .execute(&self.pool)
        .await?;
        if updated.rows_affected() == 0 {
            return Err(Error::NoRecordsUpdated);
        }
        Ok(())
    }

    /// Move an agreement dipper had already ended, cancelled or rejected, back to `Cancelling`
    /// once the chain shows it live after all, with its cancel attempts started afresh. It counts
    /// as checked, since no cancel is sent with it, so the retry takes it on its next sweep rather
    /// than waiting for one to be mined. When the chain was read and showed it live (`seen_live`),
    /// the end on record, and any announcement of it, no longer stands, so both are cleared for
    /// the end still to come, and the end returned if it was announced; an unread chain leaves
    /// them, as the agreement may have ended.
    pub async fn reopen_indexing_agreement_cancel(
        &self,
        agreement_id: &IndexingAgreementId,
        seen_live: bool,
    ) -> Result<Option<EndCorrection>, Error> {
        let row: Option<EndChangeRow> = sqlx::query_as(
            r#"
            UPDATE dipper_reg_indexing_agreements
            SET
                status = $1,
                cancel_attempts = 0,
                cancel_checked_at = timezone('UTC', now()),
                ended_seen_at = NULL,
                canceled_at = CASE WHEN $5::BOOLEAN THEN NULL ELSE canceled_at END,
                canceled_by = CASE WHEN $5 THEN NULL ELSE canceled_by END,
                canceled_tx = CASE WHEN $5 THEN NULL ELSE canceled_tx END,
                terminated_event_emitted_at =
                    CASE WHEN $5 THEN NULL ELSE terminated_event_emitted_at END,
                updated_at = timezone('UTC', now())
            FROM (
                SELECT canceled_at AS old_at, canceled_by AS old_by, canceled_tx AS old_tx,
                    terminated_event_emitted_at IS NOT NULL AS was_announced
                FROM dipper_reg_indexing_agreements WHERE id = $2 FOR UPDATE
            ) AS before
            WHERE id = $2 AND status IN ($3, $4)
            RETURNING was_announced AND terminated_event_emitted_at IS NULL,
                old_at, old_by, old_tx, canceled_at, canceled_by, canceled_tx
            "#,
        )
        .bind(IndexingAgreementStatus::Cancelling)
        .bind(agreement_id)
        .bind(IndexingAgreementStatus::CanceledByRequester)
        .bind(IndexingAgreementStatus::Rejected)
        .bind(seen_live)
        .fetch_optional(&self.pool)
        .await?;
        row.map(end_correction).ok_or(Error::NoRecordsUpdated)
    }

    /// `Cancelling` agreements, those checked longest ago first, leaving out any never checked
    /// that was marked in the last `min_age_minutes`, so the cancel sent with its mark can be
    /// mined first; one whose cancel has failed `max_attempts` times only once an hour. One that may be paying
    /// an indexer (accepted, or past the offer deadline, which only an accepted one outlives)
    /// counts as checked an hour earlier, so it goes first without holding the rest back. One
    /// never checked counts as checked when it was marked, so a burst of new ones can't jump it.
    pub async fn get_cancelling_agreements(
        &self,
        batch_size: i64,
        max_attempts: u32,
        min_age_minutes: i32,
    ) -> Result<Vec<CancellingAgreement>, Error> {
        sqlx::query_as(
            r#"
            SELECT
                id,
                nonce_uuid,
                created_at,
                updated_at,
                status,
                indexing_request_id,
                deployment_id,
                indexer_id,
                indexer_url,
                terms,
                last_block_height,
                last_progress_at,
                rejection_reason,
                terms_version_hash,
                accepted_at,
                ended_seen_at,
                abandoned
            FROM dipper_reg_indexing_agreements
            WHERE status = $1
              AND (
                  cancel_attempts < $2
                  OR cancel_checked_at < timezone('UTC', now()) - INTERVAL '1 hour'
              )
              AND (
                  cancel_checked_at IS NOT NULL
                  OR updated_at < timezone('UTC', now()) - make_interval(mins => $4)
              )
            ORDER BY
                COALESCE(cancel_checked_at, updated_at) - CASE
                    WHEN accepted_at IS NOT NULL
                        OR CAST(terms->>'deadline' AS bigint) < EXTRACT(EPOCH FROM now())
                    THEN INTERVAL '1 hour'
                    ELSE INTERVAL '0 seconds'
                END ASC,
                updated_at ASC
            LIMIT $3
            "#,
        )
        .bind(IndexingAgreementStatus::Cancelling)
        .bind(i32::try_from(max_attempts).unwrap_or(i32::MAX))
        .bind(batch_size)
        .bind(min_age_minutes)
        .fetch_all(&self.pool)
        .await
        .map_err(Into::into)
    }

    /// Record a check of a `Cancelling` agreement that left it cancelling, adding
    /// `failed_attempts` to its failed cancels and returning the new count. `ended` says whether
    /// the check found it no longer live on-chain, or `None` when the chain couldn't tell; the
    /// first time it is found ended is kept until it is found live again.
    pub async fn record_cancel_check(
        &self,
        agreement_id: &IndexingAgreementId,
        failed_attempts: u32,
        ended: Option<bool>,
    ) -> Result<u32, Error> {
        let record: Option<(i32,)> = sqlx::query_as(
            r#"
            UPDATE dipper_reg_indexing_agreements
            SET
                cancel_attempts = LEAST(cancel_attempts::BIGINT + $3, 2147483647)::INTEGER,
                cancel_checked_at = timezone('UTC', now()),
                ended_seen_at = CASE
                    WHEN $4::BOOLEAN IS NULL THEN ended_seen_at
                    WHEN $4 THEN COALESCE(ended_seen_at, timezone('UTC', now()))
                    ELSE NULL
                END
            WHERE id = $1 AND status = $2
            RETURNING cancel_attempts
            "#,
        )
        .bind(agreement_id)
        .bind(IndexingAgreementStatus::Cancelling)
        .bind(i64::from(failed_attempts))
        .bind(ended)
        .fetch_optional(&self.pool)
        .await?;
        let (attempts,) = record.ok_or(Error::NoRecordsUpdated)?;
        Ok(u32::try_from(attempts).unwrap_or_default())
    }

    /// Move an agreement to `new_status` if it is in one of `allowed_from`.
    async fn set_status_from(
        &self,
        agreement_id: &IndexingAgreementId,
        new_status: IndexingAgreementStatus,
        allowed_from: &[IndexingAgreementStatus],
    ) -> Result<(), Error> {
        let mut tx = self.pool.begin().await?;
        let updated = update_status_from(&mut tx, agreement_id, new_status, allowed_from).await?;
        tx.commit().await?;
        if updated {
            Ok(())
        } else {
            Err(Error::NoRecordsUpdated)
        }
    }

    /// Atomically apply a reconciliation-driven state transition (accept
    /// and/or cancel) in a single database transaction so the
    /// chain_listener's Accept-then-Cancel-in-one-snapshot path does not
    /// leave an intermediate `AcceptedOnChain` row visible to concurrent
    /// readers.
    ///
    /// `did_accept` is false when the agreement was not in `Created` or
    /// `Expired` at UPDATE time; callers gate side effects like
    /// `execute_pending_cancellations` on this so it only fires on a fresh
    /// accept write.
    ///
    /// Roll back with `NoRecordsUpdated` only when an accept landed in
    /// this tx but the paired cancel matched no row — committing then
    /// would leave the AcceptedOnChain write visible without its
    /// follow-up cancel, which the Accept-then-Cancel-in-one-snapshot
    /// invariant forbids. When both writes find no matching row (caller
    /// passed `apply_accept = false` and the cancel filter rejected, e.g.
    /// the row is in a terminal-but-not-cancel state like `Unresponsive`
    /// that the chain_listener's Rust-side guard does not catch), commit
    /// the empty tx and return `Ok` with both flags false. The
    /// chain_listener treats that as a successful no-op rather than a
    /// hard error.
    pub async fn apply_reconciliation(
        &self,
        agreement_id: &IndexingAgreementId,
        apply_accept: bool,
        cancel: Option<CancelKind>,
    ) -> Result<ReconciliationOutcome, Error> {
        let mut tx = self.pool.begin().await?;

        let did_accept = if apply_accept {
            update_status_from(
                &mut tx,
                agreement_id,
                IndexingAgreementStatus::AcceptedOnChain,
                &[
                    IndexingAgreementStatus::Created,
                    IndexingAgreementStatus::Expired,
                ],
            )
            .await?
        } else {
            false
        };

        let mut did_cancel = false;
        if let Some(kind) = cancel {
            did_cancel = apply_cancel(&mut tx, agreement_id, kind).await?;
            if did_accept && !did_cancel {
                return Err(Error::NoRecordsUpdated);
            }
        }

        tx.commit().await?;

        Ok(ReconciliationOutcome {
            did_accept,
            did_cancel,
        })
    }

    /// Batched `apply_reconciliation`. Collapses single-transition items
    /// into one transaction with at most three batched `UPDATE`s
    /// (accept, cancel-by-requester, cancel-by-indexer); items combining
    /// accept+cancel still run per-row in the same tx so the rollback
    /// rule on a paired-cancel miss is preserved. Every input id appears
    /// in the returned map, with both flags `false` when no row flipped.
    ///
    /// Caller contract: input ids must be unique. Duplicates would leave
    /// stale outcome flags from the first iteration; debug_asserted.
    #[expect(
        clippy::expect_used,
        reason = "predates this lint; fix when next touched"
    )]
    pub async fn apply_reconciliation_batch(
        &self,
        items: &[ReconciliationItem],
    ) -> Result<HashMap<IndexingAgreementId, ReconciliationOutcome>, Error> {
        debug_assert!(
            {
                let mut seen: std::collections::HashSet<IndexingAgreementId> =
                    std::collections::HashSet::with_capacity(items.len());
                items.iter().all(|i| seen.insert(i.agreement_id))
            },
            "apply_reconciliation_batch requires unique agreement_ids; duplicates would leave \
             stale outcome flags from the first iteration",
        );

        let mut outcomes: HashMap<IndexingAgreementId, ReconciliationOutcome> =
            HashMap::with_capacity(items.len());
        for item in items {
            outcomes.insert(item.agreement_id, ReconciliationOutcome::default());
        }

        if items.is_empty() {
            return Ok(outcomes);
        }

        // Single-pass partition into the four item shapes.
        let mut paired: Vec<&ReconciliationItem> = Vec::new();
        let mut accept_only: Vec<IndexingAgreementId> = Vec::new();
        let mut cancel_by_requester: Vec<IndexingAgreementId> = Vec::new();
        let mut cancel_by_indexer: Vec<IndexingAgreementId> = Vec::new();
        for item in items {
            match (item.apply_accept, item.cancel) {
                (true, Some(_)) => paired.push(item),
                (true, None) => accept_only.push(item.agreement_id),
                (false, Some(CancelKind::ByRequester)) => {
                    cancel_by_requester.push(item.agreement_id)
                }
                (false, Some(CancelKind::ByIndexer)) => cancel_by_indexer.push(item.agreement_id),
                (false, None) => {}
            }
        }

        let mut tx = self.pool.begin().await?;

        for item in paired {
            let cancel_kind = item.cancel.expect("paired implies Some");
            let did_accept = update_status_from(
                &mut tx,
                &item.agreement_id,
                IndexingAgreementStatus::AcceptedOnChain,
                &[
                    IndexingAgreementStatus::Created,
                    IndexingAgreementStatus::Expired,
                ],
            )
            .await?;
            let did_cancel = apply_cancel(&mut tx, &item.agreement_id, cancel_kind).await?;
            if did_accept && !did_cancel {
                return Err(Error::NoRecordsUpdated);
            }
            outcomes.insert(
                item.agreement_id,
                ReconciliationOutcome {
                    did_accept,
                    did_cancel,
                },
            );
        }

        for id in batch_update_status_from(
            &mut tx,
            &accept_only,
            IndexingAgreementStatus::AcceptedOnChain,
            &[
                IndexingAgreementStatus::Created,
                IndexingAgreementStatus::Expired,
            ],
        )
        .await?
        {
            outcomes.entry(id).or_default().did_accept = true;
        }

        for id in batch_apply_cancel(&mut tx, &cancel_by_requester, CancelKind::ByRequester).await?
        {
            outcomes.entry(id).or_default().did_cancel = true;
        }

        for id in batch_apply_cancel(&mut tx, &cancel_by_indexer, CancelKind::ByIndexer).await? {
            outcomes.entry(id).or_default().did_cancel = true;
        }

        // Persist the observed on-chain payload for every row that actually
        // transitioned, in the same transaction as the status change, so a later
        // emission sweep can rebuild the lifecycle event from the row alone.
        for item in items {
            let outcome = outcomes
                .get(&item.agreement_id)
                .copied()
                .unwrap_or_default();
            if outcome.did_accept {
                persist_accept_audit(&mut tx, &item.agreement_id, &item.audit).await?;
            }
            if outcome.did_cancel {
                persist_cancel_audit(&mut tx, &item.agreement_id, &item.audit).await?;
            }
        }

        tx.commit().await?;

        Ok(outcomes)
    }

    /// Fetch a batch of agreements awaiting a `terminated` event: in a
    /// terminal-cancel state, genuinely accepted on-chain (`accepted_at IS NOT
    /// NULL`, so a never-accepted local cancel is excluded), and not yet
    /// emitted, once the transaction that ended it is known or
    /// [`TERMINATED_TX_WAIT_MINUTES`] have passed. Oldest-marked first.
    pub async fn get_agreements_pending_terminated_emission(
        &self,
        limit: i64,
    ) -> Result<Vec<PendingTerminatedEvent>, Error> {
        let rows = sqlx::query_as::<_, PendingTerminatedEvent>(
            r#"
            SELECT id, indexer_id, terms, canceled_at, canceled_by, canceled_tx, updated_at
            FROM dipper_reg_indexing_agreements
            WHERE status IN ($1, $2, $3)
              AND accepted_at IS NOT NULL
              AND terminated_event_emitted_at IS NULL
              AND (canceled_tx IS NOT NULL
                   OR updated_at < timezone('UTC', now()) - make_interval(mins => $5))
            ORDER BY updated_at ASC
            LIMIT $4
            "#,
        )
        .bind(IndexingAgreementStatus::CanceledByRequester)
        .bind(IndexingAgreementStatus::CanceledByIndexer)
        .bind(IndexingAgreementStatus::AbandonedByIndexer)
        .bind(limit)
        .bind(TERMINATED_TX_WAIT_MINUTES)
        .fetch_all(&self.pool)
        .await?;
        Ok(rows)
    }

    /// Stamp the `terminated` emission marker after a confirmed broker send.
    pub async fn mark_terminated_event_emitted(
        &self,
        agreement_id: &IndexingAgreementId,
    ) -> Result<(), Error> {
        sqlx::query(
            r#"
            UPDATE dipper_reg_indexing_agreements
            SET terminated_event_emitted_at = timezone('UTC', now())
            WHERE id = $1
            "#,
        )
        .bind(agreement_id)
        .execute(&self.pool)
        .await?;
        Ok(())
    }

    /// Fetch a batch of agreements awaiting an `accepted` event: the accept was
    /// observed by the reconcile path (`accepted_at IS NOT NULL`, so pre-feature
    /// rows are never backfilled) and not yet emitted. Note this is NOT gated on
    /// current status: an agreement accepted and then cancelled in a single
    /// snapshot (dipper was behind) ends up `CanceledBy*` with `accepted_at` set,
    /// and must still emit its `accepted` before the `terminated`. Oldest-accepted
    /// first.
    pub async fn get_agreements_pending_accepted_emission(
        &self,
        limit: i64,
    ) -> Result<Vec<PendingAcceptedEvent>, Error> {
        let rows = sqlx::query_as::<_, PendingAcceptedEvent>(
            r#"
            SELECT id, indexer_id, terms, accepted_at, accepted_tx
            FROM dipper_reg_indexing_agreements
            WHERE accepted_at IS NOT NULL
              AND accepted_event_emitted_at IS NULL
            ORDER BY accepted_at ASC
            LIMIT $1
            "#,
        )
        .bind(limit)
        .fetch_all(&self.pool)
        .await?;
        Ok(rows)
    }

    /// Stamp the `accepted` emission marker after a confirmed broker send.
    pub async fn mark_accepted_event_emitted(
        &self,
        agreement_id: &IndexingAgreementId,
    ) -> Result<(), Error> {
        sqlx::query(
            r#"
            UPDATE dipper_reg_indexing_agreements
            SET accepted_event_emitted_at = timezone('UTC', now())
            WHERE id = $1
            "#,
        )
        .bind(agreement_id)
        .execute(&self.pool)
        .await?;
        Ok(())
    }

    /// Fetch a batch of agreements awaiting a `request.expired` event: currently
    /// `Expired` and not yet emitted. A row recovered `Expired -> AcceptedOnChain`
    /// before the sweep runs is no longer selected, so no premature `expired`
    /// contradicts a later `accepted`. Oldest-updated first.
    pub async fn get_agreements_pending_expired_emission(
        &self,
        limit: i64,
    ) -> Result<Vec<PendingExpiredEvent>, Error> {
        let rows = sqlx::query_as::<_, PendingExpiredEvent>(
            r#"
            SELECT id, indexer_id, created_at, terms
            FROM dipper_reg_indexing_agreements
            WHERE status = $1
              AND expired_event_emitted_at IS NULL
            ORDER BY updated_at ASC
            LIMIT $2
            "#,
        )
        .bind(IndexingAgreementStatus::Expired)
        .bind(limit)
        .fetch_all(&self.pool)
        .await?;
        Ok(rows)
    }

    /// Stamp the `request.expired` emission marker after a confirmed broker send.
    pub async fn mark_expired_event_emitted(
        &self,
        agreement_id: &IndexingAgreementId,
    ) -> Result<(), Error> {
        sqlx::query(
            r#"
            UPDATE dipper_reg_indexing_agreements
            SET expired_event_emitted_at = timezone('UTC', now())
            WHERE id = $1
            "#,
        )
        .bind(agreement_id)
        .execute(&self.pool)
        .await?;
        Ok(())
    }

    /// Record the accepted audit payload out-of-band from `apply_reconciliation`.
    ///
    /// Used for the rejected-then-accepted anomaly: such a row goes
    /// `Rejected -> Canceled` without ever transiting `AcceptedOnChain`, so the
    /// normal accept transition never records it. Persisting it here (from the
    /// observed snapshot) marks the row as genuinely accepted so its eventual
    /// `terminated` is sweep-eligible. `COALESCE` keeps any existing value.
    #[expect(
        clippy::cast_possible_wrap,
        reason = "predates this lint; fix when next touched"
    )]
    pub async fn record_accepted_audit(
        &self,
        agreement_id: &IndexingAgreementId,
        accepted_at: u64,
        accepted_tx: &str,
    ) -> Result<(), Error> {
        sqlx::query(
            r#"
            UPDATE dipper_reg_indexing_agreements
            SET accepted_at = COALESCE(accepted_at, $2),
                accepted_tx = COALESCE(accepted_tx, $3)
            WHERE id = $1
            "#,
        )
        .bind(agreement_id)
        .bind(accepted_at as i64)
        .bind(accepted_tx)
        .execute(&self.pool)
        .await?;
        Ok(())
    }

    /// Record an agreement's end for its `terminated` event. A new end from the accept on replaces
    /// the end on record whole, to be announced again, if that came before the accept, so can't
    /// be the end, or is dipper's estimate, with no transaction, and the new one has it.
    #[expect(
        clippy::cast_possible_wrap,
        reason = "predates this lint; fix when next touched"
    )]
    pub async fn record_cancel_audit(
        &self,
        agreement_id: &IndexingAgreementId,
        canceled_at: u64,
        canceled_by: &str,
        canceled_tx: Option<&str>,
    ) -> Result<Option<EndCorrection>, Error> {
        let row: Option<EndChangeRow> = sqlx::query_as(
            r#"
            UPDATE dipper_reg_indexing_agreements AS agreement
            SET (canceled_at, canceled_by, canceled_tx, terminated_event_emitted_at) = (
                SELECT
                    CASE WHEN replace_end THEN $2 ELSE COALESCE(agreement.canceled_at, $2) END,
                    CASE WHEN replace_end THEN $3 ELSE COALESCE(agreement.canceled_by, $3) END,
                    CASE WHEN replace_end THEN $4 ELSE COALESCE(agreement.canceled_tx, $4) END,
                    CASE WHEN replace_end THEN NULL ELSE agreement.terminated_event_emitted_at END
                FROM (
                    SELECT $2 >= agreement.accepted_at
                        AND (agreement.canceled_at < agreement.accepted_at
                            OR (agreement.canceled_tx IS NULL AND $4 IS NOT NULL)) AS replace_end
                ) AS end_rule
            )
            FROM (
                SELECT canceled_at AS old_at, canceled_by AS old_by, canceled_tx AS old_tx,
                    terminated_event_emitted_at IS NOT NULL AS was_announced
                FROM dipper_reg_indexing_agreements WHERE id = $1 FOR UPDATE
            ) AS before
            WHERE agreement.id = $1
            RETURNING was_announced AND agreement.terminated_event_emitted_at IS NULL,
                old_at, old_by, old_tx,
                agreement.canceled_at, agreement.canceled_by, agreement.canceled_tx
            "#,
        )
        .bind(agreement_id)
        .bind(canceled_at as i64)
        .bind(canceled_by)
        .bind(canceled_tx)
        .fetch_optional(&self.pool)
        .await?;
        Ok(row.and_then(end_correction))
    }

    /// Record an agreement's accept and its end together, as the chain shows them, in 1 write,
    /// with the rules of [`Self::record_accepted_audit`] and [`Self::record_cancel_audit`]. An
    /// end recorded before the accept is judged against the accept being recorded with it.
    #[expect(
        clippy::cast_possible_wrap,
        reason = "chain timestamps are far below i64::MAX"
    )]
    pub async fn record_accept_and_cancel_audit(
        &self,
        agreement_id: &IndexingAgreementId,
        accepted_at: u64,
        accepted_tx: &str,
        canceled_at: u64,
        canceled_by: &str,
        canceled_tx: Option<&str>,
    ) -> Result<Option<EndCorrection>, Error> {
        let row: Option<EndChangeRow> = sqlx::query_as(
            r#"
            UPDATE dipper_reg_indexing_agreements AS agreement
            SET accepted_at = COALESCE(agreement.accepted_at, $2),
                accepted_tx = COALESCE(agreement.accepted_tx, $3),
                (canceled_at, canceled_by, canceled_tx, terminated_event_emitted_at) = (
                    SELECT
                        CASE WHEN replace_end THEN $4 ELSE COALESCE(agreement.canceled_at, $4) END,
                        CASE WHEN replace_end THEN $5 ELSE COALESCE(agreement.canceled_by, $5) END,
                        CASE WHEN replace_end THEN $6 ELSE COALESCE(agreement.canceled_tx, $6) END,
                        CASE WHEN replace_end THEN NULL
                            ELSE agreement.terminated_event_emitted_at END
                    FROM (
                        SELECT $4 >= COALESCE(agreement.accepted_at, $2)
                            AND (agreement.canceled_at < COALESCE(agreement.accepted_at, $2)
                                OR (agreement.canceled_tx IS NULL AND $6 IS NOT NULL))
                            AS replace_end
                    ) AS end_rule
                )
            FROM (
                SELECT canceled_at AS old_at, canceled_by AS old_by, canceled_tx AS old_tx,
                    terminated_event_emitted_at IS NOT NULL AS was_announced
                FROM dipper_reg_indexing_agreements WHERE id = $1 FOR UPDATE
            ) AS before
            WHERE agreement.id = $1
            RETURNING was_announced AND agreement.terminated_event_emitted_at IS NULL,
                old_at, old_by, old_tx,
                agreement.canceled_at, agreement.canceled_by, agreement.canceled_tx
            "#,
        )
        .bind(agreement_id)
        .bind(accepted_at as i64)
        .bind(accepted_tx)
        .bind(canceled_at as i64)
        .bind(canceled_by)
        .bind(canceled_tx)
        .fetch_optional(&self.pool)
        .await?;
        Ok(row.and_then(end_correction))
    }

    // =========================================================================
    // Reassignment operations
    // =========================================================================

    /// Get open indexing requests eligible for reassessment.
    ///
    /// Returns `OPEN` requests created at least `min_age_seconds` ago, least recently changed
    /// first (a target or status change; reassessing doesn't count). If `batch_size` is greater
    /// than 0, limits the number of results; otherwise returns them all.
    pub async fn get_open_indexing_requests_for_reassessment(
        &self,
        min_age_seconds: i64,
        batch_size: i64,
    ) -> Result<Vec<IndexingRequest>, Error> {
        sqlx::query_as(
            r#"
            SELECT
                id,
                created_at,
                updated_at,
                status,
                requested_by,
                deployment_id,
                deployment_chain_id,
                num_candidates
            FROM dipper_reg_indexing_requests
            WHERE status = $1
              AND created_at < timezone('UTC', now()) - ($2 * interval '1 second')
            ORDER BY updated_at ASC
            LIMIT CASE WHEN $3 > 0 THEN $3 ELSE NULL END
            "#,
        )
        .bind(IndexingRequestStatus::Open)
        .bind(min_age_seconds)
        .bind(batch_size)
        .fetch_all(&self.pool)
        .await
        .map_err(Into::into)
    }

    /// Open requests still short of indexers on a deployment where dipper finished cancelling an
    /// agreement within the last `since_seconds`. That frees its indexer to be picked again; one
    /// the indexer ended itself stays declined, so it doesn't count.
    pub async fn get_short_requests_on_deployments_with_ended_agreements(
        &self,
        since_seconds: i64,
        batch_size: i64,
    ) -> Result<Vec<IndexingRequest>, Error> {
        sqlx::query_as(
            r#"
            SELECT
                r.id,
                r.created_at,
                r.updated_at,
                r.status,
                r.requested_by,
                r.deployment_id,
                r.deployment_chain_id,
                r.num_candidates
            FROM dipper_reg_indexing_requests r
            WHERE r.status = $1
              AND r.shortfall_active
              AND EXISTS (
                SELECT 1
                FROM dipper_reg_indexing_agreements a
                WHERE a.deployment_id = r.deployment_id
                  AND a.status = $2
                  AND a.updated_at >= timezone('UTC', now()) - ($3 * interval '1 second')
              )
            ORDER BY r.updated_at ASC
            LIMIT $4
            "#,
        )
        .bind(IndexingRequestStatus::Open)
        .bind(IndexingAgreementStatus::CanceledByRequester)
        .bind(since_seconds)
        .bind(batch_size)
        .fetch_all(&self.pool)
        .await
        .map_err(Into::into)
    }

    /// Open requests whose last reassessment left them short of indexers, whatever their age,
    /// least recently changed first. If `batch_size` is greater than 0, limits the number of
    /// results; otherwise returns them all.
    pub async fn get_short_open_indexing_requests(
        &self,
        batch_size: i64,
    ) -> Result<Vec<IndexingRequest>, Error> {
        sqlx::query_as(
            r#"
            SELECT
                id,
                created_at,
                updated_at,
                status,
                requested_by,
                deployment_id,
                deployment_chain_id,
                num_candidates
            FROM dipper_reg_indexing_requests
            WHERE status = $1
              AND shortfall_active
            ORDER BY updated_at ASC
            LIMIT CASE WHEN $2 > 0 THEN $2 ELSE NULL END
            "#,
        )
        .bind(IndexingRequestStatus::Open)
        .bind(batch_size)
        .fetch_all(&self.pool)
        .await
        .map_err(Into::into)
    }

    /// Atomically set the coverage-shortfall latch on a request, returning whether
    /// the value changed. The `shortfall_active <> $2` guard makes the UPDATE a
    /// no-op (returning no row) when the value is unchanged, so the caller learns
    /// whether this was a transition.
    pub async fn set_indexing_request_shortfall_active(
        &self,
        id: &IndexingRequestId,
        active: bool,
    ) -> Result<bool, Error> {
        let record: Option<(IndexingRequestId,)> = sqlx::query_as(
            r#"
            UPDATE dipper_reg_indexing_requests
            SET shortfall_active = $2
            WHERE id = $1 AND shortfall_active <> $2
            RETURNING id
            "#,
        )
        .bind(id)
        .bind(active)
        .fetch_optional(&self.pool)
        .await?;
        Ok(record.is_some())
    }

    // =========================================================================
    // Deadline expiration operations
    // =========================================================================

    /// Get `Created` agreements whose RCA deadline has passed.
    ///
    /// Compares `terms.deadline` against `chain_timestamp` (block time).
    #[expect(
        clippy::cast_possible_wrap,
        reason = "predates this lint; fix when next touched"
    )]
    pub async fn get_expired_created_agreements(
        &self,
        batch_size: i64,
        chain_timestamp: u64,
    ) -> Result<Vec<IndexingAgreement>, Error> {
        sqlx::query_as(
            r#"
            SELECT
                id,
                nonce_uuid,
                created_at,
                updated_at,
                status,
                indexing_request_id,
                deployment_id,
                indexer_id,
                indexer_url,
                terms,
                last_block_height,
                last_progress_at,
                rejection_reason,
                terms_version_hash
            FROM dipper_reg_indexing_agreements
            WHERE status = $1
              AND CAST(terms->>'deadline' AS bigint) < $3
            ORDER BY CAST(terms->>'deadline' AS bigint) ASC
            LIMIT CASE WHEN $2 > 0 THEN $2 ELSE NULL END
            "#,
        )
        .bind(IndexingAgreementStatus::Created)
        .bind(batch_size)
        .bind(chain_timestamp as i64)
        .fetch_all(&self.pool)
        .await
        .map_err(Into::into)
    }

    /// Mark an agreement as `Expired` (deadline passed, never accepted on-chain).
    ///
    /// Only transitions from `Created` status. Returns [`NoRecordsUpdated`](Error::NoRecordsUpdated)
    /// if the agreement doesn't exist or isn't in `Created` status.
    pub async fn mark_indexing_agreement_as_expired(
        &self,
        agreement_id: &IndexingAgreementId,
    ) -> Result<(), Error> {
        let record: Option<(IndexingAgreementId,)> = sqlx::query_as(
            r#"
            UPDATE dipper_reg_indexing_agreements
            SET
                status = $1,
                updated_at = timezone('UTC', now())
            WHERE id = $2 AND status = $3
            RETURNING id
            "#,
        )
        .bind(IndexingAgreementStatus::Expired)
        .bind(agreement_id)
        .bind(IndexingAgreementStatus::Created)
        .fetch_optional(&self.pool)
        .await?;

        if record.is_none() {
            return Err(Error::NoRecordsUpdated);
        }

        Ok(())
    }

    /// Mark an agreement as `Rejected` (indexer rejected the proposal off-chain).
    ///
    /// Only transitions from `Created` status. The indexer may still accept on-chain
    /// before the deadline, in which case Dipper will cancel via `cancelIndexingAgreementByPayer`.
    ///
    /// Returns [`NoRecordsUpdated`](Error::NoRecordsUpdated) if the agreement doesn't exist
    /// or isn't in `Created` status.
    pub async fn mark_indexing_agreement_as_rejected(
        &self,
        agreement_id: &IndexingAgreementId,
        rejection_reason: Option<&str>,
    ) -> Result<(), Error> {
        let record: Option<(IndexingAgreementId,)> = sqlx::query_as(
            r#"
            UPDATE dipper_reg_indexing_agreements
            SET
                status = $1,
                updated_at = timezone('UTC', now()),
                rejection_reason = $4
            WHERE id = $2 AND status = $3
            RETURNING id
            "#,
        )
        .bind(IndexingAgreementStatus::Rejected)
        .bind(agreement_id)
        .bind(IndexingAgreementStatus::Created)
        .bind(rejection_reason)
        .fetch_optional(&self.pool)
        .await?;

        if record.is_none() {
            return Err(Error::NoRecordsUpdated);
        }

        Ok(())
    }

    // =========================================================================
    // Liveness tracking operations
    // =========================================================================

    /// Get `AcceptedOnChain` agreements for liveness checking: the `batch_size` longest without
    /// progress (all when it is 0 or less), plus the one longest without progress of every other
    /// indexer holding one, so each cycle asks every such indexer whether it can be reached.
    ///
    /// Returns agreements ordered by `last_progress_at` ascending (NULLs first),
    /// so agreements that have never been checked are processed first.
    pub async fn get_accepted_on_chain_agreements(
        &self,
        batch_size: i64,
    ) -> Result<Vec<IndexingAgreement>, Error> {
        sqlx::query_as(
            r#"
            WITH accepted AS (
                SELECT id, indexer_id, last_progress_at
                FROM dipper_reg_indexing_agreements
                WHERE status = $1
            ),
            stalest AS (
                SELECT id
                FROM accepted
                ORDER BY last_progress_at ASC NULLS FIRST
                LIMIT CASE WHEN $2 > 0 THEN $2 ELSE NULL END
            ),
            stalest_per_indexer AS (
                SELECT DISTINCT ON (indexer_id) id
                FROM accepted
                ORDER BY indexer_id, last_progress_at ASC NULLS FIRST
            )
            SELECT
                id,
                nonce_uuid,
                created_at,
                updated_at,
                status,
                indexing_request_id,
                deployment_id,
                indexer_id,
                indexer_url,
                terms,
                last_block_height,
                last_progress_at,
                rejection_reason,
                terms_version_hash
            FROM dipper_reg_indexing_agreements
            WHERE id IN (SELECT id FROM stalest UNION SELECT id FROM stalest_per_indexer)
            ORDER BY last_progress_at ASC NULLS FIRST
            "#,
        )
        .bind(IndexingAgreementStatus::AcceptedOnChain)
        .bind(batch_size)
        .fetch_all(&self.pool)
        .await
        .map_err(Into::into)
    }

    /// Get agreements still `AcceptedOnChain` whose parent request is `Canceled`.
    ///
    /// Used by the chain listener's periodic orphan-cancel sweep to retry
    /// on-chain `cancelIndexingAgreementByPayer` calls that failed during the
    /// reassessment that flipped the request row.
    pub async fn get_agreements_pending_chain_cancel(
        &self,
        batch_size: i64,
    ) -> Result<Vec<IndexingAgreement>, Error> {
        sqlx::query_as(
            r#"
            SELECT
                a.id,
                a.nonce_uuid,
                a.created_at,
                a.updated_at,
                a.status,
                a.indexing_request_id,
                a.deployment_id,
                a.indexer_id,
                a.indexer_url,
                a.terms,
                a.last_block_height,
                a.last_progress_at,
                a.rejection_reason,
                a.terms_version_hash
            FROM dipper_reg_indexing_agreements a
            JOIN dipper_reg_indexing_requests r
              ON a.indexing_request_id = r.id
            WHERE a.status = $1
              AND r.status = $2
            ORDER BY a.updated_at ASC
            LIMIT CASE WHEN $3 > 0 THEN $3 ELSE NULL END
            "#,
        )
        .bind(IndexingAgreementStatus::AcceptedOnChain)
        .bind(IndexingRequestStatus::Canceled)
        .bind(batch_size)
        .fetch_all(&self.pool)
        .await
        .map_err(Into::into)
    }

    /// Agreements whose indexer stopped serving them that have ended, longest ended first,
    /// whose replacement is yet to be queued.
    pub async fn get_ended_agreements_awaiting_replacement(
        &self,
        batch_size: i64,
    ) -> Result<Vec<IndexingAgreement>, Error> {
        sqlx::query_as(
            r#"
            SELECT
                id,
                nonce_uuid,
                created_at,
                updated_at,
                status,
                indexing_request_id,
                deployment_id,
                indexer_id,
                indexer_url,
                terms,
                last_block_height,
                last_progress_at,
                rejection_reason,
                terms_version_hash
            FROM dipper_reg_indexing_agreements
            WHERE replacement_pending AND status <> $1
            ORDER BY updated_at ASC
            LIMIT $2
            "#,
        )
        .bind(IndexingAgreementStatus::Cancelling)
        .bind(batch_size)
        .fetch_all(&self.pool)
        .await
        .map_err(Into::into)
    }

    /// The indexers of a request's agreements whose indexer stopped serving them that may still
    /// be paid: being cancelled, not yet seen ended on-chain, and with no replacement queued.
    /// Each keeps its slot in the request until then, so it isn't replaced while both are paid.
    pub async fn get_abandoned_indexers_holding_slots(
        &self,
        request_id: &IndexingRequestId,
    ) -> Result<Vec<IndexerId>, Error> {
        let rows: Vec<(PgIndexerId,)> = sqlx::query_as(
            r#"
            SELECT indexer_id
            FROM dipper_reg_indexing_agreements
            WHERE indexing_request_id = $1
              AND status = $2
              AND replacement_pending
              AND ended_seen_at IS NULL
            "#,
        )
        .bind(request_id)
        .bind(IndexingAgreementStatus::Cancelling)
        .fetch_all(&self.pool)
        .await?;
        Ok(rows.into_iter().map(|(id,)| id.0).collect())
    }

    /// Note that an agreement's replacement has been queued.
    pub async fn mark_replacement_queued(
        &self,
        agreement_id: &IndexingAgreementId,
    ) -> Result<(), Error> {
        sqlx::query(
            "UPDATE dipper_reg_indexing_agreements SET replacement_pending = false WHERE id = $1",
        )
        .bind(agreement_id)
        .execute(&self.pool)
        .await?;
        Ok(())
    }

    /// Update the sync progress for an agreement.
    ///
    /// Called when the liveness checker observes the block height has changed
    /// (either advancing or resetting due to a resync).
    #[expect(
        clippy::cast_possible_wrap,
        reason = "predates this lint; fix when next touched"
    )]
    pub async fn update_agreement_sync_progress(
        &self,
        agreement_id: &IndexingAgreementId,
        block_height: u64,
        progress_at: time::OffsetDateTime,
    ) -> Result<(), Error> {
        sqlx::query(
            r#"
            UPDATE dipper_reg_indexing_agreements
            SET
                last_block_height = $1,
                last_progress_at = $2
            WHERE id = $3
            "#,
        )
        .bind(block_height as i64)
        .bind(progress_at)
        .bind(agreement_id)
        .execute(&self.pool)
        .await?;

        Ok(())
    }

    /// Count active agreements per deployment.
    ///
    /// Returns a map of deployment ID to count of `Created` or `AcceptedOnChain`
    /// agreements. Used by the liveness checker to determine the tolerance threshold
    /// for each deployment.
    #[expect(
        clippy::cast_possible_truncation,
        clippy::cast_sign_loss,
        reason = "predates this lint; fix when next touched"
    )]
    pub async fn count_active_agreements_by_deployment(
        &self,
    ) -> Result<HashMap<DeploymentId, usize>, Error> {
        let rows: Vec<(PgDeploymentId, i64)> = sqlx::query_as(
            r#"
            SELECT deployment_id, COUNT(*) as count
            FROM dipper_reg_indexing_agreements
            WHERE status IN ($1, $2)
            GROUP BY deployment_id
            "#,
        )
        .bind(IndexingAgreementStatus::Created)
        .bind(IndexingAgreementStatus::AcceptedOnChain)
        .fetch_all(&self.pool)
        .await?;

        Ok(rows
            .into_iter()
            .map(|(deployment, count)| (deployment.0, count as usize))
            .collect())
    }

    /// Count in-flight offers per indexer, returning the per-indexer map and global total in
    /// one round-trip. Offer pacing reads both to gauge spare acceptance capacity before
    /// creating more. Besides `Created` agreements, a `Cancelling` one never accepted counts
    /// until its offer deadline, since its offer may be accepted before its cancel lands.
    #[expect(
        clippy::cast_sign_loss,
        reason = "predates this lint; fix when next touched"
    )]
    pub async fn count_created_agreements_by_indexer(
        &self,
    ) -> Result<(HashMap<IndexerId, u64>, u64), Error> {
        // GROUPING SETS emits one row per indexer plus a single ()-group row
        // with a NULL indexer_id carrying the global total.
        let rows: Vec<(Option<PgIndexerId>, i64)> = sqlx::query_as(
            r#"
            SELECT indexer_id, COUNT(*) as count
            FROM dipper_reg_indexing_agreements
            WHERE status = $1
               OR (status = $2
                   AND accepted_at IS NULL
                   AND CAST(terms->>'deadline' AS bigint) > EXTRACT(EPOCH FROM now()))
            GROUP BY GROUPING SETS ((indexer_id), ())
            "#,
        )
        .bind(IndexingAgreementStatus::Created)
        .bind(IndexingAgreementStatus::Cancelling)
        .fetch_all(&self.pool)
        .await?;

        let mut per_indexer = HashMap::new();
        let mut global = 0u64;
        for (indexer, count) in rows {
            match indexer {
                Some(id) => {
                    per_indexer.insert(id.0, count as u64);
                }
                None => global = count as u64,
            }
        }
        Ok((per_indexer, global))
    }

    /// Whether any agreement is in `Created` or `AcceptedOnChain` status.
    ///
    /// Cheap `EXISTS` probe used by the chain listener's adaptive-interval
    /// gate every poll; the per-deployment `count_active_agreements_by_deployment`
    /// would scan the full active set just to discard the counts.
    pub async fn exists_active_agreements(&self) -> Result<bool, Error> {
        let (exists,): (bool,) = sqlx::query_as(
            r#"
            SELECT EXISTS (
                SELECT 1
                FROM dipper_reg_indexing_agreements
                WHERE status IN ($1, $2)
                LIMIT 1
            )
            "#,
        )
        .bind(IndexingAgreementStatus::Created)
        .bind(IndexingAgreementStatus::AcceptedOnChain)
        .fetch_one(&self.pool)
        .await?;
        Ok(exists)
    }

    // =========================================================================
    // Indexer denylist operations
    // =========================================================================

    /// Get all active (non-expired) denied indexer IDs: the operator denylist's, and those the DIPs
    /// info watcher blocks for missing their DIPs info too long.
    pub async fn get_indexer_denylist(&self) -> Result<Vec<IndexerId>, Error> {
        let rows: Vec<(PgIndexerId,)> = sqlx::query_as(
            r#"
            SELECT indexer_id
            FROM dipper_indexer_denylist
            WHERE expires_at IS NULL OR expires_at > timezone('UTC', now())
            UNION
            SELECT indexer_id
            FROM dipper_indexer_dips_info_missing
            WHERE blocked_until > timezone('UTC', now())
            "#,
        )
        .fetch_all(&self.pool)
        .await?;

        Ok(rows.into_iter().map(|(id,)| id.0).collect())
    }

    // =========================================================================
    // DIPs info watcher operations
    // =========================================================================

    /// Get every indexer holding at least 1 `AcceptedOnChain` agreement, each once.
    pub async fn get_indexers_with_accepted_agreements(&self) -> Result<Vec<IndexerId>, Error> {
        let rows: Vec<(PgIndexerId,)> = sqlx::query_as(
            r#"
            SELECT DISTINCT indexer_id
            FROM dipper_reg_indexing_agreements
            WHERE status = $1
            "#,
        )
        .bind(IndexingAgreementStatus::AcceptedOnChain)
        .fetch_all(&self.pool)
        .await?;

        Ok(rows.into_iter().map(|(id,)| id.0).collect())
    }

    /// Record 1 cycle of DIPs info checks: add `added_secs` to the time each of `missing` has
    /// gone without a readable answer, and forget every other indexer, so a readable answer, or
    /// no longer being checked, starts its count again from 0.
    pub async fn record_dips_info_checks(
        &self,
        missing: &[IndexerId],
        added_secs: i64,
    ) -> Result<DipsInfoChecks, Error> {
        let pg_missing: Vec<PgIndexerId> = missing.iter().map(|id| PgIndexerId(*id)).collect();
        let mut tx = self.pool.begin().await?;

        let cleared: Vec<(PgIndexerId, i64)> = sqlx::query_as(
            r#"
            DELETE FROM dipper_indexer_dips_info_missing
            WHERE NOT (indexer_id = ANY($1))
            RETURNING indexer_id, missing_secs
            "#,
        )
        .bind(&pg_missing[..])
        .fetch_all(&mut *tx)
        .await?;

        let still_missing: Vec<(PgIndexerId, i64)> = sqlx::query_as(
            r#"
            INSERT INTO dipper_indexer_dips_info_missing (indexer_id, missing_secs)
            SELECT indexer_id, $2 FROM unnest($1::bytea[]) AS t(indexer_id)
            ON CONFLICT (indexer_id) DO UPDATE SET
                missing_secs = dipper_indexer_dips_info_missing.missing_secs
                    + EXCLUDED.missing_secs,
                updated_at = timezone('UTC', now())
            RETURNING indexer_id, missing_secs
            "#,
        )
        .bind(&pg_missing[..])
        .bind(added_secs)
        .fetch_all(&mut *tx)
        .await?;

        tx.commit().await?;

        Ok(DipsInfoChecks {
            missing: still_missing.into_iter().map(|(id, s)| (id.0, s)).collect(),
            cleared: cleared.into_iter().map(|(id, s)| (id.0, s)).collect(),
        })
    }

    /// Get the indexers the DIPs info watcher blocks now.
    pub async fn get_dips_info_blocks(&self) -> Result<Vec<IndexerId>, Error> {
        let rows: Vec<(PgIndexerId,)> = sqlx::query_as(
            r#"
            SELECT indexer_id
            FROM dipper_indexer_dips_info_missing
            WHERE blocked_until > timezone('UTC', now())
            "#,
        )
        .fetch_all(&self.pool)
        .await?;

        Ok(rows.into_iter().map(|(id,)| id.0).collect())
    }

    /// Block each of `indexer_ids`, still missing its DIPs info, for `for_secs` from the database's
    /// clock, returning those blocked for the 1st time since it went missing. A readable answer
    /// removes the indexer's row, and with it the block.
    pub async fn block_missing_dips_info(
        &self,
        indexer_ids: &[IndexerId],
        for_secs: i64,
    ) -> Result<Vec<IndexerId>, Error> {
        let pg_ids: Vec<PgIndexerId> = indexer_ids.iter().map(|id| PgIndexerId(*id)).collect();
        let rows: Vec<(PgIndexerId, bool)> = sqlx::query_as(
            r#"
            UPDATE dipper_indexer_dips_info_missing AS t
            SET blocked_until = timezone('UTC', now()) + $2::bigint * interval '1 second'
            FROM dipper_indexer_dips_info_missing AS was
            WHERE t.indexer_id = was.indexer_id AND t.indexer_id = ANY($1)
            RETURNING t.indexer_id, was.blocked_until IS NULL
            "#,
        )
        .bind(&pg_ids[..])
        .bind(for_secs)
        .fetch_all(&self.pool)
        .await?;

        Ok(rows
            .into_iter()
            .filter(|(_, newly)| *newly)
            .map(|(id, _)| id.0)
            .collect())
    }

    // =========================================================================
    // Optimistic DIPs fees
    // =========================================================================

    /// The agreement, indexer, deployment, base rate, entity rate and cap of every `Created`,
    /// `AcceptedOnChain` or `Cancelling` agreement, the last still paid until its cancel lands.
    pub async fn get_agreement_fee_rates(
        &self,
    ) -> Result<Vec<(IndexingAgreementId, IndexerId, DeploymentId, f64, f64, f64)>, Error> {
        let rows: Vec<(
            IndexingAgreementId,
            PgIndexerId,
            sqlx::types::Json<super::indexing_agreement::Terms>,
        )> = sqlx::query_as(
            r#"
                SELECT id, indexer_id, terms
                FROM dipper_reg_indexing_agreements
                WHERE status IN ($1, $2, $3)
                "#,
        )
        .bind(IndexingAgreementStatus::Created)
        .bind(IndexingAgreementStatus::AcceptedOnChain)
        .bind(IndexingAgreementStatus::Cancelling)
        .fetch_all(&self.pool)
        .await?;

        let rates = rows
            .into_iter()
            .map(|(agreement_id, pg_indexer_id, terms_json)| {
                let (deployment_id, base_rate, entity_rate, cap) = fee_rates_of(&terms_json.0);
                (
                    agreement_id,
                    pg_indexer_id.0,
                    deployment_id,
                    base_rate,
                    entity_rate,
                    cap,
                )
            })
            .collect();

        Ok(rates)
    }

    // =========================================================================
    // Chain listener state operations
    // =========================================================================

    /// Get the chain listener state for a given chain ID.
    /// Returns `None` if no state exists for the chain (first run).
    #[expect(
        clippy::cast_possible_wrap,
        clippy::cast_sign_loss,
        reason = "predates this lint; fix when next touched"
    )]
    pub async fn get_chain_listener_state(
        &self,
        chain_id: u64,
    ) -> Result<Option<ChainListenerStateRow>, Error> {
        let row: Option<(
            i64,
            i64,
            Option<dipper_core::ids::IndexingAgreementId>,
            Option<i64>,
        )> = sqlx::query_as(
            r#"
            SELECT chain_id, last_processed_block, last_processed_id, last_processed_block_timestamp
            FROM dipper_chain_listener_state
            WHERE chain_id = $1
            "#,
        )
        .bind(chain_id as i64)
        .fetch_optional(&self.pool)
        .await?;

        Ok(row.map(|(chain_id, block, id, ts)| ChainListenerStateRow {
            chain_id: chain_id as u64,
            last_processed_block: block as u64,
            last_processed_id: id,
            last_processed_block_timestamp: ts.map(|t| t as u64),
        }))
    }

    /// Update the chain listener state for a given chain ID.
    ///
    /// Creates the record if it doesn't exist (upsert). `last_processed_id`
    /// is the keyset's `id` discriminator at `last_processed_block`; `None`
    /// means the cursor sits at a block boundary.
    #[expect(
        clippy::cast_possible_wrap,
        reason = "predates this lint; fix when next touched"
    )]
    pub async fn update_chain_listener_state(
        &self,
        chain_id: u64,
        last_processed_block: u64,
        last_processed_id: Option<dipper_core::ids::IndexingAgreementId>,
        last_processed_block_timestamp: Option<u64>,
    ) -> Result<(), Error> {
        sqlx::query(
            r#"
            INSERT INTO dipper_chain_listener_state
                (chain_id, last_processed_block, last_processed_id, last_processed_block_timestamp, updated_at)
            VALUES ($1, $2, $3, $4, timezone('UTC', now()))
            ON CONFLICT (chain_id)
            DO UPDATE SET
                last_processed_block = EXCLUDED.last_processed_block,
                last_processed_id = EXCLUDED.last_processed_id,
                last_processed_block_timestamp = EXCLUDED.last_processed_block_timestamp,
                updated_at = EXCLUDED.updated_at
            "#,
        )
        .bind(chain_id as i64)
        .bind(last_processed_block as i64)
        .bind(last_processed_id)
        .bind(last_processed_block_timestamp.map(|t| t as i64))
        .execute(&self.pool)
        .await?;

        Ok(())
    }

    /// Record `changes` as set aside by the chain listener, to be tried again. An agreement
    /// already recorded keeps when it was first set aside and the later of the 2 blocks.
    pub async fn record_set_aside_changes(&self, changes: &[SetAsideChange]) -> Result<(), Error> {
        let agreement_ids: Vec<IndexingAgreementId> =
            changes.iter().map(|change| change.agreement_id).collect();
        // Only a broken subgraph reports a block the column can't hold; the largest it can hold
        // still waits for a state at least as recent.
        let blocks: Vec<i64> = changes
            .iter()
            .map(|change| i64::try_from(change.block).unwrap_or(i64::MAX))
            .collect();
        sqlx::query(
            r#"
            INSERT INTO dipper_chain_listener_set_aside_changes (agreement_id, change_block)
            SELECT agreement_id, max(change_block)
            FROM unnest($1::bytea[], $2::bigint[]) AS t(agreement_id, change_block)
            GROUP BY agreement_id
            ON CONFLICT (agreement_id) DO UPDATE SET
                change_block = GREATEST(
                    dipper_chain_listener_set_aside_changes.change_block,
                    EXCLUDED.change_block
                )
            "#,
        )
        .bind(&agreement_ids[..])
        .bind(&blocks[..])
        .execute(&self.pool)
        .await?;

        Ok(())
    }

    /// Get every change the chain listener set aside, the longest set aside first.
    pub async fn get_set_aside_changes(&self) -> Result<Vec<SetAsideChange>, Error> {
        let rows: Vec<(IndexingAgreementId, i64)> = sqlx::query_as(
            r#"
            SELECT agreement_id, change_block
            FROM dipper_chain_listener_set_aside_changes
            ORDER BY set_aside_at, agreement_id
            "#,
        )
        .fetch_all(&self.pool)
        .await?;

        Ok(rows
            .into_iter()
            .map(|(agreement_id, block)| SetAsideChange {
                agreement_id,
                block: block.max(0).unsigned_abs(),
            })
            .collect())
    }

    /// Remove the set-aside changes to `agreement_ids`, once they applied or had nothing to apply.
    pub async fn delete_set_aside_changes(
        &self,
        agreement_ids: &[IndexingAgreementId],
    ) -> Result<(), Error> {
        sqlx::query(
            r#"
            DELETE FROM dipper_chain_listener_set_aside_changes
            WHERE agreement_id = ANY($1)
            "#,
        )
        .bind(agreement_ids)
        .execute(&self.pool)
        .await?;

        Ok(())
    }

    // =========================================================================
    // Kafka consumer offset operations
    // =========================================================================

    /// Get the next offset to fetch for a topic partition.
    /// Returns `None` if no offset was recorded yet (first run).
    pub async fn get_kafka_consumer_offset(
        &self,
        topic: &str,
        partition_id: i32,
    ) -> Result<Option<i64>, Error> {
        let row: Option<(i64,)> = sqlx::query_as(
            r#"
            SELECT next_offset
            FROM dipper_kafka_consumer_offsets
            WHERE topic = $1 AND partition_id = $2
            "#,
        )
        .bind(topic)
        .bind(partition_id)
        .fetch_optional(&self.pool)
        .await?;

        Ok(row.map(|(next_offset,)| next_offset))
    }

    /// Record the next offset to fetch for a topic partition (upsert). Called
    /// after a record is fully processed, so a crash between processing and
    /// this write redelivers the record (at-least-once).
    pub async fn set_kafka_consumer_offset(
        &self,
        topic: &str,
        partition_id: i32,
        next_offset: i64,
    ) -> Result<(), Error> {
        sqlx::query(
            r#"
            INSERT INTO dipper_kafka_consumer_offsets
                (topic, partition_id, next_offset, updated_at)
            VALUES ($1, $2, $3, timezone('UTC', now()))
            ON CONFLICT (topic, partition_id)
            DO UPDATE SET
                next_offset = EXCLUDED.next_offset,
                updated_at = EXCLUDED.updated_at
            "#,
        )
        .bind(topic)
        .bind(partition_id)
        .bind(next_offset)
        .execute(&self.pool)
        .await?;

        Ok(())
    }

    // -- Pending cancellations --

    /// Register a new agreement and record a pending cancellation in a single
    /// transaction. Guarantees that if the agreement row exists, the pending
    /// cancellation linking it to the old agreement also exists.
    pub async fn register_agreement_with_pending_cancellation(
        &self,
        params: NewAgreementParams,
        old_agreement_id: IndexingAgreementId,
    ) -> Result<IndexingAgreementId, Error> {
        let NewAgreementParams {
            agreement_id,
            nonce_uuid,
            request_id,
            deployment_id,
            indexer_id,
            indexer_url,
            terms,
            terms_version_hash,
        } = params;
        let mut tx = self.pool.begin().await?;

        let (new_id,): (IndexingAgreementId,) = sqlx::query_as(
            r#"
            INSERT INTO dipper_reg_indexing_agreements (
                id,
                nonce_uuid,
                created_at,
                updated_at,
                status,
                indexing_request_id,
                deployment_id,
                indexer_id,
                indexer_url,
                terms,
                terms_version_hash
            )
            VALUES (
                $1, $2, timezone('UTC', now()), timezone('UTC', now()), $3, $4, $5, $6,
                $7, $8, $9
            )
            RETURNING id
            "#,
        )
        .bind(agreement_id)
        .bind(nonce_uuid)
        .bind(IndexingAgreementStatus::default())
        .bind(request_id)
        .bind(PgDeploymentId(deployment_id))
        .bind(PgIndexerId(indexer_id))
        .bind(PgUrl(indexer_url))
        .bind(Json(terms))
        .bind(terms_version_hash)
        .fetch_one(&mut *tx)
        .await?;

        sqlx::query(
            r#"
            INSERT INTO dipper_pending_cancellations
                (new_agreement_id, old_agreement_id)
            VALUES ($1, $2)
            ON CONFLICT DO NOTHING
            "#,
        )
        .bind(new_id)
        .bind(old_agreement_id)
        .execute(&mut *tx)
        .await?;

        tx.commit().await?;

        Ok(new_id)
    }

    /// Get all pending cancellations linked to a new agreement.
    pub async fn get_pending_cancellations_by_new_agreement(
        &self,
        new_agreement_id: IndexingAgreementId,
    ) -> Result<Vec<IndexingAgreementId>, Error> {
        let rows: Vec<(IndexingAgreementId,)> = sqlx::query_as(
            r#"
            SELECT old_agreement_id
            FROM dipper_pending_cancellations
            WHERE new_agreement_id = $1
            "#,
        )
        .bind(new_agreement_id)
        .fetch_all(&self.pool)
        .await?;

        Ok(rows.into_iter().map(|(id,)| id).collect())
    }

    /// Delete all pending cancellation records for a new agreement.
    /// Called when the new agreement fails (old agreements stay active).
    pub async fn delete_pending_cancellations_by_new_agreement(
        &self,
        new_agreement_id: IndexingAgreementId,
    ) -> Result<(), Error> {
        sqlx::query(
            r#"
            DELETE FROM dipper_pending_cancellations
            WHERE new_agreement_id = $1
            "#,
        )
        .bind(new_agreement_id)
        .execute(&self.pool)
        .await?;

        Ok(())
    }

    /// Delete a single pending cancellation record after it has been processed.
    pub async fn delete_pending_cancellation(
        &self,
        new_agreement_id: IndexingAgreementId,
        old_agreement_id: IndexingAgreementId,
    ) -> Result<(), Error> {
        sqlx::query(
            r#"
            DELETE FROM dipper_pending_cancellations
            WHERE new_agreement_id = $1 AND old_agreement_id = $2
            "#,
        )
        .bind(new_agreement_id)
        .bind(old_agreement_id)
        .execute(&self.pool)
        .await?;

        Ok(())
    }

    /// List the distinct `new_agreement_id`s of pending cancellation rows
    /// whose linked agreement has reached `AcceptedOnChain` locally.
    ///
    /// Each ID returned is a candidate for `execute_pending_cancellations`
    /// re-run. The chain_listener uses this as a periodic sweep to recover
    /// from a partial-progress crash inside that function: the local row
    /// was transitioned to `AcceptedOnChain` but the cancellation fan-out
    /// did not complete, so the rows linger here. Without the sweep the
    /// next reconcile pass for the same agreement would not re-enter the
    /// fan-out path (the gate at `chain_listener.rs:494` only fires on a
    /// fresh transition, not on a no-op `AcceptedOnChain` row).
    ///
    /// `execute_pending_cancellations` is idempotent against
    /// already-canceled old agreements and against deleted pending rows,
    /// so feeding the same ID through it twice is safe.
    pub async fn list_executable_pending_cancellations(
        &self,
        limit: i64,
    ) -> Result<Vec<IndexingAgreementId>, Error> {
        let rows: Vec<(IndexingAgreementId,)> = sqlx::query_as(
            r#"
            SELECT DISTINCT pc.new_agreement_id
            FROM dipper_pending_cancellations pc
            INNER JOIN dipper_reg_indexing_agreements a
                ON a.id = pc.new_agreement_id
            WHERE a.status = $1
            ORDER BY pc.new_agreement_id
            LIMIT $2
            "#,
        )
        .bind(IndexingAgreementStatus::AcceptedOnChain)
        .bind(limit)
        .fetch_all(&self.pool)
        .await?;

        Ok(rows.into_iter().map(|(id,)| id).collect())
    }
}

/// Batched form of `update_status_from`: moves every row in `agreement_ids` whose status is in
/// `allowed_from` to `new_status`, in 1 statement. Returns the ids of the rows that moved, so
/// callers can build per-id outcome maps; empty input is a no-op.
async fn batch_update_status_from(
    tx: &mut sqlx::Transaction<'_, Postgres>,
    agreement_ids: &[IndexingAgreementId],
    new_status: IndexingAgreementStatus,
    allowed_from: &[IndexingAgreementStatus],
) -> Result<Vec<IndexingAgreementId>, Error> {
    batch_set_status(tx, agreement_ids, "$1", &[new_status], allowed_from).await
}

/// Record a cancel by `kind`, seen on the chain, in 1 row; true if it ended the row.
async fn apply_cancel(
    tx: &mut sqlx::Transaction<'_, Postgres>,
    agreement_id: &IndexingAgreementId,
    kind: CancelKind,
) -> Result<bool, Error> {
    let ended = batch_apply_cancel(tx, std::slice::from_ref(agreement_id), kind).await?;
    Ok(!ended.is_empty())
}

/// Record a cancel by `kind`, seen on the chain, in each row it ends, returning their ids. The
/// chain doesn't say why dipper cancelled, so its cancel ends a row noted abandoned (its indexer
/// stopped serving it) `AbandonedByIndexer`, and the rest `CanceledByRequester`.
async fn batch_apply_cancel(
    tx: &mut sqlx::Transaction<'_, Postgres>,
    agreement_ids: &[IndexingAgreementId],
    kind: CancelKind,
) -> Result<Vec<IndexingAgreementId>, Error> {
    match kind {
        CancelKind::ByRequester => {
            let ended = [
                IndexingAgreementStatus::AbandonedByIndexer,
                IndexingAgreementStatus::CanceledByRequester,
            ];
            let status = "CASE WHEN abandoned THEN $1 ELSE $2 END";
            batch_set_status(tx, agreement_ids, status, &ended, CANCEL_BY_REQUESTER_FROM).await
        }
        CancelKind::ByIndexer => {
            let ended = IndexingAgreementStatus::CanceledByIndexer;
            batch_update_status_from(tx, agreement_ids, ended, CANCEL_BY_INDEXER_FROM).await
        }
    }
}

/// Set the status of the rows in `agreement_ids` whose status is in `allowed_from` to
/// `status_sql`, which reads `new_statuses` as `$1`, `$2` and so on, returning their ids.
async fn batch_set_status(
    tx: &mut sqlx::Transaction<'_, Postgres>,
    agreement_ids: &[IndexingAgreementId],
    status_sql: &str,
    new_statuses: &[IndexingAgreementStatus],
    allowed_from: &[IndexingAgreementStatus],
) -> Result<Vec<IndexingAgreementId>, Error> {
    if agreement_ids.is_empty() {
        return Ok(Vec::new());
    }
    let ids_at = new_statuses.len() + 1;
    let placeholders = (0..allowed_from.len())
        .map(|i| format!("${}", ids_at + 1 + i))
        .collect::<Vec<_>>()
        .join(", ");
    let sql = format!(
        r#"
        UPDATE dipper_reg_indexing_agreements
        SET
            status = {status_sql},
            updated_at = timezone('UTC', now())
        WHERE id = ANY(${ids_at}) AND status IN ({placeholders})
        RETURNING id
        "#
    );
    // Only numbered placeholders are interpolated; the values are bound below.
    let mut query = sqlx::query_as::<_, (IndexingAgreementId,)>(sqlx::AssertSqlSafe(sql));
    for status in new_statuses {
        query = query.bind(*status);
    }
    query = query.bind(agreement_ids);
    for status in allowed_from {
        query = query.bind(*status);
    }
    let rows: Vec<(IndexingAgreementId,)> = query.fetch_all(&mut **tx).await?;
    Ok(rows.into_iter().map(|(id,)| id).collect())
}

/// Persist the accepted-transition audit payload for a single row. `COALESCE`
/// keeps any already-stored value rather than clobbering it with `NULL`.
#[expect(
    clippy::cast_possible_wrap,
    reason = "predates this lint; fix when next touched"
)]
async fn persist_accept_audit(
    tx: &mut sqlx::Transaction<'_, Postgres>,
    id: &IndexingAgreementId,
    audit: &ReconciliationAudit,
) -> Result<(), Error> {
    if audit.accepted_at.is_none() && audit.accepted_tx.is_none() {
        return Ok(());
    }
    sqlx::query(
        r#"
        UPDATE dipper_reg_indexing_agreements
        SET accepted_at = COALESCE($2, accepted_at),
            accepted_tx = COALESCE($3, accepted_tx)
        WHERE id = $1
        "#,
    )
    .bind(id)
    .bind(audit.accepted_at.map(|v| v as i64))
    .bind(audit.accepted_tx.as_deref())
    .execute(&mut **tx)
    .await?;
    Ok(())
}

/// Persist the cancel-transition audit payload for a single row. `COALESCE`
/// keeps any already-stored value rather than clobbering it with `NULL`.
#[expect(
    clippy::cast_possible_wrap,
    reason = "predates this lint; fix when next touched"
)]
async fn persist_cancel_audit(
    tx: &mut sqlx::Transaction<'_, Postgres>,
    id: &IndexingAgreementId,
    audit: &ReconciliationAudit,
) -> Result<(), Error> {
    if audit.canceled_at.is_none() && audit.canceled_by.is_none() && audit.canceled_tx.is_none() {
        return Ok(());
    }
    sqlx::query(
        r#"
        UPDATE dipper_reg_indexing_agreements
        SET canceled_at = COALESCE($2, canceled_at),
            canceled_by = COALESCE($3, canceled_by),
            canceled_tx = COALESCE($4, canceled_tx)
        WHERE id = $1
        "#,
    )
    .bind(id)
    .bind(audit.canceled_at.map(|v| v as i64))
    .bind(audit.canceled_by.as_deref())
    .bind(audit.canceled_tx.as_deref())
    .execute(&mut **tx)
    .await?;
    Ok(())
}

/// Move an agreement whose status is in `allowed_from` to `new_status` inside a transaction,
/// returning whether it moved. Thin wrapper over `batch_update_status_from` for 1 row.
async fn update_status_from(
    tx: &mut sqlx::Transaction<'_, Postgres>,
    agreement_id: &IndexingAgreementId,
    new_status: IndexingAgreementStatus,
    allowed_from: &[IndexingAgreementStatus],
) -> Result<bool, Error> {
    Ok(!batch_update_status_from(
        tx,
        std::slice::from_ref(agreement_id),
        new_status,
        allowed_from,
    )
    .await?
    .is_empty())
}

/// An agreement's deployment, base rate, per-entity rate and cap, the rates in wei per second.
/// Converted straight to `f64`, since a conversion to `u128` panics on a larger value.
fn fee_rates_of(terms: &super::indexing_agreement::Terms) -> (DeploymentId, f64, f64, f64) {
    let meta = &terms.metadata;
    (
        meta.subgraph_deployment_id,
        f64::from(meta.tokens_per_second),
        f64::from(meta.tokens_per_entity_per_second),
        f64::from(terms.max_ongoing_tokens_per_second),
    )
}

#[cfg(test)]
mod tests {
    use thegraph_core::alloy::primitives::U256;

    use super::*;
    use crate::indexing_agreement::{Terms, TermsMetadata};

    fn terms(tokens_per_second: U256, tokens_per_entity_per_second: U256, cap: U256) -> Terms {
        Terms {
            payer: Address::ZERO,
            service_provider: Address::ZERO,
            data_service: Address::ZERO,
            deadline: 0,
            ends_at: 0,
            max_initial_tokens: U256::ZERO,
            max_ongoing_tokens_per_second: cap,
            min_seconds_per_collection: 0,
            max_seconds_per_collection: 0,
            conditions: 0,
            metadata: TermsMetadata {
                tokens_per_second,
                tokens_per_entity_per_second,
                subgraph_deployment_id: "QmTXzATwNfgGVukV1fX2T6xw9f6LAYRVWpsdXyRWzUR2H9"
                    .parse()
                    .unwrap(),
                protocol_network: 42161,
                chain_id: 1,
                proposed_at: 0,
            },
        }
    }

    #[test]
    fn fee_rates_too_big_for_u128_are_read_without_panicking() {
        let (_, base_rate, entity_rate, cap) =
            fee_rates_of(&terms(U256::MAX, U256::MAX, U256::MAX));

        assert!(base_rate > u128::MAX as f64, "{base_rate}");
        assert!(entity_rate > u128::MAX as f64, "{entity_rate}");
        assert!(cap > u128::MAX as f64, "{cap}");
    }

    #[test]
    fn fee_rates_keep_the_stored_wei_per_second() {
        let (_, base_rate, entity_rate, cap) = fee_rates_of(&terms(
            U256::from(10u64),
            U256::from(2u64),
            U256::from(500u64),
        ));

        assert_eq!((base_rate, entity_rate, cap), (10.0, 2.0, 500.0));
    }

    #[test]
    fn an_end_counts_as_corrected_only_when_its_announcement_was_cleared() {
        let row = |cleared| {
            (
                cleared,
                Some(9_000),
                Some("0xindexer".to_owned()),
                None,
                Some(5_000),
                Some("0xprovider".to_owned()),
                Some("0xend".to_owned()),
            )
        };

        assert_eq!(end_correction(row(false)), None);
        assert_eq!(
            end_correction(row(true)),
            Some(EndCorrection {
                old: RecordedEnd {
                    canceled_at: Some(9_000),
                    canceled_by: Some("0xindexer".to_owned()),
                    canceled_tx: None,
                },
                new: RecordedEnd {
                    canceled_at: Some(5_000),
                    canceled_by: Some("0xprovider".to_owned()),
                    canceled_tx: Some("0xend".to_owned()),
                },
            })
        );
    }
}
