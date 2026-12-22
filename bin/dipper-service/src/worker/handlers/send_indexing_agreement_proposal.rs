use std::time::Duration;

use dipper_core::ids::{IndexingAgreementId, IndexingRequestId};
use dipper_pgregistry::rejection_reason;
use dipper_rpc::indexer::indexer_client::rpc::{Outcome, RejectReason};
use serde_with::serde_as;
use thegraph_core::{DeploymentId, alloy::primitives::ChainId};
use tokio::time::Instant;
use url::Url;

use crate::{
    config::DEFAULT_MAX_CANDIDATES,
    db::ACQUIRE_TIMEOUT,
    indexer_rpc_client::{DIPS_GRPC_PORT, DipsError, IndexerClient},
    new_key_wait::KeyWait,
    registry::{
        AgreementRegistry, IndexingAgreementStatus, IndexingRequestRegistry,
        PendingCancellationRegistry,
    },
    worker::{
        result::{JobError, JobResult, calculate_backoff_delay},
        service::{JobPriority, PROCESS_JOB_TIMEOUT, WorkerQueue},
    },
};

/// How long a database write or queue push made once the indexer has answered is tried again in
/// place, as running the job again would send the proposal twice. It is short so that a few slow
/// steps, each try waiting out the database's connection timeout, still finish inside the job's.
const FOLLOW_UP_RETRY_WINDOW: Duration = Duration::from_secs(15);
const FOLLOW_UP_RETRY_BASE: Duration = Duration::from_secs(1);
/// The most database calls made once the indexer has answered: the status, its read-back after a
/// lost reply, the pending cancellations, the request read and a queue push.
const FOLLOW_UP_STEPS: u32 = 5;
/// How far into the job failed steps are tried again. Every step can then wait out the database's
/// connection timeout once and still end before the job's own timeout, which would have the job
/// run, and the proposal sent, again.
const STEPS_START_BY: Duration =
    PROCESS_JOB_TIMEOUT.saturating_sub(ACQUIRE_TIMEOUT.saturating_mul(FOLLOW_UP_STEPS));

/// How far into the job the indexer's answer is waited for. It leaves the first step time for its
/// retries, as nothing else would record that no answer came or look for another indexer.
const ANSWERED_BY: Duration = STEPS_START_BY.saturating_sub(FOLLOW_UP_RETRY_WINDOW);

/// Runs `call`, a step made once the indexer has answered, trying it again in place while it fails
/// in a way a retry can fix. A step still failing after [`FOLLOW_UP_RETRY_WINDOW`] drops the job.
async fn after_send<T, F, Fut>(
    step: &'static str,
    agreement_id: &IndexingAgreementId,
    job_started: Instant,
    mut call: F,
) -> JobResult<T>
where
    F: FnMut() -> Fut,
    Fut: Future<Output = JobResult<T>>,
{
    let give_up_at = (Instant::now() + FOLLOW_UP_RETRY_WINDOW).min(job_started + STEPS_START_BY);
    let mut retries = 0;
    loop {
        match call().await {
            Err(JobError::Retryable(err, _)) => {
                let delay = calculate_backoff_delay(FOLLOW_UP_RETRY_BASE, retries);
                if Instant::now() + delay > give_up_at {
                    return Err(JobError::Fatal(
                        err.context(format!("{step} still failed after {retries} retries")),
                    ));
                }
                retries += 1;
                tracing::warn!(
                    agreement_id = %agreement_id,
                    step,
                    retry = retries,
                    delay_ms = delay.as_millis(),
                    error = %format_args!("{err:#}"),
                    "A step after sending the proposal failed; trying it again"
                );
                tokio::time::sleep(delay).await;
            }
            result => return result,
        }
    }
}

/// Writes the agreement's status once the indexer has answered, through [`after_send`]. A retry
/// that finds the agreement no longer `Created` reads it back, as an earlier try may have landed
/// with its reply lost.
async fn write_status<R, W, C, F, Fut>(
    ctx: &Ctx<R, W, C>,
    job_started: Instant,
    agreement_id: &IndexingAgreementId,
    step: &'static str,
    status: IndexingAgreementStatus,
    mut write: F,
) -> JobResult<()>
where
    R: AgreementRegistry,
    F: FnMut() -> Fut,
    Fut: Future<Output = crate::registry::Result<()>>,
{
    let registry = &ctx.registry;
    let mut tried = false;
    after_send(step, agreement_id, job_started, || {
        let retry = std::mem::replace(&mut tried, true);
        let write = write();
        async move {
            match write.await {
                Err(crate::registry::Error::NoRecordsUpdated) if retry => {
                    match registry
                        .get_indexing_agreement_by_id(agreement_id)
                        .await
                        .map_err(JobError::registry)?
                    {
                        Some(agreement) if agreement.status == status => Ok(()),
                        _ => Err(JobError::registry(crate::registry::Error::NoRecordsUpdated)),
                    }
                }
                result => result.map_err(JobError::registry),
            }
        }
    })
    .await
}

/// A failed push onto the job queue, which is a database write a retry may get through.
fn queue_error(err: anyhow::Error) -> JobError {
    JobError::Retryable(err, FOLLOW_UP_RETRY_BASE)
}

pub struct Ctx<R, W, C> {
    pub registry: R,
    pub queue: W,
    pub indexer_client: C,
    /// Until when dipper sends no offers, as indexers may not trust its key yet.
    pub new_key_wait: KeyWait,
}

/// Send an indexing agreement proposal to the indexer.
#[serde_as]
#[derive(Debug, serde::Serialize, serde::Deserialize)]
pub struct Message {
    #[serde_as(as = "serde_with::DisplayFromStr")]
    pub indexer_url: Url,

    pub agreement_id: IndexingAgreementId,
    pub indexing_request_id: IndexingRequestId,
    pub deployment_id: DeploymentId,
    pub deployment_chain_id: ChainId,
}

/// Sends a SignedRCA to the indexer. On `Accept` the agreement stays `Created` until the chain
/// shows it accepted; on `Reject` it is marked `Rejected`, and with no answer `Unresponsive`,
/// and either way its request is reassessed to find a replacement.
#[expect(
    clippy::cognitive_complexity,
    clippy::too_many_lines,
    clippy::unwrap_used,
    reason = "predates this lint; fix when next touched"
)]
pub async fn handle<R, W, C>(
    ctx: Ctx<R, W, C>,
    Message {
        indexer_url,
        agreement_id,
        indexing_request_id,
        deployment_id,
        deployment_chain_id,
    }: &Message,
) -> JobResult<()>
where
    R: IndexingRequestRegistry + AgreementRegistry + PendingCancellationRegistry,
    W: WorkerQueue,
    C: IndexerClient,
{
    let job_started = Instant::now();

    // The registered URL names the port the indexer answers queries on, and offers go to a
    // separate listener, so keep its host and scheme and swap in the offer port.
    let indexer_url = {
        let mut url = indexer_url.clone();
        url.set_port(Some(DIPS_GRPC_PORT)).unwrap();
        url
    };

    // Check the status of the agreement before sending the proposal
    let agreement = match ctx
        .registry
        .get_indexing_agreement_by_id(agreement_id)
        .await
        .map_err(JobError::registry)?
    {
        None => {
            tracing::error!(
                indexing_request_id=%indexing_request_id,
                agreement_id=%agreement_id,
                "Indexing agreement not found"
            );
            return Ok(());
        }
        Some(agreement) => match agreement.status {
            IndexingAgreementStatus::Created => agreement,
            status => {
                tracing::error!(
                    indexing_request_id=%indexing_request_id,
                    agreement_id=%agreement_id,
                    "Not sending agreement proposal. Invalid agreement status: {status}",
                );
                return Ok(());
            }
        },
    };

    // Queued before a restart onto a key too new to trust. Left unsent, it expires as dipper's own
    // miss, and its request is reassessed then.
    if let Some(wait) = ctx.new_key_wait.remaining(time::OffsetDateTime::now_utc()) {
        tracing::info!(
            indexing_request_id = %indexing_request_id,
            agreement_id = %agreement_id,
            wait_secs = wait.as_secs(),
            "dipper's key is too new for every indexer to trust yet; leaving this offer unsent"
        );
        return Ok(());
    }

    tracing::debug!(
        indexing_request_id=%indexing_request_id,
        agreement_id=%agreement_id,
        deployment_id=%deployment_id,
        indexer_url=%indexer_url,
        "Sending indexing agreement proposal"
    );

    // The client limits each attempt, not all its retries together.
    let send = ctx.indexer_client.send_indexing_agreement_proposal(
        &indexer_url,
        *agreement_id,
        agreement.terms,
        agreement.nonce_uuid,
    );
    let response = tokio::time::timeout_at(job_started + ANSWERED_BY, send)
        .await
        .unwrap_or(Err(DipsError::NoAnswerInTime));

    match response {
        Ok(resp) => match resp.outcome {
            Some(Outcome::Accepted(_)) => {
                tracing::info!(
                    agreement_id = %agreement_id,
                    indexing_request_id = %indexing_request_id,
                    "Indexer accepted proposal off-chain; submitting offer on-chain (agreement stays CREATED until the chain listener observes on-chain acceptance)"
                );

                // The indexer accepted, so queue the offer the contract needs before the
                // indexer-agent calls acceptIndexingAgreement. The queue keeps 1 offer job per
                // agreement, so a retry after a lost reply can't send the offer twice.
                let (queue, indexer_url) = (&ctx.queue, &indexer_url);
                let queued = after_send(
                    "queue the on-chain offer",
                    agreement_id,
                    job_started,
                    || {
                        async move {
                            queue
                                .submit_offer(
                                    *agreement_id,
                                    *indexing_request_id,
                                    indexer_url.clone(),
                                    *deployment_id,
                                    *deployment_chain_id,
                                    // Background: a follow-up proposal-pipeline job (see JobPriority).
                                    JobPriority::Background,
                                )
                                .await
                                .map(drop)
                                .map_err(queue_error)
                        }
                    },
                )
                .await;
                if let Err(err) = queued {
                    tracing::error!(
                        agreement_id = %agreement_id,
                        error = %err,
                        "Failed to queue task: 'submit_offer' after Accept"
                    );
                    return Err(err);
                }
            }
            Some(Outcome::Rejected(rejected)) => {
                // The rejection reason drives the declined-indexer lookback
                // window. Each variant maps to its backoff tier; an unknown
                // future reason still defaults to the 30-day catch-all.
                let rejection_reason_str = RejectReason::try_from(rejected.reason).map_or(
                    rejection_reason::UNSPECIFIED,
                    |r| match r {
                        RejectReason::Unspecified => rejection_reason::UNSPECIFIED,
                        RejectReason::PriceTooLow => rejection_reason::PRICE_TOO_LOW,
                        RejectReason::DeadlineExpired => rejection_reason::DEADLINE_EXPIRED,
                        RejectReason::UnsupportedNetwork => rejection_reason::UNSUPPORTED_NETWORK,
                        RejectReason::SubgraphManifestUnavailable => {
                            rejection_reason::SUBGRAPH_MANIFEST_UNAVAILABLE
                        }
                        RejectReason::UnexpectedServiceProvider => {
                            rejection_reason::UNEXPECTED_SERVICE_PROVIDER
                        }
                        RejectReason::AgreementExpired => rejection_reason::AGREEMENT_EXPIRED,
                        RejectReason::UnsupportedMetadataVersion => {
                            rejection_reason::UNSUPPORTED_METADATA_VERSION
                        }
                        RejectReason::InvalidSignature => rejection_reason::INVALID_SIGNATURE,
                        RejectReason::SenderNotTrusted => rejection_reason::SENDER_NOT_TRUSTED,
                        RejectReason::CapacityExceeded => rejection_reason::CAPACITY_EXCEEDED,
                        RejectReason::ManifestTooLarge => rejection_reason::MANIFEST_TOO_LARGE,
                        RejectReason::ReplayDetected => rejection_reason::REPLAY_DETECTED,
                        RejectReason::InsufficientEscrow => rejection_reason::INSUFFICIENT_ESCROW,
                        RejectReason::IndexerUnavailable => rejection_reason::INDEXER_UNAVAILABLE,
                        // Kept deliberately: a reason variant added to the proto later
                        // defaults to the 30-day catch-all instead of failing to compile.
                        #[allow(unreachable_patterns)]
                        _ => rejection_reason::UNSPECIFIED,
                    },
                );

                tracing::info!(
                    agreement_id = %agreement_id,
                    indexing_request_id = %indexing_request_id,
                    old_status = %IndexingAgreementStatus::Created,
                    new_status = %IndexingAgreementStatus::Rejected,
                    reason = %format_args!("rejected_{rejection_reason_str}"),
                    detail = %crate::log_text::untrusted(&rejected.detail),
                    "agreement state transition"
                );
                // Mark as Rejected and reassess. The indexer may still accept on-chain,
                // in which case the chain listener will trigger cancellation.
                mark_rejected_and_reassess(
                    &ctx,
                    job_started,
                    agreement_id,
                    indexing_request_id,
                    deployment_id,
                    deployment_chain_id,
                    Some(rejection_reason_str),
                )
                .await?;
            }
            None => {
                // A response with no outcome is malformed; treat it as a
                // rejection (stored as UNSPECIFIED so it gets the uncertain 1-day
                // window) so the request is reassessed rather than stalling.
                tracing::warn!(
                    agreement_id = %agreement_id,
                    indexing_request_id = %indexing_request_id,
                    "Proposal response had no outcome; treating as rejected"
                );
                mark_rejected_and_reassess(
                    &ctx,
                    job_started,
                    agreement_id,
                    indexing_request_id,
                    deployment_id,
                    deployment_chain_id,
                    Some(rejection_reason::UNSPECIFIED),
                )
                .await?;
            }
        },
        // Recorded as a refusal, not as no reply: the indexer answered, but is at its request limit
        // for now. A busy indexer is benched on every subgraph for a time that grows if it stays busy.
        Err(DipsError::Busy(status)) => {
            tracing::info!(
                agreement_id = %agreement_id,
                indexing_request_id = %indexing_request_id,
                old_status = %IndexingAgreementStatus::Created,
                new_status = %IndexingAgreementStatus::Rejected,
                reason = %format_args!("rejected_{}", rejection_reason::INDEXER_BUSY),
                detail = %crate::log_text::untrusted(status.message()),
                "agreement state transition"
            );
            mark_rejected_and_reassess(
                &ctx,
                job_started,
                agreement_id,
                indexing_request_id,
                deployment_id,
                deployment_chain_id,
                Some(rejection_reason::INDEXER_BUSY),
            )
            .await?;
        }
        Err(err) => {
            tracing::info!(
                agreement_id = %agreement_id,
                indexing_request_id = %indexing_request_id,
                old_status = %IndexingAgreementStatus::Created,
                new_status = %IndexingAgreementStatus::Unresponsive,
                reason = "unresponsive",
                "agreement state transition"
            );
            tracing::error!(
                indexing_request_id=%indexing_request_id,
                agreement_id=%agreement_id,
                error=?err,
                "Failed to send indexing agreement proposal"
            );
            mark_failed_and_reassess(
                &ctx,
                job_started,
                agreement_id,
                indexing_request_id,
                deployment_id,
                deployment_chain_id,
            )
            .await?;
        }
    }

    Ok(())
}

/// Mark an agreement the indexer rejected off-chain as rejected and queue a reassessment to find
/// a replacement. If the indexer accepts on-chain anyway, the chain listener cancels it.
async fn mark_rejected_and_reassess<R, W, C>(
    ctx: &Ctx<R, W, C>,
    job_started: Instant,
    agreement_id: &IndexingAgreementId,
    indexing_request_id: &IndexingRequestId,
    deployment_id: &DeploymentId,
    deployment_chain_id: &ChainId,
    rejection_reason: Option<&str>,
) -> JobResult<()>
where
    R: IndexingRequestRegistry + AgreementRegistry + PendingCancellationRegistry,
    W: WorkerQueue,
    C: IndexerClient,
{
    tracing::trace!(
        indexing_request_id=%indexing_request_id,
        agreement_id=%agreement_id,
        rejection_reason=?rejection_reason,
        "Marking indexing agreement as REJECTED"
    );
    write_status(
        ctx,
        job_started,
        agreement_id,
        "mark the agreement rejected",
        IndexingAgreementStatus::Rejected,
        || async move {
            ctx.registry
                .mark_indexing_agreement_as_rejected(agreement_id, rejection_reason)
                .await
        },
    )
    .await?;

    // This offer won't replace anything, so drop the cancellations waiting on it and leave the
    // agreements it would have replaced active.
    drop_pending_cancellations(ctx, job_started, agreement_id).await?;

    queue_reassessment(
        ctx,
        job_started,
        agreement_id,
        indexing_request_id,
        deployment_id,
        deployment_chain_id,
    )
    .await
}

/// Mark an agreement as delivery failed and queue reassessment.
async fn mark_failed_and_reassess<R, W, C>(
    ctx: &Ctx<R, W, C>,
    job_started: Instant,
    agreement_id: &IndexingAgreementId,
    indexing_request_id: &IndexingRequestId,
    deployment_id: &DeploymentId,
    deployment_chain_id: &ChainId,
) -> JobResult<()>
where
    R: IndexingRequestRegistry + AgreementRegistry + PendingCancellationRegistry,
    W: WorkerQueue,
    C: IndexerClient,
{
    tracing::trace!(
        indexing_request_id=%indexing_request_id,
        agreement_id=%agreement_id,
        "Marking indexing agreement as UNRESPONSIVE"
    );
    write_status(
        ctx,
        job_started,
        agreement_id,
        "mark the agreement unresponsive",
        IndexingAgreementStatus::Unresponsive,
        || async move {
            ctx.registry
                .mark_indexing_agreement_as_unresponsive(agreement_id)
                .await
        },
    )
    .await?;

    // Clean up pending cancellations: delivery failed, old agreement stays active.
    drop_pending_cancellations(ctx, job_started, agreement_id).await?;

    queue_reassessment(
        ctx,
        job_started,
        agreement_id,
        indexing_request_id,
        deployment_id,
        deployment_chain_id,
    )
    .await
}

/// Delete the cancellations waiting on an agreement that won't replace anything after all.
async fn drop_pending_cancellations<R, W, C>(
    ctx: &Ctx<R, W, C>,
    job_started: Instant,
    agreement_id: &IndexingAgreementId,
) -> JobResult<()>
where
    R: IndexingRequestRegistry + AgreementRegistry + PendingCancellationRegistry,
{
    after_send(
        "delete its pending cancellations",
        agreement_id,
        job_started,
        || async move {
            ctx.registry
                .delete_pending_cancellations_by_new_agreement(*agreement_id)
                .await
                .map_err(JobError::registry)
        },
    )
    .await
}

/// Queue a reassessment job for the indexing request, to replace the given agreement.
async fn queue_reassessment<R, W, C>(
    ctx: &Ctx<R, W, C>,
    job_started: Instant,
    agreement_id: &IndexingAgreementId,
    indexing_request_id: &IndexingRequestId,
    deployment_id: &DeploymentId,
    deployment_chain_id: &ChainId,
) -> JobResult<()>
where
    R: IndexingRequestRegistry + AgreementRegistry + PendingCancellationRegistry,
    W: WorkerQueue,
    C: IndexerClient,
{
    tracing::trace!(
        indexing_request_id=%indexing_request_id,
        "Reassessing indexing request after failure"
    );
    // The reassessment chooses its own number of candidates, so a failed read only loses a hint.
    let num_candidates = match ctx
        .registry
        .get_indexing_request_by_id(indexing_request_id)
        .await
    {
        Ok(request) => request.map_or(DEFAULT_MAX_CANDIDATES, |r| r.num_candidates),
        Err(err) => {
            tracing::warn!(
                indexing_request_id = %indexing_request_id,
                error = %err,
                "Couldn't read the indexing request; queueing its reassessment anyway"
            );
            DEFAULT_MAX_CANDIDATES
        }
    };
    let queue = &ctx.queue;
    let queued = after_send(
        "queue the reassessment",
        agreement_id,
        job_started,
        || async move {
            queue
                .reassess_indexing_request(
                    *indexing_request_id,
                    *deployment_id,
                    *deployment_chain_id,
                    num_candidates,
                    // Background: reassessment retry after a proposal failure.
                    JobPriority::Background,
                )
                .await
                .map_err(queue_error)
        },
    )
    .await;
    if let Err(err) = queued {
        tracing::error!(error=%err, "Failed to queue task: 'reassess_indexing_request'");
        return Err(err);
    }

    Ok(())
}

#[cfg(test)]
mod tests {
    use std::sync::{Arc, Mutex};

    use async_trait::async_trait;
    use dipper_core::ids::IndexingRequestId;
    use dipper_rpc::indexer::indexer_client::rpc::{
        Accepted, Rejected, SubmitAgreementProposalResponse,
    };
    use thegraph_core::{DeploymentId, IndexerId, deployment_id, indexer_id};

    use super::*;
    use crate::{
        indexer_rpc_client::DipsError,
        registry::{
            AgreementFeeRate, IndexingAgreement, IndexingAgreementTerms,
            IndexingAgreementTermsMetadata, IndexingRequest, IndexingRequestStatus,
        },
        worker::{queue::JobId, result::retries_within_window},
    };

    // =========================================================================
    // Mock implementations
    // =========================================================================

    #[derive(Default)]
    struct MockRegistryState {
        /// When true, reading the agreement fails as if the database were down.
        agreement_read_fails: bool,
        /// When true, reading the indexing request fails as if the database were down.
        request_read_fails: bool,
        /// How many more of the writes made after the send fail as if the database were down.
        write_failures: u32,
        /// Every write made after the send, including the ones that failed.
        write_attempts: u32,
        /// How long each write made after the send takes.
        write_delay: Duration,
        /// How many more status writes land but lose their reply, so they report a failure.
        lost_replies: u32,
        /// How many more deletions of pending cancellations fail.
        delete_failures: u32,
        /// How long every registry call takes once a write has been made after the send.
        slow_after_first_write: Duration,
        agreement: Option<IndexingAgreement>,
        request: Option<IndexingRequest>,
        marked_rejected: Vec<(IndexingAgreementId, Option<String>)>,
        marked_failed: Vec<IndexingAgreementId>,
        pending_cancellations_deleted: bool,
    }

    struct MockRegistry {
        state: Arc<Mutex<MockRegistryState>>,
    }

    impl MockRegistry {
        fn new(state: Arc<Mutex<MockRegistryState>>) -> Self {
            Self { state }
        }

        async fn wait_to_write(&self) {
            let delay = self.state.lock().unwrap().write_delay;
            tokio::time::sleep(delay).await;
            self.wait_once_written().await;
        }

        /// Waits out `slow_after_first_write` once a write has been made after the send.
        async fn wait_once_written(&self) {
            let delay = {
                let state = self.state.lock().unwrap();
                if state.write_attempts > 0 {
                    state.slow_after_first_write
                } else {
                    Duration::ZERO
                }
            };
            tokio::time::sleep(delay).await;
        }

        /// Moves a `Created` agreement to `status`, as the database only updates one still
        /// `Created`.
        fn set_status(
            state: &mut MockRegistryState,
            status: IndexingAgreementStatus,
        ) -> crate::registry::Result<()> {
            if let Some(agreement) = state.agreement.as_mut() {
                if agreement.status != IndexingAgreementStatus::Created {
                    return Err(crate::registry::Error::NoRecordsUpdated);
                }
                agreement.status = status;
            }
            Ok(())
        }

        /// Reports a write that landed as failed while `lost_replies` lasts.
        fn lose_reply(state: &mut MockRegistryState) -> crate::registry::Result<()> {
            if state.lost_replies > 0 {
                state.lost_replies -= 1;
                return Err(crate::registry::Error::BackendError(
                    dipper_pgregistry::Error::DbError(sqlx::Error::PoolTimedOut),
                ));
            }
            Ok(())
        }

        /// Counts a write and fails it while `write_failures` lasts.
        fn write(state: &mut MockRegistryState) -> crate::registry::Result<()> {
            state.write_attempts += 1;
            if state.write_failures > 0 {
                state.write_failures -= 1;
                return Err(crate::registry::Error::BackendError(
                    dipper_pgregistry::Error::DbError(sqlx::Error::PoolTimedOut),
                ));
            }
            Ok(())
        }
    }

    #[async_trait]
    impl crate::registry::StubAgreementRegistry for MockRegistry {
        async fn get_indexing_agreement_by_id(
            &self,
            _id: &IndexingAgreementId,
        ) -> crate::registry::Result<Option<IndexingAgreement>> {
            self.wait_once_written().await;
            let state = self.state.lock().unwrap();
            if state.agreement_read_fails {
                return Err(crate::registry::Error::BackendError(
                    dipper_pgregistry::Error::DbError(sqlx::Error::PoolTimedOut),
                ));
            }
            Ok(state.agreement.clone())
        }

        async fn get_indexing_agreements_by_deployment_id(
            &self,
            _deployment_id: &DeploymentId,
        ) -> crate::registry::Result<Vec<IndexingAgreement>> {
            Ok(vec![])
        }

        async fn get_indexing_agreements_by_indexer_id(
            &self,
            _indexer_id: &IndexerId,
        ) -> crate::registry::Result<Vec<IndexingAgreement>> {
            Ok(vec![])
        }

        async fn get_pending_agreement_indexers_by_deployment(
            &self,
            _indexer_ids: &[IndexerId],
        ) -> crate::registry::Result<std::collections::HashMap<DeploymentId, Vec<IndexerId>>>
        {
            Ok(std::collections::HashMap::new())
        }

        async fn get_declined_indexers_by_deployment(
            &self,
            _default_lookback_days: i32,
            _price_lookback_days: i32,
            _transient_lookback_minutes: i32,
            _uncertain_lookback_days: i32,
        ) -> crate::registry::Result<std::collections::HashMap<DeploymentId, Vec<IndexerId>>>
        {
            Ok(std::collections::HashMap::new())
        }
        async fn get_unresponsive_indexers(
            &self,
            _lookback_days: i32,
            _chain_id: thegraph_core::alloy::primitives::ChainId,
        ) -> crate::registry::Result<Vec<IndexerId>> {
            Ok(vec![])
        }

        async fn get_indexing_agreements_by_indexing_request_id(
            &self,
            _request_id: &IndexingRequestId,
        ) -> crate::registry::Result<Vec<IndexingAgreement>> {
            Ok(vec![])
        }

        async fn get_active_indexing_agreements_by_indexing_request_id(
            &self,
            _request_id: &IndexingRequestId,
        ) -> crate::registry::Result<Vec<IndexingAgreement>> {
            Ok(vec![])
        }

        async fn count_accepted_agreements_by_deployment(
            &self,
            _deployment_id: &DeploymentId,
        ) -> crate::registry::Result<i64> {
            Ok(0)
        }

        async fn register_new_indexing_agreement(
            &self,
            _params: crate::registry::NewAgreementParams,
        ) -> crate::registry::Result<IndexingAgreementId> {
            Ok(IndexingAgreementId::from_bytes(rand::random()))
        }

        async fn register_agreement_with_pending_cancellation(
            &self,
            _params: crate::registry::NewAgreementParams,
            _old_agreement_id: IndexingAgreementId,
        ) -> crate::registry::Result<IndexingAgreementId> {
            Ok(IndexingAgreementId::from_bytes(rand::random()))
        }

        async fn mark_indexing_agreement_as_unresponsive(
            &self,
            id: &IndexingAgreementId,
        ) -> crate::registry::Result<()> {
            self.wait_to_write().await;
            let mut state = self.state.lock().unwrap();
            Self::write(&mut state)?;
            Self::set_status(&mut state, IndexingAgreementStatus::Unresponsive)?;
            state.marked_failed.push(*id);
            Self::lose_reply(&mut state)
        }

        async fn update_offer_tx_hash(
            &self,
            _id: &IndexingAgreementId,
            _tx_hash: &[u8; 32],
        ) -> crate::registry::Result<()> {
            Ok(())
        }

        async fn mark_indexing_agreement_as_canceled_by_requester(
            &self,
            _id: &IndexingAgreementId,
        ) -> crate::registry::Result<()> {
            Ok(())
        }

        async fn mark_indexing_agreement_as_cancelling(
            &self,
            _id: &IndexingAgreementId,
        ) -> crate::registry::Result<()> {
            Ok(())
        }

        async fn apply_reconciliation(
            &self,
            _id: &IndexingAgreementId,
            _change: crate::registry::Reconciliation,
        ) -> crate::registry::Result<crate::registry::ReconciliationOutcome> {
            Ok(crate::registry::ReconciliationOutcome {
                did_accept: false,
                did_cancel: false,
            })
        }

        async fn get_expired_created_agreements(
            &self,
            _batch_size: i64,
            _chain_timestamp: u64,
        ) -> crate::registry::Result<Vec<IndexingAgreement>> {
            Ok(vec![])
        }

        async fn mark_indexing_agreement_as_expired(
            &self,
            _id: &IndexingAgreementId,
        ) -> crate::registry::Result<()> {
            Ok(())
        }

        async fn mark_indexing_agreement_as_rejected(
            &self,
            id: &IndexingAgreementId,
            rejection_reason: Option<&str>,
        ) -> crate::registry::Result<()> {
            self.wait_to_write().await;
            let mut state = self.state.lock().unwrap();
            Self::write(&mut state)?;
            Self::set_status(&mut state, IndexingAgreementStatus::Rejected)?;
            state
                .marked_rejected
                .push((*id, rejection_reason.map(|s| s.to_string())));
            Self::lose_reply(&mut state)
        }

        async fn get_accepted_on_chain_agreements(
            &self,
            _batch_size: i64,
        ) -> crate::registry::Result<Vec<IndexingAgreement>> {
            Ok(vec![])
        }

        async fn get_agreements_pending_chain_cancel(
            &self,
            _batch_size: i64,
        ) -> crate::registry::Result<Vec<IndexingAgreement>> {
            Ok(vec![])
        }

        async fn update_agreement_sync_progress(
            &self,
            _id: &IndexingAgreementId,
            _block_height: u64,
            _progress_at: time::OffsetDateTime,
        ) -> crate::registry::Result<()> {
            Ok(())
        }

        async fn count_active_agreements_by_deployment(
            &self,
        ) -> crate::registry::Result<std::collections::HashMap<DeploymentId, usize>> {
            Ok(std::collections::HashMap::new())
        }

        async fn count_created_agreements_by_indexer(
            &self,
        ) -> crate::registry::Result<(
            std::collections::HashMap<thegraph_core::IndexerId, u64>,
            u64,
        )> {
            Ok((std::collections::HashMap::new(), 0))
        }

        async fn get_agreement_fee_rates(&self) -> crate::registry::Result<Vec<AgreementFeeRate>> {
            Ok(vec![])
        }
    }

    #[async_trait]
    impl crate::registry::StubIndexingRequestRegistry for MockRegistry {
        async fn get_indexing_request_by_id(
            &self,
            _id: &IndexingRequestId,
        ) -> crate::registry::Result<Option<IndexingRequest>> {
            self.wait_once_written().await;
            let state = self.state.lock().unwrap();
            if state.request_read_fails {
                return Err(crate::registry::Error::BackendError(
                    dipper_pgregistry::Error::DbError(sqlx::Error::PoolTimedOut),
                ));
            }
            Ok(state.request.clone())
        }
    }

    #[async_trait::async_trait]
    impl PendingCancellationRegistry for MockRegistry {
        async fn get_pending_cancellations_by_new_agreement(
            &self,
            _new_agreement_id: IndexingAgreementId,
        ) -> crate::registry::Result<Vec<crate::registry::PendingCancellation>> {
            Ok(vec![])
        }
        async fn delete_pending_cancellations_by_new_agreement(
            &self,
            _new_agreement_id: IndexingAgreementId,
        ) -> crate::registry::Result<()> {
            self.wait_to_write().await;
            let mut state = self.state.lock().unwrap();
            Self::write(&mut state)?;
            if state.delete_failures > 0 {
                state.delete_failures -= 1;
                return Err(crate::registry::Error::BackendError(
                    dipper_pgregistry::Error::DbError(sqlx::Error::PoolTimedOut),
                ));
            }
            state.pending_cancellations_deleted = true;
            Ok(())
        }
        async fn delete_pending_cancellation(
            &self,
            _new_agreement_id: IndexingAgreementId,
            _old_agreement_id: IndexingAgreementId,
        ) -> crate::registry::Result<()> {
            Ok(())
        }
        async fn list_executable_pending_cancellations(
            &self,
            _limit: i64,
        ) -> crate::registry::Result<Vec<IndexingAgreementId>> {
            Ok(vec![])
        }
    }

    #[derive(Default)]
    struct MockQueueState {
        reassess_calls: Vec<(IndexingRequestId, DeploymentId, ChainId, usize)>,
        /// How many more pushes fail as if the queue's database were down.
        push_failures: u32,
        /// How many more offer pushes are stored but lose their reply, so they report a failure.
        lost_push_replies: u32,
        /// The agreements an offer was queued for.
        offers: Vec<IndexingAgreementId>,
        /// How long each reassessment push takes.
        push_delay: Duration,
    }

    struct MockQueue {
        state: Arc<Mutex<MockQueueState>>,
    }

    impl MockQueue {
        fn new(state: Arc<Mutex<MockQueueState>>) -> Self {
            Self { state }
        }
    }

    #[async_trait]
    impl crate::worker::service::StubWorkerQueue for MockQueue {
        async fn reassess_indexing_request(
            &self,
            request_id: IndexingRequestId,
            deployment_id: DeploymentId,
            chain_id: ChainId,
            num_candidates: usize,
            _priority: JobPriority,
        ) -> anyhow::Result<JobId> {
            let delay = self.state.lock().unwrap().push_delay;
            tokio::time::sleep(delay).await;
            let mut state = self.state.lock().unwrap();
            if state.push_failures > 0 {
                state.push_failures -= 1;
                anyhow::bail!("the queue's database is down");
            }
            state
                .reassess_calls
                .push((request_id, deployment_id, chain_id, num_candidates));
            Ok(JobId::default())
        }

        async fn submit_offer(
            &self,
            agreement_id: IndexingAgreementId,
            _indexing_request_id: IndexingRequestId,
            _indexer_url: Url,
            _deployment_id: DeploymentId,
            _deployment_chain_id: ChainId,
            _priority: JobPriority,
        ) -> anyhow::Result<JobId> {
            let mut state = self.state.lock().unwrap();
            if state.push_failures > 0 {
                state.push_failures -= 1;
                anyhow::bail!("the queue's database is down");
            }
            // The queue takes 1 offer job per agreement, so a second push adds nothing.
            if !state.offers.contains(&agreement_id) {
                state.offers.push(agreement_id);
            }
            if state.lost_push_replies > 0 {
                state.lost_push_replies -= 1;
                anyhow::bail!("the reply from the queue's database was lost");
            }
            Ok(JobId::default())
        }
    }

    enum MockResponse {
        Accept,
        Reject,
        RejectPriceTooLow,
        RejectInvalidSignature,
        RejectUnknownReason,
        NoOutcome,
        RejectCapacityExceeded,
        RejectWithDetail(String),
        Fail,
        Busy,
        Unavailable,
    }

    struct MockIndexerClient {
        response: MockResponse,
        /// How long the indexer takes to answer.
        delay: Duration,
    }

    impl MockIndexerClient {
        fn answering_after(mut self, delay: Duration) -> Self {
            self.delay = delay;
            self
        }

        fn accepting() -> Self {
            Self {
                response: MockResponse::Accept,
                delay: Duration::ZERO,
            }
        }

        fn rejecting() -> Self {
            Self {
                response: MockResponse::Reject,
                delay: Duration::ZERO,
            }
        }

        fn rejecting_price_too_low() -> Self {
            Self {
                response: MockResponse::RejectPriceTooLow,
                delay: Duration::ZERO,
            }
        }

        fn rejecting_invalid_signature() -> Self {
            Self {
                response: MockResponse::RejectInvalidSignature,
                delay: Duration::ZERO,
            }
        }

        fn rejecting_unknown_reason() -> Self {
            Self {
                response: MockResponse::RejectUnknownReason,
                delay: Duration::ZERO,
            }
        }

        fn responding_without_outcome() -> Self {
            Self {
                response: MockResponse::NoOutcome,
                delay: Duration::ZERO,
            }
        }

        fn rejecting_capacity_exceeded() -> Self {
            Self {
                response: MockResponse::RejectCapacityExceeded,
                delay: Duration::ZERO,
            }
        }

        fn failing() -> Self {
            Self {
                response: MockResponse::Fail,
                delay: Duration::ZERO,
            }
        }

        fn busy() -> Self {
            Self {
                response: MockResponse::Busy,
                delay: Duration::ZERO,
            }
        }

        fn unavailable() -> Self {
            Self {
                response: MockResponse::Unavailable,
                delay: Duration::ZERO,
            }
        }

        fn rejecting_with_detail(detail: &str) -> Self {
            Self {
                response: MockResponse::RejectWithDetail(detail.to_string()),
                delay: Duration::ZERO,
            }
        }
    }

    #[async_trait]
    impl IndexerClient for MockIndexerClient {
        async fn send_indexing_agreement_proposal(
            &self,
            _indexer: &Url,
            _indexing_agreement_id: IndexingAgreementId,
            _terms: IndexingAgreementTerms,
            _nonce_uuid: uuid::Uuid,
        ) -> Result<SubmitAgreementProposalResponse, DipsError> {
            tokio::time::sleep(self.delay).await;
            match &self.response {
                MockResponse::Accept => Ok(SubmitAgreementProposalResponse {
                    outcome: Some(Outcome::Accepted(Accepted {})),
                }),
                MockResponse::Reject => Ok(SubmitAgreementProposalResponse {
                    outcome: Some(Outcome::Rejected(Rejected {
                        reason: RejectReason::Unspecified as i32,
                        detail: String::new(),
                    })),
                }),
                MockResponse::RejectPriceTooLow => Ok(SubmitAgreementProposalResponse {
                    outcome: Some(Outcome::Rejected(Rejected {
                        reason: RejectReason::PriceTooLow as i32,
                        detail: String::new(),
                    })),
                }),
                MockResponse::RejectInvalidSignature => Ok(SubmitAgreementProposalResponse {
                    outcome: Some(Outcome::Rejected(Rejected {
                        reason: RejectReason::InvalidSignature as i32,
                        detail: String::new(),
                    })),
                }),
                MockResponse::RejectUnknownReason => Ok(SubmitAgreementProposalResponse {
                    outcome: Some(Outcome::Rejected(Rejected {
                        // A numeric value no RejectReason variant maps to.
                        reason: 9999,
                        detail: String::new(),
                    })),
                }),
                MockResponse::NoOutcome => Ok(SubmitAgreementProposalResponse { outcome: None }),
                MockResponse::RejectCapacityExceeded => Ok(SubmitAgreementProposalResponse {
                    outcome: Some(Outcome::Rejected(Rejected {
                        reason: RejectReason::CapacityExceeded as i32,
                        detail: String::new(),
                    })),
                }),
                MockResponse::RejectWithDetail(detail) => Ok(SubmitAgreementProposalResponse {
                    outcome: Some(Outcome::Rejected(Rejected {
                        reason: RejectReason::PriceTooLow as i32,
                        detail: detail.clone(),
                    })),
                }),
                MockResponse::Fail => Err(DipsError::ConnectionError(
                    "connection failed".to_string().into(),
                )),
                MockResponse::Busy => Err(DipsError::Busy(Box::new(
                    tonic::Status::resource_exhausted("at the limit"),
                ))),
                MockResponse::Unavailable => Err(DipsError::RequestError(
                    tonic::Status::unavailable("down").into(),
                )),
            }
        }
    }

    fn make_test_agreement(
        id: IndexingAgreementId,
        status: IndexingAgreementStatus,
    ) -> IndexingAgreement {
        use thegraph_core::alloy::primitives::{Address, U256};
        use time::OffsetDateTime;

        let terms = IndexingAgreementTerms {
            payer: Address::ZERO,
            service_provider: Address::ZERO,
            data_service: Address::ZERO,
            deadline: 0,
            ends_at: 0,
            max_initial_tokens: U256::ZERO,
            max_ongoing_tokens_per_second: U256::ZERO,
            min_seconds_per_collection: 0,
            max_seconds_per_collection: 0,
            conditions: 0,
            metadata: IndexingAgreementTermsMetadata {
                tokens_per_second: U256::ZERO,
                tokens_per_entity_per_second: U256::ZERO,
                subgraph_deployment_id: deployment_id!(
                    "QmUzRg2HHMpbgf6Q4VHKNDbtBEJnyp5JWCh2gUX9AV6jXv"
                ),
                protocol_network: 1,
                chain_id: 1,
                proposed_at: 0,
            },
        };
        IndexingAgreement {
            id,
            nonce_uuid: uuid::Uuid::now_v7(),
            created_at: OffsetDateTime::now_utc(),
            updated_at: OffsetDateTime::now_utc(),
            status,
            indexing_request_id: IndexingRequestId::new(),
            indexer: crate::registry::Indexer {
                id: indexer_id!("1111111111111111111111111111111111111111"),
                url: "https://indexer.example.com".parse().unwrap(),
            },
            terms,
            last_block_height: None,
            last_progress_at: None,
            rejection_reason: None,
            terms_version_hash: None,
        }
    }

    fn make_test_request(id: IndexingRequestId) -> IndexingRequest {
        use thegraph_core::alloy::primitives::Address;
        use time::OffsetDateTime;

        IndexingRequest {
            id,
            created_at: OffsetDateTime::now_utc(),
            updated_at: OffsetDateTime::now_utc(),
            status: IndexingRequestStatus::Open,
            requested_by: Address::ZERO,
            deployment_id: deployment_id!("QmUzRg2HHMpbgf6Q4VHKNDbtBEJnyp5JWCh2gUX9AV6jXv"),
            deployment_chain_id: 1,
            num_candidates: 3,
        }
    }

    // =========================================================================
    // Tests
    // =========================================================================

    /// An offer queued before a restart onto a key too new for indexers to trust goes unsent, so no
    /// indexer refuses it. A client that fails each send shows whether it was sent.
    #[tokio::test]
    async fn an_offer_is_left_unsent_while_dippers_key_is_too_new_to_trust() {
        let agreement_id = IndexingAgreementId::from_bytes(rand::random());
        let request_id = IndexingRequestId::new();
        let registry_state = Arc::new(Mutex::new(MockRegistryState {
            agreement: Some(make_test_agreement(
                agreement_id,
                IndexingAgreementStatus::Created,
            )),
            request: Some(make_test_request(request_id)),
            ..Default::default()
        }));
        let queue_state = Arc::new(Mutex::new(MockQueueState::default()));
        let ctx = Ctx {
            registry: MockRegistry::new(registry_state.clone()),
            queue: MockQueue::new(queue_state.clone()),
            indexer_client: MockIndexerClient::failing(),
            new_key_wait: KeyWait::until(
                time::OffsetDateTime::now_utc() + time::Duration::minutes(30),
            ),
        };
        let message = Message {
            indexer_url: "https://indexer.example.com".parse().unwrap(),
            agreement_id,
            indexing_request_id: request_id,
            deployment_id: deployment_id!("QmUzRg2HHMpbgf6Q4VHKNDbtBEJnyp5JWCh2gUX9AV6jXv"),
            deployment_chain_id: 1,
        };

        let result = handle(ctx, &message).await;

        assert!(result.is_ok(), "{result:?}");
        let state = registry_state.lock().unwrap();
        assert!(state.marked_failed.is_empty());
        assert!(state.marked_rejected.is_empty());
        assert!(queue_state.lock().unwrap().reassess_calls.is_empty());
    }

    /// A failed read of the agreement, before anything is sent, is retried later rather than
    /// dropping the job, since the database may answer next time.
    #[tokio::test]
    async fn a_failed_read_before_sending_is_retried_not_dropped() {
        let agreement_id = IndexingAgreementId::from_bytes(rand::random());
        let request_id = IndexingRequestId::new();
        let registry_state = Arc::new(Mutex::new(MockRegistryState {
            agreement_read_fails: true,
            agreement: Some(make_test_agreement(
                agreement_id,
                IndexingAgreementStatus::Created,
            )),
            request: Some(make_test_request(request_id)),
            ..Default::default()
        }));
        let queue_state = Arc::new(Mutex::new(MockQueueState::default()));
        let ctx = Ctx {
            registry: MockRegistry::new(registry_state.clone()),
            queue: MockQueue::new(queue_state.clone()),
            indexer_client: MockIndexerClient::accepting(),
            new_key_wait: KeyWait::NONE,
        };
        let message = Message {
            indexer_url: "https://indexer.example.com".parse().unwrap(),
            agreement_id,
            indexing_request_id: request_id,
            deployment_id: deployment_id!("QmUzRg2HHMpbgf6Q4VHKNDbtBEJnyp5JWCh2gUX9AV6jXv"),
            deployment_chain_id: 1,
        };

        let result = handle(ctx, &message).await;

        assert!(matches!(result, Err(JobError::Retryable(..))), "{result:?}");
        let state = registry_state.lock().unwrap();
        assert!(state.marked_rejected.is_empty() && state.marked_failed.is_empty());
    }

    /// A proposal job for a `Created` agreement, and the state its mocks record.
    struct FollowUpCase {
        ctx: Ctx<MockRegistry, MockQueue, MockIndexerClient>,
        registry: Arc<Mutex<MockRegistryState>>,
        queue: Arc<Mutex<MockQueueState>>,
        message: Message,
    }

    fn follow_up_case(indexer_client: MockIndexerClient) -> FollowUpCase {
        let agreement_id = IndexingAgreementId::from_bytes(rand::random());
        let request_id = IndexingRequestId::new();
        let registry = Arc::new(Mutex::new(MockRegistryState {
            agreement: Some(make_test_agreement(
                agreement_id,
                IndexingAgreementStatus::Created,
            )),
            request: Some(make_test_request(request_id)),
            ..Default::default()
        }));
        let queue = Arc::new(Mutex::new(MockQueueState::default()));
        FollowUpCase {
            ctx: Ctx {
                registry: MockRegistry::new(registry.clone()),
                queue: MockQueue::new(queue.clone()),
                indexer_client,
                new_key_wait: KeyWait::NONE,
            },
            registry,
            queue,
            message: Message {
                indexer_url: "https://indexer.example.com".parse().unwrap(),
                agreement_id,
                indexing_request_id: request_id,
                deployment_id: deployment_id!("QmUzRg2HHMpbgf6Q4VHKNDbtBEJnyp5JWCh2gUX9AV6jXv"),
                deployment_chain_id: 1,
            },
        }
    }

    /// Once the indexer has answered, a write that fails is tried again in the same run, since
    /// running the job again would send the proposal a second time.
    #[tokio::test(start_paused = true)]
    async fn a_write_that_fails_after_sending_is_tried_again_in_the_same_run() {
        let case = follow_up_case(MockIndexerClient::rejecting());
        case.registry.lock().unwrap().write_failures = 2;

        let result = handle(case.ctx, &case.message).await;

        assert!(result.is_ok(), "{result:?}");
        let state = case.registry.lock().unwrap();
        assert_eq!(state.marked_rejected.len(), 1);
        assert!(state.pending_cancellations_deleted);
        assert_eq!(case.queue.lock().unwrap().reassess_calls.len(), 1);
    }

    /// A write that keeps failing drops the job with an alert after a few tries in place, rather
    /// than leaving the job to run again and send the proposal twice.
    #[tokio::test(start_paused = true)]
    async fn a_write_that_keeps_failing_after_sending_drops_the_job_after_a_few_tries() {
        let case = follow_up_case(MockIndexerClient::failing());
        case.registry.lock().unwrap().write_failures = u32::MAX;

        let result = handle(case.ctx, &case.message).await;

        assert!(matches!(result, Err(JobError::Fatal(_))), "{result:?}");
        let state = case.registry.lock().unwrap();
        let retries = retries_within_window(FOLLOW_UP_RETRY_WINDOW, FOLLOW_UP_RETRY_BASE);
        assert_eq!(state.write_attempts, 1 + retries);
        assert!(state.marked_failed.is_empty());
    }

    /// A write that fails only after waiting out the database's 30 second connection timeout is
    /// not tried again, so the job's follow-up steps can't run past the job's own timeout.
    #[tokio::test(start_paused = true)]
    async fn a_write_that_fails_slowly_is_not_tried_again() {
        let case = follow_up_case(MockIndexerClient::failing());
        {
            let mut state = case.registry.lock().unwrap();
            state.write_failures = u32::MAX;
            state.write_delay = Duration::from_secs(30);
        }

        let result = handle(case.ctx, &case.message).await;

        assert!(matches!(result, Err(JobError::Fatal(_))), "{result:?}");
        assert_eq!(case.registry.lock().unwrap().write_attempts, 1);
    }

    /// An offer the queue can't take at first is queued on a later try, so an accepted proposal
    /// still reaches the chain.
    #[tokio::test(start_paused = true)]
    async fn an_offer_the_queue_cant_take_at_first_is_queued_on_a_later_try() {
        let case = follow_up_case(MockIndexerClient::accepting());
        case.queue.lock().unwrap().push_failures = 1;

        let result = handle(case.ctx, &case.message).await;

        assert!(result.is_ok(), "{result:?}");
        assert_eq!(case.queue.lock().unwrap().offers.len(), 1);
    }

    /// An offer push that was stored but lost its reply is tried again, and the queue keeps the 1
    /// offer job it already has, so the offer goes on-chain once.
    #[tokio::test(start_paused = true)]
    async fn an_offer_push_whose_reply_was_lost_is_tried_again_without_a_second_job() {
        let case = follow_up_case(MockIndexerClient::accepting());
        case.queue.lock().unwrap().lost_push_replies = 1;

        let result = handle(case.ctx, &case.message).await;

        assert!(result.is_ok(), "{result:?}");
        assert_eq!(case.queue.lock().unwrap().offers.len(), 1);
    }

    /// A status write that landed but lost its reply finds the status already set on the retry,
    /// so the job goes on to the rest of its steps instead of failing.
    #[tokio::test(start_paused = true)]
    async fn a_status_write_whose_reply_was_lost_is_read_back_not_failed() {
        let case = follow_up_case(MockIndexerClient::rejecting());
        case.registry.lock().unwrap().lost_replies = 1;

        let result = handle(case.ctx, &case.message).await;

        assert!(result.is_ok(), "{result:?}");
        let state = case.registry.lock().unwrap();
        assert_eq!(state.marked_rejected.len(), 1);
        assert!(state.pending_cancellations_deleted);
        assert_eq!(case.queue.lock().unwrap().reassess_calls.len(), 1);
    }

    /// Clearing the pending cancellations and queueing the reassessment are tried again too.
    #[tokio::test(start_paused = true)]
    async fn a_cleanup_and_a_reassessment_that_fail_after_sending_are_tried_again() {
        let case = follow_up_case(MockIndexerClient::rejecting());
        case.registry.lock().unwrap().delete_failures = 1;
        case.queue.lock().unwrap().push_failures = 1;

        let result = handle(case.ctx, &case.message).await;

        assert!(result.is_ok(), "{result:?}");
        assert!(case.registry.lock().unwrap().pending_cancellations_deleted);
        assert_eq!(case.queue.lock().unwrap().reassess_calls.len(), 1);
    }

    /// An indexer that keeps the send going for ever counts as unresponsive while there is still
    /// time to find a replacement, even when the first tries to record that and to queue the
    /// reassessment fail. Cut off by the job's timeout, the job would run again instead.
    #[tokio::test(start_paused = true)]
    async fn an_indexer_still_unanswered_late_in_the_job_is_unresponsive() {
        let case =
            follow_up_case(MockIndexerClient::accepting().answering_after(PROCESS_JOB_TIMEOUT * 2));
        case.registry.lock().unwrap().write_failures = 1;
        case.queue.lock().unwrap().push_failures = 1;

        let result =
            tokio::time::timeout(PROCESS_JOB_TIMEOUT, handle(case.ctx, &case.message)).await;

        assert!(matches!(result, Ok(Ok(()))), "{result:?}");
        assert_eq!(case.registry.lock().unwrap().marked_failed.len(), 1);
        let queue = case.queue.lock().unwrap();
        assert_eq!(queue.reassess_calls.len(), 1);
        assert!(queue.offers.is_empty());
    }

    /// With no answer, a write that keeps failing is given up on while the steps after it could
    /// still have ended before the job's timeout cancels it and runs it again.
    #[tokio::test(start_paused = true)]
    async fn retries_late_in_the_job_stop_in_time_for_the_steps_after_them() {
        let case =
            follow_up_case(MockIndexerClient::accepting().answering_after(PROCESS_JOB_TIMEOUT * 2));
        case.registry.lock().unwrap().write_failures = u32::MAX;
        let started = Instant::now();

        let result = handle(case.ctx, &case.message).await;

        assert!(matches!(result, Err(JobError::Fatal(_))), "{result:?}");
        assert!(case.registry.lock().unwrap().write_attempts > 1);
        assert!(started.elapsed() <= STEPS_START_BY);
    }

    /// Each step has its own time for retries, which the end of the time for all steps cuts short.
    #[tokio::test(start_paused = true)]
    async fn a_step_failing_once_the_time_for_steps_is_over_is_not_tried_again() {
        let job_started = Instant::now();
        tokio::time::advance(STEPS_START_BY).await;
        let agreement_id = IndexingAgreementId::from_bytes(rand::random());
        let mut calls = 0;

        let result: JobResult<()> = after_send("a step", &agreement_id, job_started, || {
            calls += 1;
            async { Err(JobError::Retryable(anyhow::anyhow!("down"), Duration::ZERO)) }
        })
        .await;

        assert!(matches!(result, Err(JobError::Fatal(_))), "{result:?}");
        assert_eq!(calls, 1);
    }

    /// A status write that lands but loses its reply is tried again and read back: 1 extra call.
    /// With every later call waiting out the connection timeout, the job still ends in time, as a
    /// run cut off by its timeout is run again and then queues no reassessment.
    #[tokio::test(start_paused = true)]
    async fn a_status_write_read_back_ends_before_the_job_timeout_whenever_the_indexer_answers() {
        for answered_at in 240..=300 {
            let case = follow_up_case(
                MockIndexerClient::rejecting().answering_after(Duration::from_secs(answered_at)),
            );
            {
                let mut state = case.registry.lock().unwrap();
                state.lost_replies = 1;
                state.slow_after_first_write = ACQUIRE_TIMEOUT;
            }
            case.queue.lock().unwrap().push_delay = ACQUIRE_TIMEOUT;

            let result =
                tokio::time::timeout(PROCESS_JOB_TIMEOUT, handle(case.ctx, &case.message)).await;

            match result {
                Ok(Ok(())) => assert_eq!(
                    case.queue.lock().unwrap().reassess_calls.len(),
                    1,
                    "answered at {answered_at}s"
                ),
                Ok(Err(JobError::Fatal(_))) => {}
                other => panic!("answered at {answered_at}s: {other:?}"),
            }
        }
    }

    /// The reassessment chooses its own number of candidates, so failing to read the request only
    /// loses a hint and the reassessment is still queued.
    #[tokio::test(start_paused = true)]
    async fn a_failed_request_read_still_queues_the_reassessment() {
        let case = follow_up_case(MockIndexerClient::rejecting());
        case.registry.lock().unwrap().request_read_fails = true;

        let result = handle(case.ctx, &case.message).await;

        assert!(result.is_ok(), "{result:?}");
        let calls = &case.queue.lock().unwrap().reassess_calls;
        assert_eq!(calls.len(), 1);
        assert_eq!(calls[0].3, DEFAULT_MAX_CANDIDATES);
    }

    #[tokio::test]
    async fn test_accept_response_leaves_agreement_created() {
        let agreement_id = IndexingAgreementId::from_bytes(rand::random());
        let request_id = IndexingRequestId::new();

        let registry_state = Arc::new(Mutex::new(MockRegistryState {
            agreement: Some(make_test_agreement(
                agreement_id,
                IndexingAgreementStatus::Created,
            )),
            request: Some(make_test_request(request_id)),
            ..Default::default()
        }));
        let queue_state = Arc::new(Mutex::new(MockQueueState::default()));

        let ctx = Ctx {
            registry: MockRegistry::new(registry_state.clone()),
            queue: MockQueue::new(queue_state.clone()),
            indexer_client: MockIndexerClient::accepting(),
            new_key_wait: KeyWait::NONE,
        };

        let message = Message {
            indexer_url: "https://indexer.example.com".parse().unwrap(),
            agreement_id,
            indexing_request_id: request_id,
            deployment_id: deployment_id!("QmUzRg2HHMpbgf6Q4VHKNDbtBEJnyp5JWCh2gUX9AV6jXv"),
            deployment_chain_id: 1,
        };

        let result = handle(ctx, &message).await;

        assert!(result.is_ok());
        // Should not mark rejected or failed
        assert!(registry_state.lock().unwrap().marked_rejected.is_empty());
        assert!(registry_state.lock().unwrap().marked_failed.is_empty());
        // Should not queue reassessment
        assert!(queue_state.lock().unwrap().reassess_calls.is_empty());
    }

    #[tokio::test]
    async fn test_reject_response_marks_rejected_with_unspecified_reason() {
        let agreement_id = IndexingAgreementId::from_bytes(rand::random());
        let request_id = IndexingRequestId::new();

        let registry_state = Arc::new(Mutex::new(MockRegistryState {
            agreement: Some(make_test_agreement(
                agreement_id,
                IndexingAgreementStatus::Created,
            )),
            request: Some(make_test_request(request_id)),
            ..Default::default()
        }));
        let queue_state = Arc::new(Mutex::new(MockQueueState::default()));

        let ctx = Ctx {
            registry: MockRegistry::new(registry_state.clone()),
            queue: MockQueue::new(queue_state.clone()),
            indexer_client: MockIndexerClient::rejecting(),
            new_key_wait: KeyWait::NONE,
        };

        let message = Message {
            indexer_url: "https://indexer.example.com".parse().unwrap(),
            agreement_id,
            indexing_request_id: request_id,
            deployment_id: deployment_id!("QmUzRg2HHMpbgf6Q4VHKNDbtBEJnyp5JWCh2gUX9AV6jXv"),
            deployment_chain_id: 1,
        };

        let result = handle(ctx, &message).await;

        assert!(result.is_ok());
        // Should mark as rejected with UNSPECIFIED reason
        let state = registry_state.lock().unwrap();
        assert_eq!(state.marked_rejected.len(), 1);
        assert_eq!(state.marked_rejected[0].0, agreement_id);
        assert_eq!(
            state.marked_rejected[0].1,
            Some(rejection_reason::UNSPECIFIED.to_string())
        );
        assert!(state.marked_failed.is_empty());
        drop(state);
        // Should queue reassessment
        let qstate = queue_state.lock().unwrap();
        assert_eq!(qstate.reassess_calls.len(), 1);
        assert_eq!(qstate.reassess_calls[0].0, request_id);
    }

    /// What dipper logs while an indexer rejects a proposal with `detail` as its free text.
    async fn logged_rejecting_with_detail(detail: &str) -> String {
        let agreement_id = IndexingAgreementId::from_bytes(rand::random());
        let request_id = IndexingRequestId::new();
        let registry_state = Arc::new(Mutex::new(MockRegistryState {
            agreement: Some(make_test_agreement(
                agreement_id,
                IndexingAgreementStatus::Created,
            )),
            request: Some(make_test_request(request_id)),
            ..Default::default()
        }));
        let ctx = Ctx {
            registry: MockRegistry::new(registry_state),
            queue: MockQueue::new(Arc::new(Mutex::new(MockQueueState::default()))),
            indexer_client: MockIndexerClient::rejecting_with_detail(detail),
            new_key_wait: KeyWait::NONE,
        };
        let message = Message {
            indexer_url: "https://indexer.example.com".parse().unwrap(),
            agreement_id,
            indexing_request_id: request_id,
            deployment_id: deployment_id!("QmUzRg2HHMpbgf6Q4VHKNDbtBEJnyp5JWCh2gUX9AV6jXv"),
            deployment_chain_id: 1,
        };
        crate::test_support::logged(async {
            assert!(handle(ctx, &message).await.is_ok());
        })
        .await
    }

    #[tokio::test]
    async fn a_line_break_in_a_rejection_detail_cannot_start_a_fake_log_line() {
        //* Given a rejection whose free text holds a line break, then text made to look like a
        //* log line
        let forged = "2026-11-10T00:00:00.000000Z ERROR dipper_service: funds are lost";

        //* When
        let logs = logged_rejecting_with_detail(&format!("price too low\n{forged}")).await;

        //* Then the forged text stays inside the line that reports the rejection
        assert!(logs.contains("rejected_"), "{logs}");
        assert!(!logs.lines().any(|line| line.starts_with(forged)), "{logs}");
    }

    #[tokio::test]
    async fn a_huge_rejection_detail_is_cut_short_in_the_log() {
        //* When
        let logs = logged_rejecting_with_detail(&"x".repeat(1_000_000)).await;

        //* Then
        assert!(logs.contains("rejected_"), "{logs:.300}");
        assert!(logs.len() < 5_000, "logged {} bytes", logs.len());
    }

    #[tokio::test]
    async fn test_reject_price_too_low_marks_with_correct_reason() {
        let agreement_id = IndexingAgreementId::from_bytes(rand::random());
        let request_id = IndexingRequestId::new();

        let registry_state = Arc::new(Mutex::new(MockRegistryState {
            agreement: Some(make_test_agreement(
                agreement_id,
                IndexingAgreementStatus::Created,
            )),
            request: Some(make_test_request(request_id)),
            ..Default::default()
        }));
        let queue_state = Arc::new(Mutex::new(MockQueueState::default()));

        let ctx = Ctx {
            registry: MockRegistry::new(registry_state.clone()),
            queue: MockQueue::new(queue_state.clone()),
            indexer_client: MockIndexerClient::rejecting_price_too_low(),
            new_key_wait: KeyWait::NONE,
        };

        let message = Message {
            indexer_url: "https://indexer.example.com".parse().unwrap(),
            agreement_id,
            indexing_request_id: request_id,
            deployment_id: deployment_id!("QmUzRg2HHMpbgf6Q4VHKNDbtBEJnyp5JWCh2gUX9AV6jXv"),
            deployment_chain_id: 1,
        };

        let result = handle(ctx, &message).await;

        assert!(result.is_ok());
        // Should mark as rejected with PRICE_TOO_LOW reason
        let state = registry_state.lock().unwrap();
        assert_eq!(state.marked_rejected.len(), 1);
        assert_eq!(state.marked_rejected[0].0, agreement_id);
        assert_eq!(
            state.marked_rejected[0].1,
            Some(rejection_reason::PRICE_TOO_LOW.to_string())
        );
        assert!(state.marked_failed.is_empty());
        drop(state);
        // Should queue reassessment
        let qstate = queue_state.lock().unwrap();
        assert_eq!(qstate.reassess_calls.len(), 1);
        assert_eq!(qstate.reassess_calls[0].0, request_id);
    }

    #[tokio::test]
    async fn test_reject_invalid_signature_marks_with_correct_reason() {
        let agreement_id = IndexingAgreementId::from_bytes(rand::random());
        let request_id = IndexingRequestId::new();

        let registry_state = Arc::new(Mutex::new(MockRegistryState {
            agreement: Some(make_test_agreement(
                agreement_id,
                IndexingAgreementStatus::Created,
            )),
            request: Some(make_test_request(request_id)),
            ..Default::default()
        }));
        let queue_state = Arc::new(Mutex::new(MockQueueState::default()));

        let ctx = Ctx {
            registry: MockRegistry::new(registry_state.clone()),
            queue: MockQueue::new(queue_state.clone()),
            indexer_client: MockIndexerClient::rejecting_invalid_signature(),
            new_key_wait: KeyWait::NONE,
        };

        let message = Message {
            indexer_url: "https://indexer.example.com".parse().unwrap(),
            agreement_id,
            indexing_request_id: request_id,
            deployment_id: deployment_id!("QmUzRg2HHMpbgf6Q4VHKNDbtBEJnyp5JWCh2gUX9AV6jXv"),
            deployment_chain_id: 1,
        };

        let result = handle(ctx, &message).await;

        assert!(result.is_ok());
        // InvalidSignature maps to its own constant, bucketed in the transient
        // window since the fault is dipper's signing, not the indexer.
        let state = registry_state.lock().unwrap();
        assert_eq!(state.marked_rejected.len(), 1);
        assert_eq!(state.marked_rejected[0].0, agreement_id);
        assert_eq!(
            state.marked_rejected[0].1,
            Some(rejection_reason::INVALID_SIGNATURE.to_string())
        );
        assert!(state.marked_failed.is_empty());
        drop(state);
        // Should queue reassessment
        let qstate = queue_state.lock().unwrap();
        assert_eq!(qstate.reassess_calls.len(), 1);
        assert_eq!(qstate.reassess_calls[0].0, request_id);
    }

    #[tokio::test]
    async fn test_reject_capacity_exceeded_marks_with_correct_reason() {
        let agreement_id = IndexingAgreementId::from_bytes(rand::random());
        let request_id = IndexingRequestId::new();

        let registry_state = Arc::new(Mutex::new(MockRegistryState {
            agreement: Some(make_test_agreement(
                agreement_id,
                IndexingAgreementStatus::Created,
            )),
            request: Some(make_test_request(request_id)),
            ..Default::default()
        }));
        let queue_state = Arc::new(Mutex::new(MockQueueState::default()));

        let ctx = Ctx {
            registry: MockRegistry::new(registry_state.clone()),
            queue: MockQueue::new(queue_state.clone()),
            indexer_client: MockIndexerClient::rejecting_capacity_exceeded(),
            new_key_wait: KeyWait::NONE,
        };

        let message = Message {
            indexer_url: "https://indexer.example.com".parse().unwrap(),
            agreement_id,
            indexing_request_id: request_id,
            deployment_id: deployment_id!("QmUzRg2HHMpbgf6Q4VHKNDbtBEJnyp5JWCh2gUX9AV6jXv"),
            deployment_chain_id: 1,
        };

        let result = handle(ctx, &message).await;

        assert!(result.is_ok());
        // CapacityExceeded is transient and maps to its own 5-minute constant.
        let state = registry_state.lock().unwrap();
        assert_eq!(state.marked_rejected.len(), 1);
        assert_eq!(state.marked_rejected[0].0, agreement_id);
        assert_eq!(
            state.marked_rejected[0].1,
            Some(rejection_reason::CAPACITY_EXCEEDED.to_string())
        );
        assert!(state.marked_failed.is_empty());
        drop(state);
        // Should queue reassessment
        let qstate = queue_state.lock().unwrap();
        assert_eq!(qstate.reassess_calls.len(), 1);
        assert_eq!(qstate.reassess_calls[0].0, request_id);
    }

    #[tokio::test]
    async fn test_reject_unknown_numeric_reason_stores_unspecified() {
        let agreement_id = IndexingAgreementId::from_bytes(rand::random());
        let request_id = IndexingRequestId::new();

        let registry_state = Arc::new(Mutex::new(MockRegistryState {
            agreement: Some(make_test_agreement(
                agreement_id,
                IndexingAgreementStatus::Created,
            )),
            request: Some(make_test_request(request_id)),
            ..Default::default()
        }));
        let queue_state = Arc::new(Mutex::new(MockQueueState::default()));

        let ctx = Ctx {
            registry: MockRegistry::new(registry_state.clone()),
            queue: MockQueue::new(queue_state.clone()),
            indexer_client: MockIndexerClient::rejecting_unknown_reason(),
            new_key_wait: KeyWait::NONE,
        };

        let message = Message {
            indexer_url: "https://indexer.example.com".parse().unwrap(),
            agreement_id,
            indexing_request_id: request_id,
            deployment_id: deployment_id!("QmUzRg2HHMpbgf6Q4VHKNDbtBEJnyp5JWCh2gUX9AV6jXv"),
            deployment_chain_id: 1,
        };

        let result = handle(ctx, &message).await;

        assert!(result.is_ok());
        // A numeric reason outside the known enum stores the same catch-all
        // string as a known-but-unmapped variant, keeping the data uniform.
        let state = registry_state.lock().unwrap();
        assert_eq!(state.marked_rejected.len(), 1);
        assert_eq!(state.marked_rejected[0].0, agreement_id);
        assert_eq!(
            state.marked_rejected[0].1,
            Some(rejection_reason::UNSPECIFIED.to_string())
        );
        assert!(state.marked_failed.is_empty());
        drop(state);
        // Should queue reassessment
        let qstate = queue_state.lock().unwrap();
        assert_eq!(qstate.reassess_calls.len(), 1);
        assert_eq!(qstate.reassess_calls[0].0, request_id);
    }

    #[tokio::test]
    async fn test_no_outcome_marks_rejected_and_reassesses() {
        let agreement_id = IndexingAgreementId::from_bytes(rand::random());
        let request_id = IndexingRequestId::new();

        let registry_state = Arc::new(Mutex::new(MockRegistryState {
            agreement: Some(make_test_agreement(
                agreement_id,
                IndexingAgreementStatus::Created,
            )),
            request: Some(make_test_request(request_id)),
            ..Default::default()
        }));
        let queue_state = Arc::new(Mutex::new(MockQueueState::default()));

        let ctx = Ctx {
            registry: MockRegistry::new(registry_state.clone()),
            queue: MockQueue::new(queue_state.clone()),
            indexer_client: MockIndexerClient::responding_without_outcome(),
            new_key_wait: KeyWait::NONE,
        };

        let message = Message {
            indexer_url: "https://indexer.example.com".parse().unwrap(),
            agreement_id,
            indexing_request_id: request_id,
            deployment_id: deployment_id!("QmUzRg2HHMpbgf6Q4VHKNDbtBEJnyp5JWCh2gUX9AV6jXv"),
            deployment_chain_id: 1,
        };

        let result = handle(ctx, &message).await;

        assert!(result.is_ok());
        // A malformed response with no outcome is stored as UNSPECIFIED so it
        // lands in the uncertain 1-day window and the request is reassessed.
        let state = registry_state.lock().unwrap();
        assert_eq!(state.marked_rejected.len(), 1);
        assert_eq!(state.marked_rejected[0].0, agreement_id);
        assert_eq!(
            state.marked_rejected[0].1,
            Some(rejection_reason::UNSPECIFIED.to_string())
        );
        assert!(state.marked_failed.is_empty());
        drop(state);
        // Should queue reassessment
        let qstate = queue_state.lock().unwrap();
        assert_eq!(qstate.reassess_calls.len(), 1);
        assert_eq!(qstate.reassess_calls[0].0, request_id);
    }

    #[tokio::test]
    async fn test_network_error_marks_failed_and_reassesses() {
        let agreement_id = IndexingAgreementId::from_bytes(rand::random());
        let request_id = IndexingRequestId::new();

        let registry_state = Arc::new(Mutex::new(MockRegistryState {
            agreement: Some(make_test_agreement(
                agreement_id,
                IndexingAgreementStatus::Created,
            )),
            request: Some(make_test_request(request_id)),
            ..Default::default()
        }));
        let queue_state = Arc::new(Mutex::new(MockQueueState::default()));

        let ctx = Ctx {
            registry: MockRegistry::new(registry_state.clone()),
            queue: MockQueue::new(queue_state.clone()),
            indexer_client: MockIndexerClient::failing(),
            new_key_wait: KeyWait::NONE,
        };

        let message = Message {
            indexer_url: "https://indexer.example.com".parse().unwrap(),
            agreement_id,
            indexing_request_id: request_id,
            deployment_id: deployment_id!("QmUzRg2HHMpbgf6Q4VHKNDbtBEJnyp5JWCh2gUX9AV6jXv"),
            deployment_chain_id: 1,
        };

        let result = handle(ctx, &message).await;

        assert!(result.is_ok());
        // Should mark as failed (not rejected)
        let state = registry_state.lock().unwrap();
        assert!(state.marked_rejected.is_empty());
        assert_eq!(state.marked_failed.len(), 1);
        assert_eq!(state.marked_failed[0], agreement_id);
        drop(state);
        // Should queue reassessment
        let qstate = queue_state.lock().unwrap();
        assert_eq!(qstate.reassess_calls.len(), 1);
    }

    #[tokio::test]
    async fn an_indexer_too_busy_after_every_retry_is_rejected_as_busy() {
        let agreement_id = IndexingAgreementId::from_bytes(rand::random());
        let request_id = IndexingRequestId::new();

        let registry_state = Arc::new(Mutex::new(MockRegistryState {
            agreement: Some(make_test_agreement(
                agreement_id,
                IndexingAgreementStatus::Created,
            )),
            request: Some(make_test_request(request_id)),
            ..Default::default()
        }));
        let queue_state = Arc::new(Mutex::new(MockQueueState::default()));

        let ctx = Ctx {
            registry: MockRegistry::new(registry_state.clone()),
            queue: MockQueue::new(queue_state.clone()),
            indexer_client: MockIndexerClient::busy(),
            new_key_wait: KeyWait::NONE,
        };

        let message = Message {
            indexer_url: "https://indexer.example.com".parse().unwrap(),
            agreement_id,
            indexing_request_id: request_id,
            deployment_id: deployment_id!("QmUzRg2HHMpbgf6Q4VHKNDbtBEJnyp5JWCh2gUX9AV6jXv"),
            deployment_chain_id: 1,
        };

        let result = handle(ctx, &message).await;

        assert!(result.is_ok());
        // Rejected as busy, so the busy bench applies, not marked unresponsive.
        let state = registry_state.lock().unwrap();
        assert_eq!(
            state.marked_rejected,
            vec![(
                agreement_id,
                Some(rejection_reason::INDEXER_BUSY.to_string())
            )]
        );
        assert!(state.marked_failed.is_empty());
        drop(state);
        // Should queue reassessment
        let qstate = queue_state.lock().unwrap();
        assert_eq!(qstate.reassess_calls.len(), 1);
    }

    #[tokio::test]
    async fn an_indexer_unavailable_after_every_retry_is_marked_unresponsive() {
        let agreement_id = IndexingAgreementId::from_bytes(rand::random());
        let request_id = IndexingRequestId::new();

        let registry_state = Arc::new(Mutex::new(MockRegistryState {
            agreement: Some(make_test_agreement(
                agreement_id,
                IndexingAgreementStatus::Created,
            )),
            request: Some(make_test_request(request_id)),
            ..Default::default()
        }));
        let queue_state = Arc::new(Mutex::new(MockQueueState::default()));

        let ctx = Ctx {
            registry: MockRegistry::new(registry_state.clone()),
            queue: MockQueue::new(queue_state.clone()),
            indexer_client: MockIndexerClient::unavailable(),
            new_key_wait: KeyWait::NONE,
        };

        let message = Message {
            indexer_url: "https://indexer.example.com".parse().unwrap(),
            agreement_id,
            indexing_request_id: request_id,
            deployment_id: deployment_id!("QmUzRg2HHMpbgf6Q4VHKNDbtBEJnyp5JWCh2gUX9AV6jXv"),
            deployment_chain_id: 1,
        };

        let result = handle(ctx, &message).await;

        assert!(result.is_ok());
        // Should mark as failed (not rejected)
        let state = registry_state.lock().unwrap();
        assert!(state.marked_rejected.is_empty());
        assert_eq!(state.marked_failed.len(), 1);
        assert_eq!(state.marked_failed[0], agreement_id);
        drop(state);
        // Should queue reassessment
        let qstate = queue_state.lock().unwrap();
        assert_eq!(qstate.reassess_calls.len(), 1);
    }

    #[tokio::test]
    async fn test_non_created_status_skips_sending() {
        let agreement_id = IndexingAgreementId::from_bytes(rand::random());
        let request_id = IndexingRequestId::new();

        let registry_state = Arc::new(Mutex::new(MockRegistryState {
            agreement: Some(make_test_agreement(
                agreement_id,
                IndexingAgreementStatus::AcceptedOnChain,
            )),
            request: Some(make_test_request(request_id)),
            ..Default::default()
        }));
        let queue_state = Arc::new(Mutex::new(MockQueueState::default()));

        let ctx = Ctx {
            registry: MockRegistry::new(registry_state.clone()),
            queue: MockQueue::new(queue_state.clone()),
            // This would reject, but should never be called
            indexer_client: MockIndexerClient::rejecting(),
            new_key_wait: KeyWait::NONE,
        };

        let message = Message {
            indexer_url: "https://indexer.example.com".parse().unwrap(),
            agreement_id,
            indexing_request_id: request_id,
            deployment_id: deployment_id!("QmUzRg2HHMpbgf6Q4VHKNDbtBEJnyp5JWCh2gUX9AV6jXv"),
            deployment_chain_id: 1,
        };

        let result = handle(ctx, &message).await;

        assert!(result.is_ok());
        // Should not mark anything or queue reassessment
        assert!(registry_state.lock().unwrap().marked_rejected.is_empty());
        assert!(registry_state.lock().unwrap().marked_failed.is_empty());
        assert!(queue_state.lock().unwrap().reassess_calls.is_empty());
    }

    /// An indexer client that accepts every offer and keeps the address each one was sent to.
    struct RecordingIndexerClient {
        sent_to: Arc<Mutex<Vec<Url>>>,
    }

    #[async_trait]
    impl IndexerClient for RecordingIndexerClient {
        async fn send_indexing_agreement_proposal(
            &self,
            indexer: &Url,
            _indexing_agreement_id: IndexingAgreementId,
            _terms: IndexingAgreementTerms,
            _nonce_uuid: uuid::Uuid,
        ) -> Result<SubmitAgreementProposalResponse, DipsError> {
            self.sent_to.lock().unwrap().push(indexer.clone());
            Ok(SubmitAgreementProposalResponse {
                outcome: Some(Outcome::Accepted(Accepted {})),
            })
        }
    }

    #[tokio::test]
    async fn an_offer_goes_to_the_offer_port_whatever_port_the_registered_url_names() {
        for (registered, expected) in [
            (
                "https://indexer.example.com/",
                "https://indexer.example.com:7602/",
            ),
            (
                "https://indexer.example.com:8443/",
                "https://indexer.example.com:7602/",
            ),
            (
                "http://indexer.example.com:7600/",
                "http://indexer.example.com:7602/",
            ),
        ] {
            let agreement_id = IndexingAgreementId::from_bytes(rand::random());
            let request_id = IndexingRequestId::new();
            let registry_state = Arc::new(Mutex::new(MockRegistryState {
                agreement: Some(make_test_agreement(
                    agreement_id,
                    IndexingAgreementStatus::Created,
                )),
                request: Some(make_test_request(request_id)),
                ..Default::default()
            }));
            let sent_to = Arc::new(Mutex::new(Vec::new()));
            let ctx = Ctx {
                registry: MockRegistry::new(registry_state),
                queue: MockQueue::new(Arc::new(Mutex::new(MockQueueState::default()))),
                indexer_client: RecordingIndexerClient {
                    sent_to: sent_to.clone(),
                },
                new_key_wait: KeyWait::NONE,
            };
            let message = Message {
                indexer_url: registered.parse().unwrap(),
                agreement_id,
                indexing_request_id: request_id,
                deployment_id: deployment_id!("QmUzRg2HHMpbgf6Q4VHKNDbtBEJnyp5JWCh2gUX9AV6jXv"),
                deployment_chain_id: 1,
            };

            handle(ctx, &message).await.unwrap();

            let sent_to: Vec<String> = sent_to.lock().unwrap().iter().map(Url::to_string).collect();
            assert_eq!(sent_to, [expected], "registered as {registered}");
        }
    }
}
