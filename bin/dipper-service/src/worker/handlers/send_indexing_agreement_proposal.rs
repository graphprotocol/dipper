use dipper_core::ids::{IndexingAgreementId, IndexingRequestId};
use dipper_pgregistry::rejection_reason;
use dipper_rpc::indexer::indexer_client::rpc::{Outcome, RejectReason};
use serde_with::serde_as;
use thegraph_core::{DeploymentId, alloy::primitives::ChainId};
use url::Url;

use crate::{
    config::DEFAULT_MAX_CANDIDATES,
    indexer_rpc_client::{DIPS_GRPC_PORT, DipsError, IndexerClient},
    new_key_wait::KeyWait,
    registry::{
        AgreementRegistry, IndexingAgreementStatus, IndexingRequestRegistry,
        PendingCancellationRegistry,
    },
    worker::{
        result::{JobError, JobResult},
        service::{JobPriority, WorkerQueue},
    },
};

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

/// Send an indexing agreement proposal to the indexer.
///
/// This function sends a SignedRCA to the indexer and processes the response:
/// - `Accept`: The indexer received the proposal and may accept on-chain before the deadline.
///   Agreement stays in `Created` until an on-chain acceptance event is observed.
/// - `Reject`: The indexer explicitly rejected the proposal. Agreement is marked
///   `Rejected` and the indexing request is reassessed to find replacement indexers.
/// - Network error / no response: Agreement is marked `Unresponsive` and reassessed.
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

    let response = ctx
        .indexer_client
        .send_indexing_agreement_proposal(
            &indexer_url,
            *agreement_id,
            agreement.terms,
            agreement.nonce_uuid,
        )
        .await;

    match response {
        Ok(resp) => match resp.outcome {
            Some(Outcome::Accepted(_)) => {
                tracing::info!(
                    agreement_id = %agreement_id,
                    indexing_request_id = %indexing_request_id,
                    "Indexer accepted proposal off-chain; submitting offer on-chain (agreement stays CREATED until the chain listener observes on-chain acceptance)"
                );

                // Indexer accepted the terms. Submit the on-chain offer so
                // the contract has the RCA hash when the indexer-agent calls
                // acceptIndexingAgreement later.
                if let Err(err) = ctx
                    .queue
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
                {
                    tracing::error!(
                        agreement_id = %agreement_id,
                        error = %err,
                        "Failed to queue task: 'submit_offer' after Accept"
                    );
                    return Err(JobError::Fatal(err));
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

/// Mark an agreement as rejected and queue reassessment.
///
/// The indexer rejected the proposal off-chain. We mark as Rejected and find a replacement.
/// If the indexer later accepts on-chain anyway, the chain listener will cancel it.
async fn mark_rejected_and_reassess<R, W, C>(
    ctx: &Ctx<R, W, C>,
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
    ctx.registry
        .mark_indexing_agreement_as_rejected(agreement_id, rejection_reason)
        .await
        .map_err(|err| JobError::Fatal(err.into()))?;

    // Clean up pending cancellations: the replacement failed, so the old
    // agreement should stay active (not be cancelled).
    ctx.registry
        .delete_pending_cancellations_by_new_agreement(*agreement_id)
        .await
        .map_err(|err| JobError::Fatal(err.into()))?;

    queue_reassessment(ctx, indexing_request_id, deployment_id, deployment_chain_id).await
}

/// Mark an agreement as delivery failed and queue reassessment.
async fn mark_failed_and_reassess<R, W, C>(
    ctx: &Ctx<R, W, C>,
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
    ctx.registry
        .mark_indexing_agreement_as_unresponsive(agreement_id)
        .await
        .map_err(|err| JobError::Fatal(err.into()))?;

    // Clean up pending cancellations: delivery failed, old agreement stays active.
    ctx.registry
        .delete_pending_cancellations_by_new_agreement(*agreement_id)
        .await
        .map_err(|err| JobError::Fatal(err.into()))?;

    queue_reassessment(ctx, indexing_request_id, deployment_id, deployment_chain_id).await
}

/// Queue a reassessment job for the indexing request.
async fn queue_reassessment<R, W, C>(
    ctx: &Ctx<R, W, C>,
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
    let indexing_request = ctx
        .registry
        .get_indexing_request_by_id(indexing_request_id)
        .await
        .map_err(|err| JobError::Fatal(err.into()))?;
    let num_candidates = indexing_request
        .map(|r| r.num_candidates)
        .unwrap_or(DEFAULT_MAX_CANDIDATES);
    if let Err(err) = ctx
        .queue
        .reassess_indexing_request(
            *indexing_request_id,
            *deployment_id,
            *deployment_chain_id,
            num_candidates,
            // Background: reassessment retry after a proposal failure.
            JobPriority::Background,
        )
        .await
    {
        tracing::error!(error=%err, "Failed to queue task: 'reassess_indexing_request'");
        return Err(JobError::Fatal(err));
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
        worker::queue::JobId,
    };

    // =========================================================================
    // Mock implementations
    // =========================================================================

    #[derive(Default)]
    struct MockRegistryState {
        /// When true, reading the agreement fails as if the database were down.
        agreement_read_fails: bool,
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
    }

    #[async_trait]
    impl crate::registry::StubAgreementRegistry for MockRegistry {
        async fn get_indexing_agreement_by_id(
            &self,
            _id: &IndexingAgreementId,
        ) -> crate::registry::Result<Option<IndexingAgreement>> {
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
            self.state.lock().unwrap().marked_failed.push(*id);
            Ok(())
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
            _apply_accept: bool,
            _cancel: Option<crate::registry::CancelKind>,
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
            self.state
                .lock()
                .unwrap()
                .marked_rejected
                .push((*id, rejection_reason.map(|s| s.to_string())));
            Ok(())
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
    impl IndexingRequestRegistry for MockRegistry {
        async fn set_indexing_target_candidates(
            &self,
            _requested_by: thegraph_core::alloy::primitives::Address,
            _deployment_id: DeploymentId,
            _deployment_chain_id: ChainId,
            _num_candidates: usize,
        ) -> crate::registry::Result<crate::registry::SetTargetOutcome> {
            Ok(crate::registry::SetTargetOutcome::Inserted {
                id: IndexingRequestId::new(),
            })
        }

        async fn get_indexing_requests_page(
            &self,
            _after: Option<IndexingRequestId>,
            _status: Option<crate::registry::IndexingRequestStatus>,
            _limit: u32,
        ) -> crate::registry::Result<crate::registry::RequestsPage> {
            Ok(crate::registry::RequestsPage::default())
        }

        async fn get_indexing_request_by_id(
            &self,
            _id: &IndexingRequestId,
        ) -> crate::registry::Result<Option<IndexingRequest>> {
            Ok(self.state.lock().unwrap().request.clone())
        }

        async fn get_indexing_requests_by_deployment_id(
            &self,
            _deployment_id: &DeploymentId,
        ) -> crate::registry::Result<Vec<IndexingRequest>> {
            Ok(vec![])
        }

        async fn get_open_indexing_requests_for_reassessment(
            &self,
            _min_age_seconds: i64,
            _batch_size: i64,
        ) -> crate::registry::Result<Vec<IndexingRequest>> {
            Ok(vec![])
        }
        async fn get_short_requests_on_deployments_with_ended_agreements(
            &self,
            _since_seconds: i64,
            _batch_size: i64,
        ) -> crate::registry::Result<Vec<crate::registry::IndexingRequest>> {
            unimplemented!()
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
            self.state.lock().unwrap().pending_cancellations_deleted = true;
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
    impl WorkerQueue for MockQueue {
        async fn send_indexing_agreement_proposal(
            &self,
            _indexer_url: Url,
            _agreement_id: IndexingAgreementId,
            _indexing_request_id: IndexingRequestId,
            _deployment_id: DeploymentId,
            _deployment_chain_id: ChainId,
            _priority: JobPriority,
        ) -> anyhow::Result<JobId> {
            Ok(JobId::default())
        }

        async fn reassess_indexing_request(
            &self,
            request_id: IndexingRequestId,
            deployment_id: DeploymentId,
            chain_id: ChainId,
            num_candidates: usize,
            _priority: JobPriority,
        ) -> anyhow::Result<JobId> {
            self.state.lock().unwrap().reassess_calls.push((
                request_id,
                deployment_id,
                chain_id,
                num_candidates,
            ));
            Ok(JobId::default())
        }

        async fn cancel_rejected_agreement_on_chain(
            &self,
            _agreement_id: IndexingAgreementId,
            _accept: Option<crate::worker::service::ChainAccept>,
            _priority: JobPriority,
        ) -> anyhow::Result<JobId> {
            unimplemented!()
        }

        async fn submit_offer(
            &self,
            _agreement_id: IndexingAgreementId,
            _indexing_request_id: IndexingRequestId,
            _indexer_url: Url,
            _deployment_id: DeploymentId,
            _deployment_chain_id: ChainId,
            _priority: JobPriority,
        ) -> anyhow::Result<JobId> {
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
    }

    impl MockIndexerClient {
        fn accepting() -> Self {
            Self {
                response: MockResponse::Accept,
            }
        }

        fn rejecting() -> Self {
            Self {
                response: MockResponse::Reject,
            }
        }

        fn rejecting_price_too_low() -> Self {
            Self {
                response: MockResponse::RejectPriceTooLow,
            }
        }

        fn rejecting_invalid_signature() -> Self {
            Self {
                response: MockResponse::RejectInvalidSignature,
            }
        }

        fn rejecting_unknown_reason() -> Self {
            Self {
                response: MockResponse::RejectUnknownReason,
            }
        }

        fn responding_without_outcome() -> Self {
            Self {
                response: MockResponse::NoOutcome,
            }
        }

        fn rejecting_capacity_exceeded() -> Self {
            Self {
                response: MockResponse::RejectCapacityExceeded,
            }
        }

        fn failing() -> Self {
            Self {
                response: MockResponse::Fail,
            }
        }

        fn busy() -> Self {
            Self {
                response: MockResponse::Busy,
            }
        }

        fn unavailable() -> Self {
            Self {
                response: MockResponse::Unavailable,
            }
        }

        fn rejecting_with_detail(detail: &str) -> Self {
            Self {
                response: MockResponse::RejectWithDetail(detail.to_string()),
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
