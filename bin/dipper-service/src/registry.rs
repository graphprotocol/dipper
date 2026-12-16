mod agreement;
#[cfg(test)]
mod agreement_stub;
mod dips_info;
mod indexer_denylist;
mod indexing_request;
mod pending_cancellation;
mod result;
mod set_aside_change;

use async_trait::async_trait;
use dipper_core::ids::{IndexingAgreementId, IndexingRequestId};
use dipper_pgregistry::PgRegistry;
use sqlx::{Pool, Postgres};
use thegraph_core::{
    DeploymentId, IndexerId,
    alloy::primitives::{Address, ChainId},
};

// Re-export for tests only
#[cfg(test)]
pub use self::agreement::{Indexer, PendingAcceptedEvent};
#[cfg(test)]
pub use self::agreement_stub::StubAgreementRegistry;
use self::result::Result as RegistryResult;
pub use self::{
    agreement::{
        AgreementFeeRate, AgreementRegistry, AgreementsById, CancelKind, CancellingAgreement,
        IndexingAgreement, NewAgreementParams, ReconciliationAudit, ReconciliationItem,
        ReconciliationOutcome, Status as IndexingAgreementStatus, Terms as IndexingAgreementTerms,
        TermsMetadata as IndexingAgreementTermsMetadata, WithheldIndexers,
    },
    dips_info::{DipsInfoChecks, DipsInfoRegistry},
    indexer_denylist::IndexerDenylistRegistry,
    indexing_request::{
        IndexingRequest, IndexingRequestRegistry, RequestOrderRegistry, RequestsPage,
        SetTargetOutcome, Status as IndexingRequestStatus,
    },
    pending_cancellation::{PendingCancellation, PendingCancellationRegistry},
    result::{Error, Result},
    set_aside_change::{SetAsideChange, SetAsideChangeRegistry},
};

impl From<NewAgreementParams> for dipper_pgregistry::NewAgreementParams {
    fn from(params: NewAgreementParams) -> Self {
        Self {
            agreement_id: params.agreement_id,
            nonce_uuid: params.nonce_uuid,
            request_id: params.request_id,
            deployment_id: params.deployment_id,
            indexer_id: params.indexer_id,
            indexer_url: params.indexer_url,
            terms: params.terms.into(),
            terms_version_hash: params.terms_version_hash,
        }
    }
}

/// The number of agreements still accepted on the deployment, for a `terminated` event. Call it
/// once the cancelled agreement's end is saved, so that agreement isn't counted. A registry error
/// gives `-1` (unknown), since `0` tells consumers the subgraph has no accepted agreements left.
pub(crate) async fn remaining_accepted_indexing_agreements<R>(
    registry: &R,
    deployment_id: &DeploymentId,
) -> i32
where
    R: AgreementRegistry,
{
    match registry
        .count_accepted_agreements_by_deployment(deployment_id)
        .await
    {
        Ok(count) => i32::try_from(count).unwrap_or(i32::MAX),
        Err(err) => {
            tracing::warn!(
                error = %err,
                deployment_id = %deployment_id,
                "failed to count remaining accepted agreements for terminated event; \
                 emitting -1 (unknown)"
            );
            -1
        }
    }
}

/// The `event` tag on the error logged for a stored row this release can't read. Whatever needs the
/// row waits for it or skips it until a release that can read it runs, so an operator must act.
const UNREADABLE_ROW_EVENT: &str = "stored_row_unreadable";

/// Converts rows read together by id, listing apart, with an alert, any this release can't read.
fn read_batch<R, T>(
    rows: impl IntoIterator<Item = (IndexingAgreementId, R)>,
) -> (
    std::collections::HashMap<IndexingAgreementId, T>,
    std::collections::HashSet<IndexingAgreementId>,
)
where
    T: TryFrom<R, Error = anyhow::Error>,
{
    let mut found = std::collections::HashMap::new();
    let mut unreadable = std::collections::HashSet::new();
    for (id, row) in rows {
        match T::try_from(row) {
            Ok(item) => {
                found.insert(id, item);
            }
            Err(err) => {
                tracing::error!(
                    event = UNREADABLE_ROW_EVENT,
                    error = %err,
                    agreement_id = %id,
                    "An agreement this release can't read is held back until a release that can \
                     read it runs"
                );
                unreadable.insert(id);
            }
        }
    }
    (found, unreadable)
}

/// Converts a row read by its id, the one `describe` names. A row this release can't read is an
/// [`Error::Unreadable`], not a missing row, since callers treat a missing row as gone for good.
fn read_by_id<R, T>(row: Option<R>, describe: impl FnOnce() -> String) -> Result<Option<T>>
where
    T: TryFrom<R, Error = anyhow::Error>,
{
    row.map(|row| {
        T::try_from(row).map_err(|err| {
            let err = err.context(describe());
            tracing::error!(
                event = UNREADABLE_ROW_EVENT,
                error = %format_args!("{err:#}"),
                "A stored row can't be read by this release; what needs it waits for a release \
                 that can"
            );
            Error::Unreadable(err)
        })
    })
    .transpose()
}

/// Filter and log conversion errors instead of silently dropping them: use as
/// `.filter_map(filter_map_with_logging)` so failed conversions leave an error tagged for alerting.
fn filter_map_with_logging<T, E: std::fmt::Display>(
    result: std::result::Result<T, E>,
) -> Option<T> {
    match result {
        Ok(value) => Some(value),
        Err(e) => {
            tracing::error!(
                event = UNREADABLE_ROW_EVENT,
                error = %e,
                "Skipping a stored row this release can't read"
            );
            None
        }
    }
}

/// Warn when a write changed an agreement's end after its `terminated` event went out. The event
/// goes out again with the new end, but consumers dedupe on the agreement id and event type, so
/// they may drop it and keep the first end they saw.
fn warn_if_end_corrected(
    agreement_id: &IndexingAgreementId,
    correction: Option<dipper_pgregistry::EndCorrection>,
) {
    let Some(dipper_pgregistry::EndCorrection { old, new }) = correction else {
        return;
    };
    tracing::warn!(
        event = "agreement_end_corrected_after_announcement",
        %agreement_id,
        old_canceled_at = ?old.canceled_at,
        old_canceled_by = ?old.canceled_by,
        old_canceled_tx = ?old.canceled_tx,
        new_canceled_at = ?new.canceled_at,
        new_canceled_by = ?new.canceled_by,
        new_canceled_tx = ?new.canceled_tx,
        "An agreement's end changed after its terminated event went out; the event goes out \
         again, but consumers may drop it as a repeat"
    );
}

/// A service for interacting with the registry, including registering new
/// indexing requests and indexing agreements.
#[derive(Clone)]
pub struct RegistryProvider {
    inner: PgRegistry,
}

impl RegistryProvider {
    /// Creates a new registry service.
    pub fn new(db: Pool<Postgres>) -> Self {
        Self {
            inner: PgRegistry::new(db),
        }
    }
}

#[async_trait]
impl RequestOrderRegistry for RegistryProvider {
    async fn accept_request_signed_at(
        &self,
        requested_by: Address,
        deployment_id: DeploymentId,
        deployment_chain_id: ChainId,
        signed_at: u64,
    ) -> RegistryResult<bool> {
        let signed_at = i64::try_from(signed_at).map_err(|_| Error::TooLarge {
            field: "signed_at",
            value: usize::try_from(signed_at).unwrap_or(usize::MAX),
        })?;
        Ok(self
            .inner
            .accept_request_signed_at(requested_by, deployment_id, deployment_chain_id, signed_at)
            .await?)
    }
}

#[async_trait]
impl IndexingRequestRegistry for RegistryProvider {
    async fn set_indexing_target_candidates(
        &self,
        requested_by: Address,
        deployment_id: DeploymentId,
        deployment_chain_id: ChainId,
        num_candidates: usize,
    ) -> RegistryResult<crate::registry::indexing_request::SetTargetOutcome> {
        let num_candidates = i32::try_from(num_candidates).map_err(|_| Error::TooLarge {
            field: "num_candidates",
            value: num_candidates,
        })?;
        self.inner
            .set_indexing_target_candidates(
                requested_by,
                deployment_id,
                deployment_chain_id,
                num_candidates,
            )
            .await
            .map_err(Into::into)
            .map(Into::into)
    }

    async fn get_indexing_requests_page(
        &self,
        after: Option<IndexingRequestId>,
        status: Option<IndexingRequestStatus>,
        limit: u32,
    ) -> RegistryResult<RequestsPage> {
        let page = indexing_request::read_page(limit, |rows| {
            self.inner
                .get_indexing_requests_page(after, status.map(Into::into), rows)
        })
        .await?;
        Ok(page)
    }

    async fn get_indexing_request_by_id(
        &self,
        id: &IndexingRequestId,
    ) -> RegistryResult<Option<IndexingRequest>> {
        read_by_id(self.inner.get_indexing_request_by_id(id).await?, || {
            format!("indexing request {id}")
        })
    }

    async fn get_indexing_requests_by_deployment_id(
        &self,
        deployment_id: &DeploymentId,
    ) -> RegistryResult<Vec<IndexingRequest>> {
        Ok(self
            .inner
            .get_indexing_requests_by_deployment_id(deployment_id)
            .await?
            .into_iter()
            .map(IndexingRequest::try_from)
            .filter_map(filter_map_with_logging)
            .collect())
    }

    async fn get_open_indexing_requests_for_reassessment(
        &self,
        min_age_seconds: i64,
        batch_size: i64,
    ) -> RegistryResult<Vec<IndexingRequest>> {
        Ok(self
            .inner
            .get_open_indexing_requests_for_reassessment(min_age_seconds, batch_size)
            .await?
            .into_iter()
            .map(IndexingRequest::try_from)
            .filter_map(filter_map_with_logging)
            .collect())
    }

    async fn get_short_requests_on_deployments_with_ended_agreements(
        &self,
        since_seconds: i64,
        batch_size: i64,
    ) -> RegistryResult<Vec<IndexingRequest>> {
        Ok(self
            .inner
            .get_short_requests_on_deployments_with_ended_agreements(since_seconds, batch_size)
            .await?
            .into_iter()
            .map(IndexingRequest::try_from)
            .filter_map(filter_map_with_logging)
            .collect())
    }

    async fn get_short_open_indexing_requests(
        &self,
        batch_size: i64,
    ) -> RegistryResult<Vec<IndexingRequest>> {
        Ok(self
            .inner
            .get_short_open_indexing_requests(batch_size)
            .await?
            .into_iter()
            .map(IndexingRequest::try_from)
            .filter_map(filter_map_with_logging)
            .collect())
    }

    async fn set_indexing_request_shortfall_active(
        &self,
        id: &IndexingRequestId,
        active: bool,
    ) -> RegistryResult<bool> {
        Ok(self
            .inner
            .set_indexing_request_shortfall_active(id, active)
            .await?)
    }
}

#[async_trait]
impl AgreementRegistry for RegistryProvider {
    async fn get_indexing_agreement_by_id(
        &self,
        id: &IndexingAgreementId,
    ) -> RegistryResult<Option<IndexingAgreement>> {
        read_by_id(self.inner.get_indexing_agreement_by_id(id).await?, || {
            format!("indexing agreement {id}")
        })
    }

    async fn get_indexing_agreements_by_ids(
        &self,
        ids: &[IndexingAgreementId],
    ) -> RegistryResult<AgreementsById> {
        let raw = self.inner.get_indexing_agreements_by_ids(ids).await?;
        let (found, unreadable) = read_batch(raw);
        Ok(AgreementsById { found, unreadable })
    }

    async fn get_indexing_agreements_by_deployment_id(
        &self,
        deployment_id: &DeploymentId,
    ) -> RegistryResult<Vec<IndexingAgreement>> {
        Ok(self
            .inner
            .get_indexing_agreements_by_deployment_id(deployment_id)
            .await?
            .into_iter()
            .map(IndexingAgreement::try_from)
            .filter_map(filter_map_with_logging)
            .collect())
    }

    async fn get_indexing_agreements_by_indexer_id(
        &self,
        indexer_id: &IndexerId,
    ) -> RegistryResult<Vec<IndexingAgreement>> {
        Ok(self
            .inner
            .get_indexing_agreements_by_indexer_id(indexer_id)
            .await?
            .into_iter()
            .map(IndexingAgreement::try_from)
            .filter_map(filter_map_with_logging)
            .collect())
    }

    async fn get_pending_agreement_indexers_by_deployment(
        &self,
        indexer_ids: &[IndexerId],
    ) -> RegistryResult<std::collections::HashMap<DeploymentId, Vec<IndexerId>>> {
        Ok(self
            .inner
            .get_pending_agreement_indexers_by_deployment(indexer_ids)
            .await?)
    }

    async fn get_declined_indexers_by_deployment(
        &self,
        default_lookback_days: i32,
        price_lookback_days: i32,
        transient_lookback_minutes: i32,
        uncertain_lookback_days: i32,
    ) -> RegistryResult<std::collections::HashMap<DeploymentId, Vec<IndexerId>>> {
        Ok(self
            .inner
            .get_declined_indexers_by_deployment(
                default_lookback_days,
                price_lookback_days,
                transient_lookback_minutes,
                uncertain_lookback_days,
            )
            .await?)
    }

    async fn get_unresponsive_indexers(
        &self,
        lookback_days: i32,
        chain_id: ChainId,
    ) -> RegistryResult<Vec<IndexerId>> {
        Ok(self
            .inner
            .get_unresponsive_indexers(lookback_days, chain_id)
            .await?)
    }

    async fn get_indexers_to_withhold_offers_from(
        &self,
        test_interval_minutes: i32,
    ) -> RegistryResult<WithheldIndexers> {
        let withheld = self
            .inner
            .get_indexers_to_withhold_offers_from(test_interval_minutes)
            .await?;
        Ok(WithheldIndexers {
            indexers: withheld.indexers,
            // A count is never negative; were it, the most offered keeps anyone being held back.
            offered: usize::try_from(withheld.offered).unwrap_or(usize::MAX),
        })
    }

    async fn get_indexers_benched_for_not_trusting_dipper(&self) -> RegistryResult<Vec<IndexerId>> {
        Ok(self
            .inner
            .get_indexers_benched_for_not_trusting_dipper()
            .await?)
    }

    async fn get_indexers_benched_for_being_busy(&self) -> RegistryResult<Vec<IndexerId>> {
        Ok(self.inner.get_indexers_benched_for_being_busy().await?)
    }

    async fn get_indexing_agreements_by_indexing_request_id(
        &self,
        request_id: &IndexingRequestId,
    ) -> RegistryResult<Vec<IndexingAgreement>> {
        Ok(self
            .inner
            .get_indexing_agreements_by_indexing_request_id(request_id)
            .await?
            .into_iter()
            .map(IndexingAgreement::try_from)
            .filter_map(filter_map_with_logging)
            .collect())
    }
    async fn get_active_indexing_agreements_by_indexing_request_id(
        &self,
        request_id: &IndexingRequestId,
    ) -> RegistryResult<Vec<IndexingAgreement>> {
        Ok(self
            .inner
            .get_active_indexing_agreements_by_indexing_request_id(request_id)
            .await?
            .into_iter()
            .map(IndexingAgreement::try_from)
            .filter_map(filter_map_with_logging)
            .collect())
    }
    async fn count_accepted_agreements_by_deployment(
        &self,
        deployment_id: &DeploymentId,
    ) -> RegistryResult<i64> {
        self.inner
            .count_accepted_agreements_by_deployment(deployment_id)
            .await
            .map_err(Into::into)
    }
    async fn register_new_indexing_agreement(
        &self,
        params: NewAgreementParams,
    ) -> RegistryResult<IndexingAgreementId> {
        self.inner
            .register_new_indexing_agreement(params.into())
            .await
            .map_err(Into::into)
    }

    async fn register_agreement_with_pending_cancellation(
        &self,
        params: NewAgreementParams,
        old_agreement_id: IndexingAgreementId,
    ) -> RegistryResult<IndexingAgreementId> {
        self.inner
            .register_agreement_with_pending_cancellation(params.into(), old_agreement_id)
            .await
            .map_err(Into::into)
    }

    async fn mark_indexing_agreement_as_unresponsive(
        &self,
        id: &IndexingAgreementId,
    ) -> RegistryResult<()> {
        self.inner
            .mark_indexing_agreement_as_unresponsive(id)
            .await
            .map_err(Into::into)
    }

    async fn update_offer_tx_hash(
        &self,
        id: &IndexingAgreementId,
        tx_hash: &[u8; 32],
    ) -> RegistryResult<()> {
        self.inner
            .update_offer_tx_hash(id, tx_hash)
            .await
            .map_err(Into::into)
    }

    async fn mark_indexing_agreement_as_canceled_by_requester(
        &self,
        id: &IndexingAgreementId,
    ) -> RegistryResult<()> {
        self.inner
            .mark_indexing_agreement_as_canceled_by_requester(id)
            .await
            .map_err(Into::into)
    }

    async fn mark_indexing_agreement_as_abandoned_by_indexer(
        &self,
        id: &IndexingAgreementId,
    ) -> RegistryResult<()> {
        self.inner
            .mark_indexing_agreement_as_abandoned_by_indexer(id)
            .await
            .map_err(Into::into)
    }

    async fn mark_indexing_agreement_as_cancelling(
        &self,
        id: &IndexingAgreementId,
    ) -> RegistryResult<()> {
        self.inner
            .mark_indexing_agreement_as_cancelling(id)
            .await
            .map_err(Into::into)
    }

    async fn mark_indexing_agreement_as_abandoning(
        &self,
        id: &IndexingAgreementId,
    ) -> RegistryResult<()> {
        self.inner
            .mark_indexing_agreement_as_abandoning(id)
            .await
            .map_err(Into::into)
    }

    async fn reopen_indexing_agreement_cancel(
        &self,
        id: &IndexingAgreementId,
        seen_live: bool,
    ) -> RegistryResult<()> {
        let correction = self
            .inner
            .reopen_indexing_agreement_cancel(id, seen_live)
            .await?;
        warn_if_end_corrected(id, correction);
        Ok(())
    }

    async fn get_cancelling_agreements(
        &self,
        batch_size: i64,
        max_attempts: u32,
        min_age_minutes: i32,
    ) -> RegistryResult<Vec<CancellingAgreement>> {
        Ok(self
            .inner
            .get_cancelling_agreements(batch_size, max_attempts, min_age_minutes)
            .await?
            .into_iter()
            .map(CancellingAgreement::try_from)
            .filter_map(filter_map_with_logging)
            .collect())
    }

    async fn record_cancel_check(
        &self,
        id: &IndexingAgreementId,
        failed_attempts: u32,
        ended: Option<bool>,
    ) -> RegistryResult<u32> {
        self.inner
            .record_cancel_check(id, failed_attempts, ended)
            .await
            .map_err(Into::into)
    }

    async fn apply_reconciliation(
        &self,
        id: &IndexingAgreementId,
        apply_accept: bool,
        cancel: Option<agreement::CancelKind>,
    ) -> RegistryResult<agreement::ReconciliationOutcome> {
        let pg_cancel = cancel.map(|k| match k {
            agreement::CancelKind::ByRequester => dipper_pgregistry::CancelKind::ByRequester,
            agreement::CancelKind::ByIndexer => dipper_pgregistry::CancelKind::ByIndexer,
        });
        let outcome = self
            .inner
            .apply_reconciliation(id, apply_accept, pg_cancel)
            .await?;
        Ok(agreement::ReconciliationOutcome {
            did_accept: outcome.did_accept,
            did_cancel: outcome.did_cancel,
        })
    }

    async fn apply_reconciliation_batch(
        &self,
        items: &[agreement::ReconciliationItem],
    ) -> RegistryResult<
        std::collections::HashMap<IndexingAgreementId, agreement::ReconciliationOutcome>,
    > {
        let pg_items: Vec<dipper_pgregistry::ReconciliationItem> = items
            .iter()
            .map(|item| dipper_pgregistry::ReconciliationItem {
                agreement_id: item.agreement_id,
                apply_accept: item.apply_accept,
                cancel: item.cancel.map(|k| match k {
                    agreement::CancelKind::ByRequester => {
                        dipper_pgregistry::CancelKind::ByRequester
                    }
                    agreement::CancelKind::ByIndexer => dipper_pgregistry::CancelKind::ByIndexer,
                }),
                audit: dipper_pgregistry::ReconciliationAudit {
                    accepted_at: item.audit.accepted_at,
                    accepted_tx: item.audit.accepted_tx.clone(),
                    canceled_at: item.audit.canceled_at,
                    canceled_by: item.audit.canceled_by.clone(),
                    canceled_tx: item.audit.canceled_tx.clone(),
                },
            })
            .collect();
        let outcomes = self.inner.apply_reconciliation_batch(&pg_items).await?;
        Ok(outcomes
            .into_iter()
            .map(|(id, o)| {
                (
                    id,
                    agreement::ReconciliationOutcome {
                        did_accept: o.did_accept,
                        did_cancel: o.did_cancel,
                    },
                )
            })
            .collect())
    }

    async fn get_agreements_pending_terminated_emission(
        &self,
        limit: i64,
    ) -> RegistryResult<Vec<agreement::PendingTerminatedEvent>> {
        Ok(self
            .inner
            .get_agreements_pending_terminated_emission(limit)
            .await?
            .into_iter()
            .map(|p| agreement::PendingTerminatedEvent {
                agreement_id: p.agreement_id,
                indexer_id: p.indexer_id,
                deployment_id: p.deployment_id,
                protocol_network: p.protocol_network,
                canceled_at: p.canceled_at,
                canceled_by: p.canceled_by,
                canceled_tx: p.canceled_tx,
                updated_at: p.updated_at,
            })
            .collect())
    }

    async fn mark_terminated_event_emitted(
        &self,
        agreement_id: &IndexingAgreementId,
    ) -> RegistryResult<()> {
        self.inner
            .mark_terminated_event_emitted(agreement_id)
            .await?;
        Ok(())
    }

    async fn get_agreements_pending_accepted_emission(
        &self,
        limit: i64,
    ) -> RegistryResult<Vec<agreement::PendingAcceptedEvent>> {
        Ok(self
            .inner
            .get_agreements_pending_accepted_emission(limit)
            .await?
            .into_iter()
            .map(|p| agreement::PendingAcceptedEvent {
                agreement_id: p.agreement_id,
                indexer_id: p.indexer_id,
                deployment_id: p.deployment_id,
                protocol_network: p.protocol_network,
                accepted_at: p.accepted_at,
                accepted_tx: p.accepted_tx,
                ends_at: p.ends_at,
                payer: p.payer,
            })
            .collect())
    }

    async fn mark_accepted_event_emitted(
        &self,
        agreement_id: &IndexingAgreementId,
    ) -> RegistryResult<()> {
        self.inner.mark_accepted_event_emitted(agreement_id).await?;
        Ok(())
    }

    async fn get_agreements_pending_expired_emission(
        &self,
        limit: i64,
    ) -> RegistryResult<Vec<agreement::PendingExpiredEvent>> {
        Ok(self
            .inner
            .get_agreements_pending_expired_emission(limit)
            .await?
            .into_iter()
            .map(|p| agreement::PendingExpiredEvent {
                agreement_id: p.agreement_id,
                indexer_id: p.indexer_id,
                deployment_id: p.deployment_id,
                protocol_network: p.protocol_network,
                request_proposed_at: p.request_proposed_at,
                request_expired_at: p.request_expired_at,
            })
            .collect())
    }

    async fn mark_expired_event_emitted(
        &self,
        agreement_id: &IndexingAgreementId,
    ) -> RegistryResult<()> {
        self.inner.mark_expired_event_emitted(agreement_id).await?;
        Ok(())
    }

    async fn record_accepted_audit(
        &self,
        agreement_id: &IndexingAgreementId,
        accepted_at: u64,
        accepted_tx: &str,
    ) -> RegistryResult<()> {
        self.inner
            .record_accepted_audit(agreement_id, accepted_at, accepted_tx)
            .await?;
        Ok(())
    }

    async fn record_cancel_audit(
        &self,
        agreement_id: &IndexingAgreementId,
        canceled_at: u64,
        canceled_by: &str,
        canceled_tx: Option<&str>,
    ) -> RegistryResult<()> {
        let correction = self
            .inner
            .record_cancel_audit(agreement_id, canceled_at, canceled_by, canceled_tx)
            .await?;
        warn_if_end_corrected(agreement_id, correction);
        Ok(())
    }

    async fn record_accept_and_cancel_audit(
        &self,
        agreement_id: &IndexingAgreementId,
        accepted_at: u64,
        accepted_tx: &str,
        canceled_at: u64,
        canceled_by: &str,
        canceled_tx: Option<&str>,
    ) -> RegistryResult<()> {
        let correction = self
            .inner
            .record_accept_and_cancel_audit(
                agreement_id,
                accepted_at,
                accepted_tx,
                canceled_at,
                canceled_by,
                canceled_tx,
            )
            .await?;
        warn_if_end_corrected(agreement_id, correction);
        Ok(())
    }

    async fn get_expired_created_agreements(
        &self,
        batch_size: i64,
        chain_timestamp: u64,
    ) -> RegistryResult<Vec<IndexingAgreement>> {
        Ok(self
            .inner
            .get_expired_created_agreements(batch_size, chain_timestamp)
            .await?
            .into_iter()
            .map(IndexingAgreement::try_from)
            .filter_map(filter_map_with_logging)
            .collect())
    }

    async fn mark_indexing_agreement_as_expired(
        &self,
        id: &IndexingAgreementId,
    ) -> RegistryResult<()> {
        self.inner
            .mark_indexing_agreement_as_expired(id)
            .await
            .map_err(Into::into)
    }

    async fn mark_indexing_agreement_as_rejected(
        &self,
        id: &IndexingAgreementId,
        rejection_reason: Option<&str>,
    ) -> RegistryResult<()> {
        self.inner
            .mark_indexing_agreement_as_rejected(id, rejection_reason)
            .await
            .map_err(Into::into)
    }

    async fn get_accepted_on_chain_agreements(
        &self,
        batch_size: i64,
    ) -> RegistryResult<Vec<IndexingAgreement>> {
        Ok(self
            .inner
            .get_accepted_on_chain_agreements(batch_size)
            .await?
            .into_iter()
            .map(IndexingAgreement::try_from)
            .filter_map(filter_map_with_logging)
            .collect())
    }

    async fn get_agreements_pending_chain_cancel(
        &self,
        batch_size: i64,
    ) -> RegistryResult<Vec<IndexingAgreement>> {
        Ok(self
            .inner
            .get_agreements_pending_chain_cancel(batch_size)
            .await?
            .into_iter()
            .map(IndexingAgreement::try_from)
            .filter_map(filter_map_with_logging)
            .collect())
    }

    async fn get_ended_agreements_awaiting_replacement(
        &self,
        batch_size: i64,
    ) -> RegistryResult<Vec<IndexingAgreement>> {
        Ok(self
            .inner
            .get_ended_agreements_awaiting_replacement(batch_size)
            .await?
            .into_iter()
            .map(IndexingAgreement::try_from)
            .filter_map(filter_map_with_logging)
            .collect())
    }

    async fn mark_replacement_queued(&self, id: &IndexingAgreementId) -> RegistryResult<()> {
        self.inner
            .mark_replacement_queued(id)
            .await
            .map_err(Into::into)
    }

    async fn get_abandoned_indexers_holding_slots(
        &self,
        request_id: &IndexingRequestId,
    ) -> RegistryResult<Vec<IndexerId>> {
        self.inner
            .get_abandoned_indexers_holding_slots(request_id)
            .await
            .map_err(Into::into)
    }

    async fn update_agreement_sync_progress(
        &self,
        id: &IndexingAgreementId,
        block_height: u64,
        progress_at: time::OffsetDateTime,
    ) -> RegistryResult<()> {
        self.inner
            .update_agreement_sync_progress(id, block_height, progress_at)
            .await
            .map_err(Into::into)
    }

    async fn count_active_agreements_by_deployment(
        &self,
    ) -> RegistryResult<std::collections::HashMap<DeploymentId, usize>> {
        self.inner
            .count_active_agreements_by_deployment()
            .await
            .map_err(Into::into)
    }

    async fn count_created_agreements_by_indexer(
        &self,
    ) -> RegistryResult<(std::collections::HashMap<IndexerId, u64>, u64)> {
        self.inner
            .count_created_agreements_by_indexer()
            .await
            .map_err(Into::into)
    }

    async fn exists_active_agreements(&self) -> RegistryResult<bool> {
        self.inner
            .exists_active_agreements()
            .await
            .map_err(Into::into)
    }

    async fn get_agreement_fee_rates(&self) -> RegistryResult<Vec<AgreementFeeRate>> {
        self.inner
            .get_agreement_fee_rates()
            .await
            .map(|rows| {
                rows.into_iter()
                    .map(
                        |(
                            _agreement_id,
                            indexer_id,
                            deployment_id,
                            base_rate,
                            entity_rate,
                            cap,
                        )| {
                            AgreementFeeRate {
                                indexer_id,
                                deployment_id,
                                tokens_per_second: base_rate,
                                tokens_per_entity_per_second: entity_rate,
                                max_tokens_per_second: cap,
                            }
                        },
                    )
                    .collect()
            })
            .map_err(Into::into)
    }
}

#[async_trait]
impl IndexerDenylistRegistry for RegistryProvider {
    async fn get_indexer_denylist(&self) -> RegistryResult<Vec<IndexerId>> {
        self.inner.get_indexer_denylist().await.map_err(Into::into)
    }
}

#[async_trait]
impl DipsInfoRegistry for RegistryProvider {
    async fn get_indexers_with_accepted_agreements(&self) -> RegistryResult<Vec<IndexerId>> {
        self.inner
            .get_indexers_with_accepted_agreements()
            .await
            .map_err(Into::into)
    }

    async fn record_dips_info_checks(
        &self,
        missing: &[IndexerId],
        added: std::time::Duration,
    ) -> RegistryResult<DipsInfoChecks> {
        // The watcher adds at most 2 intervals, and its config keeps an interval to 1 day.
        let added_secs = i64::try_from(added.as_secs()).unwrap_or(i64::MAX);
        let checks = self
            .inner
            .record_dips_info_checks(missing, added_secs)
            .await?;
        let to_durations = |times: std::collections::HashMap<IndexerId, i64>| {
            times
                .into_iter()
                .map(|(id, secs)| {
                    (
                        id,
                        std::time::Duration::from_secs(secs.max(0).unsigned_abs()),
                    )
                })
                .collect()
        };
        Ok(DipsInfoChecks {
            missing: to_durations(checks.missing),
            cleared: to_durations(checks.cleared),
        })
    }

    async fn get_dips_info_blocks(&self) -> RegistryResult<Vec<IndexerId>> {
        self.inner.get_dips_info_blocks().await.map_err(Into::into)
    }

    async fn block_missing_dips_info(
        &self,
        indexer_ids: &[IndexerId],
        duration: std::time::Duration,
    ) -> RegistryResult<Vec<IndexerId>> {
        let for_secs = i64::try_from(duration.as_secs()).unwrap_or(i64::MAX);
        self.inner
            .block_missing_dips_info(indexer_ids, for_secs)
            .await
            .map_err(Into::into)
    }
}

#[async_trait]
impl PendingCancellationRegistry for RegistryProvider {
    async fn get_pending_cancellations_by_new_agreement(
        &self,
        new_agreement_id: IndexingAgreementId,
    ) -> RegistryResult<Vec<PendingCancellation>> {
        let rows = self
            .inner
            .get_pending_cancellations_by_new_agreement(new_agreement_id)
            .await?;
        Ok(rows
            .into_iter()
            .map(|old_agreement_id| PendingCancellation { old_agreement_id })
            .collect())
    }

    async fn delete_pending_cancellations_by_new_agreement(
        &self,
        new_agreement_id: IndexingAgreementId,
    ) -> RegistryResult<()> {
        self.inner
            .delete_pending_cancellations_by_new_agreement(new_agreement_id)
            .await
            .map_err(Into::into)
    }

    async fn delete_pending_cancellation(
        &self,
        new_agreement_id: IndexingAgreementId,
        old_agreement_id: IndexingAgreementId,
    ) -> RegistryResult<()> {
        self.inner
            .delete_pending_cancellation(new_agreement_id, old_agreement_id)
            .await
            .map_err(Into::into)
    }

    async fn list_executable_pending_cancellations(
        &self,
        limit: i64,
    ) -> RegistryResult<Vec<IndexingAgreementId>> {
        self.inner
            .list_executable_pending_cancellations(limit)
            .await
            .map_err(Into::into)
    }
}

#[async_trait]
impl SetAsideChangeRegistry for RegistryProvider {
    async fn record_set_aside_changes(&self, changes: &[SetAsideChange]) -> RegistryResult<()> {
        let pg_changes: Vec<dipper_pgregistry::SetAsideChange> = changes
            .iter()
            .map(|change| dipper_pgregistry::SetAsideChange {
                agreement_id: change.agreement_id,
                block: change.block,
            })
            .collect();
        self.inner
            .record_set_aside_changes(&pg_changes)
            .await
            .map_err(Into::into)
    }

    async fn get_set_aside_changes(&self) -> RegistryResult<Vec<SetAsideChange>> {
        let rows = self.inner.get_set_aside_changes().await?;
        Ok(rows
            .into_iter()
            .map(|row| SetAsideChange {
                agreement_id: row.agreement_id,
                block: row.block,
            })
            .collect())
    }

    async fn delete_set_aside_changes(
        &self,
        agreement_ids: &[IndexingAgreementId],
    ) -> RegistryResult<()> {
        self.inner
            .delete_set_aside_changes(agreement_ids)
            .await
            .map_err(Into::into)
    }
}

#[async_trait]
impl crate::network::service::chain_listener::ChainListenerStateRegistry for RegistryProvider {
    async fn get_chain_listener_state(
        &self,
        chain_id: u64,
    ) -> RegistryResult<Option<crate::network::service::chain_listener::ChainListenerState>> {
        Ok(self
            .inner
            .get_chain_listener_state(chain_id)
            .await?
            .map(
                |row| crate::network::service::chain_listener::ChainListenerState {
                    _chain_id: row.chain_id,
                    last_processed_block: row.last_processed_block,
                    last_processed_id: row.last_processed_id,
                    last_processed_block_timestamp: row.last_processed_block_timestamp,
                    last_seen_block_timestamp: row.last_seen_block_timestamp,
                },
            ))
    }

    async fn update_chain_listener_state(
        &self,
        chain_id: u64,
        cursor: &crate::network::service::chain_events::Cursor,
        last_processed_block_timestamp: Option<u64>,
        last_seen_block_timestamp: Option<u64>,
    ) -> RegistryResult<()> {
        self.inner
            .update_chain_listener_state(
                chain_id,
                cursor.block,
                cursor.id,
                last_processed_block_timestamp,
                last_seen_block_timestamp,
            )
            .await
            .map_err(Into::into)
    }
}

#[async_trait]
impl crate::network::service::indexing_request_consumer::KafkaConsumerOffsetRegistry
    for RegistryProvider
{
    async fn get_kafka_consumer_offset(
        &self,
        topic: &str,
        partition_id: i32,
    ) -> RegistryResult<Option<i64>> {
        self.inner
            .get_kafka_consumer_offset(topic, partition_id)
            .await
            .map_err(Into::into)
    }

    async fn set_kafka_consumer_offset(
        &self,
        topic: &str,
        partition_id: i32,
        next_offset: i64,
    ) -> RegistryResult<()> {
        self.inner
            .set_kafka_consumer_offset(topic, partition_id, next_offset)
            .await
            .map_err(Into::into)
    }
}

/// A request set aside by the Studio consumer, as the database stores it.
fn stored_set_aside_request(
    request: &crate::network::service::indexing_request_consumer::SetAsideRequest,
) -> RegistryResult<dipper_pgregistry::SetAsideRequest> {
    let num_candidates = i32::try_from(request.num_candidates).map_err(|_| Error::TooLarge {
        field: "num_candidates",
        value: request.num_candidates,
    })?;
    Ok(dipper_pgregistry::SetAsideRequest {
        requested_by: request.requested_by,
        deployment_id: request.deployment_id,
        deployment_chain_id: request.deployment_chain_id,
        num_candidates,
        topic: request.topic.clone(),
        partition_id: request.partition,
        record_offset: request.offset,
        event_id: request.event_id.clone(),
        reason: request.reason.clone(),
        attempts: i32::try_from(request.attempts).unwrap_or(i32::MAX),
        waited_secs: i64::try_from(request.waited.as_secs()).unwrap_or(i64::MAX),
    })
}

/// A request set aside by the Studio consumer, as read back from the database.
fn read_set_aside_request(
    row: dipper_pgregistry::SetAsideRequest,
) -> crate::network::service::indexing_request_consumer::SetAsideRequest {
    crate::network::service::indexing_request_consumer::SetAsideRequest {
        requested_by: row.requested_by,
        deployment_id: row.deployment_id,
        deployment_chain_id: row.deployment_chain_id,
        // The table lets none of these 3 be negative. A count that were would be refused when
        // applied as too large to store, where 0 would cancel the request.
        num_candidates: usize::try_from(row.num_candidates).unwrap_or(usize::MAX),
        topic: row.topic,
        partition: row.partition_id,
        offset: row.record_offset,
        event_id: row.event_id,
        reason: row.reason,
        attempts: u32::try_from(row.attempts).unwrap_or(u32::MAX),
        waited: std::time::Duration::from_secs(u64::try_from(row.waited_secs).unwrap_or(0)),
    }
}

/// A wait in whole seconds, as the database takes it.
fn whole_seconds(wait: std::time::Duration) -> i64 {
    i64::try_from(wait.as_secs()).unwrap_or(i64::MAX)
}

#[async_trait]
impl crate::network::service::indexing_request_consumer::SetAsideRequestRemoval
    for RegistryProvider
{
    async fn forget_set_aside_request(
        &self,
        requested_by: Address,
        deployment_id: DeploymentId,
        deployment_chain_id: ChainId,
    ) -> RegistryResult<bool> {
        self.inner
            .forget_set_aside_studio_request(requested_by, deployment_id, deployment_chain_id)
            .await
            .map_err(Into::into)
    }
}

#[async_trait]
impl crate::network::service::indexing_request_consumer::SetAsideRequestRegistry
    for RegistryProvider
{
    async fn set_aside_request(
        &self,
        request: &crate::network::service::indexing_request_consumer::SetAsideRequest,
        retry_in: std::time::Duration,
    ) -> RegistryResult<bool> {
        self.inner
            .set_aside_studio_request(&stored_set_aside_request(request)?, whole_seconds(retry_in))
            .await
            .map_err(Into::into)
    }

    async fn forget_set_aside_record(
        &self,
        request: &crate::network::service::indexing_request_consumer::SetAsideRequest,
    ) -> RegistryResult<bool> {
        self.inner
            .forget_set_aside_studio_record(&stored_set_aside_request(request)?)
            .await
            .map_err(Into::into)
    }

    async fn due_set_aside_requests(
        &self,
        topic: &str,
    ) -> RegistryResult<Vec<crate::network::service::indexing_request_consumer::SetAsideRequest>>
    {
        let rows = self.inner.get_due_set_aside_studio_requests(topic).await?;
        Ok(rows.into_iter().map(read_set_aside_request).collect())
    }

    async fn ready_set_aside_requests(
        &self,
        topic: &str,
        partition: i32,
    ) -> RegistryResult<Vec<crate::network::service::indexing_request_consumer::SetAsideRequest>>
    {
        let rows = self
            .inner
            .get_ready_set_aside_studio_requests(topic, partition)
            .await?;
        Ok(rows.into_iter().map(read_set_aside_request).collect())
    }

    async fn mark_set_aside_request_ready(
        &self,
        request: &crate::network::service::indexing_request_consumer::SetAsideRequest,
    ) -> RegistryResult<()> {
        self.inner
            .mark_set_aside_studio_request_ready(&stored_set_aside_request(request)?)
            .await
            .map_err(Into::into)
    }

    async fn retry_set_aside_request_later(
        &self,
        request: &crate::network::service::indexing_request_consumer::SetAsideRequest,
        reason: &str,
        retry_in: std::time::Duration,
    ) -> RegistryResult<()> {
        let request = stored_set_aside_request(request)?;
        self.inner
            .retry_set_aside_studio_request_later(&request, reason, whole_seconds(retry_in))
            .await
            .map_err(Into::into)
    }

    async fn claim_still_waiting_requests(
        &self,
        topic: &str,
        waiting: std::time::Duration,
    ) -> RegistryResult<Vec<crate::network::service::indexing_request_consumer::SetAsideRequest>>
    {
        let rows = self
            .inner
            .claim_still_waiting_studio_requests(topic, whole_seconds(waiting))
            .await?;
        Ok(rows.into_iter().map(read_set_aside_request).collect())
    }
}

#[async_trait]
impl crate::network::service::indexing_request_consumer::ConsumerLock for RegistryProvider {
    async fn consumer_lock_connection(
        &self,
        key: i64,
        name: &str,
        idle_timeout: std::time::Duration,
    ) -> RegistryResult<Box<dyn crate::network::service::indexing_request_consumer::LockConnection>>
    {
        let connection = self
            .inner
            .advisory_lock_connection(key, name, idle_timeout)
            .await?;
        Ok(Box::new(connection))
    }
}

#[async_trait]
impl crate::network::service::indexing_request_consumer::LockConnection
    for dipper_pgregistry::AdvisoryLockConnection
{
    fn idle_timeout_refused(&self) -> Option<&str> {
        dipper_pgregistry::AdvisoryLockConnection::idle_timeout_refused(self)
    }

    async fn try_lock(&mut self) -> RegistryResult<bool> {
        Ok(dipper_pgregistry::AdvisoryLockConnection::try_lock(self).await?)
    }

    async fn is_alive(&mut self) -> bool {
        match dipper_pgregistry::AdvisoryLockConnection::ping(self).await {
            Ok(()) => true,
            Err(error) => {
                // The caller only learns the lock is gone, so the reason is logged here.
                tracing::warn!(%error, "the consumer lock's connection did not answer");
                false
            }
        }
    }

    async fn close(self: Box<Self>) {
        // The lock goes with the connection either way; a failed goodbye only delays it until
        // the database notices the socket has closed.
        if let Err(error) = dipper_pgregistry::AdvisoryLockConnection::close(*self).await {
            tracing::debug!(%error, "the consumer lock's connection did not close cleanly");
        }
    }
}

#[cfg(test)]
mod tests {
    use dipper_core::ids::IndexingAgreementId;
    use dipper_pgregistry::{EndCorrection, RecordedEnd};

    use super::{
        IndexingRequest, IndexingRequestRegistry, RegistryProvider, read_batch, read_by_id,
        warn_if_end_corrected,
    };
    use crate::test_support::logged;

    /// A row with a status this release doesn't know, as after going back to an older release, is
    /// an error that names the row, not a row reported as missing.
    #[tokio::test]
    async fn a_row_that_cant_be_read_is_an_error_not_a_missing_row() {
        let id = dipper_core::ids::IndexingRequestId::from_bytes([7; 16]);
        let row = dipper_pgregistry::IndexingRequest {
            id,
            created_at: time::OffsetDateTime::UNIX_EPOCH,
            updated_at: time::OffsetDateTime::UNIX_EPOCH,
            status: dipper_pgregistry::IndexingRequestStatus::Unknown,
            requested_by: thegraph_core::alloy::primitives::Address::ZERO,
            deployment_id: thegraph_core::deployment_id!(
                "QmUzRg2HHMpbgf6Q4VHKNDbtBEJnyp5JWCh2gUX9AV6jXv"
            ),
            deployment_chain_id: 1,
            num_candidates: 1,
        };

        let mut result = None;
        let logs = logged(async {
            result = Some(read_by_id::<_, IndexingRequest>(Some(row), || {
                format!("indexing request {id}")
            }));
        })
        .await;

        assert!(
            logs.contains("ERROR") && logs.contains(r#"event="stored_row_unreadable""#),
            "{logs}"
        );
        match result.expect("ran") {
            Err(err @ crate::registry::Error::Unreadable(_)) => {
                assert!(err.to_string().contains(&id.to_string()), "{err}");
            }
            other => panic!("expected an unreadable row, got {other:?}"),
        }
    }

    /// A row read in a batch that this release can't read is listed apart, with an alert, so the
    /// caller can hold its work back rather than take the agreement for another payer's.
    #[tokio::test]
    async fn a_row_read_in_a_batch_that_cant_be_read_is_listed_apart() {
        struct Row(bool);
        #[derive(Debug)]
        struct Read;
        impl TryFrom<Row> for Read {
            type Error = anyhow::Error;
            fn try_from(row: Row) -> anyhow::Result<Self> {
                if row.0 {
                    Ok(Read)
                } else {
                    anyhow::bail!("an agreement status this release doesn't know")
                }
            }
        }
        let readable = IndexingAgreementId::from_bytes([1; 16]);
        let unreadable = IndexingAgreementId::from_bytes([2; 16]);

        let mut result = None;
        let logs = logged(async {
            result = Some(read_batch::<_, Read>([
                (readable, Row(true)),
                (unreadable, Row(false)),
            ]));
        })
        .await;

        let (found, listed_apart) = result.expect("ran");
        assert!(found.contains_key(&readable) && !found.contains_key(&unreadable));
        assert_eq!(listed_apart, std::collections::HashSet::from([unreadable]));
        assert!(logs.contains(r#"event="stored_row_unreadable""#), "{logs}");
    }

    /// A count the 32-bit column can't hold is refused before any query, never wrapped or
    /// saturated, so no live database is needed.
    #[tokio::test]
    async fn refuses_a_count_too_large_to_store() {
        let db = sqlx::postgres::PgPoolOptions::new()
            .connect_lazy("postgres://localhost/unused")
            .expect("a lazy pool never connects");
        let registry = RegistryProvider::new(db);

        let result = registry
            .set_indexing_target_candidates(
                thegraph_core::alloy::primitives::Address::ZERO,
                thegraph_core::deployment_id!("QmUzRg2HHMpbgf6Q4VHKNDbtBEJnyp5JWCh2gUX9AV6jXv"),
                1,
                2_147_483_648,
            )
            .await;

        assert!(
            matches!(
                result,
                Err(crate::registry::Error::TooLarge {
                    value: 2_147_483_648,
                    ..
                })
            ),
            "{result:?}"
        );
    }

    #[tokio::test]
    async fn warns_with_both_ends_when_an_announced_end_changes() {
        let id = IndexingAgreementId::from_bytes([0xaa; 16]);
        let correction = EndCorrection {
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
        };

        let logs = logged(async { warn_if_end_corrected(&id, Some(correction)) }).await;

        for expected in [
            "WARN",
            "event=\"agreement_end_corrected_after_announcement\"",
            &format!("agreement_id={id}"),
            "old_canceled_at=Some(9000)",
            "old_canceled_tx=None",
            "new_canceled_at=Some(5000)",
            "new_canceled_tx=Some(\"0xend\")",
            "consumers may drop it",
        ] {
            assert!(logs.contains(expected), "missing {expected} in {logs}");
        }
    }

    #[tokio::test]
    async fn stays_quiet_when_no_announced_end_changes() {
        let id = IndexingAgreementId::from_bytes([0xaa; 16]);

        let logs = logged(async { warn_if_end_corrected(&id, None) }).await;

        assert!(logs.is_empty(), "{logs}");
    }
}
