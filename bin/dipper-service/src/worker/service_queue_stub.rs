//! Test-only stub for [`WorkerQueue`] so each test mock overrides only the
//! methods its test exercises instead of hand-writing the whole trait.

use std::collections::HashSet;

use async_trait::async_trait;
use dipper_core::ids::{IndexingAgreementId, IndexingRequestId};
use thegraph_core::{DeploymentId, alloy::primitives::ChainId};
use url::Url;

use super::{
    handlers::ChainAccept,
    queue::{JobId, JobPriority},
    service_queue::WorkerQueue,
};

/// Panic-by-default twin of [`WorkerQueue`]. The blanket impl below turns any
/// implementor into a full queue, so a mock overrides just what it needs; an
/// unexpected call panics with the method name.
#[async_trait]
pub trait StubWorkerQueue: Send + Sync {
    async fn send_indexing_agreement_proposal(
        &self,
        _candidate_url: Url,
        _agreement_id: IndexingAgreementId,
        _indexing_request_id: IndexingRequestId,
        _deployment_id: DeploymentId,
        _deployment_chain_id: ChainId,
        _priority: JobPriority,
    ) -> anyhow::Result<JobId> {
        unimplemented!("send_indexing_agreement_proposal")
    }

    async fn reassess_indexing_request(
        &self,
        _indexing_request_id: IndexingRequestId,
        _deployment_id: DeploymentId,
        _deployment_chain_id: ChainId,
        _num_candidates: usize,
        _priority: JobPriority,
    ) -> anyhow::Result<JobId> {
        unimplemented!("reassess_indexing_request")
    }

    async fn queued_reassessments(&self) -> anyhow::Result<HashSet<IndexingRequestId>> {
        unimplemented!("queued_reassessments")
    }

    async fn cancel_rejected_agreement_on_chain(
        &self,
        _agreement_id: IndexingAgreementId,
        _accept: Option<ChainAccept>,
        _priority: JobPriority,
    ) -> anyhow::Result<JobId> {
        unimplemented!("cancel_rejected_agreement_on_chain")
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
        unimplemented!("submit_offer")
    }
}

// Every stub is a full WorkerQueue: each method delegates to the stub trait,
// whose defaults panic unless the mock overrides them.
#[async_trait]
impl<T: StubWorkerQueue> WorkerQueue for T {
    async fn send_indexing_agreement_proposal(
        &self,
        candidate_url: Url,
        agreement_id: IndexingAgreementId,
        indexing_request_id: IndexingRequestId,
        deployment_id: DeploymentId,
        deployment_chain_id: ChainId,
        priority: JobPriority,
    ) -> anyhow::Result<JobId> {
        StubWorkerQueue::send_indexing_agreement_proposal(
            self,
            candidate_url,
            agreement_id,
            indexing_request_id,
            deployment_id,
            deployment_chain_id,
            priority,
        )
        .await
    }

    async fn reassess_indexing_request(
        &self,
        indexing_request_id: IndexingRequestId,
        deployment_id: DeploymentId,
        deployment_chain_id: ChainId,
        num_candidates: usize,
        priority: JobPriority,
    ) -> anyhow::Result<JobId> {
        StubWorkerQueue::reassess_indexing_request(
            self,
            indexing_request_id,
            deployment_id,
            deployment_chain_id,
            num_candidates,
            priority,
        )
        .await
    }

    async fn queued_reassessments(&self) -> anyhow::Result<HashSet<IndexingRequestId>> {
        StubWorkerQueue::queued_reassessments(self).await
    }

    async fn cancel_rejected_agreement_on_chain(
        &self,
        agreement_id: IndexingAgreementId,
        accept: Option<ChainAccept>,
        priority: JobPriority,
    ) -> anyhow::Result<JobId> {
        StubWorkerQueue::cancel_rejected_agreement_on_chain(self, agreement_id, accept, priority)
            .await
    }

    async fn submit_offer(
        &self,
        agreement_id: IndexingAgreementId,
        indexing_request_id: IndexingRequestId,
        indexer_url: Url,
        deployment_id: DeploymentId,
        deployment_chain_id: ChainId,
        priority: JobPriority,
    ) -> anyhow::Result<JobId> {
        StubWorkerQueue::submit_offer(
            self,
            agreement_id,
            indexing_request_id,
            indexer_url,
            deployment_id,
            deployment_chain_id,
            priority,
        )
        .await
    }
}
