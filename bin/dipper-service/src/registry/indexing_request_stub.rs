//! Test-only stub for [`IndexingRequestRegistry`] so each test mock overrides
//! only the methods its test exercises instead of hand-writing the whole trait.

use async_trait::async_trait;
use dipper_core::ids::IndexingRequestId;
use thegraph_core::{
    DeploymentId,
    alloy::primitives::{Address, ChainId},
};

use super::{
    indexing_request::{
        IndexingRequest, IndexingRequestRegistry, RequestsPage, SetTargetOutcome, Status,
    },
    result::Result,
};

/// Panic-by-default twin of [`IndexingRequestRegistry`]. The blanket impl below
/// turns any implementor into a full registry, so a mock overrides just what it
/// needs; an unexpected call panics with the method name.
#[async_trait]
pub trait StubIndexingRequestRegistry: Send + Sync {
    async fn set_indexing_target_candidates(
        &self,
        _requested_by: Address,
        _deployment_id: DeploymentId,
        _deployment_chain_id: ChainId,
        _num_candidates: usize,
    ) -> Result<SetTargetOutcome> {
        unimplemented!("set_indexing_target_candidates")
    }

    async fn get_indexing_requests_page(
        &self,
        _after: Option<IndexingRequestId>,
        _status: Option<Status>,
        _limit: u32,
    ) -> Result<RequestsPage> {
        unimplemented!("get_indexing_requests_page")
    }

    async fn get_indexing_request_by_id(
        &self,
        _id: &IndexingRequestId,
    ) -> Result<Option<IndexingRequest>> {
        unimplemented!("get_indexing_request_by_id")
    }

    async fn get_indexing_requests_by_deployment_id(
        &self,
        _deployment_id: &DeploymentId,
    ) -> Result<Vec<IndexingRequest>> {
        unimplemented!("get_indexing_requests_by_deployment_id")
    }

    async fn get_open_indexing_requests_for_reassessment(
        &self,
        _min_age_seconds: i64,
        _batch_size: i64,
    ) -> Result<Vec<IndexingRequest>> {
        unimplemented!("get_open_indexing_requests_for_reassessment")
    }

    async fn get_short_requests_on_deployments_with_ended_agreements(
        &self,
        _since_seconds: i64,
        _batch_size: i64,
    ) -> Result<Vec<IndexingRequest>> {
        unimplemented!("get_short_requests_on_deployments_with_ended_agreements")
    }

    async fn get_short_open_indexing_requests(
        &self,
        _batch_size: i64,
    ) -> Result<Vec<IndexingRequest>> {
        unimplemented!("get_short_open_indexing_requests")
    }

    async fn set_indexing_request_shortfall_active(
        &self,
        _id: &IndexingRequestId,
        _active: bool,
    ) -> Result<bool> {
        unimplemented!("set_indexing_request_shortfall_active")
    }
}

// Every stub is a full IndexingRequestRegistry: each method delegates to the
// stub trait, whose defaults panic unless the mock overrides them.
#[async_trait]
impl<T: StubIndexingRequestRegistry> IndexingRequestRegistry for T {
    async fn set_indexing_target_candidates(
        &self,
        requested_by: Address,
        deployment_id: DeploymentId,
        deployment_chain_id: ChainId,
        num_candidates: usize,
    ) -> Result<SetTargetOutcome> {
        StubIndexingRequestRegistry::set_indexing_target_candidates(
            self,
            requested_by,
            deployment_id,
            deployment_chain_id,
            num_candidates,
        )
        .await
    }

    async fn get_indexing_requests_page(
        &self,
        after: Option<IndexingRequestId>,
        status: Option<Status>,
        limit: u32,
    ) -> Result<RequestsPage> {
        StubIndexingRequestRegistry::get_indexing_requests_page(self, after, status, limit).await
    }

    async fn get_indexing_request_by_id(
        &self,
        id: &IndexingRequestId,
    ) -> Result<Option<IndexingRequest>> {
        StubIndexingRequestRegistry::get_indexing_request_by_id(self, id).await
    }

    async fn get_indexing_requests_by_deployment_id(
        &self,
        deployment_id: &DeploymentId,
    ) -> Result<Vec<IndexingRequest>> {
        StubIndexingRequestRegistry::get_indexing_requests_by_deployment_id(self, deployment_id)
            .await
    }

    async fn get_open_indexing_requests_for_reassessment(
        &self,
        min_age_seconds: i64,
        batch_size: i64,
    ) -> Result<Vec<IndexingRequest>> {
        StubIndexingRequestRegistry::get_open_indexing_requests_for_reassessment(
            self,
            min_age_seconds,
            batch_size,
        )
        .await
    }

    async fn get_short_requests_on_deployments_with_ended_agreements(
        &self,
        since_seconds: i64,
        batch_size: i64,
    ) -> Result<Vec<IndexingRequest>> {
        StubIndexingRequestRegistry::get_short_requests_on_deployments_with_ended_agreements(
            self,
            since_seconds,
            batch_size,
        )
        .await
    }

    async fn get_short_open_indexing_requests(
        &self,
        batch_size: i64,
    ) -> Result<Vec<IndexingRequest>> {
        StubIndexingRequestRegistry::get_short_open_indexing_requests(self, batch_size).await
    }

    async fn set_indexing_request_shortfall_active(
        &self,
        id: &IndexingRequestId,
        active: bool,
    ) -> Result<bool> {
        StubIndexingRequestRegistry::set_indexing_request_shortfall_active(self, id, active).await
    }
}
