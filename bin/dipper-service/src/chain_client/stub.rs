//! Test-only stub for [`ChainClient`] so each test mock overrides only the
//! methods its test exercises instead of hand-writing the whole trait.

use async_trait::async_trait;
use dipper_rpc::indexer::indexer_client::sol::RecurringCollectionAgreement;
use thegraph_core::alloy::primitives::{Address, B256};

use super::{AgreementOnChain, ChainClient, ChainClientError};

/// Panic-by-default twin of [`ChainClient`]. The blanket impl below turns any
/// implementor into a full chain client, so a mock overrides just what it needs;
/// an unexpected call panics with the method name.
#[async_trait]
pub trait StubChainClient: Send + Sync {
    async fn offer_via_manager(
        &self,
        _rca: &RecurringCollectionAgreement,
    ) -> Result<Option<B256>, ChainClientError> {
        unimplemented!("offer_via_manager")
    }

    async fn cancel_via_manager(
        &self,
        _collector: Address,
        _agreement_id: &[u8; 16],
        _version_hash: B256,
        _options: u16,
    ) -> Result<Option<B256>, ChainClientError> {
        unimplemented!("cancel_via_manager")
    }

    async fn reconcile_provider(
        &self,
        _collector: Address,
        _provider: Address,
    ) -> Result<Option<B256>, ChainClientError> {
        unimplemented!("reconcile_provider")
    }

    async fn reconcile_agreement(
        &self,
        _collector: Address,
        _agreement_id: &[u8; 16],
    ) -> Result<Option<B256>, ChainClientError> {
        unimplemented!("reconcile_agreement")
    }

    async fn agreement_on_chain(
        &self,
        _agreement_id: &[u8; 16],
    ) -> Result<AgreementOnChain, ChainClientError> {
        unimplemented!("agreement_on_chain")
    }

    async fn latest_block_timestamp(&self) -> Result<u64, ChainClientError> {
        unimplemented!("latest_block_timestamp")
    }
}

// Every stub is a full ChainClient: each method delegates to the stub trait,
// whose defaults panic unless the mock overrides them.
#[async_trait]
impl<T: StubChainClient> ChainClient for T {
    async fn offer_via_manager(
        &self,
        rca: &RecurringCollectionAgreement,
    ) -> Result<Option<B256>, ChainClientError> {
        StubChainClient::offer_via_manager(self, rca).await
    }

    async fn cancel_via_manager(
        &self,
        collector: Address,
        agreement_id: &[u8; 16],
        version_hash: B256,
        options: u16,
    ) -> Result<Option<B256>, ChainClientError> {
        StubChainClient::cancel_via_manager(self, collector, agreement_id, version_hash, options)
            .await
    }

    async fn reconcile_provider(
        &self,
        collector: Address,
        provider: Address,
    ) -> Result<Option<B256>, ChainClientError> {
        StubChainClient::reconcile_provider(self, collector, provider).await
    }

    async fn reconcile_agreement(
        &self,
        collector: Address,
        agreement_id: &[u8; 16],
    ) -> Result<Option<B256>, ChainClientError> {
        StubChainClient::reconcile_agreement(self, collector, agreement_id).await
    }

    async fn agreement_on_chain(
        &self,
        agreement_id: &[u8; 16],
    ) -> Result<AgreementOnChain, ChainClientError> {
        StubChainClient::agreement_on_chain(self, agreement_id).await
    }

    async fn latest_block_timestamp(&self) -> Result<u64, ChainClientError> {
        StubChainClient::latest_block_timestamp(self).await
    }
}
