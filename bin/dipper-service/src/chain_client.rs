//! Chain client for sending on-chain transactions
//!
//! This module provides the interface for interacting with the blockchain
//! to manage indexing agreements on-chain.
//!
//! ## Implementation
//!
//! The production implementation uses alloy for Ethereum interactions and
//! includes:
//! - RPC provider pool with automatic failover
//! - Exponential backoff retry logic
//! - Gas estimation with safety bounds
//! - Nonce management and error handling
//!
//! See [`AlloyChainClient`] for the production implementation.

mod abi;
mod client;
mod eip5267;
mod gas;
mod manager_role;
mod rpc_provider;
#[cfg(test)]
mod stub;

use std::sync::Arc;

pub(crate) use abi::decode_revert_reason;
use async_trait::async_trait;
pub use client::AlloyChainClient;
use dipper_rpc::indexer::indexer_client::sol::RecurringCollectionAgreement;
pub use eip5267::{fetch_rca_eip712_domain, refresh_rca_eip712_domain};
pub use manager_role::{agreement_manager_role, verify_signer_has_agreement_manager_role};
#[cfg(test)]
pub use stub::StubChainClient;
use thegraph_core::alloy::primitives::{Address, B256, Bytes, U256};

/// Asks, for each chain broadcast, whether this process may make it. Only dipper's writer may, so
/// a process another one has taken over from can't send a transaction the new writer doesn't
/// know of. See [`crate::writer::WriterGate`].
#[async_trait]
pub trait BroadcastGate: Send + Sync {
    /// Starts 1 broadcast's turn, which lasts until it is dropped. A takeover waits for it.
    async fn open(&self) -> anyhow::Result<Box<dyn BroadcastTurn>>;
}

/// 1 broadcast's turn, from [`BroadcastGate::open`].
#[async_trait]
pub trait BroadcastTurn: Send + Sync {
    /// Whether this process may still broadcast: asked before each attempt, so a broadcast stops
    /// at the first attempt after a takeover.
    async fn still_writer(&self) -> anyhow::Result<bool>;

    /// Ends the turn once the broadcast is over, so a takeover no longer waits for it.
    async fn end(self: Box<Self>);
}

/// Error type for chain client operations
#[derive(Debug, thiserror::Error)]
pub enum ChainClientError {
    /// Transaction failed to submit
    #[error("failed to submit transaction: {0}")]
    SubmitFailed(#[source] anyhow::Error),

    /// Configuration error
    #[error("configuration error: {0}")]
    ConfigError(String),

    /// The agreement has no 32-byte `terms_version_hash`, so it cannot be
    /// canceled via the RecurringAgreementManager. Permanent and per-agreement
    /// — distinct from a globally-disabled chain client; never retry or abandon.
    #[error("agreement {agreement_id} has no 32-byte terms_version_hash for manager cancel")]
    MissingTermsVersionHash { agreement_id: String },

    /// A manager-routed cancel tx mined, but a follow-up read shows the
    /// agreement is still active on-chain (stale/wrong hash, unknown id, or
    /// already-terminal made the cancel a silent no-op). Callers retry.
    #[error("manager cancel for agreement {agreement_id} mined but the agreement is still active")]
    CancelNotConfirmed { agreement_id: String },

    /// RPC error
    #[error("RPC error: {0}")]
    RpcError(#[source] anyhow::Error),

    /// Tx was accepted by the RPC (returned a hash) but no receipt appeared
    /// within the poll window.
    ///
    /// In practice the tx was evicted from the mempool — typically a same-sender
    /// tx claimed the nonce with a higher fee. Callers re-sync the nonce and
    /// resubmit; there is no idempotency guard, so a replay re-sends the call.
    #[error("tx {tx_hash} did not mine within the receipt-poll window")]
    TxDropped {
        tx_hash: B256,
        /// Whether any receipt check got an answer. When none did, an outage may have hidden a
        /// transaction that mined, rather than the chain not mining it.
        receipt_checked: bool,
    },

    /// Tx was mined but reverted on-chain (receipt status = 0).
    #[error("tx {tx_hash} reverted on-chain")]
    TxReverted { tx_hash: B256 },

    /// A contract call reverted with structured revert data during gas
    /// estimation (eth_estimateGas simulated the call and the EVM reverted
    /// before tx submission). The 4-byte selector and full revert payload
    /// are preserved so callers can decode the specific error variant and
    /// decide whether to treat it as fatal or as a known idempotent no-op.
    #[error("contract reverted with selector 0x{:02x}{:02x}{:02x}{:02x}", selector[0], selector[1], selector[2], selector[3])]
    ContractRevert { selector: [u8; 4], data: Bytes },
}

/// What the chain shows of an agreement's current terms.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum AgreementOnChain {
    /// Accepted with no cancellation notice, or an offer still waiting to be accepted.
    Live,
    /// The indexer ended it.
    EndedByIndexer,
    /// Neither: never offered, withdrawn, past its offer deadline, or ended by dipper.
    NotLive,
}

impl AgreementOnChain {
    pub fn is_live(self) -> bool {
        self == Self::Live
    }

    #[cfg(test)]
    pub fn live_if(live: bool) -> Self {
        if live { Self::Live } else { Self::NotLive }
    }
}

/// Trait for sending on-chain transactions related to indexing agreements
#[async_trait]
pub trait ChainClient {
    /// Offer an RCA via `RecurringAgreementManager.offerAgreement` (manager as
    /// payer); returns the tx hash once mined. No crash-recovery idempotency,
    /// so a re-run re-sends — pending validation of the contract's re-offer path.
    async fn offer_via_manager(
        &self,
        rca: &RecurringCollectionAgreement,
    ) -> Result<Option<B256>, ChainClientError>;

    /// Cancel an RCA via `RecurringAgreementManager.cancelAgreement`. Returns
    /// the tx hash when a transaction was submitted, or `Ok(None)` when the
    /// agreement is already canceled on-chain.
    async fn cancel_via_manager(
        &self,
        collector: thegraph_core::alloy::primitives::Address,
        agreement_id: &[u8; 16],
        version_hash: B256,
        options: u16,
    ) -> Result<Option<B256>, ChainClientError>;

    /// Reconcile a provider's escrow via the RecurringAgreementManager
    /// (`AgreementManager` mode) by calling `reconcileProvider(collector,
    /// provider)`. Permissionless and idempotent; `Ok(Some(tx_hash))` once mined.
    async fn reconcile_provider(
        &self,
        collector: thegraph_core::alloy::primitives::Address,
        provider: thegraph_core::alloy::primitives::Address,
    ) -> Result<Option<B256>, ChainClientError>;

    /// Have the RecurringAgreementManager re-read one agreement from `collector`
    /// (`reconcileAgreement`), dropping it once it has ended so its escrow can be
    /// released. Permissionless and idempotent; `Ok(Some(tx_hash))` once mined.
    async fn reconcile_agreement(
        &self,
        collector: Address,
        agreement_id: &[u8; 16],
    ) -> Result<Option<B256>, ChainClientError>;

    /// Read what the chain shows of the agreement, via the RecurringCollector's
    /// `getAgreementDetails(id, VERSION_CURRENT)`.
    async fn agreement_on_chain(
        &self,
        agreement_id: &[u8; 16],
    ) -> Result<AgreementOnChain, ChainClientError>;

    /// Read the latest block's unix timestamp from the chain. Lets agreement
    /// deadlines be stamped from live chain time when the chain-clock bypass is
    /// on, instead of a cached listener timestamp that can lag a fast chain.
    async fn latest_block_timestamp(&self) -> Result<u64, ChainClientError>;
}

/// Blanket impl for Arc-wrapped trait objects.
///
/// This allows using `Arc<dyn ChainClient + Send + Sync>` as a Clone-able
/// chain client, enabling runtime selection between implementations.
#[async_trait]
impl<T: ChainClient + Send + Sync + ?Sized> ChainClient for Arc<T> {
    async fn offer_via_manager(
        &self,
        rca: &RecurringCollectionAgreement,
    ) -> Result<Option<B256>, ChainClientError> {
        (**self).offer_via_manager(rca).await
    }

    async fn cancel_via_manager(
        &self,
        collector: thegraph_core::alloy::primitives::Address,
        agreement_id: &[u8; 16],
        version_hash: B256,
        options: u16,
    ) -> Result<Option<B256>, ChainClientError> {
        (**self)
            .cancel_via_manager(collector, agreement_id, version_hash, options)
            .await
    }

    async fn reconcile_provider(
        &self,
        collector: thegraph_core::alloy::primitives::Address,
        provider: thegraph_core::alloy::primitives::Address,
    ) -> Result<Option<B256>, ChainClientError> {
        (**self).reconcile_provider(collector, provider).await
    }

    async fn reconcile_agreement(
        &self,
        collector: Address,
        agreement_id: &[u8; 16],
    ) -> Result<Option<B256>, ChainClientError> {
        (**self).reconcile_agreement(collector, agreement_id).await
    }

    async fn agreement_on_chain(
        &self,
        agreement_id: &[u8; 16],
    ) -> Result<AgreementOnChain, ChainClientError> {
        (**self).agreement_on_chain(agreement_id).await
    }

    async fn latest_block_timestamp(&self) -> Result<u64, ChainClientError> {
        (**self).latest_block_timestamp().await
    }
}

/// The RecurringAgreementManager's escrow account with one provider.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct EscrowAccount {
    pub balance: U256,
    pub tokens_thawing: U256,
    pub thaw_end_timestamp: U256,
}

/// The providers the RecurringAgreementManager tracks, as read one entry at a time.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TrackedProviders {
    pub providers: Vec<Address>,
    /// False when the list changed or a read failed part way, so some may be missing.
    pub complete: bool,
}

/// Reads of the RecurringAgreementManager's escrow records, so the escrow reconciler
/// sends a transaction only when one would change something. Kept apart from
/// [`ChainClient`] so only the reconciler and its tests need to provide it.
#[async_trait]
pub trait ManagerEscrowReader {
    /// Providers the manager tracks escrow for under `collector`.
    async fn tracked_providers(
        &self,
        collector: Address,
    ) -> Result<TrackedProviders, ChainClientError>;

    /// The manager's escrow account with `provider` under `collector`.
    async fn escrow_account(
        &self,
        collector: Address,
        provider: Address,
    ) -> Result<EscrowAccount, ChainClientError>;

    /// Number of agreements the manager tracks for `provider` under `collector`.
    async fn tracked_agreement_count(
        &self,
        collector: Address,
        provider: Address,
    ) -> Result<u64, ChainClientError>;

    /// The agreement at `index` among those the manager tracks for `provider`.
    async fn tracked_agreement_at(
        &self,
        collector: Address,
        provider: Address,
        index: u64,
    ) -> Result<[u8; 16], ChainClientError>;

    /// What `collector` says could still be claimed on the agreement; 0 once it has ended.
    async fn max_next_claim(
        &self,
        collector: Address,
        agreement_id: &[u8; 16],
    ) -> Result<U256, ChainClientError>;
}

#[async_trait]
impl<T: ManagerEscrowReader + Send + Sync + ?Sized> ManagerEscrowReader for Arc<T> {
    async fn tracked_providers(
        &self,
        collector: Address,
    ) -> Result<TrackedProviders, ChainClientError> {
        (**self).tracked_providers(collector).await
    }

    async fn escrow_account(
        &self,
        collector: Address,
        provider: Address,
    ) -> Result<EscrowAccount, ChainClientError> {
        (**self).escrow_account(collector, provider).await
    }

    async fn tracked_agreement_count(
        &self,
        collector: Address,
        provider: Address,
    ) -> Result<u64, ChainClientError> {
        (**self).tracked_agreement_count(collector, provider).await
    }

    async fn tracked_agreement_at(
        &self,
        collector: Address,
        provider: Address,
        index: u64,
    ) -> Result<[u8; 16], ChainClientError> {
        (**self)
            .tracked_agreement_at(collector, provider, index)
            .await
    }

    async fn max_next_claim(
        &self,
        collector: Address,
        agreement_id: &[u8; 16],
    ) -> Result<U256, ChainClientError> {
        (**self).max_next_claim(collector, agreement_id).await
    }
}
