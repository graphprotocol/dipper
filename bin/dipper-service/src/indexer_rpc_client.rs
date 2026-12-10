//! # Indexer client
//!
//! The indexer client is responsible for communicating directly with the indexers.
//!
//! # Timeouts
//!
//! The gRPC client has configurable timeouts to protect against unresponsive indexers.
//! The default request timeout (240s) is set to cover indexer-rs IPFS retry worst case:
//! - IPFS fetch timeout: 30s per attempt
//! - Retry delays: 10s, 20s, 40s (exponential backoff)
//! - 4 attempts worst case: 30s + 10s + 30s + 20s + 30s + 40s + 30s = 190s
//! - Buffer: 50s
//!
//! If the timeout is too short, legitimate proposals may fail during IPFS retries.

use std::{
    str::FromStr,
    sync::{Arc, RwLock},
    time::Duration,
};

use async_trait::async_trait;
use dipper_core::ids::IndexingAgreementId;
use dipper_rpc::indexer::{
    derive_agreement_id,
    indexer_client::{rpc, rpc::SubmitAgreementProposalResponse, sol},
};
use thegraph_core::alloy::{
    primitives::{B256, U256},
    signers::{SignerSync, local::PrivateKeySigner},
    sol_types::{Eip712Domain, SolValue},
};
use tonic::transport::ClientTlsConfig;
use url::Url;

use crate::{
    config::IndexerClientConfig,
    indexer_addresses::{AddressRule, Refused},
    registry::IndexingAgreementTerms,
};

/// The indexer client error type for DIPs endpoint
#[derive(Debug, thiserror::Error)]
#[allow(clippy::enum_variant_names)]
pub enum DipsError {
    #[error("Error connecting to the indexer: {0}")]
    ConnectionError(Box<dyn std::error::Error + Send + Sync>),

    #[error("Error sending the request to the indexer: {0}")]
    RequestError(Box<dyn std::error::Error + Send + Sync>),

    /// The indexer's DIPs server answered RESOURCE_EXHAUSTED, at its request limit, and every
    /// attempt failed with an error worth retrying. It may have room later.
    #[error("The indexer is too busy to take the request: {0}")]
    Busy(Box<tonic::Status>),

    #[error("Error signing the agreement: {0}")]
    SigningError(Box<dyn std::error::Error + Send + Sync>),

    #[error(transparent)]
    NotPublicAddress(Refused),
}

/// The port indexers receive offers on.
///
/// An indexer registers a single URL, its query address, and indexer-rs serves offers on a
/// separate listener, so nothing on chain names the offer port. Both sides use this number
/// instead: indexer-rs listens on it and dipper sends every offer to it, whatever port the
/// registered URL carries.
pub const DIPS_GRPC_PORT: u16 = 7602;

/// Indexer client's DIPs trait
#[async_trait]
pub trait IndexerClient {
    /// Send an indexing agreement proposal to the indexer.
    ///
    /// Returns the full response including proposal status and rejection reason
    /// on successful delivery, or an error if delivery failed (network issues,
    /// connection errors, etc.).
    async fn send_indexing_agreement_proposal(
        &self,
        indexer: &Url,
        indexing_agreement_id: IndexingAgreementId,
        terms: IndexingAgreementTerms,
        nonce_uuid: uuid::Uuid,
    ) -> Result<SubmitAgreementProposalResponse, DipsError>;
}

#[derive(Clone)]
pub struct DipsIndexerClient {
    signer: PrivateKeySigner,
    rca_domain: Arc<RwLock<Eip712Domain>>,
    connect_timeout: Duration,
    request_timeout: Duration,
    max_retries: u32,
    addresses: AddressRule,
}

impl DipsIndexerClient {
    /// Create a new indexer client. `rca_domain` is the shared RecurringCollector
    /// EIP-712 domain each proposal is signed under so the indexer can recover
    /// the sender; a background task may swap it after a contract upgrade.
    pub fn with_config(
        config: IndexerClientConfig,
        signer: PrivateKeySigner,
        rca_domain: Arc<RwLock<Eip712Domain>>,
        addresses: AddressRule,
    ) -> Self {
        Self {
            signer,
            rca_domain,
            connect_timeout: config.connect_timeout,
            request_timeout: config.request_timeout,
            max_retries: config.max_retries,
            addresses,
        }
    }

    /// Sign the RCA over the RecurringCollector EIP-712 domain so the indexer
    /// recovers this signer. The typed-data hash carries the 0x1901 prefix, so
    /// no EIP-191 message prefix is applied.
    #[expect(
        clippy::expect_used,
        reason = "predates this lint; fix when next touched"
    )]
    fn sign_rca(&self, rca: &sol::RecurringCollectionAgreement) -> Result<Vec<u8>, DipsError> {
        let domain = self
            .rca_domain
            .read()
            .expect("RCA domain lock poisoned")
            .clone();
        let signature = self
            .signer
            .sign_typed_data_sync(rca, &domain)
            .map_err(|err| DipsError::SigningError(err.into()))?;
        Ok(signature.as_bytes().to_vec())
    }

    /// Build the wire request for a proposal: the ABI-encoded SignedRCA whose
    /// signature the indexer verifies to authenticate the sender.
    fn build_proposal_request(
        &self,
        terms: IndexingAgreementTerms,
        nonce_uuid: uuid::Uuid,
    ) -> Result<rpc::SubmitAgreementProposalRequest, DipsError> {
        let (sol_rca, _on_chain_id) = into_sol_rca(nonce_uuid, terms);
        // Always sign the gRPC proposal: the indexer authenticates the sender by
        // recovering this EIP-712 signature, independent of who funds the
        // agreement on-chain.
        let signature = self.sign_rca(&sol_rca)?;
        let signed_rca = sol::SignedRecurringCollectionAgreement {
            agreement: sol_rca,
            signature: signature.into(),
        }
        .abi_encode();
        Ok(rpc::SubmitAgreementProposalRequest {
            version: 2,
            signed_rca,
        })
    }

    /// Get a client for the given indexer URL
    ///
    /// If the client is not in the pool, create a new instance.
    fn get_client(
        &self,
        indexer_url: &Url,
    ) -> Result<rpc::IndexerDipsServiceClient<tonic::transport::Channel>, DipsError> {
        self.addresses
            .check_url(indexer_url)
            .map_err(DipsError::NotPublicAddress)?;
        // The endpoint gets no connect timeout: tonic would time the whole connection with it and
        // fail a stall as a status that is never retried. The connector and TLS time their parts.
        let mut endpoint = tonic::transport::Endpoint::from_str(indexer_url.as_str())
            .map_err(|err| DipsError::ConnectionError(err.into()))?
            .timeout(self.request_timeout);
        // An endpoint built from a URL string leaves TLS off, even for https. Built-in
        // roots avoid rereading the system store on every attempt, and the handshake
        // needs its own timeout: the connector's covers only the lookup and TCP connect.
        if indexer_url.scheme() == "https" {
            let tls = ClientTlsConfig::new()
                .with_webpki_roots()
                .timeout(self.connect_timeout);
            endpoint = endpoint
                .tls_config(tls)
                .map_err(|err| DipsError::ConnectionError(err.into()))?;
        }
        // The endpoint still adds its TLS around this connector.
        let channel = endpoint
            .connect_with_connector_lazy(self.addresses.grpc_connector(self.connect_timeout));
        let client = rpc::IndexerDipsServiceClient::new(channel);
        Ok(client)
    }
}

/// Check if a gRPC status code indicates a transient error worth retrying.
///
/// Intentionally conservative - only codes that are clearly transient.
/// `UNKNOWN` is excluded because it could mask permanent failures.
fn is_retryable_status(status: &tonic::Status) -> bool {
    matches!(
        status.code(),
        tonic::Code::Unavailable         // Service unavailable, connection issues
            | tonic::Code::ResourceExhausted // Rate limiting (backoff helps)
            | tonic::Code::Aborted           // Concurrency conflict
            | tonic::Code::DeadlineExceeded // Server-set gRPC deadline (our request timeout surfaces as Cancelled, not this)
    )
}

/// Calculate exponential backoff delay: 1s, 2s, 4s, 8s, ... capped at 30s.
fn calculate_retry_delay(attempt: u32) -> Duration {
    let base_delay_ms = 1000u64;
    let delay_ms = base_delay_ms.saturating_mul(1u64 << attempt.min(5));
    Duration::from_millis(delay_ms.min(30_000))
}

/// Execute a gRPC call with retry on transient failures.
///
/// Takes a client factory and a request executor. Creates a fresh client for each
/// retry attempt (safe since a lazy channel makes no network calls until it is used).
///
/// Note: `get_client` errors (e.g., invalid URL) are NOT retried - they fail immediately.
/// This is intentional since URL parsing errors are permanent, not transient.
#[expect(
    clippy::expect_used,
    reason = "predates this lint; fix when next touched"
)]
async fn with_retry<C, F, Fut, T>(
    max_retries: u32,
    indexer: &Url,
    agreement_id: IndexingAgreementId,
    operation: &str,
    get_client: impl Fn() -> Result<C, DipsError>,
    make_request: F,
) -> Result<T, DipsError>
where
    F: Fn(C) -> Fut,
    Fut: std::future::Future<Output = Result<T, tonic::Status>>,
{
    let mut last_error = None;
    let mut last_busy = None;
    let mut busy_retried = false;
    for attempt in 0..=max_retries {
        let client = get_client()?;
        match make_request(client).await {
            Ok(result) => return Ok(result),
            Err(status) => {
                // Asking again would only be refused again.
                if let Some(refused) = Refused::behind(&status) {
                    return Err(DipsError::NotPublicAddress(refused.clone()));
                }
                let busy = status.code() == tonic::Code::ResourceExhausted;
                if busy {
                    last_busy = Some(status.clone());
                }
                // A busy indexer is asked again only once: it earns its own bench, and more
                // retries would only add to its load.
                let retry = attempt < max_retries
                    && is_retryable_status(&status)
                    && !(busy && busy_retried);
                if retry {
                    busy_retried |= busy;
                    let delay = calculate_retry_delay(attempt);
                    tracing::warn!(
                        indexer = %indexer,
                        agreement_id = %agreement_id,
                        operation = operation,
                        attempt = attempt + 1,
                        max_retries = max_retries,
                        status_code = ?status.code(),
                        delay_ms = delay.as_millis(),
                        "Transient gRPC error, retrying"
                    );
                    tokio::time::sleep(delay).await;
                    last_error = Some(status);
                } else {
                    return Err(gave_up_on(status, last_busy));
                }
            }
        }
    }

    Err(gave_up_on(
        last_error.expect("last_error must be set after retry loop"),
        last_busy,
    ))
}

/// The error for the last attempt `with_retry` makes, given the latest RESOURCE_EXHAUSTED before
/// it, if any. Busy only if every attempt failed with an error worth retrying.
fn gave_up_on(status: tonic::Status, last_busy: Option<tonic::Status>) -> DipsError {
    match last_busy {
        Some(busy) if is_retryable_status(&status) => DipsError::Busy(Box::new(busy)),
        _ => DipsError::RequestError(status.into()),
    }
}

#[async_trait]
impl IndexerClient for DipsIndexerClient {
    async fn send_indexing_agreement_proposal(
        &self,
        indexer: &Url,
        indexing_agreement_id: IndexingAgreementId,
        terms: IndexingAgreementTerms,
        nonce_uuid: uuid::Uuid,
    ) -> Result<SubmitAgreementProposalResponse, DipsError> {
        // Build the signed proposal once; the indexer authenticates the sender
        // from the embedded EIP-712 signature while the on-chain offer still
        // backs acceptance.
        let proposal = self.build_proposal_request(terms, nonce_uuid)?;

        // Send the proposal request with retry on transient failures.
        // Note: signed_rca is cloned for each retry (~1KB). This is acceptable:
        // - Retries are rare (only on transient failures)
        // - Max 3 retries = 3KB allocations worst case
        // - Negligible vs network I/O cost
        with_retry(
            self.max_retries,
            indexer,
            indexing_agreement_id,
            "submit_proposal",
            || self.get_client(indexer),
            |mut client| {
                let request = tonic::Request::new(proposal.clone());
                async move {
                    client
                        .submit_agreement_proposal(request)
                        .await
                        .map(|resp| resp.into_inner())
                }
            },
        )
        .await
    }
}

/// Compute the on-chain agreement ID (bytes16) for an agreement's terms.
///
/// This replicates the contract's derivation:
/// `bytes16(keccak256(abi.encode(payer, dataService, serviceProvider, deadline, nonce)))`
///
/// The `nonce_uuid` is the UUID v7 used to derive the RCA nonce (placed in the lower
/// 16 bytes of a U256). The returned `IndexingAgreementId` IS the on-chain identity.
pub fn compute_on_chain_id(
    nonce_uuid: uuid::Uuid,
    terms: &IndexingAgreementTerms,
) -> IndexingAgreementId {
    let (_, on_chain_id) = into_sol_rca(nonce_uuid, terms.clone());
    IndexingAgreementId::from_bytes(on_chain_id)
}

/// Convert agreement terms to the on-chain `RecurringCollectionAgreement` sol type.
///
/// Returns the RCA and the derived on-chain agreement ID (bytes16).
#[inline]
pub(crate) fn into_sol_rca(
    nonce_uuid: uuid::Uuid,
    terms: IndexingAgreementTerms,
) -> (sol::RecurringCollectionAgreement, [u8; 16]) {
    // Build the V1 pricing terms
    let sol_terms = sol::IndexingAgreementTermsV1 {
        tokensPerSecond: terms.metadata.tokens_per_second,
        tokensPerEntityPerSecond: terms.metadata.tokens_per_entity_per_second,
    }
    .abi_encode();

    // Build the acceptance metadata (ABI-encoded into the RCA metadata field)
    let metadata = sol::AcceptIndexingAgreementMetadata {
        subgraphDeploymentId: B256::from(terms.metadata.subgraph_deployment_id),
        version: 0, // IndexingAgreementVersion.V1 = 0 (first enum variant in Solidity)
        terms: sol_terms.into(),
    }
    .abi_encode();

    // Derive nonce from the UUID (16-byte UUID -> U256)
    let mut nonce_bytes = [0u8; 32];
    nonce_bytes[16..].copy_from_slice(nonce_uuid.as_bytes());
    let nonce = U256::from_be_bytes(nonce_bytes);

    let rca = sol::RecurringCollectionAgreement {
        deadline: terms.deadline,
        endsAt: terms.ends_at,
        payer: terms.payer,
        dataService: terms.data_service,
        serviceProvider: terms.service_provider,
        maxInitialTokens: terms.max_initial_tokens,
        maxOngoingTokensPerSecond: terms.max_ongoing_tokens_per_second,
        minSecondsPerCollection: terms.min_seconds_per_collection,
        maxSecondsPerCollection: terms.max_seconds_per_collection,
        conditions: terms.conditions,
        nonce,
        metadata: metadata.into(),
    };
    let on_chain_id = derive_agreement_id(&rca);
    (rca, on_chain_id)
}

#[cfg(test)]
mod tests {
    use std::str::FromStr;

    use dipper_rpc::indexer::rca_eip712_domain;
    use thegraph_core::alloy::{primitives::U256, sol_types::SolValue};

    use super::*;
    use crate::registry::IndexingAgreementTermsMetadata;

    #[test]
    fn test_into_sol_rca_conversion() {
        use thegraph_core::{DeploymentId, alloy::primitives::address};

        //* Arrange
        let nonce_uuid = uuid::Uuid::now_v7();
        let deployment_id =
            DeploymentId::from_str("QmTXzATwNfgGVukV1fX2T6xw9f6LAYRVWpsdXyRWzUR2H9").unwrap();

        let payer = address!("0000000000000000000000000000000000000001");
        let service_provider = address!("0000000000000000000000000000000000000002");
        let data_service = address!("0000000000000000000000000000000000000003");
        let deadline = 1234567890u64;
        let ends_at = 9876543210u64;
        let max_initial_tokens = U256::from(1000u64);
        let max_ongoing_tokens_per_second = U256::from(100u64);
        let min_seconds_per_collection = 60u32;
        let max_seconds_per_collection = 3600u32;
        let tokens_per_second = U256::from(10u64);
        let tokens_per_entity_per_second = U256::from(2u64);

        let terms = IndexingAgreementTerms {
            payer,
            service_provider,
            data_service,
            deadline,
            ends_at,
            max_initial_tokens,
            max_ongoing_tokens_per_second,
            min_seconds_per_collection,
            max_seconds_per_collection,
            conditions: 0,
            metadata: IndexingAgreementTermsMetadata {
                tokens_per_second,
                tokens_per_entity_per_second,
                subgraph_deployment_id: deployment_id,
                protocol_network: 42161,
                chain_id: 1,
                proposed_at: 0,
            },
        };

        //* Act
        let (rca, _on_chain_id) = into_sol_rca(nonce_uuid, terms);

        //* Assert
        // Verify top-level fields
        assert_eq!(rca.deadline, deadline, "deadline mismatch");
        assert_eq!(rca.endsAt, ends_at, "endsAt mismatch");
        assert_eq!(rca.payer, payer, "payer mismatch");
        assert_eq!(rca.dataService, data_service, "dataService mismatch");
        assert_eq!(
            rca.serviceProvider, service_provider,
            "serviceProvider mismatch"
        );
        assert_eq!(
            rca.maxInitialTokens, max_initial_tokens,
            "maxInitialTokens mismatch"
        );
        assert_eq!(
            rca.maxOngoingTokensPerSecond, max_ongoing_tokens_per_second,
            "maxOngoingTokensPerSecond mismatch"
        );
        assert_eq!(
            rca.minSecondsPerCollection, min_seconds_per_collection,
            "minSecondsPerCollection mismatch"
        );
        assert_eq!(
            rca.maxSecondsPerCollection, max_seconds_per_collection,
            "maxSecondsPerCollection mismatch"
        );

        //* Assert - Verify nested metadata ABI encoding
        let decoded_metadata = sol::AcceptIndexingAgreementMetadata::abi_decode(&rca.metadata)
            .expect("metadata should be valid ABI-encoded AcceptIndexingAgreementMetadata");

        assert_eq!(
            decoded_metadata.subgraphDeploymentId,
            B256::from(deployment_id),
            "subgraphDeploymentId in metadata mismatch"
        );
        assert_eq!(
            decoded_metadata.version, 0,
            "version should be 1 (IndexingAgreementVersion::V1)"
        );

        // Verify nested terms
        let decoded_terms = sol::IndexingAgreementTermsV1::abi_decode(&decoded_metadata.terms)
            .expect("terms should be valid ABI-encoded IndexingAgreementTermsV1");

        assert_eq!(
            decoded_terms.tokensPerSecond, tokens_per_second,
            "tokensPerSecond in nested terms mismatch"
        );
        assert_eq!(
            decoded_terms.tokensPerEntityPerSecond, tokens_per_entity_per_second,
            "tokensPerEntityPerSecond in nested terms mismatch"
        );
    }

    /// Agreement terms fixture shared by the signing tests.
    fn signing_test_terms() -> IndexingAgreementTerms {
        use thegraph_core::{DeploymentId, alloy::primitives::address};

        IndexingAgreementTerms {
            payer: address!("0000000000000000000000000000000000000001"),
            service_provider: address!("0000000000000000000000000000000000000002"),
            data_service: address!("0000000000000000000000000000000000000003"),
            deadline: 1234567890,
            ends_at: 9876543210,
            max_initial_tokens: U256::from(1000u64),
            max_ongoing_tokens_per_second: U256::from(100u64),
            min_seconds_per_collection: 60,
            max_seconds_per_collection: 3600,
            conditions: 0,
            metadata: IndexingAgreementTermsMetadata {
                tokens_per_second: U256::from(10u64),
                tokens_per_entity_per_second: U256::from(2u64),
                subgraph_deployment_id: DeploymentId::from_str(
                    "QmTXzATwNfgGVukV1fX2T6xw9f6LAYRVWpsdXyRWzUR2H9",
                )
                .unwrap(),
                protocol_network: 42161,
                chain_id: 1,
                proposed_at: 0,
            },
        }
    }

    /// A client with a known signer over a fixed domain.
    fn signing_test_client(signer: PrivateKeySigner) -> DipsIndexerClient {
        use thegraph_core::alloy::primitives::Address;

        DipsIndexerClient {
            signer,
            rca_domain: Arc::new(RwLock::new(rca_eip712_domain(
                1337,
                Address::repeat_byte(0xCC),
            ))),
            connect_timeout: Duration::from_secs(1),
            request_timeout: Duration::from_secs(1),
            max_retries: 0,
            addresses: AddressRule::Any,
        }
    }

    #[test]
    fn test_sign_rca_recovers_the_signer() {
        use thegraph_core::alloy::{primitives::Signature, sol_types::SolStruct};

        let signer: PrivateKeySigner =
            "0xac0974bec39a17e36ba4a6b4d238ff944bacb478cbed5efcae784d7bf4f2ff80"
                .parse()
                .unwrap();
        let client = signing_test_client(signer.clone());
        let (rca, _) = into_sol_rca(uuid::Uuid::now_v7(), signing_test_terms());

        let sig_bytes = client.sign_rca(&rca).expect("signing should succeed");

        // The signature recovers to the signer over the same domain — exactly
        // what the indexer does to authenticate the proposal's sender.
        let recovered = Signature::try_from(sig_bytes.as_slice())
            .expect("valid signature bytes")
            .recover_address_from_prehash(
                &rca.eip712_signing_hash(&client.rca_domain.read().unwrap()),
            )
            .expect("recovery should succeed");
        assert_eq!(recovered, signer.address());
    }

    #[test]
    fn test_proposal_request_embeds_recoverable_signature() {
        use thegraph_core::alloy::{primitives::Signature, sol_types::SolStruct};

        let signer: PrivateKeySigner =
            "0xac0974bec39a17e36ba4a6b4d238ff944bacb478cbed5efcae784d7bf4f2ff80"
                .parse()
                .unwrap();
        let client = signing_test_client(signer.clone());

        let request = client
            .build_proposal_request(signing_test_terms(), uuid::Uuid::now_v7())
            .expect("building the request should succeed");

        // Decode the wire bytes exactly as the indexer does, then recover the
        // signer from the signature embedded in them.
        assert_eq!(request.version, 2);
        let signed_rca = sol::SignedRecurringCollectionAgreement::abi_decode(&request.signed_rca)
            .expect("wire bytes should decode as a SignedRCA");
        let recovered = Signature::try_from(signed_rca.signature.as_ref())
            .expect("valid signature bytes")
            .recover_address_from_prehash(
                &signed_rca
                    .agreement
                    .eip712_signing_hash(&client.rca_domain.read().unwrap()),
            )
            .expect("recovery should succeed");
        assert_eq!(recovered, signer.address());
    }

    #[test]
    fn test_sign_rca_follows_a_swapped_domain() {
        use thegraph_core::alloy::{
            primitives::{Address, Signature},
            sol_types::SolStruct,
        };

        let signer: PrivateKeySigner =
            "0xac0974bec39a17e36ba4a6b4d238ff944bacb478cbed5efcae784d7bf4f2ff80"
                .parse()
                .unwrap();
        let client = signing_test_client(signer.clone());
        let (rca, _) = into_sol_rca(uuid::Uuid::now_v7(), signing_test_terms());

        // Swap the shared domain, as the background refresh does after an
        // in-place contract upgrade.
        let new_domain = rca_eip712_domain(1337, Address::repeat_byte(0xDD));
        *client.rca_domain.write().unwrap() = new_domain.clone();

        let sig_bytes = client.sign_rca(&rca).expect("signing should succeed");

        // The signature verifies under the swapped (0xDD) domain, not the 0xCC one.
        let recovered = Signature::try_from(sig_bytes.as_slice())
            .expect("valid signature bytes")
            .recover_address_from_prehash(&rca.eip712_signing_hash(&new_domain))
            .expect("recovery should succeed");
        assert_eq!(recovered, signer.address());
        let old_domain = rca_eip712_domain(1337, Address::repeat_byte(0xCC));
        let recovered_old = Signature::try_from(sig_bytes.as_slice())
            .unwrap()
            .recover_address_from_prehash(&rca.eip712_signing_hash(&old_domain))
            .unwrap();
        assert_ne!(recovered_old, signer.address());
    }

    #[test]
    fn test_is_retryable_status_transient_errors() {
        // These should be retried
        assert!(is_retryable_status(&tonic::Status::unavailable(
            "service down"
        )));
        assert!(is_retryable_status(&tonic::Status::resource_exhausted(
            "rate limited"
        )));
        assert!(is_retryable_status(&tonic::Status::aborted("conflict")));
        assert!(is_retryable_status(&tonic::Status::deadline_exceeded(
            "timeout"
        )));
    }

    #[test]
    fn test_is_retryable_status_permanent_errors() {
        // These should NOT be retried
        assert!(!is_retryable_status(&tonic::Status::not_found("missing")));
        assert!(!is_retryable_status(&tonic::Status::invalid_argument(
            "bad request"
        )));
        assert!(!is_retryable_status(&tonic::Status::permission_denied(
            "unauthorized"
        )));
        assert!(!is_retryable_status(&tonic::Status::unimplemented(
            "not supported"
        )));
        // UNKNOWN is intentionally not retried - could mask permanent failures
        assert!(!is_retryable_status(&tonic::Status::unknown("mystery")));
    }

    #[test]
    fn test_calculate_retry_delay_exponential_backoff() {
        // Verify exponential backoff: 1s, 2s, 4s, 8s, 16s
        assert_eq!(calculate_retry_delay(0), Duration::from_secs(1));
        assert_eq!(calculate_retry_delay(1), Duration::from_secs(2));
        assert_eq!(calculate_retry_delay(2), Duration::from_secs(4));
        assert_eq!(calculate_retry_delay(3), Duration::from_secs(8));
        assert_eq!(calculate_retry_delay(4), Duration::from_secs(16));
        // attempt 5 would be 32s but gets capped to 30s
    }

    #[test]
    fn test_calculate_retry_delay_capped_at_30s() {
        // High attempt numbers should be capped at 30 seconds
        assert_eq!(calculate_retry_delay(6), Duration::from_secs(30)); // Would be 64s, capped
        assert_eq!(calculate_retry_delay(10), Duration::from_secs(30));
        assert_eq!(calculate_retry_delay(100), Duration::from_secs(30));
    }

    /// Send a proposal to a local port under the given URL scheme and host and return the first 5
    /// bytes the client writes there, and the rest of the record when they open a TLS one. Nothing
    /// answers, so the proposal fails; only how the client opens the connection matters.
    async fn first_bytes_of_a_proposal(scheme: &str, host: &str) -> Vec<u8> {
        use tokio::io::AsyncReadExt;

        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let port = listener.local_addr().unwrap().port();
        let url = Url::parse(&format!("{scheme}://{host}:{port}/")).unwrap();
        let mut client = signing_test_client(PrivateKeySigner::random())
            .get_client(&url)
            .expect("the client should build");
        let request = rpc::SubmitAgreementProposalRequest {
            version: 2,
            signed_rca: vec![],
        };
        let proposal = tokio::spawn(async move { client.submit_agreement_proposal(request).await });

        let read = async {
            let (mut socket, _) = listener.accept().await.expect("the client should connect");
            let mut bytes = vec![0u8; 5];
            socket
                .read_exact(&mut bytes)
                .await
                .expect("the client should write to the connection");
            // A TLS record's 5 byte header ends with the length of the rest.
            if bytes[0] == 0x16 {
                let mut rest = vec![0u8; usize::from(u16::from_be_bytes([bytes[3], bytes[4]]))];
                socket
                    .read_exact(&mut rest)
                    .await
                    .expect("the client should write the whole record");
                bytes.extend(rest);
            }
            bytes
        };
        let bytes = tokio::time::timeout(Duration::from_secs(5), read)
            .await
            .expect("the client should reach the port within 5s");
        proposal.abort();
        bytes
    }

    #[tokio::test]
    async fn test_https_indexer_is_reached_over_tls() {
        //* Act
        let bytes = first_bytes_of_a_proposal("https", "127.0.0.1").await;

        //* Assert - 0x16 opens a TLS handshake record (the ClientHello)
        assert_eq!(bytes[0], 0x16);
    }

    #[tokio::test]
    async fn test_https_indexer_found_by_name_is_reached_over_tls_for_that_name() {
        //* Act - with private addresses allowed, as the test client has them
        let bytes = first_bytes_of_a_proposal("https", "localhost").await;

        //* Assert - a TLS handshake that names the host, so its certificate is checked against it
        assert_eq!(bytes[0], 0x16);
        assert!(
            bytes.windows(9).any(|window| window == b"localhost"),
            "{bytes:?}"
        );
    }

    /// Send a proposal, under `addresses`, to a local port at `host`, allowing 3 retries. Returns
    /// the outcome, how long it took, and whether anything connected to the port.
    async fn propose_to_this_machine(
        host: &str,
        addresses: AddressRule,
    ) -> (
        Result<SubmitAgreementProposalResponse, DipsError>,
        Duration,
        bool,
    ) {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let port = listener.local_addr().unwrap().port();
        let url = Url::parse(&format!("http://{host}:{port}/")).unwrap();
        let client = DipsIndexerClient {
            addresses,
            max_retries: 3,
            ..signing_test_client(PrivateKeySigner::random())
        };

        let started = tokio::time::Instant::now();
        let outcome = client
            .send_indexing_agreement_proposal(
                &url,
                IndexingAgreementId::from_bytes(rand::random()),
                signing_test_terms(),
                uuid::Uuid::now_v7(),
            )
            .await;
        let took = started.elapsed();
        let connected = tokio::time::timeout(Duration::from_millis(100), listener.accept())
            .await
            .is_ok();
        (outcome, took, connected)
    }

    #[tokio::test]
    async fn an_indexer_whose_name_resolves_only_to_addresses_that_are_not_public_gets_no_offer() {
        //* Act
        let (outcome, took, connected) =
            propose_to_this_machine("localhost", AddressRule::PublicOnly).await;

        //* Assert
        let err = outcome.unwrap_err();
        let refused = match &err {
            DipsError::NotPublicAddress(Refused::Name { name, .. }) => Some(name.as_str()),
            _ => None,
        };
        assert_eq!(refused, Some("localhost"), "{err:?}");
        assert!(!connected, "the offer reached the port");
        assert!(
            took < Duration::from_secs(1),
            "a refusal is not retried, yet it took {took:?}"
        );
    }

    #[tokio::test]
    async fn a_url_that_is_not_http_or_https_gets_no_client_whatever_the_switch() {
        // For such a scheme the URL parser keeps `10.0.0.5` as a name, which the connector would
        // reach without a lookup.
        let url = Url::parse("grpc://10.0.0.5:7602/").unwrap();
        for addresses in [AddressRule::PublicOnly, AddressRule::Any] {
            let client = DipsIndexerClient {
                addresses,
                ..signing_test_client(PrivateKeySigner::random())
            };

            let refused = match client.get_client(&url) {
                Err(DipsError::NotPublicAddress(Refused::Scheme(scheme))) => Some(scheme),
                _ => None,
            };

            assert_eq!(refused.as_deref(), Some("grpc"), "under {addresses:?}");
        }
    }

    #[tokio::test]
    async fn an_offer_to_an_address_that_is_not_public_is_refused_before_connecting() {
        //* Act
        let (outcome, _, connected) =
            propose_to_this_machine("127.0.0.1", AddressRule::PublicOnly).await;

        //* Assert
        let err = outcome.unwrap_err();
        assert!(
            err.to_string()
                .starts_with("refused 127.0.0.1: not a public address"),
            "{err}"
        );
        assert!(
            format!("{err:?}").starts_with("NotPublicAddress("),
            "{err:?}"
        );
        assert!(!connected, "the offer reached the port");
    }

    #[tokio::test]
    async fn test_https_handshake_with_a_silent_indexer_times_out() {
        //* Arrange - a port that accepts the connection but never answers
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = Url::parse(&format!("https://{}/", listener.local_addr().unwrap())).unwrap();
        let silent = tokio::spawn(async move {
            let (_socket, _) = listener.accept().await.unwrap();
            std::future::pending::<()>().await;
        });
        let mut client = DipsIndexerClient {
            request_timeout: Duration::from_secs(600),
            ..signing_test_client(PrivateKeySigner::random())
        }
        .get_client(&url)
        .unwrap();
        let request = rpc::SubmitAgreementProposalRequest {
            version: 2,
            signed_rca: vec![],
        };

        //* Act
        let result = tokio::time::timeout(
            Duration::from_secs(10),
            client.submit_agreement_proposal(request),
        )
        .await;
        silent.abort();

        //* Assert - the 1s connect timeout bounds the handshake, not the 600s request timeout, and
        //* fails it as a connection that can be tried again
        let status = result
            .expect("the handshake should give up within 10s")
            .expect_err("nothing answered");
        assert_eq!(status.code(), tonic::Code::Unavailable, "{status:?}");
    }

    /// Answers each attempt `with_retry` makes with the next of `answers`, the last for any beyond
    /// them, and counts the attempts.
    async fn given_up_on_after(max_retries: u32, answers: &[tonic::Status]) -> (DipsError, usize) {
        use std::sync::atomic::{AtomicUsize, Ordering};

        let attempts = AtomicUsize::new(0);
        let err = with_retry(
            max_retries,
            &Url::parse("https://indexer.example.com/").unwrap(),
            IndexingAgreementId::from_bytes(rand::random()),
            "test",
            || Ok(()),
            |()| {
                let attempt = attempts.fetch_add(1, Ordering::SeqCst);
                let status = answers[attempt.min(answers.len() - 1)].clone();
                async move { Err::<(), _>(status) }
            },
        )
        .await
        .unwrap_err();
        (err, attempts.load(Ordering::SeqCst))
    }

    /// A busy indexer earns its own bench, so asking it again more than once only adds to its load.
    #[tokio::test(start_paused = true)]
    async fn an_indexer_too_busy_for_every_attempt_is_busy_after_1_retry() {
        //* Act
        let (err, attempts) =
            given_up_on_after(3, &[tonic::Status::resource_exhausted("at the limit")]).await;

        //* Assert
        assert!(matches!(err, DipsError::Busy(_)), "{err:?}");
        assert_eq!(attempts, 2, "1 attempt and 1 retry, of the 3 allowed");
    }

    #[tokio::test(start_paused = true)]
    async fn an_indexer_too_busy_after_another_error_is_asked_again_only_once() {
        //* Act
        let (err, attempts) = given_up_on_after(
            3,
            &[
                tonic::Status::unavailable("down"),
                tonic::Status::resource_exhausted("at the limit"),
            ],
        )
        .await;

        //* Assert
        assert!(matches!(err, DipsError::Busy(_)), "{err:?}");
        assert_eq!(attempts, 3, "unavailable, then busy twice");
    }

    /// The busy answer still says why no attempt got through when the retries fail another way.
    #[tokio::test(start_paused = true)]
    async fn an_indexer_too_busy_and_then_unavailable_is_busy() {
        //* Act
        let (err, attempts) = given_up_on_after(
            2,
            &[
                tonic::Status::resource_exhausted("at the limit"),
                tonic::Status::unavailable("down"),
            ],
        )
        .await;

        //* Assert
        assert!(matches!(err, DipsError::Busy(_)), "{err:?}");
        assert_eq!(attempts, 3, "1 attempt and 2 retries");
    }

    #[tokio::test(start_paused = true)]
    async fn an_indexer_too_busy_and_then_refusing_the_request_is_a_request_error() {
        //* Act
        let (err, attempts) = given_up_on_after(
            2,
            &[
                tonic::Status::resource_exhausted("at the limit"),
                tonic::Status::invalid_argument("bad request"),
            ],
        )
        .await;

        //* Assert
        assert!(matches!(err, DipsError::RequestError(_)), "{err:?}");
        assert_eq!(attempts, 2, "a refusal is not retried");
    }

    #[tokio::test(start_paused = true)]
    async fn an_indexer_unavailable_for_every_attempt_is_a_request_error() {
        //* Act
        let (err, attempts) = given_up_on_after(2, &[tonic::Status::unavailable("down")]).await;

        //* Assert
        assert!(matches!(err, DipsError::RequestError(_)), "{err:?}");
        assert_eq!(attempts, 3, "1 attempt and 2 retries");
    }

    #[tokio::test]
    async fn an_indexer_that_stalls_the_handshake_is_asked_again() {
        use std::sync::atomic::{AtomicUsize, Ordering};

        //* Arrange - a port that accepts every connection and never answers
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = Url::parse(&format!("https://{}/", listener.local_addr().unwrap())).unwrap();
        let accepted = Arc::new(AtomicUsize::new(0));
        let silent = tokio::spawn({
            let accepted = Arc::clone(&accepted);
            async move {
                let mut held = Vec::new();
                loop {
                    let (socket, _) = listener.accept().await.unwrap();
                    accepted.fetch_add(1, Ordering::SeqCst);
                    held.push(socket);
                }
            }
        });
        let client = DipsIndexerClient {
            connect_timeout: Duration::from_millis(200),
            request_timeout: Duration::from_secs(60),
            max_retries: 1,
            ..signing_test_client(PrivateKeySigner::random())
        };

        //* Act
        let outcome = tokio::time::timeout(
            Duration::from_secs(10),
            client.send_indexing_agreement_proposal(
                &url,
                IndexingAgreementId::from_bytes(rand::random()),
                signing_test_terms(),
                uuid::Uuid::now_v7(),
            ),
        )
        .await
        .expect("both attempts should give up within 10s");
        silent.abort();

        //* Assert
        let err = outcome.unwrap_err();
        let code = match &err {
            DipsError::RequestError(source) => source
                .downcast_ref::<tonic::Status>()
                .map(tonic::Status::code),
            _ => None,
        };
        assert_eq!(code, Some(tonic::Code::Unavailable), "{err:?}");
        assert_eq!(accepted.load(Ordering::SeqCst), 2, "1 attempt and 1 retry");
    }

    #[tokio::test]
    async fn test_http_indexer_is_reached_without_tls() {
        //* Act
        let bytes = first_bytes_of_a_proposal("http", "127.0.0.1").await;

        //* Assert - plaintext gRPC opens with the HTTP/2 preface, "PRI * HTTP/2.0"
        assert_eq!(bytes, b"PRI *");
    }
}
