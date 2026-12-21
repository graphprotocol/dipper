//! AlloyChainClient: the production implementation of the `ChainClient` trait, using
//! alloy for Ethereum interactions.

use std::{
    collections::{BTreeSet, HashSet},
    future::Future,
    sync::{
        Arc,
        atomic::{AtomicU64, Ordering},
    },
    time::{Duration, Instant},
};

use async_trait::async_trait;
use dipper_rpc::indexer::indexer_client::sol::RecurringCollectionAgreement;
use thegraph_core::alloy::{
    eips::{BlockId, BlockNumberOrTag, eip2718::Encodable2718},
    network::{EthereumWallet, TransactionBuilder},
    primitives::{Address, B256, FixedBytes, U256},
    providers::Provider,
    rpc::types::TransactionRequest,
    signers::local::PrivateKeySigner,
    sol_types::{SolCall, SolValue},
    transports::{TransportError, TransportErrorKind},
};
use tokio::sync::Mutex;

use super::{
    abi::{IRecurringAgreementManager, IRecurringCollector},
    gas::{GasEstimator, calculate_max_fee, exceeds_max_gas_price, get_gas_prices},
    rpc_provider::{BEHIND_A_SEEN_BLOCK, HttpProvider, RpcProviderPool},
};
use crate::{
    chain_client::{
        AgreementOnChain, BroadcastGate, ChainClient, ChainClientError, EscrowAccount,
        ManagerEscrowReader, TrackedProviders,
    },
    config::ChainClientConfig,
    worker::service::PROCESS_JOB_TIMEOUT,
};

/// OFFER_TYPE_NEW from `RecurringCollector.sol`, used when submitting a new agreement
/// offer on-chain. The contract defines NONE=0, NEW=1, UPDATE=2; passing 0 reverts with
/// RecurringCollectorInvalidOfferType(0).
const OFFER_TYPE_NEW: u8 = 1;

/// Time to wait for a tx receipt before declaring the tx dropped from the mempool: ~15
/// blocks on hardhat at 1s each, 60 confirmations on Arbitrum at 0.25s. Short enough that
/// the pgmq retry budget recovers inside the RCA deadline `deadline_seconds` sets.
const RECEIPT_POLL_TIMEOUT: Duration = Duration::from_secs(15);

/// Interval between `eth_getTransactionReceipt` polls while waiting for a
/// tx to mine. Tight enough to respond quickly on sub-second block times,
/// loose enough to avoid hammering the RPC.
const RECEIPT_POLL_INTERVAL: Duration = Duration::from_millis(500);

/// What waiting for a transaction's receipt found.
enum ReceiptWait {
    /// It mined; whether it succeeded.
    Mined(bool),
    /// No receipt appeared in time; `checked` when an endpoint did answer that it had none,
    /// rather than every check failing.
    NotSeen { checked: bool },
}

/// VERSION_CURRENT index from `IAgreementCollector.sol`: the active (or
/// pre-acceptance) terms. `getAgreementDetails(id, 0)` reports their state.
const VERSION_CURRENT: u64 = 0;

/// Blocks Arbitrum adds in a week, at its 4 a second.
const WEEK_OF_BLOCKS: u64 = 2_419_200;

/// The most blocks Arbitrum adds a second.
const BLOCKS_PER_SECOND: u64 = 4;

/// An hour of blocks. A read every endpoint fails while the nearest is further than this from
/// the newest block dipper has seen raises an ERROR; nearer is lag that clears by itself.
const ALERT_GAP_BLOCKS: u64 = 14_400;

/// A minute of blocks at the chain's fastest: how far apart endpoints may be and still agree.
/// Ones that are right differ by a few blocks, and the chain's progress is allowed for apart from
/// this, so it only bounds how far ahead a faulty endpoint can move a confirmed newest block seen.
const AGREE_WITHIN_BLOCKS: u64 = 60 * BLOCKS_PER_SECOND;

/// How a read refused by an endpoint whose latest block is too far ahead to be real says so.
const FAR_AHEAD_OF_A_SEEN_BLOCK: &str = "too far ahead of the newest block seen";

/// How often, at most, dipper asks every endpoint for its latest block to confirm the newest
/// block it has seen, while that block is unconfirmed.
const CROSS_CHECK_INTERVAL: Duration = Duration::from_secs(60);

/// An answer takes well under a second, so this only bounds how long a hung endpoint holds a read.
const CROSS_CHECK_DEADLINE: Duration = Duration::from_secs(3);

/// The newest block dipper has seen and when it last moved; it never goes back, so a lagging
/// endpoint can't show state from before it. Nothing ahead is refused until a receipt or 2 agreeing
/// endpoints confirm it, which replaces a block far ahead set by a faulty endpoint that answered
/// first after a restart. Until then any endpoint's block is taken: with only 2 that disagree,
/// which is right can't be told, so 1 far ahead has the other refused as behind until a receipt
/// or the chain catches up. Refusing it instead would let 1 stuck far behind serve stale reads.
#[derive(Debug)]
struct SeenBlock {
    number: u64,
    moved_at: Instant,
    confirmed: bool,
    cross_checked_at: Option<Instant>,
    /// An endpoint reported a block further ahead than 1 endpoint alone may move it, so the
    /// endpoints are asked whether they agree.
    jump_reported: bool,
}

/// What became of a block 1 endpoint reported.
#[derive(Debug, PartialEq, Eq)]
enum Noted {
    Taken,
    /// Too far ahead for 1 endpoint alone; it waits for 2 to agree.
    Unagreed,
    /// Too far ahead to be real.
    TooFarAhead,
}

impl SeenBlock {
    fn new() -> Self {
        Self {
            number: 0,
            moved_at: Instant::now(),
            confirmed: false,
            cross_checked_at: None,
            jump_reported: false,
        }
    }

    /// The highest block that believably follows the newest one seen: a week of blocks past
    /// it, plus what the chain can have added since.
    fn believable_limit(&self, now: Instant) -> u64 {
        let since = now.saturating_duration_since(self.moved_at).as_secs();
        self.number
            .saturating_add(WEEK_OF_BLOCKS)
            .saturating_add(since.saturating_mul(BLOCKS_PER_SECOND))
    }

    /// The lowest and highest latest block an endpoint may report to be read from: from the
    /// newest seen to its believable limit once confirmed, with no limit until then.
    fn bounds(&self, now: Instant) -> (u64, u64) {
        let highest = if self.confirmed {
            self.believable_limit(now)
        } else {
            u64::MAX
        };
        (self.number, highest)
    }

    /// The highest block 1 endpoint alone may move a confirmed newest block to: a minute of
    /// blocks past it, plus what the chain can have added since.
    fn lone_limit(&self, now: Instant) -> u64 {
        let since = now.saturating_duration_since(self.moved_at).as_secs();
        self.number
            .saturating_add(AGREE_WITHIN_BLOCKS)
            .saturating_add(since.saturating_mul(BLOCKS_PER_SECOND))
    }

    /// Take `block`, reported by 1 endpoint, as seen. Once the newest block is confirmed, one
    /// too far ahead to be real is refused, and one past [`Self::lone_limit`] waits for 2
    /// endpoints to agree, unless this is the `only_endpoint` there is to ask.
    fn advance(&mut self, block: u64, now: Instant, only_endpoint: bool) -> Noted {
        if self.confirmed {
            if block > self.believable_limit(now) {
                return Noted::TooFarAhead;
            }
            if !only_endpoint && block > self.lone_limit(now) {
                self.jump_reported = true;
                return Noted::Unagreed;
            }
        }
        self.take(block, now);
        Noted::Taken
    }

    fn take(&mut self, block: u64, now: Instant) {
        if block > self.number {
            self.number = block;
            self.moved_at = now;
        }
    }

    /// Take `block` as one the chain is known to have reached. An unconfirmed newest block more
    /// than a minute of blocks past it came from a faulty endpoint, so it is replaced.
    fn confirm(&mut self, block: u64, now: Instant) {
        self.jump_reported = false;
        if self.confirmed {
            if block <= self.believable_limit(now) {
                self.take(block, now);
            }
            return;
        }
        if block > self.number || self.number > block.saturating_add(AGREE_WITHIN_BLOCKS) {
            self.number = block;
            self.moved_at = now;
        }
        self.confirmed = true;
    }

    /// Whether to ask every endpoint for its latest block: only while unconfirmed or after a
    /// jump 1 endpoint reported, and at most once every [`CROSS_CHECK_INTERVAL`].
    fn cross_check_due(&mut self, now: Instant) -> bool {
        let checked_lately = self
            .cross_checked_at
            .is_some_and(|at| now.saturating_duration_since(at) < CROSS_CHECK_INTERVAL);
        if (self.confirmed && !self.jump_reported) || checked_lately {
            return false;
        }
        self.cross_checked_at = Some(now);
        true
    }
}

/// The newest of the latest blocks that the most endpoints agree on, at least 2 of them within
/// a minute of blocks of each other, or `None` when no 2 agree.
fn agreed_head(mut heads: Vec<u64>) -> Option<u64> {
    heads.sort_unstable();
    let mut agreed: Option<(usize, u64)> = None;
    let mut start = 0;
    for (end, &head) in heads.iter().enumerate() {
        while head - heads[start] > AGREE_WITHIN_BLOCKS {
            start += 1;
        }
        let agreeing = end - start + 1;
        if agreeing >= 2 && agreed.is_none_or(|(most, _)| agreeing >= most) {
            agreed = Some((agreeing, head));
        }
    }
    agreed.map(|(_, head)| head)
}

/// Why a read's attempts were refused, to tell a wrong newest block, or endpoints all far out
/// of step, from an outage.
struct Refusals {
    /// How far, in blocks, the nearest endpoint refused for its latest block was off.
    nearest: AtomicU64,
    /// Attempts that failed for any other reason.
    other_failures: AtomicU64,
}

impl Refusals {
    fn new() -> Self {
        Self {
            nearest: AtomicU64::new(u64::MAX),
            other_failures: AtomicU64::new(0),
        }
    }

    /// Refuse an endpoint whose latest block is older than the newest one seen.
    fn behind(&self, head: u64, seen: u64) -> Result<(), TransportError> {
        if head >= seen {
            return Ok(());
        }
        self.nearest.fetch_min(seen - head, Ordering::Relaxed);
        Err(TransportErrorKind::custom_str(&format!(
            "endpoint is at block {head}, {BEHIND_A_SEEN_BLOCK} ({seen})"
        )))
    }

    /// Refuse an endpoint whose latest block is too far ahead of the newest one seen to be real.
    fn far_ahead(&self, head: u64, seen: u64, highest: u64) -> Result<(), TransportError> {
        if head <= highest {
            return Ok(());
        }
        self.nearest.fetch_min(head - seen, Ordering::Relaxed);
        Err(TransportErrorKind::custom_str(&format!(
            "endpoint is at block {head}, {FAR_AHEAD_OF_A_SEEN_BLOCK} ({seen})"
        )))
    }

    /// Count an attempt that failed for another reason.
    fn other<T>(&self, result: Result<T, TransportError>) -> Result<T, TransportError> {
        if result.is_err() {
            self.other_failures.fetch_add(1, Ordering::Relaxed);
        }
        result
    }

    /// Whether every attempt was refused for its block, the nearest over an hour of blocks
    /// off: then the endpoints, or the newest block seen, are wrong, not briefly behind.
    fn all_far_off(&self) -> bool {
        let nearest = self.nearest.load(Ordering::Relaxed);
        self.other_failures.load(Ordering::Relaxed) == 0
            && nearest != u64::MAX
            && nearest > ALERT_GAP_BLOCKS
    }

    /// An ERROR for a read that failed because every endpoint was far out of step.
    fn alert(&self, operation: &str, seen: u64) {
        if self.all_far_off() {
            tracing::error!(
                event = "rpc_blocks_refused",
                operation,
                seen_block = seen,
                blocks_off = self.nearest.load(Ordering::Relaxed),
                "Every RPC endpoint is over an hour of blocks from the newest block dipper has \
                 seen, so chain reads are refused; check the endpoints are in sync and on the \
                 right chain, then restart dipper"
            );
        }
    }
}

/// How long a read reuses an endpoint's latest block before asking it again: about 4 blocks.
/// A read at it is still checked against the newest block seen, and asking before every read
/// doubled the calls a run of reads makes.
const HEAD_REUSE: Duration = Duration::from_secs(1);

/// Each endpoint's latest block and when it was asked for, by the endpoint's place in the list.
struct EndpointHeads(std::sync::Mutex<Vec<Option<(u64, Instant)>>>);

impl EndpointHeads {
    fn new(endpoints: usize) -> Self {
        Self(std::sync::Mutex::new(vec![None; endpoints]))
    }

    fn slots(&self) -> std::sync::MutexGuard<'_, Vec<Option<(u64, Instant)>>> {
        self.0
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
    }

    /// `endpoint`'s latest block, if it was asked for under [`HEAD_REUSE`] before `now`.
    fn fresh(&self, endpoint: usize, now: Instant) -> Option<u64> {
        let (head, asked_at) = self.slots()[endpoint]?;
        (now.saturating_duration_since(asked_at) < HEAD_REUSE).then_some(head)
    }

    fn remember(&self, endpoint: usize, head: u64, asked_at: Instant) {
        self.slots()[endpoint] = Some((head, asked_at));
    }

    fn forget(&self, endpoint: usize) {
        self.slots()[endpoint] = None;
    }

    /// `endpoint`'s latest block, reused if fresh and not behind `seen`, the newest block seen,
    /// otherwise asked for and remembered.
    async fn latest(
        &self,
        provider: &HttpProvider,
        endpoint: usize,
        seen: u64,
        refusals: &Refusals,
    ) -> Result<u64, TransportError> {
        let reusable = self
            .fresh(endpoint, Instant::now())
            .filter(|&head| head >= seen);
        if let Some(head) = reusable {
            return Ok(head);
        }
        let asked_at = Instant::now();
        let head = refusals.other(provider.get_block_number().await)?;
        self.remember(endpoint, head, asked_at);
        Ok(head)
    }
}

/// `AgreementDetails.state` flags from `IAgreementCollector.sol` (REGISTERED=1,
/// ACCEPTED=2, NOTICE_GIVEN=4, SETTLED=8, BY_PROVIDER=32). `getAgreementDetails` keeps
/// ACCEPTED set on a canceled agreement and ORs in NOTICE_GIVEN, so a cancel must clear it,
/// not just lack it. SETTLED: nothing left to claim. BY_PROVIDER: the indexer cancelled.
const STATE_REGISTERED: u16 = 1;
const STATE_ACCEPTED: u16 = 2;
const STATE_NOTICE_GIVEN: u16 = 4;
const STATE_SETTLED: u16 = 8;
const STATE_BY_PROVIDER: u16 = 32;

/// Live iff the terms are accepted and no cancellation notice exists, or an
/// offer is still stored for the indexer to accept. A cancel sets NOTICE_GIVEN
/// while ACCEPTED stays set, so the notice bit tells a live agreement from a
/// cancelled one; a revoked offer reads as an empty state. An offer past its
/// deadline stays stored but is SETTLED, since it can no longer be accepted.
fn still_live(state: u16) -> bool {
    let accepted = state & STATE_ACCEPTED != 0;
    let pending_offer = state & STATE_REGISTERED != 0 && !accepted && state & STATE_SETTLED == 0;
    pending_offer || (accepted && state & STATE_NOTICE_GIVEN == 0)
}

/// What an agreement's `state` flags show, given the hash of its current terms.
fn on_chain(state: u16, terms_hash: B256) -> AgreementOnChain {
    if still_live(state) {
        AgreementOnChain::Live { terms_hash }
    } else if state & STATE_BY_PROVIDER != 0 {
        AgreementOnChain::EndedByIndexer
    } else {
        AgreementOnChain::NotLive
    }
}

/// Error patterns that indicate a nonce-related issue.
///
/// These errors can be resolved by refreshing the nonce and retrying.
const NONCE_ERROR_PATTERNS: &[&str] = &[
    "nonce too low",
    "nonce is too low",
    "invalid nonce",
    "replacement transaction underpriced",
    // A backstop only. `is_already_broadcast` claims this wording first and reports the
    // broadcast as the success it is, so a send never reaches here saying it.
    "already known",
];

/// Check if an error message indicates a nonce problem.
fn is_nonce_error(error: &str) -> bool {
    let lower = error.to_lowercase();
    NONCE_ERROR_PATTERNS.iter().any(|p| lower.contains(p))
}

/// Number of attempts `sign_and_send` makes at finding a nonce the chain will take.
const MAX_NONCE_RETRIES: u32 = 2;

/// How long one submission may hold `submit_lock` before giving up, derived from the retry
/// schedule so the cut-off can never pre-empt a retry the config allows: one full walk of
/// the endpoint ring to read the nonce and another to send. A second nonce attempt is not
/// budgeted separately: it only follows an endpoint answering with a nonce rejection, and
/// an endpoint that answers is not one that spends its whole retry schedule hanging.
fn derive_submit_deadline(pool: &RpcProviderPool) -> Duration {
    let budget = pool.worst_case_walk() * 2;
    // The rest of the worker job's budget stays reserved for what follows the broadcast:
    // the receipt poll and the nonce-gap fill. A fill the job has no time left for is made by the
    // next submission.
    let cap = PROCESS_JOB_TIMEOUT / 5 * 4;
    if budget > cap {
        tracing::warn!(
            budget_secs = budget.as_secs(),
            cap_secs = cap.as_secs(),
            "retry schedule wants more time than a worker job allows; submissions may give \
             up before trying every endpoint"
        );
        return cap;
    }
    budget
}

/// Run a submission under `deadline`, reporting a failed submission if it runs over.
/// Giving up releases the lock and loses no work: a job is run again, and the next submission
/// fills a gap left open.
async fn under_submit_deadline<T, F>(deadline: Duration, work: F) -> Result<T, ChainClientError>
where
    F: Future<Output = Result<T, ChainClientError>>,
{
    tokio::time::timeout(deadline, work)
        .await
        .unwrap_or_else(|_| {
            Err(ChainClientError::SubmitFailed(anyhow::anyhow!(
                "gave up submitting after {}s holding the submission lock",
                deadline.as_secs()
            )))
        })
}

/// How nodes say they are already holding the transaction being offered to them.
const ALREADY_BROADCAST_PATTERNS: &[&str] =
    &["already known", "already imported", "known transaction"];

/// Whether a rejection means this exact transaction is already in a mempool. Offering the
/// same signed bytes to a second endpoint is expected to land here, and it means the
/// broadcast succeeded, so it must not be mistaken for a reason to send another.
fn is_already_broadcast(error: &TransportError) -> bool {
    let lower = error.to_string().to_lowercase();
    ALREADY_BROADCAST_PATTERNS.iter().any(|p| lower.contains(p))
}

/// Counts 1 transaction dipper sent for `call` by how it ended.
fn record_transaction(call: &'static str, outcome: &'static str) {
    metrics::counter!(crate::telemetry::TRANSACTIONS, "call" => call, "outcome" => outcome)
        .increment(1);
}

/// Counts 1 transaction for `call` that could not be sent, by why. It never reached the chain.
fn record_submit_failure(call: &'static str, err: &ChainClientError) {
    let reason = match err {
        ChainClientError::SubmitFailed(_) => "submit_failed",
        ChainClientError::ContractRevert { .. } => "contract_revert",
        ChainClientError::RpcError(_) => "rpc_error",
        _ => "error",
    };
    metrics::counter!(
        crate::telemetry::TRANSACTION_SUBMIT_FAILURES,
        "call" => call,
        "reason" => reason
    )
    .increment(1);
}

/// Classify the outcome of a nonce-gap fill submission. Pure so the
/// swallow rule (`is_nonce_error` → `Ok(())`) is unit-testable without
/// an RPC mock.
fn classify_fill_nonce_gap_outcome(
    nonce: u64,
    submission: Result<B256, ChainClientError>,
) -> Result<(), ChainClientError> {
    match submission {
        Ok(tx_hash) => {
            tracing::info!(
                event = "nonce_gap_fill_submitted",
                nonce,
                fill_tx_hash = %tx_hash,
                "Submitted noop self-transfer to fill mempool nonce gap"
            );
            Ok(())
        }
        Err(e) if is_nonce_error(&e.to_string()) => {
            tracing::info!(
                event = "nonce_gap_fill_nonce_rejected",
                nonce,
                error = %e,
                "Nonce-gap fill rejected; original still in flight or gap already filled"
            );
            Ok(())
        }
        Err(e) => {
            tracing::warn!(
                event = "nonce_gap_fill_failed",
                nonce,
                error = %e,
                "Nonce-gap fill submission failed; wallet may stay wedged until the original tx clears or another fill succeeds"
            );
            Err(e)
        }
    }
}

/// Why a broadcast stopped once this process was found no longer to be dipper's writer.
const NOT_THE_WRITER: &str = "this process is no longer dipper's writer, so it may not broadcast";

/// Whether an attempt of the broadcast has already found it may not go on.
fn has_stopped(stopped: &std::sync::Mutex<Option<anyhow::Error>>) -> bool {
    stopped
        .lock()
        .map(|stopped| stopped.is_some())
        .unwrap_or(true)
}

/// Production implementation of `ChainClient` using alloy. `Clone` via internal `Arc`
/// wrapping, so it can be shared across async task contexts.
#[derive(Clone)]
pub struct AlloyChainClient {
    /// Inner state wrapped in Arc for Clone support
    inner: Arc<AlloyChainClientInner>,
}

/// Sentinel value indicating the nonce has not been fetched from chain yet.
const NONCE_UNINITIALIZED: u64 = u64::MAX;

/// Tx submission outcome carrying both the hash and the reserved nonce, so
/// callers that need to recover from an evicted tx (`fill_nonce_gap`) know
/// which slot to fill without re-querying the RPC.
#[derive(Debug, Clone, Copy)]
struct SubmittedTx {
    hash: B256,
    nonce: u64,
}

/// Inner state for AlloyChainClient
struct AlloyChainClientInner {
    /// RPC provider pool with failover
    rpc_pool: RpcProviderPool,
    /// Gas estimator with bounds
    gas_estimator: GasEstimator,
    /// Transaction signer
    signer: PrivateKeySigner,
    /// RecurringCollector contract address (for RCA offer submission)
    recurring_collector_address: Address,
    /// RecurringAgreementManager address: the on-chain payer the manager-routed
    /// offer/cancel paths drive.
    recurring_agreement_manager_address: Address,
    /// Chain ID
    chain_id: u64,
    /// Gas price multiplier
    gas_price_multiplier: f64,
    /// Maximum gas price in gwei
    max_gas_price_gwei: u64,
    /// The next nonce a submission should use. Read under `submit_lock` and advanced only
    /// once a broadcast succeeds, so a failed submission cannot skip a slot the chain
    /// would then sit waiting on while later transactions queue behind the gap.
    nonce: AtomicU64,
    /// Nonces whose transaction the chain dropped and nothing is known to have replaced. No later
    /// transaction can mine before them, so each submission tries to fill them first.
    gaps: std::sync::Mutex<BTreeSet<u64>>,
    /// Serializes reading the nonce counter through committing it after the mempool
    /// submission, so two submissions can never take the same slot. Released before
    /// receipt polling so multiple confirmations pipeline concurrently.
    submit_lock: Mutex<()>,
    /// How long one submission may hold `submit_lock`; see `derive_submit_deadline`.
    submit_deadline: Duration,
    /// The newest block dipper has seen. An agreement's state is never read from an endpoint
    /// behind it, so a lagging endpoint can't undo what dipper saw, nor from one too far
    /// ahead of it to be real, so a faulty endpoint can't refuse every read after it.
    seen_block: std::sync::Mutex<SeenBlock>,
    /// Each endpoint's latest block, so a run of reads asks for it once a second, not every read.
    endpoint_heads: EndpointHeads,
    /// Lets a broadcast through only while this process is dipper's writer.
    broadcast_gate: Arc<dyn BroadcastGate>,
}

/// The nonce of a transaction whose receipt is waited for. Dropped before it is cleared, as when the
/// job's timeout cuts the wait off, it notes the nonce as a gap: the next submission then fills it,
/// which does nothing if the transaction has mined.
struct Unanswered<'a>(Option<(&'a AlloyChainClient, u64)>);

impl Drop for Unanswered<'_> {
    fn drop(&mut self) {
        if let Some((client, nonce)) = self.0 {
            client.gaps().insert(nonce);
        }
    }
}

impl AlloyChainClient {
    /// Create a new AlloyChainClient from configuration. Errors if no RPC providers are
    /// configured or the signer cannot be constructed. Every broadcast asks `broadcast_gate`
    /// first, and again before each attempt.
    pub fn new(
        config: &ChainClientConfig,
        chain_id: u64,
        recurring_collector: Address,
        recurring_agreement_manager: Address,
        secret_key: &[u8; 32],
        broadcast_gate: Arc<dyn BroadcastGate>,
    ) -> Result<Self, ChainClientError> {
        let signer = PrivateKeySigner::from_bytes(&FixedBytes::from(*secret_key))
            .map_err(|e| ChainClientError::ConfigError(format!("Invalid signing key: {e}")))?;

        let rpc_pool = RpcProviderPool::new(
            config.provider_urls(),
            config.request_timeout,
            config.max_retries,
        )?;

        let gas_estimator = GasEstimator::new(
            config.gas_buffer_multiplier,
            config.gas_floor,
            config.gas_max_addition,
        );

        tracing::info!(
            signer_address = %signer.address(),
            recurring_collector = %recurring_collector,
            recurring_agreement_manager = %recurring_agreement_manager,
            chain_id,
            "AlloyChainClient initialized"
        );

        let submit_deadline = derive_submit_deadline(&rpc_pool);
        let endpoint_heads = EndpointHeads::new(rpc_pool.endpoint_count());

        Ok(Self {
            inner: Arc::new(AlloyChainClientInner {
                rpc_pool,
                gas_estimator,
                signer,
                recurring_collector_address: recurring_collector,
                recurring_agreement_manager_address: recurring_agreement_manager,
                chain_id,
                gas_price_multiplier: config.gas_price_multiplier,
                max_gas_price_gwei: config.max_gas_price_gwei,
                nonce: AtomicU64::new(NONCE_UNINITIALIZED),
                gaps: std::sync::Mutex::default(),
                submit_lock: Mutex::new(()),
                submit_deadline,
                seen_block: std::sync::Mutex::new(SeenBlock::new()),
                endpoint_heads,
                broadcast_gate,
            }),
        })
    }

    /// Build, gas-estimate, and send a call to any contract. Shared entry point for the
    /// manager-routed offer, cancel and reconcile calls; `log_agreement_id` is only for logging.
    async fn build_and_send_call(
        &self,
        to: Address,
        calldata: Vec<u8>,
        log_agreement_id: &[u8; 16],
    ) -> Result<SubmittedTx, ChainClientError> {
        // 1. Build initial transaction request
        let tx = TransactionRequest::default()
            .from(self.inner.signer.address())
            .to(to)
            .input(calldata.into());

        // 2. Estimate gas with safety bounds. The estimator may surface a structured
        // contract revert (e.g. an already-canceled agreement); box it through alloy's
        // Custom transport variant so the pool hands back the selector and payload intact.
        let gas_limit = self
            .inner
            .rpc_pool
            .execute("estimate_gas", |provider| {
                let tx = tx.clone();
                let estimator = self.inner.gas_estimator.clone();
                async move {
                    estimator.estimate(&provider, &tx).await.map_err(|e| {
                        thegraph_core::alloy::transports::TransportErrorKind::custom(e)
                    })
                }
            })
            .await?;

        // 3. Get gas prices
        let (base_fee, priority_fee) = self
            .inner
            .rpc_pool
            .execute("get_gas_prices", |provider| async move {
                get_gas_prices(&provider).await.map_err(|e| {
                    thegraph_core::alloy::transports::TransportError::local_usage_str(
                        &e.to_string(),
                    )
                })
            })
            .await?;

        // 4. Calculate max fee with multiplier
        let max_fee_per_gas =
            calculate_max_fee(base_fee, priority_fee, self.inner.gas_price_multiplier);

        // 5. Check gas price limit
        if exceeds_max_gas_price(max_fee_per_gas, self.inner.max_gas_price_gwei) {
            return Err(ChainClientError::SubmitFailed(anyhow::anyhow!(
                "Gas price {} gwei exceeds maximum {} gwei",
                max_fee_per_gas / 1_000_000_000,
                self.inner.max_gas_price_gwei
            )));
        }

        // 6. Build final transaction
        let tx = tx
            .with_gas_limit(gas_limit)
            .with_max_fee_per_gas(max_fee_per_gas)
            .with_max_priority_fee_per_gas(priority_fee)
            .with_chain_id(self.inner.chain_id);

        tracing::debug!(
            agreement_id = %format_args!("0x{}", log_agreement_id.iter().map(|b| format!("{b:02x}")).collect::<String>()),
            to = %to,
            gas_limit,
            base_fee_gwei = base_fee / 1_000_000_000,
            priority_fee_gwei = priority_fee / 1_000_000_000,
            max_fee_gwei = max_fee_per_gas / 1_000_000_000,
            "Transaction parameters"
        );

        // 7. Sign and send with nonce handling
        self.sign_and_send(tx, log_agreement_id).await
    }

    /// The slot the next submission should use, read from the chain on first call. Only
    /// `commit_nonce` moves the counter on, so a submission that never got a transaction
    /// out leaves its slot to the next caller instead of leaving the chain waiting on it.
    async fn next_nonce(&self) -> Result<u64, ChainClientError> {
        let current = self.inner.nonce.load(Ordering::SeqCst);
        if current != NONCE_UNINITIALIZED {
            return Ok(current);
        }
        let chain_nonce = self.fetch_chain_nonce().await?;
        self.inner.nonce.store(chain_nonce, Ordering::SeqCst);
        Ok(chain_nonce)
    }

    /// Record that `nonce` carried a successful broadcast, so the next submission moves on
    /// to the following slot.
    fn commit_nonce(&self, nonce: u64) {
        self.inner.nonce.fetch_max(nonce + 1, Ordering::SeqCst);
    }

    /// Ratchet the in-memory counter up to the next slot the chain will accept. Never
    /// decreases it, so an endpoint reporting a stale pending count cannot wind the
    /// counter back onto a slot a broadcast has already spent.
    async fn resync_nonce(&self) -> Result<(), ChainClientError> {
        metrics::counter!(crate::telemetry::NONCE_RESYNCS).increment(1);
        let chain_nonce = self.fetch_chain_nonce().await?;
        self.inner.nonce.fetch_max(chain_nonce, Ordering::SeqCst);
        Ok(())
    }

    /// Fetch the pending transaction count from chain. The "pending" tag counts our own
    /// mempool transactions too; "latest" would miss them and reuse an in-flight nonce.
    async fn fetch_chain_nonce(&self) -> Result<u64, ChainClientError> {
        self.inner
            .rpc_pool
            .execute("get_nonce", |provider| {
                let addr = self.inner.signer.address();
                async move { provider.get_transaction_count(addr).pending().await }
            })
            .await
    }

    /// Sign and send a transaction, re-syncing the nonce from chain and retrying on nonce
    /// errors. `submit_lock` spans the retry loop so two submissions can never interleave;
    /// released before receipt polling so confirmations pipeline concurrently.
    async fn sign_and_send(
        &self,
        tx: TransactionRequest,
        agreement_id: &[u8; 16],
    ) -> Result<SubmittedTx, ChainClientError> {
        let _submit_guard = self.inner.submit_lock.lock().await;
        under_submit_deadline(
            self.inner.submit_deadline,
            self.sign_and_send_locked(tx, agreement_id),
        )
        .await
    }

    /// The work `sign_and_send` does while holding `submit_lock`, split out so the deadline
    /// wraps the work rather than the wait for the lock: a caller queueing politely behind
    /// someone else should not be charged for the time it spent waiting.
    async fn sign_and_send_locked(
        &self,
        mut tx: TransactionRequest,
        agreement_id: &[u8; 16],
    ) -> Result<SubmittedTx, ChainClientError> {
        self.fill_open_gaps().await;
        for attempt in 0..MAX_NONCE_RETRIES {
            if attempt > 0 {
                self.resync_nonce().await?;
            }
            let nonce = self.next_nonce().await?;

            tx = tx.with_nonce(nonce);

            let result = self.send_transaction(&tx).await;

            match result {
                Ok(tx_hash) => {
                    self.commit_nonce(nonce);
                    tracing::info!(
                        agreement_id = %format_args!("0x{}", agreement_id.iter().map(|b| format!("{b:02x}")).collect::<String>()),
                        tx_hash = %tx_hash,
                        nonce,
                        "Transaction sent successfully"
                    );
                    return Ok(SubmittedTx {
                        hash: tx_hash,
                        nonce,
                    });
                }
                Err(e) if is_nonce_error(&e.to_string()) && attempt + 1 < MAX_NONCE_RETRIES => {
                    tracing::warn!(
                        agreement_id = %format_args!("0x{}", agreement_id.iter().map(|b| format!("{b:02x}")).collect::<String>()),
                        attempt = attempt + 1,
                        nonce,
                        error = %e,
                        "Nonce error, re-syncing from chain and retrying"
                    );
                    continue;
                }
                Err(e) => return Err(e),
            }
        }

        Err(ChainClientError::SubmitFailed(anyhow::anyhow!(
            "Failed to send transaction after {} nonce retries",
            MAX_NONCE_RETRIES
        )))
    }

    /// Submit a self-transfer of 0 wei at `nonce` so the chain has something to mine in a
    /// slot left empty by an evicted tx, releasing higher-nonce txs stuck behind the gap.
    /// Best-effort: an `is_nonce_error` rejection means the slot is spoken for, so success.
    async fn fill_nonce_gap(&self, nonce: u64) -> Result<(), ChainClientError> {
        // Noted before the first wait, so the gap is still known if the job is cut off here.
        self.gaps().insert(nonce);
        let _submit_guard = self.inner.submit_lock.lock().await;
        if !self.gaps().contains(&nonce) {
            return Ok(()); // The submission that had the lock before filled it.
        }
        let submission =
            under_submit_deadline(self.inner.submit_deadline, self.send_gap_fill(nonce)).await;
        self.settle_gap(nonce, submission)
    }

    /// Tries to fill every gap left open, lowest first. Stops at the first that can't be filled,
    /// whose failure is logged. Needs `submit_lock`.
    async fn fill_open_gaps(&self) {
        loop {
            let Some(nonce) = self.gaps().first().copied() else {
                return;
            };
            let submission = self.send_gap_fill(nonce).await;
            if self.settle_gap(nonce, submission).is_err() {
                return;
            }
        }
    }

    /// Logs how the fill of `nonce` ended, and forgets the gap unless it is still open.
    fn settle_gap(
        &self,
        nonce: u64,
        submission: Result<B256, ChainClientError>,
    ) -> Result<(), ChainClientError> {
        classify_fill_nonce_gap_outcome(nonce, submission)?;
        self.gaps().remove(&nonce);
        Ok(())
    }

    fn gaps(&self) -> std::sync::MutexGuard<'_, BTreeSet<u64>> {
        // No panic can happen while the lock is held, so a poisoned one still holds true.
        self.inner
            .gaps
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
    }

    /// The work a gap's fill does while holding `submit_lock`.
    async fn send_gap_fill(&self, nonce: u64) -> Result<B256, ChainClientError> {
        let signer_addr = self.inner.signer.address();
        let (base_fee, priority_fee) = self
            .inner
            .rpc_pool
            .execute("get_gas_prices", |provider| async move {
                get_gas_prices(&provider).await.map_err(|e| {
                    thegraph_core::alloy::transports::TransportError::local_usage_str(
                        &e.to_string(),
                    )
                })
            })
            .await?;
        let max_fee_per_gas =
            calculate_max_fee(base_fee, priority_fee, self.inner.gas_price_multiplier);

        let tx = TransactionRequest::default()
            .from(signer_addr)
            .to(signer_addr)
            .value(thegraph_core::alloy::primitives::U256::ZERO)
            .with_gas_limit(21_000)
            .with_max_fee_per_gas(max_fee_per_gas)
            .with_max_priority_fee_per_gas(priority_fee)
            .with_chain_id(self.inner.chain_id)
            .with_nonce(nonce);

        self.send_transaction(&tx).await
    }

    /// Broadcast a transaction, retrying and rotating endpoints the way every read call
    /// already does. Signing happens once, up front, so every endpoint is offered the same
    /// bytes under one hash and the hash is known before anyone is asked to accept them.
    async fn send_transaction(&self, tx: &TransactionRequest) -> Result<B256, ChainClientError> {
        // Nothing fills a field in on this path, and a request that names no chain is signed
        // for chain 1 rather than refused, so check before the signature exists.
        if tx.chain_id() != Some(self.inner.chain_id) {
            return Err(ChainClientError::SubmitFailed(anyhow::anyhow!(
                "refusing to sign for chain {:?} while configured for chain {}",
                tx.chain_id(),
                self.inner.chain_id
            )));
        }

        let wallet = EthereumWallet::from(self.inner.signer.clone());
        // A caller leaving out a field fails here rather than having it filled in, so this is
        // as likely to be an incomplete request as a signing fault. Alloy's own wording names
        // which, so leave the reason to it.
        let signed = tx.clone().build(&wallet).await.map_err(|e| {
            ChainClientError::SubmitFailed(anyhow::anyhow!("Transaction not ready to send: {e}"))
        })?;
        let signed_hash = *signed.tx_hash();
        let raw = signed.encoded_2718();

        // Only dipper's writer may broadcast, and a takeover waits for this turn to end. Each
        // attempt asks again, so a broadcast stops at its first attempt after a takeover, however
        // long its walk through the endpoints is.
        let turn = self
            .inner
            .broadcast_gate
            .open()
            .await
            .map_err(ChainClientError::SubmitFailed)?;
        // Why the broadcast stopped, once an attempt found it may not go on.
        let stopped: std::sync::Mutex<Option<anyhow::Error>> = std::sync::Mutex::new(None);

        let sent = self
            .inner
            .rpc_pool
            .execute("send_transaction", |provider| {
                let raw = raw.clone();
                let (turn, stopped) = (&turn, &stopped);
                async move {
                    // Not worth retrying, so the pool moves on through the remaining endpoints
                    // at once, each attempt stopping here as well.
                    let not_the_writer = || Err(TransportErrorKind::custom_str(NOT_THE_WRITER));
                    if has_stopped(stopped) {
                        return not_the_writer();
                    }
                    let refusal = match turn.still_writer().await {
                        Ok(true) => None,
                        Ok(false) => Some(anyhow::anyhow!(NOT_THE_WRITER)),
                        Err(err) => Some(err.context(
                            "could not confirm that this process is still dipper's writer",
                        )),
                    };
                    if let Some(refusal) = refusal {
                        if let Ok(mut stopped) = stopped.lock() {
                            *stopped = Some(refusal);
                        }
                        return not_the_writer();
                    }
                    match provider.send_raw_transaction(&raw).await {
                        // The hash follows from the bytes, so report the one we signed
                        // instead of what this endpoint echoed back. A wrong hash sends the
                        // receipt poll after a transaction that never mines.
                        Ok(_) => Ok(signed_hash),
                        // This endpoint already holds these exact bytes, which is the
                        // outcome we were after. Answer with the hash we signed rather
                        // than reporting a failure that would send a second transaction.
                        Err(e) if is_already_broadcast(&e) => Ok(signed_hash),
                        Err(e) => Err(e),
                    }
                }
            })
            .await;
        turn.end().await;
        if let Ok(Some(reason)) = stopped.into_inner() {
            return Err(ChainClientError::SubmitFailed(reason));
        }
        sent.map_err(|e| match e {
            // A submission that got nowhere is a failed submission, whatever the
            // endpoints happened to say. Anything the pool could name precisely, such
            // as a rejection from the contract, keeps the name it already has.
            ChainClientError::RpcError(cause) => ChainClientError::SubmitFailed(cause),
            other => other,
        })
    }

    /// Send a call to the manager and wait for its receipt, so a reverted or dropped transaction is
    /// reported as failed, not done: only one that mined without reverting returns its hash. `call`
    /// labels the metrics, and `warn_not_mined` logs a transaction that was not seen to mine.
    async fn send_and_confirm(
        &self,
        call: &'static str,
        calldata: Vec<u8>,
        log_agreement_id: &[u8; 16],
        warn_not_mined: impl FnOnce(B256, u64) + Send,
    ) -> Result<Option<B256>, ChainClientError> {
        let SubmittedTx {
            hash: tx_hash,
            nonce: dropped_nonce,
        } = self
            .build_and_send_call(
                self.inner.recurring_agreement_manager_address,
                calldata,
                log_agreement_id,
            )
            .await
            .inspect_err(|err| record_submit_failure(call, err))?;

        let mut unanswered = Unanswered(Some((self, dropped_nonce)));
        let seen = self.wait_for_receipt(tx_hash, RECEIPT_POLL_TIMEOUT).await;
        unanswered.0 = None;
        match seen? {
            ReceiptWait::Mined(true) => {
                record_transaction(call, "mined");
                Ok(Some(tx_hash))
            }
            ReceiptWait::Mined(false) => {
                record_transaction(call, "reverted");
                Err(ChainClientError::TxReverted { tx_hash })
            }
            ReceiptWait::NotSeen { checked } => {
                record_transaction(call, if checked { "dropped" } else { "unconfirmed" });
                warn_not_mined(tx_hash, dropped_nonce);
                if let Err(err) = self.fill_nonce_gap(dropped_nonce).await {
                    tracing::warn!(nonce = dropped_nonce, error = %err, "Failed to fill mempool nonce gap");
                }
                Err(ChainClientError::TxDropped {
                    tx_hash,
                    receipt_checked: checked,
                })
            }
        }
    }

    /// Send a reconcile call to the manager and wait for its receipt. `subject` names what is
    /// being reconciled, for the logs.
    async fn send_reconcile(
        &self,
        call: &'static str,
        calldata: Vec<u8>,
        log_agreement_id: &[u8; 16],
        subject: &str,
    ) -> Result<Option<B256>, ChainClientError> {
        self.send_and_confirm(call, calldata, log_agreement_id, |tx_hash, nonce| {
            tracing::warn!(
                reconciling = subject,
                tx_hash = %tx_hash,
                nonce,
                "Reconcile tx did not mine within receipt-poll window; treating as dropped"
            );
        })
        .await
    }

    /// The agreement's details for its current terms.
    async fn agreement_details(
        &self,
        agreement_id: &[u8; 16],
    ) -> Result<IRecurringCollector::AgreementDetails, ChainClientError> {
        let call = IRecurringCollector::getAgreementDetailsCall {
            agreementId: FixedBytes::<16>::from_slice(agreement_id),
            index: thegraph_core::alloy::primitives::U256::from(VERSION_CURRENT),
        };
        let collector = self.inner.recurring_collector_address;
        self.view_at_seen_block(collector, call, "get_agreement_details")
            .await
    }

    /// Run a read-only contract call at the endpoint's latest block, as of [`HEAD_REUSE`] ago at
    /// most, refusing an endpoint whose latest block is older than one dipper has already seen,
    /// or too far ahead of it to be real; the pool moves on to the next endpoint instead.
    async fn view_at_seen_block<C: SolCall>(
        &self,
        to: Address,
        call: C,
        operation: &'static str,
    ) -> Result<C::Return, ChainClientError> {
        let calldata = call.abi_encode();
        self.cross_check_seen_block().await;
        let (seen, highest) = self.block_bounds();
        let refusals = Refusals::new();
        let heads = &self.inner.endpoint_heads;
        let read = self
            .inner
            .rpc_pool
            .execute_with_endpoint(operation, |provider, endpoint| {
                let calldata = calldata.clone();
                let refusals = &refusals;
                async move {
                    let head = heads.latest(&provider, endpoint, seen, refusals).await?;
                    let read = async {
                        refusals.behind(head, seen)?;
                        refusals.far_ahead(head, seen, highest)?;
                        let tx = TransactionRequest::default().to(to).input(calldata.into());
                        refusals.other(provider.call(tx).block(BlockId::number(head)).await)
                    };
                    // An endpoint refused or failing may have moved on by the next attempt.
                    let output = read.await.inspect_err(|_| heads.forget(endpoint))?;
                    Ok((head, output))
                }
            })
            .await;
        let (head, output) = read.inspect_err(|_| refusals.alert(operation, seen))?;
        self.note_block(head);
        C::abi_decode_returns(&output).map_err(|err| {
            ChainClientError::RpcError(anyhow::anyhow!("undecodable {operation} from {to}: {err}"))
        })
    }

    fn seen_block(&self) -> std::sync::MutexGuard<'_, SeenBlock> {
        self.inner
            .seen_block
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
    }

    /// The lowest and highest latest block an endpoint may report to be read from.
    fn block_bounds(&self) -> (u64, u64) {
        self.seen_block().bounds(Instant::now())
    }

    /// Confirm the newest block seen from the endpoints' own agreement, if it isn't yet and
    /// there are at least 2 to agree.
    async fn cross_check_seen_block(&self) {
        let pool = &self.inner.rpc_pool;
        if pool.endpoint_count() < 2 || !self.seen_block().cross_check_due(Instant::now()) {
            return;
        }
        let heads = pool.latest_blocks(CROSS_CHECK_DEADLINE).await;
        match agreed_head(heads.clone()) {
            Some(head) => self.seen_block().confirm(head, Instant::now()),
            None => tracing::warn!(
                latest_blocks = ?heads,
                "No 2 RPC endpoints agree on the chain's latest block; until they do, or a \
                 receipt confirms it, any endpoint's block is taken as the newest seen and \
                 endpoints behind it are refused"
            ),
        }
    }

    /// Remember a block dipper has seen, so later reads are never older. One too far ahead to
    /// be real is ignored, so it can't refuse every read after it, and one over a minute ahead
    /// waits for 2 endpoints to agree on it.
    fn note_block(&self, block: u64) {
        let only_endpoint = self.inner.rpc_pool.endpoint_count() < 2;
        let (noted, seen) = {
            let mut seen = self.seen_block();
            (
                seen.advance(block, Instant::now(), only_endpoint),
                seen.number,
            )
        };
        match noted {
            Noted::Taken => {}
            Noted::Unagreed => tracing::warn!(
                block,
                seen_block = seen,
                "Not moving to a block over a minute ahead of the newest block dipper has seen \
                 until 2 RPC endpoints agree on it"
            ),
            Noted::TooFarAhead => tracing::warn!(
                block,
                seen_block = seen,
                "Ignoring a block too far ahead of the newest block dipper has seen"
            ),
        }
    }

    /// Run a read-only contract call and decode its return value.
    async fn view<C: SolCall>(
        &self,
        to: Address,
        call: C,
        operation: &'static str,
    ) -> Result<C::Return, ChainClientError> {
        let calldata = call.abi_encode();
        let output = self
            .inner
            .rpc_pool
            .execute(operation, |provider| {
                let calldata = calldata.clone();
                async move {
                    let tx = TransactionRequest::default().to(to).input(calldata.into());
                    provider.call(tx).await
                }
            })
            .await?;
        C::abi_decode_returns(&output).map_err(|err| {
            ChainClientError::RpcError(anyhow::anyhow!("undecodable {operation} from {to}: {err}"))
        })
    }

    /// Poll `eth_getTransactionReceipt` until the tx has mined or the timeout elapses, saying
    /// whether it mined and succeeded, or never appeared in time (dropped from the mempool), and
    /// then whether any check got an answer. Transient RPC errors keep polling.
    async fn wait_for_receipt(
        &self,
        tx_hash: B256,
        timeout: Duration,
    ) -> Result<ReceiptWait, ChainClientError> {
        let deadline = tokio::time::Instant::now() + timeout;
        let mut checked = false;
        loop {
            let receipt = self
                .inner
                .rpc_pool
                .execute("get_transaction_receipt", |provider| async move {
                    provider.get_transaction_receipt(tx_hash).await
                })
                .await;

            match receipt {
                Ok(Some(r)) => {
                    if let Some(block) = r.block_number {
                        self.seen_block().confirm(block, Instant::now());
                    }
                    return Ok(ReceiptWait::Mined(r.status()));
                }
                Ok(None) => checked = true, // not mined yet
                Err(e) => {
                    // Transient RPC error: log and keep polling. If it persists, the outer
                    // handler sees the timeout as `Ok(None)` and resubmits, the safe default.
                    tracing::debug!(
                        tx_hash = %tx_hash,
                        error = %e,
                        "RPC error polling tx receipt, will retry until timeout"
                    );
                }
            }

            if tokio::time::Instant::now() >= deadline {
                return Ok(ReceiptWait::NotSeen { checked });
            }
            tokio::time::sleep(RECEIPT_POLL_INTERVAL).await;
        }
    }
}

#[async_trait]
impl ChainClient for AlloyChainClient {
    async fn latest_block_timestamp(&self) -> Result<u64, ChainClientError> {
        self.cross_check_seen_block().await;
        let (seen, highest) = self.block_bounds();
        let refusals = Refusals::new();
        let read = self
            .inner
            .rpc_pool
            .execute("get_latest_block", |provider| {
                let refusals = &refusals;
                async move {
                    let block = refusals
                        .other(provider.get_block_by_number(BlockNumberOrTag::Latest).await)?;
                    // A lagging endpoint's time is only a little early, which brings nothing forward.
                    if let Some(block) = &block {
                        refusals.far_ahead(block.header.number, seen, highest)?;
                    }
                    Ok(block)
                }
            })
            .await;
        let block = read
            .inspect_err(|_| refusals.alert("get_latest_block", seen))?
            .ok_or_else(|| {
                ChainClientError::RpcError(anyhow::anyhow!("no latest block returned"))
            })?;
        self.note_block(block.header.number);
        Ok(block.header.timestamp)
    }

    async fn offer_via_manager(
        &self,
        rca: &RecurringCollectionAgreement,
    ) -> Result<Option<B256>, ChainClientError> {
        let manager = self.inner.recurring_agreement_manager_address;

        let agreement_id = dipper_rpc::indexer::derive_agreement_id(rca);

        // The manager is the payer; dipper is just the operator submitting the
        // tx, so encode offerAgreement(collector, NEW, abi(rca)).
        let calldata = IRecurringAgreementManager::offerAgreementCall {
            collector: self.inner.recurring_collector_address,
            offerType: OFFER_TYPE_NEW,
            offerData: rca.abi_encode().into(),
        }
        .abi_encode();

        tracing::info!(
            agreement_id = %format_args!("0x{}", agreement_id.iter().map(|b| format!("{b:02x}")).collect::<String>()),
            manager = %manager,
            collector = %self.inner.recurring_collector_address,
            "Submitting RCA offer via RecurringAgreementManager"
        );

        self.send_and_confirm("offer", calldata, &agreement_id, |tx_hash, nonce| {
            tracing::warn!(
                agreement_id = %format_args!("0x{}", agreement_id.iter().map(|b| format!("{b:02x}")).collect::<String>()),
                tx_hash = %tx_hash,
                nonce,
                "Manager offer tx did not mine within receipt-poll window; treating as dropped"
            );
        })
        .await
    }

    async fn cancel_via_manager(
        &self,
        collector: Address,
        agreement_id: &[u8; 16],
        version_hash: B256,
        options: u16,
    ) -> Result<Option<B256>, ChainClientError> {
        let manager = self.inner.recurring_agreement_manager_address;

        let calldata = IRecurringAgreementManager::cancelAgreementCall {
            collector,
            agreementId: FixedBytes::<16>::from_slice(agreement_id),
            versionHash: version_hash,
            options,
        }
        .abi_encode();

        tracing::info!(
            agreement_id = %format_args!("0x{}", agreement_id.iter().map(|b| format!("{b:02x}")).collect::<String>()),
            manager = %manager,
            options,
            "Canceling agreement via RecurringAgreementManager"
        );

        // Wait for the receipt so a returned Ok means the cancel mined, not just
        // that it entered the mempool. The dispatch layer then re-reads on-chain
        // to catch a mined-but-no-op cancel (stale hash, unknown id, terminal).
        self.send_and_confirm("cancel", calldata, agreement_id, |tx_hash, nonce| {
            tracing::warn!(
                agreement_id = %format_args!("0x{}", agreement_id.iter().map(|b| format!("{b:02x}")).collect::<String>()),
                tx_hash = %tx_hash,
                nonce,
                "Manager cancel tx did not mine within receipt-poll window; treating as dropped"
            );
        })
        .await
    }

    async fn agreement_on_chain(
        &self,
        agreement_id: &[u8; 16],
    ) -> Result<AgreementOnChain, ChainClientError> {
        let details = self.agreement_details(agreement_id).await?;
        Ok(on_chain(details.state, details.versionHash))
    }

    async fn reconcile_provider(
        &self,
        collector: Address,
        provider: Address,
    ) -> Result<Option<B256>, ChainClientError> {
        let manager = self.inner.recurring_agreement_manager_address;

        let calldata = IRecurringAgreementManager::reconcileProviderCall {
            collector,
            provider,
        }
        .abi_encode();

        tracing::info!(
            manager = %manager,
            collector = %collector,
            provider = %provider,
            "Reconciling provider escrow via RecurringAgreementManager"
        );

        // No agreement context here; pass a zero id for the shared call's
        // logging field only.
        self.send_reconcile(
            "reconcile_provider",
            calldata,
            &[0u8; 16],
            &format!("provider {provider}"),
        )
        .await
    }

    async fn reconcile_agreement(
        &self,
        collector: Address,
        agreement_id: &[u8; 16],
    ) -> Result<Option<B256>, ChainClientError> {
        let calldata = IRecurringAgreementManager::reconcileAgreementCall {
            collector,
            agreementId: FixedBytes::<16>::from_slice(agreement_id),
        }
        .abi_encode();

        tracing::info!(
            agreement_id = %format_args!("0x{}", agreement_id.iter().map(|b| format!("{b:02x}")).collect::<String>()),
            collector = %collector,
            "Reconciling agreement escrow via RecurringAgreementManager"
        );

        let subject = format!(
            "agreement 0x{}",
            thegraph_core::alloy::primitives::hex::encode(agreement_id)
        );
        self.send_reconcile("reconcile_agreement", calldata, agreement_id, &subject)
            .await
    }
}

#[async_trait]
impl ManagerEscrowReader for AlloyChainClient {
    async fn tracked_providers(
        &self,
        collector: Address,
    ) -> Result<TrackedProviders, ChainClientError> {
        let manager = self.inner.recurring_agreement_manager_address;
        let count = self
            .view(
                manager,
                IRecurringAgreementManager::getProviderCountCall { collector },
                "get_provider_count",
            )
            .await?;
        let count = u64::try_from(count).map_err(|_| {
            ChainClientError::RpcError(anyhow::anyhow!("implausible provider count {count}"))
        })?;

        // Each read sees the latest block (pruned nodes refuse older state), so the list
        // can change mid-read: an entry can turn up twice or the list can end early, and
        // either means another entry may have been missed.
        let mut providers = Vec::new();
        let mut seen = HashSet::new();
        let mut complete = true;
        for index in 0..count {
            let read = self
                .view(
                    manager,
                    IRecurringAgreementManager::getProviderAtCall {
                        collector,
                        index: U256::from(index),
                    },
                    "get_provider_at",
                )
                .await;
            match read {
                Ok(provider) => {
                    if seen.insert(provider) {
                        providers.push(provider);
                    } else {
                        complete = false;
                    }
                }
                Err(err) => {
                    tracing::warn!(
                        index,
                        count,
                        error = %err,
                        "Failed to read a provider from the manager's list; using those read so far"
                    );
                    complete = false;
                    break;
                }
            }
        }
        Ok(TrackedProviders {
            providers,
            complete,
        })
    }

    async fn escrow_account(
        &self,
        collector: Address,
        provider: Address,
    ) -> Result<EscrowAccount, ChainClientError> {
        let account = self
            .view(
                self.inner.recurring_agreement_manager_address,
                IRecurringAgreementManager::getEscrowAccountCall {
                    collector,
                    provider,
                },
                "get_escrow_account",
            )
            .await?;
        Ok(EscrowAccount {
            balance: account.balance,
            tokens_thawing: account.tokensThawing,
            thaw_end_timestamp: account.thawEndTimestamp,
        })
    }

    async fn tracked_agreement_count(
        &self,
        collector: Address,
        provider: Address,
    ) -> Result<u64, ChainClientError> {
        let count = self
            .view(
                self.inner.recurring_agreement_manager_address,
                IRecurringAgreementManager::getAgreementCountCall {
                    collector,
                    provider,
                },
                "get_agreement_count",
            )
            .await?;
        u64::try_from(count).map_err(|_| {
            ChainClientError::RpcError(anyhow::anyhow!("implausible agreement count {count}"))
        })
    }

    async fn tracked_agreement_at(
        &self,
        collector: Address,
        provider: Address,
        index: u64,
    ) -> Result<[u8; 16], ChainClientError> {
        let id = self
            .view(
                self.inner.recurring_agreement_manager_address,
                IRecurringAgreementManager::getAgreementAtCall {
                    collector,
                    provider,
                    index: U256::from(index),
                },
                "get_agreement_at",
            )
            .await?;
        Ok(id.0)
    }

    async fn max_next_claim(
        &self,
        collector: Address,
        agreement_id: &[u8; 16],
    ) -> Result<U256, ChainClientError> {
        self.view(
            collector,
            IRecurringCollector::getMaxNextClaimCall {
                agreementId: FixedBytes::<16>::from_slice(agreement_id),
            },
            "get_max_next_claim",
        )
        .await
    }
}

#[cfg(test)]
mod tests {
    use url::Url;
    use wiremock::{
        Mock, MockServer, Request, Respond, ResponseTemplate,
        matchers::{body_partial_json, method},
    };

    use super::*;
    use crate::chain_client::BroadcastTurn;

    /// A cancel must leave nothing the indexer can still be paid through: neither
    /// an accepted agreement without a cancellation notice, nor an offer still
    /// stored and waiting to be accepted. The collector reports a revoked offer,
    /// or an id it never saw, as an empty state.
    #[test]
    fn still_live_covers_accepted_agreements_and_pending_offers() {
        const BY_PAYER: u16 = 16;
        assert!(still_live(STATE_REGISTERED | STATE_ACCEPTED));
        assert!(
            still_live(STATE_REGISTERED),
            "a pending offer can still be accepted"
        );
        assert!(
            !still_live(STATE_REGISTERED | STATE_SETTLED),
            "an offer past its deadline can't be"
        );
        assert!(
            still_live(STATE_REGISTERED | STATE_ACCEPTED | STATE_SETTLED),
            "an accepted agreement just collected from is still live"
        );
        assert!(!still_live(
            STATE_REGISTERED | STATE_ACCEPTED | STATE_NOTICE_GIVEN | BY_PAYER | STATE_SETTLED
        ));
        assert!(!still_live(0), "revoked or never offered");
    }

    #[test]
    fn tells_an_end_by_the_indexer_from_any_other() {
        const BY_PAYER: u16 = 16;
        let ended = STATE_REGISTERED | STATE_ACCEPTED | STATE_NOTICE_GIVEN;
        let terms_hash = B256::repeat_byte(0xaa);
        assert_eq!(
            on_chain(ended | STATE_BY_PROVIDER, terms_hash),
            AgreementOnChain::EndedByIndexer
        );
        assert_eq!(
            on_chain(ended | BY_PAYER, terms_hash),
            AgreementOnChain::NotLive
        );
        assert_eq!(on_chain(0, B256::ZERO), AgreementOnChain::NotLive);
        assert_eq!(
            on_chain(STATE_REGISTERED | STATE_ACCEPTED, terms_hash),
            AgreementOnChain::Live { terms_hash }
        );
    }

    /// Answers a send with a fixed transaction hash, echoing the request id so alloy's
    /// transport accepts the response. Any other call is a mistake in the test rather than
    /// something to answer with a hash, so say so instead of returning nonsense.
    struct SendResponder {
        tx_hash: B256,
    }

    impl Respond for SendResponder {
        fn respond(&self, request: &Request) -> ResponseTemplate {
            let body: serde_json::Value =
                serde_json::from_slice(&request.body).expect("JSON-RPC request body");
            let method = body["method"].as_str().unwrap_or_default();
            assert!(
                method.starts_with("eth_send"),
                "this mock only answers sends, got {method}"
            );
            ResponseTemplate::new(200).set_body_json(serde_json::json!({
                "jsonrpc": "2.0",
                "id": body["id"],
                "result": format!("{tx_hash:#x}", tx_hash = self.tx_hash),
            }))
        }
    }

    async fn server_answering_with(tx_hash: B256) -> MockServer {
        let server = MockServer::start().await;
        Mock::given(method("POST"))
            .respond_with(SendResponder { tx_hash })
            .mount(&server)
            .await;
        server
    }

    async fn server_answering_500() -> MockServer {
        let server = MockServer::start().await;
        Mock::given(method("POST"))
            .respond_with(ResponseTemplate::new(500).set_body_string(
                r#"{"id":0,"jsonrpc":"2.0","error":{"message":"Temporary internal error. Please retry","code":19}}"#,
            ))
            .mount(&server)
            .await;
        server
    }

    /// Answers HTTP 200 carrying a JSON-RPC error, which is how a chain reports a rejection
    /// such as a stale nonce and how some providers report being overloaded.
    async fn server_answering_rpc_error(code: i64, message: &str) -> MockServer {
        let server = MockServer::start().await;
        let body = serde_json::json!({
            "id": 0,
            "jsonrpc": "2.0",
            "error": { "code": code, "message": message },
        });
        Mock::given(method("POST"))
            .respond_with(ResponseTemplate::new(200).set_body_json(body))
            .mount(&server)
            .await;
        server
    }

    fn client_over(providers: Vec<Url>) -> AlloyChainClient {
        client_over_retrying(providers, 0)
    }

    fn client_over_retrying(providers: Vec<Url>, max_retries: u32) -> AlloyChainClient {
        client_gated(providers, max_retries, Arc::new(AlwaysWriter))
    }

    /// Lets every broadcast through, as for a process that stays the writer.
    struct AlwaysWriter;

    #[async_trait]
    impl BroadcastGate for AlwaysWriter {
        async fn open(&self) -> anyhow::Result<Box<dyn BroadcastTurn>> {
            Ok(Box::new(AlwaysWriter))
        }
    }

    #[async_trait]
    impl BroadcastTurn for AlwaysWriter {
        async fn still_writer(&self) -> anyhow::Result<bool> {
            Ok(true)
        }

        async fn end(self: Box<Self>) {}
    }

    /// Answers each check of a broadcast's turn from a script, then that the process is no
    /// longer the writer, and counts the checks.
    #[derive(Clone)]
    struct ScriptedGate {
        answers: Arc<std::sync::Mutex<std::collections::VecDeque<bool>>>,
        asked: Arc<AtomicU64>,
    }

    impl ScriptedGate {
        fn answering(answers: &[bool]) -> Self {
            Self {
                answers: Arc::new(std::sync::Mutex::new(answers.iter().copied().collect())),
                asked: Arc::new(AtomicU64::new(0)),
            }
        }

        fn asked(&self) -> u64 {
            self.asked.load(Ordering::Relaxed)
        }
    }

    #[async_trait]
    impl BroadcastGate for ScriptedGate {
        async fn open(&self) -> anyhow::Result<Box<dyn BroadcastTurn>> {
            Ok(Box::new(self.clone()))
        }
    }

    #[async_trait]
    impl BroadcastTurn for ScriptedGate {
        async fn still_writer(&self) -> anyhow::Result<bool> {
            self.asked.fetch_add(1, Ordering::Relaxed);
            let next = self.answers.lock().expect("script").pop_front();
            Ok(next.unwrap_or(false))
        }

        async fn end(self: Box<Self>) {}
    }

    /// A gate whose check can't reach the database, as when a takeover has ended its session.
    struct UnreachableGate;

    #[async_trait]
    impl BroadcastGate for UnreachableGate {
        async fn open(&self) -> anyhow::Result<Box<dyn BroadcastTurn>> {
            Ok(Box::new(UnreachableGate))
        }
    }

    #[async_trait]
    impl BroadcastTurn for UnreachableGate {
        async fn still_writer(&self) -> anyhow::Result<bool> {
            anyhow::bail!("the database connection was ended")
        }

        async fn end(self: Box<Self>) {}
    }

    /// A check that can't tell whether this process is still the writer stops the broadcast as a
    /// refusal does: a takeover ends a replaced process's sessions, so a lost connection may be
    /// one.
    #[tokio::test]
    async fn send_transaction_sends_nothing_when_its_check_fails() {
        let endpoint = server_answering_with(B256::repeat_byte(0xab)).await;
        let client = client_gated(
            vec![endpoint.uri().parse().expect("provider URL")],
            0,
            Arc::new(UnreachableGate),
        );
        let tx = ready_to_send_tx(client.inner.signer.address());

        let err = client
            .send_transaction(&tx)
            .await
            .expect_err("an unchecked broadcast must not go out");

        assert!(
            matches!(&err, ChainClientError::SubmitFailed(cause)
                if format!("{cause:#}").contains("could not confirm")),
            "got {err}"
        );
        assert!(
            endpoint
                .received_requests()
                .await
                .unwrap_or_default()
                .is_empty(),
            "no endpoint is offered the transaction"
        );
    }

    fn client_gated(
        providers: Vec<Url>,
        max_retries: u32,
        gate: Arc<dyn BroadcastGate>,
    ) -> AlloyChainClient {
        let config = ChainClientConfig {
            enabled: true,
            providers: providers.into_iter().map(Into::into).collect(),
            request_timeout: Duration::from_secs(5),
            max_retries,
            domain_refresh_interval: Duration::from_secs(3600),
            gas_price_multiplier: 1.2,
            max_gas_price_gwei: 100,
            gas_buffer_multiplier: 2.0,
            gas_floor: 100_000,
            gas_max_addition: 200_000,
        };

        AlloyChainClient::new(
            &config,
            1337,
            Address::repeat_byte(0x11),
            Address::repeat_byte(0x22),
            &[0x42; 32],
            gate,
        )
        .expect("chain client")
    }

    /// A transaction with everything filled, so no filler needs to reach the network and
    /// the bytes signed are identical whichever provider receives them.
    fn ready_to_send_tx(from: Address) -> TransactionRequest {
        TransactionRequest::default()
            .from(from)
            .to(Address::repeat_byte(0x33))
            .value(thegraph_core::alloy::primitives::U256::ZERO)
            .with_gas_limit(21_000)
            .with_max_fee_per_gas(2_000_000_000)
            .with_max_priority_fee_per_gas(1_000_000_000)
            .with_chain_id(1337)
            .with_nonce(7)
    }

    /// The hash the signed bytes carry, which is what a send reports.
    async fn signed_hash_of(client: &AlloyChainClient, tx: &TransactionRequest) -> B256 {
        let wallet = EthereumWallet::from(client.inner.signer.clone());
        *tx.clone()
            .build(&wallet)
            .await
            .expect("sign the transaction")
            .tx_hash()
    }

    /// Submitting a transaction must fail over to the next provider, exactly as every read
    /// call does. On 2026-07-29 the send bypassed the pool, so one endpoint answering 500
    /// stranded an accepted agreement while a healthy second endpoint was never tried.
    #[tokio::test]
    async fn send_transaction_rotates_to_the_next_provider_on_server_fault() {
        let sick = server_answering_500().await;
        let healthy = server_answering_with(B256::repeat_byte(0xab)).await;

        let client = client_over(vec![
            sick.uri().parse().expect("sick provider URL"),
            healthy.uri().parse().expect("healthy provider URL"),
        ]);
        let tx = ready_to_send_tx(client.inner.signer.address());

        let tx_hash = client
            .send_transaction(&tx)
            .await
            .expect("send should succeed on the second provider");

        assert_eq!(
            tx_hash,
            signed_hash_of(&client, &tx).await,
            "the hash reported must be the one we signed, not the one the endpoint made up"
        );
        assert!(
            !sick
                .received_requests()
                .await
                .unwrap_or_default()
                .is_empty(),
            "the failing provider should have been tried first"
        );
        assert!(
            !healthy
                .received_requests()
                .await
                .unwrap_or_default()
                .is_empty(),
            "the healthy provider should have been tried after rotation"
        );
    }

    /// A process another one has taken over from sends nothing: the new writer may already be
    /// using the nonce, or have cancelled what this transaction offers.
    #[tokio::test]
    async fn send_transaction_sends_nothing_once_the_process_is_not_the_writer() {
        let endpoint = server_answering_with(B256::repeat_byte(0xab)).await;
        let other = server_answering_with(B256::repeat_byte(0xab)).await;
        let gate = ScriptedGate::answering(&[]);
        let client = client_gated(
            vec![
                endpoint.uri().parse().expect("provider URL"),
                other.uri().parse().expect("other provider URL"),
            ],
            0,
            Arc::new(gate.clone()),
        );
        let tx = ready_to_send_tx(client.inner.signer.address());

        let err = client
            .send_transaction(&tx)
            .await
            .expect_err("a replaced process must not broadcast");

        assert!(
            matches!(&err, ChainClientError::SubmitFailed(cause) if cause.to_string() == NOT_THE_WRITER),
            "got {err}"
        );
        for server in [&endpoint, &other] {
            assert!(
                server
                    .received_requests()
                    .await
                    .unwrap_or_default()
                    .is_empty(),
                "no endpoint is offered the transaction"
            );
        }
        assert_eq!(
            gate.asked(),
            1,
            "the other endpoints aren't asked about again"
        );
    }

    /// A broadcast already walking the endpoints when another process takes over stops at its
    /// next attempt, rather than offering the transaction to the endpoints left.
    #[tokio::test]
    async fn send_transaction_stops_at_the_first_attempt_after_a_takeover() {
        let sick = server_answering_500().await;
        let healthy = server_answering_with(B256::repeat_byte(0xab)).await;
        let gate = ScriptedGate::answering(&[true]);
        let client = client_gated(
            vec![
                sick.uri().parse().expect("sick provider URL"),
                healthy.uri().parse().expect("healthy provider URL"),
            ],
            0,
            Arc::new(gate.clone()),
        );
        let tx = ready_to_send_tx(client.inner.signer.address());

        let err = client
            .send_transaction(&tx)
            .await
            .expect_err("the takeover stops the broadcast");

        assert!(
            matches!(err, ChainClientError::SubmitFailed(_)),
            "got {err}"
        );
        assert_eq!(
            sick.received_requests().await.unwrap_or_default().len(),
            1,
            "the 1st attempt, made while still the writer, went out"
        );
        assert!(
            healthy
                .received_requests()
                .await
                .unwrap_or_default()
                .is_empty(),
            "the attempt after the takeover never went out"
        );
        assert_eq!(gate.asked(), 2, "each attempt asked before going out");
    }

    /// With a single provider there is nowhere to rotate to, so the fault must surface rather
    /// than be retried forever or silently swallowed. It surfaces as a failed submission rather
    /// than the pool's generic RPC fault, which is what says the transaction went nowhere.
    #[tokio::test]
    async fn send_transaction_reports_failure_when_every_provider_is_sick() {
        let sick = server_answering_500().await;
        let client = client_over(vec![sick.uri().parse().expect("sick provider URL")]);
        let tx = ready_to_send_tx(client.inner.signer.address());

        let err = client
            .send_transaction(&tx)
            .await
            .expect_err("a 500 from the only provider must error");

        assert!(
            matches!(err, ChainClientError::SubmitFailed(_)),
            "got {err}"
        );
    }

    /// What the chain said has to survive the pool, because `sign_and_send` reads this text to
    /// recognise a stale nonce and resync from the chain. Routing the send through the pool
    /// once replaced the reason with a generic summary, which silently disabled that recovery.
    #[tokio::test]
    async fn send_transaction_surfaces_what_the_provider_said() {
        let rejecting = server_answering_rpc_error(-32000, "nonce too low: next nonce 12").await;
        let client = client_over(vec![rejecting.uri().parse().expect("provider URL")]);
        let tx = ready_to_send_tx(client.inner.signer.address());

        let err = client
            .send_transaction(&tx)
            .await
            .expect_err("a rejected transaction must error");

        let text = err.to_string();
        assert!(
            is_nonce_error(&text),
            "the nonce reason must still be recognisable, got: {text}"
        );
    }

    /// Answers the nonce lookup that precedes a send, then reports every send as already
    /// held. Counting the sends is how a duplicate submission shows up.
    struct AlreadyHeldResponder {
        pending_nonce: u64,
    }

    impl Respond for AlreadyHeldResponder {
        fn respond(&self, request: &Request) -> ResponseTemplate {
            let body: serde_json::Value =
                serde_json::from_slice(&request.body).expect("JSON-RPC request body");
            match body["method"].as_str().unwrap_or_default() {
                "eth_getTransactionCount" => {
                    ResponseTemplate::new(200).set_body_json(serde_json::json!({
                        "jsonrpc": "2.0",
                        "id": body["id"],
                        "result": format!("{:#x}", self.pending_nonce),
                    }))
                }
                "eth_sendRawTransaction" => {
                    ResponseTemplate::new(200).set_body_json(serde_json::json!({
                        "jsonrpc": "2.0",
                        "id": body["id"],
                        "error": { "code": -32000, "message": "already known" },
                    }))
                }
                other => panic!("unexpected method {other}"),
            }
        }
    }

    fn sends_among(requests: &[wiremock::Request]) -> usize {
        requests
            .iter()
            .filter(|r| {
                let body: serde_json::Value =
                    serde_json::from_slice(&r.body).expect("JSON-RPC request body");
                body["method"] == "eth_sendRawTransaction"
            })
            .count()
    }

    /// The raw transaction each endpoint was asked to accept.
    fn broadcast_bytes(requests: &[wiremock::Request]) -> Vec<String> {
        requests
            .iter()
            .filter_map(|r| {
                let body: serde_json::Value =
                    serde_json::from_slice(&r.body).expect("JSON-RPC request body");
                (body["method"] == "eth_sendRawTransaction")
                    .then(|| body["params"][0].as_str().expect("raw tx").to_string())
            })
            .collect()
    }

    /// Rotating between endpoints is only safe while they are all offered the same bytes: two
    /// different transactions would mean two chances of both being mined and paid for. This
    /// is what makes a rebroadcast a retry of one transaction rather than a second one.
    #[tokio::test]
    async fn every_endpoint_is_offered_the_same_bytes() {
        let sick = server_answering_500().await;
        let healthy = server_answering_with(B256::repeat_byte(0xab)).await;
        let client = client_over(vec![
            sick.uri().parse().expect("sick provider URL"),
            healthy.uri().parse().expect("healthy provider URL"),
        ]);
        let tx = ready_to_send_tx(client.inner.signer.address());

        client.send_transaction(&tx).await.expect("send");

        let offered = [
            broadcast_bytes(&sick.received_requests().await.unwrap_or_default()),
            broadcast_bytes(&healthy.received_requests().await.unwrap_or_default()),
        ]
        .concat();
        assert_eq!(offered.len(), 2, "both endpoints should have been asked");
        assert_eq!(
            offered[0], offered[1],
            "the two endpoints were offered different transactions"
        );
    }

    /// Recovering from a stale nonce has to land on the slot the chain will actually take.
    /// Aiming one past it leaves that slot empty, and a transaction behind an empty slot never
    /// gets mined, so a wallet could stay stuck until something else happened to fill it.
    #[tokio::test]
    async fn resync_lands_on_the_next_slot_the_chain_will_accept() {
        let pending = Arc::new(AtomicU64::new(3));
        let server = MockServer::start().await;
        Mock::given(method("POST"))
            .respond_with(PendingNonceResponder {
                pending: pending.clone(),
            })
            .mount(&server)
            .await;
        let client = client_over(vec![server.uri().parse().expect("provider URL")]);

        assert_eq!(
            client.next_nonce().await.expect("first reservation"),
            3,
            "the first reservation takes the slot the chain reports"
        );

        // Something else spent slots 3 to 9, so 10 is now the next one free.
        pending.store(10, Ordering::SeqCst);
        client.resync_nonce().await.expect("resync");

        assert_eq!(
            client.next_nonce().await.expect("reservation after resync"),
            10,
            "the reservation after a resync must not skip the free slot"
        );
    }

    /// Reports whatever the pending count currently is, so a test can move the chain on.
    struct PendingNonceResponder {
        pending: Arc<AtomicU64>,
    }

    impl Respond for PendingNonceResponder {
        fn respond(&self, request: &Request) -> ResponseTemplate {
            let body: serde_json::Value =
                serde_json::from_slice(&request.body).expect("JSON-RPC request body");
            assert_eq!(
                body["method"], "eth_getTransactionCount",
                "this mock only answers nonce lookups"
            );
            ResponseTemplate::new(200).set_body_json(serde_json::json!({
                "jsonrpc": "2.0",
                "id": body["id"],
                "result": format!("{:#x}", self.pending.load(Ordering::SeqCst)),
            }))
        }
    }

    /// The first endpoint takes the bytes but its reply is lost, so the same bytes go to the
    /// second, which already holds them. That is the outcome we wanted, so it has to be
    /// reported with the hash rather than as a failure.
    #[tokio::test]
    async fn send_transaction_accepts_a_transaction_already_in_a_mempool() {
        let sick = server_answering_500().await;
        let holding = server_answering_rpc_error(-32000, "already known").await;
        let client = client_over(vec![
            sick.uri().parse().expect("sick provider URL"),
            holding.uri().parse().expect("holding provider URL"),
        ]);
        let tx = ready_to_send_tx(client.inner.signer.address());

        let tx_hash = client
            .send_transaction(&tx)
            .await
            .expect("a transaction already in a mempool is a successful broadcast");

        assert_eq!(
            tx_hash,
            signed_hash_of(&client, &tx).await,
            "the hash reported must be the one we signed"
        );
    }

    /// Treating "we already have it" as a stale nonce made the caller resync and send a
    /// second transaction at a different nonce, which for an agreement offer means paying
    /// twice for one offer. One broadcast has to stay one broadcast.
    #[tokio::test]
    async fn sign_and_send_does_not_resend_a_transaction_already_in_a_mempool() {
        let server = MockServer::start().await;
        Mock::given(method("POST"))
            .respond_with(AlreadyHeldResponder { pending_nonce: 6 })
            .mount(&server)
            .await;
        let client = client_over(vec![server.uri().parse().expect("provider URL")]);

        client
            .sign_and_send(ready_to_send_tx(client.inner.signer.address()), &[0u8; 16])
            .await
            .expect("a transaction already in a mempool is a successful broadcast");

        let requests = server.received_requests().await.unwrap_or_default();
        assert_eq!(
            sends_among(&requests),
            1,
            "the transaction must be broadcast once, not resent at a new nonce"
        );
    }

    /// Nothing fills a field in on the send path, and a request naming no chain is signed for
    /// chain 1 rather than refused, so a transaction has to say which chain it is for. It has
    /// to read as a failed submission: a config fault means "chain client off" to the caller.
    #[tokio::test]
    async fn send_transaction_refuses_a_transaction_that_names_another_chain() {
        let server = server_answering_with(B256::repeat_byte(0xab)).await;
        let client = client_over(vec![server.uri().parse().expect("provider URL")]);
        let from = client.inner.signer.address();

        let mut names_no_chain = ready_to_send_tx(from);
        names_no_chain.chain_id = None;

        for tx in [ready_to_send_tx(from).with_chain_id(1), names_no_chain] {
            let err = client
                .send_transaction(&tx)
                .await
                .expect_err("a transaction for another chain must not be signed");
            assert!(
                matches!(err, ChainClientError::SubmitFailed(_)),
                "got {err}"
            );
        }

        assert!(
            server
                .received_requests()
                .await
                .unwrap_or_default()
                .is_empty(),
            "no endpoint should have been asked to accept either transaction"
        );
    }

    /// A field a caller leaves out is no longer filled in for them, so the send stops rather
    /// than putting an incomplete transaction on the wire. What it says has to name the field,
    /// because a caller reading only "signing failed" would go looking at the wrong thing.
    #[tokio::test]
    async fn send_transaction_refuses_a_transaction_missing_a_field() {
        let server = server_answering_with(B256::repeat_byte(0xab)).await;
        let client = client_over(vec![server.uri().parse().expect("provider URL")]);

        let mut no_gas_limit = ready_to_send_tx(client.inner.signer.address());
        no_gas_limit.gas = None;

        let err = client
            .send_transaction(&no_gas_limit)
            .await
            .expect_err("a transaction with no gas limit must not be sent");

        let text = err.to_string();
        assert!(
            text.contains("gas_limit"),
            "the failure should name the missing field, got: {text}"
        );
        assert!(
            server
                .received_requests()
                .await
                .unwrap_or_default()
                .is_empty(),
            "no endpoint should have been asked to accept it"
        );
    }

    /// The nonce reason has to survive a second provider failing a different way. Reporting
    /// only the last provider's reason hid the rejection behind a transport fault, and
    /// `sign_and_send` then skipped the resync that would have unstuck the wallet.
    #[tokio::test]
    async fn send_transaction_surfaces_a_nonce_reason_from_any_provider() {
        let rejecting = server_answering_rpc_error(-32000, "nonce too low: next nonce 12").await;
        let sick = server_answering_500().await;
        let client = client_over(vec![
            rejecting.uri().parse().expect("rejecting provider URL"),
            sick.uri().parse().expect("sick provider URL"),
        ]);
        let tx = ready_to_send_tx(client.inner.signer.address());

        let err = client
            .send_transaction(&tx)
            .await
            .expect_err("both providers refused, so the send must error");

        let text = err.to_string();
        assert!(
            is_nonce_error(&text),
            "the nonce reason must survive the later transport fault, got: {text}"
        );
    }

    /// An endpoint saying it is overloaded is asked again before the submission gives up on
    /// it, because that complaint often clears on its own and rotating away costs a provider.
    /// One retry rather than the usual several, to keep the backoff this waits out short.
    #[tokio::test]
    async fn send_transaction_retries_a_struggling_endpoint_before_rotating() {
        let overloaded =
            server_answering_rpc_error(-32005, "project ID request rate exceeded").await;
        let healthy = server_answering_with(B256::repeat_byte(0xcd)).await;
        let client = client_over_retrying(
            vec![
                overloaded.uri().parse().expect("overloaded provider URL"),
                healthy.uri().parse().expect("healthy provider URL"),
            ],
            1,
        );
        let tx = ready_to_send_tx(client.inner.signer.address());

        client
            .send_transaction(&tx)
            .await
            .expect("send should succeed on the healthy provider");

        assert_eq!(
            overloaded
                .received_requests()
                .await
                .unwrap_or_default()
                .len(),
            2,
            "the struggling endpoint should get its retry before the rotation"
        );
        assert_eq!(
            healthy.received_requests().await.unwrap_or_default().len(),
            1,
            "the healthy endpoint should answer on the first ask"
        );
    }

    /// Every other submission queues behind the one holding the lock, so a submission that
    /// never finishes has to be cut off rather than waited out. Paused time so the deadline
    /// is reached without the test spending it.
    #[tokio::test(start_paused = true)]
    async fn a_submission_that_never_finishes_is_given_up_on() {
        let err = under_submit_deadline::<(), _>(Duration::from_secs(60), std::future::pending())
            .await
            .expect_err("a submission that never finishes must not be waited out");

        assert!(
            matches!(err, ChainClientError::SubmitFailed(_)),
            "got {err}"
        );
        assert!(
            err.to_string().contains("60"),
            "the failure should say how long it waited, got: {err}"
        );
    }

    /// Every other transaction waits behind a gap fill too, so one that hangs, here on the check
    /// that this process is the writer, is given up on, and the operators are told.
    #[tokio::test]
    async fn a_gap_fill_that_never_finishes_is_given_up_on() {
        struct StuckGate;
        #[async_trait]
        impl BroadcastGate for StuckGate {
            async fn open(&self) -> anyhow::Result<Box<dyn BroadcastTurn>> {
                std::future::pending().await
            }
        }
        let server = MockServer::start().await;
        Mock::given(method("POST"))
            .respond_with(NeverMinedResponder {
                broadcasts: Arc::default(),
            })
            .mount(&server)
            .await;
        let provider = server.uri().parse().expect("provider URL");
        let mut client = client_gated(vec![provider], 0, Arc::new(StuckGate));
        let inner = Arc::get_mut(&mut client.inner).expect("the only handle");
        inner.submit_deadline = Duration::from_millis(500);

        let mut filled = None;
        let logs = crate::test_support::logged(async {
            let fill = client.fill_nonce_gap(7);
            filled = Some(tokio::time::timeout(Duration::from_secs(10), fill).await);
        })
        .await;

        let filled = filled.expect("ran").expect("the fill gives up");
        assert!(
            matches!(filled, Err(ChainClientError::SubmitFailed(_))),
            "got {filled:?}"
        );
        assert!(logs.contains(r#"event="nonce_gap_fill_failed""#), "{logs}");
        assert!(client.inner.submit_lock.try_lock().is_ok());
    }

    /// No later transaction can mine while the gap stays, and nothing else would fill it.
    #[tokio::test]
    async fn a_gap_that_could_not_be_filled_is_filled_by_the_next_submission() {
        use thegraph_core::alloy::{
            consensus::{Transaction as _, TxEnvelope},
            eips::eip2718::Decodable2718 as _,
        };

        let broadcasts = Arc::new(std::sync::Mutex::new(Vec::new()));
        let server = MockServer::start().await;
        Mock::given(method("POST"))
            .respond_with(NeverMinedResponder {
                broadcasts: broadcasts.clone(),
            })
            .mount(&server)
            .await;
        let provider = server.uri().parse().expect("provider URL");
        // Refuses the first fill, then lets 3 broadcasts through.
        let gate = ScriptedGate::answering(&[false, true, true, true]);
        let client = client_gated(vec![provider], 0, Arc::new(gate));
        client.inner.nonce.store(9, Ordering::SeqCst);
        let tx = ready_to_send_tx(client.inner.signer.address());

        client.fill_nonce_gap(7).await.expect_err("refused");
        client.sign_and_send(tx.clone(), &[0; 16]).await.unwrap();
        client.sign_and_send(tx, &[0; 16]).await.unwrap();

        let sent = broadcasts.lock().unwrap();
        let nonces: Vec<_> = sent
            .iter()
            .map(|raw| TxEnvelope::decode_2718(&mut raw.as_slice()).unwrap())
            .map(|tx| tx.nonce())
            .collect();
        assert_eq!(nonces, [7, 9, 10], "the gap is filled once, and first");
    }

    /// The job's timeout can cut off the wait for a receipt, and nothing then says whether the
    /// transaction was lost.
    #[tokio::test]
    async fn a_transaction_whose_job_was_cut_off_is_filled_by_the_next_submission() {
        use thegraph_core::alloy::{
            consensus::{Transaction as _, TxEnvelope},
            eips::eip2718::Decodable2718 as _,
        };

        let broadcasts = Arc::new(std::sync::Mutex::new(Vec::new()));
        let server = MockServer::start().await;
        Mock::given(method("POST"))
            .respond_with(NeverMinedResponder {
                broadcasts: broadcasts.clone(),
            })
            .mount(&server)
            .await;
        let client = client_over(vec![server.uri().parse().expect("provider URL")]);
        let sent = async {
            while client.inner.nonce.load(Ordering::SeqCst) != 8 {
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
        };

        tokio::select! {
            cancelled = client.cancel_via_manager(Address::ZERO, &[0; 16], B256::ZERO, 0) => {
                panic!("not cut off: {cancelled:?}")
            }
            () = sent => {}
        }
        let tx = ready_to_send_tx(client.inner.signer.address());
        client.sign_and_send(tx, &[0; 16]).await.unwrap();

        let nonces: Vec<_> = broadcasts
            .lock()
            .unwrap()
            .iter()
            .map(|raw| TxEnvelope::decode_2718(&mut raw.as_slice()).unwrap())
            .map(|tx| tx.nonce())
            .collect();
        assert_eq!(nonces, [7, 7, 8], "the cancel, its fill, the next");
    }

    /// A submission that finishes inside the deadline is left alone, so the cap only ever
    /// catches the case it is there for.
    #[tokio::test(start_paused = true)]
    async fn a_submission_that_finishes_in_time_is_left_alone() {
        let submitted = under_submit_deadline(Duration::from_secs(60), async {
            tokio::time::sleep(Duration::from_secs(30)).await;
            Ok(SubmittedTx {
                hash: B256::repeat_byte(0x77),
                nonce: 3,
            })
        })
        .await
        .expect("a submission inside the deadline should stand");

        assert_eq!(submitted.hash, B256::repeat_byte(0x77));
    }

    /// The deadline exists to stop one submission starving the queue, not to cut off retries
    /// the config asks for, so it is derived from the schedule: a submission walks the whole
    /// ring twice, once reading the chain's nonce and once broadcasting.
    #[test]
    fn the_submit_deadline_covers_the_retry_schedule() {
        let client = client_over_retrying(
            vec![
                "http://one.invalid".parse().expect("first URL"),
                "http://two.invalid".parse().expect("second URL"),
            ],
            1,
        );

        // Per endpoint: 2 attempts of 5s plus 1s of backoff; 2 endpoints make one walk of
        // 22s; one walk to read the nonce and one to send.
        assert_eq!(client.inner.submit_deadline, Duration::from_secs(44));
    }

    /// The shape a real deployment has, 3 providers at the config defaults (10s timeout,
    /// 3 retries), must fit under the cap with its whole schedule intact, otherwise every
    /// production start would log the warning and lose retries the config asked for.
    #[test]
    fn three_providers_at_the_defaults_fit_inside_a_worker_job() {
        let providers = (0..3)
            .map(|i| {
                format!("http://rpc{i}.invalid")
                    .parse()
                    .expect("provider URL")
            })
            .collect();
        let config = ChainClientConfig {
            enabled: true,
            providers,
            request_timeout: crate::config::default_chain_client_request_timeout(),
            max_retries: crate::config::default_chain_client_max_retries(),
            domain_refresh_interval: Duration::from_secs(3600),
            gas_price_multiplier: 1.2,
            max_gas_price_gwei: 100,
            gas_buffer_multiplier: 2.0,
            gas_floor: 100_000,
            gas_max_addition: 200_000,
        };
        let client = AlloyChainClient::new(
            &config,
            1337,
            Address::repeat_byte(0x11),
            Address::repeat_byte(0x22),
            &[0x42; 32],
            Arc::new(AlwaysWriter),
        )
        .expect("chain client");

        // Per endpoint: 4 attempts of 10s plus 1+2+4s of backoff; 3 endpoints make one walk
        // of 141s; two walks come to 282s, inside the 336s the job leaves for a submission.
        let two_walks = Duration::from_secs(282);
        assert_eq!(client.inner.submit_deadline, two_walks);
        assert!(two_walks < PROCESS_JOB_TIMEOUT / 5 * 4);
    }

    /// A schedule that wants more time than a worker job has is capped rather than obeyed,
    /// leaving room after the broadcast for the receipt poll and the nonce-gap fill.
    #[test]
    fn the_submit_deadline_stays_inside_a_worker_job() {
        let providers = (0..20)
            .map(|i| {
                format!("http://rpc{i}.invalid")
                    .parse()
                    .expect("provider URL")
            })
            .collect();
        let client = client_over_retrying(providers, 3);

        assert_eq!(client.inner.submit_deadline, PROCESS_JOB_TIMEOUT / 5 * 4);
    }

    /// Offering the same bytes twice is what makes a retry safe: an endpoint that took them
    /// and then failed to say so recognises them the second time, and reports the broadcast
    /// that already happened rather than accepting a second transaction.
    #[tokio::test]
    async fn a_retry_that_lands_on_bytes_already_held_is_a_success() {
        let server = MockServer::start().await;
        Mock::given(method("POST"))
            .respond_with(AlreadyHeldResponder { pending_nonce: 6 })
            .mount(&server)
            .await;
        let client = client_over_retrying(vec![server.uri().parse().expect("provider URL")], 1);
        let tx = ready_to_send_tx(client.inner.signer.address());

        let tx_hash = client
            .send_transaction(&tx)
            .await
            .expect("bytes already held are a successful broadcast");

        assert_eq!(tx_hash, signed_hash_of(&client, &tx).await);
        assert_eq!(
            sends_among(&server.received_requests().await.unwrap_or_default()),
            1,
            "an accepted broadcast should not be offered again"
        );
    }

    /// A chain rejection is the chain's answer, not one endpoint's, so asking the same
    /// endpoint again would only collect the same refusal at the cost of the delay.
    #[tokio::test]
    async fn send_transaction_does_not_repeat_a_chain_rejection() {
        let rejecting = server_answering_rpc_error(-32000, "nonce too low: next nonce 12").await;
        let spare = server_answering_with(B256::repeat_byte(0xef)).await;
        let client = client_over_retrying(
            vec![
                rejecting.uri().parse().expect("rejecting provider URL"),
                spare.uri().parse().expect("spare provider URL"),
            ],
            3,
        );
        let tx = ready_to_send_tx(client.inner.signer.address());

        client
            .send_transaction(&tx)
            .await
            .expect("the spare endpoint accepts, so the send succeeds");

        assert_eq!(
            rejecting
                .received_requests()
                .await
                .unwrap_or_default()
                .len(),
            1,
            "a chain rejection should not be retried against the same endpoint"
        );
    }

    #[test]
    fn nonce_rejections_are_told_apart_from_other_refusals() {
        // Nonce errors
        assert!(is_nonce_error("nonce too low"));
        assert!(is_nonce_error("Nonce Too Low for account"));
        assert!(is_nonce_error("invalid nonce: expected 5, got 3"));
        assert!(is_nonce_error("replacement transaction underpriced"));
        // A backstop, not a live path: a send reports this as the successful broadcast it is.
        assert!(is_nonce_error("transaction already known"));

        // Non-nonce errors
        assert!(!is_nonce_error("insufficient funds"));
        assert!(!is_nonce_error("execution reverted"));
        assert!(!is_nonce_error("gas limit exceeded"));
        assert!(!is_nonce_error("connection timeout"));
    }

    #[test]
    fn a_nonce_gap_fill_that_is_accepted_is_a_success() {
        let result = classify_fill_nonce_gap_outcome(42, Ok(B256::ZERO));
        assert!(result.is_ok());
    }

    #[test]
    fn a_nonce_gap_fill_refused_on_the_nonce_is_still_a_success() {
        // Each of these strings flips `is_nonce_error` to true; the gap fill must treat
        // them as success because they all mean the slot is already spoken for.
        for msg in [
            "nonce too low",
            "replacement transaction underpriced",
            "already known",
            "invalid nonce",
        ] {
            let err = ChainClientError::SubmitFailed(anyhow::anyhow!("{msg}"));
            let result = classify_fill_nonce_gap_outcome(99, Err(err));
            assert!(
                result.is_ok(),
                "fill_nonce_gap must swallow {msg:?} so a still-live original tx is not treated as a hard failure"
            );
        }
    }

    #[test]
    fn a_nonce_gap_fill_that_fails_for_another_reason_is_reported() {
        // Errors that don't match `is_nonce_error` mean the noop tx itself
        // failed for a real reason (RPC down, gas estimation broken, etc.),
        // so the wallet may stay wedged. Surface to the caller.
        let err = ChainClientError::SubmitFailed(anyhow::anyhow!("connection timeout"));
        let result = classify_fill_nonce_gap_outcome(99, Err(err));
        assert!(
            result.is_err(),
            "non-nonce errors must propagate so the wedged-wallet path is observable"
        );
    }

    /// Answers nonce lookups with a fixed pending count, refuses the first send with a
    /// server fault, and accepts every send after it: the shape of a submission failing
    /// outright and the job being re-run.
    struct FailsFirstSendResponder {
        pending_nonce: u64,
        sends: AtomicU64,
    }

    impl Respond for FailsFirstSendResponder {
        fn respond(&self, request: &Request) -> ResponseTemplate {
            let body: serde_json::Value =
                serde_json::from_slice(&request.body).expect("JSON-RPC request body");
            match body["method"].as_str().unwrap_or_default() {
                "eth_getTransactionCount" => {
                    ResponseTemplate::new(200).set_body_json(serde_json::json!({
                        "jsonrpc": "2.0",
                        "id": body["id"],
                        "result": format!("{:#x}", self.pending_nonce),
                    }))
                }
                "eth_sendRawTransaction" if self.sends.fetch_add(1, Ordering::SeqCst) == 0 => {
                    ResponseTemplate::new(500).set_body_string("Temporary internal error")
                }
                "eth_sendRawTransaction" => {
                    ResponseTemplate::new(200).set_body_json(serde_json::json!({
                        "jsonrpc": "2.0",
                        "id": body["id"],
                        "result": format!("{:#x}", B256::repeat_byte(0xaa)),
                    }))
                }
                other => panic!("unexpected method {other}"),
            }
        }
    }

    /// A submission that never got a transaction out must leave its nonce for the next one.
    /// Spending it anyway left a slot the chain kept waiting on: every later transaction
    /// queued behind the empty slot, and nothing filled it short of a restart.
    #[tokio::test]
    async fn a_failed_submission_leaves_its_nonce_to_the_next() {
        let server = MockServer::start().await;
        Mock::given(method("POST"))
            .respond_with(FailsFirstSendResponder {
                pending_nonce: 5,
                sends: AtomicU64::new(0),
            })
            .mount(&server)
            .await;
        let client = client_over(vec![server.uri().parse().expect("provider URL")]);
        let tx = ready_to_send_tx(client.inner.signer.address());

        client
            .sign_and_send(tx.clone(), &[0u8; 16])
            .await
            .expect_err("the only endpoint refused, so the submission fails");

        let retry = client
            .sign_and_send(tx.clone(), &[0u8; 16])
            .await
            .expect("the endpoint accepts the re-run");
        assert_eq!(
            retry.nonce, 5,
            "the re-run must take the slot the failure never spent"
        );

        let next = client
            .sign_and_send(tx, &[0u8; 16])
            .await
            .expect("a further submission succeeds");
        assert_eq!(next.nonce, 6, "a successful broadcast spends its slot");
    }

    /// Answers every call a manager transaction makes, through to a receipt that mined
    /// with the given status. Only the hash of the bytes actually broadcast has a receipt,
    /// so a client polling for any other hash never sees one.
    struct MinedResponder {
        succeeded: bool,
        broadcast: Arc<std::sync::Mutex<Option<B256>>>,
    }

    impl Respond for MinedResponder {
        fn respond(&self, request: &Request) -> ResponseTemplate {
            let body: serde_json::Value =
                serde_json::from_slice(&request.body).expect("JSON-RPC request body");
            let zero = format!("{:#x}", B256::ZERO);
            let result = match body["method"].as_str().unwrap_or_default() {
                "eth_estimateGas" => serde_json::json!("0x30000"),
                "eth_maxPriorityFeePerGas" => serde_json::json!("0x1"),
                "eth_getTransactionCount" => serde_json::json!("0x0"),
                "eth_sendRawTransaction" => {
                    let raw = body["params"][0].as_str().expect("raw tx");
                    let bytes = thegraph_core::alloy::primitives::hex::decode(raw).expect("hex");
                    *self.broadcast.lock().unwrap() =
                        Some(thegraph_core::alloy::primitives::keccak256(bytes));
                    // A made-up hash, so a client trusting the endpoint's answer is caught.
                    serde_json::json!(format!("{:#x}", B256::repeat_byte(0xab)))
                }
                "eth_getBlockByNumber" => block_1(),
                "eth_getTransactionReceipt"
                    if body["params"][0].as_str()
                        != (*self.broadcast.lock().unwrap())
                            .map(|h| format!("{h:#x}"))
                            .as_deref() =>
                {
                    serde_json::Value::Null
                }
                "eth_getTransactionReceipt" => serde_json::json!({
                    "transactionHash": body["params"][0],
                    "transactionIndex": "0x0", "blockHash": zero, "blockNumber": "0x1",
                    "from": format!("{:#x}", Address::ZERO),
                    "to": format!("{:#x}", Address::repeat_byte(0x22)),
                    "cumulativeGasUsed": "0x30000", "gasUsed": "0x30000",
                    "effectiveGasPrice": "0x2", "contractAddress": null, "logs": [],
                    "logsBloom": format!("0x{}", "00".repeat(256)), "type": "0x2",
                    "status": if self.succeeded { "0x1" } else { "0x0" },
                }),
                other => panic!("unexpected method {other}"),
            };
            ResponseTemplate::new(200).set_body_json(serde_json::json!({
                "jsonrpc": "2.0",
                "id": body["id"],
                "result": result,
            }))
        }
    }

    /// Block 1, with a base fee, as an endpoint answers `eth_getBlockByNumber`.
    fn block_1() -> serde_json::Value {
        let zero = format!("{:#x}", B256::ZERO);
        serde_json::json!({
            "hash": zero, "parentHash": zero, "sha3Uncles": zero,
            "miner": format!("{:#x}", Address::ZERO), "stateRoot": zero,
            "transactionsRoot": zero, "receiptsRoot": zero,
            "logsBloom": format!("0x{}", "00".repeat(256)), "difficulty": "0x0",
            "number": "0x1", "gasLimit": "0x1c9c380", "gasUsed": "0x0",
            "timestamp": "0x1", "extraData": "0x", "mixHash": zero,
            "nonce": "0x0000000000000000", "baseFeePerGas": "0x1",
            "uncles": [], "transactions": [],
        })
    }

    /// Answers every call a manager transaction makes, but never has a receipt for it, as for a
    /// transaction the mempool dropped. Keeps the bytes of every broadcast, which all take nonce 7.
    struct NeverMinedResponder {
        broadcasts: Arc<std::sync::Mutex<Vec<Vec<u8>>>>,
    }

    impl Respond for NeverMinedResponder {
        fn respond(&self, request: &Request) -> ResponseTemplate {
            let body: serde_json::Value =
                serde_json::from_slice(&request.body).expect("JSON-RPC request body");
            let result = match body["method"].as_str().unwrap_or_default() {
                "eth_estimateGas" => serde_json::json!("0x30000"),
                "eth_maxPriorityFeePerGas" => serde_json::json!("0x1"),
                "eth_getTransactionCount" => serde_json::json!("0x7"),
                "eth_sendRawTransaction" => {
                    let raw = body["params"][0].as_str().expect("raw tx");
                    let bytes = thegraph_core::alloy::primitives::hex::decode(raw).expect("hex");
                    let hash = thegraph_core::alloy::primitives::keccak256(&bytes);
                    self.broadcasts.lock().unwrap().push(bytes);
                    serde_json::json!(format!("{hash:#x}"))
                }
                "eth_getBlockByNumber" => block_1(),
                "eth_getTransactionReceipt" => serde_json::Value::Null,
                other => panic!("unexpected method {other}"),
            };
            ResponseTemplate::new(200).set_body_json(serde_json::json!({
                "jsonrpc": "2.0",
                "id": body["id"],
                "result": result,
            }))
        }
    }

    async fn client_whose_tx_mines(
        succeeded: bool,
    ) -> (
        AlloyChainClient,
        MockServer,
        Arc<std::sync::Mutex<Option<B256>>>,
    ) {
        let broadcast = Arc::new(std::sync::Mutex::new(None));
        let server = MockServer::start().await;
        Mock::given(method("POST"))
            .respond_with(MinedResponder {
                succeeded,
                broadcast: broadcast.clone(),
            })
            .mount(&server)
            .await;
        let client = client_over(vec![server.uri().parse().expect("provider URL")]);
        (client, server, broadcast)
    }

    /// A reconcile that reverted on-chain must not be reported as done: the reconciler
    /// counts and logs what this returns, and a reverted call reclaimed nothing.
    #[tokio::test]
    async fn reconcile_provider_reports_a_reverted_transaction() {
        let recorder = crate::telemetry::recorder().unwrap();
        let handle = recorder.handle();
        let _local = metrics::set_default_local_recorder(&recorder);
        let (client, _server, _broadcast) = client_whose_tx_mines(false).await;

        let result = client
            .reconcile_provider(Address::repeat_byte(0x11), Address::repeat_byte(0x44))
            .await;

        assert!(
            matches!(result, Err(ChainClientError::TxReverted { .. })),
            "got {result:?}"
        );
        let rendered = handle.render();
        assert_eq!(
            crate::test_support::metric_value(
                &rendered,
                crate::telemetry::TRANSACTIONS,
                &[("call", "reconcile_provider"), ("outcome", "reverted")],
            ),
            Some(1.0),
            "{rendered}"
        );
    }

    #[tokio::test]
    async fn reconcile_provider_returns_the_hash_once_mined() {
        let (client, _server, broadcast) = client_whose_tx_mines(true).await;

        let tx_hash = client
            .reconcile_provider(Address::repeat_byte(0x11), Address::repeat_byte(0x44))
            .await
            .expect("a mined reconcile succeeds");

        assert_eq!(
            tx_hash,
            *broadcast.lock().unwrap(),
            "the hash of what was broadcast"
        );
    }

    /// Answers the manager's escrow views as a manager whose provider list is `providers`
    /// would. A `None` entry reverts, as a read past the end of a list that shrank does.
    struct ManagerViewsResponder {
        providers: Vec<Option<Address>>,
    }

    impl Default for ManagerViewsResponder {
        /// A manager tracking 2 providers.
        fn default() -> Self {
            Self {
                providers: vec![
                    Some(Address::repeat_byte(0x10)),
                    Some(Address::repeat_byte(0x11)),
                ],
            }
        }
    }

    impl Respond for ManagerViewsResponder {
        fn respond(&self, request: &Request) -> ResponseTemplate {
            let body: serde_json::Value =
                serde_json::from_slice(&request.body).expect("JSON-RPC request body");
            assert_eq!(body["method"], "eth_call", "only views are expected");
            let input = body["params"][0]["input"]
                .as_str()
                .or_else(|| body["params"][0]["data"].as_str())
                .expect("calldata");
            let data = thegraph_core::alloy::primitives::hex::decode(input).expect("hex");
            let selector: [u8; 4] = data[..4].try_into().expect("selector");

            let output = if selector == IRecurringAgreementManager::getProviderCountCall::SELECTOR {
                IRecurringAgreementManager::getProviderCountCall::abi_encode_returns(&U256::from(
                    self.providers.len(),
                ))
            } else if selector == IRecurringAgreementManager::getProviderAtCall::SELECTOR {
                let call = IRecurringAgreementManager::getProviderAtCall::abi_decode(&data)
                    .expect("getProviderAt args");
                let entry = usize::try_from(call.index)
                    .ok()
                    .and_then(|index| self.providers.get(index).copied().flatten());
                let Some(provider) = entry else {
                    return ResponseTemplate::new(200).set_body_json(serde_json::json!({
                        "jsonrpc": "2.0",
                        "id": body["id"],
                        "error": { "code": 3, "message": "execution reverted" },
                    }));
                };
                IRecurringAgreementManager::getProviderAtCall::abi_encode_returns(&provider)
            } else if selector == IRecurringAgreementManager::getAgreementCountCall::SELECTOR {
                IRecurringAgreementManager::getAgreementCountCall::abi_encode_returns(&U256::from(
                    1,
                ))
            } else if selector == IRecurringAgreementManager::getAgreementAtCall::SELECTOR {
                IRecurringAgreementManager::getAgreementAtCall::abi_encode_returns(
                    &FixedBytes::<16>::repeat_byte(0xe0),
                )
            } else if selector == IRecurringCollector::getMaxNextClaimCall::SELECTOR {
                IRecurringCollector::getMaxNextClaimCall::abi_encode_returns(&U256::ZERO)
            } else if selector == IRecurringAgreementManager::getEscrowAccountCall::SELECTOR {
                IRecurringAgreementManager::getEscrowAccountCall::abi_encode_returns(
                    &IRecurringAgreementManager::EscrowAccount {
                        balance: U256::from(100),
                        tokensThawing: U256::from(40),
                        thawEndTimestamp: U256::from(1_234),
                    },
                )
            } else {
                panic!("unexpected call {}", input)
            };
            ResponseTemplate::new(200).set_body_json(serde_json::json!({
                "jsonrpc": "2.0",
                "id": body["id"],
                "result": format!("0x{}", thegraph_core::alloy::primitives::hex::encode(output)),
            }))
        }
    }

    /// Answers as an endpoint whose latest block is `head`, reporting `state` for any
    /// agreement read at that block.
    struct AgreementStateResponder {
        head: AtomicU64,
        /// Blocks the endpoint gains each time it reports its head.
        catch_up: u64,
        state: u16,
    }

    impl Respond for AgreementStateResponder {
        fn respond(&self, request: &Request) -> ResponseTemplate {
            let body: serde_json::Value =
                serde_json::from_slice(&request.body).expect("JSON-RPC request body");
            let result = match body["method"].as_str().unwrap_or_default() {
                "eth_blockNumber" => {
                    let head = self.head.fetch_add(self.catch_up, Ordering::SeqCst);
                    format!("{head:#x}")
                }
                "eth_call" => {
                    let at = body["params"][1].as_str().expect("a block number");
                    let at = u64::from_str_radix(at.trim_start_matches("0x"), 16).expect("hex");
                    assert!(
                        at <= self.head.load(Ordering::SeqCst),
                        "read at a block the endpoint has"
                    );
                    let details = IRecurringCollector::AgreementDetails {
                        agreementId: FixedBytes::<16>::ZERO,
                        payer: Address::ZERO,
                        dataService: Address::ZERO,
                        serviceProvider: Address::ZERO,
                        versionHash: B256::ZERO,
                        state: self.state,
                    };
                    let output =
                        IRecurringCollector::getAgreementDetailsCall::abi_encode_returns(&details);
                    format!(
                        "0x{}",
                        thegraph_core::alloy::primitives::hex::encode(output)
                    )
                }
                other => panic!("unexpected call {other}"),
            };
            ResponseTemplate::new(200).set_body_json(serde_json::json!({
                "jsonrpc": "2.0",
                "id": body["id"],
                "result": result,
            }))
        }
    }

    async fn server_at_block(head: u64, state: u16) -> MockServer {
        server_catching_up(head, 0, state).await
    }

    async fn server_catching_up(head: u64, catch_up: u64, state: u16) -> MockServer {
        let server = MockServer::start().await;
        Mock::given(method("POST"))
            .respond_with(AgreementStateResponder {
                head: AtomicU64::new(head),
                catch_up,
                state,
            })
            .mount(&server)
            .await;
        server
    }

    #[tokio::test]
    async fn waits_for_an_endpoint_a_block_behind_to_catch_up() {
        // Hosted endpoints spread calls across nodes, so one a block behind is routine
        // rather than a reason to give up on the endpoint.
        let endpoint = server_catching_up(94, 1, STATE_REGISTERED | STATE_ACCEPTED).await;
        let client = client_over_retrying(vec![endpoint.uri().parse().expect("provider URL")], 1);
        client.note_block(95);

        let live = client
            .agreement_on_chain(&[0xab; 16])
            .await
            .expect("read once the endpoint caught up")
            .is_live();

        assert!(live);
    }

    /// How many of `requests` called `method`.
    fn calls_to(requests: &[wiremock::Request], method: &str) -> usize {
        requests
            .iter()
            .filter(|r| {
                let body: serde_json::Value =
                    serde_json::from_slice(&r.body).expect("JSON-RPC request body");
                body["method"] == method
            })
            .count()
    }

    #[tokio::test]
    async fn reads_in_quick_succession_ask_for_the_latest_block_once() {
        let endpoint = server_at_block(100, STATE_REGISTERED).await;
        let client = client_over(vec![endpoint.uri().parse().expect("provider URL")]);

        for _ in 0..3 {
            client.agreement_on_chain(&[0xab; 16]).await.expect("read");
        }

        let requests = endpoint.received_requests().await.unwrap_or_default();
        assert_eq!(calls_to(&requests, "eth_blockNumber"), 1);
        assert_eq!(calls_to(&requests, "eth_call"), 3);
    }

    #[test]
    fn reuses_an_endpoints_latest_block_for_a_second_unless_forgotten() {
        let asked_at = Instant::now();
        let heads = EndpointHeads::new(2);
        heads.remember(0, 100, asked_at);

        let soon = asked_at + Duration::from_millis(900);
        assert_eq!(heads.fresh(0, soon), Some(100));
        assert_eq!(heads.fresh(0, asked_at + HEAD_REUSE), None, "asked again");
        assert_eq!(heads.fresh(1, soon), None, "each endpoint gives its own");

        heads.forget(0);
        assert_eq!(heads.fresh(0, soon), None, "asked again after a failure");
    }

    #[tokio::test]
    async fn asks_for_the_latest_block_again_once_a_newer_one_is_seen() {
        // As when dipper's own transaction has just mined: the read must not come from before it.
        let endpoint = server_catching_up(100, 1, STATE_REGISTERED).await;
        let client = client_over(vec![endpoint.uri().parse().expect("provider URL")]);
        client.agreement_on_chain(&[0xab; 16]).await.expect("read");
        trust_block(&client, 101);

        client.agreement_on_chain(&[0xab; 16]).await.expect("read");

        let requests = endpoint.received_requests().await.unwrap_or_default();
        assert_eq!(calls_to(&requests, "eth_blockNumber"), 2);
    }

    #[tokio::test]
    async fn asks_for_the_latest_block_again_after_a_failed_read() {
        // The endpoint may have answered from a node that lacks the block it gave.
        let endpoint = server_at_block(100, STATE_REGISTERED).await;
        Mock::given(method("POST"))
            .and(body_partial_json(
                serde_json::json!({ "method": "eth_call" }),
            ))
            .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({
                "jsonrpc": "2.0",
                "id": 0,
                "error": { "code": -32000, "message": "missing trie node" },
            })))
            .up_to_n_times(1)
            .with_priority(1)
            .mount(&endpoint)
            .await;
        let client = client_over(vec![endpoint.uri().parse().expect("provider URL")]);
        let failed = client.agreement_on_chain(&[0xab; 16]).await;
        assert!(failed.is_err(), "got {failed:?}");

        client.agreement_on_chain(&[0xab; 16]).await.expect("read");

        let requests = endpoint.received_requests().await.unwrap_or_default();
        assert_eq!(calls_to(&requests, "eth_blockNumber"), 2);
    }

    #[tokio::test]
    async fn never_reads_an_agreement_from_an_endpoint_behind_a_block_already_seen() {
        // The lagging endpoint still shows the offer it hasn't seen accepted and cancelled.
        let lagging = server_at_block(90, STATE_REGISTERED).await;
        let current =
            server_at_block(100, STATE_REGISTERED | STATE_ACCEPTED | STATE_NOTICE_GIVEN).await;
        let client = client_over(vec![
            lagging.uri().parse().expect("provider URL"),
            current.uri().parse().expect("provider URL"),
        ]);
        // Not yet confirmed, as after a restart: a lagging endpoint is refused all the same.
        client.note_block(95);

        let live = client
            .agreement_on_chain(&[0xab; 16])
            .await
            .expect("read")
            .is_live();

        assert!(!live, "read from the endpoint that has reached block 95");
        assert_eq!(client.seen_block().number, 100);
    }

    #[tokio::test]
    async fn fails_a_read_rather_than_answer_from_endpoints_all_behind() {
        let lagging = server_at_block(90, STATE_REGISTERED).await;
        let client = client_over(vec![lagging.uri().parse().expect("provider URL")]);
        client.note_block(95);

        let read = client.agreement_on_chain(&[0xab; 16]).await;

        assert!(read.is_err(), "got {read:?}");
    }

    #[tokio::test]
    async fn skips_an_endpoint_too_far_ahead_to_be_real() {
        // Otherwise its block would refuse every read from the endpoints that are right.
        let faulty = server_at_block(100 + WEEK_OF_BLOCKS + 1_000, STATE_REGISTERED).await;
        let current =
            server_at_block(150, STATE_REGISTERED | STATE_ACCEPTED | STATE_NOTICE_GIVEN).await;
        let client = client_over(vec![
            faulty.uri().parse().expect("provider URL"),
            current.uri().parse().expect("provider URL"),
        ]);
        trust_block(&client, 100);

        let live = client
            .agreement_on_chain(&[0xab; 16])
            .await
            .expect("read")
            .is_live();

        assert!(!live, "read from the endpoint at block 150");
        assert_eq!(client.seen_block().number, 150);
    }

    /// Set the newest block seen as a confirmed one, as a receipt for dipper's transaction does.
    fn trust_block(client: &AlloyChainClient, block: u64) {
        client.seen_block().confirm(block, Instant::now());
    }

    #[tokio::test]
    async fn takes_the_first_block_after_a_restart_however_far_ahead() {
        // Dipper may have been down for over a week.
        let endpoint = server_at_block(WEEK_OF_BLOCKS * 3, STATE_REGISTERED).await;
        let client = client_over(vec![endpoint.uri().parse().expect("provider URL")]);

        client
            .agreement_on_chain(&[0xab; 16])
            .await
            .expect("read")
            .is_live();

        assert_eq!(client.seen_block().number, WEEK_OF_BLOCKS * 3);
    }

    #[test]
    fn ignores_a_receipt_block_too_far_ahead_to_be_real() {
        let client = client_over(vec!["http://127.0.0.1:1".parse().expect("provider URL")]);
        trust_block(&client, 100);

        client.note_block(100 + WEEK_OF_BLOCKS + 1);
        assert_eq!(client.seen_block().number, 100);

        client.note_block(100 + WEEK_OF_BLOCKS);
        assert_eq!(client.seen_block().number, 100 + WEEK_OF_BLOCKS);
    }

    #[test]
    fn believes_a_week_of_blocks_ahead_plus_what_the_chain_added_since() {
        // A quiet spell with no reads mustn't make the chain's real progress look faulty.
        let now = Instant::now();
        let seen = SeenBlock {
            number: 100,
            moved_at: now.checked_sub(Duration::from_secs(600)).expect("instant"),
            confirmed: true,
            cross_checked_at: None,
            jump_reported: false,
        };

        assert_eq!(seen.bounds(now), (100, 100 + WEEK_OF_BLOCKS + 2_400));
        assert_eq!(SeenBlock::new().bounds(now), (0, u64::MAX));
    }

    #[tokio::test]
    async fn says_whether_any_receipt_check_was_answered() {
        // A receipt that was never seen only shows the chain didn't mine it when an endpoint
        // answered; when every check failed, an outage may be hiding one that did.
        let empty = MockServer::start().await;
        Mock::given(method("POST"))
            .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({
                "jsonrpc": "2.0",
                "id": 0,
                "result": null,
            })))
            .mount(&empty)
            .await;
        let down = server_answering_500().await;
        let wait = Duration::from_millis(100);

        for (server, answered) in [(empty, true), (down, false)] {
            let client = client_over(vec![server.uri().parse().expect("provider URL")]);
            let found = client
                .wait_for_receipt(B256::repeat_byte(0x01), wait)
                .await
                .expect("waited");

            assert!(
                matches!(found, ReceiptWait::NotSeen { checked } if checked == answered),
                "answered: {answered}"
            );
        }
    }

    #[test]
    fn never_goes_back_even_before_it_is_confirmed() {
        // So a read just after dipper's cancel mined can't come from an endpoint behind it.
        let now = Instant::now();
        let mut seen = SeenBlock::new();
        assert_eq!(seen.advance(100, now, false), Noted::Taken);
        assert_eq!(seen.advance(90, now, false), Noted::Taken);

        assert_eq!(seen.bounds(now), (100, u64::MAX));
    }

    #[test]
    fn refuses_blocks_far_ahead_only_once_confirmed() {
        // An endpoint stuck far behind may answer first after a restart; refusing what is
        // far ahead of its block would shut out every endpoint that is right.
        let now = Instant::now();
        let mut seen = SeenBlock::new();
        let real = 1_000 + WEEK_OF_BLOCKS * 3;
        assert_eq!(seen.advance(1_000, now, false), Noted::Taken);
        assert_eq!(
            seen.advance(real, now, false),
            Noted::Taken,
            "taken while unconfirmed"
        );

        seen.confirm(real, now);

        assert_eq!(
            seen.advance(real + WEEK_OF_BLOCKS * 2, now, false),
            Noted::TooFarAhead
        );
        assert_eq!(seen.bounds(now).0, real);
    }

    #[test]
    fn waits_for_2_endpoints_to_agree_before_a_jump_past_a_confirmed_block() {
        // 1 faulty endpoint moving it far ahead would have every endpoint that is right
        // refused as behind, for as long as the real chain takes to catch up.
        let now = Instant::now();
        let mut seen = SeenBlock::new();
        let real = 5_000_000;
        seen.confirm(real, now);
        let jump = real + AGREE_WITHIN_BLOCKS + 1_000;

        assert_eq!(seen.advance(real + 10, now, false), Noted::Taken);
        assert_eq!(seen.advance(jump, now, false), Noted::Unagreed);
        assert_eq!(seen.bounds(now).0, real + 10);
        assert!(seen.cross_check_due(now), "the endpoints are asked");

        seen.confirm(jump, now);

        assert_eq!(seen.bounds(now).0, jump, "taken once 2 agree");
        assert!(!seen.cross_check_due(now + CROSS_CHECK_INTERVAL));
        assert_eq!(
            seen.advance(jump + AGREE_WITHIN_BLOCKS + 1, now, true),
            Noted::Taken,
            "the only endpoint has no other to agree with"
        );
    }

    #[test]
    fn a_confirmed_block_replaces_one_far_ahead_that_was_never_confirmed() {
        let now = Instant::now();
        let mut seen = SeenBlock::new();
        let real = 5_000_000;
        assert_eq!(
            seen.advance(real + WEEK_OF_BLOCKS * 10, now, false),
            Noted::Taken
        );

        seen.confirm(real, now);

        assert_eq!(seen.bounds(now).0, real);
    }

    #[test]
    fn agrees_on_the_head_most_endpoints_share() {
        let real = 5_000_000;
        assert_eq!(agreed_head(vec![1_000, real, real + 3]), Some(real + 3));
        assert_eq!(
            agreed_head(vec![real + WEEK_OF_BLOCKS, real + 2, real]),
            Some(real + 2)
        );
        assert_eq!(agreed_head(vec![1_000, real]), None, "2 that disagree");
        assert_eq!(agreed_head(vec![real]), None, "1 can't agree with itself");
    }

    #[test]
    fn a_faulty_endpoint_well_ahead_neither_agrees_nor_moves_a_confirmed_block() {
        // Its block taken as seen would have the endpoints that are right refused as behind
        // until the chain caught up with it: 10,000 blocks is about 42 minutes.
        let now = Instant::now();
        let real = 5_000_000;
        let faulty = real + 10_000;
        assert_eq!(agreed_head(vec![real, real + 2, faulty]), Some(real + 2));

        let mut seen = SeenBlock::new();
        seen.confirm(real, now);
        assert_eq!(seen.advance(faulty, now, false), Noted::Unagreed);
        assert_eq!(seen.bounds(now).0, real);
    }

    #[test]
    fn a_block_from_a_faulty_endpoint_well_ahead_is_replaced_once_confirmed() {
        // After a restart the faulty endpoint may answer first, before anything is confirmed.
        let now = Instant::now();
        let real = 5_000_000;
        let mut seen = SeenBlock::new();
        assert_eq!(seen.advance(real + 10_000, now, false), Noted::Taken);

        seen.confirm(real, now);

        assert_eq!(seen.bounds(now).0, real);
    }

    #[test]
    fn takes_the_higher_block_from_2_endpoints_that_disagree() {
        // Which is right can't be told, so 1 stuck far behind is refused, and so is a right one
        // behind 1 faulty far ahead, until a receipt replaces its block.
        let now = Instant::now();
        let real = 5_000_000;
        let stuck = real - 10_000;
        let faulty = real + 10_000;
        assert_eq!(agreed_head(vec![stuck, real]), None);
        assert_eq!(agreed_head(vec![real, faulty]), None);

        let mut seen = SeenBlock::new();
        assert_eq!(seen.advance(stuck, now, false), Noted::Taken);
        assert_eq!(seen.advance(real, now, false), Noted::Taken);
        assert_eq!(seen.bounds(now).0, real, "the stuck one is refused");
        assert_eq!(seen.advance(faulty, now, false), Noted::Taken);
        assert_eq!(seen.bounds(now).0, faulty, "the right one is refused");

        seen.confirm(real + 4, now);
        assert_eq!(seen.bounds(now).0, real + 4);
    }

    #[test]
    fn takes_the_few_blocks_endpoints_that_are_right_differ_by() {
        let now = Instant::now();
        let real = 5_000_000;
        let minute_ahead = real + AGREE_WITHIN_BLOCKS;
        assert_eq!(agreed_head(vec![real, real + 3]), Some(real + 3));
        assert_eq!(agreed_head(vec![real, minute_ahead]), Some(minute_ahead));

        let mut seen = SeenBlock::new();
        assert_eq!(seen.advance(minute_ahead, now, false), Noted::Taken);
        seen.confirm(real, now);
        assert_eq!(
            seen.bounds(now).0,
            minute_ahead,
            "a lead of a minute is kept"
        );

        let mut seen = SeenBlock::new();
        seen.confirm(real, now);
        assert_eq!(seen.advance(real + 40, now, false), Noted::Taken);
        assert_eq!(seen.advance(minute_ahead + 40, now, false), Noted::Taken);

        // 10 quiet minutes, in which the chain can add 2,400 blocks.
        let mut quiet = SeenBlock {
            number: real,
            moved_at: now.checked_sub(Duration::from_secs(600)).expect("instant"),
            confirmed: true,
            cross_checked_at: None,
            jump_reported: false,
        };
        assert_eq!(quiet.advance(real + 2_400 + 40, now, false), Noted::Taken);
    }

    #[tokio::test]
    async fn a_faulty_endpoint_well_ahead_does_not_shut_out_the_ones_that_are_right() {
        let real = 5_000_000;
        let ended = STATE_REGISTERED | STATE_ACCEPTED | STATE_NOTICE_GIVEN;
        let right = server_at_block(real, ended).await;
        let also_right = server_at_block(real, ended).await;
        let faulty = server_at_block(real + 10_000, STATE_REGISTERED).await;
        let client = client_over(vec![
            right.uri().parse().expect("provider URL"),
            also_right.uri().parse().expect("provider URL"),
            faulty.uri().parse().expect("provider URL"),
        ]);
        // The faulty endpoint answered first after a restart.
        client.note_block(real + 10_000);

        let live = client
            .agreement_on_chain(&[0xab; 16])
            .await
            .expect("read")
            .is_live();

        assert!(!live, "read from an endpoint that is right");
        assert!(client.seen_block().confirmed);
        assert_eq!(client.seen_block().number, real);
    }

    #[tokio::test]
    async fn confirms_the_newest_block_from_endpoints_that_agree() {
        // The first endpoint is stuck far behind; the other 2 agree, so it is passed over
        // rather than read from.
        let stuck = server_at_block(1_000, STATE_REGISTERED).await;
        let ended = STATE_REGISTERED | STATE_ACCEPTED | STATE_NOTICE_GIVEN;
        let current = server_at_block(5_000_002, ended).await;
        let also_current = server_at_block(5_000_002, ended).await;
        let client = client_over(vec![
            stuck.uri().parse().expect("provider URL"),
            current.uri().parse().expect("provider URL"),
            also_current.uri().parse().expect("provider URL"),
        ]);

        let live = client
            .agreement_on_chain(&[0xab; 16])
            .await
            .expect("read")
            .is_live();

        assert!(!live, "read from an endpoint that is right");
        assert!(client.seen_block().confirmed);
        assert_eq!(client.seen_block().number, 5_000_002);
    }

    #[test]
    fn alerts_only_when_every_attempt_is_refused_far_off() {
        let far = Refusals::new();
        assert!(far.behind(100, 100 + ALERT_GAP_BLOCKS + 1).is_err());
        assert!(far.all_far_off());

        let near = Refusals::new();
        assert!(near.behind(97, 100).is_err());
        assert!(!near.all_far_off(), "a few blocks of lag clears by itself");

        // A primary that is down while a fallback lags is an outage, not a wrong block.
        let outage = Refusals::new();
        assert!(outage.behind(100, 100 + ALERT_GAP_BLOCKS + 1).is_err());
        let failed: Result<(), TransportError> = Err(TransportErrorKind::custom_str("down"));
        assert!(outage.other(failed).is_err());
        assert!(!outage.all_far_off());

        assert!(!Refusals::new().all_far_off(), "none refused");
    }

    async fn client_over_manager(
        responder: ManagerViewsResponder,
    ) -> (AlloyChainClient, MockServer) {
        let server = MockServer::start().await;
        Mock::given(method("POST"))
            .respond_with(responder)
            .mount(&server)
            .await;
        let client = client_over(vec![server.uri().parse().expect("provider URL")]);
        (client, server)
    }

    #[tokio::test]
    async fn reads_the_providers_and_escrow_the_manager_tracks() {
        let (client, _server) = client_over_manager(ManagerViewsResponder::default()).await;

        let tracked = client
            .tracked_providers(Address::repeat_byte(0x11))
            .await
            .expect("providers");
        let account = client
            .escrow_account(Address::repeat_byte(0x11), tracked.providers[0])
            .await
            .expect("escrow account");

        assert_eq!(
            tracked,
            TrackedProviders {
                providers: vec![Address::repeat_byte(0x10), Address::repeat_byte(0x11)],
                complete: true,
            }
        );
        assert_eq!(
            account,
            EscrowAccount {
                balance: U256::from(100),
                tokens_thawing: U256::from(40),
                thaw_end_timestamp: U256::from(1_234),
            }
        );
    }

    #[tokio::test]
    async fn reads_the_agreements_the_manager_tracks() {
        let server = MockServer::start().await;
        Mock::given(method("POST"))
            .respond_with(ManagerViewsResponder::default())
            .mount(&server)
            .await;
        let client = client_over(vec![server.uri().parse().expect("provider URL")]);
        let (collector, provider) = (Address::repeat_byte(0x11), Address::repeat_byte(0x44));

        let count = client
            .tracked_agreement_count(collector, provider)
            .await
            .expect("count");
        let id = client
            .tracked_agreement_at(collector, provider, 0)
            .await
            .expect("agreement id");
        let claim = client.max_next_claim(collector, &id).await.expect("claim");

        assert_eq!((count, id, claim), (1, [0xe0; 16], U256::ZERO));
    }

    /// Offers and cancels share the receipt check with the reconciles, each counted under its own
    /// label.
    #[tokio::test]
    async fn offer_and_cancel_report_a_reverted_transaction_under_their_own_label() {
        let recorder = crate::telemetry::recorder().unwrap();
        let handle = recorder.handle();
        let _local = metrics::set_default_local_recorder(&recorder);
        let (client, _server, _broadcast) = client_whose_tx_mines(false).await;

        let rca = RecurringCollectionAgreement {
            deadline: 0,
            endsAt: 0,
            payer: Address::ZERO,
            dataService: Address::ZERO,
            serviceProvider: Address::ZERO,
            maxInitialTokens: U256::ZERO,
            maxOngoingTokensPerSecond: U256::ZERO,
            minSecondsPerCollection: 0,
            maxSecondsPerCollection: 0,
            conditions: 0,
            nonce: U256::ZERO,
            metadata: Default::default(),
        };
        let offered = client.offer_via_manager(&rca).await;
        let cancelled = client
            .cancel_via_manager(Address::repeat_byte(0x11), &[0xe0; 16], B256::ZERO, 0)
            .await;

        assert!(
            matches!(offered, Err(ChainClientError::TxReverted { .. })),
            "got {offered:?}"
        );
        assert!(
            matches!(cancelled, Err(ChainClientError::TxReverted { .. })),
            "got {cancelled:?}"
        );
        let rendered = handle.render();
        for call in ["offer", "cancel"] {
            assert_eq!(
                crate::test_support::metric_value(
                    &rendered,
                    crate::telemetry::TRANSACTIONS,
                    &[("call", call), ("outcome", "reverted")],
                ),
                Some(1.0),
                "{rendered}"
            );
        }
    }

    #[tokio::test]
    async fn cancel_returns_the_hash_once_mined() {
        let (client, _server, broadcast) = client_whose_tx_mines(true).await;

        let tx_hash = client
            .cancel_via_manager(Address::repeat_byte(0x11), &[0xe0; 16], B256::ZERO, 0)
            .await
            .expect("a mined cancel succeeds");

        assert_eq!(
            tx_hash,
            *broadcast.lock().unwrap(),
            "the hash of what was broadcast"
        );
    }

    /// A cancel never seen to mine is reported as dropped, not done, and a transfer to itself
    /// fills its nonce so later transactions are not stuck behind it. Real time, since pausing
    /// it jumps the clock to the request timeout, so this waits out the 15s receipt poll.
    #[tokio::test]
    async fn a_cancel_never_seen_to_mine_is_dropped_and_its_nonce_filled() {
        use thegraph_core::alloy::{
            consensus::{Transaction as _, TxEnvelope},
            eips::eip2718::Decodable2718 as _,
        };

        let recorder = crate::telemetry::recorder().unwrap();
        let handle = recorder.handle();
        let _local = metrics::set_default_local_recorder(&recorder);
        let broadcasts = Arc::new(std::sync::Mutex::new(Vec::new()));
        let server = MockServer::start().await;
        Mock::given(method("POST"))
            .respond_with(NeverMinedResponder {
                broadcasts: broadcasts.clone(),
            })
            .mount(&server)
            .await;
        let client = client_over(vec![server.uri().parse().expect("provider URL")]);

        let result = client
            .cancel_via_manager(Address::repeat_byte(0x11), &[0xe0; 16], B256::ZERO, 0)
            .await;

        let broadcasts = broadcasts.lock().unwrap().clone();
        let [cancel, fill] = broadcasts.as_slice() else {
            panic!(
                "expected the cancel and the nonce fill, got {} broadcasts",
                broadcasts.len()
            );
        };
        let cancel_hash = thegraph_core::alloy::primitives::keccak256(cancel);
        assert!(
            matches!(
                result,
                Err(ChainClientError::TxDropped { tx_hash, receipt_checked: true })
                    if tx_hash == cancel_hash
            ),
            "got {result:?}"
        );
        let fill = TxEnvelope::decode_2718(&mut fill.as_slice()).expect("signed fill");
        let cancel = TxEnvelope::decode_2718(&mut cancel.as_slice()).expect("signed cancel");
        assert_eq!(
            (cancel.nonce(), fill.nonce()),
            (7, 7),
            "the fill takes the cancel's nonce"
        );
        assert_eq!(
            fill.to(),
            Some(client.inner.signer.address()),
            "a transfer to itself"
        );
        let rendered = handle.render();
        assert_eq!(
            crate::test_support::metric_value(
                &rendered,
                crate::telemetry::TRANSACTIONS,
                &[("call", "cancel"), ("outcome", "dropped")],
            ),
            Some(1.0),
            "{rendered}"
        );
    }

    #[tokio::test]
    async fn reconcile_agreement_reports_a_reverted_transaction() {
        let (client, _server, _broadcast) = client_whose_tx_mines(false).await;

        let result = client
            .reconcile_agreement(Address::repeat_byte(0x11), &[0xe0; 16])
            .await;

        assert!(
            matches!(result, Err(ChainClientError::TxReverted { .. })),
            "got {result:?}"
        );
    }

    #[tokio::test]
    async fn reconcile_agreement_returns_the_hash_once_mined() {
        let (client, _server, broadcast) = client_whose_tx_mines(true).await;

        let tx_hash = client
            .reconcile_agreement(Address::repeat_byte(0x11), &[0xe0; 16])
            .await
            .expect("a mined reconcile succeeds");

        assert_eq!(
            tx_hash,
            *broadcast.lock().unwrap(),
            "the hash of what was broadcast"
        );
    }

    /// The list can shrink between reading its length and reading an entry, so a failed
    /// read keeps the providers read before it rather than failing the whole sweep.
    #[tokio::test]
    async fn tracked_providers_keeps_what_was_read_before_a_failed_read() {
        let (client, _server) = client_over_manager(ManagerViewsResponder {
            providers: vec![Some(Address::repeat_byte(0x10)), None],
        })
        .await;

        let tracked = client
            .tracked_providers(Address::repeat_byte(0x11))
            .await
            .expect("the providers read before the failure");

        assert_eq!(
            tracked,
            TrackedProviders {
                providers: vec![Address::repeat_byte(0x10)],
                complete: false,
            }
        );
    }

    /// An entry can move within the list mid-read and turn up twice; list it once, and
    /// report the list as incomplete, since the move may have hidden another entry.
    #[tokio::test]
    async fn tracked_providers_lists_a_provider_read_twice_once() {
        let (client, _server) = client_over_manager(ManagerViewsResponder {
            providers: vec![
                Some(Address::repeat_byte(0x10)),
                Some(Address::repeat_byte(0x11)),
                Some(Address::repeat_byte(0x10)),
            ],
        })
        .await;

        let tracked = client
            .tracked_providers(Address::repeat_byte(0x11))
            .await
            .expect("providers");

        assert_eq!(
            tracked,
            TrackedProviders {
                providers: vec![Address::repeat_byte(0x10), Address::repeat_byte(0x11)],
                complete: false,
            }
        );
    }
}
