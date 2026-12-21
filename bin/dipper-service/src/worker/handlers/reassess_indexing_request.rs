use std::{
    collections::{BTreeMap, HashMap, HashSet},
    sync::Arc,
    time::Duration,
};

use dipper_core::{ids::IndexingRequestId, time::now_secs};
use dipper_iisa::{
    CandidateSelection, PriceCeilings, SelectedIndexer, SelectionContext, SelectionError,
};
use dipper_producer::{events::SubgraphIndexingAgreementEventsProducer, proto};
use graph_networks_registry::NetworksRegistry;
use jsonrpsee::core::Serialize;
use serde::Deserialize;
use thegraph_core::{
    DeploymentId, IndexerId,
    alloy::primitives::{ChainId, U256},
};

use super::{
    selection_context::{add_declined, gather_selection_context},
    selection_helpers::price_ceilings_for,
};
use crate::{
    chain_client::ChainClient,
    config::{IndexingAgreementChainPrices, IndexingAgreementConfig},
    indexer_rpc_client::compute_on_chain_id,
    network::{
        provider::NetworkProviderService,
        service::{
            chain_listener::ChainListenerStateRegistry, entity_count_cache::EntityCountCache,
        },
    },
    new_key_wait::KeyWait,
    registry::{
        AgreementRegistry, IndexerDenylistRegistry, IndexingAgreementStatus,
        IndexingAgreementTerms, IndexingAgreementTermsMetadata, IndexingRequestRegistry,
        IndexingRequestStatus, NewAgreementParams, PendingCancellationRegistry,
    },
    signing::eip712::Eip712Signer,
    worker::{
        DipsAcceptingCache, UnresponsiveBreaker,
        result::{JobError, JobResult},
        service::{JobPriority, WorkerQueue},
    },
};

/// RCA `conditions` bit that flags the RecurringAgreementManager contract as the
/// agreement owner. Matches the on-chain `uint16` width.
const CONDITION_AGREEMENT_OWNER: u16 = 1u16 << 1;

pub struct Ctx<R, W, I, T> {
    pub signer: Arc<Eip712Signer>,
    pub agreement_conf: Arc<IndexingAgreementConfig>,
    /// EIP-712 domain the RCA terms hash stored as `terms_version_hash` is computed under.
    pub rca_domain: Arc<std::sync::RwLock<thegraph_core::alloy::sol_types::Eip712Domain>>,
    pub chain_price: Arc<BTreeMap<ChainId, IndexingAgreementChainPrices>>,
    pub registry: R,
    pub network: NetworkProviderService,
    pub queue: W,
    pub iisa: I,
    pub chain_client: T,
    pub networks_registry: Arc<NetworksRegistry>,
    pub additional_networks: Arc<BTreeMap<ChainId, String>>,
    pub entity_count_cache: EntityCountCache,
    pub chain_listener_notify: Arc<tokio::sync::Notify>,
    /// When true, take agreement deadlines from chain time rather than the wall clock: the live
    /// chain head, or else the newest block time the chain listener read. See
    /// `ChainListenerConfig::bypass_chain_clock_defenses` for why and the risks.
    pub bypass_chain_clock_defenses: bool,
    /// Chain ID whose chain listener state gives that fallback time. `None` leaves the wall clock
    /// as the only fallback, with a warning.
    pub chain_listener_chain_id: Option<u64>,
    /// Global reassess lock; only one reassessment runs at a time across all
    /// worker loops (see `crate::worker::context::ReassessLock`).
    pub reassess_lock: crate::worker::context::ReassessLock,
    /// Mass-unresponsive circuit breaker (see its module).
    pub unresponsive_breaker: Arc<UnresponsiveBreaker>,
    /// Cache of IISA's DIPs-accepting set (the breaker's denominator).
    pub dips_accepting_cache: DipsAcceptingCache,
    /// Until when dipper makes no offers, as indexers may not trust its key yet.
    pub new_key_wait: KeyWait,
    pub subgraph_indexing_agreements_events_emitter:
        Arc<dyn SubgraphIndexingAgreementEventsProducer>,
}

/// Reassess an indexing request against the current IISA target state: diff the target group of
/// indexers IISA returns for the deployment, the same for the same state, against the current
/// active agreements, cancelling stale assignments and creating new ones as needed.
#[derive(Debug, Serialize, Deserialize)]
pub struct Message {
    /// The ID of the indexing request
    pub indexing_request_id: IndexingRequestId,
    /// The ID of the subgraph deployment
    pub deployment_id: DeploymentId,
    /// The chain ID of the subgraph deployment
    pub deployment_chain_id: ChainId,
    /// The request's target when this job was queued. The job reads the current target instead;
    /// this stays so a worker running an older release can still read and run the job.
    pub num_candidates: usize,
}

/// Reassess the request in steps: read where it stands, ask IISA for the target group, work out
/// what to add and cancel, then register and queue the additions before cancelling anything.
pub async fn handle<R, W, I, T>(ctx: Ctx<R, W, I, T>, msg: &Message) -> JobResult<()>
where
    R: IndexingRequestRegistry
        + AgreementRegistry
        + IndexerDenylistRegistry
        + PendingCancellationRegistry
        + ChainListenerStateRegistry
        + Sync,
    W: WorkerQueue,
    I: CandidateSelection,
    T: ChainClient,
{
    let Message {
        indexing_request_id,
        deployment_id,
        ..
    } = msg;
    // Only one reassessment runs globally at a time; if another loop holds the
    // lock this pass would diff the same baseline, so defer ~1s rather than park
    // this loop. Deferral isn't a failure: no backoff, no attempt count.
    let _reassess_guard = match ctx.reassess_lock.try_lock() {
        Ok(guard) => guard,
        Err(_) => return Err(JobError::Deferred(Duration::from_secs(1))),
    };

    let Some(baseline) = load_baseline(&ctx.registry, indexing_request_id).await? else {
        return Ok(());
    };
    let global_cap = ctx.agreement_conf.max_in_flight_offers_total;
    defer_while_window_full(msg, &baseline, global_cap)?;

    let (context, ceilings) = selection_context_for(&ctx, msg).await?;
    let target_selected = select_targets(&ctx, msg, baseline.num_candidates, &context).await?;
    let target_ids: HashSet<IndexerId> = target_selected.iter().map(|s| s.id).collect();
    let (mut offers, unofferable) =
        offers_for_new_picks(&ctx, msg, &baseline, &target_selected, &ceilings);

    // An agreement that an offer in the target is set to replace is cancelled once that offer is
    // accepted, and kept if the offer fails, so this pass leaves it alone.
    let awaiting_replacement =
        awaiting_replacement(&ctx.registry, &baseline.active_agreements, &target_ids).await?;

    let changes = plan_changes(
        &target_selected,
        &baseline.current_ids,
        baseline.held.len(),
        &offers,
        &awaiting_replacement,
        &context.indexer_denylist,
        baseline.num_candidates,
    );

    log_diff(
        msg,
        &baseline,
        target_selected.len(),
        awaiting_replacement.len(),
        &changes,
        unofferable,
    );

    signal_shortfall(
        &ctx,
        msg,
        baseline.num_candidates,
        target_selected.len() - unofferable as usize,
    )
    .await;

    if changes.to_cancel.is_empty() && changes.to_add.is_empty() {
        tracing::debug!(
            indexing_request_id=%indexing_request_id,
            deployment_id=%deployment_id,
            "reassessment: no changes needed"
        );
        return Ok(());
    }

    // Pre-compute old agreements to cancel so we can pair replacements
    // atomically during registration.
    let mut old_to_cancel: Vec<_> = baseline
        .active_agreements
        .iter()
        .filter(|a| changes.to_cancel.contains(&a.indexer.id))
        .collect();

    // Offers wait out a key too new for indexers to trust, held like paced ones.
    let key_wait = ctx.new_key_wait.remaining(time::OffsetDateTime::now_utc());

    // Offer pacing: create only as many agreements as the network can accept before the deadline,
    // so a burst does not queue offers that expire unaccepted. Adds left out for held slots count
    // as withheld, and the agreements they would replace stay until a later pass replaces them.
    let per_indexer_cap = ctx.agreement_conf.max_in_flight_offers_per_indexer;
    let pacing = pace_additions(
        &changes,
        old_to_cancel.len(),
        key_wait.is_some(),
        &baseline,
        per_indexer_cap,
        global_cap,
    );
    log_pacing(
        msg,
        &pacing,
        key_wait,
        &baseline,
        per_indexer_cap,
        global_cap,
    );

    // `now` sets `terms.deadline`, which the expiration service checks against chain time. Wall
    // time tracks chain time in production. In local-network `evm_increaseTime` moves chain time
    // alone, so `bypass_chain_clock_defenses` reads chain time to keep new agreements unexpired.
    let now = resolve_deadline_clock(
        ctx.bypass_chain_clock_defenses,
        ctx.chain_listener_chain_id,
        &ctx.registry,
        &ctx.chain_client,
    )
    .await?;

    // Hold back the olds whose replacement pairing was lost to withheld adds;
    // olds beyond the pairing count are true surplus and still cancel now.
    old_to_cancel.truncate(old_to_cancel.len() - pacing.reserved);
    let mut old_iter = old_to_cancel.into_iter();

    // Add before cancelling so the request is never short: an agreement being replaced stays until
    // the chain_listener sees its replacement accepted on-chain.
    let added = add_agreements(&ctx, msg, &pacing.allowed, &mut offers, &mut old_iter, now).await;

    announce_proposed(&ctx, *deployment_id, added.proposed_candidates, now);

    let cancelled = cancel_unpaired_olds(&ctx, indexing_request_id, old_iter).await;
    log_summary(
        msg,
        added.new_ids.len(),
        &cancelled,
        unofferable + added.failures,
    );

    if !added.new_ids.is_empty() {
        ctx.chain_listener_notify.notify_one();
    }

    defer_withheld_additions(&pacing, key_wait, indexing_request_id)
}

/// Where the request stands before the pass, read once so the check for a full in-flight window
/// and the diff share it.
struct Baseline {
    /// The request's target as it stands now, not when this job was queued: a burst of target
    /// changes queues a job each, and only the latest should take effect. Cancelled means 0.
    num_candidates: usize,
    active_agreements: Vec<crate::registry::IndexingAgreement>,
    current_ids: HashSet<IndexerId>,
    /// Indexers that stopped serving an agreement keep its slot while it may still be paid, so it
    /// isn't replaced while both are paid. Held slots only limit what is added, never what is
    /// cancelled.
    held: HashSet<IndexerId>,
    in_flight_per_indexer: HashMap<IndexerId, u64>,
    global_in_flight: u64,
}

/// Read the request's target, its active agreements, the slots held for it and the offers in
/// flight. `None`, logged, when the request doesn't exist.
async fn load_baseline<R>(
    registry: &R,
    indexing_request_id: &IndexingRequestId,
) -> JobResult<Option<Baseline>>
where
    R: IndexingRequestRegistry + AgreementRegistry,
{
    let num_candidates = match registry
        .get_indexing_request_by_id(indexing_request_id)
        .await
        .map_err(JobError::registry)?
    {
        Some(request) if request.status == IndexingRequestStatus::Open => request.num_candidates,
        Some(_) => 0,
        None => {
            tracing::warn!(
                indexing_request_id = %indexing_request_id,
                "Reassessing an indexing request that doesn't exist; nothing to do"
            );
            return Ok(None);
        }
    };

    let active_agreements = registry
        .get_active_indexing_agreements_by_indexing_request_id(indexing_request_id)
        .await
        .map_err(JobError::registry)?;
    let current_ids: HashSet<IndexerId> = active_agreements
        .iter()
        .map(|agreement| agreement.indexer.id)
        .collect();

    let held: HashSet<IndexerId> = registry
        .get_abandoned_indexers_holding_slots(indexing_request_id)
        .await
        .map_err(JobError::registry)?
        .into_iter()
        .collect();

    // In-flight offer counts, reused by both the saturated check (global figure only) and the
    // per-indexer cap after IISA.
    let (in_flight_per_indexer, global_in_flight) = registry
        .count_created_agreements_by_indexer()
        .await
        .map_err(JobError::registry)?;

    Ok(Some(Baseline {
        num_candidates,
        active_agreements,
        current_ids,
        held,
        in_flight_per_indexer,
        global_in_flight,
    }))
}

/// When the in-flight window is known-full a top-up can't proceed, so defer
/// before paying for selection context and an IISA call. Anything else runs:
/// shrinks free slots and satisfied requests finish instead of polling.
fn defer_while_window_full(
    Message {
        indexing_request_id,
        deployment_id,
        ..
    }: &Message,
    baseline: &Baseline,
    global_cap: Option<u32>,
) -> JobResult<()> {
    if !should_defer_saturated(
        baseline.global_in_flight,
        global_cap,
        baseline.num_candidates.saturating_sub(baseline.held.len()),
        baseline.active_agreements.len(),
    ) {
        return Ok(());
    }
    tracing::debug!(
        event = "offer_pacing_saturated",
        indexing_request_id = %indexing_request_id,
        deployment_id = %deployment_id,
        global_in_flight = baseline.global_in_flight,
        global_cap = ?global_cap,
        "in-flight window full; deferring before IISA selection"
    );
    Err(JobError::Deferred(pacing_defer_delay(indexing_request_id)))
}

/// The context IISA selects with, and the chain's price ceilings, which price the picks too.
async fn selection_context_for<R, W, I, T>(
    ctx: &Ctx<R, W, I, T>,
    Message {
        deployment_id,
        deployment_chain_id,
        ..
    }: &Message,
) -> JobResult<(SelectionContext, PriceCeilings)>
where
    R: AgreementRegistry + IndexerDenylistRegistry,
    I: CandidateSelection,
{
    // Gather load balancing context for IISA, including chain/ceiling info
    let (mut context, unresponsive) = gather_selection_context(
        &ctx.registry,
        deployment_id,
        &ctx.agreement_conf,
        *deployment_chain_id,
        &ctx.entity_count_cache,
    )
    .await?;

    // The chain name is required for IISA filtering, pricing and the breaker; an
    // unresolved chain means a missing additional_networks entry, so fail loudly
    // rather than select without a chain filter or price ceiling.
    let chain_name = super::selection_helpers::resolve_chain_name(
        *deployment_chain_id,
        &ctx.networks_registry,
        &ctx.additional_networks,
    )
    .ok_or_else(|| {
        JobError::Fatal(anyhow::anyhow!(
            "no network name for chain id {}; add it to additional_networks",
            *deployment_chain_id
        ))
    })?;

    // Cap the breaker's pool to indexers dipper could actually pay on this chain, so
    // the denominator matches the indexers the unresponsive numerator is drawn from.
    let ceilings = price_ceilings_for(&ctx.agreement_conf, &chain_name);

    if !unresponsive.is_empty() {
        apply_unresponsive_breaker(
            ctx,
            &chain_name,
            ceilings,
            &unresponsive,
            &mut context,
            *deployment_id,
        )
        .await;
    }

    context.chain_id = Some(chain_name.clone());
    context.max_grt_per_30_days = ceilings.max_grt_per_30_days;
    context.max_grt_per_billion_entities_per_30_days =
        ceilings.max_grt_per_billion_entities_per_30_days;
    context.max_agreement_grt_per_30_days = Some(ctx.agreement_conf.max_agreement_grt_per_30_days);
    Ok((context, ceilings))
}

/// Per-chain mass-unresponsive breaker: when a large fraction of this chain's
/// DIPs-accepting pool is unresponsive at once it's a dipper-side outage, so
/// suppress this chain's exclusion rather than benching everyone serving it.
async fn apply_unresponsive_breaker<R, W, I, T>(
    ctx: &Ctx<R, W, I, T>,
    chain_name: &str,
    ceilings: PriceCeilings,
    unresponsive: &[IndexerId],
    context: &mut SelectionContext,
    deployment_id: DeploymentId,
) where
    I: CandidateSelection,
{
    let snapshot = ctx
        .dips_accepting_cache
        .get_or_fetch(&ctx.iisa, chain_name, ceilings)
        .await;
    let suppress = ctx.unresponsive_breaker.evaluate(
        chain_name,
        unresponsive,
        snapshot.as_deref(),
        ctx.agreement_conf.mass_unresponsive_trip_fraction,
        ctx.agreement_conf.mass_unresponsive_reset_fraction,
        ctx.agreement_conf.dips_accepting_snapshot_max_age_hours,
    );
    if suppress {
        tracing::debug!(
            chain = chain_name,
            would_bench = unresponsive.len(),
            "unresponsive breaker tripped; skipping this chain's unresponsive exclusion"
        );
    } else {
        // Sent as declined, which only stops new offers. IISA drops a group member on the
        // denylist, which would cancel an agreement it still serves.
        add_declined(&mut context.declined_indexers, deployment_id, unresponsive);
    }
}

/// Ask IISA for the target group of `num_candidates` indexers. Without a usable answer the job is
/// retried, by default 2 times after 1 then 2 minutes, then dropped. Falling back to another
/// selection could swap good indexers for random ones.
async fn select_targets<R, W, I, T>(
    ctx: &Ctx<R, W, I, T>,
    Message {
        indexing_request_id,
        deployment_id,
        ..
    }: &Message,
    num_candidates: usize,
    context: &SelectionContext,
) -> JobResult<Vec<SelectedIndexer>>
where
    I: CandidateSelection,
{
    // A dropped request waits for the daily pass, which skips requests under 1 day.
    match ctx
        .iisa
        .select_indexers(*deployment_id, num_candidates, context)
        .await
    {
        Ok(indexers) => Ok(indexers),
        Err(SelectionError::IisaServiceUnavailable) => {
            tracing::warn!(
                indexing_request_id=%indexing_request_id,
                "IISA service unavailable for reassessment, will retry"
            );
            Err(JobError::Retryable(
                SelectionError::IisaServiceUnavailable.into(),
                Duration::from_secs(60),
            ))
        }
        // Retried like an outage, not dropped: a rejection is usually fixed by a
        // deploy (bad config, a rotated token, a version mismatch mid-rollout).
        Err(err @ SelectionError::IisaRejected { .. }) => {
            tracing::warn!(
                event = "iisa_request_rejected",
                indexing_request_id=%indexing_request_id,
                error=%err,
                "IISA rejected the selection request for reassessment, will retry"
            );
            Err(JobError::Retryable(err.into(), Duration::from_secs(60)))
        }
        // Such as an answer that is too long or isn't JSON. A later one may be right.
        Err(SelectionError::Error(err)) => {
            tracing::warn!(
                indexing_request_id=%indexing_request_id,
                error=%format_args!("{err:#}"),
                "IISA gave no usable answer to the selection request for reassessment, will retry"
            );
            Err(JobError::Retryable(err, Duration::from_secs(60)))
        }
    }
}

/// What dipper would offer each new pick, by indexer, and how many picks it can't offer to. A pick
/// it can't offer to takes no slot, and the agreement it would have replaced stays, as for a
/// withheld offer.
fn offers_for_new_picks<R, W, I, T>(
    ctx: &Ctx<R, W, I, T>,
    Message {
        indexing_request_id,
        deployment_chain_id,
        ..
    }: &Message,
    baseline: &Baseline,
    target_selected: &[SelectedIndexer],
    ceilings: &PriceCeilings,
) -> (HashMap<IndexerId, NewOffer>, u32) {
    let fallback_prices = ctx.chain_price.get(deployment_chain_id);
    let mut offers: HashMap<IndexerId, NewOffer> = HashMap::new();
    let mut unofferable = 0u32;
    for pick in target_selected
        .iter()
        .filter(|s| !baseline.current_ids.contains(&s.id) && !baseline.held.contains(&s.id))
    {
        match new_offer(
            &ctx.network,
            pick,
            ceilings,
            fallback_prices,
            deployment_chain_id,
            indexing_request_id,
        ) {
            Some(offer) => {
                offers.insert(pick.id, offer);
            }
            None => unofferable += 1,
        }
    }
    (offers, unofferable)
}

/// What a pass changes to bring the request's agreements to IISA's target.
#[derive(Debug, PartialEq, Eq)]
struct Changes {
    /// Picks to make a new offer to: only those dipper can offer to, and no more than the
    /// agreements kept and the held slots leave room for. IISA's order decides which picks fill
    /// that room, but the set keeps no order: the in-flight caps admit picks by address.
    to_add: HashSet<IndexerId>,
    /// Indexers whose agreement leaves the target, apart from those an offer is set to replace.
    to_cancel: HashSet<IndexerId>,
    /// Picks that are new to the target, offerable or not, which pair with cancels.
    diff_add_count: usize,
    /// How many agreements stay only because IISA picked no one.
    kept_for_want_of_picks: usize,
}

/// Compute the diff between the request's agreements and IISA's `target`. New offers fill only
/// what the agreements kept and the `held` slots leave of `num_candidates`, in IISA's order, and
/// only for picks in `offers`, which never holds an indexer with a slot.
fn plan_changes<V>(
    target: &[SelectedIndexer],
    current_ids: &HashSet<IndexerId>,
    held: usize,
    offers: &HashMap<IndexerId, V>,
    awaiting_replacement: &HashSet<IndexerId>,
    denylist: &[IndexerId],
    num_candidates: usize,
) -> Changes {
    let target_ids: HashSet<IndexerId> = target.iter().map(|s| s.id).collect();
    let mut to_cancel: HashSet<IndexerId> = current_ids
        .difference(&target_ids)
        .filter(|id| !awaiting_replacement.contains(*id))
        .copied()
        .collect();
    let leaving = to_cancel.len();
    // A broken IISA can pick no one too, and following it would end every agreement with none to
    // replace it.
    if target.is_empty() && num_candidates > 0 {
        to_cancel.retain(|id| denylist.contains(id));
    }
    let diff_add_count = target_ids.difference(current_ids).count();
    let kept = current_ids.intersection(&target_ids).count();
    let room = num_candidates.saturating_sub(held + kept);
    let to_add: HashSet<IndexerId> = target
        .iter()
        .map(|s| s.id)
        .filter(|id| offers.contains_key(id))
        .take(room)
        .collect();
    Changes {
        to_add,
        kept_for_want_of_picks: leaving - to_cancel.len(),
        to_cancel,
        diff_add_count,
    }
}

/// Log IISA's outcome with the diff, so "everyone declined" reads apart from "already synced".
/// `iisa_returned_count` below `requested_num_candidates` means IISA filtered candidates out,
/// usually declined or denylisted ones. `unofferable_count` counts picks dipper couldn't offer.
fn log_diff(
    Message {
        indexing_request_id,
        deployment_id,
        ..
    }: &Message,
    baseline: &Baseline,
    iisa_returned_count: usize,
    awaiting_replacement_count: usize,
    changes: &Changes,
    unofferable_count: u32,
) {
    tracing::info!(
        indexing_request_id=%indexing_request_id,
        deployment_id=%deployment_id,
        requested_num_candidates = baseline.num_candidates,
        held_slots = baseline.held.len(),
        iisa_returned_count,
        current_active_count = baseline.current_ids.len(),
        awaiting_replacement_count,
        to_add_count = changes.to_add.len(),
        to_cancel_count = changes.to_cancel.len(),
        unofferable_count,
        "reassessment diff computed"
    );
    if changes.kept_for_want_of_picks > 0 {
        tracing::error!(
            event = "iisa_selection_empty",
            indexing_request_id = %indexing_request_id,
            deployment_id = %deployment_id,
            wanted = baseline.num_candidates,
            kept = changes.kept_for_want_of_picks,
            "IISA picked no indexers for a request that wants some, so its agreements stay. Check \
             that IISA is working and that the price ceilings leave it an indexer to pick"
        );
    }
}

/// How many of the planned additions go out this pass.
#[derive(Debug, PartialEq, Eq)]
struct Pacing {
    /// The additions that go out now.
    allowed: HashSet<IndexerId>,
    /// The additions held for a later pass.
    withheld: usize,
    /// Old agreements kept for a later pass to replace, as the addition paired with each is held.
    reserved: usize,
}

/// Pace the additions of `changes`: none go out while dipper's key is too new for indexers to
/// trust, and otherwise only as many as the in-flight caps allow. `cancels` counts the agreements
/// leaving the target, of which those paired with a held addition are reserved.
fn pace_additions(
    changes: &Changes,
    cancels: usize,
    key_too_new: bool,
    in_flight: &Baseline,
    per_indexer_cap: Option<u32>,
    global_cap: Option<u32>,
) -> Pacing {
    if changes.to_add.is_empty() || key_too_new {
        return Pacing {
            allowed: HashSet::new(),
            withheld: changes.to_add.len(),
            reserved: reserved_cancel_count(cancels, changes.diff_add_count, 0),
        };
    }
    let (allowed, withheld) = plan_capped_additions(
        changes.to_add.iter().copied().collect(),
        &in_flight.in_flight_per_indexer,
        in_flight.global_in_flight,
        per_indexer_cap,
        global_cap,
    );
    Pacing {
        reserved: reserved_cancel_count(cancels, changes.diff_add_count, allowed.len()),
        allowed: allowed.into_iter().collect(),
        withheld,
    }
}

/// Defer the job when additions were held, without counting an attempt, so it runs again to
/// top them up: acceptance events don't trigger a reassessment, and the next run diffs again, so
/// agreements already created drop out of what it adds.
fn defer_withheld_additions(
    pacing: &Pacing,
    key_wait: Option<Duration>,
    indexing_request_id: &IndexingRequestId,
) -> JobResult<()> {
    if pacing.withheld == 0 {
        return Ok(());
    }
    let delay = pacing_defer_delay(indexing_request_id);
    Err(JobError::Deferred(
        key_wait.map_or(delay, |wait| wait.saturating_add(delay)),
    ))
}

/// Log the additions [`pace_additions`] held for a later pass, and why.
fn log_pacing(
    Message {
        indexing_request_id,
        deployment_id,
        ..
    }: &Message,
    pacing: &Pacing,
    key_wait: Option<Duration>,
    baseline: &Baseline,
    per_indexer_cap: Option<u32>,
    global_cap: Option<u32>,
) {
    if pacing.withheld == 0 {
        return;
    }
    if let Some(wait) = key_wait {
        tracing::info!(
            event = "offers_held_for_new_key",
            indexing_request_id = %indexing_request_id,
            deployment_id = %deployment_id,
            withheld_count = pacing.withheld,
            wait_secs = wait.as_secs(),
            "dipper's key is too new for every indexer to trust yet; holding offers until it is"
        );
    } else {
        tracing::info!(
            event = "offer_pacing_capped",
            indexing_request_id = %indexing_request_id,
            deployment_id = %deployment_id,
            withheld_count = pacing.withheld,
            reserved_cancel_count = pacing.reserved,
            global_in_flight = baseline.global_in_flight,
            global_cap = ?global_cap,
            per_indexer_cap = ?per_indexer_cap,
            "withholding offers to stay within in-flight caps"
        );
    }
}

/// Latch whether the request is short of offerable picks, as IISA returned fewer or some lack a
/// price or URL. `n_indexers_unavailable` fires once on entering it, even with an empty diff, and
/// the latch clears on recovery; the atomic update keeps a retried run from firing again.
async fn signal_shortfall<R, W, I, T>(
    ctx: &Ctx<R, W, I, T>,
    Message {
        indexing_request_id,
        deployment_id,
        ..
    }: &Message,
    num_candidates: usize,
    offerable_picks: usize,
) where
    R: IndexingRequestRegistry,
{
    let in_shortfall = offerable_picks < num_candidates;
    let shortfall_changed = ctx
        .registry
        .set_indexing_request_shortfall_active(indexing_request_id, in_shortfall)
        .await
        .unwrap_or_else(|err| {
            tracing::warn!(
                indexing_request_id=%indexing_request_id,
                error=%err,
                "failed to update shortfall latch; skipping shortfall signal this cycle"
            );
            false
        });
    if in_shortfall && shortfall_changed {
        ctx.subgraph_indexing_agreements_events_emitter
            .produce_subgraph_indexing_agreement_n_indexers_unavailable(
                *deployment_id,
                ctx.signer.chain_id(),
                proto::SubgraphIndexingAgreementNIndexersUnavailable {
                    agreements_requested: i32::try_from(num_candidates).unwrap_or(i32::MAX),
                    candidates_returned: i32::try_from(offerable_picks).unwrap_or(i32::MAX),
                },
            );
    }
}

/// What the additions of a pass came to.
#[derive(Debug, Default)]
struct Added {
    new_ids: Vec<dipper_core::ids::IndexingAgreementId>,
    /// 0x addresses of the indexers sent a proposal, for the `proposed` lifecycle event.
    proposed_candidates: Vec<String>,
    failures: u32,
}

/// Register an agreement for each of `allowed`, paired with the next of `olds` while any are
/// left, then queue its proposal.
async fn add_agreements<'a, R, W, I, T>(
    ctx: &Ctx<R, W, I, T>,
    msg: &Message,
    allowed: &HashSet<IndexerId>,
    offers: &mut HashMap<IndexerId, NewOffer>,
    olds: &mut impl Iterator<Item = &'a crate::registry::IndexingAgreement>,
    now: u64,
) -> Added
where
    R: AgreementRegistry,
    W: WorkerQueue,
{
    let mut added = Added::default();
    for indexer_id in allowed {
        let Some(offer) = offers.remove(indexer_id) else {
            log_missing_offer(&msg.indexing_request_id, indexer_id);
            // Keep the agreement it would replace, as for a pick that fails to register.
            olds.next();
            added.failures += 1;
            continue;
        };
        let terms = agreement_terms(&ctx.agreement_conf, ctx.signer.chain_id(), msg, &offer, now);

        // Generate a UUID for nonce derivation, then compute the on-chain ID
        // which becomes the agreement's primary key.
        let nonce_uuid = uuid::Uuid::now_v7();
        let agreement_id_candidate = compute_on_chain_id(nonce_uuid, &terms);

        let terms_version_hash = Some(compute_terms_version_hash(
            nonce_uuid,
            &terms,
            &ctx.rca_domain,
        ));

        let params = NewAgreementParams {
            agreement_id: agreement_id_candidate,
            nonce_uuid,
            request_id: msg.indexing_request_id,
            deployment_id: msg.deployment_id,
            indexer_id: offer.indexer.id,
            indexer_url: offer.indexer.url.clone(),
            terms,
            terms_version_hash,
        };
        let Some(agreement_id) = register(
            &ctx.registry,
            params,
            olds.next(),
            &msg.indexing_request_id,
            indexer_id,
        )
        .await
        else {
            added.failures += 1;
            continue;
        };

        if let Err(err) = ctx
            .queue
            .send_indexing_agreement_proposal(
                offer.indexer.url,
                agreement_id,
                msg.indexing_request_id,
                msg.deployment_id,
                msg.deployment_chain_id,
                // Background: a downstream proposal job (see JobPriority).
                JobPriority::Background,
            )
            .await
        {
            added.failures += 1;
            tracing::error!(
                error=%err,
                "Failed to queue task: 'send_indexing_agreement_proposal'"
            );
        } else {
            tracing::debug!(
                agreement_id = %agreement_id,
                indexer_id = %indexer_id,
                "proposal queued"
            );
            added.new_ids.push(agreement_id);
            added.proposed_candidates.push(indexer_id.to_string());
        }
    }
    added
}

/// Log that `indexer_id` was picked to add but has no offer, so it is skipped.
fn log_missing_offer(indexing_request_id: &IndexingRequestId, indexer_id: &IndexerId) {
    tracing::error!(
        indexing_request_id = %indexing_request_id,
        indexer_id = %indexer_id,
        "no offer for an indexer picked to add; skipping it"
    );
}

/// Offers went out but none is accepted yet: emit `proposed` with this cycle's `candidates` and
/// the acceptance deadline. Later reassessments emit it again when they send new offers.
fn announce_proposed<R, W, I, T>(
    ctx: &Ctx<R, W, I, T>,
    deployment_id: DeploymentId,
    candidates: Vec<String>,
    now: u64,
) {
    if candidates.is_empty() {
        return;
    }
    ctx.subgraph_indexing_agreements_events_emitter
        .produce_subgraph_indexing_agreement_proposed(
            deployment_id,
            ctx.signer.chain_id(),
            proto::SubgraphIndexingAgreementProposed {
                candidates,
                request_expires_at: now.saturating_add(ctx.agreement_conf.deadline_seconds),
            },
        );
}

/// The terms dipper offers `offer` on the deployment of `msg`, starting `now`, under the chain
/// `protocol_network` it signs for. The contracts and indexer-rs read these fields, and
/// `terms_version_hash_matches_frozen_golden_value` pins them.
fn agreement_terms(
    conf: &IndexingAgreementConfig,
    protocol_network: ChainId,
    msg: &Message,
    offer: &NewOffer,
    now: u64,
) -> IndexingAgreementTerms {
    let terms_metadata = IndexingAgreementTermsMetadata {
        tokens_per_second: offer.tokens_per_second,
        tokens_per_entity_per_second: offer.tokens_per_entity_per_second,
        subgraph_deployment_id: msg.deployment_id,
        protocol_network,
        chain_id: msg.deployment_chain_id,
        // Same clock as `deadline` below, so the expiry event's 2 timestamps agree.
        proposed_at: now,
    };

    // 1 flat contract cap for every chain: at large subgraph sizes the per-entity rate swamps
    // per-chain differences in the base rate, and the cap still bites if metadata is bad.
    let agreement_cap_grt = conf.max_agreement_grt_per_30_days;

    // The RecurringAgreementManager contract is the payer and is flagged as
    // the agreement owner via the conditions bit.
    let payer = conf.recurring_agreement_manager;

    IndexingAgreementTerms {
        payer,
        service_provider: offer.indexer.id.into_inner(),
        data_service: conf.data_service,
        ends_at: now.saturating_add(conf.duration_seconds),
        // 0 for now: the contract adds it to the first collection's allowance, so any other
        // value lets the first month claim past the monthly ceiling. The ongoing rate pays for
        // the initial sync instead.
        max_initial_tokens: U256::ZERO,
        max_ongoing_tokens_per_second: super::selection_helpers::grt_per_30_days_to_wei_per_second(
            agreement_cap_grt,
        ),
        min_seconds_per_collection: conf.min_seconds_per_collection,
        max_seconds_per_collection: conf.max_seconds_per_collection,
        deadline: now.saturating_add(conf.deadline_seconds),
        conditions: CONDITION_AGREEMENT_OWNER,
        metadata: terms_metadata,
    }
}

/// Register a new agreement for `indexer_id`. One that replaces another is registered with the
/// replaced agreement's pending cancellation in 1 transaction, so a crash can't leave a replacement
/// without it. `None`, logged, when registering fails.
async fn register<R: AgreementRegistry>(
    registry: &R,
    params: NewAgreementParams,
    replaces: Option<&crate::registry::IndexingAgreement>,
    indexing_request_id: &IndexingRequestId,
    indexer_id: &IndexerId,
) -> Option<dipper_core::ids::IndexingAgreementId> {
    let (registered, reason) = match replaces {
        Some(old_agreement) => (
            registry
                .register_agreement_with_pending_cancellation(params, old_agreement.id)
                .await,
            "reassessment_replacement",
        ),
        None => (
            registry.register_new_indexing_agreement(params).await,
            "reassessment_addition",
        ),
    };
    match registered {
        Ok(id) => {
            tracing::info!(
                agreement_id = %id,
                indexing_request_id = %indexing_request_id,
                old_status = "none",
                new_status = %IndexingAgreementStatus::Created,
                reason,
                "agreement state transition"
            );
            Some(id)
        }
        Err(err) => {
            log_register_failure(&err, indexer_id, replaces);
            None
        }
    }
}

/// Log that registering the agreement for `indexer_id`, replacing `replaces` if any, failed.
fn log_register_failure(
    err: &crate::registry::Error,
    indexer_id: &IndexerId,
    replaces: Option<&crate::registry::IndexingAgreement>,
) {
    match replaces {
        Some(old_agreement) => tracing::error!(
            error=%err,
            indexer_id=%indexer_id,
            old_agreement_id=%old_agreement.id,
            "Failed to register replacement agreement, skipping indexer"
        ),
        None => tracing::error!(
            error=%err,
            indexer_id=%indexer_id,
            "Failed to register new indexing agreement, skipping indexer"
        ),
    }
}

/// How the cancels of a pass went.
#[derive(Debug, Default)]
struct Cancelled {
    cancelled: u32,
    failures: u32,
}

/// Cancel old agreements that have no replacement to pair with: these indexers leave the target
/// group with nothing taking their place.
async fn cancel_unpaired_olds<'a, R, W, I, T>(
    ctx: &Ctx<R, W, I, T>,
    indexing_request_id: &IndexingRequestId,
    olds: impl Iterator<Item = &'a crate::registry::IndexingAgreement>,
) -> Cancelled
where
    R: AgreementRegistry + Sync,
    T: ChainClient,
{
    let mut outcome = Cancelled::default();
    for old_agreement in olds {
        let new_status = match cancel_unpaired(ctx, old_agreement).await {
            Unpaired::Moved(new_status) => new_status,
            Unpaired::AlreadyEnding => continue,
            Unpaired::Failed => {
                outcome.failures += 1;
                continue;
            }
        };
        tracing::info!(
            agreement_id = %old_agreement.id,
            indexing_request_id = %indexing_request_id,
            old_status = %old_agreement.status,
            new_status = %new_status,
            reason = "reassessment_not_in_target_group",
            "agreement state transition"
        );
        outcome.cancelled += 1;
    }
    outcome
}

/// Log how the pass went: the additions and cancels that failed, then a summary.
fn log_summary(
    Message {
        indexing_request_id,
        deployment_id,
        ..
    }: &Message,
    created: usize,
    cancelled: &Cancelled,
    add_failures: u32,
) {
    if add_failures > 0 {
        tracing::warn!(
            indexing_request_id=%indexing_request_id,
            failures=add_failures,
            "some agreement additions failed during reassessment"
        );
    }

    if cancelled.failures > 0 {
        // An agreement that couldn't be marked keeps its status: the orphan-cancel sweep
        // retries it once the request is Canceled, the periodic reassignment service
        // (24 h) while it is Open.
        tracing::warn!(
            indexing_request_id=%indexing_request_id,
            failures=cancelled.failures,
            "some agreements could not be marked for cancelling during reassessment; retry \
             will fire via the orphan-cancel sweep (Canceled requests) or the periodic \
             reassignment service (Open requests over-target)"
        );
    }

    tracing::info!(
        indexing_request_id = %indexing_request_id,
        deployment_id = %deployment_id,
        created,
        canceled = cancelled.cancelled,
        cancel_failures = cancelled.failures,
        add_failures,
        "reassessment summary"
    );
}

/// An indexer dipper can offer an agreement to, and the prices it would offer.
struct NewOffer {
    indexer: crate::network::provider::Indexer,
    tokens_per_second: U256,
    tokens_per_entity_per_second: U256,
}

/// The offer dipper would make to an IISA pick, or `None` (logged) when the pick isn't in the
/// network topology or has no usable price: IISA's within `ceilings`, else the pricing_table.
fn new_offer(
    network: &NetworkProviderService,
    pick: &SelectedIndexer,
    ceilings: &PriceCeilings,
    fallback_prices: Option<&IndexingAgreementChainPrices>,
    deployment_chain_id: &ChainId,
    indexing_request_id: &IndexingRequestId,
) -> Option<NewOffer> {
    let Some(indexer) = network.get_indexer_by_id(&pick.id) else {
        tracing::warn!(
            indexing_request_id=%indexing_request_id,
            indexer_id=%pick.id,
            "IISA selected indexer not found in network topology, skipping"
        );
        return None;
    };
    let Some((tokens_per_second, tokens_per_entity_per_second)) =
        super::selection_helpers::resolve_pricing(
            pick,
            ceilings,
            fallback_prices,
            deployment_chain_id,
        )
    else {
        tracing::warn!(
            indexing_request_id=%indexing_request_id,
            indexer_id=%pick.id,
            "No usable pricing, skipping indexer"
        );
        return None;
    };
    Some(NewOffer {
        indexer,
        tokens_per_second,
        tokens_per_entity_per_second,
    })
}

/// Compute the EIP-712 terms hash stored with an agreement, reusing the proposal signer's
/// RCA-to-sol conversion and signing-hash so the value matches the hash dipper signs over.
#[expect(
    clippy::expect_used,
    reason = "predates this lint; fix when next touched"
)]
fn compute_terms_version_hash(
    nonce_uuid: uuid::Uuid,
    terms: &IndexingAgreementTerms,
    rca_domain: &std::sync::RwLock<thegraph_core::alloy::sol_types::Eip712Domain>,
) -> Vec<u8> {
    use thegraph_core::alloy::sol_types::SolStruct;

    // versionHash is the domain-separated EIP-712 signing hash, matching
    // RecurringCollector._hashRCA (the value it stores and checks on cancel);
    // frozen by terms_version_hash_matches_frozen_golden_value.
    let (rca, _) = crate::indexer_rpc_client::into_sol_rca(nonce_uuid, terms.clone());
    let domain = rca_domain.read().expect("RCA domain lock poisoned").clone();
    rca.eip712_signing_hash(&domain).to_vec()
}

/// Pick the clock denominating `terms.deadline`/`terms.ends_at`: wall clock when
/// `bypass` is false; otherwise chain time — live chain head, else the listener's
/// persisted timestamp, else wall clock, warning on each demotion; registry errors retry.
#[expect(
    clippy::cognitive_complexity,
    reason = "predates this lint; fix when next touched"
)]
async fn resolve_deadline_clock<R, C>(
    bypass: bool,
    chain_listener_chain_id: Option<u64>,
    registry: &R,
    chain_client: &C,
) -> JobResult<u64>
where
    R: ChainListenerStateRegistry,
    C: ChainClient,
{
    if !bypass {
        return Ok(now_secs());
    }
    // Prefer a live chain-head read: the persisted chain_listener timestamp
    // idles behind a fast-moving local chain, so trusting it would stamp a
    // deadline in the chain's past and make the agreement born-expired.
    match chain_client.latest_block_timestamp().await {
        Ok(ts) => return Ok(ts),
        Err(err) => {
            tracing::warn!(
                event = "deadline_clock_live_chain_unavailable",
                error = %err,
                "live chain timestamp read failed; falling back to persisted listener state or wall clock"
            );
        }
    }
    let Some(chain_id) = chain_listener_chain_id else {
        tracing::warn!(
            event = "deadline_clock_fallback",
            reason = "no chain_listener chain_id configured",
            "bypass_chain_clock_defenses=true but no chain id; falling back to wall clock"
        );
        return Ok(now_secs());
    };
    match registry.get_chain_listener_state(chain_id).await {
        Ok(Some(state)) => match state.last_seen_block_timestamp {
            Some(ts) => Ok(ts),
            None => {
                tracing::warn!(
                    event = "deadline_clock_fallback",
                    reason = "chain_listener state has no timestamp yet",
                    chain_id,
                    "falling back to wall clock for deadline computation"
                );
                Ok(now_secs())
            }
        },
        Ok(None) => {
            tracing::warn!(
                event = "deadline_clock_fallback",
                reason = "chain_listener has no persisted state yet",
                chain_id,
                "falling back to wall clock for deadline computation"
            );
            Ok(now_secs())
        }
        Err(err) => {
            tracing::warn!(
                event = "deadline_clock_lookup_failed",
                chain_id,
                error = %err,
                "failed to read chain_listener state for deadline; retrying job"
            );
            Err(JobError::Retryable(
                anyhow::anyhow!("chain_listener state lookup failed: {err}"),
                Duration::from_secs(5),
            ))
        }
    }
}

/// What became of an old agreement taken out of the target group.
#[derive(Debug, PartialEq, Eq)]
enum Unpaired {
    /// Moved to this status.
    Moved(IndexingAgreementStatus),
    /// Already ended or being cancelled, as a race with another path can leave it.
    AlreadyEnding,
    /// Couldn't be marked; logged.
    Failed,
}

/// Take an old agreement out of the target group. One that may be live on-chain is cancelled
/// there too, which the cancel retry re-sends until it ends.
async fn cancel_unpaired<R, W, I, T>(
    ctx: &Ctx<R, W, I, T>,
    agreement: &crate::registry::IndexingAgreement,
) -> Unpaired
where
    R: AgreementRegistry + Sync,
    T: ChainClient,
{
    let may_be_live = agreement.status == crate::registry::IndexingAgreementStatus::AcceptedOnChain
        || (agreement.status == crate::registry::IndexingAgreementStatus::Created
            && agreement.terms_version_hash.is_some());
    if !may_be_live {
        return match ctx
            .registry
            .mark_indexing_agreement_as_canceled_by_requester(&agreement.id)
            .await
        {
            Ok(()) => Unpaired::Moved(IndexingAgreementStatus::CanceledByRequester),
            Err(err) => unmarked(agreement, &err),
        };
    }
    match crate::cancel_dispatch::start_cancel(
        &ctx.registry,
        &ctx.chain_client,
        agreement,
        crate::cancel_dispatch::CancelReason::NotWanted,
        &ctx.agreement_conf,
    )
    .await
    {
        Ok(crate::cancel_dispatch::CancelStarted::Ended) => {
            Unpaired::Moved(IndexingAgreementStatus::CanceledByRequester)
        }
        Ok(
            crate::cancel_dispatch::CancelStarted::NotLive
            | crate::cancel_dispatch::CancelStarted::MayBeLive,
        ) => Unpaired::Moved(IndexingAgreementStatus::Cancelling),
        Err(err) => unmarked(agreement, &err),
    }
}

/// Why an unpaired old agreement couldn't be marked, logged at the level it deserves: one that
/// ended, or started cancelling, since it was listed is expected and needs nothing more.
fn unmarked(
    agreement: &crate::registry::IndexingAgreement,
    err: &crate::registry::Error,
) -> Unpaired {
    if matches!(err, crate::registry::Error::NoRecordsUpdated) {
        tracing::debug!(
            agreement_id = %agreement.id,
            "Unpaired old agreement already ended or being cancelled"
        );
        return Unpaired::AlreadyEnding;
    }
    tracing::error!(
        error = %err,
        agreement_id = %agreement.id,
        "Failed to mark unpaired old agreement as ended in local DB"
    );
    Unpaired::Failed
}

/// The indexers whose agreement in `active` an unanswered offer in the target is set to cancel
/// once accepted. An offer the target drops is withdrawn in this pass, so it keeps nothing.
async fn awaiting_replacement<R>(
    registry: &R,
    active: &[crate::registry::IndexingAgreement],
    target_ids: &HashSet<IndexerId>,
) -> JobResult<HashSet<IndexerId>>
where
    R: PendingCancellationRegistry + Sync,
{
    let mut replaced = HashSet::new();
    for offer in active.iter().filter(|agreement| {
        agreement.status == IndexingAgreementStatus::Created
            && target_ids.contains(&agreement.indexer.id)
    }) {
        let pending = registry
            .get_pending_cancellations_by_new_agreement(offer.id)
            .await
            .map_err(|err| JobError::Retryable(err.into(), Duration::from_secs(5)))?;
        replaced.extend(pending.into_iter().map(|pending| pending.old_agreement_id));
    }
    Ok(active
        .iter()
        .filter(|agreement| replaced.contains(&agreement.id))
        .map(|agreement| agreement.indexer.id)
        .collect())
}

/// Olds reserved from cancellation: one per add-cancel pairing lost to a
/// withheld addition. Olds beyond the pairing count are true surplus (IISA
/// dropped them outright) and cancel immediately regardless of pacing.
fn reserved_cancel_count(cancels: usize, total_adds: usize, admitted_adds: usize) -> usize {
    cancels.min(total_adds) - cancels.min(admitted_adds)
}

/// Whether the pass can defer before selection because the global in-flight window is full. That
/// blocks only adds, so only a request still wanting growth (num_candidates > active) waits,
/// swaps included. Shrinks (0 = user cancel) and satisfied requests proceed.
fn should_defer_saturated(
    global_in_flight: u64,
    global_cap: Option<u32>,
    num_candidates: usize,
    active_count: usize,
) -> bool {
    match global_cap {
        Some(cap) => global_in_flight >= cap as u64 && num_candidates > active_count,
        None => false,
    }
}

/// Deferral delay in 12..=18s, derived from the request id. Capped requests poll
/// on a shared cadence; keying the delay off the id de-synchronises the herd so
/// they don't all contend for the single reassess lock on the same tick.
fn pacing_defer_delay(indexing_request_id: &IndexingRequestId) -> Duration {
    let bytes = indexing_request_id.as_uuid().as_bytes();
    let sum: u64 = bytes.iter().map(|&b| b as u64).sum();
    Duration::from_secs(12 + (sum % 7))
}

/// Decide which candidate indexers may receive a fresh offer without exceeding
/// the in-flight caps. Iterates in sorted order so a global-cap cutoff is
/// deterministic; None removes a cap, and a cap of 0 deliberately pauses offers.
fn plan_capped_additions(
    mut candidates: Vec<IndexerId>,
    in_flight_per_indexer: &HashMap<IndexerId, u64>,
    global_in_flight: u64,
    per_indexer_cap: Option<u32>,
    global_cap: Option<u32>,
) -> (Vec<IndexerId>, usize) {
    candidates.sort();
    let total = candidates.len();
    let mut admitted = Vec::with_capacity(total);
    let mut admitted_per_indexer: HashMap<IndexerId, u64> = HashMap::new();
    let mut admitted_total: u64 = 0;
    for id in candidates {
        if let Some(cap) = global_cap
            && global_in_flight + admitted_total >= cap as u64
        {
            continue;
        }
        if let Some(cap) = per_indexer_cap {
            let existing = in_flight_per_indexer.get(&id).copied().unwrap_or(0);
            let already = admitted_per_indexer.get(&id).copied().unwrap_or(0);
            if existing + already >= cap as u64 {
                continue;
            }
        }
        *admitted_per_indexer.entry(id).or_insert(0) += 1;
        admitted_total += 1;
        admitted.push(id);
    }
    let withheld = total - admitted.len();
    (admitted, withheld)
}

#[cfg(test)]
mod tests;
