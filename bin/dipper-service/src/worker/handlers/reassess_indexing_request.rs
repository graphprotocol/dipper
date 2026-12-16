use std::{
    collections::{BTreeMap, HashMap, HashSet},
    sync::Arc,
    time::Duration,
};

use dipper_core::{ids::IndexingRequestId, time::now_secs};
use dipper_iisa::{CandidateSelection, PriceCeilings, SelectedIndexer, SelectionError};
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
    /// EIP-712 domain the RCA terms hash is computed under, to persist
    /// `terms_version_hash` for the cancel path.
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

#[expect(
    clippy::cast_possible_truncation,
    clippy::cast_possible_wrap,
    clippy::cognitive_complexity,
    clippy::expect_used,
    clippy::too_many_lines,
    reason = "predates this lint; fix when next touched"
)]
pub async fn handle<R, W, I, T>(
    ctx: Ctx<R, W, I, T>,
    Message {
        indexing_request_id,
        deployment_id,
        deployment_chain_id,
        num_candidates: _,
    }: &Message,
) -> JobResult<()>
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
    // Only one reassessment runs globally at a time; if another loop holds the
    // lock this pass would diff the same baseline, so defer ~1s rather than park
    // this loop. Deferral isn't a failure: no backoff, no attempt count.
    let _reassess_guard = match ctx.reassess_lock.try_lock() {
        Ok(guard) => guard,
        Err(_) => return Err(JobError::Deferred(Duration::from_secs(1))),
    };

    // Use the request's target as it stands now, not when this job was queued: a burst of target
    // changes queues a job each, and only the latest should take effect. Cancelled means zero.
    let num_candidates = match ctx
        .registry
        .get_indexing_request_by_id(indexing_request_id)
        .await
        .map_err(|err| JobError::Fatal(err.into()))?
    {
        Some(request) if request.status == IndexingRequestStatus::Open => request.num_candidates,
        Some(_) => 0,
        None => {
            tracing::warn!(
                indexing_request_id = %indexing_request_id,
                "Reassessing an indexing request that doesn't exist; nothing to do"
            );
            return Ok(());
        }
    };

    // Get current active agreements for this indexing request. Fetched once here
    // (before the IISA call) so the saturated short-circuit below and the diff
    // further down share the same baseline without a second query.
    let active_agreements = ctx
        .registry
        .get_active_indexing_agreements_by_indexing_request_id(indexing_request_id)
        .await
        .map_err(|err| JobError::Fatal(err.into()))?;

    let current_ids: HashSet<IndexerId> = active_agreements
        .iter()
        .map(|agreement| agreement.indexer.id)
        .collect();

    // An agreement whose indexer stopped serving it keeps its slot while it may still be paid,
    // so it isn't replaced while both are paid; once it can't be, its replacement is queued.
    // Held slots only limit what is added, never what is cancelled.
    let held: HashSet<IndexerId> = ctx
        .registry
        .get_abandoned_indexers_holding_slots(indexing_request_id)
        .await
        .map_err(|err| JobError::Fatal(err.into()))?
        .into_iter()
        .collect();

    // In-flight offer counts, fetched once and reused by both the saturated
    // short-circuit (global figure only) and the per-indexer cap after IISA.
    let (in_flight_per_indexer, global_in_flight) = ctx
        .registry
        .count_created_agreements_by_indexer()
        .await
        .map_err(|err| JobError::Fatal(err.into()))?;
    let global_cap = ctx.agreement_conf.max_in_flight_offers_total;

    // When the in-flight window is known-full a top-up can't proceed, so defer
    // before paying for selection context and an IISA call. Anything else runs:
    // shrinks free slots and satisfied requests finish instead of polling.
    if should_defer_saturated(
        global_in_flight,
        global_cap,
        num_candidates.saturating_sub(held.len()),
        active_agreements.len(),
    ) {
        tracing::debug!(
            event = "offer_pacing_saturated",
            indexing_request_id = %indexing_request_id,
            deployment_id = %deployment_id,
            global_in_flight,
            global_cap = ?global_cap,
            "in-flight window full; deferring before IISA selection"
        );
        return Err(JobError::Deferred(pacing_defer_delay(indexing_request_id)));
    }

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

    // Per-chain mass-unresponsive breaker: when a large fraction of this chain's
    // DIPs-accepting pool is unresponsive at once it's a dipper-side outage, so
    // suppress this chain's exclusion rather than benching everyone serving it.
    if !unresponsive.is_empty() {
        let snapshot = ctx
            .dips_accepting_cache
            .get_or_fetch(&ctx.iisa, &chain_name, ceilings)
            .await;
        let suppress = ctx.unresponsive_breaker.evaluate(
            &chain_name,
            &unresponsive,
            snapshot.as_deref(),
            ctx.agreement_conf.mass_unresponsive_trip_fraction,
            ctx.agreement_conf.mass_unresponsive_reset_fraction,
            ctx.agreement_conf.dips_accepting_snapshot_max_age_hours,
        );
        if suppress {
            tracing::debug!(
                chain = chain_name.as_str(),
                would_bench = unresponsive.len(),
                "unresponsive breaker tripped; skipping this chain's unresponsive exclusion"
            );
        } else {
            // Sent as declined, which only stops new offers. IISA drops a group member on the
            // denylist, which would cancel an agreement it still serves.
            add_declined(
                &mut context.declined_indexers,
                *deployment_id,
                &unresponsive,
            );
        }
    }

    context.chain_id = Some(chain_name.clone());
    context.max_grt_per_30_days = ceilings.max_grt_per_30_days;
    context.max_grt_per_billion_entities_per_30_days =
        ceilings.max_grt_per_billion_entities_per_30_days;
    context.max_agreement_grt_per_30_days = Some(ctx.agreement_conf.max_agreement_grt_per_30_days);

    // If IISA is unreachable or refuses the request, the job is retried, by default twice after 1
    // then 2 minutes, then dropped. Falling back to another selection could swap good indexers for
    // random ones. A dropped request waits for the daily pass, which skips requests under 1 day.
    let target_selected: Vec<SelectedIndexer> = match ctx
        .iisa
        .select_indexers(*deployment_id, num_candidates, &context)
        .await
    {
        Ok(indexers) => indexers,
        Err(SelectionError::IisaServiceUnavailable) => {
            tracing::warn!(
                indexing_request_id=%indexing_request_id,
                "IISA service unavailable for reassessment, will retry"
            );
            return Err(JobError::Retryable(
                SelectionError::IisaServiceUnavailable.into(),
                Duration::from_secs(60),
            ));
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
            return Err(JobError::Retryable(err.into(), Duration::from_secs(60)));
        }
        Err(SelectionError::Error(e)) => return Err(JobError::Fatal(e)),
    };

    let target_ids: HashSet<IndexerId> = target_selected.iter().map(|s| s.id).collect();

    // What dipper would offer each new pick. A pick it can't offer to takes no slot, and the
    // old agreement it would have replaced stays, as for a withheld offer.
    let fallback_prices = ctx.chain_price.get(deployment_chain_id);
    let mut offers: HashMap<IndexerId, NewOffer> = HashMap::new();
    let mut unofferable = 0u32;
    for pick in target_selected
        .iter()
        .filter(|s| !current_ids.contains(&s.id) && !held.contains(&s.id))
    {
        match new_offer(
            &ctx.network,
            pick,
            &ceilings,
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

    // An agreement that an offer in the target is set to replace is cancelled once that offer is
    // accepted, and kept if the offer fails, so this pass leaves it alone.
    let awaiting_replacement =
        awaiting_replacement(&ctx.registry, &active_agreements, &target_ids).await?;

    // Compute the diff. New offers fill only what the agreements kept and the held slots leave
    // of the target, in IISA's order, and never for an indexer holding a slot.
    let to_cancel: HashSet<&IndexerId> = current_ids
        .difference(&target_ids)
        .filter(|id| !awaiting_replacement.contains(*id))
        .collect();
    let diff_add_count = target_ids.difference(&current_ids).count();
    let kept = current_ids.intersection(&target_ids).count();
    let room = num_candidates.saturating_sub(held.len() + kept);
    let to_add: HashSet<&IndexerId> = target_selected
        .iter()
        .map(|s| &s.id)
        .filter(|id| offers.contains_key(*id))
        .take(room)
        .collect();

    // Logs IISA's outcome with the diff, so "everyone declined" reads apart from "already synced".
    // `iisa_returned_count` below `requested_num_candidates` means IISA filtered candidates out,
    // usually declined or denylisted ones. `unofferable_count` counts picks dipper couldn't offer.
    tracing::info!(
        indexing_request_id=%indexing_request_id,
        deployment_id=%deployment_id,
        requested_num_candidates = num_candidates,
        held_slots = held.len(),
        iisa_returned_count = target_selected.len(),
        current_active_count = current_ids.len(),
        awaiting_replacement_count = awaiting_replacement.len(),
        to_add_count = to_add.len(),
        to_cancel_count = to_cancel.len(),
        unofferable_count = unofferable,
        "reassessment diff computed"
    );

    // Fewer offerable picks than requested (IISA returned fewer, or some lack a price or URL) is a
    // shortfall. `n_indexers_unavailable` fires once on entering it, even with an empty diff, and
    // the latch clears on recovery. The atomic latch update keeps a retried run from firing again.
    let offerable_picks = target_selected.len() - unofferable as usize;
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
                    agreements_requested: num_candidates as i32,
                    candidates_returned: offerable_picks as i32,
                },
            );
    }

    if to_cancel.is_empty() && to_add.is_empty() {
        tracing::debug!(
            indexing_request_id=%indexing_request_id,
            deployment_id=%deployment_id,
            "reassessment: no changes needed"
        );
        return Ok(());
    }

    // Pre-compute old agreements to cancel so we can pair replacements
    // atomically during registration.
    let mut old_to_cancel: Vec<_> = active_agreements
        .iter()
        .filter(|a| to_cancel.contains(&a.indexer.id))
        .collect();

    // Offers wait out a key too new for indexers to trust, held like paced ones.
    let key_wait = ctx.new_key_wait.remaining(time::OffsetDateTime::now_utc());

    // Offer pacing: create only as many agreements as the network can accept before the deadline,
    // so a burst does not queue offers that expire unaccepted. Adds left out for held slots count
    // as withheld, and the agreements they would replace stay until a later pass replaces them.
    let (capped_to_add, offer_pacing_withheld, reserved_cancel_count) = if to_add.is_empty() {
        let reserved = reserved_cancel_count(old_to_cancel.len(), diff_add_count, 0);
        (HashSet::new(), 0usize, reserved)
    } else if let Some(wait) = key_wait {
        tracing::info!(
            event = "offers_held_for_new_key",
            indexing_request_id = %indexing_request_id,
            deployment_id = %deployment_id,
            withheld_count = to_add.len(),
            wait_secs = wait.as_secs(),
            "dipper's key is too new for every indexer to trust yet; holding offers until it is"
        );
        let reserved = reserved_cancel_count(old_to_cancel.len(), diff_add_count, 0);
        (HashSet::new(), to_add.len(), reserved)
    } else {
        // Reuse the in-flight counts and global cap fetched at the top of the pass.
        let per_indexer_cap = ctx.agreement_conf.max_in_flight_offers_per_indexer;
        let candidates: Vec<IndexerId> = to_add.iter().map(|id| **id).collect();
        let (allowed, withheld) = plan_capped_additions(
            candidates,
            &in_flight_per_indexer,
            global_in_flight,
            per_indexer_cap,
            global_cap,
        );
        let reserved = reserved_cancel_count(old_to_cancel.len(), diff_add_count, allowed.len());
        if withheld > 0 {
            tracing::info!(
                event = "offer_pacing_capped",
                indexing_request_id = %indexing_request_id,
                deployment_id = %deployment_id,
                withheld_count = withheld,
                reserved_cancel_count = reserved,
                global_in_flight,
                global_cap = ?global_cap,
                per_indexer_cap = ?per_indexer_cap,
                "withholding offers to stay within in-flight caps"
            );
        }
        (
            allowed.into_iter().collect::<HashSet<IndexerId>>(),
            withheld,
            reserved,
        )
    };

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
    old_to_cancel.truncate(old_to_cancel.len() - reserved_cancel_count);
    let mut old_iter = old_to_cancel.into_iter();

    let mut successful_new_ids: Vec<dipper_core::ids::IndexingAgreementId> = vec![];
    // 0x addresses of the indexers we successfully sent proposals to this cycle,
    // for the `proposed` lifecycle event emitted after the loop.
    let mut proposed_candidates: Vec<String> = vec![];
    let mut add_failures = unofferable;
    let mut _pending_recorded = 0u32;
    // Add before cancelling so the request is never short: an agreement being replaced stays until
    // the chain_listener sees its replacement accepted on-chain.
    for indexer_id in &capped_to_add {
        let NewOffer {
            indexer: candidate,
            tokens_per_second,
            tokens_per_entity_per_second,
        } = offers
            .remove(indexer_id)
            .expect("ID from to_add must have an offer");

        let terms_metadata = IndexingAgreementTermsMetadata {
            tokens_per_second,
            tokens_per_entity_per_second,
            subgraph_deployment_id: *deployment_id,
            protocol_network: ctx.signer.chain_id(),
            chain_id: *deployment_chain_id,
            // Same clock as `deadline` below, so the expiry event's two timestamps agree.
            proposed_at: now,
        };

        // 1 flat contract cap for every chain: at large subgraph sizes the per-entity rate swamps
        // per-chain differences in the base rate, and the cap still bites if metadata is bad.
        let agreement_cap_grt = ctx.agreement_conf.max_agreement_grt_per_30_days;

        // The RecurringAgreementManager contract is the payer and is flagged as
        // the agreement owner via the conditions bit.
        let payer = ctx.agreement_conf.recurring_agreement_manager;

        let terms = IndexingAgreementTerms {
            payer,
            service_provider: candidate.id.into_inner(),
            data_service: ctx.agreement_conf.data_service,
            ends_at: now.saturating_add(ctx.agreement_conf.duration_seconds),
            // 0 for now: the contract adds it to the first collection's allowance, so any other
            // value lets the first month claim past the monthly ceiling. The ongoing rate pays for
            // the initial sync instead.
            max_initial_tokens: U256::ZERO,
            max_ongoing_tokens_per_second:
                super::selection_helpers::grt_per_30_days_to_wei_per_second(agreement_cap_grt),
            min_seconds_per_collection: ctx.agreement_conf.min_seconds_per_collection,
            max_seconds_per_collection: ctx.agreement_conf.max_seconds_per_collection,
            deadline: now.saturating_add(ctx.agreement_conf.deadline_seconds),
            conditions: CONDITION_AGREEMENT_OWNER,
            metadata: terms_metadata,
        };

        // Generate a UUID for nonce derivation, then compute the on-chain ID
        // which becomes the agreement's primary key.
        let nonce_uuid = uuid::Uuid::now_v7();
        let agreement_id_candidate = compute_on_chain_id(nonce_uuid, &terms);

        // Persist the EIP-712 terms hash now so the cancel path can pass it to
        // the manager's cancelAgreement().
        let terms_version_hash = Some(compute_terms_version_hash(
            nonce_uuid,
            &terms,
            &ctx.rca_domain,
        ));

        // If this add replaces an old agreement, register both atomically
        // so a crash cannot leave an agreement without its pending cancellation.
        let agreement_id = if let Some(old_agreement) = old_iter.next() {
            match ctx
                .registry
                .register_agreement_with_pending_cancellation(
                    NewAgreementParams {
                        agreement_id: agreement_id_candidate,
                        nonce_uuid,
                        request_id: *indexing_request_id,
                        deployment_id: *deployment_id,
                        indexer_id: candidate.id,
                        indexer_url: candidate.url.clone(),
                        terms,
                        terms_version_hash,
                    },
                    old_agreement.id,
                )
                .await
            {
                Ok(id) => {
                    tracing::info!(
                        agreement_id = %id,
                        indexing_request_id = %indexing_request_id,
                        old_status = "none",
                        new_status = %IndexingAgreementStatus::Created,
                        reason = "reassessment_replacement",
                        "agreement state transition"
                    );
                    _pending_recorded += 1;
                    id
                }
                Err(err) => {
                    add_failures += 1;
                    tracing::error!(
                        error=%err,
                        indexer_id=%indexer_id,
                        old_agreement_id=%old_agreement.id,
                        "Failed to register replacement agreement, skipping indexer"
                    );
                    continue;
                }
            }
        } else {
            match ctx
                .registry
                .register_new_indexing_agreement(NewAgreementParams {
                    agreement_id: agreement_id_candidate,
                    nonce_uuid,
                    request_id: *indexing_request_id,
                    deployment_id: *deployment_id,
                    indexer_id: candidate.id,
                    indexer_url: candidate.url.clone(),
                    terms,
                    terms_version_hash,
                })
                .await
            {
                Ok(id) => {
                    tracing::info!(
                        agreement_id = %id,
                        indexing_request_id = %indexing_request_id,
                        old_status = "none",
                        new_status = %IndexingAgreementStatus::Created,
                        reason = "reassessment_addition",
                        "agreement state transition"
                    );
                    id
                }
                Err(err) => {
                    add_failures += 1;
                    tracing::error!(
                        error=%err,
                        indexer_id=%indexer_id,
                        "Failed to register new indexing agreement, skipping indexer"
                    );
                    continue;
                }
            }
        };

        if let Err(err) = ctx
            .queue
            .send_indexing_agreement_proposal(
                candidate.url,
                agreement_id,
                *indexing_request_id,
                *deployment_id,
                *deployment_chain_id,
                // Background: a downstream proposal job (see JobPriority).
                JobPriority::Background,
            )
            .await
        {
            add_failures += 1;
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
            successful_new_ids.push(agreement_id);
            proposed_candidates.push(indexer_id.to_string());
        }
    }

    // Offers went out but none is accepted yet: emit `proposed` with this cycle's candidates and
    // the acceptance deadline. Later reassessments emit it again when they send new offers.
    if !proposed_candidates.is_empty() {
        ctx.subgraph_indexing_agreements_events_emitter
            .produce_subgraph_indexing_agreement_proposed(
                *deployment_id,
                ctx.signer.chain_id(),
                proto::SubgraphIndexingAgreementProposed {
                    candidates: proposed_candidates,
                    request_expires_at: now.saturating_add(ctx.agreement_conf.deadline_seconds),
                },
            );
    }

    // Cancel old agreements that have no replacement to pair with: these indexers
    // leave the target group with nothing taking their place.
    let mut directly_cancelled = 0u32;
    let mut cancel_failures = 0u32;
    for old_agreement in old_iter {
        let new_status = match cancel_unpaired(&ctx, old_agreement).await {
            Unpaired::Moved(new_status) => new_status,
            Unpaired::AlreadyEnding => continue,
            Unpaired::Failed => {
                cancel_failures += 1;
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
        directly_cancelled += 1;
    }

    if add_failures > 0 {
        tracing::warn!(
            indexing_request_id=%indexing_request_id,
            failures=add_failures,
            "some agreement additions failed during reassessment"
        );
    }

    if cancel_failures > 0 {
        // An agreement that couldn't be marked keeps its status: the orphan-cancel sweep
        // retries it once the request is Canceled, the periodic reassignment service
        // (24 h) while it is Open.
        tracing::warn!(
            indexing_request_id=%indexing_request_id,
            failures=cancel_failures,
            "some agreements could not be marked for cancelling during reassessment; retry \
             will fire via the orphan-cancel sweep (Canceled requests) or the periodic \
             reassignment service (Open requests over-target)"
        );
    }

    tracing::info!(
        indexing_request_id = %indexing_request_id,
        deployment_id = %deployment_id,
        created = successful_new_ids.len(),
        canceled = directly_cancelled,
        cancel_failures,
        add_failures,
        "reassessment summary"
    );

    if !successful_new_ids.is_empty() {
        ctx.chain_listener_notify.notify_one();
    }

    // Deferred re-queues without counting an attempt, so we poll to top up the
    // withheld adds: acceptance events don't re-trigger reassessment, and the
    // re-run re-diffs so already-created agreements drop out of to_add.
    if offer_pacing_withheld > 0 {
        let delay = pacing_defer_delay(indexing_request_id);
        return Err(JobError::Deferred(
            key_wait.map_or(delay, |wait| wait.saturating_add(delay)),
        ));
    }

    Ok(())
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

/// Compute the EIP-712 terms hash persisted for the protocol-managed cancel
/// path, reusing the proposal signer's RCA-to-sol conversion and signing-hash so
/// the value matches the hash dipper signs over.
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
