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

use super::selection_context::gather_selection_context;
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
        .map_err(JobError::registry)?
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
        .map_err(JobError::registry)?;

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
        .map_err(JobError::registry)?
        .into_iter()
        .collect();

    // In-flight offer counts, fetched once and reused by both the saturated
    // short-circuit (global figure only) and the per-indexer cap after IISA.
    let (in_flight_per_indexer, global_in_flight) = ctx
        .registry
        .count_created_agreements_by_indexer()
        .await
        .map_err(JobError::registry)?;
    let global_cap = ctx.agreement_conf.max_in_flight_offers_total();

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
        ctx.agreement_conf.declined_indexer_lookback_days(),
        ctx.agreement_conf.price_rejection_lookback_days(),
        ctx.agreement_conf.transient_rejection_lookback_minutes(),
        ctx.agreement_conf.uncertain_rejection_lookback_days(),
        ctx.agreement_conf.unresponsive_indexer_lookback_days(),
        ctx.agreement_conf.non_accepting_test_interval_minutes(),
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
    let ceilings = PriceCeilings {
        max_grt_per_30_days: Some(ctx.agreement_conf.max_grt_per_30_days_for(&chain_name)),
        max_grt_per_billion_entities_per_30_days: Some(
            ctx.agreement_conf
                .max_grt_per_billion_entities_per_30_days(),
        ),
    };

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
            ctx.agreement_conf.mass_unresponsive_trip_fraction(),
            ctx.agreement_conf.mass_unresponsive_reset_fraction(),
            ctx.agreement_conf.dips_accepting_snapshot_max_age_hours(),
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
            let declined = context.declined_indexers.entry(*deployment_id).or_default();
            for indexer in unresponsive {
                if !declined.contains(&indexer) {
                    declined.push(indexer);
                }
            }
        }
    }

    context.chain_id = Some(chain_name.clone());
    context.max_grt_per_30_days = ceilings.max_grt_per_30_days;
    context.max_grt_per_billion_entities_per_30_days =
        ceilings.max_grt_per_billion_entities_per_30_days;
    context.max_agreement_grt_per_30_days =
        Some(ctx.agreement_conf.max_agreement_grt_per_30_days());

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
        let per_indexer_cap = ctx.agreement_conf.max_in_flight_offers_per_indexer();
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
        let agreement_cap_grt = ctx.agreement_conf.max_agreement_grt_per_30_days();

        // The RecurringAgreementManager contract is the payer and is flagged as
        // the agreement owner via the conditions bit.
        let payer = ctx.agreement_conf.recurring_agreement_manager();

        let terms = IndexingAgreementTerms {
            payer,
            service_provider: candidate.id.into_inner(),
            data_service: ctx.agreement_conf.data_service(),
            ends_at: now.saturating_add(ctx.agreement_conf.duration_seconds()),
            // 0 for now: the contract adds it to the first collection's allowance, so any other
            // value lets the first month claim past the monthly ceiling. The ongoing rate pays for
            // the initial sync instead.
            max_initial_tokens: U256::ZERO,
            max_ongoing_tokens_per_second:
                super::selection_helpers::grt_per_30_days_to_wei_per_second(agreement_cap_grt),
            min_seconds_per_collection: ctx.agreement_conf.min_seconds_per_collection(),
            max_seconds_per_collection: ctx.agreement_conf.max_seconds_per_collection(),
            deadline: now.saturating_add(ctx.agreement_conf.deadline_seconds()),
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
                    request_expires_at: now.saturating_add(ctx.agreement_conf.deadline_seconds()),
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

#[cfg(test)]
mod lifecycle_event_tests {
    //! Drives the real [`handle`] against in-memory mocks of the registry, queue, IISA and chain
    //! client, with a [`CapturingEventsProducer`] to assert exactly which lifecycle events fire
    //! (`n_indexers_unavailable`, `proposed`, `terminated`) and with which payloads.

    use std::{
        collections::{BTreeMap, HashMap, HashSet},
        sync::{Arc, Mutex},
    };

    use async_trait::async_trait;
    use dipper_core::ids::{IndexingAgreementId, IndexingRequestId};
    use dipper_iisa::{
        CandidateSelection, PriceCeilings, SelectedIndexer, SelectionContext, SelectionError,
    };
    use dipper_rpc::indexer::indexer_client::sol::RecurringCollectionAgreement;
    use thegraph_core::{
        DeploymentId, IndexerId,
        alloy::{
            primitives::{Address, B256, ChainId, U256},
            sol_types::Eip712Domain,
        },
    };
    use time::OffsetDateTime;
    use url::Url;

    use super::{Ctx, Duration, JobError, JobResult, KeyWait, Message, handle};
    use crate::{
        chain_client::{AgreementOnChain, ChainClient, ChainClientError},
        config::{IndexingAgreementChainPrices, IndexingAgreementConfig},
        network::{
            provider::NetworkProviderService,
            service::{
                chain_listener::{ChainListenerState, ChainListenerStateRegistry},
                indexer_urls,
            },
        },
        registry::{
            AgreementFeeRate, Indexer, IndexerDenylistRegistry, IndexingAgreement,
            IndexingAgreementStatus, IndexingAgreementTerms, IndexingAgreementTermsMetadata,
            IndexingRequest, IndexingRequestRegistry, IndexingRequestStatus, NewAgreementParams,
            PendingCancellation, PendingCancellationRegistry, Result as RegistryResult,
            SetTargetOutcome, WithheldIndexers,
        },
        signing::eip712::Eip712Signer,
        test_support::{CapturedEvent, CapturingEventsProducer},
    };

    const TEST_PROTOCOL_CHAIN_ID: ChainId = 42161;
    const TEST_DEPLOYMENT_CHAIN_ID: ChainId = 1;

    fn deployment() -> DeploymentId {
        "QmTXzATwNfgGVukV1fX2T6xw9f6LAYRVWpsdXyRWzUR2H9"
            .parse()
            .unwrap()
    }

    fn indexer_id(byte: u8) -> IndexerId {
        IndexerId::from(Address::repeat_byte(byte))
    }

    fn indexer_url() -> Url {
        Url::parse("https://indexer.example").unwrap()
    }

    // ---- Mock: IISA candidate selection -------------------------------------

    /// Returns a fixed list of [`SelectedIndexer`], at most as many as asked for, and
    /// records every selection context and DIPs-accepting price ceiling it receives.
    #[derive(Default)]
    struct MockIisa {
        selected: Vec<SelectedIndexer>,
        /// When set, selection is refused with this HTTP status and response body.
        rejects_with: Option<(u16, &'static str)>,
        contexts: Arc<Mutex<Vec<SelectionContext>>>,
        dips_ceilings: Arc<Mutex<Vec<PriceCeilings>>>,
        /// The chain's DIPs-accepting pool, reported as just computed. Empty reports no
        /// scores loaded, which leaves the unresponsive breaker inactive.
        dips_pool: Vec<IndexerId>,
    }

    #[async_trait]
    impl CandidateSelection for MockIisa {
        async fn select_indexers(
            &self,
            _deployment_id: DeploymentId,
            num_candidates: usize,
            context: &SelectionContext,
        ) -> std::result::Result<Vec<SelectedIndexer>, SelectionError> {
            self.contexts.lock().unwrap().push(context.clone());
            if let Some((status, body)) = self.rejects_with {
                return Err(SelectionError::IisaRejected {
                    status,
                    body: body.to_string(),
                });
            }
            Ok(self.selected.iter().take(num_candidates).cloned().collect())
        }

        async fn dips_accepting_indexers(
            &self,
            _chain: &str,
            ceilings: PriceCeilings,
        ) -> std::result::Result<dipper_iisa::DipsAcceptingSnapshot, SelectionError> {
            self.dips_ceilings.lock().unwrap().push(ceilings);
            let computed_at = (!self.dips_pool.is_empty()).then(|| {
                time::OffsetDateTime::now_utc()
                    .format(&time::format_description::well_known::Rfc3339)
                    .unwrap()
            });
            Ok(dipper_iisa::DipsAcceptingSnapshot {
                computed_at,
                indexers: self.dips_pool.clone(),
            })
        }
    }

    // ---- Mock: worker queue --------------------------------------------------

    /// Records every `send_indexing_agreement_proposal` call's indexer URL. Clone shares the
    /// buffer for inspection after `handle`.
    #[derive(Default, Clone)]
    struct MockQueue {
        proposals: Arc<Mutex<Vec<Url>>>,
    }

    #[async_trait]
    impl crate::worker::service::WorkerQueue for MockQueue {
        async fn send_indexing_agreement_proposal(
            &self,
            candidate_url: Url,
            _agreement_id: IndexingAgreementId,
            _indexing_request_id: IndexingRequestId,
            _deployment_id: DeploymentId,
            _deployment_chain_id: ChainId,
            _priority: crate::worker::queue::JobPriority,
        ) -> anyhow::Result<crate::worker::queue::JobId> {
            self.proposals.lock().unwrap().push(candidate_url);
            Ok(crate::worker::queue::JobId::default())
        }

        async fn reassess_indexing_request(
            &self,
            _indexing_request_id: IndexingRequestId,
            _deployment_id: DeploymentId,
            _deployment_chain_id: ChainId,
            _num_candidates: usize,
            _priority: crate::worker::queue::JobPriority,
        ) -> anyhow::Result<crate::worker::queue::JobId> {
            unimplemented!("not exercised by reassess handler")
        }

        async fn cancel_rejected_agreement_on_chain(
            &self,
            _agreement_id: IndexingAgreementId,
            _accept: Option<crate::worker::service::ChainAccept>,
            _priority: crate::worker::queue::JobPriority,
        ) -> anyhow::Result<crate::worker::queue::JobId> {
            unimplemented!()
        }

        async fn submit_offer(
            &self,
            _agreement_id: IndexingAgreementId,
            _indexing_request_id: IndexingRequestId,
            _indexer_url: Url,
            _deployment_id: DeploymentId,
            _deployment_chain_id: ChainId,
            _priority: crate::worker::queue::JobPriority,
        ) -> anyhow::Result<crate::worker::queue::JobId> {
            unimplemented!("not exercised by reassess handler")
        }
    }

    // ---- Mock: chain client --------------------------------------------------

    /// Shows every agreement live until a cancel is sent for it, unless nothing is on
    /// chain, and records the id of every agreement it was asked to cancel.
    #[derive(Default, Clone)]
    struct MockChainClient {
        cancelled: Arc<Mutex<Vec<[u8; 16]>>>,
        nothing_on_chain: bool,
        /// When set, each cancel records whether its agreement was already marked cancelling.
        marked_cancelling: Option<Arc<Mutex<Vec<IndexingAgreementId>>>>,
        marked_at_cancel: Arc<Mutex<Vec<bool>>>,
        fail_cancel: bool,
    }

    #[async_trait]
    impl ChainClient for MockChainClient {
        async fn latest_block_timestamp(&self) -> std::result::Result<u64, ChainClientError> {
            Err(ChainClientError::RpcError(anyhow::anyhow!(
                "latest_block_timestamp not mocked"
            )))
        }

        async fn offer_via_manager(
            &self,
            _rca: &RecurringCollectionAgreement,
        ) -> std::result::Result<Option<B256>, ChainClientError> {
            Ok(None)
        }

        async fn cancel_via_manager(
            &self,
            _collector: Address,
            agreement_id: &[u8; 16],
            _version_hash: B256,
            _options: u16,
        ) -> std::result::Result<Option<B256>, ChainClientError> {
            if self.fail_cancel {
                return Err(ChainClientError::RpcError(anyhow::anyhow!("rpc down")));
            }
            self.cancelled.lock().unwrap().push(*agreement_id);
            if let Some(marked) = &self.marked_cancelling {
                let id = IndexingAgreementId::from_bytes(*agreement_id);
                let was_marked = marked.lock().unwrap().contains(&id);
                self.marked_at_cancel.lock().unwrap().push(was_marked);
            }
            Ok(Some(B256::repeat_byte(0xcd)))
        }

        async fn reconcile_provider(
            &self,
            _collector: Address,
            _provider: Address,
        ) -> std::result::Result<Option<B256>, ChainClientError> {
            Ok(None)
        }
        async fn reconcile_agreement(
            &self,
            _collector: Address,
            _agreement_id: &[u8; 16],
        ) -> Result<Option<B256>, ChainClientError> {
            unimplemented!()
        }

        async fn agreement_on_chain(
            &self,
            agreement_id: &[u8; 16],
        ) -> std::result::Result<AgreementOnChain, ChainClientError> {
            Ok(AgreementOnChain::live_if(
                !self.nothing_on_chain && !self.cancelled.lock().unwrap().contains(agreement_id),
            ))
        }
    }

    // ---- Mock: registry (all five traits) -----------------------------------

    /// In-memory registry seeded with the active agreements for the request.
    /// Only the methods the exercised reassess path touches return data; the
    /// rest `unimplemented!()`.
    #[derive(Default)]
    struct MockRegistry {
        active_agreements: Vec<IndexingAgreement>,
        accepted_count: i64,
        /// When true, `get_chain_listener_state` errors, driving `resolve_deadline_clock`
        /// onto its retry path -- used to assert the shortfall event isn't emitted first.
        chain_state_lookup_fails: bool,
        /// Coverage-shortfall latch, mirroring the DB column (starts `false`).
        /// `set_indexing_request_shortfall_active` flips it and reports whether it
        /// changed, so tests can exercise the transition-based emit.
        shortfall_active: std::sync::Mutex<bool>,
        /// Ids marked CanceledByRequester locally.
        marked_cancelled: Arc<Mutex<Vec<IndexingAgreementId>>>,
        marked_cancelling: Arc<Mutex<Vec<IndexingAgreementId>>>,
        /// Indexers holding a slot with an agreement they stopped serving.
        held: Vec<IndexerId>,
        /// Indexers reported as recently unresponsive, which wakes the breaker.
        unresponsive: Vec<IndexerId>,
        /// Indexers reported as having stopped accepting offers, and how many were offered to.
        withheld: Vec<IndexerId>,
        offered: usize,
        /// Indexers reported as benched for not trusting dipper's key.
        untrusting: Vec<IndexerId>,
        /// Indexers reported as benched for being too busy to take offers.
        busy: Vec<IndexerId>,
        /// The stored request the job reads its target from.
        request: Option<IndexingRequest>,
        /// Agreements on the deployment that hold no slot of the request, such as one dipper is
        /// still cancelling.
        other_agreements_on_deployment: Vec<IndexingAgreement>,
        /// Per deployment, the indexers reported as having recently declined it.
        declined: HashMap<DeploymentId, Vec<IndexerId>>,
        /// Per deployment, the indexers reported as holding an agreement on it.
        pending: HashMap<DeploymentId, Vec<IndexerId>>,
        /// Per offer, the agreements it is set to cancel once accepted.
        pending_cancellations: HashMap<IndexingAgreementId, Vec<IndexingAgreementId>>,
        /// When true, reading an offer's pending cancellations fails.
        pending_lookup_fails: bool,
        /// When true, reading the request fails as if the database were down.
        request_read_fails: bool,
        /// When true, reading the denylist fails as if the database were down.
        denylist_read_fails: bool,
    }

    #[async_trait]
    impl IndexingRequestRegistry for MockRegistry {
        async fn set_indexing_target_candidates(
            &self,
            _requested_by: Address,
            _deployment_id: DeploymentId,
            _deployment_chain_id: ChainId,
            _num_candidates: usize,
        ) -> RegistryResult<SetTargetOutcome> {
            unimplemented!()
        }
        async fn get_indexing_requests_page(
            &self,
            _after: Option<IndexingRequestId>,
            _status: Option<crate::registry::IndexingRequestStatus>,
            _limit: u32,
        ) -> crate::registry::Result<crate::registry::RequestsPage> {
            unimplemented!()
        }
        async fn get_indexing_request_by_id(
            &self,
            id: &IndexingRequestId,
        ) -> RegistryResult<Option<IndexingRequest>> {
            if self.request_read_fails {
                return Err(crate::registry::Error::BackendError(
                    dipper_pgregistry::Error::DbError(sqlx::Error::PoolTimedOut),
                ));
            }
            Ok(self.request.clone().filter(|request| request.id == *id))
        }
        async fn get_indexing_requests_by_deployment_id(
            &self,
            _deployment_id: &DeploymentId,
        ) -> RegistryResult<Vec<IndexingRequest>> {
            unimplemented!()
        }
        async fn get_open_indexing_requests_for_reassessment(
            &self,
            _min_age_seconds: i64,
            _batch_size: i64,
        ) -> RegistryResult<Vec<IndexingRequest>> {
            unimplemented!()
        }
        async fn get_short_requests_on_deployments_with_ended_agreements(
            &self,
            _since_seconds: i64,
            _batch_size: i64,
        ) -> crate::registry::Result<Vec<crate::registry::IndexingRequest>> {
            unimplemented!()
        }
        async fn set_indexing_request_shortfall_active(
            &self,
            _id: &IndexingRequestId,
            active: bool,
        ) -> RegistryResult<bool> {
            let mut latch = self.shortfall_active.lock().unwrap();
            let changed = *latch != active;
            *latch = active;
            Ok(changed)
        }
    }

    #[async_trait]
    impl crate::registry::StubAgreementRegistry for MockRegistry {
        // gather_selection_context: every agreement on the deployment.
        async fn get_indexing_agreements_by_deployment_id(
            &self,
            _deployment_id: &DeploymentId,
        ) -> RegistryResult<Vec<IndexingAgreement>> {
            Ok(self
                .active_agreements
                .iter()
                .chain(&self.other_agreements_on_deployment)
                .cloned()
                .collect())
        }
        // gather_selection_context: pending agreements, none unless a test sets them.
        async fn get_pending_agreement_indexers_by_deployment(
            &self,
            _indexer_ids: &[IndexerId],
        ) -> RegistryResult<HashMap<DeploymentId, Vec<IndexerId>>> {
            Ok(self.pending.clone())
        }
        // gather_selection_context: declined indexers, none unless a test sets them.
        async fn get_declined_indexers_by_deployment(
            &self,
            _default_lookback_days: i32,
            _price_lookback_days: i32,
            _transient_lookback_minutes: i32,
            _uncertain_lookback_days: i32,
        ) -> RegistryResult<HashMap<DeploymentId, Vec<IndexerId>>> {
            Ok(self.declined.clone())
        }
        // The handler's current-state baseline for the diff.
        async fn get_active_indexing_agreements_by_indexing_request_id(
            &self,
            _request_id: &IndexingRequestId,
        ) -> RegistryResult<Vec<IndexingAgreement>> {
            Ok(self.active_agreements.clone())
        }
        async fn get_abandoned_indexers_holding_slots(
            &self,
            _request_id: &IndexingRequestId,
        ) -> RegistryResult<Vec<IndexerId>> {
            Ok(self.held.clone())
        }
        // Populates the `terminated` event's remaining count.
        async fn count_accepted_agreements_by_deployment(
            &self,
            _deployment_id: &DeploymentId,
        ) -> RegistryResult<i64> {
            Ok(self.accepted_count)
        }
        async fn register_new_indexing_agreement(
            &self,
            params: NewAgreementParams,
        ) -> RegistryResult<IndexingAgreementId> {
            Ok(params.agreement_id)
        }
        async fn register_agreement_with_pending_cancellation(
            &self,
            params: NewAgreementParams,
            _old_agreement_id: IndexingAgreementId,
        ) -> RegistryResult<IndexingAgreementId> {
            Ok(params.agreement_id)
        }
        async fn get_unresponsive_indexers(
            &self,
            _lookback_days: i32,
            _chain_id: ChainId,
        ) -> RegistryResult<Vec<IndexerId>> {
            Ok(self.unresponsive.clone())
        }
        async fn get_indexers_to_withhold_offers_from(
            &self,
            _test_interval_minutes: i32,
        ) -> RegistryResult<WithheldIndexers> {
            Ok(WithheldIndexers {
                indexers: self.withheld.clone(),
                offered: self.offered,
            })
        }
        async fn get_indexers_benched_for_not_trusting_dipper(
            &self,
        ) -> RegistryResult<Vec<IndexerId>> {
            Ok(self.untrusting.clone())
        }
        async fn get_indexers_benched_for_being_busy(&self) -> RegistryResult<Vec<IndexerId>> {
            Ok(self.busy.clone())
        }
        async fn count_created_agreements_by_indexer(
            &self,
        ) -> RegistryResult<(std::collections::HashMap<IndexerId, u64>, u64)> {
            Ok((std::collections::HashMap::new(), 0))
        }
        // Cancel path: pre-mark the local row terminal.
        async fn mark_indexing_agreement_as_canceled_by_requester(
            &self,
            id: &IndexingAgreementId,
        ) -> RegistryResult<()> {
            self.marked_cancelled.lock().unwrap().push(*id);
            Ok(())
        }
        async fn mark_indexing_agreement_as_cancelling(
            &self,
            id: &IndexingAgreementId,
        ) -> RegistryResult<()> {
            self.marked_cancelling.lock().unwrap().push(*id);
            Ok(())
        }

        // gather_selection_context: optimistic DIPs fees (none).
        async fn get_agreement_fee_rates(&self) -> RegistryResult<Vec<AgreementFeeRate>> {
            Ok(Vec::new())
        }
    }

    #[async_trait]
    impl IndexerDenylistRegistry for MockRegistry {
        // gather_selection_context: empty denylist.
        async fn get_indexer_denylist(&self) -> RegistryResult<Vec<IndexerId>> {
            if self.denylist_read_fails {
                return Err(crate::registry::Error::BackendError(
                    dipper_pgregistry::Error::DbError(sqlx::Error::PoolTimedOut),
                ));
            }
            Ok(Vec::new())
        }
    }

    #[async_trait]
    impl PendingCancellationRegistry for MockRegistry {
        async fn get_pending_cancellations_by_new_agreement(
            &self,
            new_agreement_id: IndexingAgreementId,
        ) -> RegistryResult<Vec<PendingCancellation>> {
            if self.pending_lookup_fails {
                return Err(crate::registry::Error::NoRecordsUpdated);
            }
            Ok(self
                .pending_cancellations
                .get(&new_agreement_id)
                .into_iter()
                .flatten()
                .map(|&old_agreement_id| PendingCancellation { old_agreement_id })
                .collect())
        }
        async fn delete_pending_cancellations_by_new_agreement(
            &self,
            _new_agreement_id: IndexingAgreementId,
        ) -> RegistryResult<()> {
            unimplemented!()
        }
        async fn delete_pending_cancellation(
            &self,
            _new_agreement_id: IndexingAgreementId,
            _old_agreement_id: IndexingAgreementId,
        ) -> RegistryResult<()> {
            unimplemented!()
        }
        async fn list_executable_pending_cancellations(
            &self,
            _limit: i64,
        ) -> RegistryResult<Vec<IndexingAgreementId>> {
            unimplemented!()
        }
    }

    #[async_trait]
    impl ChainListenerStateRegistry for MockRegistry {
        async fn get_chain_listener_state(
            &self,
            _chain_id: u64,
        ) -> RegistryResult<Option<ChainListenerState>> {
            if self.chain_state_lookup_fails {
                return Err(crate::registry::Error::NoRecordsUpdated);
            }
            Ok(None)
        }
        async fn update_chain_listener_state(
            &self,
            _chain_id: u64,
            _cursor: &crate::network::service::chain_events::Cursor,
            _last_processed_block_timestamp: Option<u64>,
            _last_seen_block_timestamp: Option<u64>,
        ) -> RegistryResult<()> {
            unimplemented!()
        }
    }

    // ---- Test fixtures -------------------------------------------------------

    fn test_signer() -> Eip712Signer {
        Eip712Signer::new(
            TEST_PROTOCOL_CHAIN_ID,
            Eip712Domain::new(
                Some("RecurringCollector".into()),
                Some("1".into()),
                Some(U256::from(TEST_PROTOCOL_CHAIN_ID)),
                Some(Address::repeat_byte(0x42)),
                None,
            ),
        )
    }

    /// Base-price ceilings an operator set in full: 1 for each of `chains`, and the fallback.
    fn ceilings_set(
        chains: &[(&str, f64)],
        fallback: f64,
    ) -> Arc<crate::price_ceilings::BasePriceCeilings> {
        let chains = chains
            .iter()
            .map(|(chain, ceiling)| ((*chain).to_string(), *ceiling))
            .collect();
        Arc::new(crate::price_ceilings::BasePriceCeilings::set(
            chains, fallback,
        ))
    }

    fn test_agreement_conf() -> IndexingAgreementConfig {
        IndexingAgreementConfig {
            data_service: Address::repeat_byte(0x03),
            recurring_collector: Address::repeat_byte(0x04),
            recurring_agreement_manager: Address::repeat_byte(0x05),
            max_agreement_grt_per_30_days: 1000.0,
            max_seconds_per_collection: 3600,
            min_seconds_per_collection: 60,
            duration_seconds: 86400,
            deadline_seconds: 3600,
            declined_indexer_lookback_days: 30,
            price_rejection_lookback_days: 1,
            transient_rejection_lookback_minutes: 30,
            uncertain_rejection_lookback_days: 1,
            base_price_ceilings: ceilings_set(&[("test-chain", 450.0)], 1800.0),
            max_grt_per_billion_entities_per_30_days: 2000.0,
            ..IndexingAgreementConfig::for_tests()
        }
    }

    fn empty_networks_registry() -> graph_networks_registry::NetworksRegistry {
        graph_networks_registry::NetworksRegistry::from_json(
            r#"{
                "$schema": "https://example/schema.json",
                "description": "test",
                "networks": [],
                "title": "test",
                "updatedAt": "2024-01-01T00:00:00Z",
                "version": "0.0.0"
            }"#,
        )
        .expect("empty registry")
    }

    /// Build a `Ctx` wired with the given mocks plus a seeded indexer-URL snapshot.
    /// Returns the assembled `Ctx`. `events` is shared (clone) so the caller can
    /// assert on it after `handle` runs.
    #[allow(clippy::type_complexity)]
    fn build_ctx<I>(
        registry: MockRegistry,
        iisa: I,
        queue: MockQueue,
        chain_client: MockChainClient,
        events: CapturingEventsProducer,
        snapshot: indexer_urls::Snapshot,
    ) -> Ctx<MockRegistry, MockQueue, I, MockChainClient> {
        let network = NetworkProviderService::new(indexer_urls::Handle::for_test(snapshot));
        Ctx {
            signer: Arc::new(test_signer()),
            agreement_conf: Arc::new(test_agreement_conf()),
            rca_domain: Arc::new(std::sync::RwLock::new(Eip712Domain::new(
                Some("RecurringCollector".into()),
                Some("1".into()),
                Some(U256::from(TEST_PROTOCOL_CHAIN_ID)),
                Some(Address::repeat_byte(0x42)),
                None,
            ))),
            chain_price: Arc::new(std::collections::BTreeMap::new()),
            registry,
            network,
            queue,
            iisa,
            chain_client,
            networks_registry: Arc::new(empty_networks_registry()),
            // The breaker resolves the deployment chain's *name* before IISA
            // selection; without a mapping the handler fails fatally up front.
            additional_networks: Arc::new(std::collections::BTreeMap::from([(
                TEST_DEPLOYMENT_CHAIN_ID,
                "test-chain".to_string(),
            )])),
            entity_count_cache: crate::network::service::entity_count_cache::new_cache(),
            chain_listener_notify: Arc::new(tokio::sync::Notify::new()),
            bypass_chain_clock_defenses: false,
            chain_listener_chain_id: None,
            reassess_lock: Arc::new(tokio::sync::Mutex::new(())),
            unresponsive_breaker: Arc::new(crate::worker::UnresponsiveBreaker::new()),
            dips_accepting_cache: crate::worker::DipsAcceptingCache::new(
                std::time::Duration::from_secs(300),
            ),
            new_key_wait: KeyWait::NONE,
            subgraph_indexing_agreements_events_emitter: Arc::new(events),
        }
    }

    /// The job queued for `request`, carrying the count it had then, as callers queue it.
    fn test_message(request: &IndexingRequest) -> Message {
        Message {
            indexing_request_id: request.id,
            deployment_id: deployment(),
            deployment_chain_id: TEST_DEPLOYMENT_CHAIN_ID,
            num_candidates: request.num_candidates,
        }
    }

    /// A stored request wanting `num_candidates` indexers, or a cancelled one for 0, since
    /// cancelling is how a request's target reaches zero.
    fn stored_request(num_candidates: usize) -> IndexingRequest {
        IndexingRequest {
            id: IndexingRequestId::new(),
            created_at: OffsetDateTime::now_utc(),
            updated_at: OffsetDateTime::now_utc(),
            status: if num_candidates == 0 {
                IndexingRequestStatus::Canceled
            } else {
                IndexingRequestStatus::Open
            },
            requested_by: Address::ZERO,
            deployment_id: deployment(),
            deployment_chain_id: TEST_DEPLOYMENT_CHAIN_ID,
            num_candidates,
        }
    }

    /// Run the handler for a request whose stored target is `num_candidates`.
    async fn run<I: CandidateSelection>(
        mut ctx: Ctx<MockRegistry, MockQueue, I, MockChainClient>,
        num_candidates: usize,
    ) -> JobResult<()> {
        let request = stored_request(num_candidates);
        let message = test_message(&request);
        ctx.registry.request = Some(request);
        handle(ctx, &message).await
    }

    /// A context whose IISA picks `picked`, with `picked` reachable, plus the queue it offers on.
    fn ctx_picking(
        picked: IndexerId,
    ) -> (
        Ctx<MockRegistry, MockQueue, MockIisa, MockChainClient>,
        MockQueue,
    ) {
        let mut snapshot = indexer_urls::Snapshot::new();
        snapshot.insert(picked, url_of(picked));
        let queue = MockQueue::default();
        let ctx = build_ctx(
            MockRegistry::default(),
            MockIisa {
                selected: vec![selected(picked)],
                ..Default::default()
            },
            queue.clone(),
            MockChainClient::default(),
            CapturingEventsProducer::new(),
            snapshot,
        );
        (ctx, queue)
    }

    /// A database read that fails, of the request or of what selection needs, is retried later
    /// rather than dropping the job, since the database may answer next time.
    #[tokio::test]
    async fn a_failed_database_read_is_retried_not_dropped() {
        for fail in [
            (|registry: &mut MockRegistry| registry.request_read_fails = true) as fn(&mut _),
            |registry: &mut MockRegistry| registry.denylist_read_fails = true,
        ] {
            let (mut ctx, queue) = ctx_picking(indexer_id(0x82));
            fail(&mut ctx.registry);

            let result = run(ctx, 1).await;

            assert!(matches!(result, Err(JobError::Retryable(..))), "{result:?}");
            assert!(queue.proposals.lock().unwrap().is_empty());
        }
    }

    /// A job queued while its request wanted indexers but run after the request was cancelled
    /// makes no offers, so a burst of target changes settles on the last one.
    #[tokio::test]
    async fn a_job_for_a_request_since_cancelled_makes_no_offers() {
        let (mut ctx, queue) = ctx_picking(indexer_id(0x81));
        let mut request = stored_request(2);
        let queued_while_open = test_message(&request);
        request.status = IndexingRequestStatus::Canceled;
        ctx.registry.request = Some(request);

        handle(ctx, &queued_while_open).await.expect("handler ok");

        assert!(queue.proposals.lock().unwrap().is_empty());
    }

    /// The same job for a request that is still open makes its offer, which shows the test above
    /// passes because the request was cancelled, not because nothing could be offered.
    #[tokio::test]
    async fn a_job_for_an_open_request_makes_its_offers() {
        let (ctx, queue) = ctx_picking(indexer_id(0x81));

        run(ctx, 1).await.expect("handler ok");

        assert_eq!(queue.proposals.lock().unwrap().len(), 1);
    }

    /// A key too new for indexers to trust makes no offer, and the job comes back once it is not.
    #[tokio::test]
    async fn a_key_too_new_for_indexers_to_trust_holds_offers_until_it_is_not() {
        let (mut ctx, queue) = ctx_picking(indexer_id(0x81));
        let wait = Duration::from_secs(30 * 60);
        ctx.new_key_wait = KeyWait::until(OffsetDateTime::now_utc() + wait);

        let result = run(ctx, 1).await;

        assert!(queue.proposals.lock().unwrap().is_empty());
        let Err(JobError::Deferred(delay)) = result else {
            panic!("expected a deferral, got {result:?}");
        };
        assert!(
            delay > wait - Duration::from_secs(60) && delay < wait + Duration::from_secs(60),
            "{delay:?}"
        );
    }

    /// An agreement whose replacement waits for a new key to be trusted stays until it goes out.
    #[tokio::test]
    async fn keeps_the_agreement_whose_replacement_waits_for_a_new_key() {
        let (staying, replacement) = (indexer_id(0x71), indexer_id(0x73));
        let mut snapshot = indexer_urls::Snapshot::new();
        snapshot.insert(replacement, url_of(replacement));
        let registry = MockRegistry {
            active_agreements: vec![
                agreement(staying, IndexingAgreementStatus::AcceptedOnChain),
                agreement(indexer_id(0x72), IndexingAgreementStatus::AcceptedOnChain),
            ],
            ..Default::default()
        };
        let cancelling = Arc::clone(&registry.marked_cancelling);
        let queue = MockQueue::default();
        let chain = MockChainClient::default();
        let mut ctx = build_ctx(
            registry,
            MockIisa {
                selected: vec![selected(staying), selected(replacement)],
                ..Default::default()
            },
            queue.clone(),
            chain.clone(),
            CapturingEventsProducer::new(),
            snapshot,
        );
        ctx.new_key_wait = KeyWait::until(OffsetDateTime::now_utc() + Duration::from_secs(60));

        let result = run(ctx, 2).await;

        assert!(matches!(result, Err(JobError::Deferred(_))), "{result:?}");
        assert!(queue.proposals.lock().unwrap().is_empty());
        assert!(chain.cancelled.lock().unwrap().is_empty());
        assert!(cancelling.lock().unwrap().is_empty());
    }

    #[tokio::test]
    async fn a_job_for_a_missing_request_does_nothing() {
        let (ctx, queue) = ctx_picking(indexer_id(0x81));

        handle(ctx, &test_message(&stored_request(1)))
            .await
            .expect("handler ok");

        assert!(queue.proposals.lock().unwrap().is_empty());
    }

    /// Build an active agreement for `indexer` in the given status.
    fn agreement(indexer: IndexerId, status: IndexingAgreementStatus) -> IndexingAgreement {
        IndexingAgreement {
            id: IndexingAgreementId::from_bytes(rand::random()),
            nonce_uuid: uuid::Uuid::now_v7(),
            created_at: OffsetDateTime::now_utc(),
            updated_at: OffsetDateTime::now_utc(),
            status,
            indexing_request_id: IndexingRequestId::new(),
            indexer: Indexer {
                id: indexer,
                url: indexer_url(),
            },
            terms: IndexingAgreementTerms {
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
                    subgraph_deployment_id: deployment(),
                    protocol_network: TEST_PROTOCOL_CHAIN_ID,
                    chain_id: TEST_DEPLOYMENT_CHAIN_ID,
                    proposed_at: 0,
                },
            },
            last_block_height: None,
            last_progress_at: None,
            rejection_reason: None,
            // 32-byte hash so the on-chain cancel path can build a version hash.
            terms_version_hash: Some(vec![7u8; 32]),
        }
    }

    /// A `SelectedIndexer` with IISA-provided pricing so `resolve_pricing` succeeds.
    fn selected(id: IndexerId) -> SelectedIndexer {
        SelectedIndexer {
            id,
            min_grt_per_30_days: Some(100.0),
            min_grt_per_billion_entities_per_30_days: Some(1.0),
        }
    }

    // ---- Scenario 0: price ceilings reach IISA ------------------------------

    #[tokio::test]
    async fn sends_the_per_entity_ceiling_and_agreement_cap_to_iisa() {
        let iisa = MockIisa::default();
        let contexts = Arc::clone(&iisa.contexts);
        let ctx = build_ctx(
            MockRegistry::default(),
            iisa,
            MockQueue::default(),
            MockChainClient::default(),
            CapturingEventsProducer::new(),
            indexer_urls::Snapshot::new(),
        );

        run(ctx, 1).await.expect("handler ok");

        let contexts = contexts.lock().unwrap();
        assert_eq!(contexts.len(), 1, "IISA asked once: {contexts:?}");
        assert_eq!(
            contexts[0].max_grt_per_billion_entities_per_30_days,
            Some(2000.0)
        );
        assert_eq!(contexts[0].max_agreement_grt_per_30_days, Some(1000.0));
    }

    #[tokio::test]
    async fn sends_the_fallback_base_price_ceiling_for_a_chain_without_its_own() {
        let iisa = MockIisa::default();
        let contexts = Arc::clone(&iisa.contexts);
        let mut ctx = build_ctx(
            MockRegistry::default(),
            iisa,
            MockQueue::default(),
            MockChainClient::default(),
            CapturingEventsProducer::new(),
            indexer_urls::Snapshot::new(),
        );
        ctx.agreement_conf = Arc::new(IndexingAgreementConfig {
            base_price_ceilings: ceilings_set(&[("other-chain", 450.0)], 900.0),
            ..test_agreement_conf()
        });

        run(ctx, 1).await.expect("handler ok");

        let contexts = contexts.lock().unwrap();
        assert_eq!(contexts.len(), 1, "IISA asked once: {contexts:?}");
        assert_eq!(contexts[0].max_grt_per_30_days, Some(900.0));
    }

    /// A selection reads its ceiling as it is made, so minimum prices taken from indexer-rs
    /// while dipper runs reach the very next selection, with no restart.
    #[tokio::test]
    async fn a_selection_made_after_the_minimums_change_uses_the_new_ceiling() {
        use crate::price_ceilings::BasePriceCeilings;
        let minimums =
            |minimum: f64| std::collections::BTreeMap::from([("test-chain".to_string(), minimum)]);
        let ceilings = Arc::new(BasePriceCeilings::new(None, None, minimums(100.0)));
        let contexts = Arc::new(Mutex::new(Vec::new()));
        let selecting = || {
            let iisa = MockIisa {
                contexts: Arc::clone(&contexts),
                ..Default::default()
            };
            let mut ctx = build_ctx(
                MockRegistry::default(),
                iisa,
                MockQueue::default(),
                MockChainClient::default(),
                CapturingEventsProducer::new(),
                indexer_urls::Snapshot::new(),
            );
            ctx.agreement_conf = Arc::new(IndexingAgreementConfig {
                base_price_ceilings: Arc::clone(&ceilings),
                ..test_agreement_conf()
            });
            ctx
        };

        run(selecting(), 1).await.expect("handler ok");
        ceilings
            .follow(minimums(150.0), 1_000.0)
            .expect("the new minimums are taken");
        run(selecting(), 1).await.expect("handler ok");

        let sent: Vec<Option<f64>> = contexts
            .lock()
            .unwrap()
            .iter()
            .map(|context| context.max_grt_per_30_days)
            .collect();
        assert_eq!(sent, [Some(400.0), Some(600.0)], "4 times each minimum");
    }

    #[tokio::test]
    async fn sends_both_price_ceilings_to_the_breaker_pool_lookup() {
        // The breaker's pool must be priced like selection, so its lookup carries
        // the same 2 ceilings. An unresponsive indexer wakes the breaker.
        let iisa = MockIisa::default();
        let dips_ceilings = Arc::clone(&iisa.dips_ceilings);
        let ctx = build_ctx(
            MockRegistry {
                unresponsive: vec![indexer_id(0x31)],
                ..Default::default()
            },
            iisa,
            MockQueue::default(),
            MockChainClient::default(),
            CapturingEventsProducer::new(),
            indexer_urls::Snapshot::new(),
        );

        run(ctx, 1).await.expect("handler ok");

        assert_eq!(
            *dips_ceilings.lock().unwrap(),
            vec![PriceCeilings {
                max_grt_per_30_days: Some(450.0),
                max_grt_per_billion_entities_per_30_days: Some(2000.0),
            }]
        );
    }

    #[tokio::test]
    async fn sends_indexers_that_missed_an_offer_as_declined_not_denylisted() {
        // IISA drops a group member on the denylist, which cancels its agreement here, so a
        // missed offer only stops new offers, for members and outsiders alike.
        let member = indexer_id(0x40);
        let outsider = indexer_id(0x41);
        let iisa = MockIisa::default();
        let contexts = Arc::clone(&iisa.contexts);
        let ctx = build_ctx(
            MockRegistry {
                active_agreements: vec![agreement(
                    member,
                    IndexingAgreementStatus::AcceptedOnChain,
                )],
                unresponsive: vec![member, outsider],
                ..Default::default()
            },
            iisa,
            MockQueue::default(),
            MockChainClient::default(),
            CapturingEventsProducer::new(),
            indexer_urls::Snapshot::new(),
        );

        run(ctx, 1).await.expect("handler ok");

        let contexts = contexts.lock().unwrap();
        assert_eq!(contexts.len(), 1, "IISA asked once: {contexts:?}");
        assert_eq!(contexts[0].existing_indexers, vec![member]);
        assert!(contexts[0].indexer_denylist.is_empty());
        let declined: Vec<_> = contexts[0].declined_indexers.values().flatten().collect();
        assert_eq!(declined, vec![&member, &outsider]);
    }

    #[tokio::test]
    async fn sends_indexers_that_stopped_accepting_offers_as_declined_not_denylisted() {
        // A member that stopped accepting new offers may still serve the agreement it holds, which
        // a denylisting would cancel, so it and an outsider are only kept from new offers.
        let member = indexer_id(0x60);
        let outsider = indexer_id(0x61);
        let iisa = MockIisa::default();
        let contexts = Arc::clone(&iisa.contexts);
        let ctx = build_ctx(
            MockRegistry {
                active_agreements: vec![agreement(
                    member,
                    IndexingAgreementStatus::AcceptedOnChain,
                )],
                withheld: vec![member, outsider],
                offered: 10,
                ..Default::default()
            },
            iisa,
            MockQueue::default(),
            MockChainClient::default(),
            CapturingEventsProducer::new(),
            indexer_urls::Snapshot::new(),
        );

        run(ctx, 1).await.expect("handler ok");

        let contexts = contexts.lock().unwrap();
        assert_eq!(contexts.len(), 1, "IISA asked once: {contexts:?}");
        assert_eq!(contexts[0].existing_indexers, vec![member]);
        assert!(contexts[0].indexer_denylist.is_empty());
        let declined: Vec<_> = contexts[0].declined_indexers.values().flatten().collect();
        assert_eq!(declined, vec![&member, &outsider]);
    }

    /// IISA is asked only about the deployment being reassessed, yet gets every indexer held back
    /// from a new offer there, each kind added to its declines at a different step. Declines and
    /// agreements on 1,000 other deployments stay out of the request.
    #[tokio::test]
    async fn asks_iisa_about_only_the_deployment_it_reassesses() {
        let member = indexer_id(0x70);
        let declined_here = indexer_id(0x71);
        let cancelling = indexer_id(0x72);
        let stopped_accepting = indexer_id(0x73);
        let unresponsive = indexer_id(0x74);
        let declined_elsewhere = indexer_id(0x75);
        let untrusting = indexer_id(0x76);
        let busy = indexer_id(0x77);
        let elsewhere = |n: u32| -> DeploymentId { format!("0x{n:064x}").parse().unwrap() };
        let mut declined: HashMap<DeploymentId, Vec<IndexerId>> = (1..=1_000)
            .map(|n| (elsewhere(n), vec![declined_elsewhere]))
            .collect();
        declined.insert(deployment(), vec![declined_here]);
        let mut pending: HashMap<DeploymentId, Vec<IndexerId>> =
            (1..=1_000).map(|n| (elsewhere(n), vec![member])).collect();
        pending.insert(deployment(), vec![member]);

        let server = wiremock::MockServer::start().await;
        wiremock::Mock::given(wiremock::matchers::method("GET"))
            .and(wiremock::matchers::path("/dips-indexers"))
            .respond_with(
                wiremock::ResponseTemplate::new(200)
                    .set_body_json(serde_json::json!({ "computed_at": null, "indexers": [] })),
            )
            .mount(&server)
            .await;
        wiremock::Mock::given(wiremock::matchers::method("POST"))
            .and(wiremock::matchers::path("/select-indexers"))
            .respond_with(
                wiremock::ResponseTemplate::new(200).set_body_json(serde_json::json!({
                    "deployment_id": deployment().to_string(),
                    "indexers": [format!("{member:#x}")],
                })),
            )
            .mount(&server)
            .await;
        let iisa = dipper_iisa::HttpIisaClient::with_config(
            server.uri(),
            dipper_iisa::HttpClientConfig {
                max_retries: 0,
                ..Default::default()
            },
        );
        let ctx = build_ctx(
            MockRegistry {
                active_agreements: vec![agreement(
                    member,
                    IndexingAgreementStatus::AcceptedOnChain,
                )],
                other_agreements_on_deployment: vec![agreement(
                    cancelling,
                    IndexingAgreementStatus::Cancelling,
                )],
                declined,
                pending,
                withheld: vec![stopped_accepting],
                offered: 10,
                untrusting: vec![untrusting],
                busy: vec![busy],
                unresponsive: vec![unresponsive],
                ..Default::default()
            },
            iisa,
            MockQueue::default(),
            MockChainClient::default(),
            CapturingEventsProducer::new(),
            indexer_urls::Snapshot::new(),
        );

        run(ctx, 1).await.expect("handler ok");

        let requests = server.received_requests().await.unwrap();
        let selections: Vec<_> = requests
            .iter()
            .filter(|request| request.url.path() == "/select-indexers")
            .collect();
        assert_eq!(selections.len(), 1, "IISA asked once");
        let body: serde_json::Value = serde_json::from_slice(&selections[0].body).unwrap();
        let deployments_in = |field: &str| body[field].as_object().map(serde_json::Map::len);
        assert_eq!(deployments_in("declined_indexers"), Some(1));
        assert_eq!(deployments_in("pending_agreements"), Some(1));
        let hex = |id: IndexerId| format!("{id:#x}");
        assert_eq!(
            body["declined_indexers"],
            serde_json::json!({
                deployment().to_string(): [
                    hex(declined_here),
                    hex(cancelling),
                    hex(stopped_accepting),
                    hex(untrusting),
                    hex(busy),
                    hex(unresponsive),
                ]
            })
        );
        assert_eq!(
            body["pending_agreements"],
            serde_json::json!({ deployment().to_string(): [hex(member)] })
        );
    }

    #[tokio::test]
    async fn sends_indexers_that_do_not_trust_dippers_key_as_declined_not_denylisted() {
        // Trust covers the whole indexer, so one benched for refusing dipper's key elsewhere is kept
        // from a new offer here too, but only from new offers: a member may still serve its own.
        let member = indexer_id(0x64);
        let outsider = indexer_id(0x65);
        let iisa = MockIisa::default();
        let contexts = Arc::clone(&iisa.contexts);
        let ctx = build_ctx(
            MockRegistry {
                active_agreements: vec![agreement(
                    member,
                    IndexingAgreementStatus::AcceptedOnChain,
                )],
                untrusting: vec![member, outsider],
                ..Default::default()
            },
            iisa,
            MockQueue::default(),
            MockChainClient::default(),
            CapturingEventsProducer::new(),
            indexer_urls::Snapshot::new(),
        );

        run(ctx, 1).await.expect("handler ok");

        let contexts = contexts.lock().unwrap();
        assert_eq!(contexts.len(), 1, "IISA asked once: {contexts:?}");
        assert_eq!(contexts[0].existing_indexers, vec![member]);
        assert!(contexts[0].indexer_denylist.is_empty());
        let declined: Vec<_> = contexts[0].declined_indexers.values().flatten().collect();
        assert_eq!(declined, vec![&member, &outsider]);
    }

    #[tokio::test]
    async fn sends_indexers_too_busy_for_offers_as_declined_not_denylisted() {
        // The request limit covers the indexer's whole DIPs server, so one benched for being too busy
        // elsewhere is kept from a new offer here too, but only from new offers: a member may still
        // serve its own.
        let member = indexer_id(0x64);
        let outsider = indexer_id(0x65);
        let iisa = MockIisa::default();
        let contexts = Arc::clone(&iisa.contexts);
        let ctx = build_ctx(
            MockRegistry {
                active_agreements: vec![agreement(
                    member,
                    IndexingAgreementStatus::AcceptedOnChain,
                )],
                busy: vec![member, outsider],
                ..Default::default()
            },
            iisa,
            MockQueue::default(),
            MockChainClient::default(),
            CapturingEventsProducer::new(),
            indexer_urls::Snapshot::new(),
        );

        run(ctx, 1).await.expect("handler ok");

        let contexts = contexts.lock().unwrap();
        assert_eq!(contexts.len(), 1, "IISA asked once: {contexts:?}");
        assert_eq!(contexts[0].existing_indexers, vec![member]);
        assert!(contexts[0].indexer_denylist.is_empty());
        let declined: Vec<_> = contexts[0].declined_indexers.values().flatten().collect();
        assert_eq!(declined, vec![&member, &outsider]);
    }

    #[tokio::test]
    async fn holds_back_no_one_when_half_of_those_offered_to_stopped_accepting() {
        // That many at once points at dipper, such as a short escrow or a stalled chain reader.
        let iisa = MockIisa::default();
        let contexts = Arc::clone(&iisa.contexts);
        let ctx = build_ctx(
            MockRegistry {
                withheld: vec![indexer_id(0x62), indexer_id(0x63)],
                offered: 4,
                ..Default::default()
            },
            iisa,
            MockQueue::default(),
            MockChainClient::default(),
            CapturingEventsProducer::new(),
            indexer_urls::Snapshot::new(),
        );

        run(ctx, 1).await.expect("handler ok");

        let contexts = contexts.lock().unwrap();
        assert_eq!(contexts.len(), 1, "IISA asked once: {contexts:?}");
        assert!(contexts[0].indexer_denylist.is_empty());
        let declined: Vec<_> = contexts[0].declined_indexers.values().flatten().collect();
        assert!(declined.is_empty(), "{declined:?}");
    }

    #[tokio::test]
    async fn holds_back_no_unresponsive_indexer_while_the_breaker_is_tripped() {
        // 2 of the chain's 3 DIPs-accepting indexers stopped replying at once, which points at
        // dipper rather than at them, so neither is held back from new offers.
        let unresponsive = vec![indexer_id(0x50), indexer_id(0x51)];
        let iisa = MockIisa {
            dips_pool: vec![indexer_id(0x50), indexer_id(0x51), indexer_id(0x52)],
            ..Default::default()
        };
        let contexts = Arc::clone(&iisa.contexts);
        let ctx = build_ctx(
            MockRegistry {
                unresponsive,
                ..Default::default()
            },
            iisa,
            MockQueue::default(),
            MockChainClient::default(),
            CapturingEventsProducer::new(),
            indexer_urls::Snapshot::new(),
        );

        run(ctx, 1).await.expect("handler ok");

        let contexts = contexts.lock().unwrap();
        assert_eq!(contexts.len(), 1, "IISA asked once: {contexts:?}");
        assert!(contexts[0].indexer_denylist.is_empty());
        let declined: Vec<_> = contexts[0].declined_indexers.values().flatten().collect();
        assert!(declined.is_empty(), "{declined:?}");
    }

    #[tokio::test]
    async fn retries_a_rejected_selection_after_60_seconds_and_says_it_was_rejected() {
        // A rejection is usually fixed by a deploy, so the job must stay queued
        // (a fatal error would drop it) and the log must not blame an outage.
        let ctx = build_ctx(
            MockRegistry::default(),
            MockIisa {
                rejects_with: Some((422, r#"{"detail":"num_candidates must be positive"}"#)),
                ..Default::default()
            },
            MockQueue::default(),
            MockChainClient::default(),
            CapturingEventsProducer::new(),
            indexer_urls::Snapshot::new(),
        );

        let mut result = None;
        let logs = crate::test_support::logged(async {
            result = Some(run(ctx, 1).await);
        })
        .await;

        match result.unwrap() {
            Err(JobError::Retryable(err, delay)) => {
                assert_eq!(delay, std::time::Duration::from_secs(60));
                assert!(
                    matches!(
                        err.downcast_ref::<SelectionError>(),
                        Some(SelectionError::IisaRejected { status: 422, .. })
                    ),
                    "not a rejection: {err:?}"
                );
            }
            other => panic!("expected a 60-second retry, got {other:?}"),
        }
        assert!(
            logs.contains("IISA rejected the selection request"),
            "{logs}"
        );
        assert!(logs.contains("num_candidates must be positive"), "{logs}");
        assert!(logs.contains("iisa_request_rejected"), "{logs}");
        assert!(!logs.contains("unavailable"), "{logs}");
    }

    // ---- Scenario 0b: dipper checks IISA's prices against its own caps ------

    fn priced(id: IndexerId, base: f64, per_entity: f64) -> SelectedIndexer {
        SelectedIndexer {
            id,
            min_grt_per_30_days: Some(base),
            min_grt_per_billion_entities_per_30_days: Some(per_entity),
        }
    }

    fn url_of(id: IndexerId) -> Url {
        Url::parse(&format!("https://{id}.example")).unwrap()
    }

    /// Reassess a request for every indexer IISA returns, each at its own URL, with
    /// `fallback` as the chain's pricing_table entry. Returns the URLs offered and the logs.
    async fn offers_and_logs(
        selected: Vec<SelectedIndexer>,
        fallback: Option<IndexingAgreementChainPrices>,
    ) -> (HashSet<Url>, String) {
        let mut snapshot = indexer_urls::Snapshot::new();
        for indexer in &selected {
            snapshot.insert(indexer.id, url_of(indexer.id));
        }
        let request = stored_request(selected.len());
        let message = test_message(&request);
        let queue = MockQueue::default();
        let mut ctx = build_ctx(
            MockRegistry::default(),
            MockIisa {
                selected,
                ..Default::default()
            },
            queue.clone(),
            MockChainClient::default(),
            CapturingEventsProducer::new(),
            snapshot,
        );
        ctx.registry.request = Some(request);
        if let Some(prices) = fallback {
            ctx.chain_price = Arc::new(BTreeMap::from([(TEST_DEPLOYMENT_CHAIN_ID, prices)]));
        }

        let logs = crate::test_support::logged(async {
            handle(ctx, &message).await.expect("handler ok");
        })
        .await;
        let offered = queue.proposals.lock().unwrap().iter().cloned().collect();
        (offered, logs)
    }

    /// The log line that names `id`, which must also name every text in `expected`.
    fn assert_logged(logs: &str, id: IndexerId, expected: &[&str]) {
        let id = id.to_string();
        let line = logs
            .lines()
            .find(|line| line.contains(&id))
            .unwrap_or_else(|| panic!("nothing logged for {id}: {logs}"));
        for text in expected {
            assert!(line.contains(text), "{text} missing from: {line}");
        }
    }

    #[tokio::test]
    async fn skips_an_indexer_iisa_prices_above_a_cap() {
        // An older, rolled-back or faulty IISA may not drop these. The test caps are
        // 450 GRT per 30 days and 2,000 GRT per billion entities, and a price equal to one passes.
        let within = indexer_id(0x41);
        let base_over = indexer_id(0x42);
        let entity_over = indexer_id(0x43);

        let (offered, logs) = offers_and_logs(
            vec![
                priced(within, 450.0, 2000.0),
                priced(base_over, 450.5, 1.0),
                priced(entity_over, 100.0, 2000.5),
            ],
            None,
        )
        .await;

        assert_eq!(offered, HashSet::from([url_of(within)]), "{logs}");
        assert_logged(&logs, base_over, &["WARN", "450.5", "Some(450.0)"]);
        assert_logged(&logs, entity_over, &["WARN", "2000.5", "Some(2000.0)"]);
        assert!(logs.contains("add_failures=2"), "{logs}");
    }

    #[tokio::test]
    async fn skips_an_indexer_iisa_prices_below_zero_or_not_as_a_number() {
        // Turned into wei as they stand, these prices would become offers at 0 GRT.
        let within = indexer_id(0x51);
        let refused = [
            priced(indexer_id(0x52), -1.0, 1.0),
            priced(indexer_id(0x53), f64::NAN, 1.0),
            priced(indexer_id(0x54), 100.0, -1.0),
            priced(indexer_id(0x55), 100.0, f64::NAN),
        ];
        let mut selected = vec![priced(within, 100.0, 1.0)];
        selected.extend(refused.iter().cloned());

        let (offered, logs) = offers_and_logs(selected, None).await;

        assert_eq!(offered, HashSet::from([url_of(within)]), "{logs}");
        for (indexer, price) in refused.iter().zip(["-1", "NaN", "-1", "NaN"]) {
            assert_logged(&logs, indexer.id, &["WARN", price]);
        }
        assert!(logs.contains("add_failures=4"), "{logs}");
    }

    #[tokio::test]
    async fn offers_a_pricing_table_price_without_checking_it_against_the_caps() {
        // The pricing_table is dipper's own config, used for an indexer IISA has no price for.
        let unpriced = SelectedIndexer {
            id: indexer_id(0x61),
            min_grt_per_30_days: None,
            min_grt_per_billion_entities_per_30_days: None,
        };
        // 1 GRT a second, far above the 450 GRT per 30 days cap.
        let fallback = IndexingAgreementChainPrices {
            tokens_per_second: U256::from(10u128.pow(18)),
            tokens_per_entity_per_second: U256::ZERO,
        };

        let (offered, logs) = offers_and_logs(vec![unpriced.clone()], Some(fallback)).await;

        assert_eq!(offered, HashSet::from([url_of(unpriced.id)]), "{logs}");
    }

    #[tokio::test]
    async fn keeps_the_agreement_an_offer_dipper_cannot_make_would_have_replaced() {
        // IISA swaps `leaving` for an indexer dipper can't offer to. With nothing taking its
        // place, cancelling `leaving` would leave the request 1 agreement short.
        let unpriced = SelectedIndexer {
            min_grt_per_30_days: None,
            min_grt_per_billion_entities_per_30_days: None,
            ..selected(indexer_id(0x73))
        };
        let cases = [
            (
                "over the per-entity cap",
                priced(indexer_id(0x73), 100.0, 2000.5),
                true,
            ),
            (
                "not in the network topology",
                selected(indexer_id(0x73)),
                false,
            ),
            ("without any price", unpriced, true),
        ];
        for (case, replacement, in_topology) in cases {
            let staying = indexer_id(0x71);
            let mut snapshot = indexer_urls::Snapshot::new();
            if in_topology {
                snapshot.insert(replacement.id, url_of(replacement.id));
            }
            let registry = MockRegistry {
                active_agreements: vec![
                    agreement(staying, IndexingAgreementStatus::AcceptedOnChain),
                    agreement(indexer_id(0x72), IndexingAgreementStatus::AcceptedOnChain),
                ],
                ..Default::default()
            };
            let cancelling = Arc::clone(&registry.marked_cancelling);
            let cancelled = Arc::clone(&registry.marked_cancelled);
            let queue = MockQueue::default();
            let chain = MockChainClient::default();
            let ctx = build_ctx(
                registry,
                MockIisa {
                    selected: vec![selected(staying), replacement],
                    ..Default::default()
                },
                queue.clone(),
                chain.clone(),
                CapturingEventsProducer::new(),
                snapshot,
            );

            run(ctx, 2).await.expect("handler ok");

            assert!(queue.proposals.lock().unwrap().is_empty(), "{case}");
            assert!(chain.cancelled.lock().unwrap().is_empty(), "{case}");
            assert!(cancelling.lock().unwrap().is_empty(), "{case}");
            assert!(cancelled.lock().unwrap().is_empty(), "{case}");
        }
    }

    #[tokio::test]
    async fn signals_a_shortfall_when_dipper_cannot_offer_to_every_iisa_pick() {
        // IISA returns as many as asked for, but 1 is priced over a cap, so the request can only
        // be part covered while IISA keeps picking it.
        let within = indexer_id(0x81);
        let refused = indexer_id(0x82);
        let mut snapshot = indexer_urls::Snapshot::new();
        snapshot.insert(within, url_of(within));
        snapshot.insert(refused, url_of(refused));
        let events = CapturingEventsProducer::new();
        let queue = MockQueue::default();
        let ctx = build_ctx(
            MockRegistry::default(),
            MockIisa {
                selected: vec![selected(within), priced(refused, 100.0, 2000.5)],
                ..Default::default()
            },
            queue.clone(),
            MockChainClient::default(),
            events.clone(),
            snapshot,
        );

        run(ctx, 2).await.expect("handler ok");

        let captured = events.events();
        let unavailable: Vec<_> = captured
            .iter()
            .filter_map(|e| match e {
                CapturedEvent::NIndexersUnavailable { event, .. } => Some(event),
                _ => None,
            })
            .collect();
        assert_eq!(unavailable.len(), 1, "{captured:?}");
        assert_eq!(unavailable[0].agreements_requested, 2);
        assert_eq!(unavailable[0].candidates_returned, 1);
        assert_eq!(*queue.proposals.lock().unwrap(), vec![url_of(within)]);
    }

    // ---- Scenario 1: n_indexers_unavailable ---------------------------------

    #[tokio::test]
    async fn emits_n_indexers_unavailable_when_iisa_returns_fewer() {
        // Request of 3, IISA returns 1 resolvable candidate, no current agreements: the diff adds
        // 1 (to_add = {new}) and selection falls short (1 < 3), so the handler emits exactly one
        // NIndexersUnavailable alongside the Proposed for the queued add.
        let new_idx = indexer_id(0x21);
        let mut snapshot = indexer_urls::Snapshot::new();
        snapshot.insert(new_idx, indexer_url());

        let events = CapturingEventsProducer::new();
        let ctx = build_ctx(
            MockRegistry::default(),
            MockIisa {
                selected: vec![selected(new_idx)],
                ..Default::default()
            },
            MockQueue::default(),
            MockChainClient::default(),
            events.clone(),
            snapshot,
        );

        run(ctx, 3).await.expect("handler ok");

        let captured = events.events();
        let unavailable: Vec<_> = captured
            .iter()
            .filter_map(|e| match e {
                CapturedEvent::NIndexersUnavailable {
                    deployment: d,
                    chain_id,
                    event,
                } => Some((d, chain_id, event)),
                _ => None,
            })
            .collect();
        assert_eq!(
            unavailable.len(),
            1,
            "exactly one NIndexersUnavailable: {captured:?}"
        );
        let (d, chain_id, event) = unavailable[0];
        assert_eq!(*d, deployment());
        assert_eq!(*chain_id, TEST_PROTOCOL_CHAIN_ID);
        assert_eq!(event.agreements_requested, 3);
        assert_eq!(event.candidates_returned, 1);
    }

    // ---- Scenario 1b: shortfall transition semantics ------------------------

    #[tokio::test]
    async fn shortfall_fires_up_front_even_if_deadline_clock_read_fails() {
        // The shortfall signal is evaluated before the diff is applied and before
        // `resolve_deadline_clock`, so it fires even if a later step (here the bypass-path clock
        // read) fails the job. The latch makes the retry idempotent.
        let new_idx = indexer_id(0x21);
        let mut snapshot = indexer_urls::Snapshot::new();
        snapshot.insert(new_idx, indexer_url());

        let events = CapturingEventsProducer::new();
        let mut ctx = build_ctx(
            MockRegistry {
                chain_state_lookup_fails: true,
                ..Default::default()
            },
            MockIisa {
                selected: vec![selected(new_idx)],
                ..Default::default()
            },
            MockQueue::default(),
            MockChainClient::default(),
            events.clone(),
            snapshot,
        );
        ctx.bypass_chain_clock_defenses = true;
        ctx.chain_listener_chain_id = Some(1337);

        // Request 3, IISA returns 1: enters shortfall. The clock read then fails.
        let result = run(ctx, 3).await;

        assert!(
            result.is_err(),
            "a failed deadline-clock read must fail the job"
        );
        let shortfall_count = events
            .events()
            .iter()
            .filter(|e| matches!(e, CapturedEvent::NIndexersUnavailable { .. }))
            .count();
        assert_eq!(
            shortfall_count,
            1,
            "shortfall fires up front, before the fallible clock read: {:?}",
            events.events()
        );
    }

    #[tokio::test]
    async fn no_re_emit_when_already_in_shortfall() {
        // A request already in shortfall (latch set) that stays short MUST NOT
        // re-emit on a recurring reassessment -- the signal fires only on the
        // transition INTO shortfall.
        let idx = indexer_id(0x11);
        let events = CapturingEventsProducer::new();
        let registry = MockRegistry {
            active_agreements: vec![agreement(idx, IndexingAgreementStatus::AcceptedOnChain)],
            accepted_count: 1,
            chain_state_lookup_fails: false,
            // Already in shortfall.
            shortfall_active: std::sync::Mutex::new(true),
            marked_cancelled: Arc::default(),
            marked_cancelling: Arc::default(),
            held: Vec::new(),
            unresponsive: Vec::new(),
            withheld: Vec::new(),
            offered: 0,
            request: None,
            ..Default::default()
        };
        let ctx = build_ctx(
            registry,
            MockIisa {
                selected: vec![selected(idx)],
                ..Default::default()
            },
            MockQueue::default(),
            MockChainClient::default(),
            events.clone(),
            indexer_urls::Snapshot::new(),
        );

        // Request 3, IISA returns 1: still short, synced (empty diff). The latch is
        // already set, so no re-emit.
        run(ctx, 3).await.expect("handler ok");

        assert!(
            events.events().is_empty(),
            "must not re-emit while already in shortfall: {:?}",
            events.events()
        );
    }

    // ---- Scenario 2: negative (no shortfall, empty diff) --------------------

    #[tokio::test]
    async fn no_n_indexers_unavailable_when_target_matches_current() {
        // IISA returns >= num_candidates AND the target equals the current
        // agreements, so the diff is empty: no event of any kind.
        let idx = indexer_id(0x11);
        let events = CapturingEventsProducer::new();
        let registry = MockRegistry {
            active_agreements: vec![agreement(idx, IndexingAgreementStatus::AcceptedOnChain)],
            accepted_count: 1,
            chain_state_lookup_fails: false,
            shortfall_active: std::sync::Mutex::new(false),
            marked_cancelled: Arc::default(),
            marked_cancelling: Arc::default(),
            held: Vec::new(),
            unresponsive: Vec::new(),
            withheld: Vec::new(),
            offered: 0,
            request: None,
            ..Default::default()
        };
        let ctx = build_ctx(
            registry,
            MockIisa {
                selected: vec![selected(idx)],
                ..Default::default()
            },
            MockQueue::default(),
            MockChainClient::default(),
            events.clone(),
            indexer_urls::Snapshot::new(),
        );

        run(ctx, 1).await.expect("handler ok");

        assert!(
            events.events().is_empty(),
            "no events when diff is empty and no shortfall: {:?}",
            events.events()
        );
    }

    #[tokio::test]
    async fn emits_shortfall_when_zero_indexers_available() {
        // A brand-new request for which IISA returns 0 candidates, the worst shortage. The diff is
        // empty (nothing to add or cancel), yet entering shortfall still fires the event.
        let events = CapturingEventsProducer::new();
        let ctx = build_ctx(
            MockRegistry::default(), // no current agreements, latch false
            MockIisa {
                selected: vec![],
                ..Default::default()
            }, // zero available
            MockQueue::default(),
            MockChainClient::default(),
            events.clone(),
            indexer_urls::Snapshot::new(),
        );

        run(ctx, 3).await.expect("handler ok");

        let captured = events.events();
        let unavailable: Vec<_> = captured
            .iter()
            .filter_map(|e| match e {
                CapturedEvent::NIndexersUnavailable { event, .. } => Some(event),
                _ => None,
            })
            .collect();
        assert_eq!(
            unavailable.len(),
            1,
            "zero-available must emit exactly one shortfall: {captured:?}"
        );
        assert_eq!(unavailable[0].agreements_requested, 3);
        assert_eq!(unavailable[0].candidates_returned, 0);
    }

    #[tokio::test]
    async fn fills_only_the_slots_an_abandoned_agreement_does_not_hold() {
        // The abandoned agreement may still be paid until its cancel lands, so filling its
        // slot now would pay 2 indexers for it; its replacement is queued once it can't be.
        let held = indexer_id(0x20);
        let candidates = [held, indexer_id(0x21), indexer_id(0x22), indexer_id(0x23)];
        let url = |id: IndexerId| Url::parse(&format!("https://{id}.example")).unwrap();
        let mut snapshot = indexer_urls::Snapshot::new();
        for id in candidates {
            snapshot.insert(id, url(id));
        }
        let queue = MockQueue::default();
        let ctx = build_ctx(
            MockRegistry {
                held: vec![held],
                ..MockRegistry::default()
            },
            MockIisa {
                selected: candidates.iter().copied().map(selected).collect(),
                ..Default::default()
            },
            queue.clone(),
            MockChainClient::default(),
            CapturingEventsProducer::new(),
            snapshot,
        );

        run(ctx, 3).await.expect("handler ok");

        let proposed: std::collections::HashSet<Url> =
            queue.proposals.lock().unwrap().iter().cloned().collect();
        assert_eq!(
            proposed,
            std::collections::HashSet::from([url(candidates[1]), url(candidates[2])]),
            "2 offers, the first in IISA's order, none to the indexer holding a slot"
        );
    }

    #[tokio::test]
    async fn never_cancels_an_agreement_for_a_slot_another_holds() {
        // Target of 1: the healthy agreement stays, though an abandoned one holds a slot too.
        let healthy = indexer_id(0x11);
        let chain_client = MockChainClient::default();
        let queue = MockQueue::default();
        let registry = MockRegistry {
            active_agreements: vec![agreement(healthy, IndexingAgreementStatus::AcceptedOnChain)],
            held: vec![indexer_id(0x20)],
            ..MockRegistry::default()
        };
        let marked_cancelling = Arc::clone(&registry.marked_cancelling);
        let ctx = build_ctx(
            registry,
            MockIisa {
                selected: vec![selected(healthy)],
                ..Default::default()
            },
            queue.clone(),
            chain_client.clone(),
            CapturingEventsProducer::new(),
            indexer_urls::Snapshot::new(),
        );

        run(ctx, 1).await.expect("handler ok");

        assert!(chain_client.cancelled.lock().unwrap().is_empty());
        assert!(marked_cancelling.lock().unwrap().is_empty());
        assert!(queue.proposals.lock().unwrap().is_empty());
    }

    /// What a run cancelled, read from the mocks after it.
    struct Cancelled {
        on_chain: Arc<Mutex<Vec<[u8; 16]>>>,
        marked_cancelling: Arc<Mutex<Vec<IndexingAgreementId>>>,
        marked_cancelled: Arc<Mutex<Vec<IndexingAgreementId>>>,
    }

    impl Cancelled {
        fn of(ctx: &Ctx<MockRegistry, MockQueue, MockIisa, MockChainClient>) -> Self {
            Self {
                on_chain: Arc::clone(&ctx.chain_client.cancelled),
                marked_cancelling: Arc::clone(&ctx.registry.marked_cancelling),
                marked_cancelled: Arc::clone(&ctx.registry.marked_cancelled),
            }
        }

        fn assert_nothing(&self) {
            assert!(self.on_chain.lock().unwrap().is_empty());
            assert!(self.marked_cancelling.lock().unwrap().is_empty());
            assert!(self.marked_cancelled.lock().unwrap().is_empty());
        }
    }

    /// A rerun while the replacement offer waits for an answer keeps the agreement it replaces.
    /// The offer cancels that agreement once accepted, and keeps it if the offer fails.
    #[tokio::test]
    async fn keeps_an_agreement_while_its_replacement_is_only_offered() {
        let old = agreement(indexer_id(0x31), IndexingAgreementStatus::AcceptedOnChain);
        let offer = agreement(indexer_id(0x32), IndexingAgreementStatus::Created);
        let queue = MockQueue::default();
        let ctx = build_ctx(
            MockRegistry {
                pending_cancellations: HashMap::from([(offer.id, vec![old.id])]),
                active_agreements: vec![old, offer.clone()],
                ..Default::default()
            },
            MockIisa {
                selected: vec![selected(offer.indexer.id)],
                ..Default::default()
            },
            queue.clone(),
            MockChainClient::default(),
            CapturingEventsProducer::new(),
            indexer_urls::Snapshot::new(),
        );
        let cancelled = Cancelled::of(&ctx);

        run(ctx, 1).await.expect("handler ok");

        cancelled.assert_nothing();
        assert!(queue.proposals.lock().unwrap().is_empty());
    }

    /// A rerun that holds an offer back keeps every agreement being swapped out: the one whose
    /// replacement waits for an answer, and the one whose replacement is not offered yet.
    #[tokio::test]
    async fn keeps_both_agreements_of_a_half_offered_swap_while_offers_are_held() {
        let first_old = agreement(indexer_id(0x41), IndexingAgreementStatus::AcceptedOnChain);
        let second_old = agreement(indexer_id(0x42), IndexingAgreementStatus::AcceptedOnChain);
        let offer = agreement(indexer_id(0x43), IndexingAgreementStatus::Created);
        let not_offered = indexer_id(0x44);
        let mut snapshot = indexer_urls::Snapshot::new();
        snapshot.insert(not_offered, url_of(not_offered));
        let queue = MockQueue::default();
        let mut ctx = build_ctx(
            MockRegistry {
                pending_cancellations: HashMap::from([(offer.id, vec![first_old.id])]),
                active_agreements: vec![first_old, second_old, offer.clone()],
                ..Default::default()
            },
            MockIisa {
                selected: vec![selected(offer.indexer.id), selected(not_offered)],
                ..Default::default()
            },
            queue.clone(),
            MockChainClient::default(),
            CapturingEventsProducer::new(),
            snapshot,
        );
        ctx.new_key_wait = KeyWait::until(OffsetDateTime::now_utc() + Duration::from_secs(60));
        let cancelled = Cancelled::of(&ctx);

        let result = run(ctx, 2).await;

        assert!(matches!(result, Err(JobError::Deferred(_))), "{result:?}");
        cancelled.assert_nothing();
        assert!(queue.proposals.lock().unwrap().is_empty());
    }

    /// Cancelling the request withdraws the offer, so the agreement it was to replace goes too.
    #[tokio::test]
    async fn cancels_both_sides_of_a_swap_when_the_request_is_cancelled() {
        let old = agreement(indexer_id(0x51), IndexingAgreementStatus::AcceptedOnChain);
        let offer = agreement(indexer_id(0x52), IndexingAgreementStatus::Created);
        let ctx = build_ctx(
            MockRegistry {
                pending_cancellations: HashMap::from([(offer.id, vec![old.id])]),
                active_agreements: vec![old.clone(), offer.clone()],
                ..Default::default()
            },
            MockIisa::default(),
            MockQueue::default(),
            MockChainClient::default(),
            CapturingEventsProducer::new(),
            indexer_urls::Snapshot::new(),
        );
        let cancelled = Cancelled::of(&ctx);

        run(ctx, 0).await.expect("handler ok");

        let on_chain: HashSet<_> = cancelled.on_chain.lock().unwrap().iter().copied().collect();
        assert_eq!(
            on_chain,
            HashSet::from([*old.id.as_bytes(), *offer.id.as_bytes()])
        );
    }

    /// A failed read of what an offer is set to replace may succeed later, so the job retries.
    #[tokio::test]
    async fn retries_when_it_cannot_read_what_an_offer_replaces() {
        let offer = agreement(indexer_id(0x62), IndexingAgreementStatus::Created);
        let ctx = build_ctx(
            MockRegistry {
                active_agreements: vec![
                    agreement(indexer_id(0x61), IndexingAgreementStatus::AcceptedOnChain),
                    offer.clone(),
                ],
                pending_lookup_fails: true,
                ..Default::default()
            },
            MockIisa {
                selected: vec![selected(offer.indexer.id)],
                ..Default::default()
            },
            MockQueue::default(),
            MockChainClient::default(),
            CapturingEventsProducer::new(),
            indexer_urls::Snapshot::new(),
        );
        let cancelled = Cancelled::of(&ctx);

        let result = run(ctx, 1).await;

        assert!(matches!(result, Err(JobError::Retryable(..))), "{result:?}");
        cancelled.assert_nothing();
    }

    #[tokio::test]
    async fn emits_shortfall_when_coverage_drops_below_target() {
        // An indexer leaves the target group and IISA can't replace it, so coverage falls below
        // the requested count. The diff only cancels (to_add empty), yet the shortfall still fires.
        let leaving = indexer_id(0x11);
        let events = CapturingEventsProducer::new();
        let registry = MockRegistry {
            // A proposed-but-not-yet-accepted indexer that is leaving the group.
            active_agreements: vec![agreement(leaving, IndexingAgreementStatus::Created)],
            accepted_count: 0,
            chain_state_lookup_fails: false,
            shortfall_active: std::sync::Mutex::new(false),
            marked_cancelled: Arc::default(),
            marked_cancelling: Arc::default(),
            held: Vec::new(),
            unresponsive: Vec::new(),
            withheld: Vec::new(),
            offered: 0,
            request: None,
            ..Default::default()
        };
        let ctx = build_ctx(
            registry,
            MockIisa {
                selected: vec![],
                ..Default::default()
            }, // IISA returns nothing -> coverage drops
            MockQueue::default(),
            MockChainClient::default(),
            events.clone(),
            indexer_urls::Snapshot::new(),
        );

        run(ctx, 3).await.expect("handler ok");

        let unavailable = events
            .events()
            .into_iter()
            .filter(|e| matches!(e, CapturedEvent::NIndexersUnavailable { .. }))
            .count();
        assert_eq!(
            unavailable, 1,
            "coverage drop below target must emit exactly one shortfall"
        );
    }

    // ---- Scenario 3: proposed on add; terminated is NOT emitted here --------

    #[tokio::test]
    async fn emits_proposed_on_add_and_does_not_emit_terminated_for_accepted_cancel() {
        // Target {new}, current {old_paired, old_unpaired}, both accepted: the add pairs with the
        // first old agreement and the second reaches the cancel loop, which records its cancel but
        // leaves `terminated` to the chain_listener sweep. Net: 1 `proposed`, 0 `terminated`.
        let new_idx = indexer_id(0x22);
        let old_paired = indexer_id(0x33);
        let old_unpaired = indexer_id(0x34);

        // Topology must resolve the new indexer or the add is skipped.
        let mut snapshot = indexer_urls::Snapshot::new();
        snapshot.insert(new_idx, indexer_url());

        let events = CapturingEventsProducer::new();
        let queue = MockQueue::default();
        let registry = MockRegistry {
            // Vec order drives the pairing: first is paired, second is unpaired.
            active_agreements: vec![
                agreement(old_paired, IndexingAgreementStatus::AcceptedOnChain),
                agreement(old_unpaired, IndexingAgreementStatus::AcceptedOnChain),
            ],
            accepted_count: 0,
            chain_state_lookup_fails: false,
            shortfall_active: std::sync::Mutex::new(false),
            marked_cancelled: Arc::default(),
            marked_cancelling: Arc::default(),
            held: Vec::new(),
            unresponsive: Vec::new(),
            withheld: Vec::new(),
            offered: 0,
            request: None,
            ..Default::default()
        };
        let ctx = build_ctx(
            registry,
            MockIisa {
                selected: vec![selected(new_idx)],
                ..Default::default()
            },
            queue.clone(),
            MockChainClient::default(),
            events.clone(),
            snapshot,
        );

        // Request size 1 == returned 1, so no shortfall event.
        run(ctx, 1).await.expect("handler ok");

        let captured = events.events();
        let proposed: Vec<_> = captured
            .iter()
            .filter_map(|e| match e {
                CapturedEvent::Proposed { event, .. } => Some(event),
                _ => None,
            })
            .collect();
        assert_eq!(proposed.len(), 1, "exactly one Proposed: {captured:?}");
        assert_eq!(
            proposed[0].candidates,
            vec![new_idx.to_string()],
            "proposed candidate is the new indexer"
        );

        assert!(
            !captured
                .iter()
                .any(|e| matches!(e, CapturedEvent::Terminated { .. })),
            "reassess must not emit terminated; the chain_listener sweep does: {captured:?}"
        );

        // The proposal was actually queued to the new indexer's URL.
        assert_eq!(queue.proposals.lock().unwrap().len(), 1);
    }

    #[tokio::test]
    async fn never_accepted_unpaired_cancel_does_not_emit_terminated() {
        // Both old agreements are Created, never accepted. The add pairs with the first; the second
        // reaches the cancel loop and, never accepted, must not emit `terminated`. Net: exactly 1
        // event, the add's `proposed`.
        let new_idx = indexer_id(0x44);
        let old_paired = indexer_id(0x55);
        let old_unpaired = indexer_id(0x56);

        let mut snapshot = indexer_urls::Snapshot::new();
        snapshot.insert(new_idx, indexer_url());

        let events = CapturingEventsProducer::new();
        let registry = MockRegistry {
            active_agreements: vec![
                agreement(old_paired, IndexingAgreementStatus::Created),
                agreement(old_unpaired, IndexingAgreementStatus::Created),
            ],
            accepted_count: 0,
            chain_state_lookup_fails: false,
            shortfall_active: std::sync::Mutex::new(false),
            marked_cancelled: Arc::default(),
            marked_cancelling: Arc::default(),
            held: Vec::new(),
            unresponsive: Vec::new(),
            withheld: Vec::new(),
            offered: 0,
            request: None,
            ..Default::default()
        };
        let ctx = build_ctx(
            registry,
            MockIisa {
                selected: vec![selected(new_idx)],
                ..Default::default()
            },
            MockQueue::default(),
            MockChainClient::default(),
            events.clone(),
            snapshot,
        );

        run(ctx, 1).await.expect("handler ok");

        let captured = events.events();
        assert_eq!(
            captured.len(),
            1,
            "only Proposed; never-accepted unpaired cancel emits no Terminated: {captured:?}"
        );
        assert!(matches!(captured[0], CapturedEvent::Proposed { .. }));
    }

    /// Ctx whose only active agreement, in `status`, leaves the target group, with the
    /// chain mock recording whether the row was already marked cancelling at each cancel.
    fn ctx_cancelling_one(
        status: IndexingAgreementStatus,
    ) -> (
        Ctx<MockRegistry, MockQueue, MockIisa, MockChainClient>,
        IndexingAgreement,
    ) {
        let leaving = agreement(indexer_id(0x11), status);
        let mut ctx = build_ctx(
            MockRegistry {
                active_agreements: vec![leaving.clone()],
                ..MockRegistry::default()
            },
            MockIisa {
                selected: vec![],
                ..Default::default()
            },
            MockQueue::default(),
            MockChainClient::default(),
            CapturingEventsProducer::new(),
            indexer_urls::Snapshot::new(),
        );
        ctx.chain_client.marked_cancelling = Some(ctx.registry.marked_cancelling.clone());
        (ctx, leaving)
    }

    #[tokio::test]
    async fn marks_an_unaccepted_agreement_cancelling_before_cancelling_it_on_chain() {
        // Its offer may be in flight. An offer landing after the cancel can't be
        // withdrawn by it, so its job must find the agreement already marked. It
        // stays cancelling: the offer could still be accepted until its deadline.
        let (ctx, leaving) = ctx_cancelling_one(IndexingAgreementStatus::Created);
        let chain = ctx.chain_client.clone();
        let cancelled = ctx.registry.marked_cancelled.clone();

        let result = run(ctx, 0).await;

        assert!(result.is_ok(), "got {result:?}");
        assert_eq!(
            *chain.cancelled.lock().unwrap(),
            vec![*leaving.id.as_bytes()]
        );
        assert_eq!(*chain.marked_at_cancel.lock().unwrap(), vec![true]);
        assert!(cancelled.lock().unwrap().is_empty());
    }

    #[tokio::test]
    async fn sends_no_cancel_for_an_offer_that_never_reached_the_chain() {
        // A cancel of nothing still mines and costs gas. The mark made first means an
        // offer still in flight withdraws itself when it lands.
        let (mut ctx, leaving) = ctx_cancelling_one(IndexingAgreementStatus::Created);
        ctx.chain_client.nothing_on_chain = true;
        let chain = ctx.chain_client.clone();
        let marked = ctx.registry.marked_cancelling.clone();

        let result = run(ctx, 0).await;

        assert!(result.is_ok(), "got {result:?}");
        assert!(chain.cancelled.lock().unwrap().is_empty());
        assert_eq!(*marked.lock().unwrap(), vec![leaving.id]);
    }

    #[tokio::test]
    async fn marks_an_accepted_agreement_cancelled_once_its_cancel_lands() {
        let (ctx, leaving) = ctx_cancelling_one(IndexingAgreementStatus::AcceptedOnChain);
        let chain = ctx.chain_client.clone();
        let cancelled = ctx.registry.marked_cancelled.clone();

        let result = run(ctx, 0).await;

        assert!(result.is_ok(), "got {result:?}");
        assert_eq!(*chain.marked_at_cancel.lock().unwrap(), vec![true]);
        assert_eq!(*cancelled.lock().unwrap(), vec![leaving.id]);
    }

    #[tokio::test]
    async fn an_agreement_whose_cancel_fails_is_left_cancelling_for_the_retry() {
        // The cancel retry re-sends the cancel of every cancelling agreement until
        // the chain shows it ended, so nothing is queued here.
        for status in [
            IndexingAgreementStatus::Created,
            IndexingAgreementStatus::AcceptedOnChain,
        ] {
            let (mut ctx, leaving) = ctx_cancelling_one(status);
            ctx.chain_client.fail_cancel = true;
            let cancelling = ctx.registry.marked_cancelling.clone();
            let cancelled = ctx.registry.marked_cancelled.clone();

            let result = run(ctx, 0).await;

            assert!(result.is_ok(), "got {result:?}");
            assert_eq!(*cancelling.lock().unwrap(), vec![leaving.id]);
            assert!(cancelled.lock().unwrap().is_empty());
        }
    }

    #[tokio::test]
    async fn cancelling_an_unaccepted_agreement_revokes_its_offer_on_chain() {
        // A Created agreement's offer can already be on-chain, where the indexer
        // can still accept it. Cancelling the request must revoke that offer, not
        // only mark the local row cancelled.
        let leaving = agreement(indexer_id(0x11), IndexingAgreementStatus::Created);
        let leaving_id = *leaving.id.as_bytes();
        let chain_client = MockChainClient::default();
        let registry = MockRegistry {
            active_agreements: vec![leaving],
            accepted_count: 0,
            chain_state_lookup_fails: false,
            shortfall_active: std::sync::Mutex::new(false),
            marked_cancelled: Arc::default(),
            marked_cancelling: Arc::default(),
            held: Vec::new(),
            unresponsive: Vec::new(),
            withheld: Vec::new(),
            offered: 0,
            request: None,
            ..Default::default()
        };
        let ctx = build_ctx(
            registry,
            MockIisa {
                selected: vec![],
                ..Default::default()
            },
            MockQueue::default(),
            chain_client.clone(),
            CapturingEventsProducer::new(),
            indexer_urls::Snapshot::new(),
        );

        run(ctx, 0).await.expect("handler ok");

        assert_eq!(*chain_client.cancelled.lock().unwrap(), vec![leaving_id]);
    }

    #[test]
    fn an_agreement_that_ended_since_it_was_listed_is_not_a_failure() {
        let agreement = crate::cancel_dispatch::tests::agreement(
            crate::registry::IndexingAgreementStatus::AcceptedOnChain,
            None,
        );
        let backend_down = crate::registry::Error::BackendError(dipper_pgregistry::Error::DbError(
            sqlx::Error::PoolTimedOut,
        ));

        assert_eq!(
            super::unmarked(&agreement, &crate::registry::Error::NoRecordsUpdated),
            super::Unpaired::AlreadyEnding
        );
        assert_eq!(
            super::unmarked(&agreement, &backend_down),
            super::Unpaired::Failed
        );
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
mod cap_tests {
    use std::collections::HashMap;

    use thegraph_core::{IndexerId, alloy::primitives::Address};

    use super::plan_capped_additions;

    fn idx(byte: u8) -> IndexerId {
        IndexerId::new(Address::repeat_byte(byte))
    }

    #[test]
    fn absent_caps_admit_everyone() {
        let candidates = vec![idx(3), idx(1), idx(2)];
        let (allowed, withheld) = plan_capped_additions(candidates, &HashMap::new(), 0, None, None);
        assert_eq!(
            allowed,
            vec![idx(1), idx(2), idx(3)],
            "sorted, all admitted"
        );
        assert_eq!(withheld, 0);
    }

    #[test]
    fn per_indexer_cap_bites() {
        // idx(1) already holds 5 in-flight; a cap of 5 admits nothing for it,
        // while idx(2) with 0 in-flight is admitted.
        let mut in_flight = HashMap::new();
        in_flight.insert(idx(1), 5u64);
        let (allowed, withheld) =
            plan_capped_additions(vec![idx(1), idx(2)], &in_flight, 5, Some(5), None);
        assert_eq!(allowed, vec![idx(2)]);
        assert_eq!(withheld, 1);
    }

    #[test]
    fn global_cap_bites_mid_list() {
        // Global in-flight is 8, cap 10: only two more may be admitted, and
        // sorting makes it deterministically the two lowest ids.
        let (allowed, withheld) = plan_capped_additions(
            vec![idx(4), idx(1), idx(3), idx(2)],
            &HashMap::new(),
            8,
            None,
            Some(10),
        );
        assert_eq!(allowed, vec![idx(1), idx(2)]);
        assert_eq!(withheld, 2);
    }

    #[test]
    fn both_caps_withhold_different_candidates() {
        let mut in_flight = HashMap::new();
        in_flight.insert(idx(1), 5u64);
        // idx(1) is at the per-indexer cap; idx(2) takes the single remaining
        // global slot (9 of 10); idx(3) is then withheld by the global cap.
        let (allowed, withheld) = plan_capped_additions(
            vec![idx(3), idx(1), idx(2)],
            &in_flight,
            9,
            Some(5),
            Some(10),
        );
        assert_eq!(allowed, vec![idx(2)]);
        assert_eq!(withheld, 2, "one per-indexer withhold plus one global");
    }

    #[test]
    fn exact_boundary_per_indexer() {
        let mut at_cap = HashMap::new();
        at_cap.insert(idx(1), 3u64);
        let (allowed, withheld) = plan_capped_additions(vec![idx(1)], &at_cap, 3, Some(3), None);
        assert_eq!(
            allowed,
            Vec::<IndexerId>::new(),
            "in_flight == cap admits none"
        );
        assert_eq!(withheld, 1);

        let mut below_cap = HashMap::new();
        below_cap.insert(idx(1), 2u64);
        let (allowed, withheld) = plan_capped_additions(vec![idx(1)], &below_cap, 2, Some(3), None);
        assert_eq!(allowed, vec![idx(1)], "cap-1 admits one");
        assert_eq!(withheld, 0);
    }

    #[test]
    fn zero_cap_pauses_all_offers() {
        // 0 is a literal cap, not a disable: nothing may be admitted.
        let (allowed, withheld) =
            plan_capped_additions(vec![idx(1), idx(2)], &HashMap::new(), 0, Some(0), None);
        assert!(allowed.is_empty(), "per-indexer 0 pauses everyone");
        assert_eq!(withheld, 2);

        let (allowed, withheld) =
            plan_capped_additions(vec![idx(1)], &HashMap::new(), 0, None, Some(0));
        assert!(allowed.is_empty(), "global 0 pauses everything");
        assert_eq!(withheld, 1);
    }

    #[test]
    fn reserve_counts_only_lost_pairings() {
        // Growth with unrelated cancels: admitted adds still cover both cancels.
        assert_eq!(super::reserved_cancel_count(2, 4, 2), 0);
        // 1 pairing lost to a withheld add: reserve exactly 1 old.
        assert_eq!(super::reserved_cancel_count(2, 4, 1), 1);
        // Net shrink with a withheld swap: surplus olds still cancel.
        assert_eq!(super::reserved_cancel_count(5, 2, 1), 1);
        assert_eq!(super::reserved_cancel_count(5, 2, 2), 0);
        // Everything withheld: every pairing reserved.
        assert_eq!(super::reserved_cancel_count(3, 3, 0), 3);
        // No cancels: nothing to reserve.
        assert_eq!(super::reserved_cancel_count(0, 4, 0), 0);
    }

    #[test]
    fn empty_candidates_admit_nothing() {
        let (allowed, withheld) =
            plan_capped_additions(vec![], &HashMap::new(), 0, Some(5), Some(100));
        assert!(allowed.is_empty());
        assert_eq!(withheld, 0);
    }
}

#[cfg(test)]
mod pacing_tests {
    use std::time::Duration;

    use dipper_core::ids::IndexingRequestId;

    use super::{pacing_defer_delay, should_defer_saturated};

    #[test]
    fn saturated_full_window_blocks_topup() {
        // Window full (10 of 10), a top-up (candidates >= active) has nowhere to go.
        assert!(should_defer_saturated(10, Some(10), 3, 2));
        // A satisfied request (num == active) completes instead of polling.
        assert!(!should_defer_saturated(11, Some(10), 3, 3));
    }

    #[test]
    fn saturated_full_window_allows_shrink() {
        // Full window but a shrink (candidates < active) frees slots, so it must run.
        assert!(!should_defer_saturated(10, Some(10), 1, 3));
    }

    #[test]
    fn saturated_below_cap_never_defers() {
        assert!(!should_defer_saturated(9, Some(10), 3, 2));
    }

    #[test]
    fn saturated_cap_none_never_defers() {
        assert!(!should_defer_saturated(1_000, None, 3, 2));
    }

    #[test]
    fn saturated_cap_zero() {
        // Cap 0 with a top-up (candidates >= active) defers; a shrink still runs.
        assert!(should_defer_saturated(0, Some(0), 3, 2));
        assert!(!should_defer_saturated(0, Some(0), 2, 2));
        assert!(!should_defer_saturated(0, Some(0), 0, 0));
        assert!(!should_defer_saturated(0, Some(0), 0, 3));
    }

    #[test]
    fn defer_delay_is_within_bounds() {
        for n in 0..64u128 {
            let id: IndexingRequestId =
                uuid::Uuid::from_u128(0x1234_5678_9abc_def0 ^ (n.wrapping_mul(0x9e37_79b9))).into();
            let delay = pacing_defer_delay(&id);
            assert!(
                delay >= Duration::from_secs(12) && delay <= Duration::from_secs(18),
                "delay {delay:?} out of 12..=18s"
            );
        }
    }

    #[test]
    fn defer_delay_is_deterministic() {
        let id: IndexingRequestId = uuid::Uuid::from_u128(0xdead_beef_cafe_f00d).into();
        assert_eq!(pacing_defer_delay(&id), pacing_defer_delay(&id));
    }
}

#[cfg(test)]
mod terms_hash_tests {
    use std::sync::RwLock;

    use thegraph_core::alloy::{
        primitives::{Address, B256, U256, b256},
        sol_types::Eip712Domain,
    };

    use super::compute_terms_version_hash;
    use crate::registry::{IndexingAgreementTerms, IndexingAgreementTermsMetadata};

    fn fixed_nonce() -> uuid::Uuid {
        uuid::Uuid::from_u128(0x0123_4567_89ab_cdef_0123_4567_89ab_cdef)
    }

    fn fixed_domain() -> Eip712Domain {
        Eip712Domain::new(
            Some("RecurringCollector".into()),
            Some("1".into()),
            Some(U256::from(1u64)),
            Some(Address::repeat_byte(0x42)),
            None,
        )
    }

    fn fixed_terms() -> IndexingAgreementTerms {
        IndexingAgreementTerms {
            payer: Address::repeat_byte(0x01),
            service_provider: Address::repeat_byte(0x02),
            data_service: Address::repeat_byte(0x03),
            deadline: 1_700_000_000,
            ends_at: 1_700_086_400,
            max_initial_tokens: U256::from(1_000u64),
            max_ongoing_tokens_per_second: U256::from(5u64),
            min_seconds_per_collection: 60,
            max_seconds_per_collection: 3_600,
            conditions: 2,
            metadata: IndexingAgreementTermsMetadata {
                tokens_per_second: U256::from(7u64),
                tokens_per_entity_per_second: U256::from(3u64),
                subgraph_deployment_id: "QmTXzATwNfgGVukV1fX2T6xw9f6LAYRVWpsdXyRWzUR2H9"
                    .parse()
                    .unwrap(),
                protocol_network: 1u64,
                chain_id: 1u64,
                proposed_at: 0,
            },
        }
    }

    #[test]
    fn terms_version_hash_matches_frozen_golden_value() {
        // tc-2: freeze the exact EIP-712 terms hash. Every protocol-managed
        // cancel hands this 32-byte value to the collector as the versionHash it
        // checks against its own _hashRCA, so a silent encoding drift must fail.
        let hash =
            compute_terms_version_hash(fixed_nonce(), &fixed_terms(), &RwLock::new(fixed_domain()));
        assert_eq!(hash.len(), 32);
        assert_eq!(
            B256::from_slice(&hash),
            b256!("45b21c6b2757363fa9aa2219cb378a623fbf9d50204b6deab2368fb09512f31e"),
        );
    }

    #[test]
    fn terms_version_hash_is_input_sensitive() {
        let base =
            compute_terms_version_hash(fixed_nonce(), &fixed_terms(), &RwLock::new(fixed_domain()));

        let other_nonce = compute_terms_version_hash(
            uuid::Uuid::from_u128(0xdead_beef),
            &fixed_terms(),
            &RwLock::new(fixed_domain()),
        );
        assert_ne!(base, other_nonce, "nonce must change the hash");

        let other_domain = Eip712Domain::new(
            Some("RecurringCollector".into()),
            Some("2".into()),
            Some(U256::from(1u64)),
            Some(Address::repeat_byte(0x42)),
            None,
        );
        let other =
            compute_terms_version_hash(fixed_nonce(), &fixed_terms(), &RwLock::new(other_domain));
        assert_ne!(base, other, "domain must change the hash");
    }
}

#[cfg(test)]
mod deadline_clock_tests {
    use std::time::Duration;

    use async_trait::async_trait;
    use dipper_core::time::now_secs;
    use thegraph_core::alloy::primitives::{Address, B256};

    use super::{JobError, resolve_deadline_clock};
    use crate::{
        chain_client::{AgreementOnChain, ChainClient, ChainClientError},
        network::service::{
            chain_events::Cursor,
            chain_listener::{ChainListenerState, ChainListenerStateRegistry},
        },
    };

    /// `head: Some(ts)` mocks a live chain-head read; `None` mocks an RPC failure.
    struct MockChainClient {
        head: Option<u64>,
    }

    #[async_trait]
    impl ChainClient for MockChainClient {
        async fn latest_block_timestamp(&self) -> Result<u64, ChainClientError> {
            self.head
                .ok_or_else(|| ChainClientError::RpcError(anyhow::anyhow!("head read failed")))
        }

        async fn offer_via_manager(
            &self,
            _rca: &dipper_rpc::indexer::indexer_client::sol::RecurringCollectionAgreement,
        ) -> Result<Option<B256>, ChainClientError> {
            Ok(None)
        }

        async fn cancel_via_manager(
            &self,
            _collector: Address,
            _agreement_id: &[u8; 16],
            _version_hash: B256,
            _options: u16,
        ) -> Result<Option<B256>, ChainClientError> {
            Ok(None)
        }

        async fn reconcile_provider(
            &self,
            _collector: Address,
            _provider: Address,
        ) -> Result<Option<B256>, ChainClientError> {
            Ok(None)
        }
        async fn reconcile_agreement(
            &self,
            _collector: Address,
            _agreement_id: &[u8; 16],
        ) -> Result<Option<B256>, ChainClientError> {
            unimplemented!()
        }

        async fn agreement_on_chain(
            &self,
            _agreement_id: &[u8; 16],
        ) -> Result<AgreementOnChain, ChainClientError> {
            Ok(AgreementOnChain::NotLive)
        }
    }

    /// `fail: true` makes the state lookup itself error, exercising the
    /// retryable-job branch rather than any clock fallback.
    struct MockRegistry {
        state: Option<ChainListenerState>,
        fail: bool,
    }

    #[async_trait]
    impl ChainListenerStateRegistry for MockRegistry {
        async fn get_chain_listener_state(
            &self,
            _chain_id: u64,
        ) -> Result<Option<ChainListenerState>, crate::registry::Error> {
            if self.fail {
                return Err(crate::registry::Error::NoRecordsUpdated);
            }
            Ok(self.state.clone())
        }

        async fn update_chain_listener_state(
            &self,
            _chain_id: u64,
            _cursor: &Cursor,
            _last_processed_block_timestamp: Option<u64>,
            _last_seen_block_timestamp: Option<u64>,
        ) -> Result<(), crate::registry::Error> {
            Ok(())
        }
    }

    fn listener_state(ts: Option<u64>) -> ChainListenerState {
        ChainListenerState {
            _chain_id: 1337,
            last_processed_block: 1,
            last_processed_id: None,
            last_processed_block_timestamp: ts,
            last_seen_block_timestamp: ts,
        }
    }

    /// Asserts `got` was produced by `now_secs()` between `before` and now.
    fn assert_wall_clock(got: u64, before: u64) {
        assert!(
            got >= before && got <= now_secs(),
            "expected wall clock, got {got}"
        );
    }

    #[tokio::test]
    async fn bypass_off_uses_wall_clock() {
        let before = now_secs();
        let got = resolve_deadline_clock(
            false,
            Some(1337),
            &MockRegistry {
                state: Some(listener_state(Some(42))),
                fail: false,
            },
            &MockChainClient { head: Some(9) },
        )
        .await
        .unwrap();
        assert_wall_clock(got, before);
    }

    #[tokio::test]
    async fn bypass_prefers_live_chain_head() {
        let got = resolve_deadline_clock(
            true,
            Some(1337),
            &MockRegistry {
                state: Some(listener_state(Some(999))),
                fail: false,
            },
            &MockChainClient { head: Some(12_345) },
        )
        .await
        .unwrap();
        assert_eq!(got, 12_345, "live head must win over listener state");
    }

    #[tokio::test]
    async fn head_failure_falls_back_to_listener_state() {
        let got = resolve_deadline_clock(
            true,
            Some(1337),
            &MockRegistry {
                state: Some(listener_state(Some(4_242))),
                fail: false,
            },
            &MockChainClient { head: None },
        )
        .await
        .unwrap();
        assert_eq!(got, 4_242, "listener state is the second preference");
    }

    /// The newest block time read keeps moving while a change fails to save, so a deadline taken
    /// from it doesn't start out in the chain's past.
    #[tokio::test]
    async fn head_failure_falls_back_to_the_newest_block_time_read() {
        let mut state = listener_state(Some(4_000));
        state.last_seen_block_timestamp = Some(4_242);
        let got = resolve_deadline_clock(
            true,
            Some(1337),
            &MockRegistry {
                state: Some(state),
                fail: false,
            },
            &MockChainClient { head: None },
        )
        .await
        .unwrap();
        assert_eq!(got, 4_242);
    }

    #[tokio::test]
    async fn head_failure_without_chain_id_falls_back_to_wall_clock() {
        let before = now_secs();
        let got = resolve_deadline_clock(
            true,
            None,
            &MockRegistry {
                state: None,
                fail: false,
            },
            &MockChainClient { head: None },
        )
        .await
        .unwrap();
        assert_wall_clock(got, before);
    }

    #[tokio::test]
    async fn head_failure_without_listener_state_falls_back_to_wall_clock() {
        let before = now_secs();
        let got = resolve_deadline_clock(
            true,
            Some(1337),
            &MockRegistry {
                state: None,
                fail: false,
            },
            &MockChainClient { head: None },
        )
        .await
        .unwrap();
        assert_wall_clock(got, before);
    }

    #[tokio::test]
    async fn head_failure_with_registry_error_retries_the_job() {
        let got = resolve_deadline_clock(
            true,
            Some(1337),
            &MockRegistry {
                state: None,
                fail: true,
            },
            &MockChainClient { head: None },
        )
        .await;
        match got {
            Err(JobError::Retryable(_, delay)) => assert_eq!(delay, Duration::from_secs(5)),
            other => panic!("expected a retryable job error, got {other:?}"),
        }
    }
}
