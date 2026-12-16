//! Shared utilities for gathering IISA selection context.

use std::{
    collections::{HashMap, HashSet},
    future::Future,
};

use dipper_iisa::SelectionContext;
use thegraph_core::{DeploymentId, IndexerId, alloy::primitives::ChainId};

use crate::{
    config::IndexingAgreementConfig,
    network::service::entity_count_cache::{Claims, EntityCountCache},
    registry::{
        AgreementFeeRate, AgreementRegistry, IndexerDenylistRegistry, IndexingAgreement,
        IndexingAgreementStatus, WithheldIndexers,
    },
    worker::result::{JobError, JobResult},
};

/// Seconds in 28 days (aligned with IISA's Redpanda replay window).
const SECONDS_PER_28_DAYS: f64 = 86400.0 * 28.0;

/// 1 GRT = 10^18 wei.
const WEI_PER_GRT: f64 = 1e18;

/// Fewest indexers held back at once that can point at a fault on dipper's side.
const MIN_WITHHELD_FOR_DIPPER_FAULT: usize = 2;

/// How a caller waits on each registry read [`OfferExclusions::load`] makes, and what a failed
/// read becomes.
pub(crate) trait AwaitReads {
    type Error;

    fn read<T: Send>(
        &self,
        read: impl Future<Output = crate::registry::Result<T>> + Send,
    ) -> impl Future<Output = Result<T, Self::Error>> + Send;
}

/// Wait for each read as long as it takes, and keep the registry's error.
pub(crate) struct Untimed;

impl AwaitReads for Untimed {
    type Error = crate::registry::Error;

    fn read<T: Send>(
        &self,
        read: impl Future<Output = crate::registry::Result<T>> + Send,
    ) -> impl Future<Output = Result<T, Self::Error>> + Send {
        read
    }
}

/// What dipper's records say keeps indexers from a new offer, read once for selection and the
/// top-up pass alike: declines within their lookbacks, the denylist, and who is withheld or benched
/// on every subgraph. Unresponsive indexers are read apart: the 2 callers treat them differently.
pub(crate) struct OfferExclusions {
    declined: HashMap<DeploymentId, Vec<IndexerId>>,
    denylist: Vec<IndexerId>,
    denied: HashSet<IndexerId>,
    /// Indexers that stopped accepting offers, until their test offer is due. They are declined,
    /// not denylisted: IISA would drop a denylisted group member, cancelling an agreement it may
    /// still serve, when it has only stopped taking new ones.
    withheld: Vec<IndexerId>,
    /// Trust covers the whole indexer, so a refusal of dipper's key on any subgraph benches it.
    untrusting: Vec<IndexerId>,
    /// The request limit covers the indexer's whole DIPs server, so being too busy for an offer on
    /// any subgraph benches it.
    busy: Vec<IndexerId>,
}

impl OfferExclusions {
    /// Read the 5 lists with the lookbacks in `conf`, each read awaited through `reads`. Denylisted
    /// indexers are left out of the withheld and benched ones, which they already cover.
    pub(crate) async fn load<R, A>(
        registry: &R,
        conf: &IndexingAgreementConfig,
        reads: &A,
    ) -> Result<Self, A::Error>
    where
        R: AgreementRegistry + IndexerDenylistRegistry,
        A: AwaitReads,
    {
        let declined = reads
            .read(registry.get_declined_indexers_by_deployment(
                conf.declined_indexer_lookback_days,
                conf.price_rejection_lookback_days,
                conf.transient_rejection_lookback_minutes,
                conf.uncertain_rejection_lookback_days,
            ))
            .await?;
        let denylist = reads.read(registry.get_indexer_denylist()).await?;
        let denied: HashSet<IndexerId> = denylist.iter().copied().collect();
        let not_denied = |indexers: Vec<IndexerId>| -> Vec<IndexerId> {
            indexers
                .into_iter()
                .filter(|id| !denied.contains(id))
                .collect()
        };
        let withheld =
            not_denied(withheld_unless_dipper_fault(
                reads
                    .read(registry.get_indexers_to_withhold_offers_from(
                        conf.non_accepting_test_interval_minutes,
                    ))
                    .await?,
            ));
        let untrusting = not_denied(
            reads
                .read(registry.get_indexers_benched_for_not_trusting_dipper())
                .await?,
        );
        let busy = not_denied(
            reads
                .read(registry.get_indexers_benched_for_being_busy())
                .await?,
        );
        Ok(Self {
            declined,
            denylist,
            denied,
            withheld,
            untrusting,
            busy,
        })
    }

    /// Add to the declined list of `deployment_id` the indexers withheld or benched on every
    /// subgraph, each once, so they get no new offer there.
    pub(crate) fn hold_back_on(&mut self, deployment_id: DeploymentId) {
        add_declined(&mut self.declined, deployment_id, &self.withheld);
        add_declined(&mut self.declined, deployment_id, &self.untrusting);
        add_declined(&mut self.declined, deployment_id, &self.busy);
    }

    /// The indexers declined on each deployment, with those held back where [`Self::hold_back_on`]
    /// was asked.
    pub(crate) fn declined(&self) -> &HashMap<DeploymentId, Vec<IndexerId>> {
        &self.declined
    }

    pub(crate) fn denylist(&self) -> &[IndexerId] {
        &self.denylist
    }

    /// Log, for `deployment_id`, each group of indexers [`Self::hold_back_on`] holds back there.
    fn log_held_back(&self, deployment_id: DeploymentId) {
        if !self.withheld.is_empty() {
            tracing::debug!(
                deployment_id = %deployment_id,
                withheld = self.withheld.len(),
                indexers = ?self.withheld,
                "withholding new offers from indexers that have stopped accepting them"
            );
        }
        for (indexers, why) in [
            (&self.untrusting, "benched for not trusting dipper's key"),
            (&self.busy, "benched for being too busy to take them"),
        ] {
            if !indexers.is_empty() {
                tracing::debug!(
                    deployment_id = %deployment_id,
                    held_back = indexers.len(),
                    indexers = ?indexers,
                    "withholding new offers from indexers {why}"
                );
            }
        }
    }
}

/// Gather the context IISA selects with: the indexers holding this deployment, pending, declined,
/// held back from offers (benched ones included) or denylisted (unresponsive ones returned apart),
/// each indexer's estimated DIPs fees and the entities last claimed on the deployment.
pub async fn gather_selection_context<R>(
    registry: &R,
    deployment_id: &DeploymentId,
    conf: &IndexingAgreementConfig,
    deployment_chain_id: ChainId,
    entity_count_cache: &EntityCountCache,
) -> JobResult<(SelectionContext, Vec<IndexerId>)>
where
    R: AgreementRegistry + IndexerDenylistRegistry,
{
    // Get indexers that already have active agreements for this deployment
    let agreements = registry
        .get_indexing_agreements_by_deployment_id(deployment_id)
        .await
        .map_err(JobError::registry)?;
    let existing_indexers = agreements
        .iter()
        .filter(|a| is_active_agreement(&a.status))
        .map(|a| a.indexer.id)
        .collect::<Vec<_>>();

    // Get pending agreements across all deployments
    let pending_agreements = registry
        .get_pending_agreement_indexers_by_deployment(&existing_indexers)
        .await
        .map_err(JobError::registry)?;

    let mut exclusions = OfferExclusions::load(registry, conf, &Untimed)
        .await
        .map_err(JobError::registry)?;
    exclude_cancelling_indexers(&mut exclusions.declined, *deployment_id, &agreements);

    // Recently-unresponsive indexers for this chain, deduped against the base denylist.
    // Returned to the caller (not merged here) so the per-chain breaker can apply this
    // exclusion or suppress it during a dipper-side outage.
    let unresponsive_indexers: Vec<IndexerId> = registry
        .get_unresponsive_indexers(conf.unresponsive_indexer_lookback_days, deployment_chain_id)
        .await
        .map_err(JobError::registry)?
        .into_iter()
        .filter(|id| !exclusions.denied.contains(id))
        .collect();

    exclusions.log_held_back(*deployment_id);
    exclusions.hold_back_on(*deployment_id);

    let (optimistic_dips_fees, latest_entity_count) =
        fees_and_latest_entity_count(registry, entity_count_cache, *deployment_id).await?;

    Ok((
        SelectionContext {
            existing_indexers,
            pending_agreements,
            declined_indexers: exclusions.declined,
            indexer_denylist: exclusions.denylist,
            optimistic_dips_fees,
            latest_entity_count,
            ..Default::default()
        },
        unresponsive_indexers,
    ))
}

/// Optimistic DIPs fees per indexer in GRT per 28 days, as [`sum_fee_rates`] computes them, and
/// the entities in the newest claim on the deployment. Both come from 1 read of the claims, so a
/// cache refresh can't leave them priced from different claims.
async fn fees_and_latest_entity_count<R>(
    registry: &R,
    entity_count_cache: &EntityCountCache,
    deployment_id: DeploymentId,
) -> JobResult<(HashMap<IndexerId, f64>, Option<u64>)>
where
    R: AgreementRegistry,
{
    let rates = registry
        .get_agreement_fee_rates()
        .await
        .map_err(JobError::registry)?;

    let claims = entity_count_cache.read().await;
    let (optimistic_dips_fees, priced) = sum_fee_rates(&rates, &claims);
    let latest_entity_count = claims.newest_on(deployment_id).map(|claim| claim.entities);
    drop(claims);

    if !optimistic_dips_fees.is_empty() {
        tracing::debug!(
            indexer_count = optimistic_dips_fees.len(),
            agreement_count = rates.len(),
            priced_from_own_claim = priced.own_claim,
            priced_from_borrowed_claim = priced.borrowed_claim,
            priced_at_base_rate_only = priced.base_rate_only,
            held_to_cap = priced.held_to_cap,
            zero_cap = priced.zero_cap,
            "computed optimistic DIPs fees for IISA"
        );
    }

    Ok((optimistic_dips_fees, latest_entity_count))
}

/// How many agreements [`sum_fee_rates`] priced each way.
#[derive(Debug, Default, PartialEq, Eq)]
struct PricedAgreements {
    own_claim: usize,
    borrowed_claim: usize,
    base_rate_only: usize,
    held_to_cap: usize,
    /// Agreements whose cap is 0, which the contract pays nothing on, so they count as 0.
    zero_cap: usize,
}

/// Sum each indexer's agreement fee rates, converted to GRT per 28 days. An agreement's entities
/// come from its indexer's last claim on the deployment, else the newest claim any indexer made
/// there; with no claim at all only its base rate counts. Every rate is held to the agreement's cap.
fn sum_fee_rates(
    rates: &[AgreementFeeRate],
    claims: &Claims,
) -> (HashMap<IndexerId, f64>, PricedAgreements) {
    let mut fees: HashMap<IndexerId, f64> = HashMap::new();
    let mut priced = PricedAgreements::default();
    for rate in rates {
        let cap = rate.max_tokens_per_second;
        if cap == 0.0 {
            priced.zero_cap += 1;
        }
        let claim = if let Some(own) = claims.of(rate.indexer_id, rate.deployment_id) {
            priced.own_claim += 1;
            Some(own)
        } else if let Some(borrowed) = claims.newest_on(rate.deployment_id) {
            priced.borrowed_claim += 1;
            Some(borrowed)
        } else {
            priced.base_rate_only += 1;
            None
        };
        let estimate = claim.map_or(rate.tokens_per_second, |claim| {
            rate.tokens_per_second + rate.tokens_per_entity_per_second * claim.entities as f64
        });
        let fee_rate = if estimate > cap {
            priced.held_to_cap += 1;
            cap
        } else {
            estimate
        };
        *fees.entry(rate.indexer_id).or_default() += fee_rate;
    }
    let fees = fees
        .into_iter()
        .map(|(id, wei_per_sec)| (id, wei_per_second_to_grt_per_28d(wei_per_sec)))
        .collect();
    (fees, priced)
}

/// Convert wei/second to GRT per 28 days.
fn wei_per_second_to_grt_per_28d(wei_per_second: f64) -> f64 {
    wei_per_second * SECONDS_PER_28_DAYS / WEI_PER_GRT
}

/// Add to the deployment's declined list the indexers whose agreement dipper is still
/// cancelling. That agreement may still be live and paid on-chain, so its indexer must not
/// be picked again, but it no longer counts towards the group IISA sizes.
fn exclude_cancelling_indexers(
    declined: &mut HashMap<DeploymentId, Vec<IndexerId>>,
    deployment_id: DeploymentId,
    agreements: &[IndexingAgreement],
) {
    let cancelling = agreements
        .iter()
        .filter(|a| a.status == IndexingAgreementStatus::Cancelling)
        .map(|a| a.indexer.id)
        .collect::<Vec<_>>();
    add_declined(declined, deployment_id, &cancelling);
}

/// The indexers to hold back from new offers, or none when at least half of those offered to in
/// the last 24 hours (and at least 2) would be: that many at once points at a fault on dipper's
/// side, such as a short escrow or a stalled chain reader, rather than at the indexers.
fn withheld_unless_dipper_fault(withheld: WithheldIndexers) -> Vec<IndexerId> {
    let count = withheld.indexers.len();
    if count >= MIN_WITHHELD_FOR_DIPPER_FAULT && count.saturating_mul(2) >= withheld.offered {
        tracing::warn!(
            withheld = count,
            offered = withheld.offered,
            "at least half of the indexers offered to in the last 24 hours look like they stopped \
             accepting, which points at dipper; holding back none of them"
        );
        return Vec::new();
    }
    withheld.indexers
}

/// Add `indexers` to the deployment's declined list, each once, adding no entry for none.
pub(crate) fn add_declined(
    declined: &mut HashMap<DeploymentId, Vec<IndexerId>>,
    deployment_id: DeploymentId,
    indexers: &[IndexerId],
) {
    if indexers.is_empty() {
        return;
    }
    let excluded = declined.entry(deployment_id).or_default();
    for indexer in indexers {
        if !excluded.contains(indexer) {
            excluded.push(*indexer);
        }
    }
}

/// Check if an agreement status represents an active agreement.
pub(crate) fn is_active_agreement(status: &IndexingAgreementStatus) -> bool {
    matches!(
        status,
        IndexingAgreementStatus::Created | IndexingAgreementStatus::AcceptedOnChain
    )
}

/// The indexers in IISA's DIPs `pool` that dipper's records leave free for a new offer on
/// `deployment_id`, in pool order: none holding or cancelling an agreement there, declined there,
/// denylisted, unresponsive or holding a slot. IISA's own scoring may still pass one over.
pub(crate) fn offerable_indexers(
    pool: &[IndexerId],
    deployment_id: DeploymentId,
    agreements: &[IndexingAgreement],
    declined: &HashMap<DeploymentId, Vec<IndexerId>>,
    denylist: &[IndexerId],
    unresponsive: &[IndexerId],
    held: &[IndexerId],
) -> Vec<IndexerId> {
    let mut excluded: HashSet<IndexerId> = agreements
        .iter()
        .filter(|a| {
            is_active_agreement(&a.status) || a.status == IndexingAgreementStatus::Cancelling
        })
        .map(|a| a.indexer.id)
        .collect();
    excluded.extend(declined.get(&deployment_id).into_iter().flatten());
    excluded.extend(denylist.iter().chain(unresponsive).chain(held));
    pool.iter()
        .copied()
        .filter(|id| !excluded.contains(id))
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{cancel_dispatch::tests::agreement, network::service::entity_count_cache::Claim};

    fn indexer(hex_digit: char) -> IndexerId {
        format!("0x{}", hex_digit.to_string().repeat(40))
            .parse()
            .unwrap()
    }

    fn on(indexer_id: IndexerId, status: IndexingAgreementStatus) -> IndexingAgreement {
        let mut a = agreement(status, None);
        a.indexer.id = indexer_id;
        a
    }

    #[test]
    fn offerable_indexers_leave_out_every_indexer_a_reassessment_would_rule_out() {
        let deployment: DeploymentId = "QmTXzATwNfgGVukV1fX2T6xw9f6LAYRVWpsdXyRWzUR2H9"
            .parse()
            .unwrap();
        let other: DeploymentId = "QmUzRg2HHMpbgf6Q4VHKNDbtBEJnyp5JWCh2gUX9AV6jXv"
            .parse()
            .unwrap();
        let pool: Vec<IndexerId> = "abcdef123".chars().map(indexer).collect();
        let agreements = [
            on(indexer('a'), IndexingAgreementStatus::AcceptedOnChain),
            on(indexer('b'), IndexingAgreementStatus::Created),
            on(indexer('c'), IndexingAgreementStatus::Cancelling),
            // Ended agreements don't keep their indexer from a new offer.
            on(indexer('3'), IndexingAgreementStatus::CanceledByRequester),
        ];
        let declined = HashMap::from([
            (deployment, vec![indexer('d')]),
            (other, vec![indexer('2')]),
        ]);

        let offerable = offerable_indexers(
            &pool,
            deployment,
            &agreements,
            &declined,
            &[indexer('e')],
            &[indexer('f')],
            &[indexer('1')],
        );

        assert_eq!(offerable, vec![indexer('2'), indexer('3')]);
    }

    #[test]
    fn no_indexer_is_offerable_when_every_pool_member_already_holds_the_deployment() {
        let deployment: DeploymentId = "QmTXzATwNfgGVukV1fX2T6xw9f6LAYRVWpsdXyRWzUR2H9"
            .parse()
            .unwrap();
        let agreements = [
            on(indexer('a'), IndexingAgreementStatus::AcceptedOnChain),
            on(indexer('b'), IndexingAgreementStatus::AcceptedOnChain),
        ];

        let offerable = offerable_indexers(
            &[indexer('a'), indexer('b')],
            deployment,
            &agreements,
            &HashMap::new(),
            &[],
            &[],
            &[],
        );

        assert!(offerable.is_empty(), "{offerable:?}");
    }

    #[test]
    fn an_indexer_still_being_cancelled_cannot_be_picked_again_for_the_deployment() {
        let deployment: DeploymentId = "QmTXzATwNfgGVukV1fX2T6xw9f6LAYRVWpsdXyRWzUR2H9"
            .parse()
            .unwrap();
        let mut cancelling = agreement(IndexingAgreementStatus::Cancelling, None);
        cancelling.indexer.id = indexer('b');
        let mut accepted = agreement(IndexingAgreementStatus::AcceptedOnChain, None);
        accepted.indexer.id = indexer('c');
        let mut declined = HashMap::from([(deployment, vec![indexer('a')])]);

        exclude_cancelling_indexers(&mut declined, deployment, &[cancelling, accepted]);

        assert_eq!(declined[&deployment], vec![indexer('a'), indexer('b')]);
    }

    #[test]
    fn a_cancelling_indexer_already_declined_is_listed_once_and_none_adds_no_entry() {
        let deployment: DeploymentId = "QmTXzATwNfgGVukV1fX2T6xw9f6LAYRVWpsdXyRWzUR2H9"
            .parse()
            .unwrap();
        let mut cancelling = agreement(IndexingAgreementStatus::Cancelling, None);
        cancelling.indexer.id = indexer('a');
        let mut declined = HashMap::from([(deployment, vec![indexer('a')])]);
        exclude_cancelling_indexers(&mut declined, deployment, &[cancelling]);
        assert_eq!(declined[&deployment], vec![indexer('a')]);

        let mut none_declined = HashMap::new();
        let accepted = agreement(IndexingAgreementStatus::AcceptedOnChain, None);
        exclude_cancelling_indexers(&mut none_declined, deployment, &[accepted]);
        assert!(none_declined.is_empty());
    }

    #[test]
    fn holds_back_no_one_once_half_of_those_offered_to_would_be_held_back() {
        let held_back = |count: usize, offered: usize| {
            withheld_unless_dipper_fault(WithheldIndexers {
                indexers: "abcdef".chars().take(count).map(indexer).collect(),
                offered,
            })
            .len()
        };

        assert_eq!(held_back(2, 4), 0, "half");
        assert_eq!(held_back(3, 4), 0, "over half");
        assert_eq!(held_back(2, 5), 2, "under half");
        assert_eq!(held_back(1, 1), 1, "1 is never enough to point at dipper");
        assert_eq!(held_back(0, 0), 0, "none");
    }

    #[test]
    fn test_wei_per_second_to_grt_per_28d() {
        let one_grt_per_sec = 1e18;
        let result = wei_per_second_to_grt_per_28d(one_grt_per_sec);
        assert!((result - 2_419_200.0).abs() < 0.01);

        let wei_per_sec = 10.0 * 1e18 / (86400.0 * 28.0);
        let result = wei_per_second_to_grt_per_28d(wei_per_sec);
        assert!((result - 10.0).abs() < 1e-6);

        assert_eq!(wei_per_second_to_grt_per_28d(0.0), 0.0);
    }

    fn deployment(n: u8) -> DeploymentId {
        format!("0x{n:064x}").parse().unwrap()
    }

    fn fee_rate(
        indexer_id: IndexerId,
        deployment_id: DeploymentId,
        base: f64,
        per_entity: f64,
        cap: f64,
    ) -> AgreementFeeRate {
        AgreementFeeRate {
            indexer_id,
            deployment_id,
            tokens_per_second: base,
            tokens_per_entity_per_second: per_entity,
            max_tokens_per_second: cap,
        }
    }

    /// Claims of `(indexer, deployment, entities, block timestamp)`.
    fn claims(entries: &[(IndexerId, DeploymentId, u64, u64)]) -> Claims {
        Claims::new(
            entries
                .iter()
                .map(|&(indexer, deployment, entities, block_timestamp)| {
                    let claim = Claim {
                        entities,
                        block_timestamp,
                        block_number: block_timestamp,
                    };
                    ((indexer, deployment), claim)
                })
                .collect(),
        )
    }

    fn assert_grt(actual: f64, expected: f64) {
        assert!(
            (actual - expected).abs() < 1.0,
            "{actual} GRT, expected {expected}"
        );
    }

    /// 1 GRT per second, over 28 days.
    const GRT_PER_28D: f64 = 2_419_200.0;

    #[test]
    fn test_sum_fee_rates_adds_up_each_indexers_agreements() {
        let rates = vec![
            fee_rate(indexer('a'), deployment(1), 1e18, 5e14, 1e19),
            fee_rate(indexer('a'), deployment(2), 2e18, 0.0, 1e19),
            fee_rate(indexer('b'), deployment(1), 0.5e18, 1e15, 1e19),
        ];
        let claims = claims(&[
            (indexer('a'), deployment(1), 0, 100),
            (indexer('a'), deployment(2), 0, 100),
            (indexer('b'), deployment(1), 0, 100),
        ]);

        let (fees, priced) = sum_fee_rates(&rates, &claims);

        assert_grt(fees[&indexer('a')], 3.0 * GRT_PER_28D);
        assert_grt(fees[&indexer('b')], 0.5 * GRT_PER_28D);
        assert_eq!(
            priced,
            PricedAgreements {
                own_claim: 3,
                ..Default::default()
            }
        );
    }

    #[test]
    fn test_sum_fee_rates_counts_the_agreements_own_claim() {
        let rates = vec![fee_rate(indexer('a'), deployment(1), 1e18, 1e15, 1e19)];
        let claims = claims(&[(indexer('a'), deployment(1), 1000, 100)]);

        let (fees, priced) = sum_fee_rates(&rates, &claims);

        // 1e18 + 1e15 * 1,000 = 2e18 wei per second
        assert_grt(fees[&indexer('a')], 2.0 * GRT_PER_28D);
        assert_eq!(priced.own_claim, 1);
    }

    #[test]
    fn test_sum_fee_rates_prefers_its_own_claim_to_a_newer_one_from_another_indexer() {
        let rates = vec![fee_rate(indexer('a'), deployment(1), 1e18, 1e15, 1e19)];
        let claims = claims(&[
            (indexer('a'), deployment(1), 1000, 100),
            (indexer('b'), deployment(1), 5000, 200),
        ]);

        let (fees, priced) = sum_fee_rates(&rates, &claims);

        assert_grt(fees[&indexer('a')], 2.0 * GRT_PER_28D);
        assert_eq!(
            priced,
            PricedAgreements {
                own_claim: 1,
                ..Default::default()
            }
        );
    }

    #[test]
    fn test_sum_fee_rates_borrows_the_newest_claim_on_the_deployment_when_it_has_none() {
        let rates = vec![fee_rate(indexer('a'), deployment(1), 1e18, 1e15, 1e19)];
        let claims = claims(&[
            (indexer('b'), deployment(1), 1000, 100),
            (indexer('c'), deployment(1), 3000, 200),
            (indexer('a'), deployment(2), 9000, 300),
        ]);

        let (fees, priced) = sum_fee_rates(&rates, &claims);

        // 1e18 + 1e15 * 3,000 = 4e18 wei per second, from indexer c's newer claim
        assert_grt(fees[&indexer('a')], 4.0 * GRT_PER_28D);
        assert_eq!(
            priced,
            PricedAgreements {
                borrowed_claim: 1,
                ..Default::default()
            }
        );
    }

    #[test]
    fn test_sum_fee_rates_counts_only_the_base_rate_when_no_one_has_claimed() {
        let rates = vec![
            fee_rate(indexer('a'), deployment(1), 1e18, 1e15, 5e18),
            fee_rate(indexer('b'), deployment(3), 2e18, 1e15, 1.5e18),
        ];
        let claims = claims(&[(indexer('c'), deployment(2), 1000, 100)]);

        let (fees, priced) = sum_fee_rates(&rates, &claims);

        assert_grt(fees[&indexer('a')], GRT_PER_28D);
        assert_grt(fees[&indexer('b')], 1.5 * GRT_PER_28D);
        assert_eq!(
            priced,
            PricedAgreements {
                base_rate_only: 2,
                held_to_cap: 1,
                ..Default::default()
            }
        );
    }

    #[test]
    fn test_sum_fee_rates_holds_each_rate_to_its_cap() {
        let rates = vec![
            fee_rate(indexer('a'), deployment(1), 1e18, 1e15, 3e18),
            fee_rate(indexer('a'), deployment(2), 1e18, 1e15, 3e18),
            fee_rate(indexer('b'), deployment(1), 1e18, 1e15, 3e18),
        ];
        let claims = claims(&[
            (indexer('a'), deployment(1), 1_000_000, 100),
            (indexer('c'), deployment(2), 1_000_000, 100),
            (indexer('b'), deployment(1), 1000, 100),
        ]);

        let (fees, priced) = sum_fee_rates(&rates, &claims);

        // Indexer a's own and borrowed claims would each come to 1,001e18 wei per second.
        assert_grt(fees[&indexer('a')], 6.0 * GRT_PER_28D);
        assert_grt(fees[&indexer('b')], 2.0 * GRT_PER_28D);
        assert_eq!(
            priced,
            PricedAgreements {
                own_claim: 2,
                borrowed_claim: 1,
                base_rate_only: 0,
                held_to_cap: 2,
                zero_cap: 0,
            }
        );
    }

    #[test]
    fn test_sum_fee_rates_counts_an_agreement_with_a_cap_of_0_as_0() {
        let rates = vec![
            fee_rate(indexer('a'), deployment(1), 1e18, 1e15, 0.0),
            fee_rate(indexer('a'), deployment(2), 1e18, 1e15, 0.0),
            fee_rate(indexer('b'), deployment(1), 1e18, 1e15, 1e19),
        ];
        let claims = claims(&[(indexer('a'), deployment(1), 1000, 100)]);

        let (fees, priced) = sum_fee_rates(&rates, &claims);

        assert_eq!(fees[&indexer('a')], 0.0);
        assert_grt(fees[&indexer('b')], 2.0 * GRT_PER_28D);
        assert_eq!(
            priced,
            PricedAgreements {
                own_claim: 1,
                borrowed_claim: 1,
                base_rate_only: 1,
                held_to_cap: 2,
                zero_cap: 2,
            }
        );
    }

    #[test]
    fn test_sum_fee_rates_empty() {
        let (fees, priced) = sum_fee_rates(&[], &Claims::default());
        assert!(fees.is_empty());
        assert_eq!(priced, PricedAgreements::default());
    }

    /// A registry holding the 5 lists that keep indexers from a new offer, recording the lookbacks
    /// it is read with.
    #[derive(Default)]
    struct ExclusionLists {
        declined: HashMap<DeploymentId, Vec<IndexerId>>,
        denylist: Vec<IndexerId>,
        withheld: WithheldIndexers,
        untrusting: Vec<IndexerId>,
        busy: Vec<IndexerId>,
        lookbacks: std::sync::Mutex<Vec<i32>>,
    }

    #[async_trait::async_trait]
    impl crate::registry::StubAgreementRegistry for ExclusionLists {
        async fn get_declined_indexers_by_deployment(
            &self,
            default_lookback_days: i32,
            price_lookback_days: i32,
            transient_lookback_minutes: i32,
            uncertain_lookback_days: i32,
        ) -> crate::registry::Result<HashMap<DeploymentId, Vec<IndexerId>>> {
            self.lookbacks.lock().unwrap().extend([
                default_lookback_days,
                price_lookback_days,
                transient_lookback_minutes,
                uncertain_lookback_days,
            ]);
            Ok(self.declined.clone())
        }
        async fn get_indexers_to_withhold_offers_from(
            &self,
            test_interval_minutes: i32,
        ) -> crate::registry::Result<WithheldIndexers> {
            self.lookbacks.lock().unwrap().push(test_interval_minutes);
            Ok(self.withheld.clone())
        }
        async fn get_indexers_benched_for_not_trusting_dipper(
            &self,
        ) -> crate::registry::Result<Vec<IndexerId>> {
            Ok(self.untrusting.clone())
        }
        async fn get_indexers_benched_for_being_busy(
            &self,
        ) -> crate::registry::Result<Vec<IndexerId>> {
            Ok(self.busy.clone())
        }
    }

    #[async_trait::async_trait]
    impl IndexerDenylistRegistry for ExclusionLists {
        async fn get_indexer_denylist(&self) -> crate::registry::Result<Vec<IndexerId>> {
            Ok(self.denylist.clone())
        }
    }

    /// Holding back on a deployment adds the withheld and benched indexers to its declined list
    /// after those who declined it, each once and none denylisted, and leaves other deployments
    /// as they were.
    #[tokio::test]
    async fn offer_exclusions_hold_back_the_withheld_and_benched_on_a_deployment() {
        let (here, other, unseen) = (deployment(1), deployment(2), deployment(3));
        let registry = ExclusionLists {
            declined: HashMap::from([(here, vec![indexer('d')]), (other, vec![indexer('e')])]),
            denylist: vec![indexer('f')],
            withheld: WithheldIndexers {
                indexers: vec![indexer('a'), indexer('f')],
                offered: 10,
            },
            untrusting: vec![indexer('b'), indexer('f')],
            busy: vec![indexer('c'), indexer('a')],
            ..ExclusionLists::default()
        };
        let conf = IndexingAgreementConfig {
            declined_indexer_lookback_days: 1,
            price_rejection_lookback_days: 2,
            transient_rejection_lookback_minutes: 3,
            uncertain_rejection_lookback_days: 4,
            non_accepting_test_interval_minutes: 5,
            ..IndexingAgreementConfig::for_tests()
        };

        let mut exclusions = OfferExclusions::load(&registry, &conf, &Untimed)
            .await
            .expect("the lists are read");
        exclusions.hold_back_on(here);
        exclusions.hold_back_on(here);
        exclusions.hold_back_on(unseen);

        assert_eq!(*registry.lookbacks.lock().unwrap(), [1, 2, 3, 4, 5]);
        let held_back = [indexer('a'), indexer('b'), indexer('c')];
        assert_eq!(
            exclusions.declined()[&here],
            [&[indexer('d')][..], &held_back].concat()
        );
        assert_eq!(exclusions.declined()[&unseen], held_back);
        assert_eq!(exclusions.declined()[&other], [indexer('e')]);
        assert_eq!(exclusions.denylist(), [indexer('f')]);
    }

    /// A registry holding nothing but agreement fee rates.
    struct FeeRatesOnly(Vec<AgreementFeeRate>);

    #[async_trait::async_trait]
    impl crate::registry::StubAgreementRegistry for FeeRatesOnly {
        async fn get_indexing_agreements_by_deployment_id(
            &self,
            _deployment_id: &DeploymentId,
        ) -> crate::registry::Result<Vec<IndexingAgreement>> {
            Ok(Vec::new())
        }
        async fn get_pending_agreement_indexers_by_deployment(
            &self,
            _indexer_ids: &[IndexerId],
        ) -> crate::registry::Result<HashMap<DeploymentId, Vec<IndexerId>>> {
            Ok(HashMap::new())
        }
        async fn get_declined_indexers_by_deployment(
            &self,
            _default_lookback_days: i32,
            _price_lookback_days: i32,
            _transient_lookback_minutes: i32,
            _uncertain_lookback_days: i32,
        ) -> crate::registry::Result<HashMap<DeploymentId, Vec<IndexerId>>> {
            Ok(HashMap::new())
        }
        async fn get_unresponsive_indexers(
            &self,
            _lookback_days: i32,
            _chain_id: ChainId,
        ) -> crate::registry::Result<Vec<IndexerId>> {
            Ok(Vec::new())
        }
        async fn get_agreement_fee_rates(&self) -> crate::registry::Result<Vec<AgreementFeeRate>> {
            Ok(self.0.clone())
        }
        async fn get_indexers_benched_for_not_trusting_dipper(
            &self,
        ) -> crate::registry::Result<Vec<IndexerId>> {
            Ok(Vec::new())
        }
        async fn get_indexers_benched_for_being_busy(
            &self,
        ) -> crate::registry::Result<Vec<IndexerId>> {
            Ok(Vec::new())
        }
    }

    #[async_trait::async_trait]
    impl IndexerDenylistRegistry for FeeRatesOnly {
        async fn get_indexer_denylist(&self) -> crate::registry::Result<Vec<IndexerId>> {
            Ok(Vec::new())
        }
    }

    /// The context gathered for `deployment_id` while the cache holds `entries`, as in [`claims`],
    /// with indexer a holding an agreement there.
    async fn gathered(
        deployment_id: DeploymentId,
        entries: &[(IndexerId, DeploymentId, u64, u64)],
    ) -> SelectionContext {
        let registry = FeeRatesOnly(vec![fee_rate(
            indexer('a'),
            deployment_id,
            1e18,
            1e15,
            1e19,
        )]);
        let cache = crate::network::service::entity_count_cache::new_cache();
        *cache.write().await = claims(entries);
        let (context, _) = gather_selection_context(
            &registry,
            &deployment_id,
            &IndexingAgreementConfig::for_tests(),
            1,
            &cache,
        )
        .await
        .expect("context gathered");
        context
    }

    #[tokio::test]
    async fn the_context_carries_the_entities_of_the_newest_claim_on_the_deployment() {
        let context = gathered(
            deployment(1),
            &[
                (indexer('b'), deployment(1), 1000, 100),
                (indexer('c'), deployment(1), 3000, 200),
                (indexer('d'), deployment(2), 9000, 300),
            ],
        )
        .await;

        assert_eq!(context.latest_entity_count, Some(3000));
        // The fees read the same claims: 1e18 + 1e15 * 3,000 = 4e18 wei per second.
        assert_grt(
            context.optimistic_dips_fees[&indexer('a')],
            4.0 * GRT_PER_28D,
        );
    }

    #[tokio::test]
    async fn the_context_carries_no_entity_count_for_a_deployment_no_one_has_been_paid_on() {
        let context = gathered(deployment(1), &[(indexer('d'), deployment(2), 9000, 300)]).await;

        assert_eq!(context.latest_entity_count, None);
        assert_grt(context.optimistic_dips_fees[&indexer('a')], GRT_PER_28D);
    }
}
