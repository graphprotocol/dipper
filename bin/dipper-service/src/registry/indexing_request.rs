//! # Indexing request
//!
//! Indexing Requests are initiated by the customer and are used to request indexing services
//! from indexers. The DIPs Gateway service (Dipper) is responsible for finding appropriate
//! indexers to fulfill the request.

use async_trait::async_trait;
use dipper_core::ids::IndexingRequestId;
use thegraph_core::{
    DeploymentId,
    alloy::primitives::{Address, ChainId},
};
use time::OffsetDateTime;

use super::result::Result as RegistryResult;

/// The Indexing Request registry trait.
///
/// This is a subset of the [`Registry`](dipper_pgregistry::result::Registry) trait that is specific to
/// indexing requests.
#[async_trait]
pub trait IndexingRequestRegistry {
    /// Idempotent upsert keyed on `(requested_by, deployment_id, deployment_chain_id)`.
    ///
    /// Returns a [`SetTargetOutcome`] describing what changed so the caller can
    /// dispatch the right follow-up worker job.
    async fn set_indexing_target_candidates(
        &self,
        requested_by: Address,
        deployment_id: DeploymentId,
        deployment_chain_id: ChainId,
        num_candidates: usize,
    ) -> RegistryResult<SetTargetOutcome>;

    /// Get a page of indexing requests in the order they were created: up to `limit` of those
    /// that come after `after`, and only those in `status` when one is given.
    async fn get_indexing_requests_page(
        &self,
        after: Option<IndexingRequestId>,
        status: Option<Status>,
        limit: u32,
    ) -> RegistryResult<RequestsPage>;

    /// Get the indexing request by ID.
    async fn get_indexing_request_by_id(
        &self,
        id: &IndexingRequestId,
    ) -> RegistryResult<Option<IndexingRequest>>;

    /// Get all indexing requests by Deployment ID.
    async fn get_indexing_requests_by_deployment_id(
        &self,
        deployment_id: &DeploymentId,
    ) -> RegistryResult<Vec<IndexingRequest>>;

    /// Get open indexing requests eligible for reassessment.
    ///
    /// Returns `OPEN` requests created at least `min_age_seconds` ago, least recently changed
    /// first (a target or status change; reassessing doesn't count). If `batch_size` is greater
    /// than 0, limits the number of results; otherwise returns them all.
    async fn get_open_indexing_requests_for_reassessment(
        &self,
        min_age_seconds: i64,
        batch_size: i64,
    ) -> RegistryResult<Vec<IndexingRequest>>;

    /// Open requests still short of indexers on a deployment where dipper finished cancelling an
    /// agreement within the last `since_seconds`, whose freed indexer could now fill them.
    async fn get_short_requests_on_deployments_with_ended_agreements(
        &self,
        since_seconds: i64,
        batch_size: i64,
    ) -> RegistryResult<Vec<IndexingRequest>>;

    /// Open requests whose last reassessment left them short of indexers, whatever their age,
    /// least recently changed first, at most `batch_size` (all when it is 0 or less).
    async fn get_short_open_indexing_requests(
        &self,
        batch_size: i64,
    ) -> RegistryResult<Vec<IndexingRequest>>;

    /// Atomically set the request's coverage-shortfall latch, returning whether
    /// the value actually changed (a single guarded UPDATE, so the transition is
    /// race-free).
    ///
    /// Drives the `n_indexers_unavailable` signal: reassessment fires it once on
    /// the transition INTO shortfall (`Ok(true)` with `active == true`) and clears
    /// the latch on recovery (`Ok(true)` with `active == false`), rather than
    /// re-emitting on every recurring reassessment of a persistently short request.
    async fn set_indexing_request_shortfall_active(
        &self,
        id: &IndexingRequestId,
        active: bool,
    ) -> RegistryResult<bool>;
}

/// Keeps signed admin requests in the order they were signed, so one that someone recorded
/// can't be sent again to undo a later one.
#[async_trait]
pub trait RequestOrderRegistry {
    /// Record `signed_at` (seconds since the Unix epoch) as the newest signing time accepted for
    /// `(requested_by, deployment_id, deployment_chain_id)`. Returns `false`, recording nothing,
    /// when a request signed at or after it was already accepted for that key.
    async fn accept_request_signed_at(
        &self,
        requested_by: Address,
        deployment_id: DeploymentId,
        deployment_chain_id: ChainId,
        signed_at: u64,
    ) -> RegistryResult<bool>;
}

/// What `set_indexing_target_candidates` actually did.
///
/// The admin RPC handler inspects this to decide which worker job to queue
/// after the row mutation.
#[derive(Debug, Clone)]
pub enum SetTargetOutcome {
    /// No Open row existed for the key; a new row was inserted with the
    /// requested `num_candidates`. The caller should queue reassessment to
    /// drive the indexer set up from zero.
    Inserted { id: IndexingRequestId },

    /// An Open row already existed and its `num_candidates` was updated to a
    /// new non-zero value. The caller should queue reassessment to grow or
    /// shrink the indexer set to the new target.
    Updated {
        id: IndexingRequestId,
        new_num_candidates: usize,
    },

    /// An Open row existed with the same `num_candidates` as requested.
    /// Nothing to do; the caller should return the existing ID.
    NoOp { id: IndexingRequestId },

    /// `num_candidates = 0` was requested for an existing Open row. The row
    /// was flipped to Canceled. The caller should queue reassessment with
    /// `num_candidates = 0` so the shrink path cancels every agreement
    /// on-chain.
    Canceled { id: IndexingRequestId },

    /// `num_candidates = 0` was requested for a key with no Open row.
    /// The caller should warn and return `None` to the RPC client; there
    /// is nothing to cancel.
    NoOpAlreadyEmpty,
}

/// A page of indexing requests, and where the next page starts.
#[derive(Debug, Clone, Default)]
pub struct RequestsPage {
    /// The requests on this page, in the order they were created.
    pub requests: Vec<IndexingRequest>,
    /// The id to pass as `after` for the next page. `None` when this is the last page.
    pub next: Option<IndexingRequestId>,
}

/// Read a page of `limit` indexing requests with `read`, which is given how many rows to read
/// and returns them in id order.
///
/// It reads 1 row more than the page, to learn whether another page follows. Where the next page
/// starts is settled from the rows as read, before any is dropped for failing to convert, so a
/// row dipper can't read never ends a listing early.
pub(super) async fn read_page<F, Fut, E>(limit: u32, read: F) -> Result<RequestsPage, E>
where
    F: FnOnce(i64) -> Fut,
    Fut: Future<Output = Result<Vec<dipper_pgregistry::IndexingRequest>, E>>,
{
    let rows = read(i64::from(limit) + 1).await?;
    let (rows, next) = cut_page(rows, limit, |row| row.id);
    Ok(RequestsPage {
        requests: rows
            .into_iter()
            .map(IndexingRequest::try_from)
            .filter_map(super::filter_map_with_logging)
            .collect(),
        next,
    })
}

/// Cut rows that were read 1 past the page size down to the page, and give the id the next
/// page starts after when that extra row was there.
fn cut_page<T>(
    rows: Vec<T>,
    limit: u32,
    id: impl Fn(&T) -> IndexingRequestId,
) -> (Vec<T>, Option<IndexingRequestId>) {
    let limit = usize::try_from(limit).unwrap_or(usize::MAX);
    let mut rows = rows;
    if rows.len() <= limit {
        return (rows, None);
    }
    rows.truncate(limit);
    let next = rows.last().map(id);
    (rows, next)
}

/// An Indexing Request represents the request for indexing services initiated by the customer.
///
/// The [`IndexingRequest`] is as a Record Data Structure.
#[derive(Debug, Clone)]
pub struct IndexingRequest {
    /// The unique identifier of the request.
    pub id: IndexingRequestId,

    /// The indexing request registration time.
    pub created_at: OffsetDateTime,

    /// The indexing request update time.
    pub updated_at: OffsetDateTime,

    /// The status of the request.
    pub status: Status,

    /// The indexing request issuer.
    ///
    /// The requester is the Ethereum address of the customer that initiated the request.
    ///
    /// Any interaction with this entity must be signed by the requester's address associated
    /// private key.
    pub requested_by: Address,

    /// The Subgraph deployment ID.
    pub deployment_id: DeploymentId,

    /// The Subgraph deployment chain ID.
    pub deployment_chain_id: ChainId,

    /// The desired number of indexers for this request.
    pub num_candidates: usize,
}

/// The status of the [`IndexingRequest`].
#[derive(Debug, Clone, Copy, Eq, PartialEq, Ord, PartialOrd, Hash, Default)]
pub enum Status {
    /// The indexing request is the active target for its `(requester,
    /// deployment, chain)` key. The current `num_candidates` field on the
    /// row is the desired indexer count.
    ///
    /// Under the declarative model this is the only non-terminal state for
    /// an active assignment. Agreement churn (cancels, rejections, indexer
    /// abandonment) is absorbed by reassessment without flipping the request
    /// row back from any other state — once an `Open` row exists, it stays
    /// `Open` until a `num_candidates = 0` call retires it.
    #[default]
    Open,

    /// The indexing request was terminated by a `num_candidates = 0` call.
    /// All associated agreements MUST be cancelled. Terminal state.
    Canceled,
}

impl std::fmt::Display for Status {
    fn fmt(&self, f: &mut std::fmt::Formatter) -> std::fmt::Result {
        use dipper_core::status::request as name;
        let status = match self {
            Status::Open => name::OPEN,
            Status::Canceled => name::CANCELED,
        };
        f.write_str(status)
    }
}

impl TryFrom<dipper_pgregistry::IndexingRequest> for IndexingRequest {
    type Error = anyhow::Error;

    #[expect(
        clippy::cast_sign_loss,
        reason = "predates this lint; fix when next touched"
    )]
    fn try_from(value: dipper_pgregistry::IndexingRequest) -> Result<Self, Self::Error> {
        Ok(Self {
            id: value.id,
            created_at: value.created_at,
            updated_at: value.updated_at,
            status: value.status.try_into()?,
            requested_by: value.requested_by,
            deployment_id: value.deployment_id,
            deployment_chain_id: value.deployment_chain_id,
            num_candidates: value.num_candidates as usize,
        })
    }
}

impl From<Status> for dipper_pgregistry::IndexingRequestStatus {
    fn from(value: Status) -> Self {
        match value {
            Status::Open => dipper_pgregistry::IndexingRequestStatus::Open,
            Status::Canceled => dipper_pgregistry::IndexingRequestStatus::Canceled,
        }
    }
}

impl TryFrom<dipper_pgregistry::IndexingRequestStatus> for Status {
    type Error = anyhow::Error;

    fn try_from(value: dipper_pgregistry::IndexingRequestStatus) -> Result<Self, Self::Error> {
        match value {
            dipper_pgregistry::IndexingRequestStatus::Open => Ok(Status::Open),
            dipper_pgregistry::IndexingRequestStatus::Canceled => Ok(Status::Canceled),
            _ => Err(anyhow::anyhow!("invalid indexing request status")),
        }
    }
}

impl From<dipper_pgregistry::IndexingRequestSetTargetOutcome> for SetTargetOutcome {
    #[expect(
        clippy::cast_sign_loss,
        reason = "predates this lint; fix when next touched"
    )]
    fn from(value: dipper_pgregistry::IndexingRequestSetTargetOutcome) -> Self {
        use dipper_pgregistry::IndexingRequestSetTargetOutcome as Pg;
        match value {
            Pg::Inserted { id } => SetTargetOutcome::Inserted { id },
            Pg::Updated {
                id,
                new_num_candidates,
            } => SetTargetOutcome::Updated {
                id,
                new_num_candidates: new_num_candidates as usize,
            },
            Pg::NoOp { id } => SetTargetOutcome::NoOp { id },
            Pg::Canceled { id } => SetTargetOutcome::Canceled { id },
            Pg::NoOpAlreadyEmpty => SetTargetOutcome::NoOpAlreadyEmpty,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn each_status_is_shown_by_its_name() {
        assert_eq!(Status::Open.to_string(), "OPEN");
        assert_eq!(Status::Canceled.to_string(), "CANCELED");
    }

    /// `count` ids, in the order they were made.
    fn ids(count: usize) -> Vec<IndexingRequestId> {
        (0..count).map(|_| IndexingRequestId::new()).collect()
    }

    fn stored(
        status: dipper_pgregistry::IndexingRequestStatus,
    ) -> dipper_pgregistry::IndexingRequest {
        dipper_pgregistry::IndexingRequest {
            id: IndexingRequestId::new(),
            created_at: OffsetDateTime::UNIX_EPOCH,
            updated_at: OffsetDateTime::UNIX_EPOCH,
            status,
            requested_by: Address::ZERO,
            deployment_id: thegraph_core::deployment_id!(
                "QmUzRg2HHMpbgf6Q4VHKNDbtBEJnyp5JWCh2gUX9AV6jXv"
            ),
            deployment_chain_id: 1,
            num_candidates: 1,
        }
    }

    #[tokio::test]
    async fn a_page_is_read_1_row_past_its_size_and_a_row_that_fails_to_convert_does_not_end_it() {
        use dipper_pgregistry::IndexingRequestStatus::{Open, Unknown};
        // 4 stored requests. Dipper can't read the 2nd, which is in no status it knows.
        let table = [stored(Open), stored(Unknown), stored(Open), stored(Open)];
        let rows_read = std::cell::Cell::new(0);

        let page = read_page(2, |rows| {
            rows_read.set(rows);
            let rows = table.iter().take(3).cloned().collect();
            async move { Ok::<_, std::convert::Infallible>(rows) }
        })
        .await
        .unwrap();

        // 1 past the page of 2, or there would be no telling that more follow.
        assert_eq!(rows_read.get(), 3);
        // The unreadable request is left out of the page, yet the next page starts after it:
        // counting only the rows that converted would make this look like the last page.
        let ids: Vec<_> = page.requests.iter().map(|request| request.id).collect();
        assert_eq!(ids, [table[0].id]);
        assert_eq!(page.next, Some(table[1].id));
    }

    #[test]
    fn rows_that_fit_the_page_are_the_last_page() {
        for count in [0, 1, 3] {
            let rows = ids(count);

            let (page, next) = cut_page(rows.clone(), 3, |id| *id);

            assert_eq!(page, rows, "{count} rows");
            assert_eq!(next, None, "{count} rows");
        }
    }

    #[test]
    fn a_row_past_the_page_is_dropped_and_the_next_page_starts_after_the_last_row_kept() {
        let rows = ids(4);

        let (page, next) = cut_page(rows.clone(), 3, |id| *id);

        assert_eq!(page, rows[..3]);
        assert_eq!(next, Some(rows[2]));
    }
}
