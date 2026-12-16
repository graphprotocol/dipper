//! # Indexing request
//!
//! Indexing Requests are initiated by the customer and are used to request indexing services
//! from indexers. The DIPs Gateway service (Dipper) is responsible for finding appropriate
//! indexers to fulfill the request.

use std::convert::Infallible;

use dipper_core::{ids::IndexingRequestId, status::request as name};
use thegraph_core::{
    DeploymentId,
    alloy::primitives::{Address, ChainId},
};
use time::OffsetDateTime;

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
    pub num_candidates: i32,
}

impl IndexingRequest {
    /// Create a new [`IndexingRequest`].
    ///
    /// The request is created with the status [`Status::Open`],
    /// the creation and update times are set to the current time.
    pub fn new(
        requested_by: Address,
        deployment_id: DeploymentId,
        deployment_chain_id: ChainId,
        num_candidates: i32,
    ) -> Self {
        Self {
            id: IndexingRequestId::new(),
            created_at: OffsetDateTime::now_utc(),
            updated_at: OffsetDateTime::now_utc(),
            status: Default::default(),
            requested_by,
            deployment_id,
            deployment_chain_id,
            num_candidates,
        }
    }

    /// Mark the [`IndexingRequest`] as [`Status::Canceled`].
    pub fn mark_as_canceled(&mut self) {
        self.status = Status::Canceled;
        self.updated_at = OffsetDateTime::now_utc();
    }
}

/// The status of the [`IndexingRequest`].
#[derive(
    Debug,
    Clone,
    Copy,
    Eq,
    PartialEq,
    Ord,
    PartialOrd,
    Hash,
    Default,
    num_derive::FromPrimitive,
    num_derive::ToPrimitive,
)]
#[repr(i32)]
pub enum Status {
    /// The indexing request was registered.
    ///
    /// There are no active agreements associated with the request, as no indexers have accepted
    /// the request yet. This is the initial state when the request is created.
    ///
    /// This is an intermediate state when all agreements associated with the request are cancelled
    /// or expired.
    #[default]
    Open = 0,

    /// The indexing request was cancelled by the customer.
    ///
    /// Any associated agreements MUST be marked as `CANCELLED`.
    ///
    /// This is a terminal state.
    Canceled = 1,

    /// The indexing request is in an unknown state.
    Unknown = i32::MAX,
}

impl std::fmt::Display for Status {
    fn fmt(&self, f: &mut std::fmt::Formatter) -> std::fmt::Result {
        let status = match self {
            Status::Open => name::OPEN,
            Status::Canceled => name::CANCELED,
            Status::Unknown => name::UNKNOWN,
        };
        f.write_str(status)
    }
}

impl std::str::FromStr for Status {
    type Err = Infallible;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        let status = match s {
            name::OPEN => Status::Open,
            name::CANCELED => Status::Canceled,
            _ => Status::Unknown,
        };
        Ok(status)
    }
}

/// What `set_indexing_target_candidates` actually did to the row.
#[derive(Debug, Clone)]
pub enum SetTargetOutcome {
    /// No Open row existed for the key; a new row was inserted.
    Inserted { id: IndexingRequestId },

    /// An Open row existed; its `num_candidates` was changed to the new
    /// non-zero value.
    Updated {
        id: IndexingRequestId,
        new_num_candidates: i32,
    },

    /// An Open row existed with the same `num_candidates` as requested.
    NoOp { id: IndexingRequestId },

    /// `num_candidates = 0` was requested for an existing Open row;
    /// the row was flipped to Canceled.
    Canceled { id: IndexingRequestId },

    /// `num_candidates = 0` was requested for a key with no Open row.
    NoOpAlreadyEmpty,
}

#[cfg(test)]
mod tests {
    use super::Status;

    /// The database stores each status as its number, and logs and the admin API show its name.
    #[test]
    fn each_status_keeps_its_stored_number_and_name() {
        let statuses = [
            (Status::Open, 0, "OPEN"),
            (Status::Canceled, 1, "CANCELED"),
            (Status::Unknown, i32::MAX, "UNKNOWN"),
        ];

        for (status, stored, name) in statuses {
            assert_eq!(status as i32, stored, "{status:?}");
            assert_eq!(status.to_string(), name, "{status:?}");
            assert_eq!(name.parse(), Ok(status), "{status:?}");
        }
        assert_eq!(
            "open".parse(),
            Ok(Status::Unknown),
            "names are read as written"
        );
    }
}
