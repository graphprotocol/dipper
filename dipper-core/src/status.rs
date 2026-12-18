//! The name each agreement and request status is shown by, in logs and in the admin API's JSON.
//! Every crate that shows a status takes its name from here, so the crates can't name it apart.

/// The names of an indexing agreement's statuses.
pub mod agreement {
    pub const CREATED: &str = "CREATED";
    pub const UNRESPONSIVE: &str = "UNRESPONSIVE";
    pub const CANCELED_BY_REQUESTER: &str = "CANCELED_BY_REQUESTER";
    pub const CANCELED_BY_INDEXER: &str = "CANCELED_BY_INDEXER";
    pub const EXPIRED: &str = "EXPIRED";
    pub const ACCEPTED_ON_CHAIN: &str = "ACCEPTED_ON_CHAIN";
    pub const REJECTED: &str = "REJECTED";
    pub const ABANDONED_BY_INDEXER: &str = "ABANDONED_BY_INDEXER";
    pub const CANCELLING: &str = "CANCELLING";
    /// A status this release doesn't know.
    pub const UNKNOWN: &str = "UNKNOWN";
}

/// The names of an indexing request's statuses.
pub mod request {
    pub const OPEN: &str = "OPEN";
    pub const CANCELED: &str = "CANCELED";
    /// A status this release doesn't know.
    pub const UNKNOWN: &str = "UNKNOWN";
}
