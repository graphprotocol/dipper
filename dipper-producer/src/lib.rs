pub mod events;
pub mod kafka;
pub mod proto;

// Re-exported so consumers of the generated types decode without pinning
// their own copy of prost.
pub use prost;

/// The counter of agreement-event sends to Kafka, by `outcome` (ok, unreachable, error).
pub const METRIC_KAFKA_SENDS: &str = "dipper_kafka_sends_total";

/// The counter of diagnostic agreement events dropped before sending, by `reason` (queue_full,
/// queue_closed, or shutdown). Shutdown drops happen after /metrics stops serving, so the warning
/// logs are their record.
pub const METRIC_KAFKA_EVENTS_DROPPED: &str = "dipper_kafka_events_dropped_total";
