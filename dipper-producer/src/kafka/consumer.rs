//! Kafka consumer for the subgraph indexing request events Studio produces.
//! Deliberately a thin fetch layer: rskafka has no consumer groups, so offset
//! tracking belongs to the caller (the dipper persists offsets in its own DB).

use std::{collections::BTreeMap, path::PathBuf, sync::Arc, time::Duration};

use rskafka::{
    client::{
        Client,
        partition::{OffsetAt, PartitionClient, UnknownTopicHandling},
    },
    record::RecordAndOffset,
};

use super::connection::{self, ConnectOptions, ConnectionError};

/// Kafka consumer configuration.
#[derive(Clone, serde::Deserialize)]
#[serde(deny_unknown_fields)]
pub struct KafkaConsumerConfig {
    /// Kafka broker addresses.
    pub brokers: Vec<String>,
    /// Kafka topic to consume. Deliberately has no default: a missing or misnamed topic fails
    /// every connect with [`ConsumerError::TopicNotFound`], which a default name could hide.
    pub topic: String,
    /// SASL authentication mechanism (e.g., "PLAIN", "SCRAM-SHA-256", "SCRAM-SHA-512").
    #[serde(default)]
    pub sasl_mechanism: Option<String>,
    /// SASL username.
    #[serde(default)]
    pub sasl_username: Option<String>,
    /// SASL password.
    #[serde(default)]
    pub sasl_password: Option<dipper_core::config::Hidden<String>>,
    /// Enable TLS encryption.
    #[serde(default)]
    pub tls_enabled: bool,
    /// Path to a PEM-encoded CA certificate file for TLS verification.
    #[serde(default)]
    pub tls_ca_cert_path: Option<PathBuf>,
    /// Log in over a connection without TLS (default: false). Anyone on the network between could
    /// then read what dipper sends and receives, a PLAIN password included, so turn it on only for
    /// a network you trust, such as a test one.
    #[serde(default)]
    pub allow_unencrypted_login: bool,
    /// Seconds allowed for the initial connect and topic discovery (default:
    /// 60). Load-bearing: the underlying client retries an unreachable broker
    /// forever, so without this bound `connect` would never return.
    #[serde(default = "default_connect_timeout_secs")]
    pub connect_timeout_secs: u64,
}

/// Why a consumer config can never connect, found without contacting a broker.
#[derive(Debug, thiserror::Error)]
pub enum ConsumerConfigError {
    /// No topic is named
    #[error("topic must not be empty")]
    EmptyTopic,

    /// Credentials are given with no mechanism to send them with
    #[error(
        "sasl_username or sasl_password is set without sasl_mechanism, so it would not be sent"
    )]
    SaslMechanismMissing,

    /// The SASL or TLS settings are ones a connect refuses
    #[error(transparent)]
    Connection(#[from] ConnectionError),
}

impl KafkaConsumerConfig {
    /// Checks the settings that can be judged without a broker. A connect refuses the same
    /// ones, but only once the consumer runs, where the refusal is retried like an outage.
    pub fn validate(&self) -> Result<(), ConsumerConfigError> {
        if self.topic.trim().is_empty() {
            return Err(ConsumerConfigError::EmptyTopic);
        }
        // A connect only looks at the credentials once a mechanism is named, so without one
        // it would go ahead unauthenticated and be turned away by a broker that wants them.
        let credentials = self.sasl_username.is_some() || self.sasl_password.is_some();
        if self.sasl_mechanism.is_none() && credentials {
            return Err(ConsumerConfigError::SaslMechanismMissing);
        }
        connection::check_security(&self.connect_options())?;
        Ok(())
    }

    fn connect_options(&self) -> ConnectOptions<'_> {
        ConnectOptions {
            brokers: &self.brokers,
            sasl_mechanism: self.sasl_mechanism.as_deref(),
            sasl_username: self.sasl_username.as_deref(),
            sasl_password: self.sasl_password.as_ref().map(|p| p.as_str()),
            tls_enabled: self.tls_enabled,
            tls_ca_cert_path: self.tls_ca_cert_path.as_deref(),
            allow_unencrypted_login: self.allow_unencrypted_login,
        }
    }
}

/// Default number of seconds allowed for connect and topic discovery.
pub fn default_connect_timeout_secs() -> u64 {
    60
}

// Manual impl instead of derive: the service logs the whole config with Debug
// formatting at startup, so the SASL password must never reach the output.
impl std::fmt::Debug for KafkaConsumerConfig {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("KafkaConsumerConfig")
            .field("brokers", &self.brokers)
            .field("topic", &self.topic)
            .field("sasl_mechanism", &self.sasl_mechanism)
            .field("sasl_username", &self.sasl_username)
            .field(
                "sasl_password",
                &self.sasl_password.as_ref().map(|_| "<redacted>"),
            )
            .field("tls_enabled", &self.tls_enabled)
            .field("tls_ca_cert_path", &self.tls_ca_cert_path)
            .field("allow_unencrypted_login", &self.allow_unencrypted_login)
            .field("connect_timeout_secs", &self.connect_timeout_secs)
            .finish()
    }
}

/// Kafka consumer bound to a single topic, with a partition client per
/// discovered partition. Thread-safe; share across tasks via `Arc`.
pub struct KafkaConsumer {
    client: Client,
    topic: String,
    partition_clients: BTreeMap<i32, Arc<PartitionClient>>,
}

impl KafkaConsumer {
    /// Margin added on top of a fetch's `max_wait_ms` before the whole call is
    /// abandoned, covering broker round-trip and retry time.
    const FETCH_TIMEOUT_MARGIN: Duration = Duration::from_secs(30);

    /// Timeout for offset queries, which carry no server-side wait.
    const OFFSET_TIMEOUT: Duration = Duration::from_secs(30);

    /// Connects to the brokers and binds to the topic, taking its partitions from broker
    /// metadata; a topic the credentials cannot see is an error. Bounded by
    /// `connect_timeout_secs`, since the client would otherwise retry a dead broker forever.
    pub async fn connect(config: &KafkaConsumerConfig) -> Result<Self, ConsumerError> {
        tokio::time::timeout(
            Duration::from_secs(config.connect_timeout_secs),
            Self::connect_inner(config),
        )
        .await
        .map_err(|_| ConsumerError::Timeout)?
    }

    async fn connect_inner(config: &KafkaConsumerConfig) -> Result<Self, ConsumerError> {
        let client = connection::connect(config.connect_options()).await?;

        let partitions = discover_partitions(&client, &config.topic).await?;

        let mut partition_clients = BTreeMap::new();
        for partition in partitions {
            let partition_client = client
                .partition_client(&config.topic, partition, UnknownTopicHandling::Error)
                .await
                .map_err(ConsumerError::PartitionClient)?;
            partition_clients.insert(partition, Arc::new(partition_client));
        }

        Ok(Self {
            client,
            topic: config.topic.clone(),
            partition_clients,
        })
    }

    /// The topic this consumer is bound to.
    pub fn topic(&self) -> &str {
        &self.topic
    }

    /// The partition ids discovered for the topic, in ascending order.
    pub fn partitions(&self) -> Vec<i32> {
        self.partition_clients.keys().copied().collect()
    }

    /// Re-reads broker metadata and returns the topic's current partition
    /// count, so callers can notice a topic growing partitions after connect
    /// (this consumer keeps serving only the set discovered at connect).
    pub async fn current_partition_count(&self) -> Result<usize, ConsumerError> {
        tokio::time::timeout(
            Self::OFFSET_TIMEOUT,
            discover_partitions(&self.client, &self.topic),
        )
        .await
        .map_err(|_| ConsumerError::Timeout)?
        .map(|partitions| partitions.len())
    }

    /// Fetches records from one partition starting at `offset`, waiting up to
    /// `max_wait_ms` for data to arrive. Returns the records (with their
    /// offsets) and the partition's current high watermark.
    pub async fn fetch(
        &self,
        partition: i32,
        offset: i64,
        max_bytes: i32,
        max_wait_ms: i32,
    ) -> Result<(Vec<RecordAndOffset>, i64), ConsumerError> {
        let partition_client = self.partition_client(partition)?;
        // A negative wait means no wait.
        let max_wait = Duration::from_millis(u64::try_from(max_wait_ms).unwrap_or(0));
        let timeout = max_wait + Self::FETCH_TIMEOUT_MARGIN;

        // rskafka encodes the range's exclusive end minus 1 as the wire-level
        // max_bytes, so widen by 1 to request the full `max_bytes` budget.
        tokio::time::timeout(
            timeout,
            partition_client.fetch_records(offset, 1..max_bytes.saturating_add(1), max_wait_ms),
        )
        .await
        .map_err(|_| ConsumerError::Timeout)?
        .map_err(ConsumerError::Fetch)
    }

    /// Queries one partition's earliest or latest offset.
    pub async fn offset(&self, partition: i32, at: OffsetAt) -> Result<i64, ConsumerError> {
        let partition_client = self.partition_client(partition)?;

        tokio::time::timeout(Self::OFFSET_TIMEOUT, partition_client.get_offset(at))
            .await
            .map_err(|_| ConsumerError::Timeout)?
            .map_err(ConsumerError::Offset)
    }

    fn partition_client(&self, partition: i32) -> Result<&Arc<PartitionClient>, ConsumerError> {
        self.partition_clients
            .get(&partition)
            .ok_or(ConsumerError::UnknownPartition {
                partition,
                topic: self.topic.clone(),
            })
    }
}

/// Lists the topic's partitions from broker metadata; a topic the broker does
/// not report (missing, or invisible to the credentials) is an error.
async fn discover_partitions(
    client: &Client,
    topic: &str,
) -> Result<std::collections::BTreeSet<i32>, ConsumerError> {
    let topics = client
        .list_topics()
        .await
        .map_err(ConsumerError::Metadata)?;
    topics
        .into_iter()
        .find(|t| t.name == topic)
        .map(|t| t.partitions)
        .ok_or_else(|| ConsumerError::TopicNotFound {
            topic: topic.to_string(),
        })
}

/// Errors that can occur when working with the Kafka consumer.
#[derive(Debug, thiserror::Error)]
pub enum ConsumerError {
    /// Failed to establish the broker connection (SASL, TLS, or bootstrap)
    #[error(transparent)]
    Connection(#[from] ConnectionError),

    /// Failed to list topics from the broker
    #[error("failed to list topics from the broker")]
    Metadata(#[source] rskafka::client::error::Error),

    /// The configured topic does not exist (or is not visible to the credentials)
    #[error("topic '{topic}' does not exist on the broker or is not visible to the credentials")]
    TopicNotFound { topic: String },

    /// The brokers list the topic with no partitions, so there is nothing to read from yet
    #[error("topic '{topic}' has no partitions on the broker yet")]
    NoPartitions { topic: String },

    /// Failed to get partition client
    #[error("failed to get partition client")]
    PartitionClient(#[source] rskafka::client::error::Error),

    /// The requested partition is not part of the bound topic
    #[error("partition {partition} is not part of topic '{topic}'")]
    UnknownPartition { partition: i32, topic: String },

    /// Failed to fetch records from Kafka
    #[error("failed to fetch records from Kafka")]
    Fetch(#[source] rskafka::client::error::Error),

    /// Failed to query a partition offset
    #[error("failed to query partition offset")]
    Offset(#[source] rskafka::client::error::Error),

    /// Kafka operation timed out
    #[error("Kafka operation timed out")]
    Timeout,
}

impl super::reconnect::CallError for ConsumerError {
    fn is_unreachable(&self) -> bool {
        ConsumerError::is_unreachable(self)
    }

    /// A partition the client didn't learn when it connected, such as one the topic gained or one
    /// missing from a cluster that was still starting up, stays unknown until a new client.
    fn needs_new_client(&self) -> bool {
        matches!(self, ConsumerError::UnknownPartition { .. })
    }
}

impl ConsumerError {
    /// Whether a call failed to reach the brokers, so a new client might succeed where this one
    /// can't.
    pub fn is_unreachable(&self) -> bool {
        match self {
            Self::Timeout => true,
            Self::Metadata(e) | Self::Fetch(e) | Self::Offset(e) => connection::is_unreachable(e),
            _ => false,
        }
    }

    /// Whether this is the broker refusing a fetch offset outside its retained
    /// range. Callers recover by re-anchoring to the earliest available offset
    /// (records below it were deleted by retention).
    pub fn is_offset_out_of_range(&self) -> bool {
        matches!(
            self,
            Self::Fetch(rskafka::client::error::Error::ServerError {
                protocol_error: rskafka::client::error::ProtocolError::OffsetOutOfRange,
                ..
            })
        )
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::kafka::CallError;

    /// A config for 1 local broker and topic `t`, with `settings` laid over it.
    fn config(settings: serde_json::Value) -> KafkaConsumerConfig {
        let mut config = serde_json::json!({ "brokers": ["localhost:9092"], "topic": "t" });
        for (name, value) in settings.as_object().expect("settings are an object") {
            config[name] = value.clone();
        }
        serde_json::from_value(config).expect("a config that parses")
    }

    #[test]
    fn a_config_that_can_connect_passes() {
        let plain = config(serde_json::json!({}));
        let secured = config(serde_json::json!({
            "sasl_mechanism": "scram-sha-256",
            "sasl_username": "dipper",
            "sasl_password": "secret",
            "tls_enabled": true,
        }));

        assert!(plain.validate().is_ok());
        assert!(secured.validate().is_ok());
    }

    #[test]
    fn a_sasl_setting_no_connect_would_accept_is_refused() {
        let unknown = config(serde_json::json!({ "sasl_mechanism": "SCRAM" }));
        let no_password = config(serde_json::json!({
            "sasl_mechanism": "PLAIN",
            "sasl_username": "dipper",
        }));
        let no_username = config(serde_json::json!({
            "sasl_mechanism": "PLAIN",
            "sasl_password": "secret",
        }));
        let no_mechanism = config(serde_json::json!({
            "sasl_username": "dipper",
            "sasl_password": "secret",
        }));

        assert!(matches!(
            unknown.validate(),
            Err(ConsumerConfigError::Connection(
                ConnectionError::UnsupportedSaslMechanism(mechanism)
            )) if mechanism == "SCRAM"
        ));
        assert!(matches!(
            no_password.validate(),
            Err(ConsumerConfigError::Connection(
                ConnectionError::MissingSaslPassword
            ))
        ));
        assert!(matches!(
            no_username.validate(),
            Err(ConsumerConfigError::Connection(
                ConnectionError::MissingSaslUsername
            ))
        ));
        assert!(matches!(
            no_mechanism.validate(),
            Err(ConsumerConfigError::SaslMechanismMissing)
        ));
    }

    /// Without TLS, whoever answers at the broker's address gets the login.
    #[test]
    fn a_login_without_tls_is_refused_unless_allowed() {
        let login = |allowed: bool| {
            config(serde_json::json!({
                "sasl_mechanism": "PLAIN",
                "sasl_username": "dipper",
                "sasl_password": "secret",
                "allow_unencrypted_login": allowed,
            }))
        };

        assert!(matches!(
            login(false).validate(),
            Err(ConsumerConfigError::Connection(
                ConnectionError::UnencryptedLogin
            ))
        ));
        assert!(login(true).validate().is_ok());
    }

    #[test]
    fn a_ca_file_that_cannot_be_read_is_refused_when_tls_is_on() {
        let missing = "/no/such/folder/ca.pem";
        let with_tls = config(serde_json::json!({
            "tls_enabled": true,
            "tls_ca_cert_path": missing,
        }));
        let without_tls = config(serde_json::json!({ "tls_ca_cert_path": missing }));

        assert!(matches!(
            with_tls.validate(),
            Err(ConsumerConfigError::Connection(
                ConnectionError::TlsCaCert { .. }
            ))
        ));
        assert!(
            without_tls.validate().is_ok(),
            "a connect without TLS never opens the file"
        );
    }

    #[test]
    fn an_empty_topic_is_refused() {
        for topic in ["", "  "] {
            let config = config(serde_json::json!({ "topic": topic }));

            assert!(
                matches!(config.validate(), Err(ConsumerConfigError::EmptyTopic)),
                "topic {topic:?}"
            );
        }
    }

    #[test]
    fn only_failures_to_reach_the_brokers_count_as_unreachable() {
        use rskafka::client::error::{
            Error as Rskafka, ProtocolError, RequestContext, RequestError,
        };
        let reset = || std::io::Error::from(std::io::ErrorKind::ConnectionReset);
        assert!(ConsumerError::Timeout.is_unreachable());
        assert!(ConsumerError::Fetch(Rskafka::Request(RequestError::IO(reset()))).is_unreachable());
        assert!(ConsumerError::Offset(Rskafka::Timeout).is_unreachable());

        let out_of_range = ConsumerError::Fetch(Rskafka::ServerError {
            protocol_error: ProtocolError::OffsetOutOfRange,
            error_message: None,
            request: RequestContext::Topic("test".to_string()),
            response: None,
            is_virtual: false,
        });
        assert!(!out_of_range.is_unreachable(), "the broker answered");
        assert!(
            !ConsumerError::Fetch(Rskafka::InvalidResponse("bad".to_string())).is_unreachable()
        );
        let unknown = ConsumerError::UnknownPartition {
            partition: 9,
            topic: "test".to_string(),
        };
        assert!(!unknown.is_unreachable());
        assert!(
            unknown.needs_new_client(),
            "only a new client learns the partition"
        );
        assert!(!out_of_range.needs_new_client());
    }

    #[test]
    fn config_deserializes_with_topic_and_defaults() {
        let json = r#"{
            "brokers": ["localhost:9092"],
            "topic": "studio.subgraph.indexing.requests"
        }"#;

        let config: KafkaConsumerConfig = serde_json::from_str(json).expect("valid config");
        assert_eq!(config.brokers, vec!["localhost:9092".to_string()]);
        assert_eq!(config.topic, "studio.subgraph.indexing.requests");
        assert_eq!(config.sasl_mechanism, None);
        assert_eq!(config.sasl_username, None);
        assert!(config.sasl_password.is_none());
        assert!(!config.tls_enabled);
        assert_eq!(config.tls_ca_cert_path, None);
        assert_eq!(config.connect_timeout_secs, 60);
    }

    #[tokio::test]
    async fn connect_gives_up_after_the_configured_timeout() {
        // Port 1 refuses connections, which the underlying client retries
        // forever; the configured bound must turn that into an error.
        let config = KafkaConsumerConfig {
            brokers: vec!["127.0.0.1:1".to_string()],
            topic: "test".to_string(),
            sasl_mechanism: None,
            sasl_username: None,
            sasl_password: None,
            tls_enabled: false,
            tls_ca_cert_path: None,
            allow_unencrypted_login: false,
            connect_timeout_secs: 1,
        };
        let started = std::time::Instant::now();
        let result = KafkaConsumer::connect(&config).await;
        assert!(
            matches!(result, Err(ConsumerError::Timeout)),
            "expected a timeout, got {:?}",
            result.err()
        );
        assert!(
            started.elapsed() < Duration::from_secs(30),
            "connect must give up promptly"
        );
    }

    #[tokio::test]
    async fn connect_rejects_an_empty_brokers_list() {
        let config = KafkaConsumerConfig {
            brokers: Vec::new(),
            topic: "test".to_string(),
            sasl_mechanism: None,
            sasl_username: None,
            sasl_password: None,
            tls_enabled: false,
            tls_ca_cert_path: None,
            allow_unencrypted_login: false,
            connect_timeout_secs: 60,
        };
        assert!(matches!(
            KafkaConsumer::connect(&config).await,
            Err(ConsumerError::Connection(
                super::super::connection::ConnectionError::MissingBrokers
            ))
        ));
    }

    #[test]
    fn config_without_topic_is_rejected() {
        // No default topic on purpose: a missing name must fail configuration
        // loading, not silently consume from nowhere.
        let json = r#"{ "brokers": ["localhost:9092"] }"#;

        let err = serde_json::from_str::<KafkaConsumerConfig>(json).unwrap_err();
        assert!(
            err.to_string().contains("topic"),
            "error should name the missing field: {err}"
        );
    }

    #[test]
    fn config_with_unknown_fields_is_rejected() {
        let json = r#"{
            "brokers": ["localhost:9092"],
            "topic": "t",
            "partitions": 16
        }"#;

        let err = serde_json::from_str::<KafkaConsumerConfig>(json).unwrap_err();
        assert!(
            err.to_string().contains("partitions"),
            "error should name the unknown field: {err}"
        );
    }

    #[test]
    fn debug_output_redacts_the_sasl_password() {
        let config = KafkaConsumerConfig {
            brokers: vec!["localhost:9092".to_string()],
            topic: "test".to_string(),
            sasl_mechanism: Some("PLAIN".to_string()),
            sasl_username: Some("user".to_string()),
            sasl_password: Some(dipper_core::config::Hidden("hunter2".to_string())),
            tls_enabled: false,
            tls_ca_cert_path: None,
            allow_unencrypted_login: false,
            connect_timeout_secs: 60,
        };
        let rendered = format!("{config:?}");
        assert!(
            !rendered.contains("hunter2"),
            "debug output must not contain the password: {rendered}"
        );
        assert!(
            rendered.contains("<redacted>"),
            "debug output should mark the password as redacted: {rendered}"
        );
    }
}
