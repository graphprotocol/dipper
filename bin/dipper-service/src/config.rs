//! Dipper service configuration

use std::{
    collections::{BTreeMap, BTreeSet},
    num::NonZeroUsize,
    path::PathBuf,
    sync::Arc,
    time::Duration,
};

use dipper_core::config::{Hidden, HiddenSecretKeyAsHexStr};
use dipper_producer::kafka::{KafkaConfig, KafkaConsumerConfig};
use serde_with::serde_as;
use thegraph_core::alloy::{
    primitives::{Address, ChainId, U256},
    signers::k256::SecretKey,
};
use url::Url;

mod secret_url;
pub use secret_url::SecretUrl;

use crate::price_ceilings::{
    BasePriceCeilings, Minimums, default_ceiling, default_fallback_ceiling,
};

/// How many indexers a request gets when it doesn't say. Despite the name, it is a default,
/// not a limit; [`MAX_NUM_CANDIDATES`] is the limit.
pub const DEFAULT_MAX_CANDIDATES: usize = 3;

/// The most indexers one indexing request may ask for. Each is paid separately, so this keeps a
/// mistyped count from becoming an agreement with every indexer IISA can find.
pub const MAX_NUM_CANDIDATES: usize = 100;

// A default above the limit would make every request that leaves the count out fail.
const _: () = assert!(DEFAULT_MAX_CANDIDATES <= MAX_NUM_CANDIDATES);

/// How an endpoint is named in logs and errors. Hosted RPC and gateway endpoints can carry their
/// API key in the path or the query, so naming one by host says which it was without the key.
pub fn endpoint_name(url: &Url) -> String {
    match (url.host_str(), url.port()) {
        (Some(host), Some(port)) => format!("{host}:{port}"),
        (Some(host), None) => host.to_string(),
        (None, _) => "unnamed endpoint".to_string(),
    }
}

/// How the database is named in logs: its host, port and name, leaving out any user, password or
/// query the URL carries.
pub fn database_name(url: &Url) -> String {
    format!("{}{}", endpoint_name(url), url.path())
}

fn debug_database(url: &Url, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
    f.write_str(&database_name(url))
}

fn debug_endpoint(url: &Url, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
    f.write_str(&endpoint_name(url))
}

fn debug_secret_endpoint(url: &SecretUrl, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
    debug_endpoint(url.expose(), f)
}

fn debug_optional_endpoint(
    url: &Option<SecretUrl>,
    f: &mut std::fmt::Formatter<'_>,
) -> std::fmt::Result {
    match url {
        Some(url) => debug_secret_endpoint(url, f),
        None => f.write_str("None"),
    }
}

/// Load the configuration from 1 or more JSON files, merged in the order given: an object in a
/// later file merges into the one before key by key, and anything else (a string, a number, a
/// list, `null`) replaces what was there. The merged result is then read as one configuration,
/// so an unknown field is refused wherever it came from. Each file holds 1 JSON value and nothing
/// after it, and a key given twice in 1 object of a file is refused, as it is with 1 file.
///
/// This keeps secrets out of the main file without dipper being told where they are: production
/// passes a `config.json` with no secrets, reviewable in git, then a `secrets.json` rendered from
/// the secret store with only the secret fields, while a test passes 1 file with everything.
pub fn load_from_files(paths: &[PathBuf]) -> Result<Config, Error> {
    let read = |path: &PathBuf| {
        std::fs::read_to_string(path).map_err(|source| Error::Io {
            path: path.clone(),
            source,
        })
    };
    let not_json = |path: &PathBuf| {
        let path = path.clone();
        move |source| Error::Parse { path, source }
    };
    let files = paths
        .iter()
        .map(|path| path.display().to_string())
        .collect::<Vec<_>>()
        .join(", ");
    let invalid = |source: serde_path_to_error::Error<serde_json::Error>| Error::Deserialize {
        files: files.clone(),
        detail: without_string_values(&source.to_string()),
    };
    match paths {
        [] => Err(Error::NoFiles),
        // 1 file is read straight from its text, so an error keeps its line and column.
        [path] => {
            let text = read(path)?;
            let mut json = serde_json::Deserializer::from_str(&text);
            let config = serde_path_to_error::deserialize(&mut json).map_err(invalid)?;
            // Anything after the configuration, such as a stray `}` that closed it early and
            // left the rest of the file unread, is refused rather than ignored.
            json.end().map_err(not_json(path))?;
            Ok(config)
        }
        _ => {
            let mut merged = serde_json::Value::Object(serde_json::Map::new());
            for path in paths {
                let Layer(layer) = serde_json::from_str(&read(path)?).map_err(not_json(path))?;
                merge(&mut merged, layer);
            }
            serde_path_to_error::deserialize(merged).map_err(invalid)
        }
    }
}

/// `message` with each string a deserialisation error quotes (serde writes one as
/// `string "…"`) replaced by `a string`. An error about a field then never repeats what the field
/// held, whatever the field, a secret given in the wrong shape among them: a provider URL with its
/// key given where a list of them belongs, say.
fn without_string_values(message: &str) -> String {
    const QUOTED: &str = "string \"";
    let mut out = String::with_capacity(message.len());
    let mut rest = message;
    while let Some(start) = rest.find(QUOTED) {
        out.push_str(&rest[..start]);
        out.push_str("a string");
        let quoted = &rest[start + QUOTED.len()..];
        // serde writes the string as `{:?}` does, so a quote inside it is escaped.
        let mut end = quoted.len();
        let mut chars = quoted.char_indices();
        while let Some((at, c)) = chars.next() {
            match c {
                '\\' => {
                    chars.next();
                }
                '"' => {
                    end = at + 1;
                    break;
                }
                _ => {}
            }
        }
        rest = &quoted[end..];
    }
    out.push_str(rest);
    out
}

/// 1 configuration file's JSON, read as a [`serde_json::Value`] is, but refusing a key given twice
/// in 1 object, as reading the configuration straight from 1 file does. The value would otherwise
/// keep the last of them and say nothing.
struct Layer(serde_json::Value);

impl<'de> serde::Deserialize<'de> for Layer {
    fn deserialize<D: serde::Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        deserializer.deserialize_any(LayerVisitor).map(Layer)
    }
}

struct LayerVisitor;

impl<'de> serde::de::Visitor<'de> for LayerVisitor {
    type Value = serde_json::Value;

    fn expecting(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter.write_str("a JSON value")
    }

    fn visit_bool<E>(self, value: bool) -> Result<Self::Value, E> {
        Ok(value.into())
    }

    fn visit_i64<E>(self, value: i64) -> Result<Self::Value, E> {
        Ok(value.into())
    }

    fn visit_u64<E>(self, value: u64) -> Result<Self::Value, E> {
        Ok(value.into())
    }

    fn visit_f64<E: serde::de::Error>(self, value: f64) -> Result<Self::Value, E> {
        serde_json::Number::from_f64(value)
            .map(serde_json::Value::Number)
            .ok_or_else(|| E::custom("a number JSON can't hold"))
    }

    fn visit_str<E>(self, value: &str) -> Result<Self::Value, E> {
        Ok(value.into())
    }

    fn visit_string<E>(self, value: String) -> Result<Self::Value, E> {
        Ok(value.into())
    }

    fn visit_unit<E>(self) -> Result<Self::Value, E> {
        Ok(serde_json::Value::Null)
    }

    fn visit_seq<A: serde::de::SeqAccess<'de>>(self, mut seq: A) -> Result<Self::Value, A::Error> {
        let mut items = Vec::new();
        while let Some(Layer(item)) = seq.next_element()? {
            items.push(item);
        }
        Ok(serde_json::Value::Array(items))
    }

    fn visit_map<A: serde::de::MapAccess<'de>>(self, mut map: A) -> Result<Self::Value, A::Error> {
        let mut object = serde_json::Map::new();
        while let Some(key) = map.next_key::<String>()? {
            if object.contains_key(&key) {
                return Err(serde::de::Error::custom(format_args!(
                    "duplicate field `{key}`"
                )));
            }
            let Layer(value) = map.next_value()?;
            object.insert(key, value);
        }
        Ok(serde_json::Value::Object(object))
    }
}

/// Merges `layer` into `base`: objects key by key, anything else replacing what was there.
fn merge(base: &mut serde_json::Value, layer: serde_json::Value) {
    match (base, layer) {
        (serde_json::Value::Object(base), serde_json::Value::Object(layer)) => {
            for (key, value) in layer {
                match base.get_mut(&key) {
                    Some(existing) => merge(existing, value),
                    None => {
                        base.insert(key, value);
                    }
                }
            }
        }
        (base, layer) => *base = layer,
    }
}

/// An error that can occur when loading the configuration. None of them repeats a secret: they
/// name the file and the field, secret fields leave their value out of their own errors, and a
/// string a field held is left out of any error about it.
#[derive(Debug, thiserror::Error)]
pub enum Error {
    /// No configuration file was given.
    #[error("no configuration file given")]
    NoFiles,

    /// A configuration file could not be read.
    #[error("failed to read configuration file {}: {source}", path.display())]
    Io {
        path: PathBuf,
        source: std::io::Error,
    },

    /// A configuration file is not valid JSON, holds more than 1 value, or gives a key twice in
    /// 1 object.
    #[error("configuration file {} is not valid JSON: {source}", path.display())]
    Parse {
        path: PathBuf,
        source: serde_json::Error,
    },

    /// The configuration, merged from `files`, is not a valid one; `detail` names the field, and
    /// leaves out any string it held.
    #[error("invalid configuration in {files}: {detail}")]
    Deserialize { files: String, detail: String },
}

/// The configuration for the DIPs service
#[derive(custom_debug::CustomDebug, serde::Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Config {
    /// The DIPs agreement configuration
    pub dips: DipsAgreementConfig,
    /// The Admin RPC server configuration
    pub admin_rpc: AdminRpcConfig,
    /// The database configuration
    pub db: DbConfig,
    /// The log output configuration
    #[serde(default)]
    pub logging: LoggingConfig,
    /// The indexer URLs service configuration
    pub indexer_urls: IndexerUrlsConfig,
    /// The signer configuration
    pub signer: SignerConfig,
    /// The IISA (Indexing Indexer Selection Algorithm) service configuration
    pub iisa: IisaConfig,
    /// The indexer gRPC client configuration (for sending RCA proposals)
    #[serde(default)]
    pub indexer_client: IndexerClientConfig,
    /// The reassignment service configuration. Startup refuses a config without this section:
    /// `{}` runs the service with its defaults and `{"enabled": false}` turns it off.
    #[serde(default)]
    pub reassignment: Option<ReassignmentConfig>,
    /// The expiration service configuration (marks stale Created agreements as Expired). Startup
    /// refuses a config without this section, as for `reassignment`.
    #[serde(default)]
    pub expiration: Option<ExpirationConfig>,
    /// The chain listener service configuration (monitors on-chain events)
    #[serde(default)]
    pub chain_listener: Option<ChainListenerConfig>,
    /// The liveness checker service configuration (detects silent agreement abandonment)
    #[serde(default)]
    pub liveness_checker: Option<LivenessCheckerConfig>,
    /// The DIPs info watcher configuration (alerts on agreement holders missing DIPs info)
    #[serde(default)]
    pub dips_info_watcher: Option<DipsInfoWatcherConfig>,
    /// The escrow reconciler service configuration
    #[serde(default)]
    pub escrow_reconciler: Option<EscrowReconcilerConfig>,
    /// Additional chain ID to network name mappings for dev/test chains.
    ///
    /// Production chains are resolved via the graph-networks-registry crate.
    /// This map supplements the registry with chains that aren't in the official
    /// registry (e.g. `1337 = "hardhat"` for local development).
    #[serde(default)]
    pub additional_networks: BTreeMap<ChainId, String>,
    /// The chain client configuration (for sending on-chain transactions)
    #[serde(default)]
    pub chain_client: Option<ChainClientConfig>,
    /// Events configuration for sending dipper events on the configured topic for streaming
    #[serde(default)]
    pub event_streaming_config: Option<EventStreamingConfig>,
    /// The Studio indexing request consumer configuration (reads subgraph
    /// indexing requests from a Redpanda topic; absent means off)
    #[serde(default)]
    pub indexing_request_consumer: Option<IndexingRequestConsumerConfig>,
    /// Number of concurrent worker loops draining the job queue (default: 8).
    /// Each loop can hold up to three pooled DB connections at once and shares
    /// the pool with the registry and background services; size accordingly.
    #[serde(default = "default_worker_concurrency")]
    pub worker_concurrency: usize,
    /// The HTTP health endpoint configuration. The health server is on by
    /// default so the liveness probe always has an endpoint to hit; omitting
    /// this section keeps the defaults, and setting `enabled` to false turns
    /// the server off.
    #[serde(default)]
    pub health: HealthConfig,
    /// Where to send alerts for the log lines an operator has to act on. Without a webhook,
    /// none are sent.
    #[serde(default)]
    pub alerts: AlertsConfig,
    /// Refusing indexing requests whose chain is not the one their subgraph manifest
    /// indexes. On by default, so omitting the section keeps the check.
    #[serde(default)]
    pub request_chain_check: RequestChainCheckConfig,
    /// Where dipper reads the minimum prices indexer-rs suggests, which its default price
    /// ceilings follow. Left out, it reads them from indexer-rs's `main` branch every 6 hours.
    #[serde(default)]
    pub suggested_minimums: SuggestedMinimumsConfig,
}

/// How indexing requests are checked against their subgraph manifest's chain. A check that
/// can't read the manifest never waves a request through: the admin RPC refuses it, and one
/// from Studio is set aside and applied once the manifest can be read.
#[serde_as]
#[derive(custom_debug::CustomDebug, Clone, serde::Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct RequestChainCheckConfig {
    /// Whether to check at all. Turn it off only where manifests can't be read, or for a
    /// chain neither the networks registry nor `additional_networks` names.
    pub enabled: bool,

    /// The IPFS API subgraph manifests are read from.
    #[serde_as(as = "serde_with::DisplayFromStr")]
    #[debug(with = debug_endpoint)]
    pub ipfs_url: Url,

    /// How long to wait on IPFS for 1 manifest, in seconds. IPFS takes about 30 seconds
    /// to say it has no such manifest, so a shorter wait turns that into a retry.
    #[serde_as(as = "serde_with::DurationSeconds")]
    pub timeout: Duration,
}

impl RequestChainCheckConfig {
    /// Rejects a check that would fail every request.
    pub fn validate(&self) -> Result<(), String> {
        if self.enabled && self.timeout.is_zero() {
            return Err("request_chain_check.timeout must be greater than 0".to_string());
        }
        Ok(())
    }

    /// The IPFS endpoint named by host, for logs: an IPFS URL can carry credentials.
    pub fn ipfs_host(&self) -> String {
        endpoint_name(&self.ipfs_url)
    }
}

impl Default for RequestChainCheckConfig {
    fn default() -> Self {
        Self {
            enabled: true,
            ipfs_url: default_ipfs_url(),
            timeout: Duration::from_secs(45),
        }
    }
}

#[expect(clippy::expect_used, reason = "a fixed URL that always parses")]
fn default_ipfs_url() -> Url {
    Url::parse("https://ipfs.thegraph.com").expect("a valid URL")
}

/// How loudly startup reports a background service that will not run.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum OffNoticeLevel {
    /// An opt-in service its own config section turns off.
    Info,
    /// A service whose absence leaves dipper without a safeguard: an opt-in one that nobody chose
    /// to leave off, or one dipper is meant to run with (the chain listener and
    /// [`STATED_SECTIONS`]) turned off. `event` tags the line for the Slack alerts.
    Warn { event: &'static str },
}

/// A background service that will not run, as startup reports it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ServiceOff {
    /// The config section that controls the service.
    pub section: &'static str,
    /// How loudly to report it.
    pub level: OffNoticeLevel,
    /// What being off means, and how to turn it on where the section is missing.
    pub message: String,
}

impl ServiceOff {
    /// Logs the notice at its level.
    pub fn log(&self) {
        let section = self.section;
        match self.level {
            OffNoticeLevel::Info => tracing::info!(section, "{}", self.message),
            OffNoticeLevel::Warn { event } => tracing::warn!(event, section, "{}", self.message),
        }
    }
}

impl Config {
    /// Refuses a config with a section dipper can't run with, naming the first one found. The
    /// `chain_client` section is left to `required_chain_client`, which `main` calls after logging
    /// the services that are off. The consumer warning reaches `warn` even if a later check fails.
    pub fn validate(&self, warn: impl FnOnce(&str)) -> Result<(), String> {
        self.dips
            .validate()
            .map_err(|err| format!("invalid dips agreement config: {err}"))?;
        if let Some(events_conf) = &self.event_streaming_config {
            events_conf
                .validate()
                .map_err(|err| format!("invalid event streaming config: {err}"))?;
        }
        if let Some(consumer_conf) = &self.indexing_request_consumer {
            consumer_conf
                .validate()
                .map_err(|err| format!("invalid indexing request consumer config: {err}"))?;
        }
        if let Some(warning) = self.consumer_requester_warning() {
            warn(&warning);
        }
        self.health
            .validate(self.admin_rpc.listen_addr)
            .map_err(|err| format!("invalid health config: {err}"))?;
        if let Some(liveness_conf) = &self.liveness_checker {
            liveness_conf
                .validate()
                .map_err(|err| format!("invalid liveness checker config: {err}"))?;
        }
        crate::db::check_server_is_verified(&self.db)
            .map_err(|err| format!("invalid database config: {err}"))?;
        self.request_chain_check
            .validate()
            .map_err(|err| format!("invalid request chain check config: {err}"))?;
        if let Some(watcher_conf) = &self.dips_info_watcher {
            watcher_conf
                .validate()
                .map_err(|err| format!("invalid DIPs info watcher config: {err}"))?;
        }
        self.suggested_minimums
            .validate()
            .map_err(|err| format!("invalid suggested minimums config: {err}"))?;
        self.validate_chain_listener()
            .map_err(|err| format!("invalid chain listener config: {err}"))?;
        self.validate_stated_sections()
            .map_err(|err| format!("invalid config: {err}"))?;
        // Before connecting, so a pool too small for the worker loops is refused at once rather
        // than after the RPC, database and indexer URL startup steps.
        self.validate_db_pool()
            .map_err(|err| format!("invalid config: {err}"))
    }

    /// The chain client settings, which dipper can't start without: it signs agreements under the
    /// RecurringCollector's EIP-712 domain, read on-chain, and settles offers on-chain, so it
    /// needs a deployed contract and a reachable RPC provider.
    pub fn required_chain_client(&self) -> Result<&ChainClientConfig, String> {
        let Some(chain_client) = self.chain_client.as_ref().filter(|cfg| cfg.enabled) else {
            return Err(
                "chain_client must be enabled with at least one RPC provider and a deployed \
                 recurring_collector: dipper fetches the RecurringCollector EIP-712 domain \
                 on-chain and cannot sign agreements without it"
                    .to_string(),
            );
        };
        chain_client
            .validate()
            .map_err(|err| format!("invalid chain client config: {err}"))?;
        Ok(chain_client)
    }

    /// Refuses a config that leaves the chain listener out without saying so. Without the listener
    /// an accepted offer looks unanswered, so it may only be off when the config says so.
    pub fn validate_chain_listener(&self) -> Result<(), String> {
        match &self.chain_listener {
            None => Err(format!(
                "the config has no chain_listener section, and without the chain listener dipper \
                 never learns that an indexer accepted or cancelled an agreement on-chain. Add \
                 {RUN_CHAIN_LISTENER} to run it, or {SKIP_CHAIN_LISTENER} to run without it"
            )),
            Some(listener) if listener.enabled && listener.subgraph_endpoint.is_none() => {
                Err(format!(
                    "chain_listener.subgraph_endpoint is missing: the listener reads agreement \
                     events from that subgraph, so give its URL, or replace the section with \
                     {SKIP_CHAIN_LISTENER} to run without the listener"
                ))
            }
            Some(_) => Ok(()),
        }
    }

    /// Refuses a config that leaves out 1 of [`STATED_SECTIONS`]: each service may only be off
    /// when the config says so.
    pub fn validate_stated_sections(&self) -> Result<(), String> {
        for (section, switch, _, consequence) in self.background_services() {
            if STATED_SECTIONS.contains(&section) && matches!(switch, Switch::Missing) {
                return Err(format!(
                    "the config has no {section} section, and without the {section} service, \
                     {consequence}. Add \"{section}\": {{}} to run it with its defaults, or \
                     \"{section}\": {{\"enabled\": false}} to run without it"
                ));
            }
        }
        Ok(())
    }

    /// Refuses a worker concurrency the database pool cannot serve. Each worker loop can hold up
    /// to [`DB_CONNECTIONS_PER_WORKER_LOOP`] pooled connections at once (its listener, an open job
    /// transaction and a registry query) and shares the pool with the registry and background
    /// services, which [`DB_CONNECTIONS_RESERVED`] leaves room for. Starting with fewer would
    /// deadlock the loops under load instead of failing here.
    pub fn validate_db_pool(&self) -> Result<(), String> {
        if self.worker_concurrency == 0 {
            return Err("worker_concurrency must be at least 1".to_string());
        }
        let max_conns = self
            .db
            .max_connections
            .unwrap_or(crate::db::DEFAULT_MAX_CONNECTIONS) as usize;
        // Saturating so an absurd configured value can't overflow and slip past the check below
        // (the very check meant to catch oversized sizing).
        let required_conns = self
            .worker_concurrency
            .saturating_mul(DB_CONNECTIONS_PER_WORKER_LOOP)
            .saturating_add(DB_CONNECTIONS_RESERVED);
        if required_conns > max_conns {
            return Err(format!(
                "worker_concurrency ({}) needs at least {required_conns} db connections (each loop \
                 may hold {DB_CONNECTIONS_PER_WORKER_LOOP} for its listener, open job transaction \
                 and a registry query, plus {DB_CONNECTIONS_RESERVED} reserved for the registry \
                 and background services), but db.max_connections is {max_conns}; raise \
                 db.max_connections to at least {required_conns} or lower worker_concurrency",
                self.worker_concurrency,
            ));
        }
        Ok(())
    }

    /// A warning for startup to log when the Kafka consumer records requests under an identity
    /// the admin RPC would not accept. Requests are keyed by who asked, so the 2 doors would
    /// keep separate requests for the same deployment.
    pub fn consumer_requester_warning(&self) -> Option<String> {
        let requested_by = self.indexing_request_consumer.as_ref()?.requested_by;
        if self
            .admin_rpc
            .gateway_operator_allowlist
            .contains(&requested_by)
        {
            return None;
        }
        Some(format!(
            "indexing_request_consumer.requested_by ({requested_by}) is not in \
             admin_rpc.gateway_operator_allowlist. Requests are stored under who asked, so a \
             cancel from Kafka will not close a request opened over the admin RPC, and a request \
             from Kafka will open a 2nd one for the same deployment. Set requested_by to the \
             allowlisted address that opens requests over the admin RPC"
        ))
    }

    /// The background services that will not run, for startup to report.
    pub fn background_services_off(&self) -> Vec<ServiceOff> {
        let mut off = Vec::new();
        if self.chain_listener.as_ref().is_some_and(|c| !c.enabled) {
            off.push(ServiceOff {
                section: "chain_listener",
                level: OffNoticeLevel::Warn {
                    event: "chain_listener_off",
                },
                message: "chain_listener is turned off in its config section: dipper will not \
                          learn that indexers accepted or cancelled agreements on-chain, and as \
                          expiry runs on the chain time the listener records, no offer expires, \
                          accepted or not, so a request whose offer goes unanswered never gets a \
                          replacement indexer; the entity counts used in fee estimates are not \
                          fetched either"
                    .to_string(),
            });
        }
        for (section, switch, event, consequence) in self.background_services() {
            let alerted = OffNoticeLevel::Warn { event };
            let (level, message) = match switch {
                Switch::On => continue,
                // Turning off a service dipper is meant to run with is the operator's to choose,
                // but it is alerted on like the listener's; turning off an opt-in one is not.
                Switch::Off => (
                    if STATED_SECTIONS.contains(&section) {
                        alerted
                    } else {
                        OffNoticeLevel::Info
                    },
                    format!("{section} is turned off in its config section: {consequence}"),
                ),
                // Left out, a setting or a section says nothing about whether anyone chose it.
                Switch::LeftOut => (
                    alerted,
                    format!(
                        "{section} is off because its config section leaves out \"enabled\", \
                         which defaults to false: {consequence}; add \"enabled\": true to the \
                         section to run it"
                    ),
                ),
                Switch::Missing => (
                    alerted,
                    format!(
                        "{section} is off because the config has no {section} section: \
                         {consequence}; add the section with \"enabled\": true to run it"
                    ),
                ),
            };
            off.push(ServiceOff {
                section,
                level,
                message,
            });
        }
        off.extend(self.ceilings_not_following());
        off
    }

    /// The notice for default price ceilings that will not follow indexer-rs, if they will not.
    fn ceilings_not_following(&self) -> Option<ServiceOff> {
        let all_set = self.dips.max_grt_per_30_days.is_some()
            && self.dips.fallback_max_grt_per_30_days.is_some();
        let message = if !self.suggested_minimums.enabled {
            "suggested_minimums is turned off in its config section: the default price ceilings \
             stay on the minimum prices built into this release, and do not follow indexer-rs"
        } else if all_set {
            "suggested_minimums has nothing to keep in step: dips.max_grt_per_30_days and \
             dips.fallback_max_grt_per_30_days are both set in the config, and stay as set"
        } else {
            return None;
        };
        Some(ServiceOff {
            section: "suggested_minimums",
            level: OffNoticeLevel::Info,
            message: message.to_string(),
        })
    }

    /// Each background service besides the listener: its section, what the config says about
    /// it, the event it is alerted on under, and what being off means.
    fn background_services(&self) -> [(&'static str, Switch, &'static str, &'static str); 5] {
        let on_unless_off = |enabled: Option<bool>| match enabled {
            None => Switch::Missing,
            Some(true) => Switch::On,
            Some(false) => Switch::Off,
        };
        let off_unless_on = |enabled: Option<Option<bool>>| match enabled {
            None => Switch::Missing,
            Some(None) => Switch::LeftOut,
            Some(Some(enabled)) => on_unless_off(Some(enabled)),
        };
        [
            (
                "expiration",
                on_unless_off(self.expiration.as_ref().map(|c| c.enabled)),
                "expiration_off",
                EXPIRATION_OFF_MEANS,
            ),
            (
                "reassignment",
                on_unless_off(self.reassignment.as_ref().map(|c| c.enabled)),
                "reassignment_off",
                REASSIGNMENT_OFF_MEANS,
            ),
            (
                "liveness_checker",
                off_unless_on(self.liveness_checker.as_ref().map(|c| c.enabled)),
                "liveness_checker_off",
                "agreements whose indexer stops indexing are not cancelled or replaced",
            ),
            (
                "dips_info_watcher",
                off_unless_on(self.dips_info_watcher.as_ref().map(|c| c.enabled)),
                "dips_info_watcher_off",
                "indexers holding agreements whose DIPs info endpoint stops answering are neither \
                 alerted on nor blocked",
            ),
            (
                "escrow_reconciler",
                on_unless_off(self.escrow_reconciler.as_ref().map(|c| c.enabled)),
                "escrow_reconciler_off",
                "escrow the agreement manager holds for ended agreements and expired offers is \
                 not reclaimed, which leaves less for new ones",
            ),
        ]
    }
}

/// What a background service's config section says about whether it runs.
enum Switch {
    /// The config has no section for it.
    Missing,
    /// Its section leaves out `enabled`, which for this service defaults to off.
    LeftOut,
    /// Its section sets `enabled` to false.
    Off,
    /// It runs.
    On,
}

/// The sections, besides the chain listener's, that a config must have: their services run by
/// default, so startup refuses a config that leaves one out and alerts when one is turned off.
/// Both rules read this list, so a section added here gets both.
const STATED_SECTIONS: [&str; 3] = ["expiration", "reassignment", "escrow_reconciler"];

/// What running without the expiration service means.
const EXPIRATION_OFF_MEANS: &str = "offers no indexer accepts by their deadline are never marked \
                                    expired: their requests get no replacement indexers, and \
                                    they keep counting as offers in flight, so new offers stop \
                                    once the in-flight limits are reached";

/// What running without the reassignment service means.
const REASSIGNMENT_OFF_MEANS: &str = "requests left short of indexers are not topped up, and the \
                                      daily reassessment of open requests does not run";

/// What to add to the config to run the chain listener.
const RUN_CHAIN_LISTENER: &str = r#""chain_listener": {"subgraph_endpoint": "<URL of the indexing-payments subgraph, usually the same as indexer_urls.subgraph_endpoint>"}"#;

/// What to add to the config to run without the chain listener.
const SKIP_CHAIN_LISTENER: &str = r#""chain_listener": {"enabled": false}"#;

/// Keeps the default price ceilings in step with the minimum base price indexer-rs suggests
/// for each chain. Only a ceiling the `dips` section leaves out follows: `max_grt_per_30_days`
/// and `fallback_max_grt_per_30_days` stay exactly as set there.
#[serde_as]
#[derive(Debug, Clone, serde::Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct SuggestedMinimumsConfig {
    /// Whether to fetch the minimums at all. On by default; off, the default ceilings stay
    /// on the minimums built into this release.
    pub enabled: bool,
    /// The file indexer-rs publishes them in. By default the one on its `main` branch.
    pub url: Url,
    /// Seconds between fetches (default: 21,600, which is 6 hours). At least 60.
    #[serde_as(as = "serde_with::DurationSeconds<u64>")]
    pub interval: Duration,
}

/// The minimums as indexer-rs publishes them on `main`.
const SUGGESTED_MINIMUMS_URL: &str = "https://raw.githubusercontent.com/graphprotocol/indexer-rs/main/crates/config/suggested-min-grt-per-30-days.json";

impl Default for SuggestedMinimumsConfig {
    #[expect(
        clippy::expect_used,
        reason = "a constant address, parsed by the test of the defaults"
    )]
    fn default() -> Self {
        Self {
            enabled: true,
            url: SUGGESTED_MINIMUMS_URL
                .parse()
                .expect("the default address is a URL"),
            interval: Duration::from_secs(6 * 3_600),
        }
    }
}

impl SuggestedMinimumsConfig {
    /// Refuses settings the fetch could not run with. Nothing is checked when it is off.
    pub fn validate(&self) -> Result<(), String> {
        if !self.enabled {
            return Ok(());
        }
        if self.interval < Duration::from_secs(60) {
            return Err(format!(
                "suggested_minimums.interval ({}) must be at least 60 seconds",
                self.interval.as_secs()
            ));
        }
        if !matches!(self.url.scheme(), "http" | "https") || self.url.host_str().is_none() {
            return Err(format!(
                "suggested_minimums.url ({}) must be an http or https address",
                self.url
            ));
        }
        Ok(())
    }
}

/// Alerts for the log lines an operator has to act on, picked out by their `event` tag and
/// posted to Slack, at most 1 alert and 1 count per event in each throttle window.
#[serde_as]
#[derive(Debug, serde::Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct AlertsConfig {
    /// The Slack incoming-webhook URL to post alerts to. Without one, none are sent.
    pub slack_webhook_url: Option<SecretUrl>,
    /// The `event` tags of the log lines to alert on. Leave it out to alert on the defaults,
    /// which grow as alerts are added; a list given here replaces them.
    pub events: Vec<String>,
    /// Least time, in seconds, between 2 alerts posted in full for the same event. Alerts in
    /// between are counted, and a count goes out at most once in the same time.
    #[serde_as(as = "serde_with::DurationSeconds")]
    pub throttle: Duration,
}

impl AlertsConfig {
    /// The events alerted on by default that `events` leaves out.
    pub fn default_events_left_out(&self) -> Vec<String> {
        let mut left_out = Self::default().events;
        left_out.retain(|event| !self.events.contains(event));
        left_out
    }
}

impl Default for AlertsConfig {
    fn default() -> Self {
        Self {
            slack_webhook_url: None,
            events: [
                "agreement_cancel_stuck",
                "rpc_blocks_refused",
                "nonce_gap_fill_failed",
                "chain_listener_changes_skipped",
                "chain_listener_set_aside_change_gone",
                "chain_listener_fetch_failing",
                "chain_listener_set_aside_changes_failing",
                "expiration_clock_stale",
                "expiration_chain_time_behind",
                "liveness_abandonment_paused",
                "studio_request_chain_refused",
                "studio_request_consumer_stalled",
                "studio_request_offset_jumped",
                "studio_request_dropped",
                "studio_request_consumer_not_connected",
                "studio_request_set_aside",
                "studio_request_still_waiting",
                "iisa_request_rejected",
                "dips_info_missing",
                "dips_info_checks_paused",
                "dips_info_missing_denylisted",
                "job_failed_permanently",
                "stored_row_unreadable",
                "chain_listener_off",
                "expiration_off",
                "reassignment_off",
                "liveness_checker_off",
                "dips_info_watcher_off",
                "escrow_reconciler_off",
                "price_ceilings_changed",
                "suggested_minimums_refused",
                "suggested_minimums_fetch_failed",
                "writer_waiting",
                "writer_superseded",
                "writer_drain_blocked",
                "writer_refused_while_writer",
                "writer_fence_off",
                "writer_fence_attach_waiting",
            ]
            .map(str::to_owned)
            .to_vec(),
            throttle: Duration::from_secs(15 * 60),
        }
    }
}

/// Configuration for the HTTP health endpoint used by orchestrator liveness probes. Omitting the
/// section leaves a working server on 0.0.0.0:8546, so a pod that never configured one still
/// answers the probe; set `enabled` to false or move `listen_addr` wherever 8546 is not free.
#[serde_as]
#[derive(Debug, serde::Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct HealthConfig {
    /// Whether to start the health server at all. On by default; set to false
    /// to disable the endpoint entirely.
    pub enabled: bool,

    /// The health server listen address (e.g. `0.0.0.0:8546`).
    #[serde_as(as = "serde_with::DisplayFromStr")]
    pub listen_addr: std::net::SocketAddr,

    /// Staleness threshold in seconds after which the worker is reported
    /// unhealthy. Defaults to [`crate::health::DEFAULT_HEALTH_THRESHOLD`].
    #[serde_as(as = "serde_with::DurationSeconds")]
    pub threshold: Duration,
}

impl HealthConfig {
    /// Rejects a health listener that cannot serve the orchestrator's probe.
    pub fn validate(&self, admin_rpc_listen_addr: std::net::SocketAddr) -> Result<(), String> {
        if !self.enabled {
            return Ok(());
        }
        // Port 0 asks the OS for whatever is free, but the probe targets a fixed port, so every
        // check would be refused and the pod would restart forever.
        if self.listen_addr.port() == 0 {
            return Err(
                "health.listen_addr must name a fixed port: port 0 picks an arbitrary one that \
                 the liveness probe cannot reach"
                    .to_string(),
            );
        }
        // The health listener binds first and wins the port; the admin RPC server then fails to
        // bind, leaving a pod that reports healthy while serving no admin traffic at all. Ports
        // are compared without the interface, since a wildcard bind takes the port everywhere.
        if self.listen_addr.port() == admin_rpc_listen_addr.port() {
            return Err(format!(
                "health.listen_addr and admin_rpc.listen_addr both use port {}: give the health \
                 endpoint a port of its own",
                self.listen_addr.port()
            ));
        }
        Ok(())
    }
}

impl Default for HealthConfig {
    fn default() -> Self {
        Self {
            enabled: true,
            listen_addr: default_health_listen_addr(),
            threshold: crate::health::DEFAULT_HEALTH_THRESHOLD,
        }
    }
}

fn default_health_listen_addr() -> std::net::SocketAddr {
    std::net::SocketAddr::from(([0, 0, 0, 0], 8546))
}

/// The log output configuration
#[derive(Debug, Default, serde::Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct LoggingConfig {
    /// How log lines are written to standard output: `text` (the default) or `json`, one JSON
    /// object per line for log stores that index fields.
    pub format: LogFormat,
}

/// How log lines are written.
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq, serde::Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum LogFormat {
    /// Plain text lines.
    #[default]
    Text,
    /// 1 JSON object per line.
    Json,
}

/// The IISA (Indexing Indexer Selection Algorithm) service configuration
#[serde_as]
#[derive(Debug, serde::Deserialize)]
#[serde(deny_unknown_fields)]
pub struct IisaConfig {
    /// The IISA service endpoint URL (e.g., "http://iisa-service:8080")
    #[serde_as(as = "serde_with::DisplayFromStr")]
    pub endpoint: Url,

    /// Request timeout in seconds (default: 30)
    #[serde(default = "default_request_timeout")]
    #[serde_as(as = "serde_with::DurationSeconds")]
    pub request_timeout: Duration,

    /// Connection timeout in seconds (default: 10)
    #[serde(default = "default_connect_timeout")]
    #[serde_as(as = "serde_with::DurationSeconds")]
    pub connect_timeout: Duration,

    /// Maximum retry attempts for transient failures (default: 3).
    ///
    /// This is the number of *additional* attempts after the initial request fails.
    /// For example, `max_retries = 3` means up to 4 total attempts (1 initial + 3 retries).
    #[serde(default = "default_max_retries")]
    pub max_retries: u32,

    /// Bearer token for IISA's authenticated `GET /dips-indexers` endpoint, used by
    /// the unresponsive breaker. Must match IISA_PUSH_TOKEN. None = no auth header.
    #[serde(default)]
    pub push_token: Option<Hidden<String>>,

    /// How long, in seconds, dipper waits at startup for IISA's health check to pass before it
    /// gives up and exits (default: 180). IISA's own rollout leaves it away for 90s or more, so a
    /// dipper starting meanwhile waits for it rather than restarting in a loop.
    #[serde(default = "default_iisa_startup_wait")]
    #[serde_as(as = "serde_with::DurationSeconds")]
    pub startup_wait: Duration,
}

fn default_iisa_startup_wait() -> Duration {
    Duration::from_secs(180)
}

fn default_request_timeout() -> Duration {
    Duration::from_secs(30)
}

fn default_connect_timeout() -> Duration {
    Duration::from_secs(10)
}

fn default_max_retries() -> u32 {
    3
}

/// Indexer gRPC client configuration (for sending RCA proposals to indexers). Whatever is set
/// here, all attempts at 1 proposal together end within 255s, to leave time for what follows.
#[serde_as]
#[derive(Debug, Clone, serde::Deserialize)]
#[serde(deny_unknown_fields)]
pub struct IndexerClientConfig {
    /// Request timeout in seconds (default: 240). indexer-rs asks callers to wait at least
    /// 80s, since its check of the subgraph's files on IPFS takes up to 50s.
    #[serde(default = "default_indexer_request_timeout")]
    #[serde_as(as = "serde_with::DurationSeconds")]
    pub request_timeout: Duration,

    /// Connection timeout in seconds (default: 10)
    #[serde(default = "default_indexer_connect_timeout")]
    #[serde_as(as = "serde_with::DurationSeconds")]
    pub connect_timeout: Duration,

    /// Retries after UNAVAILABLE, ABORTED, DEADLINE_EXCEEDED or, once only, RESOURCE_EXHAUSTED
    /// (default: 3, 1s, 2s, 4s and so on apart). If all fail with these, 1 at least with the last,
    /// the offer is recorded as `INDEXER_BUSY`, or as unanswered when they take over 255s.
    #[serde(default = "default_indexer_max_retries")]
    pub max_retries: u32,
}

fn default_indexer_request_timeout() -> Duration {
    Duration::from_secs(240) // well above the 80s indexer-rs asks for
}

fn default_indexer_connect_timeout() -> Duration {
    Duration::from_secs(10)
}

fn default_indexer_max_retries() -> u32 {
    3
}

impl Default for IndexerClientConfig {
    fn default() -> Self {
        Self {
            request_timeout: default_indexer_request_timeout(),
            connect_timeout: default_indexer_connect_timeout(),
            max_retries: default_indexer_max_retries(),
        }
    }
}

/// Configuration for the periodic reassignment service
#[serde_as]
#[derive(Debug, Clone, serde::Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ReassignmentConfig {
    /// Whether the reassignment service runs (default: true). Startup refuses a config with no
    /// `reassignment` section, so only `false` here turns it off. Then there is no daily
    /// reassessment of open requests and no hourly top-up of short ones: a request is only
    /// re-checked when something else queues it, such as a target change or an expired offer,
    /// even 1 whose last reassessment was dropped during an IISA outage.
    #[serde(default = "default_reassignment_enabled")]
    pub enabled: bool,

    /// Interval between reassignment cycles in seconds (default: 86400s / 24 hours)
    #[serde_as(as = "serde_with::DurationSeconds<u64>")]
    #[serde(default = "default_reassignment_interval")]
    pub interval: Duration,

    /// Hour of day (UTC, 0-23) to run the reassignment cycle (default: 10, i.e., 10:00 UTC)
    ///
    /// The first cycle will be delayed until this hour, then subsequent cycles
    /// run at the configured interval. This allows alignment with upstream data
    /// refresh schedules (e.g., IISA score computation runs at 09:00 UTC).
    #[serde(
        default = "default_reassignment_run_at_utc_hour",
        deserialize_with = "deserialize_utc_hour"
    )]
    pub run_at_utc_hour: u8,

    /// Most requests 1 top-up queues (default: 100, 0 = unlimited); the daily pass queues them all
    #[serde(default = "default_reassignment_batch_size")]
    pub batch_size: i64,

    /// Minimum age of requests to consider for reassessment in seconds (default: 86400s)
    #[serde_as(as = "serde_with::DurationSeconds<u64>")]
    #[serde(default = "default_reassignment_min_age")]
    pub min_request_age: Duration,

    /// Seconds between top-ups of requests left short of indexers, whatever their age, when an
    /// indexer that could take an offer is free (default: 3600s, 0 = off)
    #[serde_as(as = "serde_with::DurationSeconds<u64>")]
    #[serde(default = "default_reassignment_top_up_interval")]
    pub top_up_interval: Duration,
}

fn default_reassignment_enabled() -> bool {
    true
}

fn default_reassignment_interval() -> Duration {
    Duration::from_secs(86400) // 24 hours
}

fn deserialize_utc_hour<'de, D: serde::Deserializer<'de>>(deserializer: D) -> Result<u8, D::Error> {
    let hour = <u8 as serde::Deserialize>::deserialize(deserializer)?;
    if hour > 23 {
        return Err(serde::de::Error::custom(format!(
            "run_at_utc_hour must be 0-23, got {hour}"
        )));
    }
    Ok(hour)
}

fn default_reassignment_run_at_utc_hour() -> u8 {
    10 // 10:00 UTC, 1 hour after IISA score computation at 09:00 UTC
}

fn default_reassignment_batch_size() -> i64 {
    100
}

fn default_reassignment_min_age() -> Duration {
    Duration::from_secs(86400)
}

fn default_reassignment_top_up_interval() -> Duration {
    Duration::from_secs(3600)
}

impl Default for ReassignmentConfig {
    fn default() -> Self {
        Self {
            enabled: default_reassignment_enabled(),
            interval: default_reassignment_interval(),
            run_at_utc_hour: default_reassignment_run_at_utc_hour(),
            batch_size: default_reassignment_batch_size(),
            min_request_age: default_reassignment_min_age(),
            top_up_interval: default_reassignment_top_up_interval(),
        }
    }
}

/// Configuration for the deadline expiration service.
///
/// This service periodically scans for `Created` agreements whose RCA deadline
/// has passed, marks them as `Expired`, and triggers IISA reassessment to find
/// replacement indexers.
#[serde_as]
#[derive(Debug, Clone, serde::Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ExpirationConfig {
    /// Whether the expiration service runs (default: true). Startup refuses a config with no
    /// `expiration` section, so only `false` here turns it off. Nothing else marks an offer
    /// expired, so a lapsed offer then stays created for ever and keeps counting as an offer in
    /// flight, whatever its deadline: with the default caps an indexer gets no more offers once it
    /// has 5 and nobody does once there are 100, and no replacement is picked for a lapsed offer.
    #[serde(default = "default_expiration_enabled")]
    pub enabled: bool,

    /// Interval between expiration scans in seconds (default: 90s)
    #[serde_as(as = "serde_with::DurationSeconds<u64>")]
    #[serde(default = "default_expiration_interval")]
    pub interval: Duration,

    /// Maximum agreements to process per cycle (default: 100)
    #[serde(default = "default_expiration_batch_size")]
    pub batch_size: i64,

    /// Grace period (chain seconds) held back past the deadline before an
    /// agreement is marked `Expired` (default: 300s).
    ///
    /// The local `Created` row lags the chain, so an indexer's on-chain accept
    /// within the deadline may not be reflected locally the instant the deadline
    /// passes. Waiting this margin past the deadline lets the chain_listener sync
    /// a within-deadline accept (flipping the row to `AcceptedOnChain`) before we
    /// consider it expired -- preventing a premature `expired` event that would
    /// contradict a subsequent `accepted`. Set to cover the worst-case subgraph
    /// sync lag.
    #[serde_as(as = "serde_with::DurationSeconds<u64>")]
    #[serde(default = "default_expiration_grace")]
    pub grace: Duration,
}

fn default_expiration_enabled() -> bool {
    true
}

fn default_expiration_interval() -> Duration {
    Duration::from_secs(90)
}

fn default_expiration_batch_size() -> i64 {
    100
}

fn default_expiration_grace() -> Duration {
    Duration::from_secs(300)
}

fn default_worker_concurrency() -> usize {
    8
}

/// Pooled connections one worker loop may hold at once: its listener, an open job transaction
/// and a registry query.
pub const DB_CONNECTIONS_PER_WORKER_LOOP: usize = 3;

/// Pooled connections kept free of the worker loops for the registry and background services.
pub const DB_CONNECTIONS_RESERVED: usize = 2;

impl Default for ExpirationConfig {
    fn default() -> Self {
        Self {
            enabled: default_expiration_enabled(),
            interval: default_expiration_interval(),
            batch_size: default_expiration_batch_size(),
            grace: default_expiration_grace(),
        }
    }
}

/// Escrow reconciler service config. Each sweep checks what the RecurringAgreementManager
/// tracks and calls its permissionless `reconcileAgreement` / `reconcileProvider` only
/// where that would change something.
#[serde_as]
#[derive(Debug, Clone, serde::Deserialize)]
#[serde(deny_unknown_fields)]
pub struct EscrowReconcilerConfig {
    /// Whether the escrow reconciler runs (default: true). Startup refuses a config with no
    /// `escrow_reconciler` section, so it is only off when the config says so.
    #[serde(default = "default_escrow_reconciler_enabled")]
    pub enabled: bool,

    /// Interval between reconciliation sweeps in seconds (default: 600s).
    #[serde_as(as = "serde_with::DurationSeconds<u64>")]
    #[serde(default = "default_escrow_reconciler_interval")]
    pub interval: Duration,

    /// Maximum reconcile transactions to send per sweep (default: 500).
    #[serde(default = "default_escrow_reconciler_batch_size")]
    pub batch_size: i64,

    /// How often each tracked provider gets a rebalance even when no thaw has finished,
    /// so escrow is topped up once the manager can afford it (default: 86400s; 0 = never).
    #[serde_as(as = "serde_with::DurationSeconds<u64>")]
    #[serde(default = "default_escrow_reconciler_rebalance_interval")]
    pub rebalance_interval: Duration,

    /// How many tracked agreements to check for having ended per sweep; each sweep
    /// carries on from where the last stopped (default: 500).
    #[serde(default = "default_escrow_reconciler_agreements_per_sweep")]
    pub agreements_per_sweep: u64,
}

fn default_escrow_reconciler_enabled() -> bool {
    true
}

fn default_escrow_reconciler_interval() -> Duration {
    Duration::from_secs(600)
}

fn default_escrow_reconciler_batch_size() -> i64 {
    500
}

fn default_escrow_reconciler_rebalance_interval() -> Duration {
    Duration::from_secs(86_400)
}

fn default_escrow_reconciler_agreements_per_sweep() -> u64 {
    500
}

impl Default for EscrowReconcilerConfig {
    fn default() -> Self {
        Self {
            enabled: default_escrow_reconciler_enabled(),
            interval: default_escrow_reconciler_interval(),
            batch_size: default_escrow_reconciler_batch_size(),
            rebalance_interval: default_escrow_reconciler_rebalance_interval(),
            agreements_per_sweep: default_escrow_reconciler_agreements_per_sweep(),
        }
    }
}

/// Configuration for the liveness checker service.
///
/// This service periodically polls each indexer's status endpoint to verify that
/// indexing is progressing. Agreements where no block height progress is observed
/// within the tolerance window are canceled as payer and reassigned.
#[serde_as]
#[derive(Debug, Clone, serde::Deserialize)]
#[serde(deny_unknown_fields)]
pub struct LivenessCheckerConfig {
    /// Whether the liveness checker runs (default: off). Kept as written, so startup can tell a
    /// section that leaves it out from one that turns the checker off.
    #[serde(default)]
    pub enabled: Option<bool>,

    /// Interval between liveness checks in seconds (default: 300s / 5 min).
    #[serde_as(as = "serde_with::DurationSeconds<u64>")]
    #[serde(default = "default_liveness_checker_interval")]
    pub interval: Duration,

    /// Maximum tolerance window in days (default: 4).
    ///
    /// The actual threshold scales with the number of active agreements on the
    /// deployment: `min(active_count, max_tolerance_days)` days.
    #[serde(default = "default_liveness_checker_max_tolerance_days")]
    pub max_tolerance_days: u32,

    /// Timeout per indexer status HTTP request in seconds (default: 10s).
    #[serde_as(as = "serde_with::DurationSeconds<u64>")]
    #[serde(default = "default_liveness_checker_request_timeout")]
    pub request_timeout: Duration,

    /// Agreements to check per cycle, those longest without progress (default: 500). Every
    /// other indexer holding an accepted agreement adds 1 more, so all are asked each cycle.
    #[serde(default = "default_liveness_checker_batch_size")]
    pub batch_size: i64,

    /// Share of the indexers checked in a cycle that, when unreachable at once (status call
    /// failed, or missing from the network registry), stops abandoning agreements for
    /// unreachability, for at most `max_tolerance_days` days, since so many points to a fault on
    /// dipper's side (default: 0.5).
    #[serde(default = "default_liveness_checker_unreachable_trip_fraction")]
    pub unreachable_trip_fraction: f64,

    /// Fewest indexers checked in a cycle for that share to count; with fewer, 1 indexer going
    /// down is too large a share to tell apart from a fault on dipper's side (default: 3).
    #[serde(default = "default_liveness_checker_unreachable_trip_min_indexers")]
    pub unreachable_trip_min_indexers: usize,
}

fn default_liveness_checker_interval() -> Duration {
    Duration::from_secs(300)
}

fn default_liveness_checker_max_tolerance_days() -> u32 {
    4
}

fn default_liveness_checker_request_timeout() -> Duration {
    Duration::from_secs(10)
}

fn default_liveness_checker_batch_size() -> i64 {
    500
}

fn default_liveness_checker_unreachable_trip_fraction() -> f64 {
    0.5
}

fn default_liveness_checker_unreachable_trip_min_indexers() -> usize {
    3
}

impl LivenessCheckerConfig {
    /// Whether the checker runs: only when its section says so.
    pub fn is_enabled(&self) -> bool {
        self.enabled == Some(true)
    }

    /// Reject a trip share the breaker can't act on: at or below 0 it trips on every cycle with
    /// enough indexers, and above 1 it never trips. Not-a-number is neither, so it is refused too.
    /// A disabled checker uses none of it, so only an enabled one is checked.
    pub fn validate(&self) -> Result<(), String> {
        if !self.is_enabled() {
            return Ok(());
        }
        let fraction = self.unreachable_trip_fraction;
        if fraction.is_nan() || fraction <= 0.0 || fraction > 1.0 {
            return Err(format!(
                "unreachable_trip_fraction ({fraction}) must be above 0 and at most 1"
            ));
        }
        Ok(())
    }
}

impl Default for LivenessCheckerConfig {
    fn default() -> Self {
        Self {
            enabled: None,
            interval: default_liveness_checker_interval(),
            max_tolerance_days: default_liveness_checker_max_tolerance_days(),
            request_timeout: default_liveness_checker_request_timeout(),
            batch_size: default_liveness_checker_batch_size(),
            unreachable_trip_fraction: default_liveness_checker_unreachable_trip_fraction(),
            unreachable_trip_min_indexers: default_liveness_checker_unreachable_trip_min_indexers(),
        }
    }
}

/// Configuration for the DIPs info watcher, which alerts on, then blocks, an indexer holding an
/// accepted agreement that goes too long without a readable answer from its `/dips/info`.
#[serde_as]
#[derive(Debug, Clone, serde::Deserialize)]
#[serde(deny_unknown_fields)]
pub struct DipsInfoWatcherConfig {
    /// Whether the DIPs info watcher runs (default: off). Kept as written, so startup can tell
    /// a section that leaves it out from one that turns the watcher off.
    #[serde(default)]
    pub enabled: Option<bool>,

    /// Interval between checks in seconds (default: 300s / 5 min).
    #[serde_as(as = "serde_with::DurationSeconds<u64>")]
    #[serde(default = "default_dips_info_watcher_interval")]
    pub interval: Duration,

    /// Hours an indexer may go without a readable answer before the `dips_info_missing`
    /// alert (default: 24).
    #[serde(default = "default_dips_info_watcher_alert_after_hours")]
    pub alert_after_hours: u32,

    /// Hours an indexer may go without a readable answer before dipper blocks it, so IISA drops it
    /// and its agreements are replaced; must be above `alert_after_hours` (default: 48).
    #[serde(default = "default_dips_info_watcher_denylist_after_hours")]
    pub denylist_after_hours: u32,

    /// Timeout per `/dips/info` request in seconds (default: 10s).
    #[serde_as(as = "serde_with::DurationSeconds<u64>")]
    #[serde(default = "default_dips_info_watcher_request_timeout")]
    pub request_timeout: Duration,

    /// Most indexers asked at once (default: 16).
    #[serde(default = "default_dips_info_watcher_max_concurrent_requests")]
    pub max_concurrent_requests: usize,

    /// Share of the indexers checked in a cycle that, giving no readable answer at once, pauses
    /// counting missing time, since so many points to a fault on dipper's side or a release that
    /// changed the endpoint (default: 0.5).
    #[serde(default = "default_liveness_checker_unreachable_trip_fraction")]
    pub unreachable_trip_fraction: f64,

    /// Fewest indexers checked in a cycle for that share to count (default: 3).
    #[serde(default = "default_liveness_checker_unreachable_trip_min_indexers")]
    pub unreachable_trip_min_indexers: usize,
}

fn default_dips_info_watcher_interval() -> Duration {
    Duration::from_secs(300)
}

fn default_dips_info_watcher_alert_after_hours() -> u32 {
    24
}

fn default_dips_info_watcher_denylist_after_hours() -> u32 {
    48
}

fn default_dips_info_watcher_request_timeout() -> Duration {
    Duration::from_secs(10)
}

fn default_dips_info_watcher_max_concurrent_requests() -> usize {
    16
}

impl DipsInfoWatcherConfig {
    /// Whether the watcher runs: only when its section says so.
    pub fn is_enabled(&self) -> bool {
        self.enabled == Some(true)
    }

    /// Reject settings the watcher can't run with. A disabled watcher uses none of them, so only
    /// an enabled one is checked.
    pub fn validate(&self) -> Result<(), String> {
        if !self.is_enabled() {
            return Ok(());
        }
        if self.interval.is_zero() || self.interval > Duration::from_secs(24 * 3600) {
            return Err(format!(
                "interval ({}s) must be above 0 and at most 1 day",
                self.interval.as_secs()
            ));
        }
        if self.request_timeout.is_zero() {
            return Err("request_timeout must be above 0".to_string());
        }
        if self.alert_after_hours == 0 {
            return Err("alert_after_hours must be above 0".to_string());
        }
        if self.denylist_after_hours <= self.alert_after_hours {
            return Err(format!(
                "denylist_after_hours ({}) must be above alert_after_hours ({}), so an alert comes \
                 before the block",
                self.denylist_after_hours, self.alert_after_hours
            ));
        }
        if self.max_concurrent_requests == 0 {
            return Err("max_concurrent_requests must be above 0".to_string());
        }
        let fraction = self.unreachable_trip_fraction;
        if fraction.is_nan() || fraction <= 0.0 || fraction > 1.0 {
            return Err(format!(
                "unreachable_trip_fraction ({fraction}) must be above 0 and at most 1"
            ));
        }
        Ok(())
    }

    /// How long an indexer may go without a readable answer before it is alerted on.
    pub fn alert_after(&self) -> Duration {
        Duration::from_secs(u64::from(self.alert_after_hours) * 3600)
    }

    /// How long an indexer may go without a readable answer before dipper blocks it.
    pub fn denylist_after(&self) -> Duration {
        Duration::from_secs(u64::from(self.denylist_after_hours) * 3600)
    }
}

impl Default for DipsInfoWatcherConfig {
    fn default() -> Self {
        Self {
            enabled: None,
            interval: default_dips_info_watcher_interval(),
            alert_after_hours: default_dips_info_watcher_alert_after_hours(),
            denylist_after_hours: default_dips_info_watcher_denylist_after_hours(),
            request_timeout: default_dips_info_watcher_request_timeout(),
            max_concurrent_requests: default_dips_info_watcher_max_concurrent_requests(),
            unreachable_trip_fraction: default_liveness_checker_unreachable_trip_fraction(),
            unreachable_trip_min_indexers: default_liveness_checker_unreachable_trip_min_indexers(),
        }
    }
}

/// Configuration for the chain listener, which keeps dipper's agreement records in step with the
/// chain.
///
/// It polls the indexing-payments subgraph for agreements paid by the RecurringAgreementManager
/// whose on-chain state changed, and records each acceptance and cancellation. When an agreement
/// dipper rejected or cancelled shows up accepted on-chain, it queues a job that checks the chain
/// and, if the agreement is live, puts it back in line to be cancelled through the manager.
#[serde_as]
#[derive(custom_debug::CustomDebug, Clone, serde::Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ChainListenerConfig {
    /// Whether the chain listener runs (default: true). Only `false` turns it off, since without
    /// it dipper never learns that an indexer accepted or cancelled an agreement.
    #[serde(default = "default_chain_listener_enabled")]
    pub enabled: bool,

    /// The subgraph that indexes the SubgraphService's agreement events. Required while the
    /// listener runs; a section that only switches the listener off can leave it out.
    #[debug(with = debug_optional_endpoint)]
    #[serde(default)]
    #[serde_as(as = "Option<serde_with::DisplayFromStr>")]
    pub subgraph_endpoint: Option<SecretUrl>,

    /// API key for subgraph authentication (optional for local/test subgraphs).
    #[serde(default)]
    pub subgraph_api_key: Option<Hidden<String>>,

    /// Chain ID for state tracking (default: 42161 for Arbitrum One)
    #[serde(default = "default_chain_id")]
    pub chain_id: u64,

    /// Poll interval in seconds while any agreement is waiting to be accepted or is accepted
    /// (default: 30s). With none of those to watch, the listener polls every 300 seconds instead.
    ///
    /// Since subgraphs have some indexing latency, polling more frequently than ~30s provides
    /// diminishing returns.
    #[serde_as(as = "serde_with::DurationSeconds<u64>")]
    #[serde(default = "default_chain_listener_poll_interval")]
    pub poll_interval: Duration,

    /// Request timeout in seconds (default: 30)
    #[serde(default = "default_chain_listener_request_timeout")]
    #[serde_as(as = "serde_with::DurationSeconds")]
    pub request_timeout: Duration,

    /// Maximum retry attempts for transient failures (default: 3)
    #[serde(default = "default_chain_listener_max_retries")]
    pub max_retries: u32,

    /// Number of blocks at the tail of the chain that every poll re-reads,
    /// so a reorg that moves a state change across the cursor boundary is
    /// still picked up. Set to 0 to disable.
    #[serde(default = "default_chain_listener_reorg_buffer_blocks")]
    pub reorg_buffer_blocks: u32,

    /// How far ahead of the host's wall clock the subgraph's chain timestamp may sit before
    /// the response is rejected as corrupt (default 60s, for typical NTP drift). If the host
    /// clock lags, widen this along with `chain_ts_drift_tolerance_secs`.
    #[serde(default = "default_chain_listener_wall_clock_skew_tolerance_secs")]
    pub wall_clock_skew_tolerance_secs: u64,

    /// How far ahead of the host's wall clock the persisted chain timestamp,
    /// which drives agreement expiry, may be set. If the host clock lags the
    /// chain, widen this along with `wall_clock_skew_tolerance_secs`.
    #[serde(default = "default_chain_listener_chain_ts_drift_tolerance_secs")]
    pub chain_ts_drift_tolerance_secs: u64,

    /// Bypass every defense that compares chain timestamps against
    /// the host's wall clock. Intended exclusively for local-network
    /// testing, where `evm_increaseTime` deliberately advances chain
    /// time by hours or days while wall-clock stays put.
    ///
    /// When true:
    ///   * the subgraph timestamp skew check is skipped
    ///   * the chain timestamp drift cap is skipped
    ///   * agreement deadlines are computed from chain time instead
    ///     of wall time, so freshly created agreements do not appear
    ///     born-expired against an advanced chain
    ///
    /// MUST be false in production. With the flag on, a hostile
    /// subgraph can poison the persisted chain timestamp without
    /// restraint, prematurely expiring real agreements.
    #[serde(default)]
    pub bypass_chain_clock_defenses: bool,
}

impl ChainListenerConfig {
    /// The subgraph endpoint to poll when the listener is to run, or `None` when it is off.
    pub fn running_endpoint(&self) -> Option<&SecretUrl> {
        if self.enabled {
            self.subgraph_endpoint.as_ref()
        } else {
            None
        }
    }
}

fn default_chain_listener_enabled() -> bool {
    true
}

fn default_chain_id() -> u64 {
    42161 // Arbitrum One
}

fn default_chain_listener_poll_interval() -> Duration {
    Duration::from_secs(30)
}

fn default_chain_listener_request_timeout() -> Duration {
    Duration::from_secs(30)
}

fn default_chain_listener_max_retries() -> u32 {
    3
}

fn default_chain_listener_reorg_buffer_blocks() -> u32 {
    20
}

fn default_chain_listener_wall_clock_skew_tolerance_secs() -> u64 {
    60
}

fn default_chain_listener_chain_ts_drift_tolerance_secs() -> u64 {
    10
}

fn default_gas_price_multiplier() -> f64 {
    1.2
}

fn default_max_gas_price_gwei() -> u64 {
    100
}

/// Configuration for the on-chain transaction client.
///
/// This client sends transactions to the blockchain, such as calling
/// `cancelIndexingAgreementByPayer` on the SubgraphService contract.
/// It supports multiple RPC providers with automatic failover and retry.
#[serde_as]
#[derive(custom_debug::CustomDebug, Clone, serde::Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ChainClientConfig {
    /// Whether the chain client is enabled (default: false). Required in practice: dipper
    /// fetches the RecurringCollector's EIP-712 domain on-chain at startup and refuses to start
    /// unless this is `true` with at least one RPC provider — there is no chain-less mode.
    #[serde(default = "default_chain_client_enabled")]
    pub enabled: bool,

    /// List of RPC provider URLs (first is primary, rest are fallbacks).
    ///
    /// At least one provider is required when enabled. Providers are tried in order,
    /// rotating to the next on persistent failures.
    pub providers: Vec<SecretUrl>,

    /// Request timeout per RPC call in seconds (default: 10s, at most 12s). Every call here is a
    /// small one, so this is headroom rather than a working limit, and it multiplies with
    /// `max_retries`. It is held below the 15 seconds a dipper taking over waits for a broadcast
    /// attempt of the one it replaces.
    #[serde(default = "default_chain_client_request_timeout")]
    #[serde_as(as = "serde_with::DurationSeconds")]
    pub request_timeout: Duration,

    /// Maximum retry attempts before rotating to next provider (default: 3)
    ///
    /// Uses exponential backoff (1s, 2s, 4s...) between retries.
    #[serde(default = "default_chain_client_max_retries")]
    pub max_retries: u32,

    /// Seconds between background re-fetches of the RecurringCollector's
    /// EIP-712 signing domain (default: 3600). See `chain_client::eip5267`.
    #[serde(default = "default_domain_refresh_interval")]
    #[serde_as(as = "serde_with::DurationSeconds")]
    pub domain_refresh_interval: Duration,

    /// Gas price multiplier (default: 1.2)
    ///
    /// Applied to the estimated gas price to ensure timely inclusion.
    #[serde(default = "default_gas_price_multiplier")]
    pub gas_price_multiplier: f64,

    /// Maximum gas price in gwei (default: 100)
    ///
    /// Transactions will fail if the gas price exceeds this limit.
    #[serde(default = "default_max_gas_price_gwei")]
    pub max_gas_price_gwei: u64,

    /// Gas limit buffer multiplier (default: 2.0)
    ///
    /// The estimated gas is multiplied by this value, then bounded by
    /// floor and ceiling.
    #[serde(default = "default_gas_buffer_multiplier")]
    pub gas_buffer_multiplier: f64,

    /// Minimum gas limit floor (default: 100,000)
    ///
    /// Even if the estimate is lower, this floor is applied.
    #[serde(default = "default_gas_floor")]
    pub gas_floor: u64,

    /// Maximum gas addition above estimate (default: 200,000)
    ///
    /// The gas limit is capped at estimate + this value.
    #[serde(default = "default_gas_max_addition")]
    pub gas_max_addition: u64,
}

impl ChainClientConfig {
    /// The providers' URLs, keys and all, for connecting with. Never log them; log the
    /// providers themselves, which mask their keys.
    pub fn provider_urls(&self) -> Vec<Url> {
        self.providers
            .iter()
            .map(|url| url.expose().clone())
            .collect()
    }
}

fn default_chain_client_enabled() -> bool {
    false
}

pub(crate) fn default_chain_client_request_timeout() -> Duration {
    Duration::from_secs(10)
}

/// How much shorter than a takeover's wait for the old writer a broadcast attempt must be.
const REQUEST_TIMEOUT_MARGIN: Duration = Duration::from_secs(3);

impl ChainClientConfig {
    /// Refuses a request timeout a broadcast attempt could outlast a takeover by. A process that
    /// another one takes over from may have 1 attempt in flight, which the new writer waits for
    /// up to [`crate::writer::DRAIN_WAIT`] before it goes on; an attempt longer than that could
    /// still land afterwards.
    pub fn validate(&self) -> Result<(), String> {
        let longest = crate::writer::DRAIN_WAIT.saturating_sub(REQUEST_TIMEOUT_MARGIN);
        if self.request_timeout > longest {
            return Err(format!(
                "chain_client.request_timeout ({}s) must be at most {}s: a dipper taking over \
                 waits {}s for a broadcast attempt of the one it replaces, and an attempt can \
                 take as long as this timeout",
                self.request_timeout.as_secs(),
                longest.as_secs(),
                crate::writer::DRAIN_WAIT.as_secs(),
            ));
        }
        Ok(())
    }
}

fn default_domain_refresh_interval() -> Duration {
    Duration::from_secs(3600)
}

pub(crate) fn default_chain_client_max_retries() -> u32 {
    3
}

fn default_gas_buffer_multiplier() -> f64 {
    2.0
}

fn default_gas_floor() -> u64 {
    100_000
}

fn default_gas_max_addition() -> u64 {
    200_000
}

#[serde_as]
#[derive(Debug, serde::Deserialize)]
#[serde(deny_unknown_fields)]
pub struct DipsAgreementConfig {
    /// The data service address (SubgraphService contract).
    pub data_service: Address,
    /// The RecurringCollector contract address. Dipper reads its EIP-712 domain at startup and
    /// names it as the collector when it offers and cancels agreements through the
    /// RecurringAgreementManager; an offer goes on-chain only after the indexer accepts the
    /// gRPC proposal.
    pub recurring_collector: Address,
    /// The RecurringAgreementManager contract address. The manager is the
    /// on-chain payer; dipper routes every offer and cancel through it.
    pub recurring_agreement_manager: Address,
    /// Flat per-agreement payment ceiling (GRT per 30 days). Applied to every
    /// RCA regardless of chain. Drives the RCA's `maxOngoingTokensPerSecond`
    /// (as a rate). `maxInitialTokens` is hard-coded to zero in v1 of the
    /// pricing system, so this value alone determines the on-chain monthly
    /// ceiling. Every base-price ceiling and `pricing_table` price must sit at
    /// or below it, as the contract refuses an agreement priced above its cap.
    ///
    /// Per-chain variation is left to `max_grt_per_30_days` (selection filter
    /// on the indexer's advertised base price). The on-chain cap is flat
    /// because the entity-driven component of an indexer's actual claim
    /// dominates the per-chain base rate at large subgraph sizes anyway.
    #[serde(default = "default_max_agreement_grt_per_30_days")]
    pub max_agreement_grt_per_30_days: f64,
    /// Maximum seconds per collection.
    pub max_seconds_per_collection: u32,
    /// Minimum seconds per collection.
    pub min_seconds_per_collection: u32,
    /// Agreement duration in seconds. Must be left out or `null`, which makes agreements
    /// open-ended (`u64::MAX` on-chain): dipper does not act on an agreement reaching its end,
    /// so [`Self::validate`] refuses any number here.
    pub duration_seconds: Option<u64>,
    /// Deadline duration in seconds (how long the indexer has to accept on-chain).
    #[serde(default = "default_deadline_seconds")]
    pub deadline_seconds: u64,

    /// Per-chain pricing table.
    ///
    /// Deprecated: When IISA returns per-indexer prices, this table is only used as
    /// fallback for indexers without advertised prices.
    #[serde(default)]
    pub pricing_table: BTreeMap<ChainId, ChainPrices>,

    /// Maximum GRT per 30 days Dipper will pay, per network (by chain name).
    ///
    /// Used as a ceiling when requesting indexers from IISA. Indexers asking
    /// more than the ceiling for their chain are excluded from selection.
    /// Left out, each chain's ceiling follows indexer-rs (see `suggested_minimums`).
    #[serde(default)]
    pub max_grt_per_30_days: Option<BTreeMap<String, f64>>,

    /// Maximum GRT per 30 days Dipper will pay on a chain with no entry in
    /// `max_grt_per_30_days`, so every chain has a base-price ceiling. Left out,
    /// it is the highest default chain ceiling, and follows indexer-rs with them.
    #[serde(default)]
    pub fallback_max_grt_per_30_days: Option<f64>,

    /// Maximum GRT per billion entities per 30 days Dipper will pay, on every chain.
    ///
    /// Sent to IISA, which excludes indexers advertising a higher per-entity price.
    #[serde(default = "default_max_grt_per_billion_entities_per_30_days")]
    pub max_grt_per_billion_entities_per_30_days: f64,

    /// Number of days to look back for declined indexers (standard exclusion). Covers
    /// CanceledByIndexer, AbandonedByIndexer and structurally persistent rejections
    /// (UNSUPPORTED_NETWORK, MANIFEST_TOO_LARGE). An offer that reached the chain and expired
    /// benches for 1 day, then 7 days for a 2nd miss in a row, then this; none longer than this,
    /// so 0 turns them off too. Default: 30 days.
    #[serde(default = "default_declined_indexer_lookback_days")]
    pub declined_indexer_lookback_days: i32,

    /// Number of days to look back for PRICE_TOO_LOW rejections.
    ///
    /// Shorter window because IISA refreshes price data daily. Once new prices
    /// are available, the indexer should be reconsidered. Default: 1 day.
    #[serde(default = "default_price_rejection_lookback_days")]
    pub price_rejection_lookback_days: i32,

    /// Minutes to look back for transient rejections: reasons that clear on
    /// their own (capacity, availability) or dipper-side faults (invalid
    /// signature, replay). Default 5 minutes; the alias accepts the older key.
    #[serde(
        default = "default_transient_rejection_lookback_minutes",
        alias = "signer_rejection_lookback_minutes"
    )]
    pub transient_rejection_lookback_minutes: i32,

    /// Days to look back for rejections with an unspecified, unknown or missing reason, which may
    /// clear within a day but aren't a quick transient blip. Default: 1 day. `SENDER_NOT_TRUSTED`
    /// has a bench of its own, on every deployment, that this does not set.
    #[serde(default = "default_uncertain_rejection_lookback_days")]
    pub uncertain_rejection_lookback_days: i32,

    /// Days to skip an indexer on every deployment of a chain after it failed to respond
    /// to a proposal there (status `Unresponsive`). Default: 1 day.
    #[serde(default = "default_unresponsive_indexer_lookback_days")]
    pub unresponsive_indexer_lookback_days: i32,

    /// Minutes between test offers to an indexer that let 2 rounds of offers lapse since it last
    /// accepted one; it gets no other offer until it accepts again. Default: 60.
    #[serde(default = "default_non_accepting_test_interval_minutes")]
    pub non_accepting_test_interval_minutes: i32,

    /// Fraction of a chain's DIPs-accepting pool that must be unresponsive before the
    /// breaker trips and suppresses that chain's unresponsive exclusion. Default 0.50.
    #[serde(default = "default_mass_unresponsive_trip_fraction")]
    pub mass_unresponsive_trip_fraction: f64,

    /// Fraction the unresponsive pool must fall back under before exclusions resume
    /// (hysteresis dead-band with the trip fraction). Default 0.25.
    #[serde(default = "default_mass_unresponsive_reset_fraction")]
    pub mass_unresponsive_reset_fraction: f64,

    /// Max age (hours) of IISA's DIPs-accepting snapshot before it's too stale to
    /// drive the breaker; a stale snapshot never trips it. Default 48.
    #[serde(default = "default_dips_accepting_snapshot_max_age_hours")]
    pub dips_accepting_snapshot_max_age_hours: i64,

    /// How long (seconds) dipper caches IISA's DIPs-accepting set, so a burst of
    /// reassessments doesn't re-query the same daily snapshot. Default 300.
    #[serde(default = "default_dips_accepting_cache_ttl_seconds")]
    pub dips_accepting_cache_ttl_seconds: u64,

    /// Cap on agreements a single indexer may hold in-flight (created but not
    /// yet accepted on-chain) before dipper withholds new offers to it. Default
    /// 5; explicit null removes the cap; 0 pauses new offers to every indexer.
    #[serde(default = "default_max_in_flight_offers_per_indexer")]
    pub max_in_flight_offers_per_indexer: Option<u32>,

    /// Cap on agreements in-flight (created but not yet accepted on-chain)
    /// across all indexers before dipper withholds new offers. Default 100;
    /// explicit null removes the cap; 0 pauses all new offers.
    #[serde(default = "default_max_in_flight_offers_total")]
    pub max_in_flight_offers_total: Option<u32>,
}

/// Mirrors MIN_SECONDS_COLLECTION_WINDOW in RecurringCollector.sol, which has no
/// getter, so re-check it when bumping the contracts pin. Drift stays loud at
/// runtime: offers revert with the contract's live bound in the decoded reason.
const MIN_SECONDS_COLLECTION_WINDOW: u64 = 600;

impl DipsAgreementConfig {
    /// Reject a configuration the protocol-managed path cannot run with: dipper
    /// drives everything through the RecurringAgreementManager, so a zero manager
    /// address means nothing to call. Any future config reload must revalidate too.
    pub fn validate(&self) -> Result<(), String> {
        if self.recurring_agreement_manager == Address::ZERO {
            return Err(
                "recurring_agreement_manager must be set to a non-zero address".to_string(),
            );
        }
        // Every offer's on-chain payment limit comes from this, so 0, a negative or NaN would offer
        // indexers nothing and infinity would lift the limit; refuse to start instead.
        let agreement_cap = self.max_agreement_grt_per_30_days;
        if !(agreement_cap.is_finite() && agreement_cap > 0.0) {
            return Err(format!(
                "max_agreement_grt_per_30_days ({agreement_cap}) must be a positive number"
            ));
        }
        // IISA drops every indexer priced above this per entity, so a cap of 0 shuts out every
        // priced indexer, and a negative or non-finite one makes IISA reject the request or
        // ignore the cap; refuse to start instead.
        let entity_ceiling = self.max_grt_per_billion_entities_per_30_days;
        if !(entity_ceiling.is_finite() && entity_ceiling > 0.0) {
            return Err(format!(
                "max_grt_per_billion_entities_per_30_days ({entity_ceiling}) must be a positive number"
            ));
        }
        // A chain's cap of 0 excludes every priced indexer there, and IISA refuses a negative
        // one, which dipper takes for an outage and retries forever; refuse to start instead.
        for (chain, cap) in self.max_grt_per_30_days.iter().flatten() {
            if !(cap.is_finite() && *cap > 0.0) {
                return Err(format!(
                    "max_grt_per_30_days for chain {chain} ({cap}) must be a positive number"
                ));
            }
        }
        if let Some(fallback) = self.fallback_max_grt_per_30_days
            && !(fallback.is_finite() && fallback > 0.0)
        {
            return Err(format!(
                "fallback_max_grt_per_30_days ({fallback}) must be a positive number"
            ));
        }
        self.validate_prices_within_agreement_cap()?;
        // A test offer due at once means an indexer that stopped accepting is never held back.
        if self.non_accepting_test_interval_minutes <= 0 {
            return Err(format!(
                "non_accepting_test_interval_minutes ({}) must be positive",
                self.non_accepting_test_interval_minutes
            ));
        }
        if self.mass_unresponsive_reset_fraction >= self.mass_unresponsive_trip_fraction {
            return Err(format!(
                "mass_unresponsive_reset_fraction ({}) must be below mass_unresponsive_trip_fraction ({})",
                self.mass_unresponsive_reset_fraction, self.mass_unresponsive_trip_fraction
            ));
        }
        // A per-indexer cap above the global cap can never bind; reject the
        // contradiction. A total of 0 is a deliberate pause (nothing binds
        // beyond it), so the ordering check only applies to a positive total.
        if let (Some(per_indexer), Some(total)) = (
            self.max_in_flight_offers_per_indexer,
            self.max_in_flight_offers_total,
        ) && total > 0
            && per_indexer > total
        {
            return Err(format!(
                "max_in_flight_offers_per_indexer ({per_indexer}) must not exceed max_in_flight_offers_total ({total})"
            ));
        }
        // The RecurringCollector refuses terms that break its collection window
        // rules, so every offer built from such a config reverts at gas
        // estimation and no agreement can ever form; refuse to start instead.
        let min = u64::from(self.min_seconds_per_collection);
        let max = u64::from(self.max_seconds_per_collection);
        if max <= min || max - min < MIN_SECONDS_COLLECTION_WINDOW {
            return Err(format!(
                "max_seconds_per_collection ({max}) must exceed min_seconds_per_collection \
                 ({min}) by at least the RecurringCollector minimum collection window of \
                 {MIN_SECONDS_COLLECTION_WINDOW} seconds"
            ));
        }
        // Nothing in dipper acts on an agreement's end: one that reached it would keep its slot,
        // with its indexer unpaid and never replaced. Agreements end by cancellation instead.
        if let Some(duration) = self.duration_seconds {
            return Err(format!(
                "duration_seconds ({duration}) must be left out or null: dipper only supports \
                 open-ended agreements, and would never replace an indexer whose agreement had \
                 reached its end"
            ));
        }
        Ok(())
    }

    /// The contract refuses an agreement whose base price per second is above its cap, and dipper
    /// offers base prices up to each ceiling and table prices as they stand, so a base price
    /// allowed above the cap makes offers no indexer can accept, then benches the indexers for
    /// missing them. Prices are compared in wei per second, rounded up as dipper rounds them,
    /// since that is what the contract compares. The per-entity price is not checked: nothing
    /// checks it at acceptance, and what it adds depends on the deployment's entity count, which
    /// the config can't know. Collection still pays at most the cap per second for the base and
    /// per-entity parts together.
    fn validate_prices_within_agreement_cap(&self) -> Result<(), String> {
        let cap_grt = self.max_agreement_grt_per_30_days;
        let cap = crate::worker::grt_per_30_days_to_wei_per_second(cap_grt);
        // A setting left out is checked at the default dipper starts with.
        let chains = self.max_grt_per_30_days.clone();
        let fallback = self.fallback_max_grt_per_30_days;
        let ceilings = chains
            .unwrap_or_else(default_max_grt_per_30_days)
            .into_iter()
            .map(|(chain, ceiling)| (format!("max_grt_per_30_days for chain {chain}"), ceiling))
            .chain(std::iter::once((
                "fallback_max_grt_per_30_days".to_string(),
                fallback.unwrap_or_else(default_fallback_max_grt_per_30_days),
            )));
        for (name, ceiling) in ceilings {
            if crate::worker::grt_per_30_days_to_wei_per_second(ceiling) > cap {
                return Err(format!(
                    "{name} ({ceiling}) is above max_agreement_grt_per_30_days ({cap_grt}): \
                     indexers can't accept an agreement priced above its cap"
                ));
            }
        }
        for (chain_id, prices) in &self.pricing_table {
            if prices.tokens_per_second > cap {
                return Err(format!(
                    "pricing_table tokens_per_second for chain {chain_id} ({}) is above \
                     max_agreement_grt_per_30_days ({cap_grt}), which is {cap} wei per second: \
                     indexers can't accept an agreement priced above its cap",
                    prices.tokens_per_second
                ));
            }
        }
        Ok(())
    }
}

fn default_deadline_seconds() -> u64 {
    600
}

/// The minimum GRT per 30 days indexer-rs suggests for each chain of the initial DIPs rollout.
/// Only the starting value: dipper fetches the table indexer-rs publishes and follows it. This
/// copy stands in until a fetched table is taken, and that first one is not held to it.
const INDEXER_RS_MIN_GRT_PER_30_DAYS: &[(&str, f64)] = &[
    ("arbitrum-one", 450.0),
    ("matic", 300.0),
    ("avalanche", 225.0),
    ("bsc", 200.0),
    ("base", 80.0),
    ("mainnet", 45.0),
    ("optimism", 30.0),
    ("base-sepolia", 15.0),
    ("sepolia", 5.0),
];

/// How many times a chain's suggested minimum an indexer may ask before it is left out of
/// selection. It sets no payment: an agreement pays the price IISA reports for its indexer,
/// or the `pricing_table` one, which `max_agreement_grt_per_30_days` bounds.
pub const PAYMENT_CEILING_MULTIPLIER: f64 = 4.0;

/// The suggested minimums built into this release, by chain name.
pub fn built_in_minimums() -> Minimums {
    INDEXER_RS_MIN_GRT_PER_30_DAYS
        .iter()
        .map(|(name, min)| ((*name).to_string(), *min))
        .collect()
}

/// Default selection ceiling: 4 times the indexer-rs minimum per chain.
fn default_max_grt_per_30_days() -> BTreeMap<String, f64> {
    built_in_minimums()
        .into_iter()
        .map(|(name, min)| (name, default_ceiling(min)))
        .collect()
}

/// Default ceiling for chains outside the rollout set: the highest of the default chain
/// ceilings, whatever `max_grt_per_30_days` an operator configures.
fn default_fallback_max_grt_per_30_days() -> f64 {
    default_fallback_ceiling(&built_in_minimums())
}

/// The minimum GRT per billion entities per 30 days that indexer-rs suggests, on every chain.
const INDEXER_RS_MIN_GRT_PER_BILLION_ENTITIES_PER_30_DAYS: f64 = 200.0;

/// Default per-entity ceiling: the same multiple of the indexer-rs minimum as the base ceilings.
fn default_max_grt_per_billion_entities_per_30_days() -> f64 {
    INDEXER_RS_MIN_GRT_PER_BILLION_ENTITIES_PER_30_DAYS * PAYMENT_CEILING_MULTIPLIER
}

/// Default per-agreement payment ceiling (GRT per 30 days).
///
/// 20,000 GRT/30d covers any subgraph up to roughly 30 billion entities at
/// the ~600 GRT/billion-entities indexer-pricing baseline (~0.72 KB per
/// entity, ~22 TB at 30B). Operators with subgraphs in the long tail
/// beyond that should bump this value in their own configmap.
fn default_max_agreement_grt_per_30_days() -> f64 {
    20_000.0
}

fn default_declined_indexer_lookback_days() -> i32 {
    30
}

fn default_price_rejection_lookback_days() -> i32 {
    1
}

fn default_transient_rejection_lookback_minutes() -> i32 {
    5
}

fn default_uncertain_rejection_lookback_days() -> i32 {
    1
}

fn default_unresponsive_indexer_lookback_days() -> i32 {
    1
}

fn default_non_accepting_test_interval_minutes() -> i32 {
    60
}

fn default_mass_unresponsive_trip_fraction() -> f64 {
    0.50
}

fn default_mass_unresponsive_reset_fraction() -> f64 {
    0.25
}

fn default_dips_accepting_snapshot_max_age_hours() -> i64 {
    48
}

fn default_dips_accepting_cache_ttl_seconds() -> u64 {
    300
}

fn default_max_in_flight_offers_per_indexer() -> Option<u32> {
    Some(5)
}

fn default_max_in_flight_offers_total() -> Option<u32> {
    Some(100)
}

/// Per-chain pricing for indexing agreements.
#[serde_as]
#[derive(Debug, serde::Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ChainPrices {
    /// Tokens per second (base rate) in wei GRT.
    #[serde_as(as = "serde_with::DisplayFromStr")]
    pub tokens_per_second: U256,
    /// Tokens per entity per second in wei GRT.
    #[serde_as(as = "serde_with::DisplayFromStr")]
    pub tokens_per_entity_per_second: U256,
}

/// Gateway operator API configuration. Authenticates via EIP-712 signatures.
#[serde_as]
#[derive(Debug, serde::Deserialize)]
#[serde(deny_unknown_fields)]
pub struct AdminRpcConfig {
    /// The RPC server listen address.
    #[serde_as(as = "serde_with::DisplayFromStr")]
    pub listen_addr: std::net::SocketAddr,

    /// Authorized gateway operator addresses (e.g., Graph Studio).
    ///
    /// Allow each address on only 1 dipper per chain. A request is signed for the chain a dipper
    /// serves, not for the dipper, so a second dipper on that chain allowing the same address
    /// would accept a request that was sent to the first.
    #[serde_as(as = "serde_with::SetLastValueWins<_>")]
    pub gateway_operator_allowlist: BTreeSet<Address>,
}

/// The database configuration
#[serde_as]
#[derive(custom_debug::CustomDebug, serde::Deserialize)]
#[serde(deny_unknown_fields)]
pub struct DbConfig {
    /// The PostgreSQL database URL
    ///
    /// The URL should be in the format `postgres://<host>:<port>/<database>`. Its query string
    /// sets the connection's TLS. `sslmode=verify-full` encrypts and checks that the server's
    /// certificate is signed by a trusted CA and names the host in the URL; use it with a name the
    /// certificate covers. `verify-ca` checks the signature but not the name, as libpq does; use
    /// it for a server whose certificate does not name the host in the URL, such as a Cloud SQL
    /// private-IP instance, whose certificate names only its DNS name with a trailing dot, which
    /// `verify-full` never accepts. `sslrootcert=<path>` adds a CA to trust, such as a managed
    /// database's server CA, to the public roots dipper trusts anyway; dipper reads the file once,
    /// so restart it after replacing the file. `verify-ca` needs it, and is the weaker of the 2 even
    /// so: it takes a certificate for any name from those public roots as well.
    ///
    /// Startup refuses a URL that leads off this machine without 1 of those 2 modes, as every
    /// other mode lets whoever answers pass for the database: see `allow_unverified_server`.
    #[debug(with = debug_database)]
    #[serde_as(as = "serde_with::DisplayFromStr")]
    pub url: Url,

    /// The database auth username
    pub username: String,

    /// The database auth password. Leave it out for a database that asks for none, such as one
    /// reached through the Cloud SQL Auth Proxy with automatic IAM database authentication, where
    /// the proxy's identity stands in for a password. Without it, dipper sets no password of its
    /// own: the Postgres driver may still find one in `PGPASSWORD` or `~/.pgpass`, and answers a
    /// server that asks for one with an empty password.
    #[serde(default)]
    pub password: Option<Hidden<String>>,

    /// The maximum number of connections to the database
    #[serde(default)]
    pub max_connections: Option<u32>,

    /// How long, in seconds, dipper keeps trying at startup to reach the database before it
    /// gives up and exits (default: 120), so a database restarting or failing over as dipper
    /// starts is waited for. A server that answers with a refusal, such as a wrong password or a
    /// missing database, is not retried.
    #[serde(default = "default_db_connect_wait")]
    #[serde_as(as = "serde_with::DurationSeconds")]
    pub connect_wait: Duration,

    /// Whether to connect to a database on another machine without checking its certificate
    /// (default: false). Anyone on the network between could then read the password and answer in
    /// the database's place, so turn it on only for a network you trust, such as a test one.
    #[serde(default)]
    pub allow_unverified_server: bool,
}

fn default_db_connect_wait() -> Duration {
    Duration::from_secs(120)
}

/// The indexer URLs service configuration
#[serde_as]
#[derive(custom_debug::CustomDebug, serde::Deserialize)]
#[serde(deny_unknown_fields)]
pub struct IndexerUrlsConfig {
    /// The indexing-payments subgraph query endpoint used to look up
    /// registered indexer URLs. Same form as `chain_listener.subgraph_endpoint`:
    /// a full query URL, gateway-served or self-hosted.
    #[debug(with = debug_secret_endpoint)]
    #[serde_as(as = "serde_with::DisplayFromStr")]
    pub subgraph_endpoint: SecretUrl,

    /// Bearer token for the endpoint (needed for gateway-served subgraphs)
    #[serde(default)]
    pub api_key: Option<Hidden<String>>,

    /// The update interval for the indexer URL lookup service
    #[serde_as(as = "serde_with::DurationSeconds")]
    pub update_interval: Duration,

    /// Boot even if the subgraph reports 0 registered indexers, instead of
    /// exiting after the startup retries. For environments that come up before
    /// any indexer has registered (e.g. local networks); leave off elsewhere.
    #[serde(default)]
    pub allow_empty_at_startup: bool,

    /// Call indexers at addresses that are not public too, such as `10.0.0.5` or `localhost`.
    /// For local networks whose indexers sit at private addresses; leave off elsewhere, so no
    /// indexer can point dipper at a service inside its own network.
    #[serde(default)]
    pub allow_private_addresses: bool,
}

/// The configuration for the signer
#[serde_as]
#[derive(Debug, serde::Deserialize)]
#[serde(deny_unknown_fields)]
pub struct SignerConfig {
    /// The signing key to use for authentication
    #[serde_as(as = "HiddenSecretKeyAsHexStr")]
    pub secret_key: Hidden<SecretKey>,

    /// The signer chain ID (protocol chain), e.g. `eip155:42161` (Arbitrum One)
    pub chain_id: ChainId,

    /// How long, in seconds, dipper sends no offers after its key is granted the agreement-manager
    /// role (default: 3600). Indexers on indexer-rs's defaults take up to 35 minutes to trust a new
    /// key, and one refusing it is benched. 0 sends offers straight away.
    #[serde(default = "default_new_key_wait")]
    #[serde_as(as = "serde_with::DurationSeconds")]
    pub new_key_wait: Duration,
}

fn default_new_key_wait() -> Duration {
    Duration::from_secs(3_600)
}

/// Runtime indexing agreement configuration.
#[derive(Debug)]
pub struct IndexingAgreementConfig {
    /// The data service address (SubgraphService contract).
    pub data_service: Address,
    /// The RecurringCollector contract address.
    pub recurring_collector: Address,
    /// The RecurringAgreementManager address (the on-chain payer).
    pub recurring_agreement_manager: Address,
    /// Flat per-agreement payment ceiling (GRT per 30 days). Drives the RCA's
    /// `maxOngoingTokensPerSecond` (as a rate); `maxInitialTokens` is
    /// hard-coded to zero in v1. Applied to every agreement regardless of
    /// chain.
    pub max_agreement_grt_per_30_days: f64,
    /// Maximum seconds per collection.
    pub max_seconds_per_collection: u32,
    /// Minimum seconds per collection.
    pub min_seconds_per_collection: u32,
    /// Agreement duration in seconds.
    pub duration_seconds: u64,
    /// Deadline duration in seconds.
    pub deadline_seconds: u64,
    /// Base-price ceiling per chain (GRT per 30 days), and for a chain with none of its own.
    pub base_price_ceilings: Arc<BasePriceCeilings>,
    /// Payment ceiling for entity pricing (GRT per billion entities per 30 days).
    pub max_grt_per_billion_entities_per_30_days: f64,
    /// Number of days to look back for declined indexers (standard exclusion).
    pub declined_indexer_lookback_days: i32,
    /// Number of days to look back for PRICE_TOO_LOW rejections.
    pub price_rejection_lookback_days: i32,
    /// Number of minutes to look back for transient rejections.
    pub transient_rejection_lookback_minutes: i32,
    /// Number of days to look back for rejections with an unspecified, unknown or missing reason.
    pub uncertain_rejection_lookback_days: i32,
    /// Number of days to skip an unresponsive indexer on every deployment of the chain.
    pub unresponsive_indexer_lookback_days: i32,
    /// Minutes between test offers to an indexer that stopped accepting offers.
    pub non_accepting_test_interval_minutes: i32,
    /// Breaker trip fraction (see `DipsAgreementConfig`).
    pub mass_unresponsive_trip_fraction: f64,
    /// Breaker reset fraction.
    pub mass_unresponsive_reset_fraction: f64,
    /// Max age (hours) of the DIPs-accepting snapshot before it's too stale to trip.
    pub dips_accepting_snapshot_max_age_hours: i64,
    /// TTL (seconds) for caching the DIPs-accepting set.
    pub dips_accepting_cache_ttl_seconds: u64,
    /// Per-indexer in-flight (created but unaccepted) offer cap; None removes
    /// the cap and 0 pauses new offers.
    pub max_in_flight_offers_per_indexer: Option<u32>,
    /// Global in-flight (created but unaccepted) offer cap; None removes the
    /// cap and 0 pauses all new offers.
    pub max_in_flight_offers_total: Option<u32>,
}

#[cfg(test)]
impl IndexingAgreementConfig {
    /// Addresses and limits all set to 0, with permissive breaker and cache settings, for tests
    /// to adjust the fields they care about. The agreement, fallback and per-entity price caps
    /// keep their defaults, since dipper refuses to start with any of them at 0.
    pub fn for_tests() -> Self {
        Self {
            data_service: Address::ZERO,
            recurring_collector: Address::ZERO,
            recurring_agreement_manager: Address::ZERO,
            max_agreement_grt_per_30_days: default_max_agreement_grt_per_30_days(),
            max_seconds_per_collection: 0,
            min_seconds_per_collection: 0,
            duration_seconds: 0,
            deadline_seconds: 0,
            base_price_ceilings: Arc::new(BasePriceCeilings::new(
                Some(BTreeMap::new()),
                None,
                built_in_minimums(),
            )),
            max_grt_per_billion_entities_per_30_days:
                default_max_grt_per_billion_entities_per_30_days(),
            declined_indexer_lookback_days: 0,
            price_rejection_lookback_days: 0,
            transient_rejection_lookback_minutes: 0,
            uncertain_rejection_lookback_days: 0,
            unresponsive_indexer_lookback_days: 0,
            non_accepting_test_interval_minutes: default_non_accepting_test_interval_minutes(),
            mass_unresponsive_trip_fraction: 0.5,
            mass_unresponsive_reset_fraction: 0.25,
            dips_accepting_snapshot_max_age_hours: 48,
            dips_accepting_cache_ttl_seconds: 300,
            max_in_flight_offers_per_indexer: None,
            max_in_flight_offers_total: None,
        }
    }
}

/// Per-chain pricing for indexing agreements (runtime).
#[derive(Debug)]
pub struct IndexingAgreementChainPrices {
    /// Tokens per second (base rate) in wei GRT.
    pub tokens_per_second: U256,
    /// Tokens per entity per second in wei GRT.
    pub tokens_per_entity_per_second: U256,
}

impl IndexingAgreementConfig {
    /// The base-price ceiling for a chain: its own entry, or the fallback when it has none.
    pub fn max_grt_per_30_days_for(&self, chain: &str) -> f64 {
        self.base_price_ceilings.for_chain(chain)
    }
}

impl DipsAgreementConfig {
    /// The agreement settings and the per-chain prices the service runs with, built from the
    /// DIPs section of the config file.
    pub fn into_runtime(
        self,
    ) -> (
        Arc<IndexingAgreementConfig>,
        Arc<BTreeMap<ChainId, IndexingAgreementChainPrices>>,
    ) {
        let config = IndexingAgreementConfig {
            data_service: self.data_service,
            recurring_collector: self.recurring_collector,
            recurring_agreement_manager: self.recurring_agreement_manager,
            max_agreement_grt_per_30_days: self.max_agreement_grt_per_30_days,
            max_seconds_per_collection: self.max_seconds_per_collection,
            min_seconds_per_collection: self.min_seconds_per_collection,
            duration_seconds: self.duration_seconds.unwrap_or(u64::MAX),
            deadline_seconds: self.deadline_seconds,
            base_price_ceilings: Arc::new(BasePriceCeilings::new(
                self.max_grt_per_30_days,
                self.fallback_max_grt_per_30_days,
                built_in_minimums(),
            )),
            max_grt_per_billion_entities_per_30_days: self.max_grt_per_billion_entities_per_30_days,
            declined_indexer_lookback_days: self.declined_indexer_lookback_days,
            price_rejection_lookback_days: self.price_rejection_lookback_days,
            transient_rejection_lookback_minutes: self.transient_rejection_lookback_minutes,
            uncertain_rejection_lookback_days: self.uncertain_rejection_lookback_days,
            unresponsive_indexer_lookback_days: self.unresponsive_indexer_lookback_days,
            non_accepting_test_interval_minutes: self.non_accepting_test_interval_minutes,
            mass_unresponsive_trip_fraction: self.mass_unresponsive_trip_fraction,
            mass_unresponsive_reset_fraction: self.mass_unresponsive_reset_fraction,
            dips_accepting_snapshot_max_age_hours: self.dips_accepting_snapshot_max_age_hours,
            dips_accepting_cache_ttl_seconds: self.dips_accepting_cache_ttl_seconds,
            max_in_flight_offers_per_indexer: self.max_in_flight_offers_per_indexer,
            max_in_flight_offers_total: self.max_in_flight_offers_total,
        };
        let prices = self
            .pricing_table
            .into_iter()
            .map(|(chain_id, prices)| {
                (
                    chain_id,
                    IndexingAgreementChainPrices {
                        tokens_per_second: prices.tokens_per_second,
                        tokens_per_entity_per_second: prices.tokens_per_entity_per_second,
                    },
                )
            })
            .collect();
        (Arc::new(config), Arc::new(prices))
    }
}

/// Runtime configuration for the event streaming.
#[derive(Debug, Clone, serde::Deserialize)]
#[serde(deny_unknown_fields)]
pub struct EventStreamingConfig {
    /// Enable/disable event emission
    #[serde(default)]
    pub enabled: bool,

    /// Maximum number of events to buffer before applying backpressure.
    #[serde(default = "default_event_queue_capacity")]
    pub event_queue_capacity: NonZeroUsize,

    /// Kafka-specific configuration.
    #[serde(default)]
    pub kafka: Option<KafkaConfig>,
}

impl Default for EventStreamingConfig {
    fn default() -> Self {
        Self {
            enabled: false,
            event_queue_capacity: default_event_queue_capacity(),
            kafka: None,
        }
    }
}

impl EventStreamingConfig {
    /// Reject a configuration that says events are on but gives the emitter no
    /// broker to send to. A disabled-emitter fallback would stamp every emission
    /// marker as sent (durable emits no-op Ok), permanently consuming the events.
    pub fn validate(&self) -> Result<(), String> {
        if self.enabled && self.kafka.is_none() {
            return Err(
                "event_streaming_config.enabled is true but no kafka section is configured"
                    .to_string(),
            );
        }
        // 0 makes every connect time out at once, and the retries that follow blame the brokers.
        if self
            .kafka
            .as_ref()
            .is_some_and(|kafka| kafka.connect_timeout_secs == 0)
        {
            return Err(
                "event_streaming_config.kafka.connect_timeout_secs must be at least 1".to_string(),
            );
        }
        if let Some(Err(err)) = self
            .kafka
            .as_ref()
            .map(KafkaConfig::check_login_is_encrypted)
        {
            return Err(format!("event_streaming_config.kafka: {err}"));
        }
        Ok(())
    }
}

#[expect(
    clippy::expect_used,
    reason = "predates this lint; fix when next touched"
)]
pub fn default_event_queue_capacity() -> NonZeroUsize {
    NonZeroUsize::new(1024).expect("default event queue capacity is non-zero")
}

/// Configuration for the Studio indexing request consumer, which reads
/// subgraph indexing request events from a Redpanda topic and applies them
/// through the same path as the admin RPC.
#[serde_as]
#[derive(Debug, Clone, serde::Deserialize)]
#[serde(deny_unknown_fields)]
pub struct IndexingRequestConsumerConfig {
    /// Whether the consumer runs (default: false). Until Studio sends `indexed_network_caip2id`
    /// every request is skipped for good. The first switch-on applies every record the topic
    /// still holds, oldest first, so switch on when Studio starts sending the field, not later.
    #[serde(default)]
    pub enabled: bool,

    /// Kafka connection settings and the topic Studio produces on. The topic has no default.
    /// A wrong name, like brokers that are down, is alerted on while dipper runs on without
    /// the consumer, which keeps trying; settings that can never connect are refused at start.
    pub kafka: KafkaConsumerConfig,

    /// The identity recorded as the requester on consumed requests, since
    /// Kafka messages carry no signature to recover one from. Use the address
    /// that opens requests over the admin RPC, so both doors share request rows.
    pub requested_by: Address,

    /// How long a fetch waits server-side for new records before returning
    /// empty, in seconds (default: 5).
    #[serde_as(as = "serde_with::DurationSeconds<u64>")]
    #[serde(default = "default_indexing_request_consumer_max_wait")]
    pub max_wait: Duration,

    /// Maximum bytes per fetch (default: 1,048,576).
    #[serde(default = "default_indexing_request_consumer_fetch_max_bytes")]
    pub fetch_max_bytes: i32,
}

fn default_indexing_request_consumer_max_wait() -> Duration {
    Duration::from_secs(5)
}

fn default_indexing_request_consumer_fetch_max_bytes() -> i32 {
    1_048_576
}

impl IndexingRequestConsumerConfig {
    /// Reject a configuration the consumer cannot run with. Checked even when
    /// disabled, so a broken value cannot lie dormant until the flag flips.
    pub fn validate(&self) -> Result<(), String> {
        if self.kafka.brokers.is_empty() {
            return Err(
                "indexing_request_consumer.kafka.brokers must list at least 1 broker".to_string(),
            );
        }
        if let Err(err) = self.kafka.validate() {
            return Err(format!(
                "indexing_request_consumer.kafka: {}",
                crate::log_text::with_causes(&err)
            ));
        }
        // 0 makes every connect time out instantly, so startup would fail with
        // a message blaming the broker instead of the config typo.
        if self.kafka.connect_timeout_secs == 0 {
            return Err(
                "indexing_request_consumer.kafka.connect_timeout_secs must be at least 1"
                    .to_string(),
            );
        }
        // A zero requester is almost certainly an unset value, and it would
        // silently key every consumed request under the zero address.
        if self.requested_by == Address::ZERO {
            return Err(
                "indexing_request_consumer.requested_by must be a non-zero address".to_string(),
            );
        }
        // Below ~1 KB a fetch cannot hold a whole record, so the consumer
        // would poll forever without ever making progress.
        if self.fetch_max_bytes < 1_024 {
            return Err(format!(
                "indexing_request_consumer.fetch_max_bytes ({}) must be at least 1024",
                self.fetch_max_bytes
            ));
        }
        if self.max_wait.is_zero() || self.max_wait.as_millis() > i32::MAX as u128 {
            return Err(format!(
                "indexing_request_consumer.max_wait ({}s) must be between 1 second and {} seconds",
                self.max_wait.as_secs(),
                i32::MAX / 1_000
            ));
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn consumer_config(json: serde_json::Value) -> IndexingRequestConsumerConfig {
        serde_json::from_value(json).expect("deserializes")
    }

    #[test]
    fn indexing_request_consumer_config_defaults_and_validation() {
        let config = consumer_config(serde_json::json!({
            "kafka": { "brokers": ["localhost:9092"], "topic": "t" },
            "requested_by": "0x8f8c426f956876325b1e037c6eae9b189952994c",
        }));
        assert!(
            !config.enabled,
            "the consumer must be off unless opted into"
        );
        assert_eq!(config.max_wait, Duration::from_secs(5));
        assert_eq!(config.fetch_max_bytes, 1_048_576);
        assert!(config.validate().is_ok());

        // Validation runs even for a disabled section, so broken values are
        // caught at startup rather than the day the flag flips.
        let broken = consumer_config(serde_json::json!({
            "enabled": false,
            "kafka": { "brokers": ["localhost:9092"], "topic": "t" },
            "requested_by": "0x0000000000000000000000000000000000000000",
        }));
        assert!(broken.validate().unwrap_err().contains("requested_by"));

        let no_brokers = consumer_config(serde_json::json!({
            "kafka": { "brokers": [], "topic": "t" },
            "requested_by": "0x8f8c426f956876325b1e037c6eae9b189952994c",
        }));
        assert!(no_brokers.validate().unwrap_err().contains("brokers"));

        let zero_connect_timeout = consumer_config(serde_json::json!({
            "kafka": { "brokers": ["localhost:9092"], "topic": "t", "connect_timeout_secs": 0 },
            "requested_by": "0x8f8c426f956876325b1e037c6eae9b189952994c",
        }));
        assert!(
            zero_connect_timeout
                .validate()
                .unwrap_err()
                .contains("connect_timeout_secs")
        );

        let tiny_fetch = consumer_config(serde_json::json!({
            "kafka": { "brokers": ["localhost:9092"], "topic": "t" },
            "requested_by": "0x8f8c426f956876325b1e037c6eae9b189952994c",
            "fetch_max_bytes": 512,
        }));
        assert!(
            tiny_fetch
                .validate()
                .unwrap_err()
                .contains("fetch_max_bytes")
        );
    }

    /// A Kafka setting no connect would accept fails at start, even while the consumer is off.
    /// Found only on the day it is switched on, it would be retried like a broker outage.
    #[test]
    fn consumer_kafka_settings_that_can_never_connect_are_refused_while_off() {
        let refusal = |kafka: serde_json::Value| {
            consumer_config(serde_json::json!({
                "enabled": false,
                "kafka": kafka,
                "requested_by": "0x8f8c426f956876325b1e037c6eae9b189952994c",
            }))
            .validate()
            .expect_err("a config that can never connect is refused")
        };

        let mechanism = refusal(serde_json::json!({
            "brokers": ["localhost:9092"], "topic": "t", "sasl_mechanism": "SCRAM",
        }));
        let password = refusal(serde_json::json!({
            "brokers": ["localhost:9092"], "topic": "t",
            "sasl_mechanism": "PLAIN", "sasl_username": "dipper",
        }));
        let ca_file = refusal(serde_json::json!({
            "brokers": ["localhost:9092"], "topic": "t",
            "tls_enabled": true, "tls_ca_cert_path": "/no/such/folder/ca.pem",
        }));
        let topic = refusal(serde_json::json!({ "brokers": ["localhost:9092"], "topic": "" }));

        assert!(
            mechanism.contains("unsupported SASL mechanism 'SCRAM'"),
            "{mechanism}"
        );
        assert!(password.contains("sasl_password is required"), "{password}");
        assert!(ca_file.contains("/no/such/folder/ca.pem"), "{ca_file}");
        assert!(topic.contains("topic must not be empty"), "{topic}");
        for refused in [mechanism, password, ca_file, topic] {
            assert!(
                refused.starts_with("indexing_request_consumer.kafka: "),
                "{refused}"
            );
        }
    }

    #[test]
    fn test_dips_agreement_config_deserialization() {
        //* Arrange - JSON config with all new field names
        let json = r#"{
            "data_service": "0x1111111111111111111111111111111111111111",
            "recurring_collector": "0x2222222222222222222222222222222222222222",
            "recurring_agreement_manager": "0x3333333333333333333333333333333333333333",
            "max_agreement_grt_per_30_days": 20000.0,
            "min_seconds_per_collection": 60,
            "max_seconds_per_collection": 3600,
            "duration_seconds": 86400,
            "deadline_seconds": 300,
            "max_in_flight_offers_per_indexer": 7,
            "max_in_flight_offers_total": 42,
            "pricing_table": {
                "1": {
                    "tokens_per_second": "10",
                    "tokens_per_entity_per_second": "2"
                },
                "42161": {
                    "tokens_per_second": "5",
                    "tokens_per_entity_per_second": "1"
                }
            }
        }"#;

        //* Act - Deserialize
        let config: DipsAgreementConfig =
            serde_json::from_str(json).expect("deserialization failed");

        //* Assert - Verify all fields
        use thegraph_core::alloy::primitives::{U256, address};

        assert_eq!(
            config.data_service,
            address!("1111111111111111111111111111111111111111"),
            "data_service mismatch"
        );
        assert_eq!(
            config.recurring_collector,
            address!("2222222222222222222222222222222222222222"),
            "recurring_collector mismatch"
        );
        assert_eq!(
            config.recurring_agreement_manager,
            address!("3333333333333333333333333333333333333333"),
            "recurring_agreement_manager mismatch"
        );
        assert_eq!(
            config.max_agreement_grt_per_30_days, 20000.0,
            "max_agreement_grt_per_30_days mismatch"
        );
        assert_eq!(
            config.min_seconds_per_collection, 60,
            "min_seconds_per_collection mismatch"
        );
        assert_eq!(
            config.max_seconds_per_collection, 3600,
            "max_seconds_per_collection mismatch"
        );
        assert_eq!(
            config.duration_seconds,
            Some(86400),
            "duration_seconds mismatch"
        );
        assert_eq!(config.deadline_seconds, 300, "deadline_seconds mismatch");
        assert_eq!(
            config.max_in_flight_offers_per_indexer,
            Some(7),
            "max_in_flight_offers_per_indexer mismatch"
        );
        assert_eq!(
            config.max_in_flight_offers_total,
            Some(42),
            "max_in_flight_offers_total mismatch"
        );

        // Verify pricing table
        assert_eq!(
            config.pricing_table.len(),
            2,
            "pricing_table should have 2 entries"
        );

        let chain_1_prices = config.pricing_table.get(&1).expect("chain 1 not found");
        assert_eq!(
            chain_1_prices.tokens_per_second,
            U256::from(10u64),
            "chain 1 tokens_per_second mismatch"
        );
        assert_eq!(
            chain_1_prices.tokens_per_entity_per_second,
            U256::from(2u64),
            "chain 1 tokens_per_entity_per_second mismatch"
        );

        let chain_42161_prices = config
            .pricing_table
            .get(&42161)
            .expect("chain 42161 not found");
        assert_eq!(
            chain_42161_prices.tokens_per_second,
            U256::from(5u64),
            "chain 42161 tokens_per_second mismatch"
        );
        assert_eq!(
            chain_42161_prices.tokens_per_entity_per_second,
            U256::from(1u64),
            "chain 42161 tokens_per_entity_per_second mismatch"
        );
    }

    #[test]
    fn validate_rejects_a_zero_manager_address() {
        // tc-3: validate() is the only guard for the zero-manager-address
        // footgun that downstream `.expect()`s rely on. Pin both outcomes so a
        // later change cannot weaken the invariant unseen.
        fn conf(manager: &str) -> DipsAgreementConfig {
            let json = format!(
                r#"{{
                    "data_service": "0x1111111111111111111111111111111111111111",
                    "recurring_collector": "0x2222222222222222222222222222222222222222",
                    "recurring_agreement_manager": "{manager}",
                    "min_seconds_per_collection": 60,
                    "max_seconds_per_collection": 3600,
                    "pricing_table": {{}}
                }}"#
            );
            serde_json::from_str(&json).expect("deserialization")
        }

        assert!(
            conf("0x0000000000000000000000000000000000000000")
                .validate()
                .is_err(),
            "a zero manager address must be rejected"
        );
        assert!(
            conf("0x3333333333333333333333333333333333333333")
                .validate()
                .is_ok(),
            "a non-zero manager address is valid"
        );
    }

    #[test]
    fn validate_rejects_an_unusable_agreement_cap() {
        let mut conf: DipsAgreementConfig = serde_json::from_str(
            r#"{
                "data_service": "0x1111111111111111111111111111111111111111",
                "recurring_collector": "0x2222222222222222222222222222222222222222",
                "recurring_agreement_manager": "0x3333333333333333333333333333333333333333",
                "min_seconds_per_collection": 60,
                "max_seconds_per_collection": 3600,
                "pricing_table": {}
            }"#,
        )
        .expect("deserialization");
        for cap in [0.0, -1.0, f64::NAN, f64::INFINITY] {
            conf.max_agreement_grt_per_30_days = cap;
            let err = conf.validate().expect_err(&format!("{cap}"));
            assert!(err.contains("max_agreement_grt_per_30_days"), "{err}");
        }
        // The price ceilings may not exceed the cap, so a tiny cap needs ceilings as small.
        conf.max_grt_per_30_days = Some(BTreeMap::new());
        conf.fallback_max_grt_per_30_days = Some(0.01);
        for cap in [0.01, 20_000.0] {
            conf.max_agreement_grt_per_30_days = cap;
            assert!(conf.validate().is_ok(), "{cap}");
        }
    }

    #[test]
    fn validate_rejects_an_unusable_per_entity_ceiling() {
        let mut conf: DipsAgreementConfig = serde_json::from_str(
            r#"{
                "data_service": "0x1111111111111111111111111111111111111111",
                "recurring_collector": "0x2222222222222222222222222222222222222222",
                "recurring_agreement_manager": "0x3333333333333333333333333333333333333333",
                "min_seconds_per_collection": 60,
                "max_seconds_per_collection": 3600,
                "pricing_table": {}
            }"#,
        )
        .expect("deserialization");
        for ceiling in [0.0, -1.0, f64::NAN, f64::INFINITY] {
            conf.max_grt_per_billion_entities_per_30_days = ceiling;
            assert!(conf.validate().is_err(), "{ceiling}");
        }
        for ceiling in [0.01, 2000.0] {
            conf.max_grt_per_billion_entities_per_30_days = ceiling;
            assert!(conf.validate().is_ok(), "{ceiling}");
        }
    }

    #[test]
    fn validate_rejects_an_unusable_per_chain_ceiling() {
        let mut conf: DipsAgreementConfig = serde_json::from_str(
            r#"{
                "data_service": "0x1111111111111111111111111111111111111111",
                "recurring_collector": "0x2222222222222222222222222222222222222222",
                "recurring_agreement_manager": "0x3333333333333333333333333333333333333333",
                "min_seconds_per_collection": 60,
                "max_seconds_per_collection": 3600,
                "pricing_table": {}
            }"#,
        )
        .expect("deserialization");
        let arbitrum_at = |ceiling| Some(BTreeMap::from([("arbitrum-one".to_string(), ceiling)]));
        for ceiling in [0.0, -1.0, f64::NAN, f64::INFINITY] {
            conf.max_grt_per_30_days = arbitrum_at(ceiling);
            let err = conf.validate().expect_err(&format!("{ceiling}"));
            assert!(err.contains("arbitrum-one"), "{err}");
            assert!(err.contains(&format!("({ceiling})")), "{err}");
        }
        for ceiling in [0.01, 4500.0] {
            conf.max_grt_per_30_days = arbitrum_at(ceiling);
            assert!(conf.validate().is_ok(), "{ceiling}");
        }
    }

    /// A minimal agreement config with the default price ceilings and agreement cap.
    fn dips_conf_with_default_prices() -> DipsAgreementConfig {
        serde_json::from_str(
            r#"{
                "data_service": "0x1111111111111111111111111111111111111111",
                "recurring_collector": "0x2222222222222222222222222222222222222222",
                "recurring_agreement_manager": "0x3333333333333333333333333333333333333333",
                "min_seconds_per_collection": 60,
                "max_seconds_per_collection": 3600,
                "pricing_table": {}
            }"#,
        )
        .expect("deserialization")
    }

    /// The contract refuses an agreement whose price per second is above its cap, so a ceiling
    /// that lets dipper offer more than the cap sends offers no indexer can accept.
    #[test]
    fn validate_rejects_a_price_ceiling_above_the_agreement_cap() {
        let mut conf = dips_conf_with_default_prices();
        conf.max_agreement_grt_per_30_days = 20_000.0;

        let arbitrum_at = |ceiling| Some(BTreeMap::from([("arbitrum-one".to_string(), ceiling)]));
        conf.max_grt_per_30_days = arbitrum_at(20_001.0);
        let err = conf
            .validate()
            .expect_err("a chain ceiling above the cap must be refused");
        assert!(err.contains("arbitrum-one"), "{err}");
        assert!(err.contains("max_agreement_grt_per_30_days"), "{err}");

        conf.max_grt_per_30_days = arbitrum_at(20_000.0);
        conf.fallback_max_grt_per_30_days = Some(20_001.0);
        let err = conf
            .validate()
            .expect_err("a fallback ceiling above the cap must be refused");
        assert!(err.contains("fallback_max_grt_per_30_days"), "{err}");

        // A ceiling at the cap is fine: the highest price it allows is exactly the cap.
        conf.fallback_max_grt_per_30_days = Some(20_000.0);
        assert_eq!(conf.validate(), Ok(()));
    }

    /// A price table entry is offered as it stands, already in wei per second, so it is held to
    /// the cap as the contract sees it: in wei per second, rounded up as dipper rounds it.
    #[test]
    fn validate_rejects_a_price_table_entry_above_the_agreement_cap() {
        let mut conf = dips_conf_with_default_prices();
        let cap =
            crate::worker::grt_per_30_days_to_wei_per_second(conf.max_agreement_grt_per_30_days);

        conf.pricing_table.insert(
            42161,
            ChainPrices {
                tokens_per_second: cap + U256::from(1),
                tokens_per_entity_per_second: U256::ZERO,
            },
        );
        let err = conf
            .validate()
            .expect_err("a table price above the cap must be refused");
        assert!(err.contains("pricing_table"), "{err}");
        assert!(err.contains("42161"), "{err}");

        conf.pricing_table.insert(
            42161,
            ChainPrices {
                tokens_per_second: cap,
                tokens_per_entity_per_second: U256::ZERO,
            },
        );
        assert_eq!(conf.validate(), Ok(()));
    }

    /// The example configmap must pass every check startup makes once its placeholders for
    /// contracts not yet deployed are filled in.
    #[test]
    fn the_example_configmap_passes_every_startup_check() {
        let config = example_config_edited(|_| {});
        let mut warnings = Vec::new();

        let checked = config.validate(|warning| warnings.push(warning.to_string()));

        assert_eq!(checked, Ok(()));
        assert!(warnings.is_empty(), "{warnings:?}");
        config
            .required_chain_client()
            .expect("the example's chain_client section passes");
    }

    #[test]
    fn caps_a_chain_without_its_own_ceiling_at_the_fallback() {
        let conf: DipsAgreementConfig = serde_json::from_str(
            r#"{
                "data_service": "0x1111111111111111111111111111111111111111",
                "recurring_collector": "0x2222222222222222222222222222222222222222",
                "recurring_agreement_manager": "0x3333333333333333333333333333333333333333",
                "min_seconds_per_collection": 60,
                "max_seconds_per_collection": 3600,
                "pricing_table": {},
                "max_grt_per_30_days": {"mainnet": 450}
            }"#,
        )
        .expect("deserialization");
        // Unset, the fallback is the highest default chain ceiling (arbitrum-one's).
        assert_eq!(conf.fallback_max_grt_per_30_days, None);
        let (agreement_conf, _) = conf.into_runtime();
        assert_eq!(agreement_conf.max_grt_per_30_days_for("mainnet"), 450.0);
        assert_eq!(agreement_conf.max_grt_per_30_days_for("gnosis"), 1800.0);
    }

    #[test]
    fn validate_rejects_a_fallback_ceiling_that_is_not_a_positive_number() {
        let mut conf: DipsAgreementConfig = serde_json::from_str(
            r#"{
                "data_service": "0x1111111111111111111111111111111111111111",
                "recurring_collector": "0x2222222222222222222222222222222222222222",
                "recurring_agreement_manager": "0x3333333333333333333333333333333333333333",
                "min_seconds_per_collection": 60,
                "max_seconds_per_collection": 3600,
                "pricing_table": {}
            }"#,
        )
        .expect("deserialization");
        for ceiling in [0.0, -1.0, f64::NAN, f64::INFINITY] {
            conf.fallback_max_grt_per_30_days = Some(ceiling);
            let err = conf.validate().expect_err(&format!("{ceiling}"));
            assert!(err.contains("fallback_max_grt_per_30_days"), "{err}");
        }
        for ceiling in [0.01, 4500.0] {
            conf.fallback_max_grt_per_30_days = Some(ceiling);
            assert!(conf.validate().is_ok(), "{ceiling}");
        }
    }

    #[test]
    fn validate_rejects_a_collection_window_the_contract_would_refuse() {
        // The RecurringCollector requires max - min >= 600; an offer built from
        // a narrower window reverts at gas estimation on every attempt, so the
        // config must be refused at startup instead.
        fn conf(min: u32, max: u32) -> DipsAgreementConfig {
            let json = format!(
                r#"{{
                    "data_service": "0x1111111111111111111111111111111111111111",
                    "recurring_collector": "0x2222222222222222222222222222222222222222",
                    "recurring_agreement_manager": "0x3333333333333333333333333333333333333333",
                    "min_seconds_per_collection": {min},
                    "max_seconds_per_collection": {max},
                    "pricing_table": {{}}
                }}"#
            );
            serde_json::from_str(&json).expect("deserialization")
        }

        assert!(
            conf(60, 240).validate().is_err(),
            "a window narrower than 600 seconds must be rejected"
        );
        assert!(
            conf(240, 60).validate().is_err(),
            "an inverted window must be rejected"
        );
        assert!(
            conf(60, 659).validate().is_err(),
            "a window 1 second under the bound must be rejected"
        );
        assert!(
            conf(60, 660).validate().is_ok(),
            "a window exactly at the bound is valid"
        );
        assert!(
            conf(60, 3600).validate().is_ok(),
            "a comfortably wide window is valid"
        );
    }

    #[test]
    fn validate_rejects_an_unreachable_trip_share_the_breaker_cannot_act_on() {
        fn conf(fraction: f64) -> LivenessCheckerConfig {
            LivenessCheckerConfig {
                enabled: Some(true),
                unreachable_trip_fraction: fraction,
                ..LivenessCheckerConfig::default()
            }
        }
        for fraction in [0.0, -0.5, 1.5, f64::NAN] {
            assert!(conf(fraction).validate().is_err(), "{fraction}");
        }
        for fraction in [0.01, 0.5, 1.0] {
            assert!(conf(fraction).validate().is_ok(), "{fraction}");
        }
        let disabled = LivenessCheckerConfig {
            enabled: Some(false),
            ..conf(0.0)
        };
        assert!(
            disabled.validate().is_ok(),
            "a disabled checker uses no share"
        );
    }

    #[test]
    fn dips_info_watcher_defaults_alert_after_a_day() {
        let conf: DipsInfoWatcherConfig =
            serde_json::from_str(r#"{"enabled": true}"#).expect("deserialization");

        assert!(conf.validate().is_ok());
        assert_eq!(conf.alert_after(), Duration::from_secs(24 * 3600));
        assert_eq!(conf.denylist_after(), Duration::from_secs(48 * 3600));
        assert_eq!(conf.interval, Duration::from_secs(300));
        assert!(
            !DipsInfoWatcherConfig::default().is_enabled(),
            "off until configured"
        );
    }

    #[test]
    fn dips_info_watcher_validate_rejects_settings_it_cannot_run_with() {
        let enabled = DipsInfoWatcherConfig {
            enabled: Some(true),
            ..DipsInfoWatcherConfig::default()
        };
        for bad in [
            DipsInfoWatcherConfig {
                interval: Duration::ZERO,
                ..enabled.clone()
            },
            DipsInfoWatcherConfig {
                interval: Duration::from_secs(24 * 3600 + 1),
                ..enabled.clone()
            },
            DipsInfoWatcherConfig {
                request_timeout: Duration::ZERO,
                ..enabled.clone()
            },
            DipsInfoWatcherConfig {
                alert_after_hours: 0,
                ..enabled.clone()
            },
            DipsInfoWatcherConfig {
                alert_after_hours: 48,
                denylist_after_hours: 48,
                ..enabled.clone()
            },
            DipsInfoWatcherConfig {
                max_concurrent_requests: 0,
                ..enabled.clone()
            },
            DipsInfoWatcherConfig {
                unreachable_trip_fraction: f64::NAN,
                ..enabled.clone()
            },
        ] {
            assert!(bad.validate().is_err(), "{bad:?}");
        }
        let disabled = DipsInfoWatcherConfig {
            enabled: Some(false),
            alert_after_hours: 0,
            ..enabled
        };
        assert!(
            disabled.validate().is_ok(),
            "a disabled watcher uses none of it"
        );
    }

    /// Nothing in dipper acts on an agreement's end, so one with a fixed length would keep its
    /// slot after it ended: its indexer unpaid, and never replaced.
    #[test]
    fn validate_refuses_a_fixed_agreement_length() {
        fn conf(duration: &str) -> DipsAgreementConfig {
            let json = format!(
                r#"{{
                    "data_service": "0x1111111111111111111111111111111111111111",
                    "recurring_collector": "0x2222222222222222222222222222222222222222",
                    "recurring_agreement_manager": "0x3333333333333333333333333333333333333333",
                    "min_seconds_per_collection": 60,
                    "max_seconds_per_collection": 3600,
                    "duration_seconds": {duration},
                    "deadline_seconds": 600,
                    "pricing_table": {{}}
                }}"#
            );
            serde_json::from_str(&json).expect("deserialization")
        }

        assert!(
            conf("null").validate().is_ok(),
            "an open-ended agreement is the supported kind"
        );
        for duration in ["600", "1260", "2592000"] {
            let err = conf(duration)
                .validate()
                .expect_err("a fixed agreement length must be refused");
            assert!(err.contains("duration_seconds"), "{duration}: {err}");
            assert!(err.contains("open-ended"), "{duration}: {err}");
        }
    }

    #[test]
    fn test_dips_agreement_config_defaults() {
        //* Arrange - Minimal JSON with defaults
        let json = r#"{
            "data_service": "0x1111111111111111111111111111111111111111",
            "recurring_collector": "0x2222222222222222222222222222222222222222",
            "recurring_agreement_manager": "0x3333333333333333333333333333333333333333",
            "min_seconds_per_collection": 60,
            "max_seconds_per_collection": 3600,
            "pricing_table": {}
        }"#;

        //* Act
        let config: DipsAgreementConfig =
            serde_json::from_str(json).expect("deserialization failed");

        //* Assert - Check defaults
        assert_eq!(
            config.duration_seconds, None,
            "duration_seconds should default to None"
        );
        assert_eq!(
            config.deadline_seconds, 600,
            "deadline_seconds should default to 600"
        );
        assert_eq!(
            config.max_agreement_grt_per_30_days, 20000.0,
            "max_agreement_grt_per_30_days default missing"
        );
        assert_eq!(config.mass_unresponsive_trip_fraction, 0.50);
        assert_eq!(config.mass_unresponsive_reset_fraction, 0.25);
        assert_eq!(config.dips_accepting_snapshot_max_age_hours, 48);
        assert_eq!(config.dips_accepting_cache_ttl_seconds, 300);
        assert_eq!(
            config.max_in_flight_offers_per_indexer,
            Some(5),
            "max_in_flight_offers_per_indexer should default to 5"
        );
        assert_eq!(
            config.max_in_flight_offers_total,
            Some(100),
            "max_in_flight_offers_total should default to 100"
        );
        assert_eq!(config.non_accepting_test_interval_minutes, 60);

        // Test the conversion - None should map to u64::MAX
        let (agreement_config, _) = config.into_runtime();
        assert_eq!(
            agreement_config.duration_seconds,
            u64::MAX,
            "duration_seconds None should convert to u64::MAX"
        );
        assert_eq!(
            agreement_config.max_in_flight_offers_per_indexer,
            Some(5),
            "per-indexer cap should survive the conversion"
        );
        assert_eq!(
            agreement_config.max_in_flight_offers_total,
            Some(100),
            "total cap should survive the conversion"
        );
        assert_eq!(agreement_config.non_accepting_test_interval_minutes, 60);
    }

    /// With no time between test offers, an indexer that stopped accepting would never be held
    /// back at all.
    #[test]
    fn validate_rejects_a_test_offer_interval_that_is_not_positive() {
        let mut conf: DipsAgreementConfig = serde_json::from_str(
            r#"{
                "data_service": "0x1111111111111111111111111111111111111111",
                "recurring_collector": "0x2222222222222222222222222222222222222222",
                "recurring_agreement_manager": "0x3333333333333333333333333333333333333333",
                "min_seconds_per_collection": 60,
                "max_seconds_per_collection": 3600,
                "pricing_table": {}
            }"#,
        )
        .expect("deserialization");
        for minutes in [0, -1] {
            conf.non_accepting_test_interval_minutes = minutes;
            let err = conf.validate().expect_err(&format!("{minutes}"));
            assert!(err.contains("non_accepting_test_interval_minutes"), "{err}");
        }
        conf.non_accepting_test_interval_minutes = 1;
        assert!(conf.validate().is_ok());
    }

    #[test]
    fn validate_rejects_per_indexer_cap_above_total() {
        fn conf(per: &str, total: &str) -> DipsAgreementConfig {
            let json = format!(
                r#"{{
                    "data_service": "0x1111111111111111111111111111111111111111",
                    "recurring_collector": "0x2222222222222222222222222222222222222222",
                    "recurring_agreement_manager": "0x3333333333333333333333333333333333333333",
                    "min_seconds_per_collection": 60,
                    "max_seconds_per_collection": 3600,
                    "max_in_flight_offers_per_indexer": {per},
                    "max_in_flight_offers_total": {total},
                    "pricing_table": {{}}
                }}"#
            );
            serde_json::from_str(&json).expect("deserialization")
        }

        assert!(
            conf("10", "5").validate().is_err(),
            "per-indexer cap above total cap must be rejected"
        );
        assert!(
            conf("5", "100").validate().is_ok(),
            "per-indexer cap below total cap is valid"
        );
        // 0 is a deliberate pause, not a disable: a paused total makes the
        // ordering irrelevant, and a paused per-indexer cap is always valid.
        assert!(
            conf("10", "0").validate().is_ok(),
            "a paused (0) total cap must not trigger the ordering check"
        );
        assert!(
            conf("0", "5").validate().is_ok(),
            "a paused (0) per-indexer cap is valid"
        );
        // null removes a cap entirely; the ordering check needs both present.
        assert!(
            conf("null", "5").validate().is_ok(),
            "an uncapped per-indexer side skips the ordering check"
        );
        assert!(
            conf("10", "null").validate().is_ok(),
            "an uncapped total side skips the ordering check"
        );
    }

    /// Guards against silent typos and accidental duplicates in the
    /// indexer-rs mirror. Failure modes the test catches:
    ///   * a chain name is mistyped on either side of the multiplier
    ///   * the multiplier itself drifts away from 4 times
    ///   * two rows accidentally share a chain name (BTreeMap would mask the
    ///     duplicate by silently dropping the earlier value)
    #[test]
    fn test_default_max_grt_per_30_days_const() {
        let map = default_max_grt_per_30_days();

        // Spot-check three values: high-traffic mainnet chains and a small
        // testnet, picked to cover both ends of the value range.
        assert_eq!(map.get("arbitrum-one"), Some(&1800.0), "arbitrum-one");
        assert_eq!(map.get("mainnet"), Some(&180.0), "mainnet");
        assert_eq!(map.get("sepolia"), Some(&20.0), "sepolia");

        // The const should mirror indexer-rs's published minimum table.
        // Updates that change the row count are intentional — refresh
        // this number alongside the const.
        assert_eq!(
            INDEXER_RS_MIN_GRT_PER_30_DAYS.len(),
            9,
            "row count drifted from the indexer-rs initial DIPs rollout set"
        );

        // No duplicate keys hidden by BTreeMap's last-write-wins behaviour.
        let unique_count = INDEXER_RS_MIN_GRT_PER_30_DAYS
            .iter()
            .map(|(name, _)| *name)
            .collect::<std::collections::HashSet<_>>()
            .len();
        assert_eq!(
            unique_count,
            INDEXER_RS_MIN_GRT_PER_30_DAYS.len(),
            "duplicate chain name in INDEXER_RS_MIN_GRT_PER_30_DAYS"
        );

        // Every output entry is 4 times its source entry, which confirms
        // the multiplier wired through without rounding surprises.
        for (name, min) in INDEXER_RS_MIN_GRT_PER_30_DAYS {
            let want = *min * PAYMENT_CEILING_MULTIPLIER;
            assert_eq!(map.get(*name), Some(&want), "ceiling for {name}");
        }
    }

    /// A value written in the config stays as written. So the example leaves out the ceilings,
    /// which would stop following indexer-rs, and the address, so that a deployment copied from
    /// it moves whenever the default address does.
    #[test]
    fn the_example_configmap_leaves_the_ceilings_to_follow_indexer_rs() {
        let example = example_config();
        let dips = example["dips"].as_object().expect("a dips section");
        let written = example["suggested_minimums"]
            .as_object()
            .expect("a suggested_minimums section");
        let fetch: SuggestedMinimumsConfig =
            serde_json::from_value(example["suggested_minimums"].clone())
                .expect("the example's suggested_minimums section parses");
        let defaults = SuggestedMinimumsConfig::default();

        assert!(!dips.contains_key("max_grt_per_30_days"));
        assert!(!dips.contains_key("fallback_max_grt_per_30_days"));
        assert!(fetch.enabled, "the example shows the fetch switched on");
        assert!(
            !written.contains_key("url"),
            "the address is left to the default"
        );
        assert_eq!(fetch.interval, defaults.interval);
        assert_eq!(
            dips["max_grt_per_billion_entities_per_30_days"].as_f64(),
            Some(default_max_grt_per_billion_entities_per_30_days())
        );
    }

    /// For a subgraph with many entities the per-entity part is most of what an agreement
    /// pays, so its ceiling is the same multiple of the published minimum as the base one.
    #[test]
    fn the_default_per_entity_ceiling_is_4_times_the_published_minimum() {
        let conf = dips_conf_with_default_prices();

        assert_eq!(conf.max_grt_per_billion_entities_per_30_days, 800.0);
        assert_eq!(
            conf.max_grt_per_billion_entities_per_30_days,
            INDEXER_RS_MIN_GRT_PER_BILLION_ENTITIES_PER_30_DAYS * PAYMENT_CEILING_MULTIPLIER
        );
        assert_eq!(conf.validate(), Ok(()));
    }

    /// The README tells indexers how far above the published minimums they may price before
    /// dipper stops selecting them, so it has to state the rule dipper applies: the multiplier,
    /// the chains it holds for, and the flat ceiling every other chain gets.
    #[test]
    fn the_readme_tells_indexers_the_multiplier_dipper_uses() {
        let readme = include_str!("../../../README.md");
        let rules = [
            format!("the base ceiling is {PAYMENT_CEILING_MULTIPLIER} times that minimum"),
            "every other chain shares 1 flat ceiling of 1,800 GRT per 30 days".to_string(),
            format!(
                "The per-entity ceiling is {PAYMENT_CEILING_MULTIPLIER} times the published \
                 per-entity minimum"
            ),
            "800 GRT per billion entities per 30 days".to_string(),
        ];

        for rule in rules {
            assert!(readme.contains(&rule), "the README does not say: {rule}");
        }
        // The 2 figures spelt out above are the defaults.
        assert_eq!(default_fallback_max_grt_per_30_days(), 1_800.0);
        assert_eq!(default_max_grt_per_billion_entities_per_30_days(), 800.0);
        assert!(
            !readme.contains("the published minimum for a chain"),
            "only the chains indexer-rs lists are held to a multiple of their own minimum"
        );
        assert!(
            !readme.contains("no suggested minimum"),
            "a chain missing from the file may still have a minimum published elsewhere"
        );
        assert!(
            readme.contains("The per-entity ceiling is not in that file"),
            "the README does not tell operators which ceiling stays put"
        );
    }

    /// Operators learn from the README what moves the ceilings and when, so it has to state
    /// the parts of that which are easy to get wrong after a restart or a change upstream.
    #[test]
    fn the_readme_tells_operators_when_the_ceilings_move() {
        let readme = include_str!("../../../README.md");
        let rules = [
            "each start begins on the minimums built into its release",
            "A read that fails is tried again after 1 minute",
            "adds a chain above the highest minimum in use or below a tenth of the lowest",
            "these 3 rules do not protect the first read after a start",
            "a chain it lists later leaves the fallback and gets 4 times its minimum",
        ];

        for rule in rules {
            assert!(readme.contains(rule), "the README does not say: {rule}");
        }
    }

    /// Stale `max_initial_tokens` and `max_ongoing_tokens_per_second` keys
    /// from the pre-refactor config schema should fail deserialization
    /// rather than be silently ignored, so operators surface the migration
    /// instead of running with caps that no longer take effect.
    #[test]
    fn test_dips_agreement_config_rejects_stale_keys() {
        let stale_keys = [
            "max_initial_tokens",
            "max_ongoing_tokens_per_second",
            "completely_made_up_key",
        ];

        for stale_key in stale_keys {
            let json = format!(
                r#"{{
                    "data_service": "0x1111111111111111111111111111111111111111",
                    "recurring_collector": "0x2222222222222222222222222222222222222222",
                    "min_seconds_per_collection": 60,
                    "max_seconds_per_collection": 3600,
                    "pricing_table": {{}},
                    "{stale_key}": "anything"
                }}"#
            );
            let err = serde_json::from_str::<DipsAgreementConfig>(&json)
                .expect_err(&format!("expected rejection for key {stale_key}"));
            assert!(
                err.to_string().contains(stale_key),
                "error for {stale_key} should name the unknown key, got: {err}"
            );
        }
    }

    /// A minimal chain_client block with only current keys still parses.
    #[test]
    fn test_chain_client_config_accepts_current_keys() {
        let json = r#"{
            "enabled": true,
            "providers": ["http://chain:8545"]
        }"#;

        let config: ChainClientConfig = serde_json::from_str(json).expect("deserialization failed");

        assert!(config.enabled);
        assert_eq!(config.providers.len(), 1);
    }

    /// Stale `chain_id` and `recurring_collector_address` keys (now read from
    /// the signer and dips sections instead) should fail deserialization
    /// rather than be silently ignored, so operators surface the migration
    /// instead of editing keys that no longer take effect.
    #[test]
    fn test_chain_client_config_rejects_stale_keys() {
        let stale_keys = [
            r#""chain_id": 1337"#,
            r#""recurring_collector_address": "0x2222222222222222222222222222222222222222""#,
            r#""completely_made_up_key": "anything""#,
        ];

        for stale_key in stale_keys {
            let json = format!(
                r#"{{
                    "enabled": true,
                    "providers": ["http://chain:8545"],
                    {stale_key}
                }}"#
            );
            let key_name = stale_key.split('"').nth(1).unwrap();
            let err = serde_json::from_str::<ChainClientConfig>(&json)
                .expect_err(&format!("expected rejection for key {key_name}"));
            assert!(
                err.to_string().contains(key_name),
                "error for {key_name} should name the unknown key, got: {err}"
            );
        }
    }

    /// Mirrors the `event_streaming_config` field on `Config`: `#[serde(default)]`
    /// over `Option<EventStreamingConfig>`. Used to exercise the present/absent
    /// behavior without constructing a full `Config`.
    #[derive(serde::Deserialize)]
    struct EventStreamingWrapper {
        #[serde(default)]
        event_streaming_config: Option<EventStreamingConfig>,
    }

    /// When the section is absent entirely, the optional field stays `None` so
    /// event streaming is simply off rather than failing to parse.
    #[test]
    fn event_streaming_config_absent_is_none() {
        let wrapper: EventStreamingWrapper =
            serde_json::from_str("{}").expect("deserialization failed");
        assert!(
            wrapper.event_streaming_config.is_none(),
            "absent event_streaming_config should deserialize to None"
        );
    }

    /// A present-but-empty section falls back to every field default rather than
    /// requiring operators to spell out keys they don't care about.
    #[test]
    fn event_streaming_config_present_empty_uses_defaults() {
        let wrapper: EventStreamingWrapper =
            serde_json::from_str(r#"{ "event_streaming_config": {} }"#)
                .expect("deserialization failed");

        let config = wrapper
            .event_streaming_config
            .expect("event_streaming_config should be Some");

        assert!(!config.enabled, "enabled should default to false");
        assert_eq!(
            config.event_queue_capacity,
            default_event_queue_capacity(),
            "event_queue_capacity should default to 1024"
        );
        assert!(config.kafka.is_none(), "kafka should default to None");
    }

    /// A connect given no time fails every attempt, and the retries that follow blame the brokers.
    #[test]
    fn an_event_producer_with_no_time_to_connect_is_rejected() {
        let config = |timeout: u64| -> EventStreamingConfig {
            serde_json::from_value(serde_json::json!({
                "enabled": true,
                "kafka": { "brokers": ["localhost:9092"], "connect_timeout_secs": timeout },
            }))
            .expect("a valid event streaming section")
        };

        assert!(
            config(0)
                .validate()
                .unwrap_err()
                .contains("event_streaming_config.kafka.connect_timeout_secs")
        );
        assert!(config(1).validate().is_ok());
    }

    /// Without TLS, whoever answers at the broker's address gets the login.
    #[test]
    fn an_event_producer_that_logs_in_without_tls_is_rejected_unless_allowed() {
        let config = |tls: bool, allowed: bool| -> EventStreamingConfig {
            serde_json::from_value(serde_json::json!({
                "enabled": true,
                "kafka": {
                    "brokers": ["broker:9092"],
                    "sasl_mechanism": "PLAIN",
                    "sasl_username": "dipper",
                    "sasl_password": "secret",
                    "tls_enabled": tls,
                    "allow_unencrypted_login": allowed,
                },
            }))
            .expect("a valid event streaming section")
        };

        let refused = config(false, false).validate().unwrap_err();
        assert!(
            refused.starts_with("event_streaming_config.kafka: ")
                && refused.contains("allow_unencrypted_login"),
            "{refused}"
        );
        assert!(config(true, false).validate().is_ok());
        assert!(config(false, true).validate().is_ok());
    }

    #[tokio::test(start_paused = true)]
    async fn an_allowed_login_without_tls_is_logged() {
        let kafka: dipper_producer::kafka::KafkaConsumerConfig =
            serde_json::from_value(serde_json::json!({
                "brokers": ["127.0.0.1:1"],
                "topic": "t",
                "sasl_mechanism": "PLAIN",
                "sasl_username": "dipper",
                "sasl_password": "secret",
                "allow_unencrypted_login": true,
            }))
            .unwrap();

        let logs = crate::test_support::logged(async {
            let connected = dipper_producer::kafka::KafkaConsumer::connect(&kafka).await;
            assert!(connected.is_err());
        })
        .await;

        assert!(logs.contains("allow_unencrypted_login"), "{logs}");
        assert!(!logs.contains("secret"), "{logs}");
    }

    /// A fully specified section round-trips every field, including the nested Kafka block.
    #[test]
    fn event_streaming_config_parses_full() {
        let json = r#"{
            "enabled": true,
            "event_queue_capacity": 2048,
            "kafka": {
                "brokers": ["broker-1:9092", "broker-2:9092"],
                "topic": "custom.topic",
                "partitions": 8,
                "sasl_mechanism": "PLAIN",
                "sasl_username": "user",
                "sasl_password": "pass",
                "tls_enabled": true,
                "tls_ca_cert_path": "/etc/ssl/ca.pem"
            }
        }"#;

        let config: EventStreamingConfig =
            serde_json::from_str(json).expect("deserialization failed");

        assert!(config.enabled, "enabled mismatch");
        assert_eq!(
            config.event_queue_capacity,
            NonZeroUsize::new(2048).unwrap(),
            "event_queue_capacity mismatch"
        );

        let kafka = config.kafka.expect("kafka should be Some");
        assert_eq!(
            kafka.brokers,
            vec!["broker-1:9092".to_string(), "broker-2:9092".to_string()],
            "brokers mismatch"
        );
        assert_eq!(kafka.topic, "custom.topic", "topic mismatch");
        assert_eq!(kafka.partitions, 8, "partitions mismatch");
        assert_eq!(
            kafka.sasl_mechanism.as_deref(),
            Some("PLAIN"),
            "sasl_mechanism mismatch"
        );
        assert_eq!(
            kafka.sasl_username.as_deref(),
            Some("user"),
            "sasl_username mismatch"
        );
        assert_eq!(
            kafka.sasl_password.as_ref().map(|p| p.as_str()),
            Some("pass"),
            "sasl_password mismatch"
        );
        assert!(kafka.tls_enabled, "tls_enabled mismatch");
        assert_eq!(
            kafka.tls_ca_cert_path.as_deref(),
            Some(std::path::Path::new("/etc/ssl/ca.pem")),
            "tls_ca_cert_path mismatch"
        );
    }

    /// Enabled-without-kafka must fail validation: the fallback would be a
    /// disabled emitter whose no-op durable emits stamp markers, losing events.
    #[test]
    fn event_streaming_validate_rejects_enabled_without_kafka() {
        let config: EventStreamingConfig =
            serde_json::from_str(r#"{ "enabled": true }"#).expect("deserialization failed");
        assert!(
            config.validate().is_err(),
            "enabled without a kafka section must be rejected"
        );

        let disabled: EventStreamingConfig =
            serde_json::from_str(r#"{ "enabled": false }"#).expect("deserialization failed");
        assert!(
            disabled.validate().is_ok(),
            "disabled without a kafka section is fine"
        );

        let complete: EventStreamingConfig =
            serde_json::from_str(r#"{ "enabled": true, "kafka": { "brokers": ["broker:9092"] } }"#)
                .expect("deserialization failed");
        assert!(
            complete.validate().is_ok(),
            "enabled with a kafka section must pass"
        );
    }

    /// A Kafka block with only the required `brokers` falls back to the topic
    /// and partition defaults and leaves the optional auth/TLS fields unset.
    #[test]
    fn event_streaming_config_kafka_minimal_uses_defaults() {
        let json = r#"{
            "kafka": {
                "brokers": ["broker:9092"]
            }
        }"#;

        let config: EventStreamingConfig =
            serde_json::from_str(json).expect("deserialization failed");

        let kafka = config.kafka.expect("kafka should be Some");
        assert_eq!(
            kafka.topic, "dipper.subgraph.indexing.agreement.events",
            "topic should fall back to default"
        );
        assert_eq!(
            kafka.partitions, 16,
            "partitions should fall back to default"
        );
        assert!(
            kafka.sasl_mechanism.is_none(),
            "sasl_mechanism should be None"
        );
        assert!(
            kafka.sasl_username.is_none(),
            "sasl_username should be None"
        );
        assert!(
            kafka.sasl_password.is_none(),
            "sasl_password should be None"
        );
        assert!(!kafka.tls_enabled, "tls_enabled should default to false");
        assert!(
            kafka.tls_ca_cert_path.is_none(),
            "tls_ca_cert_path should be None"
        );
    }

    /// A config with no health section must still produce a working endpoint, since the liveness
    /// probe targets it on every pod whether or not that pod configured one.
    #[test]
    fn health_config_defaults_when_the_section_is_absent() {
        let health: HealthConfig = serde_json::from_str("{}").unwrap();

        assert!(health.enabled, "the health endpoint defaults to on");
        assert_eq!(health.listen_addr.port(), 8546);
        assert_eq!(health.threshold, crate::health::DEFAULT_HEALTH_THRESHOLD);
    }

    #[test]
    fn health_config_honours_an_explicit_opt_out() {
        let health: HealthConfig = serde_json::from_str(r#"{"enabled": false}"#).unwrap();

        assert!(!health.enabled, "enabled: false must turn the server off");
        assert_eq!(
            health.threshold,
            crate::health::DEFAULT_HEALTH_THRESHOLD,
            "the remaining fields keep their defaults"
        );
    }

    /// Writes each of `files` to a fresh temporary directory, returning their paths.
    fn write_config_files(files: &[serde_json::Value]) -> Vec<std::path::PathBuf> {
        static NEXT: std::sync::atomic::AtomicUsize = std::sync::atomic::AtomicUsize::new(0);
        let dir = std::env::temp_dir().join(format!(
            "dipper-config-test-{}-{}",
            std::process::id(),
            NEXT.fetch_add(1, std::sync::atomic::Ordering::SeqCst)
        ));
        std::fs::create_dir_all(&dir).unwrap();
        files
            .iter()
            .enumerate()
            .map(|(index, file)| {
                let path = dir.join(format!("{index}.json"));
                std::fs::write(&path, serde_json::to_string_pretty(file).unwrap()).unwrap();
                path
            })
            .collect()
    }

    /// The example's 2 files, made loadable: its config.json and its secrets.json.
    fn example_split_from_its_secrets() -> (serde_json::Value, serde_json::Value) {
        let mut config = example_configmap();
        config["dips"]["recurring_collector"] = "0x2222222222222222222222222222222222222222".into();
        config["dips"]["recurring_agreement_manager"] =
            "0x3333333333333333333333333333333333333333".into();
        let mut secrets = example_secrets();
        secrets["signer"]["secret_key"] =
            "0xac0974bec39a17e36ba4a6b4d238ff944bacb478cbed5efcae784d7bf4f2ff80".into();
        secrets["db"]["password"] = "from-the-secrets-file".into();
        secrets["alerts"]["slack_webhook_url"] =
            "https://hooks.slack.com/services/T0/B0/not-a-real-key".into();
        (config, secrets)
    }

    /// Anyone allowed to read a ConfigMap could otherwise sign as dipper.
    #[test]
    fn the_example_deployment_keeps_every_secret_in_a_secret() {
        /// The path of each value in `json` that isn't an object.
        fn paths(json: &serde_json::Value, at: &str) -> Vec<String> {
            match json.as_object() {
                Some(fields) => fields
                    .iter()
                    .flat_map(|(key, value)| paths(value, &format!("{at}/{key}")))
                    .collect(),
                None => vec![at.to_string()],
            }
        }
        let (configmap, secrets) = (example_configmap(), example_secrets());

        let in_the_secret = paths(&secrets, "");
        for field in [
            "/alerts/slack_webhook_url",
            "/chain_client/providers",
            "/chain_listener/subgraph_api_key",
            "/db/password",
            "/event_streaming_config/kafka/sasl_password",
            "/iisa/push_token",
            "/indexer_urls/api_key",
            "/signer/secret_key",
        ] {
            assert!(in_the_secret.contains(&field.to_string()), "{field}");
        }
        for path in in_the_secret {
            assert_eq!(configmap.pointer(&path), None, "{path} is in the ConfigMap");
        }
        let deployment = include_str!("../../../k8s/deployment.yaml");
        assert!(deployment.contains("- /secrets/secrets.json\n"));
        assert!(deployment.contains("secretName: dipper-secrets\n"));
    }

    /// Dipper waits an hour after its key's grant unless told otherwise, and 0 turns the wait off.
    #[test]
    fn the_new_key_wait_is_an_hour_unless_set() {
        let (config, secrets) = example_split_from_its_secrets();
        let paths = write_config_files(&[config.clone(), secrets.clone()]);
        let loaded = load_from_files(&paths).expect("the example loads");
        assert_eq!(loaded.signer.new_key_wait, Duration::from_secs(3_600));

        let off = serde_json::json!({ "signer": { "new_key_wait": 0 } });
        let paths = write_config_files(&[config, secrets, off]);
        let loaded = load_from_files(&paths).expect("the example loads with the wait off");
        assert_eq!(loaded.signer.new_key_wait, Duration::ZERO);
    }

    /// The secrets file fills in the secret fields and leaves everything else as the main file
    /// has it.
    #[test]
    fn a_secrets_file_merges_into_the_config() {
        let (config, secrets) = example_split_from_its_secrets();
        let paths = write_config_files(&[config.clone(), secrets]);
        let merged = load_from_files(&paths).expect("the 2 files make a valid config");
        assert_eq!(
            merged.db.password.as_ref().map(|p| p.as_str()),
            Some("from-the-secrets-file")
        );
        assert!(merged.alerts.slack_webhook_url.is_some());
        assert_eq!(
            merged.db.url.as_str(),
            config["db"]["url"].as_str().unwrap(),
            "fields the secrets file leaves out keep the main file's value"
        );
    }

    /// The same configuration loads the same whether it comes in 1 file or 2.
    #[test]
    fn one_file_or_two_load_the_same() {
        let (config, secrets) = example_split_from_its_secrets();
        let mut whole = config.clone();
        merge(&mut whole, secrets.clone());
        let from_1 = load_from_files(&write_config_files(&[whole])).unwrap();
        let from_2 = load_from_files(&write_config_files(&[config, secrets])).unwrap();
        assert_eq!(format!("{from_1:?}"), format!("{from_2:?}"));
    }

    #[test]
    fn later_files_replace_lists_and_values_and_merge_objects() {
        let mut base = serde_json::json!({"a": {"x": 1, "y": [1, 2]}, "b": "keep"});
        merge(&mut base, serde_json::json!({"a": {"y": [3], "z": null}}));
        assert_eq!(
            base,
            serde_json::json!({"a": {"x": 1, "y": [3], "z": null}, "b": "keep"})
        );
    }

    /// A field misspelt in the secrets file is refused like one in the main file.
    #[test]
    fn an_unknown_field_in_a_later_file_is_refused() {
        let (config, mut secrets) = example_split_from_its_secrets();
        secrets["db"]["pasword"] = "x".into();
        let paths = write_config_files(&[config, secrets]);
        let err = load_from_files(&paths)
            .expect_err("an unknown field")
            .to_string();
        assert!(err.contains("db") && err.contains("pasword"), "{err}");
    }

    /// An error names the field it is about and never repeats a secret's value.
    #[test]
    fn errors_name_the_field_and_leave_secrets_out() {
        let (config, mut secrets) = example_split_from_its_secrets();
        secrets["db"]["password"] = serde_json::json!(424_242);
        let paths = write_config_files(&[config.clone(), secrets.clone()]);
        let err = load_from_files(&paths)
            .expect_err("a bad password")
            .to_string();
        assert!(err.contains("db.password"), "{err}");
        assert!(!err.contains("424242"), "{err}");

        secrets["db"]["password"] = "fine".into();
        secrets["alerts"]["slack_webhook_url"] = "not a url s3cret".into();
        let paths = write_config_files(&[config, secrets]);
        let err = load_from_files(&paths)
            .expect_err("a bad webhook")
            .to_string();
        assert!(err.contains("alerts.slack_webhook_url"), "{err}");
        assert!(!err.contains("s3cret"), "{err}");
    }

    /// Writes each text, as it is, to a fresh temporary directory, returning their paths.
    fn write_config_texts(texts: &[&str]) -> Vec<std::path::PathBuf> {
        let paths = write_config_files(&vec![serde_json::Value::Null; texts.len()]);
        for (path, text) in paths.iter().zip(texts) {
            std::fs::write(path, text).unwrap();
        }
        paths
    }

    /// The example as 1 whole, loadable config.
    fn example_whole() -> serde_json::Value {
        let (mut config, secrets) = example_split_from_its_secrets();
        merge(&mut config, secrets);
        config
    }

    /// Anything after the configuration in a file, such as a stray `}` that closed it early and
    /// left the sections after it unread, is refused rather than ignored.
    #[test]
    fn a_file_with_anything_after_the_configuration_is_refused() {
        let whole = serde_json::to_string_pretty(&example_whole()).unwrap();
        assert!(load_from_files(&write_config_texts(&[&whole])).is_ok());

        let trailing = format!("{whole}\n}}");
        let err = load_from_files(&write_config_texts(&[&trailing]))
            .expect_err("a stray brace after the configuration")
            .to_string();
        assert!(err.contains("trailing characters"), "{err}");
    }

    /// A string given where a secret's section or list belongs is left out of the error, so a
    /// provider URL with its key, or a signing key, given in the wrong shape never reaches a log.
    #[test]
    fn a_secret_in_the_wrong_shape_is_left_out_of_the_error() {
        let key = "https://rpc.example.com/v2/s3cret-provider-key";
        let mut whole = example_whole();
        whole["chain_client"]["providers"] = key.into();
        let err = load_from_files(&write_config_files(&[whole]))
            .expect_err("1 URL where a list belongs")
            .to_string();
        assert!(err.contains("chain_client.providers"), "{err}");
        assert!(!err.contains("s3cret-provider-key"), "{err}");

        let (config, mut secrets) = example_split_from_its_secrets();
        secrets["signer"] =
            "0xac0974bec39a17e36ba4a6b4d238ff944bacb478cbed5efcae784d7bf4f2ff80".into();
        let err = load_from_files(&write_config_files(&[config, secrets]))
            .expect_err("a signing key where the signer's section belongs")
            .to_string();
        assert!(err.contains("signer"), "{err}");
        assert!(!err.contains("ac0974bec39a17e36ba4a6b4d"), "{err}");
    }

    /// A key given twice in 1 object of a file is refused with several files too, as it is with 1:
    /// otherwise the last of them would be used without a word.
    #[test]
    fn a_key_given_twice_in_1_of_several_files_is_refused() {
        let (config, _) = example_split_from_its_secrets();
        let config = serde_json::to_string(&config).unwrap();
        let secrets = r#"{"db": {"password": "first-s3cret", "password": "second-s3cret"}}"#;
        let paths = write_config_texts(&[&config, secrets]);
        let err = load_from_files(&paths)
            .expect_err("a key given twice")
            .to_string();
        assert!(err.contains("duplicate field `password`"), "{err}");
        assert!(err.contains(&paths[1].display().to_string()), "{err}");
        assert!(!err.contains("s3cret"), "{err}");
    }

    /// A later file that isn't JSON is refused, naming that file and quoting none of it.
    #[test]
    fn a_later_file_that_is_not_json_is_refused_naming_it() {
        let (config, _) = example_split_from_its_secrets();
        let config = serde_json::to_string(&config).unwrap();
        let paths = write_config_texts(&[&config, r#"{"db": {"password": s3cret}}"#]);
        let err = load_from_files(&paths).expect_err("not JSON").to_string();
        assert!(err.contains(&paths[1].display().to_string()), "{err}");
        assert!(!err.contains("s3cret"), "{err}");
    }

    #[test]
    fn strings_are_left_out_of_an_error_message() {
        assert_eq!(
            without_string_values(r#"a.b: invalid type: string "k\"e\\y", expected a sequence"#),
            "a.b: invalid type: a string, expected a sequence"
        );
        assert_eq!(
            without_string_values(r#"invalid value: string "x", expected y at line 1 column 2"#),
            "invalid value: a string, expected y at line 1 column 2"
        );
        assert_eq!(without_string_values("no string here"), "no string here");
    }

    /// A single file still reports where in it an error is.
    #[test]
    fn a_single_file_keeps_line_numbers_in_errors() {
        let paths = write_config_files(&[serde_json::json!({"db": {"url": 5}})]);
        let err = load_from_files(&paths)
            .expect_err("not a config")
            .to_string();
        assert!(err.contains("line "), "{err}");
    }

    #[test]
    fn no_file_or_a_missing_file_is_refused() {
        assert!(matches!(load_from_files(&[]), Err(Error::NoFiles)));
        let missing = std::path::PathBuf::from("/no/such/dipper/config.json");
        let err = load_from_files(&[missing]).err().unwrap().to_string();
        assert!(err.contains("/no/such/dipper/config.json"), "{err}");
    }

    /// The configuration as logged at startup shows the providers and webhook masked.
    #[test]
    fn the_logged_config_masks_url_keys() {
        let config = example_config_edited(|config| {
            config["chain_client"]["providers"] = serde_json::json!([
                "https://mainnet.infura.io/v3/0123456789abcdef0123456789abcdef"
            ]);
            config["alerts"] = serde_json::json!({
                "slack_webhook_url": "https://hooks.slack.com/services/T0/B0/not-a-real-key"
            });
        });
        let logged = format!("{config:?}");
        assert!(logged.contains("mainnet.infura.io/v3/***"), "{logged}");
        assert!(
            logged.contains("hooks.slack.com/***/***/***/***"),
            "{logged}"
        );
        assert!(!logged.contains("0123456789abcdef"), "{logged}");
        assert!(!logged.contains("not-a-real-key"), "{logged}");
    }

    /// The example's whole config: its config.json with its secrets.json merged in.
    fn example_config() -> serde_json::Value {
        let mut config = example_configmap();
        merge(&mut config, example_secrets());
        config
    }

    fn example_configmap() -> serde_json::Value {
        json_in(
            include_str!("../../../k8s/configmap-example.yaml"),
            "config.json",
        )
    }

    fn example_secrets() -> serde_json::Value {
        json_in(
            include_str!("../../../k8s/secret-example.yaml"),
            "secrets.json",
        )
    }

    /// The JSON file called `name` in the manifest `example`.
    fn json_in(example: &str, name: &str) -> serde_json::Value {
        let json: String = example
            .split_once(&format!("{name}: |\n"))
            .expect("the example holds the file")
            .1
            .lines()
            .map(|line| format!("{}\n", line.strip_prefix("    ").unwrap_or(line)))
            .collect();
        serde_json::from_str(&json).expect("the file is JSON")
    }

    /// The example as a whole config after `edit`, with the placeholders that are not valid values
    /// (the contracts not yet deployed and the signing key) filled in.
    fn example_config_edited(edit: impl FnOnce(&mut serde_json::Value)) -> Config {
        let mut config = example_config();
        config["dips"]["recurring_collector"] = "0x2222222222222222222222222222222222222222".into();
        config["dips"]["recurring_agreement_manager"] =
            "0x3333333333333333333333333333333333333333".into();
        config["signer"]["secret_key"] =
            "0xac0974bec39a17e36ba4a6b4d238ff944bacb478cbed5efcae784d7bf4f2ff80".into();
        edit(&mut config);
        serde_json::from_value(config).expect("the edited example is a valid config")
    }

    fn remove_sections(config: &mut serde_json::Value, sections: &[&str]) {
        let config = config.as_object_mut().expect("the config is an object");
        for section in sections {
            config.remove(*section);
        }
    }

    fn services_off(config: &Config) -> Vec<(&'static str, OffNoticeLevel)> {
        config
            .background_services_off()
            .into_iter()
            .map(|off| (off.section, off.level))
            .collect()
    }

    #[test]
    fn suggested_minimums_are_fetched_from_indexer_rs_every_6_hours_by_default() {
        let left_out = example_config_edited(|config| {
            remove_sections(config, &["suggested_minimums"]);
        });
        let empty: SuggestedMinimumsConfig =
            serde_json::from_str("{}").expect("an empty section parses");

        for section in [&left_out.suggested_minimums, &empty] {
            assert!(section.enabled);
            assert_eq!(section.interval, Duration::from_secs(21_600));
            assert_eq!(
                section.url.as_str(),
                "https://raw.githubusercontent.com/graphprotocol/indexer-rs/main/crates/config/\
                 suggested-min-grt-per-30-days.json"
            );
            assert_eq!(section.validate(), Ok(()));
        }
        // Operators open the file from the README, so it has to link the one dipper reads.
        let (repo, file) = SUGGESTED_MINIMUMS_URL
            .strip_prefix("https://raw.githubusercontent.com/")
            .and_then(|path| {
                path.match_indices('/')
                    .nth(1)
                    .map(|(at, _)| path.split_at(at))
            })
            .expect("the default address is a file on GitHub");
        let link = format!("https://github.com/{repo}/blob{file}");
        let readme = include_str!("../../../README.md");
        assert!(readme.contains(&link), "the README does not link {link}");
    }

    #[test]
    fn suggested_minimums_settings_the_fetch_cannot_run_with_are_refused() {
        let section = |json: &str| -> SuggestedMinimumsConfig {
            serde_json::from_str(json).expect("the section parses")
        };

        // An interval of 0 would fetch without a pause, and a very short one buys nothing.
        for interval in [0, 59] {
            let err = section(&format!(r#"{{"interval": {interval}}}"#))
                .validate()
                .expect_err("an interval under a minute");
            assert!(err.contains("suggested_minimums.interval"), "{err}");
        }
        assert_eq!(section(r#"{"interval": 60}"#).validate(), Ok(()));

        for url in ["ftp://prices.example/table.json", "file:///etc/table.json"] {
            let err = section(&format!(r#"{{"url": "{url}"}}"#))
                .validate()
                .expect_err("an address that is not http or https");
            assert!(err.contains("suggested_minimums.url"), "{err}");
        }
        assert_eq!(
            section(r#"{"url": "http://127.0.0.1:8686/table.json"}"#).validate(),
            Ok(())
        );

        // Switched off, its other settings are not used, so they are not checked.
        assert_eq!(
            section(r#"{"enabled": false, "interval": 0}"#).validate(),
            Ok(())
        );
        let misspelt = serde_json::from_str::<SuggestedMinimumsConfig>(r#"{"interval_secs": 60}"#);
        assert!(misspelt.is_err(), "a setting it does not know is refused");
    }

    /// Startup says when the default ceilings will not follow indexer-rs, and why: the fetch
    /// is switched off, or the operator set both ceilings and so left nothing to follow.
    #[test]
    fn startup_reports_ceilings_that_will_not_follow_indexer_rs() {
        let following = example_config_edited(|_| {});
        let switched_off = example_config_edited(|config| {
            config["suggested_minimums"] = serde_json::json!({"enabled": false});
        });
        let set_in_full = example_config_edited(|config| {
            config["dips"]["max_grt_per_30_days"] = serde_json::json!({"mainnet": 180});
            config["dips"]["fallback_max_grt_per_30_days"] = serde_json::json!(1_800);
        });
        let only_chains_set = example_config_edited(|config| {
            config["dips"]["max_grt_per_30_days"] = serde_json::json!({"mainnet": 180});
        });
        let notice = |config: &Config| {
            config
                .background_services_off()
                .into_iter()
                .find(|off| off.section == "suggested_minimums")
        };

        assert_eq!(notice(&following), None);
        assert_eq!(notice(&only_chains_set), None, "the fallback still follows");
        let off = notice(&switched_off).expect("a notice when switched off");
        assert_eq!(off.level, OffNoticeLevel::Info);
        assert!(off.message.contains("built into this release"), "{off:?}");
        let nothing_to_follow = notice(&set_in_full).expect("a notice when both are set");
        assert_eq!(nothing_to_follow.level, OffNoticeLevel::Info);
        assert!(
            nothing_to_follow.message.contains("max_grt_per_30_days")
                && nothing_to_follow
                    .message
                    .contains("fallback_max_grt_per_30_days"),
            "{nothing_to_follow:?}"
        );
    }

    #[test]
    fn the_example_config_loads_and_warns_of_no_service_left_off() {
        let config = example_config_edited(|_| {});

        assert!(config.validate_chain_listener().is_ok());
        assert!(config.validate_stated_sections().is_ok());
        let listener = config.chain_listener.as_ref().expect("the example has one");
        assert_eq!(
            listener.running_endpoint(),
            Some(&config.indexer_urls.subgraph_endpoint),
            "the listener runs, on the subgraph the startup error says it usually shares"
        );
        assert_eq!(
            services_off(&config),
            [("liveness_checker", OffNoticeLevel::Info),],
            "a deployment copied from the example starts with no warning about a service left off"
        );
    }

    /// A request opened over the admin RPC is stored under its signer. A consumer set up with
    /// any other address would not find it, so its cancel would do nothing and its request
    /// would open a 2nd one beside it.
    #[test]
    fn a_consumer_identity_the_admin_rpc_does_not_allow_gets_a_startup_warning() {
        const OPERATOR: &str = "0x8f8c426f956876325b1e037c6eae9b189952994c";
        const OTHER: &str = "0x1111111111111111111111111111111111111111";
        let warning = |requested_by: Option<&str>, allowed: &[&str]| {
            example_config_edited(|config| {
                config["admin_rpc"]["gateway_operator_allowlist"] = serde_json::json!(allowed);
                if let Some(requested_by) = requested_by {
                    config["indexing_request_consumer"] = serde_json::json!({
                        "kafka": { "brokers": ["localhost:9092"], "topic": "t" },
                        "requested_by": requested_by,
                    });
                }
            })
            .consumer_requester_warning()
        };

        let warned = warning(Some(OTHER), &[OPERATOR]).expect("a warning");
        assert!(warned.contains("indexing_request_consumer.requested_by"));
        assert!(warned.contains("admin_rpc.gateway_operator_allowlist"));
        assert!(warned.to_lowercase().contains(OTHER), "{warned}");
        // Studio only writes to the topic, so the warning must not send anyone looking for
        // an address Studio signs with.
        assert!(!warned.contains("Studio signs"), "{warned}");
        assert!(
            warning(Some(OTHER), &[]).is_some(),
            "an empty allowlist does not hold it either"
        );
        assert_eq!(warning(Some(OPERATOR), &[OTHER, OPERATOR]), None);
        assert_eq!(warning(None, &[OPERATOR]), None, "no consumer, no warning");
    }

    /// Startup logs the warning about the Kafka consumer's requester before it checks the sections
    /// after the consumer's, so the warning shows even when one of those is refused.
    #[test]
    fn the_consumer_warning_comes_before_a_later_section_is_refused() {
        let config = example_config_edited(|config| {
            config["indexing_request_consumer"] = serde_json::json!({
                "kafka": { "brokers": ["localhost:9092"], "topic": "t" },
                "requested_by": "0x1111111111111111111111111111111111111111",
            });
            config["health"]["listen_addr"] = config["admin_rpc"]["listen_addr"].clone();
        });
        let mut warnings = Vec::new();

        let err = config
            .validate(|warning| warnings.push(warning.to_string()))
            .expect_err("the health endpoint shares the admin RPC's port");

        assert!(err.starts_with("invalid health config: "), "{err}");
        assert_eq!(warnings.len(), 1, "{warnings:?}");
        assert!(
            warnings[0].starts_with("indexing_request_consumer.requested_by"),
            "{warnings:?}"
        );
    }

    /// Without the listener dipper never learns an offer was accepted, so leaving the section out
    /// must stop startup rather than run with it silently off.
    #[test]
    fn a_config_without_a_chain_listener_section_is_refused() {
        let config = example_config_edited(|config| remove_sections(config, &["chain_listener"]));

        let err = config
            .validate_chain_listener()
            .expect_err("a config with no chain_listener section must be refused");

        assert!(err.contains("no chain_listener section"), "{err}");
        assert!(
            err.contains(r#""chain_listener": {"subgraph_endpoint": "#),
            "the error says what to add to run it: {err}"
        );
        assert!(
            err.contains(r#""chain_listener": {"enabled": false}"#),
            "the error says what to add to run without it: {err}"
        );
        assert!(
            err.contains("indexer_urls.subgraph_endpoint"),
            "the error says where the subgraph's URL usually is already: {err}"
        );
    }

    #[test]
    fn a_chain_listener_section_that_leaves_out_enabled_runs_the_listener() {
        let config = example_config_edited(|config| {
            remove_sections(&mut config["chain_listener"], &["enabled"]);
        });

        assert!(config.validate_chain_listener().is_ok());
        let listener = config
            .chain_listener
            .as_ref()
            .expect("the section is there");
        assert!(listener.running_endpoint().is_some(), "the listener runs");
        assert!(
            services_off(&config)
                .iter()
                .all(|(section, _)| *section != "chain_listener"),
            "a running listener is not reported as off"
        );
    }

    #[test]
    fn a_chain_listener_switched_off_explicitly_is_accepted_and_reported() {
        let config = example_config_edited(|config| {
            config["chain_listener"] = serde_json::json!({"enabled": false});
        });

        assert!(
            config.validate_chain_listener().is_ok(),
            "switching the listener off needs no subgraph endpoint"
        );
        let listener = config
            .chain_listener
            .as_ref()
            .expect("the section is there");
        assert!(
            listener.running_endpoint().is_none(),
            "the listener does not run"
        );
        let reported: Vec<_> = config
            .background_services_off()
            .into_iter()
            .filter(|off| off.section == "chain_listener")
            .collect();
        assert_eq!(reported.len(), 1, "{reported:?}");
        assert_eq!(
            reported[0].level,
            OffNoticeLevel::Warn {
                event: "chain_listener_off"
            }
        );
        for meaning in [
            "accepted or cancelled",
            "no offer expires, accepted or not",
            "never gets a replacement indexer",
        ] {
            assert!(
                reported[0].message.contains(meaning),
                "the warning says what being off means: {}",
                reported[0].message
            );
        }
    }

    #[test]
    fn a_running_chain_listener_needs_a_subgraph_endpoint() {
        let config = example_config_edited(|config| {
            config["chain_listener"] = serde_json::json!({"enabled": true});
        });

        let err = config
            .validate_chain_listener()
            .expect_err("a listener with nothing to poll must be refused");

        assert!(err.contains("subgraph_endpoint"), "{err}");
    }

    /// Without expiry an unanswered offer keeps its place for ever, without reassignment a request
    /// left short of indexers is never topped up, and without the escrow reconciler an expired
    /// offer keeps its escrow, so none of them may be silently off.
    #[test]
    fn a_config_that_leaves_out_a_section_it_must_state_is_refused() {
        for section in ["expiration", "reassignment", "escrow_reconciler"] {
            let config = example_config_edited(|config| remove_sections(config, &[section]));

            let err = config
                .validate_stated_sections()
                .expect_err("a config that leaves the section out must be refused");

            assert!(err.contains(&format!("no {section} section")), "{err}");
            assert!(!err.contains("  "), "the error reads as 1 sentence: {err}");
            assert!(
                err.contains(&format!(r#""{section}": {{}}"#)),
                "the error says what to add to run it: {err}"
            );
            assert!(
                err.contains(&format!(r#""{section}": {{"enabled": false}}"#)),
                "the error says what to add to run without it: {err}"
            );
        }
    }

    #[test]
    fn an_empty_expiration_or_reassignment_section_runs_the_service() {
        let config = example_config_edited(|config| {
            config["expiration"] = serde_json::json!({});
            config["reassignment"] = serde_json::json!({});
        });

        assert!(config.validate_stated_sections().is_ok());
        assert!(config.expiration.as_ref().is_some_and(|c| c.enabled));
        assert!(config.reassignment.as_ref().is_some_and(|c| c.enabled));
        assert!(
            services_off(&config)
                .iter()
                .all(|(section, _)| !["expiration", "reassignment"].contains(section)),
            "a running service is not reported as off"
        );
    }

    /// Turning either service off is the operator's to choose, but it leaves requests without
    /// replacement indexers, so the choice is reported as a warning that is alerted on.
    #[test]
    fn expiration_or_reassignment_switched_off_explicitly_is_accepted_and_alerted_on() {
        let config = example_config_edited(|config| {
            config["expiration"] = serde_json::json!({"enabled": false});
            config["reassignment"] = serde_json::json!({"enabled": false});
        });

        assert!(config.validate_stated_sections().is_ok());
        let expiry_off = config
            .background_services_off()
            .into_iter()
            .find(|off| off.section == "expiration")
            .expect("expiry turned off is reported");
        for meaning in ["no replacement indexers", "new offers stop"] {
            assert!(
                expiry_off.message.contains(meaning),
                "the warning says what being off means: {}",
                expiry_off.message
            );
        }
        let reported: Vec<_> = services_off(&config)
            .into_iter()
            .filter(|(section, _)| ["expiration", "reassignment"].contains(section))
            .collect();
        assert_eq!(
            reported,
            [
                (
                    "expiration",
                    OffNoticeLevel::Warn {
                        event: "expiration_off"
                    }
                ),
                (
                    "reassignment",
                    OffNoticeLevel::Warn {
                        event: "reassignment_off"
                    }
                ),
            ]
        );
    }

    /// A section that leaves `enabled` out leaves an opt-in service off by its default, not by
    /// anything the section says, so it is reported as loudly as a missing section.
    #[test]
    fn an_opt_in_service_whose_section_leaves_out_enabled_is_reported_as_off_by_default() {
        for section in ["liveness_checker", "dips_info_watcher"] {
            let report = |enabled: Option<bool>| {
                let mut written = serde_json::json!({"interval": 300});
                if let Some(enabled) = enabled {
                    written["enabled"] = enabled.into();
                }
                example_config_edited(|config| config[section] = written)
                    .background_services_off()
                    .into_iter()
                    .find(|off| off.section == section)
            };

            let left_out = report(None).expect("a service its section leaves off is reported");
            assert!(
                matches!(left_out.level, OffNoticeLevel::Warn { .. }),
                "{section}: {left_out:?}"
            );
            assert!(
                left_out.message.contains(r#"leaves out "enabled""#)
                    && !left_out
                        .message
                        .contains("turned off in its config section"),
                "the notice says why {section} is off: {}",
                left_out.message
            );
            let written = report(Some(false)).expect("a service turned off is reported");
            assert_eq!(written.level, OffNoticeLevel::Info, "{section}");
            assert!(
                written.message.contains("turned off in its config section"),
                "{}",
                written.message
            );
            assert!(report(Some(true)).is_none(), "{section} runs");
        }
    }

    /// Reporting a section that leaves `enabled` out must not change whether the service runs.
    #[test]
    fn an_opt_in_service_runs_only_when_its_section_says_so() {
        let runs = |section: &str| {
            let liveness: LivenessCheckerConfig = serde_json::from_str(section).unwrap();
            let watcher: DipsInfoWatcherConfig = serde_json::from_str(section).unwrap();
            (liveness.is_enabled(), watcher.is_enabled())
        };

        assert_eq!(runs("{}"), (false, false));
        assert_eq!(runs(r#"{"enabled": false}"#), (false, false));
        assert_eq!(runs(r#"{"enabled": true}"#), (true, true));
    }

    /// The level and `event` tag of each line logged while `log` runs.
    fn logged(log: impl FnOnce()) -> Vec<(tracing::Level, Option<String>)> {
        use tracing_subscriber::layer::SubscriberExt as _;

        type Line = (tracing::Level, Option<String>);
        struct Lines(Arc<std::sync::Mutex<Vec<Line>>>);
        impl<S: tracing::Subscriber> tracing_subscriber::Layer<S> for Lines {
            fn on_event(
                &self,
                event: &tracing::Event<'_>,
                _: tracing_subscriber::layer::Context<'_, S>,
            ) {
                let mut tag = Tag(None);
                event.record(&mut tag);
                let line = (*event.metadata().level(), tag.0);
                self.0.lock().expect("not poisoned").push(line);
            }
        }
        struct Tag(Option<String>);
        impl tracing::field::Visit for Tag {
            fn record_debug(&mut self, field: &tracing::field::Field, value: &dyn std::fmt::Debug) {
                if field.name() == "event" {
                    self.0 = Some(format!("{value:?}").trim_matches('"').to_string());
                }
            }
        }

        let lines = Arc::default();
        let subscriber = tracing_subscriber::registry().with(Lines(Arc::clone(&lines)));
        tracing::subscriber::with_default(subscriber, log);
        std::mem::take(&mut *lines.lock().expect("not poisoned"))
    }

    /// The Slack alerts pick lines out by their `event` tag, so a warning that a service is off
    /// reaches an operator only with a tag that is alerted on by default.
    #[test]
    fn each_service_off_warning_carries_an_event_alerted_on_by_default() {
        let config = example_config_edited(|config| {
            for section in STATED_SECTIONS {
                config[section] = serde_json::json!({"enabled": false});
            }
            config["chain_listener"] = serde_json::json!({"enabled": false});
            config["liveness_checker"] = serde_json::json!({"interval": 300});
            config["dips_info_watcher"] = serde_json::json!({"enabled": false});
        });
        let alerted = AlertsConfig::default().events;

        let lines = logged(|| {
            config
                .background_services_off()
                .iter()
                .for_each(ServiceOff::log)
        });

        let warnings: Vec<_> = lines
            .iter()
            .filter(|(level, _)| *level == tracing::Level::WARN)
            .map(|(_, event)| event.clone().expect("a warning carries an event tag"))
            .collect();
        assert_eq!(warnings.len(), 5, "{lines:?}");
        for event in &warnings {
            assert!(
                alerted.contains(event),
                "{event} is not alerted on by default"
            );
        }
        let distinct: std::collections::BTreeSet<_> = warnings.iter().collect();
        assert_eq!(
            distinct.len(),
            warnings.len(),
            "each service has its own tag, so the throttle cannot fold 1 into another: {lines:?}"
        );
        for (level, event) in &lines {
            assert!(
                *level == tracing::Level::WARN || event.is_none(),
                "only the warnings are tagged for alerts: {lines:?}"
            );
        }
    }

    #[test]
    fn startup_reports_each_background_service_that_is_off() {
        const SECTIONS: [&str; 5] = [
            "expiration",
            "reassignment",
            "liveness_checker",
            "dips_info_watcher",
            "escrow_reconciler",
        ];
        let missing = example_config_edited(|config| remove_sections(config, &SECTIONS));
        let turned_off = example_config_edited(|config| {
            for section in SECTIONS {
                config[section] = serde_json::json!({"enabled": false});
            }
        });

        assert_eq!(
            services_off(&missing),
            [
                (
                    "expiration",
                    OffNoticeLevel::Warn {
                        event: "expiration_off"
                    }
                ),
                (
                    "reassignment",
                    OffNoticeLevel::Warn {
                        event: "reassignment_off"
                    }
                ),
                (
                    "liveness_checker",
                    OffNoticeLevel::Warn {
                        event: "liveness_checker_off"
                    }
                ),
                (
                    "dips_info_watcher",
                    OffNoticeLevel::Warn {
                        event: "dips_info_watcher_off"
                    }
                ),
                (
                    "escrow_reconciler",
                    OffNoticeLevel::Warn {
                        event: "escrow_reconciler_off"
                    }
                ),
            ]
        );
        for off in missing.background_services_off() {
            assert!(
                off.message.contains(r#""enabled": true"#),
                "a missing section's notice says how to turn the service on: {}",
                off.message
            );
        }
        assert_eq!(
            services_off(&turned_off),
            [
                (
                    "expiration",
                    OffNoticeLevel::Warn {
                        event: "expiration_off"
                    }
                ),
                (
                    "reassignment",
                    OffNoticeLevel::Warn {
                        event: "reassignment_off"
                    }
                ),
                ("liveness_checker", OffNoticeLevel::Info),
                ("dips_info_watcher", OffNoticeLevel::Info),
                (
                    "escrow_reconciler",
                    OffNoticeLevel::Warn {
                        event: "escrow_reconciler_off"
                    }
                ),
            ]
        );
    }

    #[test]
    fn private_indexer_addresses_are_refused_unless_the_config_allows_them() {
        let example =
            serde_json::from_value::<IndexerUrlsConfig>(example_config()["indexer_urls"].clone())
                .expect("the example's indexer_urls section is a valid indexer URLs config");
        let unset = serde_json::from_value::<IndexerUrlsConfig>(serde_json::json!({
            "subgraph_endpoint": "https://gateway.example.com/subgraphs/id/x",
            "update_interval": 60,
        }))
        .expect("indexer URLs config");

        assert!(!example.allow_private_addresses);
        assert!(!unset.allow_private_addresses);
    }

    #[test]
    fn the_example_configmap_liveness_checker_section_parses() {
        let liveness = serde_json::from_value::<LivenessCheckerConfig>(
            example_config()["liveness_checker"].clone(),
        )
        .expect("the example's liveness_checker section is a valid liveness checker config");
        let defaults = LivenessCheckerConfig::default();

        assert_eq!(
            liveness.unreachable_trip_fraction,
            defaults.unreachable_trip_fraction
        );
        assert_eq!(
            liveness.unreachable_trip_min_indexers,
            defaults.unreachable_trip_min_indexers
        );
    }

    #[test]
    fn the_example_configmap_request_chain_check_section_parses() {
        let check = serde_json::from_value::<RequestChainCheckConfig>(
            example_config()["request_chain_check"].clone(),
        )
        .expect("the example's request_chain_check section is a valid config");
        let defaults = RequestChainCheckConfig::default();

        assert_eq!(check.enabled, defaults.enabled);
        assert_eq!(check.ipfs_url, defaults.ipfs_url);
        assert_eq!(check.timeout, defaults.timeout);
    }

    #[test]
    fn a_request_chain_check_that_would_fail_every_request_is_rejected() {
        let zero = RequestChainCheckConfig {
            timeout: Duration::ZERO,
            ..RequestChainCheckConfig::default()
        };
        let off = RequestChainCheckConfig {
            enabled: false,
            ..zero.clone()
        };

        assert!(zero.validate().is_err());
        assert!(off.validate().is_ok(), "a check that is off never waits");
        assert!(RequestChainCheckConfig::default().validate().is_ok());
    }

    #[test]
    fn the_ipfs_endpoint_is_logged_without_its_credentials() {
        let config = RequestChainCheckConfig {
            ipfs_url: Url::parse("https://project:secret@ipfs.example.com:5001/").unwrap(),
            ..RequestChainCheckConfig::default()
        };

        assert_eq!(config.ipfs_host(), "ipfs.example.com:5001");
        // Startup logs the whole config with Debug, which must leave the credentials out too.
        let debugged = format!("{config:?}");
        assert!(!debugged.contains("secret"), "{debugged}");
        assert!(debugged.contains("ipfs.example.com:5001"), "{debugged}");
    }

    /// Offers stop expiring while the chain listener's saved time is stuck, while a set-aside change
    /// keeps failing, or while the subgraph has stalled, so those alerts go to Slack by default.
    #[test]
    fn the_alerts_for_offers_that_stop_expiring_are_on_by_default() {
        let events = AlertsConfig::default().events;
        for event in [
            "expiration_clock_stale",
            "chain_listener_set_aside_changes_failing",
            "expiration_chain_time_behind",
        ] {
            assert!(
                events.iter().any(|e| e == event),
                "{event} isn't alerted on"
            );
        }
    }

    #[test]
    fn the_example_configmap_alerts_section_parses() {
        let config = example_config();

        let alerts = serde_json::from_value::<AlertsConfig>(config["alerts"].clone())
            .expect("the example's alerts section is a valid alerts config");
        assert!(alerts.slack_webhook_url.is_some());
        assert!(
            config["alerts"].get("events").is_none(),
            "a deployment copied from the example keeps every event later added to the defaults"
        );
        assert_eq!(alerts.events, AlertsConfig::default().events);
    }

    #[test]
    fn the_config_dump_names_endpoints_by_host_and_hides_the_subgraph_key() {
        let gateway = "https://gateway.example.com/api/url-key/subgraphs/id/x";
        let listener = serde_json::from_value::<ChainListenerConfig>(serde_json::json!({
            "enabled": true,
            "subgraph_endpoint": gateway,
            "subgraph_api_key": "header-key",
        }))
        .expect("chain listener config");
        let indexer_urls = serde_json::from_value::<IndexerUrlsConfig>(serde_json::json!({
            "subgraph_endpoint": gateway,
            "update_interval": 60,
        }))
        .expect("indexer URLs config");
        let chain_client = serde_json::from_value::<ChainClientConfig>(serde_json::json!({
            "enabled": true,
            "providers": ["https://rpc.example.com/v2/rpc-key"],
        }))
        .expect("chain client config");

        let dumped = format!("{listener:?} {indexer_urls:?} {chain_client:?}");

        for secret in ["url-key", "header-key", "rpc-key"] {
            assert!(!dumped.contains(secret), "{secret} in {dumped}");
        }
        assert!(dumped.contains("gateway.example.com"), "{dumped}");
        assert!(dumped.contains("rpc.example.com"), "{dumped}");
    }

    /// A database URL may carry a user and password, so logs name the database by host, port
    /// and name only, both in the startup line and in the config dump.
    #[test]
    fn the_database_is_named_without_its_credentials() {
        let db = serde_json::from_value::<DbConfig>(serde_json::json!({
            "url": "postgres://dipper:url-password@db.example.com:5432/dipper?password=query-password",
            "username": "dipper",
            "password": "field-password",
        }))
        .expect("db config");

        assert_eq!(database_name(&db.url), "db.example.com:5432/dipper");
        let dumped = format!("{db:?}");
        for secret in ["url-password", "query-password", "field-password"] {
            assert!(!dumped.contains(secret), "{secret} in {dumped}");
        }
        assert!(dumped.contains("db.example.com:5432/dipper"), "{dumped}");
    }

    #[test]
    fn a_malformed_secret_url_is_refused_without_repeating_it() {
        let chain_client = serde_json::from_value::<ChainClientConfig>(serde_json::json!({
            "enabled": true,
            "providers": ["rpc.example.com/v2/rpc-key"],
        }))
        .expect_err("a provider without a scheme is refused");
        let alerts = serde_json::from_value::<AlertsConfig>(serde_json::json!({
            "slack_webhook_url": "hooks.slack.com/services/T/B/webhook-secret",
        }))
        .expect_err("a webhook without a scheme is refused");

        let refused = format!("{chain_client} {alerts}");

        assert!(refused.contains("relative URL without a base"), "{refused}");
        for secret in ["rpc-key", "webhook-secret"] {
            assert!(!refused.contains(secret), "{secret} in {refused}");
        }
    }

    #[test]
    fn names_the_default_events_a_configured_list_leaves_out() {
        let alerts = serde_json::from_str::<AlertsConfig>(
            r#"{"events": ["rpc_blocks_refused", "some_other_event"]}"#,
        )
        .expect("alerts config");

        let mut left_out = AlertsConfig::default().events;
        left_out.retain(|event| event != "rpc_blocks_refused");
        assert_eq!(alerts.default_events_left_out(), left_out);
        assert!(AlertsConfig::default().default_events_left_out().is_empty());
    }

    #[test]
    fn alerts_config_takes_a_webhook_and_keeps_the_default_events() {
        let alerts = serde_json::from_str::<AlertsConfig>(
            r#"{"slack_webhook_url": "https://hooks.slack.com/services/T/B/x", "throttle": 60}"#,
        )
        .expect("alerts config");

        assert!(alerts.slack_webhook_url.is_some());
        assert_eq!(alerts.throttle, Duration::from_secs(60));
        assert_eq!(alerts.events, AlertsConfig::default().events);
        let logged = format!("{alerts:?}");
        assert!(
            logged.contains("https://hooks.slack.com/***/***/***/***"),
            "the webhook shows its host, its path masked: {logged}"
        );
    }

    /// A misspelled key would otherwise be dropped in silence, leaving an operator who meant to
    /// change the endpoint with the defaults and no sign that the setting never took effect.
    #[test]
    fn health_config_rejects_an_unknown_key() {
        let err = serde_json::from_str::<HealthConfig>(r#"{"enable": false}"#)
            .expect_err("an unknown key must be rejected");

        assert!(
            err.to_string().contains("enable"),
            "the error should name the offending key, got: {err}"
        );
    }

    /// Every config section rejects an unknown key instead of silently dropping it, so
    /// an operator's typo surfaces at startup rather than reverting that setting to its
    /// default with no trace. Covers the background-service sections tuned in production.
    #[test]
    fn config_sections_reject_unknown_keys() {
        fn assert_rejects<T: serde::de::DeserializeOwned + std::fmt::Debug>(section: &str) {
            let err = serde_json::from_str::<T>(r#"{"totally_not_a_field": true}"#)
                .expect_err(&format!("{section} must reject an unknown key"));
            assert!(
                err.to_string().contains("totally_not_a_field"),
                "{section} error should name the unknown key, got: {err}"
            );
        }

        assert_rejects::<ReassignmentConfig>("reassignment");
        assert_rejects::<ExpirationConfig>("expiration");
        assert_rejects::<EscrowReconcilerConfig>("escrow_reconciler");
        assert_rejects::<LivenessCheckerConfig>("liveness_checker");
        assert_rejects::<DipsInfoWatcherConfig>("dips_info_watcher");
        assert_rejects::<IndexerClientConfig>("indexer_client");
        assert_rejects::<EventStreamingConfig>("event_streaming_config");
    }

    /// A mistyped top-level section name (`expiraton` for `expiration`) is rejected
    /// outright, so a whole block of settings can never silently fall back to defaults.
    #[test]
    fn top_level_config_rejects_an_unknown_section() {
        let err = serde_json::from_str::<Config>(r#"{"expiraton": {}}"#)
            .expect_err("an unknown top-level section must be rejected");
        assert!(
            err.to_string().contains("expiraton"),
            "the error should name the unknown section, got: {err}"
        );
    }

    #[test]
    fn health_validate_rejects_a_port_shared_with_the_admin_rpc() {
        let health = HealthConfig {
            listen_addr: "0.0.0.0:8545".parse().unwrap(),
            ..HealthConfig::default()
        };
        let admin_rpc = "127.0.0.1:8545".parse().unwrap();

        let err = health
            .validate(admin_rpc)
            .expect_err("a shared port must be rejected even across interfaces");
        assert!(
            err.contains("8545"),
            "the error should name the port: {err}"
        );

        assert!(
            HealthConfig::default().validate(admin_rpc).is_ok(),
            "distinct ports are fine"
        );
    }

    #[test]
    fn logging_defaults_to_text_and_takes_json() {
        let config = example_config_edited(|_| {});
        assert_eq!(
            config.logging.format,
            LogFormat::Text,
            "no section means text"
        );
        let config = example_config_edited(|config| {
            config["logging"] = serde_json::json!({"format": "json"});
        });
        assert_eq!(config.logging.format, LogFormat::Json);
        let err = serde_json::from_value::<LoggingConfig>(serde_json::json!({"format": "xml"}))
            .expect_err("an unknown format is refused");
        assert!(err.to_string().contains("xml"), "{err}");
    }

    #[test]
    fn db_config_may_leave_the_password_out() {
        // A database that asks for no password (one reached through the Cloud SQL Auth Proxy with
        // automatic IAM authentication, or a local one trusting its clients) needs none here.
        let db: Result<DbConfig, _> = serde_json::from_value(serde_json::json!({
            "url": "postgres://127.0.0.1:5432/dipper",
            "username": "dipper",
        }));
        let db = db.expect("a db section without a password is valid");
        assert!(db.password.is_none(), "no password is set");
    }

    #[test]
    fn startup_refuses_a_database_it_cannot_tell_from_another() {
        let config = example_config_edited(|config| {
            config["db"]["url"] = "postgres://db.example.com:5432/dipper".into();
        });

        let err = config.validate(|_| {}).expect_err("no sslmode");

        assert!(err.contains("db.allow_unverified_server"), "{err}");
    }

    #[test]
    fn example_config_has_db_connections_for_its_worker_loops() {
        // The example is what operators copy: a pool it sizes too small for its own worker
        // loops makes dipper refuse to start on an unedited copy.
        let config = example_config_edited(|_| {});
        assert_eq!(config.validate_db_pool(), Ok(()));
    }

    #[test]
    fn db_pool_must_serve_every_worker_loop_and_the_reserve() {
        let with = |workers: usize, max_connections: u32| {
            example_config_edited(|config| {
                config["worker_concurrency"] = workers.into();
                config["db"]["max_connections"] = max_connections.into();
            })
            .validate_db_pool()
        };
        let needed = 8 * DB_CONNECTIONS_PER_WORKER_LOOP + DB_CONNECTIONS_RESERVED;
        let needed = u32::try_from(needed).unwrap();
        assert_eq!(
            with(8, needed),
            Ok(()),
            "exactly enough connections is fine"
        );
        let err = with(8, needed - 1).expect_err("1 connection short must be refused");
        assert!(
            err.contains(&format!("at least {needed}")),
            "the error names the size to raise db.max_connections to: {err}"
        );
    }

    #[test]
    fn default_db_pool_serves_the_default_worker_concurrency() {
        let config = example_config_edited(|config| {
            let db = config["db"].as_object_mut().unwrap();
            db.remove("max_connections");
            config.as_object_mut().unwrap().remove("worker_concurrency");
        });
        assert_eq!(config.validate_db_pool(), Ok(()));
    }

    #[test]
    fn db_pool_check_refuses_zero_worker_loops() {
        let config = example_config_edited(|config| config["worker_concurrency"] = 0.into());
        assert_eq!(
            config.validate_db_pool(),
            Err("worker_concurrency must be at least 1".to_string())
        );
    }

    /// A broadcast attempt must end well within the 15 seconds a dipper taking over waits for
    /// one of the process it replaces.
    #[test]
    fn chain_client_request_timeout_stays_below_a_takeovers_wait() {
        let with = |secs: u64| {
            example_config_edited(|config| {
                config["chain_client"]["request_timeout"] = secs.into();
            })
            .chain_client
            .expect("the example has a chain_client section")
            .validate()
        };
        assert_eq!(with(10), Ok(()), "the default");
        assert_eq!(with(12), Ok(()));
        let err = with(13).expect_err("too close to the takeover's wait");
        assert!(err.contains("at most 12s"), "{err}");
    }

    /// Dipper can't sign agreements without the chain client, so startup refuses a config that
    /// leaves it out or turns it off, as well as one whose own settings are refused.
    #[test]
    fn startup_refuses_a_chain_client_that_is_missing_off_or_invalid() {
        let refusal = |edit: fn(&mut serde_json::Value)| {
            example_config_edited(edit)
                .required_chain_client()
                .map(|_| ())
                .expect_err("the chain client is refused")
        };

        let missing = refusal(|config| remove_sections(config, &["chain_client"]));
        let off = refusal(|config| config["chain_client"]["enabled"] = false.into());
        let invalid = refusal(|config| config["chain_client"]["request_timeout"] = 13.into());

        for err in [&missing, &off] {
            assert!(err.starts_with("chain_client must be enabled"), "{err}");
        }
        assert!(
            invalid.starts_with("invalid chain client config: chain_client.request_timeout"),
            "{invalid}"
        );
    }

    #[test]
    fn health_validate_rejects_an_ephemeral_port() {
        let health = HealthConfig {
            listen_addr: "0.0.0.0:0".parse().unwrap(),
            ..HealthConfig::default()
        };
        let admin_rpc = "0.0.0.0:8545".parse().unwrap();

        assert!(
            health.validate(admin_rpc).is_err(),
            "port 0 must be rejected: the probe targets a fixed port"
        );
        assert!(
            HealthConfig {
                enabled: false,
                ..health
            }
            .validate(admin_rpc)
            .is_ok(),
            "a disabled endpoint binds nothing, so its address does not matter"
        );
    }
}
