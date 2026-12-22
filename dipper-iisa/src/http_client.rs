//! HTTP client for IISA (Indexing Indexer Selection Algorithm), which picks indexers for a
//! deployment. The IISA container scores candidates from BigQuery performance data and GeoIP
//! diversity, filters them, and runs the selection; this client sends requests and reads answers.

use std::{
    collections::{BTreeSet, HashMap},
    time::Duration,
};

use async_trait::async_trait;
use dipper_core::http_body::read_body;
use rand::Rng;
use reqwest::Client;
use serde::{Deserialize, Serialize, de::DeserializeOwned};
use thegraph_core::{DeploymentId, IndexerId};

use crate::api::{
    CandidateSelection, DipsAcceptingSnapshot, PriceCeilings, SelectedIndexer, SelectionContext,
    SelectionError,
};

/// Configuration for the HTTP client.
#[derive(Debug, Clone)]
pub struct HttpClientConfig {
    /// Total timeout for request + response
    pub request_timeout: Duration,
    /// Timeout for TCP connection establishment
    pub connect_timeout: Duration,
    /// Retries after the first attempt fails, so `max_retries = 3` allows up to 4 attempts.
    pub max_retries: u32,

    /// Bearer token for the authenticated `GET /dips-indexers` endpoint. `None`
    /// omits the header (local dev where IISA auth is off).
    pub push_token: Option<String>,
}

impl Default for HttpClientConfig {
    fn default() -> Self {
        Self {
            request_timeout: Duration::from_secs(30),
            connect_timeout: Duration::from_secs(10),
            max_retries: 3,
            push_token: None,
        }
    }
}

/// HTTP client for the IISA container service.
#[derive(Clone)]
pub struct HttpIisaClient {
    client: Client,
    endpoint: String,
    config: HttpClientConfig,
}

/// Request body for the /select-indexers endpoint.
#[derive(Debug, Clone, Serialize)]
struct SelectionRequest {
    /// The deployment ID to select indexers for
    deployment_id: String,

    /// List of existing indexer IDs already assigned to this deployment
    #[serde(skip_serializing_if = "Option::is_none")]
    existing_indexers: Option<Vec<String>>,

    /// Pending agreements: deployment ID -> list of indexer IDs
    #[serde(skip_serializing_if = "Option::is_none")]
    pending_agreements: Option<HashMap<String, Vec<String>>>,

    /// Target group size: number of indexers to select
    num_candidates: usize,

    /// Indexer IDs to exclude from selection entirely (maps from `indexer_denylist`)
    #[serde(skip_serializing_if = "Option::is_none")]
    blocklist: Option<Vec<String>>,

    /// Declined indexers: deployment ID -> list of indexer IDs that recently declined
    #[serde(skip_serializing_if = "Option::is_none")]
    declined_indexers: Option<HashMap<String, Vec<String>>>,

    /// Chain ID (e.g. "arbitrum-one") for filtering by supported networks
    #[serde(skip_serializing_if = "Option::is_none")]
    chain_id: Option<String>,

    /// Payment ceiling: maximum GRT per 30 days
    #[serde(skip_serializing_if = "Option::is_none")]
    max_grt_per_30_days: Option<f64>,

    /// Payment ceiling: maximum GRT per billion entities per 30 days
    #[serde(skip_serializing_if = "Option::is_none")]
    max_grt_per_billion_entities_per_30_days: Option<f64>,

    /// Expected DIPs fees per indexer in GRT per 28 days from accepted agreements
    #[serde(skip_serializing_if = "Option::is_none")]
    optimistic_dips_fees: Option<HashMap<String, f64>>,

    /// Entities in the newest claim on the deployment
    #[serde(skip_serializing_if = "Option::is_none")]
    latest_entity_count: Option<u64>,

    /// The cap in every agreement's terms, in GRT per 30 days
    #[serde(skip_serializing_if = "Option::is_none")]
    max_agreement_grt_per_30_days: Option<f64>,
}

/// Response from the /select-indexers endpoint, in the legacy format (a flat list of indexer ID
/// strings) or the new one (a list of objects with pricing).
#[derive(Debug, Deserialize)]
struct SelectionResponse {
    /// The deployment ID (echoed back, not used by client)
    #[serde(rename = "deployment_id")]
    _deployment_id: String,

    /// Full list of selected indexers.
    ///
    /// Each entry is either a plain string (legacy) or an object with pricing fields.
    indexers: Vec<IndexerEntry>,
}

/// An indexer entry in the IISA response: either a legacy plain string ID like `"0xABC..."`, or an
/// object like `{"id": "0xABC...", "min_grt_per_30_days": 450.0}`.
#[derive(Debug, Deserialize)]
#[serde(untagged)]
enum IndexerEntry {
    WithPricing {
        id: String,
        #[serde(default)]
        min_grt_per_30_days: Option<f64>,
        #[serde(default)]
        min_grt_per_billion_entities_per_30_days: Option<f64>,
    },
    LegacyId(String),
}

/// Response from the `GET /dips-indexers` endpoint (the `count` field is ignored).
#[derive(Debug, Deserialize)]
struct DipsIndexersResponse {
    #[serde(default)]
    computed_at: Option<String>,
    #[serde(default)]
    indexers: Vec<String>,
}

/// Whether an HTTP error is worth retrying: a timeout, a failed connect, a broken response body, or
/// a failed send. Failed sends are often permanent, but are retried in case they are transient,
/// such as under resource pressure; they are rare in practice.
fn is_retryable_error(err: &reqwest::Error) -> bool {
    err.is_timeout() || err.is_connect() || err.is_body() || err.is_request()
}

/// Check if an HTTP status code is retryable (5xx server errors).
fn is_retryable_status(status: reqwest::StatusCode) -> bool {
    status.is_server_error()
}

/// How much of a rejection's response body to keep. A validation error leads with
/// the field at fault, then echoes the whole request, which can be large.
const MAX_REJECTION_BODY_BYTES: usize = 1024;

/// The longest answer read. A real one names a few hundred indexers in a few kilobytes.
const MAX_ANSWER_BYTES: usize = 4 * 1024 * 1024;

/// Reads the answer to a request IISA accepted, up to [`MAX_ANSWER_BYTES`].
async fn read_answer<T: DeserializeOwned>(response: reqwest::Response) -> anyhow::Result<T> {
    let body = read_body(response, MAX_ANSWER_BYTES).await?;
    Ok(serde_json::from_slice(&body)?)
}

/// Reads the first [`MAX_REJECTION_BODY_BYTES`] of a refusal's body, noting that it goes on if it
/// does. The rest is never read, however long it is.
async fn start_of_body(mut response: reqwest::Response) -> Result<String, reqwest::Error> {
    let mut body = Vec::new();
    while body.len() <= MAX_REJECTION_BODY_BYTES {
        let Some(chunk) = response.chunk().await? else {
            return Ok(String::from_utf8_lossy(&body).into_owned());
        };
        let room = MAX_REJECTION_BODY_BYTES + 1 - body.len();
        body.extend_from_slice(&chunk[..chunk.len().min(room)]);
    }
    let start = String::from_utf8_lossy(&body[..MAX_REJECTION_BODY_BYTES]);
    // The cut can fall inside a character, which then reads as the replacement character.
    let start = start.trim_end_matches(char::REPLACEMENT_CHARACTER);
    Ok(format!(
        "{start}... (longer than {MAX_REJECTION_BODY_BYTES} bytes)"
    ))
}

/// Turn a response IISA refused (a status retrying won't change) into
/// [`SelectionError::IisaRejected`], logging the status and body that explain why.
async fn rejection(endpoint: &str, response: reqwest::Response) -> SelectionError {
    let status = response.status().as_u16();
    let body = match start_of_body(response).await {
        Ok(body) => body,
        Err(e) => format!("<could not read the response body: {e}>"),
    };
    tracing::error!(endpoint, status, body = %body, "IISA rejected the request");
    SelectionError::IisaRejected { status, body }
}

/// What came of 1 attempt at an IISA request.
enum Attempt {
    /// An answer to return as it is: a success, or a failure a retry can't fix.
    Done(Result<reqwest::Response, SelectionError>),
    /// A failure a retry may fix, described for the log.
    Failed(String),
}

/// Describes a 5xx answer from IISA for the log: its status and the start of its body, which
/// says why, such as IISA still loading its data.
async fn server_error(response: reqwest::Response) -> String {
    let status = response.status();
    match start_of_body(response).await {
        Ok(body) if body.is_empty() => format!("HTTP status {status}"),
        Ok(body) => format!("HTTP status {status}: {body}"),
        Err(e) => format!("HTTP status {status}, with a body that could not be read: {e}"),
    }
}

/// Sends `request` once to IISA's `endpoint` and sorts the outcome for [`HttpIisaClient`]'s
/// retry loop.
async fn send_once(endpoint: &'static str, request: reqwest::RequestBuilder) -> Attempt {
    match request.send().await {
        Ok(response) if response.status().is_success() => Attempt::Done(Ok(response)),
        Ok(response) if is_retryable_status(response.status()) => {
            Attempt::Failed(server_error(response).await)
        }
        Ok(response) => Attempt::Done(Err(rejection(endpoint, response).await)),
        Err(e) if is_retryable_error(&e) => {
            Attempt::Failed(format!("{:#}", anyhow::Error::from(e)))
        }
        Err(e) => {
            let e = anyhow::Error::from(e);
            tracing::error!(
                endpoint,
                error = %format_args!("{e:#}"),
                "IISA request failed with an error a retry can't fix"
            );
            Attempt::Done(Err(SelectionError::Error(e)))
        }
    }
}

/// Retry delay with exponential backoff from 100ms, capped at 5s. Jitter of +/- 25% keeps many
/// clients from retrying at the same moment.
fn calculate_retry_delay(attempt: u32) -> Duration {
    const BASE_MS: u64 = 100;
    const MAX_MS: u64 = 5000;

    let exponential = BASE_MS.saturating_mul(2u64.saturating_pow(attempt.saturating_sub(1)));
    let capped = exponential.min(MAX_MS);

    // Add jitter: +/- 25%
    let jitter_range = capped / 4;
    if jitter_range == 0 {
        return Duration::from_millis(capped);
    }

    let mut rng = rand::rng();
    let jitter: u64 = rng.random_range(0..(jitter_range * 2));
    let with_jitter = capped.saturating_sub(jitter_range).saturating_add(jitter);

    Duration::from_millis(with_jitter)
}

impl HttpIisaClient {
    /// Creates a client for the IISA service at `endpoint` (e.g. "http://iisa-service:8080") with
    /// the default configuration.
    pub fn new(endpoint: String) -> Self {
        Self::with_config(endpoint, HttpClientConfig::default())
    }

    /// Creates a client for the IISA service at `endpoint` (e.g. "http://iisa-service:8080") with
    /// the given timeouts and retries.
    #[expect(
        clippy::expect_used,
        reason = "predates this lint; fix when next touched"
    )]
    pub fn with_config(endpoint: String, config: HttpClientConfig) -> Self {
        let endpoint = if endpoint.ends_with('/') {
            endpoint
        } else {
            format!("{}/", endpoint)
        };

        let client = Client::builder()
            .timeout(config.request_timeout)
            .connect_timeout(config.connect_timeout)
            .build()
            .expect("Failed to build HTTP client");

        Self {
            client,
            endpoint,
            config,
        }
    }

    /// Check if the IISA service is healthy.
    pub async fn health_check(&self) -> Result<bool, SelectionError> {
        let url = format!("{}health", self.endpoint);

        let response =
            self.client.get(&url).send().await.map_err(|e| {
                SelectionError::Error(anyhow::anyhow!("Health check failed: {}", e))
            })?;

        Ok(response.status().is_success())
    }

    /// GET the DIPs-accepting set from IISA, with retry/backoff and bearer auth.
    async fn get_dips_indexers(
        &self,
        chain: &str,
        ceilings: PriceCeilings,
    ) -> Result<DipsIndexersResponse, SelectionError> {
        let url = format!("{}dips-indexers", self.endpoint);
        let response = self
            .send_with_retry("/dips-indexers", || {
                let mut req = self.client.get(&url).query(&[("chain", chain)]);
                if let Some(max_grt) = ceilings.max_grt_per_30_days {
                    req = req.query(&[("max_grt_per_30_days", max_grt.to_string().as_str())]);
                }
                if let Some(max_entity_grt) = ceilings.max_grt_per_billion_entities_per_30_days {
                    req = req.query(&[(
                        "max_grt_per_billion_entities_per_30_days",
                        max_entity_grt.to_string().as_str(),
                    )]);
                }
                if let Some(token) = &self.config.push_token {
                    req = req.bearer_auth(token);
                }
                req
            })
            .await?;
        read_answer(response).await.map_err(|e| {
            SelectionError::Error(anyhow::anyhow!(
                "Failed to parse /dips-indexers response: {e:#}"
            ))
        })
    }

    /// POST a selection request to IISA, with retry/backoff.
    async fn post_with_retry<T: DeserializeOwned>(
        &self,
        url: &str,
        request: &SelectionRequest,
    ) -> Result<T, SelectionError> {
        let response = self
            .send_with_retry("/select-indexers", || self.client.post(url).json(request))
            .await?;
        read_answer(response)
            .await
            .map_err(|e| SelectionError::Error(anyhow::anyhow!("Failed to parse response: {e:#}")))
    }

    /// Sends the request `build` makes, again after a pause while IISA answers 5xx or the request
    /// fails in a way a retry may fix, up to `max_retries` more times. Each failure is logged with
    /// its cause, so a request that runs out of retries says why. A 4xx answer is never retried.
    async fn send_with_retry(
        &self,
        endpoint: &'static str,
        build: impl Fn() -> reqwest::RequestBuilder,
    ) -> Result<reqwest::Response, SelectionError> {
        let attempts = self.config.max_retries.saturating_add(1);
        for attempt in 1..=attempts {
            let failure = match send_once(endpoint, build()).await {
                Attempt::Done(result) => return result,
                Attempt::Failed(failure) => failure,
            };
            if attempt == attempts {
                tracing::error!(
                    endpoint,
                    attempts,
                    error = %failure,
                    "IISA request failed after all retries"
                );
                break;
            }
            let delay = calculate_retry_delay(attempt);
            tracing::info!(
                endpoint,
                attempt,
                attempts,
                delay_ms = delay.as_millis(),
                error = %failure,
                "IISA request failed; will retry"
            );
            tokio::time::sleep(delay).await;
        }
        Err(SelectionError::IisaServiceUnavailable)
    }

    /// Format existing indexers from context for the HTTP request.
    ///
    /// Returns `None` if the list is empty to skip serialization.
    fn format_existing_indexers(context: &SelectionContext) -> Option<Vec<String>> {
        if context.existing_indexers.is_empty() {
            None
        } else {
            Some(
                context
                    .existing_indexers
                    .iter()
                    .map(|id| format!("{:#x}", id))
                    .collect(),
            )
        }
    }

    /// Pending agreements for the HTTP request, as 1 entry under the deployment being selected for.
    /// IISA pools every entry into 1 set it won't pick, so each indexer goes once, not once per
    /// deployment, which grew the request with dipper's workload. `None` when empty.
    fn format_pending_agreements(
        deployment_id: DeploymentId,
        context: &SelectionContext,
    ) -> Option<HashMap<String, Vec<String>>> {
        let indexers: BTreeSet<String> = context
            .pending_agreements
            .values()
            .flatten()
            .map(|id| format!("{:#x}", id))
            .collect();
        if indexers.is_empty() {
            return None;
        }
        Some(HashMap::from([(
            deployment_id.to_string(),
            indexers.into_iter().collect(),
        )]))
    }

    /// Format indexer denylist from context as `blocklist` for the HTTP request.
    ///
    /// Returns `None` if the list is empty to skip serialization.
    fn format_blocklist(context: &SelectionContext) -> Option<Vec<String>> {
        if context.indexer_denylist.is_empty() {
            None
        } else {
            Some(
                context
                    .indexer_denylist
                    .iter()
                    .map(|id| format!("{:#x}", id))
                    .collect(),
            )
        }
    }

    /// Optimistic DIPs fees for the HTTP request, keyed by lowercase hex indexer ID. `None` when
    /// empty, to skip serialization.
    fn format_optimistic_dips_fees(context: &SelectionContext) -> Option<HashMap<String, f64>> {
        if context.optimistic_dips_fees.is_empty() {
            None
        } else {
            Some(
                context
                    .optimistic_dips_fees
                    .iter()
                    .map(|(id, fee)| (format!("{:#x}", id), *fee))
                    .collect(),
            )
        }
    }

    /// The declined indexers of the deployment being selected for. IISA reads only that entry, and
    /// sending every deployment's grew the request with each recent decline. `None` when the entry
    /// is missing or empty, to skip serialization.
    fn format_declined_indexers(
        deployment_id: DeploymentId,
        context: &SelectionContext,
    ) -> Option<HashMap<String, Vec<String>>> {
        let indexer_ids = context
            .declined_indexers
            .get(&deployment_id)
            .filter(|ids| !ids.is_empty())?;
        Some(HashMap::from([(
            deployment_id.to_string(),
            indexer_ids.iter().map(|id| format!("{:#x}", id)).collect(),
        )]))
    }
}

#[async_trait]
impl CandidateSelection for HttpIisaClient {
    async fn select_indexers(
        &self,
        deployment_id: DeploymentId,
        num_candidates: usize,
        context: &SelectionContext,
    ) -> Result<Vec<SelectedIndexer>, SelectionError> {
        if num_candidates == 0 {
            return Ok(Vec::new());
        }

        let request = SelectionRequest {
            deployment_id: deployment_id.to_string(),
            existing_indexers: Self::format_existing_indexers(context),
            pending_agreements: Self::format_pending_agreements(deployment_id, context),
            num_candidates,
            blocklist: Self::format_blocklist(context),
            declined_indexers: Self::format_declined_indexers(deployment_id, context),
            chain_id: context.chain_id.clone(),
            max_grt_per_30_days: context.max_grt_per_30_days,
            max_grt_per_billion_entities_per_30_days: context
                .max_grt_per_billion_entities_per_30_days,
            optimistic_dips_fees: Self::format_optimistic_dips_fees(context),
            latest_entity_count: context.latest_entity_count,
            max_agreement_grt_per_30_days: context.max_agreement_grt_per_30_days,
        };

        let url = format!("{}select-indexers", self.endpoint);
        let result = self.post_with_retry(&url, &request).await;
        record_request("select-indexers", &result);
        let result: SelectionResponse = result?;

        // Parse returned indexer entries into SelectedIndexer types
        let mut selected = Vec::with_capacity(result.indexers.len());
        for entry in result.indexers {
            let (id_str, min_grt, min_entity_grt) = match entry {
                IndexerEntry::WithPricing {
                    id,
                    min_grt_per_30_days,
                    min_grt_per_billion_entities_per_30_days,
                } => (
                    id,
                    min_grt_per_30_days,
                    min_grt_per_billion_entities_per_30_days,
                ),
                IndexerEntry::LegacyId(id) => (id, None, None),
            };
            match id_str.parse::<IndexerId>() {
                Ok(id) => selected.push(SelectedIndexer {
                    id,
                    min_grt_per_30_days: min_grt,
                    min_grt_per_billion_entities_per_30_days: min_entity_grt,
                }),
                Err(e) => {
                    tracing::warn!("Failed to parse indexer ID '{}': {}", id_str, e);
                }
            }
        }

        Ok(selected)
    }

    async fn dips_accepting_indexers(
        &self,
        chain: &str,
        ceilings: PriceCeilings,
    ) -> Result<DipsAcceptingSnapshot, SelectionError> {
        let response = self.get_dips_indexers(chain, ceilings).await;
        record_request("dips-indexers", &response);
        let response = response?;
        let mut indexers = Vec::with_capacity(response.indexers.len());
        for id_str in response.indexers {
            match id_str.parse::<IndexerId>() {
                Ok(id) => indexers.push(id),
                Err(e) => {
                    tracing::warn!(
                        "Failed to parse DIPs-accepting indexer ID '{}': {}",
                        id_str,
                        e
                    )
                }
            }
        }
        Ok(DipsAcceptingSnapshot {
            computed_at: response.computed_at,
            indexers,
        })
    }
}

/// Counts 1 request to IISA by its final outcome, after the client's own retries.
fn record_request<T>(endpoint: &'static str, result: &Result<T, SelectionError>) {
    let outcome = match result {
        Ok(_) => "ok",
        Err(SelectionError::IisaRejected { .. }) => "rejected",
        Err(SelectionError::IisaServiceUnavailable) => "unavailable",
        Err(SelectionError::Error(_)) => "error",
    };
    metrics::counter!(crate::METRIC_REQUESTS, "endpoint" => endpoint, "outcome" => outcome)
        .increment(1);
}

#[cfg(test)]
mod tests {
    use std::sync::{
        Arc, Mutex, OnceLock,
        atomic::{AtomicU32, Ordering},
    };

    use tracing::subscriber::Interest;
    use wiremock::{
        Mock, MockServer, ResponseTemplate,
        matchers::{method, path},
    };

    use super::*;

    #[test]
    fn requests_are_counted_by_endpoint_and_final_outcome() {
        let recorder = metrics_exporter_prometheus::PrometheusBuilder::new().build_recorder();
        let handle = recorder.handle();
        metrics::with_local_recorder(&recorder, || {
            record_request::<()>("select-indexers", &Ok(()));
            record_request::<()>("select-indexers", &Ok(()));
            record_request::<()>(
                "select-indexers",
                &Err(SelectionError::IisaServiceUnavailable),
            );
            record_request::<()>(
                "dips-indexers",
                &Err(SelectionError::IisaRejected {
                    status: 403,
                    body: String::new(),
                }),
            );
        });
        let rendered = handle.render();
        for (series, count) in [
            (r#"endpoint="select-indexers",outcome="ok""#, 2),
            (r#"endpoint="select-indexers",outcome="unavailable""#, 1),
            (r#"endpoint="dips-indexers",outcome="rejected""#, 1),
        ] {
            assert!(
                rendered.contains(&format!("dipper_iisa_requests_total{{{series}}} {count}")),
                "{series}: {rendered}"
            );
        }
    }

    #[test]
    fn test_endpoint_normalization() {
        let client = HttpIisaClient::new("http://localhost:8080".to_string());
        assert_eq!(client.endpoint, "http://localhost:8080/");

        let client = HttpIisaClient::new("http://localhost:8080/".to_string());
        assert_eq!(client.endpoint, "http://localhost:8080/");
    }

    #[test]
    fn test_config_default() {
        let config = HttpClientConfig::default();
        assert_eq!(config.request_timeout, Duration::from_secs(30));
        assert_eq!(config.connect_timeout, Duration::from_secs(10));
        assert_eq!(config.max_retries, 3);
    }

    #[test]
    fn test_with_config_sets_timeouts() {
        let config = HttpClientConfig {
            request_timeout: Duration::from_secs(60),
            connect_timeout: Duration::from_secs(5),
            max_retries: 5,
            push_token: None,
        };
        let client = HttpIisaClient::with_config("http://localhost:8080".to_string(), config);

        assert_eq!(client.config.request_timeout, Duration::from_secs(60));
        assert_eq!(client.config.connect_timeout, Duration::from_secs(5));
        assert_eq!(client.config.max_retries, 5);
    }

    #[test]
    fn test_calculate_retry_delay_exponential() {
        // Attempt 1: base delay ~100ms
        let delay1 = calculate_retry_delay(1);
        assert!(delay1.as_millis() >= 75 && delay1.as_millis() <= 125);

        // Attempt 2: ~200ms
        let delay2 = calculate_retry_delay(2);
        assert!(delay2.as_millis() >= 150 && delay2.as_millis() <= 250);

        // Attempt 3: ~400ms
        let delay3 = calculate_retry_delay(3);
        assert!(delay3.as_millis() >= 300 && delay3.as_millis() <= 500);

        // Attempt 4: ~800ms
        let delay4 = calculate_retry_delay(4);
        assert!(delay4.as_millis() >= 600 && delay4.as_millis() <= 1000);
    }

    #[test]
    fn test_calculate_retry_delay_capped() {
        // High attempt numbers should cap at 5000ms +/- 25%
        let delay = calculate_retry_delay(10);
        assert!(delay.as_millis() >= 3750 && delay.as_millis() <= 6250);
    }

    #[test]
    fn test_is_retryable_status() {
        assert!(is_retryable_status(
            reqwest::StatusCode::INTERNAL_SERVER_ERROR
        ));
        assert!(is_retryable_status(reqwest::StatusCode::BAD_GATEWAY));
        assert!(is_retryable_status(
            reqwest::StatusCode::SERVICE_UNAVAILABLE
        ));
        assert!(is_retryable_status(reqwest::StatusCode::GATEWAY_TIMEOUT));

        assert!(!is_retryable_status(reqwest::StatusCode::OK));
        assert!(!is_retryable_status(reqwest::StatusCode::BAD_REQUEST));
        assert!(!is_retryable_status(reqwest::StatusCode::NOT_FOUND));
        assert!(!is_retryable_status(reqwest::StatusCode::UNAUTHORIZED));
    }

    #[test]
    fn test_format_existing_indexers_empty() {
        let context = SelectionContext::default();
        assert_eq!(HttpIisaClient::format_existing_indexers(&context), None);
    }

    #[test]
    fn test_format_existing_indexers_with_data() {
        let indexer_id: IndexerId = "0x1234567890123456789012345678901234567890"
            .parse()
            .unwrap();
        let context = SelectionContext {
            existing_indexers: vec![indexer_id],
            ..Default::default()
        };

        let result = HttpIisaClient::format_existing_indexers(&context);
        assert!(result.is_some());
        let indexers = result.unwrap();
        assert_eq!(indexers.len(), 1);
        assert_eq!(indexers[0], "0x1234567890123456789012345678901234567890");
    }

    #[test]
    fn test_format_pending_agreements_empty() {
        let context = SelectionContext::default();
        assert_eq!(
            HttpIisaClient::format_pending_agreements(numbered_deployment(0), &context),
            None
        );
    }

    #[test]
    fn test_format_pending_agreements_with_data() {
        let indexer_id: IndexerId = "0x1234567890123456789012345678901234567890"
            .parse()
            .unwrap();
        let deployment_id: DeploymentId = "QmYwAPJzv5CZsnA625s3Xf2nemtYgPpHdWEz79ojWnPbdG"
            .parse()
            .unwrap();

        let mut pending = HashMap::new();
        pending.insert(deployment_id, vec![indexer_id]);

        let context = SelectionContext {
            pending_agreements: pending,
            ..Default::default()
        };

        let result = HttpIisaClient::format_pending_agreements(deployment_id, &context);
        assert!(result.is_some());
        let agreements = result.unwrap();
        assert_eq!(agreements.len(), 1);
        // Key should be deployment ID, value should be list of indexer IDs
        assert!(agreements.contains_key("QmYwAPJzv5CZsnA625s3Xf2nemtYgPpHdWEz79ojWnPbdG"));
        let indexers = agreements
            .get("QmYwAPJzv5CZsnA625s3Xf2nemtYgPpHdWEz79ojWnPbdG")
            .unwrap();
        assert_eq!(indexers.len(), 1);
        assert_eq!(indexers[0], "0x1234567890123456789012345678901234567890");
    }

    #[test]
    fn test_selection_context_default() {
        let context = SelectionContext::default();
        assert!(context.existing_indexers.is_empty());
        assert!(context.pending_agreements.is_empty());
        assert!(context.indexer_denylist.is_empty());
        assert!(context.declined_indexers.is_empty());
    }

    #[test]
    fn test_format_blocklist_empty() {
        let context = SelectionContext::default();
        assert_eq!(HttpIisaClient::format_blocklist(&context), None);
    }

    #[test]
    fn test_format_blocklist_with_data() {
        let indexer_id: IndexerId = "0x1234567890123456789012345678901234567890"
            .parse()
            .unwrap();
        let context = SelectionContext {
            indexer_denylist: vec![indexer_id],
            ..Default::default()
        };

        let result = HttpIisaClient::format_blocklist(&context);
        assert!(result.is_some());
        let blocklist = result.unwrap();
        assert_eq!(blocklist.len(), 1);
        assert_eq!(blocklist[0], "0x1234567890123456789012345678901234567890");
    }

    #[test]
    fn test_format_declined_indexers_empty() {
        let context = SelectionContext::default();
        assert_eq!(
            HttpIisaClient::format_declined_indexers(numbered_deployment(0), &context),
            None
        );
    }

    #[test]
    fn test_format_declined_indexers_with_data() {
        let indexer_id: IndexerId = "0x1234567890123456789012345678901234567890"
            .parse()
            .unwrap();
        let deployment_id: DeploymentId = "QmYwAPJzv5CZsnA625s3Xf2nemtYgPpHdWEz79ojWnPbdG"
            .parse()
            .unwrap();

        let mut declined = HashMap::new();
        declined.insert(deployment_id, vec![indexer_id]);

        let context = SelectionContext {
            declined_indexers: declined,
            ..Default::default()
        };

        let result = HttpIisaClient::format_declined_indexers(deployment_id, &context);
        assert!(result.is_some());
        let declined_map = result.unwrap();
        assert_eq!(declined_map.len(), 1);
        assert!(declined_map.contains_key("QmYwAPJzv5CZsnA625s3Xf2nemtYgPpHdWEz79ojWnPbdG"));
        let indexers = declined_map
            .get("QmYwAPJzv5CZsnA625s3Xf2nemtYgPpHdWEz79ojWnPbdG")
            .unwrap();
        assert_eq!(indexers.len(), 1);
        assert_eq!(indexers[0], "0x1234567890123456789012345678901234567890");
    }

    /// The deployment numbered `n`, to make as many distinct ones as a test needs.
    fn numbered_deployment(n: u32) -> DeploymentId {
        format!("0x{n:064x}").parse().unwrap()
    }

    fn repeated_indexer(byte: u8) -> IndexerId {
        IndexerId::from(thegraph_core::alloy::primitives::Address::repeat_byte(byte))
    }

    /// The body of the selection request `context` makes for `deployment_id`, byte for byte as
    /// IISA gets it, since its size is what IISA limits.
    async fn selection_request_body(
        deployment_id: DeploymentId,
        context: &SelectionContext,
    ) -> Vec<u8> {
        let mock_server = MockServer::start().await;
        Mock::given(method("POST"))
            .and(path("/select-indexers"))
            .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({
                "deployment_id": deployment_id.to_string(),
                "indexers": []
            })))
            .mount(&mock_server)
            .await;
        let config = HttpClientConfig {
            max_retries: 0,
            ..HttpClientConfig::default()
        };
        let client = HttpIisaClient::with_config(mock_server.uri(), config);

        client
            .select_indexers(deployment_id, 1, context)
            .await
            .expect("selection succeeds");

        let requests = mock_server.received_requests().await.unwrap();
        assert_eq!(requests.len(), 1, "1 request sent");
        requests[0].body.clone()
    }

    fn parsed(body: &[u8]) -> serde_json::Value {
        serde_json::from_slice(body).unwrap()
    }

    /// IISA falls back to a cruder fee estimate when either number is missing, so neither may
    /// arrive as a null or a 0 when dipper has no value for it.
    #[tokio::test]
    async fn a_selection_request_carries_the_entity_count_and_agreement_cap_only_when_known() {
        let deployment = numbered_deployment(0);
        let known = SelectionContext {
            latest_entity_count: Some(5_000_000),
            max_agreement_grt_per_30_days: Some(1_000.0),
            ..Default::default()
        };

        let sent = parsed(&selection_request_body(deployment, &known).await);
        let unknown =
            parsed(&selection_request_body(deployment, &SelectionContext::default()).await);

        assert_eq!(sent["latest_entity_count"], serde_json::json!(5_000_000));
        assert_eq!(
            sent["max_agreement_grt_per_30_days"],
            serde_json::json!(1_000.0)
        );
        for field in ["latest_entity_count", "max_agreement_grt_per_30_days"] {
            assert!(
                unknown.get(field).is_none(),
                "{field} sent unset: {unknown}"
            );
        }
    }

    /// IISA reads only the declines for the deployment it is selecting for, so declines on other
    /// deployments must not reach it: they grew the request with every deployment any indexer
    /// had recently turned down.
    #[tokio::test]
    async fn a_selection_request_carries_only_the_selected_deployments_declines() {
        let selected = numbered_deployment(0);
        let declined_here = vec![repeated_indexer(0x01), repeated_indexer(0x02)];
        let mut declined: HashMap<DeploymentId, Vec<IndexerId>> = (1..=1_000)
            .map(|n| (numbered_deployment(n), vec![repeated_indexer(0x03)]))
            .collect();
        declined.insert(selected, declined_here.clone());
        let context = SelectionContext {
            declined_indexers: declined,
            ..Default::default()
        };
        let only_this_deployment = SelectionContext {
            declined_indexers: HashMap::from([(selected, declined_here)]),
            ..Default::default()
        };

        let body = selection_request_body(selected, &context).await;
        let alone = selection_request_body(selected, &only_this_deployment).await;

        assert_eq!(
            body.len(),
            alone.len(),
            "declines on 1,000 other deployments grew the request"
        );
        assert_eq!(
            parsed(&body)["declined_indexers"],
            serde_json::json!({
                selected.to_string(): [
                    "0x0101010101010101010101010101010101010101",
                    "0x0202020202020202020202020202020202020202",
                ]
            })
        );
        assert!(
            body == alone,
            "declines on 1,000 other deployments changed the request"
        );
    }

    /// IISA pools the indexers of every pending entry into 1 set it will not pick, and never
    /// looks at the deployments they are listed under, so that set is what has to arrive.
    #[tokio::test]
    async fn a_selection_request_carries_each_pending_indexer_once() {
        let selected = numbered_deployment(0);
        let member = repeated_indexer(0x01);
        let other_member = repeated_indexer(0x02);
        // Listed only under other deployments, as when its agreement here ended between
        // dipper's 2 reads. IISA would not pick it, so it must still arrive.
        let listed_elsewhere = repeated_indexer(0x03);
        let mut pending: HashMap<DeploymentId, Vec<IndexerId>> = (1..=1_000)
            .map(|n| {
                (
                    numbered_deployment(n),
                    vec![member, other_member, listed_elsewhere],
                )
            })
            .collect();
        pending.insert(selected, vec![other_member, member]);
        let context = SelectionContext {
            pending_agreements: pending,
            ..Default::default()
        };
        let only_this_deployment = SelectionContext {
            pending_agreements: HashMap::from([(
                selected,
                vec![member, other_member, listed_elsewhere],
            )]),
            ..Default::default()
        };

        let body = selection_request_body(selected, &context).await;
        let alone = selection_request_body(selected, &only_this_deployment).await;

        assert_eq!(
            body.len(),
            alone.len(),
            "pending agreements on 1,000 other deployments grew the request"
        );
        assert_eq!(
            parsed(&body)["pending_agreements"],
            serde_json::json!({
                selected.to_string(): [
                    "0x0101010101010101010101010101010101010101",
                    "0x0202020202020202020202020202020202020202",
                    "0x0303030303030303030303030303030303030303",
                ]
            })
        );
        assert!(
            body == alone,
            "pending agreements on 1,000 other deployments changed the request"
        );
    }

    #[tokio::test]
    async fn test_health_check_returns_true_when_healthy() {
        let mock_server = MockServer::start().await;

        Mock::given(method("GET"))
            .and(path("/health"))
            .respond_with(ResponseTemplate::new(200))
            .mount(&mock_server)
            .await;

        let client = HttpIisaClient::new(mock_server.uri());
        let result = client.health_check().await;

        assert!(result.is_ok());
        assert!(result.unwrap());
    }

    #[tokio::test]
    async fn test_health_check_returns_false_when_unhealthy() {
        let mock_server = MockServer::start().await;

        Mock::given(method("GET"))
            .and(path("/health"))
            .respond_with(ResponseTemplate::new(503))
            .mount(&mock_server)
            .await;

        let client = HttpIisaClient::new(mock_server.uri());
        let result = client.health_check().await;

        assert!(result.is_ok());
        assert!(!result.unwrap());
    }

    #[tokio::test]
    async fn test_health_check_returns_error_when_connection_fails() {
        // Use an endpoint that will refuse connections
        let client = HttpIisaClient::new("http://127.0.0.1:1".to_string());
        let result = client.health_check().await;

        assert!(result.is_err());
        let err = result.unwrap_err();
        assert!(matches!(err, SelectionError::Error(_)));
    }

    #[tokio::test]
    async fn test_select_indexers_success() {
        let mock_server = MockServer::start().await;

        Mock::given(method("POST"))
            .and(path("/select-indexers"))
            .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({
                "deployment_id": "QmYwAPJzv5CZsnA625s3Xf2nemtYgPpHdWEz79ojWnPbdG",
                "indexers": [
                    "0x1234567890123456789012345678901234567890",
                    "0xabcdefabcdefabcdefabcdefabcdefabcdefabcd"
                ]
            })))
            .mount(&mock_server)
            .await;

        let client = HttpIisaClient::new(mock_server.uri());
        let deployment_id: DeploymentId = "QmYwAPJzv5CZsnA625s3Xf2nemtYgPpHdWEz79ojWnPbdG"
            .parse()
            .unwrap();

        let result = client
            .select_indexers(deployment_id, 2, &SelectionContext::default())
            .await;

        assert!(result.is_ok());
        let indexers = result.unwrap();
        assert_eq!(indexers.len(), 2);
    }

    #[tokio::test]
    async fn test_select_indexers_zero_candidates_returns_empty() {
        let client = HttpIisaClient::new("http://localhost:1".to_string());
        let deployment_id: DeploymentId = "QmYwAPJzv5CZsnA625s3Xf2nemtYgPpHdWEz79ojWnPbdG"
            .parse()
            .unwrap();

        let result = client
            .select_indexers(deployment_id, 0, &SelectionContext::default())
            .await;

        assert!(result.is_ok());
        assert!(result.unwrap().is_empty());
    }

    #[tokio::test]
    async fn test_retry_on_5xx_then_success() {
        let mock_server = MockServer::start().await;
        let call_count = std::sync::Arc::new(AtomicU32::new(0));
        let call_count_clone = call_count.clone();

        Mock::given(method("POST"))
            .and(path("/select-indexers"))
            .respond_with(move |_: &wiremock::Request| {
                let count = call_count_clone.fetch_add(1, Ordering::SeqCst);
                if count < 2 {
                    // First 2 calls return 503
                    ResponseTemplate::new(503)
                } else {
                    // Third call succeeds
                    ResponseTemplate::new(200).set_body_json(serde_json::json!({
                        "deployment_id": "QmYwAPJzv5CZsnA625s3Xf2nemtYgPpHdWEz79ojWnPbdG",
                        "indexers": ["0x1234567890123456789012345678901234567890"]
                    }))
                }
            })
            .mount(&mock_server)
            .await;

        let config = HttpClientConfig {
            request_timeout: Duration::from_secs(5),
            connect_timeout: Duration::from_secs(2),
            max_retries: 3,
            push_token: None,
        };
        let client = HttpIisaClient::with_config(mock_server.uri(), config);

        let result = client
            .select_indexers(
                "QmYwAPJzv5CZsnA625s3Xf2nemtYgPpHdWEz79ojWnPbdG"
                    .parse()
                    .unwrap(),
                1,
                &SelectionContext::default(),
            )
            .await;

        // Should succeed after 2 retries (3 total calls)
        assert!(result.is_ok());
        assert_eq!(result.unwrap().len(), 1);
        assert_eq!(call_count.load(Ordering::SeqCst), 3);
    }

    #[tokio::test]
    async fn test_no_retry_on_4xx() {
        let mock_server = MockServer::start().await;
        let call_count = std::sync::Arc::new(AtomicU32::new(0));
        let call_count_clone = call_count.clone();

        Mock::given(method("POST"))
            .and(path("/select-indexers"))
            .respond_with(move |_: &wiremock::Request| {
                call_count_clone.fetch_add(1, Ordering::SeqCst);
                ResponseTemplate::new(400)
            })
            .expect(1) // Should only be called once
            .mount(&mock_server)
            .await;

        let config = HttpClientConfig {
            request_timeout: Duration::from_secs(5),
            connect_timeout: Duration::from_secs(2),
            max_retries: 3,
            push_token: None,
        };
        let client = HttpIisaClient::with_config(mock_server.uri(), config);

        let result = client
            .select_indexers(
                "QmYwAPJzv5CZsnA625s3Xf2nemtYgPpHdWEz79ojWnPbdG"
                    .parse()
                    .unwrap(),
                1,
                &SelectionContext::default(),
            )
            .await;

        // Should fail immediately without retry
        assert!(result.is_err());
        assert_eq!(call_count.load(Ordering::SeqCst), 1);
    }

    /// A FastAPI-style validation error, the body IISA sends with a 422.
    fn validation_error() -> serde_json::Value {
        serde_json::json!({
            "detail": [{"loc": ["body", "num_candidates"], "msg": "Input should be greater than 0"}]
        })
    }

    /// Asserts `err` is a rejection carrying a 422 and the validation error body.
    fn assert_rejected_with_validation_error(err: SelectionError) {
        match err {
            SelectionError::IisaRejected { status, body } => {
                assert_eq!(status, 422);
                let body: serde_json::Value = serde_json::from_str(&body).unwrap();
                assert_eq!(body, validation_error());
            }
            other => panic!("expected a rejection, got {other:?}"),
        }
    }

    #[tokio::test]
    async fn test_select_indexers_reports_a_rejection_with_its_status_and_body() {
        let mock_server = MockServer::start().await;
        Mock::given(method("POST"))
            .and(path("/select-indexers"))
            .respond_with(ResponseTemplate::new(422).set_body_json(validation_error()))
            .expect(1)
            .mount(&mock_server)
            .await;

        let client = HttpIisaClient::new(mock_server.uri());
        let err = client
            .select_indexers(
                "QmYwAPJzv5CZsnA625s3Xf2nemtYgPpHdWEz79ojWnPbdG"
                    .parse()
                    .unwrap(),
                1,
                &SelectionContext::default(),
            )
            .await
            .unwrap_err();
        assert_rejected_with_validation_error(err);
    }

    #[tokio::test]
    async fn test_dips_accepting_reports_a_rejection_with_its_status_and_body() {
        let mock_server = MockServer::start().await;
        Mock::given(method("GET"))
            .and(path("/dips-indexers"))
            .respond_with(ResponseTemplate::new(422).set_body_json(validation_error()))
            .expect(1)
            .mount(&mock_server)
            .await;

        let client = HttpIisaClient::new(mock_server.uri());
        let err = client
            .dips_accepting_indexers("mainnet", PriceCeilings::default())
            .await
            .unwrap_err();
        assert_rejected_with_validation_error(err);
    }

    /// Serves 1 request with `status` and a body that never ends, and gives the server's URL.
    async fn endless_server(status: &'static str) -> String {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        tokio::spawn(async move {
            let (mut socket, _) = listener.accept().await.unwrap();
            let _ = socket.read(&mut [0; 4096]).await;
            let head = format!("HTTP/1.1 {status}\r\nTransfer-Encoding: chunked\r\n\r\n");
            // 3-byte characters, so a cut at the byte limit lands inside 1.
            let piece = format!("300\r\n{}\r\n", "\u{20ac}".repeat(256));
            let mut sent = socket.write_all(head.as_bytes()).await;
            while sent.is_ok() {
                sent = socket.write_all(piece.as_bytes()).await;
            }
        });
        format!("http://{address}")
    }

    /// What asking the server at `url` for its indexers fails with.
    async fn failed_ask(url: String) -> SelectionError {
        let client = HttpIisaClient::new(url);
        let ask = client.dips_accepting_indexers("mainnet", PriceCeilings::default());
        tokio::time::timeout(Duration::from_secs(20), ask)
            .await
            .expect("the read stops at the limit")
            .unwrap_err()
    }

    #[tokio::test]
    async fn only_the_start_of_an_endless_rejection_is_read() {
        let err = failed_ask(endless_server("422 Unprocessable Content").await).await;

        let SelectionError::IisaRejected { status, body } = err else {
            panic!("expected a rejection, got {err:?}");
        };
        let start = "\u{20ac}".repeat(MAX_REJECTION_BODY_BYTES / 3);
        assert_eq!(status, 422);
        assert_eq!(body, format!("{start}... (longer than 1024 bytes)"));
    }

    #[tokio::test]
    async fn an_endless_answer_is_refused() {
        let err = failed_ask(endless_server("200 OK").await).await;

        let SelectionError::Error(err) = err else {
            panic!("expected an unreadable answer, got {err:?}");
        };
        assert!(
            format!("{err:#}").contains("longer than the limit"),
            "{err:#}"
        );
    }

    #[tokio::test]
    async fn test_exhausted_retries_returns_error() {
        let mock_server = MockServer::start().await;

        Mock::given(method("POST"))
            .and(path("/select-indexers"))
            .respond_with(ResponseTemplate::new(503))
            .expect(4) // Initial + 3 retries
            .mount(&mock_server)
            .await;

        let config = HttpClientConfig {
            request_timeout: Duration::from_secs(5),
            connect_timeout: Duration::from_secs(2),
            max_retries: 3,
            push_token: None,
        };
        let client = HttpIisaClient::with_config(mock_server.uri(), config);

        let result = client
            .select_indexers(
                "QmYwAPJzv5CZsnA625s3Xf2nemtYgPpHdWEz79ojWnPbdG"
                    .parse()
                    .unwrap(),
                1,
                &SelectionContext::default(),
            )
            .await;

        assert!(result.is_err());
        assert!(matches!(
            result.unwrap_err(),
            SelectionError::IisaServiceUnavailable
        ));
    }

    #[tokio::test]
    async fn test_timeout_returns_error() {
        let mock_server = MockServer::start().await;

        Mock::given(method("POST"))
            .and(path("/select-indexers"))
            .respond_with(
                ResponseTemplate::new(200)
                    .set_body_json(serde_json::json!({
                        "deployment_id": "QmYwAPJzv5CZsnA625s3Xf2nemtYgPpHdWEz79ojWnPbdG",
                        "indexers": ["0x1234567890123456789012345678901234567890"]
                    }))
                    .set_delay(Duration::from_secs(2)), // Delay longer than timeout
            )
            .mount(&mock_server)
            .await;

        let config = HttpClientConfig {
            request_timeout: Duration::from_millis(100), // Very short timeout
            connect_timeout: Duration::from_secs(2),
            max_retries: 0, // No retries to speed up test
            push_token: None,
        };
        let client = HttpIisaClient::with_config(mock_server.uri(), config);

        let result = client
            .select_indexers(
                "QmYwAPJzv5CZsnA625s3Xf2nemtYgPpHdWEz79ojWnPbdG"
                    .parse()
                    .unwrap(),
                1,
                &SelectionContext::default(),
            )
            .await;

        // Should fail due to timeout
        assert!(result.is_err());
    }

    #[tokio::test]
    async fn test_malformed_json_response_returns_error() {
        let mock_server = MockServer::start().await;

        Mock::given(method("POST"))
            .and(path("/select-indexers"))
            .respond_with(ResponseTemplate::new(200).set_body_string("not valid json {{{"))
            .mount(&mock_server)
            .await;

        let config = HttpClientConfig {
            request_timeout: Duration::from_secs(5),
            connect_timeout: Duration::from_secs(2),
            max_retries: 0,
            push_token: None,
        };
        let client = HttpIisaClient::with_config(mock_server.uri(), config);

        let result = client
            .select_indexers(
                "QmYwAPJzv5CZsnA625s3Xf2nemtYgPpHdWEz79ojWnPbdG"
                    .parse()
                    .unwrap(),
                1,
                &SelectionContext::default(),
            )
            .await;

        // Should fail due to JSON parse error
        assert!(result.is_err());
        assert!(matches!(result.unwrap_err(), SelectionError::Error(_)));
    }

    #[tokio::test]
    async fn test_dips_accepting_indexers_sends_chain_and_ceiling() {
        let mock_server = MockServer::start().await;
        // The mock only matches when both query params are present, so a success
        // proves dipper sent the chain and the price ceiling.
        Mock::given(method("GET"))
            .and(path("/dips-indexers"))
            .and(wiremock::matchers::query_param("chain", "arbitrum-one"))
            .and(wiremock::matchers::query_param(
                "max_grt_per_30_days",
                "4500",
            ))
            .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({
                "computed_at": "2026-06-23T09:00:00+00:00",
                "count": 2,
                "indexers": [
                    "0x1234567890123456789012345678901234567890",
                    "0xabcdefabcdefabcdefabcdefabcdefabcdefabcd"
                ]
            })))
            .mount(&mock_server)
            .await;

        let client = HttpIisaClient::new(mock_server.uri());
        let snap = client
            .dips_accepting_indexers(
                "arbitrum-one",
                PriceCeilings {
                    max_grt_per_30_days: Some(4500.0),
                    ..Default::default()
                },
            )
            .await
            .unwrap();
        assert_eq!(
            snap.computed_at.as_deref(),
            Some("2026-06-23T09:00:00+00:00")
        );
        assert_eq!(snap.indexers.len(), 2);
    }

    #[tokio::test]
    async fn test_dips_accepting_indexers_leaves_out_unset_ceilings() {
        let mock_server = MockServer::start().await;
        // An empty value would be a 422 from IISA, so an unset ceiling must be left out.
        Mock::given(method("GET"))
            .and(path("/dips-indexers"))
            .and(wiremock::matchers::query_param_is_missing(
                "max_grt_per_30_days",
            ))
            .and(wiremock::matchers::query_param_is_missing(
                "max_grt_per_billion_entities_per_30_days",
            ))
            .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({
                "computed_at": null,
                "count": 0,
                "indexers": []
            })))
            .mount(&mock_server)
            .await;

        let client = HttpIisaClient::new(mock_server.uri());
        let result = client
            .dips_accepting_indexers("arbitrum-one", PriceCeilings::default())
            .await;
        assert!(result.is_ok(), "an unset ceiling was sent: {result:?}");
    }

    #[tokio::test]
    async fn test_dips_accepting_indexers_sends_per_entity_ceiling() {
        let mock_server = MockServer::start().await;
        // Matches only when the per-entity ceiling is in the query string.
        Mock::given(method("GET"))
            .and(path("/dips-indexers"))
            .and(wiremock::matchers::query_param(
                "max_grt_per_billion_entities_per_30_days",
                "2000",
            ))
            .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({
                "computed_at": null,
                "count": 0,
                "indexers": []
            })))
            .mount(&mock_server)
            .await;

        let client = HttpIisaClient::new(mock_server.uri());
        let result = client
            .dips_accepting_indexers(
                "arbitrum-one",
                PriceCeilings {
                    max_grt_per_billion_entities_per_30_days: Some(2000.0),
                    ..Default::default()
                },
            )
            .await;
        assert!(result.is_ok(), "per-entity ceiling not sent: {result:?}");
    }

    #[tokio::test]
    async fn test_select_indexers_sends_per_entity_ceiling() {
        let mock_server = MockServer::start().await;
        // Matches only when the request body carries the per-entity ceiling.
        Mock::given(method("POST"))
            .and(path("/select-indexers"))
            .and(wiremock::matchers::body_partial_json(serde_json::json!({
                "max_grt_per_billion_entities_per_30_days": 2000.0
            })))
            .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({
                "deployment_id": "QmYwAPJzv5CZsnA625s3Xf2nemtYgPpHdWEz79ojWnPbdG",
                "indexers": []
            })))
            .mount(&mock_server)
            .await;

        let config = HttpClientConfig {
            max_retries: 0,
            ..HttpClientConfig::default()
        };
        let client = HttpIisaClient::with_config(mock_server.uri(), config);
        let context = SelectionContext {
            max_grt_per_billion_entities_per_30_days: Some(2000.0),
            ..Default::default()
        };
        let result = client
            .select_indexers(
                "QmYwAPJzv5CZsnA625s3Xf2nemtYgPpHdWEz79ojWnPbdG"
                    .parse()
                    .unwrap(),
                1,
                &context,
            )
            .await;
        assert!(result.is_ok(), "per-entity ceiling not sent: {result:?}");
    }

    #[tokio::test]
    async fn test_dips_accepting_sends_bearer_when_token_configured() {
        let mock_server = MockServer::start().await;
        // The mock only matches with the bearer header, so a success proves it was sent.
        Mock::given(method("GET"))
            .and(path("/dips-indexers"))
            .and(wiremock::matchers::header("authorization", "Bearer secret"))
            .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({
                "computed_at": null, "count": 0, "indexers": []
            })))
            .mount(&mock_server)
            .await;

        let config = HttpClientConfig {
            request_timeout: Duration::from_secs(5),
            connect_timeout: Duration::from_secs(2),
            max_retries: 0,
            push_token: Some("secret".to_string()),
        };
        let client = HttpIisaClient::with_config(mock_server.uri(), config);
        assert!(
            client
                .dips_accepting_indexers("mainnet", PriceCeilings::default())
                .await
                .unwrap()
                .indexers
                .is_empty()
        );
    }

    #[tokio::test]
    async fn test_dips_accepting_tolerates_null_computed_at_and_skips_bad_ids() {
        let mock_server = MockServer::start().await;
        Mock::given(method("GET"))
            .and(path("/dips-indexers"))
            .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({
                "computed_at": null,
                "count": 2,
                "indexers": ["0x1234567890123456789012345678901234567890", "not-an-id"]
            })))
            .mount(&mock_server)
            .await;

        let client = HttpIisaClient::new(mock_server.uri());
        let snap = client
            .dips_accepting_indexers("mainnet", PriceCeilings::default())
            .await
            .unwrap();
        assert!(snap.computed_at.is_none());
        // The malformed id is warn-and-skipped, leaving only the valid one.
        assert_eq!(snap.indexers.len(), 1);
    }

    #[tokio::test]
    async fn test_dips_accepting_retries_on_5xx_then_succeeds() {
        let mock_server = MockServer::start().await;
        let call_count = std::sync::Arc::new(AtomicU32::new(0));
        let call_count_clone = call_count.clone();
        Mock::given(method("GET"))
            .and(path("/dips-indexers"))
            .respond_with(move |_: &wiremock::Request| {
                let count = call_count_clone.fetch_add(1, Ordering::SeqCst);
                if count < 1 {
                    ResponseTemplate::new(503)
                } else {
                    ResponseTemplate::new(200).set_body_json(serde_json::json!({
                        "computed_at": "2026-06-23T09:00:00+00:00", "count": 0, "indexers": []
                    }))
                }
            })
            .mount(&mock_server)
            .await;

        let config = HttpClientConfig {
            request_timeout: Duration::from_secs(5),
            connect_timeout: Duration::from_secs(2),
            max_retries: 3,
            push_token: None,
        };
        let client = HttpIisaClient::with_config(mock_server.uri(), config);
        assert!(
            client
                .dips_accepting_indexers("mainnet", PriceCeilings::default())
                .await
                .unwrap()
                .indexers
                .is_empty()
        );
        assert_eq!(call_count.load(Ordering::SeqCst), 2);
    }

    /// What the client logs, at DEBUG and above, while `run` runs.
    async fn logged(run: impl std::future::Future<Output = ()>) -> String {
        struct Buffer(Arc<Mutex<Vec<u8>>>);
        impl std::io::Write for Buffer {
            fn write(&mut self, bytes: &[u8]) -> std::io::Result<usize> {
                self.0.lock().unwrap().extend_from_slice(bytes);
                Ok(bytes.len())
            }
            fn flush(&mut self) -> std::io::Result<()> {
                Ok(())
            }
        }
        let lines = Arc::new(Mutex::new(Vec::new()));
        let writer = Arc::clone(&lines);
        let subscriber = tracing_subscriber::fmt()
            .with_ansi(false)
            .with_max_level(tracing::Level::DEBUG)
            .with_writer(move || Buffer(Arc::clone(&writer)))
            .finish();
        keep_every_log_line_askable();
        let _logging = tracing::subscriber::set_default(subscriber);
        run.await;
        String::from_utf8(lines.lock().unwrap().clone()).unwrap()
    }

    /// Installs, once per test binary, a global subscriber that answers "ask each time" for every
    /// log line and declines them all. Without it, a test on another thread that reaches a log line
    /// first can make `tracing` cache that line as off for the whole process.
    fn keep_every_log_line_askable() {
        static INSTALLED: OnceLock<bool> = OnceLock::new();
        let installed =
            *INSTALLED.get_or_init(|| tracing::subscriber::set_global_default(Askable).is_ok());
        assert!(installed, "capture logs only through `logged`");
    }

    /// Asks about every log line each time and declines them all, so it never sees a span.
    struct Askable;

    impl tracing::Subscriber for Askable {
        fn register_callsite(&self, _: &'static tracing::Metadata<'static>) -> Interest {
            Interest::sometimes()
        }
        fn enabled(&self, _: &tracing::Metadata<'_>) -> bool {
            false
        }
        fn new_span(&self, _: &tracing::span::Attributes<'_>) -> tracing::span::Id {
            tracing::span::Id::from_u64(1)
        }
        fn record(&self, _: &tracing::span::Id, _: &tracing::span::Record<'_>) {}
        fn record_follows_from(&self, _: &tracing::span::Id, _: &tracing::span::Id) {}
        fn event(&self, _: &tracing::Event<'_>) {}
        fn enter(&self, _: &tracing::span::Id) {}
        fn exit(&self, _: &tracing::span::Id) {}
    }

    /// A client that retries once, about 100ms after its first attempt fails.
    fn client_retrying_once(uri: String) -> HttpIisaClient {
        let config = HttpClientConfig {
            max_retries: 1,
            ..HttpClientConfig::default()
        };
        HttpIisaClient::with_config(uri, config)
    }

    #[tokio::test]
    async fn a_dips_indexers_request_says_why_it_is_retried() {
        let mock_server = MockServer::start().await;
        let calls = Arc::new(AtomicU32::new(0));
        let counted = calls.clone();
        Mock::given(method("GET"))
            .and(path("/dips-indexers"))
            .respond_with(move |_: &wiremock::Request| {
                if counted.fetch_add(1, Ordering::SeqCst) == 0 {
                    ResponseTemplate::new(503)
                } else {
                    ResponseTemplate::new(200).set_body_json(serde_json::json!({"indexers": []}))
                }
            })
            .mount(&mock_server)
            .await;
        let client = client_retrying_once(mock_server.uri());

        let logs = logged(async {
            client
                .dips_accepting_indexers("mainnet", PriceCeilings::default())
                .await
                .unwrap();
        })
        .await;

        assert_eq!(calls.load(Ordering::SeqCst), 2);
        assert!(
            logs.lines().any(|line| line.contains("/dips-indexers")
                && line.contains("503 Service Unavailable")
                && line.contains("will retry")),
            "{logs}"
        );
    }

    #[tokio::test]
    async fn a_dips_indexers_request_that_runs_out_of_retries_says_why_it_failed() {
        let mock_server = MockServer::start().await;
        Mock::given(method("GET"))
            .and(path("/dips-indexers"))
            .respond_with(ResponseTemplate::new(503))
            .expect(2)
            .mount(&mock_server)
            .await;
        let client = client_retrying_once(mock_server.uri());

        let logs = logged(async {
            let result = client
                .dips_accepting_indexers("mainnet", PriceCeilings::default())
                .await;
            assert!(matches!(
                result,
                Err(SelectionError::IisaServiceUnavailable)
            ));
        })
        .await;

        assert!(
            logs.lines().any(|line| line.contains("ERROR")
                && line.contains("/dips-indexers")
                && line.contains("503 Service Unavailable")),
            "{logs}"
        );
    }

    #[tokio::test]
    async fn a_selection_request_says_why_it_is_retried_with_the_reason_iisa_gave() {
        let mock_server = MockServer::start().await;
        let calls = Arc::new(AtomicU32::new(0));
        let counted = calls.clone();
        Mock::given(method("POST"))
            .and(path("/select-indexers"))
            .respond_with(move |_: &wiremock::Request| {
                if counted.fetch_add(1, Ordering::SeqCst) == 0 {
                    ResponseTemplate::new(503)
                        .set_body_json(serde_json::json!({"detail": "IISA data not loaded"}))
                } else {
                    ResponseTemplate::new(200).set_body_json(serde_json::json!({
                        "deployment_id": "QmYwAPJzv5CZsnA625s3Xf2nemtYgPpHdWEz79ojWnPbdG",
                        "indexers": []
                    }))
                }
            })
            .mount(&mock_server)
            .await;
        let client = client_retrying_once(mock_server.uri());

        let logs = logged(async {
            client
                .select_indexers(numbered_deployment(0), 1, &SelectionContext::default())
                .await
                .unwrap();
        })
        .await;

        assert_eq!(calls.load(Ordering::SeqCst), 2);
        assert!(
            logs.lines().any(|line| line.contains("/select-indexers")
                && line.contains("503 Service Unavailable")
                && line.contains("IISA data not loaded")
                && line.contains("will retry")),
            "{logs}"
        );
    }
}
