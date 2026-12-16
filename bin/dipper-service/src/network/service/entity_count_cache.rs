//! Periodic background service that fetches each indexer's last entity claim per deployment
//! from the indexing-payments subgraph into a shared in-memory cache, read by worker jobs to
//! estimate DIPs fees. The cache is refreshed on a configurable interval (default 1 hour).

use std::{collections::HashMap, future::Future, sync::Arc, time::Duration};

use thegraph_core::{DeploymentId, IndexerId};
use tokio::sync::{RwLock, mpsc};
use url::Url;

use crate::stop_handle::StopHandle;

/// Timeout for subgraph queries.
const QUERY_TIMEOUT: Duration = Duration::from_secs(30);

/// Composite key for the entity count cache.
pub type EntityCountKey = (IndexerId, DeploymentId);

/// Shared entity count cache, readable by worker jobs.
pub type EntityCountCache = Arc<RwLock<Claims>>;

/// Create a new empty entity count cache.
pub fn new_cache() -> EntityCountCache {
    Arc::new(RwLock::new(Claims::default()))
}

/// The entities an indexer claimed for a deployment at its last payment, and when it was paid.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Claim {
    pub entities: u64,
    pub block_timestamp: u64,
    pub block_number: u64,
}

/// Each indexer's last claim per deployment, and the newest claim on each deployment.
#[derive(Debug, Default)]
pub struct Claims {
    by_indexer: HashMap<EntityCountKey, Claim>,
    newest_by_deployment: HashMap<DeploymentId, Claim>,
}

impl Claims {
    /// Index the claims and find the newest on each deployment. A tie in claim time goes to the
    /// later block, then the higher indexer address, so the order claims are read in can't matter.
    pub fn new(by_indexer: HashMap<EntityCountKey, Claim>) -> Self {
        let mut newest: HashMap<DeploymentId, (IndexerId, Claim)> = HashMap::new();
        for (&(indexer, deployment), &claim) in &by_indexer {
            let order = |(indexer, claim): &(IndexerId, Claim)| {
                (claim.block_timestamp, claim.block_number, *indexer)
            };
            let candidate = (indexer, claim);
            newest
                .entry(deployment)
                .and_modify(|current| {
                    if order(&candidate) > order(current) {
                        *current = candidate;
                    }
                })
                .or_insert(candidate);
        }
        let newest_by_deployment = newest
            .into_iter()
            .map(|(deployment, (_, claim))| (deployment, claim))
            .collect();
        Self {
            by_indexer,
            newest_by_deployment,
        }
    }

    /// The indexer's own last claim on the deployment.
    pub fn of(&self, indexer: IndexerId, deployment: DeploymentId) -> Option<&Claim> {
        self.by_indexer.get(&(indexer, deployment))
    }

    /// The most recent claim any indexer made on the deployment.
    pub fn newest_on(&self, deployment: DeploymentId) -> Option<&Claim> {
        self.newest_by_deployment.get(&deployment)
    }

    pub fn len(&self) -> usize {
        self.by_indexer.len()
    }
}

/// Context for the entity count cache service.
pub struct Ctx {
    /// The shared cache to populate.
    pub cache: EntityCountCache,
    /// Subgraph endpoint URL.
    pub endpoint: Url,
    /// Bearer token for the endpoint (needed for gateway-served subgraphs).
    pub api_key: Option<String>,
    /// Refresh interval.
    pub interval: Duration,
}

/// Create the service: a handle to stop it, and a future to spawn that reads every
/// `IndexerDeploymentLatest` entity from the subgraph on a fixed interval into the cache.
pub fn new(ctx: Ctx) -> (StopHandle, impl Future<Output = anyhow::Result<()>>) {
    let (stop_handle, rx_stop) = StopHandle::new();

    let fut = run(ctx.cache, ctx.endpoint, ctx.api_key, ctx.interval, rx_stop);
    (stop_handle, fut)
}

async fn run(
    cache: EntityCountCache,
    endpoint: Url,
    api_key: Option<String>,
    interval: Duration,
    mut rx_stop: mpsc::Receiver<()>,
) -> anyhow::Result<()> {
    tracing::info!(
        interval_secs = interval.as_secs(),
        endpoint = %crate::config::endpoint_name(&endpoint),
        "entity count cache service starting"
    );

    // Fetch immediately on startup
    refresh_cache(&cache, &endpoint, api_key.as_deref()).await;

    let mut timer = tokio::time::interval(interval);
    timer.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
    // Skip the first tick (we already fetched above)
    timer.tick().await;

    loop {
        tokio::select! { biased;
            _ = rx_stop.recv() => {
                tracing::debug!("entity count cache service stopping");
                return Ok(());
            }
            _ = timer.tick() => {
                refresh_cache(&cache, &endpoint, api_key.as_deref()).await;
            }
        }
    }
}

async fn refresh_cache(cache: &EntityCountCache, endpoint: &Url, api_key: Option<&str>) {
    tracing::debug!("refreshing entity count cache");

    let counts = match fetch_all_entity_counts(endpoint, api_key).await {
        Ok(counts) if !counts.is_empty() => counts,
        outcome => {
            let kept_entries = cache.read().await.len();
            match outcome.err() {
                Some(err) => warn_refresh_failed(&err, kept_entries),
                None => warn_refresh_empty(kept_entries),
            }
            return;
        }
    };

    let count = counts.len();
    let claims = Claims::new(counts);
    *cache.write().await = claims;

    tracing::info!(entries = count, "entity count cache refreshed");
}

fn warn_refresh_failed(err: &anyhow::Error, kept_entries: usize) {
    tracing::warn!(
        event = "entity_count_refresh_failed",
        error = %err,
        kept_entries,
        "entity count cache refresh failed; keeping the previous claims until the next refresh, \
         so fee estimates for IISA may use claims an interval old"
    );
}

fn warn_refresh_empty(kept_entries: usize) {
    if kept_entries > 0 {
        tracing::warn!(
            stale_entries = kept_entries,
            "entity count cache refresh returned empty, retaining stale data"
        );
    }
}

/// Fetch all IndexerDeploymentLatest entities from the subgraph with cursor-based pagination,
/// failing if any page fails, so a refresh never replaces the cache with part of the claims.
async fn fetch_all_entity_counts(
    endpoint: &Url,
    api_key: Option<&str>,
) -> anyhow::Result<HashMap<EntityCountKey, Claim>> {
    let mut result = HashMap::new();
    let mut last_id = String::new();
    let client = reqwest::Client::builder()
        .timeout(QUERY_TIMEOUT)
        .build()
        .unwrap_or_default();

    loop {
        let page = fetch_page(&client, endpoint, api_key, &last_id).await?;
        let Some(data) = page.data else {
            anyhow::bail!(
                "entity counts page came back with no data, errors: {:?}",
                page.errors.unwrap_or_default()
            );
        };

        let page_size = data.indexer_deployment_latests.len();

        for entry in data.indexer_deployment_latests {
            // Advance cursor unconditionally so pagination continues even
            // if this entry fails to parse.
            last_id = entry.id.clone();
            if let Some((key, claim)) = parse_entity_entry(&entry) {
                result.insert(key, claim);
            }
        }

        if page_size < 1000 {
            break;
        }
    }

    Ok(result)
}

/// Fetch the page of entity counts after `last_id`, failing on a refused request (such as a
/// rate limit) before trying to read its body.
async fn fetch_page(
    client: &reqwest::Client,
    endpoint: &Url,
    api_key: Option<&str>,
    last_id: &str,
) -> anyhow::Result<PageResponse> {
    let body = serde_json::json!({
        "query": PAGINATED_QUERY,
        "variables": {
            "lastId": last_id,
        },
    });

    let mut builder = client.post(endpoint.as_str()).json(&body);
    if let Some(key) = api_key {
        builder = builder.bearer_auth(key);
    }
    let response = builder.send().await.map_err(|err| {
        anyhow::anyhow!(
            "failed to query entity counts page: {}",
            crate::log_text::with_causes(&err.without_url())
        )
    })?;
    let status = response.status();
    if !status.is_success() {
        anyhow::bail!("entity counts page request failed: HTTP {status}");
    }
    response.json().await.map_err(|err| {
        anyhow::anyhow!(
            "failed to decode entity counts page: {}",
            crate::log_text::with_causes(&err.without_url())
        )
    })
}

/// Parse a single entity entry into a cache key-value pair.
/// Returns None if any field fails to parse (entry is skipped).
fn parse_entity_entry(entry: &LatestEntity) -> Option<(EntityCountKey, Claim)> {
    let indexer_id: IndexerId = entry.indexer.parse().ok()?;
    let deployment_id: DeploymentId = entry.subgraph_deployment_id.parse().ok()?;
    let claim = Claim {
        entities: entry.entities.parse().ok()?,
        block_timestamp: entry.block_timestamp.parse().ok()?,
        block_number: entry.block_number.parse().ok()?,
    };
    Some(((indexer_id, deployment_id), claim))
}

const PAGINATED_QUERY: &str = r#"
    query AllEntityCounts($lastId: ID!) {
        indexerDeploymentLatests(
            first: 1000
            where: { id_gt: $lastId }
            orderBy: id
            orderDirection: asc
        ) {
            id
            indexer
            subgraphDeploymentId
            entities
            blockNumber
            blockTimestamp
        }
    }
"#;

#[derive(Debug, serde::Deserialize)]
struct PageResponse {
    data: Option<PageData>,
    errors: Option<Vec<serde_json::Value>>,
}

#[derive(Debug, serde::Deserialize)]
#[serde(rename_all = "camelCase")]
struct PageData {
    indexer_deployment_latests: Vec<LatestEntity>,
}

#[derive(Debug, serde::Deserialize)]
#[serde(rename_all = "camelCase")]
struct LatestEntity {
    id: String,
    indexer: String,
    subgraph_deployment_id: String,
    entities: String,
    block_number: String,
    block_timestamp: String,
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_new_cache_is_empty() {
        let cache = new_cache();
        let guard = cache.try_read().unwrap();
        assert_eq!(guard.len(), 0);
    }

    #[test]
    fn test_parse_entity_entry_valid() {
        let entry = LatestEntity {
            id: "0x01-0x02".to_string(),
            indexer: "0xaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa".to_string(),
            subgraph_deployment_id:
                "0x0000000000000000000000000000000000000000000000000000000000000001".to_string(),
            entities: "5000".to_string(),
            block_number: "420000000".to_string(),
            block_timestamp: "1767225600".to_string(),
        };
        let result = parse_entity_entry(&entry);
        assert!(result.is_some());
        let ((indexer, _deployment), claim) = result.unwrap();
        assert_eq!(
            indexer,
            "0xaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"
                .parse::<IndexerId>()
                .unwrap()
        );
        assert_eq!(
            claim,
            Claim {
                entities: 5000,
                block_timestamp: 1_767_225_600,
                block_number: 420_000_000,
            }
        );
    }

    #[test]
    fn test_newest_claim_on_a_deployment_breaks_ties_by_block_then_indexer() {
        let indexer = |hex: char| -> IndexerId {
            format!("0x{}", hex.to_string().repeat(40)).parse().unwrap()
        };
        let deployment: DeploymentId =
            "0x0000000000000000000000000000000000000000000000000000000000000001"
                .parse()
                .unwrap();
        let claim = |entities, block_timestamp, block_number| Claim {
            entities,
            block_timestamp,
            block_number,
        };
        let newest = |entries: &[(char, Claim)]| {
            let claims = Claims::new(
                entries
                    .iter()
                    .map(|&(hex, claim)| ((indexer(hex), deployment), claim))
                    .collect(),
            );
            claims.newest_on(deployment).map(|claim| claim.entities)
        };

        assert_eq!(
            newest(&[('a', claim(1, 200, 10)), ('b', claim(2, 100, 20))]),
            Some(1),
            "a later timestamp wins"
        );
        assert_eq!(
            newest(&[('a', claim(1, 100, 11)), ('b', claim(2, 100, 10))]),
            Some(1),
            "the same timestamp goes to the later block"
        );
        assert_eq!(
            newest(&[('a', claim(1, 100, 10)), ('b', claim(2, 100, 10))]),
            Some(2),
            "the same block goes to the higher indexer address"
        );
        assert_eq!(newest(&[]), None);
    }

    #[test]
    fn test_parse_entity_entry_invalid_indexer() {
        let entry = LatestEntity {
            id: "x".to_string(),
            indexer: "not-an-address".to_string(),
            subgraph_deployment_id:
                "0x0000000000000000000000000000000000000000000000000000000000000001".to_string(),
            entities: "100".to_string(),
            block_number: "1".to_string(),
            block_timestamp: "1".to_string(),
        };
        assert!(parse_entity_entry(&entry).is_none());
    }

    #[test]
    fn test_parse_entity_entry_invalid_entities() {
        let entry = LatestEntity {
            id: "x".to_string(),
            indexer: "0xaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa".to_string(),
            subgraph_deployment_id:
                "0x0000000000000000000000000000000000000000000000000000000000000001".to_string(),
            entities: "not-a-number".to_string(),
            block_number: "1".to_string(),
            block_timestamp: "1".to_string(),
        };
        assert!(parse_entity_entry(&entry).is_none());
    }

    #[tokio::test]
    async fn test_fetch_page_names_the_http_status_of_a_refused_request() {
        let server = wiremock::MockServer::start().await;
        wiremock::Mock::given(wiremock::matchers::method("POST"))
            .respond_with(wiremock::ResponseTemplate::new(429).set_body_string("Too many requests"))
            .mount(&server)
            .await;
        let endpoint: Url = server.uri().parse().unwrap();

        let err = fetch_page(&reqwest::Client::new(), &endpoint, None, "")
            .await
            .expect_err("a 429 must fail the fetch")
            .to_string();

        assert!(err.contains("429"), "unexpected error: {err}");
    }

    #[tokio::test]
    async fn test_fetch_page_leaves_the_url_out_of_a_connection_error() {
        let endpoint = crate::test_support::refused_url_with_key("secret-key");

        let err = fetch_page(&reqwest::Client::new(), &endpoint, None, "")
            .await
            .expect_err("a refused connection must fail the fetch")
            .to_string();

        assert!(!err.contains("secret-key"), "unexpected error: {err}");
    }

    #[tokio::test]
    async fn test_fetch_page_sends_the_api_key_as_a_bearer_token() {
        let server = wiremock::MockServer::start().await;
        wiremock::Mock::given(wiremock::matchers::method("POST"))
            .and(wiremock::matchers::header(
                "authorization",
                "Bearer test-key",
            ))
            .respond_with(
                wiremock::ResponseTemplate::new(200).set_body_json(serde_json::json!({
                    "data": { "indexerDeploymentLatests": [] }
                })),
            )
            .expect(1)
            .mount(&server)
            .await;
        let endpoint: Url = server.uri().parse().unwrap();

        let page = fetch_page(&reqwest::Client::new(), &endpoint, Some("test-key"), "")
            .await
            .expect("a request carrying the key is answered");

        assert!(page.data.is_some());
    }

    /// A subgraph whose first page is full, so the refresh asks for a second, answered by `second`.
    async fn subgraph_with_second_page(second: wiremock::ResponseTemplate) -> wiremock::MockServer {
        use wiremock::matchers::{body_partial_json, method};

        let server = wiremock::MockServer::start().await;
        let entries: Vec<_> = (0..1000u32)
            .map(|n| {
                serde_json::json!({
                    "id": format!("{n:04}"),
                    "indexer": format!("0x{n:040x}"),
                    "subgraphDeploymentId": format!("0x{:064x}", 1),
                    "entities": "10",
                    "blockNumber": "1",
                    "blockTimestamp": "1",
                })
            })
            .collect();
        wiremock::Mock::given(method("POST"))
            .and(body_partial_json(
                serde_json::json!({ "variables": { "lastId": "" } }),
            ))
            .respond_with(
                wiremock::ResponseTemplate::new(200).set_body_json(serde_json::json!({
                    "data": { "indexerDeploymentLatests": entries }
                })),
            )
            .mount(&server)
            .await;
        wiremock::Mock::given(method("POST"))
            .and(body_partial_json(
                serde_json::json!({ "variables": { "lastId": "0999" } }),
            ))
            .respond_with(second)
            .expect(1)
            .mount(&server)
            .await;
        server
    }

    #[tokio::test]
    async fn test_a_page_failing_partway_through_a_refresh_keeps_the_previous_cache() {
        let key: EntityCountKey = (
            "0xaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"
                .parse()
                .unwrap(),
            format!("0x{:064x}", 2).parse().unwrap(),
        );
        let previous = Claim {
            entities: 7,
            block_timestamp: 1,
            block_number: 1,
        };
        let refused = wiremock::ResponseTemplate::new(429);
        let no_data = wiremock::ResponseTemplate::new(200).set_body_json(serde_json::json!({
            "errors": [{ "message": "indexing error" }]
        }));

        for (case, second) in [("refused", refused), ("no data", no_data)] {
            let server = subgraph_with_second_page(second).await;
            let cache = new_cache();
            *cache.write().await = Claims::new(HashMap::from([(key, previous)]));

            refresh_cache(&cache, &server.uri().parse().unwrap(), None).await;

            let claims = cache.read().await;
            assert_eq!(claims.len(), 1, "{case}");
            assert_eq!(claims.of(key.0, key.1), Some(&previous), "{case}");
        }
    }

    #[tokio::test]
    async fn test_a_refresh_reads_every_page() {
        let second = wiremock::ResponseTemplate::new(200).set_body_json(serde_json::json!({
            "data": { "indexerDeploymentLatests": [{
                "id": "1000",
                "indexer": format!("0x{:040x}", 1000),
                "subgraphDeploymentId": format!("0x{:064x}", 1),
                "entities": "10",
                "blockNumber": "1",
                "blockTimestamp": "1",
            }] }
        }));
        let server = subgraph_with_second_page(second).await;
        let cache = new_cache();

        refresh_cache(&cache, &server.uri().parse().unwrap(), None).await;

        assert_eq!(cache.read().await.len(), 1001);
    }

    /// The error fetching the entity counts gives when the subgraph answers with `answer`.
    async fn error_fetching(answer: wiremock::ResponseTemplate) -> String {
        let server = wiremock::MockServer::start().await;
        wiremock::Mock::given(wiremock::matchers::method("POST"))
            .respond_with(answer)
            .mount(&server)
            .await;
        let endpoint: Url = server.uri().parse().unwrap();
        fetch_all_entity_counts(&endpoint, None)
            .await
            .expect_err("the fetch fails")
            .to_string()
    }

    #[tokio::test]
    async fn test_each_failed_fetch_says_what_failed() {
        //* Given
        let refused = wiremock::ResponseTemplate::new(429);
        let errors = wiremock::ResponseTemplate::new(200).set_body_json(serde_json::json!({
            "errors": [{ "message": "indexing error" }]
        }));
        let unreadable = wiremock::ResponseTemplate::new(200).set_body_string("not json");
        let unreachable = crate::test_support::refused_url_with_key("secret-key");

        //* When
        let unreachable = fetch_all_entity_counts(&unreachable, None)
            .await
            .expect_err("the fetch fails")
            .to_string();

        //* Then
        assert_eq!(
            error_fetching(refused).await,
            "entity counts page request failed: HTTP 429 Too Many Requests"
        );
        assert_eq!(
            error_fetching(errors).await,
            r#"entity counts page came back with no data, errors: [Object {"message": String("indexing error")}]"#
        );
        let unreadable = error_fetching(unreadable).await;
        assert!(
            unreadable
                .starts_with("failed to decode entity counts page: error decoding response body"),
            "{unreadable}"
        );
        assert!(
            unreachable.starts_with("failed to query entity counts page: error sending request"),
            "{unreachable}"
        );
    }

    #[tokio::test]
    async fn test_cache_stop_signal() {
        let cache = new_cache();
        let endpoint: Url = "http://localhost:9999/subgraphs/name/test".parse().unwrap();

        let (handle, fut) = new(Ctx {
            cache: cache.clone(),
            endpoint,
            api_key: None,
            interval: Duration::from_secs(3600),
        });

        let task = tokio::spawn(fut);
        handle.stop().await;

        // Should complete without error
        let result = tokio::time::timeout(Duration::from_secs(2), task).await;
        assert!(result.is_ok());
    }
}
