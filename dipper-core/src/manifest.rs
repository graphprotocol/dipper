//! Work out which chain a subgraph deployment indexes from its manifest. The CLI uses
//! this to pick the chain for a request, and the service to check the chain a request
//! arrives with, so both read a manifest the same way.

use std::{
    collections::{BTreeSet, HashSet},
    time::Duration,
};

use graph_networks_registry::NetworksRegistry;
use thegraph_core::{DeploymentId, alloy::primitives::ChainId};
use url::Url;

/// Larger manifests are refused rather than read into memory: real ones are a few KiB.
pub const MAX_MANIFEST_BYTES: usize = 4 * 1024 * 1024;

/// Indexers refuse a manifest linking more distinct files (schema, mapping WASM, ABIs) than
/// this, since checking each one costs them work, so no indexer could take its request on.
pub const MAX_LINKED_FILES: usize = 1_000;

/// Why a manifest could not be read from IPFS. Reqwest errors are kept without their URL,
/// since an IPFS endpoint can carry credentials in it.
#[derive(Debug, thiserror::Error)]
pub enum ManifestFetchError {
    /// IPFS searched and has no manifest for this deployment: it answered 404.
    #[error("IPFS has no subgraph manifest for this deployment (HTTP {0})")]
    NotFound(u16),
    /// IPFS could not be reached, failed, did not answer in time, or turned the request away
    /// with a status that says nothing about the manifest, such as 401, 403 or 429.
    #[error("IPFS did not return the subgraph manifest")]
    Unreachable(#[source] reqwest::Error),
    #[error("the subgraph manifest is larger than {MAX_MANIFEST_BYTES} bytes")]
    TooLarge,
    #[error("the subgraph manifest is not UTF-8 text")]
    NotUtf8,
}

impl ManifestFetchError {
    /// Whether IPFS failed to answer for the manifest. A missing one is an answer, given after
    /// IPFS searched for about 30 seconds, though a manifest still on its way gets it too.
    pub fn is_transient(&self) -> bool {
        matches!(self, Self::Unreachable(_))
    }
}

/// The `cat` endpoint of the IPFS API at `ipfs_url`, which manifests are read from.
pub fn ipfs_cat_url(mut ipfs_url: Url) -> Result<Url, url::ParseError> {
    // Without the trailing slash, `join` would replace the last path segment.
    if !ipfs_url.path().ends_with('/') {
        ipfs_url.set_path(&format!("{}/", ipfs_url.path()));
    }
    ipfs_url.join("api/v0/cat")
}

/// Read `deployment`'s manifest through the IPFS `cat` endpoint `cat_url`.
pub async fn fetch_manifest(
    http: &reqwest::Client,
    cat_url: &Url,
    deployment: &DeploymentId,
    timeout: Duration,
) -> Result<String, ManifestFetchError> {
    let unreachable = |err: reqwest::Error| ManifestFetchError::Unreachable(err.without_url());
    let mut url = cat_url.clone();
    url.query_pairs_mut()
        .append_pair("arg", &deployment.to_string());
    // The IPFS RPC API only answers POST.
    let mut response = http
        .post(url)
        .timeout(timeout)
        .send()
        .await
        .map_err(unreachable)?;
    let status = response.status();
    if status == reqwest::StatusCode::NOT_FOUND {
        return Err(ManifestFetchError::NotFound(status.as_u16()));
    }
    // Any other 4xx (a rate limit, a refused credential) is retried like an outage: calling it
    // final would drop a request Studio sent over Kafka, which nobody is there to send again.
    response = response.error_for_status().map_err(unreachable)?;
    let mut body = Vec::new();
    while let Some(chunk) = response.chunk().await.map_err(unreachable)? {
        if body.len() + chunk.len() > MAX_MANIFEST_BYTES {
            return Err(ManifestFetchError::TooLarge);
        }
        body.extend_from_slice(&chunk);
    }
    String::from_utf8(body).map_err(|_| ManifestFetchError::NotUtf8)
}

/// Why a manifest gives no network a request can use: it names none or several, or it links
/// more files than indexers accept.
#[derive(Debug, thiserror::Error)]
pub enum ManifestNetworkError {
    #[error("the subgraph manifest is not valid YAML")]
    InvalidYaml(#[source] serde_yaml::Error),
    #[error("the subgraph manifest's data sources name no network")]
    NoNetwork,
    #[error("the subgraph manifest's data sources name more than 1 network: {}", .0.join(", "))]
    SeveralNetworks(Vec<String>),
    #[error(
        "the subgraph manifest links more than {MAX_LINKED_FILES} files, which indexers refuse"
    )]
    TooManyLinkedFiles,
}

/// Why a network name has no EVM chain ID in the networks registry.
#[derive(Debug, thiserror::Error)]
pub enum NetworkLookupError {
    #[error("network '{0}' is not in the networks registry")]
    Unknown(String),
    #[error("network '{network}' has no EVM chain ID (its CAIP-2 ID is '{caip2_id}')")]
    NotEvm { network: String, caip2_id: String },
}

/// The 1 network a subgraph manifest indexes, read from its data sources alone, as graph-node
/// does: a template left on another network must not get a subgraph refused here. A manifest
/// linking more files than indexers accept is refused too.
pub fn network_from_manifest(manifest: &str) -> Result<String, ManifestNetworkError> {
    #[derive(serde::Deserialize)]
    struct Manifest {
        #[serde(default, rename = "dataSources")]
        data_sources: Vec<Source>,
        schema: Option<serde_yaml::Value>,
        templates: Option<serde_yaml::Value>,
    }

    #[derive(serde::Deserialize)]
    struct Source {
        network: Option<String>,
        mapping: Option<serde_yaml::Value>,
    }

    let manifest: Manifest =
        serde_yaml::from_str(manifest).map_err(ManifestNetworkError::InvalidYaml)?;
    let template_mappings = manifest
        .templates
        .as_ref()
        .and_then(serde_yaml::Value::as_sequence)
        .into_iter()
        .flatten()
        .filter_map(|template| template.get("mapping"));
    let mappings = manifest
        .data_sources
        .iter()
        .filter_map(|source| source.mapping.as_ref())
        .chain(template_mappings);
    if links_too_many_files(manifest.schema.as_ref(), mappings) {
        return Err(ManifestNetworkError::TooManyLinkedFiles);
    }
    let networks: BTreeSet<String> = manifest
        .data_sources
        .into_iter()
        .filter_map(|source| source.network)
        .collect();
    let mut iter = networks.iter();
    match (iter.next(), iter.next()) {
        (Some(network), None) => Ok(network.clone()),
        (None, _) => Err(ManifestNetworkError::NoNetwork),
        (Some(_), Some(_)) => Err(ManifestNetworkError::SeveralNetworks(
            networks.into_iter().collect(),
        )),
    }
}

/// Whether more than `MAX_LINKED_FILES` distinct files are linked, counted the way indexers
/// count them. Links are read leniently, so a manifest that parsed before still parses.
fn links_too_many_files<'a>(
    schema: Option<&'a serde_yaml::Value>,
    mappings: impl Iterator<Item = &'a serde_yaml::Value>,
) -> bool {
    fn link(holder: &serde_yaml::Value) -> Option<&str> {
        let path = holder.get("file")?.get("/")?.as_str()?;
        let cid = path.strip_prefix("/ipfs/").unwrap_or(path);
        (!cid.is_empty()).then_some(cid)
    }

    let abis = |mapping: &'a serde_yaml::Value| {
        mapping
            .get("abis")
            .and_then(serde_yaml::Value::as_sequence)
            .into_iter()
            .flatten()
    };
    let mut seen = HashSet::new();
    schema
        .into_iter()
        .chain(mappings.flat_map(|mapping| std::iter::once(mapping).chain(abis(mapping))))
        .filter_map(link)
        .any(|cid| seen.insert(cid) && seen.len() > MAX_LINKED_FILES)
}

/// The EVM chain ID for a network name or alias in the networks registry.
pub fn chain_id_for_network(
    registry: &NetworksRegistry,
    network: &str,
) -> Result<ChainId, NetworkLookupError> {
    let entry = registry
        .get_network_by_graph_id(network)
        .ok_or_else(|| NetworkLookupError::Unknown(network.to_string()))?;
    entry
        .caip2_id
        .strip_prefix("eip155:")
        .and_then(|id| id.parse().ok())
        .ok_or_else(|| NetworkLookupError::NotEvm {
            network: network.to_string(),
            caip2_id: entry.caip2_id.clone(),
        })
}

/// A networks registry with an EVM mainnet (alias `ethereum`), an EVM testnet and a
/// non-EVM network, for tests that look chains up.
#[cfg(any(test, feature = "test-util"))]
pub const TEST_REGISTRY_JSON: &str = r#"{
        "$schema": "https://networks-registry.thegraph.com/TheGraphNetworksRegistrySchema_v0_7.json",
        "version": "0.7.0",
        "title": "Test Registry",
        "description": "Test Registry",
        "updatedAt": "2026-01-01T00:00:00Z",
        "networks": [
            {
                "id": "mainnet",
                "fullName": "Ethereum Mainnet",
                "shortName": "Ethereum",
                "caip2Id": "eip155:1",
                "networkType": "mainnet",
                "aliases": ["ethereum"],
                "issuanceRewards": true,
                "services": {}
            },
            {
                "id": "arbitrum-sepolia",
                "fullName": "Arbitrum Sepolia",
                "shortName": "Arbitrum Sepolia",
                "caip2Id": "eip155:421614",
                "networkType": "testnet",
                "issuanceRewards": false,
                "services": {}
            },
            {
                "id": "solana-mainnet-beta",
                "fullName": "Solana Mainnet Beta",
                "shortName": "Solana",
                "caip2Id": "solana:5eykt4UsFv8P8NJdTREpY1vzqKqZKvdp",
                "networkType": "mainnet",
                "issuanceRewards": false,
                "services": {}
            }
        ]
    }"#;

#[cfg(test)]
mod tests {
    use thegraph_core::deployment_id;
    use wiremock::{
        Mock, MockServer, ResponseTemplate,
        matchers::{method, path, query_param},
    };

    use super::*;

    const DEPLOYMENT: &str = "QmQ5w3LqJdBGZvHNYTWq7np2B1qbBQMpHP77ZKQPzGVTrg";

    fn registry() -> NetworksRegistry {
        NetworksRegistry::from_json(TEST_REGISTRY_JSON).unwrap()
    }

    async fn fetch_from(response: ResponseTemplate) -> Result<String, ManifestFetchError> {
        let server = MockServer::start().await;
        Mock::given(method("POST"))
            .and(path("/ipfs/api/v0/cat"))
            .and(query_param("arg", DEPLOYMENT))
            .respond_with(response)
            .mount(&server)
            .await;
        let cat_url = ipfs_cat_url(Url::parse(&format!("{}/ipfs", server.uri())).unwrap()).unwrap();
        fetch_manifest(
            &reqwest::Client::new(),
            &cat_url,
            &deployment_id!(DEPLOYMENT),
            Duration::from_secs(5),
        )
        .await
    }

    #[test]
    fn test_ipfs_cat_url_keeps_a_path_prefix() {
        let with_prefix = ipfs_cat_url(Url::parse("https://example.com/ipfs").unwrap()).unwrap();
        let bare = ipfs_cat_url(Url::parse("https://example.com").unwrap()).unwrap();

        assert_eq!(with_prefix.as_str(), "https://example.com/ipfs/api/v0/cat");
        assert_eq!(bare.as_str(), "https://example.com/api/v0/cat");
    }

    #[tokio::test]
    async fn test_fetch_manifest_reads_the_manifest() {
        let manifest = fetch_from(ResponseTemplate::new(200).set_body_string("specVersion: 1.0.0"))
            .await
            .unwrap();

        assert_eq!(manifest, "specVersion: 1.0.0");
    }

    #[tokio::test]
    async fn test_fetch_manifest_tells_a_missing_manifest_from_a_failing_ipfs() {
        let missing = fetch_from(ResponseTemplate::new(404)).await.unwrap_err();
        let failing = fetch_from(ResponseTemplate::new(502)).await.unwrap_err();

        assert!(
            matches!(missing, ManifestFetchError::NotFound(404)),
            "{missing:?}"
        );
        assert!(!missing.is_transient());
        assert!(failing.is_transient(), "{failing:?}");
    }

    /// Only a 404 says IPFS looked and has no manifest. A refusal or a rate limit says nothing
    /// about the manifest, so the same read may pass later.
    #[tokio::test]
    async fn test_fetch_manifest_treats_only_a_404_as_final() {
        for status in [400, 401, 403, 408, 429] {
            let err = fetch_from(ResponseTemplate::new(status)).await.unwrap_err();

            assert!(err.is_transient(), "HTTP {status}: {err:?}");
        }
    }

    #[tokio::test]
    async fn test_fetch_manifest_refuses_a_manifest_too_large_to_read() {
        let err = fetch_from(
            ResponseTemplate::new(200).set_body_bytes(vec![b'a'; MAX_MANIFEST_BYTES + 1]),
        )
        .await
        .unwrap_err();

        assert!(matches!(err, ManifestFetchError::TooLarge), "{err:?}");
    }

    #[tokio::test]
    async fn test_fetch_manifest_errors_leave_the_url_out() {
        //* Arrange - nothing listens on port 9, so the connection fails
        let cat_url = ipfs_cat_url(Url::parse("http://user:secret@127.0.0.1:9").unwrap()).unwrap();

        //* Act
        let err = fetch_manifest(
            &reqwest::Client::new(),
            &cat_url,
            &deployment_id!(DEPLOYMENT),
            Duration::from_secs(5),
        )
        .await
        .unwrap_err();

        //* Assert
        let mut text = err.to_string();
        let mut source = std::error::Error::source(&err);
        while let Some(cause) = source {
            text.push_str(&cause.to_string());
            source = cause.source();
        }
        assert!(!text.contains("secret"), "{text}");
    }

    #[test]
    fn test_network_from_manifest_reads_the_data_sources() {
        let manifest = indoc::indoc! {"
            dataSources:
              - kind: ethereum
                network: arbitrum-sepolia
              - kind: ethereum
                network: arbitrum-sepolia
            templates:
              - kind: ethereum
                network: arbitrum-sepolia
        "};

        assert_eq!(network_from_manifest(manifest).unwrap(), "arbitrum-sepolia");
    }

    /// graph-node takes a subgraph's network from its data sources and never reads a
    /// template's, so a template left on another network does not stop it indexing.
    #[test]
    fn test_network_from_manifest_ignores_the_network_of_a_template() {
        let stale_template = indoc::indoc! {"
            dataSources:
              - kind: ethereum
                network: matic
            templates:
              - kind: ethereum
                network: mainnet
              - kind: file/ipfs
        "};
        assert_eq!(network_from_manifest(stale_template).unwrap(), "matic");

        let template_only = indoc::indoc! {"
            dataSources:
              - kind: ethereum
            templates:
              - kind: ethereum
                network: mainnet
        "};
        assert!(matches!(
            network_from_manifest(template_only),
            Err(ManifestNetworkError::NoNetwork)
        ));
    }

    #[test]
    fn test_network_from_manifest_rejects_mixed_or_missing_networks() {
        let mixed = indoc::indoc! {"
            dataSources:
              - network: mainnet
              - network: arbitrum-sepolia
        "};
        let err = network_from_manifest(mixed).unwrap_err().to_string();
        assert!(err.contains("arbitrum-sepolia, mainnet"), "{err}");

        let none = "dataSources:\n  - kind: ethereum\n";
        assert!(matches!(
            network_from_manifest(none),
            Err(ManifestNetworkError::NoNetwork)
        ));
        assert!(matches!(
            network_from_manifest("not: [valid"),
            Err(ManifestNetworkError::InvalidYaml(_))
        ));
    }

    /// A manifest on mainnet whose 1 data source links `files` distinct ABI files.
    fn manifest_linking(files: usize) -> String {
        let abis: String = (0..files)
            .map(|i| format!("        - file:\n            /: /ipfs/QmAbi{i}\n"))
            .collect();
        format!(
            "dataSources:\n  - kind: ethereum\n    network: mainnet\n    mapping:\n      abis:\n{abis}"
        )
    }

    /// Indexers refuse a manifest that links more files than they accept, so no indexer
    /// could take on a request for it.
    #[test]
    fn test_network_from_manifest_refuses_a_manifest_linking_too_many_files() {
        let result = network_from_manifest(&manifest_linking(1_001));

        assert!(
            matches!(result, Err(ManifestNetworkError::TooManyLinkedFiles)),
            "{result:?}"
        );
        assert_eq!(
            network_from_manifest(&manifest_linking(1_000)).unwrap(),
            "mainnet"
        );
    }

    /// Indexers count the schema and each data source's and template's mapping and ABI files,
    /// each distinct file once, so dipper counts them the same way.
    #[test]
    fn test_network_from_manifest_counts_each_linked_file_once_wherever_it_is() {
        let duplicate = format!(
            "{}templates:\n  - kind: ethereum\n    mapping:\n      file:\n        /: /ipfs/QmAbi0\n",
            manifest_linking(1_000)
        );
        assert_eq!(network_from_manifest(&duplicate).unwrap(), "mainnet");

        let with_schema = format!("schema:\n  file:\n    /: /ipfs/QmSchema\n{duplicate}");
        assert!(matches!(
            network_from_manifest(&with_schema),
            Err(ManifestNetworkError::TooManyLinkedFiles)
        ));
    }

    /// Indexers count a data source's mapping file and each template's mapping and ABI files
    /// too, so each of these pushes a manifest already at the limit over it.
    #[test]
    fn test_network_from_manifest_counts_every_place_a_file_is_linked() {
        let at_limit = manifest_linking(1_000);
        let one_more = [
            format!("{at_limit}      file:\n        /: /ipfs/QmWasm\n"),
            format!(
                "{at_limit}templates:\n  - kind: ethereum\n    mapping:\n      file:\n        /: /ipfs/QmTemplateWasm\n"
            ),
            format!(
                "{at_limit}templates:\n  - kind: ethereum\n    mapping:\n      abis:\n        - file:\n            /: /ipfs/QmTemplateAbi\n"
            ),
        ];

        for manifest in &one_more {
            assert!(
                matches!(
                    network_from_manifest(manifest),
                    Err(ManifestNetworkError::TooManyLinkedFiles)
                ),
                "{manifest}"
            );
        }
    }

    /// Indexers strip a leading /ipfs/ and skip empty links, so a bare copy of a linked file
    /// or an empty link does not count as another file.
    #[test]
    fn test_network_from_manifest_counts_links_the_way_indexers_compare_them() {
        let at_limit = manifest_linking(1_000);

        for link in ["QmAbi0", "", "/ipfs/"] {
            let manifest = format!(
                "{at_limit}templates:\n  - kind: ethereum\n    mapping:\n      file:\n        /: '{link}'\n"
            );

            assert_eq!(
                network_from_manifest(&manifest).unwrap(),
                "mainnet",
                "{link:?}"
            );
        }
    }

    #[test]
    fn test_chain_id_for_network_accepts_ids_and_aliases() {
        let registry = registry();

        assert_eq!(chain_id_for_network(&registry, "mainnet").unwrap(), 1);
        assert_eq!(chain_id_for_network(&registry, "ethereum").unwrap(), 1);
        assert_eq!(
            chain_id_for_network(&registry, "arbitrum-sepolia").unwrap(),
            421614
        );
    }

    #[test]
    fn test_chain_id_for_network_rejects_unknown_and_non_evm_networks() {
        let registry = registry();

        assert!(matches!(
            chain_id_for_network(&registry, "hardhat"),
            Err(NetworkLookupError::Unknown(_))
        ));
        assert!(matches!(
            chain_id_for_network(&registry, "solana-mainnet-beta"),
            Err(NetworkLookupError::NotEvm { .. })
        ));
    }
}
