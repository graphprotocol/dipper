//! How long after dipper's signing key gets the agreement-manager role an indexer may still refuse
//! it. Indexers re-read who holds the role from the indexing-payments subgraph on a timer: with
//! indexer-rs's defaults every 5 minutes, from a copy at most 30 minutes behind the chain.

use std::time::Duration;

use serde::Deserialize;
use thegraph_core::alloy::primitives::{Address, B256, hex};
use time::OffsetDateTime;
use url::Url;

/// How long after its grant dipper's key counts as new. It covers the 35 minutes an indexer with
/// indexer-rs's defaults can take, with room for one that re-reads less often.
pub const NEW_KEY_GRACE: time::Duration = time::Duration::hours(1);

/// How long 1 read of the grant may take.
const QUERY_TIMEOUT: Duration = Duration::from_secs(10);

/// How long dipper keeps retrying the read at startup before it counts its key as new.
pub const READ_WAIT: Duration = Duration::from_secs(30);

/// How far behind the chain the subgraph may be for its grant time to count. A revoke and a fresh
/// grant newer than the block it has read up to would not show in it yet.
const MAX_SUBGRAPH_LAG: time::Duration = time::Duration::minutes(5);

/// The role assignment of 1 account, whose id is the role id followed by the account's address,
/// and the time of the latest block the subgraph has read.
const GRANT_QUERY: &str = r#"
query RoleGrant($id: ID!) {
    _meta {
        block {
            timestamp
        }
    }
    roleAssignment(id: $id) {
        active
        grantedAtTimestamp
    }
}"#;

/// Until when an indexer that refuses dipper's key may only not have learned of it yet.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct NewKeyGrace {
    until: OffsetDateTime,
}

impl NewKeyGrace {
    /// A grace that runs until `until`.
    pub const fn until(until: OffsetDateTime) -> Self {
        Self { until }
    }

    /// Whether the grace still runs at `at`.
    pub fn covers(&self, at: OffsetDateTime) -> bool {
        at < self.until
    }
}

/// The grace for dipper's key `signer`: [`NEW_KEY_GRACE`] from its latest grant of `role` in the
/// subgraph at `endpoint`, or from `now` when that can't be read. Dipper checks at startup that its
/// key holds the role, so `now` is never before the grant and a new key is never taken for old.
pub async fn read(
    endpoint: Option<&Url>,
    api_key: Option<&str>,
    role: B256,
    signer: Address,
    now: OffsetDateTime,
    wait: Duration,
) -> NewKeyGrace {
    let granted_at = granted_at(endpoint, api_key, role, signer, now, wait).await;
    let grace = NewKeyGrace::until(granted_at.unwrap_or(now) + NEW_KEY_GRACE);
    tracing::info!(
        %signer,
        granted_at = ?granted_at,
        new_until = %grace.until,
        "indexers that refuse dipper's key before this time are benched as not yet trusting it"
    );
    grace
}

/// When `signer` was last granted `role`, or `None`, with a warning, when that can't be read
/// within `wait` from a subgraph close enough to the chain at `now`.
async fn granted_at(
    endpoint: Option<&Url>,
    api_key: Option<&str>,
    role: B256,
    signer: Address,
    now: OffsetDateTime,
    wait: Duration,
) -> Option<OffsetDateTime> {
    let why = match endpoint {
        None => "no indexing-payments subgraph is configured".to_string(),
        Some(endpoint) => {
            let read = crate::startup::retry_within(
                "indexing-payments subgraph, for when dipper's key was granted",
                wait,
                |_| true,
                |remaining| {
                    fetch_grant(
                        endpoint,
                        api_key,
                        role,
                        signer,
                        remaining.min(QUERY_TIMEOUT),
                    )
                },
            )
            .await;
            match read {
                Ok(Grant {
                    granted_at: Some(granted_at),
                    head: Some(head),
                }) if now - head <= MAX_SUBGRAPH_LAG => return Some(granted_at),
                Ok(Grant {
                    granted_at: Some(_),
                    ..
                }) => "the subgraph is over 5 minutes behind the chain, so may miss a newer grant"
                    .to_string(),
                Ok(Grant {
                    granted_at: None, ..
                }) => "the subgraph shows no active agreement-manager role for it yet".to_string(),
                Err(gave_up) => format!("{:#}", gave_up.error),
            }
        }
    };
    tracing::warn!(
        %signer,
        reason = %why,
        "could not read when dipper's key was granted the agreement-manager role; counting the \
         key as new for 1 hour from startup"
    );
    None
}

#[derive(Deserialize)]
struct GrantResponse {
    data: Option<GrantData>,
    errors: Option<serde_json::Value>,
}

#[derive(Deserialize)]
struct GrantData {
    #[serde(rename = "_meta")]
    meta: Option<Meta>,
    #[serde(rename = "roleAssignment")]
    role_assignment: Option<RoleAssignment>,
}

#[derive(Deserialize)]
struct Meta {
    block: MetaBlock,
}

#[derive(Deserialize)]
struct MetaBlock {
    timestamp: Option<i64>,
}

#[derive(Deserialize)]
struct RoleAssignment {
    active: bool,
    /// Chain seconds of the latest grant, a decimal string as the subgraph returns a `BigInt`.
    #[serde(rename = "grantedAtTimestamp")]
    granted_at_timestamp: String,
}

/// What the subgraph shows of a role assignment.
struct Grant {
    /// The latest grant, if the account holds the role.
    granted_at: Option<OffsetDateTime>,
    /// The time of the latest block the subgraph has read, if it says.
    head: Option<OffsetDateTime>,
}

/// What the subgraph shows of `signer`'s assignment of `role`.
async fn fetch_grant(
    endpoint: &Url,
    api_key: Option<&str>,
    role: B256,
    signer: Address,
    timeout: Duration,
) -> anyhow::Result<Grant> {
    let id = format!("0x{}{}", hex::encode(role), hex::encode(signer));
    let body = serde_json::json!({ "query": GRANT_QUERY, "variables": { "id": id } });
    // The address is left out of each error, since it may hold a secret.
    let failed = |what: &str, err: reqwest::Error| {
        anyhow::anyhow!(
            "{what}: {}",
            crate::log_text::with_causes(&err.without_url())
        )
    };
    let client = reqwest::Client::builder()
        .timeout(timeout)
        .build()
        .map_err(|err| failed("failed to build the subgraph client", err))?;
    let mut request = client.post(endpoint.as_str()).json(&body);
    if let Some(key) = api_key {
        request = request.bearer_auth(key);
    }
    let response = request
        .send()
        .await
        .map_err(|err| failed("failed to query the role grant", err))?;
    let status = response.status();
    if !status.is_success() {
        anyhow::bail!("role grant request failed: HTTP {status}");
    }
    let response: GrantResponse = response
        .json()
        .await
        .map_err(|err| failed("failed to decode the role grant", err))?;
    let Some(data) = response.data else {
        anyhow::bail!(
            "subgraph errors reading the role grant: {:?}",
            response.errors
        );
    };
    let head = data
        .meta
        .and_then(|meta| meta.block.timestamp)
        .and_then(|seconds| OffsetDateTime::from_unix_timestamp(seconds).ok());
    let Some(assignment) = data.role_assignment.filter(|assignment| assignment.active) else {
        return Ok(Grant {
            granted_at: None,
            head,
        });
    };
    let seconds: i64 = assignment.granted_at_timestamp.parse().map_err(|err| {
        anyhow::anyhow!(
            "unreadable grant time {:?}: {err}",
            assignment.granted_at_timestamp
        )
    })?;
    // The subgraph records 0 for an account it has never seen granted the role.
    let granted_at = if seconds > 0 {
        Some(OffsetDateTime::from_unix_timestamp(seconds)?)
    } else {
        None
    };
    Ok(Grant { granted_at, head })
}

#[cfg(test)]
mod tests {
    use thegraph_core::alloy::primitives::{address, b256};
    use wiremock::{
        Mock, MockServer, ResponseTemplate,
        matchers::{body_string_contains, header, method},
    };

    use super::*;

    /// keccak256("AGREEMENT_MANAGER_ROLE"), as the indexing-payments subgraph writes it.
    const ROLE: B256 = b256!("eb1b3455811b30c0dd237887f6349f22cc96ee5963709d7fe356d9b0cefa6d22");
    const SIGNER: Address = address!("f39Fd6e51aad88F6F4ce6aB8827279cffFb92266");
    /// The subgraph's id for SIGNER's assignment of ROLE: the role id, then the address.
    const ASSIGNMENT_ID: &str = "0xeb1b3455811b30c0dd237887f6349f22cc96ee5963709d7fe356d9b0cefa6d22\
                                 f39fd6e51aad88f6f4ce6ab8827279cfffb92266";
    const GRANTED_AT: i64 = 1_765_000_000;
    /// Long enough for 1 read, too short to retry one that fails.
    const TEST_WAIT: Duration = Duration::from_secs(1);

    fn startup() -> OffsetDateTime {
        OffsetDateTime::from_unix_timestamp(GRANTED_AT + 10 * 24 * 60 * 60).unwrap()
    }

    async fn subgraph_answering(body: serde_json::Value) -> MockServer {
        let server = MockServer::start().await;
        Mock::given(method("POST"))
            .respond_with(ResponseTemplate::new(200).set_body_json(body))
            .mount(&server)
            .await;
        server
    }

    /// An answer from a subgraph that has read up to 30 seconds before startup.
    fn assignment(active: bool, granted_at: &str) -> serde_json::Value {
        assignment_read_to(
            active,
            granted_at,
            serde_json::json!(startup().unix_timestamp() - 30),
        )
    }

    fn assignment_read_to(
        active: bool,
        granted_at: &str,
        head: serde_json::Value,
    ) -> serde_json::Value {
        serde_json::json!({
            "data": {
                "_meta": { "block": { "timestamp": head } },
                "roleAssignment": { "active": active, "grantedAtTimestamp": granted_at }
            }
        })
    }

    async fn read_from(server: &MockServer) -> NewKeyGrace {
        let endpoint: Url = server.uri().parse().unwrap();
        read(Some(&endpoint), None, ROLE, SIGNER, startup(), TEST_WAIT).await
    }

    fn at(seconds: i64) -> OffsetDateTime {
        OffsetDateTime::from_unix_timestamp(seconds).unwrap()
    }

    /// A grace that runs for 1 hour from `from`, checked a minute either side of its end.
    fn assert_runs_1_hour_from(grace: NewKeyGrace, from: OffsetDateTime) {
        assert!(
            grace.covers(from + time::Duration::minutes(59)),
            "{grace:?}"
        );
        assert!(
            !grace.covers(from + time::Duration::minutes(61)),
            "{grace:?}"
        );
    }

    #[tokio::test]
    async fn the_grace_runs_1_hour_from_the_grant() {
        //* Given
        let server = MockServer::start().await;
        Mock::given(method("POST"))
            .and(header("authorization", "Bearer test-key"))
            .and(body_string_contains(ASSIGNMENT_ID))
            .respond_with(
                ResponseTemplate::new(200).set_body_json(assignment(true, &GRANTED_AT.to_string())),
            )
            .mount(&server)
            .await;
        let endpoint: Url = server.uri().parse().unwrap();

        //* When
        let grace = read(
            Some(&endpoint),
            Some("test-key"),
            ROLE,
            SIGNER,
            startup(),
            TEST_WAIT,
        )
        .await;

        //* Then
        assert_runs_1_hour_from(grace, at(GRANTED_AT));
        assert!(
            !grace.covers(startup()),
            "a key granted 10 days ago is not new"
        );
    }

    #[tokio::test]
    async fn a_key_the_subgraph_shows_without_the_role_is_new_for_1_hour_from_startup() {
        for body in [
            serde_json::json!({ "data": { "roleAssignment": null } }),
            assignment(false, &GRANTED_AT.to_string()),
            assignment(true, "0"),
        ] {
            //* Given
            let server = subgraph_answering(body.clone()).await;

            //* When
            let grace = read_from(&server).await;

            //* Then
            assert!(grace.covers(startup()), "{body}");
            assert_runs_1_hour_from(grace, startup());
        }
    }

    #[tokio::test]
    async fn a_grant_that_cannot_be_read_counts_the_key_as_new_for_1_hour_from_startup() {
        //* Given
        let errors = subgraph_answering(serde_json::json!({
            "errors": [{ "message": "indexing error" }]
        }))
        .await;
        let unreadable = subgraph_answering(assignment(true, "soon")).await;
        let failing = MockServer::start().await;
        Mock::given(method("POST"))
            .respond_with(ResponseTemplate::new(500))
            .mount(&failing)
            .await;

        for server in [&errors, &unreadable, &failing] {
            //* When
            let grace = read_from(server).await;

            //* Then
            assert_runs_1_hour_from(grace, startup());
        }
    }

    /// A subgraph well behind the chain may not show a revoke and a fresh grant yet.
    #[tokio::test]
    async fn a_grant_from_a_subgraph_behind_the_chain_counts_the_key_as_new_from_startup() {
        let behind = startup().unix_timestamp() - 20 * 60;
        for head in [serde_json::json!(behind), serde_json::Value::Null] {
            //* Given
            let server = subgraph_answering(assignment_read_to(
                true,
                &GRANTED_AT.to_string(),
                head.clone(),
            ))
            .await;

            //* When
            let grace = read_from(&server).await;

            //* Then
            assert_runs_1_hour_from(grace, startup());
        }
    }

    /// A subgraph that is briefly away at startup is asked again before the key counts as new.
    #[tokio::test]
    async fn a_read_that_fails_at_first_is_tried_again() {
        //* Given
        let server = MockServer::start().await;
        Mock::given(method("POST"))
            .respond_with(ResponseTemplate::new(503))
            .up_to_n_times(1)
            .mount(&server)
            .await;
        Mock::given(method("POST"))
            .respond_with(
                ResponseTemplate::new(200).set_body_json(assignment(true, &GRANTED_AT.to_string())),
            )
            .mount(&server)
            .await;
        let endpoint: Url = server.uri().parse().unwrap();
        let wait = Duration::from_secs(5);

        //* When
        let grace = read(Some(&endpoint), None, ROLE, SIGNER, startup(), wait).await;

        //* Then
        assert_runs_1_hour_from(grace, at(GRANTED_AT));
    }

    #[tokio::test]
    async fn with_no_subgraph_the_key_is_new_for_1_hour_from_startup() {
        //* When
        let grace = read(None, None, ROLE, SIGNER, startup(), TEST_WAIT).await;

        //* Then
        assert_runs_1_hour_from(grace, startup());
    }
}
