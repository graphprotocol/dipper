//! When dipper may start sending offers signed with its key. Indexers trust the keys holding the
//! agreement-manager role, re-read from the indexing-payments subgraph on a timer: with indexer-rs's
//! defaults every 5 minutes, from a copy at most 30 minutes behind the chain.

use std::time::Duration;

use dipper_core::config::Hidden;
use serde::Deserialize;
use thegraph_core::alloy::primitives::{Address, B256, hex};
use time::OffsetDateTime;

use crate::{config::SecretUrl, subgraph};

/// How long 1 read of the grant may take.
const QUERY_TIMEOUT: Duration = Duration::from_secs(10);

/// How long dipper keeps retrying the read at startup before it sends offers without waiting.
pub const READ_WAIT: Duration = Duration::from_secs(30);

/// The role assignment of 1 account, whose id is the role id followed by the account's address.
const GRANT_QUERY: &str = r#"
query RoleGrant($id: ID!) {
    roleAssignment(id: $id) {
        active
        grantedAtTimestamp
    }
}"#;

/// The time before which dipper sends no offers, as indexers may not trust its key yet.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct KeyWait {
    until: OffsetDateTime,
}

impl KeyWait {
    /// No wait: offers go out straight away.
    pub const NONE: Self = Self {
        until: OffsetDateTime::UNIX_EPOCH,
    };

    /// A wait that ends at `until`.
    pub const fn until(until: OffsetDateTime) -> Self {
        Self { until }
    }

    /// How much of the wait is left at `now`, if any.
    pub fn remaining(&self, now: OffsetDateTime) -> Option<Duration> {
        let left = self.until - now;
        left.is_positive().then(|| left.unsigned_abs())
    }
}

/// How long dipper's key `signer` waits before signing offers: until `wait` after its latest grant
/// of `role` in the subgraph at `endpoint`. No wait when there is no subgraph, or it doesn't show
/// the grant within `read_wait`.
pub async fn read(
    endpoint: Option<&SecretUrl>,
    api_key: Option<&Hidden<String>>,
    role: B256,
    signer: Address,
    wait: Duration,
    read_wait: Duration,
) -> KeyWait {
    if wait.is_zero() {
        return KeyWait::NONE;
    }
    // An optional setting left out, not a failure.
    let Some(endpoint) = endpoint else {
        tracing::info!(
            %signer,
            "no indexing-payments subgraph is configured, so dipper sends offers without checking \
             how new its key is"
        );
        return KeyWait::NONE;
    };
    read_from(endpoint, api_key, role, signer, wait, read_wait).await
}

/// [`read`] from the subgraph at `endpoint`.
async fn read_from(
    endpoint: &SecretUrl,
    api_key: Option<&Hidden<String>>,
    role: B256,
    signer: Address,
    wait: Duration,
    read_wait: Duration,
) -> KeyWait {
    let wait = time::Duration::try_from(wait).unwrap_or(time::Duration::MAX);
    let read = crate::startup::retry_within(
        "indexing-payments subgraph, for when dipper's key was granted",
        read_wait,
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
    let key_wait = match read {
        Ok(granted_at) => KeyWait::until(granted_at.saturating_add(wait)),
        Err(gave_up) => {
            tracing::warn!(
                event = "new_key_wait_skipped",
                %signer,
                error = %format!("{:#}", gave_up.error),
                "could not read when dipper's key was granted the agreement-manager role; sending \
                 offers without waiting, so an indexer yet to learn of a new key refuses them"
            );
            return KeyWait::NONE;
        }
    };
    tracing::info!(
        %signer,
        offers_from = %key_wait.until,
        "dipper sends no offers before this time, so indexers have learned its key was granted"
    );
    key_wait
}

#[derive(Deserialize)]
struct GrantData {
    #[serde(rename = "roleAssignment")]
    role_assignment: Option<RoleAssignment>,
}

#[derive(Deserialize)]
struct RoleAssignment {
    active: bool,
    /// Chain seconds of the latest grant, a decimal string as the subgraph returns a `BigInt`.
    #[serde(rename = "grantedAtTimestamp")]
    granted_at_timestamp: String,
}

/// When `signer` was last granted `role`. Not showing it holding the role is an error, so a grant
/// the subgraph has yet to read is asked for again.
async fn fetch_grant(
    endpoint: &SecretUrl,
    api_key: Option<&Hidden<String>>,
    role: B256,
    signer: Address,
    timeout: Duration,
) -> anyhow::Result<OffsetDateTime> {
    let id = format!("0x{}{}", hex::encode(role), hex::encode(signer));
    // The address is left out of each error, since it may hold a secret.
    let failed = |what: &str, err: reqwest::Error| {
        anyhow::anyhow!(
            "{what}: {}",
            crate::log_text::with_causes(&err.without_url())
        )
    };
    let response: subgraph::Response<GrantData> =
        subgraph::Client::new(endpoint.clone(), api_key.cloned(), timeout)
            .map_err(|err| failed("failed to build the subgraph client", err))?
            .query(GRANT_QUERY, &serde_json::json!({ "id": id }))
            .await
            .map_err(|err| match err {
                subgraph::Error::Send(err) => failed("failed to query the role grant", err),
                subgraph::Error::Status(status) => {
                    anyhow::anyhow!("role grant request failed: HTTP {status}")
                }
                subgraph::Error::Body(err) => failed("failed to decode the role grant", err),
                subgraph::Error::TooLong { limit } => {
                    anyhow::anyhow!("the role grant is longer than the limit of {limit} bytes")
                }
                subgraph::Error::Decode(err) => anyhow::anyhow!(
                    "failed to decode the role grant: {}",
                    crate::log_text::with_causes(&err)
                ),
            })?;
    response.warn_errors_beside_data("role grant");
    let Some(data) = response.data else {
        anyhow::bail!(
            "subgraph errors reading the role grant: {:?}",
            response.errors
        );
    };
    let not_shown = || anyhow::anyhow!("the subgraph does not show the key holding the role");
    let Some(assignment) = data.role_assignment.filter(|assignment| assignment.active) else {
        return Err(not_shown());
    };
    let seconds: i64 = assignment.granted_at_timestamp.parse().map_err(|err| {
        anyhow::anyhow!(
            "unreadable grant time {:?}: {err}",
            assignment.granted_at_timestamp
        )
    })?;
    // The subgraph records 0 for an account it has never seen granted the role.
    if seconds <= 0 {
        return Err(not_shown());
    }
    Ok(OffsetDateTime::from_unix_timestamp(seconds)?)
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
    const HOUR: Duration = Duration::from_secs(3_600);
    /// Long enough for 1 read, too short to retry one that fails.
    const TEST_WAIT: Duration = Duration::from_secs(1);

    fn startup() -> OffsetDateTime {
        OffsetDateTime::from_unix_timestamp(1_765_000_000).unwrap()
    }

    fn minutes(n: i64) -> time::Duration {
        time::Duration::minutes(n)
    }

    async fn subgraph_answering(body: serde_json::Value) -> MockServer {
        let server = MockServer::start().await;
        Mock::given(method("POST"))
            .respond_with(ResponseTemplate::new(200).set_body_json(body))
            .mount(&server)
            .await;
        server
    }

    fn assignment(active: bool, granted_at: &str) -> serde_json::Value {
        serde_json::json!({
            "data": { "roleAssignment": { "active": active, "grantedAtTimestamp": granted_at } }
        })
    }

    fn granted(at: OffsetDateTime) -> serde_json::Value {
        assignment(true, &at.unix_timestamp().to_string())
    }

    async fn read_from(server: &MockServer) -> KeyWait {
        let endpoint: SecretUrl = server.uri().parse().unwrap();
        read(Some(&endpoint), None, ROLE, SIGNER, HOUR, TEST_WAIT).await
    }

    #[tokio::test]
    async fn a_key_granted_20_minutes_before_startup_waits_40_minutes() {
        //* Given
        let server = MockServer::start().await;
        Mock::given(method("POST"))
            .and(header("authorization", "Bearer test-key"))
            .and(body_string_contains(ASSIGNMENT_ID))
            .respond_with(
                ResponseTemplate::new(200).set_body_json(granted(startup() - minutes(20))),
            )
            .mount(&server)
            .await;
        let endpoint: SecretUrl = server.uri().parse().unwrap();

        //* When
        let key_wait = read(
            Some(&endpoint),
            Some(&Hidden("test-key".to_owned())),
            ROLE,
            SIGNER,
            HOUR,
            TEST_WAIT,
        )
        .await;

        //* Then
        assert_eq!(
            key_wait.remaining(startup()),
            Some(Duration::from_secs(40 * 60))
        );
        assert_eq!(key_wait.remaining(startup() + minutes(40)), None);
    }

    #[tokio::test]
    async fn a_key_granted_over_an_hour_before_startup_does_not_wait() {
        //* Given
        let server = subgraph_answering(granted(startup() - minutes(61))).await;

        //* When
        let key_wait = read_from(&server).await;

        //* Then
        assert_eq!(key_wait.remaining(startup()), None);
    }

    /// Like a read that fails: holding offers on every restart would stop them for good if the
    /// subgraph dipper reads never shows the grant.
    #[tokio::test]
    async fn a_key_the_subgraph_never_shows_with_the_role_does_not_hold_offers() {
        for body in [
            serde_json::json!({ "data": { "roleAssignment": null } }),
            assignment(
                false,
                &(startup() - minutes(90)).unix_timestamp().to_string(),
            ),
            assignment(true, "0"),
        ] {
            //* Given
            let server = subgraph_answering(body.clone()).await;

            //* When
            let key_wait = read_from(&server).await;

            //* Then
            assert_eq!(key_wait, KeyWait::NONE, "{body}");
        }
    }

    /// A grant made just before startup that the subgraph reads a moment later is still waited out.
    #[tokio::test]
    async fn a_grant_the_subgraph_shows_a_moment_after_startup_is_waited_out() {
        //* Given
        let server = MockServer::start().await;
        Mock::given(method("POST"))
            .respond_with(
                ResponseTemplate::new(200)
                    .set_body_json(serde_json::json!({ "data": { "roleAssignment": null } })),
            )
            .up_to_n_times(1)
            .mount(&server)
            .await;
        Mock::given(method("POST"))
            .respond_with(ResponseTemplate::new(200).set_body_json(granted(startup())))
            .mount(&server)
            .await;
        let endpoint: SecretUrl = server.uri().parse().unwrap();

        //* When
        let key_wait = read(
            Some(&endpoint),
            None,
            ROLE,
            SIGNER,
            HOUR,
            Duration::from_secs(5),
        )
        .await;

        //* Then
        assert_eq!(key_wait.remaining(startup()), Some(HOUR));
    }

    /// The grant is still used, but the errors sent beside it are logged, as its time may be stale.
    #[tokio::test]
    async fn errors_beside_the_grant_are_logged_and_the_grant_still_used() {
        //* Given
        let mut body = granted(startup() - minutes(20));
        body["errors"] = serde_json::json!([{ "message": "indexing error" }]);
        let server = subgraph_answering(body).await;
        let mut key_wait = KeyWait::NONE;

        //* When
        let logs = crate::test_support::logged(async {
            key_wait = read_from(&server).await;
        })
        .await;

        //* Then
        assert_eq!(
            key_wait.remaining(startup()),
            Some(Duration::from_secs(40 * 60))
        );
        let line = logs
            .lines()
            .find(|line| line.contains(r#"event="subgraph_errors_beside_data""#))
            .unwrap_or_else(|| panic!("no warning in {logs}"));
        assert!(line.contains("WARN"), "{line}");
        assert!(line.contains(r#"read="role grant""#), "{line}");
        assert!(line.contains("indexing error"), "{line}");
    }

    #[tokio::test]
    async fn a_grant_that_cannot_be_read_does_not_hold_offers() {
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
            let key_wait = read_from(server).await;

            //* Then
            assert_eq!(key_wait, KeyWait::NONE);
        }
    }

    /// A subgraph that is briefly away at startup is asked again before dipper gives up waiting.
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
            .respond_with(ResponseTemplate::new(200).set_body_json(granted(startup())))
            .mount(&server)
            .await;
        let endpoint: SecretUrl = server.uri().parse().unwrap();

        //* When
        let key_wait = read(
            Some(&endpoint),
            None,
            ROLE,
            SIGNER,
            HOUR,
            Duration::from_secs(5),
        )
        .await;

        //* Then
        assert_eq!(key_wait.remaining(startup()), Some(HOUR));
    }

    /// The error 1 read of the grant gives when the subgraph answers with `answer`.
    async fn error_reading(answer: ResponseTemplate) -> String {
        let server = MockServer::start().await;
        Mock::given(method("POST"))
            .respond_with(answer)
            .mount(&server)
            .await;
        let endpoint: SecretUrl = server.uri().parse().unwrap();
        fetch_grant(&endpoint, None, ROLE, SIGNER, TEST_WAIT)
            .await
            .expect_err("the read fails")
            .to_string()
    }

    #[tokio::test]
    async fn each_failed_read_says_what_failed() {
        //* Given
        let failing = ResponseTemplate::new(500);
        let errors = ResponseTemplate::new(200).set_body_json(serde_json::json!({
            "errors": [{ "message": "indexing error" }]
        }));
        let unreadable = ResponseTemplate::new(200).set_body_string("not json");
        let unreachable = crate::test_support::refused_url_with_key("secret-key");

        //* When
        let unreachable = fetch_grant(&unreachable.into(), None, ROLE, SIGNER, TEST_WAIT)
            .await
            .expect_err("the read fails")
            .to_string();

        //* Then
        assert_eq!(
            error_reading(failing).await,
            "role grant request failed: HTTP 500 Internal Server Error"
        );
        assert_eq!(
            error_reading(errors).await,
            r#"subgraph errors reading the role grant: Some([Object {"message": String("indexing error")}])"#
        );
        let unreadable = error_reading(unreadable).await;
        assert!(
            unreadable.starts_with("failed to decode the role grant: error decoding response body"),
            "{unreadable}"
        );
        assert!(
            unreachable.starts_with("failed to query the role grant: error sending request"),
            "{unreachable}"
        );
        assert!(!unreachable.contains("secret-key"), "{unreachable}");
    }

    #[tokio::test]
    async fn with_no_subgraph_offers_are_not_held() {
        //* When
        let key_wait = read(None, None, ROLE, SIGNER, HOUR, TEST_WAIT).await;

        //* Then
        assert_eq!(key_wait, KeyWait::NONE);
    }

    #[tokio::test]
    async fn a_wait_set_to_0_does_not_ask_the_subgraph() {
        //* Given
        let server = MockServer::start().await;
        Mock::given(method("POST"))
            .respond_with(ResponseTemplate::new(200).set_body_json(granted(startup())))
            .expect(0)
            .mount(&server)
            .await;
        let endpoint: SecretUrl = server.uri().parse().unwrap();

        //* When
        let key_wait = read(
            Some(&endpoint),
            None,
            ROLE,
            SIGNER,
            Duration::ZERO,
            TEST_WAIT,
        )
        .await;

        //* Then
        assert_eq!(key_wait, KeyWait::NONE);
    }
}
