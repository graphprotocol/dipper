//! Reads of a subgraph over GraphQL. Every read goes through [`Client`], which sends the API key as
//! a bearer token and leaves the endpoint, whose URL can hold a key, out of every error.

use std::time::Duration;

use dipper_core::{
    config::Hidden,
    http_body::{ReplyError, read_body},
};
use serde::{Deserialize, de::DeserializeOwned};

use crate::{config::SecretUrl, log_text::with_causes};

/// A subgraph's endpoint, the API key it is sent, if any, and the HTTP client that sends each
/// query.
#[derive(Clone)]
pub struct Client {
    http: reqwest::Client,
    endpoint: SecretUrl,
    api_key: Option<Hidden<String>>,
    limits: Limits,
}

/// How much a subgraph may send, so that a faulty one can't use up dipper's memory or keep a read
/// going for ever. All are far above what a real read needs.
#[derive(Clone, Copy)]
struct Limits {
    /// The most bytes 1 answer may hold. Parsed, it can take 16 times as much memory.
    answer_bytes: usize,
    /// The most pages 1 read may ask for.
    pages: usize,
    /// The most bytes the pages of 1 read may hold together, as their entities are kept. Parsed, a
    /// URL can take 4 times as much memory, and a refresh holds the last list beside the new.
    read_bytes: usize,
    /// The longest 1 read of every page may take.
    read: Duration,
}

const LIMITS: Limits = Limits {
    answer_bytes: 8 * 1024 * 1024,
    pages: 1_000,
    read_bytes: 32 * 1024 * 1024,
    read: Duration::from_secs(10 * 60),
};

/// A GraphQL answer: the data asked for, and the errors the subgraph reported beside or instead
/// of it.
#[derive(Debug, Deserialize)]
pub struct Response<T, E = Vec<serde_json::Value>> {
    pub data: Option<T>,
    pub errors: Option<E>,
}

/// Why a query got no answer to read. None of them holds the endpoint's URL.
#[derive(Debug)]
pub enum Error {
    /// The request got no answer, such as on a refused connection or one that took too long.
    Send(reqwest::Error),
    /// The subgraph answered with a status other than success.
    Status(reqwest::StatusCode),
    /// The answer's body stopped before its end, such as when it took too long to arrive.
    Body(reqwest::Error),
    /// The answer is longer than any real one, so it was not read.
    TooLong { limit: usize },
    /// The answer came in whole but is not a GraphQL answer of the shape asked for.
    Decode(DecodeError),
}

/// An answer that is not a GraphQL answer of the shape asked for, named as the HTTP client names
/// one, so that its text reads as it did when the client decoded answers.
#[derive(Debug, thiserror::Error)]
#[error("error decoding response body")]
pub struct DecodeError(#[source] serde_json::Error);

impl Error {
    /// This error as a failed read of `what`, such as "indexers page".
    fn reading(self, what: &str) -> anyhow::Error {
        match self {
            Self::Send(err) => anyhow::anyhow!("failed to query {what}: {}", with_causes(&err)),
            Self::Status(status) => anyhow::anyhow!("{what} request failed: HTTP {status}"),
            Self::Body(err) => anyhow::anyhow!("failed to decode {what}: {}", with_causes(&err)),
            Self::TooLong { limit } => {
                anyhow::anyhow!("{what} is longer than the limit of {limit} bytes")
            }
            Self::Decode(err) => anyhow::anyhow!("failed to decode {what}: {}", with_causes(&err)),
        }
    }
}

/// Errors the subgraph sent with a page's data. The data is still used, so they are only logged,
/// once per read.
fn warn_errors_beside_data(what: &str, errors: &[serde_json::Value]) {
    let errors = serde_json::to_string(errors).unwrap_or_else(|err| err.to_string());
    tracing::warn!(
        event = "subgraph_errors_beside_data",
        read = what,
        errors = %crate::log_text::untrusted(&errors),
        "the subgraph sent errors beside the data; using the data"
    );
}

impl<T> Response<T> {
    /// Log the errors the subgraph sent beside the data, when it sent both, for a read of `what`
    /// that still uses the data. Says whether it logged them.
    pub fn warn_errors_beside_data(&self, what: &str) -> bool {
        let Some(errors) = self.errors.as_deref().filter(|errors| !errors.is_empty()) else {
            return false;
        };
        if self.data.is_none() {
            return false;
        }
        warn_errors_beside_data(what, errors);
        true
    }
}

/// A query that lists entities in order of their `id`, `page_size` at a time, each page starting
/// after the `id` its variables name.
pub struct Pages<'a> {
    /// What a page holds, as its errors name it, such as "indexers page".
    pub what: &'a str,
    pub query: &'a str,
    /// The variables that ask for the page after an `id`.
    pub variables: fn(&str) -> serde_json::Value,
    /// An `id` below every real one, so that the first page starts at the first entity.
    pub first_id: &'a str,
    /// How many entities the query asks for at a time. A shorter page is the last, as is an empty
    /// one, whatever the size.
    pub page_size: usize,
}

/// An entity read page by page: the next page starts after its `id`.
pub trait Entity {
    fn id(&self) -> &str;
}

/// The GraphQL answer in `body`.
fn decode<T, E>(body: &[u8]) -> Result<Response<T, E>, Error>
where
    T: DeserializeOwned,
    E: DeserializeOwned,
{
    serde_json::from_slice(body).map_err(|err| Error::Decode(DecodeError(err)))
}

impl Client {
    /// A client for the subgraph at `endpoint`, sending `api_key` with each query when there is
    /// one, and giving each query up to `timeout`. Fails when the HTTP client can't be built.
    pub fn new(
        endpoint: SecretUrl,
        api_key: Option<Hidden<String>>,
        timeout: Duration,
    ) -> Result<Self, reqwest::Error> {
        Self::from_builder(
            reqwest::Client::builder().timeout(timeout),
            endpoint,
            api_key,
        )
    }

    /// [`Client::new`], sending each query with the HTTP client `http` builds.
    fn from_builder(
        http: reqwest::ClientBuilder,
        endpoint: SecretUrl,
        api_key: Option<Hidden<String>>,
    ) -> Result<Self, reqwest::Error> {
        Ok(Self {
            http: http.build()?,
            endpoint,
            api_key,
            limits: LIMITS,
        })
    }

    /// The subgraph's endpoint.
    pub fn endpoint(&self) -> &SecretUrl {
        &self.endpoint
    }

    /// Send `query` with `variables`, and read the answer whatever errors it reports.
    pub async fn query<T, E>(
        &self,
        query: &str,
        variables: &serde_json::Value,
    ) -> Result<Response<T, E>, Error>
    where
        T: DeserializeOwned,
        E: DeserializeOwned,
    {
        decode(&self.fetch(query, variables).await?)
    }

    /// Send `query` with `variables`, and read the body of the answer.
    async fn fetch(&self, query: &str, variables: &serde_json::Value) -> Result<Vec<u8>, Error> {
        let body = serde_json::json!({ "query": query, "variables": variables });
        let mut request = self.http.post(self.endpoint.expose().as_str()).json(&body);
        if let Some(key) = &self.api_key {
            request = request.bearer_auth(key.as_ref());
        }
        // The HTTP client names the URL in its errors, and a gateway URL can hold the key.
        let response = request
            .send()
            .await
            .map_err(|err| Error::Send(err.without_url()))?;
        let status = response.status();
        if !status.is_success() {
            return Err(Error::Status(status));
        }
        // Read apart from decoding, so that a body that stops early is told from one that is wrong.
        read_body(response, self.limits.answer_bytes)
            .await
            .map_err(|err| match err {
                ReplyError::TooLong { limit } => Error::TooLong { limit },
                ReplyError::Http(err) => Error::Body(err.without_url()),
            })
    }

    /// Read every page of `pages`, giving each entity to `take` as its page arrives. `entities`
    /// takes a page's entities out of its answer, or fails. A page that fails, does not move on or
    /// passes the [`Limits`] ends the read with an error, after `take` has had the ones before it.
    pub async fn query_pages<T, R>(
        &self,
        pages: &Pages<'_>,
        entities: impl Fn(Response<T>) -> anyhow::Result<Vec<R>>,
        take: impl FnMut(R),
    ) -> anyhow::Result<()>
    where
        T: DeserializeOwned,
        R: Entity,
    {
        let limit = self.limits.read;
        tokio::time::timeout(limit, self.read_pages(pages, entities, take))
            .await
            .unwrap_or_else(|_| {
                let what = pages.what;
                Err(anyhow::anyhow!("reading every {what} took over {limit:?}"))
            })
    }

    /// [`Client::query_pages`], without its time limit.
    async fn read_pages<T, R>(
        &self,
        pages: &Pages<'_>,
        entities: impl Fn(Response<T>) -> anyhow::Result<Vec<R>>,
        mut take: impl FnMut(R),
    ) -> anyhow::Result<()>
    where
        T: DeserializeOwned,
        R: Entity,
    {
        let what = pages.what;
        let mut last_id = pages.first_id.to_owned();
        let mut warned = false;
        let mut read_bytes = 0;
        for _ in 0..self.limits.pages {
            let body = self
                .fetch(pages.query, &(pages.variables)(&last_id))
                .await
                .map_err(|err| err.reading(what))?;
            read_bytes += body.len();
            if read_bytes > self.limits.read_bytes {
                let limit = self.limits.read_bytes;
                anyhow::bail!("every {what} together is longer than the limit of {limit} bytes");
            }
            let response: Response<T> = decode(&body).map_err(|err| err.reading(what))?;
            if !warned {
                warned = response.warn_errors_beside_data(what);
            }
            let page = entities(response)?;
            let (count, asked) = (page.len(), pages.page_size);
            if count > asked {
                anyhow::bail!("{what} holds {count} entities, more than the {asked} asked for");
            }
            let after = last_id.clone();
            for entity in page {
                // Set before `take`, so an entity it can't use still moves the next page on.
                last_id = entity.id().to_owned();
                take(entity);
            }
            if count == 0 || count < asked {
                return Ok(());
            }
            if last_id == after {
                anyhow::bail!("a full {what} ended at the id it was to start after");
            }
        }
        anyhow::bail!("no {what} of the first {} was the last", self.limits.pages)
    }
}

#[cfg(test)]
mod tests {
    use serde_json::json;
    use url::Url;
    use wiremock::{
        Mock, MockServer, ResponseTemplate,
        matchers::{body_json, body_partial_json, header, method},
    };

    use super::*;

    #[derive(Debug, Deserialize)]
    struct Row {
        id: String,
    }

    impl Entity for Row {
        fn id(&self) -> &str {
            &self.id
        }
    }

    #[derive(Debug, Deserialize)]
    struct Rows {
        rows: Vec<Row>,
    }

    fn client_at(endpoint: Url, api_key: Option<&str>) -> Client {
        let api_key = api_key.map(|key| Hidden(key.to_owned()));
        Client::new(endpoint.into(), api_key, Duration::from_secs(5)).unwrap()
    }

    fn client_for(server: &MockServer, api_key: Option<&str>) -> Client {
        client_at(server.uri().parse().unwrap(), api_key)
    }

    fn rows(ids: &[&str]) -> ResponseTemplate {
        let rows: Vec<_> = ids.iter().map(|id| json!({ "id": id })).collect();
        ResponseTemplate::new(200).set_body_json(json!({ "data": { "rows": rows } }))
    }

    /// Startup stops on this error, so it must not be swallowed into a client with no timeout.
    #[test]
    fn a_client_that_cannot_be_built_is_an_error_that_says_why() {
        //* Given
        // A header can't hold a line break, so the HTTP client can't be built.
        let http = reqwest::Client::builder().user_agent("dipper\n");

        //* When
        let built = Client::from_builder(http, "http://localhost/".parse().unwrap(), None);

        //* Then
        let Err(err) = built else {
            panic!("a client was built");
        };
        assert_eq!(
            with_causes(&err),
            "builder error: failed to parse header value"
        );
    }

    #[tokio::test]
    async fn a_query_sends_its_variables_and_key_and_reads_both_data_and_errors() {
        //* Given
        let server = MockServer::start().await;
        Mock::given(method("POST"))
            .and(header("authorization", "Bearer test-key"))
            .and(body_json(
                json!({ "query": "{ rows }", "variables": { "a": 1 } }),
            ))
            .respond_with(ResponseTemplate::new(200).set_body_json(json!({
                "data": { "rows": [{ "id": "x" }] },
                "errors": [{ "message": "indexing error" }]
            })))
            .expect(1)
            .mount(&server)
            .await;

        //* When
        let response: Response<Rows> = client_for(&server, Some("test-key"))
            .query("{ rows }", &json!({ "a": 1 }))
            .await
            .unwrap();

        //* Then
        assert_eq!(response.data.unwrap().rows[0].id, "x");
        assert_eq!(
            response.errors,
            Some(vec![json!({ "message": "indexing error" })])
        );
    }

    #[tokio::test]
    async fn a_query_with_no_key_sends_no_authorization() {
        //* Given
        let server = MockServer::start().await;
        Mock::given(method("POST"))
            .respond_with(rows(&[]))
            .expect(1)
            .mount(&server)
            .await;

        //* When
        let response: Response<Rows> = client_for(&server, None)
            .query("{ rows }", &json!({}))
            .await
            .unwrap();

        //* Then
        assert!(response.errors.is_none());
        let received = server.received_requests().await.unwrap();
        assert!(!received[0].headers.contains_key("authorization"));
    }

    #[tokio::test]
    async fn a_failed_query_says_why_and_leaves_the_url_out() {
        //* Given
        let refusing = MockServer::start().await;
        Mock::given(method("POST"))
            .respond_with(ResponseTemplate::new(503))
            .mount(&refusing)
            .await;
        let unreadable = MockServer::start().await;
        Mock::given(method("POST"))
            .respond_with(ResponseTemplate::new(200).set_body_string("not json"))
            .mount(&unreadable)
            .await;
        let unreachable = client_at(
            crate::test_support::refused_url_with_key("secret-key"),
            None,
        );
        let query = |client: Client| async move {
            client
                .query::<Rows, Vec<serde_json::Value>>("{ rows }", &json!({}))
                .await
                .expect_err("the query fails")
        };

        //* When
        let refused = query(client_for(&refusing, None)).await;
        let unreadable = query(client_for(&unreadable, None)).await;
        let unreachable = query(unreachable).await;

        //* Then
        assert!(
            matches!(refused, Error::Status(status) if status.as_u16() == 503),
            "{refused:?}"
        );
        assert!(
            matches!(&unreadable, Error::Decode(err)
                if with_causes(err).starts_with("error decoding response body: ")),
            "{unreadable:?}"
        );
        assert!(
            matches!(&unreachable, Error::Send(err) if err.url().is_none()),
            "{unreachable:?}"
        );
        assert!(!format!("{unreachable:?}").contains("secret-key"));
    }

    #[tokio::test]
    async fn a_body_that_stops_early_is_told_from_one_that_is_wrong() {
        //* Given
        let endpoint = crate::test_support::body_cut_short_url().await;

        //* When
        let err = client_at(endpoint, None)
            .query::<Rows, Vec<serde_json::Value>>("{ rows }", &json!({}))
            .await
            .expect_err("the query fails");

        //* Then
        assert!(
            matches!(&err, Error::Body(err) if err.url().is_none()),
            "{err:?}"
        );
        assert_eq!(
            err.reading("rows page")
                .to_string()
                .split(": ")
                .take(2)
                .collect::<Vec<_>>(),
            ["failed to decode rows page", "error decoding response body"]
        );
    }

    /// Pages of up to 2 rows, read after the id given as `after`.
    fn pages(what: &str) -> Pages<'_> {
        Pages {
            what,
            query: "{ rows }",
            variables: |last_id| json!({ "after": last_id }),
            first_id: "",
            page_size: 2,
        }
    }

    /// Answer the query for the page after `after` with `answer`, exactly once.
    async fn page_after(server: &MockServer, after: &str, answer: ResponseTemplate) {
        Mock::given(method("POST"))
            .and(body_partial_json(
                json!({ "variables": { "after": after } }),
            ))
            .respond_with(answer)
            .expect(1)
            .mount(server)
            .await;
    }

    #[tokio::test]
    async fn pages_are_read_each_after_the_last_id_until_a_short_one() {
        //* Given
        let server = MockServer::start().await;
        page_after(&server, "", rows(&["a", "b"])).await;
        page_after(&server, "b", rows(&["c", "d"])).await;
        page_after(&server, "d", rows(&["e"])).await;
        let mut taken = Vec::new();

        //* When
        client_for(&server, None)
            .query_pages(
                &pages("rows page"),
                |response: Response<Rows>| Ok(response.data.unwrap().rows),
                |row| taken.push(row.id),
            )
            .await
            .unwrap();

        //* Then
        assert_eq!(taken, ["a", "b", "c", "d", "e"]);
    }

    #[tokio::test]
    async fn errors_beside_a_page_are_logged_and_its_entities_still_taken() {
        //* Given
        let server = MockServer::start().await;
        page_after(
            &server,
            "",
            ResponseTemplate::new(200).set_body_json(json!({
                "data": { "rows": [{ "id": "a" }] },
                "errors": [{ "message": "indexing error" }]
            })),
        )
        .await;
        let mut taken = Vec::new();

        //* When
        let logs = crate::test_support::logged(async {
            client_for(&server, None)
                .query_pages(
                    &pages("rows page"),
                    |response: Response<Rows>| Ok(response.data.unwrap().rows),
                    |row| taken.push(row.id),
                )
                .await
                .unwrap();
        })
        .await;

        //* Then
        assert_eq!(taken, ["a"]);
        let line = logs
            .lines()
            .find(|line| line.contains(r#"event="subgraph_errors_beside_data""#))
            .unwrap_or_else(|| panic!("no warning in {logs}"));
        assert!(line.contains("WARN"), "{line}");
        assert!(line.contains(r#"read="rows page""#), "{line}");
        assert!(line.contains("indexing error"), "{line}");
    }

    #[tokio::test]
    async fn errors_beside_every_page_are_logged_once_per_read() {
        //* Given
        let server = MockServer::start().await;
        let with_errors = |ids: &[&str]| {
            let rows: Vec<_> = ids.iter().map(|id| json!({ "id": id })).collect();
            ResponseTemplate::new(200).set_body_json(json!({
                "data": { "rows": rows },
                "errors": [{ "message": "indexing error" }]
            }))
        };
        page_after(&server, "", with_errors(&["a", "b"])).await;
        page_after(&server, "b", with_errors(&["c"])).await;

        //* When
        let logs = crate::test_support::logged(async {
            client_for(&server, None)
                .query_pages(
                    &pages("rows page"),
                    |response: Response<Rows>| Ok(response.data.unwrap().rows),
                    |_| {},
                )
                .await
                .unwrap();
        })
        .await;

        //* Then
        let warnings = logs
            .lines()
            .filter(|line| line.contains(r#"event="subgraph_errors_beside_data""#))
            .count();
        assert_eq!(warnings, 1, "{logs}");
    }

    #[tokio::test]
    async fn an_empty_page_ends_the_read_even_with_a_page_size_of_0() {
        //* Given
        let server = MockServer::start().await;
        page_after(&server, "", rows(&[])).await;
        let pages = Pages {
            page_size: 0,
            ..pages("rows page")
        };

        //* When
        let client = client_for(&server, None);
        let read = client.query_pages(
            &pages,
            |response: Response<Rows>| Ok(response.data.unwrap().rows),
            |_| {},
        );

        //* Then
        tokio::time::timeout(std::time::Duration::from_secs(5), read)
            .await
            .expect("the read ends")
            .unwrap();
    }

    /// Why reading every page from `client` failed.
    async fn failed_read(client: Client) -> String {
        let pages = pages("rows page");
        let read = client.query_pages(
            &pages,
            |response: Response<Rows>| Ok(response.data.unwrap().rows),
            |_| {},
        );
        tokio::time::timeout(Duration::from_secs(5), read)
            .await
            .expect("the read ends")
            .expect_err("the read fails")
            .to_string()
    }

    /// Such as a server that ignores the id to start after, and so answers every page alike.
    #[tokio::test]
    async fn a_page_that_does_not_move_on_ends_the_read() {
        let server = MockServer::start().await;
        Mock::given(method("POST"))
            .respond_with(rows(&["a", "b"]))
            .expect(2)
            .mount(&server)
            .await;

        assert_eq!(
            failed_read(client_for(&server, None)).await,
            "a full rows page ended at the id it was to start after"
        );
    }

    #[tokio::test]
    async fn a_read_past_the_limits_fails() {
        //* Given a server whose pages never end
        let server = MockServer::start().await;
        let next = std::sync::atomic::AtomicUsize::new(0);
        Mock::given(method("POST"))
            .respond_with(move |_: &wiremock::Request| {
                let id = next.fetch_add(2, std::sync::atomic::Ordering::Relaxed);
                rows(&[&id.to_string(), &(id + 1).to_string()])
            })
            .mount(&server)
            .await;
        let client = |limits| Client {
            limits,
            ..client_for(&server, None)
        };

        //* When
        let too_many = failed_read(client(Limits { pages: 3, ..LIMITS })).await;
        let asked = server.received_requests().await.unwrap().len();
        let too_slow = failed_read(client(Limits {
            pages: usize::MAX,
            read: Duration::from_millis(100),
            ..LIMITS
        }))
        .await;
        let too_long = failed_read(client(Limits {
            answer_bytes: 10,
            ..LIMITS
        }))
        .await;
        let too_much = failed_read(client(Limits {
            read_bytes: 200,
            ..LIMITS
        }))
        .await;

        //* Then
        assert_eq!(too_many, "no rows page of the first 3 was the last");
        assert_eq!(asked, 3);
        assert_eq!(too_slow, "reading every rows page took over 100ms");
        assert_eq!(too_long, "rows page is longer than the limit of 10 bytes");
        assert_eq!(
            too_much,
            "every rows page together is longer than the limit of 200 bytes"
        );
    }

    #[tokio::test]
    async fn a_page_larger_than_asked_for_ends_the_read() {
        let server = MockServer::start().await;
        page_after(&server, "", rows(&["a", "b", "c"])).await;

        assert_eq!(
            failed_read(client_for(&server, None)).await,
            "rows page holds 3 entities, more than the 2 asked for"
        );
    }

    #[tokio::test]
    async fn a_page_that_fails_fails_the_read_and_says_which_read() {
        //* Given
        let refusing = MockServer::start().await;
        page_after(&refusing, "", rows(&["a", "b"])).await;
        page_after(&refusing, "b", ResponseTemplate::new(429)).await;
        let empty = MockServer::start().await;
        page_after(
            &empty,
            "",
            ResponseTemplate::new(200).set_body_json(json!({})),
        )
        .await;
        let read = |server: &MockServer| {
            let client = client_for(server, None);
            async move {
                client
                    .query_pages(
                        &pages("rows page"),
                        |response: Response<Rows>| match response.data {
                            Some(data) => Ok(data.rows),
                            None => anyhow::bail!("no rows"),
                        },
                        |_| {},
                    )
                    .await
                    .expect_err("the read fails")
                    .to_string()
            }
        };

        //* When
        let refused = read(&refusing).await;
        let empty = read(&empty).await;

        //* Then
        assert_eq!(
            refused,
            "rows page request failed: HTTP 429 Too Many Requests"
        );
        assert_eq!(empty, "no rows");
    }

    #[test]
    fn each_failed_read_names_what_it_read() {
        assert_eq!(
            Error::Status(reqwest::StatusCode::BAD_GATEWAY)
                .reading("rows page")
                .to_string(),
            "rows page request failed: HTTP 502 Bad Gateway"
        );
    }
}
