//! Worker liveness watermarks and a minimal HTTP health endpoint. Exit-based supervision catches
//! a worker that exits, not one that is wedged (alive but making no progress). Each worker loop
//! ticks its own watermark per iteration; the server reports 503 once any watermark goes stale.

use std::{
    net::SocketAddr,
    pin::pin,
    sync::{
        Arc, LazyLock, Mutex,
        atomic::{AtomicI64, Ordering},
    },
    time::{Duration, Instant},
};

use axum::{
    Router, body::Bytes, extract::State, http::StatusCode, response::IntoResponse, routing::get,
};
use hyper_util::service::TowerToHyperService;
use tokio::{net::TcpListener, sync::mpsc};

use crate::{connections, stop_handle::StopHandle};

/// Default staleness threshold, twice the [`crate::worker::service::PROCESS_JOB_TIMEOUT`]
/// that bounds a single job, so a legitimately slow job never trips the probe.
pub const DEFAULT_HEALTH_THRESHOLD: Duration =
    Duration::from_secs(2 * crate::worker::service::PROCESS_JOB_TIMEOUT.as_secs());

/// Reference point for every watermark, fixed the first time liveness is touched. Watermarks are
/// seconds since this instant rather than wall-clock stamps, so an NTP step cannot make a healthy
/// worker look stale (or a wedged one look live) and hand the orchestrator a bogus verdict.
static PROCESS_START: LazyLock<Instant> = LazyLock::new(Instant::now);

/// Shared worker liveness: one progress watermark per worker loop, registered via
/// [`Liveness::register`] and ticked through the returned [`ProgressTicker`]. Health reflects the
/// oldest watermark, so one wedged loop trips the probe even while its siblings keep working.
#[derive(Clone)]
pub struct Liveness {
    // The std mutex is only locked to push a slot at registration and to read the slots on a
    // probe, never held across an await.
    slots: Arc<Mutex<Vec<Arc<AtomicI64>>>>,
}

/// A single worker loop's progress watermark. The loop calls
/// [`ProgressTicker::record_progress`] once per iteration.
pub struct ProgressTicker {
    slot: Arc<AtomicI64>,
}

impl ProgressTicker {
    /// Records that this loop just made progress.
    pub fn record_progress(&self) {
        self.slot.store(elapsed_secs(), Ordering::Relaxed);
    }
}

/// Seconds elapsed since [`PROCESS_START`]. Monotonic, so it never jumps with the system clock.
#[expect(
    clippy::cast_possible_wrap,
    reason = "predates this lint; fix when next touched"
)]
fn elapsed_secs() -> i64 {
    PROCESS_START.elapsed().as_secs() as i64
}

impl Liveness {
    /// Creates an empty tracker with no loops registered yet.
    pub fn new() -> Self {
        Self {
            slots: Arc::new(Mutex::new(Vec::new())),
        }
    }

    /// Registers a worker loop and returns its ticker, seeded to now so a
    /// freshly spawned loop is considered live (startup grace).
    #[expect(
        clippy::expect_used,
        reason = "predates this lint; fix when next touched"
    )]
    pub fn register(&self) -> ProgressTicker {
        let slot = Arc::new(AtomicI64::new(elapsed_secs()));
        self.slots
            .lock()
            .expect("liveness mutex poisoned")
            .push(slot.clone());
        ProgressTicker { slot }
    }

    /// Whether every registered loop made progress within `threshold` of `now_elapsed_secs`, where
    /// both are seconds since [`PROCESS_START`]. A single stale loop makes the whole worker
    /// unhealthy. Pure in its inputs so it is unit testable without waiting on real time.
    #[expect(
        clippy::cast_possible_wrap,
        clippy::expect_used,
        reason = "predates this lint; fix when next touched"
    )]
    fn is_healthy_at(&self, now_elapsed_secs: i64, threshold: Duration) -> bool {
        let slots = self.slots.lock().expect("liveness mutex poisoned");
        // With no loops registered yet (startup) there is nothing stale to report.
        slots.iter().all(|slot| {
            let age = now_elapsed_secs.saturating_sub(slot.load(Ordering::Relaxed));
            age <= threshold.as_secs() as i64
        })
    }

    /// [`Liveness::is_healthy_at`] against the current elapsed time.
    pub fn is_healthy(&self, threshold: Duration) -> bool {
        self.is_healthy_at(elapsed_secs(), threshold)
    }
}

impl Default for Liveness {
    fn default() -> Self {
        Self::new()
    }
}

/// Binds the health server and returns a stop handle plus its run future. The listener is bound
/// eagerly so a bind failure surfaces at startup, and so callers and tests can read the address.
pub async fn new(
    addr: SocketAddr,
    liveness: Liveness,
    threshold: Duration,
    metrics: Option<metrics_exporter_prometheus::PrometheusHandle>,
) -> anyhow::Result<(
    StopHandle,
    SocketAddr,
    impl std::future::Future<Output = anyhow::Result<()>>,
)> {
    let listener = TcpListener::bind(addr).await?;
    let local_addr = listener.local_addr()?;
    let (stop_handle, rx_stop) = StopHandle::new();
    let fut = serve(listener, liveness, threshold, metrics, rx_stop);
    Ok((stop_handle, local_addr, fut))
}

/// State shared with the handlers.
#[derive(Clone)]
struct HealthState {
    liveness: Liveness,
    threshold: Duration,
    metrics: Option<Arc<MetricsPage>>,
}

/// How long a rendered metrics page is served again before the next render.
const METRICS_PAGE_LASTS: Duration = Duration::from_secs(1);

/// The metrics page, rendered at most once per [`METRICS_PAGE_LASTS`]: a render takes CPU time the
/// workers need, and anyone who can reach the port can ask for the page over and over.
struct MetricsPage {
    handle: metrics_exporter_prometheus::PrometheusHandle,
    /// The page last rendered, and when.
    last: Mutex<Option<(tokio::time::Instant, Bytes)>>,
}

impl MetricsPage {
    fn new(handle: metrics_exporter_prometheus::PrometheusHandle) -> Self {
        Self {
            handle,
            last: Mutex::new(None),
        }
    }

    /// The page as it is now, or as it was up to [`METRICS_PAGE_LASTS`] ago.
    fn read(&self) -> Bytes {
        // A poisoned lock only means a render panicked; the page is rebuilt from the recorder.
        let mut last = self.last.lock().unwrap_or_else(|err| err.into_inner());
        match &*last {
            Some((rendered, page)) if rendered.elapsed() < METRICS_PAGE_LASTS => page.clone(),
            _ => {
                let page = Bytes::from(self.handle.render());
                *last = Some((tokio::time::Instant::now(), page.clone()));
                page
            }
        }
    }
}

/// `GET /health`: 200 while the worker watermark is fresh, 503 once it has gone
/// stale (the worker is wedged and the orchestrator should restart it).
async fn health(State(state): State<HealthState>) -> impl IntoResponse {
    if state.liveness.is_healthy(state.threshold) {
        (StatusCode::OK, "ok")
    } else {
        (StatusCode::SERVICE_UNAVAILABLE, "worker stalled")
    }
}

/// `GET /metrics`: the Prometheus metrics in the text exposition format, or 404 when the server
/// was built without them.
async fn metrics(State(state): State<HealthState>) -> impl IntoResponse {
    match &state.metrics {
        Some(page) => (
            StatusCode::OK,
            [(
                axum::http::header::CONTENT_TYPE,
                "text/plain; version=0.0.4; charset=utf-8",
            )],
            page.read(),
        )
            .into_response(),
        None => StatusCode::NOT_FOUND.into_response(),
    }
}

/// Serves health requests until `stop_rx` fires. [`connections::serve`] keeps silent connections
/// from piling up.
async fn serve(
    listener: TcpListener,
    liveness: Liveness,
    threshold: Duration,
    metrics_handle: Option<metrics_exporter_prometheus::PrometheusHandle>,
    mut stop_rx: mpsc::Receiver<()>,
) -> anyhow::Result<()> {
    tracing::info!(addr = %listener.local_addr()?, "health server listening");
    let app = Router::new()
        .route("/health", get(health))
        .route("/metrics", get(metrics))
        .with_state(HealthState {
            liveness,
            threshold,
            metrics: metrics_handle.map(|handle| Arc::new(MetricsPage::new(handle))),
        });
    let http = connections::http1();
    let service = TowerToHyperService::new(app);
    connections::serve(
        "health",
        listener,
        |io| http.serve_connection(io, service.clone()).into_owned(),
        pin!(async move {
            let _ = stop_rx.recv().await;
        }),
    )
    .await;
    Ok(())
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use tokio::{
        io::{AsyncReadExt, AsyncWriteExt},
        net::TcpStream,
    };

    use super::*;

    #[test]
    fn default_threshold_exceeds_the_job_timeout() {
        // A job timeout at or above the threshold means a job running to its bound looks wedged,
        // so k8s restarts a healthy pod. The threshold is derived from the timeout, so this
        // guards a future edit that sets it by hand.
        assert!(
            DEFAULT_HEALTH_THRESHOLD > crate::worker::service::PROCESS_JOB_TIMEOUT,
            "the health threshold must leave room for one full-length job"
        );
    }

    #[test]
    fn no_loops_registered_is_healthy() {
        // Before any loop registers (startup), there is nothing stale to report.
        let liveness = Liveness::new();
        let now = elapsed_secs() + 10_000;
        assert!(liveness.is_healthy_at(now, Duration::from_secs(600)));
    }

    #[test]
    fn fresh_watermark_is_healthy() {
        let liveness = Liveness::new();
        let _ticker = liveness.register();
        let now = elapsed_secs();
        assert!(liveness.is_healthy_at(now, Duration::from_secs(600)));
    }

    #[test]
    fn stale_watermark_is_unhealthy() {
        let liveness = Liveness::new();
        let _ticker = liveness.register();
        // Pretend "now" is well past the threshold since the watermark was set.
        let now = elapsed_secs() + 10_000;
        assert!(
            !liveness.is_healthy_at(now, Duration::from_secs(600)),
            "a watermark older than the threshold must report unhealthy"
        );
    }

    #[test]
    fn record_progress_refreshes_a_stale_watermark() {
        // Exercises the call the worker loop actually makes, rather than writing the slot by hand.
        let liveness = Liveness::new();
        let ticker = liveness.register();
        let threshold = Duration::from_secs(600);
        ticker
            .slot
            .store(elapsed_secs() - 10_000, Ordering::Relaxed);
        assert!(
            !liveness.is_healthy_at(elapsed_secs(), threshold),
            "a watermark 10000s old must report unhealthy before the tick"
        );

        ticker.record_progress();
        assert!(
            liveness.is_healthy_at(elapsed_secs(), threshold),
            "record_progress must advance the watermark back to now"
        );
    }

    #[test]
    fn one_stale_loop_among_fresh_is_unhealthy() {
        // The headline case: one loop wedges while the others keep ticking. The
        // stale loop must trip the probe even though its siblings are fresh.
        let liveness = Liveness::new();
        let fresh_a = liveness.register();
        let _stale = liveness.register();
        let fresh_b = liveness.register();

        // Move the two fresh loops' watermarks forward to `now`; the stale one
        // is left seeded at registration time.
        let now = elapsed_secs() + 10_000;
        fresh_a.slot.store(now, Ordering::Relaxed);
        fresh_b.slot.store(now, Ordering::Relaxed);

        assert!(
            !liveness.is_healthy_at(now, Duration::from_secs(600)),
            "a single stale loop must make the whole worker unhealthy"
        );
    }

    #[test]
    fn boundary_is_inclusive_healthy() {
        let liveness = Liveness::new();
        let _ticker = liveness.register();
        let base = elapsed_secs();
        // Exactly at the threshold is still healthy; one second past is not.
        assert!(liveness.is_healthy_at(base + 600, Duration::from_secs(600)));
        assert!(!liveness.is_healthy_at(base + 601, Duration::from_secs(600)));
    }

    /// Reads an HTTP response's status line from a fresh connection to the
    /// server.
    async fn probe(addr: SocketAddr) -> String {
        let response = get(addr, "/health").await;
        response.lines().next().unwrap_or_default().to_string()
    }

    /// The whole HTTP response to a GET of `path`.
    async fn get(addr: SocketAddr, path: &str) -> String {
        let mut stream = TcpStream::connect(addr).await.unwrap();
        // `Connection: close` so the server closes the socket after responding
        // and `read_to_end` returns rather than blocking on HTTP/1.1 keep-alive.
        stream
            .write_all(
                format!("GET {path} HTTP/1.1\r\nHost: x\r\nConnection: close\r\n\r\n").as_bytes(),
            )
            .await
            .unwrap();
        let mut buf = Vec::new();
        stream.read_to_end(&mut buf).await.unwrap();
        String::from_utf8_lossy(&buf).into_owned()
    }

    #[tokio::test]
    async fn metrics_are_served_in_the_prometheus_text_format() {
        let recorder = crate::telemetry::recorder().unwrap();
        let handle = recorder.handle();
        metrics::with_local_recorder(&recorder, || {
            metrics::counter!("dipper_test_total", "outcome" => "ok").increment(3);
        });
        let (stop, addr, fut) = new(
            "127.0.0.1:0".parse().unwrap(),
            Liveness::new(),
            Duration::from_secs(600),
            Some(handle),
        )
        .await
        .unwrap();
        let server = tokio::spawn(fut);

        let response = get(addr, "/metrics").await;
        assert!(response.starts_with("HTTP/1.1 200"), "{response}");
        assert!(response.contains("text/plain; version=0.0.4"), "{response}");
        assert!(
            response.contains(r#"dipper_test_total{outcome="ok"} 3"#),
            "{response}"
        );

        stop.stop().await;
        let _ = server.await;
    }

    #[tokio::test]
    async fn metrics_are_absent_without_a_recorder() {
        let (stop, addr, fut) = new(
            "127.0.0.1:0".parse().unwrap(),
            Liveness::new(),
            Duration::from_secs(600),
            None,
        )
        .await
        .unwrap();
        let server = tokio::spawn(fut);

        let response = get(addr, "/metrics").await;
        assert!(response.starts_with("HTTP/1.1 404"), "{response}");

        stop.stop().await;
        let _ = server.await;
    }

    #[tokio::test]
    async fn server_reports_503_when_stalled() {
        let liveness = Liveness::new();
        let ticker = liveness.register();
        // A zero threshold plus a backdated watermark makes the worker stale on
        // the spot, so the unhealthy branch is exercised without waiting.
        ticker.slot.store(elapsed_secs() - 1, Ordering::Relaxed);
        let (handle, addr, fut) = new(
            "127.0.0.1:0".parse().unwrap(),
            liveness,
            Duration::ZERO,
            None,
        )
        .await
        .unwrap();
        let server = tokio::spawn(fut);

        let status = probe(addr).await;
        assert!(
            status.contains("503"),
            "expected 503 when stalled, got: {status:?}"
        );

        handle.stop().await;
        let _ = server.await;
    }

    #[tokio::test]
    async fn server_reports_200_when_live() {
        let liveness = Liveness::new();
        let _ticker = liveness.register();
        let (handle, addr, fut) = new(
            "127.0.0.1:0".parse().unwrap(),
            liveness,
            Duration::from_secs(600),
            None,
        )
        .await
        .unwrap();
        let server = tokio::spawn(fut);

        let status = probe(addr).await;
        assert!(
            status.contains("200"),
            "expected 200 when live, got: {status:?}"
        );

        handle.stop().await;
        let _ = server.await;
    }

    /// A server on a free port with nothing stalled, and its address.
    async fn live_server(
        metrics: Option<metrics_exporter_prometheus::PrometheusHandle>,
    ) -> (StopHandle, SocketAddr) {
        let any_port = "127.0.0.1:0".parse().unwrap();
        let (stop, addr, fut) = new(any_port, Liveness::new(), Duration::from_secs(600), metrics)
            .await
            .unwrap();
        tokio::spawn(fut);
        (stop, addr)
    }

    #[tokio::test(start_paused = true)]
    async fn silent_connections_are_closed() {
        let (_stop, addr) = live_server(None).await;
        crate::connections::tests::assert_closes_silent_connections(addr).await;
    }

    #[tokio::test]
    async fn a_new_connection_closes_the_oldest_when_full() {
        let (_stop, addr) = live_server(None).await;
        crate::connections::tests::assert_closes_the_oldest_connection_when_full(addr).await;
    }

    #[tokio::test]
    async fn a_probe_is_answered_during_a_burst_of_connections() {
        let (_stop, addr) = live_server(None).await;
        crate::connections::tests::assert_answers_during_a_burst(addr, "/health").await;
    }

    /// Rendering takes a millisecond or so of the 1 CPU the workers share, so a client asking over
    /// and over gets the same page until it is a second old.
    #[tokio::test(start_paused = true)]
    async fn metrics_are_rendered_at_most_once_a_second() {
        let recorder = crate::telemetry::recorder().unwrap();
        let (_stop, addr) = live_server(Some(recorder.handle())).await;
        let count = || {
            metrics::with_local_recorder(&recorder, || {
                metrics::counter!("dipper_test_total").increment(1);
            });
        };

        count();
        assert!(get(addr, "/metrics").await.contains("dipper_test_total 1"));
        count();
        let within = get(addr, "/metrics").await;
        assert!(within.contains("dipper_test_total 1"), "{within}");
        tokio::time::advance(Duration::from_secs(1)).await;
        let after = get(addr, "/metrics").await;
        assert!(after.contains("dipper_test_total 2"), "{after}");
    }

    /// A client that connects but never sends must not wedge the server: other probes are still
    /// answered promptly and graceful shutdown still completes. hyper isolates each connection;
    /// this guards against a future regression that drops that isolation.
    #[tokio::test]
    async fn stalled_client_does_not_block_other_probes() {
        let liveness = Liveness::new();
        let _ticker = liveness.register();
        let (handle, addr, fut) = new(
            "127.0.0.1:0".parse().unwrap(),
            liveness,
            Duration::from_secs(600),
            None,
        )
        .await
        .unwrap();
        let server = tokio::spawn(fut);

        // Open a connection and never write to it; its server-side read blocks.
        let _stalled = TcpStream::connect(addr).await.unwrap();

        // A well-behaved probe must still get a response without waiting on the
        // stalled client.
        let status = tokio::time::timeout(Duration::from_secs(2), probe(addr))
            .await
            .expect("a stalled client blocked an independent probe");
        assert!(status.contains("200"), "expected 200, got: {status:?}");

        // Shutdown must not wait on the stalled connection either.
        tokio::time::timeout(Duration::from_secs(2), handle.stop())
            .await
            .expect("a stalled client blocked shutdown");
        let _ = server.await;
    }
}
