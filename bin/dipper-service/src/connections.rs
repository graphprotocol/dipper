//! Accepts the HTTP connections of dipper's own servers. A client that opens connections and leaves
//! them silent can't use up the file descriptors dipper's database and RPC connections need: each
//! server closes a silent connection after a while, and keeps only so many open.

use std::{collections::VecDeque, pin::pin, sync::Arc, time::Duration};

use axum::{
    Router,
    body::to_bytes,
    extract::{Request, State},
    http::StatusCode,
    middleware::{self, Next},
    response::{IntoResponse, Response},
    serve::Listener,
};
use hyper_util::{
    rt::{TokioExecutor, TokioIo, TokioTimer},
    server::{conn::auto, graceful::GracefulShutdown},
    service::TowerToHyperService,
};
use tokio::{
    net::TcpListener,
    sync::{Mutex, mpsc},
    task::JoinHandle,
    time::{Instant, sleep_until, timeout},
};

/// The most connections 1 server keeps open. The probes, a scraper and a few operators need far
/// fewer, and past it the oldest idle 1 is closed, so a new probe is answered however many sit idle.
const MAX_OPEN: usize = 100;

/// How long a connection may take to send a request's headers, counted from when it opens or from
/// the answer before, and then how long to send its body.
const RECEIVED_WITHIN: Duration = Duration::from_secs(10);

/// The longest request body a server here reads.
pub const MAX_BODY_BYTES: u32 = 1024 * 1024;

/// How far apart a server starts on the requests of 1 connection, which holds [`MAX_OPEN`] clients
/// asking nonstop to 500 a second in all. No connection waits for another, or a probe could be
/// pushed out while it queued. So a client that opens a new connection each time isn't slowed.
const REQUESTS_APART: Duration = Duration::from_millis(200);

/// How long a stopping server gives its clients to send the rest of a request or read an answer.
const STALLED_AT_STOP: Duration = Duration::from_secs(1);

/// The HTTP/1 settings a server here uses. Without a timer hyper skips its time limits.
fn http1() -> auto::Builder<TokioExecutor> {
    let mut http = auto::Builder::new(TokioExecutor::new()).http1_only();
    http.http1()
        .timer(TokioTimer::new())
        .header_read_timeout(RECEIVED_WITHIN);
    http
}

/// 1 open connection.
struct Connection {
    task: JoinHandle<()>,
    /// Held while a request is worked on.
    working: Arc<Mutex<()>>,
}

impl Connection {
    /// Closes the connection unless a request on it is being worked on. Says whether it did, once
    /// the socket is closed: aborting the task only asks for that. Waiting for it also lets the
    /// connections just taken be answered before a burst of new ones pushes them out.
    async fn close_unless_working(&mut self) -> bool {
        // Held until the task has ended, so it can't start on a request meanwhile.
        let Ok(_idle) = self.working.try_lock() else {
            return false;
        };
        self.task.abort();
        let _ = (&mut self.task).await;
        true
    }
}

/// Closes the oldest connection on which no request is being worked on. Says whether there was 1.
async fn close_oldest_idle(open: &mut VecDeque<Connection>) -> bool {
    for (index, connection) in open.iter_mut().enumerate() {
        if connection.close_unless_working().await {
            open.remove(index);
            return true;
        }
    }
    false
}

/// What a connection's requests wait for before they are worked on.
#[derive(Clone)]
struct Turn {
    /// When the server may start on the connection's next request.
    next_start: Arc<Mutex<Instant>>,
    /// The connection's own lock, as in [`Connection`].
    working: Arc<Mutex<()>>,
}

/// Works on 1 request, once it has all arrived and it is its turn, while holding the connection's
/// `working` lock.
async fn work(State(turn): State<Turn>, request: Request, next: Next) -> Response {
    let (head, body) = request.into_parts();
    let body = match timeout(RECEIVED_WITHIN, to_bytes(body, MAX_BODY_BYTES as usize)).await {
        Ok(Ok(body)) => body,
        Ok(Err(_)) => return StatusCode::PAYLOAD_TOO_LARGE.into_response(),
        Err(_) => return StatusCode::REQUEST_TIMEOUT.into_response(),
    };
    {
        let mut next_start = turn.next_start.lock().await;
        sleep_until(*next_start).await;
        *next_start = Instant::now() + REQUESTS_APART;
    }
    // HTTP/1 brings 1 request at a time, so only a connection being closed is locked here.
    let Ok(_working) = turn.working.try_lock() else {
        return StatusCode::SERVICE_UNAVAILABLE.into_response();
    };
    next.run(Request::from_parts(head, body.into())).await
}

/// Answers requests to `listener` with `app` until `stop` fires, then finishes those it is working
/// on. It drops `stop` only once all of that is done, which is what a stop waits for. `server` names
/// the server in the metrics.
pub async fn serve(
    server: &'static str,
    mut listener: TcpListener,
    app: Router,
    mut stop: mpsc::Receiver<()>,
) {
    let http = http1();
    let graceful = GracefulShutdown::new();
    let mut open: VecDeque<Connection> = VecDeque::new();
    loop {
        // This `accept` handles errors itself, pausing for 1 second when no descriptor is free.
        let (stream, _) = tokio::select! {
            accepted = Listener::accept(&mut listener) => accepted,
            _ = stop.recv() => break,
        };
        open.retain(|connection| !connection.task.is_finished());
        if open.len() >= MAX_OPEN {
            metrics::counter!(crate::telemetry::CONNECTIONS_CLOSED, "server" => server)
                .increment(1);
            // With a request being worked on everywhere, the new connection is the 1 closed.
            if !close_oldest_idle(&mut open).await {
                continue;
            }
        }
        let _ = stream.set_nodelay(true);
        let working = Arc::default();
        let turn = Turn {
            next_start: Arc::new(Mutex::new(Instant::now())),
            working: Arc::clone(&working),
        };
        let app = app
            .clone()
            .layer(middleware::from_fn_with_state(turn, work));
        let connection = http
            .serve_connection(TokioIo::new(stream), TowerToHyperService::new(app))
            .into_owned();
        let connection = graceful.watch(connection);
        let task = tokio::spawn(async move {
            if let Err(err) = connection.await {
                tracing::debug!(server, error = %err, "an HTTP connection ended early");
            }
        });
        open.push_back(Connection { task, working });
    }
    drop(listener);

    // Idle connections close at once. Any other is given a moment, then closed unless dipper is
    // the one still working, so a client that stalls can't hold up the stop.
    let mut finished = pin!(graceful.shutdown());
    while timeout(STALLED_AT_STOP, &mut finished).await.is_err() {
        let mut working = VecDeque::new();
        for mut connection in open.drain(..) {
            if !connection.close_unless_working().await {
                working.push_back(connection);
            }
        }
        open = working;
    }
}

#[cfg(test)]
pub mod tests {
    use std::{
        net::SocketAddr,
        sync::atomic::{AtomicBool, Ordering},
    };

    use axum::routing::get;
    use tokio::{
        io::{AsyncReadExt, AsyncWriteExt},
        net::TcpStream,
        sync::Notify,
    };

    use super::*;
    use crate::stop_handle::StopHandle;

    /// A connection to `addr` on which `sent` has been sent.
    async fn send(addr: SocketAddr, sent: &str) -> TcpStream {
        let mut stream = TcpStream::connect(addr).await.unwrap();
        stream.write_all(sent.as_bytes()).await.unwrap();
        stream
    }

    /// The address of a server for `app` on a free port, and what stops it.
    async fn serving(app: Router) -> (StopHandle, SocketAddr) {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let (stop, rx_stop) = StopHandle::new();
        tokio::spawn(serve("test", listener, app, rx_stop));
        (stop, addr)
    }

    /// Runs on the real clock: a paused one skips ahead whenever the test waits for the socket.
    #[tokio::test]
    async fn requests_on_1_connection_are_started_on_a_little_apart() {
        const REQUESTS: u32 = 4;
        let (_stop, addr) = serving(Router::new().route("/", get(async || "ok"))).await;
        let asked = Instant::now();

        // All sent before any is answered.
        let requests = "GET / HTTP/1.1\r\nHost: x\r\n\r\n".repeat(REQUESTS as usize - 1)
            + "GET / HTTP/1.1\r\nHost: x\r\nConnection: close\r\n\r\n";
        let mut answers = String::new();
        let mut connection = send(addr, &requests).await;
        connection.read_to_string(&mut answers).await.unwrap();

        assert_eq!(
            answers.matches("HTTP/1.1 200 OK").count(),
            REQUESTS as usize
        );
        let least = REQUESTS_APART * (REQUESTS - 1);
        assert!(asked.elapsed() >= least, "took {:?}", asked.elapsed());
    }

    #[tokio::test(start_paused = true)]
    async fn a_stop_waits_for_running_requests_but_not_for_stalled_clients() {
        //* Given - a request that takes longer than a stalled client is given at a stop
        let (started, done) = (Arc::new(Notify::new()), Arc::new(AtomicBool::new(false)));
        let slow = {
            let (started, done) = (started.clone(), done.clone());
            async move || {
                started.notify_one();
                tokio::time::sleep(STALLED_AT_STOP * 5).await;
                done.store(true, Ordering::SeqCst);
                "done"
            }
        };
        let app = Router::new()
            .route("/slow", get(slow))
            .route("/big", get(async || vec![0; 32 * 1024 * 1024]));
        let (stop, addr) = serving(app).await;

        let _half_sent = send(addr, "GET /slow HTTP/1.1\r\nHost: x\r\n").await;
        let mut half_read = send(addr, "GET /big HTTP/1.1\r\nHost: x\r\n\r\n").await;
        half_read.read_exact(&mut [0; 100]).await.unwrap();
        let mut waiting = send(addr, "GET /slow HTTP/1.1\r\nHost: x\r\n\r\n").await;
        started.notified().await;

        //* When
        let stopped = timeout(STALLED_AT_STOP * 8, stop.stop()).await;

        //* Then
        assert!(stopped.is_ok(), "a stalled client held up the stop");
        assert!(done.load(Ordering::SeqCst), "stopped in mid-request");
        let mut answer = String::new();
        waiting.read_to_string(&mut answer).await.unwrap();
        assert!(answer.ends_with("done"), "{answer}");
    }

    /// A cut-off admin call could leave a request stored with nobody told to act on it.
    #[tokio::test]
    async fn a_full_server_never_closes_a_connection_it_is_working_for() {
        //* Given - as many requests being worked on as there may be connections, but 1
        let go = Arc::new(tokio::sync::Semaphore::new(0));
        let started = Arc::new(tokio::sync::Semaphore::new(0));
        let slow = {
            let (go, started) = (go.clone(), started.clone());
            async move || {
                started.add_permits(1);
                let _ = go.acquire().await;
                "done"
            }
        };
        let (_stop, addr) = serving(Router::new().route("/", get(slow))).await;
        let request = "GET / HTTP/1.1\r\nHost: x\r\nConnection: close\r\n\r\n";
        let mut running = Vec::new();
        for _ in 1..MAX_OPEN {
            running.push(send(addr, request).await);
        }
        let _all = started
            .acquire_many(u32::try_from(MAX_OPEN - 1).unwrap())
            .await
            .unwrap();

        //* When - an idle connection, then a request that takes its place, then 1 with no place left
        let mut idle = send(addr, "").await;
        running.push(send(addr, request).await);
        let idle = timeout(Duration::from_secs(2), idle.read(&mut [0; 1])).await;
        let _last = started.acquire().await.unwrap();
        let mut refused = send(addr, "").await;
        let refused = timeout(Duration::from_secs(2), refused.read(&mut [0; 1])).await;

        //* Then
        assert!(idle.is_ok(), "the idle connection is still open");
        assert!(refused.is_ok(), "a connection past the limit is still open");
        go.add_permits(MAX_OPEN);
        for mut connection in running {
            let mut answer = String::new();
            connection.read_to_string(&mut answer).await.unwrap();
            assert!(answer.ends_with("done"), "cut off: {answer:?}");
        }
    }

    /// Checks that the server at `addr` closes a connection that sends nothing, and 1 that stops
    /// partway through its headers or its body, once [`RECEIVED_WITHIN`] has passed. Needs a paused
    /// clock.
    pub async fn assert_closes_silent_connections(addr: SocketAddr) {
        let headers = "POST / HTTP/1.1\r\nHost: x\r\nContent-Type: application/json\r\n";
        let half_a_body = format!("{headers}Content-Length: 40\r\n\r\n{{");
        for sent in ["", headers, &half_a_body] {
            let mut stream = TcpStream::connect(addr).await.unwrap();
            stream.write_all(sent.as_bytes()).await.unwrap();
            let opened = Instant::now();

            let closed = timeout(RECEIVED_WITHIN * 6, stream.read_to_end(&mut Vec::new())).await;

            assert!(closed.is_ok(), "still open after sending {sent:?}");
            assert!(opened.elapsed() >= RECEIVED_WITHIN - Duration::from_secs(1));
        }
    }

    /// Checks that the server at `addr` answers a GET of `path` that arrives in the middle of a
    /// burst of connections, all of them asking for the same and waiting when the server first runs.
    /// The operating system keeps no more than 128 waiting.
    pub async fn assert_answers_during_a_burst(addr: SocketAddr, path: &str) {
        let request = format!("GET {path} HTTP/1.1\r\nHost: x\r\n\r\n");
        let ask = || {
            let mut connection = std::net::TcpStream::connect(addr).unwrap();
            std::io::Write::write_all(&mut connection, request.as_bytes()).unwrap();
            connection
        };
        let _before: Vec<_> = (0..10).map(|_| ask()).collect();
        let probe = ask();
        let _after: Vec<_> = (0..MAX_OPEN + 5).map(|_| ask()).collect();

        probe.set_nonblocking(true).unwrap();
        let mut probe = TcpStream::from_std(probe).unwrap();
        let mut answer = [0; 15];
        let read = timeout(Duration::from_secs(5), probe.read_exact(&mut answer)).await;
        assert!(
            matches!(read, Ok(Ok(_))),
            "closed or not answered: {read:?}"
        );
        assert_eq!(&answer, b"HTTP/1.1 200 OK");
    }

    /// Checks that the server at `addr` makes room for a new connection by closing the oldest.
    pub async fn assert_closes_the_oldest_connection_when_full(addr: SocketAddr) {
        let mut silent = Vec::new();
        for _ in 0..=MAX_OPEN {
            silent.push(TcpStream::connect(addr).await.unwrap());
        }

        let oldest = timeout(Duration::from_secs(2), silent[0].read(&mut [0; 1])).await;
        assert!(oldest.is_ok(), "the oldest connection is still open");
        let next = timeout(Duration::from_millis(100), silent[1].read(&mut [0; 1])).await;
        assert!(next.is_err(), "a connection that fits was closed");
    }
}
