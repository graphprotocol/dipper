//! Accepts the HTTP connections of dipper's own servers. A client that opens connections and leaves
//! them silent can't use up the file descriptors dipper's database and RPC connections need: each
//! server closes a silent connection after a while, and keeps only so many open.

use std::{collections::VecDeque, fmt::Display, future::Future, time::Duration};

use axum::serve::Listener;
use hyper_util::{
    rt::{TokioExecutor, TokioIo, TokioTimer},
    server::{
        conn::auto,
        graceful::{GracefulConnection, GracefulShutdown},
    },
};
use tokio::{
    net::{TcpListener, TcpStream},
    task::JoinHandle,
};

/// The most connections 1 server keeps open. The probes, a scraper and a few operators need far
/// fewer, and past it the oldest is closed, so a new probe is answered however many sit idle.
pub const MAX_OPEN: usize = 100;

/// How long a connection may take to send a request's headers, counted from when it opens or from
/// the answer before.
pub const HEADERS_WITHIN: Duration = Duration::from_secs(10);

/// The HTTP/1 settings a server here uses. Without a timer hyper skips its time limits.
pub fn http1() -> auto::Builder<TokioExecutor> {
    let mut http = auto::Builder::new(TokioExecutor::new()).http1_only();
    http.http1()
        .timer(TokioTimer::new())
        .header_read_timeout(HEADERS_WITHIN);
    http
}

/// Serves each connection to `listener` with what `connect` makes of it until `stop` resolves,
/// then lets the requests being answered finish. `server` names the server in the metrics.
pub async fn serve<C>(
    server: &'static str,
    mut listener: TcpListener,
    connect: impl Fn(TokioIo<TcpStream>) -> C,
    stop: impl Future<Output = ()>,
) where
    C: GracefulConnection + Send + 'static,
    C::Error: Display,
{
    let graceful = GracefulShutdown::new();
    let mut open: VecDeque<JoinHandle<()>> = VecDeque::new();
    tokio::pin!(stop);
    loop {
        // This `accept` handles errors itself, pausing for 1 second when no descriptor is free.
        let (stream, _) = tokio::select! {
            accepted = Listener::accept(&mut listener) => accepted,
            () = &mut stop => break,
        };
        open.retain(|connection| !connection.is_finished());
        if open.len() >= MAX_OPEN
            && let Some(oldest) = open.pop_front()
        {
            oldest.abort();
            // The socket closes only once the task has ended. Waiting for that also lets the
            // connections just taken be answered before a burst of new ones pushes them out.
            let _ = oldest.await;
            metrics::counter!(crate::telemetry::CONNECTIONS_CLOSED, "server" => server)
                .increment(1);
        }
        let _ = stream.set_nodelay(true);
        let connection = graceful.watch(connect(TokioIo::new(stream)));
        open.push_back(tokio::spawn(async move {
            if let Err(err) = connection.await {
                tracing::debug!(server, error = %err, "an HTTP connection ended early");
            }
        }));
    }
    drop(listener);
    graceful.shutdown().await;
}

#[cfg(test)]
pub mod tests {
    use std::net::SocketAddr;

    use tokio::{
        io::{AsyncReadExt, AsyncWriteExt},
        time::{Instant, timeout},
    };

    use super::*;

    /// Checks that the server at `addr` closes a connection that sends nothing, and 1 that stops
    /// partway through its headers, once [`HEADERS_WITHIN`] has passed. Needs a paused clock.
    pub async fn assert_closes_silent_connections(addr: SocketAddr) {
        for sent in ["", "GET /health HTTP/1.1\r\nHost: x\r\n"] {
            let mut stream = TcpStream::connect(addr).await.unwrap();
            stream.write_all(sent.as_bytes()).await.unwrap();
            let opened = Instant::now();

            let closed = timeout(HEADERS_WITHIN * 6, stream.read_to_end(&mut Vec::new())).await;

            assert!(closed.is_ok(), "still open after sending {sent:?}");
            assert!(opened.elapsed() >= HEADERS_WITHIN - Duration::from_secs(1));
        }
    }

    /// Checks that the server at `addr` answers a GET of `path` that arrives in the middle of a
    /// burst of connections, all of them waiting when the server first runs. The operating system
    /// keeps no more than 128 waiting.
    pub async fn assert_answers_during_a_burst(addr: SocketAddr, path: &str) {
        let connect = || std::net::TcpStream::connect(addr).unwrap();
        let _before: Vec<_> = (0..10).map(|_| connect()).collect();
        let mut probe = connect();
        let request = format!("GET {path} HTTP/1.1\r\nHost: x\r\n\r\n");
        std::io::Write::write_all(&mut probe, request.as_bytes()).unwrap();
        let _after: Vec<_> = (0..MAX_OPEN + 5).map(|_| connect()).collect();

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
