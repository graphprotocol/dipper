use std::{future::Future, net::SocketAddr, pin::pin};

use dipper_core::state::FromState;
use hyper_util::service::TowerToHyperService;
use jsonrpsee::server::{Methods, Server, ServerConfig, stop_channel};
use tokio::{net::TcpListener, sync::mpsc};

use super::handlers::{IndexingAgreementsCtx, IndexingRequestsCtx, rpc_handlers};
use crate::{
    connections,
    network::service::indexing_request_consumer::SetAsideRequestRemoval,
    registry::{AgreementRegistry, IndexingRequestRegistry, RequestOrderRegistry},
    stop_handle::StopHandle,
    worker::service::WorkerQueue,
};

/// RPC server configuration.
#[derive(Debug)]
pub struct Config {
    pub listen_addr: SocketAddr,
}

/// Create a new gateway operator API server. Dropping every copy of its handle stops it too.
pub fn new<S, R, W>(conf: Config, ctx: S) -> (StopHandle, impl Future<Output = anyhow::Result<()>>)
where
    R: IndexingRequestRegistry
        + RequestOrderRegistry
        + SetAsideRequestRemoval
        + AgreementRegistry
        + Clone
        + Send
        + Sync
        + 'static,
    W: WorkerQueue + Clone + Send + Sync + 'static,
    IndexingRequestsCtx<R, W>: FromState<S>,
    IndexingAgreementsCtx<R>: FromState<S>,
{
    let (stop_handle, rx_stop) = StopHandle::new();

    let fut = async move {
        tracing::info!(listen_addr=%conf.listen_addr, "Starting gateway operator API server");

        let listener = TcpListener::bind(conf.listen_addr).await?;
        serve(listener, rpc_handlers(ctx).into(), rx_stop).await;

        Ok(())
    };

    (stop_handle, fut)
}

/// Answers calls to `methods` until `rx_stop` fires. jsonrpsee's own server keeps silent
/// connections open and spins when it can't accept, so [`connections::serve`] runs this one.
async fn serve(listener: TcpListener, methods: Methods, mut rx_stop: mpsc::Receiver<()>) {
    let config = ServerConfig::builder()
        .http_only()
        .max_request_body_size(1024 * 1024) // 1 MB
        .build();
    let rpc = Server::builder().set_config(config).to_service_builder();
    // Only WebSocket sessions watch this channel, and the server takes none.
    let (rpc_stop, _rpc_handle) = stop_channel();
    let http = connections::http1();
    connections::serve(
        "admin_rpc",
        listener,
        |io| {
            let service = rpc.clone().build(methods.clone(), rpc_stop.clone());
            http.serve_connection(io, TowerToHyperService::new(service))
                .into_owned()
        },
        pin!(async move {
            let _ = rx_stop.recv().await;
            tracing::debug!("Stopping gateway operator API server");
        }),
    )
    .await;
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use jsonrpsee::RpcModule;
    use tokio::{
        io::{AsyncReadExt, AsyncWriteExt},
        net::TcpStream,
        time::timeout,
    };

    use super::*;

    /// A server on a free port with 1 method, `ping`, that takes 200 ms, and its address.
    async fn server() -> (StopHandle, SocketAddr) {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let mut methods = RpcModule::new(());
        methods
            .register_async_method("ping", |_, _, _| async {
                tokio::time::sleep(Duration::from_millis(200)).await;
                "pong"
            })
            .unwrap();
        let (stop, rx_stop) = StopHandle::new();
        tokio::spawn(serve(listener, methods.into(), rx_stop));
        (stop, addr)
    }

    /// Sends a call to `ping` on a connection of its own.
    async fn call_ping(addr: SocketAddr) -> TcpStream {
        let body = r#"{"jsonrpc":"2.0","id":1,"method":"ping"}"#;
        let head = "POST / HTTP/1.1\r\nHost: x\r\nContent-Type: application/json";
        let length = body.len();
        let mut stream = TcpStream::connect(addr).await.unwrap();
        stream
            .write_all(format!("{head}\r\nContent-Length: {length}\r\n\r\n{body}").as_bytes())
            .await
            .unwrap();
        stream
    }

    #[tokio::test]
    async fn a_stop_lets_the_running_call_finish_but_not_a_silent_client() {
        let (stop, addr) = server().await;
        let _silent = TcpStream::connect(addr).await.unwrap();
        let mut call = call_ping(addr).await;
        tokio::time::sleep(Duration::from_millis(50)).await;

        timeout(Duration::from_secs(2), stop.stop())
            .await
            .expect("a silent client held up the stop");

        let mut answer = String::new();
        call.read_to_string(&mut answer).await.unwrap();
        assert!(answer.starts_with("HTTP/1.1 200"), "{answer}");
        assert!(answer.contains(r#""result":"pong""#), "{answer}");
    }

    #[tokio::test(start_paused = true)]
    async fn silent_connections_are_closed() {
        let (_stop, addr) = server().await;
        connections::tests::assert_closes_silent_connections(addr).await;
    }

    #[tokio::test]
    async fn a_new_connection_closes_the_oldest_when_full() {
        let (_stop, addr) = server().await;
        connections::tests::assert_closes_the_oldest_connection_when_full(addr).await;
    }
}
