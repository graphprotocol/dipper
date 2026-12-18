use std::{future::Future, net::SocketAddr};

use dipper_core::state::FromState;
use jsonrpsee::server::{Server, ServerConfig};

use super::handlers::{IndexingAgreementsCtx, IndexingRequestsCtx, rpc_handlers};
use crate::{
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
    let (stop_handle, mut rx_stop) = StopHandle::new();

    let fut = async move {
        tracing::info!(listen_addr=%conf.listen_addr, "Starting gateway operator API server");

        // Start the RPC server
        let config = ServerConfig::builder()
            .http_only()
            .max_request_body_size(1024 * 1024) // 1 MB
            .set_tcp_no_delay(true)
            .build();

        let server = Server::builder()
            .set_config(config)
            .build(conf.listen_addr)
            .await?;

        let handle = server.start(rpc_handlers(ctx));
        let svc_handle = handle.clone();

        // Wait for either the server to stop, or a stop signal
        tokio::select! {biased;
            _ = svc_handle.stopped() => {}
            _ = rx_stop.recv() => {
                tracing::debug!("Stopping gateway operator API server");

                // Notify the server and wait for it to stop
                if handle.stop().is_ok() {
                    handle.stopped().await;
                }
            }
        }

        Ok(())
    };

    (stop_handle, fut)
}
