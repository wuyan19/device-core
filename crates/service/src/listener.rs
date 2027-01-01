use std::{net::SocketAddr, time::Duration};
use tokio::net::TcpListener;
use tokio::sync::{oneshot, watch};
use tokio::task::JoinHandle;
use tokio_rustls::TlsAcceptor;

#[path = "tls.rs"]
mod tls;
pub use tls::acceptor;

const SHUTDOWN_TIMEOUT: Duration = Duration::from_secs(3);

pub struct HttpsHandle {
    pub port: u16,
    pub acceptor: watch::Sender<TlsAcceptor>,
    pub server: HttpHandle,
}

pub struct HttpHandle {
    shutdown: oneshot::Sender<()>,
    join: JoinHandle<()>,
}

impl HttpHandle {
    pub async fn stop(mut self) {
        let _ = self.shutdown.send(());
        if tokio::time::timeout(SHUTDOWN_TIMEOUT, &mut self.join)
            .await
            .is_err()
        {
            self.join.abort();
            let _ = self.join.await;
        }
    }
}

pub fn serve_http(listener: TcpListener, app: axum::Router, ws_addr: &str) -> HttpHandle {
    let (ws_shutdown, ws_shutdown_rx) = oneshot::channel();
    let ws_addr_for_log = ws_addr.to_owned();
    let ws_join = tokio::spawn(async move {
        tracing::info!("WS/MCP: ws://{}/ws · /mcp · /api/ports", ws_addr_for_log);
        let _ = axum::serve(
            listener,
            app.into_make_service_with_connect_info::<SocketAddr>(),
        )
        .tcp_nodelay(true)
        .with_graceful_shutdown(async {
            let _ = ws_shutdown_rx.await;
        })
        .await;
    });

    HttpHandle {
        shutdown: ws_shutdown,
        join: ws_join,
    }
}
pub fn serve_https(
    app: axum::Router,
    listener: TcpListener,
    port: u16,
    acceptor: TlsAcceptor,
) -> HttpsHandle {
    let (shutdown, receiver) = oneshot::channel();
    let (acceptor, acceptor_rx) = watch::channel(acceptor);
    tracing::info!("HTTPS/WSS listening on port {port}");
    let join = tokio::spawn(tls::serve(listener, acceptor_rx, app, receiver));
    HttpsHandle {
        port,
        acceptor,
        server: HttpHandle { shutdown, join },
    }
}

pub async fn bind_https(host: &str, port: u16) -> Result<TcpListener, String> {
    TcpListener::bind((host, port))
        .await
        .map_err(|e| format!("HTTPS 绑定 {host}:{port} 失败：{e}"))
}
