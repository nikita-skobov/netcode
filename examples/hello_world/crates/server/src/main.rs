use std::net::SocketAddr;

use multiplayergameserverlib::server::{axum, run_netcode, tokio};
use axum::Router;
use shared::{MyServerCtx};
use tower_http::services::{ServeDir, ServeFile};

#[tokio::main]
async fn main() {
    let ctx = MyServerCtx {};
    let method = run_netcode(
        ctx
    );
    let serve_dir = ServeDir::new(".")
        .not_found_service(ServeFile::new("index.html"));
    let app = Router::new()
        .route("/ws", method)
        .fallback_service(serve_dir);
    let listener = tokio::net::TcpListener::bind("127.0.0.1:3000")
        .await
        .unwrap();
    let resp = axum::serve(
        listener,
        app.into_make_service_with_connect_info::<SocketAddr>(),
    )
    .await;
    if let Err(e) = resp {
        eprintln!("{:?}", e);
        std::process::exit(1);
    }
}
