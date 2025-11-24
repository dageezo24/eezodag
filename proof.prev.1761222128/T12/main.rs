use axum::{routing::get, Router, response::IntoResponse};
use prometheus::{Encoder, TextEncoder, gather};
use std::net::SocketAddr;

async fn metrics() -> impl IntoResponse {
    let encoder = TextEncoder::new();
    let mf = gather();
    let mut buf = Vec::new();
    encoder.encode(&mf, &mut buf).unwrap();
    ([(axum::http::header::CONTENT_TYPE, encoder.format_type().to_string())], buf)
}

async fn health() -> &'static str { "ok" }

async fn ready() -> &'static str { "ready" }

#[tokio::main]
async fn main() {
    let app = Router::new()
        .route("/metrics", get(metrics))
        .route("/health", get(health))
        .route("/ready", get(ready));
    let addr: SocketAddr = "0.0.0.0:8080".parse().unwrap();
    let listener = tokio::net::TcpListener::bind(&addr).await.unwrap();
    println!("listening on http://{addr}");
    axum::serve(listener, app.into_make_service()).await.unwrap();
}