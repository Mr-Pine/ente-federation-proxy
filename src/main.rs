mod collections;
mod config;

use std::{
    net::{IpAddr, SocketAddr},
    path::PathBuf,
};

use axum::{
    Router,
    body::Body,
    extract::{Request, State},
    response::{IntoResponse, Response},
    routing::get,
};
use clap::Parser;
use hyper::{StatusCode, header};
use rootcause::{Report, prelude::ResultExt};
use tokio::net::TcpListener;
use tracing_subscriber::{layer::SubscriberExt, util::SubscriberInitExt};

use crate::config::Config;

#[derive(Debug, Parser)]
#[command(version, about)]
struct Cli {
    /// Path to the TOML config file
    #[arg(short, long, env = "CONFIG_PATH", default_value = "config.toml")]
    config: PathBuf,
    #[arg(short, long, env = "ADDRESS", default_value = "127.0.0.1")]
    address: IpAddr,
    #[arg(short, long, env = "PORT", default_value = "8080")]
    port: u16,
}

#[derive(Clone)]
struct AppState {
    http: reqwest::Client,
    upstream: String,
}

#[tokio::main]
async fn main() -> Result<(), Report> {
    let cli = Cli::parse();
    let config = Config::load(&cli.config)
        .context("Could not load config")
        .attach(format!("Path: {}", &cli.config.display()))?;

    tracing_subscriber::registry()
        .with(
            tracing_subscriber::EnvFilter::try_from_default_env().unwrap_or_else(|_| {
                format!("{}=info,tower_http=debug", env!("CARGO_CRATE_NAME")).into()
            }),
        )
        .with(tracing_subscriber::fmt::layer())
        .init();

    let http = reqwest::Client::builder()
        .redirect(reqwest::redirect::Policy::none())
        .build()?;
    let app = Router::new()
        .route(
            "/collections/v2",
            get(collections::collections).fallback(passthrough),
        )
        .route("/collections/v3", any(|| async { StatusCode::NOT_FOUND }))
        .fallback(passthrough)
        .with_state(AppState {
            http,
            upstream: config.upstream_url,
        });

    let address = SocketAddr::from((cli.address, cli.port));
    tracing::debug!("listening on {}", address);

    let listener = TcpListener::bind(address)
        .await
        .context("Could not bind address")?;
    axum::serve(listener, app)
        .await
        .context("Could not serve app")?;

    Ok(())
}

async fn passthrough(State(s): State<AppState>, req: Request) -> Result<Response, StatusCode> {
    tracing::trace!(?req);

    let (mut parts, body) = req.into_parts();
    let path = parts.uri.path_and_query().map_or("/", |p| p.as_str());
    let url = format!("{}{path}", s.upstream.trim_end_matches('/'));

    for h in [
        header::HOST,
        header::CONNECTION,
        header::TRANSFER_ENCODING,
        header::ACCEPT_ENCODING,
    ] {
        parts.headers.remove(h);
    }

    let res = s
        .http
        .request(parts.method, url)
        .headers(parts.headers)
        .body(reqwest::Body::wrap_stream(body.into_data_stream()))
        .send()
        .await
        .map_err(|_| StatusCode::BAD_GATEWAY)?;

    let (status, mut headers) = (res.status(), res.headers().clone());
    headers.remove(header::CONNECTION);
    headers.remove(header::TRANSFER_ENCODING);
    Ok((status, headers, Body::from_stream(res.bytes_stream())).into_response())
}
