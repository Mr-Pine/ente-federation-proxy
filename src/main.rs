mod collections;
mod config;
mod db;
pub mod external;
mod user;

use std::{
    net::{IpAddr, SocketAddr},
    path::PathBuf,
};

use axum::{
    Router,
    body::Body,
    extract::{Request, State},
    middleware::{Next, from_fn},
    response::{IntoResponse, Response},
    routing::{any, get, put},
};
use clap::Parser;
use ente_core::http::Http;
use hyper::{HeaderMap, StatusCode, header, header::HeaderValue};
use rootcause::{Report, prelude::ResultExt};
use tokio::{
    net::TcpListener,
    signal::unix::{SignalKind, signal},
};
use tracing_subscriber::{layer::SubscriberExt, util::SubscriberInitExt};

use crate::{
    config::Config,
    db::Database,
    user::{User, Users},
};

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
    ente_http: Http,
    upstream: String,
    db: Database,
    users: Users,
    uploaders: collections::Uploaders,
}

impl AppState {
    /// The user a request belongs to, according to upstream.
    async fn user(&self, headers: &HeaderMap) -> Result<User, Report> {
        self.users.get(&self.http, &self.upstream, headers).await
    }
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

    let db = Database::open(&config.database_path)?;

    let http = reqwest::Client::builder()
        .redirect(reqwest::redirect::Policy::none())
        .build()?;
    let ente_http = Http::new().context("Could not create Ente HTTP client")?;
    let app = Router::new()
        .route(
            "/collections/v2",
            get(collections::collections).fallback(passthrough),
        )
        .route(
            "/collections/v2/diff",
            get(collections::diff).fallback(passthrough),
        )
        .route(
            "/files/preview/{id}",
            get(collections::preview).fallback(passthrough),
        )
        .route(
            "/files/download/{id}",
            get(collections::download).fallback(passthrough),
        )
        // Used by the mobile app
        .route(
            "/files/thumbnail/v3/{id}",
            get(collections::thumbnail_v3).fallback(passthrough),
        )
        .route(
            "/files/download/v3/{id}",
            get(collections::download_v3).fallback(passthrough),
        )
        .route(
            "/files/data/fetch",
            get(collections::file_data)
                .post(collections::fetch_file_data)
                .fallback(passthrough),
        )
        .route(
            "/files/data",
            put(collections::put_file_data).fallback(passthrough),
        )
        // Also matches other endpoints, such as /collections/sharees
        .route(
            "/collections/{id}",
            get(collections::collection).fallback(passthrough),
        )
        // Old version of the list. POST on the same path creates albums.
        .route(
            "/collections",
            get(|| async { StatusCode::NOT_FOUND }).fallback(passthrough),
        )
        .route("/collections/v3", any(|| async { StatusCode::NOT_FOUND }))
        .fallback(passthrough)
        .layer(from_fn(allow_origin))
        .with_state(AppState {
            http,
            ente_http,
            upstream: config.upstream_url,
            db,
            users: Users::default(),
            uploaders: Default::default(),
        });

    let address = SocketAddr::from((cli.address, cli.port));
    tracing::debug!("listening on {}", address);

    let listener = TcpListener::bind(address)
        .await
        .context("Could not bind address")?;
    axum::serve(listener, app)
        .with_graceful_shutdown(shutdown_signal()?)
        .await
        .context("Could not serve app")?;

    Ok(())
}

/// Browsers need this on our own responses too. Forwarded ones already have it.
async fn allow_origin(req: Request, next: Next) -> Response {
    let origin = req.headers().get(header::ORIGIN).cloned();
    let mut res = next.run(req).await;
    if let Some(origin) = origin
        && !res.headers().contains_key(header::ACCESS_CONTROL_ALLOW_ORIGIN)
    {
        let headers = res.headers_mut();
        headers.insert(header::ACCESS_CONTROL_ALLOW_ORIGIN, origin);
        headers.insert(
            header::ACCESS_CONTROL_ALLOW_CREDENTIALS,
            HeaderValue::from_static("true"),
        );
    }
    res
}

/// As PID 1 in a container, SIGTERM is ignored unless we handle it.
fn shutdown_signal() -> Result<impl Future<Output = ()>, Report> {
    let mut terminate =
        signal(SignalKind::terminate()).context("Could not listen for SIGTERM")?;
    let mut interrupt = signal(SignalKind::interrupt()).context("Could not listen for SIGINT")?;
    Ok(async move {
        tokio::select! {
            _ = terminate.recv() => {}
            _ = interrupt.recv() => {}
        }
    })
}

async fn passthrough(State(s): State<AppState>, req: Request) -> Result<Response, StatusCode> {
    // Headers and query can contain the login token
    tracing::trace!(method = %req.method(), path = req.uri().path(), "passthrough");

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
