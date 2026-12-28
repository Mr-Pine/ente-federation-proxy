use axum::{
    body::{Body, to_bytes},
    extract::{Request, State},
    response::Response,
};
use hyper::StatusCode;

use crate::{AppState, passthrough};

use ente_collections::client::Collection;

#[derive(serde::Serialize, serde::Deserialize)]
struct CollectionsResponse {
    collections: Vec<Collection>,
    #[serde(flatten)]
    extra: serde_json::Map<String, serde_json::Value>, // keeps unknown fields
}

pub async fn collections(State(s): State<AppState>, req: Request) -> Result<Response, StatusCode> {
    tracing::info!(?req);
    let res = passthrough(State(s), req).await?;
    tracing::info!(?res);
    let (parts, body) = res.into_parts();
    let bytes = to_bytes(body, 32 << 20).await.map_err(|err| {
        tracing::error!(%err, "failed to read upstream body");
        StatusCode::BAD_GATEWAY
    })?;

    match serde_json::from_slice::<CollectionsResponse>(&bytes) {
        Ok(page) => {
            for c in &page.collections {
                tracing::info!(
                    id = c.id,
                    owner = c.owner.id,
                    kind = %c.kind,
                    updated = c.updation_time,
                    deleted = c.is_deleted(),
                    "album"
                );
            }
        }
        Err(err) => tracing::warn!(%err, "unexpected collections response"),
    }
    Ok(Response::from_parts(parts, Body::from(bytes)))
}
