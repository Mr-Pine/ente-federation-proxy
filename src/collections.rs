use axum::{extract::{Request, State}, response::Response};
use hyper::StatusCode;

use crate::{AppState, passthrough};


pub async fn collections(State(s): State<AppState>, req: Request) -> Result<Response, StatusCode> {
    tracing::info!(?req);
    let res = passthrough(State(s), req).await?;
    tracing::info!(?res);
    Ok(res)
}
