use std::time::Duration;

use axum::{
    Json,
    body::{Body, to_bytes},
    extract::{Path, Query, Request, State},
    response::{IntoResponse, Redirect, Response},
};
use ente_core::{
    crypto::Key,
    http::{Api, ApiConfig, Auth, Http},
    pq,
};
use hyper::{HeaderMap, StatusCode};
use rootcause::{Report, prelude::ResultExt};
use serde_json::json;
use tokio::{task::JoinSet, time::timeout};

use crate::{
    AppState,
    external::{EXTERNAL_ID_BASE, ExternalAlbum, decode_file_id, encode_file_id},
    passthrough,
    user::User,
};

use ente_collections::client::{Collection, File, Owner};

const EXTERNAL_TIMEOUT: Duration = Duration::from_secs(5);

#[derive(serde::Serialize, serde::Deserialize)]
struct CollectionsResponse {
    collections: Vec<Collection>,
    #[serde(flatten)]
    extra: serde_json::Map<String, serde_json::Value>, // keeps unknown fields
}

#[derive(serde::Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct CollectionsQuery {
    #[serde(default)]
    since_time: i64,
    #[serde(flatten)]
    pq: PqQuery,
}

#[derive(serde::Deserialize)]
pub struct PqQuery {
    pq: Option<String>,
}

impl PqQuery {
    /// Whether the app can open post-quantum keys. Others can't open an album
    /// that has one, which would break their whole sync.
    fn accepted(&self) -> bool {
        self.pq.as_deref() == Some("true")
    }
}

pub async fn collections(
    State(s): State<AppState>,
    Query(query): Query<CollectionsQuery>,
    req: Request,
) -> Result<Response, StatusCode> {
    let headers = req.headers().clone();
    let res = passthrough(State(s.clone()), req).await?;
    if !res.status().is_success() {
        return Ok(res);
    }

    let user = match s.user(&headers).await {
        Ok(user) => user,
        Err(err) => {
            // Still return the user's own albums
            tracing::error!(%err, "could not determine user");
            return Ok(res);
        }
    };

    let albums = s.db.external_albums(user.id).await.unwrap_or_else(|err| {
        // Still return the user's own albums
        tracing::error!(%err, "could not load external albums");
        Vec::new()
    });
    // Load them in parallel, so that slow servers don't add up
    let mut tasks = JoinSet::new();
    for album in albums {
        let (http, user, pq) = (s.ente_http.clone(), user.clone(), query.pq.accepted());
        tasks.spawn(async move {
            app_collection(&http, &album, &user, pq)
                .await
                .inspect_err(|err| tracing::error!(%err, id = album.id, "skipping external album"))
                .ok()
        });
    }
    let external_collections: Vec<_> = tasks.join_all().await.into_iter().flatten().collect();
    tracing::debug!(
        user_id = user.id,
        since_time = query.since_time,
        external = external_collections.len(),
        "album list"
    );

    let (mut parts, body) = res.into_parts();

    let bytes = to_bytes(body, 32 << 20).await.map_err(|err| {
        tracing::error!(%err, "failed to read upstream body");
        StatusCode::BAD_GATEWAY
    })?;

    let mut collections = match serde_json::from_slice::<CollectionsResponse>(&bytes) {
        Ok(collections) => collections,
        Err(err) => {
            tracing::warn!(%err, "unexpected collections response");
            return Err(StatusCode::INTERNAL_SERVER_ERROR);
        }
    };
    collections.collections.extend(external_collections);
    let response_data =
        serde_json::to_string(&collections).map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?;
    parts.headers.remove(hyper::header::CONTENT_LENGTH);
    Ok(Response::from_parts(parts, Body::from(response_data)))
}

pub async fn collection(
    State(s): State<AppState>,
    Path(id): Path<String>,
    Query(pq): Query<PqQuery>,
    req: Request,
) -> Result<Response, StatusCode> {
    let id = match id.parse::<i64>() {
        Ok(id) if id > EXTERNAL_ID_BASE => ExternalAlbum::from_ente_id(id),
        _ => return passthrough(State(s), req).await,
    };

    let user = s.user(req.headers()).await.map_err(|err| {
        tracing::error!(%err, "could not determine user");
        StatusCode::UNAUTHORIZED
    })?;
    let album =
        s.db.external_album(user.id, id)
            .await
            .map_err(|err| {
                tracing::error!(%err, "could not load external album");
                StatusCode::INTERNAL_SERVER_ERROR
            })?
            .ok_or(StatusCode::NOT_FOUND)?;
    let collection = app_collection(&s.ente_http, &album, &user, pq.accepted())
        .await
        .map_err(|err| {
            tracing::error!(%err, id, "could not get external album");
            StatusCode::BAD_GATEWAY
        })?;
    Ok(Json(json!({ "collection": collection })).into_response())
}

#[derive(serde::Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct DiffQuery {
    #[serde(default)]
    since_time: i64,
    #[serde(default)]
    #[serde(rename = "collectionID")]
    collection_id: i64,
}

pub async fn diff(
    State(s): State<AppState>,
    Query(query): Query<DiffQuery>,
    req: Request,
) -> Result<Response, StatusCode> {
    if query.collection_id < EXTERNAL_ID_BASE {
        return passthrough(State(s), req).await;
    }
    let id = ExternalAlbum::from_ente_id(query.collection_id);

    let headers = req.headers().clone();
    let user = match s.user(&headers).await {
        Ok(user) => user,
        Err(err) => {
            // Still return the user's own albums
            tracing::error!(%err, "could not determine user");
            return Err(StatusCode::FORBIDDEN);
        }
    };
    let external_album =
        s.db.external_album(user.id, id)
            .await
            .map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?
            .ok_or(StatusCode::BAD_REQUEST)?;
    let mut external_diff = external_collection_diff(
        &s.ente_http,
        &external_album.link.api_url,
        &external_album.link.access_token,
        query.since_time,
    )
    .await
    .map_err(|_| StatusCode::BAD_REQUEST)?;

    for file in &mut external_diff.diff {
        file.collection_id = external_album.ente_id();
        file.owner_id = EXTERNAL_ID_BASE;
        file.id = encode_file_id(external_album.id, file.id)
            .map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?;
    }

    // The mobile app needs the content type that this sets
    Ok(Json(external_diff).into_response())
}

#[derive(serde::Deserialize)]
pub struct TokenQuery {
    token: Option<String>,
}

pub async fn preview(
    State(s): State<AppState>,
    Path(id): Path<i64>,
    Query(query): Query<TokenQuery>,
    req: Request,
) -> Result<Response, StatusCode> {
    file_redirect(s, id, query, req, "preview").await
}

pub async fn download(
    State(s): State<AppState>,
    Path(id): Path<i64>,
    Query(query): Query<TokenQuery>,
    req: Request,
) -> Result<Response, StatusCode> {
    file_redirect(s, id, query, req, "download").await
}

pub async fn thumbnail_v3(
    State(s): State<AppState>,
    Path(id): Path<i64>,
    Query(query): Query<TokenQuery>,
    req: Request,
) -> Result<Response, StatusCode> {
    file_json(s, id, query, req, "preview").await
}

pub async fn download_v3(
    State(s): State<AppState>,
    Path(id): Path<i64>,
    Query(query): Query<TokenQuery>,
    req: Request,
) -> Result<Response, StatusCode> {
    file_json(s, id, query, req, "download").await
}

async fn file_redirect(
    s: AppState,
    id: i64,
    query: TokenQuery,
    req: Request,
    kind: &str,
) -> Result<Response, StatusCode> {
    let Some(file) = decode_file_id(id) else {
        return passthrough(State(s), req).await;
    };
    let url = external_file_url(&s, file, query, req.headers().clone(), kind).await?;
    Ok(Redirect::temporary(&url).into_response())
}

/// Like [`file_redirect`], but returns the URL as JSON.
async fn file_json(
    s: AppState,
    id: i64,
    query: TokenQuery,
    req: Request,
    kind: &str,
) -> Result<Response, StatusCode> {
    let Some(file) = decode_file_id(id) else {
        return passthrough(State(s), req).await;
    };
    let url = external_file_url(&s, file, query, req.headers().clone(), kind)
        .await
        .map_err(|status| match status {
            // The mobile app takes 404 to mean that the server has no v3
            StatusCode::NOT_FOUND => StatusCode::BAD_REQUEST,
            status => status,
        })?;
    Ok(Json(json!({ "url": url })).into_response())
}

/// The storage URL that the external server redirects to.
async fn external_file_url(
    s: &AppState,
    (album_id, remote_id): (i64, i64),
    query: TokenQuery,
    mut headers: HeaderMap,
    kind: &str,
) -> Result<String, StatusCode> {
    if let Some(token) = query.token {
        let token = token.parse().map_err(|_| StatusCode::BAD_REQUEST)?;
        headers.insert("x-auth-token", token);
    }
    let user = s
        .user(&headers)
        .await
        .map_err(|_| StatusCode::UNAUTHORIZED)?;
    let album =
        s.db.external_album(user.id, album_id)
            .await
            .map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?
            .ok_or(StatusCode::NOT_FOUND)?;

    let res = public_api(&s.ente_http, &album.link.api_url, &album.link.access_token)
        .get(&format!("/public-collection/files/{kind}/{remote_id}"))
        .send()
        .await
        .map_err(|_| StatusCode::BAD_GATEWAY)?;

    let url = res
        .headers()
        .get("location")
        .and_then(|url| url.to_str().ok())
        .ok_or(StatusCode::BAD_GATEWAY)?;
    Ok(url.to_owned())
}

#[derive(serde::Deserialize)]
pub struct FileDataQuery {
    #[serde(default, rename = "fileID")]
    file_id: i64,
}

/// The app asks this for the streaming version of a video. Say that external
/// files have none, so that it plays the original.
pub async fn file_data(
    State(s): State<AppState>,
    Query(query): Query<FileDataQuery>,
    req: Request,
) -> Result<Response, StatusCode> {
    if decode_file_id(query.file_id).is_some() {
        return Ok(StatusCode::NO_CONTENT.into_response());
    }
    passthrough(State(s), req).await
}

pub async fn fetch_file_data(
    State(s): State<AppState>,
    req: Request,
) -> Result<Response, StatusCode> {
    let (mut parts, body) = req.into_parts();
    let bytes = to_bytes(body, 1 << 20)
        .await
        .map_err(|_| StatusCode::BAD_REQUEST)?;
    let mut json: serde_json::Value =
        serde_json::from_slice(&bytes).map_err(|_| StatusCode::BAD_REQUEST)?;

    if let Some(ids) = json.get_mut("fileIDs").and_then(|ids| ids.as_array_mut()) {
        ids.retain(|id| id.as_i64().and_then(decode_file_id).is_none());
        if ids.is_empty() {
            return Ok(Json(json!({ "data": [] })).into_response());
        }
    }

    parts.headers.remove(hyper::header::CONTENT_LENGTH);
    passthrough(
        State(s),
        Request::from_parts(parts, Body::from(json.to_string())),
    )
    .await
}

/// Accepts ML data of external files without storing it. The app then keeps its
/// local index, instead of marking the file as failed.
pub async fn put_file_data(
    State(s): State<AppState>,
    req: Request,
) -> Result<Response, StatusCode> {
    #[derive(serde::Deserialize)]
    struct FileData {
        #[serde(rename = "fileID")]
        file_id: i64,
    }

    let (parts, body) = req.into_parts();
    let bytes = to_bytes(body, 32 << 20)
        .await
        .map_err(|_| StatusCode::BAD_REQUEST)?;
    let data: FileData = serde_json::from_slice(&bytes).map_err(|_| StatusCode::BAD_REQUEST)?;
    if decode_file_id(data.file_id).is_some() {
        return Ok(StatusCode::OK.into_response());
    }
    passthrough(State(s), Request::from_parts(parts, Body::from(bytes))).await
}

fn seal_collection_key(
    collection_key: &str,
    user: &User,
    accepts_pq: bool,
    album_id: i64,
) -> Result<pq::SealedCopies, Report> {
    let key = bs58::decode(collection_key)
        .into_vec()
        .context("Invalid collection key")?;
    let key = Key::try_from_slice(&key).context("Collection key has wrong length")?;
    let pq_public_key = user.pq_public_key.as_deref().filter(|_| accepts_pq);
    let recipient =
        pq::Recipient::new(&user.public_key, pq_public_key).context("Invalid public key")?;
    let mut sealed = pq::seal(
        key.as_bytes(),
        &recipient,
        pq::COLLECTION_KEY,
        &pq::aad(album_id),
    )
    .context("Could not seal collection key")?;
    // Like Ente: the classical copy would undo the protection of the other one
    if sealed.pq.is_some() {
        sealed.classical = None;
    }
    Ok(sealed)
}

fn public_api(http: &Http, api_url: &str, token: &str) -> Api {
    let mut config = ApiConfig::new(api_url.to_string());
    config.auth = Some(Auth::PublicAlbum {
        access_token: token.to_string(),
        jwt: None,
        link_device: None,
    });
    Api::new(http.clone(), config)
}

/// The external album as the app should see it.
async fn app_collection(
    http: &Http,
    album: &ExternalAlbum,
    user: &User,
    accepts_pq: bool,
) -> Result<Collection, Report> {
    let mut collection = timeout(
        EXTERNAL_TIMEOUT,
        external_collection(http, &album.link.api_url, &album.link.access_token),
    )
    .await
    .context("External server timed out")??;

    let api_url = reqwest::Url::parse(&album.link.api_url).context("Invalid API URL")?;
    let host = api_url.host_str().unwrap_or("unknown.invalid");
    collection.id = album.ente_id();
    collection.owner = Owner {
        id: EXTERNAL_ID_BASE,
        extra: serde_json::Map::from_iter([(
            "email".to_owned(),
            json!(format!("external@{host}")),
        )]),
    };

    let sealed = seal_collection_key(
        &album.link.collection_key,
        user,
        accepts_pq,
        album.ente_id(),
    )?;
    collection.encrypted_key = sealed.classical;
    collection.pq_encrypted_key = sealed.pq;
    collection.key_decryption_nonce = None;

    collection.kek_encrypted_key = None;
    collection.kek_key_decryption_nonce = None;
    collection.pq_wrapped_encrypted_key = None;

    collection.extra.insert("sharees".into(), json!([]));
    collection.extra.insert("publicURLs".into(), json!([]));
    Ok(collection)
}

async fn external_collection(
    http: &Http,
    api_url: &str,
    token: &str,
) -> Result<Collection, Report> {
    #[derive(serde::Deserialize)]
    struct Info {
        collection: Collection,
    }

    let info: Info = public_api(http, api_url, token)
        .get("/public-collection/info")
        .send()
        .await
        .context("Could not get public collection info")?
        .error_for_code()
        .await
        .context("Got error response for public collection")?
        .json()
        .await?;
    Ok(info.collection)
}

#[derive(serde::Serialize, serde::Deserialize)]
#[serde(rename_all = "camelCase")]
struct DiffResponse {
    diff: Vec<File>,
    has_more: bool,
}

async fn external_collection_diff(
    http: &Http,
    api_url: &str,
    token: &str,
    since: i64,
) -> Result<DiffResponse, Report> {
    let diff_result = public_api(http, api_url, token)
        .get("/public-collection/diff")
        .query(&[("sinceTime", since)])
        .send()
        .await
        .context("Could not get public diff")?
        .error_for_code()
        .await
        .context("Got err r response for public diff")?
        .json()
        .await
        .context("Could not parse public diff")?;
    Ok(diff_result)
}

#[cfg(test)]
mod tests {
    use ente_core::{
        b64,
        crypto::{SecretKey, hpke},
    };

    use super::*;

    #[test]
    fn seals_keys_for_the_app() {
        let secret_key = SecretKey::generate();
        let pq_secret_key = hpke::SecretKey::generate();
        let mut user = User {
            id: 1,
            public_key: b64::encode(secret_key.public_key().as_bytes()),
            pq_public_key: Some(b64::encode(pq_secret_key.public_key().as_bytes())),
        };
        let link_key = bs58::encode([7; 32]).into_string();
        let seal = |user: &User, accepts_pq| {
            seal_collection_key(&link_key, user, accepts_pq, EXTERNAL_ID_BASE + 1).unwrap()
        };
        let open = |sealed: &pq::SealedCopies| {
            let copy = pq::SealedCopy {
                classical: sealed.classical.as_deref(),
                pq: sealed.pq.as_deref(),
                pq_wrapped: None,
            };
            pq::open(
                copy,
                &secret_key,
                Some(&pq_secret_key),
                pq::COLLECTION_KEY,
                &pq::aad(EXTERNAL_ID_BASE + 1),
            )
            .unwrap()
        };

        let sealed = seal(&user, true);
        assert!(sealed.classical.is_none() && sealed.pq.is_some());
        assert_eq!(open(&sealed), [7; 32]);

        let sealed = seal(&user, false);
        assert!(sealed.classical.is_some() && sealed.pq.is_none());
        assert_eq!(open(&sealed), [7; 32]);

        user.pq_public_key = None;
        let sealed = seal(&user, true);
        assert!(sealed.classical.is_some() && sealed.pq.is_none());
    }
}
