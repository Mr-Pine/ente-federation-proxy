use std::{
    collections::{BTreeSet, HashMap},
    sync::{Arc, Mutex, PoisonError},
    time::Duration,
};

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
        let (s, user, pq) = (s.clone(), user.clone(), query.pq.accepted());
        tasks.spawn(async move {
            app_collection(&s, &album, &user, pq)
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
    let collection = app_collection(&s, &album, &user, pq.accepted())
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

    app_files(&s, &external_album, &user, &mut external_diff.diff)
        .await
        .map_err(|err| {
            tracing::error!(%err, album = external_album.id, "could not convert files");
            StatusCode::INTERNAL_SERVER_ERROR
        })?;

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

fn parse_collection_key(collection_key: &str) -> Result<Key, Report> {
    let key = bs58::decode(collection_key)
        .into_vec()
        .context("Invalid collection key")?;
    Ok(Key::try_from_slice(&key).context("Collection key has wrong length")?)
}

/// The name someone entered when adding the file through the album's link. `None`
/// for files from people with an account on the external server.
fn uploader_name(file: &File, collection_key: &Key) -> Result<Option<String>, Report> {
    #[derive(serde::Deserialize)]
    #[serde(rename_all = "camelCase")]
    struct Metadata {
        uploader_name: Option<String>,
    }

    let Some(metadata) = &file.pub_magic_metadata else {
        return Ok(None);
    };
    let key = file
        .open_key(collection_key)
        .context("Could not open file key")?;
    let metadata = metadata
        .decrypt(&key)
        .context("Could not decrypt file metadata")?;
    let metadata: Metadata =
        serde_json::from_slice(&metadata).context("Could not parse file metadata")?;
    Ok(metadata
        .uploader_name
        .map(|name| name.trim().to_owned())
        .filter(|name| !name.is_empty()))
}

fn is_ignored(name: &str, ignored: &[String]) -> bool {
    let name = name.to_lowercase();
    ignored
        .iter()
        .any(|other| other.trim().to_lowercase() == name)
}

fn logged_uploader_name(
    album: &ExternalAlbum,
    file: &File,
    collection_key: &Key,
) -> Option<String> {
    if file.is_deleted() {
        return None;
    }
    uploader_name(file, collection_key).unwrap_or_else(|err| {
        tracing::warn!(%err, album = album.id, file = file.id, "could not get uploader");
        None
    })
}

fn api_host(album: &ExternalAlbum) -> Result<String, Report> {
    let url = reqwest::Url::parse(&album.link.api_url).context("Invalid API URL")?;
    Ok(url.host_str().unwrap_or("unknown.invalid").to_owned())
}

/// The mobile app needs the @
fn uploader_email(name: &str, host: &str) -> String {
    format!("{name}@{host}")
}

/// ID of a made-up user. Apps store it, so it always has to be the same for the
/// same uploader.
fn uploader_id(email: &str) -> i64 {
    let hash = ente_core::crypto::hash::sha256(email.as_bytes());
    let hash = hash[..8]
        .iter()
        .fold(0, |id, byte| id << 8 | u64::from(*byte));
    // 49 bits, to stay within JavaScript's safe integers. 0 is the album's owner.
    EXTERNAL_ID_BASE + 1 + (hash >> 15) as i64
}

/// Names of the people who added files, by album ID. Only kept in memory.
#[derive(Clone, Default)]
pub struct Uploaders(Arc<Mutex<HashMap<i64, AlbumUploaders>>>);

#[derive(Clone, Default)]
struct AlbumUploaders {
    names: BTreeSet<String>,
    /// Files up to this time have been read
    since: i64,
    /// Update time of the album when all files had been read
    complete_at: Option<i64>,
}

impl Uploaders {
    fn known(&self, album_id: i64) -> AlbumUploaders {
        let albums = self.0.lock().unwrap_or_else(PoisonError::into_inner);
        albums.get(&album_id).cloned().unwrap_or_default()
    }

    fn save(&self, album_id: i64, uploaders: AlbumUploaders) {
        let mut albums = self.0.lock().unwrap_or_else(PoisonError::into_inner);
        albums.insert(album_id, uploaders);
    }

    /// Reads the files that changed since the last time.
    async fn update(
        &self,
        http: &Http,
        album: &ExternalAlbum,
        updation_time: i64,
    ) -> Result<(), Report> {
        let mut uploaders = self.known(album.id);
        if uploaders.complete_at == Some(updation_time) {
            return Ok(());
        }
        let collection_key = parse_collection_key(&album.link.collection_key)?;
        loop {
            let page = external_collection_diff(
                http,
                &album.link.api_url,
                &album.link.access_token,
                uploaders.since,
            )
            .await?;
            for file in &page.diff {
                uploaders.since = uploaders.since.max(file.updation_time);
                uploaders
                    .names
                    .extend(logged_uploader_name(album, file, &collection_key));
            }
            let done = !page.has_more || page.diff.is_empty();
            if done {
                uploaders.complete_at = Some(updation_time);
            }
            // After every page, so that a timeout doesn't lose the progress
            self.save(album.id, uploaders.clone());
            if done {
                return Ok(());
            }
        }
    }
}

/// Makes the files look like they're from the app's own server: replaces the
/// IDs, sets the uploaders as owners, and hides files of ignored uploaders.
async fn app_files(
    s: &AppState,
    album: &ExternalAlbum,
    user: &User,
    files: &mut [File],
) -> Result<(), Report> {
    let collection_key = parse_collection_key(&album.link.collection_key)?;
    let ignored = s.db.ignored_uploaders(user.id).await?;
    let host = api_host(album)?;

    for file in files {
        let name = logged_uploader_name(album, file, &collection_key);
        // Not left out, because the apps stop at an empty page
        file.is_deleted |= name.as_ref().is_some_and(|name| is_ignored(name, &ignored));
        file.owner_id = name.map_or(EXTERNAL_ID_BASE, |name| {
            uploader_id(&uploader_email(&name, &host))
        });
        file.collection_id = album.ente_id();
        file.id = encode_file_id(album.id, file.id)?;
    }
    Ok(())
}

fn seal_collection_key(
    collection_key: &str,
    user: &User,
    accepts_pq: bool,
    album_id: i64,
) -> Result<pq::SealedCopies, Report> {
    let key = parse_collection_key(collection_key)?;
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
    s: &AppState,
    album: &ExternalAlbum,
    user: &User,
    accepts_pq: bool,
) -> Result<Collection, Report> {
    let mut collection = timeout(
        EXTERNAL_TIMEOUT,
        external_collection(&s.ente_http, &album.link.api_url, &album.link.access_token),
    )
    .await
    .context("External server timed out")??;

    let host = api_host(album)?;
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

    // The apps look up the names of uploaders in the sharees
    let update = s
        .uploaders
        .update(&s.ente_http, album, collection.updation_time);
    match timeout(EXTERNAL_TIMEOUT, update).await {
        Ok(Ok(())) => {}
        Ok(Err(err)) => tracing::warn!(%err, album = album.id, "could not get uploaders"),
        Err(_) => tracing::warn!(album = album.id, "getting uploaders timed out"),
    }
    let ignored = s.db.ignored_uploaders(user.id).await?;
    let sharees: Vec<_> = s
        .uploaders
        .known(album.id)
        .names
        .iter()
        .filter(|name| !is_ignored(name, &ignored))
        .map(|name| {
            let email = uploader_email(name, &host);
            json!({ "id": uploader_id(&email), "email": email, "role": "VIEWER" })
        })
        .collect();
    collection.extra.insert("sharees".into(), json!(sharees));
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
    fn finds_uploader_names() {
        use ente_core::crypto::{blob, secretbox};

        let collection_key = Key::generate();
        let file_key = Key::generate();
        let file = |metadata: serde_json::Value| -> File {
            let key = secretbox::encrypt(file_key.as_bytes(), &collection_key);
            let metadata = blob::encrypt_json(&metadata, &file_key).unwrap();
            serde_json::from_value(json!({
                "id": 1, "collectionID": 1, "ownerID": 1, "updationTime": 1,
                "isDeleted": false,
                "encryptedKey": b64::encode(&key.encrypted_data),
                "keyDecryptionNonce": b64::encode(key.nonce.as_bytes()),
                "file": { "decryptionHeader": "" },
                "metadata": { "decryptionHeader": "" },
                "pubMagicMetadata": {
                    "data": b64::encode(&metadata.encrypted_data),
                    "header": b64::encode(metadata.decryption_header.as_bytes()),
                },
            }))
            .unwrap()
        };
        let name = |metadata| uploader_name(&file(metadata), &collection_key).unwrap();

        assert_eq!(
            name(json!({ "uploaderName": " Anna " })).as_deref(),
            Some("Anna")
        );
        assert_eq!(name(json!({ "uploaderName": "" })), None);
        assert_eq!(name(json!({ "w": 1 })), None);
        assert!(uploader_name(&file(json!({})), &Key::generate()).is_err());

        // Must never change, see `uploader_id`
        assert_eq!(uploader_id("Anna@api.example"), 8_414_481_605_523_995);
        assert!(
            (0..1000).all(|n| {
                (EXTERNAL_ID_BASE + 1..1 << 53).contains(&uploader_id(&n.to_string()))
            })
        );

        let ignored = ["Max ".to_owned()];
        assert!(is_ignored("max", &ignored) && !is_ignored("Maxi", &ignored));
    }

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
