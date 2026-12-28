use axum::{
    body::{Body, to_bytes},
    extract::{Query, Request, State},
    response::Response,
};
use ente_core::{
    crypto::Key,
    http::{Api, ApiConfig, Auth, Http},
    pq,
};
use hyper::StatusCode;
use reqwest::Client;
use rootcause::{Report, prelude::ResultExt};
use serde_json::json;

use crate::{AppState, external::EXTERNAL_ID_BASE, passthrough};

use ente_collections::client::{Collection, Owner};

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
}

pub async fn collections(
    State(s): State<AppState>,
    Query(query): Query<CollectionsQuery>,
    req: Request,
) -> Result<Response, StatusCode> {
    tracing::info!(?req);
    let headers = req.headers().clone();
    let res = passthrough(State(s.clone()), req).await?;
    tracing::info!(?res);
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
    tracing::info!(user_id = user.id, since_time = query.since_time, "user");

    let albums = s.db.external_albums(user.id).await.unwrap_or_else(|err| {
        // Still return the user's own albums
        tracing::error!(%err, "could not load external albums");
        Vec::new()
    });
    let mut external_collections = Vec::new();
    for album in albums {
        // The link gives access to the album, so don't log it
        tracing::info!(id = album.id, "external album");
        let mut collection =
            match external_collection(&s.ente_http, &album.link.api_url, &album.link.access_token)
                .await
            {
                Ok(album_info) => album_info,
                Err(err) => {
                    tracing::error!(%err);
                    return Err(StatusCode::INTERNAL_SERVER_ERROR);
                }
            };
        if collection.updation_time < query.since_time {
            continue;
        }

        collection.id = album.ente_id();
        collection.owner = Owner {
            id: EXTERNAL_ID_BASE,
            extra: serde_json::Map::from_iter([(
                "email".to_owned(),
                json!(format!("external@{}", &album.link.api_url)),
            )]),
        };

        collection.encrypted_key = seal_collection_key(
            &album.link.collection_key,
            &user.public_key,
            album.ente_id(),
        )
        .context("Could not seal key")
        .map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?;
        collection.key_decryption_nonce = None;

        collection.kek_encrypted_key = None;
        collection.kek_key_decryption_nonce = None;
        collection.pq_encrypted_key = None;
        collection.pq_wrapped_encrypted_key = None;

        collection.extra.insert("sharees".into(), json!([]));
        collection.extra.insert("publicURLs".into(), json!([]));

        external_collections.push(collection);
    }
    tracing::info!(external_count = external_collections.len());

    let (parts, body) = res.into_parts();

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
    Ok(Response::from_parts(parts, Body::from(response_data)))
}

fn seal_collection_key(
    collection_key: &str,
    public_key: &str,
    album_id: i64,
) -> Result<Option<String>, Report> {
    let key = bs58::decode(collection_key)
        .into_vec()
        .context("Invalid collection key")?;
    let key = Key::try_from_slice(&key).context("Collection key has wrong length")?;
    let recipient = pq::Recipient::new(public_key, None).context("Invalid public key")?;
    let sealed = pq::seal(
        key.as_bytes(),
        &recipient,
        pq::COLLECTION_KEY,
        &pq::aad(album_id),
    )
    .context("Could not seal collection key")?;
    Ok(sealed.classical)
}

async fn external_collection(
    http: &Http,
    api_url: &str,
    token: &str,
) -> Result<Collection, Report> {
    let mut config = ApiConfig::new(api_url.to_string());
    config.auth = Some(Auth::PublicAlbum {
        access_token: token.to_string(),
        jwt: None,
        link_device: None,
    });
    let api = Api::new(http.clone(), config);

    #[derive(serde::Deserialize)]
    struct Info {
        collection: Collection,
    }

    let info: Info = api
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
