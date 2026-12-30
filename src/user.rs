use std::{
    collections::HashMap,
    sync::{Arc, Mutex, MutexGuard, PoisonError},
    time::{Duration, Instant},
};

use ente_accounts::{AccountsClient, AccountsClientConfig, KeyAttributes};
use hyper::{HeaderMap, header::HeaderValue};
use rootcause::{Report, prelude::ResultExt, report};
use serde::Deserialize;

const AUTH_TOKEN: &str = "x-auth-token";
/// Tokens are only valid for the app they were issued to, which Ente
/// determines from this header.
const CLIENT_PACKAGE: &str = "x-client-package";
/// How long a token can still be used here after the user logged out.
const CACHE_TTL: Duration = Duration::from_secs(5 * 60);

/// An Ente user on the upstream server.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct User {
    pub id: i64,
    /// Base64. Album keys sealed with this can only be opened by the user.
    pub public_key: String,
    /// Post-quantum counterpart of `public_key`, if the user has one
    pub pq_public_key: Option<String>,
}

/// Resolves auth tokens to Ente users.
///
/// Entries expire after [`CACHE_TTL`], so that upstream regularly checks whether
/// the token is still valid.
#[derive(Clone, Default)]
pub struct Users(Arc<Mutex<Cache>>);

/// Users with the time they were looked up
type Cache = HashMap<HeaderValue, (User, Instant)>;

impl Users {
    pub async fn get(
        &self,
        http: &reqwest::Client,
        upstream: &str,
        headers: &HeaderMap,
    ) -> Result<User, Report> {
        let token = headers
            .get(AUTH_TOKEN)
            .ok_or_else(|| report!("Request has no auth token"))?;

        let cached = self.cache().get(token).cloned();
        if let Some((user, looked_up)) = cached
            && looked_up.elapsed() < CACHE_TTL
        {
            return Ok(user);
        }

        // Before the lookup, so that a slow one doesn't extend the lifetime
        let now = Instant::now();
        let client_package = headers.get(CLIENT_PACKAGE);
        let (id, keys) = tokio::try_join!(
            fetch_id(http, upstream, token, client_package),
            fetch_keys(upstream, token, client_package),
        )?;
        let user = User {
            id,
            public_key: keys.public_key,
            pq_public_key: keys.pq_key_attributes.map(|keys| keys.public_key),
        };
        let mut cache = self.cache();
        cache.retain(|_, (_, looked_up)| looked_up.elapsed() < CACHE_TTL);
        cache.insert(token.clone(), (user.clone(), now));
        Ok(user)
    }

    fn cache(&self) -> MutexGuard<'_, Cache> {
        self.0.lock().unwrap_or_else(PoisonError::into_inner)
    }
}

/// The Ente crates leave the user ID out of their subscription type, so this
/// makes the request itself.
async fn fetch_id(
    http: &reqwest::Client,
    upstream: &str,
    token: &HeaderValue,
    client_package: Option<&HeaderValue>,
) -> Result<i64, Report> {
    #[derive(Deserialize)]
    struct Response {
        subscription: Subscription,
    }
    #[derive(Deserialize)]
    struct Subscription {
        #[serde(rename = "userID")]
        user_id: i64,
    }

    let url = format!("{}/billing/subscription", upstream.trim_end_matches('/'));
    let mut req = http.get(url).header(AUTH_TOKEN, token);
    if let Some(package) = client_package {
        req = req.header(CLIENT_PACKAGE, package);
    }
    let response: Response = req
        .send()
        .await
        .and_then(reqwest::Response::error_for_status)
        .context("Failed to look up user")?
        .json()
        .await
        .context("Failed to parse user lookup response")?;
    Ok(response.subscription.user_id)
}

async fn fetch_keys(
    upstream: &str,
    token: &HeaderValue,
    client_package: Option<&HeaderValue>,
) -> Result<KeyAttributes, Report> {
    let client_package = match client_package {
        Some(package) => package.to_str().context("Invalid client package")?,
        None => "",
    };
    let config = AccountsClientConfig::new(client_package)
        .with_origin(upstream.trim_end_matches('/'))
        .with_auth_token(token.to_str().context("Invalid auth token")?);
    let session = AccountsClient::new(config)
        .context("Failed to create accounts client")?
        .get_session_validity()
        .await
        .context("Failed to look up keys")?;
    session
        .key_attributes
        .ok_or_else(|| report!("User has not set up their keys"))
}

#[cfg(test)]
mod tests {
    use std::sync::atomic::{AtomicUsize, Ordering};

    use axum::{Json, Router, routing::get};
    use hyper::StatusCode;
    use serde_json::{Value, json};
    use tokio::net::TcpListener;

    use super::*;

    /// Mock upstream that knows the tokens "a" (user 1), "b" (user 2) and
    /// "no-keys" (user 3, who hasn't set up keys). Counts requests.
    async fn upstream() -> (String, Arc<AtomicUsize>) {
        fn user_id(headers: &HeaderMap) -> Result<i64, StatusCode> {
            if headers.get(CLIENT_PACKAGE).is_none_or(|p| p != "app") {
                return Err(StatusCode::UNAUTHORIZED);
            }
            match headers[AUTH_TOKEN].as_bytes() {
                b"a" => Ok(1),
                b"b" => Ok(2),
                b"no-keys" => Ok(3),
                _ => Err(StatusCode::UNAUTHORIZED),
            }
        }

        let requests = Arc::new(AtomicUsize::new(0));
        let counter = requests.clone();
        let subscription = move |headers: HeaderMap| async move {
            counter.fetch_add(1, Ordering::SeqCst);
            let id = user_id(&headers)?;
            Ok::<Json<Value>, StatusCode>(Json(
                json!({ "subscription": { "id": 99, "userID": id } }),
            ))
        };
        let counter = requests.clone();
        let session_validity = move |headers: HeaderMap| async move {
            counter.fetch_add(1, Ordering::SeqCst);
            Ok::<Json<Value>, StatusCode>(Json(match user_id(&headers)? {
                3 => json!({ "hasSetKeys": false }),
                id => json!({
                    "hasSetKeys": true,
                    "keyAttributes": {
                        "kekSalt": "",
                        "encryptedKey": "",
                        "keyDecryptionNonce": "",
                        "publicKey": format!("key-{id}"),
                        "encryptedSecretKey": "",
                        "secretKeyDecryptionNonce": "",
                        "memLimit": 1,
                        "opsLimit": 1,
                        "pqKeyAttributes": (id == 2).then(|| json!({
                            "publicKey": "pq-key",
                            "encryptedSecretKey": "",
                            "secretKeyDecryptionNonce": "",
                        })),
                    },
                }),
            }))
        };
        let app = Router::new()
            .route("/billing/subscription", get(subscription))
            .route("/users/session-validity/v2", get(session_validity));
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("http://{}/", listener.local_addr().unwrap());
        tokio::spawn(async move { axum::serve(listener, app).await });
        (url, requests)
    }

    fn headers(token: &'static str) -> HeaderMap {
        let mut headers = HeaderMap::new();
        headers.insert(AUTH_TOKEN, HeaderValue::from_static(token));
        headers.insert(CLIENT_PACKAGE, HeaderValue::from_static("app"));
        headers
    }

    #[tokio::test]
    async fn looks_up_each_token_once() {
        let (url, requests) = upstream().await;
        let (http, users) = (reqwest::Client::new(), Users::default());

        for _ in 0..2 {
            for (token, id) in [("a", 1), ("b", 2)] {
                let user = users.get(&http, &url, &headers(token)).await.unwrap();
                assert_eq!(user.id, id);
                assert_eq!(user.public_key, format!("key-{id}"));
                // Only "b" has one
                assert_eq!(user.pq_public_key, (id == 2).then(|| "pq-key".into()));
            }
        }
        // ID and public key for both users
        assert_eq!(requests.load(Ordering::SeqCst), 4);
    }

    #[tokio::test]
    async fn entries_expire() {
        let (url, requests) = upstream().await;
        let (http, users) = (reqwest::Client::new(), Users::default());
        users.get(&http, &url, &headers("a")).await.unwrap();
        users.get(&http, &url, &headers("b")).await.unwrap();
        assert_eq!(requests.load(Ordering::SeqCst), 4);

        for (_, looked_up) in users.cache().values_mut() {
            *looked_up -= CACHE_TTL;
        }
        users.get(&http, &url, &headers("a")).await.unwrap();
        assert_eq!(requests.load(Ordering::SeqCst), 6);
        // The expired entry of "b" is gone
        assert_eq!(users.cache().len(), 1);
    }

    #[tokio::test]
    async fn failures_are_not_cached() {
        let (url, requests) = upstream().await;
        let (http, users) = (reqwest::Client::new(), Users::default());

        assert!(users.get(&http, &url, &HeaderMap::new()).await.is_err());
        assert_eq!(requests.load(Ordering::SeqCst), 0);

        for token in ["bad", "no-keys"] {
            assert!(users.get(&http, &url, &headers(token)).await.is_err());
            let before = requests.load(Ordering::SeqCst);
            assert!(users.get(&http, &url, &headers(token)).await.is_err());
            assert!(requests.load(Ordering::SeqCst) > before);
        }
    }
}
