use std::{
    path::Path,
    sync::{Arc, Mutex, PoisonError},
};

use rootcause::{Report, prelude::ResultExt};
use rusqlite::{Connection, OptionalExtension, Row, params};

use crate::external::{AlbumLink, ExternalAlbum};

const SCHEMA: &str = "
CREATE TABLE IF NOT EXISTS external_albums (
    -- AUTOINCREMENT so that the ID of a removed album is never reused
    id                INTEGER PRIMARY KEY AUTOINCREMENT,
    user_id           INTEGER NOT NULL,
    api_url           TEXT    NOT NULL,
    access_token      TEXT    NOT NULL,
    collection_key    TEXT    NOT NULL,
    UNIQUE (user_id, api_url, access_token)
) STRICT;

-- Names a user uploads with. Their photos are hidden from that user.
CREATE TABLE IF NOT EXISTS ignored_uploaders (
    user_id           INTEGER NOT NULL,
    name              TEXT    NOT NULL,
    PRIMARY KEY (user_id, name)
) STRICT;
";

impl ExternalAlbum {
    fn from_row(row: &Row) -> rusqlite::Result<Self> {
        Ok(Self {
            id: row.get("id")?,
            user_id: row.get("user_id")?,
            link: AlbumLink {
                api_url: row.get("api_url")?,
                access_token: row.get("access_token")?,
                collection_key: row.get("collection_key")?,
            },
        })
    }
}

#[derive(Clone)]
pub struct Database(Arc<Mutex<Connection>>);

impl Database {
    pub fn open(path: &Path) -> Result<Self, Report> {
        let conn = Connection::open(path)
            .context("Failed to open database")
            .attach(format!("Path: {}", path.display()))?;
        Self::init(conn)
    }

    fn init(conn: Connection) -> Result<Self, Report> {
        conn.execute_batch(SCHEMA)
            .context("Failed to create database schema")?;
        Ok(Self(Arc::new(Mutex::new(conn))))
    }

    /// Fails if the user already has an album with this API URL and token.
    pub async fn add_external_album(
        &self,
        user_id: i64,
        link: AlbumLink,
    ) -> Result<ExternalAlbum, Report> {
        self.call(move |conn| {
            conn.query_row(
                "INSERT INTO external_albums
                     (user_id, api_url, access_token, collection_key)
                 VALUES (?1, ?2, ?3, ?4)
                 RETURNING *",
                params![
                    user_id,
                    link.api_url,
                    link.access_token,
                    link.collection_key
                ],
                ExternalAlbum::from_row,
            )
        })
        .await
    }

    pub async fn external_albums(&self, user_id: i64) -> Result<Vec<ExternalAlbum>, Report> {
        self.call(move |conn| {
            conn.prepare_cached("SELECT * FROM external_albums WHERE user_id = ?1 ORDER BY id")?
                .query_map([user_id], ExternalAlbum::from_row)?
                .collect()
        })
        .await
    }

    /// `None` if there is no such album or if it belongs to another user. `id` is
    /// the database ID, see [`ExternalAlbum::from_ente_id`].
    pub async fn external_album(
        &self,
        user_id: i64,
        id: i64,
    ) -> Result<Option<ExternalAlbum>, Report> {
        self.call(move |conn| {
            conn.prepare_cached("SELECT * FROM external_albums WHERE user_id = ?1 AND id = ?2")?
                .query_row([user_id, id], ExternalAlbum::from_row)
                .optional()
        })
        .await
    }

    pub async fn ignored_uploaders(&self, user_id: i64) -> Result<Vec<String>, Report> {
        self.call(move |conn| {
            conn.prepare_cached("SELECT name FROM ignored_uploaders WHERE user_id = ?1")?
                .query_map([user_id], |row| row.get(0))?
                .collect()
        })
        .await
    }

    /// rusqlite is blocking, so run queries off the async worker threads.
    async fn call<T: Send + 'static>(
        &self,
        query: impl FnOnce(&Connection) -> rusqlite::Result<T> + Send + 'static,
    ) -> Result<T, Report> {
        let conn = self.0.clone();
        let result = tokio::task::spawn_blocking(move || {
            query(&conn.lock().unwrap_or_else(PoisonError::into_inner))
        })
        .await
        .context("Database task failed")?;
        Ok(result.context("Database query failed")?)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn database() -> Database {
        Database::init(Connection::open_in_memory().unwrap()).unwrap()
    }

    fn link(access_token: &str) -> AlbumLink {
        AlbumLink {
            api_url: "https://api.example".into(),
            access_token: access_token.into(),
            collection_key: "key".into(),
        }
    }

    #[tokio::test]
    async fn albums_are_stored_per_user() {
        let db = database();
        let first = db.add_external_album(1, link("a")).await.unwrap();
        let second = db.add_external_album(2, link("a")).await.unwrap();

        assert_ne!(first.id, second.id);
        assert!(first.link == link("a"));
        assert!(db.external_albums(1).await.unwrap() == [first]);
        assert!(db.external_albums(2).await.unwrap() == [second]);
        assert!(db.external_albums(3).await.unwrap().is_empty());
    }

    #[tokio::test]
    async fn albums_are_only_found_for_their_user() {
        let db = database();
        // Different IDs, so that swapped arguments don't go unnoticed
        let album = db.add_external_album(7, link("a")).await.unwrap();

        assert!(db.external_album(7, album.id).await.unwrap() == Some(album.clone()));
        assert!(db.external_album(8, album.id).await.unwrap().is_none());
        assert!(db.external_album(7, album.id + 1).await.unwrap().is_none());
    }

    #[tokio::test]
    async fn ignored_uploaders_are_per_user() {
        let db = database();
        db.call(|conn| conn.execute("INSERT INTO ignored_uploaders VALUES (1, 'Max')", []))
            .await
            .unwrap();
        assert_eq!(db.ignored_uploaders(1).await.unwrap(), ["Max"]);
        assert!(db.ignored_uploaders(2).await.unwrap().is_empty());
    }

    #[tokio::test]
    async fn duplicate_links_are_rejected() {
        let db = database();
        db.add_external_album(1, link("a")).await.unwrap();
        assert!(db.add_external_album(1, link("a")).await.is_err());
        assert_eq!(db.external_albums(1).await.unwrap().len(), 1);

        // Tokens are only unique per server
        let other_server = AlbumLink {
            api_url: "https://api.other.example".into(),
            ..link("a")
        };
        db.add_external_album(1, other_server).await.unwrap();
        assert_eq!(db.external_albums(1).await.unwrap().len(), 2);
    }
}
