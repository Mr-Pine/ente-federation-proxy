/// The parts of a public album link, `https://<albums app>/?t=<token>#<key>`.
///
/// Anyone with the token and key can open the album, so don't log them.
#[derive(Clone, PartialEq, Eq, Debug)]
pub struct AlbumLink {
    /// API server of the album, e.g. `https://api.ente.com`. This is not the
    /// host of the link, which is the albums web app.
    pub api_url: String,
    pub access_token: String,
    /// Encoded as in the link, normally base58
    pub collection_key: String,
}

/// An album on another server that is shown to one of our users.
#[derive(Clone, PartialEq, Eq, Debug)]
pub struct ExternalAlbum {
    pub id: i64,
    /// Ente user ID on the upstream server
    pub user_id: i64,
    pub link: AlbumLink,
}

pub const EXTERNAL_ID_BASE: i64 = 8_000_000_000_000_000;

impl ExternalAlbum {
    pub fn ente_id(&self) -> i64 {
        return self.id + EXTERNAL_ID_BASE
    }
}
