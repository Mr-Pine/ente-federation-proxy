use rootcause::{Report, bail};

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
const FILE_ID_RANGE: i64 = 100_000_000_000;
/// Keeps IDs within JavaScript's safe integers
const MAX_ALBUM_ID: i64 = ((1 << 53) - EXTERNAL_ID_BASE) / FILE_ID_RANGE - 1;

impl ExternalAlbum {
    pub fn ente_id(&self) -> i64 {
        return self.id + EXTERNAL_ID_BASE;
    }

    pub fn from_ente_id(ente_id: i64) -> i64 {
        return ente_id - EXTERNAL_ID_BASE;
    }
}

pub fn encode_file_id(album_id: i64, remote_id: i64) -> Result<i64, Report> {
    if !(0..FILE_ID_RANGE).contains(&remote_id) {
        bail!("External file ID {remote_id} is out of range");
    }
    if !(1..=MAX_ALBUM_ID).contains(&album_id) {
        bail!("External album ID {album_id} is out of range");
    }
    Ok(EXTERNAL_ID_BASE + album_id * FILE_ID_RANGE + remote_id)
}

/// Album ID and remote file ID, `None` for Ente's own files
pub fn decode_file_id(id: i64) -> Option<(i64, i64)> {
    (id > EXTERNAL_ID_BASE).then(|| {
        let id = id - EXTERNAL_ID_BASE;
        (id / FILE_ID_RANGE, id % FILE_ID_RANGE)
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn file_ids_round_trip() {
        let id = encode_file_id(12, 10_000_000).unwrap();
        assert_eq!(decode_file_id(id), Some((12, 10_000_000)));
        assert_eq!(decode_file_id(10_000_000), None);
        assert!(encode_file_id(12, FILE_ID_RANGE).is_err());

        let max = encode_file_id(MAX_ALBUM_ID, FILE_ID_RANGE - 1).unwrap();
        assert!(max < 1 << 53);
        assert!(encode_file_id(MAX_ALBUM_ID + 1, 0).is_err());
        assert!(encode_file_id(0, 0).is_err());
    }
}
