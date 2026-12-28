use std::{fs, path::Path};

use rootcause::{Report, prelude::ResultExt};
use serde::{Deserialize, Serialize};

#[derive(Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Config {
    pub upstream_url: String,
}

impl Config {
    pub fn load(path: &Path) -> Result<Self, Report> {
        let raw = fs::read_to_string(path)
            .context("Failed to read config file")
            .attach(format!("Path: {}", path.display()))?;
        let config = toml::from_str(&raw)
            .context("Failed to parse config file")
            .attach(format!("Path: {}", path.display()))?;
        Ok(config)
    }
}
