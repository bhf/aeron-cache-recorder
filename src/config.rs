//! The YAML config file for `serve`, and the spec file for `run`.

use std::path::Path;

use anyhow::{Context, Result};
use serde::de::DeserializeOwned;
use serde::Deserialize;

use crate::model::RecordingSpec;

#[derive(Debug, Clone, Default, Deserialize)]
#[serde(rename_all = "camelCase", default, deny_unknown_fields)]
pub struct Config {
    pub server: ServerConfig,
    pub database: DatabaseConfig,
    /// Created at startup unless a recording with the same name exists.
    pub recordings: Vec<RecordingSpec>,
}

#[derive(Debug, Clone, Deserialize)]
#[serde(rename_all = "camelCase", default, deny_unknown_fields)]
pub struct ServerConfig {
    pub rest_addr: String,
}

impl Default for ServerConfig {
    fn default() -> Self {
        Self {
            rest_addr: "0.0.0.0:8080".into(),
        }
    }
}

/// The database URL is not here: it comes from the environment, as it usually holds a password.
#[derive(Debug, Clone, Deserialize)]
#[serde(rename_all = "camelCase", default, deny_unknown_fields)]
pub struct DatabaseConfig {
    pub max_connections: u32,
}

impl Default for DatabaseConfig {
    fn default() -> Self {
        Self { max_connections: 10 }
    }
}

/// Load a [`Config`] or [`RecordingSpec`].
pub fn load<T: DeserializeOwned>(path: &Path) -> Result<T> {
    let text = std::fs::read_to_string(path).with_context(|| format!("reading {}", path.display()))?;
    serde_yaml::from_str(&text).with_context(|| format!("parsing {}", path.display()))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn examples_are_valid() {
        let root = Path::new(env!("CARGO_MANIFEST_DIR"));
        let config: Config = load(&root.join("recordings.yaml")).unwrap();
        assert!(!config.recordings.is_empty());
        for spec in config.recordings {
            spec.validate().unwrap();
        }
        load::<RecordingSpec>(&root.join("examples/recording.yaml"))
            .unwrap()
            .validate()
            .unwrap();
    }
}
