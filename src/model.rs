//! The recording spec, shared by the REST API, the config file and `run --spec`.

use std::collections::{BTreeMap, HashSet};
use std::time::Duration;

use serde::{Deserialize, Serialize};
use utoipa::ToSchema;

/// What to record. Stored as submitted, as the recording's metadata.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, ToSchema)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct RecordingSpec {
    /// Optional, but unique across all recordings, including stopped ones.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub name: Option<String>,
    /// Free-form metadata.
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub labels: BTreeMap<String, String>,
    #[serde(default)]
    pub kind: CacheKind,
    /// The caches to record, all of the same `kind`.
    pub cache_ids: Vec<String>,
    /// Base URL of the WebSocket gateway, e.g. `ws://localhost:7071`.
    pub ws_url: String,
    #[serde(default)]
    pub batch: BatchSpec,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Serialize, Deserialize, ToSchema)]
#[serde(rename_all = "snake_case")]
pub enum CacheKind {
    #[default]
    Cache,
    Counter,
}

/// When events are written: at `maxItems`, or `maxDelayMs` after the first one, whichever is sooner.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, ToSchema)]
#[serde(rename_all = "camelCase", default, deny_unknown_fields)]
pub struct BatchSpec {
    /// 1 to 10000.
    pub max_items: usize,
    /// 0 to 60000.
    pub max_delay_ms: u64,
}

impl Default for BatchSpec {
    fn default() -> Self {
        Self {
            max_items: 500,
            max_delay_ms: 50,
        }
    }
}

impl BatchSpec {
    pub fn max_delay(&self) -> Duration {
        Duration::from_millis(self.max_delay_ms)
    }
}

impl RecordingSpec {
    /// Check what the types cannot express. The message is meant for whoever wrote the spec.
    pub fn validate(&self) -> Result<(), String> {
        if self.name.as_deref().is_some_and(|n| n.trim().is_empty()) {
            return Err("name must not be blank".into());
        }
        let metadata = self.name.iter().chain(self.labels.keys());
        if metadata.chain(self.labels.values()).any(|s| has_nul(s)) {
            return Err("name and labels must not contain NUL characters".into());
        }
        if self.cache_ids.is_empty() {
            return Err("cacheIds must name at least one cache".into());
        }
        let mut seen = HashSet::new();
        for id in &self.cache_ids {
            // These would change which endpoint the subscription URL refers to.
            if id.is_empty() || id.contains(|c: char| c.is_control() || " ,/?#%".contains(c)) {
                return Err(format!("invalid cache id {id:?}"));
            }
            if !seen.insert(id) {
                return Err(format!("cache id {id:?} is listed twice"));
            }
        }
        match url::Url::parse(&self.ws_url) {
            Ok(u) if matches!(u.scheme(), "ws" | "wss") && u.has_host() => {
                if u.query().is_some() || u.fragment().is_some() {
                    return Err("wsUrl must not have a query or fragment".into());
                }
                // The spec is stored, and returned by the API.
                if !u.username().is_empty() || u.password().is_some() {
                    return Err("wsUrl must not contain credentials".into());
                }
            }
            _ => return Err("wsUrl must be a ws:// or wss:// URL".into()),
        }
        if !(1..=10_000).contains(&self.batch.max_items) {
            return Err("batch.maxItems must be between 1 and 10000".into());
        }
        if self.batch.max_delay_ms > 60_000 {
            return Err("batch.maxDelayMs must be at most 60000".into());
        }
        Ok(())
    }
}

/// Postgres text cannot hold a NUL character.
pub fn has_nul(s: &str) -> bool {
    s.contains('\0')
}

/// The state of a recording as stored.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, ToSchema, sqlx::Type)]
#[serde(rename_all = "snake_case")]
#[sqlx(type_name = "text", rename_all = "snake_case")]
pub enum StoredState {
    Recording,
    Stopped,
}

/// Who created a recording, which decides whether `serve` resumes it.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, ToSchema, sqlx::Type)]
#[serde(rename_all = "snake_case")]
#[sqlx(type_name = "text", rename_all = "snake_case")]
pub enum Origin {
    Api,
    Config,
    Cli,
}

#[cfg(test)]
mod tests {
    use super::*;

    fn spec(json: &str) -> Result<RecordingSpec, String> {
        let spec: RecordingSpec = serde_json::from_str(json).map_err(|e| e.to_string())?;
        spec.validate().map(|()| spec)
    }

    #[test]
    fn defaults_apply() {
        let s = spec(r#"{"cacheIds":["a"],"wsUrl":"ws://h:7071"}"#).unwrap();
        assert_eq!(s.kind, CacheKind::Cache);
        assert_eq!(s.batch, BatchSpec::default());
        let s = spec(r#"{"cacheIds":["a"],"wsUrl":"ws://h","batch":{"maxItems":7}}"#).unwrap();
        assert_eq!((s.batch.max_items, s.batch.max_delay_ms), (7, 50));
    }

    #[test]
    fn bad_specs_are_rejected() {
        for (json, expected) in [
            (r#"{"cacheIds":[],"wsUrl":"ws://h"}"#, "at least one"),
            (r#"{"cacheIds":["a","a"],"wsUrl":"ws://h"}"#, "twice"),
            (r#"{"cacheIds":["a,b"],"wsUrl":"ws://h"}"#, "invalid cache"),
            (r#"{"cacheIds":["../x"],"wsUrl":"ws://h"}"#, "invalid cache"),
            (r#"{"cacheIds":["a"],"wsUrl":"http://h"}"#, "ws://"),
            (r#"{"cacheIds":["a"],"wsUrl":"ws://u:p@h"}"#, "credentials"),
            (r#"{"cacheIds":["a"],"wsUrl":"ws://h","name":" "}"#, "blank"),
            (
                r#"{"cacheIds":["a"],"wsUrl":"ws://h","batch":{"maxItems":0}}"#,
                "maxItems",
            ),
            (
                r#"{"cacheIds":["a"],"wsUrl":"ws://h","hydrate":true}"#,
                "unknown field",
            ),
        ] {
            let err = spec(json).expect_err(json);
            assert!(err.contains(expected), "{json}: {err}");
        }
    }
}
