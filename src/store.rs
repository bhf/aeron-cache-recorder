//! Everything stored in Postgres.

use std::time::Duration;

use anyhow::{Context, Result};
use chrono::{DateTime, Utc};
use serde::Serialize;
use sqlx::postgres::{PgConnectOptions, PgPoolOptions};
use sqlx::types::Json;
use sqlx::{ConnectOptions, Connection, PgConnection, PgPool};
use utoipa::ToSchema;
use uuid::Uuid;

use crate::model::{has_nul, Origin, RecordingSpec, StoredState};
use crate::queue::{Event, SKIPPED};

/// A recording's metadata.
#[derive(Debug, Clone, Serialize, ToSchema, sqlx::FromRow)]
#[serde(rename_all = "camelCase")]
pub struct Recording {
    pub id: Uuid,
    #[schema(value_type = RecordingSpec)]
    pub spec: Json<RecordingSpec>,
    #[serde(skip)]
    pub state: StoredState,
    pub origin: Origin,
    pub created_at: DateTime<Utc>,
    pub stopped_at: Option<DateTime<Utc>>,
}

const COLUMNS: &str = "id, spec, state, origin, created_at, stopped_at";

/// Why a recording could not be created or deleted.
#[derive(Debug)]
pub enum StoreError {
    NameTaken,
    StillRecording,
    NotFound,
    Database(sqlx::Error),
}

impl std::fmt::Display for StoreError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            StoreError::NameTaken => write!(f, "another recording already has this name"),
            StoreError::StillRecording => write!(f, "the recording must be stopped first"),
            StoreError::NotFound => write!(f, "no such recording"),
            StoreError::Database(e) => write!(f, "database error: {e}"),
        }
    }
}

impl std::error::Error for StoreError {}

impl From<sqlx::Error> for StoreError {
    fn from(e: sqlx::Error) -> Self {
        StoreError::Database(e)
    }
}

#[derive(Clone)]
pub struct Store {
    pool: PgPool,
}

impl Store {
    /// Connect, and create or upgrade the schema.
    pub async fn connect(database_url: &str, max_connections: u32) -> Result<Self> {
        let options: PgConnectOptions = database_url.parse().context("invalid DATABASE_URL")?;
        let pool = PgPoolOptions::new()
            .max_connections(max_connections)
            .acquire_timeout(Duration::from_secs(5))
            .connect_with(options.application_name("aeron-cache-recorder"))
            .await
            .context("connecting to the database")?;
        sqlx::migrate!()
            .run(&pool)
            .await
            .context("creating or upgrading the database schema")?;
        Ok(Self { pool })
    }

    pub async fn ping(&self) -> Result<(), sqlx::Error> {
        sqlx::query("SELECT 1").execute(&self.pool).await.map(drop)
    }

    pub async fn create(&self, spec: &RecordingSpec, origin: Origin) -> Result<Recording, StoreError> {
        let recording = Recording {
            id: Uuid::new_v4(),
            spec: Json(spec.clone()),
            state: StoredState::Recording,
            origin,
            created_at: Utc::now(),
            stopped_at: None,
        };
        sqlx::query(
            "INSERT INTO recordings (id, name, spec, state, origin, created_at) VALUES ($1, $2, $3, $4, $5, $6)",
        )
        .bind(recording.id)
        .bind(&spec.name)
        .bind(&recording.spec)
        .bind(recording.state)
        .bind(origin)
        .bind(recording.created_at)
        .execute(&self.pool)
        .await
        .map_err(|e| match e.as_database_error() {
            Some(db) if db.is_unique_violation() => StoreError::NameTaken,
            _ => e.into(),
        })?;
        Ok(recording)
    }

    /// All recordings, newest first.
    pub async fn list(&self) -> Result<Vec<Recording>, sqlx::Error> {
        let sql = format!("SELECT {COLUMNS} FROM recordings ORDER BY created_at DESC, id");
        sqlx::query_as(&sql).fetch_all(&self.pool).await
    }

    pub async fn get(&self, id: Uuid) -> Result<Option<Recording>, sqlx::Error> {
        let sql = format!("SELECT {COLUMNS} FROM recordings WHERE id = $1");
        sqlx::query_as(&sql).bind(id).fetch_optional(&self.pool).await
    }

    pub async fn find_by_name(&self, name: &str) -> Result<Option<Recording>, sqlx::Error> {
        let sql = format!("SELECT {COLUMNS} FROM recordings WHERE name = $1");
        sqlx::query_as(&sql).bind(name).fetch_optional(&self.pool).await
    }

    /// The recordings that `serve` resumes at startup.
    pub async fn resumable(&self) -> Result<Vec<Recording>, sqlx::Error> {
        let sql = format!(
            "SELECT {COLUMNS} FROM recordings WHERE state = 'recording' AND origin <> 'cli' ORDER BY created_at, id"
        );
        sqlx::query_as(&sql).fetch_all(&self.pool).await
    }

    /// Mark a recording stopped. Does nothing if it already is, or no longer exists.
    pub async fn mark_stopped(&self, id: Uuid) -> Result<(), sqlx::Error> {
        sqlx::query("UPDATE recordings SET state = 'stopped', stopped_at = now() WHERE id = $1 AND state = 'recording'")
            .bind(id)
            .execute(&self.pool)
            .await
            .map(drop)
    }

    /// Delete a stopped recording and all its events.
    pub async fn delete(&self, id: Uuid) -> Result<(), StoreError> {
        let deleted = sqlx::query("DELETE FROM recordings WHERE id = $1 AND state = 'stopped'")
            .bind(id)
            .execute(&self.pool)
            .await?
            .rows_affected();
        match deleted {
            0 if self.get(id).await?.is_some() => Err(StoreError::StillRecording),
            0 => Err(StoreError::NotFound),
            _ => Ok(()),
        }
    }

    /// The sequence number of a recording's last event, or 0 if it has none.
    pub async fn last_seq(&self, id: Uuid) -> Result<i64, sqlx::Error> {
        sqlx::query_scalar("SELECT coalesce(max(seq), 0) FROM recording_events WHERE recording_id = $1")
            .bind(id)
            .fetch_one(&self.pool)
            .await
    }

    /// Write `batch` as the events from `first_seq` onwards. Safe to repeat if the outcome of an earlier
    /// attempt is unknown.
    pub async fn write(&self, id: Uuid, first_seq: i64, batch: &[Event]) -> Result<(), sqlx::Error> {
        fn column<'a, T>(batch: &'a [Event], value: impl Fn(&'a Event) -> T) -> Vec<T> {
            batch.iter().map(value).collect()
        }
        sqlx::query(
            "INSERT INTO recording_events \
             (recording_id, seq, cache_id, event_type, item_key, item_value, request_id, received_at) \
             SELECT $1, * FROM unnest($2::bigint[], $3::text[], $4::text[], $5::text[], $6::text[], $7::text[], $8::timestamptz[]) \
             ON CONFLICT (recording_id, seq) DO NOTHING",
        )
        .bind(id)
        .bind((first_seq..).take(batch.len()).collect::<Vec<i64>>())
        .bind(column(batch, |e| &*e.cache_id))
        .bind(column(batch, |e| e.event_type.as_str()))
        .bind(column(batch, |e| e.item_key.as_deref()))
        .bind(column(batch, |e| e.item_value.as_deref()))
        .bind(column(batch, |e| e.request_id.as_deref()))
        .bind(column(batch, |e| e.received_at))
        .execute(&self.pool)
        .await
        .map(drop)
    }

    /// Become the only `serve` on this database, waiting up to `patience` for another to finish.
    pub async fn lock(&self, patience: Duration) -> Result<ServeLock> {
        let deadline = tokio::time::Instant::now() + patience;
        loop {
            if let Some(lock) = self.try_lock().await? {
                return Ok(lock);
            }
            if tokio::time::Instant::now() >= deadline {
                anyhow::bail!("another aeron-cache-recorder is already serving this database");
            }
            tokio::time::sleep(Duration::from_millis(500)).await;
        }
    }

    async fn try_lock(&self) -> Result<Option<ServeLock>, sqlx::Error> {
        // On its own connection, as the lock lasts as long as the session that took it.
        let mut connection = self.pool.connect_options().connect().await?;
        let locked: bool = sqlx::query_scalar("SELECT pg_try_advisory_lock($1)")
            .bind(SERVE_LOCK)
            .fetch_one(&mut connection)
            .await?;
        Ok(locked.then(|| ServeLock {
            store: self.clone(),
            connection,
        }))
    }
}

/// Arbitrary, but fixed: identifies the lock within the database.
const SERVE_LOCK: i64 = 0x6163_7265_636f_7264;
const CHECK_INTERVAL: Duration = Duration::from_secs(5);

/// Held by the one `serve` process allowed per database.
pub struct ServeLock {
    store: Store,
    connection: PgConnection,
}

impl ServeLock {
    /// Keep the lock, taking it again if the connection is lost. Returns only if another process has it.
    pub async fn hold(mut self) {
        // The server may take a while to notice that our old session is gone, and it holds the lock until then.
        const PATIENCE: u32 = 6;
        let mut refusals = 0;
        loop {
            tokio::time::sleep(CHECK_INTERVAL).await;
            if refusals == 0 {
                let alive = tokio::time::timeout(CHECK_INTERVAL, self.connection.ping()).await;
                if matches!(alive, Ok(Ok(()))) {
                    continue;
                }
            }
            match self.store.try_lock().await {
                Ok(Some(lock)) => {
                    self = lock;
                    refusals = 0;
                }
                Ok(None) if refusals == PATIENCE => return,
                Ok(None) => refusals += 1,
                Err(e) => tracing::warn!(error = %e, "cannot reach the database to renew the serve lock"),
            }
        }
    }
}

/// Replace an event that Postgres cannot store with a `SKIPPED` marker, keeping what identifies it.
/// Returns whether it did.
pub fn make_storable(event: &mut Event) -> bool {
    let text = [&event.item_key, &event.item_value, &event.request_id];
    let bad = |t: &Option<String>| t.as_deref().is_some_and(has_nul);
    if !text.into_iter().any(bad) && !has_nul(&event.event_type) {
        return false;
    }
    let key = event.item_key.take().filter(|k| !has_nul(k));
    let received_at = event.received_at;
    *event = Event::marker(event.cache_id.clone(), SKIPPED, None);
    event.item_key = key;
    event.received_at = received_at;
    true
}
