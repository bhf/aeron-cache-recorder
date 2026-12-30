//! Starts, stops and reports on recordings.

use std::collections::HashMap;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use serde::Serialize;
use tokio::sync::watch;
use utoipa::ToSchema;
use uuid::Uuid;

use crate::model::{Origin, RecordingSpec, StoredState};
use crate::queue::{Limits, Queue};
use crate::source::{self, Source, StopSignal};
use crate::store::{Recording, Store, StoreError};
use crate::writer::{self, WriterStats};

/// How long to wait for a recording's last events to be stored before reporting that it is still stopping,
/// or giving up on them at shutdown.
const FLUSH_TIMEOUT: Duration = Duration::from_secs(10);

/// A recording's metadata and, if it is running in this process, its live status.
#[derive(Debug, Clone, Serialize, ToSchema)]
#[serde(rename_all = "camelCase")]
pub struct RecordingInfo {
    #[serde(flatten)]
    pub recording: Recording,
    pub state: RecordingState,
    /// Null if the recording is not running in this process.
    pub status: Option<RecordingStatus>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, ToSchema)]
#[serde(rename_all = "snake_case")]
pub enum RecordingState {
    Recording,
    /// No longer receiving updates, but still storing those already received.
    Stopping,
    Stopped,
}

/// Counts are since this process started the recording.
#[derive(Debug, Clone, Serialize, ToSchema)]
#[serde(rename_all = "camelCase")]
pub struct RecordingStatus {
    pub caches: Vec<CacheStatus>,
    /// Events stored, including markers.
    pub written: u64,
    /// Events waiting to be stored.
    pub queued: u64,
    /// Updates lost because the database could not keep up.
    pub dropped: u64,
    /// Updates lost because they could not be stored.
    pub skipped: u64,
    pub last_error: Option<String>,
}

#[derive(Debug, Clone, Serialize, ToSchema)]
#[serde(rename_all = "camelCase")]
pub struct CacheStatus {
    pub cache_id: String,
    pub connected: bool,
    pub reconnects: u64,
}

#[derive(Debug)]
pub enum RecorderError {
    Invalid(String),
    Store(StoreError),
}

impl std::fmt::Display for RecorderError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            RecorderError::Invalid(why) => write!(f, "invalid recording: {why}"),
            RecorderError::Store(e) => e.fmt(f),
        }
    }
}

impl std::error::Error for RecorderError {}

impl<E: Into<StoreError>> From<E> for RecorderError {
    fn from(e: E) -> Self {
        RecorderError::Store(e.into())
    }
}

/// A recording running in this process.
struct Active {
    id: Uuid,
    name: Option<String>,
    sources: Vec<Arc<Source>>,
    queue: Arc<Queue>,
    stats: WriterStats,
    stop: StopSignal,
    /// Whether to mark the recording stopped once everything is stored, as opposed to leaving it to be
    /// resumed.
    stopping: AtomicBool,
    finished: watch::Sender<bool>,
}

impl Active {
    /// Stop receiving updates. The writer finishes by itself once the queue is empty.
    fn halt(&self) {
        self.queue.close();
        self.stop.stop();
    }

    /// Wait for the writer to finish, or `FLUSH_TIMEOUT`. Returns whether it did.
    async fn flushed(&self) -> bool {
        let mut finished = self.finished.subscribe();
        let result = tokio::time::timeout(FLUSH_TIMEOUT, finished.wait_for(|f| *f)).await;
        result.is_ok()
    }

    fn status(&self) -> RecordingStatus {
        let cache = |s: &Arc<Source>| CacheStatus {
            cache_id: s.cache_id.to_string(),
            connected: s.connected.load(Ordering::Relaxed),
            reconnects: s.connects.load(Ordering::Relaxed).saturating_sub(1),
        };
        RecordingStatus {
            caches: self.sources.iter().map(cache).collect(),
            written: self.stats.written.load(Ordering::Relaxed),
            queued: self.queue.len() as u64,
            dropped: self.queue.dropped_total(),
            skipped: self.stats.skipped.load(Ordering::Relaxed),
            last_error: self.stats.last_error.lock().unwrap().clone(),
        }
    }
}

/// The recordings running in this process, and access to all those stored. Clones share the same state.
#[derive(Clone)]
pub struct Recorder {
    store: Store,
    limits: Limits,
    active: Arc<Mutex<HashMap<Uuid, Arc<Active>>>>,
}

impl Recorder {
    pub fn new(store: Store) -> Self {
        Self {
            store,
            limits: Limits::default(),
            active: Arc::default(),
        }
    }

    /// Change how much each recording started from now on queues before dropping updates.
    pub fn with_queue_limits(self, limits: Limits) -> Self {
        Self { limits, ..self }
    }

    pub fn store(&self) -> &Store {
        &self.store
    }

    /// Create a recording and start it. Connecting to the caches happens in the background, and is retried
    /// until it succeeds.
    pub async fn create(&self, spec: &RecordingSpec, origin: Origin) -> Result<RecordingInfo, RecorderError> {
        spec.validate().map_err(RecorderError::Invalid)?;
        let recording = self.store.create(spec, origin).await?;
        self.start(&recording, 0);
        Ok(self.info(recording))
    }

    /// Continue every recording that was running when the last `serve` ended.
    pub async fn resume(&self) -> Result<(), RecorderError> {
        for recording in self.store.resumable().await? {
            let last_seq = self.store.last_seq(recording.id).await?;
            tracing::info!(recording = %recording.id, name = recording.spec.name, last_seq, "resuming");
            self.start(&recording, last_seq);
        }
        Ok(())
    }

    /// Create the recordings in a config file that do not exist yet. Existing ones are left as they are,
    /// whether running or stopped.
    pub async fn create_configured(&self, specs: &[RecordingSpec]) -> Result<(), RecorderError> {
        for spec in specs {
            let Some(name) = &spec.name else {
                return Err(RecorderError::Invalid(
                    "a recording in the config file must have a name".into(),
                ));
            };
            match self.store.find_by_name(name).await? {
                None => {
                    let created = self.create(spec, Origin::Config).await?;
                    tracing::info!(recording = %created.recording.id, name, "created from the config file");
                }
                Some(existing) if *existing.spec != *spec => tracing::warn!(
                    recording = %existing.id,
                    name,
                    "the config file differs from the existing recording, which is unchanged; use a new name to apply it"
                ),
                Some(_) => {}
            }
        }
        Ok(())
    }

    fn start(&self, recording: &Recording, last_seq: i64) {
        let spec = &recording.spec;
        let active = Arc::new(Active {
            id: recording.id,
            name: spec.name.clone(),
            sources: spec
                .cache_ids
                .iter()
                .map(|id| Arc::new(Source::new(id)))
                .collect(),
            queue: Arc::new(Queue::new(self.limits)),
            stats: WriterStats::default(),
            stop: StopSignal::default(),
            stopping: AtomicBool::new(false),
            finished: watch::Sender::new(false),
        });
        self.active.lock().unwrap().insert(recording.id, active.clone());

        for source in &active.sources {
            let (active, source, kind, ws_url) =
                (active.clone(), source.clone(), spec.kind, spec.ws_url.clone());
            // Never joined: connecting can block for longer than anyone should wait for a stop.
            std::thread::spawn(move || {
                let on_error = |e| *active.stats.last_error.lock().unwrap() = Some(e);
                source::run(
                    active.id,
                    source,
                    kind,
                    &ws_url,
                    active.queue.clone(),
                    &active.stop,
                    on_error,
                );
            });
        }

        let (recorder, batch) = (self.clone(), spec.batch);
        tokio::spawn(async move {
            let Active { id, queue, stats, .. } = &*active;
            let result = writer::run(&recorder.store, *id, last_seq + 1, batch, queue, stats).await;
            if result.is_err() {
                tracing::error!(recording = %id, "deleted from the database while recording, stopping");
                active.halt();
            } else if active.stopping.load(Ordering::Acquire) {
                recorder.mark_stopped(*id).await;
            }
            recorder.active.lock().unwrap().remove(id);
            active.finished.send_replace(true);
        });
    }

    async fn mark_stopped(&self, id: Uuid) {
        while let Err(e) = self.store.mark_stopped(id).await {
            tracing::warn!(recording = %id, error = %e, "could not mark the recording stopped, retrying");
            tokio::time::sleep(Duration::from_secs(1)).await;
        }
        tracing::info!(recording = %id, "stopped");
    }

    /// Stop a recording once what it has received is stored. If that takes too long, returns while it is
    /// still `Stopping`. Does nothing to one that is already stopped.
    pub async fn stop(&self, id: Uuid) -> Result<RecordingInfo, RecorderError> {
        let active = self.active.lock().unwrap().get(&id).cloned();
        match active {
            Some(active) => {
                active.stopping.store(true, Ordering::Release);
                active.halt();
                active.flushed().await;
            }
            // Left behind by a `run` that was killed.
            None => self.store.mark_stopped(id).await?,
        }
        self.get(id).await
    }

    pub async fn delete(&self, id: Uuid) -> Result<(), RecorderError> {
        Ok(self.store.delete(id).await?)
    }

    pub async fn get(&self, id: Uuid) -> Result<RecordingInfo, RecorderError> {
        let recording = self.store.get(id).await?.ok_or(StoreError::NotFound)?;
        Ok(self.info(recording))
    }

    pub async fn list(&self) -> Result<Vec<RecordingInfo>, RecorderError> {
        let all = self.store.list().await?;
        Ok(all.into_iter().map(|r| self.info(r)).collect())
    }

    fn info(&self, recording: Recording) -> RecordingInfo {
        let active = self.active.lock().unwrap().get(&recording.id).cloned();
        let state = match (recording.state, &active) {
            (StoredState::Stopped, _) => RecordingState::Stopped,
            (_, Some(a)) if a.stopping.load(Ordering::Acquire) => RecordingState::Stopping,
            _ => RecordingState::Recording,
        };
        RecordingInfo {
            recording,
            state,
            status: active.map(|a| a.status()),
        }
    }

    /// The ID, name and status of each recording running in this process.
    pub fn statuses(&self) -> Vec<(Uuid, Option<String>, RecordingStatus)> {
        let active = self.active.lock().unwrap();
        active
            .values()
            .map(|a| (a.id, a.name.clone(), a.status()))
            .collect()
    }

    /// Wait for a recording to end by itself, which it only does if it is deleted from the database.
    pub async fn ended(&self, id: Uuid) {
        let active = self.active.lock().unwrap().get(&id).cloned();
        if let Some(active) = active {
            let _ = active.finished.subscribe().wait_for(|f| *f).await;
        }
    }

    /// Stop everything, leaving recordings to be resumed. Waits a limited time for the last events to be
    /// stored.
    pub async fn shutdown(&self) {
        let active: Vec<_> = self.active.lock().unwrap().values().cloned().collect();
        active.iter().for_each(|a| a.halt());
        let deadline = tokio::time::Instant::now() + FLUSH_TIMEOUT;
        for a in active {
            if tokio::time::timeout_at(deadline, a.flushed()).await != Ok(true) {
                tracing::error!(recording = %a.id, "shutting down with events not stored");
            }
        }
    }
}
