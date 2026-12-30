//! Writes a recording's queue to the database in batches, retrying until each one is stored.

use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Mutex;
use std::time::Duration;

use uuid::Uuid;

use crate::model::BatchSpec;
use crate::queue::{Event, Queue};
use crate::store::{make_storable, Store};

/// A write that takes longer than this is abandoned and retried, in case the connection is dead.
const WRITE_TIMEOUT: Duration = Duration::from_secs(30);
const MIN_RETRY_DELAY: Duration = Duration::from_millis(100);
const MAX_RETRY_DELAY: Duration = Duration::from_secs(5);

/// Counts since this process started the recording.
#[derive(Default)]
pub struct WriterStats {
    pub written: AtomicU64,
    pub skipped: AtomicU64,
    pub last_error: Mutex<Option<String>>,
}

/// The recording was deleted from the database underneath its writer.
#[derive(Debug)]
pub struct RecordingGone;

/// Write batches from `queue`, numbering events from `next_seq`, until it is closed and empty.
pub async fn run(
    store: &Store,
    id: Uuid,
    mut next_seq: i64,
    batch: BatchSpec,
    queue: &Queue,
    stats: &WriterStats,
) -> Result<(), RecordingGone> {
    while let Some(mut events) = queue.next_batch(batch.max_items, batch.max_delay()).await {
        let skipped = events.iter_mut().filter_map(|e| make_storable(e).then_some(()));
        let skipped = skipped.count() as u64;
        if skipped > 0 {
            tracing::warn!(recording = %id, skipped, "skipped updates containing NUL characters");
        }
        write(store, id, next_seq, &events, stats).await?;
        next_seq += events.len() as i64;
        stats.skipped.fetch_add(skipped, Ordering::Relaxed);
        stats.written.fetch_add(events.len() as u64, Ordering::Relaxed);
    }
    Ok(())
}

async fn write(
    store: &Store,
    id: Uuid,
    first_seq: i64,
    events: &[Event],
    stats: &WriterStats,
) -> Result<(), RecordingGone> {
    let mut delay = MIN_RETRY_DELAY;
    loop {
        let error = match tokio::time::timeout(WRITE_TIMEOUT, store.write(id, first_seq, events)).await {
            Ok(Ok(())) => return Ok(()),
            Ok(Err(e)) => {
                if e.as_database_error()
                    .is_some_and(|d| d.is_foreign_key_violation())
                {
                    return Err(RecordingGone);
                }
                e.to_string()
            }
            Err(_) => format!("write timed out after {WRITE_TIMEOUT:?}"),
        };
        tracing::warn!(recording = %id, error, "could not write a batch, retrying in {delay:?}");
        *stats.last_error.lock().unwrap() = Some(error);
        tokio::time::sleep(delay).await;
        delay = (delay * 2).min(MAX_RETRY_DELAY);
    }
}
