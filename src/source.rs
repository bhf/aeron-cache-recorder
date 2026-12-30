//! Subscribes to one cache and queues its updates.

use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Condvar, Mutex};
use std::time::Duration;

use aeron_cache_embedded_client::{
    AeronCacheClient, CacheSubscription, CacheTransport, CacheUpdateEvent, ConnectionState,
    CounterUpdateEvent,
};
use chrono::Utc;
use uuid::Uuid;

use crate::model::CacheKind;
use crate::queue::{Event, Queue, CONNECTED, DISCONNECTED};

const MIN_RETRY_DELAY: Duration = Duration::from_millis(500);
const MAX_RETRY_DELAY: Duration = Duration::from_secs(30);

/// Tells threads to stop. They can wait for it.
#[derive(Default)]
pub struct StopSignal {
    stopped: Mutex<bool>,
    changed: Condvar,
}

impl StopSignal {
    pub fn stop(&self) {
        *self.stopped.lock().unwrap() = true;
        self.changed.notify_all();
    }

    fn wait(&self) {
        drop(
            self.changed
                .wait_while(self.stopped.lock().unwrap(), |stopped| !*stopped),
        );
    }

    /// Returns whether it is time to stop.
    fn wait_for(&self, limit: Duration) -> bool {
        let guard = self.stopped.lock().unwrap();
        *self
            .changed
            .wait_timeout_while(guard, limit, |stopped| !*stopped)
            .unwrap()
            .0
    }
}

/// The state of one cache's subscription.
pub struct Source {
    pub cache_id: Arc<str>,
    pub connected: AtomicBool,
    pub connects: AtomicU64,
}

impl Source {
    pub fn new(cache_id: &str) -> Self {
        Self {
            cache_id: cache_id.into(),
            connected: AtomicBool::new(false),
            connects: AtomicU64::new(0),
        }
    }

    fn on_state(&self, recording: Uuid, state: ConnectionState, queue: &Queue) {
        let connected = state == ConnectionState::Connected;
        self.connected.store(connected, Ordering::Relaxed);
        let marker = if connected {
            self.connects.fetch_add(1, Ordering::Relaxed);
            tracing::info!(%recording, cache = %self.cache_id, "connected");
            CONNECTED
        } else {
            tracing::warn!(%recording, cache = %self.cache_id, "disconnected, reconnecting");
            DISCONNECTED
        };
        queue.push_marker(Event::marker(self.cache_id.clone(), marker, None));
    }
}

/// Stream `source` into `queue` until `stop`. The first connection is retried here, and later ones by the
/// client. Blocks, so it needs a thread of its own.
pub fn run(
    recording: Uuid,
    source: Arc<Source>,
    kind: CacheKind,
    ws_url: &str,
    queue: Arc<Queue>,
    stop: &StopSignal,
    on_error: impl Fn(String),
) {
    // The first URL is for HTTP commands, which are not used.
    let client = AeronCacheClient::new(String::new(), ws_url.to_string());
    let mut delay = MIN_RETRY_DELAY;
    while !stop.wait_for(Duration::ZERO) {
        // The client's error type cannot be kept for longer than this statement.
        let result = subscribe(&client, recording, &source, kind, &queue).map_err(|e| e.to_string());
        match result {
            Ok(subscription) => {
                stop.wait();
                drop(subscription);
                break;
            }
            Err(e) => {
                tracing::warn!(%recording, cache = %source.cache_id, error = e, "could not connect, retrying");
                on_error(format!("connecting to cache {}: {e}", source.cache_id));
                stop.wait_for(jitter(delay));
                delay = (delay * 2).min(MAX_RETRY_DELAY);
            }
        }
    }
    source.connected.store(false, Ordering::Relaxed);
}

fn subscribe(
    client: &AeronCacheClient,
    recording: Uuid,
    source: &Arc<Source>,
    kind: CacheKind,
    queue: &Arc<Queue>,
) -> Result<Box<dyn CacheSubscription>, Box<dyn std::error::Error>> {
    let on_state = Arc::new({
        let (source, queue) = (source.clone(), queue.clone());
        move |state| source.on_state(recording, state, &queue)
    });
    let push = {
        let (cache_id, queue) = (source.cache_id.clone(), queue.clone());
        move |event_type, item_key, item_value, request_id| {
            queue.push(Event {
                cache_id: cache_id.clone(),
                event_type,
                item_key,
                item_value,
                request_id: Some(request_id),
                received_at: Utc::now(),
            })
        }
    };
    let id = &source.cache_id;
    match kind {
        CacheKind::Cache => {
            let handler =
                move |e: CacheUpdateEvent| push(e.event_type, e.item_key, e.item_value, e.request_id);
            client.subscribe_cache_updates_observed(id, false, None, None, Arc::new(handler), on_state)
        }
        CacheKind::Counter => {
            let handler = move |e: CounterUpdateEvent| {
                push(
                    e.event_type,
                    e.item_key,
                    e.item_value.map(|v| v.to_string()),
                    e.request_id,
                )
            };
            client.subscribe_counter_updates_observed(id, false, Arc::new(handler), on_state)
        }
    }
}

/// Between half of `delay` and all of it, so that recordings do not all retry together.
fn jitter(delay: Duration) -> Duration {
    let random = u32::from(Uuid::new_v4().as_bytes()[0]);
    delay / 2 + delay / 2 * random / 255
}
