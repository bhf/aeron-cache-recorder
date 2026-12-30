//! Subscribes to one cache and queues its updates.

use std::error::Error;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Condvar, Mutex};
use std::time::Duration;
#[cfg(feature = "aeron")]
use std::time::Instant;

use aeron_cache_embedded_client::{
    AeronCacheClient, CacheTransport, CacheUpdateEvent, ConnectionState, CounterUpdateEvent,
};
use chrono::Utc;
use uuid::Uuid;

use crate::model::{CacheKind, RecordingSpec};
use crate::queue::{Event, Queue, CONNECTED, DISCONNECTED};

const MIN_RETRY_DELAY: Duration = Duration::from_millis(500);
const MAX_RETRY_DELAY: Duration = Duration::from_secs(30);
const END_CHECK_INTERVAL: Duration = Duration::from_millis(100);
#[cfg(feature = "aeron")]
const AERON_CONNECT_TIMEOUT: Duration = Duration::from_secs(10);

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

/// Stream `source` into `queue` until `stop`. The first connection is retried here, and so are later ones
/// unless the client does that. Blocks, so it needs a thread of its own.
pub fn run(
    recording: Uuid,
    source: Arc<Source>,
    spec: &RecordingSpec,
    queue: Arc<Queue>,
    stop: &StopSignal,
    on_error: impl Fn(String),
) {
    let mut delay = MIN_RETRY_DELAY;
    while !stop.wait_for(Duration::ZERO) {
        // The client's error type cannot be kept for longer than this statement.
        let result = subscribe(recording, &source, spec, &queue, stop).map_err(|e| e.to_string());
        match result {
            Ok(subscription) if subscription.reconnects => {
                stop.wait();
                break;
            }
            Ok(Subscription { handle, ended, .. }) => {
                while !ended.load(Ordering::Acquire) && !stop.wait_for(END_CHECK_INTERVAL) {}
                // Elsewhere, as it can take seconds to give up on telling a gateway that is gone.
                std::thread::spawn(move || drop(handle));
                delay = MIN_RETRY_DELAY;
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

struct Subscription {
    /// Unsubscribes when dropped.
    handle: Box<dyn std::any::Any + Send>,
    /// Whether the client recovers from a lost connection by itself.
    reconnects: bool,
    /// Set when the connection is lost, if the client does not recover.
    ended: Arc<AtomicBool>,
}

fn subscribe(
    recording: Uuid,
    source: &Arc<Source>,
    spec: &RecordingSpec,
    queue: &Arc<Queue>,
    stop: &StopSignal,
) -> Result<Subscription, Box<dyn Error>> {
    let reconnects = spec.aeron.is_none();
    let ended = Arc::new(AtomicBool::new(false));
    let on_state = Arc::new({
        let (source, queue, ended) = (source.clone(), queue.clone(), ended.clone());
        move |state| {
            if !ended.load(Ordering::Acquire) {
                source.on_state(recording, state, &queue);
                ended.store(
                    !reconnects && state != ConnectionState::Connected,
                    Ordering::Release,
                );
            }
        }
    });
    let push = {
        let (cache_id, queue, ended) = (source.cache_id.clone(), queue.clone(), ended.clone());
        move |event_type, item_key, item_value, request_id| {
            if ended.load(Ordering::Acquire) {
                return;
            }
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
    let push_counter = push.clone();
    let on_update = move |e: CacheUpdateEvent| push(e.event_type, e.item_key, e.item_value, e.request_id);
    let on_counter = move |e: CounterUpdateEvent| {
        let value = e.item_value.map(|v| v.to_string());
        push_counter(e.event_type, e.item_key, value, e.request_id)
    };
    let id = &source.cache_id;

    let Some(url) = &spec.ws_url else {
        let handle = subscribe_aeron(source, spec, on_update, on_counter, on_state, stop)?;
        return Ok(Subscription {
            handle,
            reconnects,
            ended,
        });
    };
    // The first URL is for HTTP commands, which are not used.
    let client = AeronCacheClient::new(String::new(), url.clone());
    let subscription = match spec.kind {
        CacheKind::Cache => {
            client.subscribe_cache_updates_observed(id, false, None, None, Arc::new(on_update), on_state)
        }
        CacheKind::Counter => {
            client.subscribe_counter_updates_observed(id, false, Arc::new(on_counter), on_state)
        }
    }?;
    Ok(Subscription {
        handle: Box::new(subscription),
        reconnects,
        ended,
    })
}

/// The client can recover from a lost connection, but if the gateway did not notice the loss it then sends every
/// update twice. So `run` replaces the client instead.
#[cfg(feature = "aeron")]
fn subscribe_aeron(
    source: &Source,
    spec: &RecordingSpec,
    on_update: impl Fn(CacheUpdateEvent) + Send + Sync + 'static,
    on_counter: impl Fn(CounterUpdateEvent) + Send + Sync + 'static,
    on_state: Arc<dyn Fn(ConnectionState) + Send + Sync>,
    stop: &StopSignal,
) -> Result<Box<dyn std::any::Any + Send>, Box<dyn Error>> {
    use crate::model::AeronMedia;
    use aeron_cache_embedded_client::AeronGatewayClient;

    let aeron = spec.aeron.as_ref().ok_or("no gateway in the spec")?;
    // One for each cache: subscriptions sharing a client also share how fast it can read, and those to the
    // same cache would end each other. A new one for each attempt, as a failed one keeps its handlers.
    let client = match aeron.media {
        AeronMedia::Udp => AeronGatewayClient::connect(&aeron.dir, aeron.host.as_deref().unwrap_or_default()),
        AeronMedia::Ipc => AeronGatewayClient::connect_ipc(&aeron.dir),
    }?;
    let started = Instant::now();
    while !client.await_connected(Duration::from_millis(500)) {
        if stop.wait_for(Duration::ZERO) || started.elapsed() > AERON_CONNECT_TIMEOUT {
            return Err("no response from the Aeron gateway".into());
        }
    }
    let id = &source.cache_id;
    let result = match spec.kind {
        CacheKind::Cache => client.subscribe_observed(id, false, None, None, on_update, on_state.clone()),
        CacheKind::Counter => client.subscribe_counter_observed(id, false, on_counter, on_state.clone()),
    };
    match result {
        // The subscription is dropped first, while the client can still tell the gateway.
        Ok(subscription) => Ok(Box::new((subscription, client))),
        Err(e) => {
            // It reports being connected before it subscribes.
            if source.connected.load(Ordering::Relaxed) {
                on_state(ConnectionState::Disconnected);
            }
            Err(e)
        }
    }
}

/// Only reached for a recording that was made by a build with the `aeron` feature.
#[cfg(not(feature = "aeron"))]
fn subscribe_aeron(
    _: &Source,
    _: &RecordingSpec,
    _: impl Fn(CacheUpdateEvent),
    _: impl Fn(CounterUpdateEvent),
    _: Arc<dyn Fn(ConnectionState) + Send + Sync>,
    _: &StopSignal,
) -> Result<Box<dyn std::any::Any + Send>, Box<dyn Error>> {
    Err("this build does not support Aeron".into())
}

/// Between half of `delay` and all of it, so that recordings do not all retry together.
fn jitter(delay: Duration) -> Duration {
    let random = u32::from(Uuid::new_v4().as_bytes()[0]);
    delay / 2 + delay / 2 * random / 255
}
