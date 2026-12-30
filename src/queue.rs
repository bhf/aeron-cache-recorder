//! The bounded queue between a recording's cache subscriptions and its batch writer.
//!
//! Pushing never waits: a slow reader makes the cache gateway queue without limit, so when the database
//! cannot keep up, events are dropped here instead and a `DROPPED` marker takes their place.

use std::collections::{BTreeMap, VecDeque};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use chrono::{DateTime, Utc};
use tokio::sync::Notify;
use tokio::time::Instant;

/// Marker event types, alongside the server's own.
pub const CONNECTED: &str = "CONNECTED";
pub const DISCONNECTED: &str = "DISCONNECTED";
pub const DROPPED: &str = "DROPPED";
pub const SKIPPED: &str = "SKIPPED";

#[derive(Debug, Clone, PartialEq)]
pub struct Event {
    pub cache_id: Arc<str>,
    pub event_type: String,
    pub item_key: Option<String>,
    pub item_value: Option<String>,
    pub request_id: Option<String>,
    pub received_at: DateTime<Utc>,
}

impl Event {
    /// One of the recorder's own events.
    pub fn marker(cache_id: Arc<str>, event_type: &str, item_value: Option<String>) -> Self {
        Self {
            cache_id,
            event_type: event_type.to_string(),
            item_key: None,
            item_value,
            request_id: None,
            received_at: Utc::now(),
        }
    }

    fn size(&self) -> usize {
        let text = [&self.item_key, &self.item_value, &self.request_id];
        std::mem::size_of::<Self>()
            + self.event_type.len()
            + text
                .iter()
                .filter_map(|t| t.as_ref())
                .map(String::len)
                .sum::<usize>()
    }
}

/// How much a queue holds before it starts dropping.
#[derive(Debug, Clone, Copy)]
pub struct Limits {
    pub events: usize,
    pub bytes: usize,
}

impl Default for Limits {
    fn default() -> Self {
        Self {
            events: 100_000,
            bytes: 64 * 1024 * 1024,
        }
    }
}

pub struct Queue {
    limits: Limits,
    state: Mutex<State>,
    changed: Notify,
}

#[derive(Default)]
struct State {
    events: VecDeque<Event>,
    bytes: usize,
    closed: bool,
    /// Events dropped since the queue filled up, by cache. While a cache has an entry here nothing more is
    /// queued for it, so its marker always lands exactly where the lost events would have been.
    dropping: BTreeMap<Arc<str>, u64>,
    dropped_total: u64,
}

impl State {
    fn add(&mut self, event: Event) {
        self.bytes += event.size();
        self.events.push_back(event);
    }

    fn mark_drops(&mut self, cache_id: &Arc<str>) {
        if let Some(count) = self.dropping.remove(cache_id) {
            let count = Some(count.to_string());
            self.add(Event::marker(cache_id.clone(), DROPPED, count));
        }
    }
}

impl Queue {
    pub fn new(limits: Limits) -> Self {
        Self {
            limits,
            state: Mutex::default(),
            changed: Notify::new(),
        }
    }

    /// Queue an update, or count it as dropped if the queue is full. Ignored once closed.
    pub fn push(&self, event: Event) {
        let mut s = self.state.lock().unwrap();
        if s.closed {
            return;
        }
        let full = s.events.len() >= self.limits.events || s.bytes + event.size() > self.limits.bytes;
        // An empty queue takes anything, so that an update larger than the limit is not lost for ever.
        if s.dropping.contains_key(&event.cache_id) || (full && !s.events.is_empty()) {
            *s.dropping.entry(event.cache_id).or_default() += 1;
            s.dropped_total += 1;
            return;
        }
        s.add(event);
        drop(s);
        self.changed.notify_one();
    }

    /// Queue a marker. Never dropped, as markers are what make gaps visible; they are few and small.
    pub fn push_marker(&self, event: Event) {
        let mut s = self.state.lock().unwrap();
        if s.closed {
            return;
        }
        s.mark_drops(&event.cache_id);
        s.add(event);
        drop(s);
        self.changed.notify_one();
    }

    /// Accept nothing more. What is already queued can still be taken.
    pub fn close(&self) {
        self.state.lock().unwrap().closed = true;
        self.changed.notify_one();
    }

    pub fn len(&self) -> usize {
        self.state.lock().unwrap().events.len()
    }

    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    pub fn dropped_total(&self) -> u64 {
        self.state.lock().unwrap().dropped_total
    }

    /// Wait for a batch: `max_items` events, or fewer once `max_delay` has passed since the first was seen
    /// or the queue is closed. `None` once it is closed and empty. For a single consumer.
    pub async fn next_batch(&self, max_items: usize, max_delay: Duration) -> Option<Vec<Event>> {
        let mut deadline = None;
        loop {
            {
                let mut s = self.state.lock().unwrap();
                let due = deadline.is_some_and(|d| Instant::now() >= d);
                if s.events.len() >= max_items || (!s.events.is_empty() && (s.closed || due)) {
                    return Some(Self::take(&mut s, max_items));
                }
                if s.events.is_empty() && s.closed {
                    return None;
                }
                if !s.events.is_empty() && deadline.is_none() {
                    deadline = Some(Instant::now() + max_delay);
                }
            }
            match deadline {
                Some(d) => {
                    let _ = tokio::time::timeout_at(d, self.changed.notified()).await;
                }
                None => self.changed.notified().await,
            }
        }
    }

    fn take(s: &mut State, max_items: usize) -> Vec<Event> {
        let count = s.events.len().min(max_items);
        let batch: Vec<Event> = s.events.drain(..count).collect();
        s.bytes -= batch.iter().map(Event::size).sum::<usize>();
        // There is room again, so record what was lost and start accepting.
        for cache_id in s.dropping.keys().cloned().collect::<Vec<_>>() {
            s.mark_drops(&cache_id);
        }
        batch
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const NOW: Duration = Duration::ZERO;

    fn queue(events: usize, bytes: usize) -> Queue {
        Queue::new(Limits { events, bytes })
    }

    fn add(cache: &str, key: &str) -> Event {
        Event {
            item_key: Some(key.into()),
            ..Event::marker(cache.into(), "ADD_ITEM", Some("v".into()))
        }
    }

    /// `cache:key`, or `cache:TYPE=value` for a marker.
    fn show(events: &[Event]) -> Vec<String> {
        let text = |e: &Event| match &e.item_key {
            Some(k) => format!("{}:{k}", e.cache_id),
            None => {
                let value = e.item_value.as_deref().unwrap_or("");
                format!("{}:{}={value}", e.cache_id, e.event_type)
            }
        };
        events.iter().map(text).collect()
    }

    #[tokio::test]
    async fn drops_are_marked_where_the_events_would_have_been() {
        let q = queue(2, usize::MAX);
        for key in ["1", "2", "3", "4"] {
            q.push(add("a", key));
        }
        q.push(add("b", "5"));
        assert_eq!(q.dropped_total(), 3);

        // Taking one makes room, and from then on events are accepted behind the markers.
        assert_eq!(show(&q.next_batch(1, NOW).await.unwrap()), ["a:1"]);
        assert_eq!(show(&q.next_batch(2, NOW).await.unwrap()), ["a:2", "a:DROPPED=2"]);
        q.push(add("a", "6"));
        q.close();
        let rest = q.next_batch(10, NOW).await.unwrap();
        assert_eq!(show(&rest), ["b:DROPPED=1", "a:6"]);
        assert!(q.next_batch(10, NOW).await.is_none());
    }

    #[tokio::test]
    async fn connection_markers_are_kept_when_full() {
        let q = queue(1, usize::MAX);
        q.push(add("a", "1"));
        q.push(add("a", "2"));
        q.push_marker(Event::marker("a".into(), DISCONNECTED, None));
        let all = q.next_batch(10, NOW).await.unwrap();
        assert_eq!(show(&all), ["a:1", "a:DROPPED=1", "a:DISCONNECTED="]);
    }

    #[tokio::test]
    async fn limits_bytes_but_takes_one_oversized_event() {
        let q = queue(usize::MAX, 10);
        q.push(add("a", "big"));
        q.push(add("a", "lost"));
        assert_eq!(show(&q.next_batch(1, NOW).await.unwrap()), ["a:big"]);
        assert_eq!(show(&q.next_batch(1, NOW).await.unwrap()), ["a:DROPPED=1"]);
    }

    #[tokio::test(start_paused = true)]
    async fn waits_for_a_full_batch_or_the_delay() {
        let q = Arc::new(queue(100, usize::MAX));
        q.push(add("a", "1"));
        let start = Instant::now();
        let delay = Duration::from_millis(50);
        assert_eq!(q.next_batch(2, delay).await.unwrap().len(), 1);
        assert_eq!(start.elapsed(), delay);

        // A second event completes the batch, well before the delay.
        q.push(add("a", "2"));
        let producer = q.clone();
        tokio::spawn(async move {
            tokio::time::sleep(Duration::from_millis(10)).await;
            producer.push(add("a", "3"));
        });
        let start = Instant::now();
        assert_eq!(q.next_batch(2, delay).await.unwrap().len(), 2);
        assert_eq!(start.elapsed(), Duration::from_millis(10));
    }
}
