//! Prometheus text format.

use std::fmt::Write;

use uuid::Uuid;

use crate::recorder::RecordingStatus;

type Entry = (Uuid, Option<String>, RecordingStatus);

pub fn render(recordings: &[Entry]) -> String {
    let mut out = String::new();
    let mut per_recording = |name, kind, help, value: fn(&RecordingStatus) -> u64| {
        header(&mut out, name, kind, help);
        for (id, label, status) in recordings {
            let _ = writeln!(out, "{PREFIX}{name}{{{}}} {}", labels(id, label), value(status));
        }
    };
    per_recording(
        "events_written_total",
        "counter",
        "Events stored, including markers.",
        |s| s.written,
    );
    per_recording(
        "events_dropped_total",
        "counter",
        "Updates lost to a full queue.",
        |s| s.dropped,
    );
    per_recording(
        "events_skipped_total",
        "counter",
        "Updates that could not be stored.",
        |s| s.skipped,
    );
    per_recording("events_queued", "gauge", "Events waiting to be stored.", |s| {
        s.queued
    });

    let mut per_cache = |name, kind, help, value: fn(&crate::recorder::CacheStatus) -> u64| {
        header(&mut out, name, kind, help);
        for (id, label, status) in recordings {
            for cache in &status.caches {
                let labels = labels(id, label);
                let cache_id = escape(&cache.cache_id);
                let _ = writeln!(
                    out,
                    "{PREFIX}{name}{{{labels},cache=\"{cache_id}\"}} {}",
                    value(cache)
                );
            }
        }
    };
    per_cache("connected", "gauge", "Whether the cache is connected.", |c| {
        c.connected.into()
    });
    per_cache(
        "reconnects_total",
        "counter",
        "Times the connection was re-established.",
        |c| c.reconnects,
    );
    out
}

const PREFIX: &str = "aeron_cache_recorder_";

fn header(out: &mut String, name: &str, kind: &str, help: &str) {
    let _ = writeln!(out, "# HELP {PREFIX}{name} {help}\n# TYPE {PREFIX}{name} {kind}");
}

fn labels(id: &Uuid, name: &Option<String>) -> String {
    format!(
        "recording=\"{id}\",name=\"{}\"",
        escape(name.as_deref().unwrap_or(""))
    )
}

fn escape(label: &str) -> String {
    label
        .replace('\\', "\\\\")
        .replace('"', "\\\"")
        .replace('\n', "\\n")
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::recorder::CacheStatus;

    #[test]
    fn renders_escaped_labels_and_one_header_per_metric() {
        let status = RecordingStatus {
            caches: vec![CacheStatus {
                cache_id: "a".into(),
                connected: true,
                reconnects: 2,
            }],
            written: 7,
            queued: 0,
            dropped: 0,
            skipped: 0,
            last_error: None,
        };
        let id = Uuid::nil();
        let text = render(&[(id, Some("x\"y".into()), status.clone()), (id, None, status)]);
        let written =
            format!("aeron_cache_recorder_events_written_total{{recording=\"{id}\",name=\"x\\\"y\"}} 7\n");
        assert!(text.contains(&written), "{text}");
        let connected =
            format!("aeron_cache_recorder_connected{{recording=\"{id}\",name=\"\",cache=\"a\"}} 1\n");
        assert!(text.contains(&connected), "{text}");
        assert_eq!(
            text.matches("# TYPE aeron_cache_recorder_connected gauge")
                .count(),
            1
        );
    }
}
