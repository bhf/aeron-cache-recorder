# Aeron Cache Recorder: v1 design

Records the live updates of one or more Aeron caches into Postgres. Each recording has an ID and metadata, stored
alongside its events so that it can be replayed later.

## Scope

| In v1 | Not in v1 |
|---|---|
| Whole-cache streaming over WebSocket or Aeron | SSE, bidi, key filters, patch mode |
| Caches and counter caches | Snapshot hydration, at start or on reconnect |
| Many recordings per process, each of one or more caches | Replay, or reading events back through the API |
| Postgres, one database per deployment | Other databases, partitioning, retention |
| REST API, CLI and config file | Authentication, multiple instances on one database |

### What a recording contains

A recording is the changes seen while connected, not a copy of the cache:

- Keys that existed before the recording started do not appear until they next change.
- Changes made while disconnected are lost. The gap itself is recorded, so a reader can tell.
- Events have no server timestamp or sequence number, so both are assigned on receipt. Order is reliable within a
  cache, and only approximate between caches.
- TTLs are not in the stream. An expiry is recorded as a removal.

## How it works

```
cache subscription (one per cache) ─┐
cache subscription ─────────────────┼─> bounded queue ─> batch writer ─> shared connection pool ─> Postgres
cache subscription ─────────────────┘        one queue and one writer per recording
```

**Source.** Subscriptions use the `aeron-cache-embedded` Rust client (1.0.8 or later), which reconnects by itself and
reports connection changes. Over Aeron the recorder replaces the client when the connection is lost instead. The client
would subscribe again on the same gateway session, and if the gateway had not noticed the loss it would then send every
update twice. Aeron support is a build feature, as it needs a C toolchain.

**Batching.** The writer flushes at `maxItems` events or `maxDelayMs` after the first one, whichever is sooner. Both
are set per recording. A crash loses at most what has not been flushed.

**Retries.** `(recording_id, seq)` is the primary key and inserts use `ON CONFLICT DO NOTHING`, so retrying a batch
whose outcome is unknown cannot duplicate events. Failed writes are retried with backoff until they succeed.

**Slow or unavailable database.** Reading from the cache never waits for the database, because a slow reader makes the
gateway queue without limit. If the queue fills (100,000 events or 64 MiB), new events are dropped, and a `DROPPED` event with the count is
written once there is room.

**Unstorable values.** Postgres text cannot hold a NUL character. An event containing one is replaced by a `SKIPPED`
event, so that one bad value cannot block a recording.

## Database

`serve` and `run` create or upgrade the schema on startup.

```sql
CREATE TABLE recordings (
  id          UUID PRIMARY KEY,
  name        TEXT UNIQUE,
  spec        JSONB NOT NULL,        -- as submitted, including labels
  state       TEXT NOT NULL,         -- recording | stopped
  origin      TEXT NOT NULL,         -- api | config | cli
  created_at  TIMESTAMPTZ NOT NULL,
  stopped_at  TIMESTAMPTZ
);

CREATE TABLE recording_events (
  recording_id UUID NOT NULL REFERENCES recordings ON DELETE CASCADE,
  seq          BIGINT NOT NULL,
  cache_id     TEXT NOT NULL,
  event_type   TEXT NOT NULL,
  item_key     TEXT,
  item_value   TEXT,                 -- counters are stored as decimal text
  request_id   TEXT,
  received_at  TIMESTAMPTZ NOT NULL,
  PRIMARY KEY (recording_id, seq)
);
```

`event_type` is the server's own (`ADD_ITEM`, `REMOVE_ITEM`, `CLEAR_CACHE`, `DELETE_CACHE`) or one of the recorder's
markers, which are ordinary rows so that gaps appear in sequence with the data:

| Marker | Meaning |
|---|---|
| `CONNECTED` | Streaming from this cache started or resumed |
| `DISCONNECTED` | The connection was lost: changes until the next `CONNECTED` are missing |
| `DROPPED` | The queue was full: `item_value` is the number of events lost |
| `SKIPPED` | An event could not be stored: `item_key` is its key, if that could be |

After a restart there is no `DISCONNECTED`, so a `CONNECTED` following anything other than a `DISCONNECTED` for the same
cache also marks a gap.

## API

```
POST   /api/v1/recordings            create and start             201
GET    /api/v1/recordings            list, with status
GET    /api/v1/recordings/:id        one recording, with status
POST   /api/v1/recordings/:id/stop   flush and stop, keeping the data   202 if still flushing after 10 s
DELETE /api/v1/recordings/:id        delete it and its events     409 if still recording
GET    /healthz /readyz /metrics /openapi.json /openapi.yaml
```

```json
{
  "name": "orders-audit",
  "labels": { "team": "orders" },
  "kind": "cache",
  "cacheIds": ["orders", "positions"],
  "wsUrl": "ws://gateway:7071",
  "batch": { "maxItems": 500, "maxDelayMs": 50 }
}
```

In place of `wsUrl`, `"aeron": { "media": "udp", "host": "gateway", "dir": "/dev/shm/aeron" }` uses the Aeron gateway.

`kind` is `cache` (default) or `counter`. `name`, `labels` and `batch` are optional.

Status reports, per cache, whether it is connected, and per recording: events written, queued, dropped and failed,
the number of reconnects, and the last error. These are in memory and restart from zero. `/readyz` checks the
database. `/metrics` is in Prometheus format.

## CLI and configuration

```
aeron-cache-recorder serve [--config recordings.yaml]   REST API, plus recordings from the config
aeron-cache-recorder run --spec recording.yaml          one recording, until Ctrl-C
aeron-cache-recorder openapi [--format json]
```

The database comes from `DATABASE_URL` only. It is never accepted by or returned from the API.

**Restarts.** `serve` resumes every `api` and `config` recording still in the `recording` state, under the same ID. A
config entry must have a name: it is created if the name is new, resumed if it is still recording, and left alone if
it was stopped. Recordings made by `run` belong to that process and are not resumed.

**One instance.** Two instances would both resume the same recordings, so `serve` takes a Postgres advisory lock and
refuses to start if another instance holds it.

## Testing and CI

The same layout as `aeron-cache-bridge`: format, lint and unit tests; an end-to-end job against a gateway from
`aeron-cache-patterns`, with Postgres; and an image published to `ghcr.io` on a `v*` tag. Tests also cut
the cache connection, stop the database, and kill and restart the recorder.

## Known limitations from the server and client

- **Rejected writes can be streamed.** On aeron-cache 0.0.56, writing to a cache that does not exist returns
  `UNKNOWN_CACHE`, but subscribers still receive the `ADD_ITEM`, twice. The recorder cannot tell these from real
  events and would record them. Subscribing to a cache that does not exist also succeeds. This needs a server fix.
- **Silent connection loss.** Over WebSocket, the client only notices a connection that is closed or reset. If the network drops
  traffic without closing it, the recording appears connected but receives nothing.
- **Start of a connection.** The client reports `Connected` when the socket opens, slightly before the server has
  registered the subscription. A change in that window can be missed after the `CONNECTED` marker.
- **Media driver loss.** The Aeron C library ends the process about 10 seconds after its media driver stops. `serve`
  resumes its recordings when restarted, but events not yet written are lost.
- **Bursts over Aeron.** Client 1.0.8 reads at most about 13,000 updates a second per cache, and the gateway discards
  what it cannot deliver. The recorder is not told. Fixed by bhf/aeron-cache-embedded#41, once released.

## Build order

1. Recording into Postgres, with the API, CLI and CI.
2. Restart and failure tests, container image.
3. A deployment pattern in `aeron-cache-patterns`.
