# Aeron Cache Recorder

![img.png](https://raw.githubusercontent.com/bhf/aeron-cache/refs/heads/main/docs/images/header.png)


[![CI](https://github.com/bhf/aeron-cache-recorder/actions/workflows/ci.yml/badge.svg)](https://github.com/bhf/aeron-cache-recorder/actions/workflows/ci.yml)
[![E2E](https://github.com/bhf/aeron-cache-recorder/actions/workflows/e2e.yml/badge.svg)](https://github.com/bhf/aeron-cache-recorder/actions/workflows/e2e.yml)
[![Release](https://github.com/bhf/aeron-cache-recorder/actions/workflows/release.yml/badge.svg)](https://github.com/bhf/aeron-cache-recorder/actions/workflows/release.yml)

Records the live updates of one or more Aeron caches into Postgres. One process runs many recordings, controlled by a
REST API, a config file or the command line. It connects to the cache's WebSocket or Aeron gateway through the
[`aeron-cache-embedded`](https://github.com/bhf/aeron-cache-embedded) Rust client.

A recording is **the changes seen while connected, not a copy of the cache**. Keys that existed before it started do not
appear until they next change, and changes made during an outage are lost, though the gap itself is recorded. See
[`docs/design.md`](docs/design.md) for how it works and its known limitations.

## Quick start

You need a Rust toolchain, a Postgres database, and an Aeron Cache with its WebSocket gateway enabled. To use its Aeron
gateway instead, see [below](#recording-over-aeron).

```bash
cargo build --release
```

```bash
export DATABASE_URL=postgres://user:password@localhost:5432/recordings
```

```bash
target/release/aeron-cache-recorder serve
```

The tables are created on first use. Start a recording:

```bash
curl -X POST localhost:8080/api/v1/recordings -H 'content-type: application/json' \
  -d '{"name": "orders-audit", "cacheIds": ["orders"], "wsUrl": "ws://localhost:7071"}'
```

The response has the recording's `id`. Its events are in the database:

```sql
SELECT seq, received_at, cache_id, event_type, item_key, item_value
FROM recording_events WHERE recording_id = '...' ORDER BY seq;
```

Its metadata is in the `recordings` table. Labels are part of the `spec` column, so recordings can be found by them:

```sql
SELECT id, name, spec->'labels' AS labels, state, created_at, stopped_at
FROM recordings WHERE spec->'labels'->>'team' = 'orders';
```

## Commands

| Command | |
|---|---|
| `serve [--config recordings.yaml]` | Run the REST API. Resumes recordings that were running when it last ended, and creates those in the [config file](recordings.yaml) that do not exist yet. Only one can run per database. |
| `run --spec recording.yaml` | Make a [single recording](examples/recording.yaml) until Ctrl-C, then print its details. |
| `openapi [--format json]` | Print the OpenAPI document. |

`DATABASE_URL` sets the database, and `RUST_LOG` the log level.

## Container image

Published to `ghcr.io/bhf/aeron-cache-recorder` when a `v*` tag is pushed.

```bash
docker run --rm -p 8080:8080 -e DATABASE_URL=postgres://user:password@db:5432/recordings \
  ghcr.io/bhf/aeron-cache-recorder:latest
```

To use a config file, mount it and pass `serve --config <path>`. In Kubernetes, run one replica and use the `Recreate`
strategy: a new instance waits only 30 seconds for the previous one to finish. `/healthz` and `/readyz` are for probes.

## REST API

```
POST   /api/v1/recordings            create and start
GET    /api/v1/recordings            list, with status
GET    /api/v1/recordings/{id}       one recording, with status
POST   /api/v1/recordings/{id}/stop  stop, keeping the events
DELETE /api/v1/recordings/{id}       delete a stopped recording and its events
GET    /healthz /readyz /metrics /openapi.json /openapi.yaml
```

There is no authentication, so do not expose it beyond a trusted network. The full description is in
[`docs/openapi.yaml`](docs/openapi.yaml).

A recording is described by:

| Field | |
|---|---|
| `cacheIds` | The caches to record |
| `wsUrl` | The WebSocket gateway, such as `ws://localhost:7071` |
| `aeron` | The Aeron gateway, [instead of `wsUrl`](#recording-over-aeron) |
| `kind` | `cache` (default) or `counter` |
| `name` | Optional, and unique across all recordings |
| `labels` | Optional metadata, as string pairs |
| `batch.maxItems`, `batch.maxDelayMs` | Events are written once there are this many (500), or this long after the first (50), whichever is sooner |

## Recording over Aeron

Give a recording `aeron` in place of `wsUrl`:

```yaml
aeron:
  media: udp               # or ipc, if the gateway uses the same media driver
  host: gateway-host       # only for udp
  dir: /dev/shm/aeron      # the media driver's directory, on the recorder's machine
```

An Aeron media driver must be running next to the recorder, with its directory readable and writable by the recorder's
user (65532 in the container image). In Kubernetes, that is usually a sidecar sharing an in-memory `emptyDir`.
The gateway must use its default ports (7075 and 7076) and stream IDs.

The container image supports Aeron. To build it yourself you need clang, libclang and CMake 3.30 or later:

```bash
cargo build --release --features aeron
```

The binary then needs `libaeron.so`, which the build leaves under `target/release/build`, on the library path.

If the media driver stops, the Aeron library ends the whole recorder process, including its WebSocket recordings. Run
it under something that restarts it, and `serve` resumes its recordings.

Compared with WebSocket, a gateway that stops responding is noticed within seconds, and an empty value is recorded as
`NULL`. With version 1.0.8 of the client, a burst of more than about 13,000 updates a second to one cache can lose
some without a marker.

## Events

`event_type` is the cache's own (`ADD_ITEM`, `REMOVE_ITEM`, `CLEAR_CACHE`, `DELETE_CACHE`) or one of these markers:

| Marker | Meaning |
|---|---|
| `CONNECTED` | Streaming from this cache started or resumed. Changes since this cache's previous event may be missing. |
| `DISCONNECTED` | The connection was lost |
| `DROPPED` | The database could not keep up, and `item_value` updates were lost |
| `SKIPPED` | An update could not be stored, as it contained a NUL character |

## Tests

```bash
TEST_DATABASE_URL=postgres://user:password@localhost:5432/postgres cargo test
```

The user must be able to create databases: each test makes its own, and removes it. Without `TEST_DATABASE_URL` the
tests that need a database are skipped.

`scripts/e2e.sh` runs the end-to-end test against a real gateway from
[`aeron-cache-patterns`](https://github.com/bhf/aeron-cache-patterns), on minikube or kind. Set `PATTERN=aeron-gateway` to run it
over Aeron.
