//! The REST API.

pub mod metrics;
pub mod routes;

use axum::routing::{get, post};
use axum::{Json, Router};
use utoipa::OpenApi;

use crate::recorder::Recorder;

/// Generated from the handlers and types. `docs/openapi.yaml` is a copy, kept in step by a test.
#[derive(OpenApi)]
#[openapi(
    paths(
        routes::create,
        routes::list,
        routes::get_one,
        routes::stop,
        routes::delete,
        routes::healthz,
        routes::readyz,
        routes::metrics,
    ),
    tags(
        (name = "recordings", description = "Start, inspect, stop and delete recordings"),
        (name = "ops", description = "Health and metrics"),
    )
)]
pub struct ApiDoc;

pub fn router(recorder: Recorder) -> Router {
    Router::new()
        .route("/api/v1/recordings", post(routes::create).get(routes::list))
        .route(
            "/api/v1/recordings/{id}",
            get(routes::get_one).delete(routes::delete),
        )
        .route("/api/v1/recordings/{id}/stop", post(routes::stop))
        .route("/healthz", get(routes::healthz))
        .route("/readyz", get(routes::readyz))
        .route("/metrics", get(routes::metrics))
        .route("/openapi.json", get(|| async { Json(ApiDoc::openapi()) }))
        .route("/openapi.yaml", get(routes::openapi_yaml))
        .with_state(recorder)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn committed_openapi_document_is_current() {
        let path = concat!(env!("CARGO_MANIFEST_DIR"), "/docs/openapi.yaml");
        let committed = std::fs::read_to_string(path).unwrap_or_default();
        assert!(
            committed.trim_end() == ApiDoc::openapi().to_yaml().unwrap().trim_end(),
            "docs/openapi.yaml is out of date: run `cargo run -- openapi > docs/openapi.yaml`"
        );
    }
}
