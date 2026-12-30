//! Request handlers.

use std::time::Duration;

use axum::extract::rejection::JsonRejection;
use axum::extract::{Path, State};
use axum::http::{header, StatusCode};
use axum::response::{IntoResponse, Response};
use axum::Json;
use serde::Serialize;
use utoipa::{OpenApi, ToSchema};
use uuid::Uuid;

use crate::model::{Origin, RecordingSpec};
use crate::recorder::{Recorder, RecorderError, RecordingInfo, RecordingState};
use crate::store::StoreError;

/// Every error response has this body.
#[derive(Serialize, ToSchema)]
pub struct ErrorBody {
    pub error: String,
}

pub struct ApiError(StatusCode, String);

impl IntoResponse for ApiError {
    fn into_response(self) -> Response {
        (self.0, Json(ErrorBody { error: self.1 })).into_response()
    }
}

impl From<RecorderError> for ApiError {
    fn from(e: RecorderError) -> Self {
        let status = match &e {
            RecorderError::Invalid(_) => StatusCode::BAD_REQUEST,
            RecorderError::Store(StoreError::NotFound) => StatusCode::NOT_FOUND,
            RecorderError::Store(StoreError::NameTaken | StoreError::StillRecording) => StatusCode::CONFLICT,
            RecorderError::Store(StoreError::Database(e)) => {
                // The details are for the operator, not the caller.
                tracing::error!(error = %e, "request failed");
                return ApiError(
                    StatusCode::SERVICE_UNAVAILABLE,
                    "the database is unavailable".into(),
                );
            }
        };
        ApiError(status, e.to_string())
    }
}

fn parse_id(id: &str) -> Result<Uuid, ApiError> {
    id.parse()
        .map_err(|_| RecorderError::from(StoreError::NotFound).into())
}

/// Create a recording and start it.
///
/// Returns once it is stored. Connecting to the caches happens in the background and is retried until it
/// succeeds; see `status` for how it is going.
#[utoipa::path(
    post,
    path = "/api/v1/recordings",
    tag = "recordings",
    request_body = RecordingSpec,
    responses(
        (status = 201, description = "Created and starting", body = RecordingInfo),
        (status = 400, description = "Invalid spec", body = ErrorBody),
        (status = 409, description = "The name is taken", body = ErrorBody),
        (status = 503, description = "The database is unavailable", body = ErrorBody),
    )
)]
pub async fn create(
    State(recorder): State<Recorder>,
    spec: Result<Json<RecordingSpec>, JsonRejection>,
) -> Result<(StatusCode, Json<RecordingInfo>), ApiError> {
    let Json(spec) = spec.map_err(|e| ApiError(StatusCode::BAD_REQUEST, e.body_text()))?;
    let info = recorder.create(&spec, Origin::Api).await?;
    Ok((StatusCode::CREATED, Json(info)))
}

/// List all recordings, newest first.
#[utoipa::path(
    get,
    path = "/api/v1/recordings",
    tag = "recordings",
    responses(
        (status = 200, description = "All recordings", body = [RecordingInfo]),
        (status = 503, description = "The database is unavailable", body = ErrorBody),
    )
)]
pub async fn list(State(recorder): State<Recorder>) -> Result<Json<Vec<RecordingInfo>>, ApiError> {
    Ok(Json(recorder.list().await?))
}

/// Get one recording.
#[utoipa::path(
    get,
    path = "/api/v1/recordings/{id}",
    tag = "recordings",
    params(("id" = Uuid, Path, description = "Recording ID")),
    responses(
        (status = 200, description = "The recording", body = RecordingInfo),
        (status = 404, description = "No such recording", body = ErrorBody),
        (status = 503, description = "The database is unavailable", body = ErrorBody),
    )
)]
pub async fn get_one(
    State(recorder): State<Recorder>,
    Path(id): Path<String>,
) -> Result<Json<RecordingInfo>, ApiError> {
    Ok(Json(recorder.get(parse_id(&id)?).await?))
}

/// Stop a recording, keeping its events.
///
/// Waits up to 10 seconds for events already received to be stored. Stopping a stopped recording does
/// nothing. A stopped recording cannot be restarted. If the database is unavailable, updates still stop
/// being recorded at once, and the recording is marked stopped when the database returns.
#[utoipa::path(
    post,
    path = "/api/v1/recordings/{id}/stop",
    tag = "recordings",
    params(("id" = Uuid, Path, description = "Recording ID")),
    responses(
        (status = 200, description = "Stopped", body = RecordingInfo),
        (status = 202, description = "Stopping: still storing events", body = RecordingInfo),
        (status = 404, description = "No such recording", body = ErrorBody),
        (status = 503, description = "The database is unavailable", body = ErrorBody),
    )
)]
pub async fn stop(
    State(recorder): State<Recorder>,
    Path(id): Path<String>,
) -> Result<(StatusCode, Json<RecordingInfo>), ApiError> {
    let info = recorder.stop(parse_id(&id)?).await?;
    let status = match info.state {
        RecordingState::Stopped => StatusCode::OK,
        _ => StatusCode::ACCEPTED,
    };
    Ok((status, Json(info)))
}

/// Delete a stopped recording and all its events.
#[utoipa::path(
    delete,
    path = "/api/v1/recordings/{id}",
    tag = "recordings",
    params(("id" = Uuid, Path, description = "Recording ID")),
    responses(
        (status = 204, description = "Deleted"),
        (status = 404, description = "No such recording", body = ErrorBody),
        (status = 409, description = "It has not been stopped", body = ErrorBody),
        (status = 503, description = "The database is unavailable", body = ErrorBody),
    )
)]
pub async fn delete(
    State(recorder): State<Recorder>,
    Path(id): Path<String>,
) -> Result<StatusCode, ApiError> {
    recorder.delete(parse_id(&id)?).await?;
    Ok(StatusCode::NO_CONTENT)
}

/// Whether the process is running.
#[utoipa::path(get, path = "/healthz", tag = "ops", responses((status = 200, body = String)))]
pub async fn healthz() -> &'static str {
    "ok"
}

/// Whether the database can be reached.
#[utoipa::path(
    get,
    path = "/readyz",
    tag = "ops",
    responses((status = 200, body = String), (status = 503, body = ErrorBody))
)]
pub async fn readyz(State(recorder): State<Recorder>) -> Result<&'static str, ApiError> {
    let ping = tokio::time::timeout(Duration::from_secs(2), recorder.store().ping());
    match ping.await {
        Ok(Ok(())) => Ok("ok"),
        _ => Err(ApiError(
            StatusCode::SERVICE_UNAVAILABLE,
            "the database is unavailable".into(),
        )),
    }
}

/// Metrics for the recordings running in this process, in Prometheus text format.
#[utoipa::path(get, path = "/metrics", tag = "ops", responses((status = 200, body = String)))]
pub async fn metrics(State(recorder): State<Recorder>) -> impl IntoResponse {
    let body = super::metrics::render(&recorder.statuses());
    ([(header::CONTENT_TYPE, "text/plain; version=0.0.4")], body)
}

pub async fn openapi_yaml() -> Response {
    match super::ApiDoc::openapi().to_yaml() {
        Ok(yaml) => ([(header::CONTENT_TYPE, "application/yaml")], yaml).into_response(),
        Err(e) => ApiError(StatusCode::INTERNAL_SERVER_ERROR, e.to_string()).into_response(),
    }
}
