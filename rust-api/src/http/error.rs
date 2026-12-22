use axum::{
    Json,
    http::{StatusCode, header},
    response::{IntoResponse, Response},
};
use serde::Serialize;
use serde_json::{Value, json};

use crate::store::StoreError;

/// Every error leaves the API as `{"detail": ...}`, the format FastAPI uses.
#[derive(Debug)]
pub enum ApiError {
    NotFound(&'static str),
    MethodNotAllowed,
    Invalid(Vec<InvalidParam>),
    Store(StoreError),
    Hibernating,
}

/// One entry of FastAPI's validation error list.
#[derive(Debug, PartialEq, Serialize)]
pub struct InvalidParam {
    #[serde(rename = "type")]
    pub kind: &'static str,
    pub loc: [&'static str; 2],
    pub msg: String,
    pub input: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub ctx: Option<Value>,
}

impl From<StoreError> for ApiError {
    fn from(error: StoreError) -> Self {
        Self::Store(error)
    }
}

impl IntoResponse for ApiError {
    fn into_response(self) -> Response {
        let (status, detail) = match self {
            Self::NotFound(detail) => (StatusCode::NOT_FOUND, json!(detail)),
            Self::MethodNotAllowed => (StatusCode::METHOD_NOT_ALLOWED, json!("Method Not Allowed")),
            Self::Invalid(errors) => (StatusCode::UNPROCESSABLE_ENTITY, json!(errors)),
            Self::Hibernating => (
                StatusCode::SERVICE_UNAVAILABLE,
                json!("Server is hibernating"),
            ),
            Self::Store(error) => {
                tracing::error!(%error, "timetable query failed");
                match error {
                    StoreError::Busy | StoreError::Timeout => (
                        StatusCode::SERVICE_UNAVAILABLE,
                        json!("Server is busy, try again later"),
                    ),
                    StoreError::Missing(_) | StoreError::Incomplete(..) => (
                        StatusCode::SERVICE_UNAVAILABLE,
                        json!("Timetable database is not available"),
                    ),
                    StoreError::Sqlite(_) | StoreError::Task(_) => (
                        StatusCode::INTERNAL_SERVER_ERROR,
                        json!("Internal Server Error"),
                    ),
                }
            }
        };
        let mut response = (status, Json(json!({ "detail": detail }))).into_response();
        if status == StatusCode::SERVICE_UNAVAILABLE {
            let retry = header::HeaderValue::from_static("5");
            response.headers_mut().insert(header::RETRY_AFTER, retry);
        }
        response
    }
}
