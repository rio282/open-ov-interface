//! The web page, its assets and the API documentation, embedded in the binary.

use axum::{
    Json,
    extract::State,
    http::header,
    response::{Html, IntoResponse, Response},
};
use serde_json::json;

use super::AppState;

const JAVASCRIPT: &str = "text/javascript; charset=utf-8";
const CSS: &str = "text/css; charset=utf-8";
const HTML: &str = "text/html; charset=utf-8";
const JSON: &str = "application/json";

/// The browser page is opt-in; without it `/` describes the service.
pub async fn home(State(state): State<AppState>) -> Response {
    if !state.web_enabled {
        return Json(json!({
            "service": "OVapi Departure Search API",
            "web_ui_enabled": false,
            "api_docs": "/docs",
        }))
        .into_response();
    }
    let no_cache = [
        (
            header::CACHE_CONTROL,
            "no-store, no-cache, must-revalidate, max-age=0",
        ),
        (header::PRAGMA, "no-cache"),
    ];
    (no_cache, Html(include_str!("../../assets/index.html"))).into_response()
}

fn asset(content_type: &'static str, body: &'static str) -> impl IntoResponse {
    // Assets change with the binary, so browsers must ask again.
    let headers = [
        (header::CONTENT_TYPE, content_type),
        (header::CACHE_CONTROL, "no-cache"),
    ];
    (headers, body)
}

pub async fn main_js() -> impl IntoResponse {
    asset(JAVASCRIPT, include_str!("../../assets/main.js"))
}

pub async fn style_css() -> impl IntoResponse {
    asset(CSS, include_str!("../../assets/style.css"))
}

pub async fn index_html() -> impl IntoResponse {
    asset(HTML, include_str!("../../assets/index.html"))
}

pub async fn openapi() -> impl IntoResponse {
    asset(JSON, include_str!("../../assets/openapi.json"))
}

pub async fn docs() -> impl IntoResponse {
    asset(HTML, include_str!("../../assets/docs.html"))
}

pub async fn redoc() -> impl IntoResponse {
    asset(HTML, include_str!("../../assets/redoc.html"))
}
