//! Stop search and the option lists.

use axum::{
    Json,
    extract::{Path, RawQuery, State},
};
use serde_json::{Value, json};

use super::{AppState, error::ApiError, params::Params};

type JsonResult = Result<Json<Value>, ApiError>;

pub async fn cities(State(state): State<AppState>) -> JsonResult {
    let cities = state.store.run(|db| db.cities()).await?;
    Ok(Json(json!({ "count": cities.len(), "cities": cities })))
}

pub async fn stops(State(state): State<AppState>, RawQuery(query): RawQuery) -> JsonResult {
    let mut params = Params::parse(query.as_deref());
    let text = params.text("q", 100);
    let city = params.optional("city");
    let limit = params.integer_in("limit", 1..=100, 30);
    params.finish()?;

    let search = move |db: &crate::store::Db| {
        let city = city.as_deref().map(str::trim).filter(|c| !c.is_empty());
        db.search_stops(text.trim(), city, limit)
    };
    let stops = state.store.run(search).await?;
    Ok(Json(json!({ "count": stops.len(), "stops": stops })))
}

pub async fn lines(State(state): State<AppState>, RawQuery(query): RawQuery) -> JsonResult {
    let mut params = Params::parse(query.as_deref());
    let stop_id = params.required("stop_id");
    params.finish()?;

    let lines = state.store.run(move |db| db.lines(&stop_id)).await?;
    Ok(Json(json!({ "count": lines.len(), "lines": lines })))
}

pub async fn lines_to(State(state): State<AppState>, RawQuery(query): RawQuery) -> JsonResult {
    let mut params = Params::parse(query.as_deref());
    let stop_id = params.required("stop_id");
    let destination = params.required("destination");
    params.finish()?;

    let find = move |db: &crate::store::Db| db.lines_to(&stop_id, destination.trim());
    let lines = state.store.run(find).await?;
    Ok(Json(json!({ "count": lines.len(), "lines": lines })))
}

pub async fn destinations(State(state): State<AppState>, RawQuery(query): RawQuery) -> JsonResult {
    let mut params = Params::parse(query.as_deref());
    let stop_id = params.required("stop_id");
    params.finish()?;

    let destinations = state.store.run(move |db| db.destinations(&stop_id)).await?;
    Ok(Json(
        json!({ "count": destinations.len(), "destinations": destinations }),
    ))
}

pub async fn route_destinations(
    State(state): State<AppState>,
    Path(route_id): Path<String>,
    RawQuery(query): RawQuery,
) -> JsonResult {
    let mut params = Params::parse(query.as_deref());
    let stop_id = params.required("stop_id");
    params.finish()?;

    let find = move |db: &crate::store::Db| db.route_destinations(&route_id, &stop_id);
    let destinations = state.store.run(find).await?;
    Ok(Json(json!({ "destinations": destinations })))
}
