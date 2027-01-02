//! Small helpers shared by the services.

use axum::Json;
use serde::Serialize;
use serde_json::{Value, to_value};

/// Serializes a response body with every object's keys sorted alphabetically: `serde_json::Value`
/// stores objects in a `BTreeMap` by default, so converting through it sorts nested maps and
/// flattened fields alike.
///
/// The services' response bodies are plain data with string keys, so serialization cannot fail; a
/// failure would be a bug.
pub fn json_response<T: Serialize>(body: T) -> Json<Value> {
    Json(to_value(body).expect("a response body always serializes"))
}
