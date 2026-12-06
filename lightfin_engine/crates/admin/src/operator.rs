use std::collections::HashSet;

use axum::Json;
use axum::http::{HeaderMap, StatusCode};
use axum::response::{IntoResponse, Response};

pub(crate) fn valid_identity(name: &str) -> bool {
    !name.is_empty()
        && name.trim() == name
        && name.len() <= 256
        && name.bytes().all(|byte| (b' '..=b'~').contains(&byte))
}

pub(crate) fn identity(headers: &HeaderMap) -> Option<&str> {
    let mut identities = headers.get_all("x-lightfin-operator").iter();
    let identity = identities.next()?.to_str().ok()?;
    identities.next().is_none().then_some(identity)
}

pub(crate) fn authorized<'a>(
    headers: &'a HeaderMap,
    operators: &HashSet<String>,
) -> Option<&'a str> {
    identity(headers).filter(|identity| operators.contains(*identity))
}

pub(crate) fn valid_key(key: &str) -> bool {
    !key.is_empty()
        && key.len() <= 64
        && key
            .bytes()
            .all(|byte| byte.is_ascii_alphanumeric() || matches!(byte, b'-' | b'_'))
}

pub(crate) fn request_key(headers: &HeaderMap) -> Option<&str> {
    let mut keys = headers.get_all("idempotency-key").iter();
    let key = keys.next()?.to_str().ok()?;
    (keys.next().is_none() && valid_key(key)).then_some(key)
}

pub(crate) fn error(status: StatusCode, message: &str) -> Response {
    (status, Json(serde_json::json!({ "error": message }))).into_response()
}
