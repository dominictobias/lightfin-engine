use std::collections::HashSet;

use anyhow::{Result, ensure};
use axum::Json;
use axum::http::{HeaderMap, StatusCode};
use axum::response::{IntoResponse, Response};
use serde::{Deserialize, Serialize};

#[derive(Clone, Deserialize, Serialize)]
pub(crate) struct Decision {
    pub operator: String,
    pub at_ms: u64,
}

impl Decision {
    pub fn now(operator: String) -> Self {
        Self {
            operator,
            at_ms: crate::unix_ms(),
        }
    }
}

#[derive(Clone, Default, Deserialize, Serialize)]
pub(crate) struct Approvals {
    pub required: usize,
    pub decisions: Vec<Decision>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct Approval {
    pub approve: bool,
}

impl Approvals {
    pub fn new(required: usize) -> Self {
        Self {
            required,
            decisions: Vec::new(),
        }
    }

    pub fn ready(&self) -> bool {
        self.decisions.len() >= self.required
    }

    pub fn includes(&self, operator: &str) -> bool {
        self.decisions.iter().any(|vote| vote.operator == operator)
    }

    pub fn record(
        &mut self,
        requester: &str,
        vote: Decision,
    ) -> std::result::Result<(), &'static str> {
        if requester == vote.operator {
            return Err("The requester cannot approve their own action");
        }
        if self.ready() || self.includes(&vote.operator) {
            return Err("This action is no longer awaiting an approval from this operator");
        }
        self.decisions.push(vote);
        Ok(())
    }
}

pub(crate) fn validate_approvals(
    action: &str,
    required: usize,
    requesters: &HashSet<String>,
    approvers: &HashSet<String>,
) -> Result<()> {
    let overlap = usize::from(!requesters.is_disjoint(approvers));
    ensure!(
        required <= approvers.len() - overlap,
        "{action} requires {required} approvals but there are too few eligible approvers"
    );
    Ok(())
}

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
