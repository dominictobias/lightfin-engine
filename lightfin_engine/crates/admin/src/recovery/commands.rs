use std::collections::HashSet;
use std::ffi::OsStr;
use std::io::Read;
use std::path::Path as FsPath;
use std::sync::Arc;
use std::time::Duration;

use anyhow::{Result, ensure};
use axum::Json;
use axum::extract::{Path, State};
use axum::http::{HeaderMap, StatusCode};
use axum::response::Response;
use serde::{Deserialize, Serialize};

use super::store::{Error, Job, Phase, StoredJob};
use super::worker::{approval_phase, command};
use super::{Operations, authorized, error, forbidden, job_response, request_key, valid_key};
use crate::{Counter, operator::Decision};

#[derive(Clone, Deserialize, Serialize)]
pub(super) struct Review {
    pub revision: String,
    #[serde(flatten)]
    findings: Findings,
}

impl Review {
    pub(super) fn verified(&self) -> bool {
        self.findings.verified && self.findings.mismatches.is_empty()
    }
}

#[derive(Clone, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
struct Findings {
    verified: bool,
    mismatches: Vec<Mismatch>,
}

#[derive(Clone, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
struct Mismatch {
    id: String,
    summary: String,
    venue: String,
    engine: String,
    command: Option<Candidate>,
}

#[derive(Clone, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
struct Candidate {
    gateway_id: u32,
    sequence: Counter,
    next_expected_sequence: Counter,
}

#[derive(Clone, Deserialize, Eq, PartialEq, Serialize)]
#[serde(tag = "action", rename_all = "snake_case", deny_unknown_fields)]
pub(super) enum Request {
    Refresh {
        revision: Option<String>,
    },
    Resubmit {
        revision: String,
        mismatch_id: String,
    },
    Retry {
        action_id: String,
    },
}

impl Request {
    pub(super) fn revision(&self) -> Option<&str> {
        match self {
            Self::Refresh { revision } => revision.as_deref(),
            Self::Resubmit { revision, .. } => Some(revision),
            Self::Retry { .. } => None,
        }
    }
}

#[derive(Clone, Deserialize, Serialize)]
pub(super) struct Action {
    pub id: String,
    pub request: Request,
    pub requested: Decision,
    pub complete: bool,
    pub result: Option<Resubmission>,
    target: Option<Target>,
}

#[derive(Clone, Deserialize, Serialize)]
struct Target {
    dispatch_id: String,
    mismatch_id: String,
    command: Candidate,
}

impl Action {
    pub(super) fn new(
        id: String,
        request: Request,
        operator: String,
        job: &Job,
    ) -> Result<Self, Error> {
        let (target, result) = match &request {
            Request::Refresh { .. } => (None, None),
            Request::Retry { action_id } => {
                let previous = job
                    .review_action
                    .as_ref()
                    .filter(|action| !action.complete && &action.id == action_id)
                    .ok_or(Error::Conflict(
                        "This review action is no longer awaiting retry",
                    ))?;
                (previous.target.clone(), previous.result.clone())
            }
            Request::Resubmit { mismatch_id, .. } => {
                let command = job
                    .command_review
                    .as_ref()
                    .and_then(|review| {
                        review
                            .findings
                            .mismatches
                            .iter()
                            .find(|row| row.id == *mismatch_id)
                    })
                    .and_then(|row| row.command.as_ref())
                    .filter(|command| command.sequence == command.next_expected_sequence)
                    .ok_or(Error::Conflict(
                        "This command is not the next expected sequence",
                    ))?;
                (
                    Some(Target {
                        dispatch_id: id.clone(),
                        mismatch_id: mismatch_id.clone(),
                        command: command.clone(),
                    }),
                    None,
                )
            }
        };
        Ok(Self {
            id,
            request,
            requested: Decision::now(operator),
            complete: false,
            result,
            target,
        })
    }
}

pub(super) async fn submit(
    State(operations): State<Option<Arc<Operations>>>,
    headers: HeaderMap,
    Path(id): Path<String>,
    Json(request): Json<Request>,
) -> Response {
    let Some(operations) = operations else {
        return forbidden();
    };
    let Some(operator) = authorized(&headers, &operations.config.operators) else {
        return forbidden();
    };
    let Some(action_id) = request_key(&headers) else {
        return error(StatusCode::BAD_REQUEST, "Provide a valid Idempotency-Key");
    };
    let action_id = action_id.to_owned();
    let operator = operator.to_owned();
    let result = tokio::task::spawn_blocking(move || {
        let result = operations
            .store
            .lock()
            .expect("recovery store lock")
            .review(&id, action_id, request, operator, &operations.config);
        operations.wake.notify_one();
        result
    })
    .await
    .expect("recording command reconciliation request");
    job_response(result, StatusCode::ACCEPTED)
}

impl Operations {
    pub(super) async fn check_commands(&self, record: &StoredJob, work: &FsPath) -> Result<()> {
        let job = &record.job;
        let action = job.review_action.as_ref();
        if let Some(action) = action
            && let Some(target) = &action.target
            && action.result.is_none()
        {
            let gateway = target.command.gateway_id.to_string();
            let sequence = target.command.sequence.0.to_string();
            let bytes = adapter_output(
                record,
                work,
                [
                    "resubmit-command",
                    &target.dispatch_id,
                    &target.mismatch_id,
                    &gateway,
                    &sequence,
                ],
                4096,
            )
            .await?;
            let result: Resubmission = serde_json::from_slice(&bytes)?;
            let detail = match &result {
                Resubmission::Committed { receipt } => receipt,
                Resubmission::NotSent { reason } => reason,
            };
            ensure!(!detail.trim().is_empty(), "missing resubmission result");
            self.update(&job.id, Phase::CheckingCommands, |job| {
                job.review_action
                    .as_mut()
                    .expect("resubmission action")
                    .result = Some(result);
            })?;
        }

        let bytes = adapter_output(record, work, ["review-commands"], 256 * 1024).await?;
        let findings: Findings = serde_json::from_slice(&bytes)?;
        let mut ids = HashSet::new();
        let mut eligible = HashSet::new();
        for row in &findings.mismatches {
            ensure!(
                valid_key(&row.id) && ids.insert(&row.id),
                "invalid or duplicate mismatch ID"
            );
            ensure!(!row.summary.trim().is_empty(), "missing mismatch summary");
            if let Some(candidate) = &row.command {
                ensure!(
                    candidate.next_expected_sequence.0 > 0
                        && candidate.sequence.0 >= candidate.next_expected_sequence.0,
                    "invalid resubmission sequence"
                );
                if candidate.sequence == candidate.next_expected_sequence {
                    ensure!(
                        eligible.insert(candidate.gateway_id),
                        "multiple next commands for a gateway"
                    );
                }
            }
        }
        let review = Review {
            revision: action.map_or_else(
                || "initial".into(),
                |action| format!("action-{}", action.id),
            ),
            findings,
        };
        let phase = if review.verified() {
            approval_phase(record)
        } else {
            Phase::ReviewingCommands
        };
        self.update(&job.id, phase, |job| {
            job.command_review = Some(review);
            if let Some(action) = &mut job.review_action {
                action.complete = true;
            }
        })
    }
}

#[derive(Clone, Deserialize, Serialize)]
#[serde(tag = "status", rename_all = "snake_case", deny_unknown_fields)]
pub(super) enum Resubmission {
    Committed { receipt: String },
    NotSent { reason: String },
}

async fn adapter_output<'a>(
    record: &StoredJob,
    work: &'a FsPath,
    args: impl IntoIterator<Item = &'a str>,
    limit: u64,
) -> Result<Vec<u8>> {
    let mut args = args.into_iter();
    let operation = args.next().expect("adapter operation");
    let args = [OsStr::new(operation), work.as_os_str()]
        .into_iter()
        .chain(args.map(OsStr::new));
    let scratch = tempfile::tempdir_in(work)?;
    let output = scratch.path().join("output.json");
    tokio::time::timeout(
        Duration::from_secs(120),
        command(&record.plan.adapter, args, work, Some(&output)),
    )
    .await??;
    let mut result = Vec::new();
    tokio::task::spawn_blocking(move || {
        std::fs::File::open(output)?
            .take(limit + 1)
            .read_to_end(&mut result)?;
        ensure!(
            (result.len() as u64) <= limit,
            "adapter output is too large"
        );
        drop(scratch);
        Ok(result)
    })
    .await?
}
