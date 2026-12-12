mod commands;
mod reconcile;
mod store;
mod worker;

#[cfg(all(test, unix))]
mod tests;

use std::collections::{BTreeMap, HashSet};
use std::path::{Path as FsPath, PathBuf};
use std::sync::{Arc, Mutex};

use anyhow::{Result, ensure};
use axum::body::Body;
use axum::extract::{DefaultBodyLimit, Path, State};
use axum::http::{HeaderMap, Request, StatusCode, header};
use axum::response::{IntoResponse, Response};
use axum::routing::{get, post};
use axum::{Json, Router};
use serde::{Deserialize, Serialize};
use tokio::sync::Notify;
use tower_http::services::ServeFile;

use crate::database::Database;
use crate::operator::{
    Approval, authorized, error, identity, request_key, valid_identity, valid_key,
    validate_approvals,
};
use store::{Job, Store};

#[derive(Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct Config {
    jobs_dir: PathBuf,
    recovery_binary: PathBuf,
    operators: HashSet<String>,
    #[serde(default)]
    approvers: HashSet<String>,
    #[serde(default)]
    approvals_required: ApprovalRequirements,
    plans: BTreeMap<String, Plan>,
}

#[derive(Clone, Deserialize)]
#[serde(default, deny_unknown_fields)]
struct ApprovalRequirements {
    rebuild_projection: usize,
    restore_cluster: usize,
    pause_and_reconcile: usize,
    reopen_ingress: usize,
}

impl Default for ApprovalRequirements {
    fn default() -> Self {
        Self {
            rebuild_projection: 0,
            restore_cluster: 0,
            pause_and_reconcile: 0,
            reopen_ingress: 1,
        }
    }
}

impl ApprovalRequirements {
    fn launch(&self, kind: Kind) -> usize {
        match kind {
            Kind::RebuildProjection => self.rebuild_projection,
            Kind::RestoreCluster => self.restore_cluster,
            Kind::PauseAndReconcile => self.pause_and_reconcile,
        }
    }
}

#[derive(Clone, Debug, Deserialize, PartialEq, Eq, Serialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
enum Source {
    RebuildProjection { archive: Option<PathBuf> },
    RestoreCluster { archive: PathBuf },
    PauseAndReconcile,
}

impl Source {
    fn archive(&self) -> Option<&FsPath> {
        match self {
            Self::RebuildProjection { archive } => archive.as_deref(),
            Self::RestoreCluster { archive } => Some(archive),
            Self::PauseAndReconcile => None,
        }
    }

    fn kind(&self) -> Kind {
        match self {
            Self::RebuildProjection { .. } => Kind::RebuildProjection,
            Self::RestoreCluster { .. } => Kind::RestoreCluster,
            Self::PauseAndReconcile => Kind::PauseAndReconcile,
        }
    }
}

#[derive(Clone, Copy, Debug, Deserialize, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
enum Kind {
    RebuildProjection,
    RestoreCluster,
    PauseAndReconcile,
}

impl Kind {
    fn controls_ingress(self) -> bool {
        matches!(self, Self::RestoreCluster | Self::PauseAndReconcile)
    }
}

#[derive(Clone, Copy)]
enum ApprovalStage {
    Launch,
    Ingress,
}

#[derive(Clone, Debug, Deserialize, PartialEq, Eq, Serialize)]
#[serde(deny_unknown_fields)]
struct Plan {
    venue_config: PathBuf,
    adapter: PathBuf,
    source: Source,
    #[serde(default)]
    review_commands: bool,
}

pub(super) struct Operations {
    config: Config,
    store: Mutex<Store>,
    wake: Notify,
}

impl Operations {
    pub(super) fn open(
        mut config: Config,
        ui_dir: &FsPath,
        database: &Database,
    ) -> Result<Arc<Self>> {
        ensure!(
            !config.operators.is_empty()
                && config
                    .operators
                    .iter()
                    .chain(&config.approvers)
                    .all(|name| valid_identity(name)),
            "configure valid recovery operator identities"
        );
        ensure!(
            !config.plans.is_empty(),
            "configure at least one recovery plan"
        );
        ensure!(
            config.recovery_binary.is_absolute() && config.recovery_binary.is_file(),
            "recovery_binary must be an absolute executable path"
        );
        for (name, plan) in &config.plans {
            ensure!(
                valid_key(name)
                    && plan.venue_config.is_absolute()
                    && plan.adapter.is_absolute()
                    && plan.source.archive().is_none_or(FsPath::is_absolute),
                "recovery plans require a valid name and absolute paths"
            );
            ensure!(
                !plan.review_commands || plan.source.kind().controls_ingress(),
                "command review requires an ingress-controlling recovery plan"
            );
        }
        let requirements = &config.approvals_required;
        for (kind, action, required) in [
            (
                Kind::RebuildProjection,
                "rebuild_projection",
                requirements.rebuild_projection,
            ),
            (
                Kind::RestoreCluster,
                "restore_cluster",
                requirements.restore_cluster,
            ),
            (
                Kind::PauseAndReconcile,
                "pause_and_reconcile",
                requirements.pause_and_reconcile,
            ),
        ] {
            if config.plans.values().any(|plan| plan.source.kind() == kind) {
                validate_approvals(action, required, &config.operators, &config.approvers)?;
            }
        }
        if config
            .plans
            .values()
            .any(|plan| plan.source.kind().controls_ingress())
        {
            validate_approvals(
                "reopen_ingress",
                requirements.reopen_ingress,
                &config.operators,
                &config.approvers,
            )?;
        }
        config.jobs_dir = config.jobs_dir.canonicalize()?;
        ensure!(
            !config.jobs_dir.starts_with(ui_dir.canonicalize()?),
            "recovery jobs must be stored outside the UI directory"
        );
        let store = Store::open(database, &config.jobs_dir)?;
        Ok(Arc::new(Self {
            config,
            store: Mutex::new(store),
            wake: Notify::new(),
        }))
    }
}

#[derive(Serialize)]
struct PlanView<'a> {
    name: &'a str,
    kind: Kind,
}

#[derive(Serialize)]
struct View<'a> {
    can_launch: bool,
    can_approve: bool,
    operator: Option<&'a str>,
    available: bool,
    plans: Vec<PlanView<'a>>,
    jobs: Vec<Arc<Job>>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Launch {
    plan: String,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct IngressApproval {
    reopen_ingress: bool,
}

pub(super) fn routes(operations: Option<Arc<Operations>>) -> Router {
    Router::new()
        .route("/api/recovery", get(view))
        .route("/api/recovery/jobs", post(launch))
        .route("/api/recovery/jobs/{id}", get(job))
        .route("/api/recovery/jobs/{id}/reports/{name}", get(report))
        .route(
            "/api/recovery/jobs/{id}/approve-launch",
            post(approve_launch),
        )
        .route("/api/recovery/jobs/{id}/approve", post(approve))
        .route("/api/recovery/jobs/{id}/reconcile", post(commands::submit))
        .with_state(operations)
        .layer(DefaultBodyLimit::max(4096))
}

fn forbidden() -> Response {
    error(StatusCode::FORBIDDEN, "Recovery permission required")
}

async fn view(State(operations): State<Option<Arc<Operations>>>, headers: HeaderMap) -> Response {
    let Some(operations) = operations else {
        return error(StatusCode::NOT_FOUND, "Recovery controls are disabled");
    };
    let can_launch = authorized(&headers, &operations.config.operators).is_some();
    let can_approve = authorized(&headers, &operations.config.approvers).is_some();
    if !can_launch && !can_approve {
        return forbidden();
    }
    let store = operations.store.lock().expect("recovery store lock");
    let view = View {
        can_launch,
        can_approve,
        operator: identity(&headers),
        available: store.available,
        plans: operations
            .config
            .plans
            .iter()
            .map(|(name, plan)| PlanView {
                name,
                kind: plan.source.kind(),
            })
            .collect(),
        jobs: store.recent(),
    };
    ([(header::CACHE_CONTROL, "no-store")], Json(view)).into_response()
}

async fn job(
    State(operations): State<Option<Arc<Operations>>>,
    headers: HeaderMap,
    Path(id): Path<String>,
) -> Response {
    let Some(operations) = operations else {
        return forbidden();
    };
    if authorized(&headers, &operations.config.operators).is_none()
        && authorized(&headers, &operations.config.approvers).is_none()
    {
        return forbidden();
    }
    let store = operations.store.lock().expect("recovery store lock");
    job_response(store.get(&id), StatusCode::OK)
}

async fn report(
    State(operations): State<Option<Arc<Operations>>>,
    headers: HeaderMap,
    Path((id, name)): Path<(String, String)>,
) -> Response {
    let Some(operations) = operations else {
        return forbidden();
    };
    if authorized(&headers, &operations.config.operators).is_none()
        && authorized(&headers, &operations.config.approvers).is_none()
    {
        return forbidden();
    }
    let (filename, disposition) = match name.as_str() {
        "actual.tsv" => ("actual.tsv", "attachment; filename=actual.tsv"),
        "expected.tsv" => ("expected.tsv", "attachment; filename=expected.tsv"),
        _ => return error(StatusCode::NOT_FOUND, "Recovery report not found"),
    };
    let job = operations
        .store
        .lock()
        .expect("recovery store lock")
        .get(&id);
    if !job.is_ok_and(|job| job.reconciliation.is_some()) {
        return error(StatusCode::NOT_FOUND, "Recovery report not found");
    }
    let path = operations
        .config
        .jobs_dir
        .join(format!("work-{id}"))
        .join(filename);
    match ServeFile::new(path)
        .try_call(Request::new(Body::empty()))
        .await
    {
        Ok(response) if response.status().is_success() => (
            [
                (header::CACHE_CONTROL, "no-store"),
                (header::CONTENT_DISPOSITION, disposition),
            ],
            response,
        )
            .into_response(),
        Ok(response) if response.status() == StatusCode::NOT_FOUND => {
            error(StatusCode::NOT_FOUND, "Recovery report not found")
        }
        _ => error(
            StatusCode::SERVICE_UNAVAILABLE,
            "Recovery report unavailable",
        ),
    }
}

async fn launch(
    State(operations): State<Option<Arc<Operations>>>,
    headers: HeaderMap,
    Json(launch): Json<Launch>,
) -> Response {
    let Some(operations) = operations else {
        return forbidden();
    };
    let Some(operator) = authorized(&headers, &operations.config.operators) else {
        return forbidden();
    };
    let Some(id) = request_key(&headers) else {
        return error(StatusCode::BAD_REQUEST, "Provide a valid Idempotency-Key");
    };
    let Some(plan) = operations.config.plans.get(&launch.plan).cloned() else {
        return error(StatusCode::UNPROCESSABLE_ENTITY, "Unknown recovery plan");
    };
    let id = id.to_owned();
    let operator = operator.to_owned();
    let result = tokio::task::spawn_blocking(move || {
        let job = operations
            .store
            .lock()
            .expect("recovery store lock")
            .launch(id, launch.plan, plan, operator, &operations.config);
        operations.wake.notify_one();
        job
    })
    .await
    .expect("recording recovery request");
    job_response(result, StatusCode::ACCEPTED)
}

async fn approve(
    State(operations): State<Option<Arc<Operations>>>,
    headers: HeaderMap,
    Path(id): Path<String>,
    Json(approval): Json<IngressApproval>,
) -> Response {
    record_approval(
        operations,
        headers,
        id,
        ApprovalStage::Ingress,
        approval.reopen_ingress,
    )
    .await
}

async fn approve_launch(
    State(operations): State<Option<Arc<Operations>>>,
    headers: HeaderMap,
    Path(id): Path<String>,
    Json(approval): Json<Approval>,
) -> Response {
    record_approval(
        operations,
        headers,
        id,
        ApprovalStage::Launch,
        approval.approve,
    )
    .await
}

async fn record_approval(
    operations: Option<Arc<Operations>>,
    headers: HeaderMap,
    id: String,
    stage: ApprovalStage,
    confirmed: bool,
) -> Response {
    let Some(operations) = operations else {
        return forbidden();
    };
    let Some(operator) = authorized(&headers, &operations.config.approvers) else {
        return forbidden();
    };
    if !confirmed {
        let message = match stage {
            ApprovalStage::Launch => "Confirm the recovery launch",
            ApprovalStage::Ingress => "Confirm reopening ingress",
        };
        return error(StatusCode::BAD_REQUEST, message);
    }
    let operator = operator.to_owned();
    let result = tokio::task::spawn_blocking(move || {
        let job = operations
            .store
            .lock()
            .expect("recovery store lock")
            .approve(&id, operator, stage, &operations.config);
        operations.wake.notify_one();
        job
    })
    .await
    .expect("recording recovery approval");
    job_response(result, StatusCode::ACCEPTED)
}

fn job_response(result: Result<Arc<Job>, store::Error>, status: StatusCode) -> Response {
    match result {
        Ok(job) => (status, [(header::CACHE_CONTROL, "no-store")], Json(job)).into_response(),
        Err(store::Error::Missing) => error(StatusCode::NOT_FOUND, "Recovery job not found"),
        Err(store::Error::Conflict(message)) => error(StatusCode::CONFLICT, message),
        Err(store::Error::Unavailable) => error(
            StatusCode::SERVICE_UNAVAILABLE,
            "Recovery job storage is unavailable",
        ),
    }
}
