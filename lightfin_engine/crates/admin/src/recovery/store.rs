use std::collections::BTreeMap;
use std::fs::{File, OpenOptions};
use std::path::{Path, PathBuf};
use std::sync::Arc;

use anyhow::{Context, Result, ensure};
use rusqlite::{Connection, TransactionBehavior, params};
use serde::{Deserialize, Serialize};

use super::{ApprovalStage, Config, Kind, Plan, commands, reconcile::Reconciliation, valid_key};
use crate::database::Database;
use crate::operator::{Approvals, Decision};
use crate::unix_ms;

#[derive(Clone, Copy, Debug, Deserialize, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
pub(super) enum Phase {
    AwaitingLaunchApproval,
    Queued,
    PausingIngress,
    Capturing,
    Replaying,
    RebuildingProjection,
    Reconciling,
    StartingIsolated,
    CheckingCommands,
    ReviewingCommands,
    AwaitingApproval,
    Approved,
    ReopeningIngress,
    Complete,
    Mismatch,
    Failed,
    IngressUncertain,
}

impl Phase {
    pub(super) fn active(self) -> bool {
        !matches!(self, Self::Complete | Self::Mismatch | Self::Failed)
    }
}

#[derive(Clone, Deserialize, Serialize)]
pub(super) struct Job {
    pub id: String,
    pub plan: String,
    kind: Kind,
    pub phase: Phase,
    requested: Decision,
    pub launch_approval: Approvals,
    pub ingress_approval: Option<Approvals>,
    updated_at_ms: u64,
    pub wal_sequence: Option<crate::Counter>,
    pub reconciliation: Option<Reconciliation>,
    pub command_review: Option<commands::Review>,
    pub review_action: Option<commands::Action>,
    pub problem: Option<String>,
}

#[derive(Clone, Deserialize, Serialize)]
pub(super) struct StoredJob {
    pub job: Arc<Job>,
    pub plan: Plan,
    recovery_binary: PathBuf,
    jobs_dir: PathBuf,
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    review_requests: BTreeMap<String, commands::Action>,
}

impl StoredJob {
    pub(super) fn matches_config(&self, config: &Config) -> bool {
        config.plans.get(&self.job.plan) == Some(&self.plan)
            && config.recovery_binary == self.recovery_binary
            && config.jobs_dir == self.jobs_dir
    }
}

pub(super) enum Error {
    Missing,
    Conflict(&'static str),
    Unavailable,
}

pub(super) struct Store {
    database: Connection,
    jobs: BTreeMap<String, StoredJob>,
    pub available: bool,
    _database_lock: File,
    _workspace_lock: File,
}

impl Store {
    pub(super) fn open(database: &Database, jobs_dir: &Path) -> Result<Self> {
        let database_lock = lock(&database.directory().join("recovery.lock"))
            .context("locking recovery job database")?;
        let workspace_lock =
            lock(&jobs_dir.join(".lock")).context("locking recovery jobs directory")?;
        let mut database = database.connection()?;
        let transaction = database.transaction_with_behavior(TransactionBehavior::Immediate)?;
        let mut jobs = load_jobs(&transaction)?;
        for record in jobs.values_mut() {
            let interruption = match record.job.phase {
                Phase::Capturing
                | Phase::Replaying
                | Phase::RebuildingProjection
                | Phase::Reconciling
                | Phase::StartingIsolated => Some((
                    Phase::Failed,
                    "Recovery worker interrupted. Check the job workspace.",
                )),
                Phase::PausingIngress => Some((
                    Phase::Failed,
                    "Ingress pause was interrupted. Verify the venue gate or retry the plan.",
                )),
                Phase::ReopeningIngress => Some((
                    Phase::IngressUncertain,
                    "Ingress reopening was interrupted. Verify the ingress state before further recovery.",
                )),
                _ => None,
            };
            if let Some((phase, message)) = interruption {
                let job = Arc::make_mut(&mut record.job);
                job.phase = phase;
                job.problem = Some(message.into());
                job.updated_at_ms = unix_ms();
                persist(&transaction, record)?;
            }
        }
        transaction.commit()?;
        Ok(Self {
            database,
            jobs,
            available: true,
            _database_lock: database_lock,
            _workspace_lock: workspace_lock,
        })
    }

    pub(super) fn get(&self, id: &str) -> Result<Arc<Job>, Error> {
        self.jobs
            .get(id)
            .map(|record| record.job.clone())
            .ok_or(Error::Missing)
    }

    pub(super) fn recent(&self) -> Vec<Arc<Job>> {
        let mut jobs: Vec<_> = self
            .jobs
            .values()
            .map(|record| record.job.clone())
            .collect();
        jobs.sort_unstable_by_key(|job| (job.phase.active(), job.updated_at_ms));
        let active = jobs.iter().filter(|job| job.phase.active()).count();
        jobs.into_iter()
            .rev()
            .take(active.saturating_add(20))
            .collect()
    }

    pub(super) fn next(&self) -> Option<StoredJob> {
        if !self.available {
            return None;
        }
        self.jobs
            .values()
            .filter(|record| {
                matches!(
                    record.job.phase,
                    Phase::Queued | Phase::Approved | Phase::CheckingCommands
                )
            })
            .min_by_key(|record| {
                (
                    record.job.phase != Phase::Approved,
                    record.job.updated_at_ms,
                )
            })
            .cloned()
    }

    pub(super) fn launch(
        &mut self,
        id: String,
        name: String,
        plan: Plan,
        operator: String,
        config: &Config,
    ) -> Result<Arc<Job>, Error> {
        if let Some(record) = self.jobs.get(&id) {
            if record.job.requested.operator == operator && record.job.plan == name {
                return Ok(record.job.clone());
            }
            return Err(Error::Conflict(
                "Idempotency-Key belongs to another recovery request",
            ));
        }
        if self
            .jobs
            .values()
            .any(|record| record.job.plan == name && record.job.phase.active())
        {
            return Err(Error::Conflict(
                "This recovery plan already has an active job",
            ));
        }
        let kind = plan.source.kind();
        if kind.controls_ingress()
            && self
                .jobs
                .values()
                .any(|record| record.job.kind.controls_ingress() && record.job.phase.active())
        {
            return Err(Error::Conflict(
                "Another recovery job already controls venue ingress",
            ));
        }
        let launch_approval = Approvals::new(config.approvals_required.launch(kind));
        let phase = if launch_approval.ready() {
            Phase::Queued
        } else {
            Phase::AwaitingLaunchApproval
        };
        let requested = Decision::now(operator);
        self.save(StoredJob {
            job: Arc::new(Job {
                id,
                plan: name,
                kind,
                phase,
                updated_at_ms: requested.at_ms,
                requested,
                launch_approval,
                ingress_approval: kind
                    .controls_ingress()
                    .then(|| Approvals::new(config.approvals_required.reopen_ingress)),
                wal_sequence: None,
                reconciliation: None,
                command_review: None,
                review_action: None,
                problem: None,
            }),
            plan,
            recovery_binary: config.recovery_binary.clone(),
            jobs_dir: config.jobs_dir.clone(),
            review_requests: BTreeMap::new(),
        })
    }

    pub(super) fn approve(
        &mut self,
        id: &str,
        operator: String,
        stage: ApprovalStage,
        config: &Config,
    ) -> Result<Arc<Job>, Error> {
        let mut record = self.jobs.get(id).cloned().ok_or(Error::Missing)?;
        let matches_config = record.matches_config(config);
        let job = Arc::make_mut(&mut record.job);
        let (approval, awaiting, ready) = match stage {
            ApprovalStage::Launch => (
                &mut job.launch_approval,
                Phase::AwaitingLaunchApproval,
                Phase::Queued,
            ),
            ApprovalStage::Ingress => (
                job.ingress_approval
                    .as_mut()
                    .ok_or(Error::Conflict("This recovery job does not reopen ingress"))?,
                Phase::AwaitingApproval,
                Phase::Approved,
            ),
        };
        if approval.includes(&operator) {
            return Ok(record.job);
        }
        if job.phase != awaiting {
            return Err(Error::Conflict(
                "This recovery step is not awaiting approval",
            ));
        }
        if !matches_config {
            return Err(Error::Conflict(
                "The recovery configuration has changed since this job was launched",
            ));
        }
        let vote = Decision::now(operator);
        job.updated_at_ms = vote.at_ms;
        approval
            .record(&job.requested.operator, vote)
            .map_err(Error::Conflict)?;
        if approval.ready() {
            job.phase = ready;
        }
        self.save(record)
    }

    pub(super) fn update(
        &mut self,
        id: &str,
        phase: Phase,
        update: impl FnOnce(&mut Job),
    ) -> Result<(), Error> {
        let mut record = self.jobs.get(id).cloned().ok_or(Error::Missing)?;
        let job = Arc::make_mut(&mut record.job);
        job.phase = phase;
        job.updated_at_ms = unix_ms();
        update(job);
        if let Some(action) = &job.review_action {
            record
                .review_requests
                .insert(action.id.clone(), action.clone());
        }
        self.save(record)?;
        Ok(())
    }

    pub(super) fn review(
        &mut self,
        id: &str,
        action_id: String,
        request: commands::Request,
        operator: String,
        config: &Config,
    ) -> Result<Arc<Job>, Error> {
        let mut record = self.jobs.get(id).cloned().ok_or(Error::Missing)?;
        if !record.plan.review_commands || !record.matches_config(config) {
            return Err(Error::Conflict(
                "Command review is unavailable for this recovery job",
            ));
        }
        let job = Arc::make_mut(&mut record.job);
        if let Some(existing) = record.review_requests.get(&action_id) {
            if existing.request != request || existing.requested.operator != operator {
                return Err(Error::Conflict(
                    "Idempotency-Key belongs to another review action",
                ));
            }
            return Ok(record.job);
        }
        if job.phase != Phase::ReviewingCommands {
            return Err(Error::Conflict("This job is not awaiting reconciliation"));
        }
        if let Some(action) = &job.review_action
            && !action.complete
        {
            if !matches!(&request, commands::Request::Retry { action_id } if action_id == &action.id)
            {
                return Err(Error::Conflict("Retry the unfinished review action first"));
            }
        } else if request.revision()
            != job
                .command_review
                .as_ref()
                .map(|review| review.revision.as_str())
        {
            return Err(Error::Conflict("The reconciliation results have changed"));
        }
        let action = commands::Action::new(action_id, request, operator, job)?;
        job.updated_at_ms = action.requested.at_ms;
        job.problem = None;
        job.phase = Phase::CheckingCommands;
        record
            .review_requests
            .insert(action.id.clone(), action.clone());
        job.review_action = Some(action);
        self.save(record)
    }

    fn save(&mut self, record: StoredJob) -> Result<Arc<Job>, Error> {
        if !self.available {
            return Err(Error::Unavailable);
        }
        if let Err(error) = persist(&self.database, &record) {
            self.available = false;
            eprintln!("recovery job storage failed: {error:#}");
            return Err(Error::Unavailable);
        }
        let job = record.job.clone();
        self.jobs.insert(job.id.clone(), record);
        Ok(job)
    }
}

fn lock(path: &Path) -> Result<File> {
    let file = OpenOptions::new()
        .read(true)
        .write(true)
        .create(true)
        .truncate(false)
        .open(path)?;
    file.try_lock()?;
    Ok(file)
}

fn load_jobs(database: &Connection) -> Result<BTreeMap<String, StoredJob>> {
    let mut jobs = BTreeMap::new();
    let mut statement = database.prepare("SELECT id, record FROM recovery_jobs")?;
    let mut rows = statement.query([])?;
    while let Some(row) = rows.next()? {
        let id: String = row.get(0)?;
        let record: StoredJob = serde_json::from_str(row.get_ref(1)?.as_str()?)
            .with_context(|| format!("reading recovery job {id}"))?;
        ensure!(
            valid_key(&id) && record.job.id == id,
            "recovery job ID does not match its database key"
        );
        jobs.insert(id, record);
    }
    Ok(jobs)
}

fn persist(database: &Connection, record: &StoredJob) -> Result<()> {
    database.execute(
        "INSERT INTO recovery_jobs (id, record) VALUES (?1, ?2)
         ON CONFLICT (id) DO UPDATE SET record = excluded.record",
        params![record.job.id, serde_json::to_string(record)?],
    )?;
    Ok(())
}
