use std::collections::BTreeMap;
use std::fs::{self, File, OpenOptions};
use std::io::{BufWriter, Write};
use std::path::{Path, PathBuf};
use std::sync::Arc;

use anyhow::{Context, Result, ensure};
use serde::{Deserialize, Serialize};

use super::{ApprovalStage, Config, Kind, Plan, reconcile::Reconciliation, valid_key};
use crate::operator::{Approvals, Decision};
use crate::unix_ms;

#[derive(Clone, Copy, Debug, Deserialize, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
pub(super) enum Phase {
    AwaitingLaunchApproval,
    Queued,
    Capturing,
    Replaying,
    RebuildingProjection,
    Reconciling,
    StartingIsolated,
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
    #[serde(default)]
    pub launch_approval: Approvals,
    pub ingress_approval: Option<Approvals>,
    #[serde(rename = "approved", skip_serializing)]
    legacy_approval: Option<Decision>,
    updated_at_ms: u64,
    pub wal_sequence: Option<crate::Counter>,
    pub reconciliation: Option<Reconciliation>,
    pub problem: Option<String>,
}

#[derive(Clone, Deserialize, Serialize)]
pub(super) struct StoredJob {
    pub job: Arc<Job>,
    pub plan: Plan,
    recovery_binary: PathBuf,
}

impl StoredJob {
    pub(super) fn matches_config(&self, config: &Config) -> bool {
        config.plans.get(&self.job.plan) == Some(&self.plan)
            && config.recovery_binary == self.recovery_binary
    }
}

pub(super) enum Error {
    Missing,
    Conflict(&'static str),
    Unavailable,
}

pub(super) struct Store {
    dir: PathBuf,
    jobs: BTreeMap<String, StoredJob>,
    pub available: bool,
    _lock: File,
}

impl Store {
    pub(super) fn open(dir: &Path) -> Result<Self> {
        let lock = OpenOptions::new()
            .read(true)
            .write(true)
            .create(true)
            .truncate(false)
            .open(dir.join(".lock"))?;
        lock.try_lock().context("locking recovery jobs directory")?;
        let mut store = Self {
            dir: dir.to_owned(),
            jobs: BTreeMap::new(),
            available: true,
            _lock: lock,
        };
        for entry in fs::read_dir(dir)? {
            let path = entry?.path();
            if path.extension().is_none_or(|extension| extension != "json") {
                continue;
            }
            let mut record: StoredJob = serde_json::from_reader(File::open(&path)?)
                .with_context(|| format!("reading recovery job {}", path.display()))?;
            let job = Arc::make_mut(&mut record.job);
            ensure!(
                valid_key(&job.id)
                    && path.file_stem().and_then(|stem| stem.to_str()) == Some(&job.id),
                "recovery job ID does not match its file"
            );
            if job.kind == Kind::RestoreCluster && job.ingress_approval.is_none() {
                // Legacy restores had a single ingress gate and no launch gate.
                let mut approval = Approvals::new(1);
                if let Some(vote) = job.legacy_approval.take()
                    && (job.phase != Phase::Approved || vote.operator != job.requested.operator)
                {
                    approval.decisions.push(vote);
                }
                if job.phase == Phase::Approved && !approval.ready() {
                    job.phase = Phase::AwaitingApproval;
                }
                job.ingress_approval = Some(approval);
            }
            let interruption = match job.phase {
                Phase::Capturing
                | Phase::Replaying
                | Phase::RebuildingProjection
                | Phase::Reconciling
                | Phase::StartingIsolated => Some((
                    Phase::Failed,
                    "Recovery worker interrupted. Check the job workspace.",
                )),
                Phase::ReopeningIngress => Some((
                    Phase::IngressUncertain,
                    "Ingress reopening was interrupted. Verify the ingress state before further recovery.",
                )),
                _ => None,
            };
            if let Some((phase, message)) = interruption {
                job.phase = phase;
                job.problem = Some(message.into());
                job.updated_at_ms = unix_ms();
                store.persist(&record)?;
            }
            store.jobs.insert(record.job.id.clone(), record);
        }
        File::open(dir)?.sync_all()?;
        Ok(store)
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
            .filter(|record| matches!(record.job.phase, Phase::Queued | Phase::Approved))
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
                ingress_approval: (kind == Kind::RestoreCluster)
                    .then(|| Approvals::new(config.approvals_required.reopen_ingress)),
                legacy_approval: None,
                wal_sequence: None,
                reconciliation: None,
                problem: None,
            }),
            plan,
            recovery_binary: config.recovery_binary.clone(),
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
                "The recovery plan has changed since this job was launched",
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
        self.save(record)?;
        Ok(())
    }

    fn save(&mut self, record: StoredJob) -> Result<Arc<Job>, Error> {
        if !self.available {
            return Err(Error::Unavailable);
        }
        if let Err(error) = self.persist(&record) {
            self.available = false;
            eprintln!("recovery job storage failed: {error:#}");
            return Err(Error::Unavailable);
        }
        let job = record.job.clone();
        self.jobs.insert(job.id.clone(), record);
        Ok(job)
    }

    fn persist(&self, record: &StoredJob) -> Result<()> {
        let mut file = tempfile::NamedTempFile::new_in(&self.dir)?;
        let mut writer = BufWriter::new(file.as_file_mut());
        serde_json::to_writer(&mut writer, record)?;
        writer.flush()?;
        drop(writer);
        file.as_file().sync_all()?;
        file.persist(self.dir.join(format!("{}.json", record.job.id)))?;
        File::open(&self.dir)?.sync_all()?;
        Ok(())
    }
}
