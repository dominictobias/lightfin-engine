use std::collections::BTreeMap;
use std::fs::{File, OpenOptions};
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Duration;

use anyhow::{Context, Result, ensure};
use rusqlite::{Connection, OpenFlags, TransactionBehavior, params};
use serde::{Deserialize, Serialize};

use super::{ApprovalStage, Config, Kind, Plan, reconcile::Reconciliation, valid_key};
use crate::operator::{Approvals, Decision};
use crate::unix_ms;

const DATABASE_FILE: &str = "recovery.sqlite";
const APPLICATION_ID: i32 = 0x4c46_524a; // LFRJ
const SCHEMA_VERSION: i32 = 1;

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
    pub launch_approval: Approvals,
    pub ingress_approval: Option<Approvals>,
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
    database: Connection,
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
        let mut database = open_database(&dir.join(DATABASE_FILE))?;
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
            _lock: lock,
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

fn open_database(path: &Path) -> Result<Connection> {
    let mut create = OpenOptions::new();
    create.write(true).create_new(true);
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt;
        create.mode(0o600);
    }
    match create.open(path) {
        Ok(_) => {}
        Err(error) if error.kind() == std::io::ErrorKind::AlreadyExists => {}
        Err(error) => return Err(error.into()),
    }
    let mut database = Connection::open_with_flags(path, OpenFlags::SQLITE_OPEN_READ_WRITE)
        .context("opening recovery SQLite database")?;
    database.busy_timeout(Duration::from_secs(3))?;
    database.pragma_update(None, "synchronous", "EXTRA")?;
    let transaction = database.transaction_with_behavior(TransactionBehavior::Immediate)?;
    let application: i32 =
        transaction.pragma_query_value(None, "application_id", |row| row.get(0))?;
    let version: i32 = transaction.pragma_query_value(None, "user_version", |row| row.get(0))?;
    if (application, version) != (APPLICATION_ID, SCHEMA_VERSION) {
        let objects: usize =
            transaction.query_row("SELECT COUNT(*) FROM sqlite_schema", [], |row| row.get(0))?;
        ensure!(
            application == 0 && version == 0 && objects == 0,
            "unrecognized recovery database application or schema version"
        );
        transaction.execute_batch(
            "CREATE TABLE recovery_jobs (id TEXT PRIMARY KEY, record TEXT NOT NULL)
             STRICT, WITHOUT ROWID;",
        )?;
        transaction.pragma_update(None, "application_id", APPLICATION_ID)?;
        transaction.pragma_update(None, "user_version", SCHEMA_VERSION)?;
    }
    transaction.commit()?;
    Ok(database)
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
