use std::fs::{File, OpenOptions};
use std::path::Path;
use std::sync::Arc;
use std::time::Duration;

use anyhow::{Context, Result, ensure};
use rusqlite::{Connection, OpenFlags, params};
use serde::Serialize;

use super::{Action, Committed};
use crate::backup;
use crate::operator::{Approvals, Decision};
use crate::{Counter, unix_ms};

const APPLICATION_ID: i32 = 0x4c46_4d41; // LFMA
const SCHEMA_VERSION: i32 = 1;

#[derive(Clone, Serialize)]
pub(super) struct Submission {
    request_id: String,
    operator: String,
    submitted_at_ms: u64,
    pub gateway_sequence: Counter,
    pub action: Action,
    approval: Approvals,
}

#[derive(Clone, Serialize)]
pub(super) struct Receipt {
    pub submission: Submission,
    pub committed: Option<Committed>,
}

#[derive(Debug)]
pub(super) enum AuditError {
    Missing,
    Conflict(&'static str),
    Write(anyhow::Error),
}

pub(super) struct Audit {
    database: Connection,
    receipts: Vec<Arc<Receipt>>,
    last_commit: u64,
    problem: Option<String>,
    writable: bool,
    _lock: File,
}

impl Audit {
    pub(super) fn provision(path: &Path, gateway: u32) -> Result<()> {
        ensure!(
            gateway != 0,
            "market administration gateway ID must be nonzero"
        );
        let parent = path
            .parent()
            .filter(|path| !path.as_os_str().is_empty())
            .unwrap_or(Path::new("."));
        let staging = tempfile::NamedTempFile::new_in(parent)?;
        let mut database = connect(staging.path())?;
        let transaction = database.transaction()?;
        transaction.execute_batch(include_str!("audit/schema.sql"))?;
        transaction.execute("INSERT INTO gateway VALUES (1, ?1)", [gateway])?;
        transaction.pragma_update(None, "application_id", APPLICATION_ID)?;
        transaction.pragma_update(None, "user_version", SCHEMA_VERSION)?;
        transaction.commit()?;
        database.close().map_err(|(_, error)| error)?;
        staging.as_file().sync_all()?;
        staging.persist_noclobber(path)?;
        File::open(parent)?.sync_all()?;
        Ok(())
    }

    pub(super) fn open(path: &Path, gateway: u32) -> Result<Self> {
        // A missing audit must not reset a live gateway's sequence stream.
        let path = path.canonicalize()?;
        // Keep the worker lock separate from SQLite's own database locks.
        let mut lock_path = path.as_os_str().to_owned();
        lock_path.push(".writer.lock");
        let lock = OpenOptions::new()
            .read(true)
            .write(true)
            .create(true)
            .truncate(false)
            .open(lock_path)?;
        lock.try_lock().context("locking market audit writer")?;
        let database = connect(&path)?;
        validate_identity(&database, gateway)?;
        let (receipts, last_commit) = load_receipts(&database)?;
        Ok(Self {
            database,
            receipts,
            last_commit,
            problem: None,
            writable: true,
            _lock: lock,
        })
    }

    pub(super) fn backup(path: &Path, gateway: u32, destination: &Path) -> Result<()> {
        backup::copy_database(path, destination, |snapshot| {
            validate_identity(snapshot, gateway)
        })
    }

    pub(super) fn pending(&self) -> Option<Submission> {
        self.receipts
            .last()
            .filter(|receipt| {
                self.writable && receipt.committed.is_none() && receipt.submission.approval.ready()
            })
            .map(|receipt| receipt.submission.clone())
    }

    pub(super) fn recent(&self) -> (Vec<Arc<Receipt>>, Option<String>) {
        (
            self.receipts.iter().rev().take(20).cloned().collect(),
            self.problem.clone(),
        )
    }

    pub(super) fn submit(
        &mut self,
        request_id: String,
        operator: String,
        action: Action,
        required: usize,
    ) -> Result<Arc<Receipt>, AuditError> {
        if let Some(receipt) = self.by_request(&request_id) {
            if receipt.submission.operator == operator && receipt.submission.action == action {
                return Ok(receipt.clone());
            }
            return Err(AuditError::Conflict(
                "Idempotency-Key belongs to a different submission",
            ));
        }
        if self.has_pending() {
            return Err(AuditError::Conflict("A market action is already pending"));
        }
        let submission = Submission {
            request_id,
            operator,
            submitted_at_ms: unix_ms(),
            gateway_sequence: Counter(self.next_sequence()),
            action,
            approval: Approvals::new(required),
        };
        self.write(|database| {
            database.execute(
                "INSERT INTO receipts (sequence, request_id, operator, submitted_at_ms, action, approvals_required)
                 VALUES (?1, ?2, ?3, ?4, ?5, ?6)",
                params![
                    submission.gateway_sequence.0.to_be_bytes(),
                    submission.request_id,
                    submission.operator,
                    submission.submitted_at_ms,
                    serde_json::to_string(&submission.action)?,
                    submission.approval.required,
                ],
            )?;
            Ok(())
        }).map_err(AuditError::Write)?;
        Ok(self.add(submission))
    }

    pub(super) fn approve(
        &mut self,
        request_id: &str,
        operator: String,
    ) -> Result<Arc<Receipt>, AuditError> {
        let receipt = self.by_request(request_id).ok_or(AuditError::Missing)?;
        if receipt.submission.approval.includes(&operator) {
            return Ok(receipt.clone());
        }
        if receipt.committed.is_some() {
            return Err(AuditError::Conflict("This market action already committed"));
        }
        let mut updated = (**receipt).clone();
        let submission = &mut updated.submission;
        let vote = Decision::now(operator);
        submission
            .approval
            .record(&submission.operator, vote.clone())
            .map_err(AuditError::Conflict)?;
        self.write(|database| {
            database.execute(
                "INSERT INTO approvals (sequence, position, operator, at_ms) VALUES (?1, ?2, ?3, ?4)",
                params![
                    submission.gateway_sequence.0.to_be_bytes(),
                    submission.approval.decisions.len(),
                    vote.operator,
                    vote.at_ms,
                ],
            )?;
            Ok(())
        })
        .map_err(AuditError::Write)?;
        let updated = Arc::new(updated);
        *self.receipts.last_mut().expect("pending receipt") = updated.clone();
        Ok(updated)
    }

    pub(super) fn finish(&mut self, committed: Committed) -> Result<()> {
        let pending = self
            .receipts
            .last()
            .filter(|receipt| receipt.committed.is_none());
        if let Err(error) = check_commit(
            pending.map(|receipt| &receipt.submission),
            &committed,
            self.last_commit,
        ) {
            self.writable = false;
            self.report_problem(error.to_string());
            return Err(error);
        }
        let sequence = pending
            .expect("pending receipt")
            .submission
            .gateway_sequence
            .0;
        self.write(|database| {
            let rows = database.execute(
                "UPDATE receipts SET wal_sequence = ?1, outcome = ?2 WHERE sequence = ?3 AND wal_sequence IS NULL",
                params![
                    committed.wal_sequence.0.to_be_bytes(),
                    serde_json::to_string(&committed.outcome)?,
                    sequence.to_be_bytes(),
                ],
            )?;
            ensure!(rows == 1, "pending market receipt missing from database");
            Ok(())
        })?;
        self.last_commit = committed.wal_sequence.0;
        let receipt = self.receipts.last_mut().expect("pending receipt");
        Arc::make_mut(receipt).committed = Some(committed);
        self.problem = None;
        Ok(())
    }

    pub(super) fn report_problem(&mut self, problem: String) {
        self.problem = Some(problem);
    }

    fn by_request(&self, request_id: &str) -> Option<&Arc<Receipt>> {
        self.receipts
            .iter()
            .find(|receipt| receipt.submission.request_id == request_id)
    }

    fn next_sequence(&self) -> u64 {
        self.receipts.len() as u64 + 1
    }

    fn has_pending(&self) -> bool {
        self.receipts
            .last()
            .is_some_and(|receipt| receipt.committed.is_none())
    }

    fn add(&mut self, submission: Submission) -> Arc<Receipt> {
        let receipt = Arc::new(Receipt {
            submission,
            committed: None,
        });
        self.receipts.push(receipt.clone());
        receipt
    }

    fn write(&mut self, persist: impl FnOnce(&Connection) -> Result<()>) -> Result<()> {
        ensure!(
            self.writable,
            "audit requires recovery before further writes"
        );
        if let Err(error) = persist(&self.database) {
            // A failed write can leave the cache out of sync with the database.
            // Stop sending commands until we reload the durable state.
            self.writable = false;
            self.report_problem("The market audit requires recovery before further writes".into());
            return Err(error);
        }
        Ok(())
    }
}

fn connect(path: &Path) -> Result<Connection> {
    let database = Connection::open_with_flags(path, OpenFlags::SQLITE_OPEN_READ_WRITE)?;
    database.busy_timeout(Duration::from_secs(3))?;
    database.pragma_update(None, "synchronous", "EXTRA")?;
    database.pragma_update(None, "foreign_keys", true)?;
    Ok(database)
}

fn validate_identity(database: &Connection, gateway: u32) -> Result<()> {
    let application: i32 = database.pragma_query_value(None, "application_id", |row| row.get(0))?;
    let version: i32 = database.pragma_query_value(None, "user_version", |row| row.get(0))?;
    ensure!(
        (application, version) == (APPLICATION_ID, SCHEMA_VERSION),
        "unrecognized market audit database application or schema version"
    );
    let stored_gateway =
        database.query_row("SELECT id FROM gateway WHERE singleton = 1", [], |row| {
            row.get::<_, u32>(0)
        })?;
    ensure!(
        stored_gateway == gateway,
        "audit belongs to another gateway"
    );
    Ok(())
}

fn check_commit(
    submission: Option<&Submission>,
    committed: &Committed,
    last_commit: u64,
) -> Result<()> {
    ensure!(
        submission.is_some_and(|submission| submission.approval.ready())
            && committed.wal_sequence.0 > last_commit,
        "unexpected market audit WAL sequence"
    );
    Ok(())
}

fn load_receipts(database: &Connection) -> Result<(Vec<Arc<Receipt>>, u64)> {
    let mut receipts: Vec<Arc<Receipt>> = Vec::new();
    let mut last_commit = 0;
    let mut submissions = database.prepare(
        "SELECT sequence, request_id, operator, submitted_at_ms, action, approvals_required,
                wal_sequence, outcome FROM receipts ORDER BY sequence",
    )?;
    let mut votes = database
        .prepare("SELECT operator, at_ms FROM approvals WHERE sequence = ?1 ORDER BY position")?;
    let mut rows = submissions.query([])?;
    while let Some(row) = rows.next()? {
        let key: [u8; 8] = row.get(0)?;
        let gateway_sequence = Counter(u64::from_be_bytes(key));
        ensure!(
            gateway_sequence.0 == receipts.len() as u64 + 1
                && receipts
                    .last()
                    .is_none_or(|receipt| receipt.committed.is_some()),
            "invalid gateway sequence in market audit"
        );
        let mut submission = Submission {
            gateway_sequence,
            request_id: row.get(1)?,
            operator: row.get(2)?,
            submitted_at_ms: row.get(3)?,
            action: serde_json::from_str(row.get_ref(4)?.as_str()?)?,
            approval: Approvals::new(row.get(5)?),
        };
        submission.action.request()?;
        let mut decisions = votes.query([key])?;
        while let Some(decision) = decisions.next()? {
            submission
                .approval
                .record(
                    &submission.operator,
                    Decision {
                        operator: decision.get(0)?,
                        at_ms: decision.get(1)?,
                    },
                )
                .map_err(anyhow::Error::msg)?;
        }
        let wal: Option<[u8; 8]> = row.get(6)?;
        let committed = if let Some(wal) = wal {
            let committed = Committed {
                wal_sequence: Counter(u64::from_be_bytes(wal)),
                outcome: serde_json::from_str(row.get_ref(7)?.as_str()?)?,
            };
            check_commit(Some(&submission), &committed, last_commit)?;
            last_commit = committed.wal_sequence.0;
            Some(committed)
        } else {
            None
        };
        receipts.push(Arc::new(Receipt {
            submission,
            committed,
        }));
    }
    Ok((receipts, last_commit))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::markets::{MarketStatus, Outcome};

    #[test]
    fn market_action_waits_for_distinct_approvals_across_restart() -> Result<()> {
        let dir = tempfile::tempdir()?;
        let path = dir.path().join("market-audit.sqlite");
        Audit::provision(&path, 9)?;
        let mut audit = Audit::open(&path, 9)?;
        let action = Action::Pause { market_id: 42 };
        audit
            .submit("pause".into(), "alice".into(), action.clone(), 2)
            .unwrap();
        assert!(audit.pending().is_none());
        assert!(matches!(
            audit.approve("pause", "alice".into()),
            Err(AuditError::Conflict(_))
        ));
        assert!(matches!(
            audit.approve("missing", "bob".into()),
            Err(AuditError::Missing)
        ));
        audit.approve("pause", "bob".into()).unwrap();
        drop(audit);

        let mut audit = Audit::open(&path, 9)?;
        let receipt = audit
            .submit("pause".into(), "alice".into(), action, 0)
            .unwrap();
        assert_eq!(receipt.submission.approval.required, 2);
        let receipt = audit.approve("pause", "bob".into()).unwrap();
        assert_eq!(receipt.submission.approval.decisions.len(), 1);
        assert!(audit.pending().is_none());
        audit.approve("pause", "carol".into()).unwrap();
        drop(audit);

        let mut audit = Audit::open(&path, 9)?;
        assert_eq!(audit.pending().unwrap().gateway_sequence, Counter(1));
        audit.finish(Committed {
            wal_sequence: Counter(88),
            outcome: Outcome::Applied {
                status: MarketStatus::Paused,
            },
        })?;
        let receipt = audit.approve("pause", "bob".into()).unwrap();
        assert!(receipt.committed.is_some());
        assert_eq!(receipt.submission.approval.decisions.len(), 2);
        assert!(audit.pending().is_none());
        Ok(())
    }

    #[test]
    fn sqlite_backup_restores_pending_command_and_committed_receipt() -> Result<()> {
        let dir = tempfile::tempdir()?;
        let live = dir.path().join("market-audit.sqlite");
        let backup = dir.path().join("backup.sqlite");
        Audit::provision(&live, 9)?;
        let mut audit = Audit::open(&live, 9)?;
        let pause = Action::Pause { market_id: 42 };
        let resume = Action::Resume { market_id: 42 };
        let wal = Counter(1 << 63);
        audit
            .submit("pause".into(), "alice".into(), pause.clone(), 0)
            .unwrap();
        audit.finish(Committed {
            wal_sequence: wal,
            outcome: Outcome::Applied {
                status: MarketStatus::Paused,
            },
        })?;
        let receipt = audit
            .submit("resume".into(), "alice".into(), resume.clone(), 1)
            .unwrap();
        audit.approve("resume", "bob".into()).unwrap();

        // Take a consistent SQLite snapshot with the dashboard's writer open.
        Audit::backup(&live, 9, &backup)?;
        drop(audit);

        let mut restored = Audit::open(&backup, 9)?;
        let committed = restored
            .submit("pause".into(), "alice".into(), pause, 0)
            .unwrap();
        assert_eq!(committed.submission.gateway_sequence, Counter(1));
        assert_eq!(committed.committed.as_ref().unwrap().wal_sequence, wal);
        let pending = restored.pending().unwrap();
        assert_eq!(pending.gateway_sequence, Counter(2));
        assert_eq!(pending.submitted_at_ms, receipt.submission.submitted_at_ms);
        assert_eq!(pending.action, resume);
        assert_eq!(pending.approval.required, 1);
        assert_eq!(pending.approval.decisions[0].operator, "bob");
        assert!(matches!(
            restored.submit("another".into(), "bob".into(), resume.clone(), 0),
            Err(AuditError::Conflict(_))
        ));
        restored.finish(Committed {
            wal_sequence: Counter(wal.0 + 1),
            outcome: Outcome::Applied {
                status: MarketStatus::Active,
            },
        })?;
        drop(restored);

        let mut restored = Audit::open(&backup, 9)?;
        let replay = restored
            .submit("resume".into(), "alice".into(), resume, 0)
            .unwrap();
        assert_eq!(
            replay.committed.as_ref().unwrap().wal_sequence,
            Counter(wal.0 + 1)
        );
        assert!(restored.pending().is_none());
        let next = restored
            .submit(
                "next".into(),
                "alice".into(),
                Action::Pause { market_id: 42 },
                0,
            )
            .unwrap();
        assert_eq!(next.submission.gateway_sequence, Counter(3));
        Ok(())
    }

    #[test]
    fn startup_requires_a_provisioned_audit_for_its_gateway() -> Result<()> {
        let dir = tempfile::tempdir()?;
        let path = dir.path().join("market-audit.sqlite");
        assert!(Audit::open(&path, 9).is_err());
        assert!(!path.exists());
        let empty = tempfile::NamedTempFile::new_in(dir.path())?;
        assert!(Audit::open(empty.path(), 9).is_err());

        Audit::provision(&path, 9)?;
        assert!(Audit::provision(&path, 10).is_err());
        assert!(Audit::open(&path, 10).is_err());
        let audit = Audit::open(&path, 9)?;
        assert!(Audit::open(&path, 9).is_err());
        assert_eq!(audit.next_sequence(), 1);
        Ok(())
    }
}
