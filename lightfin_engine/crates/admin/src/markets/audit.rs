use std::fs::{File, OpenOptions};
use std::io::{BufRead, BufReader, Write};
use std::path::Path;
use std::sync::Arc;

use anyhow::{Result, ensure};
use serde::{Deserialize, Serialize};

use super::{Action, Committed};
use crate::operator::{Approvals, Decision};
use crate::{Counter, unix_ms};

#[derive(Clone, Deserialize, Serialize)]
pub(super) struct Submission {
    request_id: String,
    operator: String,
    submitted_at_ms: u64,
    pub gateway_sequence: Counter,
    pub action: Action,
    #[serde(default)]
    approval: Approvals,
}

#[derive(Clone, Serialize)]
pub(super) struct Receipt {
    pub submission: Submission,
    pub committed: Option<Committed>,
}

#[derive(Deserialize, Serialize)]
enum Event {
    Gateway(u32),
    Submitted(Submission),
    Approved { request_id: String, vote: Decision },
    Committed(Committed),
}

#[derive(Debug)]
pub(super) enum AuditError {
    Missing,
    Conflict(&'static str),
    Write(anyhow::Error),
}

pub(super) struct Audit {
    file: File,
    receipts: Vec<Arc<Receipt>>,
    last_commit: u64,
    problem: Option<String>,
    writable: bool,
}

impl Audit {
    pub(super) fn open(path: &Path, gateway: u32) -> Result<Self> {
        // Provision the file explicitly. A lost audit must never reset a live
        // gateway's sequence stream as a side effect of starting the dashboard.
        let file = OpenOptions::new().read(true).append(true).open(path)?;
        file.try_lock()?;
        let mut audit = Self {
            file,
            receipts: Vec::new(),
            last_commit: 0,
            problem: None,
            writable: true,
        };
        let mut reader = BufReader::new(audit.file.try_clone()?);
        let mut line = Vec::new();
        let mut offset = 0;
        while reader.read_until(b'\n', &mut line)? > 0 {
            if !line.ends_with(b"\n") {
                // A crash can leave the last append incomplete. No send or
                // sequence advance can follow an append without its newline.
                audit.file.set_len(offset)?;
                audit.file.sync_all()?;
                break;
            }
            match serde_json::from_slice::<Event>(&line)? {
                Event::Gateway(id) => {
                    ensure!(
                        offset == 0 && id == gateway,
                        "audit belongs to another gateway"
                    );
                }
                Event::Submitted(submission) => {
                    ensure!(
                        offset > 0
                            && !audit.has_pending()
                            && submission.gateway_sequence.0 == audit.next_sequence()
                            && submission.approval.decisions.is_empty()
                            && audit.by_request(&submission.request_id).is_none(),
                        "invalid submission in market audit"
                    );
                    submission.action.request()?;
                    audit.add(submission);
                }
                Event::Approved { request_id, vote } => {
                    let receipt = audit
                        .receipts
                        .last_mut()
                        .filter(|receipt| {
                            receipt.committed.is_none()
                                && receipt.submission.request_id == request_id
                        })
                        .ok_or_else(|| {
                            anyhow::anyhow!("approval does not match a pending market action")
                        })?;
                    let submission = &mut Arc::make_mut(receipt).submission;
                    submission
                        .approval
                        .record(&submission.operator, vote)
                        .map_err(anyhow::Error::msg)?;
                }
                Event::Committed(committed) => {
                    audit.check_commit(&committed)?;
                    audit.complete(committed);
                }
            }
            offset += line.len() as u64;
            line.clear();
        }
        if offset == 0 {
            audit.append(&Event::Gateway(gateway))?;
        }
        // A full line can survive a process crash in the page cache even if
        // the previous process died before its sync completed.
        audit.file.sync_all()?;
        let parent = path
            .parent()
            .filter(|path| !path.as_os_str().is_empty())
            .unwrap_or(Path::new("."));
        File::open(parent)?.sync_all()?;
        Ok(audit)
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
        self.append(&Event::Submitted(submission.clone()))
            .map_err(AuditError::Write)?;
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
        self.append(&Event::Approved {
            request_id: request_id.to_owned(),
            vote,
        })
        .map_err(AuditError::Write)?;
        let updated = Arc::new(updated);
        *self.receipts.last_mut().expect("pending receipt") = updated.clone();
        Ok(updated)
    }

    pub(super) fn finish(&mut self, committed: Committed) -> Result<()> {
        if let Err(error) = self.check_commit(&committed) {
            self.writable = false;
            self.report_problem(error.to_string());
            return Err(error);
        }
        self.append(&Event::Committed(committed.clone()))?;
        self.complete(committed);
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

    fn check_commit(&self, committed: &Committed) -> Result<()> {
        ensure!(
            self.receipts.last().is_some_and(|receipt| {
                receipt.committed.is_none() && receipt.submission.approval.ready()
            }) && committed.wal_sequence.0 > self.last_commit,
            "engine returned an unexpected audit WAL sequence"
        );
        Ok(())
    }

    fn complete(&mut self, committed: Committed) {
        self.last_commit = committed.wal_sequence.0;
        let receipt = self.receipts.last_mut().expect("pending receipt");
        *receipt = Arc::new(Receipt {
            submission: receipt.submission.clone(),
            committed: Some(committed),
        });
        self.problem = None;
    }

    fn append(&mut self, event: &Event) -> Result<()> {
        ensure!(
            self.writable,
            "audit requires recovery before further writes"
        );
        let mut bytes = serde_json::to_vec(event)?;
        bytes.push(b'\n');
        if let Err(error) = self
            .file
            .write_all(&bytes)
            .and_then(|()| self.file.sync_all())
        {
            // The write may have partially succeeded. Stop using this stream
            // until its durable contents have been recovered on restart.
            self.writable = false;
            self.report_problem("The market audit requires recovery before further writes".into());
            return Err(error.into());
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::markets::{MarketStatus, Outcome};

    #[test]
    fn market_action_waits_for_distinct_approvals_across_restart() -> Result<()> {
        let file = tempfile::NamedTempFile::new()?;
        let path = file.path();
        let mut audit = Audit::open(path, 9)?;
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

        let mut audit = Audit::open(path, 9)?;
        let receipt = audit
            .submit("pause".into(), "alice".into(), action, 0)
            .unwrap();
        assert_eq!(receipt.submission.approval.required, 2);
        let receipt = audit.approve("pause", "bob".into()).unwrap();
        assert_eq!(receipt.submission.approval.decisions.len(), 1);
        assert!(audit.pending().is_none());
        audit.approve("pause", "carol".into()).unwrap();
        drop(audit);

        let mut audit = Audit::open(path, 9)?;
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
    fn interrupted_receipt_append_keeps_the_original_pending_sequence() -> Result<()> {
        let mut file = tempfile::NamedTempFile::new()?;
        // Older submissions had no approval requirement.
        writeln!(file, r#"{{"Gateway":9}}"#)?;
        writeln!(
            file,
            r#"{{"Submitted":{{"request_id":"pause","operator":"alice","submitted_at_ms":100,"gateway_sequence":"1","action":{{"action":"pause","market_id":42}}}}}}"#
        )?;
        let path = file.path();
        let audit = Audit::open(path, 9)?;
        assert!(Audit::open(path, 9).is_err());
        let action = Action::Pause { market_id: 42 };
        assert_eq!(audit.pending().unwrap().approval.required, 0);
        drop(audit);
        OpenOptions::new()
            .append(true)
            .open(path)?
            .write_all(b"{\"Committed\":{\"wal_sequence\":")?;

        assert!(Audit::open(path, 10).is_err());
        let mut resumed = Audit::open(path, 9)?;
        let pending = resumed.pending().unwrap();
        assert_eq!(pending.gateway_sequence, Counter(1));
        assert_eq!(pending.submitted_at_ms, 100);
        assert_eq!(pending.action, action);
        assert!(matches!(
            resumed.submit("another".into(), "bob".into(), action.clone(), 0),
            Err(AuditError::Conflict(_))
        ));
        resumed.finish(Committed {
            wal_sequence: Counter(88),
            outcome: Outcome::Applied {
                status: MarketStatus::Paused,
            },
        })?;
        drop(resumed);

        let mut reopened = Audit::open(path, 9)?;
        let receipt = reopened
            .submit("pause".into(), "alice".into(), action, 0)
            .ok()
            .unwrap();
        assert_eq!(
            receipt.committed.as_ref().unwrap().wal_sequence,
            Counter(88)
        );
        assert!(reopened.pending().is_none());
        Ok(())
    }
}
