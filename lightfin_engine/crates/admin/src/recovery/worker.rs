use std::ffi::OsStr;
use std::fs::{File, OpenOptions};
use std::path::Path;
use std::process::Stdio;
use std::sync::Arc;

use anyhow::{Context, Result, ensure};
use tokio::process::Command;

use super::store::{Job, Phase, StoredJob};
use super::{Kind, Operations, reconcile};

impl Operations {
    pub(crate) async fn run(self: Arc<Self>) {
        loop {
            let next = self.store.lock().expect("recovery store lock").next();
            let Some(record) = next else {
                self.wake.notified().await;
                continue;
            };
            let id = &record.job.id;
            let work = self.config.jobs_dir.join(format!("work-{id}"));
            let result = if !record.matches_config(&self.config) {
                let phase = if record.plan.review_commands
                    && (record.job.command_review.is_some()
                        || record.job.phase == Phase::CheckingCommands)
                {
                    Phase::ReviewingCommands
                } else {
                    Phase::Failed
                };
                self.update(id, phase, |job| {
                    if phase == Phase::ReviewingCommands
                        && let Some(approval) = &mut job.ingress_approval
                    {
                        approval.decisions.clear();
                    }
                    job.problem =
                        Some("The recovery configuration changed after submission.".into());
                })
            } else if record.job.phase == Phase::Approved {
                self.reopen(&record, &work).await
            } else if record.job.phase == Phase::CheckingCommands {
                self.check_commands(&record, &work).await
            } else {
                self.prepare(&record, &work).await
            };
            if let Err(error) = result {
                eprintln!("recovery job {id} failed: {error:#}");
                let mut store = self.store.lock().expect("recovery store lock");
                if let Ok(current) = store.get(id) {
                    let (phase, message) = match current.phase {
                        Phase::ReopeningIngress => (
                            Phase::IngressUncertain,
                            "Ingress reopening did not complete. Verify the ingress state.",
                        ),
                        Phase::PausingIngress => (
                            Phase::Failed,
                            "Could not confirm the ingress pause. Verify the venue gate or retry the plan.",
                        ),
                        Phase::CheckingCommands => (
                            Phase::ReviewingCommands,
                            "Command reconciliation did not complete. Check the job log and retry.",
                        ),
                        _ => (Phase::Failed, "Recovery step failed. Check the job log."),
                    };
                    let _ = store.update(id, phase, |job| job.problem = Some(message.into()));
                }
            }
        }
    }

    async fn prepare(&self, record: &StoredJob, work: &Path) -> Result<()> {
        ensure!(
            record.job.launch_approval.ready(),
            "recovery launch approval is missing"
        );
        let id = &record.job.id;
        let kind = record.plan.source.kind();
        let retained = record.plan.source.archive();
        let starting_phase = match (kind, retained) {
            (Kind::PauseAndReconcile, _) => Phase::PausingIngress,
            (_, None) => Phase::Capturing,
            (_, Some(_)) => Phase::Replaying,
        };
        self.update(id, starting_phase, |_| {})?;
        tokio::fs::create_dir(work)
            .await
            .context("creating recovery workspace")?;
        if kind == Kind::PauseAndReconcile {
            adapter(record, "pause-ingress", work).await?;
            self.update(id, Phase::Capturing, |_| {})?;
        }

        let capture = work.join("capture");
        let source = if let Some(archive) = retained {
            archive
        } else {
            adapter(record, "capture", work).await?;
            self.update(id, Phase::Replaying, |_| {})?;
            &capture
        };
        let seed = work.join("seed");
        let actual = work.join("actual.tsv");
        command(
            &self.config.recovery_binary,
            [
                "copy".as_ref(),
                "--source".as_ref(),
                source.as_os_str(),
                "--output".as_ref(),
                seed.as_os_str(),
            ],
            work,
            None,
        )
        .await?;
        command(
            &self.config.recovery_binary,
            [
                "report".as_ref(),
                "--source".as_ref(),
                seed.as_os_str(),
                "--config".as_ref(),
                record.plan.venue_config.as_os_str(),
            ],
            work,
            Some(&actual),
        )
        .await?;
        let sequence = reconcile::read_sequence(&actual)?;

        match kind {
            Kind::RebuildProjection => {
                self.update(id, Phase::RebuildingProjection, |job| {
                    job.wal_sequence = Some(sequence)
                })?;
                adapter(record, "rebuild-projection", work).await?;
                self.update(id, Phase::Complete, |_| {})
            }
            Kind::RestoreCluster | Kind::PauseAndReconcile => {
                self.update(id, Phase::Reconciling, |job| {
                    job.wal_sequence = Some(sequence)
                })?;
                adapter(record, "venue-report", work).await?;
                let expected = work.join("expected.tsv");
                let reconciliation =
                    tokio::task::spawn_blocking(move || reconcile::compare(&expected, &actual))
                        .await??;
                let matches = reconciliation.matches();
                let ready = if record.plan.review_commands {
                    Phase::CheckingCommands
                } else {
                    approval_phase(record)
                };
                let phase = match (matches, kind, record.plan.review_commands) {
                    (true, Kind::RestoreCluster, _) => Phase::StartingIsolated,
                    (_, Kind::PauseAndReconcile, true) | (true, _, _) => ready,
                    (false, _, _) => Phase::Mismatch,
                };
                self.update(id, phase, |job| job.reconciliation = Some(reconciliation))?;
                if phase == Phase::StartingIsolated {
                    adapter(record, "start-isolated", work).await?;
                    self.update(id, ready, |_| {})?;
                }
                Ok(())
            }
        }
    }

    async fn reopen(&self, record: &StoredJob, work: &Path) -> Result<()> {
        let id = &record.job.id;
        ensure!(
            record
                .job
                .ingress_approval
                .as_ref()
                .is_some_and(|approval| approval.ready()),
            "ingress approval is missing"
        );
        let verified = if record.plan.review_commands {
            record
                .job
                .command_review
                .as_ref()
                .is_some_and(super::commands::Review::verified)
        } else {
            record
                .job
                .reconciliation
                .as_ref()
                .is_some_and(reconcile::Reconciliation::matches)
        };
        ensure!(
            verified,
            "matching reconciliation is required before reopening ingress"
        );
        self.update(id, Phase::ReopeningIngress, |_| {})?;
        adapter(record, "reopen-ingress", work).await?;
        self.update(id, Phase::Complete, |_| {})
    }

    pub(super) fn update(
        &self,
        id: &str,
        phase: Phase,
        update: impl FnOnce(&mut Job),
    ) -> Result<()> {
        self.store
            .lock()
            .expect("recovery store lock")
            .update(id, phase, update)
            .map_err(|_| anyhow::anyhow!("could not persist recovery job phase {phase:?}"))
    }
}

pub(super) fn approval_phase(record: &StoredJob) -> Phase {
    if record
        .job
        .ingress_approval
        .as_ref()
        .is_some_and(|approval| approval.ready())
    {
        Phase::Approved
    } else {
        Phase::AwaitingApproval
    }
}

async fn adapter(record: &StoredJob, operation: &str, work: &Path) -> Result<()> {
    command(
        &record.plan.adapter,
        [operation.as_ref(), work.as_os_str()],
        work,
        None,
    )
    .await
}

pub(super) async fn command(
    executable: &Path,
    args: impl IntoIterator<Item = impl AsRef<OsStr>>,
    work: &Path,
    report: Option<&Path>,
) -> Result<()> {
    let log = OpenOptions::new()
        .create(true)
        .append(true)
        .open(work.join("job.log"))?;
    let stdout = if let Some(report) = report {
        File::create_new(report)?
    } else {
        log.try_clone()?
    };
    let mut child = Command::new(executable);
    child
        .args(args)
        .current_dir(work)
        .stdin(Stdio::null())
        .stdout(stdout)
        .stderr(log)
        .kill_on_drop(true);
    let status = child
        .status()
        .await
        .with_context(|| format!("running {child:?}"))?;
    ensure!(status.success(), "{child:?} exited with {status}");
    Ok(())
}
