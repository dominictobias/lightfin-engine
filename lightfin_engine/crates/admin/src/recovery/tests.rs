use std::fs;
use std::os::unix::fs::PermissionsExt;
use std::time::Duration;

use axum::body::to_bytes;

use super::store::Phase;
use super::*;

fn private_dir() -> Result<tempfile::TempDir> {
    Ok(tempfile::Builder::new()
        .permissions(fs::Permissions::from_mode(0o700))
        .tempdir()?)
}

fn executable(path: &FsPath, source: &str) -> Result<()> {
    fs::write(path, source)?;
    fs::set_permissions(path, fs::Permissions::from_mode(0o700))?;
    Ok(())
}

fn fixture(root: &FsPath) -> Result<Config> {
    let recovery_binary = root.join("lightfin-recovery");
    let adapter = root.join("adapter");
    let jobs_dir = root.join("jobs");
    let venue_config = root.join("venue.toml");
    let archive = root.join("archive");
    fs::create_dir(&jobs_dir)?;
    fs::create_dir(&archive)?;
    executable(
        &recovery_binary,
        r#"#!/bin/sh
set -eu
case "$1" in
  copy) test -d "$3"; mkdir "$5" ;;
  report) printf 'wal_sequence\t42\norder\t2:1\t100\t1\tbuy\t99\t5\t40\ngateway\t2\t3\n' ;;
  *) exit 1 ;;
esac
"#,
    )?;
    executable(
        &adapter,
        r#"#!/bin/sh
set -eu
cd "$2"
case "$1" in
  pause-ingress)
    test "${2##*/}" != work-pause-failed
    touch paused ;;
  capture)
    case "${2##*/}" in work-pause-*) test -f paused ;; esac
    mkdir capture ;;
  rebuild-projection) test -s actual.tsv; touch rebuilt ;;
  venue-report)
    if [ "${2##*/}" = work-mismatch ] || [ "${2##*/}" = work-pause-mismatch ]; then
      printf 'wal_sequence\t42\norder\t2:1\t100\t1\tbuy\t99\t6\t40\ngateway\t2\t1\n' > expected.tsv
    else
      printf 'wal_sequence\t42\ngateway\t2\t3\ngateway\t4\t0\norder\t2:1\t100\t1\tbuy\t99\t5\t40\n' > expected.tsv
    fi ;;
  start-isolated) test -d seed; touch isolated ;;
  review-commands)
    test -f paused || test -f isolated
    test ! -f ingress
    if [ -f sent ]; then
      test -f checked
      printf '%s\n' '{"verified":true,"mismatches":[]}'
    else
      printf '%s\n' '{"verified":false,"mismatches":[{"id":"missing-4","summary":"Order missing","venue":"Committed","engine":"Absent","command":{"gateway_id":2,"sequence":"4","next_expected_sequence":"4"}},{"id":"missing-5","summary":"Cancel missing","venue":"Committed","engine":"Absent","command":{"gateway_id":2,"sequence":"5","next_expected_sequence":"4"}}]}'
    fi ;;
  resubmit-command)
    test -f paused || test -f isolated
    test ! -f ingress && test ! -f sent
    test "$3 $4 $5 $6" = "submit-4 missing-4 2 4"
    touch sent
    printf '%s\n' '{"status":"committed","receipt":"Order accepted"}' ;;
  reopen-ingress) test -f isolated || test -f paused; printf 'opened\n' >> ingress ;;
  *) exit 1 ;;
esac
"#,
    )?;
    let plan = |source| Plan {
        venue_config: venue_config.clone(),
        adapter: adapter.clone(),
        source,
        review_commands: false,
    };
    Ok(Config {
        jobs_dir,
        recovery_binary,
        operators: HashSet::from(["requester".into()]),
        approvers: HashSet::from(["approver".into()]),
        approvals_required: ApprovalRequirements::default(),
        plans: BTreeMap::from([
            (
                "cluster".into(),
                plan(Source::RestoreCluster {
                    archive: archive.clone(),
                }),
            ),
            (
                "projection".into(),
                plan(Source::RebuildProjection { archive: None }),
            ),
            ("surviving".into(), plan(Source::PauseAndReconcile)),
            (
                "retained".into(),
                plan(Source::RebuildProjection {
                    archive: Some(archive),
                }),
            ),
        ]),
    })
}

#[tokio::test]
async fn surviving_cluster_recovery_pauses_before_capture_and_requires_reconciliation() -> Result<()>
{
    let temp = private_dir()?;
    let ui = tempfile::tempdir()?;
    let database = Database::open(temp.path(), Some(ui.path()))?;
    let cfg = fixture(temp.path())?;
    let jobs = cfg.jobs_dir.clone();
    let ops = Operations::open(cfg, ui.path(), &database)?;
    let worker = tokio::spawn(ops.clone().run());

    assert_eq!(
        submit(ops.clone(), "pause-failed", "surviving")
            .await
            .status(),
        StatusCode::ACCEPTED
    );
    wait(&ops, "pause-failed", Phase::Failed).await;
    assert!(!jobs.join("work-pause-failed/capture").exists());

    assert_eq!(
        submit(ops.clone(), "pause-mismatch", "surviving")
            .await
            .status(),
        StatusCode::ACCEPTED
    );
    wait(&ops, "pause-mismatch", Phase::Mismatch).await;
    let mismatch = jobs.join("work-pause-mismatch");
    assert!(mismatch.join("paused").exists());
    assert!(!mismatch.join("ingress").exists());
    assert_eq!(
        approve_as(ops.clone(), "pause-mismatch", "approver")
            .await
            .status(),
        StatusCode::CONFLICT
    );

    let download = |operator, name: &str| {
        report(
            State(Some(ops.clone())),
            headers(operator),
            Path(("pause-mismatch".into(), name.into())),
        )
    };
    assert_eq!(
        download("outsider", "actual.tsv").await.status(),
        StatusCode::FORBIDDEN
    );
    assert_eq!(
        download("approver", "job.log").await.status(),
        StatusCode::NOT_FOUND
    );
    let actual = download("approver", "actual.tsv").await;
    assert_eq!(actual.status(), StatusCode::OK);
    assert_eq!(
        actual.headers()[header::CONTENT_DISPOSITION],
        "attachment; filename=actual.tsv"
    );
    assert_eq!(
        to_bytes(actual.into_body(), 4096).await?.as_ref(),
        fs::read(mismatch.join("actual.tsv"))?
    );

    assert_eq!(
        submit(ops.clone(), "pause-matched", "surviving")
            .await
            .status(),
        StatusCode::ACCEPTED
    );
    wait(&ops, "pause-matched", Phase::AwaitingApproval).await;
    let matched = jobs.join("work-pause-matched");
    assert!(!matched.join("isolated").exists());
    assert!(!matched.join("ingress").exists());
    assert_eq!(
        submit(ops.clone(), "competing", "cluster").await.status(),
        StatusCode::CONFLICT
    );
    assert_eq!(
        approve_as(ops.clone(), "pause-matched", "approver")
            .await
            .status(),
        StatusCode::ACCEPTED
    );
    wait(&ops, "pause-matched", Phase::Complete).await;
    assert_eq!(fs::read_to_string(matched.join("ingress"))?, "opened\n");
    worker.abort();
    Ok(())
}

fn headers(operator: &'static str) -> HeaderMap {
    HeaderMap::from_iter([(
        header::HeaderName::from_static("x-lightfin-operator"),
        header::HeaderValue::from_static(operator),
    )])
}

async fn submit(ops: Arc<Operations>, id: &'static str, plan: &str) -> Response {
    let mut headers = headers("requester");
    headers.insert("idempotency-key", header::HeaderValue::from_static(id));
    launch(
        State(Some(ops)),
        headers,
        Json(Launch { plan: plan.into() }),
    )
    .await
}

async fn approve_as(ops: Arc<Operations>, id: &str, operator: &'static str) -> Response {
    approve(
        State(Some(ops)),
        headers(operator),
        Path(id.into()),
        Json(IngressApproval {
            reopen_ingress: true,
        }),
    )
    .await
}

#[tokio::test]
async fn reconciliation_resubmits_only_the_next_command_and_retries_verification() -> Result<()> {
    let temp = private_dir()?;
    let ui = tempfile::tempdir()?;
    let database = Database::open(temp.path(), Some(ui.path()))?;
    let mut cfg = fixture(temp.path())?;
    cfg.plans.get_mut("surviving").unwrap().review_commands = true;
    let workspace = cfg.jobs_dir.join("work-pause-mismatch");
    let ops = Operations::open(cfg.clone(), ui.path(), &database)?;
    let worker = tokio::spawn(ops.clone().run());
    assert_eq!(
        submit(ops.clone(), "pause-mismatch", "surviving")
            .await
            .status(),
        StatusCode::ACCEPTED
    );
    let initial = wait(&ops, "pause-mismatch", Phase::ReviewingCommands).await;
    assert_eq!(
        serde_json::to_value(&initial.command_review)?["mismatches"][0]["id"],
        "missing-4"
    );
    assert_eq!(
        approve_as(ops.clone(), "pause-mismatch", "approver")
            .await
            .status(),
        StatusCode::CONFLICT
    );

    async fn review(
        ops: &Arc<Operations>,
        operator: &'static str,
        action_id: &'static str,
        request: commands::Request,
    ) -> StatusCode {
        let mut headers = headers(operator);
        headers.insert(
            "idempotency-key",
            header::HeaderValue::from_static(action_id),
        );
        commands::submit(
            State(Some(ops.clone())),
            headers,
            Path("pause-mismatch".into()),
            Json(request),
        )
        .await
        .status()
    }

    let resubmit = |revision: &str, id: &str| commands::Request::Resubmit {
        revision: revision.into(),
        mismatch_id: id.into(),
    };
    assert_eq!(
        review(
            &ops,
            "approver",
            "submit-4",
            resubmit("initial", "missing-4")
        )
        .await,
        StatusCode::FORBIDDEN
    );
    assert_eq!(
        review(
            &ops,
            "requester",
            "submit-5",
            resubmit("initial", "missing-5")
        )
        .await,
        StatusCode::CONFLICT
    );
    assert_eq!(
        review(&ops, "requester", "stale", resubmit("old", "missing-4")).await,
        StatusCode::CONFLICT
    );
    assert_eq!(
        review(
            &ops,
            "requester",
            "submit-4",
            resubmit("initial", "missing-4")
        )
        .await,
        StatusCode::ACCEPTED
    );

    let interrupted = wait(&ops, "pause-mismatch", Phase::ReviewingCommands).await;
    assert!(interrupted.problem.is_some());
    assert!(workspace.join("sent").is_file());
    assert!(!workspace.join("ingress").exists());
    assert_eq!(
        review(
            &ops,
            "requester",
            "submit-4",
            resubmit("initial", "missing-4")
        )
        .await,
        StatusCode::ACCEPTED
    );
    assert_eq!(
        review(
            &ops,
            "requester",
            "refresh",
            commands::Request::Refresh {
                revision: Some("initial".into())
            }
        )
        .await,
        StatusCode::CONFLICT
    );
    assert_eq!(
        submit(ops.clone(), "other-job", "cluster").await.status(),
        StatusCode::CONFLICT
    );

    worker.abort();
    let _ = worker.await;
    drop(ops);
    let ops = Operations::open(cfg, ui.path(), &database)?;
    let worker = tokio::spawn(ops.clone().run());
    fs::write(workspace.join("checked"), "")?;
    assert_eq!(
        review(
            &ops,
            "requester",
            "retry-4",
            commands::Request::Retry {
                action_id: "submit-4".into()
            }
        )
        .await,
        StatusCode::ACCEPTED
    );
    let ready = wait(&ops, "pause-mismatch", Phase::AwaitingApproval).await;
    assert_eq!(
        serde_json::to_value(&ready.review_action)?["result"]["receipt"],
        "Order accepted"
    );
    assert!(!workspace.join("ingress").exists());
    assert_eq!(
        approve_as(ops.clone(), "pause-mismatch", "approver")
            .await
            .status(),
        StatusCode::ACCEPTED
    );
    wait(&ops, "pause-mismatch", Phase::Complete).await;
    assert_eq!(fs::read_to_string(workspace.join("ingress"))?, "opened\n");
    worker.abort();
    Ok(())
}

async fn wait(ops: &Operations, id: &str, phase: Phase) -> Arc<Job> {
    tokio::time::timeout(Duration::from_secs(10), async {
        loop {
            if let Ok(job) = ops.store.lock().unwrap().get(id) {
                if job.phase == phase {
                    return job;
                }
                assert_ne!(job.phase, Phase::Failed, "{:?}", job.problem);
                assert_ne!(job.phase, Phase::IngressUncertain, "{:?}", job.problem);
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("worker did not reach expected phase")
}

#[tokio::test]
async fn ingress_requires_matching_records_and_a_durable_authorized_approval() -> Result<()> {
    let temp = private_dir()?;
    let ui = tempfile::tempdir()?;
    let database = Database::open(temp.path(), Some(ui.path()))?;
    let cfg = fixture(temp.path())?;
    let jobs = cfg.jobs_dir.clone();
    let ops = Operations::open(cfg.clone(), ui.path(), &database)?;
    assert_eq!(
        submit(ops.clone(), "mismatch", "cluster").await.status(),
        StatusCode::ACCEPTED
    );
    assert_eq!(
        approve_as(ops.clone(), "mismatch", "approver")
            .await
            .status(),
        StatusCode::CONFLICT
    );

    let worker = tokio::spawn(ops.clone().run());
    let mismatch = wait(&ops, "mismatch", Phase::Mismatch).await;
    let reconciliation = serde_json::to_value(&mismatch.reconciliation)?;
    assert_eq!(reconciliation["open_orders"]["changed"], 1);
    assert_eq!(reconciliation["gateway_watermarks"]["changed"], 1);
    assert!(!jobs.join("work-mismatch/isolated").exists());
    assert_eq!(
        approve_as(ops.clone(), "mismatch", "approver")
            .await
            .status(),
        StatusCode::CONFLICT
    );

    assert_eq!(
        submit(ops.clone(), "restore", "cluster").await.status(),
        StatusCode::ACCEPTED
    );
    wait(&ops, "restore", Phase::AwaitingApproval).await;
    let workspace = jobs.join("work-restore");
    assert!(workspace.join("isolated").exists());
    assert!(!workspace.join("ingress").exists());
    assert_eq!(
        approve_as(ops.clone(), "restore", "requester")
            .await
            .status(),
        StatusCode::FORBIDDEN
    );
    assert_eq!(
        submit(ops.clone(), "another", "cluster").await.status(),
        StatusCode::CONFLICT
    );
    assert_eq!(
        submit(ops.clone(), "restore", "cluster").await.status(),
        StatusCode::ACCEPTED
    );

    worker.abort();
    let _ = worker.await;
    drop(ops);
    let ops = Operations::open(cfg.clone(), ui.path(), &database)?;
    wait(&ops, "restore", Phase::AwaitingApproval).await;
    assert!(!workspace.join("ingress").exists());
    let approved = approve_as(ops.clone(), "restore", "approver").await;
    assert_eq!(approved.status(), StatusCode::ACCEPTED);
    let approval: serde_json::Value =
        serde_json::from_slice(&to_bytes(approved.into_body(), 4096).await?)?;
    assert_eq!(approval["requested"]["operator"], "requester");
    assert_eq!(
        approval["ingress_approval"]["decisions"][0]["operator"],
        "approver"
    );
    assert_eq!(approval["phase"], "approved");
    assert!(!workspace.join("ingress").exists());
    drop(ops);
    let ops = Operations::open(cfg, ui.path(), &database)?;
    let restored = wait(&ops, "restore", Phase::Approved).await;
    assert_eq!(serde_json::to_value(restored)?, approval);
    let worker = tokio::spawn(ops.clone().run());
    wait(&ops, "restore", Phase::Complete).await;
    assert_eq!(
        approve_as(ops.clone(), "restore", "approver")
            .await
            .status(),
        StatusCode::ACCEPTED
    );
    assert_eq!(fs::read_to_string(workspace.join("ingress"))?, "opened\n");
    worker.abort();
    let _ = worker.await;
    Ok(())
}

#[tokio::test]
async fn restart_recovers_interrupted_phases_and_preserves_job_ids() -> Result<()> {
    let temp = private_dir()?;
    let ui = tempfile::tempdir()?;
    let database = Database::open(temp.path(), Some(ui.path()))?;
    let cfg = fixture(temp.path())?;
    let ops = Operations::open(cfg.clone(), ui.path(), &database)?;
    for (id, plan, phase) in [
        ("projection", "projection", Phase::Replaying),
        ("restore", "cluster", Phase::ReopeningIngress),
    ] {
        assert_eq!(
            submit(ops.clone(), id, plan).await.status(),
            StatusCode::ACCEPTED
        );
        assert!(ops.store.lock().unwrap().update(id, phase, |_| {}).is_ok());
    }
    drop(ops);

    let ops = Operations::open(cfg, ui.path(), &database)?;
    {
        let store = ops.store.lock().unwrap();
        let projection = store.get("projection").ok().unwrap();
        assert_eq!(projection.phase, Phase::Failed);
        assert!(projection.problem.is_some());
        let restore = store.get("restore").ok().unwrap();
        assert_eq!(restore.phase, Phase::IngressUncertain);
        assert!(restore.problem.is_some());
        assert!(store.next().is_none());
    }
    let retry = submit(ops.clone(), "restore", "cluster").await;
    assert_eq!(retry.status(), StatusCode::ACCEPTED);
    let retry: serde_json::Value =
        serde_json::from_slice(&to_bytes(retry.into_body(), 4096).await?)?;
    assert_eq!(retry["id"], "restore");
    assert_eq!(retry["phase"], "ingress_uncertain");
    assert_eq!(
        submit(ops, "new-restore", "cluster").await.status(),
        StatusCode::CONFLICT
    );
    Ok(())
}

#[tokio::test]
async fn shared_database_backup_restores_accounts_and_recovery_jobs() -> Result<()> {
    let temp = private_dir()?;
    let ui = tempfile::tempdir()?;
    let backup = private_dir()?;
    let database = Database::open(temp.path(), Some(ui.path()))?;
    let mut cfg = fixture(temp.path())?;
    cfg.approvals_required.restore_cluster = 1;
    let ops = Operations::open(cfg.clone(), ui.path(), &database)?;
    crate::auth::bootstrap(database.clone(), "manager")?;
    assert_eq!(
        submit(ops.clone(), "restore", "cluster").await.status(),
        StatusCode::ACCEPTED
    );

    let mut other = cfg.clone();
    other.jobs_dir = temp.path().join("other-jobs");
    fs::create_dir(&other.jobs_dir)?;
    assert!(Operations::open(other, ui.path(), &database).is_err());

    Database::backup(temp.path(), backup.path())?;
    let restored = Database::open(backup.path(), Some(ui.path()))?;
    assert!(Operations::open(cfg.clone(), ui.path(), &restored).is_err());
    drop(ops);

    crate::auth::revoke(restored.clone(), "manager")?;
    let ops = Operations::open(cfg, ui.path(), &restored)?;
    let job = ops.store.lock().unwrap().get("restore").ok().unwrap();
    assert_eq!(job.phase, Phase::AwaitingLaunchApproval);
    assert_eq!(job.launch_approval.required, 1);
    Ok(())
}

#[tokio::test]
async fn recovery_stages_require_separate_votes_and_persist_partial_approval() -> Result<()> {
    let temp = private_dir()?;
    let ui = tempfile::tempdir()?;
    let database = Database::open(temp.path(), Some(ui.path()))?;
    let mut cfg = fixture(temp.path())?;
    cfg.approvers.extend(["requester".into(), "second".into()]);
    cfg.approvals_required.restore_cluster = 2;
    cfg.approvals_required.reopen_ingress = 2;
    let jobs = cfg.jobs_dir.clone();
    let ops = Operations::open(cfg.clone(), ui.path(), &database)?;
    let worker = tokio::spawn(ops.clone().run());
    let approve_launch_as = |ops, operator| {
        approve_launch(
            State(Some(ops)),
            headers(operator),
            Path("restore".into()),
            Json(Approval { approve: true }),
        )
    };

    assert_eq!(
        submit(ops.clone(), "restore", "cluster").await.status(),
        StatusCode::ACCEPTED
    );
    wait(&ops, "restore", Phase::AwaitingLaunchApproval).await;
    assert_eq!(
        approve_launch_as(ops.clone(), "outsider").await.status(),
        StatusCode::FORBIDDEN
    );
    assert_eq!(
        approve_launch_as(ops.clone(), "requester").await.status(),
        StatusCode::CONFLICT
    );
    assert_eq!(
        approve_launch_as(ops.clone(), "approver").await.status(),
        StatusCode::ACCEPTED
    );
    assert_eq!(
        approve_launch_as(ops.clone(), "approver").await.status(),
        StatusCode::ACCEPTED
    );
    let job = wait(&ops, "restore", Phase::AwaitingLaunchApproval).await;
    assert_eq!(job.launch_approval.decisions.len(), 1);
    assert!(!jobs.join("work-restore").exists());
    assert_eq!(
        approve_as(ops.clone(), "restore", "second").await.status(),
        StatusCode::CONFLICT
    );

    worker.abort();
    let _ = worker.await;
    drop(ops);
    // Lowering the configured requirements only affects new jobs.
    cfg.approvals_required = ApprovalRequirements::default();
    let ops = Operations::open(cfg, ui.path(), &database)?;
    let worker = tokio::spawn(ops.clone().run());
    let job = wait(&ops, "restore", Phase::AwaitingLaunchApproval).await;
    assert_eq!(job.launch_approval.required, 2);
    assert_eq!(job.launch_approval.decisions.len(), 1);
    assert_eq!(
        approve_launch_as(ops.clone(), "second").await.status(),
        StatusCode::ACCEPTED
    );
    let job = wait(&ops, "restore", Phase::AwaitingApproval).await;
    let ingress = job.ingress_approval.as_ref().unwrap();
    assert_eq!(ingress.required, 2);
    assert!(ingress.decisions.is_empty());
    assert_eq!(
        approve_as(ops.clone(), "restore", "approver")
            .await
            .status(),
        StatusCode::ACCEPTED
    );
    assert_eq!(
        approve_as(ops.clone(), "restore", "approver")
            .await
            .status(),
        StatusCode::ACCEPTED
    );
    wait(&ops, "restore", Phase::AwaitingApproval).await;
    let ingress = jobs.join("work-restore/ingress");
    assert!(!ingress.exists());
    assert_eq!(
        approve_as(ops.clone(), "restore", "second").await.status(),
        StatusCode::ACCEPTED
    );
    wait(&ops, "restore", Phase::Complete).await;
    assert_eq!(fs::read_to_string(ingress)?, "opened\n");
    worker.abort();
    let _ = worker.await;
    Ok(())
}

#[tokio::test]
async fn zero_ingress_approvals_still_requires_successful_reconciliation() -> Result<()> {
    let temp = private_dir()?;
    let ui = tempfile::tempdir()?;
    let database = Database::open(temp.path(), Some(ui.path()))?;
    let mut cfg = fixture(temp.path())?;
    cfg.approvers.clear();
    cfg.approvals_required.reopen_ingress = 0;
    let jobs = cfg.jobs_dir.clone();
    let ops = Operations::open(cfg, ui.path(), &database)?;
    let worker = tokio::spawn(ops.clone().run());

    assert_eq!(
        submit(ops.clone(), "mismatch", "cluster").await.status(),
        StatusCode::ACCEPTED
    );
    wait(&ops, "mismatch", Phase::Mismatch).await;
    assert!(!jobs.join("work-mismatch/ingress").exists());
    assert_eq!(
        submit(ops.clone(), "restore", "cluster").await.status(),
        StatusCode::ACCEPTED
    );
    wait(&ops, "restore", Phase::Complete).await;
    assert_eq!(
        fs::read_to_string(jobs.join("work-restore/ingress"))?,
        "opened\n"
    );
    worker.abort();
    let _ = worker.await;
    Ok(())
}

#[tokio::test]
async fn projection_only_captures_when_no_retained_archive_is_configured() -> Result<()> {
    let temp = private_dir()?;
    let ui = tempfile::tempdir()?;
    let database = Database::open(temp.path(), Some(ui.path()))?;
    let cfg = fixture(temp.path())?;
    let jobs = cfg.jobs_dir.clone();
    let ops = Operations::open(cfg, ui.path(), &database)?;
    let worker = tokio::spawn(ops.clone().run());
    for (plan, expected_capture) in [("projection", true), ("retained", false)] {
        assert_eq!(
            submit(ops.clone(), plan, plan).await.status(),
            StatusCode::ACCEPTED
        );
        wait(&ops, plan, Phase::Complete).await;
        let workspace = jobs.join(format!("work-{plan}"));
        assert_eq!(workspace.join("capture").exists(), expected_capture);
        assert!(workspace.join("rebuilt").exists());
    }
    worker.abort();
    let _ = worker.await;
    Ok(())
}
