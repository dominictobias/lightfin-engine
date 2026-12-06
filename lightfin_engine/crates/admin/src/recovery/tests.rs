use std::fs;
use std::os::unix::fs::PermissionsExt;
use std::time::Duration;

use axum::body::to_bytes;

use super::store::Phase;
use super::*;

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
  capture) mkdir capture ;;
  rebuild-projection) test -s actual.tsv; touch rebuilt ;;
  venue-report)
    if [ "${2##*/}" = work-mismatch ]; then
      printf 'wal_sequence\t42\norder\t2:1\t100\t1\tbuy\t99\t6\t40\ngateway\t2\t1\n' > expected.tsv
    else
      printf 'wal_sequence\t42\ngateway\t2\t3\ngateway\t4\t0\norder\t2:1\t100\t1\tbuy\t99\t5\t40\n' > expected.tsv
    fi ;;
  start-isolated) test -d seed; touch isolated ;;
  reopen-ingress) test -f isolated; printf 'opened\n' >> ingress ;;
  *) exit 1 ;;
esac
"#,
    )?;
    let plan = |source| Plan {
        venue_config: venue_config.clone(),
        adapter: adapter.clone(),
        source,
    };
    Ok(Config {
        jobs_dir,
        recovery_binary,
        operators: HashSet::from(["requester".into()]),
        approvers: HashSet::from(["approver".into()]),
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
            (
                "retained".into(),
                plan(Source::RebuildProjection {
                    archive: Some(archive),
                }),
            ),
        ]),
    })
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
        Json(Approval {
            reopen_ingress: true,
        }),
    )
    .await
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
    let temp = tempfile::tempdir()?;
    let ui = tempfile::tempdir()?;
    let cfg = fixture(temp.path())?;
    let jobs = cfg.jobs_dir.clone();
    let ops = Operations::open(cfg.clone(), ui.path())?;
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
    let ops = Operations::open(cfg.clone(), ui.path())?;
    assert!(!workspace.join("ingress").exists());
    let approved = approve_as(ops.clone(), "restore", "approver").await;
    assert_eq!(approved.status(), StatusCode::ACCEPTED);
    let approval: serde_json::Value =
        serde_json::from_slice(&to_bytes(approved.into_body(), 4096).await?)?;
    assert_eq!(approval["requested"]["operator"], "requester");
    assert_eq!(approval["approved"]["operator"], "approver");
    assert_eq!(approval["phase"], "approved");
    assert!(!workspace.join("ingress").exists());
    drop(ops);
    let ops = Operations::open(cfg, ui.path())?;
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
async fn projection_only_captures_when_no_retained_archive_is_configured() -> Result<()> {
    let temp = tempfile::tempdir()?;
    let ui = tempfile::tempdir()?;
    let cfg = fixture(temp.path())?;
    let jobs = cfg.jobs_dir.clone();
    let ops = Operations::open(cfg, ui.path())?;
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
