#![cfg(unix)]

use std::fs;
use std::os::unix::fs::{DirBuilderExt, PermissionsExt};
use std::path::Path;
use std::process::{Command, Output};

use anyhow::Result;
use rusqlite::{Connection, OpenFlags};
use serde_json::json;

fn admin(config: &Path, args: &[&str]) -> Result<Output> {
    Ok(Command::new(env!("CARGO_BIN_EXE_lightfin-admin"))
        .arg("--config")
        .arg(config)
        .args(args)
        .output()?)
}

fn assert_success(output: &Output) {
    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
}

#[test]
fn publishes_only_complete_backups_of_configured_databases() -> Result<()> {
    let root = tempfile::tempdir()?;
    let state = root.path().join("state");
    fs::DirBuilder::new().mode(0o700).create(&state)?;
    let audit = root.path().join("venue-audit.sqlite");
    let backups = root.path().join("backups");
    fs::create_dir(&backups)?;
    let config = root.path().join("admin.json");
    fs::write(
        &config,
        json!({
            "voters": [{
                "id": 1,
                "command_address": "127.0.0.1:9000",
                "checkpoint_log": "/unused"
            }],
            "state_dir": state,
            "local_accounts": {"origin": "https://ops.example.com"},
            "market_administration": {
                "gateway_id": 9,
                "audit_database": audit,
                "operators": ["manager"]
            }
        })
        .to_string(),
    )?;
    assert_success(&admin(&config, &["bootstrap", "manager"])?);

    let args = ["backup", "--output-dir", backups.to_str().unwrap()];
    let failed = admin(&config, &args)?;
    assert!(!failed.status.success());
    assert!(failed.stdout.is_empty());
    assert!(!audit.exists());
    assert_eq!(fs::read_dir(&backups)?.count(), 0);

    assert_success(&admin(&config, &["init-market-audit"])?);
    let first = admin(&config, &args)?;
    let second = admin(&config, &args)?;
    assert_success(&first);
    assert_success(&second);
    assert_ne!(first.stdout, second.stdout);
    assert_eq!(fs::read_dir(&backups)?.count(), 2);

    let published = String::from_utf8(first.stdout)?;
    let published = Path::new(published.trim_end());
    assert_eq!(published.parent(), Some(backups.canonicalize()?.as_path()));
    assert_eq!(published.metadata()?.permissions().mode() & 0o077, 0);
    assert_eq!(fs::read_dir(published)?.count(), 2);
    let state = published.join("admin.sqlite");
    let audit = published.join("market-audit.sqlite");
    assert_eq!(state.metadata()?.permissions().mode() & 0o077, 0);
    assert_eq!(audit.metadata()?.permissions().mode() & 0o077, 0);
    let state = Connection::open_with_flags(state, OpenFlags::SQLITE_OPEN_READ_ONLY)?;
    let audit = Connection::open_with_flags(audit, OpenFlags::SQLITE_OPEN_READ_ONLY)?;
    let account: String = state.query_row("SELECT id FROM accounts", [], |row| row.get(0))?;
    let gateway: u32 = audit.query_row("SELECT id FROM gateway", [], |row| row.get(0))?;
    assert_eq!(account, "manager");
    assert_eq!(gateway, 9);
    Ok(())
}
