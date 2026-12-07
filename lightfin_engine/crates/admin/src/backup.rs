use std::fs::{self, File, OpenOptions};
use std::path::{Path, PathBuf};
use std::time::Duration;

use anyhow::{Context, Result, ensure};
use rusqlite::{Connection, MAIN_DB, OpenFlags, backup::NO_PROGRESS};

use crate::{Config, database::Database, unix_ms};

pub(super) fn save(config: &Config, output_dir: &Path) -> Result<PathBuf> {
    ensure!(
        config.needs_database() || config.market_administration.is_some(),
        "no admin databases configured"
    );
    let output_dir = output_dir
        .canonicalize()
        .with_context(|| format!("opening backup directory {}", output_dir.display()))?;
    let mut builder = tempfile::Builder::new();
    let prefix = format!(".admin-backup-{}-", unix_ms());
    builder.prefix(&prefix).rand_bytes(12);
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        builder.permissions(fs::Permissions::from_mode(0o700));
    }
    let stage = builder.tempdir_in(&output_dir)?;
    if config.needs_database() {
        Database::backup(config.state_directory()?, stage.path())?;
    }
    if let Some(market) = &config.market_administration {
        market.backup_audit(stage.path())?;
    }
    File::open(stage.path())?.sync_all()?;

    // Only completed backups have a visible name.
    let name = stage
        .path()
        .file_name()
        .and_then(|name| name.to_str()?.strip_prefix('.'))
        .context("invalid backup staging directory name")?;
    let output = output_dir.join(name);
    fs::rename(stage.path(), &output)
        .with_context(|| format!("publishing backup {}", output.display()))?;
    let _ = stage.keep();
    File::open(output_dir)?.sync_all()?;
    Ok(output)
}

pub(super) fn copy_database(
    source: &Path,
    destination: &Path,
    validate: impl FnOnce(&Connection) -> Result<()>,
) -> Result<()> {
    let reader = Connection::open_with_flags(source, OpenFlags::SQLITE_OPEN_READ_ONLY)
        .with_context(|| format!("opening {}", source.display()))?;
    reader.busy_timeout(Duration::from_secs(3))?;
    let mut create = OpenOptions::new();
    create.write(true).create_new(true);
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt;
        create.mode(0o600);
    }
    let file = create.open(destination)?;
    reader
        .backup(MAIN_DB, destination, NO_PROGRESS)
        .with_context(|| format!("backing up {}", source.display()))?;
    let snapshot = Connection::open_with_flags(destination, OpenFlags::SQLITE_OPEN_READ_ONLY)?;
    validate(&snapshot).with_context(|| format!("validating backup of {}", source.display()))?;
    snapshot.close().map_err(|(_, error)| error)?;
    file.sync_all()?;
    Ok(())
}
