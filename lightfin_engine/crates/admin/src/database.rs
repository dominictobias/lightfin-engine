use std::fs::OpenOptions;
use std::path::{Path, PathBuf};
use std::time::Duration;

use anyhow::{Context, Result, ensure};
use rusqlite::{Connection, OpenFlags, TransactionBehavior};

use crate::backup;

const DATABASE_FILE: &str = "admin.sqlite";
const APPLICATION_ID: i32 = 0x4c46_4144; // LFAD
const SCHEMA_VERSION: i32 = 3;

#[derive(Clone)]
pub(super) struct Database(PathBuf);

impl Database {
    pub(super) fn open(dir: &Path, ui_dir: Option<&Path>) -> Result<Self> {
        let dir = dir
            .canonicalize()
            .context("opening admin state directory")?;
        ensure!(dir.is_dir(), "admin state path must be a directory");
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            ensure!(
                dir.metadata()?.permissions().mode() & 0o077 == 0,
                "admin state directory must be private (mode 0700)"
            );
        }
        if let Some(ui_dir) = ui_dir {
            let ui_dir = ui_dir.canonicalize()?;
            ensure!(
                !dir.starts_with(&ui_dir) && !ui_dir.starts_with(&dir),
                "admin state must be stored outside the UI directory"
            );
        }
        let database = Self(dir);
        let mut create = OpenOptions::new();
        create.write(true).create_new(true);
        #[cfg(unix)]
        {
            use std::os::unix::fs::OpenOptionsExt;
            create.mode(0o600);
        }
        match create.open(database.0.join(DATABASE_FILE)) {
            Ok(_) => {}
            Err(error) if error.kind() == std::io::ErrorKind::AlreadyExists => {}
            Err(error) => return Err(error.into()),
        }
        let mut connection = database.connection()?;
        let transaction = connection.transaction_with_behavior(TransactionBehavior::Immediate)?;
        let (application, version) = schema_identity(&transaction)?;
        if (application, version) != (APPLICATION_ID, SCHEMA_VERSION) {
            let objects: usize =
                transaction
                    .query_row("SELECT COUNT(*) FROM sqlite_schema", [], |row| row.get(0))?;
            ensure!(
                application == 0 && version == 0 && objects == 0,
                "unrecognized admin database application or schema version"
            );
            transaction.execute_batch(include_str!("database/schema.sql"))?;
            transaction.pragma_update(None, "application_id", APPLICATION_ID)?;
            transaction.pragma_update(None, "user_version", SCHEMA_VERSION)?;
        }
        transaction.commit()?;
        Ok(database)
    }

    pub(super) fn backup(dir: &Path, output_dir: &Path) -> Result<()> {
        backup::copy_database(
            &dir.join(DATABASE_FILE),
            &output_dir.join(DATABASE_FILE),
            |snapshot| {
                ensure!(
                    schema_identity(snapshot)? == (APPLICATION_ID, SCHEMA_VERSION),
                    "unrecognized admin database application or schema version"
                );
                Ok(())
            },
        )
    }

    pub(super) fn directory(&self) -> &Path {
        &self.0
    }

    pub(super) fn connection(&self) -> Result<Connection> {
        let connection = Connection::open_with_flags(
            self.0.join(DATABASE_FILE),
            OpenFlags::SQLITE_OPEN_READ_WRITE,
        )
        .context("opening admin SQLite database")?;
        connection.busy_timeout(Duration::from_secs(3))?;
        connection.execute_batch("PRAGMA foreign_keys = ON; PRAGMA synchronous = EXTRA;")?;
        Ok(connection)
    }
}

fn schema_identity(connection: &Connection) -> rusqlite::Result<(i32, i32)> {
    Ok((
        connection.pragma_query_value(None, "application_id", |row| row.get(0))?,
        connection.pragma_query_value(None, "user_version", |row| row.get(0))?,
    ))
}
