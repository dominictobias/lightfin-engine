mod invitations;

use std::fs::{self, OpenOptions};
use std::path::{Path, PathBuf};
use std::time::Duration;

use anyhow::{Context, Result, ensure};
use rusqlite::{
    Connection, OpenFlags, OptionalExtension, Transaction, TransactionBehavior, params,
};

use super::{PublicKeys, random_token};
use crate::{operator::valid_identity, unix_ms};

pub(super) use invitations::InvitationError;

const DATABASE_FILE: &str = "admin.sqlite";
const APPLICATION_ID: i32 = 0x4c46_4144; // LFAD
const SCHEMA_VERSION: i32 = 1;

pub(super) struct Store(PathBuf);

pub(super) enum Account {
    PendingInvitation,
    Invited {
        hash: String,
        expires_at_ms: u64,
    },
    Active {
        generation: String,
        keys: PublicKeys,
    },
    Revoked,
}

impl Store {
    pub(super) fn open(path: &Path) -> Result<Self> {
        let store = Self(Self::directory(path)?);
        let mut create = OpenOptions::new();
        create.write(true).create_new(true);
        #[cfg(unix)]
        {
            use std::os::unix::fs::OpenOptionsExt;
            create.mode(0o600);
        }
        match create.open(store.0.join(DATABASE_FILE)) {
            Ok(_) => {}
            Err(error) if error.kind() == std::io::ErrorKind::AlreadyExists => {}
            Err(error) => return Err(error.into()),
        }
        let mut connection = store.connection()?;
        let transaction = connection.transaction_with_behavior(TransactionBehavior::Immediate)?;
        let application: i32 =
            transaction.pragma_query_value(None, "application_id", |row| row.get(0))?;
        let version: i32 =
            transaction.pragma_query_value(None, "user_version", |row| row.get(0))?;
        if application == APPLICATION_ID && version == SCHEMA_VERSION {
            return Ok(store);
        }
        let objects: usize =
            transaction.query_row("SELECT COUNT(*) FROM sqlite_schema", [], |row| row.get(0))?;
        ensure!(
            application == 0 && version == 0 && objects == 0,
            "unrecognized admin database application or schema version"
        );
        transaction.execute_batch(include_str!("store/schema.sql"))?;
        transaction.pragma_update(None, "application_id", APPLICATION_ID)?;
        transaction.pragma_update(None, "user_version", SCHEMA_VERSION)?;
        transaction.commit()?;
        Ok(store)
    }

    pub(super) fn directory(path: &Path) -> Result<PathBuf> {
        let path = path
            .canonicalize()
            .context("opening local accounts directory")?;
        ensure!(path.is_dir(), "local accounts path must be a directory");
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            ensure!(
                fs::metadata(&path)?.permissions().mode() & 0o077 == 0,
                "local accounts directory must be private (mode 0700)"
            );
        }
        Ok(path)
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

    pub(super) fn generation_matches(&self, account: &str, generation: &str) -> Result<bool> {
        Ok(self.connection()?.query_row(
            "SELECT EXISTS(SELECT 1 FROM accounts WHERE id = ?1 AND generation = ?2)",
            params![account, generation],
            |row| row.get(0),
        )?)
    }

    pub(super) fn read_account(connection: &Connection, account: &str) -> Result<Option<Account>> {
        let row = connection
            .query_row(
                "SELECT a.generation, i.state, i.code_hash, i.expires_at_ms
             FROM accounts a LEFT JOIN invitations i ON i.id = a.current_invitation
             WHERE a.id = ?1",
                [account],
                |row| {
                    Ok((
                        row.get::<_, Option<String>>(0)?,
                        row.get::<_, Option<String>>(1)?,
                        row.get::<_, Option<String>>(2)?,
                        row.get::<_, Option<u64>>(3)?,
                    ))
                },
            )
            .optional()?;
        let Some((generation, state, hash, expires_at_ms)) = row else {
            return Ok(None);
        };
        if let Some(generation) = generation {
            let mut statement = connection.prepare(
                "SELECT public_key FROM account_keys WHERE account_id = ?1 ORDER BY position",
            )?;
            let mut keys = statement.query_map([account], |row| row.get::<_, String>(0))?;
            let sign_in = keys.next().context("active account lacks a public key")??;
            let recovery = keys.collect::<rusqlite::Result<_>>()?;
            return Ok(Some(Account::Active {
                generation,
                keys: PublicKeys { sign_in, recovery },
            }));
        }
        Ok(Some(match state.as_deref() {
            Some("pending") => Account::PendingInvitation,
            Some("issued") => Account::Invited {
                hash: hash.context("invitation lacks a hash")?,
                expires_at_ms: expires_at_ms.context("invitation lacks an expiry")?,
            },
            _ => Account::Revoked,
        }))
    }

    pub(super) fn activate(
        connection: &Transaction<'_>,
        account: &str,
        keys: PublicKeys,
    ) -> Result<String> {
        let generation = random_token()?;
        let mut key_exists = connection
            .prepare("SELECT EXISTS(SELECT 1 FROM account_keys WHERE public_key = ?1)")?;
        for key in std::iter::once(&keys.sign_in).chain(&keys.recovery) {
            ensure!(
                !key_exists.query_row([key], |row| row.get::<_, bool>(0))?,
                "public key already in use"
            );
        }
        connection.execute("DELETE FROM account_keys WHERE account_id = ?1", [account])?;
        let mut insert = connection.prepare(
            "INSERT INTO account_keys (account_id, position, public_key) VALUES (?1, ?2, ?3)",
        )?;
        for (position, key) in std::iter::once(keys.sign_in)
            .chain(keys.recovery)
            .enumerate()
        {
            insert.execute(params![account, position, key])?;
        }
        let updated = connection.execute(
            "UPDATE accounts SET generation = ?2 WHERE id = ?1",
            params![account, generation],
        )?;
        ensure!(updated == 1, "account does not exist");
        connection.execute(
            "UPDATE invitations SET state = 'enrolled', code_hash = NULL, expires_at_ms = NULL
             WHERE id = (SELECT current_invitation FROM accounts WHERE id = ?1) AND state = 'issued'",
            [account],
        )?;
        Ok(generation)
    }

    pub(super) fn revoke(&self, account: &str) -> Result<()> {
        ensure!(valid_identity(account), "invalid account ID");
        let mut connection = self.connection()?;
        let transaction = connection.transaction_with_behavior(TransactionBehavior::Immediate)?;
        let updated = transaction.execute(
            "UPDATE accounts SET generation = NULL WHERE id = ?1",
            [account],
        )?;
        ensure!(updated == 1, "account does not exist");
        transaction.execute("DELETE FROM account_keys WHERE account_id = ?1", [account])?;
        transaction.execute(
            "UPDATE invitations SET state = 'revoked', code_hash = NULL, expires_at_ms = NULL
             WHERE id = (SELECT current_invitation FROM accounts WHERE id = ?1)",
            [account],
        )?;
        transaction.commit()?;
        Ok(())
    }
}

pub(super) fn valid_invitation(hash: &str, expiry: u64, token: &str) -> bool {
    expiry > unix_ms()
        && blake3::Hash::from_hex(hash).is_ok_and(|hash| hash == blake3::hash(token.as_bytes()))
}
