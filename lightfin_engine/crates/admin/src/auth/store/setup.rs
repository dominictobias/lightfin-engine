use std::io::{ErrorKind, Write};

use anyhow::{Context, Result};
use rusqlite::{Connection, OptionalExtension, Transaction, TransactionBehavior};

use super::{Store, random_token};

pub(in crate::auth) const SETUP_CODE_FILE: &str = "setup-code";

impl Store {
    pub(in crate::auth) fn prepare_setup(&self) -> Result<()> {
        let mut connection = self.connection()?;
        let transaction = connection.transaction_with_behavior(TransactionBehavior::Immediate)?;
        let path = self.0.directory().join(SETUP_CODE_FILE);
        transaction.execute("DELETE FROM account_setup", [])?;
        if Self::has_enrolled_users(&transaction)? {
            match std::fs::remove_file(&path) {
                Ok(()) => {}
                Err(error) if error.kind() == ErrorKind::NotFound => {}
                Err(error) => return Err(error).context("removing stale setup code"),
            }
        } else {
            let code = random_token()?;
            let hash = blake3::hash(code.as_bytes());
            transaction.execute(
                "INSERT INTO account_setup (id, code_hash) VALUES (1, ?1)",
                [hash.as_bytes().as_slice()],
            )?;
            let mut file = tempfile::NamedTempFile::new_in(self.0.directory())?;
            writeln!(file, "{code}")?;
            file.as_file().sync_all()?;
            file.persist(&path).context("publishing admin setup code")?;
        }
        transaction.commit()?;
        Ok(())
    }

    fn has_enrolled_users(connection: &Connection) -> Result<bool> {
        Ok(connection.query_row(
            "SELECT EXISTS(SELECT 1 FROM accounts WHERE generation IS NOT NULL)",
            [],
            |row| row.get(0),
        )?)
    }

    pub(in crate::auth) fn setup_required(&self) -> Result<bool> {
        Ok(self.connection()?.query_row(
            "SELECT EXISTS(SELECT 1 FROM account_setup)
             AND NOT EXISTS(SELECT 1 FROM accounts WHERE generation IS NOT NULL)",
            [],
            |row| row.get(0),
        )?)
    }

    pub(in crate::auth) fn valid_setup_code(connection: &Connection, code: &str) -> Result<bool> {
        let hash = connection
            .query_row(
                "SELECT code_hash FROM account_setup WHERE id = 1",
                [],
                |row| row.get::<_, [u8; 32]>(0),
            )
            .optional()?;
        Ok(
            hash.is_some_and(|hash| {
                blake3::Hash::from_bytes(hash) == blake3::hash(code.as_bytes())
            }) && !Self::has_enrolled_users(connection)?,
        )
    }

    pub(in crate::auth) fn create_first_account(
        transaction: &Transaction<'_>,
        account: &str,
    ) -> Result<()> {
        // A previously issued CLI bootstrap must not create another administrator
        // after the wizard finishes. Revoke any open invitation for this ID too.
        transaction.execute(
            "UPDATE invitations SET state = 'revoked', code_hash = NULL, expires_at_ms = NULL
             WHERE state IN ('pending', 'issued') AND (requested_by IS NULL OR account_id = ?1)",
            [account],
        )?;
        transaction.execute(
            "INSERT INTO accounts (id, can_invite) VALUES (?1, 1)
             ON CONFLICT(id) DO UPDATE SET can_invite = 1, current_invitation = NULL",
            [account],
        )?;
        Ok(())
    }
}
