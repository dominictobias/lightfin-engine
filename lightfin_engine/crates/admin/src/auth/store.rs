mod invitations;
mod setup;

use anyhow::{Context, Result, ensure};
use rusqlite::{Connection, OptionalExtension, Transaction, TransactionBehavior, params};

use super::{PublicKeys, random_token};
use crate::database::Database;
use crate::{operator::valid_identity, unix_ms};

pub(super) use invitations::InvitationError;

pub(super) struct Store(pub(super) Database);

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
    pub(super) fn connection(&self) -> Result<Connection> {
        self.0.connection()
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
        connection.execute("DELETE FROM account_setup", [])?;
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
