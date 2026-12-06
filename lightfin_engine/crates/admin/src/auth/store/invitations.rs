use anyhow::{Result, ensure};
use rusqlite::{Connection, OptionalExtension, Row, Transaction, TransactionBehavior, params};
use serde::Serialize;

use super::{Account, Store, random_token, unix_ms, valid_identity};
use crate::operator::{Approvals, Decision};

const INVITE_LIFETIME_MS: u64 = 24 * 60 * 60 * 1000;

#[derive(Serialize)]
pub(in crate::auth) struct Invitation {
    pub(in crate::auth) id: String,
    requester: Decision,
    pub(in crate::auth) approval: Approvals,
}

#[derive(Serialize)]
pub(in crate::auth) struct InvitationView {
    account: String,
    grants_invitations: bool,
    state: String,
    expires_at_ms: Option<u64>,
    #[serde(flatten)]
    pub(in crate::auth) invitation: Invitation,
}

#[derive(Debug)]
pub(in crate::auth) enum InvitationError {
    Forbidden,
    Missing,
    Conflict(&'static str),
    Store(anyhow::Error),
}

impl From<anyhow::Error> for InvitationError {
    fn from(error: anyhow::Error) -> Self {
        Self::Store(error)
    }
}

impl From<rusqlite::Error> for InvitationError {
    fn from(error: rusqlite::Error) -> Self {
        Self::Store(error.into())
    }
}

const INVITATION_FIELDS: &str = "id, account_id, grants_invitations, requested_by, requested_at_ms,
     approvals_required, state, expires_at_ms";

impl Store {
    pub(in crate::auth) fn bootstrap(&self, account: &str) -> Result<String> {
        ensure!(valid_identity(account), "invalid account ID");
        let mut connection = self.connection()?;
        let transaction = connection.transaction_with_behavior(TransactionBehavior::Immediate)?;
        let administrator_exists: bool = transaction.query_row(
            "SELECT EXISTS(
                 SELECT 1 FROM accounts WHERE can_invite = 1 AND generation IS NOT NULL
             ) OR EXISTS(
                 SELECT 1 FROM invitations WHERE requested_by IS NULL AND grants_invitations = 1
                 AND account_id != ?1 AND state = 'issued' AND expires_at_ms > ?2
             )",
            params![account, unix_ms()],
            |row| row.get(0),
        )?;
        ensure!(
            !administrator_exists,
            "an invitation administrator already exists or has a bootstrap invitation"
        );
        let current = transaction
            .query_row(
                "SELECT i.id FROM accounts a JOIN invitations i ON i.id = a.current_invitation
             WHERE a.id = ?1 AND i.requested_by IS NULL AND i.state = 'issued'",
                [account],
                |row| row.get::<_, String>(0),
            )
            .optional()?;
        let id = if let Some(id) = current {
            id
        } else {
            ensure!(
                matches!(
                    Self::read_account(&transaction, account)?,
                    None | Some(Account::Revoked)
                ),
                "account is active or has an invitation"
            );
            insert_invitation(&transaction, account, true, None, 0)?
        };
        transaction.execute(
            "UPDATE accounts SET can_invite = 1 WHERE id = ?1",
            [account],
        )?;
        let code = issue_code(&transaction, &id)?;
        transaction.commit()?;
        Ok(code)
    }

    pub(in crate::auth) fn invitations(
        &self,
        operator: &str,
    ) -> Result<Vec<InvitationView>, InvitationError> {
        let mut connection = self.connection()?;
        let transaction = connection.transaction()?;
        require_manager(&transaction, operator)?;
        let mut statement = transaction.prepare(&format!(
            "SELECT {INVITATION_FIELDS} FROM invitations WHERE requested_by IS NOT NULL
             ORDER BY requested_at_ms DESC, id DESC"
        ))?;
        let mut views = statement
            .query_map([], invitation_row)?
            .collect::<rusqlite::Result<Vec<_>>>()?;
        for view in &mut views {
            load_votes(&transaction, view)?;
        }
        Ok(views)
    }

    pub(in crate::auth) fn request_invitation(
        &self,
        account: String,
        operator: String,
        grants_invitations: bool,
        configured: usize,
    ) -> Result<InvitationView, InvitationError> {
        let mut connection = self.connection()?;
        let transaction = connection.transaction_with_behavior(TransactionBehavior::Immediate)?;
        require_manager(&transaction, &operator)?;
        let existing = Self::read_account(&transaction, &account)?;
        if !matches!(existing, None | Some(Account::Revoked)) {
            if matches!(
                existing,
                Some(Account::PendingInvitation | Account::Invited { .. })
            ) && let Some(id) = transaction
                .query_row(
                    "SELECT i.id FROM accounts a JOIN invitations i ON i.id = a.current_invitation
                     WHERE a.id = ?1 AND i.requested_by = ?2 AND i.grants_invitations = ?3",
                    params![account, operator, grants_invitations],
                    |row| row.get::<_, String>(0),
                )
                .optional()?
            {
                return invitation(&transaction, &id);
            }
            return Err(InvitationError::Conflict(
                "This account already exists or has an invitation",
            ));
        }
        let eligible: usize = transaction.query_row(
            "SELECT COUNT(*) FROM accounts WHERE id != ?1 AND can_invite = 1 AND generation IS NOT NULL",
            [&operator],
            |row| row.get(0),
        )?;
        let id = insert_invitation(
            &transaction,
            &account,
            grants_invitations,
            Some(&operator),
            configured.min(eligible),
        )?;
        let view = invitation(&transaction, &id)?;
        transaction.commit()?;
        Ok(view)
    }

    pub(in crate::auth) fn approve(
        &self,
        id: &str,
        operator: String,
    ) -> Result<InvitationView, InvitationError> {
        let mut connection = self.connection()?;
        let transaction = connection.transaction_with_behavior(TransactionBehavior::Immediate)?;
        require_manager(&transaction, &operator)?;
        let mut view = invitation(&transaction, id)?;
        let entry = &mut view.invitation;
        if entry.approval.includes(&operator) {
            return Ok(view);
        }
        if view.state != "pending" {
            return Err(InvitationError::Conflict("This invitation is not pending"));
        }
        let vote = Decision::now(operator);
        entry
            .approval
            .record(&entry.requester.operator, vote.clone())
            .map_err(InvitationError::Conflict)?;
        transaction.execute(
            "INSERT INTO invitation_approvals (invitation_id, operator, at_ms) VALUES (?1, ?2, ?3)",
            params![id, vote.operator, vote.at_ms],
        )?;
        transaction.commit()?;
        Ok(view)
    }

    pub(in crate::auth) fn issue(
        &self,
        id: &str,
        operator: &str,
    ) -> Result<String, InvitationError> {
        let mut connection = self.connection()?;
        let transaction = connection.transaction_with_behavior(TransactionBehavior::Immediate)?;
        require_manager(&transaction, operator)?;
        let view = invitation(&transaction, id)?;
        if view.invitation.requester.operator != operator {
            return Err(InvitationError::Forbidden);
        }
        if !view.invitation.approval.ready() || !matches!(view.state.as_str(), "pending" | "issued")
        {
            return Err(InvitationError::Conflict(
                "This invitation is not ready to issue",
            ));
        }
        let code = issue_code(&transaction, id)?;
        transaction.commit()?;
        Ok(code)
    }
}

fn insert_invitation(
    connection: &Transaction<'_>,
    account: &str,
    grants_invitations: bool,
    requester: Option<&str>,
    required: usize,
) -> Result<String> {
    ensure!(valid_identity(account), "invalid account ID");
    let id = random_token()?;
    connection.execute(
        "INSERT INTO accounts (id, can_invite) VALUES (?1, ?2)
         ON CONFLICT(id) DO UPDATE SET can_invite = excluded.can_invite",
        params![account, grants_invitations],
    )?;
    connection.execute(
        "INSERT INTO invitations (id, account_id, grants_invitations, requested_by, requested_at_ms,
                                  approvals_required, state)
         VALUES (?1, ?2, ?3, ?4, ?5, ?6, 'pending')",
        params![id, account, grants_invitations, requester, unix_ms(), required],
    )?;
    connection.execute(
        "UPDATE accounts SET current_invitation = ?2 WHERE id = ?1",
        params![account, id],
    )?;
    Ok(id)
}

fn issue_code(connection: &Transaction<'_>, id: &str) -> Result<String> {
    let code = random_token()?;
    connection.execute(
        "UPDATE invitations SET state = 'issued', code_hash = ?2, expires_at_ms = ?3 WHERE id = ?1",
        params![
            id,
            blake3::hash(code.as_bytes()).to_hex().as_str(),
            unix_ms() + INVITE_LIFETIME_MS,
        ],
    )?;
    Ok(code)
}

fn require_manager(connection: &Connection, operator: &str) -> Result<(), InvitationError> {
    let authorized = connection.query_row(
        "SELECT EXISTS(SELECT 1 FROM accounts WHERE id = ?1 AND can_invite = 1 AND generation IS NOT NULL)",
        [operator],
        |row| row.get::<_, bool>(0),
    )?;
    if authorized {
        Ok(())
    } else {
        Err(InvitationError::Forbidden)
    }
}

fn invitation(connection: &Connection, id: &str) -> Result<InvitationView, InvitationError> {
    let mut view = connection.query_row(
        &format!("SELECT {INVITATION_FIELDS} FROM invitations WHERE id = ?1 AND requested_by IS NOT NULL"),
        [id],
        invitation_row,
    ).optional()?.ok_or(InvitationError::Missing)?;
    load_votes(connection, &mut view)?;
    Ok(view)
}

fn invitation_row(row: &Row<'_>) -> rusqlite::Result<InvitationView> {
    Ok(InvitationView {
        invitation: Invitation {
            id: row.get(0)?,
            requester: Decision {
                operator: row.get(3)?,
                at_ms: row.get(4)?,
            },
            approval: Approvals::new(row.get(5)?),
        },
        account: row.get(1)?,
        grants_invitations: row.get(2)?,
        state: row.get(6)?,
        expires_at_ms: row.get(7)?,
    })
}

fn load_votes(connection: &Connection, view: &mut InvitationView) -> rusqlite::Result<()> {
    let mut statement = connection.prepare(
        "SELECT operator, at_ms FROM invitation_approvals WHERE invitation_id = ?1 ORDER BY id",
    )?;
    view.invitation.approval.decisions = statement
        .query_map([&view.invitation.id], |row| {
            Ok(Decision {
                operator: row.get(0)?,
                at_ms: row.get(1)?,
            })
        })?
        .collect::<rusqlite::Result<_>>()?;
    Ok(())
}
