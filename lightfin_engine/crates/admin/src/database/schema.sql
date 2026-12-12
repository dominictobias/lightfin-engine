CREATE TABLE accounts (
    id TEXT PRIMARY KEY,
    can_invite INTEGER NOT NULL CHECK (can_invite IN (0, 1)),
    generation TEXT,
    current_invitation TEXT REFERENCES invitations(id)
) STRICT;

CREATE TABLE account_keys (
    public_key TEXT PRIMARY KEY,
    account_id TEXT NOT NULL REFERENCES accounts(id),
    position INTEGER NOT NULL CHECK (position >= 0),
    UNIQUE (account_id, position)
) STRICT;

CREATE TABLE account_setup (
    id INTEGER PRIMARY KEY CHECK (id = 1),
    code_hash BLOB NOT NULL CHECK (length(code_hash) = 32)
) STRICT;

CREATE TABLE invitations (
    id TEXT PRIMARY KEY,
    account_id TEXT NOT NULL REFERENCES accounts(id),
    grants_invitations INTEGER NOT NULL CHECK (grants_invitations IN (0, 1)),
    requested_by TEXT,
    requested_at_ms INTEGER NOT NULL,
    approvals_required INTEGER NOT NULL CHECK (approvals_required >= 0),
    state TEXT NOT NULL CHECK (state IN ('pending', 'issued', 'enrolled', 'revoked')),
    code_hash TEXT,
    expires_at_ms INTEGER,
    CHECK (
        (state = 'issued' AND code_hash IS NOT NULL AND expires_at_ms IS NOT NULL)
        OR (state != 'issued' AND code_hash IS NULL AND expires_at_ms IS NULL)
    )
) STRICT;

CREATE INDEX invitations_by_request_time ON invitations(requested_at_ms DESC);
CREATE UNIQUE INDEX one_open_invitation_per_account ON invitations(account_id)
    WHERE state IN ('pending', 'issued');

CREATE TABLE invitation_approvals (
    id INTEGER PRIMARY KEY,
    invitation_id TEXT NOT NULL REFERENCES invitations(id),
    operator TEXT NOT NULL,
    at_ms INTEGER NOT NULL,
    UNIQUE (invitation_id, operator)
) STRICT;

CREATE TABLE recovery_jobs (
    id TEXT PRIMARY KEY,
    record TEXT NOT NULL
) STRICT, WITHOUT ROWID;
