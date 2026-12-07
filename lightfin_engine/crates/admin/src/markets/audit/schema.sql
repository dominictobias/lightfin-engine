CREATE TABLE gateway (
    singleton INTEGER PRIMARY KEY CHECK (singleton = 1),
    id INTEGER NOT NULL CHECK (id BETWEEN 1 AND 4294967295)
) STRICT;

-- Big-endian byte keys preserve unsigned 64-bit sequences and their order.
CREATE TABLE receipts (
    sequence BLOB PRIMARY KEY CHECK (length(sequence) = 8),
    request_id TEXT NOT NULL UNIQUE,
    operator TEXT NOT NULL,
    submitted_at_ms INTEGER NOT NULL,
    action TEXT NOT NULL,
    approvals_required INTEGER NOT NULL CHECK (approvals_required >= 0),
    wal_sequence BLOB CHECK (length(wal_sequence) = 8),
    outcome TEXT,
    CHECK ((wal_sequence IS NULL) = (outcome IS NULL))
) STRICT, WITHOUT ROWID;

CREATE TABLE approvals (
    sequence BLOB REFERENCES receipts(sequence),
    position INTEGER CHECK (position >= 1),
    operator TEXT NOT NULL,
    at_ms INTEGER NOT NULL,
    PRIMARY KEY (sequence, position),
    UNIQUE (sequence, operator)
) STRICT, WITHOUT ROWID;
