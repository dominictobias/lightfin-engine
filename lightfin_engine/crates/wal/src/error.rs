use std::path::PathBuf;

use thiserror::Error;

#[derive(Debug, Error)]
pub enum WalError {
    #[error("wal io error: {0}")]
    Io(#[from] std::io::Error),

    #[error("wal writer has shut down")]
    Closed,

    #[error("wal writer queue is full ({capacity} entries pending); rejecting append")]
    QueueFull { capacity: usize },

    #[error("wal sequence space is exhausted")]
    SequenceExhausted,

    #[error("wal entry is {size} bytes; maximum supported size is {max} bytes")]
    EntryTooLarge { size: usize, max: usize },

    #[error("corrupt wal entry in {path}: {reason}")]
    Corrupt { path: PathBuf, reason: String },
}
