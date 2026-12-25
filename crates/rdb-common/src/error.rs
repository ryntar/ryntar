use std::fmt;

/// The single error type of the core. No panics on the data path.
#[derive(Debug)]
pub enum Error {
    Io {
        ctx: String,
        source: std::io::Error,
    },
    /// Corrupted or incompatible data on disk.
    Corrupt(String),
    Config(String),
    InvalidArgument(String),
    NotFound(String),
    /// Query rejected: not enough memory budget.
    MemoryExceeded {
        pool: &'static str,
        requested: usize,
        used: usize,
        limit: usize,
    },
    Unavailable(String),
    Unsupported(String),
    /// Internal error (a panic in a worker task was caught at the query boundary).
    Internal(String),
    /// Artificial failure (recovery tests).
    Injected(String),
}

pub type Result<T> = std::result::Result<T, Error>;

impl fmt::Display for Error {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Error::Io { ctx, source } => write!(f, "I/O error ({ctx}): {source}"),
            Error::Corrupt(m) => write!(f, "corrupt data: {m}"),
            Error::Config(m) => write!(f, "configuration error: {m}"),
            Error::InvalidArgument(m) => write!(f, "invalid argument: {m}"),
            Error::NotFound(m) => write!(f, "not found: {m}"),
            Error::MemoryExceeded {
                pool,
                requested,
                used,
                limit,
            } => write!(
                f,
                "memory budget exceeded in pool '{pool}': requested {requested} bytes, used {used} of {limit}"
            ),
            Error::Unavailable(m) => write!(f, "unavailable: {m}"),
            Error::Unsupported(m) => write!(f, "unsupported: {m}"),
            Error::Internal(m) => write!(f, "internal error: {m}"),
            Error::Injected(m) => write!(f, "injected failure: {m}"),
        }
    }
}

impl std::error::Error for Error {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            Error::Io { source, .. } => Some(source),
            _ => None,
        }
    }
}

impl Error {
    pub fn io(ctx: impl Into<String>, source: std::io::Error) -> Self {
        Error::Io {
            ctx: ctx.into(),
            source,
        }
    }
    pub fn corrupt(m: impl Into<String>) -> Self {
        Error::Corrupt(m.into())
    }
    pub fn invalid(m: impl Into<String>) -> Self {
        Error::InvalidArgument(m.into())
    }
}

/// `io_ctx!(expr, "open {}", path)` — adds context to an io::Error.
#[macro_export]
macro_rules! io_ctx {
    ($e:expr, $($arg:tt)*) => {
        $e.map_err(|err| $crate::Error::io(format!($($arg)*), err))
    };
}
