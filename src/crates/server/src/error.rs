use std::fmt;

#[derive(Debug)]
pub enum RaftError {
    /// Error saat inisialisasi atau load config
    ConfigError(String),
    /// Wrapper untuk error dari Storage (Sled/IO)
    StorageError(String),
    /// Error komunikasi network (gRPC/HTTP)
    NetworkError(String),
    /// Logika: Mencoba akses log di index yang tidak ada
    LogIndexNotFound(u64),
    /// Logika: Menerima request tapi node ini bukan Leader
    NotLeader {
        term: u64,
        leader_hint: Option<String>,
    },
    /// Error generik
    Unknown(String),
}

// Implementasi Display Error
impl fmt::Display for RaftError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            RaftError::ConfigError(msg) => write!(f, "Config Error: {}", msg),
            RaftError::StorageError(msg) => write!(f, "Storage Error: {}", msg),
            RaftError::NetworkError(msg) => write!(f, "Network Error: {}", msg),
            RaftError::LogIndexNotFound(idx) => write!(f, "Log index not found: {}", idx),
            RaftError::NotLeader { term, .. } => write!(f, "Not Leader (Term: {})", term),
            RaftError::Unknown(msg) => write!(f, "Unknown Error: {}", msg),
        }
    }
}

impl std::error::Error for RaftError {}

/// Memudahkan konversi dari anyhow/IO error ke StorageError
impl From<anyhow::Error> for RaftError {
    fn from(e: anyhow::Error) -> Self {
        return RaftError::StorageError(e.to_string());
    }
}