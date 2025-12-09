use std::env;

/**
 * Server Configuration
 * Aplicable for global node
 */
#[derive(Debug, Clone)]
pub struct Config {
    // Cluster
    pub peers: Vec<String>,     // List address peer gRPC (node lain)
    pub manager_addr: String,   // Address Manager untuk streaming log

    // Raft Timing (Milidetik) - Penting untuk tuning
    pub heartbeat_interval: u64,
    pub election_timeout_min: u64,
    pub election_timeout_max: u64,
}

impl Config {
    /// Memuat konfigurasi dari Environment Variables
    pub fn load() -> Self {
        return Self {
            // Peers dipisahkan koma, misal: "node-2:50051,node-3:50051"
            peers: env::var("RAFT_PEERS")
                .unwrap_or_default()
                .split(',')
                .filter(|s| !s.is_empty())
                .map(|s| s.to_string())
                .collect(),
                
            manager_addr: env::var("MANAGER_ADDR")
                .unwrap_or_else(|_| "http://manager:9000".to_string()),

            // Default sesuai paper Raft (Heartbeat << Election Timeout)
            heartbeat_interval: env::var("HEARTBEAT_INTERVAL")
                .unwrap_or_else(|_| "100".to_string())// Default 100ms
                .parse()
                .unwrap_or(100),
                
            election_timeout_min: env::var("ELECTION_TIMEOUT_MIN")
                .unwrap_or_else(|_| "300".to_string())// Default 300ms
                .parse()
                .unwrap_or(300),
                
            election_timeout_max: env::var("ELECTION_TIMEOUT_MAX")
                .unwrap_or_else(|_| "600".to_string())// Default 600ms
                .parse()
                .unwrap_or(600),
        }
    }
}