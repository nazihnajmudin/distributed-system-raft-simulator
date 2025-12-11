use std::env;
use crate::utils::parse_node_id;

/**
 * Server Configuration
 * Aplicable for global node
 */
#[derive(Debug, Clone)]
pub struct Config {
    /// Identity
    pub node_id: u64,           // ID unik node (u64)
    pub node_addr: String,      // Alamat gRPC listen (0.0.0.0:50051)
    pub http_addr: String,      // Alamat HTTP listen (0.0.0.0:3000)

    /// Cluster
    pub peers: Vec<String>,     // List address peer gRPC (node lain)
    pub manager_addr: String,   // Address Manager untuk streaming log

    /// Raft Policies
    pub heartbeat_interval: u64,
    pub election_timeout_min: u64,
    pub election_timeout_max: u64,

    /// Storage
    pub data_dir: String,
}

impl Config {
    /// Memuat konfigurasi dari Environment Variables
    pub fn load() -> Self {
        let node_id_str = env::var("NODE_ID").unwrap_or_else(|_| "1".to_string());
        let node_id = parse_node_id(&node_id_str);
        let final_id = if node_id == 0 { 1 } else { node_id };
        
        return Self {
            // node_id: env::var("NODE_ID")
            //     .unwrap_or_else(|_| "1".to_string())
            //     .parse()
            //     .expect("NODE_ID harus berupa angka (u64)"),
            node_id: final_id,

            node_addr: env::var("NODE_ADDR").unwrap_or_else(|_| "0.0.0.0:50051".to_string()),
            http_addr: env::var("HTTP_ADDR").unwrap_or_else(|_| "0.0.0.0:3000".to_string()),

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

            data_dir: env::var("DATA_DIR").unwrap_or_else(|_| "./data".to_string()),
        }
    }
}