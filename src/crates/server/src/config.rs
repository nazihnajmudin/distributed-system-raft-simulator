use clap::Parser;

/// Konfigurasi CLI Arguments untuk Raft Node
#[derive(Parser, Debug)]
#[command(author, version, about, long_about = None)]
pub struct Args {
    /// ID unik node (u64)
    #[arg(long, default_value_t = 1)]
    pub node_id: u64,

    /// Alamat gRPC listen (e.g., 0.0.0.0:50051)
    #[arg(long, default_value = "0.0.0.0:50051")]
    pub grpc_addr: String,

    /// Alamat HTTP listen (e.g., 0.0.0.0:3000)
    #[arg(long, default_value = "0.0.0.0:3000")]
    pub http_addr: String,

    /// List address peer gRPC (node lain), bisa dipanggil berulang: --peer host1:port --peer host2:port
    #[arg(long = "peer")]
    pub peers: Vec<String>,

    /// Address Manager untuk streaming log
    #[arg(long, default_value = "http://manager:8080")]
    pub manager_addr: String,

    /// Direktori data storage
    #[arg(long, default_value = "./data")]
    pub data_dir: String,

    // --- Raft Policies (Optional overrides) ---

    /// Interval Heartbeat (ms)
    #[arg(long, default_value_t = 100)]
    pub heartbeat_interval: u64,

    /// Timeout Election Min (ms)
    #[arg(long, default_value_t = 500)]
    pub election_timeout_min: u64,

    /// Timeout Election Max (ms)
    #[arg(long, default_value_t = 1000)]
    pub election_timeout_max: u64,
}

/**
 * Server Configuration
 * Applicable for global node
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
    /// Memuat konfigurasi dari Args (CLI)
    pub fn from_args(args: Args) -> Self {
        // Kita langsung mapping dari Args ke Config struct
        // Default values sudah ditangani oleh clap derive macro
        
        Self {
            node_id: args.node_id,
            node_addr: args.grpc_addr,
            http_addr: args.http_addr,
            
            // Peers diambil dari flag berulang --peer. 
            // Jika kosong, berarti node sendirian (single node cluster start)
            peers: args.peers,
                
            manager_addr: args.manager_addr,

            heartbeat_interval: args.heartbeat_interval,
            election_timeout_min: args.election_timeout_min,
            election_timeout_max: args.election_timeout_max,

            data_dir: args.data_dir,
        }
    }
}