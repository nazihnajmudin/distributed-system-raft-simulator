mod docker;
mod monitor;
mod ui;

use common::events::MonitorEvent;
use common::dto::{ClusterInfo, NodeInfo};

use crate::docker::DockerOps;
use crate::monitor::MonitorServer;
use crate::ui::{App, UIConfig};

use tokio::net::TcpListener;
use tokio::sync::mpsc;
use anyhow::Result;
use clap::Parser;
use axum::{routing::get, Router, Json, extract::State};


/**
 * Command line arguments untuk Raft Manager
 */
#[derive(Parser, Debug)]
#[command(name = "raft-manager")]
struct ManagerArgs {
    /// Port untuk monitoring server (TCP)
    #[arg(long, default_value = "8080")]
    monitor_port: u16,
    
    /// Nama Docker network untuk cluster Raft
    #[arg(long, default_value = "cluster-net")]
    network_name: String,
    
    /// Prefix nama untuk container node
    #[arg(long, default_value = "raft-node")]
    node_prefix: String,

    /// Mode verbose untuk logging
    #[arg(short = 'v', long = "verbose")]
    verbose: bool,
}

/**
 * Manager utama yang mengkoordinasikan seluruh komponen sistem Raft
 */
pub struct RaftManager {
    docker_ops: DockerOps,
    monitor_server: MonitorServer,
    ui: App,
}

impl RaftManager {
    /**
     * Membuat instance baru RaftManager dengan konfigurasi yang diberikan
     */
    pub async fn new(args: ManagerArgs) -> Result<Self> {
        // 1. Inisialisasi Docker operations
        let docker_ops = DockerOps::new(&args.node_prefix, &args.network_name).await?;
        
        // 2. Buat channel untuk komunikasi event antar komponen
        let (tx, rx) = mpsc::channel::<MonitorEvent>(1000);
        
        // 3. Inisialisasi monitoring server dengan sender untuk event masuk
        let monitor_server = MonitorServer::new(args.monitor_port, tx.clone());

        // 4. Konfigurasi UI
        let ui_config = UIConfig {
            refresh_rate_ms: 250,
            max_events_display: 100,
            use_color: true,
        };
        
        // 5. Inisialisasi aplikasi UI dengan channel yang sudah dibuat
        let ui = App::new(tx, rx, docker_ops.clone(), ui_config);

        Ok(Self {
            docker_ops,
            monitor_server,
            ui,
        })
    }

    /**
     * Menjalankan semua komponen manager secara bersamaan
     */
    pub async fn run(&mut self) -> Result<()> {
        // 1. Jalankan monitoring server di background
        let monitor = self.monitor_server.clone();
        tokio::spawn(async move {
            let _ = monitor.run().await;
        });

        // 2. Jalankan HTTP discovery server di background
        let docker_ops = self.docker_ops.clone();
        tokio::spawn(async move {
            let app = Router::new()
                .route("/cluster-info", get(handle_cluster_info))
                .with_state(docker_ops);
            
            let listener = TcpListener::bind("0.0.0.0:8081").await.unwrap();
            axum::serve(listener, app).await.unwrap();
        });

        // 3. Jalankan UI utama di foreground
        self.ui.run().await?;
        Ok(())
    }
}

#[tokio::main]
async fn main() -> Result<()> {
    // 1. Parse command line arguments
    let args = ManagerArgs::parse();
    
    // 2. Inisialisasi manager
    println!("Initializing Raft Manager...");
    let mut manager = RaftManager::new(args).await?;
    
    // 3. Jalankan semua komponen
    manager.run().await?;

    Ok(())
}

/**
 * Handler HTTP untuk memberikan informasi cluster ke node-node Raft
 */
async fn handle_cluster_info(State(docker): State<DockerOps>) -> Json<ClusterInfo> {
    // 1. Ambil informasi node dari Docker
    let nodes = docker.list_nodes().await.unwrap_or_default();
    
    // 2. Konversi ke format NodeInfo
    let node_infos = nodes.iter().map(|n| NodeInfo {
        id: n.name.replace("raft-node-", "").parse().unwrap_or(0),
        ip: n.ip_address.clone().unwrap_or_default(),
        status: n.status.clone(),
    }).collect();

    Json(ClusterInfo {
        leader_id: None,
        nodes: node_infos,
    })
}