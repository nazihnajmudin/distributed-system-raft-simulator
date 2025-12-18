mod docker;
mod monitor;
mod ui;

// [FIX] Tambahkan Imports
use crate::docker::DockerOps;
use crate::monitor::MonitorServer;
use crate::ui::{App, UIConfig};

use tokio::sync::mpsc;
use common::events::MonitorEvent;
use anyhow::Result;
use clap::Parser;

use axum::{routing::get, Router, Json, extract::State};
use std::sync::Arc;
use tokio::net::TcpListener;
use common::dto::{ClusterInfo, NodeInfo};

#[derive(Parser, Debug)]
#[command(name = "raft-manager")]
struct ManagerArgs {
    #[arg(long, default_value = "8080")]
    monitor_port: u16,
    
    #[arg(long, default_value = "cluster-net")]
    network_name: String,
    
    #[arg(long, default_value = "raft-node")]
    node_prefix: String,

    #[arg(short = 'v', long = "verbose")]
    verbose: bool,
}

// [FIX] Definisikan Struct RaftManager di sini agar dikenali
pub struct RaftManager {
    docker_ops: DockerOps,
    monitor_server: MonitorServer,
    ui: App,
}

impl RaftManager {
    pub async fn new(args: ManagerArgs) -> Result<Self> {
        let docker_ops = DockerOps::new(&args.node_prefix, &args.network_name).await?;
        
        // Buat channel
        let (tx, rx) = mpsc::channel::<MonitorEvent>(1000);
        
        // Monitor Server menggunakan tx (clone) untuk mengirim data masuk
        let monitor_server = MonitorServer::new(args.monitor_port, tx.clone());

        let ui_config = UIConfig {
            refresh_rate_ms: 250,
            max_events_display: 100,
            use_color: true,
        };
        
        // [FIX] Pass tx dan rx ke App
        let ui = App::new(tx, rx, docker_ops.clone(), ui_config);

        Ok(Self {
            docker_ops,
            monitor_server,
            ui,
        })
    }

    pub async fn run(&mut self) -> Result<()> {
        let monitor = self.monitor_server.clone();
        tokio::spawn(async move {
            let _ = monitor.run().await;
        });

        // [BARU] HTTP Discovery Server (Port 8081 - beda dengan monitoring TCP 8080)
        let docker_ops = self.docker_ops.clone();
        tokio::spawn(async move {
            let app = Router::new()
                .route("/cluster-info", get(handle_cluster_info))
                .with_state(docker_ops);
            
            let listener = TcpListener::bind("0.0.0.0:8081").await.unwrap();
            axum::serve(listener, app).await.unwrap();
        });

        self.ui.run().await?;
        Ok(())
    }
}

#[tokio::main]
async fn main() -> Result<()> {
    let args = ManagerArgs::parse();
    
    // Setup terminal print sebelum masuk raw mode TUI
    println!("Initializing Raft Manager...");
    
    let mut manager = RaftManager::new(args).await?;
    manager.run().await?;

    Ok(())
}

// Handler Discovery
async fn handle_cluster_info(State(docker): State<DockerOps>) -> Json<ClusterInfo> {
    // Fetch real-time status dari Docker
    let nodes = docker.list_nodes().await.unwrap_or_default();
    
    // Cari siapa leader (berdasarkan label yang kita set di UI, atau simplifikasi: manager tidak tahu pasti logic raft, 
    // tapi manager tahu IP semua node. Node yang me-request nanti akan coba connect ke semua.)
    
    let node_infos = nodes.iter().map(|n| NodeInfo {
        id: n.name.replace("raft-node-", "").parse().unwrap_or(0),
        ip: n.ip_address.clone().unwrap_or_default(),
        status: n.status.clone(),
    }).collect();

    Json(ClusterInfo {
        leader_id: None, // Manager tidak track leader secara real-time untuk API ini, biarkan node discover
        nodes: node_infos,
    })
}