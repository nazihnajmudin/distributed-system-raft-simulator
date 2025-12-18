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
        let (tx, rx) = mpsc::channel::<MonitorEvent>(1000);
        let monitor_server = MonitorServer::new(args.monitor_port, tx);

        let ui_config = UIConfig {
            refresh_rate_ms: 250,
            max_events_display: 100,
            use_color: true,
        };
        
        let ui = App::new(rx, docker_ops.clone(), ui_config);

        Ok(Self {
            docker_ops,
            monitor_server,
            ui,
        })
    }

    pub async fn run(&mut self) -> Result<()> {
        let monitor = self.monitor_server.clone();
        tokio::spawn(async move {
            if let Err(e) = monitor.run().await {
                eprintln!("Monitor Server Error: {}", e);
            }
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