mod docker;
mod monitor;
mod ui;

use tokio::sync::mpsc;
use common::events::MonitorEvent;
use anyhow::Result;
use clap::Parser;

/// Manager untuk Raft Cluster - TUI Visualizer dan Docker Orchestrator
/// Menyediakan monitoring real-time dan kontrol node cluster
#[derive(Parser, Debug)]
#[command(name = "raft-manager")]
#[command(about = "Manager dan visualizer untuk Raft cluster")]
struct ManagerArgs {
    /// Port untuk listen monitoring events dari nodes
    #[arg(short = 'p', long = "port", default_value = "8080")]
    monitor_port: u16,
    
    /// Docker compose file path untuk manajemen containers
    #[arg(short = 'f', long = "compose-file", default_value = "docker-compose.yml")]
    compose_file: String,
    
    /// Mode verbose untuk debugging
    #[arg(short = 'v', long = "verbose")]
    verbose: bool,
    
    /// Prefix nama container nodes untuk docker operations
    #[arg(long = "node-prefix", default_value = "raft-node")]
    node_prefix: String,
}

/// Struktur utama Manager yang mengkoordinasikan semua komponen
pub struct RaftManager {
    /// Docker operations handler untuk container management
    docker_ops: docker::DockerOps,
    /// Monitor server untuk menerima events dari nodes
    monitor_server: monitor::MonitorServer,
    /// UI application state untuk TUI
    ui_app: ui::App,
    /// Channel receiver untuk events dari monitor server
    event_receiver: mpsc::Receiver<MonitorEvent>,
    /// Konfigurasi dari command line arguments
    config: ManagerArgs,
}

impl RaftManager {
    /// Membuat instance baru RaftManager dengan konfigurasi
    /// param config: Konfigurasi dari command line arguments
    /// return: Result berisi instance RaftManager atau error
    pub async fn new(config: ManagerArgs) -> Result<Self> {
        // TODO: 1. Init Docker Client
        let docker_ops = docker::DockerOps::new(&config.compose_file, &config.node_prefix).await?;
        
        // TODO: Setup channel untuk komunikasi monitor -> UI
        let (event_sender, event_receiver) = mpsc::channel::<MonitorEvent>(1000);
        
        // TODO: 2. Init Monitor Server
        let monitor_server = monitor::MonitorServer::new(config.monitor_port, event_sender);
        
        // TODO: 3. Init TUI Loop state
        let ui_app = ui::App::new(config.verbose);
        
        Ok(Self {
            docker_ops,
            monitor_server,
            ui_app,
            event_receiver,
            config,
        })
    }
    
    /// Menjalankan manager dengan semua komponen secara concurrent
    /// return: Result success atau error
    pub async fn run(&mut self) -> Result<()> {
        println!("=== Raft Manager Starting ===");
        println!("Monitor port: {}", self.config.monitor_port);
        println!("Docker compose: {}", self.config.compose_file);
        println!("Verbose mode: {}", self.config.verbose);
        println!();
        
        // TODO: Implementasi concurrent execution untuk semua komponen
        // 1. Monitor server task (background) - menerima events dari nodes
        // 2. UI event processing (background) - process events untuk TUI
        // 3. TUI main loop (foreground) - user interface
        
        // Clone references untuk concurrent tasks
        let monitor_task = {
            let server = self.monitor_server.clone();
            tokio::spawn(async move {
                if let Err(e) = server.run().await {
                    eprintln!("Monitor server error: {}", e);
                }
            })
        };
        
        // TODO: Main TUI loop - simplified approach
        // For now, just run TUI directly without complex event handling
        let tui_result = self.ui_app.runTui(&self.docker_ops).await;
        
        // Cleanup concurrent tasks ketika TUI selesai
        monitor_task.abort();
        
        tui_result
    }
}

#[tokio::main]
async fn main() -> Result<()> {
    let args = ManagerArgs::parse();
    
    // TODO: Inisialisasi dan jalankan manager dengan error handling
    match RaftManager::new(args).await {
        Ok(mut manager) => {
            manager.run().await?;
        }
        Err(e) => {
            eprintln!("Gagal menginisialisasi manager: {}", e);
            std::process::exit(1);
        }
    }
    
    println!("Manager shutdown complete.");
    Ok(())
}

// mod docker;
// mod monitor;
// mod ui; 

// use anyhow::Result;
// use tokio::sync::mpsc;
// use common::events::MonitorEvent;
// use crate::monitor::MonitorServer;
// use crate::docker::DockerOps;
// use crate::ui::App;

// #[tokio::main]
// async fn main() -> Result<()> {
//     // 1. Setup Docker Client
//     // Pastikan docker-compose.yml ada di root project saat manager dijalankan
//     let docker = DockerOps::new("./docker-compose.yml", "raft-node").await?;
    
//     // 2. Channel Event (Monitor -> UI)
//     let (tx, rx) = mpsc::channel::<MonitorEvent>(1000);

//     // 3. Spawn Monitor Server (Port 9000 sesuai default config server)
//     let monitor = MonitorServer::new(9000, tx);
//     tokio::spawn(async move {
//         if let Err(e) = monitor.run().await {
//             eprintln!("Monitor Server CRASH: {}", e);
//         }
//     });

//     // 4. Run UI (Blocking Main Thread)
//     // UI mengambil alih terminal (TUI) dan menerima event dari rx
//     let mut app = App::new(docker, rx);
//     app.run_tui().await?;

//     Ok(())
// }