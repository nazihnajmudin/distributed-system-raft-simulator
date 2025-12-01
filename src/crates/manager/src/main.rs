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
    monitorPort: u16,
    
    /// Docker compose file path untuk manajemen containers
    #[arg(short = 'f', long = "compose-file", default_value = "docker-compose.yml")]
    composeFile: String,
    
    /// Mode verbose untuk debugging
    #[arg(short = 'v', long = "verbose")]
    verbose: bool,
    
    /// Prefix nama container nodes untuk docker operations
    #[arg(long = "node-prefix", default_value = "raft-node")]
    nodePrefix: String,
}

/// Struktur utama Manager yang mengkoordinasikan semua komponen
pub struct RaftManager {
    /// Docker operations handler untuk container management
    dockerOps: docker::DockerOps,
    /// Monitor server untuk menerima events dari nodes
    monitorServer: monitor::MonitorServer,
    /// UI application state untuk TUI
    uiApp: ui::App,
    /// Channel receiver untuk events dari monitor server
    eventReceiver: mpsc::Receiver<MonitorEvent>,
    /// Konfigurasi dari command line arguments
    config: ManagerArgs,
}

impl RaftManager {
    /// Membuat instance baru RaftManager dengan konfigurasi
    /// param config: Konfigurasi dari command line arguments
    /// return: Result berisi instance RaftManager atau error
    pub async fn new(config: ManagerArgs) -> Result<Self> {
        // TODO: 1. Init Docker Client
        let dockerOps = docker::DockerOps::new(&config.composeFile, &config.nodePrefix).await?;
        
        // TODO: Setup channel untuk komunikasi monitor -> UI
        let (eventSender, eventReceiver) = mpsc::channel::<MonitorEvent>(1000);
        
        // TODO: 2. Init Monitor Server
        let monitorServer = monitor::MonitorServer::new(config.monitorPort, eventSender);
        
        // TODO: 3. Init TUI Loop state
        let uiApp = ui::App::new(config.verbose);
        
        Ok(Self {
            dockerOps,
            monitorServer,
            uiApp,
            eventReceiver,
            config,
        })
    }
    
    /// Menjalankan manager dengan semua komponen secara concurrent
    /// return: Result success atau error
    pub async fn run(&mut self) -> Result<()> {
        println!("=== Raft Manager Starting ===");
        println!("Monitor port: {}", self.config.monitorPort);
        println!("Docker compose: {}", self.config.composeFile);
        println!("Verbose mode: {}", self.config.verbose);
        println!();
        
        // TODO: Implementasi concurrent execution untuk semua komponen
        // 1. Monitor server task (background) - menerima events dari nodes
        // 2. UI event processing (background) - process events untuk TUI
        // 3. TUI main loop (foreground) - user interface
        
        // Clone references untuk concurrent tasks
        let monitorTask = {
            let server = self.monitorServer.clone();
            tokio::spawn(async move {
                if let Err(e) = server.run().await {
                    eprintln!("Monitor server error: {}", e);
                }
            })
        };
        
        // TODO: Main TUI loop - simplified approach
        // For now, just run TUI directly without complex event handling
        let tuiResult = self.uiApp.runTui(&self.dockerOps).await;
        
        // Cleanup concurrent tasks ketika TUI selesai
        monitorTask.abort();
        
        tuiResult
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