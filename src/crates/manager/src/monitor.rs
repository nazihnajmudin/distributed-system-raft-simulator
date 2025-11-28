use tokio::net::TcpListener;
use tokio::sync::mpsc;
use common::events::MonitorEvent;
use anyhow::Result;

/**
 * Server TCP untuk menerima log dari Nodes
 */
pub struct MonitorServer {
    port: u16,
    sender: mpsc::Sender<MonitorEvent>,
}

impl MonitorServer {
    /**
     * @param port Port untuk listen (e.g., 8080)
     * @param sender Channel untuk kirim event ke UI Thread
     */
    pub fn new(port: u16, sender: mpsc::Sender<MonitorEvent>) -> Self {
        Self { port, sender }
    }

    /**
     * Jalankan loop accept connection
     */
    pub async fn run(&self) -> Result<()> {
        todo!()
    }
}