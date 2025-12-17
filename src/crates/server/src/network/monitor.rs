use tokio::net::TcpStream;
use tokio::io::AsyncWriteExt;
use tokio::sync::mpsc;
use common::events::MonitorEvent;
use std::time::Duration;
use anyhow::Result;

// WAFI

/**
 * Client TCP yang berjalan di background pada setiap Server.
 * Bertugas menghubungkan diri ke Manager dan mengirim stream logs.
 */
pub struct MonitorClient {
    manager_addr: String,
    rx: mpsc::Receiver<MonitorEvent>,
}

impl MonitorClient {
    /**
     * Membuat instance client baru
     * @param manager_addr Alamat manager (e.g., "manager:8080")
     * @param rx Receiver channel untuk menerima event dari internal node
     */
    pub fn new(manager_addr: String, rx: mpsc::Receiver<MonitorEvent>) -> Self {
        Self { manager_addr, rx }
    }

    /**
     * Menjalankan loop pengiriman log.
     * Memiliki logika "Silent Retry": Jika koneksi putus, coba connect lagi tanpa panik.
     */
    pub async fn run(mut self) {
        loop {
            // 1. Try connect
            match TcpStream::connect(&self.manager_addr).await {
                Ok(mut stream) => {
                    // 2. Connection established, drain channel
                    while let Some(event) = self.rx.recv().await {
                        let json = serde_json::to_string(&event).unwrap_or_default();
                        let payload = format!("{}\n", json);
                        
                        if let Err(_) = stream.write_all(payload.as_bytes()).await {
                            // Send failed (Manager died?), break to outer loop (reconnect)
                            break; 
                        }
                    }
                }
                Err(_) => {
                    // Manager not ready? Wait a bit before retry
                    tokio::time::sleep(Duration::from_secs(2)).await;
                }
            }
        }
    }
}