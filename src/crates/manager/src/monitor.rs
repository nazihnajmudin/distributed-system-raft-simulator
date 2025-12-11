use tokio::net::{TcpListener, TcpStream};
use tokio::sync::mpsc;
use tokio::io::{AsyncBufReadExt, BufReader};
use common::events::MonitorEvent;
use anyhow::{Result, anyhow};
use serde_json;

/**
 * Server TCP untuk menerima log dan events dari Raft Nodes
 * Bertindak sebagai collector untuk monitoring data real-time
 */
#[derive(Clone)]
pub struct MonitorServer {
    /// Port untuk listen incoming connections dari nodes
    port: u16,
    /// Channel sender untuk mengirim events ke UI thread
    sender: mpsc::Sender<MonitorEvent>,
}

impl MonitorServer {
    /**
     * Membuat instance baru MonitorServer
     * @param port Port untuk listen (e.g., 8080)
     * @param sender Channel untuk kirim event ke UI Thread
     * return: Instance MonitorServer baru
     */
    pub fn new(port: u16, sender: mpsc::Sender<MonitorEvent>) -> Self {
        Self { port, sender }
    }

    /**
     * Jalankan loop accept connection dari multiple nodes
     * Menerima koneksi TCP dari nodes secara concurrent untuk real-time monitoring
     * return: Result success atau error
     */
    pub async fn run(&self) -> Result<()> {
        let bind_addr = format!("0.0.0.0:{}", self.port);
        let listener = TcpListener::bind(&bind_addr).await?;
        
        println!("Monitor server listening on {}", bind_addr);
        
        loop {
            match listener.accept().await {
                Ok((stream, addr)) => {
                    println!("New connection from: {}", addr);
                    
                    // TODO: Handle setiap connection dalam task terpisah untuk concurrent processing
                    let sender_clone = self.sender.clone();
                    tokio::spawn(async move {
                        if let Err(e) = Self::handle_connection(stream, sender_clone).await {
                            eprintln!("Error handling connection from {}: {}", addr, e);
                        }
                        println!("Connection from {} closed", addr);
                    });
                }
                Err(e) => {
                    eprintln!("Failed to accept connection: {}", e);
                    // Continue listening despite errors
                }
            }
        }
    }
    
    /// Handle individual TCP connection dari satu node
    /// param stream: TCP stream dari node yang terkoneksi
    /// param sender: Channel untuk forward events ke UI
    /// return: Result success atau error
    async fn handle_connection(
        stream: TcpStream,
        sender: mpsc::Sender<MonitorEvent>,
    ) -> Result<()> {
        let mut reader = BufReader::new(stream);
        let mut line_buffer = String::new();
        
        loop {
            line_buffer.clear();
            
            // TODO: Baca line dari TCP stream (events dikirim per line)
            match reader.read_line(&mut line_buffer).await {
                Ok(0) => {
                    // Connection closed by peer (node disconnect)
                    break;
                }
                Ok(_) => {
                    let line = line_buffer.trim();
                    if line.is_empty() {
                        continue;
                    }
                    
                    // TODO: Parse JSON line menjadi MonitorEvent sesuai dengan common::events
                    match Self::parse_monitor_event(line) {
                        Ok(event) => {
                            // Forward event ke UI thread untuk display
                            if let Err(_) = sender.send(event).await {
                                // Channel closed, exit connection handler
                                break;
                            }
                        }
                        Err(e) => {
                            eprintln!("Failed to parse monitor event: {} - Line: {}", e, line);
                        }
                    }
                }
                Err(e) => {
                    return Err(anyhow!("Failed to read from stream: {}", e));
                }
            }
        }
        
        Ok(())
    }
    
    /// Parse string JSON menjadi MonitorEvent
    /// param line: Line JSON dari TCP stream
    /// return: MonitorEvent yang berhasil di-parse atau error
    fn parse_monitor_event(line: &str) -> Result<MonitorEvent> {
        serde_json::from_str(line)
            .map_err(|e| anyhow!("JSON parse error: {}", e))
    }
    
    /// Mendapatkan port yang sedang digunakan server
    /// return: Port number yang sedang di-listen
    pub fn get_port(&self) -> u16 {
        self.port
    }
    
    /// Membuat test event untuk debugging dan testing
    /// param nodeId: ID node pengirim
    /// param message: Pesan test
    /// return: MonitorEvent untuk testing purposes
    pub fn create_test_event(nodeId: String, message: String) -> MonitorEvent {
        use std::time::{SystemTime, UNIX_EPOCH};
        
        let timestamp = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_millis() as u64;
            
        MonitorEvent {
            timestamp,
            node_id: nodeId,
            event_type: common::events::EventType::Log,
            payload: serde_json::json!({
                "message": message,
                "level": "info"
            }),
        }
    }
}

// use tokio::net::{TcpListener, TcpStream};
// use tokio::io::{AsyncBufReadExt, BufReader};
// use tokio::sync::mpsc;
// use std::sync::Arc;
// use anyhow::Result;
// use common::events::MonitorEvent;

// /// Server yang berjalan di Manager untuk menerima log dari Node
// pub struct MonitorServer {
//     port: u16,
//     tx: mpsc::Sender<MonitorEvent>, // Channel ke UI/Logic Manager
// }

// impl MonitorServer {
//     pub fn new(port: u16, tx: mpsc::Sender<MonitorEvent>) -> Self {
//         Self { port, tx }
//     }

//     /// Menjalankan TCP Listener
//     pub async fn run(self) -> Result<()> {
//         let addr = format!("0.0.0.0:{}", self.port);
//         let listener = TcpListener::bind(&addr).await?;
//         println!("Monitor Server listening on {}", addr);

//         loop {
//             // Terima koneksi baru
//             let (socket, _) = listener.accept().await?;
//             let tx = self.tx.clone();

//             // Spawn task untuk setiap koneksi node
//             tokio::spawn(async move {
//                 if let Err(e) = Self::handle_connection(socket, tx).await {
//                     eprintln!("Connection error: {}", e);
//                 }
//             });
//         }
//     }

//     /// Menangani stream data dari satu Node
//     async fn handle_connection(socket: TcpStream, tx: mpsc::Sender<MonitorEvent>) -> Result<()> {
//         // Gunakan BufReader untuk buffering otomatis dan pembacaan per baris
//         let mut reader = BufReader::new(socket);
//         let mut line = String::new();

//         loop {
//             line.clear();
//             // Baca sampai ketemu newline ('\n')
//             let bytes_read = reader.read_line(&mut line).await?;
            
//             if bytes_read == 0 {
//                 // End of Frame (Node putus koneksi)
//                 break; 
//             }

//             // Parse JSON
//             // Trim whitespace di ujung (seperti \n atau \r)
//             let json_str = line.trim();
//             if json_str.is_empty() {
//                 continue;
//             }

//             match serde_json::from_str::<MonitorEvent>(json_str) {
//                 Ok(event) => {
//                     // Kirim ke UI via channel
//                     if tx.send(event).await.is_err() {
//                         // UI Receiver dropped (aplikasi mau tutup)
//                         break;
//                     }
//                 }
//                 Err(e) => {
//                     eprintln!("Gagal parse JSON dari node: '{}'. Error: {}", json_str, e);
//                     // Jangan break, mungkin cuma satu log yang corrupt, lanjut ke baris berikutnya
//                 }
//             }
//         }

//         Ok(())
//     }
// }