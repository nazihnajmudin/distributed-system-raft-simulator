use common::dto::{ClientCmd, ClientResponse};
use anyhow::{Result, anyhow};
use reqwest::Client;
use std::time::Duration;
use std::vec::Vec;

/// Client HTTP untuk komunikasi dengan Raft cluster
/// Menangani auto-redirect dan failover sesuai dengan leader-follower scheme
pub struct RaftHttpClient {
    /// Alamat node yang saat ini dianggap leader
    currentLeader: String,
    /// Daftar semua alamat node yang diketahui untuk failover
    knownServers: Vec<String>,
    /// HTTP client dengan konfigurasi timeout
    httpClient: Client,
    /// Mode verbose untuk debugging dan monitoring
    verbose: bool,
}

impl RaftHttpClient {
    /// Membuat instance baru RaftHttpClient
    /// param servers: Daftar alamat server dalam format "host:port"
    /// param timeoutSecs: Timeout untuk setiap HTTP request dalam detik
    /// param verbose: Flag untuk logging detail request/response
    /// return: Result berisi instance RaftHttpClient atau error
    pub fn new(servers: Vec<String>, timeoutSecs: u64, verbose: bool) -> Result<Self> {
        // TODO: Validasi input - pastikan daftar server tidak kosong
        if servers.is_empty() {
            return Err(anyhow!("Daftar server tidak boleh kosong"));
        }
        
        let timeout = Duration::from_secs(timeoutSecs);
        let httpClient = Client::builder()
            .timeout(timeout)
            .user_agent("raft-client/1.0")
            .build()?;
            
        // TODO: Format alamat dengan http prefix jika belum ada
        let formattedServers: Vec<String> = servers
            .iter()
            .map(|s| {
                if s.starts_with("http://") || s.starts_with("https://") {
                    s.clone()
                } else {
                    format!("http://{}", s)
                }
            })
            .collect();
            
        // Gunakan server pertama sebagai leader awal untuk bootstrap
        let currentLeader = formattedServers[0].clone();
        
        Ok(Self {
            currentLeader,
            knownServers: formattedServers,
            httpClient,
            verbose,
        })
    }

    /**
     * Mengirim command ke cluster dengan auto-redirect logic
     * Mengikuti leader-follower scheme dari Raft Logic yang sudah diimplementasikan teman
     * @param cmd Command yang akan dikirim (ping/get/set/strln/del/append)
     * return: Result berisi ClientResponse atau error
     */
    pub async fn sendCommand(&mut self, cmd: ClientCmd) -> Result<ClientResponse> {
        let mut attempts = 0;
        let maxAttempts = self.knownServers.len() * 3; // Coba semua node beberapa kali
        
        loop {
            attempts += 1;
            if attempts > maxAttempts {
                return Err(anyhow!(
                    "Gagal menghubungi cluster setelah {} percobaan. Cluster mungkin tidak tersedia.", 
                    maxAttempts
                ));
            }
            
            // TODO: Log attempt jika verbose mode
            if self.verbose {
                println!("[Percobaan {}] Mengirim {} ke: {}", attempts, cmd.op, self.currentLeader);
            }
            
            // Logic sesuai komentar asli:
            // 1. POST to self.current_leader
            match self.tryRequest(&cmd).await {
                Ok(response) => {
                    // 2. If Success: return
                    // 3. If Redirect: update self.current_leader -> retry
                    if let Some(ref leaderAddr) = response.leader_redirect {
                        if self.verbose {
                            println!("[Redirect] Node bukan leader, redirect ke: {}", leaderAddr);
                        }
                        // Update current leader dari redirect response (terintegrasi dengan Raft Logic)
                        self.updateLeader(leaderAddr.clone());
                        continue;
                    }
                    
                    // Response berhasil tanpa redirect
                    if self.verbose {
                        println!("[Sukses] Response dari leader: {}", self.currentLeader);
                    }
                    return Ok(response);
                }
                Err(e) => {
                    // 4. If Timeout/Error: pick random other node -> retry
                    if self.verbose {
                        println!("[Error] Gagal menghubungi {}: {}", self.currentLeader, e);
                    }
                    self.tryNextServer();
                }
            }
        }
    }
    
    /// Mencoba mengirim HTTP request ke current leader
    /// param cmd: Command yang akan dikirim
    /// return: Result berisi ClientResponse atau error
    async fn tryRequest(&self, cmd: &ClientCmd) -> Result<ClientResponse> {
        // TODO: Tentukan endpoint berdasarkan operasi (sesuai dengan REST API yang dibuat Wafi)
        let endpoint = match cmd.op.as_str() {
            "ping" => "/ping".to_string(),
            "get" => format!("/kv/{}", cmd.key),
            _ => "/execute".to_string(), // Endpoint untuk write operations sesuai dengan server/network/rest.rs
        };
        
        let url = format!("{}{}", self.currentLeader, endpoint);
        
        // TODO: Pilih method HTTP berdasarkan operasi
        let response = match cmd.op.as_str() {
            "get" | "ping" => {
                // GET request untuk read operations
                self.httpClient
                    .get(&url)
                    .send()
                    .await?
            }
            _ => {
                // POST request untuk write operations (terintegrasi dengan /execute endpoint)
                self.httpClient
                    .post(&url)
                    .json(cmd)
                    .send()
                    .await?
            }
        };
        
        // TODO: Parse response dan handle status code
        if response.status().is_success() {
            let clientResponse: ClientResponse = response.json().await?;
            Ok(clientResponse)
        } else {
            Err(anyhow!(
                "Server merespons dengan status error: {} - {}", 
                response.status(),
                response.status().canonical_reason().unwrap_or("Unknown")
            ))
        }
    }
    
    /// Update alamat leader saat ini berdasarkan redirect response
    /// param leaderAddr: Alamat leader baru dari redirect
    fn updateLeader(&mut self, leaderAddr: String) {
        let originalAddr = leaderAddr.clone(); // Clone untuk logging nanti
        let formattedAddr = if leaderAddr.starts_with("http://") {
            leaderAddr
        } else {
            format!("http://{}", leaderAddr)
        };
        
        self.currentLeader = formattedAddr.clone();
        
        // TODO: Tambahkan ke known servers jika server baru (untuk membership change)
        if !self.knownServers.contains(&formattedAddr) {
            self.knownServers.push(formattedAddr);
            if self.verbose {
                println!("[Discovery] Menambahkan server baru: {}", originalAddr);
            }
        }
    }
    
    /// Beralih ke server lain secara acak untuk failover
    fn tryNextServer(&mut self) {
        if self.knownServers.len() <= 1 {
            return; // Tidak ada server lain untuk dicoba
        }
        
        // TODO: Ambil server selain current leader untuk failover
        let otherServers: Vec<String> = self.knownServers
            .iter()
            .filter(|&s| s != &self.currentLeader)
            .cloned()
            .collect();
            
        if !otherServers.is_empty() {
            // Pilih server pertama yang tersedia (simple round robin)
            let nextServer = &otherServers[0];
            if self.verbose {
                println!("[Failover] Beralih dari {} ke {}", self.currentLeader, nextServer);
            }
            self.currentLeader = nextServer.clone();
        }
    }
    
    /// Mendapatkan alamat leader saat ini
    /// return: String alamat leader yang sedang aktif
    pub fn getCurrentLeader(&self) -> &str {
        &self.currentLeader
    }
    
    /// Mendapatkan daftar semua server yang diketahui
    /// return: Reference ke vector alamat server
    pub fn getKnownServers(&self) -> &Vec<String> {
        &self.knownServers
    }
    
    /// Menambahkan server baru ke daftar known servers (untuk membership change)
    /// param serverAddr: Alamat server baru yang akan ditambahkan
    pub fn addServer(&mut self, serverAddr: String) {
        let originalAddr = serverAddr.clone(); // Clone untuk logging nanti
        let formattedAddr = if serverAddr.starts_with("http://") {
            serverAddr
        } else {
            format!("http://{}", serverAddr)
        };
        
        // TODO: Validasi dan tambahkan server baru
        if !self.knownServers.contains(&formattedAddr) {
            self.knownServers.push(formattedAddr);
            if self.verbose {
                println!("[Config] Menambahkan server: {}", originalAddr);
            }
        }
    }
}