use crate::http::RaftHttpClient;
use common::dto::{ClientCmd, ClientResponse};
use std::io::{self, Write};
use std::vec::Vec;

/// Struktur untuk mengelola REPL session dan state
pub struct ReplSession {
    /// HTTP client untuk komunikasi dengan cluster
    client: RaftHttpClient,
    /// Mode verbose untuk debugging
    verbose: bool,
}

impl ReplSession {
    /// Membuat instance baru ReplSession
    /// param servers: Daftar alamat server untuk koneksi
    /// param timeoutSecs: Timeout untuk HTTP request dalam detik
    /// param verbose: Flag untuk verbose logging
    /// return: Result berisi instance ReplSession atau error
    pub fn new(servers: Vec<String>, timeout_secs: u64, verbose: bool) -> Result<Self, Box<dyn std::error::Error>> {
        let client = RaftHttpClient::new(servers, timeout_secs, verbose)?;
        Ok(Self { client, verbose })
    }
    
    /// Menjalankan loop REPL utama
    /// Loop: read stdin -> parse -> http_client.send_command() -> print result
    pub async fn run(&mut self) {
        self.show_welcome();
        
        loop {
            // TODO: Tampilkan prompt dengan info leader saat ini
            self.print_prompt();
            
            // TODO: Baca input dari user
            let mut input = String::new();
            match io::stdin().read_line(&mut input) {
                Ok(_) => {
                    let input = input.trim();
                    
                    // Skip input kosong
                    if input.is_empty() {
                        continue;
                    }
                    
                    // Handle command exit
                    if self.is_exit_command(input) {
                        println!("Keluar dari client...");
                        break;
                    }
                    
                    // Process dan execute command
                    self.process_command(input).await;
                }
                Err(error) => {
                    eprintln!("Error membaca input: {}", error);
                    break;
                }
            }
        }
    }
    
    /// Menampilkan welcome message dan instruksi penggunaan
    fn show_welcome(&self) {
        println!("=== Raft Key-Value Store Client ===");
        println!("Connected to cluster via: {:?}", self.client.get_known_servers());
        println!("Ketik 'help' untuk melihat perintah yang tersedia");
        println!("Ketik 'exit' atau 'quit' untuk keluar\n");
    }
    
    /// Menampilkan prompt dengan informasi leader saat ini
    fn print_prompt(&self) {
        print!("raft[{}]> ", 
            self.client.get_current_leader()
                .trim_start_matches("http://")
                .trim_start_matches("https://")
        );
        io::stdout().flush().unwrap();
    }
    
    /// Mengecek apakah input adalah command exit
    /// param input: String input dari user
    /// return: true jika merupakan exit command
    fn is_exit_command(&self, input: &str) -> bool {
        matches!(input.to_lowercase().as_str(), "exit" | "quit" | "q")
    }
    
    /// Memproses dan mengeksekusi command dari user input
    /// param input: String command yang akan diparse dan diexecute
    async fn process_command(&mut self, input: &str) {
        // TODO: Handle special commands (help, status)
        if input == "help" {
            self.show_help();
            return;
        }
        
        if input.starts_with("status") {
            self.show_status();
            return;
        }
        
        // TODO: Parse dan execute raft command
        match self.parse_command(input) {
            Some(cmd) => {
                // Kirim command ke cluster melalui HTTP client
                match self.client.send_command(cmd).await {
                    Ok(response) => self.display_response(response),
                    Err(e) => eprintln!("Error: {}", e),
                }
            }
            None => {
                eprintln!("Command tidak valid: '{}'", input);
                eprintln!("Ketik 'help' untuk melihat perintah yang tersedia");
            }
        }
    }
    
    /// Parsing string input menjadi ClientCmd sesuai dengan DTO yang didefinisikan
    /// param input: String command dari user
    /// return: Some(ClientCmd) jika parsing berhasil, None jika gagal
    fn parse_command(&self, input: &str) -> Option<ClientCmd> {
        let parts: Vec<&str> = input.split_whitespace().collect();
        
        if parts.is_empty() {
            return None;
        }
        
        let op = parts[0].to_lowercase();
        
        match op.as_str() {
            "ping" => {
                // ping - test koneksi ke cluster (tidak perlu parameter)
                Some(ClientCmd {
                    op: "ping".to_string(),
                    key: String::new(),
                    value: None,
                })
            },
            "get" => {
                // get <key> - ambil value dari key
                if parts.len() != 2 {
                    eprintln!("Usage: get <key>");
                    return None;
                }
                Some(ClientCmd {
                    op: "get".to_string(),
                    key: parts[1].to_string(),
                    value: None,
                })
            },
            "set" => {
                // set <key> <value> - set value untuk key (overwrite jika sudah ada)
                if parts.len() < 3 {
                    eprintln!("Usage: set <key> <value>");
                    return None;
                }
                // Gabungkan semua bagian setelah key sebagai value (handle spasi dalam value)
                let value = parts[2..].join(" ");
                Some(ClientCmd {
                    op: "set".to_string(),
                    key: parts[1].to_string(),
                    value: Some(value),
                })
            },
            "strln" => {
                // strln <key> - dapatkan panjang string dari value key
                if parts.len() != 2 {
                    eprintln!("Usage: strln <key>");
                    return None;
                }
                Some(ClientCmd {
                    op: "strln".to_string(),
                    key: parts[1].to_string(),
                    value: None,
                })
            },
            "del" => {
                // del <key> - hapus key dan return value terakhir
                if parts.len() != 2 {
                    eprintln!("Usage: del <key>");
                    return None;
                }
                Some(ClientCmd {
                    op: "del".to_string(),
                    key: parts[1].to_string(),
                    value: None,
                })
            },
            "append" => {
                // append <key> <value> - append value ke existing key
                if parts.len() < 3 {
                    eprintln!("Usage: append <key> <value>");
                    return None;
                }
                let value = parts[2..].join(" ");
                Some(ClientCmd {
                    op: "append".to_string(),
                    key: parts[1].to_string(),
                    value: Some(value),
                })
            },
            _ => {
                None // Command tidak dikenal
            }
        }
    }
    
    /// Menampilkan response dari server dalam format user-friendly sesuai requirement
    /// param response: Response dari cluster melalui ClientResponse DTO
    fn display_response(&self, response: ClientResponse) {
        if response.success {
            match response.data {
                Some(data) => {
                    if data.is_empty() {
                        // Untuk empty string sesuai requirement: kembalikan ""
                        println!("\"\"");
                    } else {
                        // Response dengan data (untuk get, del, dll)
                        println!("{}", data);
                    }
                },
                None => {
                    // Response sukses tanpa data (untuk set, append: tampilkan "OK")
                    println!("OK");
                }
            }
        } else {
            // TODO: Handle error response
            match response.error {
                Some(error) => eprintln!("Error: {}", error),
                None => eprintln!("Error: Terjadi kesalahan yang tidak diketahui"),
            }
        }
        
        // TODO: Log redirect info dalam verbose mode untuk debugging
        if self.verbose {
            if let Some(redirect) = response.leader_redirect {
                println!("[Debug] Leader redirect to: {}", redirect);
            }
        }
    }
    
    /// Menampilkan status koneksi dan informasi cluster
    fn show_status(&self) {
        println!("\n=== Status Koneksi ===");
        println!("Current Leader: {}", self.client.get_current_leader());
        println!("Known Servers: {:?}", self.client.get_known_servers());
        println!("Verbose Mode: {}", self.verbose);
        println!();
    }
    
    /// Menampilkan help dengan daftar command yang tersedia sesuai requirement
    fn show_help(&self) {
        println!("\n=== Perintah yang Tersedia ===");
        println!("\nKoneksi:");
        println!("  ping                    - Test koneksi ke cluster (response: PONG)");
        println!("  status                  - Tampilkan status koneksi dan cluster");
        
        println!("\nKey-Value Operations:");
        println!("  get <key>              - Ambil value dari key");
        println!("  set <key> <value>      - Set value untuk key (overwrite jika sudah ada)");
        println!("  del <key>              - Hapus key dan return value terakhir");
        println!("  append <key> <value>   - Append value ke key yang sudah ada");
        println!("  strln <key>            - Dapatkan panjang string dari value key");
        
        println!("\nSistem:");
        println!("  help                   - Tampilkan pesan bantuan ini");
        println!("  exit | quit | q        - Keluar dari program");
        
        println!("\n=== Contoh Penggunaan ===");
        println!("  set kunci satu         # Set key 'kunci' dengan value 'satu'");
        println!("  append kunci dua       # Append 'dua' ke value existing");
        println!("  get kunci              # Hasil: \"satudua\"");
        println!("  strln kunci            # Hasil: 7");
        println!("  del kunci              # Hasil: \"satudua\" dan hapus key");
        
        println!("\n=== Catatan ===");
        println!("  - Client otomatis melakukan redirect jika menghubungi follower");
        println!("  - Semua write operations hanya bisa dilakukan ke leader");
        println!("  - Client melakukan failover otomatis jika leader tidak tersedia");
        println!();
    }
}

/** 
 * Read-Eval-Print Loop untuk User Input
 * Entry point function untuk menjalankan REPL session
 * param servers: Daftar alamat server untuk koneksi awal
 * param timeoutSecs: Timeout untuk HTTP request dalam detik
 * param verbose: Flag untuk mode verbose logging
 */
pub async fn run_repl(servers: Vec<String>, timeout_secs: u64, verbose: bool) {
    // Loop: read stdin -> parse -> http_client.send_command() -> print result
    match ReplSession::new(servers, timeout_secs, verbose) {
        Ok(mut session) => {
            session.run().await;
        }
        Err(e) => {
            eprintln!("Gagal menginisialisasi REPL session: {}", e);
            eprintln!("Pastikan format server address benar (host:port)");
            std::process::exit(1);
        }
    }
}