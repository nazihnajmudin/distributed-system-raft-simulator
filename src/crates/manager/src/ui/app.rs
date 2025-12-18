use futures_util::StreamExt;
use ratatui::prelude::*;
use crossterm::event::{self, Event, KeyCode, KeyEvent};
use common::events::{MonitorEvent, EventType};
use ratatui::widgets::{Block, Borders, Cell, Paragraph, Row, Table};
use crate::docker::{DockerOps, NodeStatus};
use crate::ui::UIConfig; // Pastikan import UIConfig
use anyhow::Result;
use std::collections::HashMap;

// Pastikan struct NodeStatistics didefinisikan atau diimport
#[derive(Debug, Clone, Default)]
pub struct NodeStatistics {
    pub total_events: u64,
    pub last_seen: u64,
    pub connection_status: String,
}

// [BARU] Enum untuk Mode Aplikasi
#[derive(PartialEq, Clone)]
pub enum AppMode {
    Dashboard,
    LogView { 
        node_id: u64, 
        node_name: String, 
        scroll_y: u16 // State Scroll
    },
    RaftLogView { 
        node_id: u64, 
        node_name: String, 
        data: Vec<serde_json::Value>, // Cache data
        scroll_y: u16 
    },
    KvView { 
        node_id: u64, 
        node_name: String, 
        data: serde_json::Value, // Cache data JSON object
        scroll_y: u16 
    },
}

#[derive(Clone)]
pub struct App {
    should_quit: bool,
    verbose: bool,
    current_tab: usize,
    events: Vec<MonitorEvent>,
    node_statuses: Vec<NodeStatus>,
    selected_node: usize,
    input_buffer: String,
    input_mode: bool,
    node_stats: HashMap<String, NodeStatistics>,
    mode: AppMode, // [BARU]
    log_lines: Vec<String>, // [BARU] Buffer logs viewer
    log_abort_tx: std::sync::Arc<tokio::sync::Mutex<Option<tokio::sync::oneshot::Sender<()>>>>, // [BARU] Handle stop logs
    
    // Dependencies
    tx: tokio::sync::mpsc::Sender<MonitorEvent>, // [BARU] Kita butuh Sender juga untuk inject DockerLog
    rx: std::sync::Arc<tokio::sync::Mutex<tokio::sync::mpsc::Receiver<MonitorEvent>>>,
    docker: DockerOps,
    config: UIConfig,

    // Map<NodeID, Vec<LogJSON>>
    raft_logs_cache: HashMap<String, Vec<serde_json::Value>>, 
    // Map<NodeID, Map<Key, Value>>
    kv_store_cache: HashMap<String, HashMap<String, String>>,
}

impl App {
    // Constructor update untuk menerima rx
    pub fn new(
        tx: tokio::sync::mpsc::Sender<MonitorEvent>,
        rx: tokio::sync::mpsc::Receiver<MonitorEvent>, 
        docker: DockerOps,
        config: UIConfig
    ) -> Self {
        Self {
            should_quit: false,
            verbose: false, // Default false, toggle via key
            current_tab: 0,
            events: Vec::new(),
            node_statuses: Vec::new(),
            selected_node: 0,
            input_buffer: String::new(),
            input_mode: false,
            node_stats: HashMap::new(),
            mode: AppMode::Dashboard, // Default
            log_lines: Vec::new(),
            log_abort_tx: std::sync::Arc::new(tokio::sync::Mutex::new(None)),
            tx,
            rx: std::sync::Arc::new(tokio::sync::Mutex::new(rx)),
            docker,
            config,
            raft_logs_cache: HashMap::new(),
            kv_store_cache: HashMap::new(),
        }
    }

    pub async fn run(&mut self) -> Result<()> {
        let mut terminal = ratatui::Terminal::new(ratatui::backend::CrosstermBackend::new(std::io::stdout()))?;
        crossterm::terminal::enable_raw_mode()?;
        crossterm::execute!(std::io::stdout(), crossterm::terminal::EnterAlternateScreen)?;

        let tick_rate = std::time::Duration::from_millis(self.config.refresh_rate_ms);
        let mut last_tick = std::time::Instant::now();

        loop {
            terminal.draw(|f| self.ui(f))?;

            let timeout = tick_rate
                .checked_sub(last_tick.elapsed())
                .unwrap_or_else(|| std::time::Duration::from_secs(0));

            if crossterm::event::poll(timeout)? {
                if let Event::Key(key) = event::read()? {
                    self.handle_key_event(key).await?;
                }
            }

            // [FIX] Borrow Checker Fix
            // Clone Arc-nya dulu. Clone Arc itu murah (cuma increment counter).
            // rx_arc ini milik scope loop, terpisah dari `self`.
            let rx_arc = self.rx.clone(); 
            
            // Lock clone-nya. Ini TIDAK meminjam `self`.
            let mut rx = rx_arc.lock().await;
            
            // Sekarang kita bisa akses rx...
            while let Ok(event) = rx.try_recv() {
                // ...DAN meminjam `self` secara mutable di sini dengan aman.
                self.process_monitor_event(event);
            }
            // Lock drop otomatis di sini
            drop(rx); 

            if last_tick.elapsed().as_secs() >= 1 {
                self.refresh_nodes().await?;
                last_tick = std::time::Instant::now();
            }

            if self.should_quit {
                break;
            }
        }

        crossterm::terminal::disable_raw_mode()?;
        crossterm::execute!(std::io::stdout(), crossterm::terminal::LeaveAlternateScreen)?;
        Ok(())
    }

    async fn refresh_nodes(&mut self) -> Result<()> {
        match self.docker.list_nodes().await {
            Ok(nodes) => self.node_statuses = nodes,
            Err(e) => if self.verbose { eprintln!("Docker error: {}", e); }
        }
        Ok(())
    }

    fn process_monitor_event(&mut self, event: MonitorEvent) {
        match event.event_type {
            EventType::DockerLog => {
                // Hanya update jika sedang di mode LogView
                if let AppMode::LogView { .. } = self.mode {
                    let line = event.payload["line"].as_str().unwrap_or("").to_string();
                    self.log_lines.push(line);
                    // Limit buffer size (auto scroll)
                    if self.log_lines.len() > 1000 { self.log_lines.remove(0); }
                }
            },
            EventType::RaftLogEntry => {
                let logs = self.raft_logs_cache.entry(event.node_id.clone()).or_default();
                // Payload: { index, term, command }
                logs.push(event.payload);
                // Opsional: Sort by index jika urutan network acak
            },
            EventType::KvUpdate => {
                let kv_map = self.kv_store_cache.entry(event.node_id.clone()).or_default();
                // Payload: { key, value }
                if let (Some(k), Some(v)) = (event.payload["key"].as_str(), event.payload["value"].as_str()) {
                    kv_map.insert(k.to_string(), v.to_string());
                }
            },
            _ => {
                // Logic lama untuk tab Events
                let stats = self.node_stats.entry(event.node_id.clone()).or_default();
                stats.total_events += 1;
                stats.last_seen = event.timestamp;
                stats.connection_status = "connected".to_string();

                self.events.push(event);
                if self.events.len() > self.config.max_events_display {
                    self.events.remove(0);
                }
            }
        }
    }

    async fn handle_key_event(&mut self, key: KeyEvent) -> Result<()> {
        if self.input_mode {
            // Handle Input Mode (Text Entry) - skipped for now
            match key.code {
                KeyCode::Esc => self.input_mode = false,
                KeyCode::Enter => {
                    // TODO: Execute command
                    self.input_mode = false;
                    self.input_buffer.clear();
                },
                KeyCode::Char(c) => self.input_buffer.push(c),
                KeyCode::Backspace => { self.input_buffer.pop(); },
                _ => {}
            }
            return Ok(());
        }

        // Normal Mode
        match &mut self.mode {
            AppMode::Dashboard => {
                match key.code {
                    KeyCode::Char('q') => self.should_quit = true,
                    KeyCode::Tab => self.current_tab = (self.current_tab + 1) % 3,
                    
                    // Selection Navigation
                    KeyCode::Down | KeyCode::Char('j') => {
                        if !self.node_statuses.is_empty() {
                            self.selected_node = (self.selected_node + 1) % self.node_statuses.len();
                        }
                    },
                    KeyCode::Up | KeyCode::Char('k') => {
                        if !self.node_statuses.is_empty() {
                            if self.selected_node == 0 {
                                self.selected_node = self.node_statuses.len() - 1;
                            } else {
                                self.selected_node -= 1;
                            }
                        }
                    },

                    // Node Operations
                    KeyCode::Char('s') => { // Start Node
                        if let Some(node) = self.get_selected_node() {
                            let id = self.extract_node_id(&node.name);
                            let _ = self.docker.start_node(id).await;
                        }
                    },
                    KeyCode::Char('x') => { // Stop/Kill Node
                        if let Some(node) = self.get_selected_node() {
                            let id = self.extract_node_id(&node.name);
                            let _ = self.docker.stop_node(id).await;
                        }
                    },
                    KeyCode::Char('n') => { // Spawn New Node
                        let next_id = self.node_statuses.len() as u64 + 1;
                        let peers: Vec<u64> = self.node_statuses.iter().map(|n| self.extract_node_id(&n.name)).collect();
                        
                        // [FIX] Tangkap error
                        if let Err(e) = self.docker.spawn_node(next_id, peers).await {
                            // Simpan ke variable events agar muncul di UI Tab Events
                            let error_event = MonitorEvent {
                                timestamp: std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH).unwrap().as_millis() as u64,
                                node_id: "MANAGER".to_string(),
                                event_type: EventType::Log,
                                payload: serde_json::json!({ "error": format!("Spawn failed: {}", e) }),
                            };
                            self.process_monitor_event(error_event);
                        }
                    },

                    // [BARU] Chaos Operations
                    KeyCode::Char('l') => { // 'l' for Latency
                        if let Some(node) = self.get_selected_node() {
                            let id = self.extract_node_id(&node.name);
                            // Inject 500ms delay
                            let _ = self.docker.inject_latency(id, 500).await;
                        }
                    },
                    KeyCode::Char('r') => { // 'r' for Reset Chaos
                        if let Some(node) = self.get_selected_node() {
                            let id = self.extract_node_id(&node.name);
                            let _ = self.docker.reset_chaos(id).await;
                        }
                    },
                    // [FITUR 1] View Docker Logs (v)
                    KeyCode::Char('v') => {
                        if let Some(node) = self.get_selected_node() {
                            let id = self.extract_node_id(&node.name);
                            self.start_log_stream(id, node.name.clone()).await;
                            // Mode diset di dalam start_log_stream
                        }
                    },
                    KeyCode::Char('L') => {
                        if let Some(node) = self.get_selected_node() {
                            // Cukup ganti mode. Data diambil dari self.raft_logs_cache saat render
                            let node_id_str = format!("node-{}", self.extract_node_id(&node.name));
                            
                            // Clone data dari cache agar aman
                            let data = self.raft_logs_cache.get(&node_id_str).cloned().unwrap_or_default();
                            
                            self.mode = AppMode::RaftLogView { 
                                node_id: self.extract_node_id(&node.name), 
                                node_name: node.name.clone(), 
                                data, // Data dari cache lokal
                                scroll_y: 0 
                            };
                        }
                    },
                    KeyCode::Char('K') => {
                        if let Some(node) = self.get_selected_node() {
                            let node_id_str = format!("node-{}", self.extract_node_id(&node.name));
                            
                            let data_map = self.kv_store_cache.get(&node_id_str).cloned().unwrap_or_default();
                            // Convert Map ke JSON Value untuk tampilan
                            let data_json = serde_json::json!(data_map);

                            self.mode = AppMode::KvView { 
                                node_id: self.extract_node_id(&node.name), 
                                node_name: node.name.clone(), 
                                data: data_json, 
                                scroll_y: 0 
                            };
                        }
                    }
                    _ => {}
                }

                // [WORKAROUND] Karena `start_log_stream` butuh `&mut self` penuh:
                if key.code == KeyCode::Char('v') {
                    if let Some(node) = self.get_selected_node() {
                        let id = self.extract_node_id(&node.name);
                        let name = node.name.clone();
                        self.start_log_stream(id, name).await;
                    }
                }
                if key.code == KeyCode::Char('L') {
                    if let Some(node) = self.get_selected_node() {
                        let id = self.extract_node_id(&node.name);
                        let name = node.name.clone();
                        self.fetch_raft_logs(id, name).await;
                    }
                }
                 if key.code == KeyCode::Char('K') {
                    if let Some(node) = self.get_selected_node() {
                        let id = self.extract_node_id(&node.name);
                        let name = node.name.clone();
                        self.fetch_kv_store(id, name).await;
                    }
                }
            },
            // === LOG VIEW (DOCKER) ===
            // `scroll_y` di sini adalah `&mut u16`
            AppMode::LogView { scroll_y, .. } => {
                match key.code {
                    KeyCode::Esc | KeyCode::Char('q') => {
                        // Stop logs butuh &mut self, jadi kita set flag atau jalankan method
                        // Khusus stop, karena mengubah `self.mode`, kita lakukan setelah logic scroll
                    },
                    // [SCROLLING LOGIC]
                    KeyCode::Up | KeyCode::Char('k') => {
                        *scroll_y = scroll_y.saturating_sub(1);
                    },
                    KeyCode::Down | KeyCode::Char('j') => {
                        *scroll_y = scroll_y.saturating_add(1);
                    },
                    KeyCode::PageUp => {
                        *scroll_y = scroll_y.saturating_sub(10);
                    },
                    KeyCode::PageDown => {
                        *scroll_y = scroll_y.saturating_add(10);
                    },
                    _ => {}
                }

                // Handle Exit
                if key.code == KeyCode::Esc || key.code == KeyCode::Char('q') {
                    self.stop_log_stream().await; // Ini aman jika helper method ini mengubah mode
                    self.mode = AppMode::Dashboard;
                }
            },
            
            // === RAFT LOG VIEW & KV VIEW ===
            AppMode::RaftLogView { scroll_y, .. } | AppMode::KvView { scroll_y, .. } => {
                match key.code {
                    KeyCode::Up | KeyCode::Char('k') => *scroll_y = scroll_y.saturating_sub(1),
                    KeyCode::Down | KeyCode::Char('j') => *scroll_y = scroll_y.saturating_add(1),
                    KeyCode::Esc | KeyCode::Char('q') => {
                        // Exit logic handled below to avoid borrow conflict
                    },
                    _ => {}
                }
                
                if key.code == KeyCode::Esc || key.code == KeyCode::Char('q') {
                    self.mode = AppMode::Dashboard;
                }
            }
        }
        Ok(())
    }

    // Helper UI & Logic
    fn ui(&self, f: &mut Frame) {
        use crate::ui::widgets;
        
        match &self.mode {
            AppMode::Dashboard => {
                // Render Dashboard normal
                let chunks = Layout::default()
                    .direction(Direction::Vertical)
                    .constraints([Constraint::Min(0), Constraint::Length(3)])
                    .split(f.size());

                // Pass nodes dengan Role info ke widgets
                widgets::NodesWidget::render(f, chunks[0], &self.node_statuses, self.selected_node, &self.node_stats);
                
                // Footer
                let help_text = "q:Quit | n:New | s:Start | x:Stop | l:Latency | r:Reset | v:Logs";
                let status = ratatui::widgets::Paragraph::new(help_text)
                    .block(ratatui::widgets::Block::default().borders(ratatui::widgets::Borders::ALL));
                f.render_widget(status, chunks[1]);
            },
            // 1. Docker Log Viewer dengan Scroll
            AppMode::LogView { node_name, scroll_y, .. } => {
                let block = Block::default()
                    .title(format!(" DOCKER LOGS: {} (Arrow Keys to Scroll) ", node_name))
                    .borders(Borders::ALL);
                
                let text: String = self.log_lines.join("");
                
                // Hitung tinggi konten untuk limit scroll (opsional, tapi bagus)
                // let content_height = self.log_lines.len() as u16;
                
                let paragraph = Paragraph::new(text)
                    .block(block)
                    .wrap(ratatui::widgets::Wrap { trim: false })
                    .scroll((*scroll_y, 0)); // [FIX] Terapkan Scroll Offset di sini
                
                f.render_widget(paragraph, f.size());
            },

            // 2. Raft Log Inspector (Table)
            AppMode::RaftLogView { node_name, data, scroll_y, .. } => {
                let block = Block::default()
                    .title(format!(" RAFT LOGS: {} ", node_name))
                    .borders(Borders::ALL);

                // Convert JSON ke Rows
                let rows: Vec<Row> = data.iter().map(|entry| {
                    Row::new(vec![
                        Cell::from(entry["index"].to_string()),
                        Cell::from(entry["term"].to_string()),
                        Cell::from(entry["type"].as_str().unwrap_or("?").to_string()),
                        Cell::from(entry["command"].as_str().unwrap_or("").to_string()),
                    ])
                }).collect();

                let table = Table::new(
                    rows,
                    [
                        Constraint::Length(6),  // Index
                        Constraint::Length(6),  // Term
                        Constraint::Length(10), // Type
                        Constraint::Min(10),    // Command
                    ]
                )
                .header(Row::new(vec!["IDX", "TERM", "TYPE", "COMMAND"]).style(Style::default().fg(Color::Yellow)))
                .block(block)
                // Hacky scroll for Table: Ratatui Table doesn't support .scroll() like Paragraph directly on content easily without state.
                // Untuk simplicity, kita slice rows-nya manual atau gunakan TableState (lebih kompleks).
                // Paling mudah untuk pemula: Gunakan List untuk sekarang, atau Paragraph format text.
                ;
                
                // Agar scroll bekerja pada Table sederhana tanpa stateful widget:
                // Kita harus memotong `rows` berdasarkan `scroll_y`.
                // (Implementasi TableState disarankan untuk produksi, tapi di sini kita skip agar kode pendek)
                
                f.render_widget(table, f.size()); 
                // Note: Scroll table butuh TableState. Jika ingin cepat, render sebagai Text saja.
            },
            
            // 3. KV Store Inspector
            AppMode::KvView { node_name, data, scroll_y, .. } => {
                let block = Block::default()
                    .title(format!(" KV STORE: {} ", node_name))
                    .borders(Borders::ALL);
                
                // Format JSON object menjadi Pretty String
                let pretty_json = serde_json::to_string_pretty(data).unwrap_or_default();
                
                let paragraph = Paragraph::new(pretty_json)
                    .block(block)
                    .scroll((*scroll_y, 0)); // KV view mudah di-scroll
                    
                f.render_widget(paragraph, f.size());
            }
        }
    }

    fn get_selected_node(&self) -> Option<&NodeStatus> {
        self.node_statuses.get(self.selected_node)
    }

    fn extract_node_id(&self, name: &str) -> u64 {
        // name format: prefix-ID (e.g. raft-node-1)
        name.split('-').last().unwrap_or("0").parse().unwrap_or(0)
    }

    // [BARU] Logic Start Stream Logs
    async fn start_log_stream(&mut self, node_id: u64, node_name: String) {
        self.log_lines.clear();
        
        // [FIX] Inisialisasi field scroll_y: 0
        self.mode = AppMode::LogView { 
            node_id, 
            node_name: node_name.clone(),
            scroll_y: 0 
        };

        let docker = self.docker.clone();
        let tx = self.tx.clone();
        let (abort_tx, mut abort_rx) = tokio::sync::oneshot::channel::<()>();
        
        {
            let mut guard = self.log_abort_tx.lock().await;
            *guard = Some(abort_tx);
        }

        // Spawn task background (sama seperti sebelumnya)
        tokio::spawn(async move {
            let mut stream = docker.stream_logs(node_id);
            loop {
                tokio::select! {
                    item = stream.next() => {
                        match item {
                            Some(Ok(log_output)) => {
                                let event = MonitorEvent {
                                    timestamp: 0,
                                    node_id: node_name.clone(),
                                    event_type: EventType::DockerLog,
                                    payload: serde_json::json!({ "line": log_output.to_string() }),
                                };
                                if tx.send(event).await.is_err() { break; }
                            },
                            Some(Err(e)) => {
                                let _ = tx.send(MonitorEvent {
                                    timestamp: 0, node_id: "SYS".into(), event_type: EventType::DockerLog,
                                    payload: serde_json::json!({ "line": format!("Err: {}", e) })
                                }).await;
                                break;
                            },
                            None => break,
                        }
                    }
                    _ = &mut abort_rx => break,
                }
            }
        });
    }

    // [BARU] Stop Stream
    async fn stop_log_stream(&mut self) {
        let mut guard = self.log_abort_tx.lock().await;
        if let Some(tx) = guard.take() {
            let _ = tx.send(());
        }
    }

    // [BARU] Fetch Raft Logs
    async fn fetch_raft_logs(&mut self, node_id: u64, node_name: String) {
        let port = 3000 + node_id;
        let url = format!("http://localhost:{}/debug/raft_logs", port);
        
        let client = reqwest::Client::new();
        let data = match client.get(&url).send().await {
            Ok(resp) => resp.json::<Vec<serde_json::Value>>().await.unwrap_or_default(),
            Err(_) => vec![serde_json::json!({"error": "Failed to fetch logs"})],
        };

        self.mode = AppMode::RaftLogView { 
            node_id, 
            node_name, 
            data, 
            scroll_y: 0 
        };
    }

    // [BARU] Fetch KV Store
    async fn fetch_kv_store(&mut self, node_id: u64, node_name: String) {
        let port = 3000 + node_id;
        let url = format!("http://localhost:{}/debug/kv", port);
        
        let client = reqwest::Client::new();
        let data = match client.get(&url).send().await {
            Ok(resp) => resp.json::<serde_json::Value>().await.unwrap_or(serde_json::json!({})),
            Err(_) => serde_json::json!({"error": "Failed to fetch KV"}),
        };

        self.mode = AppMode::KvView { 
            node_id, 
            node_name, 
            data, 
            scroll_y: 0 
        };
    }
}