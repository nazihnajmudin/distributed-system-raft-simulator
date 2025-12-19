use futures_util::StreamExt;
use ratatui::prelude::*;
use crossterm::event::{self, Event, KeyCode, KeyEvent};
use common::events::{MonitorEvent, EventType};
use ratatui::widgets::{Block, Borders, Cell, Paragraph, Row, Table};
use crate::docker::{DockerOps, NodeStatus};
use crate::ui::UIConfig;
use anyhow::Result;
use std::collections::HashMap;

/**
 * Statistik untuk setiap node yang terhubung
 */
#[derive(Debug, Clone, Default)]
pub struct NodeStatistics {
    /// Total event yang diterima dari node ini
    pub total_events: u64,
    /// Timestamp terakhir node mengirim event
    pub last_seen: u64,
    /// Status koneksi node
    pub connection_status: String,
}

/**
 * Mode operasi aplikasi UI
 * Menentukan tampilan dan perilaku yang sedang aktif
 */
#[derive(PartialEq, Clone)]
pub enum AppMode {
    /// Mode utama dashboard dengan overview cluster
    Dashboard,
    /// Mode view logs Docker untuk node tertentu
    LogView { 
        node_id: u64, 
        node_name: String, 
        scroll_y: u16
    },
    /// Mode view logs Raft untuk node tertentu
    RaftLogView { 
        node_id: u64, 
        node_name: String, 
        data: Vec<serde_json::Value>,
        scroll_y: u16 
    },
    /// Mode view key-value store untuk node tertentu
    KvView { 
        node_id: u64, 
        node_name: String, 
        data: serde_json::Value,
        scroll_y: u16 
    },
}

/**
 * Aplikasi utama UI untuk Raft Manager
 * Mengelola state UI, event processing, dan interaksi pengguna
 */
#[derive(Clone)]
pub struct App {
    /// Flag untuk keluar dari aplikasi
    should_quit: bool,
    /// Mode verbose untuk logging tambahan
    verbose: bool,
    /// Tab yang sedang aktif di dashboard
    current_tab: usize,
    /// Buffer event monitoring yang diterima
    events: Vec<MonitorEvent>,
    /// Status semua node dalam cluster
    node_statuses: Vec<NodeStatus>,
    /// Index node yang sedang dipilih di UI
    selected_node: usize,
    /// Buffer untuk input text
    input_buffer: String,
    /// Apakah sedang dalam mode input text
    input_mode: bool,
    /// Statistik untuk setiap node
    node_stats: HashMap<String, NodeStatistics>,
    /// Mode aplikasi saat ini
    mode: AppMode,
    /// Buffer lines untuk log viewer
    log_lines: Vec<String>,
    /// Sender untuk menghentikan stream logs
    log_abort_tx: std::sync::Arc<tokio::sync::Mutex<Option<tokio::sync::oneshot::Sender<()>>>>,
    
    /// Sender untuk mengirim event ke channel
    tx: tokio::sync::mpsc::Sender<MonitorEvent>,
    /// Receiver untuk menerima event dari monitor
    rx: std::sync::Arc<tokio::sync::Mutex<tokio::sync::mpsc::Receiver<MonitorEvent>>>,
    /// Client untuk operasi Docker
    docker: DockerOps,
    /// Konfigurasi UI
    config: UIConfig,

    /// Cache untuk logs Raft setiap node
    raft_logs_cache: HashMap<String, Vec<serde_json::Value>>, 
    /// Cache untuk key-value store setiap node
    kv_store_cache: HashMap<String, HashMap<String, String>>,
}

impl App {
    /**
     * Membuat instance baru App
     * @param tx Sender untuk event channel
     * @param rx Receiver untuk event channel
     * @param docker Client Docker operations
     * @param config Konfigurasi UI
     */
    pub fn new(
        tx: tokio::sync::mpsc::Sender<MonitorEvent>,
        rx: tokio::sync::mpsc::Receiver<MonitorEvent>, 
        docker: DockerOps,
        config: UIConfig
    ) -> Self {
        Self {
            should_quit: false,
            verbose: false,
            current_tab: 0,
            events: Vec::new(),
            node_statuses: Vec::new(),
            selected_node: 0,
            input_buffer: String::new(),
            input_mode: false,
            node_stats: HashMap::new(),
            mode: AppMode::Dashboard,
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

    /**
     * Menjalankan loop utama aplikasi UI
     */
    pub async fn run(&mut self) -> Result<()> {
        // 1. Setup terminal
        let mut terminal = ratatui::Terminal::new(ratatui::backend::CrosstermBackend::new(std::io::stdout()))?;
        crossterm::terminal::enable_raw_mode()?;
        crossterm::execute!(std::io::stdout(), crossterm::terminal::EnterAlternateScreen)?;

        let tick_rate = std::time::Duration::from_millis(self.config.refresh_rate_ms);
        let mut last_tick = std::time::Instant::now();

        loop {
            // 2. Render UI
            terminal.draw(|f| self.ui(f))?;

            // 3. Handle input events
            let timeout = tick_rate
                .checked_sub(last_tick.elapsed())
                .unwrap_or_else(|| std::time::Duration::from_secs(0));

            if crossterm::event::poll(timeout)? {
                if let Event::Key(key) = event::read()? {
                    self.handle_key_event(key).await?;
                }
            }

            // 4. Process incoming monitor events
            let rx_arc = self.rx.clone();
            let mut rx = rx_arc.lock().await;
            while let Ok(event) = rx.try_recv() {
                self.process_monitor_event(event);
            }
            drop(rx);

            // 5. Refresh node status secara periodik
            if last_tick.elapsed().as_secs() >= 1 {
                self.refresh_nodes().await?;
                last_tick = std::time::Instant::now();
            }

            if self.should_quit {
                break;
            }
        }

        // 6. Cleanup terminal
        crossterm::terminal::disable_raw_mode()?;
        crossterm::execute!(std::io::stdout(), crossterm::terminal::LeaveAlternateScreen)?;
        Ok(())
    }

    /// Memperbarui status node dari Docker
    async fn refresh_nodes(&mut self) -> Result<()> {
        match self.docker.list_nodes().await {
            Ok(nodes) => self.node_statuses = nodes,
            Err(e) => if self.verbose { eprintln!("Docker error: {}", e); }
        }
        Ok(())
    }

    /// Memproses event monitoring yang masuk
    fn process_monitor_event(&mut self, event: MonitorEvent) {
        match event.event_type {
            EventType::DockerLog => {
                // 1. Update log lines jika sedang di log view mode
                if let AppMode::LogView { .. } = self.mode {
                    let line = event.payload["line"].as_str().unwrap_or("").to_string();
                    self.log_lines.push(line);
                    if self.log_lines.len() > 1000 { self.log_lines.remove(0); }
                }
            },
            EventType::RaftLogEntry => {
                // 2. Update cache logs Raft
                let logs = self.raft_logs_cache.entry(event.node_id.clone()).or_default();
                logs.push(event.payload);
            },
            EventType::KvUpdate => {
                // 3. Update cache key-value store
                let kv_map = self.kv_store_cache.entry(event.node_id.clone()).or_default();
                if let (Some(k), Some(v)) = (event.payload["key"].as_str(), event.payload["value"].as_str()) {
                    kv_map.insert(k.to_string(), v.to_string());
                }
            },
            _ => {
                // 4. Update statistik node dan event buffer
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

    /// Menangani event keyboard
    async fn handle_key_event(&mut self, key: KeyEvent) -> Result<()> {
        if self.input_mode {
            match key.code {
                KeyCode::Esc => self.input_mode = false,
                KeyCode::Enter => {
                    self.input_mode = false;
                    self.input_buffer.clear();
                },
                KeyCode::Char(c) => self.input_buffer.push(c),
                KeyCode::Backspace => { self.input_buffer.pop(); },
                _ => {}
            }
            return Ok(());
        }

        match &mut self.mode {
            AppMode::Dashboard => {
                match key.code {
                    KeyCode::Char('q') => self.should_quit = true,
                    KeyCode::Tab => self.current_tab = (self.current_tab + 1) % 3,
                    
                    // 1. Navigasi seleksi node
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

                    // 2. Operasi node
                    KeyCode::Char('s') => {
                        if let Some(node) = self.get_selected_node() {
                            let id = self.extract_node_id(&node.name);
                            let _ = self.docker.start_node(id).await;
                        }
                    },
                    KeyCode::Char('x') => {
                        if let Some(node) = self.get_selected_node() {
                            let id = self.extract_node_id(&node.name);
                            let _ = self.docker.stop_node(id).await;
                        }
                    },
                    KeyCode::Char('n') => {
                        let next_id = self.node_statuses.len() as u64 + 1;
                        let peers: Vec<u64> = self.node_statuses.iter().map(|n| self.extract_node_id(&n.name)).collect();
                        
                        if let Err(e) = self.docker.spawn_node(next_id, peers).await {
                            let error_event = MonitorEvent {
                                timestamp: std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH).unwrap().as_millis() as u64,
                                node_id: "MANAGER".to_string(),
                                event_type: EventType::Log,
                                payload: serde_json::json!({ "error": format!("Spawn failed: {}", e) }),
                            };
                            self.process_monitor_event(error_event);
                        }
                    },

                    // 3. Operasi chaos engineering
                    KeyCode::Char('d') => {
                        if let Some(node) = self.get_selected_node() {
                            let id = self.extract_node_id(&node.name);
                            let _ = self.docker.inject_latency(id, 500).await;
                        }
                    },
                    // Network Chaos (untuk demonstrasi)
                    KeyCode::Char('l') => {
                        if let Some(node) = self.get_selected_node() {
                            let id = self.extract_node_id(&node.name);
                            let docker = self.docker.clone();
                            tokio::spawn(async move {
                                if let Err(e) = docker.inject_extreme_chaos(id).await {
                                    eprintln!("Gagal inject chaos: {}", e);
                                }
                            });
                        }
                    },
                    KeyCode::Char('r') => {
                        if let Some(node) = self.get_selected_node() {
                            let id = self.extract_node_id(&node.name);
                            let _ = self.docker.reset_chaos(id).await;
                        }
                    },
                    KeyCode::Char('v') => {
                        if let Some(node) = self.get_selected_node() {
                            let id = self.extract_node_id(&node.name);
                            let name = node.name.clone();
                            self.start_log_stream(id, name).await;
                        }
                    },
                    KeyCode::Char('L') => {
                        if let Some(node) = self.get_selected_node() {
                            let id = self.extract_node_id(&node.name);
                            let name = node.name.clone();
                            self.fetch_raft_logs(id, name).await;
                        }
                    },
                    KeyCode::Char('K') => {
                        if let Some(node) = self.get_selected_node() {
                            let id = self.extract_node_id(&node.name);
                            let name = node.name.clone();
                            self.fetch_kv_store(id, name).await;
                        }
                    }
                    _ => {}
                }
            },
            AppMode::LogView { scroll_y, .. } => {
                match key.code {
                    // 4. Scrolling di log view
                    KeyCode::Up | KeyCode::Char('k') => *scroll_y = scroll_y.saturating_sub(1),
                    KeyCode::Down | KeyCode::Char('j') => *scroll_y = scroll_y.saturating_add(1),
                    KeyCode::PageUp => *scroll_y = scroll_y.saturating_sub(10),
                    KeyCode::PageDown => *scroll_y = scroll_y.saturating_add(10),
                    KeyCode::Esc | KeyCode::Char('q') => {
                        self.stop_log_stream().await;
                        self.mode = AppMode::Dashboard;
                    },
                    _ => {}
                }
            },
            AppMode::RaftLogView { scroll_y, .. } | AppMode::KvView { scroll_y, .. } => {
                match key.code {
                    KeyCode::Up | KeyCode::Char('k') => *scroll_y = scroll_y.saturating_sub(1),
                    KeyCode::Down | KeyCode::Char('j') => *scroll_y = scroll_y.saturating_add(1),
                    KeyCode::Esc | KeyCode::Char('q') => {
                        self.mode = AppMode::Dashboard;
                    },
                    _ => {}
                }
            }
        }
        Ok(())
    }

    /// Render UI berdasarkan mode saat ini
    fn ui(&self, f: &mut Frame) {
        use crate::ui::widgets;
        
        match &self.mode {
            AppMode::Dashboard => {
                let chunks = Layout::default()
                    .direction(Direction::Vertical)
                    .constraints([Constraint::Min(0), Constraint::Length(3)])
                    .split(f.size());

                widgets::NodesWidget::render(f, chunks[0], &self.node_statuses, self.selected_node, &self.node_stats);
                
                let help_text = "q:Quit | n:New | s:Start | x:Stop | l:Latency | d:delay | r:Reset | v:Logs | K:KVlook | L:RaftLog";
                let status = ratatui::widgets::Paragraph::new(help_text)
                    .block(ratatui::widgets::Block::default().borders(ratatui::widgets::Borders::ALL));
                f.render_widget(status, chunks[1]);
            },
            AppMode::LogView { node_name, scroll_y, .. } => {
                let block = Block::default()
                    .title(format!(" DOCKER LOGS: {} (Arrow Keys to Scroll) ", node_name))
                    .borders(Borders::ALL);
                
                let text: String = self.log_lines.join("");
                let paragraph = Paragraph::new(text)
                    .block(block)
                    .wrap(ratatui::widgets::Wrap { trim: false })
                    .scroll((*scroll_y, 0));
                
                f.render_widget(paragraph, f.size());
            },
            AppMode::RaftLogView { node_name, data, .. } => {
                let block = Block::default()
                    .title(format!(" RAFT LOGS: {} ", node_name))
                    .borders(Borders::ALL);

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
                        Constraint::Length(6),
                        Constraint::Length(6),
                        Constraint::Length(10),
                        Constraint::Min(10),
                    ]
                )
                .header(Row::new(vec!["IDX", "TERM", "TYPE", "COMMAND"]).style(Style::default().fg(Color::Yellow)))
                .block(block);
                
                f.render_widget(table, f.size());
            },
            AppMode::KvView { node_name, data, scroll_y, .. } => {
                let block = Block::default()
                    .title(format!(" KV STORE: {} ", node_name))
                    .borders(Borders::ALL);
                
                let pretty_json = serde_json::to_string_pretty(data).unwrap_or_default();
                let paragraph = Paragraph::new(pretty_json)
                    .block(block)
                    .scroll((*scroll_y, 0));
                    
                f.render_widget(paragraph, f.size());
            }
        }
    }

    /// Mendapatkan node yang sedang dipilih
    fn get_selected_node(&self) -> Option<&NodeStatus> {
        self.node_statuses.get(self.selected_node)
    }

    /// Mengekstrak ID node dari nama container
    fn extract_node_id(&self, name: &str) -> u64 {
        name.split('-').last().unwrap_or("0").parse().unwrap_or(0)
    }

    /// Memulai stream logs dari container Docker
    async fn start_log_stream(&mut self, node_id: u64, node_name: String) {
        self.log_lines.clear();
        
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

    /// Menghentikan stream logs yang sedang berjalan
    async fn stop_log_stream(&mut self) {
        let mut guard = self.log_abort_tx.lock().await;
        if let Some(tx) = guard.take() {
            let _ = tx.send(());
        }
    }

    /// Fetch logs Raft dari node melalui HTTP API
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

    /// Fetch key-value store dari node melalui HTTP API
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