use ratatui::prelude::*;
use crossterm::event::{self, Event, KeyCode, KeyEvent};
use common::events::{MonitorEvent, EventType};
use crate::docker::{DockerOps, NodeStatus};
use anyhow::Result;
use std::collections::HashMap;

/// State utama aplikasi TUI untuk Manager
/// Mengelola data monitoring dan interaksi user untuk cluster management
#[derive(Clone)]
pub struct App {
    /// Flag untuk keluar dari aplikasi
    should_quit: bool,
    /// Mode verbose untuk debugging
    verbose: bool,
    /// Tab yang sedang aktif (0: Nodes, 1: Events, 2: Commands)
    current_tab: usize,
    /// Daftar events yang diterima dari monitor server
    events: Vec<MonitorEvent>,
    /// Status nodes dari Docker untuk display
    node_statuses: Vec<NodeStatus>,
    /// Index node yang dipilih untuk operasi (add/remove/activate/deactivate)
    selected_node: usize,
    /// Buffer untuk input commands
    input_buffer: String,
    /// Mode input aktif untuk command entry
    input_mode: bool,
    /// Statistik per node untuk monitoring (count events, last seen, dll)
    node_stats: HashMap<String, NodeStatistics>,
}

/// Statistik monitoring per node untuk tracking health dan activity
#[derive(Debug, Clone, Default)]
pub struct NodeStatistics {
    /// Total events yang diterima dari node ini
    pub total_events: u64,
    /// Timestamp event terakhir untuk connection tracking
    pub last_seen: u64,
    /// Status koneksi (connected/disconnected)
    pub connection_status: String,
    /// Count per jenis event (log, election, heartbeat, state_change)
    pub event_counts: HashMap<String, u64>,
}

impl App {
    /// Membuat instance baru App dengan konfigurasi
    /// param verbose: Flag untuk mode verbose logging
    /// return: Instance App baru untuk TUI
    pub fn new(verbose: bool) -> Self {
        Self {
            should_quit: false,
            verbose,
            current_tab: 0,
            events: Vec::new(),
            node_statuses: Vec::new(),
            selected_node: 0,
            input_buffer: String::new(),
            input_mode: false,
            node_stats: HashMap::new(),
        }
    }
    
    /// Handle event monitoring yang diterima dari monitor server
    /// Terintegrasi dengan MonitorEvent dari common::events
    /// param event: MonitorEvent dari node yang diterima melalui TCP
    pub async fn handle_monitor_event(&mut self, event: MonitorEvent) {
        // TODO: Update statistik node untuk tracking
        self.update_node_statistics(&event);
        
        // TODO: Simpan event dalam history (limit 1000 events terakhir untuk performance)
        self.events.push(event);
        if self.events.len() > 1000 {
            self.events.remove(0);
        }
        
        if self.verbose {
            println!("[Monitor] Received event from {}", self.events.last().unwrap().node_id);
        }
    }
    
    /// Update statistik monitoring untuk node berdasarkan event yang diterima
    /// param event: MonitorEvent yang baru diterima
    fn update_node_statistics(&mut self, event: &MonitorEvent) {
        let stats = self.node_stats.entry(event.node_id.clone())
            .or_insert_with(NodeStatistics::default);
            
        // TODO: Update counters dan timestamps
        stats.total_events += 1;
        stats.last_seen = event.timestamp;
        stats.connection_status = "connected".to_string();
        
        // TODO: Count berdasarkan jenis event untuk monitoring dashboard
        let event_type = match event.event_type {
            EventType::Log => "log",
            EventType::StateChange => "state_change",
            EventType::Heartbeat => "heartbeat",
            EventType::Election => "election",
        };
        
        *stats.event_counts.entry(event_type.to_string()).or_insert(0) += 1;
    }
    
    /// Menjalankan main loop TUI dengan Docker operations untuk cluster management
    /// param dockerOps: Reference ke Docker operations untuk node control
    /// return: Result success atau error
    pub async fn runTui(&mut self, docker_ops: &DockerOps) -> Result<()> {
        // TODO: Setup terminal untuk TUI
        crossterm::terminal::enable_raw_mode()?;
        let mut stdout = std::io::stdout();
        crossterm::execute!(stdout, crossterm::terminal::EnterAlternateScreen)?;
        
        let backend = CrosstermBackend::new(stdout);
        let mut terminal = Terminal::new(backend)?;
        
        // TODO: Main TUI loop dengan error handling
        let result = self.run_app_loop(&mut terminal, docker_ops).await;
        
        // TODO: Cleanup terminal setelah selesai
        crossterm::terminal::disable_raw_mode()?;
        crossterm::execute!(
            terminal.backend_mut(),
            crossterm::terminal::LeaveAlternateScreen
        )?;
        
        result
    }
    
    /// Main application loop untuk TUI dengan real-time updates
    /// param terminal: Terminal instance untuk rendering
    /// param dockerOps: Docker operations untuk node management
    /// return: Result success atau error
    async fn run_app_loop<B: Backend>(
        &mut self,
        terminal: &mut Terminal<B>,
        docker_ops: &DockerOps,
    ) -> Result<()> {
        loop {
            // TODO: Update node statuses dari Docker untuk real-time monitoring
            match docker_ops.list_nodes().await {
                Ok(statuses) => {
                    self.node_statuses = statuses;
                }
                Err(e) => {
                    if self.verbose {
                        eprintln!("Failed to update node statuses: {}", e);
                    }
                }
            }
            
            // TODO: Render UI dengan state terkini
            terminal.draw(|f| self.render_ui(f))?;
            
            // TODO: Handle input events dari user
            if crossterm::event::poll(std::time::Duration::from_millis(100))? {
                if let Event::Key(key) = event::read()? {
                    self.handle_key_event(key, docker_ops).await?;
                }
            }
            
            if self.should_quit {
                break;
            }
        }
        
        Ok(())
    }
    
    /// Handle keyboard input events untuk cluster management
    /// param key: KeyEvent dari crossterm
    /// param dockerOps: Docker operations untuk node control (add/remove/activate/deactivate)
    /// return: Result success atau error
    async fn handle_key_event(&mut self, key: KeyEvent, docker_ops: &DockerOps) -> Result<()> {
        if self.input_mode {
            // TODO: Handle input dalam command mode
            match key.code {
                KeyCode::Enter => {
                    // Execute command dari input buffer
                    self.execute_command(&self.input_buffer.clone(), docker_ops).await?;
                    self.input_buffer.clear();
                    self.input_mode = false;
                }
                KeyCode::Esc => {
                    self.input_buffer.clear();
                    self.input_mode = false;
                }
                KeyCode::Char(c) => {
                    self.input_buffer.push(c);
                }
                KeyCode::Backspace => {
                    self.input_buffer.pop();
                }
                _ => {}
            }
        } else {
            // TODO: Handle navigation dan operations
            match key.code {
                KeyCode::Char('q') => self.should_quit = true,
                KeyCode::Tab => {
                    self.current_tab = (self.current_tab + 1) % 3;
                }
                KeyCode::Up => {
                    if !self.node_statuses.is_empty() && self.selected_node > 0 {
                        self.selected_node -= 1;
                    }
                }
                KeyCode::Down => {
                    if !self.node_statuses.is_empty() && self.selected_node < self.node_statuses.len() - 1 {
                        self.selected_node += 1;
                    }
                }
                KeyCode::Char('s') => {
                    // Start selected node (activate node)
                    if let Some(node) = self.get_selected_node() {
                        let node_id = self.extract_node_id(&node.name);
                        docker_ops.start_node(&node_id).await?;
                    }
                }
                KeyCode::Char('S') => {
                    // Stop selected node (deactivate node)
                    if let Some(node) = self.get_selected_node() {
                        let node_id = self.extract_node_id(&node.name);
                        docker_ops.stop_node(&node_id).await?;
                    }
                }
                KeyCode::Char('r') => {
                    // Restart selected node
                    if let Some(node) = self.get_selected_node() {
                        let node_id = self.extract_node_id(&node.name);
                        docker_ops.restart_node(&node_id).await?;
                    }
                }
                KeyCode::Char(':') => {
                    // Enter command mode untuk membership change operations
                    self.input_mode = true;
                    self.input_buffer.clear();
                }
                _ => {}
            }
        }
        
        Ok(())
    }
    
    /// Execute command yang diinput user untuk cluster management
    /// param command: String command dari user
    /// param dockerOps: Docker operations untuk membership change
    /// return: Result success atau error
    async fn execute_command(&mut self, command: &str, docker_ops: &DockerOps) -> Result<()> {
        let parts: Vec<&str> = command.split_whitespace().collect();
        
        if parts.is_empty() {
            return Ok(());
        }
        
        // TODO: Handle membership change commands
        match parts[0] {
            "start" => {
                if parts.len() > 1 {
                    // Start specific node (activate node)
                    docker_ops.start_node(parts[1]).await?;
                } else {
                    // Start all nodes
                    docker_ops.start_all_nodes().await?;
                }
            }
            "stop" => {
                if parts.len() > 1 {
                    // Stop specific node (deactivate node)
                    docker_ops.stop_node(parts[1]).await?;
                } else {
                    // Stop all nodes
                    docker_ops.stop_all_nodes().await?;
                }
            }
            "restart" => {
                if parts.len() > 1 {
                    // Restart specific node
                    docker_ops.restart_node(parts[1]).await?;
                }
            }
            "add" => {
                // TODO: Add node to cluster (membership change)
                if parts.len() > 1 {
                    // Start container untuk node baru
                    docker_ops.start_node(parts[1]).await?;
                    println!("Added node {} to cluster", parts[1]);
                }
            }
            "remove" => {
                // TODO: Remove node from cluster (membership change)
                if parts.len() > 1 {
                    // Stop container untuk remove node
                    docker_ops.stop_node(parts[1]).await?;
                    println!("Removed node {} from cluster", parts[1]);
                }
            }
            "clear" => {
                // Clear events log
                self.events.clear();
            }
            _ => {
                // Unknown command
                if self.verbose {
                    println!("Unknown command: {}", command);
                }
            }
        }
        
        Ok(())
    }
    
    /// Render UI menggunakan ratatui dengan real-time data
    /// param f: Frame untuk rendering TUI
    fn render_ui(&self, f: &mut Frame) {
        // TODO: Implementasi basic layout untuk demo (lengkap akan di widgets.rs)
        
        use ratatui::widgets::{Block, Borders, Paragraph};
        
        let area = f.size();
        
        // TODO: Status bar dengan informasi cluster
        let status_text = format!(
            "Raft Manager | Tab: {} | Nodes: {} | Events: {} | Press 'q' to quit | ':' for commands",
            self.get_tab_name(),
            self.node_statuses.len(),
            self.events.len()
        );
        
        let status = Paragraph::new(status_text)
            .block(Block::default().borders(Borders::ALL));
            
        f.render_widget(status, area);
    }
    
    /// Mendapatkan nama tab saat ini untuk display
    /// return: String nama tab
    fn get_tab_name(&self) -> &str {
        match self.current_tab {
            0 => "Nodes",
            1 => "Events",
            2 => "Commands",
            _ => "Unknown",
        }
    }
    
    /// Mendapatkan node yang sedang dipilih untuk operations
    /// return: Option reference ke NodeStatus
    fn get_selected_node(&self) -> Option<&NodeStatus> {
        self.node_statuses.get(self.selected_node)
    }
    
    /// Extract node ID dari nama container untuk Docker operations
    /// param containerName: Nama container lengkap
    /// return: Node ID untuk operations
    fn extract_node_id(&self, container_name: &str) -> String {
        container_name
            .split('-')
            .last()
            .unwrap_or(container_name)
            .to_string()
    }
}