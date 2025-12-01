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
    shouldQuit: bool,
    /// Mode verbose untuk debugging
    verbose: bool,
    /// Tab yang sedang aktif (0: Nodes, 1: Events, 2: Commands)
    currentTab: usize,
    /// Daftar events yang diterima dari monitor server
    events: Vec<MonitorEvent>,
    /// Status nodes dari Docker untuk display
    nodeStatuses: Vec<NodeStatus>,
    /// Index node yang dipilih untuk operasi (add/remove/activate/deactivate)
    selectedNode: usize,
    /// Buffer untuk input commands
    inputBuffer: String,
    /// Mode input aktif untuk command entry
    inputMode: bool,
    /// Statistik per node untuk monitoring (count events, last seen, dll)
    nodeStats: HashMap<String, NodeStatistics>,
}

/// Statistik monitoring per node untuk tracking health dan activity
#[derive(Debug, Clone, Default)]
pub struct NodeStatistics {
    /// Total events yang diterima dari node ini
    pub totalEvents: u64,
    /// Timestamp event terakhir untuk connection tracking
    pub lastSeen: u64,
    /// Status koneksi (connected/disconnected)
    pub connectionStatus: String,
    /// Count per jenis event (log, election, heartbeat, state_change)
    pub eventCounts: HashMap<String, u64>,
}

impl App {
    /// Membuat instance baru App dengan konfigurasi
    /// param verbose: Flag untuk mode verbose logging
    /// return: Instance App baru untuk TUI
    pub fn new(verbose: bool) -> Self {
        Self {
            shouldQuit: false,
            verbose,
            currentTab: 0,
            events: Vec::new(),
            nodeStatuses: Vec::new(),
            selectedNode: 0,
            inputBuffer: String::new(),
            inputMode: false,
            nodeStats: HashMap::new(),
        }
    }
    
    /// Handle event monitoring yang diterima dari monitor server
    /// Terintegrasi dengan MonitorEvent dari common::events
    /// param event: MonitorEvent dari node yang diterima melalui TCP
    pub async fn handleMonitorEvent(&mut self, event: MonitorEvent) {
        // TODO: Update statistik node untuk tracking
        self.updateNodeStatistics(&event);
        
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
    fn updateNodeStatistics(&mut self, event: &MonitorEvent) {
        let stats = self.nodeStats.entry(event.node_id.clone())
            .or_insert_with(NodeStatistics::default);
            
        // TODO: Update counters dan timestamps
        stats.totalEvents += 1;
        stats.lastSeen = event.timestamp;
        stats.connectionStatus = "connected".to_string();
        
        // TODO: Count berdasarkan jenis event untuk monitoring dashboard
        let eventType = match event.event_type {
            EventType::Log => "log",
            EventType::StateChange => "state_change",
            EventType::Heartbeat => "heartbeat",
            EventType::Election => "election",
        };
        
        *stats.eventCounts.entry(eventType.to_string()).or_insert(0) += 1;
    }
    
    /// Menjalankan main loop TUI dengan Docker operations untuk cluster management
    /// param dockerOps: Reference ke Docker operations untuk node control
    /// return: Result success atau error
    pub async fn runTui(&mut self, dockerOps: &DockerOps) -> Result<()> {
        // TODO: Setup terminal untuk TUI
        crossterm::terminal::enable_raw_mode()?;
        let mut stdout = std::io::stdout();
        crossterm::execute!(stdout, crossterm::terminal::EnterAlternateScreen)?;
        
        let backend = CrosstermBackend::new(stdout);
        let mut terminal = Terminal::new(backend)?;
        
        // TODO: Main TUI loop dengan error handling
        let result = self.runAppLoop(&mut terminal, dockerOps).await;
        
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
    async fn runAppLoop<B: Backend>(
        &mut self,
        terminal: &mut Terminal<B>,
        dockerOps: &DockerOps,
    ) -> Result<()> {
        loop {
            // TODO: Update node statuses dari Docker untuk real-time monitoring
            match dockerOps.listNodes().await {
                Ok(statuses) => {
                    self.nodeStatuses = statuses;
                }
                Err(e) => {
                    if self.verbose {
                        eprintln!("Failed to update node statuses: {}", e);
                    }
                }
            }
            
            // TODO: Render UI dengan state terkini
            terminal.draw(|f| self.renderUi(f))?;
            
            // TODO: Handle input events dari user
            if crossterm::event::poll(std::time::Duration::from_millis(100))? {
                if let Event::Key(key) = event::read()? {
                    self.handleKeyEvent(key, dockerOps).await?;
                }
            }
            
            if self.shouldQuit {
                break;
            }
        }
        
        Ok(())
    }
    
    /// Handle keyboard input events untuk cluster management
    /// param key: KeyEvent dari crossterm
    /// param dockerOps: Docker operations untuk node control (add/remove/activate/deactivate)
    /// return: Result success atau error
    async fn handleKeyEvent(&mut self, key: KeyEvent, dockerOps: &DockerOps) -> Result<()> {
        if self.inputMode {
            // TODO: Handle input dalam command mode
            match key.code {
                KeyCode::Enter => {
                    // Execute command dari input buffer
                    self.executeCommand(&self.inputBuffer.clone(), dockerOps).await?;
                    self.inputBuffer.clear();
                    self.inputMode = false;
                }
                KeyCode::Esc => {
                    self.inputBuffer.clear();
                    self.inputMode = false;
                }
                KeyCode::Char(c) => {
                    self.inputBuffer.push(c);
                }
                KeyCode::Backspace => {
                    self.inputBuffer.pop();
                }
                _ => {}
            }
        } else {
            // TODO: Handle navigation dan operations
            match key.code {
                KeyCode::Char('q') => self.shouldQuit = true,
                KeyCode::Tab => {
                    self.currentTab = (self.currentTab + 1) % 3;
                }
                KeyCode::Up => {
                    if !self.nodeStatuses.is_empty() && self.selectedNode > 0 {
                        self.selectedNode -= 1;
                    }
                }
                KeyCode::Down => {
                    if !self.nodeStatuses.is_empty() && self.selectedNode < self.nodeStatuses.len() - 1 {
                        self.selectedNode += 1;
                    }
                }
                KeyCode::Char('s') => {
                    // Start selected node (activate node)
                    if let Some(node) = self.getSelectedNode() {
                        let nodeId = self.extractNodeId(&node.name);
                        dockerOps.startNode(&nodeId).await?;
                    }
                }
                KeyCode::Char('S') => {
                    // Stop selected node (deactivate node)
                    if let Some(node) = self.getSelectedNode() {
                        let nodeId = self.extractNodeId(&node.name);
                        dockerOps.stopNode(&nodeId).await?;
                    }
                }
                KeyCode::Char('r') => {
                    // Restart selected node
                    if let Some(node) = self.getSelectedNode() {
                        let nodeId = self.extractNodeId(&node.name);
                        dockerOps.restartNode(&nodeId).await?;
                    }
                }
                KeyCode::Char(':') => {
                    // Enter command mode untuk membership change operations
                    self.inputMode = true;
                    self.inputBuffer.clear();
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
    async fn executeCommand(&mut self, command: &str, dockerOps: &DockerOps) -> Result<()> {
        let parts: Vec<&str> = command.split_whitespace().collect();
        
        if parts.is_empty() {
            return Ok(());
        }
        
        // TODO: Handle membership change commands
        match parts[0] {
            "start" => {
                if parts.len() > 1 {
                    // Start specific node (activate node)
                    dockerOps.startNode(parts[1]).await?;
                } else {
                    // Start all nodes
                    dockerOps.startAllNodes().await?;
                }
            }
            "stop" => {
                if parts.len() > 1 {
                    // Stop specific node (deactivate node)
                    dockerOps.stopNode(parts[1]).await?;
                } else {
                    // Stop all nodes
                    dockerOps.stopAllNodes().await?;
                }
            }
            "restart" => {
                if parts.len() > 1 {
                    // Restart specific node
                    dockerOps.restartNode(parts[1]).await?;
                }
            }
            "add" => {
                // TODO: Add node to cluster (membership change)
                if parts.len() > 1 {
                    // Start container untuk node baru
                    dockerOps.startNode(parts[1]).await?;
                    println!("Added node {} to cluster", parts[1]);
                }
            }
            "remove" => {
                // TODO: Remove node from cluster (membership change)
                if parts.len() > 1 {
                    // Stop container untuk remove node
                    dockerOps.stopNode(parts[1]).await?;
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
    fn renderUi(&self, f: &mut Frame) {
        // TODO: Implementasi basic layout untuk demo (lengkap akan di widgets.rs)
        
        use ratatui::widgets::{Block, Borders, Paragraph};
        
        let area = f.size();
        
        // TODO: Status bar dengan informasi cluster
        let statusText = format!(
            "Raft Manager | Tab: {} | Nodes: {} | Events: {} | Press 'q' to quit | ':' for commands",
            self.getTabName(),
            self.nodeStatuses.len(),
            self.events.len()
        );
        
        let status = Paragraph::new(statusText)
            .block(Block::default().borders(Borders::ALL));
            
        f.render_widget(status, area);
    }
    
    /// Mendapatkan nama tab saat ini untuk display
    /// return: String nama tab
    fn getTabName(&self) -> &str {
        match self.currentTab {
            0 => "Nodes",
            1 => "Events",
            2 => "Commands",
            _ => "Unknown",
        }
    }
    
    /// Mendapatkan node yang sedang dipilih untuk operations
    /// return: Option reference ke NodeStatus
    fn getSelectedNode(&self) -> Option<&NodeStatus> {
        self.nodeStatuses.get(self.selectedNode)
    }
    
    /// Extract node ID dari nama container untuk Docker operations
    /// param containerName: Nama container lengkap
    /// return: Node ID untuk operations
    fn extractNodeId(&self, containerName: &str) -> String {
        containerName
            .split('-')
            .last()
            .unwrap_or(containerName)
            .to_string()
    }
}