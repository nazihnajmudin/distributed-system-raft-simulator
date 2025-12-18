use ratatui::prelude::*;
use crossterm::event::{self, Event, KeyCode, KeyEvent};
use common::events::{MonitorEvent, EventType};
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
    
    // Dependencies
    rx: std::sync::Arc<tokio::sync::Mutex<tokio::sync::mpsc::Receiver<MonitorEvent>>>,
    docker: DockerOps,
    config: UIConfig,
}

impl App {
    // Constructor update untuk menerima rx
    pub fn new(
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
            rx: std::sync::Arc::new(tokio::sync::Mutex::new(rx)),
            docker,
            config,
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
        // Update stats
        let stats = self.node_stats.entry(event.node_id.clone()).or_default();
        stats.total_events += 1;
        stats.last_seen = event.timestamp; // Asumsi timestamp u64 (unix millis)
        stats.connection_status = "connected".to_string();

        // Add to log list
        self.events.push(event);
        // Trim logs
        if self.events.len() > self.config.max_events_display {
            self.events.remove(0);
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

            _ => {}
        }
        Ok(())
    }

    // Helper UI & Logic
    fn ui(&self, f: &mut Frame) {
        use crate::ui::widgets;
        let chunks = Layout::default()
            .direction(Direction::Vertical)
            .constraints([Constraint::Min(0), Constraint::Length(3)])
            .split(f.size());

        // Render Tabs Content
        match self.current_tab {
            0 => widgets::NodesWidget::render(f, chunks[0], &self.node_statuses, self.selected_node, &self.node_stats),
            // 1 => widgets::EventsWidget::render(...) // Implementasikan widget event & command nanti
            // 2 => widgets::CommandsWidget::render(...)
            _ => {}
        }

        // Render Status Bar (Help)
        let help_text = "q:Quit | n:New Node | s:Start | x:Stop | l:500ms Delay | r:Reset Chaos";
        let status = ratatui::widgets::Paragraph::new(help_text)
            .block(ratatui::widgets::Block::default().borders(ratatui::widgets::Borders::ALL));
        f.render_widget(status, chunks[1]);
    }

    fn get_selected_node(&self) -> Option<&NodeStatus> {
        self.node_statuses.get(self.selected_node)
    }

    fn extract_node_id(&self, name: &str) -> u64 {
        // name format: prefix-ID (e.g. raft-node-1)
        name.split('-').last().unwrap_or("0").parse().unwrap_or(0)
    }
}