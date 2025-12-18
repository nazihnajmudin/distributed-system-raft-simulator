use ratatui::prelude::*;
use ratatui::widgets::*;
use common::events::{MonitorEvent, EventType};
use crate::docker::NodeStatus;
use crate::ui::app::NodeStatistics;
use std::collections::HashMap;

/// Widget untuk menampilkan daftar nodes dan statusnya untuk cluster management
pub struct NodesWidget;

impl NodesWidget {
    /// Render widget daftar nodes dengan status real-time
    /// param f: Frame untuk rendering
    /// param area: Area untuk widget
    /// param nodes: Daftar status nodes dari Docker
    /// param selected: Index node yang dipilih untuk operations
    /// param stats: Statistik monitoring per node
    pub fn render(
        f: &mut Frame,
        area: Rect,
        nodes: &[NodeStatus],
        selected: usize,
        stats: &HashMap<String, NodeStatistics>,
    ) {
        // TODO: Buat daftar items untuk list widget dengan status colors
        let items: Vec<ListItem> = nodes
            .iter()
            .enumerate()
            .map(|(_i, node)| {
                let status_color = match node.status.as_str() {
                    s if s.contains("Up") => Color::Green,
                    s if s.contains("Exited") => Color::Red,
                    _ => Color::Yellow,
                };
                
                // TODO: Ambil statistik monitoring jika ada
                let monitoring_info = stats.get(&node.name)
                    .map(|s| format!(" | Events: {} | Last: {}s ago", 
                        s.total_events,
                        Self::seconds_ago(s.last_seen)))
                    .unwrap_or_default();
                
                let ip_display = node.ip_address.clone().unwrap_or_else(|| "N/A".to_string());
                let content = format!(
                    "{} | {} | Ports: {}{}",
                    node.name,
                    node.status,
                    ip_display,
                    monitoring_info
                );
                
                ListItem::new(content).style(Style::default().fg(status_color))
            })
            .collect();
        
        // TODO: Render list dengan highlight untuk selected item (untuk operations)
        let list = List::new(items)
            .block(
                Block::default()
                    .title("Raft Nodes (s=start, S=stop, r=restart)")
                    .borders(Borders::ALL)
                    .border_style(Style::default().fg(Color::Cyan))
            )
            .highlight_style(
                Style::default()
                    .bg(Color::DarkGray)
                    .add_modifier(Modifier::BOLD)
            )
            .highlight_symbol("> ");
        
        let mut state = ListState::default();
        state.select(Some(selected));
        
        f.render_stateful_widget(list, area, &mut state);
    }
    
    /// Convert timestamp ke "seconds ago" untuk monitoring display
    /// param timestamp: Unix timestamp dalam milidetik
    /// return: Jumlah detik yang lalu
    fn seconds_ago(timestamp: u64) -> u64 {
        use std::time::{SystemTime, UNIX_EPOCH};
        
        let now = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_millis() as u64;
            
        (now - timestamp) / 1000
    }
}

/// Widget untuk menampilkan events log dari nodes untuk real-time monitoring
pub struct EventsWidget;

impl EventsWidget {
    /// Render widget events log dengan color coding berdasarkan event type
    /// param f: Frame untuk rendering
    /// param area: Area untuk widget
    /// param events: Daftar monitor events dari nodes
    /// param maxEvents: Jumlah maksimum events yang ditampilkan untuk performance
    pub fn render(
        f: &mut Frame,
        area: Rect,
        events: &[MonitorEvent],
        max_events: usize,
    ) {
        // TODO: Ambil events terbaru untuk performance
        let recent_events = if events.len() > max_events {
            &events[events.len() - max_events..]
        } else {
            events
        };
        
        // TODO: Buat list items dari events dengan color coding
        let items: Vec<ListItem> = recent_events
            .iter()
            .map(|event| {
                let event_color = match event.event_type {
                    EventType::Log => Color::White,
                    EventType::StateChange => Color::Yellow,     // Raft state changes
                    EventType::Heartbeat => Color::Green,       // Heartbeat messages
                    EventType::Election => Color::Magenta,      // Leader election
                };
                
                // TODO: Format timestamp untuk readability
                let formatted_time = Self::format_timestamp(event.timestamp);
                
                // TODO: Extract message dari payload
                let message = event.payload.get("message")
                    .and_then(|v| v.as_str())
                    .unwrap_or("<no message>");
                
                let content = format!(
                    "[{}] {} | {:?} | {}",
                    formatted_time,
                    event.node_id,
                    event.event_type,
                    message
                );
                
                ListItem::new(content).style(Style::default().fg(event_color))
            })
            .collect();
        
        let events_list = List::new(items)
            .block(
                Block::default()
                    .title(format!("Events Log (showing {} of {})", recent_events.len(), events.len()))
                    .borders(Borders::ALL)
                    .border_style(Style::default().fg(Color::Cyan))
            );
        
        f.render_widget(events_list, area);
    }
    
    /// Format unix timestamp ke human readable format
    /// param timestamp: Unix timestamp dalam milidetik
    /// return: Formatted time string
    fn format_timestamp(timestamp: u64) -> String {
        use std::time::{UNIX_EPOCH, Duration};
        
        let datetime = UNIX_EPOCH + Duration::from_millis(timestamp);
        // Simplified formatting - dalam implementasi lengkap bisa gunakan chrono
        format!("{:?}", datetime).split('.').next().unwrap_or("").to_string()
    }
}

/// Widget untuk command input dan help untuk cluster management
pub struct CommandWidget;

impl CommandWidget {
    /// Render widget command input untuk membership change operations
    /// param f: Frame untuk rendering
    /// param area: Area untuk widget
    /// param inputBuffer: Buffer input saat ini
    /// param inputMode: Apakah sedang dalam mode input
    pub fn render(
        f: &mut Frame,
        area: Rect,
        input_buffer: &str,
        input_mode: bool,
    ) {
        // TODO: Split area untuk input dan help
        let chunks = Layout::default()
            .direction(Direction::Vertical)
            .constraints([Constraint::Length(3), Constraint::Min(0)])
            .split(area);
        
        // TODO: Input field dengan style berdasarkan mode
        let input_style = if input_mode {
            Style::default().fg(Color::Yellow)
        } else {
            Style::default().fg(Color::Gray)
        };
        
        let input = Paragraph::new(input_buffer)
            .style(input_style)
            .block(
                Block::default()
                    .title("Command Input (:)")
                    .borders(Borders::ALL)
                    .border_style(input_style)
            );
        
        f.render_widget(input, chunks[0]);
        
        // TODO: Help text untuk cluster management operations
        let help_text = vec![
            "=== Keyboard Shortcuts ===".to_string(),
            "Tab         - Switch tabs".to_string(),
            "Up/Down     - Navigate nodes".to_string(),
            "s           - Start selected node (activate)".to_string(),
            "S           - Stop selected node (deactivate)".to_string(),
            "r           - Restart selected node".to_string(),
            ":           - Enter command mode".to_string(),
            "q           - Quit application".to_string(),
            "".to_string(),
            "=== Membership Change Commands ===".to_string(),
            "start [node_id]  - Start/activate node(s)".to_string(),
            "stop [node_id]   - Stop/deactivate node(s)".to_string(),
            "add node_id      - Add node to cluster".to_string(),
            "remove node_id   - Remove node from cluster".to_string(),
            "restart node_id  - Restart specific node".to_string(),
            "clear           - Clear events log".to_string(),
        ];
        
        let help = Paragraph::new(help_text.join("\n"))
            .block(
                Block::default()
                    .title("Cluster Management Help")
                    .borders(Borders::ALL)
                    .border_style(Style::default().fg(Color::Cyan))
            )
            .wrap(Wrap { trim: true });
        
        f.render_widget(help, chunks[1]);
    }
}

/// Widget untuk statistics dan dashboard monitoring
pub struct StatsWidget;

impl StatsWidget {
    /// Render widget statistics untuk cluster monitoring
    /// param f: Frame untuk rendering
    /// param area: Area untuk widget
    /// param stats: Statistik per node untuk monitoring
    pub fn render(
        f: &mut Frame,
        area: Rect,
        stats: &HashMap<String, NodeStatistics>,
    ) {
        // TODO: Calculate summary statistics untuk cluster overview
        let total_nodes = stats.len();
        let connected_nodes = stats.values()
            .filter(|s| s.connection_status == "connected")
            .count();
        let total_events: u64 = stats.values()
            .map(|s| s.total_events)
            .sum();
        
        // TODO: Create summary text untuk dashboard
        let summary = vec![
            format!("Total Nodes: {}", total_nodes),
            format!("Connected: {}", connected_nodes),
            format!("Disconnected: {}", total_nodes - connected_nodes),
            format!("Total Events: {}", total_events),
            "".to_string(),
            "=== Per Node Statistics ===".to_string(),
        ];
        
        // TODO: Add per-node details untuk detailed monitoring
        let mut details = summary;
        for (node_id, stat) in stats {
            details.push(format!(
                "{}: {} events | {} | Last seen: {}s ago",
                node_id,
                stat.total_events,
                stat.connection_status,
                NodesWidget::seconds_ago(stat.last_seen)
            ));
        }
        
        let stats_widget = Paragraph::new(details.join("\n"))
            .block(
                Block::default()
                    .title("Cluster Statistics")
                    .borders(Borders::ALL)
                    .border_style(Style::default().fg(Color::Green))
            )
            .wrap(Wrap { trim: true });
        
        f.render_widget(stats_widget, area);
    }
}