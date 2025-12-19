use ratatui::prelude::*;
use ratatui::widgets::*;
use common::events::{MonitorEvent, EventType};
use crate::docker::NodeStatus;
use crate::ui::app::NodeStatistics;
use std::collections::HashMap;

/**
 * Widget untuk menampilkan daftar nodes dan statusnya
 */
pub struct NodesWidget;

impl NodesWidget {
    /**
     * Render daftar nodes dengan status dan informasi Raft
     * @param f Frame untuk rendering
     * @param area Area layout untuk widget
     * @param nodes Daftar status node
     * @param selected Index node yang sedang dipilih
     * @param stats Statistik monitoring untuk setiap node
     */
    pub fn render(
        f: &mut Frame,
        area: Rect,
        nodes: &[NodeStatus],
        selected: usize,
        stats: &HashMap<String, NodeStatistics>,
    ) {
        // 1. Buat list items dari setiap node
        let items: Vec<ListItem> = nodes
            .iter()
            .enumerate()
            .map(|(_i, node)| {
                let status_color = match node.status.as_str() {
                    s if s.contains("Up") => Color::Green,
                    s if s.contains("Exited") => Color::Red,
                    _ => Color::Yellow,
                };
                
                // 2. Warna untuk role Raft
                let role_style = match node.role.as_str() {
                    "Leader" => Style::default().fg(Color::Green).add_modifier(Modifier::BOLD),
                    "Candidate" => Style::default().fg(Color::Yellow),
                    "Follower" => Style::default().fg(Color::Gray),
                    _ => Style::default().fg(Color::DarkGray),
                };
                
                // 3. Format informasi role dan term
                let role_info = format!("Role: {:<10} | Term: {:<3}", node.role, node.term);

                let content = Line::from(vec![
                    Span::styled(format!("{:<15}", node.name), Style::default().fg(status_color)),
                    Span::raw(" | "),
                    Span::styled(format!("{:<10}", node.status), Style::default().fg(status_color)),
                    Span::raw(" | "),
                    Span::styled(role_info, role_style),
                    Span::raw(format!(" | IP: {}", node.ip_address.clone().unwrap_or("N/A".into()))),
                ]);
                
                ListItem::new(content)
            })
            .collect();
        
        // 4. Render list widget
        let list = List::new(items)
            .block(Block::default().title("Raft Nodes (v: View Logs)").borders(Borders::ALL))
            .highlight_style(Style::default().bg(Color::DarkGray))
            .highlight_symbol("> ");
        
        let mut state = ListState::default();
        state.select(Some(selected));
        
        f.render_stateful_widget(list, area, &mut state);
    }
    
    /// Convert timestamp ke format "seconds ago"
    fn seconds_ago(timestamp: u64) -> u64 {
        use std::time::{SystemTime, UNIX_EPOCH};
        
        let now = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_millis() as u64;
            
        (now - timestamp) / 1000
    }
}

/**
 * Widget untuk menampilkan events log dari nodes
 */
pub struct EventsWidget;

impl EventsWidget {
    /**
     * Render widget events log dengan color coding berdasarkan tipe event
     * @param f Frame untuk rendering
     * @param area Area layout untuk widget
     * @param events Daftar monitor events
     * @param max_events Jumlah maksimum events yang ditampilkan
     */
    pub fn render(
        f: &mut Frame,
        area: Rect,
        events: &[MonitorEvent],
        max_events: usize,
    ) {
        // 1. Ambil events terbaru untuk performance
        let recent_events = if events.len() > max_events {
            &events[events.len() - max_events..]
        } else {
            events
        };
        
        // 2. Buat list items dengan color coding
        let items: Vec<ListItem> = recent_events
            .iter()
            .map(|event| {
                let event_color = match event.event_type {
                    EventType::Log => Color::White,
                    EventType::StateChange => Color::Yellow,
                    EventType::Heartbeat => Color::Green,
                    EventType::Election => Color::Magenta,
                    _ => Color::White
                };
                
                // 3. Format timestamp dan pesan
                let formatted_time = Self::format_timestamp(event.timestamp);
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
        
        // 4. Render events list
        let events_list = List::new(items)
            .block(
                Block::default()
                    .title(format!("Events Log (showing {} of {})", recent_events.len(), events.len()))
                    .borders(Borders::ALL)
                    .border_style(Style::default().fg(Color::Cyan))
            );
        
        f.render_widget(events_list, area);
    }
    
    /// Format unix timestamp ke string yang lebih mudah dibaca
    fn format_timestamp(timestamp: u64) -> String {
        use std::time::{UNIX_EPOCH, Duration};
        
        let datetime = UNIX_EPOCH + Duration::from_millis(timestamp);
        format!("{:?}", datetime).split('.').next().unwrap_or("").to_string()
    }
}

/**
 * Widget untuk command input dan help
 */
pub struct CommandWidget;

impl CommandWidget {
    /**
     * Render widget command input untuk cluster operations
     * @param f Frame untuk rendering
     * @param area Area layout untuk widget
     * @param input_buffer Buffer input saat ini
     * @param input_mode Apakah sedang dalam mode input
     */
    pub fn render(
        f: &mut Frame,
        area: Rect,
        input_buffer: &str,
        input_mode: bool,
    ) {
        // 1. Split area untuk input dan help sections
        let chunks = Layout::default()
            .direction(Direction::Vertical)
            .constraints([Constraint::Length(3), Constraint::Min(0)])
            .split(area);
        
        // 2. Render input field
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
        
        // 3. Render help text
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

/**
 * Widget untuk statistics dan monitoring dashboard
 */
pub struct StatsWidget;

impl StatsWidget {
    /**
     * Render widget statistics untuk cluster monitoring
     * @param f Frame untuk rendering
     * @param area Area layout untuk widget
     * @param stats Statistik per node
     */
    pub fn render(
        f: &mut Frame,
        area: Rect,
        stats: &HashMap<String, NodeStatistics>,
    ) {
        // 1. Hitung statistik summary
        let total_nodes = stats.len();
        let connected_nodes = stats.values()
            .filter(|s| s.connection_status == "connected")
            .count();
        let total_events: u64 = stats.values()
            .map(|s| s.total_events)
            .sum();
        
        // 2. Buat teks summary
        let summary = vec![
            format!("Total Nodes: {}", total_nodes),
            format!("Connected: {}", connected_nodes),
            format!("Disconnected: {}", total_nodes - connected_nodes),
            format!("Total Events: {}", total_events),
            "".to_string(),
            "=== Per Node Statistics ===".to_string(),
        ];
        
        // 3. Tambahkan detail per node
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
        
        // 4. Render statistics widget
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