/// Modul UI untuk Terminal User Interface (TUI) Manager
/// Menyediakan real-time visualization dan kontrol untuk Raft cluster
/// Terintegrasi dengan Docker operations untuk membership change

pub mod app;
pub mod widgets;

// Re-export main types untuk external usage
pub use app::App;

/// Konfigurasi default untuk UI Manager
pub struct UIConfig {
    /// Refresh rate untuk UI dalam milidetik
    pub refresh_rate_ms: u64,
    /// Maksimum events yang ditampilkan dalam log untuk performance
    pub max_events_display: usize,
    /// Warna theme untuk TUI
    pub use_color: bool,
}

impl Default for UIConfig {
    fn default() -> Self {
        Self {
            refresh_rate_ms: 100,
            max_events_display: 50,
            use_color: true,
        }
    }
}