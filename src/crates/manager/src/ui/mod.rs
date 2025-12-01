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
    pub refreshRateMs: u64,
    /// Maksimum events yang ditampilkan dalam log untuk performance
    pub maxEventsDisplay: usize,
    /// Warna theme untuk TUI
    pub useColor: bool,
}

impl Default for UIConfig {
    fn default() -> Self {
        Self {
            refreshRateMs: 100,
            maxEventsDisplay: 50,
            useColor: true,
        }
    }
}