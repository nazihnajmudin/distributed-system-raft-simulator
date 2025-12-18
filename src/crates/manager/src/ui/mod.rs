pub mod app;
pub mod widgets;

pub use app::App;

// [FIX] Tambahkan Clone
#[derive(Clone)] 
pub struct UIConfig {
    pub refresh_rate_ms: u64,
    pub max_events_display: usize,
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