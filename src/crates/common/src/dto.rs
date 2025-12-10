use serde::{Deserialize, Serialize};

/// Command dari Client ke Server
#[derive(Serialize, Deserialize, Debug, Clone)]
pub enum ClientCommand {
    Ping,
    Get { key: String },
    Set { key: String, value: String },
    Strin { key: String }, // Strin: String Length
    Del { key: String },
    Append { key: String, value: String },
}

/// Respon dari Server ke Client
#[derive(Serialize, Deserialize, Debug, Clone)]
pub struct ClientResponse {
    pub success: bool,
    /// Data hasil operasi (eg. value dari GET)
    pub data: Option<String>,
    /// Hint leader kalo operasi gagal karena bukan leader
    pub leader_hint: Option<String>, 
    /// Error message kalo ada
    pub error: Option<String>,
}

/// Request wrapper body
#[derive(Serialize, Deserialize, Debug)]
pub struct ClientRequestPayload {
    pub command: ClientCommand,
}