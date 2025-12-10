use crate::network::grpc::raft_proto::raft_service_client::RaftServiceClient;
use crate::network::grpc::raft_proto::{AppendEntriesRequest, AppendEntriesResponse, VoteRequest, VoteResponse};
use tonic::transport::Channel;
use std::time::Duration;

#[derive(Clone)]
pub struct RaftClient {
    // Menyimpan koneksi ke node target
    client: RaftServiceClient<Channel>,
}

impl RaftClient {
    /// Connect ke node lain (misal: "http://127.0.0.1:50052")
    /// Kita ubah return errornya jadi Box<dyn Error> biar fleksibel menerima jenis error apa saja
    pub async fn connect(addr: String) -> Result<Self, Box<dyn std::error::Error>> {
        // Tambah scheme http:// kalau belum ada
        let dst = if addr.starts_with("http") {
            addr
        } else {
            format!("http://{}", addr)
        };

        // Setup endpoint dengan timeout
        // Tanda tanya (?) di sini akan otomatis meneruskan error jika URL tidak valid
        let endpoint = Channel::from_shared(dst)?
            .timeout(Duration::from_secs(2))
            .connect_timeout(Duration::from_secs(2));

        // Connect (Tanda tanya ? akan meneruskan error jika gagal connect)
        let channel = endpoint.connect().await?;
        
        Ok(Self {
            client: RaftServiceClient::new(channel),
        })
    }

    /// Kirim RequestVote (Dipanggil saat jadi Candidate)
    pub async fn send_vote_request(&mut self, request: VoteRequest) -> Result<VoteResponse, tonic::Status> {
        let request = tonic::Request::new(request);
        let response = self.client.request_vote(request).await?;
        Ok(response.into_inner())
    }

    /// Kirim AppendEntries (Dipanggil saat jadi Leader untuk Heartbeat/Log)
    pub async fn send_append_entries(&mut self, request: AppendEntriesRequest) -> Result<AppendEntriesResponse, tonic::Status> {
        let request = tonic::Request::new(request);
        let response = self.client.append_entries(request).await?;
        Ok(response.into_inner())
    }
}