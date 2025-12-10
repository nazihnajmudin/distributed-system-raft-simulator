use crate::network::grpc::raft_proto::raft_service_client::RaftServiceClient;
use crate::network::grpc::raft_proto::{AppendEntriesRequest, AppendEntriesResponse, VoteRequest, VoteResponse};
use tonic::transport::Channel;
use std::time::Duration;

#[derive(Clone)]
pub struct RaftClient {
    // Save koneksi ke node target
    client: RaftServiceClient<Channel>,
}

impl RaftClient {
    // Connect ke node lain (misal: "http://127.0.0.1:50052")
    // Kita ubah return errornya jadi Box<dyn Error> biar fleksibel nerima jenis errorny
    pub async fn connect(addr: String) -> Result<Self, Box<dyn std::error::Error>> {
        let dst = if addr.starts_with("http") {
            addr
        } else {
            format!("http://{}", addr)
        };

        let endpoint = Channel::from_shared(dst)?
            .timeout(Duration::from_secs(2))
            .connect_timeout(Duration::from_secs(2));

        let channel = endpoint.connect().await?;
        
        Ok(Self {
            client: RaftServiceClient::new(channel),
        })
    }

    // RequestVote
    pub async fn send_vote_request(&mut self, request: VoteRequest) -> Result<VoteResponse, tonic::Status> {
        let request = tonic::Request::new(request);
        let response = self.client.request_vote(request).await?;
        Ok(response.into_inner())
    }

    /// AppendEntries
    pub async fn send_append_entries(&mut self, request: AppendEntriesRequest) -> Result<AppendEntriesResponse, tonic::Status> {
        let request = tonic::Request::new(request);
        let response = self.client.append_entries(request).await?;
        Ok(response.into_inner())
    }
}