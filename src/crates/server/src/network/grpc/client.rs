use tonic::transport::Channel;
use std::time::Duration;

use crate::network::grpc::raft_proto::{JoinRequest, JoinResponse};

// Import dari sibling module
use super::raft_proto::raft_service_client::RaftServiceClient;
use super::raft_proto::{AppendEntriesRequest, AppendEntriesResponse, VoteRequest, VoteResponse};

/**
 * Client gRPC untuk komunikasi dengan node Raft lainnya
 * Mengenkapsulasi koneksi gRPC dan menyediakan method untuk setiap RPC
 */
#[derive(Clone, Debug)]
pub struct RaftClient {
    client: RaftServiceClient<Channel>,
}

impl RaftClient {
    /**
     * Membuat koneksi gRPC ke node Raft lain
     * @param addr Alamat node tujuan (dapat dengan atau tanpa prefix http://)
     * @return Result<RaftClient, Error> client yang terkoneksi
     */
    pub async fn connect(addr: String) -> Result<Self, Box<dyn std::error::Error + Send + Sync>> {
        // Normalize address dengan menambahkan http:// jika belum ada
        let dst = if addr.starts_with("http") {
            addr
        } else {
            format!("http://{}", addr)
        };

        // Setup channel dengan timeout untuk reliability
        let endpoint = Channel::from_shared(dst)?
            .timeout(Duration::from_secs(2))
            .connect_timeout(Duration::from_secs(2));

        let channel = endpoint.connect().await?;
        
        Ok(Self {
            client: RaftServiceClient::new(channel),
        })
    }

    /**
     * Mengirim RequestVote RPC ke node lain
     * Digunakan selama pemilihan leader oleh candidate
     * @param request VoteRequest dengan term dan log info candidate
     * @return Result<VoteResponse, Status> respons dari node penerima
     */
    pub async fn send_vote_request(&mut self, request: VoteRequest) -> Result<VoteResponse, tonic::Status> {
        let mut client = self.client.clone();
        let request = tonic::Request::new(request);
        let response = client.request_vote(request).await?;
        Ok(response.into_inner())
    }

    /**
     * Mengirim AppendEntries RPC ke node lain
     * Digunakan oleh leader untuk replikasi log atau heartbeat
     * @param request AppendEntriesRequest dengan log entries atau empty untuk heartbeat
     * @return Result<AppendEntriesResponse, Status> respons dari follower
     */
    pub async fn send_append_entries(&mut self, request: AppendEntriesRequest) -> Result<AppendEntriesResponse, tonic::Status> {
        let mut client = self.client.clone();
        let request = tonic::Request::new(request);
        let response = client.append_entries(request).await?;
        Ok(response.into_inner())
    }

    /**
     * Mengirim JoinCluster RPC ke node lain
     * Digunakan oleh node baru untuk bergabung dengan cluster
     * @param request JoinRequest dengan ID dan address node baru
     * @return Result<JoinResponse, Status> respons dari node yang dituju
     */
    pub async fn send_join_cluster(&mut self, request: JoinRequest) -> Result<JoinResponse, tonic::Status> {
        let mut client = self.client.clone();
        let request = tonic::Request::new(request);
        let response = client.join_cluster(request).await?;
        Ok(response.into_inner())
    }
}