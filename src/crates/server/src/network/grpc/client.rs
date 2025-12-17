use tonic::transport::Channel;
use std::time::Duration;

// WAFI 

use crate::network::grpc::raft_proto::{JoinRequest, JoinResponse};

// Import dari sibling module
use super::raft_proto::raft_service_client::RaftServiceClient;
use super::raft_proto::{AppendEntriesRequest, AppendEntriesResponse, VoteRequest, VoteResponse};

#[derive(Clone, Debug)]
pub struct RaftClient {
    client: RaftServiceClient<Channel>,
}

impl RaftClient {
    pub async fn connect(addr: String) -> Result<Self, Box<dyn std::error::Error + Send + Sync>> {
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

    pub async fn send_vote_request(&mut self, request: VoteRequest) -> Result<VoteResponse, tonic::Status> {
        let mut client = self.client.clone();
        let request = tonic::Request::new(request);
        let response = client.request_vote(request).await?;
        Ok(response.into_inner())
    }

    pub async fn send_append_entries(&mut self, request: AppendEntriesRequest) -> Result<AppendEntriesResponse, tonic::Status> {
        let mut client = self.client.clone();
        let request = tonic::Request::new(request);
        let response = client.append_entries(request).await?;
        Ok(response.into_inner())
    }

    pub async fn send_join_cluster(&mut self, request: JoinRequest) -> Result<JoinResponse, tonic::Status> {
        let mut client = self.client.clone();
        let request = tonic::Request::new(request);
        let response = client.join_cluster(request).await?;
        Ok(response.into_inner())
    }
}