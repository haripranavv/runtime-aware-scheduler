//! This worker's access to the master's `JobService`.

use std::sync::{Arc, RwLock};
use std::time::Duration;

use tonic::transport::Channel;
use tonic::{Code, Status};

use crate::worker::job_service_client::JobServiceClient;

/// Longest the master may hold a `CollectOutcome` call. Must stay below the
/// request timeout of the channel.
pub const COLLECT_WAIT: Duration = Duration::from_secs(2);

/// The session token this worker currently holds, if it is registered.
///
/// Written by the registration loop and read by everything that has to prove its
/// identity to the master, or check that a caller is the master.
#[derive(Clone, Default)]
pub struct SessionHandle(Arc<RwLock<Option<String>>>);

impl SessionHandle {
    pub fn set(&self, token: Option<String>) {
        *self.0.write().unwrap_or_else(|e| e.into_inner()) = token;
    }

    pub fn current(&self) -> Option<String> {
        self.0.read().unwrap_or_else(|e| e.into_inner()).clone()
    }
}

/// Who this worker is to the master, and how to reach it.
#[derive(Clone)]
pub struct MasterLink {
    pub worker_id: String,
    pub session: SessionHandle,
    pub channel: Channel,
}

impl MasterLink {
    pub fn client(&self) -> JobServiceClient<Channel> {
        JobServiceClient::new(self.channel.clone())
    }

    pub fn token(&self) -> Result<String, Status> {
        self.session
            .current()
            .ok_or_else(|| Status::unavailable("not registered with the master"))
    }
}

/// Whether the same call may succeed later: the master is unreachable, or this
/// worker's session ended and it is about to register again. Everything else is
/// the master's answer.
pub fn is_transient(status: &Status) -> bool {
    matches!(
        status.code(),
        Code::Unavailable
            | Code::DeadlineExceeded
            | Code::Cancelled
            | Code::Unknown
            | Code::Unauthenticated
    )
}
