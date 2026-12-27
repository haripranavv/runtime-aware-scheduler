//! Reusable gRPC channels from the master to registered workers.
//!
//! Phase 1 replaces the previous connect-per-call behaviour, where the
//! controller opened a fresh TCP connection for every telemetry read and every
//! task dispatch. One channel is kept per worker and reused; `tonic::Channel`
//! clones are cheap and the channel manages its own reconnection.
//!
//! The keepalive settings matter on a wireless LAN, where an idle NAT or
//! access-point mapping can be dropped silently without either peer noticing.

use std::collections::HashMap;
use std::time::Duration;

use tokio::sync::RwLock;
use tonic::transport::{Channel, Endpoint};

pub const DEFAULT_CONNECT_TIMEOUT_SECS: u64 = 5;
pub const DEFAULT_REQUEST_TIMEOUT_SECS: u64 = 30;
pub const DEFAULT_TCP_KEEPALIVE_SECS: u64 = 15;
pub const DEFAULT_HTTP2_KEEPALIVE_SECS: u64 = 20;

/// Per-worker channel cache keyed by worker id.
pub struct ChannelPool {
    channels: RwLock<HashMap<String, CachedChannel>>,
    connect_timeout: Duration,
    request_timeout: Duration,
}

struct CachedChannel {
    uri: String,
    channel: Channel,
}

impl ChannelPool {
    pub fn new(connect_timeout: Duration, request_timeout: Duration) -> Self {
        Self {
            channels: RwLock::new(HashMap::new()),
            connect_timeout,
            request_timeout,
        }
    }

    pub fn with_defaults() -> Self {
        Self::new(
            Duration::from_secs(DEFAULT_CONNECT_TIMEOUT_SECS),
            Duration::from_secs(DEFAULT_REQUEST_TIMEOUT_SECS),
        )
    }

    /// Return the cached channel for `worker_id`, building it if absent.
    ///
    /// A cached entry whose URI no longer matches (the worker re-registered on a
    /// new DHCP address) is replaced rather than reused.
    pub async fn get(&self, worker_id: &str, uri: &str) -> Result<Channel, String> {
        {
            let channels = self.channels.read().await;
            if let Some(cached) = channels.get(worker_id)
                && cached.uri == uri
            {
                return Ok(cached.channel.clone());
            }
        }

        let channel = self.build(uri)?;

        let mut channels = self.channels.write().await;
        // Another task may have inserted a matching entry while we built ours.
        if let Some(cached) = channels.get(worker_id)
            && cached.uri == uri
        {
            return Ok(cached.channel.clone());
        }

        channels.insert(
            worker_id.to_string(),
            CachedChannel {
                uri: uri.to_string(),
                channel: channel.clone(),
            },
        );

        Ok(channel)
    }

    /// Drop the cached channel for a worker, forcing a rebuild on next use.
    pub async fn evict(&self, worker_id: &str) {
        self.channels.write().await.remove(worker_id);
    }

    pub async fn len(&self) -> usize {
        self.channels.read().await.len()
    }

    pub async fn is_empty(&self) -> bool {
        self.channels.read().await.is_empty()
    }

    /// Build a lazily-connecting channel so registration never blocks on a
    /// dial-back to a worker that is not yet serving.
    fn build(&self, uri: &str) -> Result<Channel, String> {
        let endpoint = Endpoint::from_shared(uri.to_string())
            .map_err(|e| format!("Invalid worker endpoint URI {uri}: {e}"))?
            .connect_timeout(self.connect_timeout)
            .timeout(self.request_timeout)
            .tcp_keepalive(Some(Duration::from_secs(DEFAULT_TCP_KEEPALIVE_SECS)))
            .http2_keep_alive_interval(Duration::from_secs(DEFAULT_HTTP2_KEEPALIVE_SECS))
            .keep_alive_timeout(Duration::from_secs(DEFAULT_CONNECT_TIMEOUT_SECS))
            .keep_alive_while_idle(true);

        Ok(endpoint.connect_lazy())
    }
}

impl Default for ChannelPool {
    fn default() -> Self {
        Self::with_defaults()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn reuses_one_channel_per_worker() {
        let pool = ChannelPool::with_defaults();

        let first = pool.get("w1", "http://192.168.1.21:50051").await.unwrap();
        let second = pool.get("w1", "http://192.168.1.21:50051").await.unwrap();

        assert_eq!(pool.len().await, 1, "repeat lookups must not add entries");
        drop((first, second));
    }

    #[tokio::test]
    async fn rebuilds_channel_when_worker_moves_to_a_new_address() {
        let pool = ChannelPool::with_defaults();

        pool.get("w1", "http://192.168.1.21:50051").await.unwrap();
        pool.get("w1", "http://192.168.1.57:50051").await.unwrap();

        assert_eq!(pool.len().await, 1, "the stale entry is replaced, not kept");

        // The cached entry must now point at the new address.
        let channels = pool.channels.read().await;
        assert_eq!(channels.get("w1").unwrap().uri, "http://192.168.1.57:50051");
    }

    #[tokio::test]
    async fn evicts_on_request() {
        let pool = ChannelPool::with_defaults();

        pool.get("w1", "http://192.168.1.21:50051").await.unwrap();
        assert!(!pool.is_empty().await);

        pool.evict("w1").await;
        assert!(pool.is_empty().await);
    }

    #[tokio::test]
    async fn separate_workers_get_separate_channels() {
        let pool = ChannelPool::with_defaults();

        pool.get("w1", "http://192.168.1.21:50051").await.unwrap();
        pool.get("w2", "http://192.168.1.22:50052").await.unwrap();

        assert_eq!(pool.len().await, 2);
    }

    #[tokio::test]
    async fn rejects_malformed_endpoint_uri() {
        let pool = ChannelPool::with_defaults();
        let result = pool.get("w1", "not a uri at all").await;
        assert!(result.is_err());
        assert!(pool.is_empty().await, "a failed build must not be cached");
    }
}
