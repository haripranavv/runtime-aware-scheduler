//! Dynamic worker registry for the master control plane.
//!
//! Phase 1 replaces the controller's previously hardcoded worker arrays. Workers
//! register themselves over `ControlPlaneService`, carrying their own hardware
//! profile and advertised wireless endpoint, and then hold their registration
//! open with periodic heartbeats. A worker is a scheduling candidate only while
//! its heartbeat lease is valid and it reports itself available.
//!
//! This module is deliberately free of gRPC and protobuf types so the lease and
//! identity rules can be unit-tested directly.

use std::collections::HashMap;
use std::net::IpAddr;

use chrono::{DateTime, Duration as ChronoDuration, Utc};
use scheduler_core::{NodeProfile, NodeTelemetry};
use tokio::sync::{Notify, RwLock};
use uuid::Uuid;

/// Heartbeat lease validity. Three missed heartbeats at the default interval.
pub const DEFAULT_LEASE_SECONDS: u32 = 15;
/// Interval the master asks workers to heartbeat at.
pub const DEFAULT_HEARTBEAT_INTERVAL_SECONDS: u32 = 5;

/// How a reported hardware value was obtained.
///
/// Estimates must never be presented as measurements; the controller logs and
/// exports this provenance alongside every registered profile.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ValueSource {
    Unspecified,
    /// Read from the operating system or hardware at runtime.
    Measured,
    /// Model default or derived assumption; not measured on this machine.
    Estimated,
    /// Supplied by the operator via configuration/environment.
    Configured,
}

impl ValueSource {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Unspecified => "unspecified",
            Self::Measured => "measured",
            Self::Estimated => "estimated",
            Self::Configured => "configured",
        }
    }
}

/// Grouped provenance covering the twelve `NodeProfile` values.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ProfileProvenance {
    pub cpu_cores: ValueSource,
    pub memory_mb: ValueSource,
    pub memory_bandwidth_gbps: ValueSource,
    /// Covers `idle_power_watts` and `max_power_watts`.
    pub power_watts: ValueSource,
    /// Covers `gpu_memory_mb` and `gpu_compute_units`.
    pub gpu: ValueSource,
    /// Covers `base_latency_ms` and `base_bandwidth_mbps`.
    pub network_baseline: ValueSource,
}

impl Default for ProfileProvenance {
    fn default() -> Self {
        Self {
            cpu_cores: ValueSource::Unspecified,
            memory_mb: ValueSource::Unspecified,
            memory_bandwidth_gbps: ValueSource::Unspecified,
            power_watts: ValueSource::Unspecified,
            gpu: ValueSource::Unspecified,
            network_baseline: ValueSource::Unspecified,
        }
    }
}

impl ProfileProvenance {
    /// Field-name/source pairs, for logging and Prometheus export.
    pub fn fields(&self) -> [(&'static str, ValueSource); 6] {
        [
            ("cpu_cores", self.cpu_cores),
            ("memory_mb", self.memory_mb),
            ("memory_bandwidth_gbps", self.memory_bandwidth_gbps),
            ("power_watts", self.power_watts),
            ("gpu", self.gpu),
            ("network_baseline", self.network_baseline),
        ]
    }

    /// Names of the profile groups this worker did not measure.
    pub fn non_measured_fields(&self) -> Vec<&'static str> {
        self.fields()
            .iter()
            .filter(|(_, source)| *source != ValueSource::Measured)
            .map(|(name, _)| *name)
            .collect()
    }
}

/// Network location a worker advertised for itself.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct WorkerEndpoint {
    pub host: String,
    pub grpc_port: u16,
    pub metrics_port: u16,
}

impl WorkerEndpoint {
    pub fn grpc_uri(&self) -> String {
        format!("http://{}:{}", self.host, self.grpc_port)
    }

    pub fn metrics_uri(&self) -> String {
        format!("http://{}:{}/metrics", self.host, self.metrics_port)
    }
}

/// A worker currently known to the master.
#[derive(Debug, Clone)]
pub struct RegisteredWorker {
    pub profile: NodeProfile,
    pub endpoint: WorkerEndpoint,
    pub provenance: ProfileProvenance,
    pub agent_version: String,

    /// `None` once the session was invalidated; only registering again issues
    /// a new token.
    pub session_token: Option<Uuid>,
    /// Source address the master saw this session register from.
    pub observed_source: Option<IpAddr>,
    pub registered_at: DateTime<Utc>,
    pub last_heartbeat_at: DateTime<Utc>,
    pub lease_seconds: u32,

    pub reported_available: bool,
    pub active_tasks: u32,

    pub last_telemetry: Option<NodeTelemetry>,
    pub last_telemetry_at: Option<DateTime<Utc>>,

    /// Set once an expiry has been reported, so a stale worker is counted once.
    expiry_reported: bool,
}

impl RegisteredWorker {
    /// Whether the heartbeat lease is still valid at `now`. An invalidated
    /// session holds no lease.
    pub fn lease_valid_at(&self, now: DateTime<Utc>) -> bool {
        self.session_token.is_some()
            && now.signed_duration_since(self.last_heartbeat_at)
                <= ChronoDuration::seconds(i64::from(self.lease_seconds))
    }

    /// A worker is a scheduling candidate only while its lease holds and it
    /// reports itself available.
    pub fn is_schedulable_at(&self, now: DateTime<Utc>) -> bool {
        self.lease_valid_at(now) && self.reported_available
    }
}

/// Whether a registration created a new worker or refreshed an existing one.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RegistrationOutcome {
    New,
    Reregistered { endpoint_changed: bool },
}

impl RegistrationOutcome {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::New => "new",
            Self::Reregistered {
                endpoint_changed: false,
            } => "reregistered",
            Self::Reregistered {
                endpoint_changed: true,
            } => "reregistered_endpoint_changed",
        }
    }
}

/// Result of accepting a registration.
#[derive(Debug, Clone)]
pub struct Registration {
    pub session_token: Uuid,
    pub lease_seconds: u32,
    pub heartbeat_interval_seconds: u32,
    pub outcome: RegistrationOutcome,
    pub previous_endpoint: Option<WorkerEndpoint>,
}

/// Why an authenticated control-plane call was refused.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum AuthRejection {
    /// No registration exists for this worker id.
    UnknownWorker,
    /// The worker is registered but presented a token that is not its live one.
    InvalidToken,
    /// The token is live but the call arrived from another address than the one
    /// the worker registered from.
    AddressChanged,
    /// Payload did not pass validation (telemetry only).
    InvalidPayload,
}

impl AuthRejection {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::UnknownWorker => "unknown_worker",
            Self::InvalidToken => "invalid_token",
            Self::AddressChanged => "address_changed",
            Self::InvalidPayload => "invalid_payload",
        }
    }
}

/// A worker whose calls started arriving from a different source address.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct SourceChange {
    pub previous: IpAddr,
    pub current: IpAddr,
}

/// Registered/live worker counts at a point in time.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct RegistryCounts {
    pub registered: usize,
    pub live: usize,
}

/// In-memory registry of workers known to the master.
///
/// Phase 1 keeps this in memory only; persisting registration and heartbeat
/// state to PostgreSQL is Phase 7.
pub struct WorkerRegistry {
    workers: RwLock<HashMap<String, RegisteredWorker>>,
    lease_seconds: u32,
    heartbeat_interval_seconds: u32,
    capacity_added: Notify,
}

impl WorkerRegistry {
    pub fn new(lease_seconds: u32, heartbeat_interval_seconds: u32) -> Self {
        Self {
            workers: RwLock::new(HashMap::new()),
            lease_seconds: lease_seconds.max(1),
            heartbeat_interval_seconds: heartbeat_interval_seconds.max(1),
            capacity_added: Notify::new(),
        }
    }

    /// Resolves when a worker registers or returns to a schedulable state.
    ///
    /// Routine heartbeats do not trigger it. A change that happens while nobody
    /// is waiting is remembered, so the single scheduling loop cannot miss one.
    pub async fn capacity_added(&self) {
        self.capacity_added.notified().await;
    }

    pub fn lease_seconds(&self) -> u32 {
        self.lease_seconds
    }

    /// Accept a registration, issuing a fresh session token.
    ///
    /// Re-registration under an existing worker id updates the profile and
    /// endpoint in place and invalidates the previous token, so a worker that
    /// moved to a new DHCP address simply registers again.
    pub async fn register(
        &self,
        profile: NodeProfile,
        endpoint: WorkerEndpoint,
        provenance: ProfileProvenance,
        agent_version: String,
        observed_source: Option<IpAddr>,
        now: DateTime<Utc>,
    ) -> Registration {
        let worker_id = profile.worker_id.clone();
        let session_token = Uuid::new_v4();

        let mut workers = self.workers.write().await;

        let (outcome, previous_endpoint, registered_at) = match workers.get(&worker_id) {
            Some(existing) => {
                let endpoint_changed = existing.endpoint != endpoint;
                (
                    RegistrationOutcome::Reregistered { endpoint_changed },
                    Some(existing.endpoint.clone()),
                    existing.registered_at,
                )
            }
            None => (RegistrationOutcome::New, None, now),
        };

        workers.insert(
            worker_id,
            RegisteredWorker {
                profile,
                endpoint,
                provenance,
                agent_version,
                session_token: Some(session_token),
                observed_source: observed_source.map(|ip| ip.to_canonical()),
                registered_at,
                last_heartbeat_at: now,
                lease_seconds: self.lease_seconds,
                reported_available: true,
                active_tasks: 0,
                last_telemetry: None,
                last_telemetry_at: None,
                expiry_reported: false,
            },
        );
        self.capacity_added.notify_one();

        Registration {
            session_token,
            lease_seconds: self.lease_seconds,
            heartbeat_interval_seconds: self.heartbeat_interval_seconds,
            outcome,
            previous_endpoint,
        }
    }

    /// Invalidate a session whose calls now come from a different address.
    ///
    /// gRPC channels reconnect by themselves, so a worker that moved to a new
    /// address can keep heartbeating with its old token while the master still
    /// dials the old endpoint. The token is verified first: a caller that does
    /// not hold it cannot end another worker's session.
    ///
    /// Returns the change if the session was invalidated. The worker is then
    /// unschedulable until it registers again.
    pub async fn invalidate_if_source_changed(
        &self,
        worker_id: &str,
        session_token: &str,
        source: Option<IpAddr>,
    ) -> Option<SourceChange> {
        let current = source?.to_canonical();

        let mut workers = self.workers.write().await;
        let worker = workers.get_mut(worker_id)?;
        verify_token(worker.session_token, session_token).ok()?;

        let previous = worker.observed_source?;
        if previous == current {
            return None;
        }

        worker.session_token = None;
        worker.reported_available = false;
        // Reported as an address change, not additionally as a lapsed lease.
        worker.expiry_reported = true;

        Some(SourceChange { previous, current })
    }

    /// Renew a lease. Returns the lease duration on success.
    pub async fn heartbeat(
        &self,
        worker_id: &str,
        session_token: &str,
        available: bool,
        active_tasks: u32,
        now: DateTime<Utc>,
    ) -> Result<u32, AuthRejection> {
        let mut workers = self.workers.write().await;
        let worker = workers
            .get_mut(worker_id)
            .ok_or(AuthRejection::UnknownWorker)?;

        verify_token(worker.session_token, session_token)?;

        let was_schedulable = worker.is_schedulable_at(now);

        worker.last_heartbeat_at = now;
        worker.reported_available = available;
        worker.active_tasks = active_tasks;
        worker.expiry_reported = false;

        if !was_schedulable && worker.is_schedulable_at(now) {
            self.capacity_added.notify_one();
        }

        Ok(worker.lease_seconds)
    }

    /// Record a pushed telemetry sample against a live registration.
    ///
    /// Rejects unknown workers, stale tokens, identity mismatches and samples
    /// that fail `NodeTelemetry::validate`, so there is no unrestricted path for
    /// injecting telemetry into the scheduler.
    pub async fn record_telemetry(
        &self,
        worker_id: &str,
        session_token: &str,
        telemetry: NodeTelemetry,
        now: DateTime<Utc>,
    ) -> Result<(), AuthRejection> {
        if telemetry.worker_id != worker_id || telemetry.validate().is_err() {
            return Err(AuthRejection::InvalidPayload);
        }

        let mut workers = self.workers.write().await;
        let worker = workers
            .get_mut(worker_id)
            .ok_or(AuthRejection::UnknownWorker)?;

        verify_token(worker.session_token, session_token)?;

        let was_schedulable = worker.is_schedulable_at(now);

        worker.reported_available = telemetry.available;
        worker.last_telemetry = Some(telemetry);
        worker.last_telemetry_at = Some(now);

        if !was_schedulable && worker.is_schedulable_at(now) {
            self.capacity_added.notify_one();
        }

        Ok(())
    }

    /// Identify the caller of an RPC that does not itself renew the lease.
    ///
    /// Changes nothing: a session that moved is refused here and is ended by the
    /// worker's next heartbeat.
    pub async fn authenticate(
        &self,
        worker_id: &str,
        session_token: &str,
        source: Option<IpAddr>,
    ) -> Result<RegisteredWorker, AuthRejection> {
        let workers = self.workers.read().await;
        let worker = workers.get(worker_id).ok_or(AuthRejection::UnknownWorker)?;
        verify_token(worker.session_token, session_token)?;

        if let (Some(registered), Some(current)) = (worker.observed_source, source)
            && registered != current.to_canonical()
        {
            return Err(AuthRejection::AddressChanged);
        }
        Ok(worker.clone())
    }

    /// Workers eligible to receive work at `now`.
    pub async fn schedulable(&self, now: DateTime<Utc>) -> Vec<RegisteredWorker> {
        self.workers
            .read()
            .await
            .values()
            .filter(|w| w.is_schedulable_at(now))
            .cloned()
            .collect()
    }

    /// Every known worker, live or expired.
    pub async fn all(&self) -> Vec<RegisteredWorker> {
        self.workers.read().await.values().cloned().collect()
    }

    pub async fn endpoint_of(&self, worker_id: &str) -> Option<WorkerEndpoint> {
        self.workers
            .read()
            .await
            .get(worker_id)
            .map(|w| w.endpoint.clone())
    }

    pub async fn counts(&self, now: DateTime<Utc>) -> RegistryCounts {
        let workers = self.workers.read().await;
        RegistryCounts {
            registered: workers.len(),
            live: workers.values().filter(|w| w.lease_valid_at(now)).count(),
        }
    }

    /// Report workers whose lease has just lapsed.
    ///
    /// Entries are retained rather than deleted so re-registration is an update
    /// and the operator can still inspect a node that dropped off the network.
    /// Each lapse is reported once.
    pub async fn expire_stale(&self, now: DateTime<Utc>) -> Vec<String> {
        let mut expired = Vec::new();
        let mut workers = self.workers.write().await;

        for (worker_id, worker) in workers.iter_mut() {
            if !worker.lease_valid_at(now) && !worker.expiry_reported {
                worker.expiry_reported = true;
                worker.reported_available = false;
                expired.push(worker_id.clone());
            }
        }

        expired
    }
}

fn verify_token(expected: Option<Uuid>, presented: &str) -> Result<(), AuthRejection> {
    match Uuid::parse_str(presented.trim()) {
        Ok(token) if Some(token) == expected => Ok(()),
        _ => Err(AuthRejection::InvalidToken),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use scheduler_core::WorkerKind;

    fn profile(id: &str) -> NodeProfile {
        NodeProfile {
            worker_id: id.into(),
            worker_kind: WorkerKind::Real,
            cpu_cores: 8,
            memory_mb: 16_384,
            memory_bandwidth_gbps: 40.0,
            has_gpu: false,
            gpu_memory_mb: 0,
            gpu_compute_units: 0,
            idle_power_watts: 35.0,
            max_power_watts: 120.0,
            base_latency_ms: 2.0,
            base_bandwidth_mbps: 1000.0,
        }
    }

    fn endpoint(host: &str) -> WorkerEndpoint {
        WorkerEndpoint {
            host: host.into(),
            grpc_port: 50051,
            metrics_port: 51051,
        }
    }

    fn telemetry(id: &str, available: bool) -> NodeTelemetry {
        NodeTelemetry {
            worker_id: id.into(),
            available,
            cpu_utilization: 0.3,
            memory_utilization: 0.4,
            memory_bandwidth_utilization: 0.2,
            gpu_utilization: 0.0,
            network_latency_ms: 3.0,
            network_bandwidth_mbps: 600.0,
            queue_length: 1,
            estimated_power_watts: 70.0,
        }
    }

    async fn registry_with_worker(host: &str) -> (WorkerRegistry, Registration, DateTime<Utc>) {
        let registry = WorkerRegistry::new(15, 5);
        let now = Utc::now();
        let registration = registry
            .register(
                profile("w1"),
                endpoint(host),
                ProfileProvenance::default(),
                "test".into(),
                None,
                now,
            )
            .await;
        (registry, registration, now)
    }

    #[tokio::test]
    async fn registers_new_worker_and_marks_it_schedulable() {
        let (registry, registration, now) = registry_with_worker("192.168.1.21").await;

        assert_eq!(registration.outcome, RegistrationOutcome::New);
        assert_eq!(registration.lease_seconds, 15);
        assert_eq!(registration.heartbeat_interval_seconds, 5);
        assert!(registration.previous_endpoint.is_none());

        let schedulable = registry.schedulable(now).await;
        assert_eq!(schedulable.len(), 1);
        assert_eq!(schedulable[0].profile.worker_id, "w1");
        assert_eq!(
            schedulable[0].endpoint.grpc_uri(),
            "http://192.168.1.21:50051"
        );
    }

    #[tokio::test]
    async fn lease_expiry_removes_worker_from_candidates() {
        let (registry, _, now) = registry_with_worker("192.168.1.21").await;

        let within = now + ChronoDuration::seconds(14);
        assert_eq!(registry.schedulable(within).await.len(), 1);
        assert_eq!(registry.counts(within).await.live, 1);

        let beyond = now + ChronoDuration::seconds(16);
        assert!(registry.schedulable(beyond).await.is_empty());
        let counts = registry.counts(beyond).await;
        assert_eq!(counts.registered, 1, "expired workers are retained");
        assert_eq!(counts.live, 0);
    }

    #[tokio::test]
    async fn expiry_is_reported_once_then_cleared_by_heartbeat() {
        let (registry, registration, now) = registry_with_worker("192.168.1.21").await;
        let beyond = now + ChronoDuration::seconds(16);

        assert_eq!(registry.expire_stale(beyond).await, vec!["w1".to_string()]);
        assert!(
            registry.expire_stale(beyond).await.is_empty(),
            "a single lapse must not be counted repeatedly"
        );

        registry
            .heartbeat(
                "w1",
                &registration.session_token.to_string(),
                true,
                0,
                beyond,
            )
            .await
            .expect("heartbeat after expiry should re-admit the worker");
        assert_eq!(registry.schedulable(beyond).await.len(), 1);

        let later = beyond + ChronoDuration::seconds(20);
        assert_eq!(registry.expire_stale(later).await, vec!["w1".to_string()]);
    }

    #[tokio::test]
    async fn heartbeat_rejects_unknown_worker_and_stale_token() {
        let (registry, registration, now) = registry_with_worker("192.168.1.21").await;
        let token = registration.session_token.to_string();

        assert_eq!(
            registry.heartbeat("ghost", &token, true, 0, now).await,
            Err(AuthRejection::UnknownWorker)
        );
        assert_eq!(
            registry
                .heartbeat("w1", &Uuid::new_v4().to_string(), true, 0, now)
                .await,
            Err(AuthRejection::InvalidToken)
        );
        assert_eq!(
            registry.heartbeat("w1", "not-a-uuid", true, 0, now).await,
            Err(AuthRejection::InvalidToken)
        );
        assert!(registry.heartbeat("w1", &token, true, 0, now).await.is_ok());
    }

    #[tokio::test]
    async fn unavailable_heartbeat_withdraws_worker_without_expiring_lease() {
        let (registry, registration, now) = registry_with_worker("192.168.1.21").await;

        registry
            .heartbeat("w1", &registration.session_token.to_string(), false, 3, now)
            .await
            .unwrap();

        assert!(registry.schedulable(now).await.is_empty());
        assert_eq!(registry.counts(now).await.live, 1, "lease is still valid");
    }

    #[tokio::test]
    async fn telemetry_requires_live_registration_and_valid_payload() {
        let (registry, registration, now) = registry_with_worker("192.168.1.21").await;
        let token = registration.session_token.to_string();

        assert_eq!(
            registry
                .record_telemetry("ghost", &token, telemetry("ghost", true), now)
                .await,
            Err(AuthRejection::UnknownWorker)
        );
        assert_eq!(
            registry
                .record_telemetry(
                    "w1",
                    &Uuid::new_v4().to_string(),
                    telemetry("w1", true),
                    now
                )
                .await,
            Err(AuthRejection::InvalidToken)
        );

        // Identity mismatch between the envelope and the payload.
        assert_eq!(
            registry
                .record_telemetry("w1", &token, telemetry("w2", true), now)
                .await,
            Err(AuthRejection::InvalidPayload)
        );

        // Out-of-range utilization must not reach the scheduler.
        let mut bad = telemetry("w1", true);
        bad.cpu_utilization = 1.7;
        assert_eq!(
            registry.record_telemetry("w1", &token, bad, now).await,
            Err(AuthRejection::InvalidPayload)
        );

        registry
            .record_telemetry("w1", &token, telemetry("w1", true), now)
            .await
            .expect("valid telemetry from a live registration should be accepted");

        let stored = registry.all().await;
        assert!(stored[0].last_telemetry.is_some());
        assert_eq!(stored[0].last_telemetry_at, Some(now));
    }

    #[tokio::test]
    async fn reregistration_after_dhcp_change_updates_endpoint_and_rotates_token() {
        let (registry, first, now) = registry_with_worker("192.168.1.21").await;

        let later = now + ChronoDuration::seconds(30);
        let second = registry
            .register(
                profile("w1"),
                endpoint("192.168.1.57"),
                ProfileProvenance::default(),
                "test".into(),
                None,
                later,
            )
            .await;

        assert_eq!(
            second.outcome,
            RegistrationOutcome::Reregistered {
                endpoint_changed: true
            }
        );
        assert_eq!(
            second.previous_endpoint.as_ref().map(|e| e.host.as_str()),
            Some("192.168.1.21")
        );
        assert_ne!(first.session_token, second.session_token);

        assert_eq!(
            registry.endpoint_of("w1").await.unwrap().grpc_uri(),
            "http://192.168.1.57:50051"
        );
        assert_eq!(
            registry.counts(later).await.registered,
            1,
            "re-registration updates in place rather than duplicating"
        );

        // The superseded token must no longer renew the lease.
        assert_eq!(
            registry
                .heartbeat("w1", &first.session_token.to_string(), true, 0, later)
                .await,
            Err(AuthRejection::InvalidToken)
        );
        assert!(
            registry
                .heartbeat("w1", &second.session_token.to_string(), true, 0, later)
                .await
                .is_ok()
        );
    }

    #[tokio::test]
    async fn reregistration_at_same_endpoint_reports_no_endpoint_change() {
        let (registry, _, now) = registry_with_worker("192.168.1.21").await;

        let again = registry
            .register(
                profile("w1"),
                endpoint("192.168.1.21"),
                ProfileProvenance::default(),
                "test".into(),
                None,
                now + ChronoDuration::seconds(5),
            )
            .await;

        assert_eq!(
            again.outcome,
            RegistrationOutcome::Reregistered {
                endpoint_changed: false
            }
        );
    }

    #[tokio::test]
    async fn source_change_invalidates_only_the_session_that_proves_its_token() {
        let old: IpAddr = "192.168.1.21".parse().unwrap();
        let new: IpAddr = "192.168.1.57".parse().unwrap();
        let registry = WorkerRegistry::new(15, 5);
        let now = Utc::now();
        let token = registry
            .register(
                profile("w1"),
                endpoint("192.168.1.21"),
                ProfileProvenance::default(),
                "test".into(),
                Some(old),
                now,
            )
            .await
            .session_token
            .to_string();

        // Same address, the same address in IPv4-mapped form, an unknown source
        // and a forged token all leave the session alone.
        let mapped: IpAddr = "::ffff:192.168.1.21".parse().unwrap();
        for (presented, source) in [
            (token.as_str(), Some(old)),
            (token.as_str(), Some(mapped)),
            (token.as_str(), None),
            ("not-the-token", Some(new)),
        ] {
            assert_eq!(
                registry
                    .invalidate_if_source_changed("w1", presented, source)
                    .await,
                None
            );
        }
        assert_eq!(registry.schedulable(now).await.len(), 1);

        assert_eq!(
            registry
                .invalidate_if_source_changed("w1", &token, Some(new))
                .await,
            Some(SourceChange {
                previous: old,
                current: new
            })
        );
        assert!(registry.schedulable(now).await.is_empty());
        assert_eq!(registry.counts(now).await.live, 0);
        assert!(
            registry.expire_stale(now).await.is_empty(),
            "an address change is not also a lease expiry"
        );
        assert_eq!(
            registry.heartbeat("w1", &token, true, 0, now).await,
            Err(AuthRejection::InvalidToken),
            "the old token must not revive the session"
        );
    }

    #[tokio::test]
    async fn authenticate_checks_identity_token_and_address_without_side_effects() {
        let home: IpAddr = "192.168.1.21".parse().unwrap();
        let elsewhere: IpAddr = "192.168.1.57".parse().unwrap();
        let registry = WorkerRegistry::new(15, 5);
        let now = Utc::now();
        let token = registry
            .register(
                profile("w1"),
                endpoint("192.168.1.21"),
                ProfileProvenance::default(),
                "test".into(),
                Some(home),
                now,
            )
            .await
            .session_token
            .to_string();

        let rejection = |id: &'static str, token: String, source| {
            let registry = &registry;
            async move { registry.authenticate(id, &token, source).await.err() }
        };
        assert_eq!(rejection("w1", token.clone(), Some(home)).await, None);
        assert_eq!(
            rejection("w2", token.clone(), Some(home)).await,
            Some(AuthRejection::UnknownWorker)
        );
        assert_eq!(
            rejection("w1", Uuid::new_v4().to_string(), Some(home)).await,
            Some(AuthRejection::InvalidToken)
        );
        assert_eq!(
            rejection("w1", token.clone(), Some(elsewhere)).await,
            Some(AuthRejection::AddressChanged)
        );
        assert_eq!(registry.schedulable(now).await.len(), 1);
    }

    #[test]
    fn provenance_separates_measured_from_assumed_values() {
        let provenance = ProfileProvenance {
            cpu_cores: ValueSource::Measured,
            memory_mb: ValueSource::Measured,
            memory_bandwidth_gbps: ValueSource::Estimated,
            power_watts: ValueSource::Estimated,
            gpu: ValueSource::Configured,
            network_baseline: ValueSource::Estimated,
        };

        assert_eq!(
            provenance.non_measured_fields(),
            vec![
                "memory_bandwidth_gbps",
                "power_watts",
                "gpu",
                "network_baseline"
            ]
        );
        assert_eq!(provenance.fields().len(), 6);
        assert_eq!(ValueSource::Measured.as_str(), "measured");
        assert_eq!(ValueSource::Estimated.as_str(), "estimated");
    }
}
