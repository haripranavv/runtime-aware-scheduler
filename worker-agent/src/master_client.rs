//! Worker-side client for the master control plane.
//!
//! The worker registers itself with the master over the wireless LAN, then holds
//! that registration open with periodic heartbeats and pushes runtime telemetry
//! on the same cadence. Loss of the master is expected and recoverable: the
//! session loop reconnects with capped exponential backoff and re-registers,
//! which also covers the master restarting and the worker receiving a new DHCP
//! address.
//!
//! Note: the session token issued by the master is an identity check over
//! plaintext gRPC. It is not transport encryption and not strong network
//! authentication. See `docs/phase1-wlan-setup.md`.

use std::net::{IpAddr, UdpSocket};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use scheduler_core::{NodeProfile, NodeTelemetry, WorkerKind};
use tonic::transport::{Channel, Endpoint};

use crate::job_client::SessionHandle;
use crate::worker::control_plane_service_client::ControlPlaneServiceClient;
use crate::worker::{HeartbeatRequest, ProfileProvenance, RegisterWorkerRequest, TelemetryRequest};

/// Reported to the master so mixed agent builds are visible during a multi-node run.
pub const AGENT_VERSION: &str = env!("CARGO_PKG_VERSION");

const INITIAL_BACKOFF_SECS: u64 = 1;
const MAX_BACKOFF_SECS: u64 = 30;
const CONNECT_TIMEOUT_SECS: u64 = 5;
const REQUEST_TIMEOUT_SECS: u64 = 10;
const TCP_KEEPALIVE_SECS: u64 = 15;

/// Runtime state the master needs from this worker.
#[derive(Debug, Clone)]
pub struct WorkerRuntimeSnapshot {
    /// Absent if there is no fresh sample.
    pub telemetry: Option<NodeTelemetry>,
    pub available: bool,
    pub active_tasks: u32,
}

/// Everything required to describe this worker to the master.
#[derive(Clone)]
pub struct MasterSessionConfig {
    pub master_addr: String,
    pub profile: NodeProfile,
    /// Operator override for the advertised address; auto-detected when absent.
    pub advertise_host: Option<String>,
    pub grpc_port: u16,
    pub metrics_port: u16,
    pub provenance: ProfileProvenance,
    /// Kept up to date with the token of the current session.
    pub session: SessionHandle,
}

pub fn worker_kind_str(kind: WorkerKind) -> &'static str {
    match kind {
        WorkerKind::Simulated => "simulated",
        WorkerKind::Real => "real",
    }
}

/// Split `http://host:port` (or `host:port`) into its host and port parts.
fn split_master_addr(master_addr: &str) -> Option<(String, u16)> {
    let without_scheme = master_addr
        .trim()
        .trim_start_matches("http://")
        .trim_start_matches("https://");
    let authority = without_scheme.split('/').next()?.trim();

    let (host, port) = authority.rsplit_once(':')?;
    let port: u16 = port.parse().ok()?;
    let host = host.trim_matches(|c| c == '[' || c == ']');

    if host.is_empty() {
        return None;
    }

    Some((host.to_string(), port))
}

/// Determine which local address this worker should advertise to the master.
///
/// A UDP socket is connected to the master address and its local address read
/// back. No packet is sent; this simply asks the OS which interface would carry
/// traffic to the master, which on a multi-homed laptop (Wi-Fi plus a virtual
/// adapter) is the only reliable way to pick the right one. Because it is
/// resolved per registration attempt, a new DHCP address is picked up when the
/// worker re-registers.
pub fn detect_advertised_host(master_addr: &str) -> Option<String> {
    let (host, port) = split_master_addr(master_addr)?;

    let socket = UdpSocket::bind("0.0.0.0:0").ok()?;
    socket.connect((host.as_str(), port)).ok()?;

    match socket.local_addr().ok()?.ip() {
        IpAddr::V4(ip) if !ip.is_unspecified() => Some(ip.to_string()),
        IpAddr::V6(ip) if !ip.is_unspecified() => Some(ip.to_string()),
        _ => None,
    }
}

fn unix_millis() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_millis() as i64)
        .unwrap_or(0)
}

/// Small deterministic jitter so several workers do not retry in lockstep.
fn jittered(backoff_secs: u64) -> Duration {
    let nanos = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.subsec_nanos() as u64)
        .unwrap_or(0);
    let jitter_ms = nanos % 1_000;
    Duration::from_secs(backoff_secs) + Duration::from_millis(jitter_ms)
}

pub fn connect_channel(master_addr: &str) -> Result<Channel, String> {
    let endpoint = Endpoint::from_shared(master_addr.to_string())
        .map_err(|e| format!("Invalid MASTER_ADDR '{master_addr}': {e}"))?
        .connect_timeout(Duration::from_secs(CONNECT_TIMEOUT_SECS))
        .timeout(Duration::from_secs(REQUEST_TIMEOUT_SECS))
        .tcp_keepalive(Some(Duration::from_secs(TCP_KEEPALIVE_SECS)))
        .keep_alive_while_idle(true);

    Ok(endpoint.connect_lazy())
}

fn registration_request(
    config: &MasterSessionConfig,
    advertised_host: String,
) -> RegisterWorkerRequest {
    let profile = &config.profile;

    RegisterWorkerRequest {
        worker_id: profile.worker_id.clone(),
        worker_type: worker_kind_str(profile.worker_kind).to_string(),
        cpu_cores: profile.cpu_cores,
        memory_mb: profile.memory_mb,
        has_gpu: profile.has_gpu,
        max_power_watts: profile.max_power_watts,
        memory_bandwidth_gbps: profile.memory_bandwidth_gbps,
        gpu_compute_units: profile.gpu_compute_units,
        advertised_host,
        grpc_port: u32::from(config.grpc_port),
        metrics_port: u32::from(config.metrics_port),
        gpu_memory_mb: profile.gpu_memory_mb,
        idle_power_watts: profile.idle_power_watts,
        base_latency_ms: profile.base_latency_ms,
        base_bandwidth_mbps: profile.base_bandwidth_mbps,
        provenance: Some(config.provenance),
        agent_version: AGENT_VERSION.to_string(),
    }
}

/// Maintain this worker's registration with the master for the process lifetime.
///
/// `snapshot` is called on each heartbeat to read current runtime state.
pub async fn run_master_session<F>(config: MasterSessionConfig, snapshot: F)
where
    F: Fn() -> WorkerRuntimeSnapshot + Send + 'static,
{
    let worker_id = config.profile.worker_id.clone();
    let mut backoff = Backoff::new();

    loop {
        let result = attempt_session(&config, &snapshot).await;
        config.session.set(None);
        let delay_secs = backoff.after(&result);

        match result {
            Ok(SessionEnd::ReregisterRequested) => println!(
                "[MASTER] {worker_id}: master asked for re-registration; registering again now"
            ),
            Ok(SessionEnd::ConnectionLost(reason)) => eprintln!(
                "[MASTER] {worker_id}: session ended ({reason}); retrying in {}s",
                delay_secs.unwrap_or(0)
            ),
            Err(reason) => eprintln!(
                "[MASTER] {worker_id}: could not register with {} ({reason}); retrying in {}s",
                config.master_addr,
                delay_secs.unwrap_or(0)
            ),
        }

        if let Some(secs) = delay_secs {
            tokio::time::sleep(jittered(secs)).await;
        }
    }
}

/// Capped exponential backoff between registration attempts.
struct Backoff {
    next_secs: u64,
}

impl Backoff {
    fn new() -> Self {
        Self {
            next_secs: INITIAL_BACKOFF_SECS,
        }
    }

    /// Seconds to wait after an attempt, or `None` to retry immediately.
    ///
    /// An `Ok` means the worker did register, so earlier failures no longer
    /// count: losing an established session starts again from the initial delay.
    fn after(&mut self, result: &Result<SessionEnd, String>) -> Option<u64> {
        if result.is_ok() {
            self.next_secs = INITIAL_BACKOFF_SECS;
        }
        if matches!(result, Ok(SessionEnd::ReregisterRequested)) {
            return None;
        }
        let delay = self.next_secs;
        self.next_secs = (delay * 2).min(MAX_BACKOFF_SECS);
        Some(delay)
    }
}

enum SessionEnd {
    /// The master no longer recognises this worker.
    ReregisterRequested,
    ConnectionLost(String),
}

async fn attempt_session<F>(
    config: &MasterSessionConfig,
    snapshot: &F,
) -> Result<SessionEnd, String>
where
    F: Fn() -> WorkerRuntimeSnapshot,
{
    let worker_id = config.profile.worker_id.as_str();

    // Resolved per attempt so a DHCP address change is picked up on reconnect.
    let advertised_host = match config.advertise_host.clone() {
        Some(host) => host,
        None => detect_advertised_host(&config.master_addr).ok_or_else(|| {
            format!(
                "could not determine a local address that routes to {}",
                config.master_addr
            )
        })?,
    };

    let channel = connect_channel(&config.master_addr)?;
    let mut client = ControlPlaneServiceClient::new(channel);

    let response = client
        .register_worker(registration_request(config, advertised_host.clone()))
        .await
        .map_err(|e| format!("registration refused: {e}"))?
        .into_inner();

    if !response.accepted {
        return Err(format!(
            "master declined registration: {}",
            response.message
        ));
    }

    let heartbeat_interval =
        Duration::from_secs(u64::from(response.heartbeat_interval_seconds.max(1)));

    println!(
        "[MASTER] {worker_id}: registered with {} as {} (lease {}s, heartbeat {}s)",
        config.master_addr,
        advertised_host,
        response.lease_seconds,
        response.heartbeat_interval_seconds
    );

    if !response.observed_host.is_empty() && response.observed_host != advertised_host {
        eprintln!(
            "[MASTER] {worker_id}: advertised {advertised_host} but master observed {}; \
             check access-point client isolation or an unexpected NAT hop",
            response.observed_host
        );
    }

    let token = response.session_token;
    config.session.set(Some(token.clone()));
    let mut ticker = tokio::time::interval(heartbeat_interval);
    ticker.tick().await; // consume the immediate first tick

    loop {
        ticker.tick().await;

        let current = snapshot();

        let ack = client
            .heartbeat(HeartbeatRequest {
                worker_id: worker_id.to_string(),
                session_token: token.clone(),
                available: current.available,
                active_tasks: current.active_tasks,
                sent_unix_ms: unix_millis(),
            })
            .await;

        match ack {
            Ok(ack) => {
                let ack = ack.into_inner();
                if ack.reregister {
                    return Ok(SessionEnd::ReregisterRequested);
                }
                if !ack.accepted {
                    return Ok(SessionEnd::ConnectionLost(
                        "master did not accept the heartbeat".into(),
                    ));
                }
            }
            Err(status) if status.code() == tonic::Code::PermissionDenied => {
                // A stale token cannot be recovered by retrying; register again.
                return Ok(SessionEnd::ReregisterRequested);
            }
            Err(status) => {
                return Ok(SessionEnd::ConnectionLost(format!(
                    "heartbeat failed: {status}"
                )));
            }
        }

        let Some(telemetry) = current.telemetry else {
            continue;
        };
        let push = client
            .push_telemetry(TelemetryRequest {
                worker_id: worker_id.to_string(),
                cpu_utilization: telemetry.cpu_utilization,
                memory_utilization: telemetry.memory_utilization,
                gpu_utilization: telemetry.gpu_utilization,
                network_latency_ms: telemetry.network_latency_ms,
                network_bandwidth_mbps: telemetry.network_bandwidth_mbps,
                queue_length: telemetry.queue_length,
                estimated_power_watts: telemetry.estimated_power_watts,
                available: telemetry.available,
                memory_bandwidth_utilization: telemetry.memory_bandwidth_utilization,
                session_token: token.clone(),
            })
            .await;

        match push {
            Ok(_) => {}
            Err(status) if status.code() == tonic::Code::PermissionDenied => {
                return Ok(SessionEnd::ReregisterRequested);
            }
            Err(status) => {
                // Telemetry is advisory; a dropped sample must not end a healthy
                // session whose heartbeat is still being accepted.
                eprintln!("[MASTER] {worker_id}: telemetry push failed: {status}");
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::{Arc, Mutex};

    use tonic::{Request, Response, Status};

    use crate::worker::control_plane_service_server::{
        ControlPlaneService, ControlPlaneServiceServer,
    };
    use crate::worker::{HeartbeatAck, RegisterWorkerResponse, TelemetryResponse};

    #[test]
    fn splits_master_addresses_in_the_forms_an_operator_will_type() {
        assert_eq!(
            split_master_addr("http://192.168.1.10:50060"),
            Some(("192.168.1.10".to_string(), 50060))
        );
        assert_eq!(
            split_master_addr("192.168.1.10:50060"),
            Some(("192.168.1.10".to_string(), 50060))
        );
        assert_eq!(
            split_master_addr("http://master-laptop:50060/"),
            Some(("master-laptop".to_string(), 50060))
        );
        assert_eq!(
            split_master_addr("http://[::1]:50060"),
            Some(("::1".to_string(), 50060))
        );

        assert_eq!(split_master_addr("http://192.168.1.10"), None);
        assert_eq!(split_master_addr(""), None);
        assert_eq!(split_master_addr("http://:50060"), None);
    }

    #[test]
    fn detects_a_routable_local_address_for_a_reachable_target() {
        // Loopback always routes, so this exercises the detection path itself
        // without depending on the wireless network being up.
        let host = detect_advertised_host("http://127.0.0.1:50060")
            .expect("a local address should be resolvable for loopback");
        assert_eq!(host, "127.0.0.1");
    }

    #[test]
    fn detection_fails_cleanly_on_a_malformed_master_address() {
        assert_eq!(detect_advertised_host("not-an-address"), None);
    }

    #[test]
    fn backoff_jitter_stays_within_one_second_of_the_base_delay() {
        for base in [1_u64, 2, 4, 30] {
            let delay = jittered(base);
            assert!(delay >= Duration::from_secs(base));
            assert!(delay < Duration::from_secs(base + 1));
        }
    }

    #[test]
    fn backoff_restarts_after_a_successful_registration() {
        let refused = || Err("refused".to_string());
        let lost = || Ok(SessionEnd::ConnectionLost("heartbeat failed".into()));
        let mut backoff = Backoff::new();

        let delays: Vec<_> = (0..7).map(|_| backoff.after(&refused())).collect();
        assert_eq!(delays, [1, 2, 4, 8, 16, 30, 30].map(Some));

        // The session that was then established must clear the 30 s delay.
        assert_eq!(backoff.after(&lost()), Some(1));
        assert_eq!(backoff.after(&refused()), Some(2));
        assert_eq!(backoff.after(&Ok(SessionEnd::ReregisterRequested)), None);
        assert_eq!(backoff.after(&refused()), Some(1));
    }

    #[test]
    fn registration_request_carries_the_whole_profile_and_provenance() {
        use crate::worker::ValueSource;

        let profile = NodeProfile {
            worker_id: "real-win-01".into(),
            worker_kind: WorkerKind::Real,
            cpu_cores: 12,
            memory_mb: 32_768,
            memory_bandwidth_gbps: 40.0,
            has_gpu: false,
            gpu_memory_mb: 0,
            gpu_compute_units: 0,
            idle_power_watts: 35.0,
            max_power_watts: 120.0,
            base_latency_ms: 2.0,
            base_bandwidth_mbps: 1000.0,
        };

        let config = MasterSessionConfig {
            master_addr: "http://192.168.1.10:50060".into(),
            profile,
            advertise_host: None,
            grpc_port: 50054,
            metrics_port: 51054,
            provenance: ProfileProvenance {
                cpu_cores: ValueSource::Measured as i32,
                memory_mb: ValueSource::Measured as i32,
                memory_bandwidth_gbps: ValueSource::Estimated as i32,
                power_watts: ValueSource::Estimated as i32,
                gpu: ValueSource::Estimated as i32,
                network_baseline: ValueSource::Estimated as i32,
            },
            session: SessionHandle::default(),
        };

        let request = registration_request(&config, "192.168.1.21".into());

        assert_eq!(request.worker_id, "real-win-01");
        assert_eq!(request.worker_type, "real");
        assert_eq!(request.advertised_host, "192.168.1.21");
        assert_eq!(request.grpc_port, 50054);
        assert_eq!(request.metrics_port, 51054);

        // All twelve NodeProfile values must survive the round trip.
        assert_eq!(request.cpu_cores, 12);
        assert_eq!(request.memory_mb, 32_768);
        assert_eq!(request.memory_bandwidth_gbps, 40.0);
        assert!(!request.has_gpu);
        assert_eq!(request.gpu_memory_mb, 0);
        assert_eq!(request.gpu_compute_units, 0);
        assert_eq!(request.idle_power_watts, 35.0);
        assert_eq!(request.max_power_watts, 120.0);
        assert_eq!(request.base_latency_ms, 2.0);
        assert_eq!(request.base_bandwidth_mbps, 1000.0);

        let provenance = request.provenance.expect("provenance must be sent");
        assert_eq!(provenance.cpu_cores, ValueSource::Measured as i32);
        assert_eq!(
            provenance.power_watts,
            ValueSource::Estimated as i32,
            "power figures are not measured on this machine"
        );
        assert_eq!(request.agent_version, AGENT_VERSION);
    }

    /// Master that ends the first session on its first heartbeat, as the real one
    /// does when a worker's source address changes.
    #[derive(Clone, Default)]
    struct MovingMaster {
        tokens: Arc<Mutex<Vec<String>>>,
        heartbeats: Arc<Mutex<Vec<String>>>,
    }

    #[tonic::async_trait]
    impl ControlPlaneService for MovingMaster {
        async fn register_worker(
            &self,
            _: Request<RegisterWorkerRequest>,
        ) -> Result<Response<RegisterWorkerResponse>, Status> {
            let mut tokens = self.tokens.lock().unwrap();
            let session_token = format!("session-{}", tokens.len() + 1);
            tokens.push(session_token.clone());
            Ok(Response::new(RegisterWorkerResponse {
                accepted: true,
                message: String::new(),
                session_token,
                lease_seconds: 3,
                heartbeat_interval_seconds: 1,
                observed_host: "127.0.0.1".into(),
            }))
        }

        async fn heartbeat(
            &self,
            request: Request<HeartbeatRequest>,
        ) -> Result<Response<HeartbeatAck>, Status> {
            let token = request.into_inner().session_token;
            let moved = token == "session-1";
            self.heartbeats.lock().unwrap().push(token);
            Ok(Response::new(HeartbeatAck {
                accepted: !moved,
                lease_seconds: 3,
                reregister: moved,
                server_unix_ms: 0,
            }))
        }

        async fn push_telemetry(
            &self,
            _: Request<TelemetryRequest>,
        ) -> Result<Response<TelemetryResponse>, Status> {
            Ok(Response::new(TelemetryResponse {
                accepted: true,
                message: String::new(),
            }))
        }
    }

    #[tokio::test]
    async fn reregistration_request_makes_the_worker_adopt_a_new_token() {
        let master = MovingMaster::default();
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let master_addr = format!("http://{}", listener.local_addr().unwrap());
        tokio::spawn(
            tonic::transport::Server::builder()
                .add_service(ControlPlaneServiceServer::new(master.clone()))
                .serve_with_incoming(tonic::transport::server::TcpIncoming::from(listener)),
        );

        let profile = NodeProfile {
            worker_id: "w1".into(),
            worker_kind: WorkerKind::Simulated,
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
        };
        let handle = SessionHandle::default();
        let session = tokio::spawn(run_master_session(
            MasterSessionConfig {
                master_addr,
                profile,
                advertise_host: None,
                grpc_port: 50051,
                metrics_port: 51051,
                provenance: ProfileProvenance::default(),
                session: handle.clone(),
            },
            || WorkerRuntimeSnapshot {
                telemetry: Some(NodeTelemetry {
                    worker_id: "w1".into(),
                    available: true,
                    cpu_utilization: 0.1,
                    memory_utilization: 0.1,
                    memory_bandwidth_utilization: 0.1,
                    gpu_utilization: 0.0,
                    network_latency_ms: 2.0,
                    network_bandwidth_mbps: 900.0,
                    queue_length: 0,
                    estimated_power_watts: 50.0,
                }),
                available: true,
                active_tasks: 0,
            },
        ));

        tokio::time::timeout(Duration::from_secs(10), async {
            while master.heartbeats.lock().unwrap().len() < 2 {
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
        })
        .await
        .expect("the worker should heartbeat again after re-registering");
        session.abort();
        assert_eq!(handle.current().as_deref(), Some("session-2"));

        assert_eq!(*master.tokens.lock().unwrap(), ["session-1", "session-2"]);
        assert_eq!(
            *master.heartbeats.lock().unwrap(),
            ["session-1", "session-2"],
            "the superseded token must not be used again"
        );
    }
}
