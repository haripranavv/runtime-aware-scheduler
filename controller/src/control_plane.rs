//! Master-side `ControlPlaneService`.
//!
//! This is the half of the contract the master serves and workers call:
//! registration, heartbeat lease renewal and runtime telemetry submission.
//! `WorkerService` remains served by workers and called by the master.
//!
//! Every authenticated call is checked against a live registration. The session
//! token issued at registration must accompany each heartbeat and telemetry
//! sample, so there is no unauthenticated path for writing telemetry that the
//! scheduler will later read.
//!
//! Note: the session token is an identity check over plaintext gRPC. It is not
//! transport encryption and not strong network authentication. See
//! `docs/phase1-wlan-setup.md`.

use std::net::IpAddr;
use std::sync::Arc;

use chrono::Utc;
use scheduler_core::{NodeProfile, NodeTelemetry, WorkerKind};
use tonic::{Request, Response, Status};

use crate::channel_pool::ChannelPool;
use crate::metrics::ControllerMetrics;
use crate::registry::{
    AuthRejection, ProfileProvenance, RegistrationOutcome, ValueSource, WorkerEndpoint,
    WorkerRegistry,
};
use crate::worker::control_plane_service_server::ControlPlaneService;
use crate::worker::{
    HeartbeatAck, HeartbeatRequest, ProfileProvenance as ProtoProvenance, RegisterWorkerRequest,
    RegisterWorkerResponse, TelemetryRequest, TelemetryResponse, ValueSource as ProtoValueSource,
};

/// Serves `ControlPlaneService` on behalf of the master.
pub struct ControlPlaneApi {
    registry: Arc<WorkerRegistry>,
    channels: Arc<ChannelPool>,
    metrics: Arc<ControllerMetrics>,
}

impl ControlPlaneApi {
    pub fn new(
        registry: Arc<WorkerRegistry>,
        channels: Arc<ChannelPool>,
        metrics: Arc<ControllerMetrics>,
    ) -> Self {
        Self {
            registry,
            channels,
            metrics,
        }
    }

    async fn publish_counts(&self) {
        let counts = self.registry.counts(Utc::now()).await;
        self.metrics
            .set_registry_counts(counts.registered, counts.live);
    }

    /// End the caller's session if it now arrives from a different address.
    /// Returns whether it did, in which case the worker must register again.
    async fn session_moved(
        &self,
        worker_id: &str,
        session_token: &str,
        source: Option<IpAddr>,
    ) -> bool {
        let Some(change) = self
            .registry
            .invalidate_if_source_changed(worker_id, session_token, source)
            .await
        else {
            return false;
        };

        self.channels.evict(worker_id).await;
        self.publish_counts().await;
        eprintln!(
            "[CONTROL-PLANE] {worker_id} source address changed: {} -> {}; session invalidated, \
             re-registration requested",
            change.previous, change.current
        );
        true
    }
}

/// Metric result for a call that revealed an address change.
const ADDRESS_CHANGED: &str = "address_changed";

fn parse_worker_kind(raw: &str) -> Result<WorkerKind, Status> {
    match raw.trim().to_ascii_lowercase().as_str() {
        "simulated" => Ok(WorkerKind::Simulated),
        "real" => Ok(WorkerKind::Real),
        other => Err(Status::invalid_argument(format!(
            "Unknown worker_type '{other}'; expected 'simulated' or 'real'"
        ))),
    }
}

fn value_source_from_proto(raw: i32) -> ValueSource {
    match ProtoValueSource::try_from(raw) {
        Ok(ProtoValueSource::Measured) => ValueSource::Measured,
        Ok(ProtoValueSource::Estimated) => ValueSource::Estimated,
        Ok(ProtoValueSource::Configured) => ValueSource::Configured,
        _ => ValueSource::Unspecified,
    }
}

fn provenance_from_proto(raw: Option<&ProtoProvenance>) -> ProfileProvenance {
    match raw {
        None => ProfileProvenance::default(),
        Some(p) => ProfileProvenance {
            cpu_cores: value_source_from_proto(p.cpu_cores),
            memory_mb: value_source_from_proto(p.memory_mb),
            memory_bandwidth_gbps: value_source_from_proto(p.memory_bandwidth_gbps),
            power_watts: value_source_from_proto(p.power_watts),
            gpu: value_source_from_proto(p.gpu),
            network_baseline: value_source_from_proto(p.network_baseline),
        },
    }
}

/// Decide which host the master should dial this worker on.
///
/// The worker advertises the address of whichever interface routes to the
/// master. The observed peer address is used as a fallback and as a cross-check:
/// a mismatch on a flat wireless LAN usually means AP isolation or an
/// unexpected NAT hop, so it is surfaced rather than silently accepted.
fn resolve_host(advertised: &str, observed: Option<IpAddr>) -> Result<(String, String), Status> {
    let observed_str = observed.map(|ip| ip.to_string()).unwrap_or_default();
    let advertised = advertised.trim();

    if !advertised.is_empty() && advertised.parse::<IpAddr>().is_ok() {
        return Ok((advertised.to_string(), observed_str));
    }

    if let Some(ip) = observed {
        if !advertised.is_empty() {
            eprintln!(
                "[CONTROL-PLANE] advertised_host '{advertised}' is not a valid IP address; \
                 falling back to observed peer address {ip}"
            );
        }
        return Ok((ip.to_string(), observed_str));
    }

    Err(Status::invalid_argument(
        "Worker must supply a valid advertised_host when the peer address is unavailable",
    ))
}

fn port_from_u32(value: u32, field: &str, required: bool) -> Result<u16, Status> {
    if value == 0 && !required {
        return Ok(0);
    }
    if value == 0 || value > u32::from(u16::MAX) {
        return Err(Status::invalid_argument(format!(
            "Invalid {field}: {value}"
        )));
    }
    Ok(value as u16)
}

#[tonic::async_trait]
impl ControlPlaneService for ControlPlaneApi {
    async fn register_worker(
        &self,
        request: Request<RegisterWorkerRequest>,
    ) -> Result<Response<RegisterWorkerResponse>, Status> {
        let observed = request.remote_addr().map(|addr| addr.ip());
        let req = request.into_inner();

        let reject = |reason: &'static str, status: Status| {
            self.metrics.record_registration_rejected(reason);
            status
        };

        if req.worker_id.trim().is_empty() {
            return Err(reject(
                "empty_worker_id",
                Status::invalid_argument("worker_id cannot be empty"),
            ));
        }

        let worker_kind = parse_worker_kind(&req.worker_type)
            .map_err(|status| reject("invalid_worker_type", status))?;

        let grpc_port = port_from_u32(req.grpc_port, "grpc_port", true)
            .map_err(|status| reject("invalid_grpc_port", status))?;
        let metrics_port = port_from_u32(req.metrics_port, "metrics_port", false)
            .map_err(|status| reject("invalid_metrics_port", status))?;

        let (host, observed_host) = resolve_host(&req.advertised_host, observed)
            .map_err(|status| reject("unresolvable_host", status))?;

        let profile = NodeProfile {
            worker_id: req.worker_id.clone(),
            worker_kind,
            cpu_cores: req.cpu_cores,
            memory_mb: req.memory_mb,
            memory_bandwidth_gbps: req.memory_bandwidth_gbps,
            has_gpu: req.has_gpu,
            gpu_memory_mb: req.gpu_memory_mb,
            gpu_compute_units: req.gpu_compute_units,
            idle_power_watts: req.idle_power_watts,
            max_power_watts: req.max_power_watts,
            base_latency_ms: req.base_latency_ms,
            base_bandwidth_mbps: req.base_bandwidth_mbps,
        };

        profile.validate().map_err(|err| {
            reject(
                "invalid_profile",
                Status::invalid_argument(format!("Rejected worker profile: {err}")),
            )
        })?;

        let provenance = provenance_from_proto(req.provenance.as_ref());
        let endpoint = WorkerEndpoint {
            host: host.clone(),
            grpc_port,
            metrics_port,
        };

        let registration = self
            .registry
            .register(
                profile,
                endpoint.clone(),
                provenance,
                req.agent_version.clone(),
                observed,
                Utc::now(),
            )
            .await;

        // A worker that moved to a new DHCP address must not keep being dialled
        // at its previous one.
        if matches!(
            registration.outcome,
            RegistrationOutcome::Reregistered {
                endpoint_changed: true
            }
        ) {
            self.channels.evict(&req.worker_id).await;
            let previous = registration
                .previous_endpoint
                .as_ref()
                .map(|e| e.grpc_uri())
                .unwrap_or_default();
            println!(
                "[CONTROL-PLANE] {} address changed: {} -> {} (channel evicted)",
                req.worker_id,
                previous,
                endpoint.grpc_uri()
            );
        }

        if !observed_host.is_empty() && observed_host != host {
            eprintln!(
                "[CONTROL-PLANE] {} advertised {} but was observed at {}; check AP isolation or NAT",
                req.worker_id, host, observed_host
            );
        }

        let non_measured = provenance.non_measured_fields();
        println!(
            "[CONTROL-PLANE] Registered {} ({:?}) at {} [{}] agent={} cores={} memory_mb={}",
            req.worker_id,
            worker_kind,
            endpoint.grpc_uri(),
            registration.outcome.as_str(),
            if req.agent_version.is_empty() {
                "unknown"
            } else {
                req.agent_version.as_str()
            },
            req.cpu_cores,
            req.memory_mb,
        );
        if !non_measured.is_empty() {
            println!(
                "[CONTROL-PLANE] {} profile values NOT measured on that machine: {}",
                req.worker_id,
                non_measured.join(", ")
            );
        }

        self.metrics
            .record_worker_registration(&req.worker_id, registration.outcome.as_str());
        self.metrics
            .set_profile_provenance(&req.worker_id, &provenance);
        self.publish_counts().await;

        Ok(Response::new(RegisterWorkerResponse {
            accepted: true,
            message: format!(
                "Registered with master as {} ({})",
                req.worker_id,
                registration.outcome.as_str()
            ),
            session_token: registration.session_token.to_string(),
            lease_seconds: registration.lease_seconds,
            heartbeat_interval_seconds: registration.heartbeat_interval_seconds,
            observed_host,
        }))
    }

    async fn heartbeat(
        &self,
        request: Request<HeartbeatRequest>,
    ) -> Result<Response<HeartbeatAck>, Status> {
        let source = request.remote_addr().map(|addr| addr.ip());
        let req = request.into_inner();
        let now = Utc::now();

        if self
            .session_moved(&req.worker_id, &req.session_token, source)
            .await
        {
            self.metrics
                .record_heartbeat(&req.worker_id, ADDRESS_CHANGED);
            return Ok(Response::new(HeartbeatAck {
                accepted: false,
                lease_seconds: self.registry.lease_seconds(),
                reregister: true,
                server_unix_ms: now.timestamp_millis(),
            }));
        }

        match self
            .registry
            .heartbeat(
                &req.worker_id,
                &req.session_token,
                req.available,
                req.active_tasks,
                now,
            )
            .await
        {
            Ok(lease_seconds) => {
                self.metrics.record_heartbeat(&req.worker_id, "accepted");
                self.publish_counts().await;
                Ok(Response::new(HeartbeatAck {
                    accepted: true,
                    lease_seconds,
                    reregister: false,
                    server_unix_ms: now.timestamp_millis(),
                }))
            }
            // An unrecognised worker is the normal state after a master restart,
            // so instruct it to re-register instead of failing the call.
            Err(AuthRejection::UnknownWorker) => {
                self.metrics
                    .record_heartbeat(&req.worker_id, AuthRejection::UnknownWorker.as_str());
                Ok(Response::new(HeartbeatAck {
                    accepted: false,
                    lease_seconds: self.registry.lease_seconds(),
                    reregister: true,
                    server_unix_ms: now.timestamp_millis(),
                }))
            }
            Err(rejection) => {
                self.metrics
                    .record_heartbeat(&req.worker_id, rejection.as_str());
                Err(Status::permission_denied(format!(
                    "Heartbeat refused for {}: {}",
                    req.worker_id,
                    rejection.as_str()
                )))
            }
        }
    }

    async fn push_telemetry(
        &self,
        request: Request<TelemetryRequest>,
    ) -> Result<Response<TelemetryResponse>, Status> {
        let source = request.remote_addr().map(|addr| addr.ip());
        let req = request.into_inner();

        // This response has no re-registration flag; workers register again when
        // a call is refused with PermissionDenied.
        if self
            .session_moved(&req.worker_id, &req.session_token, source)
            .await
        {
            self.metrics
                .record_telemetry_submission(&req.worker_id, ADDRESS_CHANGED);
            return Err(Status::permission_denied(format!(
                "Telemetry refused for {}: source address changed; register again",
                req.worker_id
            )));
        }

        let telemetry = NodeTelemetry {
            worker_id: req.worker_id.clone(),
            available: req.available,
            cpu_utilization: req.cpu_utilization,
            memory_utilization: req.memory_utilization,
            memory_bandwidth_utilization: req.memory_bandwidth_utilization,
            gpu_utilization: req.gpu_utilization,
            network_latency_ms: req.network_latency_ms,
            network_bandwidth_mbps: req.network_bandwidth_mbps,
            queue_length: req.queue_length,
            estimated_power_watts: req.estimated_power_watts,
        };

        match self
            .registry
            .record_telemetry(&req.worker_id, &req.session_token, telemetry, Utc::now())
            .await
        {
            Ok(()) => {
                self.metrics
                    .record_telemetry_submission(&req.worker_id, "accepted");
                Ok(Response::new(TelemetryResponse {
                    accepted: true,
                    message: "Telemetry accepted".into(),
                }))
            }
            Err(rejection) => {
                self.metrics
                    .record_telemetry_submission(&req.worker_id, rejection.as_str());
                let message = format!(
                    "Telemetry refused for {}: {}",
                    req.worker_id,
                    rejection.as_str()
                );
                Err(match rejection {
                    AuthRejection::InvalidPayload => Status::invalid_argument(message),
                    _ => Status::permission_denied(message),
                })
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use tonic::transport::{Channel, Endpoint};

    use crate::worker::control_plane_service_client::ControlPlaneServiceClient;
    use crate::worker::control_plane_service_server::ControlPlaneServiceServer;

    fn api() -> ControlPlaneApi {
        ControlPlaneApi::new(
            Arc::new(WorkerRegistry::new(15, 5)),
            Arc::new(ChannelPool::with_defaults()),
            Arc::new(ControllerMetrics::new().unwrap()),
        )
    }

    fn registration(worker_id: &str) -> RegisterWorkerRequest {
        RegisterWorkerRequest {
            worker_id: worker_id.into(),
            worker_type: "real".into(),
            cpu_cores: 8,
            memory_mb: 16_384,
            has_gpu: false,
            max_power_watts: 120.0,
            memory_bandwidth_gbps: 40.0,
            gpu_compute_units: 0,
            advertised_host: "192.168.1.21".into(),
            grpc_port: 50051,
            metrics_port: 51051,
            gpu_memory_mb: 0,
            idle_power_watts: 35.0,
            base_latency_ms: 2.0,
            base_bandwidth_mbps: 1000.0,
            provenance: Some(ProtoProvenance {
                cpu_cores: ProtoValueSource::Measured as i32,
                memory_mb: ProtoValueSource::Measured as i32,
                memory_bandwidth_gbps: ProtoValueSource::Estimated as i32,
                power_watts: ProtoValueSource::Estimated as i32,
                gpu: ProtoValueSource::Configured as i32,
                network_baseline: ProtoValueSource::Estimated as i32,
            }),
            agent_version: "0.1.0".into(),
        }
    }

    fn telemetry_for(worker_id: &str, token: &str) -> TelemetryRequest {
        TelemetryRequest {
            worker_id: worker_id.into(),
            cpu_utilization: 0.4,
            memory_utilization: 0.3,
            gpu_utilization: 0.0,
            network_latency_ms: 3.0,
            network_bandwidth_mbps: 600.0,
            queue_length: 1,
            estimated_power_watts: 70.0,
            available: true,
            memory_bandwidth_utilization: 0.2,
            session_token: token.into(),
        }
    }

    #[tokio::test]
    async fn registration_issues_a_session_and_lease() {
        let api = api();
        let response = api
            .register_worker(Request::new(registration("w1")))
            .await
            .expect("valid registration should be accepted")
            .into_inner();

        assert!(response.accepted);
        assert_eq!(response.lease_seconds, 15);
        assert_eq!(response.heartbeat_interval_seconds, 5);
        assert!(uuid::Uuid::parse_str(&response.session_token).is_ok());

        let schedulable = api.registry.schedulable(Utc::now()).await;
        assert_eq!(schedulable.len(), 1);
        assert_eq!(
            schedulable[0].endpoint.grpc_uri(),
            "http://192.168.1.21:50051"
        );
        // The registered profile must be used verbatim, not re-derived.
        assert_eq!(schedulable[0].profile.cpu_cores, 8);
        assert_eq!(schedulable[0].profile.memory_mb, 16_384);
        assert_eq!(
            schedulable[0].provenance.cpu_cores,
            ValueSource::Measured,
            "cpu_cores is read from the OS"
        );
        assert_eq!(
            schedulable[0].provenance.power_watts,
            ValueSource::Estimated,
            "power figures are estimates and must stay labelled as such"
        );
    }

    #[tokio::test]
    async fn registration_rejects_inconsistent_and_malformed_profiles() {
        let api = api();

        let mut bad_kind = registration("w1");
        bad_kind.worker_type = "quantum".into();
        assert_eq!(
            api.register_worker(Request::new(bad_kind))
                .await
                .unwrap_err()
                .code(),
            tonic::Code::InvalidArgument
        );

        let mut empty_id = registration("w1");
        empty_id.worker_id = "   ".into();
        assert_eq!(
            api.register_worker(Request::new(empty_id))
                .await
                .unwrap_err()
                .code(),
            tonic::Code::InvalidArgument
        );

        let mut bad_port = registration("w1");
        bad_port.grpc_port = 0;
        assert_eq!(
            api.register_worker(Request::new(bad_port))
                .await
                .unwrap_err()
                .code(),
            tonic::Code::InvalidArgument
        );

        // has_gpu with zero compute units is rejected by NodeProfile::validate.
        let mut inconsistent_gpu = registration("w1");
        inconsistent_gpu.has_gpu = true;
        assert_eq!(
            api.register_worker(Request::new(inconsistent_gpu))
                .await
                .unwrap_err()
                .code(),
            tonic::Code::InvalidArgument
        );

        // Nothing above should have been admitted.
        assert!(api.registry.all().await.is_empty());
    }

    #[tokio::test]
    async fn registration_without_advertised_host_or_peer_is_refused() {
        let api = api();
        let mut no_host = registration("w1");
        no_host.advertised_host = String::new();

        // A direct call carries no peer address, mirroring an unusable advertisement.
        let err = api
            .register_worker(Request::new(no_host))
            .await
            .unwrap_err();
        assert_eq!(err.code(), tonic::Code::InvalidArgument);
    }

    #[tokio::test]
    async fn heartbeat_renews_lease_and_rejects_a_forged_token() {
        let api = api();
        let token = api
            .register_worker(Request::new(registration("w1")))
            .await
            .unwrap()
            .into_inner()
            .session_token;

        let ack = api
            .heartbeat(Request::new(HeartbeatRequest {
                worker_id: "w1".into(),
                session_token: token.clone(),
                available: true,
                active_tasks: 2,
                sent_unix_ms: Utc::now().timestamp_millis(),
            }))
            .await
            .unwrap()
            .into_inner();
        assert!(ack.accepted);
        assert!(!ack.reregister);
        assert_eq!(ack.lease_seconds, 15);

        let forged = api
            .heartbeat(Request::new(HeartbeatRequest {
                worker_id: "w1".into(),
                session_token: uuid::Uuid::new_v4().to_string(),
                available: true,
                active_tasks: 0,
                sent_unix_ms: 0,
            }))
            .await
            .unwrap_err();
        assert_eq!(forged.code(), tonic::Code::PermissionDenied);
    }

    #[tokio::test]
    async fn heartbeat_from_unknown_worker_asks_it_to_reregister() {
        let api = api();

        let ack = api
            .heartbeat(Request::new(HeartbeatRequest {
                worker_id: "never-registered".into(),
                session_token: uuid::Uuid::new_v4().to_string(),
                available: true,
                active_tasks: 0,
                sent_unix_ms: 0,
            }))
            .await
            .expect("an unknown worker must be told to re-register, not errored")
            .into_inner();

        assert!(!ack.accepted);
        assert!(ack.reregister);
    }

    #[tokio::test]
    async fn telemetry_is_accepted_only_with_a_live_session() {
        let api = api();
        let token = api
            .register_worker(Request::new(registration("w1")))
            .await
            .unwrap()
            .into_inner()
            .session_token;

        let accepted = api
            .push_telemetry(Request::new(telemetry_for("w1", &token)))
            .await
            .unwrap()
            .into_inner();
        assert!(accepted.accepted);

        // Forged token for a registered worker.
        let forged = api
            .push_telemetry(Request::new(telemetry_for(
                "w1",
                &uuid::Uuid::new_v4().to_string(),
            )))
            .await
            .unwrap_err();
        assert_eq!(forged.code(), tonic::Code::PermissionDenied);

        // Unregistered worker id, even with a well-formed token.
        let unknown = api
            .push_telemetry(Request::new(telemetry_for("w9", &token)))
            .await
            .unwrap_err();
        assert_eq!(unknown.code(), tonic::Code::PermissionDenied);

        // Live session but an out-of-range sample.
        let mut invalid = telemetry_for("w1", &token);
        invalid.cpu_utilization = 4.2;
        let bad_payload = api.push_telemetry(Request::new(invalid)).await.unwrap_err();
        assert_eq!(bad_payload.code(), tonic::Code::InvalidArgument);

        let stored = api.registry.all().await;
        assert_eq!(
            stored[0].last_telemetry.as_ref().unwrap().cpu_utilization,
            0.4,
            "a refused sample must not overwrite the accepted one"
        );
    }

    #[tokio::test]
    async fn reregistration_on_a_new_address_rotates_token_and_evicts_channel() {
        let api = api();
        let first = api
            .register_worker(Request::new(registration("w1")))
            .await
            .unwrap()
            .into_inner();

        // Prime the pool as the scheduling path would.
        api.channels
            .get("w1", "http://192.168.1.21:50051")
            .await
            .unwrap();
        assert_eq!(api.channels.len().await, 1);

        let mut moved = registration("w1");
        moved.advertised_host = "192.168.1.57".into();
        let second = api
            .register_worker(Request::new(moved))
            .await
            .unwrap()
            .into_inner();

        assert_ne!(first.session_token, second.session_token);
        assert_eq!(
            api.channels.len().await,
            0,
            "the channel to the old address must be evicted"
        );
        assert_eq!(
            api.registry.endpoint_of("w1").await.unwrap().grpc_uri(),
            "http://192.168.1.57:50051"
        );

        // The superseded token must stop working immediately.
        let stale = api
            .push_telemetry(Request::new(telemetry_for("w1", &first.session_token)))
            .await
            .unwrap_err();
        assert_eq!(stale.code(), tonic::Code::PermissionDenied);
    }

    /// Serve the control plane on a real socket so peer addresses are genuine.
    async fn serve(api: ControlPlaneApi) -> String {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let uri = format!("http://{}", listener.local_addr().unwrap());
        tokio::spawn(
            tonic::transport::Server::builder()
                .add_service(ControlPlaneServiceServer::new(api))
                .serve_with_incoming(tonic::transport::server::TcpIncoming::from(listener)),
        );
        uri
    }

    /// A client whose connections originate from `source`. All of 127.0.0.0/8 is
    /// loopback on Windows and Linux, so two sources need no extra interface.
    fn client_from(uri: &str, source: &str) -> ControlPlaneServiceClient<Channel> {
        ControlPlaneServiceClient::new(
            Endpoint::from_shared(uri.to_string())
                .unwrap()
                .local_address(Some(source.parse().unwrap()))
                .connect_lazy(),
        )
    }

    fn heartbeat_for(worker_id: &str, token: &str) -> HeartbeatRequest {
        HeartbeatRequest {
            worker_id: worker_id.into(),
            session_token: token.into(),
            available: true,
            active_tasks: 0,
            sent_unix_ms: 0,
        }
    }

    #[tokio::test]
    async fn address_change_forces_reregistration_with_a_fresh_token_and_endpoint() {
        let api = api();
        let registry = Arc::clone(&api.registry);
        let channels = Arc::clone(&api.channels);
        let metrics = Arc::clone(&api.metrics);
        let uri = serve(api).await;
        let mut before = client_from(&uri, "127.0.0.1");
        let mut after = client_from(&uri, "127.0.0.2");

        let mut request = registration("w1");
        request.advertised_host = "127.0.0.1".into();
        let first = before
            .register_worker(request.clone())
            .await
            .unwrap()
            .into_inner();
        let ack = before
            .heartbeat(heartbeat_for("w1", &first.session_token))
            .await
            .unwrap()
            .into_inner();
        assert!(ack.accepted && !ack.reregister);
        channels.get("w1", "http://127.0.0.1:50051").await.unwrap();

        // Without the token, another address cannot disturb the session.
        let forged = after
            .heartbeat(heartbeat_for("w1", &uuid::Uuid::new_v4().to_string()))
            .await
            .unwrap_err();
        assert_eq!(forged.code(), tonic::Code::PermissionDenied);
        assert_eq!(registry.schedulable(Utc::now()).await.len(), 1);

        // The same session arriving from a new address, as after a transparent
        // channel reconnect.
        let ack = after
            .heartbeat(heartbeat_for("w1", &first.session_token))
            .await
            .unwrap()
            .into_inner();
        assert!(!ack.accepted);
        assert!(ack.reregister);
        assert!(registry.schedulable(Utc::now()).await.is_empty());
        assert!(channels.is_empty().await, "the stale channel must be gone");

        // The old token is dead from either address.
        for client in [&mut before, &mut after] {
            let refused = client
                .heartbeat(heartbeat_for("w1", &first.session_token))
                .await
                .unwrap_err();
            assert_eq!(refused.code(), tonic::Code::PermissionDenied);
        }

        request.advertised_host = "127.0.0.2".into();
        let second = after.register_worker(request).await.unwrap().into_inner();
        assert_ne!(first.session_token, second.session_token);
        assert_eq!(second.observed_host, "127.0.0.2");
        assert_eq!(
            registry.endpoint_of("w1").await.unwrap().grpc_uri(),
            "http://127.0.0.2:50051"
        );

        let ack = after
            .heartbeat(heartbeat_for("w1", &second.session_token))
            .await
            .unwrap()
            .into_inner();
        assert!(ack.accepted && !ack.reregister);
        assert_eq!(registry.schedulable(Utc::now()).await.len(), 1);

        let text = metrics.gather_prometheus_text().unwrap();
        assert!(
            text.contains(r#"worker_heartbeats_total{result="address_changed",worker_id="w1"} 1"#)
        );
    }

    #[tokio::test]
    async fn telemetry_from_a_new_address_is_refused_and_ends_the_session() {
        let api = api();
        let registry = Arc::clone(&api.registry);
        let uri = serve(api).await;
        let token = client_from(&uri, "127.0.0.1")
            .register_worker(registration("w1"))
            .await
            .unwrap()
            .into_inner()
            .session_token;

        let refused = client_from(&uri, "127.0.0.2")
            .push_telemetry(telemetry_for("w1", &token))
            .await
            .unwrap_err();

        assert_eq!(refused.code(), tonic::Code::PermissionDenied);
        let workers = registry.all().await;
        assert!(workers[0].session_token.is_none());
        assert!(workers[0].last_telemetry.is_none());
    }

    #[test]
    fn resolve_host_prefers_advertised_then_observed() {
        let observed: IpAddr = "192.168.1.99".parse().unwrap();

        assert_eq!(
            resolve_host("192.168.1.21", Some(observed)).unwrap(),
            ("192.168.1.21".to_string(), "192.168.1.99".to_string())
        );
        assert_eq!(
            resolve_host("", Some(observed)).unwrap().0,
            "192.168.1.99".to_string()
        );
        assert_eq!(
            resolve_host("not-an-ip", Some(observed)).unwrap().0,
            "192.168.1.99".to_string()
        );
        assert!(resolve_host("", None).is_err());
    }
}
