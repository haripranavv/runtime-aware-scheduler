# Phase 1 — Wireless LAN setup and connectivity validation

This covers bringing the master and worker laptops onto one wireless LAN so the
master can discover workers and dial them back.

All nodes connect wirelessly to the personal Wi-Fi router. There is no Ethernet
segment and no cabling. The router provides connectivity only — it is not a
scheduling node and runs no part of the system.

## Security model — read before opening any firewall port

Phase 1 speaks **plaintext gRPC (h2c)**. There is no TLS.

**Registration is unauthenticated.** Any host that can reach the master's control
port can register as a worker and be sent tasks. It can also register under an
existing worker's ID, which replaces that worker's endpoint and token.

The session token the master issues at registration only ties later heartbeats
and telemetry pushes to that registration. It is **not** transport encryption and
**not** network authentication: it travels in plaintext, so anyone able to observe
the wireless network can read and reuse it.

**Scheduling does not use the pushed telemetry values.** For each decision the
master calls `GetTelemetry` on every available worker's registered endpoint and
ranks workers on the reply. That call carries no token, and the reply is checked
only for a matching worker ID and valid ranges. A push stores its sample and
updates whether the worker is available, nothing more. The workers' own gRPC
ports are unauthenticated too, so any host that can reach one can read telemetry
or submit tasks to it directly. Subtasks of offloaded jobs are the exception: a
worker accepts them only with its current session token.

Consequently:

- Keep every service on the private wireless LAN. Scope firewall rules to the
  local subnet, and to the master's address specifically where practical.
- **Do not configure router port forwarding, UPnP, or DMZ for any of these
  ports.** Do not expose the services to the internet.
- Treat the Wi-Fi network itself as the security boundary. Use WPA2/WPA3 with a
  strong passphrase.
- The legacy `WorkerService.ReportTelemetry` RPC is refused by default. Enable it
  with `WORKER_ALLOW_LEGACY_TELEMETRY_RPC=true` only on an isolated development
  machine; it accepts unauthenticated telemetry writes from any caller that can
  reach the port.

## Ports

| Node | Port | Direction | Who should reach it |
|---|---|---|---|
| Master | TCP 50060 | inbound | Worker laptops only |
| Master | TCP 9090 | inbound | Trusted local network (Prometheus scrape) |
| Worker | TCP `WORKER_PORT` (50051-50054) | inbound | **Master only** |
| Worker | TCP `WORKER_PORT + 1000` | inbound | Trusted local network (scrape) |

Master and workers both bind `0.0.0.0` by default, so the firewall rules below —
not the bind address — are what restrict who may connect.

## 1. Put the Wi-Fi adapter on a Private profile

Windows blocks most inbound traffic on a `Public` profile. On **every** laptop:

```powershell
Get-NetConnectionProfile
```

If `NetworkCategory` is `Public` for the Wi-Fi adapter:

```powershell
Set-NetConnectionProfile -InterfaceAlias "Wi-Fi" -NetworkCategory Private
```

## 2. Find each laptop's Wi-Fi IPv4 address

```powershell
Get-NetIPAddress -AddressFamily IPv4 -InterfaceAlias "Wi-Fi" |
  Select-Object IPAddress, PrefixLength, InterfaceAlias
```

Record the master's address; the workers need it. Addresses are issued by DHCP
and **will change** — do not hardcode them anywhere.

When a **worker's** address changes, the master notices on that worker's next
heartbeat or telemetry push, because the call arrives from a different source
address than the one it registered from. The master then invalidates the session
token, drops its channel to the old address, stops scheduling the worker and asks
it to register again. The worker does so with its new address and receives a new
token. This does not depend on the connection visibly failing: gRPC can reconnect
without either side reporting an error.

If the **master's** address changes, workers cannot find it by themselves. Restart
each worker with the new `MASTER_ADDR` and update the firewall rule in step 3.

If you set `WORKER_ADVERTISE_HOST`, the worker keeps advertising that fixed value
after its address changes, so update it and restart the worker.

Note that a laptop with Hyper-V, WSL, VirtualBox, or a VPN has several IPv4
addresses. The worker picks the interface that actually routes to the master
rather than guessing, so no manual selection is normally needed. Override with
`WORKER_ADVERTISE_HOST` only if the startup log reports the wrong address.

## 3. Open the required ports

Run as Administrator. Replace `192.168.1.0/24` with your actual subnet and
`192.168.1.10` with the master's address.

**On the master:**

```powershell
New-NetFirewallRule -DisplayName "RAS master control plane" `
  -Direction Inbound -Protocol TCP -LocalPort 50060 `
  -RemoteAddress 192.168.1.0/24 -Profile Private -Action Allow

New-NetFirewallRule -DisplayName "RAS master metrics" `
  -Direction Inbound -Protocol TCP -LocalPort 9090 `
  -RemoteAddress 192.168.1.0/24 -Profile Private -Action Allow
```

**On each worker** — scoped to the master's address, since the master is the only
legitimate caller of `WorkerService`:

```powershell
New-NetFirewallRule -DisplayName "RAS worker gRPC (master only)" `
  -Direction Inbound -Protocol TCP -LocalPort 50051-50054 `
  -RemoteAddress 192.168.1.10 -Profile Private -Action Allow

New-NetFirewallRule -DisplayName "RAS worker metrics" `
  -Direction Inbound -Protocol TCP -LocalPort 51051-51054 `
  -RemoteAddress 192.168.1.0/24 -Profile Private -Action Allow
```

If the master's address changes, update the worker rule:

```powershell
Set-NetFirewallRule -DisplayName "RAS worker gRPC (master only)" -RemoteAddress <new-master-ip>
```

To remove the rules afterwards:

```powershell
Get-NetFirewallRule -DisplayName "RAS *" | Remove-NetFirewallRule
```

## 4. Verify device-to-device reachability

Being on the same Wi-Fi does **not** guarantee that two clients can talk to each
other. Many routers ship with **client isolation** (also called AP isolation or
Guest Mode) enabled, which silently blocks client-to-client traffic.

From a **worker**, with the master's controller running:

```powershell
Test-NetConnection 192.168.1.10 -Port 50060
```

Interpreting the result:

| Result | Meaning | Fix |
|---|---|---|
| `TcpTestSucceeded : True` | Reachable | Proceed |
| Ping succeeds, TCP fails | Firewall or service not listening | Check step 3; confirm the controller is running |
| Ping and TCP both fail | Client isolation, or different subnets | Disable AP/client isolation in the router admin page; confirm both laptops are on the same SSID and subnet |

Also confirm both laptops share a subnet — a router with separate 2.4 GHz and
5 GHz SSIDs, or a guest network, can place them on different ones.

## 5. Environment variables

**Master (controller):**

| Variable | Default | Purpose |
|---|---|---|
| `CONTROL_PLANE_BIND_ADDR` | `0.0.0.0:50060` | Where workers register and heartbeat |
| `CONTROLLER_METRICS_BIND_ADDR` | `0.0.0.0:9090` | Prometheus endpoint |
| `CONTROLLER_METRICS_PORT` | `9090` | Port only; honoured when the bind address is unset |
| `WORKER_LEASE_SECONDS` | `15` | Lease validity without a heartbeat |
| `HEARTBEAT_INTERVAL_SECONDS` | `5` | Interval requested of workers |
| `TASK_RETRY_INTERVAL_SECONDS` | `5` | Longest wait before deferred tasks are retried; a worker joining or returning triggers a retry sooner |
| `DATABASE_URL` | unset | PostgreSQL; persistence is skipped when unset |
| `SCHEDULER_PREDICTOR` | `heuristic` | `onnx` uses the ONNX model instead |
| `SCHEDULER_MODEL_PATH` | `models/artifacts/scheduler_mlp.onnx` | ONNX model; used only with `SCHEDULER_PREDICTOR=onnx` |

Variables for offloaded jobs are listed in
[the offloading documentation](phase2-offloading.md#configuration).

**Worker:**

| Variable | Default | Purpose |
|---|---|---|
| `MASTER_ADDR` | unset | e.g. `http://192.168.1.10:50060`. Unset means serve without registering |
| `WORKER_ID` | per kind | Must be unique across the whole WLAN |
| `WORKER_PORT` | `50051` / `50054` | gRPC listen port |
| `WORKER_BIND_ADDR` | `0.0.0.0` | Listen interface |
| `WORKER_ADVERTISE_HOST` | auto-detected | Override only if detection reports the wrong address |
| `WORKER_METRICS_PORT` | `WORKER_PORT + 1000` | Prometheus endpoint |
| `WORKER_METRICS_BIND_ADDR` | `WORKER_BIND_ADDR` + metrics port | Metrics listen address |
| `WORKER_KIND` | `simulated` | `simulated` or `real` |
| `WORKER_CPU_CORES` | measured (real) | Override; reported as operator-configured |
| `WORKER_MEMORY_MB` | measured (real) | Override; reported as operator-configured |
| `WORKER_HAS_GPU` | `false` | Reported as operator-configured when set |
| `WORKER_GPU_MEMORY_MB` | `0` | Reported as operator-configured when set |
| `WORKER_ALLOW_LEGACY_TELEMETRY_RPC` | `false` | Development only; see the security model above |

## 6. Bringing the system up

On the **master**:

```powershell
$env:CONTROL_PLANE_BIND_ADDR = "0.0.0.0:50060"
cargo run -p controller
```

On each **worker**, with a unique `WORKER_ID` and port:

```powershell
$env:MASTER_ADDR  = "http://192.168.1.10:50060"
$env:WORKER_KIND  = "real"
$env:WORKER_ID    = "real-win-02"
$env:WORKER_PORT  = "50052"
cargo run -p worker-agent
```

The master logs each registration, prints the worker's advertised endpoint and
which profile values were **not** measured, and prints a registry summary every
30 seconds. A worker whose heartbeat lease lapses is withdrawn from scheduling
and logged; it rejoins automatically when it comes back. In the summary, `MOVED`
marks a worker whose address changed and that has not registered again yet.

Each controller start prints a new `Controller run:` identifier. Task IDs contain
it (`dynamic-task-<run>-0001`), so they stay unique across restarts when several
runs share one database.

### Tasks that cannot be placed yet

If no worker can take a task, the master logs `[DEFERRED]` with a reason and keeps
scheduling the others. It retries when a worker joins or returns, and otherwise
every `TASK_RETRY_INTERVAL_SECONDS`, logging `[RESUMED]` when the task is
dispatched. `scheduler_controller_deferred_tasks_pending` shows how many are
waiting.

**Deferred tasks are held only in the controller's memory and are lost when it
stops or restarts.** They are not written to PostgreSQL, which records a task only
once a worker has been selected for it. The queue has no size limit. A task that
was dispatched and then failed is recorded as failed and is not retried.

## 7. Reported hardware values are not all measurements

Each worker reports the provenance of its profile, and the master exports it as
`scheduler_controller_worker_profile_provenance`.

| Value group | Provenance |
|---|---|
| `cpu_cores` | Measured on real workers; estimated for simulated workers |
| `memory_mb` | Measured on real workers; estimated for simulated workers |
| `memory_bandwidth_gbps` | **Estimated** — no benchmark is run |
| `power_watts` (idle/max) | **Estimated** — not a physical power measurement |
| `gpu` | Operator-configured when set, otherwise estimated |
| `network_baseline` | **Estimated** — not a measured link characteristic |

Any value overridden by an environment variable is reported as
operator-configured, not as a measurement. Energy figures throughout the system
are derived from the estimated power model and are **not** physically measured.

## Troubleshooting

**Worker logs `could not determine a local address that routes to ...`** — the
master address is unreachable or malformed. Confirm `MASTER_ADDR` includes a port
and check step 4.

**Worker logs `advertised X but master observed Y`** — the master saw a different
peer address than the worker advertised, which indicates an unexpected NAT hop or
a multi-homed path. Set `WORKER_ADVERTISE_HOST` explicitly.

**Master logs a registration but no telemetry is collected** — the master can be
reached by the worker, but cannot reach the worker back. Check the worker's
inbound firewall rule and that its `-RemoteAddress` matches the master's current
address.

**`scheduler_controller_worker_heartbeats_total{result="invalid_token"}` is
rising** — a worker is heartbeating with a superseded token, or something is
sending forged heartbeats. Restart the worker; if it persists, investigate who
else is on the network.

**Master logs `source address changed`** — the worker's IP address changed, and it
should register again within a few seconds. If this repeats, the worker is
probably switching between networks.

**Master logs `migration 1 was previously applied but has been modified`** — the
migration file differs from the one that set up the database, and persistence is
off for this run. SQLx compares the exact bytes, so CRLF line endings are enough
to cause it. `.gitattributes` keeps these files on LF; check that yours has not
been converted, then rebuild.

**Workers expire every few seconds** — `HEARTBEAT_INTERVAL_SECONDS` is not
shorter than `WORKER_LEASE_SECONDS`. The controller warns about this at startup.
