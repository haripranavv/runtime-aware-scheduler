# Phase 4 — Docker packaging

Runs the master, PostgreSQL, two **simulated** workers and optionally Prometheus on one
computer. Requires Docker with Compose; nothing else has to be installed.

## What belongs in a container

| Part | In Docker | Why |
|---|---|---|
| PostgreSQL, Prometheus | Yes | |
| Master | Yes, for use on one computer | For WLAN tests start it natively, see [below](#real-workers-and-the-wireless-lan) |
| Simulated workers | Yes | They compute nothing and need no hardware |
| **Real workers** | **Not recommended** | They work in a Linux container, but describe the wrong computer, see [below](#real-workers-in-a-container). Start them natively |

## Use

```powershell
docker compose up --build --detach --wait          # start
docker compose --profile monitoring up --detach    # also start Prometheus
docker compose ps                                  # state
docker compose logs --follow controller            # scheduling decisions
docker compose --profile monitoring down           # stop; the data is kept
docker compose --profile monitoring down --volumes # stop and delete this project's data
```

| Address (this computer only) | Service |
|---|---|
| `127.0.0.1:50060` | Master, for workers |
| <http://127.0.0.1:9090/metrics> | Metrics of the master |
| <http://127.0.0.1:9091> | Prometheus |
| `127.0.0.1:55432` | PostgreSQL, user and database `scheduler` |

The database is set up by the master's migrations at the first start. To look into it:

```powershell
docker compose exec postgres psql -U scheduler -c "select worker_id, count(*) from execution_records group by 1"
```

## Configuration

Set these in the environment or in a file `.env`, which Git ignores:

| Variable | Default | Purpose |
|---|---|---|
| `RAS_DB_PASSWORD` | `scheduler-local-only` | Takes effect when the database is first created. Letters and digits only, as it becomes part of a URL |
| `RAS_CONTROL_PORT`, `RAS_METRICS_PORT`, `RAS_PROMETHEUS_PORT`, `RAS_DB_PORT` | `50060`, `9090`, `9091`, `55432` | Ports on this computer |
| `RAS_BIND` | `127.0.0.1` | Address on which the master accepts workers |
| `SCHEDULER_PREDICTOR`, `ADAPTIVE_SCHEDULING`, `SYNTHETIC_TASKS`, `ALLOW_BENCHMARK_POLICIES` | `heuristic`, `true`, `true`, `false` | As for the native master |

The images are built from `Cargo.lock` and a fixed Rust version. The base images are named by
version, not by digest, so they still receive security updates.

## Networking

The containers reach each other by service name. Everything published is bound to
`127.0.0.1`. The services have neither encryption nor authentication: never publish them on
the Internet.

The project has its own name, `runtime-aware-scheduler`, network and volumes. The commands
above do not touch other containers or volumes.

### Real workers and the wireless LAN

For WLAN tests, start the master natively with `scripts/wlan/Start-Master.ps1`. Docker Desktop
passes connections on through a gateway. Checked here: PostgreSQL in a container saw a client
on this computer as `172.19.0.1`, not by its own address. A master in a container would see all
workers under that one address. It would then

- not notice that a worker's address changed until the worker's connection fails, and
- lose the check that a session token is used only from the address that registered.

Workers in containers have the opposite problem: they advertise an address such as
`172.17.0.2`, which a master outside Docker cannot reach. Keep them on the Compose network.

A native real worker on the same computer can use the master in Docker for a demonstration.
It has to be told which address containers can reach, and its port has to be open to them:

```powershell
$env:MASTER_ADDR = "http://127.0.0.1:50060"
$env:WORKER_KIND = "real"
$env:WORKER_ID = "native"
$env:WORKER_PORT = "50054"
$env:WORKER_ADVERTISE_HOST = "<this computer's IPv4 address>"
.\target\release\worker-agent.exe
```

### Real workers in a container

A real worker reads its CPU and memory use from Windows, or on Linux from `/proc/stat` and
`/proc/meminfo`. If a reading fails, it reports itself unavailable rather than inventing values.

In a container, `/proc` describes the whole Linux system, which with Docker Desktop is its
virtual machine. The worker then reports the memory of that machine instead of the laptop's, does
not see the load of Windows programs, and ignores a memory limit of the container. That is enough
to test the Linux build, but not for measurements. The Compose file therefore starts simulated
workers only.

## What has been tested

| Check | Result |
|---|---|
| Worker image builds; container starts, is healthy and registers | Passed |
| PostgreSQL of the Compose project, with the migrations and database tests | Passed |
| Linux build of the worker in `rust:1.97-trixie`: unit tests, Clippy, release build | Passed |
| That build as a real worker in a `debian:trixie-slim` container, with a native master and origin on the same computer: registration, telemetry, and an offloaded job with an identical result | Passed |
| Its CPU utilization with 4 of 16 threads busy | 25 to 28 %; 0 to 3 % when idle |
| A real worker on a separate Linux computer, without Docker | Smoke test passed, see [the evidence](validation/wlan-smoke-20270102/README.md) |
| `compose.yaml` and `prometheus.yml` are valid | Passed |
| Controller image builds, with ONNX Runtime; with `SCHEDULER_PREDICTOR=onnx` it ranks workers by the model | Passed |
| The whole stack with Prometheus; all three scrape targets are up | Passed |
| Two native real workers on the same computer with the master in Docker: registration, heartbeats, telemetry, tasks, and an offloaded job with an identical result | Passed. As expected, the master saw them as `172.19.0.1` |

## Troubleshooting

| Symptom | Cause and remedy |
|---|---|
| `port is already allocated` | Another program uses the port, such as a native master. Stop it or set another port |
| The build stops at `ort-sys` or `crates.io` | The build downloads Rust packages and ONNX Runtime. Some campus networks block such servers; try another network |
| `password authentication failed` | `RAS_DB_PASSWORD` was changed after the database was created. Change it back, or delete the data with `down --volumes` |
| `was previously applied but has been modified` | A migration file has other line endings. `.gitattributes` keeps them on LF; check them out again and rebuild |
| A worker is `unhealthy` | `docker compose logs worker-cpu` |
