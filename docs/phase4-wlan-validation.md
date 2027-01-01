# Phase 4 — Validation on a wireless LAN

How to validate the system on separate laptops, starting with two. Loopback tests do not
replace this: they have no radio link, no firewall and only one computer.

**Status: the smoke test with two laptops has passed** ([evidence](validation/wlan-smoke-20270102/README.md)). The failure tests
and benchmarks have not been carried out yet. Enter results in the [record](#record).

## Layout

| Laptop | Runs with two laptops | Added with four laptops |
|---|---|---|
| A | Master, and the original worker `origin` (port 50054) | – |
| B | Remote worker `laptop-b` | – |
| C, D | – | Remote workers `laptop-c`, `laptop-d` |

With two laptops, `origin` and the master share laptop A. Payloads therefore cross the
radio link once instead of twice, and the master takes a little CPU time from the origin.
Nothing else in the procedure changes when laptops are added. With four, laptop D can
instead run the master alone, which is cleaner but leaves only two remote workers.

Laptop B can run Ubuntu instead of Windows. Laptop A stays as it is; for B, follow
[Ubuntu as the remote worker](#ubuntu-as-the-remote-worker).

Tests that need a **second** remote worker are marked **(R2)**. With two laptops, start a
second worker on laptop A for them:

```powershell
.\Start-Worker.ps1 -MasterIp <A> -Id helper-a -Port 50053
```

## Network

- Use your own Wi-Fi router or a phone hotspot. **Not a campus, company or guest network**:
  the services have no authentication, and such networks often block traffic between devices.
- Never forward a port to the Internet.
- Disconnect VPNs, including Cloudflare WARP.

## Preparation

1. On laptop A, in the repository, build the kit once. It needs no Rust on the other laptops.

   ```powershell
   powershell -ExecutionPolicy Bypass -File scripts\wlan\New-Kit.ps1 -WithPhase2Agent
   ```

2. Copy the folder `target\wlan-kit` to every laptop, for example on a USB stick. On each,
   open PowerShell **in that folder** and allow the scripts for this window:

   ```powershell
   Set-ExecutionPolicy -Scope Process Bypass
   Get-ChildItem | Unblock-File
   ```

3. Plug in every laptop, and set it to not sleep.
4. In a PowerShell window opened as Administrator, set the firewall. `<A>` is the address
   that `Test-Preflight.ps1` shows on laptop A.

   ```powershell
   .\Set-Firewall.ps1 -Role Master -MakePrivate                # laptop A
   .\Set-Firewall.ps1 -Role Worker -MasterIp <A> -MakePrivate  # laptops B, C, D
   ```

5. Start the master on laptop A, then check every laptop. Continue only when all say `Ready.`

   ```powershell
   .\Start-Master.ps1                                   # A, window 1
   .\Test-Preflight.ps1 -Role Master                    # A, window 2
   .\Test-Preflight.ps1 -Role Worker -MasterIp <A>      # B, C, D
   ```

If Windows asks whether to allow `controller` or `worker-agent`, allow private networks
only. Cancelling creates a rule that blocks the program.

Every program saves its output, with the time on each line, in the folder `logs`.

## Ubuntu as the remote worker

The kit holds Windows programs only, so the worker is built on the Ubuntu laptop. Laptop A
keeps the master and `origin`, and follows the steps above.

| Validation | State |
|---|---|
| The Linux worker in a container on laptop A, without a radio link ([details](phase4-docker.md#what-has-been-tested)) | Passed |
| The Linux worker on a separate Ubuntu laptop, over Wi-Fi: smoke test ([evidence](validation/wlan-smoke-20270102/README.md)) | Passed |
| The same: failure tests and benchmarks | **Not carried out yet** |

The first does not replace the second: it says nothing about the Ubuntu laptop, its firewall or
the wireless link.

### Build

On laptop A, in the repository, pack the committed sources. **Uncommitted changes are not
included**, and the worker needs the commit that adds Linux telemetry: without it, it registers
but never gets work.

```powershell
git bundle create "$env:USERPROFILE\ras.bundle" phase-4-distributed-validation
```

Copy `ras.bundle` to the home folder of the Ubuntu laptop, for example on a USB stick. There,
install a C linker and Rust 1.89 or later; 1.97.0 is the version used on Windows. `protoc` comes
with the build, and neither OpenSSL nor ONNX Runtime is needed.

```bash
sudo apt update && sudo apt install -y build-essential curl git netcat-openbsd
curl --proto '=https' --tlsv1.2 -sSf https://sh.rustup.rs | sh -s -- -y --default-toolchain 1.97.0
. "$HOME/.cargo/env"
git clone -b phase-4-distributed-validation ~/ras.bundle ~/runtime-aware-scheduler
cd ~/runtime-aware-scheduler
git log -1 --oneline        # must be the commit of laptop A
cargo build --release --locked -p worker-agent
```

### Firewall

| Laptop | Inbound TCP port | From | Purpose |
|---|---|---|---|
| A, Windows | 50060 | The local subnet | Registration, heartbeats, results |
| B, Ubuntu | 50051 | Laptop A only | Telemetry requests and parts of jobs |

Laptop A uses `Set-Firewall.ps1 -Role Master -MakePrivate`, as above. On Ubuntu, `<A>` and `<B>`
are the Wi-Fi addresses of the laptops; `ip -4 addr` shows that of B.

```bash
sudo ufw status
sudo ufw allow from <A> to any port 50051 proto tcp     # only if the status is "active"
```

Metrics stay on each laptop's own loopback address and need no rule.

### Worker settings

| Variable | Value | Purpose |
|---|---|---|
| `MASTER_ADDR` | `http://<A>:50060` | The master |
| `WORKER_KIND` | `real` | Only real workers compute parts of jobs |
| `WORKER_ID` | `laptop-b` | Without it, the worker calls itself `real-win-01` |
| `WORKER_PORT` | `50051` | Where the master reaches this worker |
| `WORKER_BIND_ADDR`, `WORKER_ADVERTISE_HOST` | `<B>` | Accept connections on, and announce, the Wi-Fi address only |
| `WORKER_METRICS_BIND_ADDR` | `127.0.0.1:51051` | Metrics for this laptop only |

### Sequence

1. Plug in both laptops, set them to not sleep, and disconnect VPNs.
2. On A, stop a master in Docker; it uses the same ports. The data is kept:
   `docker compose --profile monitoring down`
3. On A, set the firewall, start the master with `.\Start-Master.ps1`, and run
   `.\Test-Preflight.ps1 -Role Master`. Continue only if it says `Ready.`
4. On B, check that the master can be reached. This replaces the preflight script, which is for
   Windows; a successful `ping` is not enough.

   ```bash
   nc -vz <A> 50060
   ```

5. On B, start the worker:

   ```bash
   cd ~/runtime-aware-scheduler && mkdir -p logs
   MASTER_ADDR=http://<A>:50060 WORKER_KIND=real WORKER_ID=laptop-b WORKER_PORT=50051 \
   WORKER_BIND_ADDR=<B> WORKER_ADVERTISE_HOST=<B> WORKER_METRICS_BIND_ADDR=127.0.0.1:51051 \
   ./target/release/worker-agent 2>&1 | tee "logs/laptop-b-$(date +%Y%m%d-%H%M%S).txt"
   ```

   It must print `registered with`, `CPU cores: … (measured)` and `Memory: … (measured)`, and no
   `WARNING`.
6. On A, check the other direction: `Test-NetConnection <B> -Port 50051` must report
   `TcpTestSucceeded : True`, and the master must list `laptop-b` as `LIVE`.
7. Run the [smoke test](#1-smoke-test) on A, skipping its first command: that worker is already
   running on B. `Test-Smoke.ps1` and its criteria are the same.

`Invoke-Fault.ps1` and the `netsh` commands of F3 are for Windows, and the Phase 2 worker for F5
is a Windows program. The failure tests and the straggler benchmark therefore need Linux
counterparts on B, which do not exist yet.

Afterwards, if you added the rule on B:
`sudo ufw delete allow from <A> to any port 50051 proto tcp`

## 1. Smoke test

```powershell
.\Start-Worker.ps1 -MasterIp <A> -Id laptop-b                       # B
.\Start-Worker.ps1 -MasterIp <A> -Id origin -Port 50054 -Job        # A, window 2
```

Wait for `comparison:` at the origin and until the master has run for 90 s. Then, on A:

```powershell
.\Test-Smoke.ps1 -MasterLog .\logs\master-<time>.txt -OriginLog .\logs\origin-<time>.txt -RemoteId laptop-b
```

| Pass if | Shows |
|---|---|
| `laptop-b` is `LIVE` in two or more summaries, heartbeats less than 15 s old | Registration, discovery, heartbeats |
| Its address differs from that of `origin` | It is another computer |
| The origin prints `executed by laptop-b` | Real remote execution |
| `confirmed by master` and `RESULT IDENTICAL` | Verification and reconstruction by the origin |

## 2. Failure tests

Keep the master and `laptop-b` running. For a job that is long enough to be disturbed, start
the origin with `-Job -Rounds 1500000`; it takes about five times as long as above.

| # | Do | Pass if |
|---|---|---|
| F1 Wi-Fi drop | During a job, switch Wi-Fi off on B for 30 s, then on | Master: `heartbeat lease expired`, then `failed on laptop-b: worker_lost`. Origin: `RESULT IDENTICAL`. Later the master prints `Registered laptop-b` again, and a new job uses B |
| F2 Killed worker | During a job, on B: `.\Invoke-Fault.ps1 -Port 50051 -Action Kill` | As F1. **(R2)** the part is taken over by `helper-a`; without it, the origin prints `recovered by origin` |
| F3 New address | See below | Master: `source address changed`, or `address changed: <old> -> <new>`. The next job runs on B at the new address |
| F4 Late telemetry | Restart the master with `-LeaseSeconds 60`. Start the origin with `-Job -StartDelaySeconds 12`. As soon as it prints `registered with`, on B: `.\Invoke-Fault.ps1 -Port 50051 -Action Pause -Seconds 25` | The origin prints `LOCAL (no_eligible_remote_worker)`, or a plan without `laptop-b`, and the master has not reported its lease as expired. After it resumes, a new job uses it again |
| F5 No telemetry age | Stop B's worker and start it with `-Phase2Agent` | Master: `the age of its telemetry is unknown`. The job stays with the origin |
| F6 Straggler, adaptation on **(R2)** | Restart the master with `-LeaseSeconds 60`. During a job of the usual size, on B: `-Action Pause -Seconds 40` | Master: `is straggling on laptop-b`, then `also assigned to helper-a as a backup`. `RESULT IDENTICAL` |
| F7 Straggler, adaptation off **(R2)** | Restart the master with `-LeaseSeconds 60 -NoAdaptation`, and repeat F6 | No backup; the job waits for B, or for the deadline of its part. `RESULT IDENTICAL` |

**F3.** Renewing DHCP often returns the same address, so set another one by hand. On B, as
Administrator, with a free address of the same subnet:

```powershell
netsh interface ip set address "Wi-Fi" static <new address> 255.255.255.0 <router>
# afterwards, back to DHCP:
netsh interface ip set address "Wi-Fi" dhcp
```

If the *master's* address changes, workers cannot find it. Restart them with the new
`-MasterIp`, and run `Set-Firewall.ps1` again on them.

In F4 the lease is longer than the pause, so the worker stays registered and only its answer
is late. That telemetry expires at exactly 5 s is covered by
automated tests; it cannot be observed reliably from outside.

In F6 and F7 the longer lease keeps the paused worker registered. It then counts as slow, not
as lost. A part is a straggler after twice its expected time, so the pause must be longer than
that; for the usual job, 40 s is enough on most laptops.

## 3. Benchmark

See [the benchmark documentation](phase4-benchmarks.md) for what is compared.

```powershell
.\Start-Master.ps1 -Benchmark                                        # A
.\Start-Worker.ps1 -MasterIp <A> -Id laptop-b                        # B, likewise C and D
.\Start-Worker.ps1 -MasterIp <A> -Id origin -Port 50054 -Benchmark   # A
```

It runs 10 blocks of 6 policies and 3 jobs, which takes about half an hour, and prints `[BENCH] FINISHED`. Do not use the
laptops meanwhile. Results are in the folder `results`.

For stragglers **(R2)**, run a second benchmark with the longer lease, and disturb B throughout:

```powershell
.\Start-Master.ps1 -Benchmark -LeaseSeconds 60                       # A
.\Invoke-Fault.ps1 -Port 50051 -Action Pause -Seconds 40 -EveryPart  # B, after its worker
.\Start-Worker.ps1 -MasterIp <A> -Id origin -Port 50054 -Benchmark -Scenario straggler -Cases 20000x300000
```

Copy the files from `results` to `benchmarks/results` in the repository, and summarize them:

```powershell
python benchmarks\analyze.py (Get-ChildItem benchmarks\results\wlan-*.jsonl) -o benchmarks\results\wlan.md
```

## Afterwards

On every laptop, as Administrator: `.\Set-Firewall.ps1 -Remove`.

## Record

| Item | Value |
|---|---|
| Date, router, band (2.4 or 5 GHz) | 2 January 2027; mobile hotspot, 5 GHz |
| Laptops: CPU, threads, RAM, Windows or Ubuntu version | A: Lenovo LOQ, Intel Core i5-13450HX, 16 threads, 16,091 MB, Windows 11 Home, plugged in. B: HP, AMD Ryzen 3 7320U, 8 threads, 6,618 MB, Ubuntu 24.04, **on battery** |
| Commit and checksums (`SHA256SUMS.txt`) | A: [kit](validation/wlan-smoke-20270102/SHA256SUMS.txt) built before `b129cb60`. B: commit `4b7e55b`, worker `399925bf…`, [full checksum](validation/wlan-smoke-20270102/README.md) |
| Smoke test | **Passed**, 7 of 7 checks, one job. [Evidence and limitations](validation/wlan-smoke-20270102/README.md) |
| F1 … F7 | not run |
| Benchmark, straggler benchmark | not run |
