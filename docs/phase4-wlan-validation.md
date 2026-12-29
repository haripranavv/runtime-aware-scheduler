# Phase 4 — Validation on a wireless LAN

How to validate the system on separate laptops, starting with two. Loopback tests do not
replace this: they have no radio link, no firewall and only one computer.

**Status: not carried out yet.** Enter results in the [record](#record).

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
| Date, router, band (2.4 or 5 GHz) | |
| Laptops: CPU, threads, RAM, Windows version | |
| Commit and checksums (`SHA256SUMS.txt`) | |
| Smoke test | not run |
| F1 … F7 | not run |
| Benchmark, straggler benchmark | not run |
