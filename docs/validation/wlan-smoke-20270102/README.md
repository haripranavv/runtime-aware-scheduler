# Smoke test on two laptops over Wi-Fi, 2 January 2027

The first run on separate computers. It met all criteria of the
[smoke test](../../phase4-wlan-validation.md#1-smoke-test).

| | Laptop A | Laptop B |
|---|---|---|
| Role | Master and `origin` | Remote worker `laptop-b` |
| System | Windows 11 Home | Ubuntu 24.04 |
| Computer | Lenovo LOQ | HP |
| CPU | Intel Core i5-13450HX, 16 threads | AMD Ryzen 3 7320U with Radeon Graphics, 8 threads |
| Memory, as reported by the worker | 16,091 MB | 6,618 MB |
| Power | Plugged in | **On battery** |
| Program | Windows kit, see `SHA256SUMS.txt` | Built from commit `4b7e55b` |
| Address in these files | `192.0.2.1` | `192.0.2.2` |

The network was a 5 GHz mobile hotspot. The network, the power sources, and the CPU, commit, Git
status and checksum of laptop B were noted by the operator; they are not in the logs.

The worker of laptop B:

- Source commit: `4b7e55b`, without uncommitted changes to tracked files. `git status` showed only
  the untracked folder `logs/`, which contained runtime logs only.
- SHA-256 of the program: `399925bf2c447af45be6498366f652460c2a9b721e6b618484ccf14d5d6bf5de`

## Result

One job of 20,000 records x 300,000 rounds:

| Quantity | Value |
|---|---|
| Job completion time | 16,238 ms, measured |
| Part of `laptop-b` | 7,585 records in 7,980 ms, measured |
| Local run afterwards, for comparison | 34,974 ms, measured |
| Local time estimated before the job | 24,603 ms |
| Result | Identical to the local run, confirmed by the master |
| Same part in the log of `laptop-b` | Accepted with 60,680 bytes, delivered after 7,980.4 ms, accepted by the master |
| Energy | Estimated only |

**The speedup of 2.15 in the log is not a benchmark result.** It is a single run, and the local
run for comparison was unusually slow. `origin` computed its own 12,415 records in at most
15.9 s. At that speed the whole job takes about 25.6 s, which makes the speedup about 1.6.

The plan expected `laptop-b` to need about 15 s for its part. It needed 8 s, so the work was not
divided evenly. This was the first job, before the scheduler had learned anything.

Laptop B ran on battery, although the procedure asks for both laptops to be plugged in. That does
not affect the criteria of the smoke test, but it is another reason not to use these times as a
benchmark.

## Files

| File | Content |
|---|---|
| `master-20270102-001821.txt`, `origin-20270102-002304.txt` | Logs of laptop A. Changed only in the two Wi-Fi addresses, replaced by addresses reserved for documentation, and in the line endings |
| `laptop-b-20270102.txt` | Log of laptop B, with the same two addresses replaced. Its lines carry no times |
| `test-smoke.txt` | Output of `Test-Smoke.ps1`, run again on the two logs of laptop A. The output of the original check was not saved |
| `SHA256SUMS.txt` | Checksums of the Windows kit, whose programs the logs of laptop A name, of the worker of laptop B, and of the files in this folder |

SHA-256 of the original logs, which are kept outside the repository:

```text
5318dda0261fddda65aefde3d932af2ab825bd75cf0f3b59486f5683547be2ca  master-20270102-001821.txt
cb59d34ebba7a6dd71bd82e9e57bb2d7bbde692de34e678fd727d9e2ab3ea01d  origin-20270102-002304.txt
79d982bb230375d93e2287aae03c2f668cab349762a1d72bbe01b7f33ee2a167  laptop-b-20270102.txt
```

The log of laptop B arrived with Windows line endings and without its last line break. With both
restored, it has the checksum that was taken on Ubuntu, so no character of it was lost or changed.

The connection errors at the end of the log of `origin` begin at 00:27:26, more than three
minutes after the job was complete. They are not a failure: the operator stopped the master on
purpose after the validation, and `origin` tried to reconnect until it was stopped as well. The
log of `laptop-b` ends in the same way.

## Build of the Windows kit

The Windows kit was built before commit `b129cb60`, hence the label in `SHA256SUMS.txt`. It also
predates the Linux telemetry of `ad2bf5ab`, which does not change the behavior on Windows.
