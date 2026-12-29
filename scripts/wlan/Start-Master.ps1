<#
.SYNOPSIS
Starts the master and saves its output in .\logs.
.PARAMETER Benchmark
Let jobs choose their scheduling policy. Needed by Start-Worker.ps1 -Benchmark.
#>
param(
    [switch]$Benchmark,
    [switch]$NoAdaptation,
    # How long a worker may be silent. Longer than a pause made by Invoke-Fault.ps1, the
    # paused worker counts as slow instead of lost.
    [ValidateRange(6, 600)][int]$LeaseSeconds = 15,
    # Reachable from this computer only, for a rehearsal without other laptops.
    [switch]$Loopback
)
. (Join-Path $PSScriptRoot 'Common.ps1')
$env:CONTROL_PLANE_BIND_ADDR = if ($Loopback) { '127.0.0.1:50060' } else { '0.0.0.0:50060' }
$env:CONTROLLER_METRICS_BIND_ADDR = '127.0.0.1:9090'
$env:WORKER_LEASE_SECONDS = "$LeaseSeconds"
$env:SYNTHETIC_TASKS = 'false'
$env:SCHEDULER_PREDICTOR = 'heuristic'
$env:ALLOW_BENCHMARK_POLICIES = "$Benchmark".ToLower()
$env:ADAPTIVE_SCHEDULING = "$(-not $NoAdaptation)".ToLower()
$address = Get-WifiAddress
if ($address -and -not $Loopback) { Write-Host "Workers need: -MasterIp $($address.IPAddress)" -ForegroundColor Green }
Invoke-Logged (Get-Program 'controller') 'master'
