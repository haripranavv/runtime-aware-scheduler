<#
.SYNOPSIS
Starts a real worker and saves its output in .\logs.
.EXAMPLE
.\Start-Worker.ps1 -MasterIp 192.168.1.10 -Id laptop-b
Offers this laptop to the others.
.EXAMPLE
.\Start-Worker.ps1 -MasterIp 192.168.1.10 -Id origin -Port 50054 -Job
Owns one job and then checks its result against a local run.
.EXAMPLE
.\Start-Worker.ps1 -MasterIp 192.168.1.10 -Id origin -Port 50054 -Benchmark
Runs the benchmark; the results go to .\results.
#>
param(
    [Parameter(Mandatory)][ipaddress]$MasterIp,
    [Parameter(Mandatory)][ValidatePattern('^[A-Za-z0-9_-]+$')][string]$Id,
    [ValidateRange(50051, 50054)][int]$Port = 50051,
    [switch]$Job,
    [int]$Records = 20000,
    [int]$Rounds = 300000,
    # Before the job or the benchmark starts.
    [ValidateRange(2, 300)][int]$StartDelaySeconds = 5,
    [switch]$Benchmark,
    # <records>x<rounds>: much computing; much data; too short to be worth offloading.
    [string]$Cases = '20000x300000,1000000x3000,20000x2000',
    [string]$Policies = '',
    [int]$Runs = 10,
    [int]$Seed = 1,
    [ValidateSet('wlan', 'loopback')][string]$Environment = 'wlan',
    [ValidatePattern('^[a-z0-9-]+$')][string]$Scenario = 'normal',
    [switch]$Phase2Agent
)
. (Join-Path $PSScriptRoot 'Common.ps1')
$env:MASTER_ADDR = "http://${MasterIp}:50060"
# A worker of a master on 127.0.0.1 need not be reachable from outside.
$env:WORKER_BIND_ADDR = if ([ipaddress]::IsLoopback($MasterIp)) { '127.0.0.1' } else { '0.0.0.0' }
$env:WORKER_KIND = 'real'
$env:WORKER_ID = $Id
$env:WORKER_PORT = "$Port"
$env:WORKER_METRICS_BIND_ADDR = "127.0.0.1:$($Port + 1000)"
# Nothing left over from an earlier start in this window.
Get-ChildItem Env: | Where-Object { $_.Name -match '^(JOB|BENCH)_' } | ForEach-Object { Remove-Item "Env:$($_.Name)" }
$env:JOB_START_DELAY_SECONDS = "$StartDelaySeconds"
if ($Job) {
    $env:JOB_KIND = 'iterated_hash'
    $env:JOB_RECORDS = "$Records"
    $env:JOB_ROUNDS = "$Rounds"
    $env:JOB_COMPARE_LOCAL = 'true'
}
if ($Benchmark) {
    $folder = Join-Path (Get-Location) 'results'
    New-Item -ItemType Directory -Force $folder | Out-Null
    $file = Join-Path $folder ('{0}-{1}-{2:yyyyMMdd-HHmmss}.jsonl' -f $Environment, $Scenario, (Get-Date))
    $env:BENCH_OUTPUT = $file
    $env:BENCH_ENVIRONMENT = $Environment
    $env:BENCH_SCENARIO = $Scenario
    $env:BENCH_CASES = $Cases
    $env:BENCH_RUNS = "$Runs"
    $env:BENCH_SEED = "$Seed"
    if ($Policies) { $env:BENCH_POLICIES = $Policies }
    Write-Host "Results: $file" -ForegroundColor Cyan
}
$program = if ($Phase2Agent) { 'worker-agent-phase2' } else { 'worker-agent' }
Invoke-Logged (Get-Program $program) $Id
