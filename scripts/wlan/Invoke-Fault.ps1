<#
.SYNOPSIS
Disturbs a worker on this laptop, found by its port.
.EXAMPLE
.\Invoke-Fault.ps1 -Port 50051 -Action Pause -Seconds 8
Stops the process and lets it continue: it misses heartbeats and answers too late.
.EXAMPLE
.\Invoke-Fault.ps1 -Port 50051 -Action Load -Seconds 60
Keeps every CPU thread busy.
.EXAMPLE
.\Invoke-Fault.ps1 -Port 50051 -Action Kill
.PARAMETER EveryPart
With Pause: wait for the next part of a job to be running, pause, and repeat until
stopped with Ctrl+C. For the straggler benchmark.
#>
param(
    [Parameter(Mandatory)][ValidateRange(50051, 50054)][int]$Port,
    [Parameter(Mandatory)][ValidateSet('Pause', 'Load', 'Kill')][string]$Action,
    [ValidateRange(1, 600)][int]$Seconds = 8,
    [switch]$EveryPart
)
$ErrorActionPreference = 'Stop'
function Get-Worker {
    $listener = Get-NetTCPConnection -LocalPort $Port -State Listen -ErrorAction SilentlyContinue | Select-Object -First 1
    if (-not $listener) { throw "No worker listens on port $Port." }
    $process = Get-Process -Id $listener.OwningProcess
    if ($process.ProcessName -notlike 'worker-agent*') { throw "Port $Port belongs to $($process.ProcessName), not to a worker." }
    $process
}
function Say([string]$Text) { Write-Host ('{0:HH\:mm\:ss.fff} {1}' -f (Get-Date), $Text) }

Add-Type -Namespace Ras -Name Native -MemberDefinition @'
[System.Runtime.InteropServices.DllImport("ntdll.dll")] public static extern int NtSuspendProcess(System.IntPtr handle);
[System.Runtime.InteropServices.DllImport("ntdll.dll")] public static extern int NtResumeProcess(System.IntPtr handle);
'@
function Suspend-Worker($Process) {
    if ([Ras.Native]::NtSuspendProcess($Process.Handle) -ne 0) { throw 'The process could not be paused.' }
    try { Say "paused $($Process.Id) for $Seconds s"; Start-Sleep -Seconds $Seconds }
    finally { [void][Ras.Native]::NtResumeProcess($Process.Handle); Say 'resumed' }
}

$worker = Get-Worker
switch ($Action) {
    'Kill' { Stop-Process -Id $worker.Id -Force; Say "killed $($worker.Id)" }
    'Load' {
        Say "loading $([Environment]::ProcessorCount) threads for $Seconds s"
        $jobs = 1..[Environment]::ProcessorCount | ForEach-Object {
            Start-Job { param($s) $end = (Get-Date).AddSeconds($s); while ((Get-Date) -lt $end) { $x = 0; foreach ($i in 1..100000) { $x += $i } } } -ArgumentList $Seconds
        }
        try { $jobs | Wait-Job | Out-Null } finally { $jobs | Remove-Job -Force; Say 'load ended' }
    }
    'Pause' {
        if (-not $EveryPart) { Suspend-Worker $worker; break }
        Say 'waiting for parts; stop with Ctrl+C'
        while ($true) {
            # A part keeps one thread busy.
            $before = $worker.TotalProcessorTime; Start-Sleep -Milliseconds 500
            $worker.Refresh(); if ($worker.HasExited) { throw 'The worker has ended.' }
            if (($worker.TotalProcessorTime - $before).TotalMilliseconds -lt 350) { continue }
            Suspend-Worker $worker
            # Let this part finish before looking for the next one.
            do {
                $before = $worker.TotalProcessorTime; Start-Sleep -Milliseconds 500; $worker.Refresh()
            } while (-not $worker.HasExited -and ($worker.TotalProcessorTime - $before).TotalMilliseconds -ge 350)
        }
    }
}
