<#
.SYNOPSIS
Judges the smoke test from the saved logs of the master and of the job's owner.
.EXAMPLE
.\Test-Smoke.ps1 -MasterLog .\logs\master-....txt -OriginLog .\logs\origin-....txt -RemoteId laptop-b
#>
param(
    [Parameter(Mandatory)][string]$MasterLog,
    [Parameter(Mandatory)][string]$OriginLog,
    [Parameter(Mandatory)][string]$RemoteId
)
$ErrorActionPreference = 'Stop'
$master = Get-Content $MasterLog
$origin = Get-Content $OriginLog
$script:failed = 0
function Show([bool]$Ok, [string]$What) {
    if ($Ok) { Write-Host "  PASS  $What" -ForegroundColor Green } else { $script:failed++; Write-Host "  FAIL  $What" -ForegroundColor Red }
}
$id = [regex]::Escape($RemoteId)
# The registry summary: "  laptop-b  LIVE  grpc=http://192.168.1.21:50051 ... last_heartbeat=2s ago"
$status = @($master | Select-String "\s$id\s+(\S+)\s+grpc=http://([\d.]+):\d+.*last_heartbeat=(\d+)s ago")
$live = @($status | Where-Object { $_.Matches[0].Groups[1].Value -eq 'LIVE' })
Show ($live.Count -ge 2) "$RemoteId registered and stayed LIVE ($($live.Count) summaries, one every 30 s; at least 2 needed)"
$ages = @($live | ForEach-Object { [int]$_.Matches[0].Groups[3].Value })
Show ($ages.Count -gt 0 -and ($ages | Measure-Object -Maximum).Maximum -lt 15) "heartbeats arrived within the lease of 15 s (ages: $($ages -join ', ') s)"

$addresses = @($status | ForEach-Object { $_.Matches[0].Groups[2].Value } | Select-Object -Unique)
$own = @($master | Select-String "\s(\S+)\s+\S+\s+grpc=http://([\d.]+):" | Where-Object { $_.Matches[0].Groups[1].Value -eq 'origin' } |
    ForEach-Object { $_.Matches[0].Groups[2].Value } | Select-Object -Unique)
$separate = $addresses.Count -gt 0 -and $addresses -notcontains '127.0.0.1' -and -not ($addresses | Where-Object { $own -contains $_ })
Show ([bool]$separate) "$RemoteId is another computer than the origin ($($addresses -join ', ') and $($own -join ', '))"

Show ([bool]($origin | Select-String "executed by $id in \d+ ms")) "$RemoteId computed at least one part"
Show ([bool]($origin | Select-String 'COMPLETED in .*, confirmed by master')) 'the job completed and the master confirmed it'
Show ([bool]($origin | Select-String 'comparison: RESULT IDENTICAL')) 'the assembled result equals a local run'
Show (-not ($master | Select-String 'panicked') -and -not ($origin | Select-String 'panicked')) 'no program crashed'
if ($script:failed) { Write-Host "`nSMOKE TEST FAILED" -ForegroundColor Red; exit 1 }
Write-Host "`nSMOKE TEST PASSED" -ForegroundColor Green
