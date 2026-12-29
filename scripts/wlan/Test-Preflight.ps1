<#
.SYNOPSIS
Checks a laptop before a WLAN test. Changes nothing.
.EXAMPLE
.\Test-Preflight.ps1 -Role Master
.\Test-Preflight.ps1 -Role Worker -MasterIp 192.168.1.10
#>
param(
    [Parameter(Mandatory)][ValidateSet('Master', 'Worker')][string]$Role,
    [ipaddress]$MasterIp
)
. (Join-Path $PSScriptRoot 'Common.ps1')
if ($Role -eq 'Worker' -and -not $MasterIp) { throw 'A worker needs -MasterIp.' }
$script:problems = 0
function Show([bool]$Ok, [string]$What, [string]$Fix) {
    if ($Ok) { Write-Host "  ok    $What" -ForegroundColor Green; return }
    $script:problems++
    Write-Host "  FAIL  $What" -ForegroundColor Red
    Write-Host "        $Fix"
}
function Note([string]$Text) { Write-Host "  note  $Text" -ForegroundColor Yellow }

Write-Host "Computer: $((Get-CimInstance Win32_Processor | Select-Object -First 1).Name.Trim()), $([Environment]::ProcessorCount) threads"

$address = Get-WifiAddress
Show ([bool]$address) 'Wi-Fi is connected' 'Connect to the router by Wi-Fi.'
if ($address) {
    Write-Host "        this laptop's Wi-Fi address: $($address.IPAddress)/$($address.PrefixLength)"
    $private = $address.IPAddress -match '^(10\.|192\.168\.|172\.(1[6-9]|2\d|3[01])\.)'
    Show $private 'the address is a private one' 'This is not a home router. Do not run the unauthenticated services here; use your own router or a phone hotspot.'
    if ($address.PrefixLength -lt 24) {
        Note "this subnet has room for $([math]::Pow(2, 32 - $address.PrefixLength) - 2) devices, like that of a campus or company. The firewall rule of the master admits all of them. Use your own router or a phone hotspot."
    }
    $category = (Get-NetConnectionProfile -InterfaceIndex $address.InterfaceIndex).NetworkCategory
    Show ($category -ne 'Public') "the network profile is $category" 'Set-Firewall.ps1 with -MakePrivate, if you trust this network.'
}

$battery = Get-CimInstance Win32_Battery -ErrorAction SilentlyContinue
if ($battery) { Show ($battery.BatteryStatus -ne 1) 'plugged in' 'Plug it in: on battery Windows slows the CPU down.' }
$runtime = Test-Path "$env:SystemRoot\System32\vcruntime140.dll"
Show $runtime 'Visual C++ runtime is installed' 'Install the "Visual C++ Redistributable" (x64) from Microsoft.'

$sums = Join-Path $PSScriptRoot 'SHA256SUMS.txt'
if (Test-Path $sums) {
    foreach ($line in Get-Content $sums | Where-Object { $_ -notmatch '^#' }) {
        $hash, $name = $line -split '\s+', 2
        $file = Join-Path $PSScriptRoot $name
        $same = (Test-Path $file) -and (Get-FileHash $file -Algorithm SHA256).Hash -eq $hash
        Show $same "$name is the build of this kit" 'Copy the whole kit folder again.'
    }
} else {
    Note 'no SHA256SUMS.txt: this is not a kit made by New-Kit.ps1, so builds may differ between laptops'
}

$rules = Get-NetFirewallRule -DisplayName "RAS*$Role*" -ErrorAction SilentlyContinue | Where-Object { $_.Enabled -eq 'True' }
Show ([bool]$rules) "a firewall rule for the role $Role exists" "Set-Firewall.ps1 -Role $Role, as Administrator."
if ($Role -eq 'Worker' -and $rules) {
    $allowed = @($rules | Get-NetFirewallAddressFilter | ForEach-Object { $_.RemoteAddress })
    Show ($allowed -contains $MasterIp.ToString()) "the rule admits the master $MasterIp" 'Run Set-Firewall.ps1 again: the master has another address now.'
}
# Windows adds these if its "allow access?" dialog is cancelled. They win over rules that allow.
$blocking = Get-NetFirewallApplicationFilter -ErrorAction SilentlyContinue |
    Where-Object { $_.Program -match '\\(controller|worker-agent)[^\\]*\.exe$' } |
    Get-NetFirewallRule | Where-Object { $_.Action -eq 'Block' -and $_.Enabled -eq 'True' }
Show (-not $blocking) 'no firewall rule blocks the programs' 'Delete the blocking rules for controller.exe and worker-agent.exe in "Windows Defender Firewall with Advanced Security".'

$warp = Get-Service -Name CloudflareWARP -ErrorAction SilentlyContinue
if ($warp -and $warp.Status -eq 'Running') {
    Note 'Cloudflare WARP is running. Disconnect it for the test; it may filter or reroute local traffic.'
}
if ($Role -eq 'Worker') {
    $route = Find-NetRoute -RemoteIPAddress $MasterIp.ToString() | Select-Object -First 1
    $direct = $address -and $route.IPAddress -eq $address.IPAddress
    Show ([bool]$direct) 'the master is reached through Wi-Fi' "Traffic to $MasterIp leaves through $($route.InterfaceAlias). Disconnect VPNs and check the address."
    $reached = Test-NetConnection $MasterIp.ToString() -Port 50060 -WarningAction SilentlyContinue
    Show $reached.TcpTestSucceeded 'the master answers on port 50060' 'Is the master running, and its firewall rule set? If so, switch off "client isolation" or "AP isolation" in the router and do not use a guest network.'
}
if ($script:problems) { Write-Host "`n$($script:problems) problem(s) to solve." -ForegroundColor Red; exit 1 }
Write-Host "`nReady." -ForegroundColor Green
