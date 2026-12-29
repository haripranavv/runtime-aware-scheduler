<#
.SYNOPSIS
Opens the ports one role needs, for the local subnet or the master only. Run as
Administrator.
.EXAMPLE
.\Set-Firewall.ps1 -Role Master -MakePrivate
.\Set-Firewall.ps1 -Role Worker -MasterIp 192.168.1.10 -MakePrivate
.\Set-Firewall.ps1 -Remove
.PARAMETER MakePrivate
Also set the current Wi-Fi network to the profile "Private", without which the
rules have no effect. Only for a network you trust.
#>
param(
    [ValidateSet('Master', 'Worker')][string]$Role,
    [ipaddress]$MasterIp,
    [switch]$MakePrivate,
    [switch]$Remove
)
. (Join-Path $PSScriptRoot 'Common.ps1')
$principal = New-Object Security.Principal.WindowsPrincipal([Security.Principal.WindowsIdentity]::GetCurrent())
if (-not $principal.IsInRole([Security.Principal.WindowsBuiltInRole]::Administrator)) {
    throw 'Run this in a PowerShell window opened as Administrator.'
}
$names = @{ Master = 'RAS kit master control plane'; Worker = 'RAS kit worker gRPC (master only)' }

if ($Remove) {
    foreach ($name in $names.Values) {
        Get-NetFirewallRule -DisplayName $name -ErrorAction SilentlyContinue | Remove-NetFirewallRule
    }
    Write-Host 'The rules of this kit are removed. The network profile was not changed.'
    return
}
if (-not $Role) { throw 'State -Role Master or -Role Worker, or -Remove.' }
if ($Role -eq 'Worker' -and -not $MasterIp) { throw 'A worker needs -MasterIp: only the master may connect to it.' }

if ($MakePrivate) {
    $address = Get-WifiAddress
    if (-not $address) { throw 'No connected Wi-Fi adapter found.' }
    Set-NetConnectionProfile -InterfaceIndex $address.InterfaceIndex -NetworkCategory Private
}
Get-NetFirewallRule -DisplayName $names[$Role] -ErrorAction SilentlyContinue | Remove-NetFirewallRule
$rule = @{
    DisplayName = $names[$Role]; Direction = 'Inbound'; Protocol = 'TCP'; Profile = 'Private'; Action = 'Allow'
}
if ($Role -eq 'Master') {
    New-NetFirewallRule @rule -LocalPort 50060 -RemoteAddress LocalSubnet | Out-Null
} else {
    New-NetFirewallRule @rule -LocalPort '50051-50054' -RemoteAddress $MasterIp.ToString() | Out-Null
}
Get-NetFirewallRule -DisplayName $names[$Role] | Select-Object DisplayName, Enabled, Profile, Action
