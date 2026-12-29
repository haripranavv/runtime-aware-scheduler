# Shared by the other scripts in this folder.
$ErrorActionPreference = 'Stop'

# The kit made by New-Kit.ps1 holds the programs beside the scripts.
function Get-Program([string]$Name) {
    $path = Join-Path $PSScriptRoot "$Name.exe"
    if (-not (Test-Path $path)) {
        $path = Join-Path $PSScriptRoot "..\..\target\release\$Name.exe"
    }
    if (-not (Test-Path $path)) { throw "$Name.exe not found. Run New-Kit.ps1 and use the kit folder." }
    (Resolve-Path $path).Path
}

# Run a program, showing its output and saving it with a time on each line.
function Invoke-Logged([string]$Program, [string]$LogName) {
    $folder = Join-Path (Get-Location) 'logs'
    New-Item -ItemType Directory -Force $folder | Out-Null
    $log = Join-Path $folder ('{0}-{1:yyyyMMdd-HHmmss}.txt' -f $LogName, (Get-Date))
    $writer = New-Object System.IO.StreamWriter($log, $false, (New-Object System.Text.UTF8Encoding($false)))
    $writer.AutoFlush = $true
    $hash = (Get-FileHash $Program -Algorithm SHA256).Hash.ToLower()
    Write-Host "Logging to $log" -ForegroundColor Cyan
    try {
        $writer.WriteLine("# program sha256 $hash")
        # cmd merges the two streams; PowerShell 5.1 would turn stderr into errors.
        cmd /c "`"$Program`" 2>&1" | ForEach-Object {
            $line = '{0:HH\:mm\:ss.fff} {1}' -f (Get-Date), $_
            Write-Host $line
            $writer.WriteLine($line)
        }
    } finally {
        $writer.Dispose()
    }
}

function Get-WifiAddress {
    $wifi = Get-NetAdapter -Physical | Where-Object { $_.Status -eq 'Up' -and $_.PhysicalMediaType -match '802\.11' }
    if (-not $wifi) { return $null }
    Get-NetIPAddress -AddressFamily IPv4 -InterfaceIndex @($wifi)[0].ifIndex -ErrorAction SilentlyContinue |
        Select-Object -First 1
}
