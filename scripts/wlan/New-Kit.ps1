<#
.SYNOPSIS
Builds the release programs once and collects them with these scripts in one
folder. Copy that folder to every laptop, so that all of them run the same build.
.PARAMETER WithPhase2Agent
Also build the worker of Phase 2, which reports no telemetry age. One of the tests
checks that the master refuses to schedule it.
#>
param([switch]$WithPhase2Agent)
$ErrorActionPreference = 'Stop'
$root = (Resolve-Path (Join-Path $PSScriptRoot '..\..')).Path
$kit = Join-Path $root 'target\wlan-kit'

Push-Location $root
try {
    cargo build --release --locked --workspace --bins
    if ($LASTEXITCODE) { throw 'The build failed.' }
    New-Item -ItemType Directory -Force $kit | Out-Null
    Copy-Item target\release\controller.exe, target\release\worker-agent.exe $kit
    Copy-Item (Join-Path $PSScriptRoot '*.ps1') $kit

    if ($WithPhase2Agent) {
        $old = Join-Path $root 'target\phase2'
        New-Item -ItemType Directory -Force "$old\src" | Out-Null
        git archive --format=tar -o "$old\src.tar" phase-2-distributed-offloading
        if ($LASTEXITCODE) { throw 'The branch phase-2-distributed-offloading is missing.' }
        # By its full path: the tar of Git takes "C:" for the name of a computer.
        & "$env:SystemRoot\System32\tar.exe" -xf "$old\src.tar" -C "$old\src"
        if ($LASTEXITCODE) { throw 'The Phase 2 sources could not be unpacked.' }
        cargo build --release --locked --manifest-path "$old\src\Cargo.toml" -p worker-agent --target-dir "$old\build"
        if ($LASTEXITCODE) { throw 'The build of the Phase 2 worker failed.' }
        Copy-Item "$old\build\release\worker-agent.exe" (Join-Path $kit 'worker-agent-phase2.exe')
    }

    $changed = if (git status --porcelain) { ' with uncommitted changes' } else { '' }
    $lines = @("# commit $(git rev-parse HEAD)$changed")
    $lines += Get-ChildItem $kit -Filter *.exe | ForEach-Object {
        '{0}  {1}' -f (Get-FileHash $_.FullName -Algorithm SHA256).Hash.ToLower(), $_.Name
    }
    Set-Content -Encoding ascii (Join-Path $kit 'SHA256SUMS.txt') $lines
    $lines
    Write-Host "`nCopy this folder to every laptop: $kit" -ForegroundColor Green
} finally {
    Pop-Location
}
