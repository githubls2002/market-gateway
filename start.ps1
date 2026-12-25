[CmdletBinding()]
param(
    [ValidateRange(1, 65535)][int] $Port = 8767,
    [switch] $Offline,
    [switch] $InstallSdk,
    [string] $ImportCache
)

$ErrorActionPreference = 'Stop'
$project = $PSScriptRoot
if ($ImportCache) {
    $ImportCache = (Resolve-Path -LiteralPath $ImportCache -ErrorAction Stop).Path
}
$oldPath = $env:Path
Push-Location -LiteralPath $project
try {
    $cargoBin = Join-Path $env:USERPROFILE '.cargo\bin'
    if (Test-Path -LiteralPath $cargoBin) {
        $env:Path = $cargoBin + [IO.Path]::PathSeparator + $env:Path
    }
    if ($InstallSdk) {
        $python = Join-Path $project '.venv\Scripts\python.exe'
        if (-not (Test-Path -LiteralPath $python)) {
            & uv venv --python 3.12 .venv
            if ($LASTEXITCODE -ne 0) { throw 'Failed to create the isolated SDK environment.' }
        }
        & uv pip install --python $python --link-mode copy -r 'sdk\requirements.txt'
        if ($LASTEXITCODE -ne 0) { throw 'Failed to install SDK bindings.' }
    }
    & cargo build --release --locked --quiet
    if ($LASTEXITCODE -ne 0) { throw 'Rust build failed.' }
    $gateway = Join-Path $project 'target\release\market-gateway.exe'
    if ($ImportCache) {
        & $gateway --import-cache $ImportCache
        if ($LASTEXITCODE -ne 0) { throw 'Could not import the market cache.' }
    }
    $gatewayArgs = @()
    if ($PSBoundParameters.ContainsKey('Port')) { $gatewayArgs += @('--port', $Port) }
    if ($Offline) { $gatewayArgs += '--offline' }
    & $gateway @gatewayArgs
    if ($LASTEXITCODE -ne 0) { throw "Rust gateway exited with code $LASTEXITCODE." }
} finally {
    Pop-Location
    $env:Path = $oldPath
}
