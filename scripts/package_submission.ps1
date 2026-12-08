[CmdletBinding()]
param(
    [Parameter(Mandatory = $true)]
    [string]$FullName,

    [string]$OutDir = "."
)

Set-StrictMode -Version Latest
$ErrorActionPreference = "Stop"

$cleanName = ($FullName.Trim() -replace '[^A-Za-z0-9_-]+', '')
if ([string]::IsNullOrWhiteSpace($cleanName)) {
    Write-Error "FullName must contain alphanumeric characters (e.g., JoeDane)."
    exit 1
}

$dirty = & git status --porcelain
if ($dirty) {
    Write-Error "Working tree is not clean. Commit or stash changes before packaging."
    exit 1
}

if (-not (Test-Path -LiteralPath $OutDir)) {
    $null = New-Item -ItemType Directory -Path $OutDir -Force
}

$archivePath = Join-Path (Resolve-Path -LiteralPath $OutDir).Path "${cleanName}_P2.zip"
& git archive --format=zip --output=$archivePath HEAD
if ($LASTEXITCODE -ne 0) {
    Write-Error "git archive failed with exit code $LASTEXITCODE"
    exit $LASTEXITCODE
}

$sizeKb = [Math]::Round((Get-Item -LiteralPath $archivePath).Length / 1KB, 1)
Write-Host "Created clean submission archive: $archivePath ($sizeKb KB)" -ForegroundColor Green
