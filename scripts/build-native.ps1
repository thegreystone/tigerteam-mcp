# Native Windows build driver for TigerTeam MCP Server:
#   1. Auto-discovers Visual Studio C++ tools (via vswhere, with VS 2022 path fallbacks) and loads vcvars64.bat.
#   2. Auto-discovers GraalVM for JDK 25 (via -GraalHome, C:\Java\JDKs\graalvm-jdk-25*, or GRAALVM_HOME).
#   3. Runs `mvn -B -Dnative -DskipTests package` (adding `clean` when -Clean is set).
#   4. Runs NativeImageSanityIT against the compiled .exe unless -SkipVerify is set.
#   5. Copies target\tigerteam-mcp-server-<ver>-runner.exe to target\tigerteam-mcp-server-<ver>-windows-x86_64.exe.
#   6. Optionally Authenticode-signs the binary via Certum SimplySign (-Sign, using $env:CERTUM_SIGN_THUMBPRINT).
#
# Usage:
#   .\scripts\build-native.cmd
#   .\scripts\build-native.cmd -Sign
#   .\scripts\build-native.ps1 -Clean -Sign

[CmdletBinding()]
param(
    [switch] $Clean,
    [switch] $SkipVerify,
    [switch] $Sign,
    [string] $GraalHome
)

# Maven and native-image both write progress to stderr; check $LASTEXITCODE explicitly after external commands.
$ErrorActionPreference = 'Continue'
Set-Location (Join-Path $PSScriptRoot '..')

# ── 1. Locate Visual Studio C++ environment ──────────────────────────────────
$vswhere = "${env:ProgramFiles(x86)}\Microsoft Visual Studio\Installer\vswhere.exe"
$vcvars = $null
if (Test-Path $vswhere) {
    $vsInstall = & $vswhere -latest -products * -requires Microsoft.VisualStudio.Component.VC.Tools.x86.x64 -property installationPath | Select-Object -First 1
    if ($vsInstall) {
        $candidate = Join-Path $vsInstall 'VC\Auxiliary\Build\vcvars64.bat'
        if (Test-Path $candidate) { $vcvars = $candidate }
    }
}
if (-not $vcvars) {
    $vcvarsCandidates = @(
        'C:\Program Files\Microsoft Visual Studio\2022\Community\VC\Auxiliary\Build\vcvars64.bat',
        'C:\Program Files\Microsoft Visual Studio\2022\Professional\VC\Auxiliary\Build\vcvars64.bat',
        'C:\Program Files\Microsoft Visual Studio\2022\Enterprise\VC\Auxiliary\Build\vcvars64.bat',
        'C:\Program Files (x86)\Microsoft Visual Studio\2022\BuildTools\VC\Auxiliary\Build\vcvars64.bat'
    )
    $vcvars = $vcvarsCandidates | Where-Object { Test-Path $_ } | Select-Object -First 1
}
if (-not $vcvars) {
    Write-Host "Could not locate vcvars64.bat via vswhere.exe or standard Visual Studio 2022 locations." -ForegroundColor Red
    Write-Host "Install Visual Studio (2022 or newer) with the 'Desktop development with C++' workload." -ForegroundColor Yellow
    exit 1
}

# ── 2. Locate GraalVM 25 ─────────────────────────────────────────────────────
$graalPath = $null
if ($GraalHome) {
    if (-not (Test-Path (Join-Path $GraalHome 'bin\native-image.cmd'))) {
        Write-Host "native-image.cmd not found under -GraalHome '$GraalHome'." -ForegroundColor Red
        exit 1
    }
    $graalPath = $GraalHome
}
if (-not $graalPath -and (Test-Path 'C:\Java\JDKs')) {
    $graal = Get-ChildItem 'C:\Java\JDKs' -Directory -Filter 'graalvm-jdk-25*' -ErrorAction SilentlyContinue |
        Sort-Object Name -Descending |
        Select-Object -First 1
    if ($graal) { $graalPath = $graal.FullName }
}
if (-not $graalPath -and $env:GRAALVM_HOME -and (Test-Path (Join-Path $env:GRAALVM_HOME 'bin\native-image.cmd'))) {
    $graalPath = $env:GRAALVM_HOME
}
if (-not $graalPath) {
    Write-Host "No GraalVM 25 install found (checked -GraalHome, C:\Java\JDKs\graalvm-jdk-25*, and `$env:GRAALVM_HOME)." -ForegroundColor Red
    Write-Host "Install GraalVM for JDK 25 and extract under C:\Java\JDKs\ or set GRAALVM_HOME." -ForegroundColor Yellow
    exit 1
}
Write-Host "Found GraalVM at $graalPath"

Write-Host "Loading Visual Studio x64 build environment ($vcvars)..."
$lines = & cmd /d /c "`"$vcvars`" >nul && set"
foreach ($line in $lines) {
    if ($line -match '^([^=]+)=(.*)$') {
        Set-Item -Path "env:$($Matches[1])" -Value $Matches[2]
    }
}

$env:JAVA_HOME    = $graalPath
$env:GRAALVM_HOME = $graalPath
$env:PATH         = "$graalPath\bin;$env:PATH"

& "$graalPath\bin\java.exe" -version
& "$graalPath\bin\native-image.cmd" --version

# ── 3. Build GraalVM Native Image ────────────────────────────────────────────
[xml]$pom = Get-Content 'pom.xml'
$version = $pom.project.version

Write-Host "=== Building tigerteam-mcp-server ($version) native executable ==="
if ($Clean) {
    & mvn -B -Dnative -DskipTests clean package
} else {
    & mvn -B -Dnative -DskipTests package
}
if ($LASTEXITCODE -ne 0) {
    Write-Host "Maven native build failed (exit $LASTEXITCODE)" -ForegroundColor Red
    exit $LASTEXITCODE
}

$runnerExe = "target\tigerteam-mcp-server-$version-runner.exe"
if (-not (Test-Path $runnerExe)) {
    Write-Host "Expected native executable not found at $runnerExe." -ForegroundColor Red
    exit 1
}

# ── 4. Run Failsafe Native Sanity Integration Test ───────────────────────────
if (-not $SkipVerify) {
    Write-Host "=== Verifying native executable via NativeImageSanityIT ==="
    & mvn -B test-compile failsafe:integration-test failsafe:verify -Dit.test=NativeImageSanityIT "-Dnative.image.path=$runnerExe"
    if ($LASTEXITCODE -ne 0) {
        Write-Host "Native binary sanity verification failed (exit $LASTEXITCODE)" -ForegroundColor Red
        exit $LASTEXITCODE
    }
}

$releaseNamedExe = "target\tigerteam-mcp-server-$version-windows-x86_64.exe"
Copy-Item -Force $runnerExe $releaseNamedExe
Write-Host "Native binary ready: $releaseNamedExe" -ForegroundColor Green

# ── 5. Optional Certum SimplySign Authenticode Signing ───────────────────────
if ($Sign) {
    & (Join-Path $PSScriptRoot '..\mcpb\Sign-Release.ps1') -Local -SkipBundle
    if ($LASTEXITCODE -ne 0) { exit $LASTEXITCODE }
}
