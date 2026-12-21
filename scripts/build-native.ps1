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
function Test-GraalVersion254([string] $HomeDir) {
    $niCmd = Join-Path $HomeDir 'bin\native-image.cmd'
    if (-not (Test-Path $niCmd)) { return $false }
    $out = & $niCmd --version 2>&1
    if ($LASTEXITCODE -ne 0) { return $false }
    $re = ($out | Where-Object { $_ -match 'Runtime Environment' } | Select-Object -First 1)
    if (-not $re) { $re = ($out | Select-Object -First 1) }
    $prefix = ($re -replace '\(build.*$', '')
    if ($prefix -match '^[^0-9]*([0-9]+)\.([0-9]+)') {
        $maj = [int]$Matches[1]
        $min = [int]$Matches[2]
        return (($maj -gt 25) -or (($maj -eq 25) -and ($min -ge 4)))
    }
    return $false
}

$graalPath = $null
if ($GraalHome) {
    if (-not (Test-Path (Join-Path $GraalHome 'bin\native-image.cmd'))) {
        Write-Host "native-image.cmd not found under -GraalHome '$GraalHome'." -ForegroundColor Red
        exit 1
    }
    $graalPath = $GraalHome
}
if (-not $graalPath -and $env:GRAALVM_HOME -and (Test-Path (Join-Path $env:GRAALVM_HOME 'bin\native-image.cmd'))) {
    $graalPath = $env:GRAALVM_HOME
}
if (-not $graalPath -and $env:JAVA_HOME -and (Test-Path (Join-Path $env:JAVA_HOME 'bin\native-image.cmd'))) {
    $graalPath = $env:JAVA_HOME
}
if (-not $graalPath -and (Test-Path 'C:\Java\JDKs')) {
    $candidates = @(Get-ChildItem 'C:\Java\JDKs' -Directory -Filter 'graal*25*' -ErrorAction SilentlyContinue |
        Sort-Object Name -Descending)
    $preferred = $candidates | Where-Object { Test-GraalVersion254 $_.FullName } | Select-Object -First 1
    if ($preferred) {
        $graalPath = $preferred.FullName
    } elseif ($candidates.Count -gt 0) {
        $graalPath = $candidates[0].FullName
    }
}
if (-not $graalPath) {
    Write-Host "No GraalVM 25.4+ install found (checked -GraalHome, C:\Java\JDKs\graal*25*, `$env:GRAALVM_HOME, and `$env:JAVA_HOME)." -ForegroundColor Red
    Write-Host "Install GraalVM Community Edition for JDK 25 (25.4+, e.g. 25.6.5.1) under C:\Java\JDKs\ or set GRAALVM_HOME; see docs\DEVELOPMENT.md." -ForegroundColor Yellow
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
$niOut = & "$graalPath\bin\native-image.cmd" --version 2>&1
$niExit = $LASTEXITCODE
$niOut | ForEach-Object { Write-Host $_ }
if ($niExit -ne 0) {
    Write-Host "native-image.cmd --version failed (exit $niExit) under '$graalPath'." -ForegroundColor Red
    exit $niExit
}
$reLine = ($niOut | Where-Object { $_ -match 'Runtime Environment' } | Select-Object -First 1)
if (-not $reLine) { $reLine = ($niOut | Select-Object -First 1) }
$rePrefix = ($reLine -replace '\(build.*$', '')
if ($rePrefix -match '^[^0-9]*([0-9]+)\.([0-9]+)') {
    $niMajor = [int]$Matches[1]
    $niMinor = [int]$Matches[2]
    if (($niMajor -lt 25) -or (($niMajor -eq 25) -and ($niMinor -lt 4))) {
        Write-Host "Unsupported GraalVM version ($niMajor.$niMinor): Quarkus 4.0.2.1 requires GraalVM CE for JDK 25.4+ (e.g. 25.6.5.1); see docs\DEVELOPMENT.md." -ForegroundColor Red
        exit 1
    }
} else {
    Write-Host "Could not parse GraalVM version from 'native-image.cmd --version' output under '$graalPath'; expected GraalVM CE 25.4+ (see docs\DEVELOPMENT.md)." -ForegroundColor Red
    exit 1
}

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
