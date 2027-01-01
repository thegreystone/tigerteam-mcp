# Developing & Releasing the TigerTeam MCP Server

This guide covers code formatting, building the uber-jar, compiling GraalVM 25 native executables across Windows, Linux, and macOS, packaging `.mcpb` bundles, and signing releases with Apple Developer ID and Certum SimplySign. For user installation and onboarding, see the [README](../README.md); for system design and tool details, see [ARCHITECTURE.md](ARCHITECTURE.md) and [PROTOCOL_AND_ROLES.md](PROTOCOL_AND_ROLES.md).

## Code Style & Uber-Jar Build

**Prerequisites:** Java 25 and Maven 3.9+

Formatting uses the Eclipse JDT profile in [`config/formatter/tigerteam-mcp-formatting.xml`](../config/formatter/tigerteam-mcp-formatting.xml) (tabs, 120 columns, BSD 3-Clause header), enforced automatically during `validate` by Spotless:

```bash
mvn spotless:apply package
```

Produces `target/tigerteam-mcp-server-<version>-runner.jar`.

### Checking an Installed Codex

The tests for `--watch --codex` use a scripted stand-in for Codex. To run one of them against an installed Codex as well (macOS and Linux), name its executable. The test gives Codex an empty home directory and a stand-in model on loopback, so it costs nothing and leaves your Codex configuration alone:

```bash
TIGERTEAM_TEST_CODEX=/opt/bin/codex mvn test -Dtest=TigerTeamCodexWatchTest
```

## GraalVM 25 Native Image

**Prerequisites:** [GraalVM Community Edition for JDK 25](https://github.com/graalvm/graalvm-ce-builds/releases) (25.4+, e.g. `25.6.5.1-graalce` via SDKMAN) with `native-image`, and Maven 3.9+ (plus Visual Studio 2022 with the *Desktop development with C++* workload on Windows).

### Windows (PowerShell / CMD)

```powershell
.\scripts\build-native.cmd           # builds native .exe + runs NativeImageSanityIT
.\scripts\build-native.cmd -Sign     # also Authenticode-signs via SimplySign
```

### Linux & macOS

```bash
./scripts/build-native.sh            # builds native binary + runs NativeImageSanityIT
./scripts/build-native.sh --sign-macos   # macOS: also codesigns with $MACOS_SIGNING_IDENTITY
```

### Direct Maven Invocation

```bash
mvn -B package -Dnative -DskipTests
mvn -B test-compile failsafe:integration-test failsafe:verify -Dit.test=NativeImageSanityIT -Dnative.image.path=target/tigerteam-mcp-server-0.8.0-runner
```

## Signing the macOS Binary (CI)

Pushing a `v<version>` tag triggers [`.github/workflows/release.yml`](../.github/workflows/release.yml), which signs the macOS `aarch64` binary with Developer ID (`--timestamp --options runtime --entitlements scripts/macos-entitlements.plist`, enabling `com.apple.security.cs.disable-library-validation` so `sqlite-jdbc` can load its extracted `libsqlitejdbc.dylib` under Hardened Runtime, and `com.apple.security.cs.allow-jit` for the callback of the Touch ID or password prompt), runs `NativeImageSanityIT` against the signed binary, submits it to Apple `notarytool`, and packs the `.mcpb` bundle. Configure the same six repository secrets used in `email-mcp`, `rpg-mcp`, and `diskspace`:

| Secret | Value |
|--------|-------|
| `MACOS_CERTIFICATE` | Developer ID Application certificate + key as base64 `.p12` |
| `MACOS_CERTIFICATE_PWD` | Password of that `.p12` |
| `MACOS_SIGNING_IDENTITY` | `Developer ID Application: <name> (<team id>)` |
| `NOTARIZATION_APPLE_ID` | Apple ID used for notarization |
| `NOTARIZATION_PASSWORD` | App-specific password for that Apple ID |
| `NOTARIZATION_TEAM_ID` | 10-character Apple Team ID |

To test a release without a tag, start the same workflow by hand: `gh workflow run release.yml --ref main`. It builds the version in `pom.xml`, signs and notarizes the macOS binary with these secrets, runs `NativeImageSanityIT` on every platform, and attaches the files to the workflow run. It creates no GitHub Release.

## Signing the Windows Binary (Certum SimplySign)

Windows code signing uses a Certum certificate through **SimplySign Desktop**, which requires interactive mobile OTP approval and therefore runs locally after the GitHub Release is published (or locally against a local native build):

- Set **`$env:CERTUM_SIGN_THUMBPRINT`** in your PowerShell `$PROFILE` (the script also falls back to **`$env:DISKSPACE_SIGN_THUMBPRINT`**, which references the same certificate). Always pin by SHA-1 thumbprint rather than `signtool /a`.

```powershell
# Post-release signing: downloads Windows .exe from GitHub Release v0.8.0, signs + timestamps,
# re-packs tigerteam-mcp-server-0.8.0-windows-x86_64.mcpb, uploads both with --clobber, and
# dispatches bundle.yml to re-pack the universal .mcpb on Linux:
.\mcpb\Sign-Release.ps1 -Version 0.8.0
# (or .\scripts\sign-release.cmd -Version 0.8.0; add -NoUpload to inspect target\signed first)

# Local signing of target\tigerteam-mcp-server-*-runner.exe without touching GitHub:
.\scripts\sign-release.cmd -Local -SkipBundle
```

## MCP Bundles (`.mcpb`)

Pushing a `v<version>` tag builds and attaches per-platform bundles (`macos-aarch64.mcpb`, `windows-x86_64.mcpb`) plus `tigerteam-mcp-server-<version>-universal.mcpb` (macOS Apple Silicon and Windows x86_64 in a single `< 50 MB` bundle using `platform_overrides`; Linux users take the standalone `linux-x86_64` or `linux-aarch64` binary).

- Per-platform bundle script: [`mcpb/pack.sh`](../mcpb/pack.sh)
- Universal bundle script (run on Linux/macOS to preserve Unix executable bits): [`mcpb/pack-universal.sh`](../mcpb/pack-universal.sh)
- Manual re-pack workflow for an existing GitHub Release: [`.github/workflows/bundle.yml`](../.github/workflows/bundle.yml)
