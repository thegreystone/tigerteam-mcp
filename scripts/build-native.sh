#!/usr/bin/env bash
# Native Linux / macOS build driver for TigerTeam MCP Server:
#   1. Resolves GraalVM 25 via GRAALVM_HOME or JAVA_HOME.
#   2. Builds target/tigerteam-mcp-server-<version>-runner via `mvn -B -Dnative -DskipTests package`.
#   3. Optionally signs on macOS when --sign-macos is passed (requires MACOS_SIGNING_IDENTITY).
#   4. Runs NativeImageSanityIT against the compiled native binary (unless --skip-verify is passed).
#
# Usage:
#   ./scripts/build-native.sh [--clean] [--skip-verify] [--sign-macos]
set -euo pipefail

CLEAN=false
SKIP_VERIFY=false
SIGN_MACOS=false

for arg in "$@"; do
	case "$arg" in
		--clean) CLEAN=true ;;
		--skip-verify) SKIP_VERIFY=true ;;
		--sign-macos) SIGN_MACOS=true ;;
		*)
			echo "unknown option: $arg (expected --clean, --skip-verify, or --sign-macos)" >&2
			exit 2
			;;
	esac
done

ROOT="$(cd "$(dirname "$0")/.." && pwd)"
cd "$ROOT"

if [ -n "${GRAALVM_HOME:-}" ] && [ -x "$GRAALVM_HOME/bin/native-image" ]; then
	export JAVA_HOME="$GRAALVM_HOME"
	export PATH="$GRAALVM_HOME/bin:$PATH"
fi

if ! command -v native-image >/dev/null 2>&1; then
	echo "native-image not found on PATH (set GRAALVM_HOME to a GraalVM 25 installation)" >&2
	exit 1
fi

VERSION="$(mvn -B help:evaluate -Dexpression=project.version -q -DforceStdout)"
echo "=== Building tigerteam-mcp-server ($VERSION) native executable ==="
if [ "$CLEAN" = true ]; then
	mvn -B -Dnative -DskipTests clean package
else
	mvn -B -Dnative -DskipTests package
fi

RUNNER="target/tigerteam-mcp-server-${VERSION}-runner"
if [ ! -f "$RUNNER" ]; then
	echo "expected native binary not found at $RUNNER" >&2
	exit 1
fi

if [ "$SIGN_MACOS" = true ]; then
	if [ "$(uname -s)" != "Darwin" ]; then
		echo "--sign-macos is only valid on macOS" >&2
		exit 1
	fi
	if [ -z "${MACOS_SIGNING_IDENTITY:-}" ]; then
		echo "MACOS_SIGNING_IDENTITY must be set (e.g. 'Developer ID Application: ...')" >&2
		exit 1
	fi
	codesign --force --timestamp --options runtime \
		--entitlements "$ROOT/scripts/macos-entitlements.plist" \
		--sign "$MACOS_SIGNING_IDENTITY" "$RUNNER"
	codesign --verify --strict --verbose=2 "$RUNNER"
fi

if [ "$SKIP_VERIFY" = false ]; then
	echo "=== Verifying native executable via NativeImageSanityIT ==="
	mvn -B test-compile failsafe:integration-test failsafe:verify -Dit.test=NativeImageSanityIT -Dnative.image.path="$RUNNER"
fi

OS_RAW="$(uname -s)"
ARCH_RAW="$(uname -m)"
case "$OS_RAW" in
	Linux*) OS_TAG="linux" ;;
	Darwin*) OS_TAG="macos" ;;
	*) OS_TAG="$(echo "$OS_RAW" | tr '[:upper:]' '[:lower:]')" ;;
esac
case "$ARCH_RAW" in
	x86_64 | amd64) ARCH_TAG="x86_64" ;;
	aarch64 | arm64) ARCH_TAG="aarch64" ;;
	*) ARCH_TAG="$ARCH_RAW" ;;
esac

OUT="target/tigerteam-mcp-server-${VERSION}-${OS_TAG}-${ARCH_TAG}"
cp "$RUNNER" "$OUT"
chmod +x "$OUT"
echo "Native binary ready: $OUT"
