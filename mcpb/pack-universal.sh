#!/usr/bin/env bash
# Pack the universal MCP Bundle: the macOS, Windows, and Linux x86_64 native binaries in one .mcpb,
# with platform_overrides choosing the right one at launch.
#
#   mcpb/pack-universal.sh <version> <binaries-dir> <output.mcpb>
#
# Run on Linux or macOS so Unix executable bits survive inside the zip.
set -euo pipefail

if [ $# -ne 3 ]; then
	echo "usage: $0 <version> <binaries-dir> <output.mcpb>" >&2
	exit 2
fi
VERSION="$1"; SRC="$2"; OUTPUT="$3"
HERE="$(cd "$(dirname "$0")" && pwd)"
STAGE="$(mktemp -d)"
trap 'rm -rf "$STAGE"' EXIT

mkdir -p "$STAGE/server"
cp "$HERE/../docs/assets/tigerteam-mcp-icon.png" "$STAGE/icon.png"
cp "$HERE/../LICENSE" "$STAGE/LICENSE"
for suffix in linux-x86_64 macos-aarch64 windows-x86_64.exe; do
	name="tigerteam-mcp-server-${VERSION}-${suffix}"
	if [ ! -f "$SRC/$name" ]; then
		echo "missing binary: $SRC/$name" >&2
		exit 1
	fi
	cp "$SRC/$name" "$STAGE/server/$name"
	chmod +x "$STAGE/server/$name"
done
sed -e "s/__VERSION__/${VERSION}/g" "$HERE/linux-launcher.sh" > "$STAGE/server/tigerteam-mcp-server-${VERSION}-linux"
chmod +x "$STAGE/server/tigerteam-mcp-server-${VERSION}-linux"
sed -e "s/__VERSION__/${VERSION}/g" "$HERE/manifest-universal.json" > "$STAGE/manifest.json"

npx -y @anthropic-ai/mcpb validate "$STAGE/manifest.json"
npx -y @anthropic-ai/mcpb pack "$STAGE" "$OUTPUT"

LIMIT=50000000
SIZE="$(wc -c < "$OUTPUT")"
if [ "$SIZE" -gt "$LIMIT" ]; then
	echo "universal bundle is $SIZE bytes, over the $LIMIT byte limit" >&2
	exit 1
fi
echo "packed $OUTPUT (universal, $SIZE bytes)"
