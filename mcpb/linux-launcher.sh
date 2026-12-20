#!/bin/sh
# Linux entry point of the universal MCP Bundle. The bundle carries only the x86_64 Linux build
# to stay well under the 50 MB ceiling; on any other architecture, say so clearly.
dir="$(cd "$(dirname "$0")" && pwd)"
case "$(uname -m)" in
	x86_64 | amd64) ;;
	*)
		echo "tigerteam-mcp: the universal bundle has no Linux build for $(uname -m); download tigerteam-mcp-server-__VERSION__-linux-aarch64 from https://github.com/thegreystone/tigerteam-mcp/releases and point your MCP client at it" >&2
		exit 1
		;;
esac
exec "$dir/tigerteam-mcp-server-__VERSION__-linux-x86_64" "$@"
