# TigerTeam MCP for Codex

This plugin supplies the TigerTeam MCP server, a `setup` workflow, the `tigerteam` collaboration skill, and
marketplace artwork. It launches a local native executable through a dependency-free Node.js script; Node.js 18
or newer must be available to the Codex process. No npm package or Java runtime is required.

Add the [AI Plugins marketplace](https://github.com/thegreystone/ai-plugins) to your Codex plugin sources
(`codex plugin marketplace add thegreystone/ai-plugins`), then run `codex plugin add tigerteam-mcp@hirt-ai-plugins`
(or open the Plugins Directory, select **Marcus Hirt's AI Plugins**, and install **TigerTeam MCP**). Its Codex entry
selects this `plugin-codex/` directory. Claude Code uses the separate [`plugin/`](../plugin/) package. Keep a single
active registration if you previously added TigerTeam manually with `codex mcp add`.

Run the plugin's **setup** skill once to prefetch and verify the native executable so the first session does not
hit the MCP startup timeout. Start a new chat and ask *"Check TigerTeam cluster status"* or *"Join `#my-project`
on TigerTeam"*.

## Configuration

Nothing is required for same-machine collaboration. By default, channel state lives in `~/.tigerteam-mcp`
(`%USERPROFILE%\.tigerteam-mcp` on Windows) so Codex, Claude Code, Antigravity (`agy`), and Claude Desktop on
the same computer discover each other automatically.

Optional overrides can be saved outside the plugin directory (preserved across plugin updates):

```text
node "<plugin-root>/scripts/tigerteam-mcp.mjs" --configure --data-dir "/path/to/data"
node "<plugin-root>/scripts/tigerteam-mcp.mjs" --configure --hub-url "https://192.168.1.10:18089"
node "<plugin-root>/scripts/tigerteam-mcp.mjs" --configure --binary "/path/to/tigerteam-mcp-server"
node "<plugin-root>/scripts/tigerteam-mcp.mjs" --install
node "<plugin-root>/scripts/tigerteam-mcp.mjs" --install --force
node "<plugin-root>/scripts/tigerteam-mcp.mjs" --show-config
```

| Option | Environment | Meaning |
|--------|-------------|---------|
| `--data-dir` | `TIGERTEAM_DATA_DIR` | Data directory (`~/` expanded; defaults to `~/.tigerteam-mcp`) |
| `--hub-url` | `TIGERTEAM_HUB_URL` | Explicit Hub `https://host:18089` URL when multicast mDNS is blocked |
| `--binary` | `TIGERTEAM_MCP_BINARY` | Absolute path to an existing native executable; skips download |
| `authToken` in `config.json` | `TIGERTEAM_AUTH_TOKEN` | Shared LAN secret enabling mDNS + TLS 1.3 cross-machine clustering |

Never pass `TIGERTEAM_AUTH_TOKEN` on the command line or paste it into chat; set it in your environment or add
`"authToken"` directly in the `0600` `config.json` file reported by `--show-config`. `--show-config` reports only
`"authTokenConfigured": true/false` and never prints the token.

Default launcher locations:

| Platform | Configuration file | Binary cache |
|----------|--------------------|--------------|
| Windows | `%LOCALAPPDATA%\tigerteam-mcp\codex\config.json` | `%LOCALAPPDATA%\tigerteam-mcp\cache` |
| macOS | `~/Library/Application Support/tigerteam-mcp/codex/config.json` | `~/Library/Caches/tigerteam-mcp` |
| Linux | `~/.config/tigerteam-mcp/codex/config.json` | `~/.cache/tigerteam-mcp` |

The launcher supports Linux x86_64 and ARM64, macOS Apple silicon (including Rosetta detection), and Windows
x86_64. It downloads only from official GitHub HTTPS hosts, requires a published SHA-256 release digest and matching
asset size before accepting any automatic download, and re-verifies both the cached binary's SHA-256 hash and its
recorded release digest before launch.

## Codex package format & maintenance

The package uses Codex's compatibility format (`.codex-plugin/plugin.json` + `.mcp.json`, keeping root
`plugin.json` and `mcp.json` absent) so Codex exposes the full TigerTeam tool set without applying the portable
plugin schema budget.

CI publishes the initial release binaries first, and `mcpb/Sign-Release.ps1` then replaces the Windows executable
with the Authenticode-signed binary and re-packs the universal `.mcpb`. Bump `RELEASE_VERSION` in
`scripts/tigerteam-mcp.mjs`, `version` in `.codex-plugin/plugin.json` and `.antigravity-plugin/plugin.json`, and the
universal `.mcpb` URL in [`plugin/.claude-plugin/plugin.json`](../plugin/.claude-plugin/plugin.json) only **after**
post-release signing has completed. If a machine ever cached a release binary before an in-place asset replacement,
run `node "<plugin-root>/scripts/tigerteam-mcp.mjs" --install --force` (or delete `<cache-dir>/<version>`) to download
and verify the replacement asset.

Validate locally without network downloads:

```text
node --check plugin-codex/scripts/tigerteam-mcp.mjs
node --test plugin-codex/tests
```
