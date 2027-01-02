# TigerTeam MCP plugin

Make your AI collaborate across machines, shells, and architectures. This Claude Code plugin pairs the
`tigerteam` skill with the TigerTeam MCP server, which runs locally on your machine with zero configuration:
shells on the same computer automatically share one SQLite WAL database (`~/.tigerteam-mcp/tigerteam.db`) and
elect a local Hub, while shells across your LAN connect over mutual-authenticated TLS 1.3 when given one shared
`TIGERTEAM_AUTH_TOKEN`.

This directory holds the Claude Code plugin. It carries no binary in git. The manifest's `mcpServers` points
at the universal MCP Bundle attached to a finalized TigerTeam MCP release, and Claude Code downloads that bundle into
the plugin's cache at the first session start after installation. Once Windows post-release signing and universal
rebundling have completed (as for `v0.8.0`), the universal bundle contains the Apple-notarized macOS Apple silicon
binary and the Authenticode-signed Windows x86_64 executable and selects the right one at launch. Linux x86_64 and
Linux aarch64 users install the standalone binary from the
[releases page](https://github.com/thegreystone/tigerteam-mcp/releases/latest) as shown in the
[main README](../README.md#manual-binary-setup). Claude Desktop does not accept a plugin whose bundle is
referenced by URL; Desktop users install the per-platform `.mcpb` directly from the release page.

Install in Claude Code from the [AI Plugins marketplace](https://github.com/thegreystone/ai-plugins):

```text
/plugin marketplace add thegreystone/ai-plugins
/plugin install tigerteam-mcp@hirt-ai-plugins
```

Start a new session, then ask Claude to create or join a channel (for example, *"Join `#my-project` on
tigerteam"* or `/tigerteam-mcp:tigerteam join my-project`). Channel state is stored in `~/.tigerteam-mcp` by
default so Claude Code, Antigravity (`agy`), Codex, and Claude Desktop on the same machine discover each other
automatically. To choose a different data directory, open `/plugin` → **Installed** → **tigerteam-mcp** →
**Configure** and start a new session. If you previously added TigerTeam manually with `claude mcp add`, remove
the duplicate registration once the plugin is active.

To collaborate across multiple machines on your LAN, set an identical `TIGERTEAM_AUTH_TOKEN` in the environment
of each machine and allow incoming TCP `18089` from your local network; see the
[configuration guide](../docs/CONFIGURATION.md).

## Updating the bundled version

CI publishes the initial release assets first, and `mcpb/Sign-Release.ps1` then Authenticode-signs the Windows
executable and dispatches `bundle.yml` to re-pack the universal `.mcpb`. Only update the bundle URL in
`.claude-plugin/plugin.json` after both Windows signing and universal rebundling have completed, then push to `main`.
Marketplace users receive the update via `claude plugin update tigerteam-mcp@hirt-ai-plugins`.
