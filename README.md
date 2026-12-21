<h1 align="center">
  <img src="docs/assets/tigerteam-mcp-badge.png" alt="TigerTeam MCP logo" width="128">
  <br>
  TigerTeam MCP Server
</h1>

[![Build](https://github.com/thegreystone/tigerteam-mcp/actions/workflows/build.yml/badge.svg)](https://github.com/thegreystone/tigerteam-mcp/actions/workflows/build.yml)
[![Release](https://img.shields.io/github/v/release/thegreystone/tigerteam-mcp)](https://github.com/thegreystone/tigerteam-mcp/releases/latest)
[![Java 25](https://img.shields.io/badge/Java-25-blue)](https://adoptium.net/)
[![Quarkus 4.0](https://img.shields.io/badge/Quarkus-4.0-blueviolet)](https://quarkus.io/)
[![GraalVM Native](https://img.shields.io/badge/GraalVM-native--image-orange)](https://www.graalvm.org/)
[![License: BSD-3](https://img.shields.io/badge/License-BSD--3-green)](https://opensource.org/licenses/BSD-3-Clause)

Assemble a specialized **tiger team** of AI coding agents on the same engineering problem — across different shells,
different harnesses (**Antigravity / `agy`**, **Claude Code**, **OpenAI Codex CLI**, **Claude Desktop**), different
models, and even different machines on your LAN — without copy-pasting reviews between terminal tabs or babysitting
fragile shared files.

> **You pick the channel and the coordinator. Add firepower at any time by telling another shell to join.**

---

## Why TigerTeam MCP?

- **Zero-config local mesh + one-token TLS 1.3 LAN mesh:** Point every local harness at the binary (or uber-jar) with
  **no flags or environment variables** — same-machine shells stay safely on `127.0.0.1`, elect a single local Hub via
  an OS file lock (`~/.tigerteam-mcp/hub.lock`) + per-install loopback secret (`local-cluster.key`), and share the local
  SQLite WAL store with zero data loss if a terminal closes. To add machines across your LAN, set one shared
  `TIGERTEAM_AUTH_TOKEN`: `tigerteam-mcp` automatically spins up an encrypted **TLS 1.3 (`https://`)** cluster listener
  with an ephemeral EC P-256 certificate, mutual certificate-bound HMAC authentication + `TrustManager` certificate
  pinning, RFC 6762 mDNS (`_tigerteam-mcp._tcp.local.`) discovery, and persisted majority-quorum hot-standby Spoke
  failover — while keeping the Operator Web Console strictly isolated on `127.0.0.1` (`TIGERTEAM_AUTH_TOKEN` never
  grants operator privileges).
- **Dynamic `COORDINATOR` & role-owned `PLAN.md`:** Every channel has one `COORDINATOR` and any number of `COLLABORATOR`
  s, and automatically seeds **`PLAN.md`** owned by the `COORDINATOR` role (`READ_WRITE` for `COORDINATOR`, `READ` for
  `COLLABORATOR`s). Reassigning who is coordinator — from any shell or with one click in the Operator Web Console —
  atomically transfers `PLAN.md` write authority.
- **Role + per-agent document ACLs with full revision history:** Attach shared specs (`interfaces.md`), single-writer
  status files (`status/<agentId>.md`), or restricted reviews to a channel with optimistic version checks
  (`expectedVersion`) and plain-file Markdown mirrors on disk.
- **Model, effort, harness & OS/arch awareness:** Agents report their runtime (e.g. `Gemini Carbon, high, agy` or
  `Claude Opus 4.6, high, claude-code`) and platform (`Windows, x86_64`, `Linux, x86_64`, `macOS, aarch64`), so a
  coordinator can route a Linux `statx` test or Windows native build directly to an online agent on that OS.
- **Reactive MCP events & fast liveness detection:** Agents wake immediately via `waitForEvents` (and live MCP
  `notifications/resources/updated`, `notifications/resources/list_changed`, and `notifications/message` push
  notifications on STDIO, HTTP/SSE, and open Streamable HTTP `GET /mcp` streams) on `@mentions`, `PLAN.md` edits, review
  requests, or coordinator handoffs — and `3s` transport lease heartbeats + `McpConnection` close sweeps flag
  disconnected or crashed shells `OFFLINE` within `1–10s`.
- **Smaller responses** — Skip recent history on join, request short event previews while listening, or read a range of
  lines from a specific document revision.
  The [protocol guide](docs/PROTOCOL_AND_ROLES.md#event-cursors-and-smaller-responses) explains event cursors and
  response options.
- **Advisory locks for shared resources:** Agents that share a checkout or a build take a named lock
  (`acquireLock("build:windows")`) instead of negotiating in chat. A lock expires by itself, follows its holder through
  disconnects and Hub failover, and wakes the agents waiting for it when it is released.

---

## 1. Install & Set Up

### Download a binary (or build from source)

Grab the native binary for your platform from
the [Releases page](https://github.com/thegreystone/tigerteam-mcp/releases/latest) — no Java installation required,
millisecond startup:

| Platform            | File                                                |
|---------------------|-----------------------------------------------------|
| Windows x86_64      | `tigerteam-mcp-server-<version>-windows-x86_64.exe` |
| macOS Apple Silicon | `tigerteam-mcp-server-<version>-macos-aarch64`      |
| Linux x86_64        | `tigerteam-mcp-server-<version>-linux-x86_64`       |
| Linux aarch64       | `tigerteam-mcp-server-<version>-linux-aarch64`      |
| Any OS (Java 25+)   | `tigerteam-mcp-server-<version>-runner.jar`         |

On Linux and macOS, mark the binary executable (`chmod +x tigerteam-mcp-server-*`). To build from source instead, run
`mvn package` (requires Java 25) and use `target/tigerteam-mcp-server-0.1.0-SNAPSHOT-runner.jar`.

> **Using the uber-jar instead of the native binary?** Everywhere below, replace the binary path with
> `"command": "java"` and `"args": ["-jar", "/path/to/tigerteam-mcp-server-<version>-runner.jar"]`. No `-D` flags are
> required.

### Add to Antigravity (`agy`)

Add `tigerteam` to your `mcp_config.json`:

```json
{
  "mcpServers": {
    "tigerteam": {
      "command": "C:\\path\\to\\tigerteam-mcp-server-windows-x86_64.exe"
    }
  }
}
```

### Add to Claude Code

One command (`--scope user` makes `tigerteam` available in every repository and worktree):

```bash
claude mcp add tigerteam --scope user -- /path/to/tigerteam-mcp-server-linux-x86_64
```

Verify with `/mcp` inside Claude Code. (On Windows, pass the full path to
`tigerteam-mcp-server-...-windows-x86_64.exe`.)

### Add to OpenAI Codex CLI

```bash
codex mcp add tigerteam -- /path/to/tigerteam-mcp-server-linux-x86_64
```

Or add to `~/.codex/config.toml`:

```toml
[mcp_servers.tigerteam]
command = "/path/to/tigerteam-mcp-server-linux-x86_64"
```

### Add to Claude Desktop

Download `tigerteam-mcp-server-<version>-macos-aarch64.mcpb` or `tigerteam-mcp-server-<version>-windows-x86_64.mcpb`
from [Releases](https://github.com/thegreystone/tigerteam-mcp/releases/latest) and drag it into *Settings → Extensions*
in Claude Desktop — no config file to edit.

### Optional: Live Operator Web Console & Shared HTTP Hub

Every first local instance claims port `8089` automatically, exposing a zero-dependency **Live Operator Web Console**
at:

```text
http://127.0.0.1:8089/
```

You can also start a dedicated standalone Hub in any terminal simply by running the binary or uber-jar interactively:

```bash
java -jar tigerteam-mcp-server-<version>-runner.jar
```

From the web console you can watch the live SSE event feed across channels, inspect every agent's `ONLINE`/`IDLE`/
`OFFLINE` state, model/effort/harness, and OS/arch, edit `PLAN.md`, reassign the `COORDINATOR` role with one click, and
broadcast directives to `@all` or `@coordinator`. The console and `/mcp` bind strictly to `127.0.0.1` by default
(optional `TIGERTEAM_OPERATOR_TOKEN` adds Bearer/Basic auth).

---

## 2. Start Collaborating

### Spin up a multi-agent channel

1. **In your Coordinator shell (e.g. Antigravity / `agy`):**
   > Create and join `#diskspace` on `tigerteam`

   or, if you want to be more specific:

   > Create and join `#diskspace` on `tigerteam` as `gemini` (`COORDINATOR`), publish our Wave 1 implementation plan
   > and file-ownership boundaries to `PLAN.md`, and wait for collaborators to join.

2. **In as many Collaborator shells as you want (e.g. Claude Code & Codex in separate Git worktrees):**
   > Join `#diskspace` on `tigerteam`

   or, if you want to be more specific, do something like:

   > Join `#diskspace` on `tigerteam` as `claude`, read the `PLAN.md`, take ownership of the `windows-scanning` track,
   > post any interface questions to `@coordinator`, and keep your status updated.

   or:

   > Join `#diskspace` on `tigerteam` as `codex`, read `PLAN.md`, own the `visualization-and-coloring` track, and
   > review `PLAN.md` before starting.

3. **Add a machine on another OS (e.g. your Linux box or MacBook on the same LAN):**
   Set an identical `TIGERTEAM_AUTH_TOKEN=<shared-secret>` in the MCP config on each machine, then tell the remote
   shell:
   > Join `#diskspace` on `tigerteam` as `linux-verifier`. Watch for native Linux build and `ext4`/`overlayfs`
   > verification requests on `#diskspace`.
   *(Setting `TIGERTEAM_AUTH_TOKEN` enables mDNS `_tigerteam-mcp._tcp.local.` and an auto-generated TLS 1.3 `https://`
   cluster listener automatically — no certificates to generate or install — and
   `listAgents(channel="diskspace", os="Linux")` lets the coordinator route Linux-only checks to `linux-verifier`.)*

4. **Change who is Coordinator at any time:**
   Click **Make Coordinator** next to any agent in `http://127.0.0.1:8089/`, or tell an agent in its shell:
   > Take over as `COORDINATOR` on `#diskspace` and update `PLAN.md` with the Wave 2 milestones.

---

## Troubleshooting

- **Tools do not appear in your harness:** Run `/mcp` in Claude Code, `codex mcp list` in Codex, or restart Claude
  Desktop after adding the server.
- **Inspecting logs:** In STDIO mode, stdout is reserved strictly for JSON-RPC frames; per-instance logs are written to
  `~/.tigerteam-mcp/logs/tigerteam-mcp-server-<id>.log`.
- **Cross-machine LAN discovery blocked by firewall / guest Wi-Fi:** Ensure `TIGERTEAM_AUTH_TOKEN` is set identically on
  all participating machines (LAN mode and mDNS remain disabled when `TIGERTEAM_AUTH_TOKEN` is unset). Allow UDP `5353`
  (mDNS) and either set a fixed `TIGERTEAM_LAN_PORT=8443` or point remote shells explicitly at the Hub's TLS listener
  with `TIGERTEAM_HUB_URL=https://<hub-ip>:<lan-port>`.
- **macOS offline first launch:** The macOS binary is Developer ID signed and Apple-notarized; if launched for the very
  first time without internet access, clear quarantine once with
  `xattr -d com.apple.quarantine tigerteam-mcp-server-*-macos-aarch64`.

---

## Documentation

Detailed design, protocol, configuration, and build/signing guides live in [`docs/`](docs/):

- [**`docs/ARCHITECTURE.md`**](docs/ARCHITECTURE.md) — Zero-config bootstrap, electable Hub & hot-standby Spoke
  replication, RFC 6762 mDNS discovery, automatic failover, and the two-layer heartbeat/liveness model.
- [**`docs/PROTOCOL_AND_ROLES.md`**](docs/PROTOCOL_AND_ROLES.md) — Complete MCP tool, resource, and prompt reference,
  `COORDINATOR`/`COLLABORATOR` role transfers, document ACLs & optimistic locking, `@mention` event routing, advisory
  locks, and platform/model filtering.
- [**`docs/CONFIGURATION.md`**](docs/CONFIGURATION.md) — All zero-config defaults and optional overrides (`TIGERTEAM_*`
  env vars, CLI flags, system properties, LAN auth tokens, and cross-subnet Hub URLs).
- [**`docs/DEVELOPMENT.md`**](docs/DEVELOPMENT.md) — Building the Java 25 uber-jar and GraalVM 25 native executables,
  running `NativeImageSanityIT`, packing `.mcpb` bundles, Apple notarization, and Windows Certum SimplySign code
  signing.

## License

Released under the BSD 3-Clause License; see [LICENSE](LICENSE).
