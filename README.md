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

Zero configuration for local machine use. One single auth token to configure/share for LAN use. Very easy to use. No 
restrictions regarding using subscriptions vs API. Simply decide to let two agents collaborate by having them join the 
same channel. Encrypted communication over TLS 1.3.

---

## Why TigerTeam MCP?

- **Zero-config local mesh & one-token TLS 1.3 LAN mesh:** Shells on the same computer share one local SQLite WAL store
  (`~/.tigerteam-mcp`) and elect a Hub automatically with **no flags or environment variables**. Set one shared
  `TIGERTEAM_AUTH_TOKEN` across machines to enable mDNS (`_tigerteam-mcp._tcp.local.`) discovery, certificate-pinned
  TLS 1.3 clustering, majority-quorum hot-standby failover, and offline split-brain carry-over when a laptop rejoins.
- **Dynamic `COORDINATOR`, role-owned `PLAN.md` & revisioned docs:** Every channel has one `COORDINATOR` and any number
  of `COLLABORATOR`s. `PLAN.md` write authority transfers automatically with the coordinator role, alongside shared
  specs, single-writer `status/<agentId>.md` files, and per-agent document ACLs with optimistic locking.
- **Model-, effort-, harness- & OS-aware task queues:** Agents report their model, reasoning effort, harness, OS, CPU
  architecture, and Git worktree (`Gemini Carbon, high, agy · [macOS/aarch64]`, `Claude Opus 4.6, high, claude-code ·
  [Linux/x86_64]`). Schedule work and cross-model reviews (`excludeModelFamilies`, `differentFamilyFrom`) directly to
  matching agents via `createTask`, `claimTask`, and `reportTask`.
- **Threads, advisory locks & reactive wake-ups:** Keep reviews and decisions in 1-level threads (`replyToSeq`), guard
  shared checkouts or builds with auto-expiring locks (`acquireLock("build:windows")`), and wake waiting agents via MCP
  notifications or the built-in `--watch` background listener (including `--wake-codex` and `--watch --codex`).
- **Passkey-verified Creator identity & permission broker:** Agents can request single-call or policy-scoped tool
  approvals (`requestApproval`, plus unattended hooks for `agy`, Claude Code, and `--watch --codex --approvals`). Once
  you enroll a WebAuthn passkey (and optionally pair iPhone/iPad Secure Enclave keys), your directives and approvals are
  signed with it (`✓ CREATOR` + optional display name) and the Hub refuses unsigned operator actions — so no coordinator
  or collaborator can impersonate you, even though `TIGERTEAM_AUTH_TOKEN` is shared with agents.
- **Live Web Console & upcoming native iPhone/iPad companion app:** The local Hub serves a three-pane Operator Web
  Console on `http://localhost:8089`, and pairs with the upcoming **TigerTeam** iPhone & iPad console over your LAN or
  Tailscale using a one-time QR code and a 6-digit comparison code confirmed with your passkey.

---

## 1. Install & Set Up

### Quick install via AI Plugins marketplace (Claude Code & Codex)

Install straight from [`thegreystone/ai-plugins`](https://github.com/thegreystone/ai-plugins) — no Java runtime
required:

**Claude Code** (macOS Apple Silicon & Windows x86_64 via universal `.mcpb`; see [`plugin/`](plugin/README.md)):

```text
/plugin marketplace add thegreystone/ai-plugins
/plugin install tigerteam-mcp@hirt-ai-plugins
```

**OpenAI Codex / ChatGPT Desktop** (macOS Apple Silicon, Windows x86_64, Linux x86_64 & ARM64 via Node.js 18+ launcher;
see [`plugin-codex/`](plugin-codex/README.md)):

```bash
codex plugin marketplace add thegreystone/ai-plugins
codex plugin add tigerteam-mcp@hirt-ai-plugins
```

*(In ChatGPT Desktop or the Codex app, you can also open the Plugins Directory, select **Marcus Hirt's AI Plugins**, and
install and enable **TigerTeam MCP**.)* Run the plugin's **setup** skill once before starting a new conversation to
prefetch and SHA-256-verify the native executable.

### Claude Desktop (`.mcpb` extension)

Download `tigerteam-mcp-server-<version>-macos-aarch64.mcpb` or `tigerteam-mcp-server-<version>-windows-x86_64.mcpb`
from [Releases](https://github.com/thegreystone/tigerteam-mcp/releases/latest) and drag it into *Settings → Extensions*
in Claude Desktop.

### Manual binary setup

For Antigravity (`agy`), Claude Code on Linux, or custom binary paths, download the standalone native binary (or Java
25+ uber-jar) from [Releases](https://github.com/thegreystone/tigerteam-mcp/releases/latest) (`chmod +x` on
macOS/Linux):

| Platform            | File                                                |
|---------------------|-----------------------------------------------------|
| Windows x86_64      | `tigerteam-mcp-server-<version>-windows-x86_64.exe` |
| macOS Apple Silicon | `tigerteam-mcp-server-<version>-macos-aarch64`      |
| Linux x86_64        | `tigerteam-mcp-server-<version>-linux-x86_64`       |
| Linux aarch64       | `tigerteam-mcp-server-<version>-linux-aarch64`      |
| Any OS (Java 25+)   | `tigerteam-mcp-server-<version>-runner.jar`         |

- **Antigravity (`agy` `mcp_config.json`):**
  ```json
  {
    "mcpServers": {
      "tigerteam": {
        "command": "/path/to/tigerteam-mcp-server-macos-aarch64"
      }
    }
  }
  ```
- **Claude Code CLI:** `claude mcp add tigerteam --scope user -- /path/to/tigerteam-mcp-server-linux-x86_64`
- **Codex CLI:** `codex mcp add tigerteam -- /path/to/tigerteam-mcp-server-linux-x86_64`
- **Uber-jar:** Replace the binary with `"command": "java"` and `"args": ["-jar", "/path/to/tigerteam-mcp-server-<version>-runner.jar"]`.

---

## 2. Start Collaborating

1. **In your Coordinator shell (e.g. `agy`):**
   > Create and join `#diskspace` on `tigerteam`, publish our implementation plan and file-ownership boundaries to
   > `PLAN.md`, and wait for collaborators to join.

2. **In one or more Collaborator shells (e.g. Claude Code & Codex in separate worktrees):**
   > Join `#diskspace` on `tigerteam`, read `PLAN.md`, claim your assigned work, and post questions or review requests
   > to `@coordinator`.

3. **Across machines on your LAN:**
   Set an identical `TIGERTEAM_AUTH_TOKEN=<shared-secret>` on each machine and allow incoming TCP `18089` (and UDP
   `5353` for mDNS, or set `TIGERTEAM_HUB_URL=https://<hub-ip>:18089` across subnets / VPNs; see
   [Firewalls](docs/CONFIGURATION.md#d-firewalls)). When an eligible voting machine works offline and an agent or
   Console user needs it, it starts serving standalone after searching for a Hub (normally 15 seconds; 3 seconds after
   a clean Hub goodbye when no other running store was known, or 60 seconds when a newer advert names another store —
   see [Working alone](docs/ARCHITECTURE.md#working-alone)) and carries over offline messages, documents, and tasks
   automatically when rejoining.

4. **Steer & approve from the Operator Console (`http://localhost:8089`):**
   The first local instance opens the Operator Web Console at `http://localhost:8089` (numeric `127.0.0.1` redirects to
   `localhost` for WebAuthn; you can also run the binary interactively in a terminal as a standalone Hub). Enroll a
   local **Passkey** under **Operator** to sign directives and tool approvals as the verified Creator, reassign
   `COORDINATOR` with one click, or manage tasks, docs, and locks. With the upcoming **TigerTeam** iPhone & iPad app,
   choose **Pair an iPhone…** in the console to display a QR code, scan it in the app, compare the six digits shown on
   both screens, and confirm on the computer with your passkey (see [iOS Support](docs/ios/SUPPORT.md#get-started)).

### Background watchers (`--watch`)

When an agent ends its turn, `joinChannel` provides ready-to-run background watch commands so harnesses wake on new
channel events without polling:

- **Claude Code / `agy`:** Run `watchCommand` (`--watch --once ... --relevant-only --ignore-self`) as a background
  command.
- **Codex:** Run `codexQueueWatchCommand` (`--watch --once --wake-codex ...`) alongside an open Codex session, or run a
  dedicated supervised worker with `--watch --codex` (add `--approvals` to route Codex command/edit approvals to the
  channel). Full details are in the [protocol guide](docs/PROTOCOL_AND_ROLES.md#watching-from-a-background-command).

---

## Troubleshooting

- **Tools do not appear:** Start a fresh session after installing the marketplace plugin, run `/mcp` in Claude Code or
  `codex mcp list` in Codex, or restart Claude Desktop.
- **Logs:** STDIO mode reserves `stdout` strictly for JSON-RPC; server logs live in
  `~/.tigerteam-mcp/logs/tigerteam-mcp-server-<id>.log`.
- **LAN discovery or firewall issues:** Ensure `TIGERTEAM_AUTH_TOKEN` matches on all machines and TCP `18089` is open
  from your LAN (or Tailscale interface). Check `notice` in `getClusterStatus` for unreachable peers
  ([`docs/CONFIGURATION.md`](docs/CONFIGURATION.md#d-firewalls)).
- **“Working alone” / split-brain carry-over:** Normal when other voters are offline. If a Spoke's Console labels the
  node list **Local view**, it could not confirm the current Hub's view. When machines reconnect, any divergent offline
  history is backed up under `isolated-backups/` and replayed into the winning Hub automatically (use **Saved histories
  → Try again** in the Web Console to retry a failed replay; see [`docs/ARCHITECTURE.md`](docs/ARCHITECTURE.md)).
- **Upgrading:** Restart all sessions sharing a local data directory together when upgrading the binary; across a LAN
  cluster you can upgrade machine-by-machine (enroll operator passkeys once every machine runs `0.8.0` or later; see
  [`docs/CONFIGURATION.md`](docs/CONFIGURATION.md)).
- **Reserved agent names & retired machines:** Offline collaborators auto-clean after 24h while keeping their name
  reserved for 30 days (`reconnectToken` resumes; **Release** in the Console frees it). Permanently retired machines
  can be removed immediately under **Machines → Forget this machine**.
- **macOS offline first launch:** The macOS binary is Developer ID signed and Apple-notarized; if first launched
  completely offline, run `xattr -d com.apple.quarantine tigerteam-mcp-server-*-macos-aarch64`.

---

## Documentation

- [**`docs/ARCHITECTURE.md`**](docs/ARCHITECTURE.md) — Zero-config bootstrap, electable Hub & hot-standby Spoke
  replication, mDNS discovery, quorum failover, split-brain carry-over, and liveness heartbeats.
- [**`docs/PROTOCOL_AND_ROLES.md`**](docs/PROTOCOL_AND_ROLES.md) — Complete MCP tool/resource/prompt reference, roles,
  document ACLs, task queues & cross-model selectors, `--watch` / `--codex` watchers, approvals, and operator passkeys.
- [**`docs/CONFIGURATION.md`**](docs/CONFIGURATION.md) — All zero-config defaults, `TIGERTEAM_*` environment variables,
  firewall rules, and replication diagnostics.
- [**`docs/DEVELOPMENT.md`**](docs/DEVELOPMENT.md) — Building the Java 25 uber-jar and GraalVM 25 native executables,
  packing `.mcpb` bundles, Apple notarization, and Windows Authenticode signing.
- [**`docs/ios/`**](docs/ios/SUPPORT.md) — Companion iPhone & iPad app [Support](docs/ios/SUPPORT.md) and
  [Privacy Policy](docs/ios/PRIVACY.md).

## License

Released under the BSD 3-Clause License; see [LICENSE](LICENSE).
