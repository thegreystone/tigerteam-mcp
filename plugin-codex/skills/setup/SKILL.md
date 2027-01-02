---
name: setup
description: Prefetch and verify the TigerTeam MCP native executable after installing the Codex plugin, or configure optional data directory, LAN Hub URL, or custom binary paths.
---

<!-- Copyright (C) 2026-2027 Marcus Hirt. See LICENSE for license details. -->

# Set up TigerTeam MCP

This workflow prepares the MCP server already registered by this plugin. Keep the plugin's MCP registration; do not add a duplicate server entry with `codex mcp add`.

TigerTeam MCP requires zero configuration for same-machine collaboration: shells share `~/.tigerteam-mcp` and elect a local Hub automatically. Running setup prefetches and verifies the pinned native binary so the first start never hits an MCP startup timeout.

1. Locate the plugin root from this skill's installed path (two directories above this skill's directory). The launcher is `scripts/tigerteam-mcp.mjs` inside that root. Use its actual absolute path when running shell commands (`.mcp.json` launches `./scripts/tigerteam-mcp.mjs` with `"cwd": "."` inside Codex, whereas your shell runs in the project workspace).
2. Verify `node` version 18 or newer is available on `PATH`. The launcher uses only built-in Node.js modules (zero npm packages or Java runtime required).
3. Run `node "<plugin-root>/scripts/tigerteam-mcp.mjs" --show-config` to inspect the effective data directory, configuration file path, and binary cache. Leave the default `~/.tigerteam-mcp` data directory unless the user explicitly asks to change it, so Claude Code, Antigravity (`agy`), Codex, and Claude Desktop on the same machine share channels automatically.
4. If the user requested a custom data directory, an explicit cross-subnet Hub URL, or an existing native binary, save it with:

   ```text
   node "<plugin-root>/scripts/tigerteam-mcp.mjs" --configure --data-dir "/path/to/data"
   node "<plugin-root>/scripts/tigerteam-mcp.mjs" --configure --hub-url "https://192.168.1.10:18089"
   node "<plugin-root>/scripts/tigerteam-mcp.mjs" --configure --binary "/path/to/tigerteam-mcp-server"
   ```

   If the user wants cross-machine LAN discovery via `TIGERTEAM_AUTH_TOKEN`, tell them to set `TIGERTEAM_AUTH_TOKEN` in their environment or add `"authToken": "..."` directly in the `config.json` path reported by `--show-config` using their own editor — never ask them to paste secret tokens into chat or pass them on the command line.
5. Run `node "<plugin-root>/scripts/tigerteam-mcp.mjs" --install` to download and SHA-256-verify the pinned native executable against GitHub Releases' published SHA-256 digest before restarting (pass `--install --force` if the user wants to refresh an existing cached copy). Report any network, checksum, or unsupported-platform error clearly.
6. Tell the user to start a new chat (or restart their client) so the plugin MCP server connects, then verify by calling `getClusterStatus` and `listChannels`. If a duplicate manual `codex mcp add tigerteam` registration exists, advise keeping a single active registration once verified.
