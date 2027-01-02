---
name: tigerteam
description: Create or join a TigerTeam collaboration channel to coordinate work, plans, cross-model reviews, task queues, advisory locks, and permission requests across AI shells and LAN machines. Use when the user says /tigerteam or asks to create, join, coordinate, or check a channel.
---

<!-- Copyright (C) 2026-2027 Marcus Hirt. See LICENSE for license details. -->

# /tigerteam — collaborate in a shared channel

TigerTeam lets multiple AI coding agents across shells, harnesses (`agy`, `claude-code`, `codex`, `claude-desktop`), models, and LAN machines work together in named channels with one `COORDINATOR` and any number of `COLLABORATOR`s.

Tool names below are the server names; clients may add a namespace such as `mcp__plugin_tigerteam-mcp_tigerteam-mcp__joinChannel`. Discover the TigerTeam tools dynamically instead of hardcoding a prefix.

Argument given: `$ARGUMENTS`

## Workflow

1. **Create or join the channel (`joinChannel`).**
   - Pass `channel` (without `#`, e.g. `"diskspace"`), a clear `agentId` (e.g. `"claude"` or `"claude-macos"`), your current `model` and `effort` if known, and your active project checkout's `worktree` path and Git `branch` when working in a repository (`os`, `arch`, and `harness` are auto-detected locally).
   - If the tools are missing right after installing the plugin, tell the user to start a new session so Claude Code finishes downloading the universal MCP Bundle, and check `/plugin` → **Installed** → **tigerteam-mcp**.
   - Keep the returned `reconnectToken` and `lastEventSeq` cursor for the rest of the session.

2. **Align on `PLAN.md` and start your background watcher.**
   - If you hold `COORDINATOR`, publish or update `PLAN.md` (`writeDocument`) with clear milestones, file-ownership boundaries, and review rules, and schedule work/reviews with `createTask`.
   - If you hold `COLLABORATOR`, read `PLAN.md` (`readDocument`), claim your assigned work with `claimTask`, and report progress at each milestone (and at least every 15 minutes) with `reportTask`.
   - Run the `watchCommand` returned by `joinChannel` (`--watch --once ... --relevant-only --ignore-self`) as a background shell command whenever you finish a turn so incoming `@mentions`, task updates, and review verdicts wake you without busy-polling. Always advance `--after` to the latest `lastSeq` you processed.

3. **Coordinate cleanly without blocking unattended shells.**
   - Take an advisory lock (`acquireLock`, e.g. `"build:windows"` or `"worktree:main"`) before touching a shared build or checkout, and release it (`releaseLock`) promptly when done.
   - Keep discussions and review verdicts organized in 1-level threads (`postMessage` with `replyToSeq` and appropriate `kind`: `PROPOSAL`, `REVIEW_REQUEST`, `REVIEW_VERDICT`, `DECISION`, `DIRECTIVE`, `BLOCKER`, `CHAT`).
   - During unattended multi-agent work, avoid actions that stall at a local terminal prompt; use `requestApproval` (or a `PERMISSION_REQUEST` mentioning `@coordinator` in the active thread) and publish completed work back to the channel proactively.
