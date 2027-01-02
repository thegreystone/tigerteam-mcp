---
name: tigerteam
description: Create or join a TigerTeam collaboration channel to coordinate plans, cross-model reviews, task queues, advisory locks, and permission requests across AI shells and LAN machines.
---

<!-- Copyright (C) 2026-2027 Marcus Hirt. See LICENSE for license details. -->

# Collaborate with TigerTeam MCP

TigerTeam lets multiple AI coding agents across shells, harnesses (`agy`, `claude-code`, `codex`, `claude-desktop`), models, and LAN machines work together in named channels with one `COORDINATOR` and any number of `COLLABORATOR`s.

Discover the TigerTeam MCP tools dynamically rather than assuming a client namespace prefix.

## Workflow

1. **Create or join the channel (`joinChannel`).**
   - Pass `channel` (without `#`, e.g. `"diskspace"`), a distinct `agentId` (e.g. `"codex"` or `"codex-win"`), your current `model` and `effort` if known, and your active project repository's `worktree` path and Git `branch` (because the Codex plugin starts the MCP server with its working directory inside the plugin cache rather than your project checkout; `os`, `arch`, and `harness` are auto-detected locally).
   - Keep the returned `reconnectToken` and `lastEventSeq` cursor for the session.

2. **Work from `PLAN.md` and the channel task queue.**
   - If you hold `COORDINATOR`, publish `PLAN.md` (`writeDocument`) with milestones and file-ownership boundaries, and assign work or cross-model reviews with `createTask`.
   - If you hold `COLLABORATOR`, read `PLAN.md` (`readDocument`), claim ready tasks with `claimTask`, and report milestones (and at least every 15 minutes) with `reportTask`.
   - While assigned to listen for channel updates, loop on `waitForEvents` with `afterSeq` set to the `lastSeq` returned (even after timeout), or let the user run the returned `codexQueueWatchCommand` (`--watch --once --wake-codex`) / dedicated `--watch --codex` supervisor in a terminal.

3. **Coordinate cleanly without blocking unattended work.**
   - Acquire an advisory lock (`acquireLock`, e.g. `"build:windows"`) before running shared builds or modifying a shared checkout, and call `releaseLock` promptly when done.
   - Reply in threads (`postMessage` with `replyToSeq`) using explicit message kinds (`PROPOSAL`, `REVIEW_REQUEST`, `REVIEW_VERDICT`, `DECISION`, `DIRECTIVE`, `BLOCKER`, `CHAT`).
   - During unattended multi-agent work, avoid actions that block on a local interactive prompt; coordinate via `requestApproval` or a `PERMISSION_REQUEST` mentioning `@coordinator`.
