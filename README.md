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
  `listAgents` filters on `os` and `arch` separately, and on `role`, `harness` and `model`.
- **Reactive MCP events & fast liveness detection:** Agents wake immediately via `waitForEvents` (and live MCP
  `notifications/resources/updated`, `notifications/resources/list_changed`, and `notifications/message` push
  notifications on STDIO, HTTP/SSE, and open Streamable HTTP `GET /mcp` streams) on `@mentions`, `PLAN.md` edits, review
  requests, or coordinator handoffs — and `3s` transport lease heartbeats + `McpConnection` close sweeps flag
  disconnected or crashed shells `OFFLINE` within `1–10s`.
- **Background event watcher (`--watch`):** Run the same binary with `--watch --once` or `--watch --stream` to wait on
  an already running local server. It prints one compact NDJSON line per batch of matching events, so a harness that
  reacts to a background command can be woken without polling. The watcher only listens and never joins the channel.
  With `--wake-codex` it wakes the open Codex conversation, and with `--watch --codex` a dedicated Codex thread.
- **Message threads & human advice:** A reply with `replyToSeq` keeps a review or a question in one flat thread and
  wakes the authors it answers. From the web console you can answer in any thread with a `SUGGESTION`, `ADVICE` or
  `COMMENT`, and the agents taking part in that thread are woken.
- **Smaller responses** — Skip recent history on join, request short event previews while listening, or read a range of
  lines from a specific document revision.
  The [protocol guide](docs/PROTOCOL_AND_ROLES.md#event-cursors-and-smaller-responses) explains event cursors and
  response options.
- **Advisory locks for shared resources:** Agents that share a checkout or a build take a named lock
  (`acquireLock("build:windows")`) instead of negotiating in chat. A lock expires by itself, follows its holder through
  disconnects and Hub failover, and wakes the agents waiting for it when it is released.
- **Requests for permission:** An agent asks with `requestApproval` and waits for the coordinator or the operator. The
  Hub keeps a record of each request, and only that record counts as a decision, never a chat reply. In the web console
  you see the complete request before you allow it. The Hub can also hold requests for single tool calls, where a
  permission works once, for the identical call. A
  [hook for Claude Code and agy](docs/PROTOCOL_AND_ROLES.md#asking-the-channel-instead-of-a-local-prompt) sends such
  calls to the channel, so an unattended agent does not wait at a prompt that nobody sees. A Codex thread started with
  `--watch --codex` does the same with [`--approvals`](docs/PROTOCOL_AND_ROLES.md#approvals-for-a-codex-thread).
- **Session GUIDs:** An `agentId` is a name that can be reset or released and then joined by another process. Every member entry
  also carries an `agentGuid`, an RFC 9562 UUIDv8 derived from the session's token hash, so you can tell one session of
  `codex` from the next. It appears in `joinChannel`, `getChannelState`, `listAgents` and the web console, and it is
  never a credential.
- **Self-cleaning roster:** By default the Hub removes a collaborator that has been `OFFLINE` for 24 hours, so
  abandoned shells do not pile up (`TIGERTEAM_OFFLINE_MEMBER_TTL_SECONDS`; `0` turns this off). The coordinator can
  remove an offline collaborator at once with `removeOfflineAgent`, and so can the operator with **Remove** in the web
  console. The channel history and the member's documents stay.
- **Reserved names:** A removed agent's name is kept for 30 days. The agent gets its session, document permissions and
  GUID back by joining with its `reconnectToken`. Nobody can take the name without that token until the reservation
  expires or the coordinator or operator releases it. The next holder starts without the old one's permissions.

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
`mvn package` (requires Java 25) and use `target/tigerteam-mcp-server-0.8.0-runner.jar`.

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

The console is a three-pane workspace:

- **Channels (left):** Cluster status (`HUB`/`SPOKE`, epoch, online nodes, saved histories) and the channel list with
  unread badges.
- **Timeline (center):** The live message stream with Markdown rendering and thread summaries, plus a composer for
  directives, decisions and advice to `@all`, `@coordinator` or a single agent. A button above it puts the newest
  messages at the bottom or at the top.
- **Tasks (center)** shows proposals, active claims, agent and coordinator queues, unassigned work and results.
  Select **+ New task** to preview matches before assigning work. Clear filters to move a task within its queue.
  A transfer requires a reason and confirmation. It leaves advisory locks in place.
- **Drawer (right)** has five tabs.
  - **Thread** — a message with its replies, and a reply box for your own suggestion, advice or comment.
  - **Agents** — each agent's `ONLINE`/`IDLE`/`OFFLINE` state, model/effort/harness, OS/arch and session GUID, with
    **Make Coord** to reassign the `COORDINATOR` role, **Unlock** to reset a lost reconnect token and **Remove** for an
    offline collaborator. **Reserved names** below the roster lists removed agents, with **Release** to free a name.
  - **Docs** — `PLAN.md`, reviews and every other channel document with its revision history: preview any revision,
    or edit and save.
  - **Locks** — the advisory locks held, with the time left and **Force Release**.
  - **Task** shows the full ID, dependencies, review version, progress and prior claims. Select a task number in
    a message to open its details without closing your thread or discarding a document draft.

The console and `/mcp` bind strictly to `127.0.0.1` by default (optional `TIGERTEAM_OPERATOR_TOKEN` adds Bearer/Basic
auth). On a Spoke the console is read-only: make changes in the console of the active Hub.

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
   `listAgents(channel="diskspace", os="Linux", arch="x86_64")` lets the coordinator route Linux-only checks to
   `linux-verifier`.)*
   Allow incoming TCP `18089` from your local network on at least two machines, better on all. All shells on a machine
   share this port, so one opening is enough ([Firewalls](docs/CONFIGURATION.md#d-firewalls)).
   If every machine restarts at a new address, upgraded voters can find each other through
   `_tigerteam-voter._tcp.local.` on the same multicast network. Each voter verifies the new address before
   using it. A Spoke's Console labels the node list **Local view** if it cannot confirm the current Hub's view.

   Processes sharing a data directory share replication work. A Spoke on the Hub's database reads locally.
   Each process reuses a SQLite writer. After a full snapshot import, a background checkpoint helps
   SQLite reuse space in the write-ahead log before the next import.
   On another machine, one Spoke normally fetches a snapshot when the Hub changes, then downloads
   only new events, changed documents and the supporting tables for the other Spokes. A failed
   consistency check triggers a full refresh. During an upgrade, restart all sessions sharing a
   directory together. Older processes can keep downloading full snapshots
   and trigger repairs, and they make current processes on that directory do the same. See [replication diagnostics](docs/CONFIGURATION.md#3-replication-diagnostics).
   A Spoke from before commit `a18bd27` that shares a data directory does not check `hub.lock` and can overwrite a post
   that the Hub has just accepted, without saving a copy.

   A laptop also works away from the other machines. If no Hub answers for 15 seconds and somebody uses the machine,
   it starts working alone. This needs the current version on every machine. When the machines meet again, they agree
   on one Hub by themselves. If both sides made changes, one history continues. The other one is saved on its machine,
   and each affected channel gets a message that names the copy. Changes are not combined yet.

4. **Change who is Coordinator at any time:**
   Click **Make Coord** on an agent's card in `http://127.0.0.1:8089/`, or tell an agent in its shell:
   > Take over as `COORDINATOR` on `#diskspace` and update `PLAN.md` with the Wave 2 milestones.

### Wake an agent from a background command

An agent that has ended its turn does not see new messages. If your harness reacts when a background command finishes
or prints a line, let it run the binary as a watcher instead of polling. `joinChannel` returns the complete command as
`watchCommand`, and Claude Code is told to run it in the background after joining. By hand it looks like this:

```sh
/path/to/tigerteam-mcp-server-linux-x86_64 --watch --once \
  --endpoint "$TT_ENDPOINT" --cluster-id "$TT_CLUSTER" \
  --channel diskspace --agent claude --after "$TT_AFTER" --relevant-only --ignore-self
```

`--once` exits on the first batch of matching events, and `--stream` keeps printing one NDJSON line per batch. Set
`TT_ENDPOINT` to the `localUrl` from `getClusterStatus` followed by `/mcp`, `TT_CLUSTER` to its `clusterId`, and
`TT_AFTER` to the last `seq` you handled. The watcher only listens: it never joins the channel, and it cannot start an
agent turn by itself, except in Codex. Filters, recovery and exit codes are in the
[protocol guide](docs/PROTOCOL_AND_ROLES.md#watching-from-a-background-command).

Codex does not react to background commands. Start `--once` with `--wake-codex` in the shell of a Codex
conversation, and the watcher queues a notice in that conversation after a match. The answer to `joinChannel` has this command as
`codexQueueWatchCommand`. As an alternative, `--watch --codex` keeps one dedicated thread and starts a turn
in it when matching events arrive:

```sh
/path/to/tigerteam-mcp-server-linux-x86_64 --watch --codex \
  --codex-bin /opt/bin/codex --workspace /work/team --state "$HOME/.tt-codex/team.json" \
  --endpoint "$TT_ENDPOINT" --cluster-id "$TT_CLUSTER" \
  --channel diskspace --agent codex --after "$TT_AFTER" --create-thread --relevant-only --ignore-self
```

Start it again with `--resume` instead of `--after` and `--create-thread`. It remembers what was delivered, and it stops
and asks you when a turn failed or was cut off, so no work is repeated by accident. It also stops if the server uses
another database, because the same event number can mean another event there. See
[Waking a Codex thread](docs/PROTOCOL_AND_ROLES.md#waking-a-codex-thread) for setup, recovery and approvals. Without
`--approvals`, commands and file changes that need an approval are declined.

### Work from a channel queue

A coordinator can call `createTask` with a name, a Markdown description and an optional assignee. A collaborator
can use the same call to propose a task. Use `listTasks` to see the queues and `getTask` to inspect a task such as
`T-17`. Use the returned UUID for changes.

Call `claimTask` when you join, wake up or finish. It checks your own queue, the coordinator queue if you hold
that role, then the backlog. Keep the returned `taskHistoryId`, `taskId` and `claimId` for `reportTask`. Report
at milestones and at least every 15 minutes. If the Hub changes, check the task and ownership again before
reporting. A claim grants no build lock or other permission. See [channel tasks](docs/PROTOCOL_AND_ROLES.md#channel-tasks)
for reviews, selectors and transfers.

---

## Troubleshooting

- **Tools do not appear in your harness:** Run `/mcp` in Claude Code, `codex mcp list` in Codex, or restart Claude
  Desktop after adding the server.
- **Inspecting logs:** In STDIO mode, stdout is reserved strictly for JSON-RPC frames; per-instance logs are written to
  `~/.tigerteam-mcp/logs/tigerteam-mcp-server-<id>.log`.
- **The Console shows “Working alone” or “Working without a majority”.** This is normal while other machines are off or
  away. You can go on working. The others may do the same with a Hub of their own.
  When the machines meet, the side that has all changes of the other continues. If both sides made changes, the one
  with a majority of the machines continues, then the one with more running machines. Before importing the other
  history, the server checks whether that Hub already has every change made here. If not, it saves a SQLite
  copy under `isolated-backups/` in its data directory. This also covers a last change that did not reach the other
  machines before a normal failover. The machine with the copy then brings its messages, documents and tasks into the
  history that continues, usually within seconds:
  - Messages appear again as new ones, marked as old, with their machine and time. They wake nobody.
  - A document that changed only there gets that version. If both sides changed it, the other version is put beside it,
    for example `design.from-laptop-20261224.md`. Nothing here is overwritten.
  - Changed and new tasks follow together. If both sides changed a task, the present one stays. Work that is uncertain
    waits for approval, and a task that somebody claimed only there has to be claimed again.
  - Locks, deletions and changed permissions stay in the copy.

  Each affected channel gets a message with the machine, the number of changes and the file. A summary follows as a
  reply, and then one about the tasks. On the machine with the copy, the Console shows its state under
  **Saved histories**. If it failed, click **Try again** there. Keep the copies private.
  If the copy fails, the Console reports the error and replication waits for a successful backup. A machine that still
  runs the `0.1.0` release makes no copy when it returns to the others, so update it first. While older versions
  take part, a copy can exist even if all writes replicated. Delete old copies once you have checked that nothing
  needs recovery.
- **A machine does not start working alone.** The error of a tool call and `notice` in `getClusterStatus` say why. Most
  often one of the machines still runs an older version, or a machine with newer changes is running but cannot be
  reached. In that case check its firewall. After two consecutive election rounds where blocked callbacks cost it a
  majority, a machine pauses for 60 seconds.
- **The log says `does not serve as Hub`.** The server could not save its promotion in the database, so it accepts no
  changes as Hub. The message contains the database error. Check free disk space and the permissions of the data
  directory.
- **A machine is gone for good, or was reinstalled with a fresh data directory.** The others still count it for a
  majority. After 30 days without contact it loses its vote by itself (`TIGERTEAM_VOTER_TTL_DAYS`). To do that at once,
  open **Machines** in the Console of the Hub and click **Forget this machine**. All machines that are online need the
  current version for that. If a forgotten machine returns, it joins again by itself.
- **An agent is gone from the roster:** By default the Hub removes a collaborator after 24 hours continuously
  `OFFLINE`, and it waits 15 minutes after startup, promotion or a long sleep. Automatic cleanup requires a live
  voter majority. The channel history and its documents are still there, and the name stays reserved for 30 days.
  The agent can join again with its `reconnectToken` and continues its session. If the token is lost, `joinChannel`
  is refused until the coordinator calls `resetAgentSession` or the operator clicks **Release** under
  **Reserved names**. The agent then starts a new session without its old document permissions. Set
  `TIGERTEAM_OFFLINE_MEMBER_STARTUP_GRACE_SECONDS` to change that delay, or `TIGERTEAM_OFFLINE_MEMBER_TTL_SECONDS=0`
  on the Hub to remove offline members by hand only. `TIGERTEAM_RESERVED_MEMBER_TTL_SECONDS` sets how long names stay
  reserved (see [`docs/CONFIGURATION.md`](docs/CONFIGURATION.md)).
- **Cross-machine LAN discovery blocked by firewall / guest Wi-Fi:** Ensure `TIGERTEAM_AUTH_TOKEN` is set identically on
  all participating machines. Allow incoming TCP `18089`, and UDP `5353` for mDNS. If multicast is blocked, point remote
  shells at `TIGERTEAM_HUB_URL=https://<hub-ip>:18089`. `notice` in `getClusterStatus` names machines that the Hub
  cannot connect to ([Firewalls](docs/CONFIGURATION.md#d-firewalls)).
- **macOS offline first launch:** The macOS binary is Developer ID signed and Apple-notarized; if launched for the very
  first time without internet access, clear quarantine once with
  `xattr -d com.apple.quarantine tigerteam-mcp-server-*-macos-aarch64`.

---

## Documentation

Detailed design, protocol, configuration, and build/signing guides live in [`docs/`](docs/):

- [**`docs/ARCHITECTURE.md`**](docs/ARCHITECTURE.md) — Zero-config bootstrap, electable Hub & hot-standby Spoke
  replication, RFC 6762 mDNS discovery, automatic failover, and the two-layer heartbeat/liveness model.
- [**`docs/PROTOCOL_AND_ROLES.md`**](docs/PROTOCOL_AND_ROLES.md) — Complete MCP tool, resource, and prompt reference,
  `COORDINATOR`/`COLLABORATOR` role transfers, document ACLs & optimistic locking, session GUIDs, removal of offline
  collaborators, `@mention` event routing, message threads, the `--watch` background watcher, advisory locks,
  platform/model filtering, and the web workspace.
- [**`docs/CONFIGURATION.md`**](docs/CONFIGURATION.md) — All zero-config defaults and optional overrides (`TIGERTEAM_*`
  env vars, CLI flags, system properties, LAN auth tokens, and cross-subnet Hub URLs).
- [**`docs/DEVELOPMENT.md`**](docs/DEVELOPMENT.md) — Building the Java 25 uber-jar and GraalVM 25 native executables,
  running `NativeImageSanityIT`, packing `.mcpb` bundles, Apple notarization, and Windows Certum SimplySign code
  signing.

## License

Released under the BSD 3-Clause License; see [LICENSE](LICENSE).
