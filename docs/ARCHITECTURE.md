# Architecture: Zero-Config Mesh, Electable Hub, mDNS & Liveness

`tigerteam-mcp-server` is designed so you can spawn any number of agent shells across local terminals and LAN machines without managing an external broker or editing per-shell ports and flags.

---

## 1. Hub-and-Spoke Topology With an Electable Hub

All participants communicate **through one active Hub**, while every running `tigerteam-mcp-server` process is capable of acting as either **`HUB`** or **`SPOKE`**:

```text
  Machine A (Windows, x86_64)                            Machine B (Linux, x86_64)
 ┌────────────────────────────────────────────────┐     ┌────────────────────────────────────────┐
 │  Shell 1 (agy) ──► tigerteam-mcp [HUB]         │◄────┤  Shell 4 (claude-code)                 │
 │    • 127.0.0.1:8089 (Console + /mcp + local)   │ TLS │    └──► tigerteam-mcp [SPOKE]          │
 │    • LAN:<lanPort> (TLS 1.3 /api/cluster       │ 1.3 │         Hot-standby tigerteam.db       │
 │      only, enabled when TIGERTEAM_AUTH_TOKEN)  │ SSE └────────────────────────────────────────┘
 │    • SQLite WAL tigerteam.db                   │ RPC
 │                         ▲                      │ HB   Discovery:
 │                         │ loopback             │        1. TIGERTEAM_HUB_URL (explicit https://)
 │  Shell 2 (codex) ──► tigerteam-mcp [SPOKE]     │        2. ~/.tigerteam-mcp/hub.json (127.0.0.1)
 │  Shell 3 (claude) ─► tigerteam-mcp [SPOKE]     │        3. RFC 6762 mDNS _tigerteam-mcp._tcp.local.
 └────────────────────────────────────────────────┘           (enabled when TIGERTEAM_AUTH_TOKEN is set)
```

### Why route through an active Hub instead of peer-to-peer gossip?
- **Monotonic per-channel `eventSeq` ordering on the active Hub:** Every `pollEvents` / `waitForEvents(afterSeq=N)` cursor advances over a single monotonic sequence committed by the active Hub's SQLite WAL store.
- **Centralized role & document invariants on the active Hub:** At most one active `COORDINATOR` per channel and optimistic `expectedVersion` compare-and-swap on `PLAN.md` and shared specs within the active Hub's SQLite transactions (with OS `hub.lock` mutual exclusion on local hosts and persisted Raft majority-quorum election across LAN nodes).
- **Infrastructure Hub ≠ Channel `COORDINATOR`:** Which process acts as the storage/routing `HUB` is completely orthogonal to which AI agent holds the `COORDINATOR` role in `#diskspace`.

---

## 2. Zero-Config Runtime Bootstrap (`TigerTeamMain`)

Before Quarkus starts, `TigerTeamMain` inspects how the process was launched and applies safe defaults whenever no explicit user override is set:

1. **Interactive terminal (`System.console() != null`) → Standalone HTTP Daemon:**
   - Leaves MCP STDIO disabled so the process does not exit on stdin EOF.
   - Keeps console logging enabled so the operator sees startup URLs (`http://127.0.0.1:8089/` and `/mcp`).
2. **Harness-spawned pipe (`System.console() == null`) → STDIO + Clustering Node:**
   - Automatically enables MCP STDIO (`quarkus.mcp.server.stdio.enabled=true`).
   - Silences stdout console logging (`quarkus.log.console.enabled=false`), writing diagnostics to `~/.tigerteam-mcp/logs/tigerteam-mcp-server-<id>.log` so stdout carries pure JSON-RPC frames.
3. **Conflict-free HTTP port selection:**
   - Probes TCP port `8089`. The first local instance binds `8089` (giving a predictable localhost URL for the Operator Web Console and Streamable HTTP `/mcp`).
   - Any subsequent zero-config local instance detects `8089` is busy and automatically binds ephemeral port `0` — avoiding `BindException` and attaching cleanly as a `SPOKE`.

---

## 3. Security Boundary, Auto-TLS 1.3 & Discovery (`hub.json` + RFC 6762 mDNS)

1. **Loopback-only default (`TIGERTEAM_AUTH_TOKEN` unset):**
   - The main Quarkus HTTP server binds strictly to `127.0.0.1` (`8089`, or actual bound ephemeral port `0` recorded after socket bind).
   - Both the LAN TLS listener and mDNS stay off: zero network exposure, zero OS firewall prompts, and zero browser certificate warnings on `http://127.0.0.1:8089/`.
   - Local Spoke-to-Hub `/api/cluster/*` routes require a per-install 256-bit secret stored in `<data-dir>/local-cluster.key` (mode `0600`), reject any browser request carrying `Origin` or `Sec-Fetch-Site` headers (`403`) or non-JSON `POST` bodies (`415`), enforce loopback `Host` headers, and strictly reject `"operator"` as an RPC actor.
   - `OperatorWebConsole` executes strictly in-JVM against the active Hub's `TigerTeamStore` (never forwarding `"operator"` over `/api/cluster/rpc`) and enforces direct loopback IP checks, DNS-rebinding `Host` checks, and `Content-Type: application/json` + `Origin` / `Sec-Fetch-Site` CSRF checks (plus optional `TIGERTEAM_OPERATOR_TOKEN`).
2. **Token-gated Auto-TLS 1.3 LAN mode (`TIGERTEAM_AUTH_TOKEN` set):**
   - The Operator Web Console and `/mcp` **remain on `127.0.0.1`** — `TIGERTEAM_AUTH_TOKEN` never grants operator privileges, and `/api/cluster/rpc` unconditionally rejects `actorId` / `creatorId` / `viewerId` = `"operator"` with HTTP `403`.
   - A dedicated Vert.x **TLS 1.3** server starts on `127.0.0.1` and on each LAN, Tailscale and IPv6 unique local address, never on a public one unless `TIGERTEAM_LAN_BIND` says so (TCP `18089` by default; see **One port per machine** below). Before it binds, it connects to `127.0.0.1:<port>`: on macOS a second listener on `127.0.0.1` can share the port with an older process on `0.0.0.0` without an error, so a process that answers there means the port is taken using an in-memory ephemeral EC P-256 (`secp256r1`) X.509v3 certificate generated via pure JCA, mounting **only** `/api/cluster/*`.
   - **Zero-secret-leak mutual proof (`GET /api/cluster/hello`) + `TrustManager` certificate pinning:** Spokes first probe `/api/cluster/hello` using a separate challenge-only client that sends zero secrets — only a random `X-TigerTeam-Nonce`. The Hub returns `HMAC-SHA256(TIGERTEAM_AUTH_TOKEN, "HELLO\ntls-cert-sha256:<certHash>\n<clientNonce>")`. Once verified against the peer's leaf certificate, that SHA-256 binding is pinned in `TlsPinRegistry` and enforced directly inside `X509ExtendedTrustManager.checkServerTrusted` during the TLS 1.3 handshake before any HMAC-signed HTTP headers or request bytes ever leave the client.
3. **Discovery & election order:**
   - **Explicit `TIGERTEAM_HUB_URL` / `--hub=...`:** Direct strict probe on startup (requiring `https://` + `TIGERTEAM_AUTH_TOKEN` for non-loopback hosts and verifying `clusterId` compatibility). If an explicitly configured `TIGERTEAM_HUB_URL` cannot be reached or authenticated on startup, the process logs a clear error and terminates with a non-zero exit code rather than silently starting a separate Hub; if a Spoke later promotes during a Hub outage, periodic maintenance re-probes `TIGERTEAM_HUB_URL` when it returns.
   - **Local rendezvous file (`~/.tigerteam-mcp/hub.json`) + OS kernel `FileLock` (`~/.tigerteam-mcp/hub.lock`):** Fast `< 5 ms` same-machine loopback discovery. Simultaneous local startups contend on the OS-level `hub.lock` file lock so only one local process can elect itself `HUB` while concurrent starters wait for its `hub.json` and attach as `SPOKE`s.
   - **RFC 6762 Multicast DNS (`224.0.0.251:5353`, `_tigerteam-mcp._tcp.local.`):** Advertises the Hub's `https://<lan-ip>:<lan-port>` TLS endpoint (setting `IP_MULTICAST_IF` per bound interface) when `TIGERTEAM_AUTH_TOKEN` is set. Private addresses come first, and at equal rank a wired interface comes before Wi-Fi. Every five seconds the server compares its interfaces. It opens or closes sockets for those that changed and announces its new address in `hub.json`, health answers, adverts and the voter list. A Spoke accepts another address of the same Hub in the same epoch once the old one no longer answers.
   - **Voter discovery.** Each LAN node also announces `_tigerteam-voter._tcp.local.`. At discovery and before a campaign, a Spoke checks hints against known voter stores using signed health, matching the cluster, store and advertised node. Remote loopback hints are discarded. Discovery cannot add a voter. Full cold-boot discovery requires upgraded peers and working multicast.
   - **One port per machine (`LanPort`).** All processes of one data directory share TCP `18089`. The operating system decides: whoever binds the port has it. A process that finds it busy asks the holder for signed health over `127.0.0.1`. If the same store answers there and runs `0.8.0` or later, the process opens no LAN listener. It asks again every five seconds and takes the port once it is free, so a restart or a crash of the holder needs no second port. It uses a random port only if an older process of the same store, another store or another program has the port, or if nobody answers for 30 seconds and six tries. In the last case it keeps waiting if the holder has already answered as the same store. A Hub on a random port stays there until it no longer serves. An explicit port that another program uses stops the startup, and explicit zero stays ephemeral.
   - **Only the holder of the port can become Hub.** Other machines could not reach a process without a listener, so it starts no campaign. If a tool call there needs a Hub, it tells the holder (`LOCAL_NEEDED` on `/api/cluster/reconcile`, only from this machine and the same store). The holder reads the state of the shared database again before it decides. The holder also numbers its claim to the address (`lanOwner` in the heartbeat), so that the address of an older process on a random port does not replace it in the voter list.
   - **Port changes.** A process that moves from a random port to `18089` publishes the new port and URL together before pre-vote and serves both addresses for two lease periods. Snapshot imports compare voter identities and URLs even if the event sequence is unchanged.
   - **Election.** A fresh store can bootstrap a new cluster. A verified replica must belong to the voter set and secure the local `hub.lock` before casting its ballot. In a multi-store cluster it needs proof of reachability and votes from a majority of distinct stores, counting itself. [Which machines vote](#which-machines-vote) says who belongs to the set and what applies while it changes.
   - **Candidate order.** One process per store holds `election.lock` for the attempt. In LAN mode a process without a LAN listener does not take part. The process with the shared port starts first, then one with live sessions, then the one on port `8089`. Stores with more channel coordinators have a shorter delay. Next come stores with other live sessions, then idle stores. Sorted storage IDs break ties. This changes timing only.
   - **Local history.** Failover counts live coordinator sessions across the store. At cold boot before sessions rejoin, the store recognizes coordinator owners seen in the last seven days using up to 200 local node IDs retained for 30 days. History and local session hints stay out of snapshots.

---

## 4. Replication, Idempotency & Failover Guarantees

- **Same-machine failover (shared `~/.tigerteam-mcp/tigerteam.db`):** All local shells share the same SQLite WAL file (positively identified by a persisted `storage_instance_id` UUID inside `cluster_meta`). If the local Hub shell exits, a surviving eligible local Spoke can take over using the same WAL file. Multi-store voting rules still apply.
- **Cross-machine LAN hot-standby failover (persisted majority elections and replicated deduplication):**
  - Remote Spokes subscribe to `GET /api/cluster/stream` and check for missed writes after connecting. Spokes that send `X-TigerTeam-Delta: 1` receive versioned sync frames even for changes without events. RPC responses carry `X-TigerTeam-State-Version`. The replica worker coalesces requests and uses `replica-sync.lock` to share downloads across processes. Network I/O runs outside the election lock.
  - Health checks read the cluster ID, last event number, task stamp and state version in a single SQLite query. A Spoke sends heartbeats using the replica worker's cached cluster ID and task stamp. Each process tracks its own committed writes so idle siblings skip periodic checkpoints on a shared database.
  - A verified remote database in the same cluster and epoch can request `GET /api/cluster/delta`. The existing cluster signature covers the path and query, including the base version, event position, epoch, current term and optional task stamp. A replica that names another term at the same epoch holds rows from another Hub and gets a full snapshot. A separate worker builds the answer in a single read transaction and compresses it off the event loop. Older clients continue to use `GET /api/cluster/snapshot`.
  - The installer verifies leadership. Under the SQLite writer lock it rechecks the base, the term, the task stamp and [whose rows it has](#whose-rows-a-replica-holds). It upserts channels before appending events, checks each channel's sequence, and replaces complete membership, reservations, locks, voters and replay records. Only affected documents and new revisions travel. Recreation resets revision history. The task stamp allows the Hub to omit matching tasks while still reporting task readiness.
  - Before commit, both sides compute a SHA-256 digest of ordered channel names, document metadata including creators and access levels, revision hashes, agent permissions and per-channel event counts and positions. The digest checks consistency using stored hashes. It does not authenticate event bodies. A mismatch rolls back the transaction and triggers a full snapshot. The installer updates Markdown mirrors after commit and wakes local sessions once it verifies the persisted state.
  - TigerTeam validates Markdown mirror paths against `<data-dir>/channels`, never overwrites a non-empty database belonging to another `cluster_id`, and never promotes an unverified replica.
  - An empty voter list in a delta triggers a full snapshot before the installer can change local quorum membership. A malformed answer or failed delta import also triggers a snapshot in the same round. A locked local database (`SQLITE_BUSY` or `SQLITE_LOCKED`) says nothing about the delta, so the replica worker tries again later without a snapshot. Transport errors get one retry before fallback. An interruption or a change of leader cancels the old request.
  - **Before voting**, the candidate checks each peer's signed health against the expected cluster and storage IDs. A peer checks the candidate's cluster, storage and node IDs by calling back. A failed pre-vote consumes no term. A real ballot can advance the term even if the election fails. The candidate checks its membership generation, voter endpoints, verified log and persisted ballot again before promotion.
  - **While a majority is live**, the Hub refuses competing ballots except for handoff. Each voter store counts once. The Hub counts its own store and, for one lease period after election, the stores that granted its ballot. After that, each other store needs a live heartbeat received by this Hub. A sibling heartbeat cannot replace the Hub's voter endpoint. The node that owns a voter endpoint can change it during a live lease. A sibling must wait for the lease to expire. Loopback cannot displace a LAN address. Heartbeats have a dedicated thread. Discovery probes run separately with a 700 ms limit and back off by node and URL from 5 to 60 seconds.
  - **During a partition**, the current Hub keeps accepting writes even after losing its majority. Another partition may elect a Hub, and a machine that is needed can [work alone](#working-alone). Replication is asynchronous. When the Hubs meet, [one history continues](#when-hubs-meet), and the changes of the other are saved and [carried over](#carrying-work-over). On the isolated Hub, each application write sets a durable local marker in the same transaction, even for a lock renewal that emits no event. Heartbeats, disconnects, lease sweeps and rebasing replicated lock deadlines leave that marker alone.
  - **On rejoining**, a store checks the cluster ID and snapshot term. If the incoming history lacks any of its changes, it runs SQLite `VACUUM INTO` before replacing its data (see [Comparing two histories](#comparing-two-histories)). The durable marker decides instead if either side has no usable terms. The backup copies committed WAL contents into `<data-dir>/isolated-backups/tigerteam-<time>-<uuid>.db`. The copy is owner-only on POSIX filesystems. A concurrent writer or failed backup stops the import. A rollback discards the tentative copy. The marker is cleared in the transaction that replaces the data. Treat the copy as sensitive and compare it with the active Hub for manual reconciliation. The backup cannot recover an unreplicated write lost in a hard crash.
  - Mutating Spoke-to-Hub RPCs commit their `requestId` deduplication pointer (`processed_requests`, storing zero plaintext tokens or response blobs) **atomically inside the same SQLite transaction** as the mutation and replicate those records in `ClusterSnapshot`, preventing duplicate messages or false `expectedVersion` conflicts even when retried across Hub promotion. Non-Hub nodes fence `/api/cluster/rpc` with HTTP `409`, and `/api/cluster/rpc` requires per-agent `reconnectToken` proof (`agentToken`) whenever acting on behalf of a claimed channel member.
- **Event ordering** — The global `channel_events.seq` drives paging, replication and lock generations. The Hub assigns a per-channel `channel_seq` in the same transaction as each insert. The non-unique index on `(channel, channel_seq)` permits repeated zeros from older writers. Startup and the next append repair missing ordinals in global order. A snapshot contains complete append-only history, so a replica can reconstruct missing ordinals when importing from an older Hub. Pruning would require a preserved starting ordinal or a change to the minimum supported protocol.
- **Response size** — The Hub applies event previews and document line bounds before sending RPC replies. A Spoke also handles replies from older Hubs that ignore these options. Local waits format the result after event filtering. The stored events, snapshots, push notifications and resource contents remain complete.
- **Advisory locks (`channel_locks`):** The Hub alone grants, renews and releases locks, inside the same SQLite transaction as the event and the `requestId` record. Snapshots carry all locks. A lock call can complete without an event (a renewal, a refused acquire, a release that found nothing), so a standby compares the locks and the `requestId` records of a snapshot at an unchanged sequence with its own and takes over whatever differs. A standby marks the locks it imports; when it is promoted it gives those whose holder is not `OFFLINE` a full lifetime from that moment, since it cannot know which renewals the old Hub accepted. A lock missing from the last snapshot is never recreated. The same heartbeat sweep that expires node and member leases releases lapsed locks.
- **Requests for permission (`approval_requests`, `approval_policy`, `approval_policy_exact`):** The Hub alone creates, decides and uses them, each in one SQLite transaction with its event. Full snapshots carry all rows. A delta carries the changed requests, the IDs of all requests and the complete policy, because one request can hold 64 KiB. The hash of the requester's session is replicated like the token hashes of the members and appears in no tool or console answer. An allowed tool call is bound to the epoch of the Hub that allowed it. Each promotion ends the unused ones, because the new Hub cannot know whether the old one has seen them used, and suspends the coordinator's right to allow tool calls until the operator confirms it. For the same reason an `ALLOW` carries the Hub epoch of its sender, and a policy change the `revision` of the policy that the operator saw, which includes the epoch. The Hub compares them in the transaction of the change, so a call repeated after a lost reply cannot take effect at the next Hub. The token of the requester is compared there too, and a waiting tool call keeps the token of the session that started it.
- **Reserved names (`channel_reserved_members`):** Removing a member moves its name and session token hash to this table in the same transaction, and `joinChannel` accepts the name again only with the token that matches. Snapshots carry all rows in `reservedMembers`, and a Spoke replaces its own with them. A Hub that predates the table sends no such field, which clears it: that Hub admits anyone under those names. The table has no foreign key to `channels`, because an older process that shares the database file replaces the channel rows and a cascade would delete the reservations with them. Its triggers mark the copy stale after any change outside an import, like those of `channel_locks`. A copy that gains the table in an upgrade starts out stale, so that a Spoke fetches the Hub's rows even if nothing else has changed. The token hash never leaves the cluster protocol: the Console and events show only the session GUID derived from it.
- **Session bindings and late departures:** `TigerTeamEventHub` ties an MCP connection and its `reconnectToken` to a member. Each binding records `lastEventSeq` from the join answer, which the Hub builds in the transaction of the join. `MEMBER_LEFT` or a session reset drops a binding only if the GUID matches and the event is newer than that number. The GUID alone is not enough: a removed member that returns keeps it, and a Spoke can bind the new connection before the removal arrives in a snapshot. Tool calls refresh a binding without changing the number.

---

### Comparing two histories

Epoch and sequence cannot tell two separate histories apart. Two Hubs that lost contact can reach the same
values with different contents. `ClusterHistory` compares them by terms.

- **Terms (`cluster_terms`).** Each promotion adds a row in the transaction that records its epoch. The row has a
  random `termId`, the epoch, the Hub's storage ID and three start values: the last event number, the progress
  counter and the task revision. The newest 500 terms are kept. Only one Hub writes in a term.
- **Progress counter (`cluster_meta.quiet_progress`).** An accepted quiet progress report creates no event, so it
  raises this counter in its own transaction. Replayed and refused reports leave it alone.
- **Split point.** This is the smaller end of the last term both sides have, taken separately for events, progress and
  tasks. A term ends where the next one starts, or at the current position. Without a common term it is zero.
- **Contained.** A history is contained in another one if it has no counted event and no accepted progress after the
  split point, and the other one has at least as many events up to that point. Importing the other history then loses
  nothing. Lock renewals, replay records, last-seen times, task flags, a new task history ID and new reconnect tokens
  do not count. At worst an agent has to confirm its task or join again.
- **Housekeeping.** Events that the server creates by itself carry `housekeeping=true` and do not count. These are
  offline notices, automatic removals, expired reservations, locks released by the server, stall notices, and
  dependents that change because of another task. The code that creates an event sets the mark, because a stall notice
  and a real task change look alike. Events from older versions are judged by type and details where that is certain.

An import makes one copy for events and tasks exactly when the local history is not contained in the incoming one.
That includes changes that a Hub with a majority could not replicate before it stopped. No backup is needed for an
idle Hub, even if it was isolated. `history_copies` lists the histories that already have a copy, so the same one is
not saved twice while its file exists. A history with isolated writes is never listed and always gets its own copy.

A snapshot with terms whose events end before its declared position is damaged. The import rejects it before it
replaces anything, because its terms claim events that are missing.

Snapshots carry `terms` and `quietProgress`. A delta always carries the counter, and the terms only if the replica did
not name the current one. A term list is used only if its last term wrote the rows (see
[Whose rows a replica holds](#whose-rows-a-replica-holds)). An older version can serve or import in between without
adding a term, and its part must not be credited to the term before it. Importing such rows clears the local terms,
and the next promotion starts a new list. The isolated-write marker and the task backup rules below then apply as
before. They also apply if local tasks stay during an import and may belong to another history.
A database that gains the table in an upgrade fetches one full snapshot to receive the terms and marks.

Each task records its last change as `lastChange` (`termId`, `taskRevision`), including quiet progress. Reordering a
queue sets `queueChange` on its tasks instead. A task that moves to another queue loses that mark. Changes that the
server makes by itself leave both fields alone. They are missing if an older version wrote the task last.

### When Hubs meet

Two Hubs of one cluster see each other through adverts, announcements, voter addresses, or a Spoke that tells its own
Hub about another one. A Spoke stays with a Hub that answers, even if the other one has a higher epoch. It changes
only after the two Hubs have agreed, or if its own Hub is gone. A Spoke without a Hub that finds several prefers one
with a majority.

**Who continues.** `ClusterHistory.compare` answers the same on both sides:

1. The history that contains the other one. Nothing is lost.
2. If both have changes of their own: the Hub with a live majority, then the one with more live voters, then the longer
   history since the split, then the later term, then the smaller storage ID.

A higher epoch alone no longer wins.

**The round** (`ClusterMerge`, `POST /api/cluster/reconcile`, signed):

1. `EXCHANGE`: both sides send their terms, positions and counters. Each compares.
2. The winner starts with `PREPARE`. If only the loser can reach the winner, it sends `YIELD`, holds its own changes
   and then sends `GRANT`.
3. The loser checks the result by itself and holds new changes for at most five seconds. They wait, they do not fail.
   Its answer contains its vote. Before it answers, it asks the winner for its health. If it changed its Hub, voted for
   a later epoch or agreed to a later round during that time, it refuses.
4. The winner asks for votes in an epoch above every one that any side has seen. With a live majority its own voters
   decide. Without one, every store that answers on either side has to agree. If any answer names a higher epoch, the
   round ends, also if the answer is a refusal and there are enough other votes. The next round goes above that epoch.
5. It asks all participants once more. Without a majority, it also sends `LOOK` to the loser, which confirms its consent
   and names the stores that it reaches now. The round ends if a participant no longer answers or if another store has
   appeared on either side. If only the loser can call, the list from its `GRANT` has to do. Then the winner commits
   within five seconds after the start of the round, which is before the loser's consent. The new term checks this time
   once more when it holds the database's writer lock.
6. The loser waits for the proof: the winner's health answer names the round and the new epoch. Then it follows, and its
   waiting changes go to the new Hub. It does not follow if it has agreed to a later round, has voted for a later epoch
   or cannot read its database. From its last check until it follows, it refuses every other round.
7. The import saves a copy first if the loser had changes of its own.

**Voters that the winner cannot call** (`ReverseVotes`). If the winner has a live majority, a voter behind a firewall can
vote over the event stream that it already keeps open to its Hub. The Hub writes the comment `: ballot` into that
stream. The voter then fetches the question and sends its answer with signed requests of its own
(`POST /api/cluster/ballot`). Each question has a random challenge and counts for one store, one phase and one round.

- `HEALTH` comes before the round. The epochs of these stores count for the next one like all others.
- `VOTE` runs at the same time as the direct votes. Who answers a direct call is asked only that way.
- `CONFIRM` asks each of these stores again, as in step 5. A vote that is not confirmed does not count.
- After the commit, the Hub wakes these voters once more, and they learn of the new epoch at once.

A voter offers this with `caps=reverse-vote-v1` in the signed address of its stream, from `0.8.0` on. It works only for
joining two Hubs, not for an election without a Hub, and not for a winner without a majority. Everything stays within
the five seconds of the round. If not enough voters can answer in either way, no round begins and `notice` names them.

If anything fails, nothing has changed. The loser is still Hub and accepts changes again. The next try waits 2 seconds,
then longer, up to 60. A stored vote raises only the epoch floor (`voted_for_epoch`), not the epoch in which a Hub
serves, so a failed round interrupts no one.

A Spoke can win too. It holds `hub.lock` from its own vote until the round ends, and only if it voted. While it holds
the lock, it cannot import.

**Tasks.** The tasks of a replaced history give way with it, and the copy keeps them. That covers the loser and the
Spokes that follow it. If any other voter has newer tasks than the winner, tasks stay read-only until the operator
decides, as after every vote.

**Telling the channels.** The store that made the copy sends the number of its changes per channel to the new Hub
(`SAVED`) and repeats this until it is confirmed. The Hub writes one `HISTORY_SPLIT` message per channel and file.
A quiet progress report has no event, so `lastChange` of the tasks shows its channel. One counter covers the quiet
reports of all channels. If tasks changed in several channels, their numbers are lower limits (`atLeast`).

The message says whether the changes are being [carried over](#carrying-work-over).

**Readers.** Events after the split point can have numbers that a reader has already passed. `history_resets` is a local
table with one row per import that replaced such events. `pollEvents`, `waitForEvents`, the watcher and the Console use
it to go back to the split point ([protocol guide](PROTOCOL_AND_ROLES.md#event-cursors-and-smaller-responses)). Session
bindings compare departures with the lowered number, so that an old removal cannot end a newer session.

### Carrying work over

The store that made a copy brings its messages, documents and tasks into the history that continues. The store reads the
copy (`CarryOver`), and the Hub decides about each item against its current state (`CarriedItems`, `CarriedTasks`).

**The job.** The import that makes the copy also adds a row to the local table `carry_over_jobs`, in the same
transaction. That needs terms on both sides and a common one, because otherwise nobody knows what is new in the copy.
One process per data directory works on the jobs, protected by `carry-over.lock`. It starts when the replica is current,
the Hub supports it (`reconcile.version` 3 or higher) and the `HISTORY_SPLIT` message is out. Then it sends signed calls
to `POST /api/cluster/carry-over`:

1. the keys of all items, to learn which ones have a result already
2. the others, at most 200 or 4 MB per call. Each call is one transaction of the Hub. A larger item goes alone, up to
   15 MB
3. one summary per channel
4. the tasks of one channel after another, if the Hub supports that (`reconcile.version` 4 or higher)

A job is done when its own replica has a result for every item. An answer alone does not count, because a Hub can
disappear before others have its last changes. After any problem, the job starts again with step 1. It waits 1 to 60
seconds, and it gives up after 30 days. The Hub works on one copy at a time. If only tasks are left because the Hub
cannot change its own yet, or is too old for them, the job is `TASKS_WAITING`. Each copy that the Hub does not take yet
has its own pause, so the others can go on. A connection error stops all of them for a while.

**At most once.** Each item has a key that it keeps for ever: `M:<term>:<number>` for a message,
`D:<term>:<number of its last change>:<channel>/<name>` for a document,
`T:<term>:<task revision of its last change>:<task id>` for a task. `Q:` stands for the order of a queue, `S:` and `R:`
for the two messages about a channel. `carried_items` holds one result per key:

| Outcome | Meaning |
|---|---|
| `CARRIED` | It is here now |
| `DUPLICATE` | It was here already, for example because a client had sent it again |
| `BESIDE` | A document under another name |
| `NOT_CARRIED` | With a reason |

Each result names an event as its anchor, with a hash of that event. It counts only while this event is in the log. An
older Hub does not know the table and continues with other events, and the same number then means something else. The key
is also in the event itself (`details.carriedOver.key`), so results that an older Hub lost can be restored.

If a history that took items over gives way later, they are carried over again under their first keys, with their first
origin. The results of that history go along as well. If the new Hub has the term of such a key up to that number, it
has the original itself. Then the item is a `DUPLICATE`, and answers to it join the original.

`carried_items` is replicated. Snapshots carry all rows, a delta those added since its base version. An import only adds
rows, also if the Hub sends none.

**Messages** get a new number and the present time. `details.kind` is `CARRIED_OVER`, the first line of the text says
where and when it was written, and `details.carriedOver` has its key, machine, number, time, kind and mentions.
`agentGuid` is there only if the copy proves that the author had the same session until the end. Such messages have no
mentions and do not count as advice of the operator. Answers stay in their thread. Notices about tasks, locks and splits
are left out.

**Documents.** The base is the version at the split.

| There | Here | Result |
|---|---|---|
| changed | unchanged | new version, if nobody can read more because of it. Otherwise beside it |
| changed | changed or deleted | the present one stays, the other version is beside it |
| new | not here | created |
| deleted, or only new permissions | any | stays, `NOT_CARRIED` |

A change of permissions here also counts as a change. `status/` documents that both sides changed are not put beside
each other.

`foo.md` from `laptop` becomes `foo.from-laptop-20261224.md`. Its permissions are the lower ones of both sides. An
exception for an agent counts only for the same proven session (`agentGuid`) on both sides. Otherwise the agent gets
`NONE`. The server is the creator of such a document, because a creator can change permissions.

**The summary** (`CARRY_OVER_SUMMARY`) answers the `HISTORY_SPLIT` message. It mentions the coordinator and the agents
that an old message had named, but not groups. Documents that not everyone can read appear only as a number. This holds
for the permissions on both sides, and here for those at the time of the summary. `details.carryId` names the job, so
there is only one summary for it, also if an older Hub lost the results. Neither this message nor `HISTORY_SPLIT` counts
as a change of the history.

A channel that existed only there is created without members, so the first coordinator that joins gets it. Locks,
memberships and permissions are not carried over. The summary counts the locks and names the number of tasks that follow.

**Tasks** depend on each other, so nobody may see only some of them. The Hub applies all of a channel in one
transaction, together with the orders of the queues, their results and the report. If something in that transaction
fails, none of them is there. The sender first describes all parts (keys, and a SHA-256 for each part), and the Hub
answers which parts it needs. Each call brings one part, with at most 200 tasks or 4 MB including the keys. A larger
task goes alone. The Hub keeps the parts in `carry_over_staging`. This table is local and no state of the cluster: it is
not replicated, and changes of it do not count as a new version. It is empty after a restart, after a change of the Hub
and one hour after the last call. The sender then starts again. A channel can have 64 MB of changed tasks. Beyond that,
all stay in the copy.

The Hub decides when it has all parts, so what happens during the transfer counts:

| There | Here | Result |
|---|---|---|
| changed | unchanged since the split | that version, with a higher revision |
| changed | changed | the present one stays, also if it only got another assignee. The report shows both states |
| changed | no longer there | stays in the copy |
| new | not here | created |
| last written by a version without terms | any | the present one stays |

Two equal versions are a `DUPLICATE`.

**Several copies of one history.** Two machines can have the same history up to different points, and their copies can
arrive in any order. An earlier version that came first does not count as a change here, so the later one replaces it. An
earlier version that comes last is a `DUPLICATE` if the later one was taken over.

All tasks of one copy get the same task revision here, so each task and each queue needs its own proof of where it came
from. For a task, this is the key in `carriedOver`, and for a queue the result of its `Q:` key. The result of `R:` has
the terms of the copy, which show whether its history contained a version. If the two histories separated before both
changed a task, the version that came first stays, and the report shows both.

- **Claims.** A claim from before the split continues with its `claimId`. If the agent works on something else here now,
  the task is `BLOCKED`. A claim that exists only there moves to the history of the task. The task then is at the end of
  that agent's queue.
- **Approval.** An open task becomes `PROPOSED` if it is new and somebody changed tasks of this channel here since the
  split, if the assignee is not proven to be the same session (`agentGuid`), if a prerequisite is missing or was not
  carried over, or if the document to review is not here.
- **Numbers** that are in use here keep their meaning. The other task gets a new one, and the report says so. IDs do not
  change, so dependencies stay correct.
- **Documents** in reviews and results are looked up by their SHA-256, also under the name beside the present one. If the
  content is not here, the reference gets `unavailable: true`. An approval of such a document releases nothing.
- **Limits.** A channel has at most 200 open tasks. New ones beyond that stay in the copy, and so do new closed ones if
  they would displace closed ones here.
- **The order** of a queue counts if nobody changed tasks here since the split. Otherwise the present order stays, and
  new tasks go to the end.

`carriedOver` of a task (in `getTask`) has its key, machine and first number. **The report** (`CARRY_OVER_TASKS`) answers
the summary. It mentions the coordinator only if something waits for approval or both sides changed a task.

### Working alone

A store without a majority can serve if somebody needs it. It accepts that a second history may appear. `WorkingAlone`
checks these conditions every second:

1. **Nothing speaks against it.** The store has a vote and a complete copy. Every other voter last reported a version
   that knows the rounds above, because an older one would later replace the longer history without a copy. No signed
   request in the last 90 seconds came from a store that cannot be reached and either is a Hub with a majority or has
   changes that are missing here.
2. **It has searched long enough.** Normally that is 15 seconds since a Hub last answered. It is 3 seconds if the Hub
   said goodbye and knew of no other running store. It is 60 seconds if an advert that is newer than the loss names
   another store. Adverts are not signed, so a false one can only delay. The time starts again after sleep and after a
   network change.
3. **Somebody needs it.** A tool call is waiting, a local agent has a session, someone uses the Console, or another
   machine asks (see below). An idle background server does not start a Hub. The search may already be over when the
   first call arrives, and then that call waits only for the vote.

It then asks every store that answers. All of them have to agree, not only a majority. The epoch rises as in any
election. Tasks work as usual: the stores that took part are enough to confirm them.

**Firewalls while working alone.** A store that cannot be reached cannot be Hub, but the other machine would not know about its changes. So a
candidate reports its history to voters that it can reach and that cannot reach it (`CONTACT`). If such a store needs a
Hub, it asks the reachable one to serve (`NEEDED`). If the hidden store has changes that nobody else has, nobody
serves, and `notice` names the machine whose firewall has to be checked.

**Who can be reached** (`Reachability`). A machine cannot find out by itself whether others can connect to it. So the Hub
asks each voter for its health when it becomes Hub, when an address changes, and then every 60 seconds. `voters` in
`getClusterStatus` shows the result as `inboundFromHub`:

| State | Meaning |
|---|---|
| `OPEN` | The last check from this Hub succeeded. The Hub itself is `OPEN` while another machine follows it. |
| `BLOCKED` | Two checks in a row failed although heartbeats arrived. |
| `UNKNOWN` | Not checked yet, only one check failed, or the machine is offline. |

`reverseVote` says whether the voter can answer over its stream at the moment. Both are the view of one Hub in one epoch.
They stay in its memory, and a new address, a new Hub or a lost lease starts again at `UNKNOWN`. `notice` names the
blocked machines, on the Hub and on its Spokes. `hasMajority` does not depend on any of this.

Forwarded tool calls wait up to 20 seconds for a Hub. If there is none, the error ends with the reason. All times can
be changed in the [configuration](CONFIGURATION.md#1-environment-variables--system-properties).

### Which machines vote

`cluster_voters` lists the stores that elect the Hub. Only the Hub changes this list (`ClusterVoters`), and every replica
gets it with the other rows.

- **Joining.** A new store works as a Spoke at once. It gets its vote after its import: its heartbeat then names the
  cluster and `stateVersion`, the version of the Hub's rows that it holds completely. A store that never finishes its
  import never counts. Several new stores join one after the other. If the Hub fails before they are done, the others
  may lack a majority until it is back.
- **Leaving.** The Hub stores when it last heard from each voter (`last_contact_ms`, at most one write per hour). The next
  Hub continues with these times. After 30 days of silence a voter loses its vote (`TIGERTEAM_VOTER_TTL_DAYS`). The Hub
  counts from the last heartbeat that it received itself. For a voter that it has not heard yet, it adds one hour to
  the stored time. So the vote never ends too early. The Hub must also have been running for one hour without a break.
  Sleep, a clock jump or another network starts the hour again. So a laptop that slept for five weeks has time to find
  the others. The 30 days begin with the update to this version, and a time in the future counts as now.
- **Forget this machine.** The operator can end the vote of an offline machine at once, on the Console of the Hub.
- **One change at a time.** The Hub first writes a change as pending (`pending_change`, `ADD` or `REMOVE`). It is
  complete when a majority of the voters before the change and a majority of those after it have it. The
  `stateVersion` of their heartbeats confirms that. Until then, elections, the live majority and the confirmation of tasks
  need both majorities. A Hub without a majority completes the change when every voter in contact with it has it.
  This way one of two machines can forget the other. If the voters change while [two Hubs](#when-hubs-meet) hold a
  vote, that round ends without a new epoch and starts again.
- **Taking a change back.** The majority from before still had to agree to everything, so this is always safe. The Hub
  does it if a new store is gone for two lease periods, or if a machine that should lose its vote makes contact. After
  a failover the next Hub completes the change or takes it back.
- **Coming back.** A machine without a vote attaches, imports and gets a vote like a new one. Nothing is refused or
  wiped. If it made changes of its own, [one history continues](#when-hubs-meet) and the other one is saved. An import
  always takes over the voters of the Hub. So two sides that forgot each other become one cluster again.
- **Older versions.** They do not confirm changes and do not know that one is pending. While an older voter is live, the
  vote of a new store counts without confirmation, as before, and no voter is removed. Automatic removal also waits for older voters that are away.
  *Forget this machine* needs the current version only on the live ones. Version `0.1.0` does not tell whether its
  import is complete, so it gets its vote with its first heartbeat.

### Hubs of older versions

They know neither terms nor rounds and always follow the higher epoch. A cluster with an older voter behaves as before:
no store starts to work alone. If a Hub of this version meets an older one, the majority decides, then the number of
events, then the epoch.

- **The older one gives way.** This Hub first saves the snapshot of the other one as
  `isolated-backups/peer-<node>-<time>.snapshot.json`. Then it gets votes for an epoch above the other's. Without the
  file it does not go on.
- **The older one has the lower epoch.** It follows by itself as soon as it hears of this Hub, usually before anybody can
  save its data. Versions since commit `e907913` make their own copy then. The `0.1.0` release makes none, so changes
  that only it had are lost. Update such machines first.
- **The older one continues.** This Hub follows it, if its epoch is higher. With a lower epoch it cannot continue,
  because it would follow this Hub in any case.
- **Only an advert of version `0.1.0` is heard.** Nothing can be saved. A Hub with a majority goes above the advertised
  epoch by itself, but only for a node name known from this cluster, by at most 100, and once in ten minutes. The
  log has a warning.

### Whose rows a replica holds

Two Hubs can also share an epoch, an event number and a state version. `cluster_meta.replica_source` therefore names
the storage ID and epoch of the Hub that wrote the rows. A promotion stores its own, a completed import those of the
sender. A store starts one term per epoch, so this pair identifies the rows even if the Hub sends no terms.

- **After a leader change** a replica needs rows from the new Hub before it reuses anything, including rows that another
  process on the same database downloaded. Equal numbers prove nothing.
- **Rows from another or an unknown Hub** are replaced in full before they receive the new Hub's terms. A delta is
  refused. Position and version are compared only between snapshots of the same Hub.
- **A late answer** is discarded if the origin or term of the local rows changed since the request, or if a term
  appeared or disappeared.
- **Older versions** sharing the database import rows without naming their Hub. A trigger on `last_imported_seq` then
  clears the origin. The local terms no longer count, and the next sync of a current process downloads everything.

A serving Hub owns the rows of its data directory. No other process may replace them, not even one that was started
with a different `--hub` address.

- **Imports** of snapshots and deltas are refused while any process holds `hub.lock`. They ask under the SQLite writer
  lock, and again after making a copy, because that releases the lock. A promotion takes `hub.lock` before its first
  database write. It therefore starts either before the import, which is then refused, or from the imported rows.
- **A promotion counts only once it is saved.** The epoch, its term and the name of this store as the source of the rows
  are committed before the node serves as Hub, and so are the changes to locks, approvals and tasks that a new Hub makes.
  If the database refuses one of them, for example because the disk is full, the node logs an `ERROR`, releases
  `hub.lock` and keeps its role. A server that cannot save them at startup exits. A Hub that wins a merge already serves,
  so it keeps its new epoch and tries the changes again with every heartbeat. Until they are saved, tasks are read-only
  and `USE_HUB_TASKS` is refused.
- **Late changes** are refused as well. A request can pass the Hub check just before the Hub steps down, and commit
  after the rows of its successor arrived. A process that was Hub saves no change on rows that another store wrote.
- **An older version** does not check `hub.lock` when it imports. It can still replace the rows of a serving Hub without
  a copy. The Hub then has no usable terms until its next promotion or import. It marks each change by an agent as
  isolated, so that the next import copies it.

Two processes on one database can also follow different Hubs of the same epoch until that conflict ends. Each would replace
the other's rows. The first sync after a leader change runs at once. After that, a process waits until 30 seconds have
passed since the last such replacement, and it does not count as fresh meanwhile.

### Task history and replication

Tasks, queue positions, per-channel counters, notification state and idempotency records live in
`channel_tasks`, `channel_task_counters` and `channel_task_requests`. These tables survive a full channel import
from a server without task support. Only an established Hub removes orphaned task rows. The Hub retains 200 open
and the latest 200 closed tasks per channel, plus closed tasks that reference or are referenced by open work.
Replay rows expire after 15 minutes on the Hub.

A newly elected Hub keeps tasks read-only until a voter majority including itself has reported. A legacy voter
counts as a report. A candidate that sees newer task data at the same event tail gives the other voter a 500 ms
head start. If a reported (epoch, revision) is newer or tied with a different digest, inspect the conflicting
stores. Let the fresher store lead or have the coordinator explicitly confirm the local history using
`updateTask` with `action=USE_HUB_TASKS`, `taskHistoryId` and the global `expectedRevision`. This choice can discard
the other branch. It does not merge tasks. Establishment assigns a new history ID and rechecks dependencies.
When two Hubs join, the comparison of their histories decides about the tasks too, so tasks are writable at once.
Tasks that only the replaced history had are in its copy.
An established Hub can continue through a partition. Each side can then grant a competing claim.

The Console reads tasks from local SQLite, including on Spokes. A single transaction produces the task list,
queue order, selected details and member summaries. The UI applies a response only to its current channel and
request. A changed history invalidates prior confirmations. The board refreshes on task events and every five
seconds while visible so quiet reports appear. A Spoke offers no operator write forwarding.
The operator's authentication method is recorded on task events. The credential stays out of the event log.

The task digest covers the stored rows in key order, including the queue positions, flags and replay results.
Quiet progress reaches Spokes through an `event: sync` frame on the cluster stream, at most once per second.
Spokes compare task history before using the equal-event-tail shortcut. Missing or pending task data preserves
the local rows. In one history an older snapshot is ignored. Across histories the last 20 fork points show
whether local work is already included. An unproven branch or equal revision with a different digest requires
a verified SQLite copy under `task-backups/`. If both sides have usable terms, the comparison above decides
instead, and its copy covers the tasks. A fresh isolated-write backup can also serve both purposes. On failure,
local tasks stay intact and later syncs retry. Channel and document replication can continue unless the
isolated-write rule also requires a backup.

## 5. Two-Layer Agent & MCP-Instance Liveness Detection

Determining quickly when an agent or MCP server instance is no longer available requires separating **transport connection state** from **LLM turn activity** (since an agent waiting at a user prompt for 20 minutes makes zero tool calls while remaining online):

| Failure Mode | Detection Mechanism | Latency | Result |
|--------------|---------------------|---------|--------|
| Agent terminal / harness exits cleanly | `TigerTeamEventHub` 1s `McpConnection.Status.CLOSED` sweep + Spoke `@PreDestroy` `POST /api/cluster/disconnect-node` | **`< 100 ms – 1 s`** | Agent marked `OFFLINE`; emits `MEMBER_OFFLINE` |
| Last other machine stops or is out of reach, and somebody works here | no Hub answers, search over | **3 s** after a normal exit, else **15 s** | Store works alone at a higher epoch, or says in `notice` why not |
| Hub exits cleanly | mDNS `TTL=0` goodbye + SSE stream EOF | **`< 50 ms – 350 ms`** | Surviving Spoke promotes to `HUB` at `epoch + 1` |
| Remote machine / Spoke hard crash (`kill -9`, power/Wi-Fi loss) | `3s` Spoke-to-Hub unicast `POST /api/cluster/heartbeat` lease expires after `10s` (`tigerteam.lease-timeout-seconds`) | **`≤ 10 s`** | Node marked `online=false`; emits `NODE_OFFLINE` + `MEMBER_OFFLINE` |
| Idle open terminal waiting on user review | Local/Spoke heartbeat auto-renews lease for every open persistent `McpConnection` every `3s` (zero LLM tokens) | **Never false-trips** | Agent remains `ONLINE` |
| Stateless HTTP POST caller between turns | Transient connection lease expires gently without disconnect signal | **`10 s`** | Presence shifts `ONLINE` → `IDLE` (no false `MEMBER_OFFLINE` alert) |

When an active **`COORDINATOR`** goes `OFFLINE`, `MEMBER_OFFLINE` carries `wasCoordinator: true` and `@all` mentions so every waiting collaborator and the Operator Web Console are notified immediately while preserving the coordinator's role seat in case the shell reconnects moments later.

---

## 6. Protocol & SQLite Schema Versioning

`tigerteam-mcp-server` versions all three durability and wire boundaries independently so additive releases roll out cleanly across mixed machines while breaking changes fail fast with actionable upgrade diagnostics:

1. **MCP Client ↔ Server Transport (`quarkus.mcp.server.supported-protocol-versions`):**
   - Pinned to stateful MCP protocol versions (`2025-11-25,2025-06-18,2025-03-26,2024-11-05`), excluding stateless `2026-07-28`, so STDIO and Streamable HTTP sessions preserve connection-bound `joinChannel` identity and live `notifications/message` push delivery.
2. **Inter-Node Cluster Wire & Snapshot Protocol (`CLUSTER_PROTOCOL_VERSION`, `MIN_SUPPORTED_CLUSTER_PROTOCOL`):**
   - Every node advertises its `(protocolVersion, minProtocolVersion)` window in `hub.json`, mDNS `TXT` (`pv`, `minpv`), `GET /api/cluster/hello`, `X-TigerTeam-Protocol-Version` / `X-TigerTeam-Min-Protocol-Version` HTTP headers on `/api/cluster/*`, and `ClusterSnapshot`.
   - Compatibility requires mutual overlap (`peerProto >= localMinProto && localProto >= peerMinProto`), normalizing omitted legacy `0.1.0` version fields to `v1`.
   - A `v1` node fails on an `EventType` name it does not know, in a payload or in a shared SQLite file. Event types added after `v1` (`LOCK_ACQUIRED`, `LOCK_RELEASED`) therefore exist under their own name only inside a process and in MCP output. `EventType.storageName()` gives the name written to SQLite and to every `/api/cluster/*` payload (`MESSAGE_POSTED`, with `details.kind` and `details.eventType` as the marker), the cluster service serializes with its own mapper copy that applies it, and `ChannelEvent` restores the type wherever an event is built. An unsupported operation on a `v1` Hub is recognised only by that Hub's protocol header together with its exact refusal; every other error stays an error.
   - Additive protocol bumps (e.g. `(2, 1)`) interoperate seamlessly with `v1` peers during rolling upgrades; breaking bumps that raise `MIN_SUPPORTED_CLUSTER_PROTOCOL` (e.g. `(2, 2)`) skip incompatible Hubs during discovery and fence incompatible `/api/cluster/*` callers with **HTTP `426 Upgrade Required`**.
3. **SQLite On-Disk Schema (`SQLITE_SCHEMA_VERSION`, `MIN_SUPPORTED_SQLITE_SCHEMA_VERSION`, `MIN_READER_SQLITE_SCHEMA_VERSION`):**
   - Recorded in both `PRAGMA user_version` and `cluster_meta` (`schema_version`, `min_reader_schema_version`) and checked at startup *before* any DDL runs.
   - Additive schema changes keep `min_reader_schema_version` unchanged so an older binary sharing or inspecting the directory can still open it without downgrading `schema_version`; breaking schema changes raise `min_reader_schema_version` (preventing older binaries from corrupting newer stores) or `MIN_SUPPORTED_SQLITE_SCHEMA_VERSION` (explicitly retiring legacy schema formats).
