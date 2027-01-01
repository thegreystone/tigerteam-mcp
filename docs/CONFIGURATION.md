# Configuration & Optional Overrides

`tigerteam-mcp-server` requires **zero configuration** for single-machine multi-shell coordination (loopback-only by default), and **one shared `TIGERTEAM_AUTH_TOKEN`** to enable encrypted TLS 1.3 multi-machine LAN coordination. Every setting has a safe default and can be overridden via environment variables, CLI flags, or Java `-D` system properties.

---

`--help` lists the command-line options and `--version` shows the version. Both end at once and do not touch the data directory.

## 1. Environment Variables & System Properties

| Environment Variable | System Property / CLI Flag | Default | Description |
|----------------------|----------------------------|---------|-------------|
| `TIGERTEAM_DATA_DIR` | `-Dtigerteam.data-dir` / `--data-dir=...` | `~/.tigerteam-mcp` | Directory (`~` expanded to `user.home`, or to `HOME`/`USERPROFILE` if Java cannot find the home directory; without either the server does not start) storing `tigerteam.db` (SQLite WAL), `hub.json`, `hub.lock`, `local-cluster.key`, `machine-identity.key` (this machine's long-lived P-256 key: mode 0600 on POSIX, an owner-only ACL on NTFS, with a warning where neither can be set; back it up with the database, and never copy it to another machine), `logs/`, and mirrored channel Markdown files. |
| `TIGERTEAM_HOST` | `-Dquarkus.http.host` / `--host=...` | `127.0.0.1` | Bind address for the local HTTP server (`/mcp`, Operator Web Console `/`, and loopback cluster routes). |
| `TIGERTEAM_PORT` | `-Dquarkus.http.port` / `--port=...` | `8089` *(auto `0` if busy)* | Local HTTP port for Streamable HTTP MCP (`/mcp`) and the localhost Operator Web Console (`/`). |
| `TIGERTEAM_AUTH_TOKEN` | `-Dtigerteam.auth-token` / `--auth-token=...` | *(unset — local only)* | Shared cluster secret. Setting this automatically enables mDNS discovery and starts a dedicated **TLS 1.3 (`https://`)** LAN cluster listener, authenticated via mutual certificate-bound HMAC-SHA256. It listens on loopback, RFC 1918, Tailscale and IPv6 unique local addresses, never on a public one; see `TIGERTEAM_LAN_BIND`. |
| `TIGERTEAM_LAN_PORT` | `-Dtigerteam.lan-port` / `--lan-port=...` | *unset* | The TLS listener uses TCP `18089`. All processes of one data directory share this port: one has it, and the others take over when it ends. Only if an older version, another store or another program has the port, the listener uses a random one and moves to `18089` once that is free. The old address then works for two more lease periods. `notice` in `getClusterStatus` says if another program has the port. A port that is set here works the same way, except that startup fails if anything other than a current process of the same data directory has it. Explicit `0` always uses a random port. See [Firewalls](#d-firewalls). |
| `TIGERTEAM_LAN_ADVERTISE_HOST` | `-Dtigerteam.lan-advertise-host` | *(auto RFC 1918 / link-local)* | Optional explicit host or IPv4 address advertised in `localLanTlsUrl` and `cluster_voters` (e.g. a Tailscale `100.64.x.y` or overlay IP when a machine has no RFC 1918 / link-local LAN interface). Without it, a wired interface comes before Wi-Fi, and the address follows interfaces that come and go within about five seconds. |
| `TIGERTEAM_LAN_BIND` | `-Dtigerteam.lan-bind` | *(unset — LAN and Tailscale only)* | Addresses for the TLS listener, as IP literals separated by commas, or `0.0.0.0`, `::` or `*` for every address. All three serve IPv6 as well as IPv4 where IPv6 is on, because Java binds an IPv6 socket for them; `::` and `*` fall back to `0.0.0.0` where it is off. To keep the listener off an address, list the addresses instead. Unset binds `127.0.0.1` first (it decides whether this process owns the port), then each local address in `10/8`, `172.16/12`, `192.168/16`, `100.64/10` (Tailscale), `fc00::/7` and `::1`, each on its own socket. Public and link-local addresses are left out. A `TIGERTEAM_LAN_ADVERTISE_HOST` that is an address of this machine is bound too, with a warning if it is public. Addresses that appear later are bound within about five seconds. Even with `0.0.0.0`, `/api/operator/*` answers only private, Tailscale, link-local and named addresses. |
| `TIGERTEAM_OPERATOR_TLS` | `-Dtigerteam.operator-tls` | `auto` | The TLS listener for phones when `TIGERTEAM_AUTH_TOKEN` is unset. `auto` starts it once an operator has enrolled (from 0.8.0 with TT-12c; until then it stays off), `on` always, `off` never. Without a token it serves only `/api/operator/*`, on `TIGERTEAM_LAN_PORT` or `18089`, and never moves to another port: while the port is busy, it waits. |
| `TIGERTEAM_LAN_ENABLED` | `-Dtigerteam.lan-enabled` / `--no-lan` | *Auto* (`true` when `TIGERTEAM_AUTH_TOKEN` set) | Explicit toggle for the LAN TLS listener & mDNS (cannot be enabled without `TIGERTEAM_AUTH_TOKEN`). |
| `TIGERTEAM_OPERATOR_TOKEN` | `-Dtigerteam.operator-token` / `--operator-token=...` | *(unset — loopback gated)* | Optional password/token required (`Authorization: Bearer <token>` or HTTP Basic Auth) on all Operator Web Console routes. |
| `TIGERTEAM_STDIO_ENABLED` | `-Dquarkus.mcp.server.stdio.enabled` / `--stdio` / `--daemon` | *Auto* (`true` on pipe, `false` in TTY) | Force MCP STDIO transport on (`--stdio`) or off (`--daemon` / `--http-only`). |
| `TIGERTEAM_LOG_CONSOLE_ENABLED` | `-Dquarkus.log.console.enabled` | *Auto* (`false` in STDIO, `true` in TTY) | Console log output toggle. Always `false` by default in STDIO mode so stdout remains pure JSON-RPC. |
| `TIGERTEAM_CLUSTER_ENABLED` | `-Dtigerteam.cluster-enabled` | `true` | Enable automatic Hub election, Spoke hot-standby replication, and failover. With `false`, only one server can use a data directory. A second one waits a few seconds for the first to stop, then exits with an error that names the directory. |
| `TIGERTEAM_HUB_URL` | `-Dtigerteam.hub-url` / `--hub=...` | *(unset — auto)* | Explicit Hub cluster URL (e.g. `https://10.0.0.5:8443` with `TIGERTEAM_AUTH_TOKEN`) overriding `hub.json` and mDNS discovery across subnets, VPNs, or Tailscale. Startup fails fast with a non-zero exit code if an explicit `TIGERTEAM_HUB_URL` is unreachable or fails TLS/token authentication. |
| `TIGERTEAM_ALONE_WAIT_SECONDS` | `-Dtigerteam.alone-wait-seconds` | `15` | Seconds without an answer from any Hub before a store may [work alone](ARCHITECTURE.md#working-alone), without a majority. It then starts only if somebody uses this machine. `0` turns this off, so that writes are refused until a majority is back. |
| `TIGERTEAM_ALONE_GOODBYE_WAIT_SECONDS` | `-Dtigerteam.alone-goodbye-wait-seconds` | `3` | The same if the Hub shut down normally and knew of no other running store. |
| `TIGERTEAM_ALONE_ADVERT_WAIT_SECONDS` | `-Dtigerteam.alone-advert-wait-seconds` | `60` | The same if an mDNS advert says that another store is running although it does not answer. |
| `TIGERTEAM_ALONE_CALL_WAIT_SECONDS` | `-Dtigerteam.alone-call-wait-seconds` | `20` | How long a tool call waits for a Hub before it fails. A waiting call also tells that a Hub is needed. |
| `TIGERTEAM_DISCOVERY_TIMEOUT_MS` | `-Dtigerteam.discovery-timeout-ms` | `350` | Milliseconds to listen for an existing mDNS Hub on startup before promoting self to `HUB`. |
| `TIGERTEAM_HEARTBEAT_INTERVAL_SECONDS` | `-Dtigerteam.heartbeat-interval-seconds` | `3` | Interval between automatic Spoke-to-Hub and local `McpConnection` lease heartbeats. |
| `TIGERTEAM_LEASE_TIMEOUT_SECONDS` | `-Dtigerteam.lease-timeout-seconds` | `10` | Seconds without a heartbeat after which a hard-crashed node and its persistent agents are marked `OFFLINE`. |
| `TIGERTEAM_OFFLINE_MEMBER_TTL_SECONDS` | `-Dtigerteam.offline-member-ttl-seconds` | `86400` | On the Hub, seconds an `OFFLINE` collaborator remains on the roster. Zero or less disables automatic removal. Manual removal is still available. |
| `TIGERTEAM_OFFLINE_MEMBER_STARTUP_GRACE_SECONDS` | `-Dtigerteam.offline-member-startup-grace-seconds` | `900` | Seconds to wait after each Hub startup, promotion or extended sleep before automatically removing eligible collaborators. Zero or less skips this delay. Automatic removal requires a live voter majority. |
| `TIGERTEAM_RESERVED_MEMBER_TTL_SECONDS` | `-Dtigerteam.reserved-member-ttl-seconds` | `2592000` | On the Hub, seconds the name of a removed member stays reserved for the holder of its `reconnectToken` (30 days). Zero or less keeps names reserved until someone releases them. Expiry follows the same startup delay and majority rule as automatic removal, and works even if automatic removal is off. |
| `TIGERTEAM_VOTER_TTL_DAYS` | `-Dtigerteam.voter-ttl-days` | `30` | On the Hub, days without contact after which a machine [loses its vote](ARCHITECTURE.md#which-machines-vote). The Hub must have been running for one hour without sleep or a network change. Zero or less keeps every machine until someone clicks **Forget this machine** in the Console. |
| `TIGERTEAM_LOCK_DEFAULT_TTL_SECONDS` | `-Dtigerteam.lock-default-ttl-seconds` | `1800` | Lifetime of an advisory lock when `acquireLock` names none. Long on purpose: an agent in a long build cannot renew. |
| `TIGERTEAM_LOCK_MAX_TTL_SECONDS` | `-Dtigerteam.lock-max-ttl-seconds` | `86400` | Longest lifetime an agent may ask for. Longer requests are shortened to it. |
| `TIGERTEAM_LOCK_OFFLINE_GRACE_SECONDS` | `-Dtigerteam.lock-offline-grace-seconds` | `30` | Seconds an advisory lock survives after its holder goes `OFFLINE`. The holder keeps the lock if it is live again in time. `0` releases at once. |
| `TIGERTEAM_APPROVAL_PENDING_SECONDS` | `-Dtigerteam.approval-pending-seconds` | `1800` | Seconds a [request for permission](PROTOCOL_AND_ROLES.md#requests-for-permission) waits for a decision. At most 86400. |
| `TIGERTEAM_APPROVAL_GRANT_SECONDS` | `-Dtigerteam.approval-grant-seconds` | `600` | Seconds an unused permission for a tool call stays valid. At most 3600. |
| `TIGERTEAM_APPROVAL_DENY_COOLDOWN_SECONDS` | `-Dtigerteam.approval-deny-cooldown-seconds` | `600` | Seconds in which an identical tool call gets the recorded refusal instead of a new request. |
| `TIGERTEAM_APPROVAL_COORDINATOR_TIMEOUT_SECONDS` | `-Dtigerteam.approval-coordinator-timeout-seconds` | `300` | Seconds after which a request that waits for the coordinator goes to the operator. |
| `TIGERTEAM_APPROVAL_MAX_OPEN` | `-Dtigerteam.approval-max-open` | `8` | Open requests that one agent may have in one channel. |
| `TIGERTEAM_APPROVAL_RETENTION_SECONDS` | `-Dtigerteam.approval-retention-seconds` | `604800` | Seconds a closed request is kept. The Hub keeps at most 1000 of them. The events stay in the channel. |
| `TIGERTEAM_APPROVAL_ALLOW_REQUIRES_OPERATOR_TOKEN` | `-Dtigerteam.approval-allow-requires-operator-token` | `false` | If `true`, the operator can allow a tool call only with `TIGERTEAM_OPERATOR_TOKEN`. Without it, every process on the machine of the Hub can act as the operator. |
| `TIGERTEAM_MDNS_ENABLED` | `-Dtigerteam.mdns.enabled` | `true` | Enable RFC 6762 / DNS-SD mDNS (`_tigerteam-mcp._tcp.local.` and `_tigerteam-voter._tcp.local.`) advertisement and discovery. |
| `TIGERTEAM_MDNS_GROUP` | `-Dtigerteam.mdns.group` | `224.0.0.251` | IPv4 multicast group for mDNS. |
| `TIGERTEAM_MDNS_PORT` | `-Dtigerteam.mdns.port` | `5353` | UDP multicast port for mDNS. |
| `TIGERTEAM_MDNS_ANNOUNCE_INTERVAL_SECONDS` | `-Dtigerteam.mdns.announce-interval-seconds` | `15` | Seconds between voter announcements. The Hub also announces its own service. |
| `TIGERTEAM_MIRROR_MARKDOWN` | `-Dtigerteam.mirror-markdown` | `true` | Mirror channel documents as plain files on disk under `<data-dir>/channels/<channel>/docs/`. |
| `TIGERTEAM_ALLOW_AGENT_COORDINATOR_CLAIM` | `-Dtigerteam.allow-agent-coordinator-claim` | `true` | Allow a collaborator agent to call `setCoordinator` when instructed by the user in its shell. Set `false` to restrict coordinator changes strictly to the current coordinator and the localhost Operator Console. |
| `TIGERTEAM_MAX_WAIT_SECONDS` | `-Dtigerteam.max-wait-seconds` | `120` | Upper bound in seconds for a single `waitForEvents` long-poll call. |
| `TIGERTEAM_HARNESS` | — | *(auto-detected)* | Optional default harness label (`agy`, `claude-code`, `codex`) when omitted in `joinChannel`. |
| `TIGERTEAM_MODEL` | — | *(auto-detected)* | Optional default LLM model name (e.g. `Gemini Carbon`) when omitted in `joinChannel`. |
| `TIGERTEAM_EFFORT` | — | *(auto-detected)* | Optional default reasoning effort (`minimal`, `low`, `medium`, `high`, `xhigh`) when omitted in `joinChannel`. |

The options of `--approval-hook`, which asks the channel instead of showing a permission prompt, are described under [Asking the channel instead of a local prompt](PROTOCOL_AND_ROLES.md#asking-the-channel-instead-of-a-local-prompt). The hook uses `TIGERTEAM_DATA_DIR` too, and so does `--watch --codex --approvals`, see [Approvals for a Codex thread](PROTOCOL_AND_ROLES.md#approvals-for-a-codex-thread).

---

## 2. Common Deployment Recipes

### A. Single Machine, Multiple Shells (Zero Config — Loopback Default)
Register the binary/jar in every harness with no extra flags. All local shells bind strictly to `127.0.0.1`, share `~/.tigerteam-mcp`, discover the `:8089` Hub via `~/.tigerteam-mcp/hub.json`, and fail over cleanly if the `:8089` shell exits — with zero LAN listeners or firewall prompts.

### B. Multiple Machines on a LAN or Shared Wi-Fi (`TIGERTEAM_AUTH_TOKEN`)
Set an identical `TIGERTEAM_AUTH_TOKEN=<strong-random-secret>` in the MCP server environment on your Windows workstation, Linux box, and Mac. Each node keeps its Operator Console and `/mcp` strictly on `127.0.0.1` while enabling mDNS (`_tigerteam-mcp._tcp.local.` and `_tigerteam-voter._tcp.local.`) and an auto-generated **TLS 1.3 (`https://`)** cluster listener authenticated with zero-secret-leak mutual certificate-bound HMAC-SHA256 — no TLS certificates or CA truststores to configure.

### C. Cross-Subnet / Tailscale / Firewall-Friendly Fixed Port
When multicast UDP is not routed across subnets (e.g. Tailscale or a cloud VM), pick an initial Hub machine with `TIGERTEAM_AUTH_TOKEN=<secret>`, `TIGERTEAM_LAN_PORT=8443`, and `TIGERTEAM_LAN_ADVERTISE_HOST=<this-node-tailscale-ip>`, and set `TIGERTEAM_AUTH_TOKEN=<secret>`, `TIGERTEAM_HUB_URL=https://<hub-tailscale-ip>:8443`, and `TIGERTEAM_LAN_ADVERTISE_HOST=<this-node-tailscale-ip>` on remote machines so quorum voting and automatic failover reach peers over their overlay IPs.

### D. Firewalls

Only machines in a cluster (`TIGERTEAM_AUTH_TOKEN`) need this. A single machine needs no open port.

- **Open TCP `18089` for incoming connections** on at least two machines, better on all of them. Allow the whole local
  network or Tailscale range, not only the address of the current Hub. Otherwise the next Hub is blocked.
- **UDP `5353`** is only for finding each other (mDNS). Where it is blocked, set `TIGERTEAM_HUB_URL`.
- **No other port** is needed once all processes on a machine run `0.8.0` or later, unless another program uses `18089`.
  `notice` says so in that case. If you set `TIGERTEAM_LAN_PORT`, open that port instead.

With UFW on Linux, use your own network instead of `192.168.1.0/24`:

```
sudo ufw allow from 192.168.1.0/24 to any port 18089 proto tcp
```

**What a machine without an open port can do:**

| | |
|---|---|
| Follow a Hub, read, write and work on tasks | Yes |
| Count for the majority of a running Hub | Yes |
| Vote when two Hubs join | Yes, if its Hub has a majority and both run `0.8.0` or later |
| Vote when there is no Hub | No, the candidate has to connect to it |
| Become Hub for other machines | No |

So if the Hub stops, a majority of the voters has to be able to connect to each other. With three machines, two open ones
are enough as long as both are running.

**Is it open?** `voters` in `getClusterStatus` shows `inboundFromHub` for each machine: `OPEN`, `BLOCKED` or `UNKNOWN`.
`notice` names blocked machines about a minute after the Hub starts or the machine joins. This is the view of the current
Hub only, so it can look different after a change of the Hub. Two other machines that cannot reach each other stay
unnoticed. A failed connection does not have to be the firewall: a wrong address, the route or a VPN can be the reason
too.

## 3. Replication diagnostics

Spokes sharing the Hub's database read it directly. For each remote data directory, one Spoke
normally downloads a snapshot when the Hub epoch changes. Subsequent updates use deltas. A delta
can carry a lock renewal or a task update even when the event number stays the same. The Hub
compresses larger responses for clients that accept gzip. No new settings are required.

A full download is expected if the Hub lacks delta support, the replica needs repair, its rows come
from another Hub (`other Hub`), or a change exceeds 2,000 events or 8 MiB. A sequence gap, digest mismatch, malformed response or failed
import triggers a snapshot in the same sync round. After two such failures with the same Hub
in one epoch, the Spoke uses snapshots at most once every two seconds until the Hub or epoch
changes. A transport failure gets one retry before snapshot fallback. A successful sync clears
that retry count. If another process keeps the local database locked, the Spoke tries the same
sync again later. That counts as neither failure.

Check `getClusterStatus` on each process. Its `replication` section reports the following measures.

- `stateVersion` changes even for updates such as a lock renewal. Compare versions only within the same
  Hub and epoch. `replicaFresh` reports the local freshness check. It does not establish a voting majority.
- `full` counts full downloads and `delta` counts successful incremental syncs. `shared` counts
  local Hub reads, `sibling` counts reuse of another process's work, and `unchanged` counts
  checks that found the local version current.
- `lastSyncAt`, `lastFallbackReason` and `bytesReceived` help explain Spoke traffic. The Hub reports
  `snapshotExports`, `snapshotBytesSent` and `deltaBytesSent`. Byte counts measure response bodies
  after any compression. Counters restart with the process.
- `lastError` and `lastErrorAt` identify the last replication failure. Compare its time with
  `lastSyncAt` to see whether a sync has since succeeded. Repeated warnings are limited to one per minute.
- `lastError` holds only the type of the failure. The log has the reason.
- `Another process serves as Hub from this data directory` in the log means that this process follows a different Hub,
  usually because of `--hub` or `TIGERTEAM_HUB_URL`. At startup it exits with this message. Remove the setting, or give
  the process a data directory of its own.
- `Another process on this database follows a different Hub` in the log means that two Hubs are active in one epoch.
  The process replaces the rows at most every 30 seconds. Check why the Hubs cannot reach each other.
- `longestHeartbeatMs` measures the slowest Spoke heartbeat request since startup, including timeouts.
  `heartbeatErrors` counts failed requests. Compare the count before and after the period of interest.

Each process reuses a dedicated SQLite writer. Replaying a stored request releases the writer
reservation without trying to reacquire it. Every two seconds a second connection checks whether
this process has committed changes since its last completed checkpoint. Idle processes skip the
work. Busy or partial checkpoints are retried. A full snapshot replacement also queues a passive
checkpoint immediately after commit. The checkpoint can run while the replica
updates Markdown mirrors, so the next import can reuse write-ahead log space. Heartbeat requests
don't have to copy the log into the database. SQLite limits the retained log to 64 MiB on reuse.
Long reads, large writes or overlapping imports can temporarily grow it beyond that size. After
a quiet period the checkpoint worker also tries to truncate an oversized log. Leave the `-wal`
and `-shm` files in place. Replicas update Markdown mirrors after committing a snapshot and check
existing files for changes on subsequent imports.

`notice` in `getClusterStatus` and in the Console says why this machine works alone or why it does not, why two
Hubs that see each other have not joined yet, and which voters the Hub cannot connect to ([Firewalls](#d-firewalls)). `historyCopies` lists the saved histories on this machine, the newest
first. `carryOver` says whether their messages, documents and tasks have reached the history that continues: `WAITING`,
`RUNNING`, `TASKS_WAITING`, `DONE`, or `FAILED` with `carryOverReason`. With `TASKS_WAITING`, everything else is there,
and the tasks follow once the Hub can change tasks (`tasksState: ESTABLISHED`) and runs a version that takes them. The
field is missing if that is not possible for a copy ([how it works](ARCHITECTURE.md#carrying-work-over)). Files that end in `.db` are SQLite databases. A `peer-*.snapshot.json` holds the data of an older Hub that had to
give way. `historyResets` counts how often another history replaced local events.

During a rolling upgrade, restart **all processes sharing a data directory together**. An un-upgraded Spoke from before
commit `a18bd27` that shares a data directory does not check `hub.lock` and can overwrite an immediately preceding
accepted Hub post without a copy. An older Spoke can
overwrite replicated data while leaving the version unchanged. A current Spoke checks for this even without
connected clients and requests a full repair. Until repair finishes, local reads can be stale. This costs
traffic. In tests with one message per second for 30 seconds, a current process next to an older one made
9 to 17 full downloads instead of one. Repeated older-writer warnings or frequent full downloads are
reasons to check for old sessions. Leave `replica-sync.lock` and `replica-sync.retry` in place. If a task
backup fails, the replica keeps its local tasks and retries the backup while other data continues to sync.
