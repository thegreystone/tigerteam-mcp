/*
 * Copyright (C) 2026 Marcus Hirt
 *
 * This software is free:
 *
 * Redistribution and use in source and binary forms, with or without
 * modification, are permitted provided that the following conditions
 * are met:
 *
 * 1. Redistributions of source code must retain the above copyright
 *    notice, this list of conditions and the following disclaimer.
 * 2. Redistributions in binary form must reproduce the above copyright
 *    notice, this list of conditions and the following disclaimer in the
 *    documentation and/or other materials provided with the distribution.
 * 3. The name of the author may not be used to endorse or promote products
 *    derived from this software without specific prior written permission.
 *
 * THIS SOFTWARE IS PROVIDED BY THE AUTHOR ``AS IS'' AND ANY EXPRESSED OR
 * IMPLIED WARRANTIES, INCLUDING, BUT NOT LIMITED TO, THE IMPLIED WARRANTIES
 * OF MERCHANTABILITY AND FITNESS FOR A PARTICULAR PURPOSE ARE DISCLAIMED.
 * IN NO EVENT SHALL THE AUTHOR BE LIABLE FOR ANY DIRECT, INDIRECT,
 * INCIDENTAL, SPECIAL, EXEMPLARY, OR CONSEQUENTIAL DAMAGES (INCLUDING, BUT
 * NOT LIMITED TO, PROCUREMENT OF SUBSTITUTE GOODS OR SERVICES; LOSS OF USE,
 * DATA, OR PROFITS; OR BUSINESS INTERRUPTION) HOWEVER CAUSED AND ON ANY
 * THEORY OF LIABILITY, WHETHER IN CONTRACT, STRICT LIABILITY, OR TORT
 * (INCLUDING NEGLIGENCE OR OTHERWISE) ARISING IN ANY WAY OUT OF THE USE OF
 * THIS SOFTWARE, EVEN IF ADVISED OF THE POSSIBILITY OF SUCH DAMAGE.
 */
package se.hirt.mcp.tigerteam;

import com.sun.net.httpserver.HttpServer;
import io.quarkiverse.mcp.server.McpConnection;
import io.quarkiverse.mcp.server.ToolCallException;
import io.quarkus.test.junit.QuarkusTest;
import io.quarkus.test.junit.QuarkusTestProfile;
import io.quarkus.test.junit.TestProfile;
import io.restassured.RestAssured;
import io.restassured.response.Response;
import jakarta.inject.Inject;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import se.hirt.mcp.tigerteam.TigerTeamModel.ChannelAgentRef;
import se.hirt.mcp.tigerteam.TigerTeamModel.ChannelEvent;
import se.hirt.mcp.tigerteam.TigerTeamModel.ChannelLock;
import se.hirt.mcp.tigerteam.TigerTeamModel.ChannelState;
import se.hirt.mcp.tigerteam.TigerTeamModel.ClusterMode;
import se.hirt.mcp.tigerteam.TigerTeamModel.ClusterSnapshot;
import se.hirt.mcp.tigerteam.TigerTeamModel.EventType;
import se.hirt.mcp.tigerteam.TigerTeamModel.HubHealth;
import se.hirt.mcp.tigerteam.TigerTeamModel.JoinResult;
import se.hirt.mcp.tigerteam.TigerTeamModel.LockListing;
import se.hirt.mcp.tigerteam.TigerTeamModel.LockResult;
import se.hirt.mcp.tigerteam.TigerTeamModel.NodeHeartbeatRequest;
import se.hirt.mcp.tigerteam.TigerTeamModel.PollResult;
import se.hirt.mcp.tigerteam.TigerTeamStore.SnapshotImportOutcome;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.ObjectMapper;
import tools.jackson.databind.node.ObjectNode;

import java.io.BufferedReader;
import java.io.InputStream;
import java.io.InputStreamReader;
import java.lang.reflect.Proxy;
import java.net.InetSocketAddress;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.ResultSet;
import java.sql.Statement;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/** Advisory channel locks: semantics, release rules, protocol 1 compatibility and replication. */
@QuarkusTest
@TestProfile(TigerTeamLockTest.OwnServer.class)
class TigerTeamLockTest {
	private final java.util.List<TigerTeamStore> stores = new java.util.ArrayList<>();

	@org.junit.jupiter.api.AfterEach
	void closeStores() {
		stores.forEach(TigerTeamStore::close);
		stores.clear();
	}

	/**
	 * Gives this class a server and a data directory of its own. The old-Hub test raises the
	 * persisted Hub epoch, and the other test classes simulate Hubs at fixed epochs that must stay
	 * above the local one.
	 */
	public static class OwnServer implements QuarkusTestProfile {
	}

	/** Every event type a protocol 1 node can parse. A name outside this set breaks such a node. */
	private static final Set<String> PROTOCOL_1_EVENT_TYPES = Set.of("CHANNEL_CREATED", "MEMBER_JOINED", "MEMBER_LEFT",
			"MEMBER_OFFLINE", "NODE_OFFLINE", "MEMBER_STATUS_UPDATED", "COORDINATOR_CHANGED", "DOCUMENT_CREATED",
			"DOCUMENT_UPDATED", "DOCUMENT_DELETED", "PERMISSIONS_UPDATED", "MESSAGE_POSTED");

	@Inject
	TigerTeamClusterService cluster;

	@Inject
	TigerTeamStore store;

	@Inject
	TigerTeamTools tools;

	@Inject
	ObjectMapper mapper;

	@Test
	void acquireRenewReleaseAndForceReleaseFollowTheLockContract(
		@TempDir
		Path tempRoot) {
		TigerTeamStore s = newIsolatedStore(tempRoot.resolve("contract"), 30);
		String ch = "lock-contract-ch";
		s.joinChannel(ch, "coord", "Coord", "agy", null, null, "COORDINATOR", false, null);
		s.joinChannel(ch, "alice", "Alice", "claude-code", null, null, null, false, null);
		s.joinChannel(ch, "bob", "Bob", "codex", null, null, null, false, null);
		long t0 = System.currentTimeMillis();

		// Free lock: taken, announced, key normalized.
		long seqBefore = s.latestEventSeq(ch);
		LockResult got = s.acquireLock(ch, "alice", " Build:Windows ", null, "mvn verify", t0);
		assertTrue(got.acquired());
		assertTrue(got.held());
		assertFalse(got.reentrant());
		assertFalse(got.replayed());
		assertEquals("build:windows", got.lock().lockKey());
		assertEquals("alice", got.lock().ownerAgentId());
		assertEquals(1800L, got.lock().ttlSeconds());
		assertEquals(1800L, got.lock().remainingSeconds());
		List<ChannelEvent> afterAcquire = eventsAfter(s, ch, seqBefore);
		assertEquals(1, afterAcquire.size());
		ChannelEvent acquiredEvent = afterAcquire.get(0);
		assertEquals(EventType.LOCK_ACQUIRED, acquiredEvent.type());
		assertEquals(acquiredEvent.seq(), got.lock().acquiredSeq(), "the acquisition event names the generation");
		assertEquals("alice", acquiredEvent.actorId());
		assertEquals("build:windows", acquiredEvent.targetId());
		assertTrue(acquiredEvent.mentions().contains("coordinator"));
		assertEquals("mvn verify", acquiredEvent.details().get("purpose"));

		// Own lock: renewed in place, no event, purpose kept.
		long seqHeld = s.latestEventSeq(ch);
		LockResult again = s.acquireLock(ch, "alice", "build:windows", 600, null, t0 + 5_000);
		assertTrue(again.acquired());
		assertTrue(again.reentrant());
		assertTrue(again.renewed());
		assertTrue(again.held());
		assertEquals(600L, again.lock().ttlSeconds());
		assertEquals("mvn verify", again.lock().purpose());
		assertEquals(got.lock().acquiredSeq(), again.lock().acquiredSeq());
		assertEquals(Instant.ofEpochMilli(t0 + 605_000).toString(), again.lock().expiresAt());
		assertEquals(seqHeld, s.latestEventSeq(ch), "a renewal must not emit an event");

		// Someone else's lock: an answer, not an error. The caller becomes a waiter, once.
		LockResult refused = s.acquireLock(ch, "bob", "BUILD:windows", null, "my turn", t0 + 6_000);
		assertFalse(refused.acquired());
		assertFalse(refused.held());
		assertEquals("alice", refused.lock().ownerAgentId());
		assertEquals(599L, refused.lock().remainingSeconds());
		assertEquals(List.of("bob"), refused.lock().waiters());
		assertTrue(refused.hint().contains("LOCK_RELEASED"), refused.hint());
		assertEquals(List.of("bob"),
				s.acquireLock(ch, "bob", "build:windows", null, null, t0 + 6_500).lock().waiters());
		assertEquals("mvn verify", lock(s, ch, "build:windows", t0 + 6_500).purpose(), "a waiter cannot change it");
		assertEquals(seqHeld, s.latestEventSeq(ch), "a refused acquire must not emit an event");

		// Reading changes nothing and filters work.
		assertEquals(1, s.listLocks(ch, null, null, t0 + 7_000).size());
		assertEquals(1, s.listLocks(ch, "alice", "build:", t0 + 7_000).size());
		assertTrue(s.listLocks(ch, "bob", null, t0 + 7_000).isEmpty());
		assertTrue(s.listLocks(ch, null, "worktree:", t0 + 7_000).isEmpty());
		ChannelState state = s.getChannelState(ch, "bob", 10);
		assertEquals(1, state.locks().size());
		assertTrue(state.locksAvailable());
		assertEquals(seqHeld, s.latestEventSeq(ch));

		// Only the owner renews or releases.
		SecurityException notYours = assertThrows(SecurityException.class,
				() -> s.releaseLock(ch, "bob", "build:windows", t0 + 8_000));
		assertTrue(notYours.getMessage().contains("alice"), notYours.getMessage());
		assertThrows(SecurityException.class, () -> s.renewLock(ch, "bob", "build:windows", null, t0 + 8_000));
		assertThrows(SecurityException.class, () -> s.acquireLock(ch, "stranger", "build:windows", null, null, t0));
		assertThrows(RuntimeException.class, () -> s.acquireLock(ch, "operator", "build:windows", null, null, t0));
		assertThrows(IllegalArgumentException.class, () -> s.acquireLock(ch, "alice", "bad key!", null, null, t0));
		assertThrows(IllegalArgumentException.class, () -> s.acquireLock(ch, "alice", "-leading", null, null, t0));
		assertThrows(IllegalArgumentException.class, () -> s.acquireLock(ch, "alice", "  ", null, null, t0));
		assertThrows(IllegalArgumentException.class, () -> s.acquireLock(ch, "alice", "k".repeat(129), null, null, t0));
		assertThrows(IllegalArgumentException.class,
				() -> s.acquireLock(ch, "alice", "long-purpose", null, "x".repeat(501), t0));
		assertEquals(10L, s.acquireLock(ch, "alice", "ttl:low", 1, null, t0).lock().ttlSeconds());
		assertEquals(86_400L, s.acquireLock(ch, "alice", "ttl:high", Integer.MAX_VALUE, null, t0).lock().ttlSeconds());

		// Voluntary release: the waiters and the coordinator are told, the releaser is not.
		long seqBeforeRelease = s.latestEventSeq(ch);
		LockResult released = s.releaseLock(ch, "alice", "build:windows", t0 + 9_000);
		assertTrue(released.released());
		assertFalse(released.held());
		ChannelEvent releasedEvent = eventsAfter(s, ch, seqBeforeRelease).get(0);
		assertEquals(EventType.LOCK_RELEASED, releasedEvent.type());
		assertEquals("alice", releasedEvent.actorId());
		assertEquals("released", releasedEvent.details().get("reason"));
		assertEquals(false, releasedEvent.details().get("forced"));
		assertEquals(got.lock().acquiredSeq(), ((Number) releasedEvent.details().get("acquiredSeq")).longValue());
		assertTrue(releasedEvent.mentions().containsAll(List.of("bob", "coordinator")));
		assertFalse(releasedEvent.mentions().contains("alice"));
		assertTrue(s.pollEvents(ch, seqBeforeRelease, 50, Set.of(), "bob").contains(releasedEvent),
				"a waiter listening for its own events is woken");

		// Nothing to release or renew is an answer too.
		LockResult nothing = s.releaseLock(ch, "alice", "build:windows", t0 + 9_500);
		assertFalse(nothing.released());
		assertNull(nothing.lock());
		assertFalse(nothing.hint().isEmpty());
		assertFalse(s.renewLock(ch, "alice", "build:windows", null, t0 + 9_500).renewed());

		// The next holder is a new generation.
		LockResult bobs = s.acquireLock(ch, "bob", "build:windows", null, null, t0 + 10_000);
		assertTrue(bobs.acquired());
		assertTrue(bobs.lock().acquiredSeq() > got.lock().acquiredSeq());
		assertTrue(bobs.lock().waiters().isEmpty());

		// Force release: coordinator or operator, with a reason.
		s.acquireLock(ch, "alice", "build:windows", null, null, t0 + 11_000);
		assertThrows(SecurityException.class,
				() -> s.forceReleaseLock(ch, "build:windows", "alice", "I want it", t0 + 12_000));
		assertThrows(IllegalArgumentException.class,
				() -> s.forceReleaseLock(ch, "build:windows", "coord", "  ", t0 + 12_000));
		long seqBeforeForce = s.latestEventSeq(ch);
		assertTrue(s.forceReleaseLock(ch, "build:windows", "coord", "bob is stuck", t0 + 12_000).released());
		ChannelEvent forcedEvent = eventsAfter(s, ch, seqBeforeForce).get(0);
		assertEquals(EventType.LOCK_RELEASED, forcedEvent.type());
		assertEquals("coord", forcedEvent.actorId());
		assertEquals("forced", forcedEvent.details().get("reason"));
		assertEquals(true, forcedEvent.details().get("forced"));
		assertEquals("coord", forcedEvent.details().get("releasedBy"));
		assertEquals("bob is stuck", forcedEvent.details().get("forceReason"));
		assertTrue(forcedEvent.mentions().containsAll(List.of("bob", "alice")));
		assertFalse(forcedEvent.mentions().contains("coordinator"));
		assertFalse(s.forceReleaseLock(ch, "build:windows", "coord", "again", t0 + 12_500).released());
		long seqBeforeOperator = s.latestEventSeq(ch);
		assertTrue(s.forceReleaseLock(ch, "ttl:low", "operator", "console", t0 + 13_000).released());
		assertEquals("operator", eventsAfter(s, ch, seqBeforeOperator).get(0).actorId());

		// The per-channel limit refuses new locks but not renewals.
		String full = "lock-limit-ch";
		s.joinChannel(full, "coord", "Coord", "agy", null, null, "COORDINATOR", false, null);
		for (int i = 0; i < TigerTeamStore.MAX_LOCKS_PER_CHANNEL; i++) {
			assertTrue(s.acquireLock(full, "coord", "k:" + i, null, null, t0).acquired());
		}
		assertThrows(IllegalStateException.class, () -> s.acquireLock(full, "coord", "one-too-many", null, null, t0));
		assertTrue(s.acquireLock(full, "coord", "k:0", null, null, t0).reentrant());
	}

	@Test
	void locksExpireCanBeRenewedLateAndAreTakenOverOnlyAfterTheyLapse(
		@TempDir
		Path tempRoot) {
		TigerTeamStore s = newIsolatedStore(tempRoot.resolve("expiry"), 30);
		String ch = "lock-expiry-ch";
		s.joinChannel(ch, "coord", "Coord", "agy", null, null, "COORDINATOR", false, null);
		s.joinChannel(ch, "alice", "Alice", "claude-code", null, null, null, false, null);
		s.joinChannel(ch, "bob", "Bob", "codex", null, null, null, false, null);
		long t0 = System.currentTimeMillis();

		s.acquireLock(ch, "alice", "db", 10, null, t0);
		assertEquals(1, s.listLocks(ch, null, null, t0 + 9_999).size());
		assertTrue(s.listLocks(ch, null, null, t0 + 10_000).isEmpty(), "a lapsed lock is not listed as held");

		// The owner may still renew a lapsed lock that nobody has taken or swept.
		LockResult late = s.renewLock(ch, "alice", "db", null, t0 + 12_000);
		assertTrue(late.renewed());
		assertTrue(late.held());
		assertEquals(10L, late.lock().remainingSeconds());

		// Before it lapses, bob waits. After it lapses, bob takes it and the old holder is told why.
		assertFalse(s.acquireLock(ch, "bob", "db", 10, null, t0 + 21_999).acquired());
		long seqBeforeTakeover = s.latestEventSeq(ch);
		LockResult takeover = s.acquireLock(ch, "bob", "db", 10, null, t0 + 30_000);
		assertTrue(takeover.acquired());
		List<ChannelEvent> takeoverEvents = eventsAfter(s, ch, seqBeforeTakeover);
		assertEquals(2, takeoverEvents.size());
		assertEquals(EventType.LOCK_RELEASED, takeoverEvents.get(0).type());
		assertEquals("expired", takeoverEvents.get(0).details().get("reason"));
		assertEquals("operator", takeoverEvents.get(0).actorId());
		assertTrue(takeoverEvents.get(0).mentions().containsAll(List.of("alice", "bob", "coordinator")));
		assertEquals(EventType.LOCK_ACQUIRED, takeoverEvents.get(1).type());
		assertEquals("bob", takeoverEvents.get(1).actorId());
		assertThrows(SecurityException.class, () -> s.renewLock(ch, "alice", "db", null, t0 + 31_000));

		// The Hub sweep releases what nobody asked about.
		long seqBeforeSweep = s.latestEventSeq(ch);
		s.expireStaleLeases(t0 + 39_999, "hub-node");
		assertEquals(1, s.listLocks(ch, null, null, t0 + 39_999).size());
		assertTrue(s.expireStaleLeases(t0 + 40_000, "hub-node") >= 1);
		List<ChannelEvent> swept = s.pollEvents(ch, seqBeforeSweep, 50, Set.of(EventType.LOCK_RELEASED), null);
		assertEquals(1, swept.size());
		assertEquals("expired", swept.get(0).details().get("reason"));
		assertTrue(swept.get(0).mentions().containsAll(List.of("bob", "coordinator")));
		assertTrue(s.pollEvents(ch, seqBeforeSweep, 50, Set.of(), "bob").contains(swept.get(0)));

		// A stateless caller that merely goes IDLE keeps its lock.
		s.acquireLock(ch, "alice", "idle-keep", 600, null, t0 + 50_000);
		s.expireStaleLeases(t0 + 120_000, "hub-node");
		assertEquals("alice", lock(s, ch, "idle-keep", t0 + 120_000).ownerAgentId());

		// Type filters see lock events as lock events, not as messages.
		assertTrue(s.pollEvents(ch, 0, 200, Set.of(EventType.MESSAGE_POSTED), null).isEmpty());
		assertEquals(3, s.pollEvents(ch, 0, 200, Set.of(EventType.LOCK_ACQUIRED), null).size());
	}

	@Test
	void locksFollowTheirOwnerThroughLeaveOfflineRejoinResetAndStaleDisconnects(
		@TempDir
		Path tempRoot) {
		TigerTeamStore s = newIsolatedStore(tempRoot.resolve("hooks"), 30);
		String ch = "lock-hooks-ch";
		s.joinChannel(ch, "coord", "Coord", "agy", null, null, "COORDINATOR", false, null);
		JoinResult aliceJoin = s.joinChannel(ch, "alice", "Alice", "claude-code", null, null, null, false, null,
				"node-a", true);
		String aliceToken = aliceJoin.reconnectToken();
		long t0 = System.currentTimeMillis();
		s.acquireLock(ch, "alice", "build", 600, null, t0);
		s.acquireLock(ch, "alice", "short", 10, null, t0);
		s.acquireLock(ch, "coord", "build", null, null, t0);

		// A disconnect reported by a node the agent has left is ignored.
		s.markAgentOffline(ch, "alice", "node-old", "MCP session closed", t0 + 1_000);
		assertEquals(599L, lock(s, ch, "build", t0 + 1_000).remainingSeconds());

		// Going OFFLINE shortens the lease to the grace period, and never lengthens one.
		s.markAgentOffline(ch, "alice", "node-a", "MCP session closed", t0 + 1_000);
		assertEquals(30L, lock(s, ch, "build", t0 + 1_000).remainingSeconds());
		assertEquals(9L, lock(s, ch, "short", t0 + 1_000).remainingSeconds());

		// Rejoining within the grace period gives the lease back, on the node the owner is on now.
		rejoin(s, ch, "alice", "node-b", aliceToken);
		assertEquals(599L, lock(s, ch, "build", t0 + 1_000).remainingSeconds());
		assertEquals(9L, lock(s, ch, "short", t0 + 1_000).remainingSeconds());
		assertEquals("node-b", lock(s, ch, "build", t0 + 1_000).ownerNodeId());
		assertEquals(List.of("coord"), lock(s, ch, "build", t0 + 1_000).waiters());
		s.releaseLock(ch, "alice", "short", t0 + 1_500);

		// So does a heartbeat from its node that reports it live again, after a late heartbeat had it OFFLINE.
		s.markAgentOffline(ch, "alice", "node-b", "session lease expired", t0 + 2_000);
		assertEquals(30L, lock(s, ch, "build", t0 + 2_000).remainingSeconds());
		s.recordNodeHeartbeat(new NodeHeartbeatRequest("node-b", ClusterMode.SPOKE, 1L, "", "Linux", "x86_64",
				List.of(new ChannelAgentRef(ch, "alice", true)), List.of()), t0 + 3_000, 10_000L);
		assertEquals(597L, lock(s, ch, "build", t0 + 3_000).remainingSeconds());

		// And so does any call the owner makes.
		s.markAgentOffline(ch, "alice", "node-b", "MCP session closed", t0 + 4_000);
		assertEquals(30L, lock(s, ch, "build", t0 + 4_000).remainingSeconds());
		s.postMessage(ch, "alice", "CHAT", null, "still here", List.of());
		assertEquals(596L, lock(s, ch, "build", t0 + 4_000).remainingSeconds());

		// Staying away past the grace period releases the lock; coming back later does not revive it.
		s.markAgentOffline(ch, "alice", "node-b", "MCP session closed", t0 + 5_000);
		long seqBeforeGrace = s.latestEventSeq(ch);
		s.expireStaleLeases(t0 + 34_999, "hub-node");
		assertTrue(s.pollEvents(ch, seqBeforeGrace, 50, Set.of(EventType.LOCK_RELEASED), null).isEmpty());
		s.expireStaleLeases(t0 + 35_000, "hub-node");
		List<ChannelEvent> graceOver = s.pollEvents(ch, seqBeforeGrace, 50, Set.of(EventType.LOCK_RELEASED), null);
		assertEquals(1, graceOver.size());
		assertEquals("owner-offline", graceOver.get(0).details().get("reason"));
		assertEquals("operator", graceOver.get(0).actorId());
		assertTrue(graceOver.get(0).mentions().containsAll(List.of("alice", "coord", "coordinator")));
		rejoin(s, ch, "alice", "node-b", aliceToken);
		assertTrue(s.listLocks(ch, null, null).isEmpty());

		// Leaving releases in the same step, and a later member with the same id starts with nothing.
		s.joinChannel(ch, "bob", "Bob", "codex", null, null, null, false, null);
		s.acquireLock(ch, "bob", "worktree:main", null, null);
		long seqBeforeLeave = s.latestEventSeq(ch);
		s.leaveChannel(ch, "bob", "done");
		List<ChannelEvent> leaving = eventsAfter(s, ch, seqBeforeLeave);
		assertEquals(List.of(EventType.MEMBER_LEFT, EventType.LOCK_RELEASED),
				leaving.stream().map(ChannelEvent::type).toList());
		assertEquals("owner-left", leaving.get(1).details().get("reason"));
		s.joinChannel(ch, "bob", "Bob again", "codex", null, null, null, false, null);
		assertTrue(s.listLocks(ch, "bob", null).isEmpty());

		// A session reset counts as going OFFLINE; the rejoin it allows keeps the lock.
		s.joinChannel(ch, "carol", "Carol", "codex", null, null, null, false, null, "node-c", true);
		s.acquireLock(ch, "carol", "deploy", 600, null);
		s.resetMemberSessionToken(ch, "carol", "operator", "lost its token");
		assertTrue(lock(s, ch, "deploy", System.currentTimeMillis()).remainingSeconds() <= 30L);
		s.joinChannel(ch, "carol", "Carol", "codex", null, null, null, false, null, "node-c", true);
		assertTrue(lock(s, ch, "deploy", System.currentTimeMillis()).remainingSeconds() > 500L);

		// With no grace period the release is part of the offline transition itself.
		TigerTeamStore strict = newIsolatedStore(tempRoot.resolve("no-grace"), 0);
		strict.joinChannel(ch, "coord", "Coord", "agy", null, null, "COORDINATOR", false, null);
		strict.joinChannel(ch, "dave", "Dave", "codex", null, null, null, false, null, "node-d", true);
		strict.acquireLock(ch, "dave", "build", 600, null);
		long seqBeforeOffline = strict.latestEventSeq(ch);
		strict.markAgentOffline(ch, "dave", "node-d", "MCP session closed", System.currentTimeMillis());
		List<ChannelEvent> offline = eventsAfter(strict, ch, seqBeforeOffline);
		assertEquals(List.of(EventType.MEMBER_OFFLINE, EventType.LOCK_RELEASED),
				offline.stream().map(ChannelEvent::type).toList());
		assertEquals("owner-offline", offline.get(1).details().get("reason"));
		assertTrue(strict.listLocks(ch, null, null).isEmpty());
	}

	@Test
	void lockEventsUseOnlyProtocol1NamesAtRestAndOnTheWireAndComeBackTyped(
		@TempDir
		Path tempRoot) throws Exception {
		TigerTeamStore s = newIsolatedStore(tempRoot.resolve("vocabulary"), 30);
		String ch = "lock-vocabulary-ch";
		s.joinChannel(ch, "coord", "Coord", "agy", null, null, "COORDINATOR", false, null);
		s.joinChannel(ch, "alice", "Alice", "claude-code", null, null, null, false, null);
		s.acquireLock(ch, "alice", "build", null, "first", System.currentTimeMillis());
		s.releaseLock(ch, "alice", "build");
		s.acquireLock(ch, "alice", "build", null, "second", System.currentTimeMillis());
		s.postMessage(ch, "alice", "CHAT", "LOCK_RELEASED", "kind LOCK eventType LOCK_RELEASED", List.of());

		// At rest: SQLite holds no name a protocol 1 binary cannot read.
		int lockRows = 0;
		String jdbcUrl = "jdbc:sqlite:" + s.dataDirPath().resolve("tigerteam.db").toString().replace('\\', '/');
		try (Connection conn = DriverManager.getConnection(jdbcUrl);
				Statement st = conn.createStatement();
				ResultSet rs = st.executeQuery("SELECT event_type, details_json FROM channel_events")) {
			while (rs.next()) {
				assertTrue(PROTOCOL_1_EVENT_TYPES.contains(rs.getString(1)), "stored event_type " + rs.getString(1));
				if (rs.getString(2).contains("\"kind\":\"LOCK\"")) {
					assertEquals("MESSAGE_POSTED", rs.getString(1));
					lockRows++;
				}
			}
		}
		assertEquals(3, lockRows);

		// On the wire: every payload shape that carries events, written by the cluster mapper.
		ObjectMapper wire = TigerTeamClusterService.wireMapper(mapper);
		ChannelState state = s.getChannelState(ch, "alice", 50);
		PollResult poll = s.pollEventsWithCursor(ch, 0, 200, Set.of(), null);
		ClusterSnapshot snapshot = s.exportClusterSnapshot("hub-v", 3L);
		JoinResult join = new JoinResult(false, state.caller(), state, "token", "");
		ChannelEvent lockEvent = poll.events().stream().filter(e -> e.type().isLockEvent()).findFirst().orElseThrow();
		for (Object payload : List.of(lockEvent, poll, state, join, snapshot)) {
			String json = wire.writeValueAsString(payload);
			assertTrue(countProtocol1EventTypes(mapper.readTree(json)) > 0, json);
			assertFalse(json.contains("\"type\":\"LOCK_"), json);
			assertTrue(json.contains("\"eventType\":\"LOCK_ACQUIRED\""), "the marker travels in the details");
		}
		assertSame3LockEvents(mapper.readValue(wire.writeValueAsString(poll), PollResult.class).events());
		assertSame3LockEvents(mapper.readValue(wire.writeValueAsString(snapshot), ClusterSnapshot.class).events());
		assertSame3LockEvents(wire.readValue(wire.writeValueAsString(state), ChannelState.class).recentEvents());

		// Control: without the wire mapper the new names would leak, so the checks above are not vacuous.
		assertTrue(mapper.writeValueAsString(poll).contains("\"type\":\"LOCK_ACQUIRED\""));
		// The service uses the wire mapper for everything it sends.
		assertFalse(cluster.clusterWireMapper().writeValueAsString(poll).contains("\"type\":\"LOCK_"));

		// The upgrade needs the LOCK kind and one of exactly two markers. Nothing else becomes a lock event.
		assertEquals(EventType.LOCK_RELEASED, event(EventType.MESSAGE_POSTED, "LOCK", "LOCK_RELEASED").type());
		assertEquals(EventType.LOCK_ACQUIRED, event(EventType.MESSAGE_POSTED, "LOCK", "LOCK_ACQUIRED").type());
		assertEquals(EventType.MESSAGE_POSTED, event(EventType.MESSAGE_POSTED, "LOCK", "MEMBER_LEFT").type());
		assertEquals(EventType.MESSAGE_POSTED, event(EventType.MESSAGE_POSTED, "LOCK", "lock_released").type());
		assertEquals(EventType.MESSAGE_POSTED, event(EventType.MESSAGE_POSTED, "LOCK", null).type());
		assertEquals(EventType.MESSAGE_POSTED, event(EventType.MESSAGE_POSTED, "CHAT", "LOCK_ACQUIRED").type());
		assertEquals(EventType.MEMBER_JOINED, event(EventType.MEMBER_JOINED, "LOCK", "LOCK_ACQUIRED").type());
		assertEquals(EventType.MESSAGE_POSTED,
				new ChannelEvent(1L, ch, EventType.MESSAGE_POSTED, "a", "t", "s", null, List.of(), "now").type());

		// An agent cannot post one: LOCK is not a message kind, and message text is only text.
		assertThrows(IllegalArgumentException.class,
				() -> s.postMessage(ch, "alice", "LOCK", "Lock released: build", "forged", List.of()));
		assertEquals(1, s.pollEvents(ch, 0, 200, Set.of(EventType.MESSAGE_POSTED), null).size());

		// Older peers send no locks. Omitted and explicit null both mean none, with the injected mapper.
		ObjectNode stateTree = (ObjectNode) mapper.valueToTree(state);
		stateTree.remove("locks");
		stateTree.remove("locksAvailable");
		ChannelState omitted = mapper.treeToValue(stateTree, ChannelState.class);
		assertTrue(omitted.locks().isEmpty());
		assertFalse(omitted.locksAvailable(), "a protocol 1 Hub must not look like a Hub with no locks held");
		stateTree.putNull("locks");
		stateTree.putNull("locksAvailable");
		ChannelState explicitNull = mapper.treeToValue(stateTree, ChannelState.class);
		assertTrue(explicitNull.locks().isEmpty());
		assertFalse(explicitNull.locksAvailable());
		ObjectNode snapshotTree = (ObjectNode) mapper.valueToTree(snapshot);
		assertEquals(1, mapper.treeToValue(snapshotTree, ClusterSnapshot.class).locks().size());
		snapshotTree.remove("locks");
		assertTrue(mapper.treeToValue(snapshotTree, ClusterSnapshot.class).locks().isEmpty());
		snapshotTree.putNull("locks");
		assertTrue(mapper.treeToValue(snapshotTree, ClusterSnapshot.class).locks().isEmpty());
	}

	@Test
	void clusterEndpointsCarryLockEventsInProtocol1FormAndEnforceAgentAuthority() throws Exception {
		String ch = "lock-transport-ch";
		String coordToken = store.joinChannel(ch, "coord", "Coord", "agy", null, null, "COORDINATOR", false, null)
				.reconnectToken();
		String aliceToken = store.joinChannel(ch, "alice", "Alice", "claude-code", null, null, null, false, null)
				.reconnectToken();
		store.acquireLock(ch, "alice", "build", null, "transport");
		store.releaseLock(ch, "alice", "build");
		store.acquireLock(ch, "alice", "build", null, "transport");
		String secret = cluster.effectiveLoopbackClusterSecret();

		// RPC with a lock-type filter: the filter is understood, the events leave as MESSAGE_POSTED.
		Response poll = signedLoopbackRpc(secret, Map.of("op", "pollEventsWithCursor", "args", Map.of("channel", ch,
				"afterSeq", 0, "limit", 100, "typeFilter", List.of("LOCK_ACQUIRED", "LOCK_RELEASED"))));
		assertEquals(200, poll.statusCode(), poll.asString());
		assertFalse(poll.asString().contains("\"type\":\"LOCK_"), poll.asString());
		assertEquals(3, countProtocol1EventTypes(mapper.readTree(poll.asString())));
		assertSame3LockEvents(
				mapper.convertValue(mapper.readTree(poll.asString()).get("result"), PollResult.class).events());

		// A Hub should shrink the response before it crosses the wire, without dropping the lock marker.
		Response compact = signedLoopbackRpc(secret, Map.of("op", "pollEventsWithCursor", "args", Map.of("channel", ch,
				"typeFilter", List.of("LOCK_ACQUIRED"), "includeMessageBodies", false, "maxBodyPreviewChars", 4)));
		assertEquals(200, compact.statusCode(), compact.asString());
		JsonNode compactEvent = mapper.readTree(compact.asString()).get("result").get("events").get(0);
		assertTrue(compactEvent.get("channelSeq").asLong() > 0);
		assertEquals("MESSAGE_POSTED", compactEvent.get("type").asString());
		assertEquals("LOCK_ACQUIRED", compactEvent.get("details").get("eventType").asString());
		assertFalse(compactEvent.get("details").has("body"));
		assertEquals(4, compactEvent.get("details").get("bodyPreview").asString().length());
		Response listPoll = signedLoopbackRpc(secret, Map.of("op", "pollEvents", "args", Map.of("channel", ch,
				"typeFilter", List.of("LOCK_ACQUIRED"), "includeMessageBodies", false, "maxBodyPreviewChars", 4)));
		assertEquals(200, listPoll.statusCode(), listPoll.asString());
		assertEquals(compactEvent, mapper.readTree(listPoll.asString()).get("result").get(0));

		// Nested events: ChannelState from setCoordinator and JoinResult from joinChannel.
		Response handoff = signedLoopbackRpc(secret, Map.of("op", "setCoordinator", "args", Map.of("channel", ch,
				"newCoordinatorId", "coord", "actorId", "coord", "agentToken", coordToken, "reason", "transport")));
		assertEquals(200, handoff.statusCode(), handoff.asString());
		assertFalse(handoff.asString().contains("\"type\":\"LOCK_"), handoff.asString());
		ChannelState handoffState = mapper.convertValue(mapper.readTree(handoff.asString()).get("result"),
				ChannelState.class);
		assertTrue(handoffState.recentEvents().stream().anyMatch(e -> e.type() == EventType.LOCK_RELEASED));
		assertEquals(1, handoffState.locks().size());
		assertTrue(handoffState.locksAvailable());
		Response joined = signedLoopbackRpc(secret,
				Map.of("op", "joinChannel", "args", Map.of("channel", ch, "agentId", "bob", "harness", "codex")));
		assertEquals(200, joined.statusCode(), joined.asString());
		assertFalse(joined.asString().contains("\"type\":\"LOCK_"), joined.asString());
		JoinResult bobJoin = mapper.convertValue(mapper.readTree(joined.asString()).get("result"), JoinResult.class);
		assertTrue(bobJoin.state().recentEvents().stream().anyMatch(e -> e.type() == EventType.LOCK_ACQUIRED));
		String bobToken = bobJoin.reconnectToken();

		// Lock operations need the member's own credential and never accept the operator.
		Map<String, Object> bobAcquire = Map.of("channel", ch, "agentId", "bob", "lockKey", "build");
		assertEquals(403, signedLoopbackRpc(secret, Map.of("op", "acquireLock", "args", bobAcquire)).statusCode());
		assertEquals(403,
				signedLoopbackRpc(secret,
						Map.of("op", "acquireLock", "args",
								Map.of("channel", ch, "agentId", "bob", "lockKey", "build", "agentToken", aliceToken)))
						.statusCode());
		assertEquals(403, signedLoopbackRpc(secret,
				Map.of("op", "releaseLock", "args", Map.of("channel", ch, "agentId", "operator", "lockKey", "build")))
				.statusCode());
		assertEquals(403,
				signedLoopbackRpc(secret,
						Map.of("op", "forceReleaseLock", "args",
								Map.of("channel", ch, "actorId", "operator", "lockKey", "build", "reason", "spoof")))
						.statusCode());
		assertEquals(403,
				signedLoopbackRpc(secret, Map.of("op", "forceReleaseLock", "args", Map.of("channel", ch, "actorId",
						"bob", "lockKey", "build", "reason", "not coordinator", "agentToken", bobToken))).statusCode());
		assertEquals("alice", store.listLocks(ch, null, null).get(0).ownerAgentId());
		assertTrue(store.listLocks(ch, null, null).get(0).waiters().isEmpty(), "a refused call leaves no trace");

		// A retried request returns what the first one did and does it only once.
		Map<String, Object> contended = Map.of("op", "acquireLock", "requestId", "lock-transport-req-1", "args",
				Map.of("channel", ch, "agentId", "bob", "lockKey", "build", "agentToken", bobToken));
		JsonNode first = mapper.readTree(signedLoopbackRpc(secret, contended).asString()).get("result");
		assertFalse(first.get("acquired").asBoolean());
		assertFalse(first.get("replayed").asBoolean());
		assertEquals("alice", first.get("lock").get("ownerAgentId").asString());
		store.releaseLock(ch, "alice", "build");
		JsonNode retried = mapper.readTree(signedLoopbackRpc(secret, contended).asString()).get("result");
		assertFalse(retried.get("acquired").asBoolean());
		assertTrue(retried.get("replayed").asBoolean());
		assertTrue(store.listLocks(ch, null, null).isEmpty(), "the retry must not take the lock that is free now");
		Response listed = signedLoopbackRpc(secret, Map.of("op", "listLocks", "args", Map.of("channel", ch)));
		assertEquals(200, listed.statusCode(), listed.asString());
		JsonNode listing = mapper.readTree(listed.asString()).get("result");
		assertTrue(listing.get("locks").isEmpty());
		assertTrue(listing.get("locksAvailable").asBoolean(), "the Hub builds the whole listing");
		assertFalse(listing.get("serverTime").asString().isBlank(), "and stamps it with its own time");

		// Snapshot and replication stream, fetched the way a Spoke fetches them.
		store.acquireLock(ch, "alice", "build", null, "transport");
		var status = cluster.getClusterStatus();
		HttpResponse<String> snapshotResponse = cluster.sendClusterRequest(status.localUrl(), "GET",
				"/api/cluster/snapshot", null, Duration.ofSeconds(5), HttpResponse.BodyHandlers.ofString(),
				status.nodeId(), status.epoch(), Map.of());
		assertEquals(200, snapshotResponse.statusCode(), snapshotResponse.body());
		assertFalse(snapshotResponse.body().contains("\"type\":\"LOCK_"));
		assertTrue(countProtocol1EventTypes(mapper.readTree(snapshotResponse.body())) > 0);
		ClusterSnapshot fetched = mapper.readValue(snapshotResponse.body(), ClusterSnapshot.class);
		assertTrue(fetched.locks().stream().anyMatch(l -> ch.equals(l.channel()) && "build".equals(l.lockKey())));
		assertTrue(fetched.events().stream().anyMatch(e -> e.type() == EventType.LOCK_ACQUIRED));

		HttpResponse<InputStream> stream = cluster.sendClusterRequest(status.localUrl(), "GET", "/api/cluster/stream",
				null, null, HttpResponse.BodyHandlers.ofInputStream(), status.nodeId(), status.epoch(),
				Map.of("Accept", "text/event-stream"));
		assertEquals(200, stream.statusCode());
		try (BufferedReader reader = new BufferedReader(new InputStreamReader(stream.body(), StandardCharsets.UTF_8))) {
			assertNotNull(reader.readLine(), "the stream greets before the first event");
			CompletableFuture<String> firstData = CompletableFuture.supplyAsync(() -> {
				try {
					String line;
					while ((line = reader.readLine()) != null) {
						if (line.startsWith("data:") && line.contains("lock-transport-ch")) {
							return line;
						}
					}
					return "";
				} catch (Exception e) {
					return "";
				}
			});
			store.releaseLock(ch, "alice", "build");
			String data = firstData.get(10, TimeUnit.SECONDS);
			assertTrue(data.contains("\"type\":\"MESSAGE_POSTED\""), data);
			assertTrue(data.contains("\"eventType\":\"LOCK_RELEASED\""), data);
			assertFalse(data.contains("\"type\":\"LOCK_"), data);
		}
	}

	@Test
	void retriedLockRequestsReplayTheirOutcomeWithoutTouchingALaterGeneration(
		@TempDir
		Path tempRoot) throws Exception {
		TigerTeamStore s = newIsolatedStore(tempRoot.resolve("replay"), 30);
		String ch = "lock-replay-ch";
		String coordToken = s.joinChannel(ch, "coord", "Coord", "agy", null, null, "COORDINATOR", false, null)
				.reconnectToken();
		String aliceToken = s.joinChannel(ch, "alice", "Alice", "claude-code", null, null, null, false, null)
				.reconnectToken();
		s.joinChannel(ch, "bob", "Bob", "codex", null, null, null, false, null);
		long t0 = System.currentTimeMillis();

		// A successful acquire: one event, same generation, and the replay does not renew.
		LockResult first = replayable(s, "req-acquire", "acquireLock",
				() -> s.acquireLock(ch, "alice", "build", 600, "once", t0));
		long seqAfterFirst = s.latestEventSeq(ch);
		LockResult firstAgain = replayable(s, "req-acquire", "acquireLock",
				() -> s.acquireLock(ch, "alice", "build", 600, "once", t0 + 60_000));
		assertTrue(firstAgain.acquired());
		assertTrue(firstAgain.replayed());
		assertTrue(firstAgain.held());
		assertFalse(firstAgain.reentrant());
		assertEquals(first.lock().acquiredSeq(), firstAgain.lock().acquiredSeq());
		assertEquals(first.lock().expiresAt(), firstAgain.lock().expiresAt());
		assertEquals(seqAfterFirst, s.latestEventSeq(ch));

		// A refused acquire stays refused, even though the lock is free by the time of the retry.
		assertFalse(replayable(s, "req-refused", "acquireLock",
				() -> s.acquireLock(ch, "bob", "build", null, null, t0 + 61_000)).acquired());
		s.releaseLock(ch, "alice", "build", t0 + 62_000);
		LockResult refusedAgain = replayable(s, "req-refused", "acquireLock",
				() -> s.acquireLock(ch, "bob", "build", null, null, t0 + 63_000));
		assertFalse(refusedAgain.acquired());
		assertTrue(refusedAgain.replayed());
		assertFalse(refusedAgain.held());
		assertNull(refusedAgain.lock());
		assertTrue(s.listLocks(ch, null, null, t0 + 63_000).isEmpty());

		// Renewals and reentrant acquires replay without extending the lease they once extended.
		LockResult second = s.acquireLock(ch, "alice", "build", 100, null, t0 + 64_000);
		LockResult renewed = replayable(s, "req-renew", "renewLock",
				() -> s.renewLock(ch, "alice", "build", 100, t0 + 65_000));
		LockResult renewedAgain = replayable(s, "req-renew", "renewLock",
				() -> s.renewLock(ch, "alice", "build", 100, t0 + 120_000));
		assertTrue(renewedAgain.renewed());
		assertTrue(renewedAgain.replayed());
		assertEquals(renewed.lock().expiresAt(), renewedAgain.lock().expiresAt());
		LockResult reentrant = replayable(s, "req-reentrant", "acquireLock",
				() -> s.acquireLock(ch, "alice", "build", 100, null, t0 + 66_000));
		LockResult reentrantAgain = replayable(s, "req-reentrant", "acquireLock",
				() -> s.acquireLock(ch, "alice", "build", 100, null, t0 + 121_000));
		assertTrue(reentrantAgain.acquired());
		assertTrue(reentrantAgain.reentrant());
		assertTrue(reentrantAgain.replayed());
		assertEquals(reentrant.lock().expiresAt(), reentrantAgain.lock().expiresAt());
		assertEquals(Instant.ofEpochMilli(t0 + 166_000).toString(), lock(s, ch, "build", t0 + 121_000).expiresAt());

		// A release replays as released and leaves the next holder alone.
		assertTrue(replayable(s, "req-release", "releaseLock", () -> s.releaseLock(ch, "alice", "build", t0 + 122_000))
				.released());
		LockResult bobs = s.acquireLock(ch, "bob", "build", 600, null, t0 + 123_000);
		LockResult releasedAgain = replayable(s, "req-release", "releaseLock",
				() -> s.releaseLock(ch, "alice", "build", t0 + 124_000));
		assertTrue(releasedAgain.released());
		assertTrue(releasedAgain.replayed());
		assertFalse(releasedAgain.held());
		assertEquals("alice", releasedAgain.lock().ownerAgentId());
		assertEquals(second.lock().acquiredSeq(), releasedAgain.lock().acquiredSeq());
		assertEquals(bobs.lock().acquiredSeq(), lock(s, ch, "build", t0 + 124_000).acquiredSeq());

		// The first acquire still replays as acquired, but says the caller no longer holds it.
		LockResult staleGrant = replayable(s, "req-acquire", "acquireLock",
				() -> s.acquireLock(ch, "alice", "build", 600, "once", t0 + 125_000));
		assertTrue(staleGrant.acquired());
		assertTrue(staleGrant.replayed());
		assertFalse(staleGrant.held(), "a replay must not claim a lock that changed hands");
		assertEquals(first.lock().acquiredSeq(), staleGrant.lock().acquiredSeq());
		assertEquals("alice", staleGrant.lock().ownerAgentId());

		// A release that found nothing replays as nothing, whatever exists by then.
		assertFalse(replayable(s, "req-noop", "releaseLock", () -> s.releaseLock(ch, "alice", "ghost", t0 + 126_000))
				.released());
		s.acquireLock(ch, "alice", "ghost", 600, null, t0 + 127_000);
		LockResult noopAgain = replayable(s, "req-noop", "releaseLock",
				() -> s.releaseLock(ch, "alice", "ghost", t0 + 128_000));
		assertFalse(noopAgain.released());
		assertTrue(noopAgain.replayed());
		assertTrue(noopAgain.held());
		assertEquals("alice", lock(s, ch, "ghost", t0 + 128_000).ownerAgentId());

		// A forced release is done once.
		assertTrue(replayable(s, "req-force", "forceReleaseLock",
				() -> s.forceReleaseLock(ch, "ghost", "coord", "cleanup", t0 + 129_000)).released());
		s.acquireLock(ch, "alice", "ghost", 600, null, t0 + 130_000);
		assertTrue(replayable(s, "req-force", "forceReleaseLock",
				() -> s.forceReleaseLock(ch, "ghost", "coord", "cleanup", t0 + 131_000)).replayed());
		assertEquals("alice", lock(s, ch, "ghost", t0 + 131_000).ownerAgentId());

		// One request id, one operation on one lock.
		assertThrows(IllegalArgumentException.class, () -> replayable(s, "req-acquire", "releaseLock",
				() -> s.releaseLock(ch, "alice", "build", t0 + 132_000)));
		assertThrows(IllegalArgumentException.class, () -> replayable(s, "req-acquire", "acquireLock",
				() -> s.acquireLock(ch, "alice", "other", 600, null, t0 + 132_000)));
		assertNull(lock(s, ch, "other", t0 + 132_000));
		// ... by one caller: bob does not get alice's recorded outcome for the same lock.
		assertThrows(IllegalArgumentException.class, () -> replayable(s, "req-acquire", "acquireLock",
				() -> s.acquireLock(ch, "bob", "build", 600, null, t0 + 132_000)));
		assertEquals(bobs.lock().expiresAt(), lock(s, ch, "build", t0 + 132_000).expiresAt());

		// The record survives a failover, and holds no credential.
		ClusterSnapshot snapshot = overTheWire(s.exportClusterSnapshot("hub-r", 4L));
		String serialized = mapper.writeValueAsString(snapshot);
		assertFalse(serialized.contains(coordToken));
		assertFalse(serialized.contains(aliceToken));
		TigerTeamStore promoted = newIsolatedStore(tempRoot.resolve("replay-promoted"), 30);
		assertEquals(SnapshotImportOutcome.APPLIED, promoted.importClusterSnapshotWithOutcome(snapshot));
		long promotedSeq = promoted.latestEventSeq(ch);
		LockResult afterFailover = replayable(promoted, "req-refused", "acquireLock",
				() -> promoted.acquireLock(ch, "bob", "build", null, null, t0 + 133_000));
		assertFalse(afterFailover.acquired());
		assertTrue(afterFailover.replayed());
		assertTrue(afterFailover.held(), "bob took the lock later, by another request");
		LockResult releaseAfterFailover = replayable(promoted, "req-release", "releaseLock",
				() -> promoted.releaseLock(ch, "alice", "build", t0 + 134_000));
		assertTrue(releaseAfterFailover.released());
		assertTrue(releaseAfterFailover.replayed());
		assertEquals("bob", lock(promoted, ch, "build", t0 + 134_000).ownerAgentId());
		assertEquals(promotedSeq, promoted.latestEventSeq(ch));
	}

	@Test
	void locksReplicateToStandbysAndSurviveFailoverWithoutBeingRevived(
		@TempDir
		Path tempRoot) throws Exception {
		TigerTeamStore hub = newIsolatedStore(tempRoot.resolve("hub"), 30);
		TigerTeamStore standby = newIsolatedStore(tempRoot.resolve("standby"), 30);
		String ch = "lock-failover-ch";
		hub.joinChannel(ch, "coord", "Coord", "agy", null, null, "COORDINATOR", false, null);
		hub.joinChannel(ch, "alice", "Alice", "claude-code", null, null, null, false, null, "node-a", true);
		hub.joinChannel(ch, "bob", "Bob", "codex", null, null, null, false, null);
		hub.joinChannel(ch, "carol", "Carol", "codex", null, null, null, false, null, "node-c", true);
		long t0 = System.currentTimeMillis();
		hub.acquireLock(ch, "alice", "build", 100, "long build", t0);
		hub.acquireLock(ch, "bob", "docs", 100, null, t0);
		hub.acquireLock(ch, "carol", "deploy", 100, null, t0);

		ClusterSnapshot first = overTheWire(hub.exportClusterSnapshot("hub-1", 5L));
		assertEquals(3, first.locks().size());
		assertEquals(SnapshotImportOutcome.APPLIED, standby.importClusterSnapshotWithOutcome(first));
		assertEquals(3, standby.listLocks(ch, null, null, t0).size());
		assertEquals(3, standby.pollEvents(ch, 0, 200, Set.of(EventType.LOCK_ACQUIRED), null).size(),
				"imported lock events keep their type");
		assertEquals(3, standby.getChannelState(ch, "alice", 50).locks().size());

		// Renewals and waiters emit no event. The next snapshot carries them at an unchanged sequence.
		hub.renewLock(ch, "alice", "build", 500, t0 + 1_000);
		hub.acquireLock(ch, "bob", "build", null, null, t0 + 1_000);
		ClusterSnapshot second = overTheWire(hub.exportClusterSnapshot("hub-1", 5L));
		assertEquals(first.globalLastSeq(), second.globalLastSeq());
		assertTrue(second.stateVersion() > first.stateVersion());
		assertEquals(SnapshotImportOutcome.APPLIED, standby.importClusterSnapshotWithOutcome(second));
		ChannelLock replicated = lock(standby, ch, "build", t0 + 1_000);
		assertEquals(500L, replicated.ttlSeconds());
		assertEquals(List.of("bob"), replicated.waiters());
		assertEquals(SnapshotImportOutcome.ALREADY_CURRENT, standby.importClusterSnapshotWithOutcome(second));

		// A release and an offline owner reach the standby with the next snapshot.
		hub.releaseLock(ch, "bob", "docs", t0 + 2_000);
		hub.markAgentOffline(ch, "carol", "node-c", "MCP session closed", t0 + 2_000);
		assertEquals(SnapshotImportOutcome.APPLIED,
				standby.importClusterSnapshotWithOutcome(overTheWire(hub.exportClusterSnapshot("hub-1", 5L))));
		assertNull(lock(standby, ch, "docs", t0 + 2_000));

		// The Hub dies. The standby takes over 20 seconds later, having seen no renewal since.
		long promotedAt = t0 + 20_000;
		assertEquals(1, standby.rebaseReplicatedLockLeases(promotedAt), "only the lock of a live owner is re-based");
		assertEquals(500L, lock(standby, ch, "build", promotedAt).remainingSeconds(), "a full lease from promotion");
		assertEquals(List.of("bob"), lock(standby, ch, "build", promotedAt).waiters());
		assertEquals(12L, lock(standby, ch, "deploy", promotedAt).remainingSeconds(), "an OFFLINE owner gains nothing");
		assertNull(lock(standby, ch, "docs", promotedAt), "a released lock is not revived by promotion");
		assertEquals(0, standby.rebaseReplicatedLockLeases(promotedAt + 60_000), "re-basing happens once");
		assertEquals(500L, lock(standby, ch, "build", promotedAt).remainingSeconds());

		// The new Hub carries on: sweeps, grants, and stores events in the protocol 1 form.
		long seqBeforeSweep = standby.latestEventSeq(ch);
		standby.expireStaleLeases(promotedAt + 12_000, "standby-node");
		List<ChannelEvent> swept = standby.pollEvents(ch, seqBeforeSweep, 50, Set.of(EventType.LOCK_RELEASED), null);
		assertEquals(1, swept.size());
		assertEquals("deploy", swept.get(0).targetId());
		assertEquals("owner-offline", swept.get(0).details().get("reason"));
		assertTrue(standby.acquireLock(ch, "bob", "docs", 50, null, promotedAt + 13_000).acquired());
		assertEquals(0, standby.rebaseReplicatedLockLeases(promotedAt + 14_000));
		assertEquals(50L, lock(standby, ch, "docs", promotedAt + 13_000).remainingSeconds());

		// A Hub that only restarts extends nothing.
		assertEquals(0, hub.rebaseReplicatedLockLeases(promotedAt));
		assertEquals(Instant.ofEpochMilli(t0 + 501_000).toString(), lock(hub, ch, "build", promotedAt).expiresAt());

		// A snapshot from a protocol 1 Hub has no locks, and importing it leaves none behind.
		TigerTeamStore downgraded = newIsolatedStore(tempRoot.resolve("downgraded"), 30);
		assertEquals(SnapshotImportOutcome.APPLIED, downgraded.importClusterSnapshotWithOutcome(first));
		assertEquals(3, downgraded.listLocks(ch, null, null, t0).size());
		ClusterSnapshot fromProtocol1Hub = new ClusterSnapshot("hub-old", 6L, first.globalLastSeq(), first.hubDataDir(),
				first.clusterId(), first.hubStorageInstanceId(), first.channels(), first.members(),
				first.memberTokenHashes(), first.documents(), first.events(), first.voters(), first.processedRequests(),
				1, 1);
		assertEquals(SnapshotImportOutcome.APPLIED, downgraded.importClusterSnapshotWithOutcome(fromProtocol1Hub));
		assertTrue(downgraded.listLocks(ch, null, null, t0).isEmpty());
		assertEquals(0, downgraded.rebaseReplicatedLockLeases(t0));

		// A corrupt lifetime in a snapshot is bounded on import, so re-basing it cannot overflow.
		ChannelLock sent = first.locks().get(0);
		ChannelLock corrupt = new ChannelLock(sent.channel(), sent.lockKey(), sent.ownerAgentId(), sent.ownerNodeId(),
				sent.purpose(), sent.acquiredSeq(), sent.acquiredAt(), sent.renewedAt(), Long.MAX_VALUE,
				sent.expiresAt(), sent.remainingSeconds(), sent.waiters());
		ClusterSnapshot corrupted = new ClusterSnapshot("hub-1", 5L, first.globalLastSeq(), first.hubDataDir(),
				first.clusterId(), first.hubStorageInstanceId(), first.channels(), first.members(),
				first.memberTokenHashes(), first.documents(), first.events(), first.voters(), first.processedRequests(),
				first.protocolVersion(), first.minProtocolVersion(), List.of(corrupt));
		TigerTeamStore bounded = newIsolatedStore(tempRoot.resolve("bounded"), 30);
		assertEquals(SnapshotImportOutcome.APPLIED, bounded.importClusterSnapshotWithOutcome(corrupted));
		assertEquals((long) Integer.MAX_VALUE, lock(bounded, ch, sent.lockKey(), t0).ttlSeconds());
		assertEquals(1, bounded.rebaseReplicatedLockLeases(t0));
		assertEquals((long) Integer.MAX_VALUE, lock(bounded, ch, sent.lockKey(), t0).remainingSeconds());
	}

	@Test
	void aStandbyLearnsOfRequestsThatChangeNeitherTheSequenceNorTheRecordCount(
		@TempDir
		Path tempRoot) throws Exception {
		TigerTeamStore hub = newIsolatedStore(tempRoot.resolve("rotate-hub"), 30);
		TigerTeamStore standby = newIsolatedStore(tempRoot.resolve("rotate-standby"), 30);
		String ch = "lock-rotate-ch";
		hub.joinChannel(ch, "alice", "Alice", "claude-code", null, null, null, false, null);
		long t0 = System.currentTimeMillis();

		// Request A releases a lock that does not exist. It is the Hub's only replay record.
		assertFalse(
				replayable(hub, "req-a", "releaseLock", () -> hub.releaseLock(ch, "alice", "build", t0)).released());
		ClusterSnapshot first = overTheWire(hub.exportClusterSnapshot("hub-1", 5L));
		assertEquals(List.of("req-a"), requestIds(first));
		assertEquals(SnapshotImportOutcome.APPLIED, standby.importClusterSnapshotWithOutcome(first));

		// Request B does the same just after A's record has aged out, so the Hub drops A as it records B.
		// Epoch, sequence, channels, voters, locks and the number of records are all unchanged.
		assertFalse(replayable(hub, "req-b", "releaseLock", () -> hub.releaseLock(ch, "alice", "build", t0 + 900_001))
				.released());
		ClusterSnapshot second = overTheWire(hub.exportClusterSnapshot("hub-1", 5L));
		assertEquals(List.of("req-b"), requestIds(second));
		assertEquals(first.globalLastSeq(), second.globalLastSeq());
		assertEquals(first.locks(), second.locks());
		assertTrue(second.stateVersion() > first.stateVersion());
		assertEquals(SnapshotImportOutcome.APPLIED, standby.importClusterSnapshotWithOutcome(second));
		assertEquals(List.of("req-b"), requestIds(overTheWire(standby.exportClusterSnapshot("standby", 5L))));
		assertEquals(SnapshotImportOutcome.ALREADY_CURRENT, standby.importClusterSnapshotWithOutcome(second));

		// The standby takes over. Alice takes the lock by a new request, and then the retry of B arrives.
		LockResult taken = replayable(standby, "req-c", "acquireLock",
				() -> standby.acquireLock(ch, "alice", "build", 600, null, t0 + 900_002));
		assertTrue(taken.acquired());
		long seqBeforeRetry = standby.latestEventSeq(ch);
		LockResult retried = replayable(standby, "req-b", "releaseLock",
				() -> standby.releaseLock(ch, "alice", "build", t0 + 900_003));
		assertTrue(retried.replayed(), "the standby must know request B");
		assertFalse(retried.released());
		assertTrue(retried.held());
		assertEquals(taken.lock().acquiredSeq(), lock(standby, ch, "build", t0 + 900_003).acquiredSeq());
		assertEquals(seqBeforeRetry, standby.latestEventSeq(ch));
	}

	@Test
	void aProtocol1HubIsReportedAsHavingNoLocksAndOtherErrorsStayErrors() throws Exception {
		String ch = "lock-legacy-hub-ch";
		var join = store.joinChannel(ch, "coord", "Coord", "agy", null, null, "COORDINATOR", false, null);
		for (int i = 0; i < 20; i++) {
			store.postMessage(ch, "coord", "CHAT", "legacy", "older message " + i, List.of());
		}
		ChannelState oldState = store.getChannelState(ch, "coord", 20);
		var oldJoin = new JoinResult(false, join.member(), oldState, null);
		var oldDoc = Map.of("content", "one\r\ntwo\nthree", "summary",
				store.readDocument(ch, "PLAN.md", "coord", null).summary());
		String secret = cluster.effectiveLoopbackClusterSecret();
		String now = Instant.now().toString();
		ClusterSnapshot baseline = store.exportClusterSnapshot("base", 1L);
		long hubEpoch = cluster.getClusterStatus().epoch() + 2;
		long hubSeq = baseline.globalLastSeq() + 1;
		AtomicReference<String> hubProtocol = new AtomicReference<>("1");
		List<String> seenOps = new CopyOnWriteArrayList<>();

		HttpServer hubServer = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
		hubServer.setExecutor(Executors.newCachedThreadPool());
		String hubUrl = "http://127.0.0.1:" + hubServer.getAddress().getPort();
		ClusterSnapshot hubSnapshot = new ClusterSnapshot("legacy-hub", hubEpoch, hubSeq, "/legacy-dir",
				baseline.clusterId(), "legacy-hub-storage-id", baseline.channels(), baseline.members(),
				baseline.memberTokenHashes(), baseline.documents(), baseline.events());
		hubServer.createContext("/api/cluster/hello", ex -> {
			String nonce = ex.getRequestHeaders().getFirst(TigerTeamTlsAndAuth.HEADER_HELLO_NONCE);
			ex.getResponseHeaders().add(TigerTeamTlsAndAuth.HEADER_SERVER_PROOF, TigerTeamTlsAndAuth
					.computeHelloServerProof(secret, TigerTeamTlsAndAuth.LOOPBACK_CHANNEL_BINDING, nonce));
			respond(ex, 200, "{\"ok\":true}", hubProtocol.get());
		});
		hubServer.createContext("/api/cluster/health", ex -> respond(ex, 200,
				mapper.writeValueAsString(new HubHealth("legacy-hub", ClusterMode.HUB, hubEpoch, hubSeq, hubUrl, hubUrl,
						"Linux", "x86_64", "/legacy-dir", now, baseline.clusterId(), "legacy-hub-storage-id")),
				hubProtocol.get()));
		hubServer.createContext("/api/cluster/heartbeat", ex -> respond(ex, 200, "{\"ok\":true}", hubProtocol.get()));
		hubServer.createContext("/api/cluster/stream", ex -> {
			ex.getResponseHeaders().add("Content-Type", "text/event-stream");
			ex.sendResponseHeaders(200, 0);
			ex.getResponseBody().write(": ok\n\n".getBytes(StandardCharsets.UTF_8));
			ex.getResponseBody().flush();
		});
		hubServer.createContext("/api/cluster/snapshot",
				ex -> respond(ex, 200, mapper.writeValueAsString(hubSnapshot), hubProtocol.get()));
		// Answers as tigerteam-mcp 0.1.0 does: it knows no lock operation and no lock event type.
		hubServer.createContext("/api/cluster/rpc", ex -> {
			JsonNode request = mapper.readTree(ex.getRequestBody().readAllBytes());
			String op = request.path("op").asString("");
			seenOps.add(op);
			// The old Hub ignores all preview options, clamps state history to at least one
			// and always supplies 20 entries on join. No line window metadata is returned.
			if ("joinChannel".equals(op) || "getChannelState".equals(op) || "readDocument".equals(op)) {
				Object result = switch (op) {
				case "joinChannel" -> oldJoin;
				case "getChannelState" -> store.getChannelState(ch, "coord",
						Math.max(1, request.path("args").path("recentEventLimit").asInt()));
				default -> oldDoc;
				};
				respond(ex, 200, mapper.writeValueAsString(Map.of("ok", true, "result", result)), hubProtocol.get());
			} else if ("pollEventsWithCursor".equals(op)) {
				if (request.path("args").path("typeFilter").toString().contains("LOCK_")) {
					respond(ex, 400,
							error("IllegalArgumentException",
									"No enum constant se.hirt.mcp.tigerteam.TigerTeamModel.EventType.LOCK_RELEASED"),
							hubProtocol.get());
				} else {
					respond(ex, 200,
							mapper.writeValueAsString(Map.of("ok", true, "result",
									Map.of("events", oldState.recentEvents(), "scannedThroughSeq", 7))),
							hubProtocol.get());
				}
			} else if ("postMessage".equals(op)) {
				respond(ex, 400,
						error("IllegalArgumentException",
								"No enum constant se.hirt.mcp.tigerteam.TigerTeamModel.MessageKind.LOCK"),
						hubProtocol.get());
			} else if ("releaseLock".equals(op)) {
				respond(ex, 403, error("SecurityException", "denied"), hubProtocol.get());
			} else {
				respond(ex, 400, error("IllegalArgumentException", "Unknown cluster RPC op: " + op), hubProtocol.get());
			}
		});
		hubServer.start();

		try {
			cluster.becomeSpoke("legacy-hub", hubUrl, hubEpoch);
			assertEquals(ClusterMode.SPOKE, cluster.getClusterStatus().mode());

			for (int limit : List.of(0, 1, 5)) {
				var joined = cluster.joinChannel(ch, "coord", "Coord", "agy", null, null, null, null, null, null, null,
						null, null, false, null, null, false, join.reconnectToken(), null, null, limit);
				assertEquals(oldState.recentEvents().subList(20 - limit, 20), joined.state().recentEvents());
				assertFalse(joined.workerLoopHint().isBlank());
				var trimmed = cluster.getChannelState(ch, null, limit, new TigerTeamEventView(false, 2));
				assertEquals(limit, trimmed.recentEvents().size());
				for (var event : trimmed.recentEvents()) {
					assertFalse(event.details().containsKey("body"));
					assertEquals(true, event.details().get("bodyOmitted"));
				}
			}
			var compact = cluster.pollEventsWithCursor(ch, 0, 50, Set.of(), null, new TigerTeamEventView(false, null));
			assertEquals(0L, compact.scannedThroughChannelSeq());
			assertTrue(compact.events().getFirst().details().containsKey("bodyOmitted"));
			var slice = cluster.readDocument(ch, "PLAN.md", null, null, 2, 2);
			assertEquals("two", slice.content());
			assertEquals(3, slice.totalLines());
			assertTrue(slice.hasMoreLines());

			// Lock calls fail with advice the caller can act on.
			IllegalStateException noLocks = assertThrows(IllegalStateException.class,
					() -> cluster.acquireLock(ch, "coord", "build", null, null));
			assertTrue(noLocks.getMessage().contains("legacy-hub"), noLocks.getMessage());
			assertTrue(noLocks.getMessage().contains("cluster protocol 1"), noLocks.getMessage());
			assertThrows(IllegalStateException.class, () -> cluster.renewLock(ch, "coord", "build", null));
			assertThrows(IllegalStateException.class, () -> cluster.forceReleaseLock(ch, "build", "coord", "because"));

			// Listing says locks do not exist there, which is not the same as none being held.
			LockListing listing = cluster.listLocks(ch, null, null);
			assertFalse(listing.locksAvailable());
			assertTrue(listing.locks().isEmpty());
			assertTrue(listing.note().contains("cluster protocol 1"), listing.note());

			// The same for approvals. Nothing is ever allowed there.
			for (org.junit.jupiter.api.function.Executable call : List.<org.junit.jupiter.api.function.Executable> of(
					() -> cluster.requestApproval(ch, "coord", "May I?", "", null),
					() -> cluster.resolveApproval(ch, "ap_x", "coord", "DENY", "", null),
					() -> cluster.getApproval(ch, "ap_x"),
					() -> cluster.forwardOperatorApproval(Map.of("channel", ch), "token")))
				assertTrue(assertThrows(IllegalStateException.class, call).getMessage().contains("too old"));
			assertFalse(cluster.listApprovals(ch, null, null).approvalsAvailable());

			// A lock-type filter is answered from the local replica; a plain poll still goes to the Hub.
			PollResult filtered = cluster.pollEventsWithCursor(ch, 0, 50, Set.of(EventType.LOCK_RELEASED), null);
			assertTrue(filtered.events().isEmpty());
			assertEquals(7L, cluster.pollEventsWithCursor(ch, 0, 50, Set.of(), null).scannedThroughSeq());

			// Only that one refusal is translated. A denial stays a denial, another bad enum stays an error.
			assertThrows(SecurityException.class, () -> cluster.releaseLock(ch, "coord", "build"));
			IllegalArgumentException badKind = assertThrows(IllegalArgumentException.class,
					() -> cluster.postMessage(ch, "coord", "LOCK", null, "forged", List.of()));
			assertTrue(badKind.getMessage().contains("MessageKind"), badKind.getMessage());
			assertEquals(IllegalArgumentException.class, badKind.getClass());
			assertTrue(seenOps.containsAll(List.of("acquireLock", "renewLock", "forceReleaseLock", "listLocks",
					"pollEventsWithCursor", "releaseLock", "postMessage")), seenOps.toString());

			// The same answers from a Hub that claims protocol 2 are bugs, not an old Hub, and surface as such.
			hubProtocol.set("2");
			IllegalArgumentException unknownOp = assertThrows(IllegalArgumentException.class,
					() -> cluster.acquireLock(ch, "coord", "build", null, null));
			assertTrue(unknownOp.getMessage().startsWith("Unknown cluster RPC op"), unknownOp.getMessage());
			assertThrows(IllegalArgumentException.class, () -> cluster.listLocks(ch, null, null));
			assertThrows(IllegalArgumentException.class,
					() -> cluster.pollEventsWithCursor(ch, 0, 50, Set.of(EventType.LOCK_RELEASED), null));
		} finally {
			hubServer.stop(0);
			cluster.disableMdnsAndEnsureHubForTest();
		}
		assertEquals(ClusterMode.HUB, cluster.getClusterStatus().mode());
		assertTrue(cluster.listLocks(ch, null, null).locksAvailable());
	}

	@Test
	void lockToolsBindToTheSessionAgentAndKeepRealEventTypes() throws Exception {
		String ch = "lock-tools-ch";
		McpConnection coordConn = stubConnection("lock-conn-coord");
		McpConnection aliceConn = stubConnection("lock-conn-alice");
		McpConnection bobConn = stubConnection("lock-conn-bob");
		tools.joinChannel(ch, "coord", "Coord", "agy", null, null, null, null, "COORDINATOR", false, null, null, null,
				null, coordConn, null);
		tools.joinChannel(ch, "alice", "Alice", "claude-code", null, null, null, null, null, false, null, null, null,
				null, aliceConn, null);
		tools.joinChannel(ch, "bob", "Bob", "codex", null, null, null, null, null, false, null, null, null, null,
				bobConn, null);

		JsonNode got = mapper.readTree(tools.acquireLock(ch, "Build:Windows", 120, "verify", null, aliceConn));
		assertTrue(got.get("acquired").asBoolean());
		assertTrue(got.get("held").asBoolean());
		assertEquals("build:windows", got.get("lock").get("lockKey").asString());
		assertEquals("alice", got.get("lock").get("ownerAgentId").asString());
		assertEquals(120L, got.get("lock").get("ttlSeconds").asLong());

		JsonNode refused = mapper.readTree(tools.acquireLock(ch, "build:windows", null, null, null, bobConn));
		assertFalse(refused.get("acquired").asBoolean());
		assertEquals("alice", refused.get("lock").get("ownerAgentId").asString());
		assertFalse(refused.get("hint").asString().isEmpty());

		// A session acts only as the agent it joined as.
		assertThrows(ToolCallException.class, () -> tools.releaseLock(ch, "build:windows", "alice", bobConn));
		assertThrows(ToolCallException.class, () -> tools.releaseLock(ch, "build:windows", null, bobConn));
		assertThrows(ToolCallException.class, () -> tools.renewLock(ch, "build:windows", 60, null, bobConn));
		assertThrows(ToolCallException.class,
				() -> tools.forceReleaseLock(ch, "build:windows", "I want it", null, bobConn));
		assertThrows(ToolCallException.class, () -> tools.forceReleaseLock(ch, "build:windows", null, null, coordConn));
		assertThrows(ToolCallException.class,
				() -> tools.acquireLock(ch, "build:windows", null, null, "operator", stubConnection("lock-conn-x")));

		JsonNode listing = mapper.readTree(tools.listLocks(ch, null, "build:", null, bobConn));
		assertTrue(listing.get("locksAvailable").asBoolean());
		assertEquals(1, listing.get("locks").size());
		assertEquals("bob", listing.get("locks").get(0).get("waiters").get(0).asString());

		JsonNode renewed = mapper.readTree(tools.renewLock(ch, "build:windows", 300, null, aliceConn));
		assertTrue(renewed.get("renewed").asBoolean());
		assertEquals(300L, renewed.get("lock").get("ttlSeconds").asLong());
		assertTrue(
				mapper.readTree(tools.releaseLock(ch, "build:windows", null, aliceConn)).get("released").asBoolean());
		assertTrue(mapper.readTree(tools.acquireLock(ch, "build:windows", null, null, null, bobConn)).get("acquired")
				.asBoolean());
		assertTrue(mapper.readTree(tools.forceReleaseLock(ch, "build:windows", "bob is stuck", null, coordConn))
				.get("released").asBoolean());

		// Agents see lock events under their own names, in tool output and in channel state.
		JsonNode polled = mapper
				.readTree(tools.pollEvents(ch, 0L, 100, "LOCK_ACQUIRED,LOCK_RELEASED", false, null, bobConn));
		List<String> types = new ArrayList<>();
		collectEventTypes(polled, types);
		assertEquals(List.of("LOCK_ACQUIRED", "LOCK_RELEASED", "LOCK_ACQUIRED", "LOCK_RELEASED"), types);
		JsonNode state = mapper.readTree(tools.getChannelState(ch, null, 50, bobConn));
		assertTrue(state.get("locksAvailable").asBoolean());
		assertTrue(state.get("locks").isEmpty());
		List<String> stateTypes = new ArrayList<>();
		collectEventTypes(state, stateTypes);
		assertTrue(stateTypes.contains("LOCK_RELEASED"), stateTypes.toString());
	}

	// ── Helpers ────────────────────────────────────────────────────────────

	private static LockResult replayable(
		TigerTeamStore s, String requestId, String op, java.util.concurrent.Callable<Object> call) throws Exception {
		return (LockResult) s.executeIdempotentRpc(requestId, op, call);
	}

	private static void rejoin(TigerTeamStore s, String channel, String agentId, String nodeId, String token) {
		s.joinChannel(channel, agentId, "Rejoined", "claude-code", null, null, null, null, null, null, null, false,
				null, nodeId, true, token);
	}

	private static List<ChannelEvent> eventsAfter(TigerTeamStore s, String channel, long afterSeq) {
		return s.pollEvents(channel, afterSeq, 200, Set.of(), null);
	}

	/**
	 * The lock as {@code listLocks} reports it at {@code nowMs}, or null if it is not held then.
	 */
	private static List<String> requestIds(ClusterSnapshot snapshot) {
		return snapshot.processedRequests().stream().map(r -> r.requestId()).toList();
	}

	private static ChannelLock lock(TigerTeamStore s, String channel, String lockKey, long nowMs) {
		return s.listLocks(channel, null, lockKey, nowMs).stream().filter(l -> l.lockKey().equals(lockKey)).findFirst()
				.orElse(null);
	}

	private static ChannelEvent event(EventType type, String kind, String marker) {
		Map<String, Object> details = new java.util.LinkedHashMap<>();
		details.put("kind", kind);
		if (marker != null) {
			details.put("eventType", marker);
		}
		return new ChannelEvent(1L, "ch", type, "actor", "target", "summary", details, List.of(), "now");
	}

	private static void assertSame3LockEvents(List<ChannelEvent> events) {
		assertEquals(List.of(EventType.LOCK_ACQUIRED, EventType.LOCK_RELEASED, EventType.LOCK_ACQUIRED),
				events.stream().map(ChannelEvent::type).filter(EventType::isLockEvent).toList());
	}

	/** Sends the snapshot through the cluster mapper and back, as replication does. */
	private ClusterSnapshot overTheWire(ClusterSnapshot snapshot) {
		return mapper.readValue(TigerTeamClusterService.wireMapper(mapper).writeValueAsString(snapshot),
				ClusterSnapshot.class);
	}

	/**
	 * Counts event objects in a payload and fails on any whose type a protocol 1 node cannot parse.
	 */
	private static int countProtocol1EventTypes(JsonNode node) {
		int count = 0;
		if (node.isObject() && node.has("seq") && node.has("type") && node.has("details")) {
			assertTrue(PROTOCOL_1_EVENT_TYPES.contains(node.get("type").asString()),
					"event type on the wire: " + node.get("type"));
			count++;
		}
		for (JsonNode child : node) {
			count += countProtocol1EventTypes(child);
		}
		return count;
	}

	private static void collectEventTypes(JsonNode node, List<String> into) {
		if (node.isObject() && node.has("seq") && node.has("type") && node.has("details")) {
			into.add(node.get("type").asString());
		}
		for (JsonNode child : node) {
			collectEventTypes(child, into);
		}
	}

	private static String error(String errorType, String message) {
		return "{\"ok\":false,\"errorType\":\"" + errorType + "\",\"error\":\"" + message + "\"}";
	}

	private static void respond(com.sun.net.httpserver.HttpExchange ex, int status, String body, String protocol)
			throws java.io.IOException {
		byte[] out = body.getBytes(StandardCharsets.UTF_8);
		ex.getResponseHeaders().add("Content-Type", "application/json");
		ex.getResponseHeaders().add(TigerTeamClusterService.HEADER_PROTOCOL_VERSION, protocol);
		ex.getResponseHeaders().add(TigerTeamClusterService.HEADER_MIN_PROTOCOL_VERSION, "1");
		ex.sendResponseHeaders(status, out.length);
		ex.getResponseBody().write(out);
		ex.close();
	}

	private Response signedLoopbackRpc(String secret, Map<String, Object> rpcPayload) {
		byte[] bodyBytes = mapper.writeValueAsBytes(rpcPayload);
		String ts = Long.toString(Instant.now().getEpochSecond());
		String nonce = TigerTeamTlsAndAuth.randomHex(16);
		String sig = TigerTeamTlsAndAuth.computeRequestSignature(secret, TigerTeamTlsAndAuth.LOOPBACK_CHANNEL_BINDING,
				"POST", "/api/cluster/rpc", ts, nonce, TigerTeamTlsAndAuth.sha256Hex(bodyBytes));
		return RestAssured.given().header("Content-Type", "application/json")
				.header(TigerTeamTlsAndAuth.HEADER_AUTH_TS, ts).header(TigerTeamTlsAndAuth.HEADER_AUTH_NONCE, nonce)
				.header(TigerTeamTlsAndAuth.HEADER_AUTH_SIG, sig).body(bodyBytes).post("/api/cluster/rpc");
	}

	/** A store of its own in {@code dir}, with the given offline grace period for locks. */
	private TigerTeamStore newIsolatedStore(Path dir, int lockOfflineGraceSeconds) {
		TigerTeamStore s = new TigerTeamStore();
		s.mapper = this.mapper;
		s.setSchemaVersionBoundsForTest(TigerTeamModel.SQLITE_SCHEMA_VERSION,
				TigerTeamModel.MIN_SUPPORTED_SQLITE_SCHEMA_VERSION, TigerTeamModel.MIN_READER_SQLITE_SCHEMA_VERSION);
		s.config = (TigerTeamConfig) Proxy.newProxyInstance(TigerTeamConfig.class.getClassLoader(),
				new Class<?>[] {TigerTeamConfig.class}, (proxy, method, args) -> switch (method.getName()) {
				case "dataDir" -> dir.toAbsolutePath().toString();
				case "allowAgentCoordinatorClaim" -> true;
				case "maxWaitSeconds" -> 30;
				case "heartbeatIntervalSeconds" -> 3;
				case "leaseTimeoutSeconds" -> 10;
				case "offlineMemberTtlSeconds" -> 86400;
				case "offlineMemberStartupGraceSeconds" -> 900;
				case "lockDefaultTtlSeconds" -> 1800;
				case "lockMaxTtlSeconds" -> 86_400;
				case "lockOfflineGraceSeconds" -> lockOfflineGraceSeconds;
				case "equals" -> proxy == args[0];
				case "hashCode" -> System.identityHashCode(proxy);
				case "toString" -> "TestConfig[" + dir + "]";
				default -> {
					Class<?> type = method.getReturnType();
					yield type == boolean.class ? Boolean.FALSE
							: type == int.class ? Integer.valueOf(0) : type == Optional.class ? Optional.empty() : null;
				}
				});
		s.init();
		stores.add(s);
		return s;
	}

	private static McpConnection stubConnection(String id) {
		return (McpConnection) Proxy.newProxyInstance(McpConnection.class.getClassLoader(),
				new Class<?>[] {McpConnection.class}, (proxy, method, args) -> switch (method.getName()) {
				case "id" -> id;
				case "status" -> McpConnection.Status.IN_OPERATION;
				case "isTransient" -> false;
				case "equals" -> proxy == args[0];
				case "hashCode" -> System.identityHashCode(proxy);
				case "toString" -> "StubMcpConnection[" + id + "]";
				default -> null;
				});
	}
}
