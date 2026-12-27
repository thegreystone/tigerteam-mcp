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

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import se.hirt.mcp.tigerteam.TigerTeamModel.AccessLevel;
import se.hirt.mcp.tigerteam.TigerTeamModel.AgentPresence;
import se.hirt.mcp.tigerteam.TigerTeamModel.ChannelEvent;
import se.hirt.mcp.tigerteam.TigerTeamModel.ChannelMember;
import se.hirt.mcp.tigerteam.TigerTeamModel.ClusterSnapshot;
import se.hirt.mcp.tigerteam.TigerTeamModel.EventType;
import se.hirt.mcp.tigerteam.TigerTeamModel.JoinResult;
import se.hirt.mcp.tigerteam.TigerTeamModel.ReplicatedReservedMember;
import se.hirt.mcp.tigerteam.TigerTeamStore.SnapshotImportOutcome;
import tools.jackson.databind.ObjectMapper;
import tools.jackson.databind.node.ObjectNode;

import java.lang.reflect.Proxy;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.sql.Connection;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Properties;
import java.util.Set;
import java.util.concurrent.Callable;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * The reconnect token is the identity: with it a removed agent gets everything back, without it
 * nobody inherits anything.
 */
class TigerTeamReservedMembersTest {
	private static final String CH = "names";
	private static final String OPERATOR = TigerTeamModel.OPERATOR_ACTOR;
	private static final AccessLevel RW = AccessLevel.READ_WRITE;
	private static final int DAY = 86_400;

	private final ObjectMapper mapper = new ObjectMapper();
	private final List<TigerTeamStore> stores = new ArrayList<>();

	@AfterEach
	void closeStores() {
		stores.forEach(TigerTeamStore::close);
	}

	/**
	 * Worker created open.md and own.md. The lead granted it private.md and left other.md alone.
	 */
	private JoinResult setUp(TigerTeamStore s) {
		join(s, "lead", null, false);
		JoinResult worker = join(s, "worker", null, true);
		join(s, "peer", null, false);
		s.writeDocument(CH, "open.md", "worker", "1", null, null, "READ", "READ_WRITE", null);
		s.writeDocument(CH, "own.md", "worker", "1", null, null, "READ", "READ", null);
		s.writeDocument(CH, "private.md", "lead", "1", null, null, "READ_WRITE", "NONE",
				Map.of("worker", RW, "peer", AccessLevel.READ));
		s.writeDocument(CH, "other.md", "lead", "1", null, null, "READ_WRITE", "READ", Map.of("peer", RW));
		return worker;
	}

	private void remove(TigerTeamStore s, String agent) {
		s.markAgentOffline(CH, agent, null, "stopped", System.currentTimeMillis());
		s.removeOfflineAgent(CH, agent, OPERATOR, null, "cleanup", null);
	}

	@Test
	void theTokenReclaimsTheSessionWithAllItsRights(
		@TempDir
		Path root) {
		var s = open(root.resolve("hub"));
		JoinResult worker = setUp(s);
		String token = worker.reconnectToken();
		remove(s, "worker");
		assertEquals(true, last(s, EventType.MEMBER_LEFT).details().get("nameReserved"));
		var reserved = s.listReservedMembers(CH);
		assertEquals(1, reserved.size());
		assertEquals("Worker label", reserved.getFirst().displayName());
		assertEquals(worker.member().agentGuid(), reserved.getFirst().agentGuid());
		assertEquals(OPERATOR, reserved.getFirst().removedBy());
		assertEquals("cleanup", reserved.getFirst().reason());
		assertEquals(Instant.parse(reserved.getFirst().removedAt()).plusSeconds(30L * DAY),
				Instant.parse(reserved.getFirst().expiresAt()));

		long before = s.globalLastEventSeq();
		String hash = hash(token);
		for (Callable<JoinResult> refused : List.<Callable<JoinResult>> of(() -> join(s, "worker", null, true),
				() -> join(s, "worker", "not-the-token", true), () -> join(s, "worker", hash, true),
				() -> propose(s, "worker", hash("minted-by-a-spoke")), () -> propose(s, "worker", hash))) {
			String message = assertThrows(SecurityException.class, refused::call).getMessage();
			assertTrue(message.contains("resetAgentSession") && message.contains("Console"), message);
			assertFalse(message.contains(hash));
		}
		// One token hash is one session, also while its name is reserved.
		assertThrows(SecurityException.class, () -> propose(s, "imposter", hash));
		assertEquals(before, s.globalLastEventSeq());

		JoinResult back = s.joinChannel(CH, "worker", null, "codex", null, null, null, null, null, null, null, true,
				null, "node", true, token);
		assertEquals(worker.member().agentGuid(), back.member().agentGuid());
		assertEquals("Worker label", back.member().displayName());
		ChannelEvent joined = last(s, EventType.MEMBER_JOINED);
		assertEquals(false, joined.details().get("newSession"));
		assertEquals(true, joined.details().get("reclaimed"));
		assertTrue(s.listReservedMembers(CH).isEmpty());
		assertTrue(events(s, EventType.PERMISSIONS_UPDATED).isEmpty(), "removal and reclaim change no permissions");
		assertEquals(Map.of("worker", RW, "peer", AccessLevel.READ), grants(s, "private.md"));
		assertEquals(Map.of("worker", RW), grants(s, "status/worker.md"));
		changePermissions(s, "worker", "open.md");
		changePermissions(s, "worker", "own.md");

		// A second round, and the same answers from a copy that takes over.
		remove(s, "worker");
		var standby = open(root.resolve("standby"));
		assertTrue(standby.importClusterSnapshot(wire(s)));
		assertEquals(s.listReservedMembers(CH), standby.listReservedMembers(CH));
		assertThrows(SecurityException.class, () -> join(standby, "worker", null, true));
		assertEquals(worker.member().agentGuid(), join(standby, "worker", token, true).member().agentGuid());
		changePermissions(standby, "worker", "own.md");
	}

	@ParameterizedTest
	@ValueSource(strings = {"released", "expired", "reset", "left"})
	void everyEndOfASessionCutsItsAccess(
		String cause,
		@TempDir
		Path root) throws Exception {
		var s = open(root.resolve("hub"), DAY, 30 * DAY);
		JoinResult worker = setUp(s);
		String guid = worker.member().agentGuid();
		long now = System.currentTimeMillis();
		if (!cause.equals("left")) {
			s.markAgentOffline(CH, "worker", null, "stopped", now);
		}
		if (cause.equals("released") || cause.equals("expired")) {
			s.removeOfflineAgent(CH, "worker", OPERATOR, null, null, null);
		}
		long before = s.latestEventSeq(CH);
		switch (cause) {
		case "released" -> {
			ChannelMember released = s.resetMemberSessionToken(CH, "worker", "lead", "token lost");
			assertEquals("RESERVATION_RELEASED", released.status());
			assertEquals("", released.agentGuid());
			assertEquals("Worker label", released.displayName());
			assertEquals(AgentPresence.OFFLINE, released.presence());
		}
		case "expired" -> {
			s.startHubGracePeriod(now);
			// The Hub sweeps at least once a minute. Leave out the days, which would only repeat this.
			long end = now + 31L * DAY * 1000;
			s.startHubGracePeriod(end - 1);
			s.expireStaleLeases(end, "hub");
			assertEquals(0, s.expireStaleLeases(end + 1, "hub"), "a reservation expires once");
		}
		case "reset" -> s.resetMemberSessionToken(CH, "worker", "lead", "token lost");
		default -> s.leaveChannel(CH, "worker", "done");
		}
		List<ChannelEvent> emitted = s.pollEvents(CH, before, 50, Set.of(), null).stream()
				.filter(e -> e.type() != EventType.MEMBER_OFFLINE).toList();
		ChannelEvent end = emitted.getFirst();
		assertEquals("worker", end.targetId());
		assertEquals(guid, end.details().get(cause.equals("left") ? "agentGuid" : "previousAgentGuid"));
		List<ChannelEvent> cuts = emitted.stream().filter(e -> e.type() == EventType.PERMISSIONS_UPDATED).toList();
		assertEquals(emitted.size() - 1, cuts.size());
		// open.md has no exception for the worker: collaborators may write it anyway. other.md never named it.
		assertEquals(List.of("own.md", "private.md", "status/worker.md"),
				cuts.stream().map(ChannelEvent::targetId).toList());
		for (ChannelEvent cut : cuts) {
			assertEquals(end.actorId(), cut.actorId());
			assertEquals("worker", cut.details().get("identityEnded"));
			assertEquals(cause, cut.details().get("cause"));
			assertTrue(cut.mentions().isEmpty());
			assertFalse(((Map<?, ?>) cut.details().get("agentOverrides")).containsKey("worker"));
		}
		assertEquals(Map.of("peer", "READ"), cuts.get(1).details().get("agentOverrides"));

		var standby = open(root.resolve("standby"));
		assertTrue(standby.importClusterSnapshot(wire(s)));
		for (var hub : List.of(s, standby)) {
			assertTrue(hub.listReservedMembers(CH).isEmpty());
			assertEquals(Map.of("peer", AccessLevel.READ), grants(hub, "private.md"));
			assertEquals(Map.of("peer", RW), grants(hub, "other.md"));
			// The old token starts a new session like any other join. It brings nothing back.
			JoinResult next = join(hub, "worker", worker.reconnectToken(), true);
			assertNotEquals(guid, next.member().agentGuid());
			hub.writeDocument(CH, "open.md", "worker", "2", null, null, null, null, null);
			assertThrows(SecurityException.class, () -> changePermissions(hub, "worker", "open.md"));
			assertThrows(SecurityException.class,
					() -> hub.writeDocument(CH, "own.md", "worker", "2", null, null, null, null, null));
			assertThrows(SecurityException.class, () -> hub.readDocument(CH, "private.md", "worker", null));

			// Its own status document is the exception, and even there it is not the creator.
			assertEquals(Map.of("worker", RW), grants(hub, "status/worker.md"));
			ChannelEvent grant = last(hub, EventType.PERMISSIONS_UPDATED);
			assertEquals("status/worker.md", grant.targetId());
			assertTrue(grant.seq() > last(hub, EventType.MEMBER_JOINED).seq());
			assertTrue(grant.mentions().isEmpty());
			assertFalse(grant.details().containsKey("identityEnded"));
			assertThrows(SecurityException.class, () -> changePermissions(hub, "worker", "status/worker.md"));

			// A document that the new session creates is its own, also under a name used before.
			hub.writeDocument(CH, "fresh.md", "worker", "1", null, null, null, null, null);
			changePermissions(hub, "worker", "fresh.md");
			hub.deleteDocument(CH, "open.md", OPERATOR);
			hub.writeDocument(CH, "open.md", "worker", "1", null, null, "READ", "READ_WRITE", null);
			changePermissions(hub, "worker", "open.md");
		}
	}

	@Test
	void theStatusDocumentIsGrantedOnlyToANewSessionThatAskedForIt(
		@TempDir
		Path root) {
		var s = open(root);
		JoinResult worker = setUp(s);
		join(s, "worker", worker.reconnectToken(), true);
		s.resetMemberSessionToken(CH, "worker", OPERATOR, null);
		int events = events(s, EventType.PERMISSIONS_UPDATED).size();
		JoinResult plain = join(s, "worker", null, false);
		assertEquals(Map.of(), grants(s, "status/worker.md"), "createStatusDoc = false");
		join(s, "worker", plain.reconnectToken(), true);
		assertEquals(Map.of(), grants(s, "status/worker.md"), "not a new session");
		s.setDocumentPermissions(CH, "status/worker.md", "lead", null, "NONE", null, false);
		s.resetMemberSessionToken(CH, "worker", OPERATOR, null);
		join(s, "worker", null, true);
		assertEquals(Map.of(), grants(s, "status/worker.md"), "closed to collaborators");
		s.setDocumentPermissions(CH, "status/worker.md", "lead", null, "READ", null, false);
		s.resetMemberSessionToken(CH, "worker", OPERATOR, null);
		s.setDocumentPermissions(CH, "status/worker.md", "lead", null, null, Map.of("worker", AccessLevel.READ), false);
		join(s, "worker", null, true);
		assertEquals(Map.of("worker", AccessLevel.READ), grants(s, "status/worker.md"), "the coordinator's choice");
		assertEquals(events + 3, events(s, EventType.PERMISSIONS_UPDATED).size());
	}

	@Test
	void theCreatorCheckReadsEventsFromOlderVersionsAndIgnoresText(
		@TempDir
		Path root) throws Exception {
		var s = open(root);
		JoinResult worker = setUp(s);
		s.updateMemberStatus(CH, "worker", "\"sessionTokenReset\":true", "{\"reservationReleased\":true}", null, null,
				"\"reservationExpired\": true");
		changePermissions(s, "worker", "own.md");

		// Version 0.1.0 ends a session without naming it.
		s.resetMemberSessionToken(CH, "worker", OPERATOR, null);
		sql(s, "UPDATE channel_events SET details_json='{\"sessionTokenReset\":true}' WHERE seq=(SELECT MAX(seq) "
				+ "FROM channel_events WHERE event_type='MEMBER_STATUS_UPDATED')");
		join(s, "worker", null, true);
		s.writeDocument(CH, "open.md", "worker", "2", null, null, null, null, null);
		assertThrows(SecurityException.class, () -> changePermissions(s, "worker", "open.md"));

		s.writeDocument(CH, "logless.md", "peer", "1", null, null, null, null, null);
		sql(s, "DELETE FROM channel_events WHERE event_type='DOCUMENT_CREATED' AND target_id='logless.md'");
		assertThrows(SecurityException.class, () -> changePermissions(s, "peer", "logless.md"));
	}

	@Test
	void aRepeatedReleaseReturnsTheRecordedAnswer(
		@TempDir
		Path root) throws Exception {
		var s = open(root);
		setUp(s);
		remove(s, "worker");
		assertThrows(SecurityException.class, () -> s.resetMemberSessionToken(CH, "worker", "peer", null));
		assertThrows(IllegalArgumentException.class, () -> s.resetMemberSessionToken(CH, "nobody", "lead", null));
		Callable<Object> release = () -> s.resetMemberSessionToken(CH, "worker", "lead", "token lost");
		var first = (ChannelMember) s.executeIdempotentRpc("release-1", "resetMemberSessionToken", release);
		assertEquals("RESERVATION_RELEASED", first.status());
		JoinResult next = join(s, "worker", null, true);
		long before = s.globalLastEventSeq();
		assertEquals(first, s.executeIdempotentRpc("release-1", "resetMemberSessionToken", release));
		assertEquals(before, s.globalLastEventSeq());
		assertEquals(next.member().agentGuid(), member(s, "worker").agentGuid());
		assertEquals(Map.of("worker", RW), grants(s, "status/worker.md"));
		assertThrows(IllegalArgumentException.class, () -> s.executeIdempotentRpc("release-1",
				"resetMemberSessionToken", () -> s.resetMemberSessionToken(CH, "peer", "lead", null)));

		// Version 0.1.0 reads the answer as a normal member entry.
		String json = mapper.writeValueAsString(first);
		assertEquals(first, mapper.readValue(json, ChannelMember.class));
		assertFalse(json.contains("null"), json);
	}

	@Test
	void theConsoleReleasesOnlyTheReservationItShows(
		@TempDir
		Path root) {
		var s = open(root);
		JoinResult worker = setUp(s);
		String guid = worker.member().agentGuid();
		assertThrows(IllegalArgumentException.class, () -> s.releaseReservedMember(CH, "worker", null, guid));
		remove(s, "worker");
		assertThrows(IllegalArgumentException.class, () -> s.releaseReservedMember(CH, "worker", null, null));
		assertThrows(IllegalArgumentException.class, () -> s.releaseReservedMember(CH, "worker", null, "stale"));
		assertThrows(IllegalArgumentException.class, () -> s.setCoordinator(CH, "worker", OPERATOR, null));
		assertThrows(IllegalArgumentException.class, () -> s.setCoordinator(CH, "worker", "lead", null));
		join(s, "worker", worker.reconnectToken(), true);
		assertThrows(IllegalArgumentException.class, () -> s.releaseReservedMember(CH, "worker", null, guid));
		assertEquals(guid, member(s, "worker").agentGuid());
		remove(s, "worker");
		assertEquals("RESERVATION_RELEASED", s.releaseReservedMember(CH, "worker", "done", guid).status());
		ChannelEvent released = events(s, EventType.MEMBER_STATUS_UPDATED).getLast();
		assertEquals(true, released.details().get("reservationReleased"));
		assertEquals("done", released.details().get("reason"));
		assertEquals("worker", s.setCoordinator(CH, "worker", OPERATOR, null).channel().coordinatorId());
	}

	@Test
	void onlyAMemberWithASessionLeavesAReservation(
		@TempDir
		Path root) {
		var s = open(root);
		JoinResult worker = setUp(s);
		s.resetMemberSessionToken(CH, "worker", OPERATOR, null);
		s.removeOfflineAgent(CH, "worker", OPERATOR, null, null, "");
		assertEquals(false, last(s, EventType.MEMBER_LEFT).details().get("nameReserved"));
		assertTrue(s.listReservedMembers(CH).isEmpty());
		assertNotEquals(worker.member().agentGuid(), join(s, "worker", null, true).member().agentGuid());
		s.leaveChannel(CH, "worker", null);
		assertTrue(s.listReservedMembers(CH).isEmpty());
		join(s, "worker", null, true);
	}

	@Test
	void expiryKeepsToItsPeriodAndTheRulesOfTheSweep(
		@TempDir
		Path root) throws Exception {
		long now = System.currentTimeMillis();
		for (int ttl : List.of(0, -1, 5)) {
			var s = open(root.resolve("ttl" + ttl), 0, ttl);
			setUp(s);
			remove(s, "worker");
			long removed = Instant.parse(s.listReservedMembers(CH).getFirst().removedAt()).toEpochMilli();
			s.startHubGracePeriod(now);
			s.expireStaleLeases(removed + 4_999, "hub");
			assertEquals(1, s.listReservedMembers(CH).size());
			if (ttl <= 0) {
				assertEquals("", s.listReservedMembers(CH).getFirst().expiresAt());
				s.startHubGracePeriod(now + 400L * DAY * 1000);
				s.expireStaleLeases(now + 400L * DAY * 1000, "hub");
				assertEquals(1, s.listReservedMembers(CH).size());
				continue;
			}
			// A node that is not the Hub, or that cannot reach a majority, frees nothing.
			s.stopHubPruning();
			s.expireStaleLeases(removed + 5_000, "hub");
			assertEquals(1, s.listReservedMembers(CH).size());
			s.startHubGracePeriod(now);
			s.upsertClusterVoter("v2", "away", "https://away.test");
			s.upsertClusterVoter("v3", "gone", "https://gone.test");
			s.expireStaleLeases(removed + 5_000, "hub");
			assertEquals(1, s.listReservedMembers(CH).size());
			sql(s, "DELETE FROM cluster_voters");
			sql(s, "UPDATE channel_reserved_members SET removed_at='unreadable'");
			s.expireStaleLeases(removed + 5_001, "hub");
			assertEquals(1, s.listReservedMembers(CH).size());
			sql(s, "UPDATE channel_reserved_members SET removed_at='" + Instant.ofEpochMilli(removed) + "'");
			long version = s.stateVersion();
			s.expireStaleLeases(removed + 5_002, "hub");
			assertTrue(s.listReservedMembers(CH).isEmpty());
			assertTrue(s.stateVersion() > version, "Spokes must notice");
			ChannelEvent expired = events(s, EventType.MEMBER_STATUS_UPDATED).getLast();
			assertEquals(OPERATOR, expired.actorId());
			assertEquals(true, expired.details().get("reservationExpired"));
			assertTrue(expired.mentions().isEmpty());
		}
	}

	@Test
	void anOlderHubClearsReservationsAndACutStaysCut(
		@TempDir
		Path root) throws Exception {
		var s = open(root.resolve("hub"));
		s.allocateNextHubEpoch(1);
		JoinResult worker = setUp(s);
		remove(s, "worker");
		remove(s, "peer");
		s.resetMemberSessionToken(CH, "worker", OPERATOR, null);
		var spoke = open(root.resolve("spoke"));
		assertTrue(spoke.importClusterSnapshot(wire(s)));
		assertEquals(List.of("peer"), spoke.listReservedMembers(CH).stream().map(r -> r.agentId()).toList());
		String wire = TigerTeamClusterService.wireMapper(mapper).writeValueAsString(s.exportClusterSnapshot("hub", 2));
		assertTrue(wire.contains("reservedMembers"));

		// The older Hub took over with a copy that knows nothing of reservations, and exports none.
		var tree = (ObjectNode) mapper.readTree(wire);
		tree.remove("reservedMembers");
		tree.put("hubEpoch", 3L);
		tree.put("hubStorageInstanceId", "older-hub");
		ClusterSnapshot older = mapper.treeToValue(tree, ClusterSnapshot.class);
		assertNull(older.reservedMembers());
		for (var target : List.of(spoke, open(root.resolve("new")))) {
			assertEquals(SnapshotImportOutcome.APPLIED, target.importClusterSnapshotWithOutcome(older));
			assertTrue(target.listReservedMembers(CH).isEmpty());
			assertFalse(grants(target, "private.md").containsKey("worker"));
			join(target, "worker", worker.reconnectToken(), true);
			assertThrows(SecurityException.class, () -> changePermissions(target, "worker", "open.md"));
			join(target, "peer", null, true);
		}
	}

	@Test
	void aMemberAdmittedByAnOlderHubIsLeftAlone(
		@TempDir
		Path root) throws Exception {
		var s = open(root, 0, 5);
		JoinResult worker = setUp(s);
		remove(s, "worker");
		var row = s.exportClusterSnapshot("hub", 1).reservedMembers().getFirst();
		join(s, "worker", worker.reconnectToken(), true);
		s.resetMemberSessionToken(CH, "worker", OPERATOR, null);
		JoinResult next = join(s, "worker", null, true);
		put(s, row);
		assertTrue(s.listReservedMembers(CH).isEmpty());
		assertThrows(SecurityException.class, () -> join(s, "worker", worker.reconnectToken(), true));
		assertThrows(IllegalArgumentException.class,
				() -> s.releaseReservedMember(CH, "worker", null, worker.member().agentGuid()));
		long before = s.globalLastEventSeq();
		long later = System.currentTimeMillis() + 5_000;
		s.startHubGracePeriod(later);
		s.expireStaleLeases(later, "hub");
		assertEquals(before, s.globalLastEventSeq());
		assertEquals(Map.of("worker", RW), grants(s, "status/worker.md"));
		assertTrue(s.exportClusterSnapshot("hub", 1).reservedMembers().isEmpty());

		put(s, row);
		join(s, "worker", next.reconnectToken(), true);
		assertTrue(s.exportClusterSnapshot("hub", 1).reservedMembers().isEmpty());
		put(s, row);
		remove(s, "worker");
		assertEquals(next.member().agentGuid(), s.listReservedMembers(CH).getFirst().agentGuid());
	}

	@Test
	void anUpgradedCopyFetchesReservationsAgainAndKeepsItsGuards(
		@TempDir
		Path root) throws Exception {
		var hub = open(root.resolve("hub"));
		hub.allocateNextHubEpoch(1);
		setUp(hub);
		remove(hub, "worker");
		var spoke = open(root.resolve("spoke"));
		assertTrue(spoke.importClusterSnapshot(wire(hub)));
		assertFalse(spoke.replicaHead().stale());
		assertEquals(SnapshotImportOutcome.ALREADY_CURRENT, spoke.importClusterSnapshotWithOutcome(wire(hub)));
		spoke.close();
		// What the previous version left: the same events and state version, but no such table.
		var disk = root.resolve("spoke");
		try (var c = connect(disk); var st = c.createStatement()) {
			st.execute("DROP TABLE channel_reserved_members");
		}
		spoke = open(disk);
		assertTrue(spoke.replicaHead().stale());
		assertTrue(spoke.listReservedMembers(CH).isEmpty());
		assertEquals(SnapshotImportOutcome.APPLIED, spoke.importClusterSnapshotWithOutcome(wire(hub)));
		assertEquals(hub.listReservedMembers(CH), spoke.listReservedMembers(CH));
		spoke.close();
		spoke = open(disk);
		assertFalse(spoke.replicaHead().stale(), "an ordinary restart needs no new copy");

		for (String change : List.of("UPDATE channel_reserved_members SET reason='x'",
				"INSERT INTO channel_reserved_members SELECT channel,'other',display_name,session_token_hash,"
						+ "removed_at,removed_by,reason FROM channel_reserved_members LIMIT 1",
				"DELETE FROM channel_reserved_members")) {
			sql(spoke, change);
			assertTrue(spoke.replicaHead().stale(), change);
			assertTrue(spoke.importClusterSnapshot(wire(hub)));
			assertEquals(hub.listReservedMembers(CH), spoke.listReservedMembers(CH));
			assertFalse(spoke.replicaHead().stale());
		}
		// An older process replaces the channels. The names must survive until this version repairs the copy.
		try (var c = connect(disk); var st = c.createStatement()) {
			st.execute("PRAGMA foreign_keys=ON");
			st.execute("DELETE FROM channels");
			try (var rs = st.executeQuery("SELECT COUNT(*) FROM channel_reserved_members")) {
				assertTrue(rs.next());
				assertEquals(1, rs.getInt(1));
			}
		}
		spoke.close();
		// A missing guard is restored at the next start.
		try (var c = connect(disk); var st = c.createStatement()) {
			st.execute("DROP TRIGGER stale_channel_reserved_members_DELETE");
		}
		spoke = open(disk);
		try (var c = connect(disk);
				var st = c.createStatement();
				var rs = st.executeQuery("SELECT COUNT(*) FROM sqlite_master WHERE type='trigger' "
						+ "AND tbl_name='channel_reserved_members'")) {
			assertTrue(rs.next());
			assertEquals(3, rs.getInt(1));
		}
	}

	@Test
	void eventsAndAnswersNeverCarryTheTokenHash(
		@TempDir
		Path root) {
		var s = open(root);
		JoinResult worker = setUp(s);
		String hash = hash(worker.reconnectToken());
		remove(s, "worker");
		String visible = mapper.writeValueAsString(s.listReservedMembers(CH))
				+ mapper.writeValueAsString(s.getChannelState(CH, "lead", 200))
				+ mapper.writeValueAsString(s.resetMemberSessionToken(CH, "worker", "lead", null))
				+ mapper.writeValueAsString(s.pollEvents(CH, 0, 200, Set.of(), null));
		assertFalse(visible.contains(hash));
		assertFalse(visible.contains(worker.reconnectToken()));
	}

	// ── helpers ──────────────────────────────────────────────────────────────

	private static void changePermissions(TigerTeamStore s, String actor, String document) {
		s.setDocumentPermissions(CH, document, actor, null, null, null, false);
	}

	private static Map<String, AccessLevel> grants(TigerTeamStore s, String document) {
		return s.readDocument(CH, document, OPERATOR, null).summary().acl().agentOverrides();
	}

	private static ChannelMember member(TigerTeamStore s, String agent) {
		return s.getChannelState(CH, null, 0).members().stream().filter(m -> m.agentId().equals(agent)).findFirst()
				.orElseThrow();
	}

	private static List<ChannelEvent> events(TigerTeamStore s, EventType type) {
		return s.pollEvents(CH, 0, 200, Set.of(type), null);
	}

	private static ChannelEvent last(TigerTeamStore s, EventType type) {
		return events(s, type).getLast();
	}

	private static JoinResult join(TigerTeamStore s, String agent, String token, boolean statusDocument) {
		String label = Character.toUpperCase(agent.charAt(0)) + agent.substring(1) + " label";
		return s.joinChannel(CH, agent, label, "codex", null, null, null, null, null, null, null, statusDocument, null,
				"node", true, token);
	}

	private static JoinResult propose(TigerTeamStore s, String agent, String tokenHash) {
		return s.joinChannel(CH, agent, agent, "codex", null, null, null, null, null, null, null, true, null, "spoke",
				true, null, tokenHash);
	}

	private static String hash(String token) {
		return TigerTeamTlsAndAuth.sha256Hex(token.getBytes(StandardCharsets.UTF_8));
	}

	private ClusterSnapshot wire(TigerTeamStore s) {
		return mapper.readValue(
				TigerTeamClusterService.wireMapper(mapper).writeValueAsString(s.exportClusterSnapshot("hub", 2)),
				ClusterSnapshot.class);
	}

	private static Connection connect(Path dir) throws Exception {
		return org.sqlite.JDBC.createConnection("jdbc:sqlite:" + dir.resolve("tigerteam.db"), new Properties());
	}

	private static void sql(TigerTeamStore s, String statement) throws Exception {
		try (var c = connect(s.dataDirPath()); var st = c.createStatement()) {
			st.execute("PRAGMA busy_timeout=5000");
			st.executeUpdate(statement);
		}
	}

	private static void put(TigerTeamStore s, ReplicatedReservedMember row) throws Exception {
		try (var c = connect(s.dataDirPath())) {
			ReservedMembers.put(c, row);
		}
	}

	private TigerTeamStore open(Path dir) {
		return open(dir, DAY, 30 * DAY);
	}

	private TigerTeamStore open(Path dir, int offlineTtl, int reservedTtl) {
		var s = new TigerTeamStore();
		s.mapper = mapper;
		s.config = (TigerTeamConfig) Proxy.newProxyInstance(TigerTeamConfig.class.getClassLoader(),
				new Class<?>[] {TigerTeamConfig.class}, (proxy, method, args) -> switch (method.getName()) {
				case "dataDir" -> dir.toAbsolutePath().toString();
				case "allowAgentCoordinatorClaim" -> true;
				case "leaseTimeoutSeconds" -> 10;
				case "offlineMemberTtlSeconds" -> offlineTtl;
				case "reservedMemberTtlSeconds" -> reservedTtl;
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
}
