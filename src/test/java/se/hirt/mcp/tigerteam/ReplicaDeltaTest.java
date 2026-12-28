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

import java.nio.file.Files;
import java.nio.file.Path;
import java.sql.SQLException;
import java.util.List;
import java.util.Map;
import java.util.Random;
import java.util.concurrent.TimeUnit;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import se.hirt.mcp.tigerteam.TigerTeamModel.AccessLevel;
import se.hirt.mcp.tigerteam.TigerTeamModel.ClusterDelta;
import se.hirt.mcp.tigerteam.ReplicaDelta.Outcome;
import tools.jackson.databind.node.ObjectNode;

import static org.junit.jupiter.api.Assertions.*;
import static se.hirt.mcp.tigerteam.ReplicaSyncTest.open;

class ReplicaDeltaTest {
	private static void write(TigerTeamStore hub, String name, String content) {
		hub.writeDocument("team", name, "operator", content, null, "test", null, null, Map.of());
	}

	private static void seed(TigerTeamStore hub, TigerTeamStore spoke) {
		hub.upsertClusterVoter(hub.storageInstanceId(), "hub", "http://127.0.0.1:5190");
		hub.createChannel("team", "", "operator", "plan");
		write(hub, "doc.md", "initial");
		write(hub, "untouched.md", "unchanged");
		assertTrue(spoke.importClusterSnapshot(hub.exportClusterSnapshot("hub", 5)));
	}

	private static ClusterDelta delta(TigerTeamStore hub, ReplicaDelta.Request request) {
		var wire = hub.mapper
				.writeValueAsBytes(assertInstanceOf(ClusterDelta.class, hub.exportDelta("hub", 5, request)));
		return hub.mapper.readValue(wire, ClusterDelta.class);
	}

	private static ClusterDelta sync(TigerTeamStore hub, TigerTeamStore spoke) throws Exception {
		var sent = ReplicaDelta.Request.from(spoke.replicaHead(), true);
		var d = delta(hub, sent);
		assertEquals(Outcome.APPLIED, spoke.importDelta(d, sent));
		assertTrue(spoke.replicaHead().fresh(5));
		assertEquals(hub.stateVersion(), spoke.stateVersion());
		var full = hub.exportClusterSnapshot("hub", 5);
		var installed = spoke.exportClusterSnapshot("hub", 5);
		assertEquals(full.channels(), installed.channels());
		assertEquals(full.documents(), installed.documents());
		assertEquals(full.events(), installed.events());
		assertEquals(full.members(), installed.members());
		assertEquals(full.memberTokenHashes(), installed.memberTokenHashes());
		assertEquals(full.reservedMembers(), installed.reservedMembers());
		assertEquals(full.voters(), installed.voters());
		assertEquals(full.processedRequests(), installed.processedRequests());
		assertEquals(full.tasks(), installed.tasks());
		assertEquals(full.taskCounters(), installed.taskCounters());
		assertEquals(full.taskRequests(), installed.taskRequests());
		assertEquals(full.tasksState(), installed.tasksState());
		return d;
	}

	@Test
	void slicesAndRecreationPreserveUnrelatedHistory(
		@TempDir
		Path dir) throws Exception {
		try (var hub = open(dir.resolve("hub")); var spoke = open(dir.resolve("spoke"))) {
			seed(hub, spoke);
			write(hub, "doc.md", "two");
			write(hub, "doc.md", "three");
			var update = sync(hub, spoke);
			assertTrue(update.tasksUnchanged());
			assertNull(update.tasks());
			assertEquals(1, update.documents().size());
			var revisions = update.documents().getFirst().revisions();
			assertEquals(2, revisions.size());
			assertEquals("two", revisions.getFirst().content());
			assertNull(revisions.getLast().content());
			hub.setDocumentPermissions("team", "doc.md", "operator", null, "READ",
					Map.of("alice", AccessLevel.READ_WRITE), false);
			assertTrue(sync(hub, spoke).documents().getFirst().revisions().isEmpty());
			hub.deleteDocument("team", "doc.md", "operator");
			write(hub, "doc.md", "reborn");
			hub.createChannel("second", "", "operator", "new channel");
			sync(hub, spoke);
			Path file = spoke.dataDirPath().resolve("channels/team/docs/doc.md");
			assertEquals("reborn", Files.readString(file));
			hub.deleteDocument("team", "doc.md", "operator");
			assertEquals(1, sync(hub, spoke).deletedDocuments().size());
			assertFalse(Files.exists(file));
			var rng = new Random(42);
			for (int i = 0; i < 50; i++) {
				if (rng.nextBoolean())
					write(hub, "random" + rng.nextInt(4) + ".md", "value " + i);
				else
					hub.postMessage("team", "operator", "CHAT", null, "post " + i, List.of());
				if (rng.nextInt(4) == 0 || i == 49)
					sync(hub, spoke);
			}
		}
	}

	@Test
	void lockMembershipAndReservationRoundTrip(
		@TempDir
		Path dir) throws Exception {
		try (var hub = open(dir.resolve("hub")); var spoke = open(dir.resolve("spoke"))) {
			seed(hub, spoke);
			var joined = hub.joinChannel("team", "alice", "Alice", "codex", "", "", null, true, "", "node", false);
			hub.updateMemberStatus("team", "alice", "IN_PROGRESS", "working", "", "", "");
			hub.acquireLock("team", "alice", "build", 120, "test");
			sync(hub, spoke);
			assertEquals(1, spoke.exportClusterSnapshot("hub", 5).locks().size());
			hub.renewLock("team", "alice", "build", 240);
			var quiet = sync(hub, spoke);
			assertTrue(quiet.events().isEmpty());
			hub.markAgentOffline("team", "alice", "node", "test", System.currentTimeMillis());
			hub.removeOfflineAgent("team", "alice", "operator", null, "test", null);
			assertEquals(1, sync(hub, spoke).reservedMembers().size());
			assertEquals(1, spoke.listReservedMembers("team").size());
			var returned = hub.joinChannel("team", "alice", null, "codex", null, null, null, null, null, null, null,
					true, "", "node", false, joined.reconnectToken());
			assertEquals(joined.member().agentGuid(), returned.member().agentGuid());
			assertTrue(sync(hub, spoke).reservedMembers().isEmpty());
			hub.markAgentOffline("team", "alice", "node", "test", System.currentTimeMillis());
			hub.removeOfflineAgent("team", "alice", "operator", null, "test", null);
			sync(hub, spoke);
			hub.resetMemberSessionToken("team", "alice", "operator", "release");
			assertTrue(sync(hub, spoke).reservedMembers().isEmpty());
			assertTrue(spoke.listReservedMembers("team").isEmpty());
			hub.joinChannel("team", "bob", "Bob", "codex", "", "", null, true, "", "node", false);
			sync(hub, spoke);
			hub.leaveChannel("team", "bob", "done");
			sync(hub, spoke);
		}
	}

	@Test
	void promotedReplicaChecksReservationsAndOlderWireClearsThem(
		@TempDir
		Path dir) throws Exception {
		try (var hub = open(dir.resolve("hub"));
				var promoted = open(dir.resolve("promoted"));
				var other = open(dir.resolve("other"))) {
			seed(hub, promoted);
			assertTrue(other.importClusterSnapshot(hub.exportClusterSnapshot("hub", 5)));
			var joined = hub.joinChannel("team", "alice", "Alice", "codex", "", "", null, true, "", "node", false);
			hub.markAgentOffline("team", "alice", "node", "test", System.currentTimeMillis());
			hub.removeOfflineAgent("team", "alice", "operator", null, "test", null);
			sync(hub, promoted);
			sync(hub, other);
			promoted.recordLocalHubLeadership(promoted.allocateNextHubEpoch(6));
			assertThrows(SecurityException.class, () -> promoted.joinChannel("team", "alice", "Alice", "codex", "", "",
					null, true, "", "node", false));
			var reclaimed = promoted.joinChannel("team", "alice", null, "codex", null, null, null, null, null, null,
					null, true, "", "node", false, joined.reconnectToken());
			assertEquals(joined.member().agentGuid(), reclaimed.member().agentGuid());
			assertTrue(promoted.listReservedMembers("team").isEmpty());

			// An absent field must clear an existing reservation just like an empty list.
			assertEquals(1, other.listReservedMembers("team").size());
			var request = ReplicaDelta.Request.from(other.replicaHead(), true);
			hub.postMessage("team", "operator", "CHAT", null, "next", List.of());
			ObjectNode wire = hub.mapper.valueToTree(delta(hub, request));
			wire.remove("reservedMembers");
			var older = hub.mapper.treeToValue(wire, ClusterDelta.class);
			assertNull(older.reservedMembers());
			assertEquals(Outcome.APPLIED, other.importDelta(older, request));
			assertTrue(other.listReservedMembers("team").isEmpty());
		}
	}

	@Test
	void equalSequenceNewerVersionAndRollback(
		@TempDir
		Path dir) throws Exception {
		try (var hub = open(dir.resolve("hub")); var spoke = open(dir.resolve("spoke"))) {
			seed(hub, spoke);
			var old = ReplicaDelta.Request.from(spoke.replicaHead(), true);
			hub.upsertClusterVoter("storage", "node", "http://127.0.0.1:5190");
			var first = delta(hub, old);
			hub.upsertClusterVoter("storage", "node", "http://127.0.0.1:5191");
			var second = sync(hub, spoke);
			assertEquals(first.globalLastSeq(), second.globalLastSeq());
			assertEquals(Outcome.ALREADY_CURRENT, spoke.importDelta(first, old));
			assertEquals(second.stateVersion(), spoke.stateVersion());

			var head = spoke.replicaHead();
			var request = ReplicaDelta.Request.from(head, true);
			write(hub, "doc.md", "should roll back");
			var answer = delta(hub, request);
			ObjectNode bad = hub.mapper.valueToTree(answer);
			bad.put("replicaDigest", "invalid");
			assertEquals(Outcome.DIGEST_MISMATCH,
					spoke.importDelta(hub.mapper.treeToValue(bad, ClusterDelta.class), request));
			assertEquals(head, spoke.replicaHead());
			assertEquals("initial", Files.readString(spoke.dataDirPath().resolve("channels/team/docs/doc.md")));
			ObjectNode wrongCreator = hub.mapper.valueToTree(answer);
			((ObjectNode) wrongCreator.path("documents").get(0)).put("createdBy", "other");
			assertEquals(Outcome.DIGEST_MISMATCH,
					spoke.importDelta(hub.mapper.treeToValue(wrongCreator, ClusterDelta.class), request));
			assertEquals(head, spoke.replicaHead());
			ObjectNode gap = hub.mapper.valueToTree(answer);
			((ObjectNode) gap.path("events").get(0)).put("channelSeq", 5000);
			assertEquals(Outcome.GAP, spoke.importDelta(hub.mapper.treeToValue(gap, ClusterDelta.class), request));
			assertEquals(head, spoke.replicaHead());
			try (var c = spoke.openConnection(); var st = c.createStatement()) {
				st.execute(
						"CREATE TRIGGER fail BEFORE INSERT ON document_revisions BEGIN SELECT RAISE(ABORT,'forced'); END");
				assertThrows(SQLException.class, () -> spoke.importDelta(answer, request));
				assertEquals(head, spoke.replicaHead());
				st.execute("DROP TRIGGER fail");
			}
			sync(hub, spoke);
		}
	}

	@Test
	void stampIsCheckedAgainAndIneligibleBasesNeverAdvance(
		@TempDir
		Path dir) throws Exception {
		try (var hub = open(dir.resolve("hub")); var spoke = open(dir.resolve("spoke"))) {
			seed(hub, spoke);
			var head = spoke.replicaHead();
			var request = ReplicaDelta.Request.from(head, true);
			hub.postMessage("team", "operator", "CHAT", null, "new", List.of());
			var answer = delta(hub, request);
			assertTrue(answer.tasksUnchanged());
			try (var c = spoke.openConnection(); var st = c.createStatement()) {
				st.executeUpdate("UPDATE cluster_meta SET task_revision=task_revision+1");
				assertEquals(Outcome.RETRY_TASKS, spoke.importDelta(answer, request));
				st.executeUpdate("UPDATE cluster_meta SET task_revision=task_revision-1");
				for (String changed : List.of("pending_sync_epoch=6", "isolated_writes=1", "replica_stale=1")) {
					st.executeUpdate("UPDATE cluster_meta SET " + changed);
					assertEquals(Outcome.FULL, spoke.importDelta(answer, request));
					assertEquals(head.version(), spoke.stateVersion());
					st.executeUpdate("UPDATE cluster_meta SET pending_sync_epoch=0,isolated_writes=0,replica_stale=0");
				}
			}
			var retry = ReplicaDelta.Request.from(head, false);
			var all = delta(hub, retry);
			assertFalse(all.tasksUnchanged());
			assertNotNull(all.tasks());
			assertEquals(Outcome.APPLIED, spoke.importDelta(all, retry));
			assertEquals("PENDING", spoke.replicaHead().tasks());
		}
	}

	@Test
	void limitsAndUnchangedPrecedence(
		@TempDir
		Path dir) throws Exception {
		try (var hub = open(dir.resolve("hub")); var spoke = open(dir.resolve("spoke"))) {
			seed(hub, spoke);
			var head = spoke.replicaHead();
			var request = ReplicaDelta.Request.from(head, true);
			assertEquals(true, ((Map<?, ?>) hub.exportDelta("hub", 5, request)).get("unchanged"));
			assertEquals(true, ((Map<?, ?>) hub.exportDelta("hub", 6, request)).get("full"));
			for (var high : List.of(new ReplicaDelta.Request(head.version() + 1, head.tail(), 5, null, null, null),
					new ReplicaDelta.Request(head.version(), head.tail() + 1, 5, null, null, null)))
				assertEquals("position ahead", ((Map<?, ?>) hub.exportDelta("hub", 5, high)).get("reason"));
			try (var c = hub.openConnection(); var st = c.createStatement()) {
				st.executeUpdate(
						"""
								WITH RECURSIVE n(i) AS (VALUES(1) UNION ALL SELECT i+1 FROM n WHERE i<2001)
								INSERT INTO channel_events(channel,channel_seq,event_type,actor_id,target_id,summary,details_json,mentions_json,created_at)
								SELECT 'team',100+i,'MESSAGE_POSTED','operator','','message','{}','[]','now' FROM n
								""");
				assertEquals("event limit", ((Map<?, ?>) hub.exportDelta("hub", 5, request)).get("reason"));
				st.executeUpdate("DELETE FROM channel_events WHERE channel_seq>100");
			}
			write(hub, "large.md", "x".repeat(ReplicaDelta.MAX_BYTES + 1));
			assertEquals("content limit", ((Map<?, ?>) hub.exportDelta("hub", 5, request)).get("reason"));
		}
	}

	@Test
	void emptyVotersCannotManufactureAMajority(
		@TempDir
		Path dir) throws Exception {
		try (var hub = open(dir.resolve("hub")); var spoke = open(dir.resolve("spoke"))) {
			seed(hub, spoke);
			var voters = spoke.listClusterVoters();
			var before = spoke.replicaHead();
			assertFalse(voters.isEmpty());
			assertFalse(spoke.hasLiveVoterMajority(System.currentTimeMillis()));
			var request = ReplicaDelta.Request.from(before, true);
			write(hub, "doc.md", "changed");
			ObjectNode wire = hub.mapper.valueToTree(delta(hub, request));
			wire.putArray("voters");
			assertEquals(Outcome.FULL, spoke.importDelta(hub.mapper.treeToValue(wire, ClusterDelta.class), request));
			assertEquals(before, spoke.replicaHead());
			assertEquals(voters, spoke.listClusterVoters());
			assertFalse(spoke.hasLiveVoterMajority(System.currentTimeMillis()));
		}
	}

	@Test
	void transportFallbackCountsOnlyConsecutiveFailuresInOneTerm() {
		var circuit = new ReplicaDelta.Fallback();
		var leader = new ReplicaSync.Leader("hub", "url", 1);
		circuit.select(leader);
		assertFalse(circuit.failedTransport());
		circuit.succeeded();
		assertFalse(circuit.failedTransport());
		circuit.select(leader);
		assertTrue(circuit.failedTransport());
		assertNull(circuit.disabled());
		circuit.select(new ReplicaSync.Leader("hub", "url", 2));
		assertFalse(circuit.failedTransport());
		circuit.select(new ReplicaSync.Leader("other", "url", 2));
		assertFalse(circuit.failedTransport());
	}

	@Test
	void circuitAndIndependentGzipWorker(
		@TempDir
		Path dir) throws Exception {
		var circuit = new ReplicaDelta.Fallback();
		circuit.select(new ReplicaSync.Leader("hub", "url", 1));
		circuit.mismatch();
		assertNull(circuit.disabled());
		circuit.select(new ReplicaSync.Leader("hub", "url", 1));
		circuit.mismatch();
		assertNotNull(circuit.disabled());
		circuit.select(new ReplicaSync.Leader("hub", "url", 2));
		assertNull(circuit.disabled());
		try (var hub = open(dir.resolve("hub"));
				var spoke = open(dir.resolve("spoke"));
				var publisher = new SnapshotPublisher()) {
			seed(hub, spoke);
			write(hub, "doc.md", "abc".repeat(4096));
			var request = ReplicaDelta.Request.from(spoke.replicaHead(), true);
			var payload = publisher.delta(true, hub.mapper, () -> {
				assertEquals("tigerteam-delta", Thread.currentThread().getName());
				return hub.exportDelta("hub", 5, request);
			}).get(5, TimeUnit.SECONDS);
			assertTrue(payload.gzip());
			try (var in = SnapshotPublisher.decoded(new java.io.ByteArrayInputStream(payload.bytes()), true,
					ReplicaDelta.MAX_BYTES)) {
				assertEquals(Outcome.APPLIED, spoke.importDelta(hub.mapper.readValue(in, ClusterDelta.class), request));
			}
		}
	}
}
