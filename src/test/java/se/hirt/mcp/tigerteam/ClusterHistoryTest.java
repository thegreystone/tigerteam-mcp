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

import java.lang.reflect.Proxy;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Optional;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import se.hirt.mcp.tigerteam.ClusterHistory.Side;
import se.hirt.mcp.tigerteam.ClusterHistory.Split;
import se.hirt.mcp.tigerteam.ClusterHistory.Tail;
import se.hirt.mcp.tigerteam.TigerTeamModel.ChannelEvent;
import se.hirt.mcp.tigerteam.TigerTeamModel.ClusterDelta;
import se.hirt.mcp.tigerteam.TigerTeamModel.ClusterSnapshot;
import se.hirt.mcp.tigerteam.TigerTeamModel.ClusterTerm;
import se.hirt.mcp.tigerteam.TigerTeamModel.EventType;
import se.hirt.mcp.tigerteam.TigerTeamStore.SnapshotImportOutcome;
import tools.jackson.databind.ObjectMapper;
import tools.jackson.databind.node.ObjectNode;

import static org.junit.jupiter.api.Assertions.*;

/** Terms, the split point and the rule that decides whether an import needs a copy first. */
class ClusterHistoryTest {
	private static final String CH = "team";
	private final ObjectMapper mapper = new ObjectMapper();
	private final List<TigerTeamStore> stores = new ArrayList<>();
	@TempDir
	Path root;

	@AfterEach
	void close() {
		stores.forEach(TigerTeamStore::close);
	}

	private TigerTeamStore open(String name) {
		var store = new TigerTeamStore();
		store.mapper = mapper;
		store.config = (TigerTeamConfig) Proxy.newProxyInstance(TigerTeamConfig.class.getClassLoader(),
				new Class<?>[] {TigerTeamConfig.class}, (proxy, method, args) -> switch (method.getName()) {
				case "dataDir" -> root.resolve(name).toAbsolutePath().toString();
				case "leaseTimeoutSeconds" -> 10;
				case "offlineMemberTtlSeconds", "reservedMemberTtlSeconds" -> 100;
				case "lockDefaultTtlSeconds", "lockMaxTtlSeconds" -> 3600;
				case "lockOfflineGraceSeconds" -> 30;
				default -> {
					Class<?> type = method.getReturnType();
					yield type == boolean.class ? Boolean.FALSE
							: type == int.class ? Integer.valueOf(0) : type == Optional.class ? Optional.empty() : null;
				}
				});
		store.init();
		stores.add(store);
		return store;
	}

	private static long promote(TigerTeamStore store, long floor) {
		long epoch = store.allocateNextHubEpoch(floor);
		store.recordLocalHubLeadership(epoch);
		return epoch;
	}

	private static void post(TigerTeamStore store, String text) {
		store.postMessage(CH, "operator", "CHAT", null, text, List.of());
	}

	private static ClusterSnapshot snapshot(TigerTeamStore store) {
		return store.exportClusterSnapshot("node", store.replicaHead().imported());
	}

	private static SnapshotImportOutcome follow(TigerTeamStore spoke, TigerTeamStore hub) {
		return spoke.importClusterSnapshotWithOutcome(snapshot(hub));
	}

	/** Two stores with the same history. The first one is its Hub at epoch 5. */
	private TigerTeamStore[] pair() {
		var a = open("a" + stores.size());
		var b = open("b" + stores.size());
		assertEquals(5, promote(a, 5));
		a.createChannel(CH, "", "operator", "plan");
		assertEquals(SnapshotImportOutcome.APPLIED, follow(b, a));
		return new TigerTeamStore[] {a, b};
	}

	private static List<Path> copies(TigerTeamStore store, String folder) throws Exception {
		Path dir = store.dataDirPath().resolve(folder);
		if (!Files.isDirectory(dir))
			return List.of();
		try (var files = Files.list(dir)) {
			return files.filter(p -> p.toString().endsWith(".db")).toList();
		}
	}

	private static List<Path> copies(TigerTeamStore store) throws Exception {
		return copies(store, "isolated-backups");
	}

	private static void sql(TigerTeamStore store, String statement) throws Exception {
		try (var c = store.openConnection(); var st = c.createStatement()) {
			st.execute(statement);
		}
	}

	private static List<ClusterTerm> terms(TigerTeamStore store) throws Exception {
		try (var c = store.openConnection()) {
			return ClusterHistory.tail(c).terms();
		}
	}

	private static ClusterTerm term(String id, long epoch, long seq, long progress) {
		return new ClusterTerm(id, epoch, "store-" + id, seq, progress, seq);
	}

	private static Tail tail(long seq, long progress, ClusterTerm ... terms) {
		return new Tail(List.of(terms), seq, progress, seq);
	}

	// ── Comparison ─────────────────────────────────────────────────────────

	@Test
	void splitPointIsTheSmallerEndOfTheLastCommonTerm() {
		var one = term("one", 1, 0, 0);
		var two = term("two", 2, 10, 3);
		var left = term("left", 3, 20, 5);
		var right = term("right", 3, 18, 6);
		// Both sides left the common term, each at its own position.
		var expected = new Split("two", 18, 5, 18);
		assertEquals(expected, ClusterHistory.split(tail(30, 9, one, two, left), tail(40, 7, one, two, right)));
		assertEquals(expected, ClusterHistory.split(tail(40, 7, one, two, right), tail(30, 9, one, two, left)));
		// One side is still in the common term.
		assertEquals(new Split("two", 18, 4, 18),
				ClusterHistory.split(tail(25, 4, one, two), tail(40, 7, one, two, right)));
		// Terms without any events, and the same epoch and position in two separate terms.
		assertEquals(new Split("two", 10, 3, 10), ClusterHistory.split(tail(10, 3, one, two), tail(10, 3, one, two)));
		assertEquals(new Split("one", 10, 3, 10),
				ClusterHistory.split(tail(12, 3, one, two), tail(12, 3, one, term("other", 2, 10, 3))));
		// The oldest terms are dropped at some point, on one side earlier than on the other.
		assertEquals(expected, ClusterHistory.split(tail(30, 9, two, left), tail(40, 7, one, two, right)));
		assertEquals(new Split(null, 0, 0, 0), ClusterHistory.split(tail(30, 9, one), tail(40, 7, two)));
	}

	@Test
	void bothSidesAlwaysChooseTheSameWinner() {
		var longerAlone = new Side("a", 9, false, 1, 4);
		var emptyMajority = new Side("b", 10, true, 3, 0);
		assertTrue(ClusterHistory.compare(longerAlone, emptyMajority) > 0, "Nothing is lost, so this precedes votes");
		var splitMajority = new Side("b", 2, true, 2, 1);
		assertTrue(ClusterHistory.compare(splitMajority, longerAlone) > 0);
		assertTrue(ClusterHistory.compare(new Side("c", 1, true, 3, 1), splitMajority) > 0, "More live voters");
		assertTrue(ClusterHistory.compare(longerAlone, new Side("c", 99, false, 5, 3)) > 0, "More changes");
		assertTrue(ClusterHistory.compare(new Side("z", 10, false, 1, 4), longerAlone) > 0, "Higher epoch");
		assertTrue(ClusterHistory.compare(longerAlone, new Side("b", 9, false, 1, 4)) > 0, "Smaller storage ID");
		var sides = new ArrayList<Side>();
		for (String id : List.of("a", "b"))
			for (long epoch : new long[] {4, 5})
				for (int voters : new int[] {0, 2, 3})
					for (long changes : new long[] {0, 1, 7})
						sides.add(new Side(id, epoch, voters > 1, voters, changes));
		for (var x : sides)
			for (var y : sides) {
				int order = Integer.signum(ClusterHistory.compare(x, y));
				assertEquals(-order, Integer.signum(ClusterHistory.compare(y, x)), x + " / " + y);
				if (!x.storageId().equals(y.storageId()))
					assertNotEquals(0, order, x + " / " + y);
			}
	}

	@Test
	void eventsWithoutTheMarkAreJudgedByTypeAndDetails() {
		record Case(boolean housekeeping, EventType type, Map<String, Object> details, Boolean mark) {
		}
		var cases = List.of(new Case(true, EventType.MEMBER_OFFLINE, Map.of(), null),
				new Case(true, EventType.NODE_OFFLINE, null, null),
				new Case(true, EventType.MEMBER_LEFT, Map.of("autoPruned", true), null),
				new Case(false, EventType.MEMBER_LEFT, Map.of("autoPruned", false), null),
				new Case(false, EventType.MEMBER_LEFT, Map.of(), null),
				new Case(true, EventType.LOCK_RELEASED, Map.of("reason", "expired"), null),
				new Case(false, EventType.LOCK_RELEASED, Map.of("reason", "released"), null),
				new Case(false, EventType.LOCK_RELEASED, Map.of("reason", "forced"), null),
				new Case(false, EventType.LOCK_RELEASED, Map.of(), null),
				// A stall notice from a version without the mark looks like a real change, so it counts.
				new Case(false, EventType.MESSAGE_POSTED, Map.of("kind", "TASK"), null),
				new Case(true, EventType.MESSAGE_POSTED, Map.of("kind", "TASK"), true),
				new Case(false, EventType.MEMBER_OFFLINE, Map.of(), false));
		for (var c : cases)
			assertEquals(c.housekeeping(),
					ClusterHistory.housekeeping(
							new ChannelEvent(1, CH, c.type(), "a", "b", "", c.details(), List.of(), "", 1L, c.mark())),
					c.toString());
	}

	// ── Terms ──────────────────────────────────────────────────────────────

	@Test
	void everyPromotionAddsOneTermAndStartsAtTheCurrentEnd() throws Exception {
		var s = open("hub");
		assertNull(s.replicaHead().term());
		assertNull(snapshot(s).terms());
		promote(s, 3);
		s.createChannel(CH, "", "operator", "plan");
		sql(s, "UPDATE cluster_meta SET quiet_progress=4,task_revision=7");
		long tail = s.globalLastEventSeq();
		sql(s, "UPDATE cluster_meta SET replica_stale=0");
		promote(s, 0);
		assertFalse(s.replicaHead().marked(), "A promotion says nothing about the quality of the copy");
		var terms = terms(s);
		assertEquals(2, terms.size());
		assertEquals(List.of(3L, 4L), terms.stream().map(ClusterTerm::epoch).toList());
		assertNotEquals(terms.getFirst().termId(), terms.getLast().termId());
		assertEquals(s.storageInstanceId(), terms.getLast().hubStorageInstanceId());
		assertEquals(0L, terms.getFirst().startAfterSeq());
		assertEquals(tail, terms.getLast().startAfterSeq());
		assertEquals(4L, terms.getLast().startAfterProgressSeq());
		assertEquals(7L, terms.getLast().startAfterTaskRevision());
		assertEquals(terms, snapshot(s).terms());
		assertEquals(terms.getLast().termId(), s.replicaHead().term());
		// An export under another epoch would describe rows that are not those of the term.
		assertNull(s.exportClusterSnapshot("node", 9).terms());

		// An elected Hub allocates nothing. This alone must leave a term.
		s.recordLocalHubLeadership(9);
		assertEquals(9L, terms(s).getLast().epoch());
		assertThrows(IllegalStateException.class, () -> s.recordLocalHubLeadership(8));
		assertEquals(3, terms(s).size());
		assertEquals(9, s.replicaHead().localHub());

		sql(s, "WITH RECURSIVE n(i) AS (VALUES(1) UNION ALL SELECT i+1 FROM n WHERE i<600) INSERT INTO cluster_terms "
				+ "SELECT 100+i,'t'||i,9,'" + s.storageInstanceId() + "',0,0,0 FROM n");
		promote(s, 0);
		assertEquals(ClusterHistory.MAX_TERMS, terms(s).size());
		assertEquals(10L, terms(s).getLast().epoch());
	}

	@Test
	void aTermIsRolledBackTogetherWithItsEpoch() throws Exception {
		var s = open("hub");
		promote(s, 3);
		sql(s, "CREATE TRIGGER fail BEFORE UPDATE OF local_hub_epoch ON cluster_meta BEGIN SELECT RAISE(ABORT,'no'); END");
		assertThrows(IllegalStateException.class, () -> s.allocateNextHubEpoch(4));
		assertThrows(IllegalStateException.class, () -> s.recordLocalHubLeadership(4));
		assertEquals(1, terms(s).size());
		assertEquals(3, s.replicaHead().imported());
	}

	@Test
	void anOlderDatabaseGetsTheColumnsAndAsksForACompleteCopy() throws Exception {
		var pair = pair();
		var old = pair[1];
		assertTrue(old.replicaHead().fresh(5));
		try (var c = old.openConnection(); var st = c.createStatement()) {
			for (String op : List.of("INSERT", "UPDATE", "DELETE"))
				st.execute("DROP TRIGGER stale_cluster_terms_" + op);
			st.execute("DROP TRIGGER stale_cluster_meta_UPDATE_OF_quiet_progress");
			st.execute("DROP TABLE cluster_terms");
			st.execute("ALTER TABLE channel_events DROP COLUMN housekeeping");
			st.execute("ALTER TABLE cluster_meta DROP COLUMN quiet_progress");
			st.execute("DROP TRIGGER replica_source_unknown");
			st.execute("ALTER TABLE cluster_meta DROP COLUMN replica_source");
		}
		old.close();
		stores.remove(old);
		var upgraded = open(old.dataDirPath().getFileName().toString());
		assertTrue(upgraded.replicaHead().marked());
		assertNull(upgraded.replicaHead().term());
		// The Hub's position did not change, and still its terms and marks must arrive.
		assertEquals(SnapshotImportOutcome.APPLIED, follow(upgraded, pair[0]));
		assertEquals(terms(pair[0]), terms(upgraded));
		assertTrue(upgraded.replicaHead().fresh(5));
		// An older process on the same file inserts events without naming the new column.
		sql(upgraded,
				"INSERT INTO channel_events(channel,channel_seq,event_type,actor_id,target_id,summary,details_json,"
						+ "mentions_json,created_at) VALUES('team',90,'MEMBER_OFFLINE','x','x','','{}','[]','now')");
		assertNull(snapshot(upgraded).events().getLast().housekeeping());
	}

	// ── Import ─────────────────────────────────────────────────────────────

	@Test
	void aFormerHubKeepsACopyOfItsLastWriteOnlyIfThereIsOne() throws Exception {
		var pair = pair();
		var a = pair[0];
		var b = pair[1];
		promote(b, 6);
		post(b, "new Hub");
		assertEquals(SnapshotImportOutcome.APPLIED, follow(a, b));
		assertEquals(List.of(), copies(a), "Everything had arrived");
		assertEquals(terms(b), terms(a));

		// The other way round, but the last message never left this Hub. It had its majority all the time.
		post(b, "never replicated");
		assertFalse(b.replicaHead().isolated());
		promote(a, 7);
		assertEquals(SnapshotImportOutcome.APPLIED, follow(b, a));
		var copies = copies(b);
		assertEquals(1, copies.size());
		try (var db = java.sql.DriverManager.getConnection("jdbc:sqlite:" + copies.getFirst());
				var rs = db.createStatement()
						.executeQuery("SELECT count(*) FROM channel_events WHERE details_json LIKE '%never repl%'")) {
			assertTrue(rs.next());
			assertEquals(1, rs.getInt(1));
		}
		assertEquals(terms(a), terms(b));
		assertEquals(a.globalLastEventSeq(), b.globalLastEventSeq());
		// The saved part is not copied again.
		post(a, "next");
		assertEquals(SnapshotImportOutcome.APPLIED, follow(b, a));
		assertEquals(1, copies(b).size());
	}

	@Test
	void housekeepingAloneIsNoSplitEvenForAnIsolatedHub() throws Exception {
		var pair = pair();
		var a = pair[0];
		var b = pair[1];
		for (String agent : List.of("lead", "alice", "bob"))
			a.joinChannel(CH, agent, agent, "codex", "", "", null, true, "", "node", true);
		a.acquireLock(CH, "alice", "build", 60, "test");
		a.acquireLock(CH, "bob", "deploy", 60, "test");
		follow(b, a);
		long tail = a.globalLastEventSeq();
		sql(a, "UPDATE cluster_meta SET isolated_writes=1");
		long now = System.currentTimeMillis();
		a.renewLock(CH, "alice", "build", 90);
		a.markNodeOffline("node", "gone", now);
		// Locks expire, then members are pruned, then their names become free.
		a.startHubGracePeriod(now);
		for (int seconds = 30; seconds <= 300; seconds += 30)
			a.expireStaleLeases(now + seconds * 1000L, "hub");
		assertEquals(List.of(), a.listReservedMembers(CH));
		var events = snapshot(a).events().stream().filter(e -> e.seq() > tail).toList();
		var types = events.stream().map(ChannelEvent::type).distinct().toList();
		assertTrue(types.containsAll(List.of(EventType.NODE_OFFLINE, EventType.MEMBER_OFFLINE, EventType.LOCK_RELEASED,
				EventType.MEMBER_LEFT, EventType.MEMBER_STATUS_UPDATED)), types.toString());
		assertEquals(List.of(), events.stream().filter(e -> !Boolean.TRUE.equals(e.housekeeping())).toList());
		promote(b, 6);
		assertEquals(SnapshotImportOutcome.APPLIED, follow(a, b));
		assertEquals(List.of(), copies(a));
		assertFalse(a.replicaHead().isolated());
		assertTrue(a.replicaHead().fresh(6));
	}

	@Test
	void removingAMemberByHandCountsButItsLockDoesNot() throws Exception {
		var a = pair()[0];
		a.joinChannel(CH, "alice", "alice", "codex", "", "", "COLLABORATOR", true, "", "node", true);
		a.acquireLock(CH, "alice", "build", 60, "test");
		a.markAgentOffline(CH, "alice", "node", "test", System.currentTimeMillis());
		var left = a.removeOfflineAgent(CH, "alice", "operator", null, "test", null);
		assertNull(left.housekeeping());
		var released = snapshot(a).events().getLast();
		assertEquals(EventType.LOCK_RELEASED, released.type());
		assertEquals(true, released.housekeeping());
	}

	@Test
	void quietProgressIsASplitWithoutAnyEvent() throws Exception {
		var pair = pair();
		var a = pair[0];
		var b = pair[1];
		sql(a, "UPDATE cluster_meta SET quiet_progress=1,state_version=state_version+1");
		follow(b, a);
		assertEquals(1, b.replicaHead().quietProgress(), "The counter arrives at an equal event tail");
		promote(b, 6);
		sql(b, "UPDATE cluster_meta SET quiet_progress=2");
		promote(a, 7);
		sql(a, "UPDATE cluster_meta SET quiet_progress=2");
		assertEquals(a.globalLastEventSeq(), b.globalLastEventSeq());
		// One report each in two separate terms. The counters are equal, the contents are not.
		assertEquals(SnapshotImportOutcome.APPLIED, follow(b, a));
		assertEquals(1, copies(b).size());
		assertEquals(2, b.replicaHead().quietProgress());
	}

	@Test
	void equalPositionsInDifferentTermsAreNotTheSameState() throws Exception {
		var pair = pair();
		var a = pair[0];
		var b = pair[1];
		promote(a, 6);
		promote(b, 6);
		post(a, "from a");
		post(b, "from b");
		assertEquals(a.globalLastEventSeq(), b.globalLastEventSeq());
		var c = open("c");
		follow(c, a);
		var position = ReplicaDelta.Request.from(c.replicaHead(), true);
		assertTrue(position.path().contains("&term=" + a.replicaHead().term()));
		var query = java.net.URI.create("http://hub" + position.path()).getQuery().split("&");
		assertEquals(position,
				ReplicaDelta.Request.parse(name -> java.util.Arrays.stream(query).filter(q -> q.startsWith(name + "="))
						.map(q -> q.substring(name.length() + 1)).findFirst().orElse(null)));
		sql(b, "UPDATE cluster_meta SET state_version=" + a.stateVersion());
		assertEquals("different term", ((Map<?, ?>) b.exportDelta("node", 6, position)).get("reason"));
		assertEquals(true, ((Map<?, ?>) a.exportDelta("node", 6, position)).get("unchanged"));
		// Same epoch, tail, version and counts. Only the terms tell that these are other rows.
		assertEquals(SnapshotImportOutcome.APPLIED, follow(c, b));
		assertEquals(snapshot(b).events(), snapshot(c).events());
		assertEquals(1, copies(c).size(), "The message from the other Hub exists only here");
	}

	@Test
	void anotherHubsMessageReplacesHousekeepingAtTheSamePosition() throws Exception {
		var pair = pair();
		var a = pair[0];
		var b = pair[1];
		a.joinChannel(CH, "alice", "alice", "codex", "", "", null, true, "", "node", true);
		follow(b, a);
		promote(a, 6);
		promote(b, 6);
		a.markAgentOffline(CH, "alice", "node", "test", System.currentTimeMillis());
		post(b, "must arrive");
		assertEquals(a.globalLastEventSeq(), b.globalLastEventSeq());
		var c = open("c");
		follow(c, a);
		sql(b, "UPDATE cluster_meta SET state_version=" + a.stateVersion());
		// Every position and count is equal and no copy is needed. This must still be a replacement.
		assertEquals(SnapshotImportOutcome.APPLIED, follow(c, b));
		assertEquals(snapshot(b).events(), snapshot(c).events());
		assertEquals(List.of(), copies(c));
	}

	/** What a Hub without terms would send for the same rows. */
	private ClusterSnapshot withoutTerms(ClusterSnapshot snapshot) {
		ObjectNode wire = mapper.valueToTree(snapshot);
		wire.remove(List.of("terms", "quietProgress"));
		return mapper.treeToValue(wire, ClusterSnapshot.class);
	}

	/** Two Hubs at the same epoch, position and version. Only the last message differs. */
	private TigerTeamStore[] twins() throws Exception {
		var pair = pair();
		promote(pair[0], 6);
		promote(pair[1], 6);
		post(pair[0], "from a");
		post(pair[1], "from b");
		// A delta needs at least one voter.
		for (var store : pair)
			store.upsertClusterVoter("voter", "node", "http://127.0.0.1:11");
		for (var store : pair)
			sql(store, "UPDATE cluster_meta SET state_version=50");
		assertEquals(pair[0].globalLastEventSeq(), pair[1].globalLastEventSeq());
		return pair;
	}

	@Test
	void rowsOfUnknownOriginAreReplacedBeforeTheyCarryTerms() throws Exception {
		var twins = twins();
		var a = twins[0];
		var b = twins[1];
		var full = open("full");
		var delta = open("delta");
		for (var spoke : List.of(full, delta)) {
			assertEquals(SnapshotImportOutcome.APPLIED,
					spoke.importClusterSnapshotWithOutcome(withoutTerms(snapshot(a))));
			assertNull(spoke.replicaHead().term());
			assertTrue(spoke.replicaHead().from(a.storageInstanceId(), 6));
		}
		assertEquals(SnapshotImportOutcome.APPLIED, follow(full, b));
		assertEquals(snapshot(b).events(), snapshot(full).events());
		assertEquals(terms(b), terms(full));

		var before = snapshot(delta).events();
		var request = ReplicaDelta.Request.from(delta.replicaHead(), true);
		post(b, "a suffix");
		var suffix = (ClusterDelta) b.exportDelta("node", 6, request);
		assertNotNull(suffix.terms());
		assertEquals(ReplicaDelta.Outcome.FULL, delta.importDelta(suffix, request));
		assertEquals(before, snapshot(delta).events());
		assertNull(delta.replicaHead().term());

		// The same Hub may complete its own rows, whether or not it sent terms before.
		post(a, "its own suffix");
		assertEquals(ReplicaDelta.Outcome.APPLIED,
				delta.importDelta((ClusterDelta) a.exportDelta("node", 6, request), request));
		assertEquals(snapshot(a).events(), snapshot(delta).events());
		assertEquals(terms(a), terms(delta));
	}

	@Test
	void positionsAreComparedOnlyWithinOneHub() throws Exception {
		var twins = twins();
		var a = twins[0];
		var b = twins[1];
		post(a, "one more");
		var spoke = open("spoke");
		follow(spoke, a);
		sql(b, "UPDATE cluster_meta SET state_version=40");
		assertTrue(b.globalLastEventSeq() < spoke.globalLastEventSeq());
		assertEquals(SnapshotImportOutcome.APPLIED, follow(spoke, b));
		assertEquals(snapshot(b).events(), snapshot(spoke).events());
		assertEquals(1, copies(spoke).size());
		assertTrue(spoke.replicaHead().fresh(6));

		// An answer that this Hub sent earlier is still too old.
		sql(b, "UPDATE cluster_meta SET state_version=39");
		assertEquals(SnapshotImportOutcome.REJECTED_STALE, follow(spoke, b));
	}

	@Test
	void aPromotionStopsAnImportEvenDuringTheCopy() throws Exception {
		var twins = twins();
		var a = twins[0];
		var b = twins[1];
		post(b, "b is ahead");
		var before = snapshot(a);
		// Nobody serves when the import starts. The copy releases the writer lock, and then somebody does.
		var asked = new java.util.concurrent.atomic.AtomicInteger();
		a.setLocalHubCheckForTest(() -> {
			assertEquals(asked.get() == 0 ? 0 : 1, copyFiles(a));
			return asked.getAndIncrement() > 0;
		});
		assertEquals(SnapshotImportOutcome.LOCAL_HUB, follow(a, b));
		assertEquals(2, asked.get());
		assertEquals(before.events(), snapshot(a).events());
		assertEquals(before.terms(), terms(a));
		assertEquals(0, copyFiles(a), "The import did not happen, so its copy is of no use");

		a.setLocalHubCheckForTest(() -> true);
		assertEquals(SnapshotImportOutcome.LOCAL_HUB, follow(a, b));
		a.setLocalHubCheckForTest(() -> false);
		assertEquals(SnapshotImportOutcome.APPLIED, follow(a, b));
		assertEquals(1, copyFiles(a));

		var request = ReplicaDelta.Request.from(a.replicaHead(), true);
		post(b, "next");
		var delta = (ClusterDelta) b.exportDelta("node", 6, request);
		a.setLocalHubCheckForTest(() -> true);
		assertEquals(ReplicaDelta.Outcome.LOCAL_HUB, a.importDelta(delta, request));
		assertNotEquals(snapshot(b).events(), snapshot(a).events());
		a.setLocalHubCheckForTest(() -> false);
		assertEquals(ReplicaDelta.Outcome.APPLIED, a.importDelta(delta, request));
	}

	private static int copyFiles(TigerTeamStore store) {
		try {
			return copies(store).size();
		} catch (Exception e) {
			throw new AssertionError(e);
		}
	}

	@Test
	void theHubLockTellsWhetherAHubServesFromADirectory() throws Exception {
		var store = open("store");
		var lock = store.dataDirPath().resolve("hub.lock");
		Files.deleteIfExists(lock);
		assertFalse(store.hubServesFromHere());
		assertFalse(Files.exists(lock), "Asking leaves no file behind");
		try (var file = java.nio.channels.FileChannel.open(lock, java.nio.file.StandardOpenOption.CREATE,
				java.nio.file.StandardOpenOption.WRITE)) {
			assertFalse(store.hubServesFromHere());
			try (var held = file.lock()) {
				assertTrue(held.isValid());
				assertTrue(store.hubServesFromHere());
			}
			assertFalse(store.hubServesFromHere());
		}
	}

	@Test
	void aLateChangeNeverEntersTheTermOfAnotherHub() throws Exception {
		var twins = twins();
		var a = twins[0];
		var b = twins[1];
		follow(a, b);
		// It passed the Hub check of its process before that one stepped down.
		assertThrows(IllegalStateException.class, () -> post(a, "too late"));
		assertEquals(snapshot(b).events(), snapshot(a).events());
		assertFalse(a.replicaHead().isolated());
		sql(a, "DELETE FROM cluster_voters");
		promote(a, 7);
		sql(a, "UPDATE cluster_meta SET isolated_writes=0");
		post(a, "a term of its own");
		assertEquals(7L, terms(a).getLast().epoch());
		assertFalse(a.replicaHead().isolated(), "This Hub does not lack a majority");

		// An older version replaced the rows under the Hub. It goes on without terms, and every change gets a copy.
		sql(a, "UPDATE cluster_meta SET last_imported_seq=last_imported_seq+1");
		assertEquals("", a.replicaHead().source());
		post(a, "whose rows are these");
		assertEquals(List.of(), terms(a));
		assertTrue(a.replicaHead().isolated());
	}

	@Test
	void openingADatabaseRestoresWhatTellsTheOrigin() throws Exception {
		var s = open("store");
		for (String object : List.of("TRIGGER replica_source_unknown", "TABLE history_copies")) {
			String count = "SELECT count(*) FROM sqlite_master WHERE name='" + object.split(" ")[1] + "'";
			sql(s, "DROP " + object);
			for (int expected = 0; expected < 2; expected++) {
				if (expected == 1)
					open("store");
				try (var c = s.openConnection(); var rs = c.createStatement().executeQuery(count)) {
					assertTrue(rs.next());
					assertEquals(expected, rs.getInt(1), object);
				}
			}
		}
	}

	@Test
	void theSameHistoryIsSavedOnlyOnce() throws Exception {
		var twins = twins();
		var spoke = open("spoke");
		follow(spoke, twins[0]);
		for (int i = 0; i < 3; i++) {
			assertEquals(SnapshotImportOutcome.APPLIED, follow(spoke, twins[1]));
			assertEquals(SnapshotImportOutcome.APPLIED, follow(spoke, twins[0]));
		}
		assertEquals(2, copies(spoke).size());

		// New messages need a new copy, and so does a history whose copy is gone.
		post(twins[0], "more");
		follow(spoke, twins[0]);
		follow(spoke, twins[1]);
		assertEquals(3, copies(spoke).size());
		for (var copy : copies(spoke))
			Files.delete(copy);
		follow(spoke, twins[0]);
		assertEquals(1, copies(spoke).size());

		// Isolated writes have no Hub that could name them. They are always saved.
		follow(spoke, twins[1]);
		assertEquals(2, copies(spoke).size());
		for (int i = 3; i < 5; i++) {
			sql(spoke, "UPDATE cluster_meta SET isolated_writes=1");
			follow(spoke, twins[i % 2 == 0 ? 1 : 0]);
			assertEquals(i, copies(spoke).size());
		}
	}

	@Test
	void anImportByAnOlderVersionLeavesTheOriginUnknown() throws Exception {
		var twins = twins();
		var spoke = open("spoke");
		follow(spoke, twins[0]);
		assertTrue(spoke.replicaHead().from(twins[0].storageInstanceId(), 6));
		long seq = spoke.globalLastEventSeq();
		// Such a version installs the other Hub's message and does not know the new column or table.
		sql(spoke, "UPDATE channel_events SET summary=replace(summary,'from a','from b') WHERE seq=" + seq);
		sql(spoke, "UPDATE cluster_meta SET last_imported_epoch=6,last_imported_seq=" + seq + " WHERE id=1");
		sql(spoke, "UPDATE cluster_meta SET replica_tasks_epoch=6,state_version=50,replica_tasks_state='ESTABLISHED',"
				+ "replica_task_error='',voted_for_epoch=MAX(voted_for_epoch,6),replica_stale=0 WHERE id=1");
		assertTrue(spoke.replicaHead().fresh(6));
		assertFalse(spoke.replicaHead().from(twins[0].storageInstanceId(), 6));
		// The terms of the first Hub are still in the table, but they no longer describe the rows.
		assertNull(spoke.replicaHead().term());
		assertEquals(List.of(), terms(spoke));
		assertEquals(SnapshotImportOutcome.APPLIED, follow(spoke, twins[0]));
		assertTrue(spoke.replicaHead().from(twins[0].storageInstanceId(), 6));
		assertEquals(SnapshotImportOutcome.ALREADY_CURRENT, follow(spoke, twins[0]));
		assertTrue(spoke.replicaHead().from(twins[0].storageInstanceId(), 6));
	}

	@Test
	void anAnswerDoesNotApplyToRowsThatAnotherProcessInstalled() throws Exception {
		var twins = twins();
		var a = twins[0];
		var b = twins[1];
		var spoke = open("spoke");
		follow(spoke, a);
		var request = ReplicaDelta.Request.from(spoke.replicaHead(), true);
		assertTrue(request.confirms(spoke.replicaHead(), a.storageInstanceId()));
		assertFalse(request.confirms(spoke.replicaHead(), b.storageInstanceId()));
		post(a, "next");
		var answer = (ClusterDelta) a.exportDelta("node", 6, request);

		// A sibling installs the other Hub's rows. Epoch, version and position stay the same.
		var sibling = open("spoke");
		assertEquals(SnapshotImportOutcome.APPLIED, follow(sibling, b));
		var now = spoke.replicaHead();
		assertEquals(request.version(), now.version());
		assertEquals(request.seq(), now.seq());
		assertFalse(request.confirms(now, a.storageInstanceId()));
		assertEquals(ReplicaDelta.Outcome.FULL, spoke.importDelta(answer, request));
		assertEquals(snapshot(b).events(), snapshot(spoke).events());

		// The term can also appear or disappear under the same Hub.
		var other = open("other");
		other.importClusterSnapshotWithOutcome(withoutTerms(snapshot(b)));
		var unnamed = ReplicaDelta.Request.from(other.replicaHead(), true);
		assertEquals(SnapshotImportOutcome.ALREADY_CURRENT, follow(other, b));
		var named = ReplicaDelta.Request.from(other.replicaHead(), true);
		assertNull(unnamed.term());
		assertNotNull(named.term());
		assertFalse(unnamed.confirms(other.replicaHead(), b.storageInstanceId()));
		post(b, "next");
		assertEquals(ReplicaDelta.Outcome.RETRY,
				other.importDelta((ClusterDelta) b.exportDelta("node", 6, unnamed), unnamed));
		sql(other, "DELETE FROM cluster_terms");
		sql(other, "UPDATE cluster_meta SET replica_stale=0");
		assertFalse(named.confirms(other.replicaHead(), b.storageInstanceId()));
		assertEquals(ReplicaDelta.Outcome.RETRY,
				other.importDelta((ClusterDelta) b.exportDelta("node", 6, named), named));
	}

	@Test
	void missingEventsNeverMakeTheLocalOnesLookContained() throws Exception {
		var pair = pair();
		var a = pair[0];
		var b = pair[1];
		post(a, "last");
		long last = a.globalLastEventSeq();
		follow(b, a);
		sql(a, "UPDATE cluster_meta SET isolated_writes=1");
		promote(b, 6);
		// The declared end and the terms cover the message, but it is not there.
		var whole = snapshot(b);
		ObjectNode wire = mapper.valueToTree(whole);
		wire.withArray("events").remove(whole.events().size() - 1);
		var shortened = mapper.treeToValue(wire, ClusterSnapshot.class);
		assertEquals(last, shortened.globalLastSeq());
		var before = snapshot(a);
		assertThrows(IllegalArgumentException.class, () -> a.importClusterSnapshotWithOutcome(shortened));
		assertEquals(before.events(), snapshot(a).events());
		assertEquals(before.terms(), terms(a));
		assertTrue(a.replicaHead().isolated());
		assertEquals(List.of(), copies(a));

		// A gap further back cannot be seen from the end.
		post(b, "after");
		wire = mapper.valueToTree(snapshot(b));
		wire.withArray("events").remove(whole.events().size() - 1);
		assertEquals(SnapshotImportOutcome.APPLIED,
				a.importClusterSnapshotWithOutcome(mapper.treeToValue(wire, ClusterSnapshot.class)));
		assertEquals(1, copies(a).size());
		try (var db = java.sql.DriverManager.getConnection("jdbc:sqlite:" + copies(a).getFirst());
				var rs = db.createStatement().executeQuery("SELECT count(*) FROM channel_events WHERE seq=" + last)) {
			assertTrue(rs.next());
			assertEquals(1, rs.getInt(1));
		}
	}

	@Test
	void anInterludeWithoutTermsNeverMakesASplitLookContained() throws Exception {
		var pair = pair();
		var a = pair[0];
		var b = pair[1];
		var c = open("c");
		follow(c, a);
		post(a, "only on a");
		// An older version served at epoch 6. Its snapshot has no terms.
		ObjectNode legacy = mapper.valueToTree(snapshot(c));
		legacy.put("hubEpoch", 6).put("hubStorageInstanceId", "old");
		legacy.remove(List.of("terms", "quietProgress"));
		assertEquals(SnapshotImportOutcome.APPLIED,
				b.importClusterSnapshotWithOutcome(mapper.treeToValue(legacy, ClusterSnapshot.class)));
		assertEquals(List.of(), terms(b));
		promote(b, 7);
		for (int i = 0; i < 3; i++)
			post(b, "after the interlude " + i);
		assertEquals(1, terms(b).size());
		assertTrue(b.globalLastEventSeq() > a.globalLastEventSeq());
		// With b's old terms, epoch 5 would seem to reach over a's message, and it would vanish.
		assertEquals(SnapshotImportOutcome.APPLIED, follow(a, b));
		assertEquals(1, copies(a).size());

		// The same if the older version ran on this very file, where only the epoch shows it.
		var d = open("d");
		follow(d, c);
		sql(d, "UPDATE cluster_meta SET last_imported_epoch=8,verified_log_epoch=8,local_hub_epoch=8");
		assertNull(d.replicaHead().term());
		promote(d, 9);
		assertEquals(1, terms(d).size());
	}

	@Test
	void withoutTermsOnBothSidesTheOldRuleApplies() throws Exception {
		for (boolean isolated : List.of(false, true)) {
			var pair = pair();
			var a = pair[0];
			var b = pair[1];
			promote(b, 6);
			post(a, "tail");
			sql(a, "UPDATE cluster_meta SET isolated_writes=" + (isolated ? 1 : 0));
			ObjectNode wire = mapper.valueToTree(snapshot(b));
			// A list that does not reach the Hub's epoch says nothing about its rows.
			wire.withArray("terms").remove(1);
			assertEquals(SnapshotImportOutcome.APPLIED,
					a.importClusterSnapshotWithOutcome(mapper.treeToValue(wire, ClusterSnapshot.class)));
			assertEquals(isolated ? 1 : 0, copies(a).size());
			assertEquals(List.of(), terms(a));
		}
	}

	@Test
	void aFailedCopyBlocksTheImport() throws Exception {
		var pair = pair();
		var a = pair[0];
		promote(pair[1], 6);
		post(a, "tail");
		var before = snapshot(a);
		Path blocked = a.dataDirPath().resolve("isolated-backups");
		Files.writeString(blocked, "not a directory");
		assertThrows(IllegalStateException.class, () -> follow(a, pair[1]));
		assertTrue(a.backupError().contains("blocked"));
		assertEquals(before.events(), snapshot(a).events());
		assertEquals(before.terms(), terms(a));
		Files.delete(blocked);
		assertEquals(SnapshotImportOutcome.APPLIED, follow(a, pair[1]));
		assertNull(a.backupError());
		assertEquals(1, copies(a).size());
	}

	@Test
	void deltasCarryMarksAndTheCounterButTermsOnlyWhenMissing() throws Exception {
		var pair = pair();
		var a = pair[0];
		var b = pair[1];
		a.upsertClusterVoter(a.storageInstanceId(), "node", "http://127.0.0.1:11");
		a.joinChannel(CH, "alice", "alice", "codex", "", "", null, true, "", "node", true);
		a.markAgentOffline(CH, "alice", "node", "test", System.currentTimeMillis());
		sql(a, "UPDATE cluster_meta SET quiet_progress=3");
		var request = ReplicaDelta.Request.from(b.replicaHead(), true);
		var delta = mapper.readValue(mapper.writeValueAsBytes(a.exportDelta("node", 5, request)), ClusterDelta.class);
		assertNull(delta.terms());
		assertEquals(3L, delta.quietProgress());
		assertEquals(ReplicaDelta.Outcome.APPLIED, b.importDelta(delta, request));
		assertTrue(b.replicaHead().fresh(5));
		assertEquals(3, b.replicaHead().quietProgress());
		assertEquals(snapshot(a).events(), snapshot(b).events());
		assertEquals(terms(a), terms(b));
		assertEquals(1, snapshot(b).events().stream().filter(e -> Boolean.TRUE.equals(e.housekeeping())).count());
		// Only marked events carry the field at all.
		var json = mapper.valueToTree(snapshot(a).events());
		assertEquals(1, json.findValues("housekeeping").size());

		sql(b, "DELETE FROM cluster_terms");
		sql(b, "UPDATE cluster_meta SET replica_stale=0");
		post(a, "next");
		var without = ReplicaDelta.Request.from(b.replicaHead(), true);
		assertNull(without.term());
		assertEquals(ReplicaDelta.Outcome.APPLIED,
				b.importDelta((ClusterDelta) a.exportDelta("node", 5, without), without));
		assertEquals(terms(a), terms(b));
	}

	@Test
	void aLockedDatabaseIsNotAnInconsistentDelta() {
		assertTrue(ReplicaDelta.busy(new java.sql.SQLException("busy", "", 5)));
		assertTrue(ReplicaDelta.busy(new java.sql.SQLException("busy snapshot", "", 517)));
		assertTrue(ReplicaDelta.busy(new IllegalStateException(new java.sql.SQLException("locked", "", 6))));
		assertFalse(ReplicaDelta.busy(new java.sql.SQLException("constraint", "", 19)));
		assertFalse(ReplicaDelta.busy(new IllegalStateException("other")));
	}
}
