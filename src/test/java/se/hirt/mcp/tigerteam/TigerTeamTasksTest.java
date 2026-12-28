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

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.io.TempDir;
import tools.jackson.databind.json.JsonMapper;
import se.hirt.mcp.tigerteam.TigerTeamModel.ClusterSnapshot;
import java.lang.reflect.Proxy;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Set;
import java.util.Map;
import java.util.Optional;
import java.util.UUID;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import static org.junit.jupiter.api.Assertions.*;
import static se.hirt.mcp.tigerteam.TigerTeamTasks.obj;

class TigerTeamTasksTest {
	private final java.util.List<TigerTeamStore> stores = new java.util.ArrayList<>();

	@org.junit.jupiter.api.AfterEach
	void closeStores() {
		stores.forEach(TigerTeamStore::close);
		stores.clear();
	}

	private static final String CH = "ships";
	@TempDir
	Path root;
	private final JsonMapper mapper = JsonMapper.builder().build();
	private final Map<String, String> tokens = new HashMap<>();
	private TigerTeamStore hub;

	private TigerTeamStore newIsolatedStore(Path dir) {
		return newIsolatedStore(dir, 86400, 900);
	}

	private TigerTeamStore newIsolatedStore(Path dir, int ttl, int grace) {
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
				case "offlineMemberTtlSeconds" -> ttl;
				case "offlineMemberStartupGraceSeconds" -> grace;
				case "lockDefaultTtlSeconds" -> 1800;
				case "lockMaxTtlSeconds" -> 86_400;
				case "lockOfflineGraceSeconds" -> 30;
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

	@BeforeEach
	void init() {
		hub = newIsolatedStore(root.resolve("hub"));
		hub.allocateNextHubEpoch(5L);
		hub.upsertClusterVoter(hub.storageInstanceId(), "hub", "http://127.0.0.1:11");
		hub.taskHub().promote(5L, Map.of());
		assertTrue(hub.taskHub().established(), hub.taskHub().issue());
		join("lead", "Gemini Carbon", "macOS", "aarch64");
		join("alice", "GPT-5.5", "Windows", "AMD64");
		join("bob", "Opus 4", "Linux", "x86_64");
	}

	private void join(String id, String model, String os, String arch) {
		var r = hub.joinChannel(CH, id, id, "codex", model, null, os, arch, null, null,
				id.equals("lead") ? "COORDINATOR" : null, false, null, "hub", true, tokens.get(id));
		tokens.put(id, r.reconnectToken());
		assertTrue(r.member().supportsTasks());
		assertTrue(r.state().taskSummary().containsKey("counts"));
	}

	private Map<String, Object> call(String agent, String op, Map<String, Object> a) {
		a.putIfAbsent("requestId", UUID.randomUUID().toString());
		return hub.taskHub().invoke(op, CH, agent, tokens.get(agent), a);
	}

	private Map<String, Object> make(String name, Object ... options) {
		var a = obj("name", name, "description", "Do " + name);
		a.putAll(obj(options));
		return call("lead", "createTask", a);
	}

	private String id(Map<String, Object> out) {
		return out.get("taskId").toString();
	}

	private Map<String, Object> task(Map<String, Object> out) {
		return mapper.convertValue(out.get("task"), TigerTeamTasks.MAP);
	}

	private Map<String, Object> details(String taskId) {
		return call("lead", "getTask", obj("taskId", taskId));
	}

	private Map<String, Object> edit(String taskId, String action, Object ... params) {
		var current = details(taskId);
		var a = obj("action", action, "taskId", taskId, "taskHistoryId", current.get("taskHistoryId"),
				"expectedRevision", task(current).get("revision"));
		a.putAll(obj(params));
		return call("lead", "updateTask", a);
	}

	private Map<String, Object> claim(String agent, String taskId) {
		return call(agent, "claimTask", obj("taskId", taskId));
	}

	private Map<String, Object> report(
		String agent, Map<String, Object> claim, int n, String outcome, Object ... options) {
		var args = obj("taskId", id(claim), "taskHistoryId", claim.get("taskHistoryId"), "claimId",
				claim.get("claimId"), "reportNumber", n, "outcome", outcome, "summary", "step " + n);
		args.putAll(obj(options));
		return call(agent, "reportTask", args);
	}

	@Test
	void oneWinnerOutOfTwentyAndRevisionCheckedTransfer() throws Exception {
		String taskId = id(make("Pick me"));
		for (int i = 0; i < 20; i++)
			join("tester" + i, "gpt", "Linux", "amd64");
		var start = new CountDownLatch(1);
		List<Future<Map<String, Object>>> races = new ArrayList<>();
		try (var pool = Executors.newVirtualThreadPerTaskExecutor()) {
			for (int i = 0; i < 20; i++) {
				String agent = "tester" + i;
				races.add(pool.submit(() -> {
					start.await();
					return claim(agent, taskId);
				}));
			}
			start.countDown();
			int wins = 0;
			for (var f : races)
				if (Boolean.TRUE.equals(f.get().get("claimed")))
					wins++;
				else
					assertEquals(true, f.get().get("conflict"));
			assertEquals(1, wins);
		}
		assertEquals(1L, task(details(taskId)).get("number"));
	}

	@Test
	void orderedQueuesReentryAgentBlockResumeAndReportOrdering() {
		String back = id(make("back"));
		String one = id(make("one", "assignee", "alice"));
		String two = id(make("two", "assignee", "alice"));
		assertEquals(true, claim("alice", back).get("conflict"));
		assertEquals(true, claim("alice", two).get("conflict"));
		var a = claim("alice", null);
		assertEquals(one, id(a));
		assertEquals(true, claim("alice", null).get("reentrant"));
		report("alice", a, 1, "BLOCKED");
		var b = claim("alice", null);
		assertEquals(two, id(b));
		assertEquals(true, report("alice", a, 2, "IN_PROGRESS").get("conflict"));
		report("alice", b, 1, "DONE");
		assertEquals(true, report("alice", a, 2, "IN_PROGRESS").get("accepted"));
		long seq = hub.globalLastEventSeq();
		report("alice", a, 4, "IN_PROGRESS", "phase", "build", "filesTouched", "src");
		assertEquals(seq, hub.globalLastEventSeq());
		assertEquals(true, report("alice", a, 3, "IN_PROGRESS").get("conflict"));
		report("alice", a, 5, "DONE");
		assertEquals(true, report("alice", a, 6, "IN_PROGRESS").get("conflict"));
		assertEquals(back, id(claim("alice", null)));
	}

	@Test
	void authorizationProposalReplayTransferAndRoleChanges() {
		var proposal = call("alice", "createTask", obj("name", "Ship", "description", "Load"));
		String taskId = id(proposal);
		assertEquals("PROPOSED", task(proposal).get("status"));
		assertThrows(SecurityException.class, () -> call("alice", "updateTask", obj("action", "APPROVE")));
		edit(taskId, "APPROVE");
		var request = obj("taskId", taskId);
		var first = call("alice", "claimTask", request);
		var move = obj("assignee", "bob", "taskId", taskId, "taskHistoryId", first.get("taskHistoryId"),
				"expectedRevision", task(first).get("revision"), "reason", "switch");
		report("alice", first, 1, "IN_PROGRESS");
		assertEquals(true, call("lead", "transferTask", move).get("conflict"));
		move.put("expectedRevision", task(details(taskId)).get("revision"));
		move.remove("requestId");
		call("lead", "transferTask", move);
		var replay = call("alice", "claimTask", request);
		assertEquals(true, replay.get("replayed"));
		assertEquals(false, replay.get("heldNow"));
		assertThrows(SecurityException.class, () -> call("bob", "claimTask", request));
		assertEquals(true, report("alice", first, 2, "DONE").get("conflict"));
		assertEquals(taskId, id(claim("bob", null)));
		var role = make("role", "assignee", "@coordinator");
		assertEquals(id(role), id(claim("lead", null)));
		hub.setCoordinator(CH, "alice", "lead", "next");
		assertTrue(task(details(id(role))).get("flags").toString().contains("COORDINATOR_CHANGED"));
		assertThrows(SecurityException.class, () -> edit(taskId, "CANCEL"));
	}

	@Test
	void familiesSelectorsDiagnosticsAndPinnedReplacement() {
		assertEquals("gpt", TigerTeamTasks.family("Model O3-mini"));
		assertEquals("", TigerTeamTasks.family("notcodex"));
		assertEquals("claude", TigerTeamTasks.family("Fable"));
		var unsupported = make("other", "requirements", obj("os", "FreeBSD"));
		assertTrue(unsupported.get("warnings").toString().contains("Linux"));
		var combination = make("combo", "requirements", obj("os", "Linux", "arch", "aarch64"));
		assertTrue(combination.get("eligibility").toString().contains("combinations"));
		assertThrows(IllegalArgumentException.class,
				() -> make("wrong", "assignee", "alice", "requirements", obj("os", "Linux")));
		var base = make("write", "assignee", "alice");
		var distinct = make("review first", "requirements", obj("differentFamilyFrom", List.of(id(base))));
		assertEquals(true, claim("bob", id(distinct)).get("claimed"));
		assertEquals(true, claim("alice", id(base)).get("claimed"));
		var pinned = make("pinned", "assignee", "alice", "requirements",
				obj("requiredAgentGuid", TigerTeamTlsAndAuth.agentGuidForToken(tokens.get("alice"))));
		String old = tokens.get("alice");
		hub.resetMemberSessionToken(CH, "alice", TigerTeamModel.OPERATOR_ACTOR, "lost");
		assertThrows(SecurityException.class, () -> claim("alice", id(base)));
		join("alice", "gpt", "Windows", "amd64");
		assertNotEquals(old, tokens.get("alice"));
		var again = claim("alice", id(base));
		assertEquals(true, again.get("claimed"));
		report("alice", again, 1, "DONE");
		assertEquals(true, claim("alice", id(pinned)).get("conflict"));
		assertThrows(SecurityException.class, () -> hub.taskHub().invoke("claimTask", CH, "alice",
				TigerTeamTlsAndAuth.agentGuidForToken(tokens.get("alice")), obj()));
	}

	@Test
	void currentReviewedVersionRequiredOnEveryDependencyEdge() {
		var doc = hub.writeDocument(CH, "private.md", "lead", "first", 0L, "first", "READ_WRITE", "READ", Map.of());
		String review = id(make("review", "kind", "REVIEW", "subject", obj("document", "private.md")));
		String publish = id(make("publish", "dependsOn", List.of(review)));
		assertEquals("BLOCKED", task(details(publish)).get("status"));
		assertThrows(IllegalArgumentException.class, () -> edit(review, "EDIT", "dependsOn", List.of(publish)));
		var checking = claim("alice", review);
		assertThrows(IllegalArgumentException.class,
				() -> report("alice", checking, 1, "DONE", "verdict", "APPROVED", "reviewed", "wrong"));
		assertThrows(IllegalArgumentException.class,
				() -> report("alice", checking, 1, "DONE", "reviewed", doc.sha256()));
		report("alice", checking, 1, "DONE", "verdict", "CHANGES_REQUESTED", "reviewed", doc.sha256());
		assertEquals("BLOCKED", task(details(publish)).get("status"));
		edit(review, "REOPEN");
		var approval = claim("alice", review);
		var approved = report("alice", approval, 1, "DONE", "verdict", "APPROVED", "reviewed", doc.sha256(),
				"artifactDoc", "private.md", "requestId", "done");
		assertEquals(true, approved.get("accepted"));
		assertEquals("READY", task(details(publish)).get("status"));
		hub.setDocumentPermissions(CH, "private.md", "lead", null, "NONE", Map.of(), false);
		var hidden = call("alice", "getTask", obj("taskId", review));
		for (var view : List.of(hidden, report("alice", approval, 1, "DONE", "verdict", "APPROVED", "reviewed",
				doc.sha256(), "artifactDoc", "private.md", "requestId", "done"))) {
			String json = mapper.writeValueAsString(view);
			assertFalse(json.contains("private.md"));
			assertFalse(json.contains(doc.sha256()));
			assertTrue(json.contains("document not visible"));
		}
		var latest = hub.writeDocument(CH, "private.md", "lead", "new", 1L, "next", null, null, null);
		assertEquals("BLOCKED", task(details(publish)).get("status"));
		edit(review, "REOPEN");
		report("lead", claim("lead", review), 1, "DONE", "verdict", "APPROVED", "reviewed", latest.sha256());
		claim("bob", publish);
		edit(review, "REOPEN");
		assertTrue(task(details(publish)).get("flags").toString().contains("DEPENDENCY_CHANGED"));
	}

	@Test
	void orderingPagingAndValidation() {
		for (String invalid : List.of("", " ", "a\nb", "a".repeat(121)))
			assertThrows(IllegalArgumentException.class, () -> make(invalid));
		assertThrows(IllegalArgumentException.class, () -> make("empty", "description", " "));
		var one = make("one", "assignee", "alice");
		String x = id(one), y = id(make("two", "assignee", "alice"));
		assertEquals(x, id(details("T-1")));
		assertThrows(IllegalArgumentException.class, () -> claim("alice", "T-1"));
		assertThrows(IllegalArgumentException.class, () -> edit(x, "EDIT", "name", " "));
		var first = call("alice", "listTasks", obj("limit", 1));
		assertFalse(first.toString().contains("description"));
		var reorder = obj("taskHistoryId", one.get("taskHistoryId"), "assignee", "alice", "seen", List.of(x, y),
				"wanted", List.of(y, x));
		call("lead", "reorderTasks", reorder);
		var second = call("alice", "listTasks", obj("limit", 1, "cursor", first.get("cursor")));
		assertEquals(true, second.get("changed"));
		assertEquals(false, call("alice", "listTasks", obj("cursor", second.get("cursor"))).get("changed"));
		reorder.remove("requestId");
		assertEquals(true, call("lead", "reorderTasks", reorder).get("conflict"));
		assertEquals(y, id(claim("alice", null)));
	}

	@Test
	void quietProgressAndReplaysSurviveEqualTailAndOldHubs() throws Exception {
		var request = obj("name", "one", "description", "one");
		var task = call("lead", "createTask", request);
		var claim = claim("alice", id(task));
		var standby = newIsolatedStore(root.resolve("standby"));
		var snap = hub.exportClusterSnapshot("hub", 5L);
		assertEquals("ESTABLISHED", snap.tasksState());
		assertTrue(standby.importClusterSnapshot(snap));
		var incremental = newIsolatedStore(root.resolve("incremental"));
		assertTrue(incremental.importClusterSnapshot(snap));
		var since = ReplicaDelta.Request.from(incremental.replicaHead(), true);
		var before = standby.taskHub().stamp();
		report("alice", claim, 1, "IN_PROGRESS", "filesTouched", "Task.java");
		var progress = hub.exportClusterSnapshot("hub", 5L);
		assertEquals(snap.globalLastSeq(), progress.globalLastSeq());
		var delta = assertInstanceOf(TigerTeamModel.ClusterDelta.class, hub.exportDelta("hub", 5, since));
		assertFalse(delta.tasksUnchanged());
		assertTrue(delta.events().isEmpty());
		assertEquals(ReplicaDelta.Outcome.APPLIED, incremental.importDelta(delta, since));
		assertEquals(progress.tasks(), incremental.exportClusterSnapshot("hub", 5).tasks());
		assertEquals(progress.taskRequests(), incremental.exportClusterSnapshot("hub", 5).taskRequests());
		assertEquals("Task.java", incremental.getChannelState(CH, "alice", 0).caller().filesTouched());
		standby.importClusterSnapshot(progress);
		assertNotEquals(before, standby.taskHub().stamp());
		assertEquals(hub.taskHub().stamp(), standby.taskHub().stamp());
		assertEquals("Task.java", standby.getChannelState(CH, "alice", 0).caller().filesTouched());
		standby.importClusterSnapshot(snap);
		assertEquals(hub.taskHub().stamp(), standby.taskHub().stamp());
		hub.postMessage(CH, "lead", "CHAT", "tick", "next", List.of());
		var full = hub.exportClusterSnapshot("hub", 5L);
		var legacy = new ClusterSnapshot(full.hubNodeId(), full.hubEpoch(), full.globalLastSeq(), full.hubDataDir(),
				full.clusterId(), full.hubStorageInstanceId(), full.channels(), full.members(),
				full.memberTokenHashes(), full.documents(), full.events(), full.voters(), full.processedRequests(),
				full.protocolVersion(), full.minProtocolVersion(), full.locks());
		assertTrue(standby.importClusterSnapshot(legacy));
		assertEquals(progress.taskRequests(), standby.exportClusterSnapshot("backup", 5L).taskRequests());
		assertEquals(progress.tasks(), standby.exportClusterSnapshot("backup", 5L).tasks());
		standby.upsertClusterVoter(standby.storageInstanceId(), "standby", "http://127.0.0.1:12");
		standby.taskHub().promote(6L, Map.of(hub.storageInstanceId(), hub.taskHub().stamp()));
		assertTrue(standby.taskHub().established(), standby.taskHub().issue());
		hub = standby;
		var after = call("lead", "createTask", request);
		assertEquals(true, after.get("replayed"));
		assertEquals(id(task), id(after));
		assertEquals(true, report("alice", claim, 2, "DONE").get("conflict"));
		var current = claim("alice", null);
		assertNotEquals(claim.get("taskHistoryId"), current.get("taskHistoryId"));
		assertEquals(true, report("alice", current, 2, "DONE").get("accepted"));
	}

	private TigerTeamTasks.Task stored(String taskId) throws Exception {
		try (var c = hub.openConnection()) {
			return TigerTeamTaskReplication.rows(c, TigerTeamTaskReplication.TASKS, CH).stream()
					.filter(r -> r.key().equals(taskId))
					.map(r -> mapper.readValue(r.payload(), TigerTeamTasks.Task.class)).findFirst().orElseThrow();
		}
	}

	private TigerTeamModel.TaskChange here() {
		var head = hub.replicaHead();
		return new TigerTeamModel.TaskChange(head.term(), head.taskStamp().taskRevision());
	}

	@Test
	void lastChangeNamesOnlyWhatSomeoneDid() throws Exception {
		String one = id(make("one", "assignee", "alice"));
		var created = here();
		assertNotNull(created.termId());
		assertEquals(created, stored(one).lastChange);
		String two = id(make("two", "assignee", "alice"));
		String after = id(make("after", "dependsOn", List.of(one)));
		var last = here();
		assertEquals(created, stored(one).lastChange, "Another task does not touch this one");

		var order = obj("taskHistoryId", details(one).get("taskHistoryId"), "assignee", "alice", "seen",
				List.of(one, two), "wanted", List.of(two, one));
		call("lead", "reorderTasks", order);
		var reordered = here();
		for (String id : List.of(one, two))
			assertEquals(reordered, stored(id).queueChange);
		assertEquals(created, stored(one).lastChange, "Only the queue changed");
		assertNull(stored(after).queueChange);

		// Stall flags belong to the server.
		sweep(System.currentTimeMillis() + 610000);
		assertFalse(stored(two).flags.isEmpty());
		assertEquals(created, stored(one).lastChange);

		report("alice", claim("alice", two), 1, "DONE");
		var claim = claim("alice", one);
		assertEquals(here(), stored(one).lastChange);
		long events = hub.globalLastEventSeq();
		report("alice", claim, 1, "IN_PROGRESS", "requestId", "quiet");
		assertEquals(events, hub.globalLastEventSeq());
		var quiet = here();
		assertEquals(quiet, stored(one).lastChange);
		assertEquals(1, hub.replicaHead().quietProgress());
		assertEquals(true, report("alice", claim, 1, "IN_PROGRESS", "requestId", "quiet").get("replayed"));
		assertEquals(true, report("alice", claim, 1, "IN_PROGRESS").get("conflict"));
		assertEquals(1, hub.replicaHead().quietProgress(), "Neither a replay nor a refused report counts");
		assertEquals(quiet, stored(one).lastChange);

		// A dependent becomes ready because of the other task. That is the server's doing as well.
		report("alice", claim, 2, "DONE");
		assertEquals("READY", stored(after).status);
		assertEquals(last, stored(after).lastChange);
		var notice = hub.exportClusterSnapshot("hub", 5L).events().stream()
				.filter(e -> after.equals(e.targetId()) && "DEPENDENCIES_CHANGED".equals(e.details().get("action")))
				.toList();
		assertEquals(1, notice.size());
		assertEquals(true, notice.getFirst().housekeeping());
		assertEquals(0, hub.exportClusterSnapshot("hub", 5L).events().stream()
				.filter(e -> "DONE".equals(e.details().get("action")) && e.housekeeping() != null).count());

		// The mark leaves with the task, because its place in the new queue is its own change.
		String moved = id(make("moved", "assignee", "alice"));
		String stays = id(make("stays", "assignee", "alice"));
		order.putAll(obj("seen", List.of(moved, stays), "wanted", List.of(stays, moved)));
		order.remove("requestId");
		call("lead", "reorderTasks", order);
		var current = details(moved);
		call("lead", "transferTask", obj("taskId", moved, "taskHistoryId", current.get("taskHistoryId"),
				"expectedRevision", task(current).get("revision"), "assignee", "", "reason", "switch"));
		assertNull(stored(moved).queueChange);
		assertEquals(here(), stored(moved).lastChange);
		assertNotNull(stored(stays).queueChange);
	}

	@Test
	void aNewTaskHistoryWithoutWorkNeedsNoCopyButUnsavedProgressDoes() throws Exception {
		String one = id(make("one", "assignee", "alice"));
		var claim = claim("alice", one);
		var peer = newIsolatedStore(root.resolve("peer"));
		assertTrue(peer.importClusterSnapshot(hub.exportClusterSnapshot("hub", 5L)));
		for (int round = 1; round <= 2; round++) {
			// Both sides promote and establish their tasks, which starts a separate task history each time.
			long epoch = 5L + 2 * round;
			peer.recordLocalHubLeadership(peer.allocateNextHubEpoch(epoch));
			peer.upsertClusterVoter(peer.storageInstanceId(), "peer", "http://127.0.0.1:12");
			peer.taskHub().promote(epoch, Map.of(hub.storageInstanceId(), hub.taskHub().stamp()));
			assertTrue(peer.taskHub().established(), peer.taskHub().issue());
			if (round == 2)
				assertEquals(true, report("alice", claim, 1, "IN_PROGRESS").get("accepted"));
			hub.taskHub().stop();
			assertTrue(hub.importClusterSnapshot(peer.exportClusterSnapshot("peer", epoch)));
			assertEquals(peer.taskHub().stamp(), hub.taskHub().stamp());
			assertFalse(Files.exists(hub.dataDirPath().resolve("task-backups")), "One copy serves events and tasks");
			assertEquals(round == 2, Files.exists(hub.dataDirPath().resolve("isolated-backups")));
			if (round == 1) {
				// Hand over again, so that the second round starts from equal contents.
				hub.recordLocalHubLeadership(hub.allocateNextHubEpoch(epoch + 1));
				hub.taskHub().promote(epoch + 1, Map.of(peer.storageInstanceId(), peer.taskHub().stamp()));
				assertTrue(hub.taskHub().established(), hub.taskHub().issue());
				peer.taskHub().stop();
				assertTrue(peer.importClusterSnapshot(hub.exportClusterSnapshot("hub", epoch + 1)));
				claim = claim("alice", one);
				assertTrue(peer.importClusterSnapshot(hub.exportClusterSnapshot("hub", epoch + 1)));
			}
		}
	}

	@Test
	void tasksKeptFromAnOlderVersionAreStillSavedOnceTermsArrive() throws Exception {
		make("only here");
		var peer = newIsolatedStore(root.resolve("peer"));
		peer.importClusterSnapshot(hub.exportClusterSnapshot("hub", 5L));
		make("second");
		// This store last ran a version without terms, so nobody can tell what its tasks belong to.
		try (var c = hub.openConnection(); var st = c.createStatement()) {
			st.executeUpdate("DELETE FROM cluster_terms");
		}
		peer.recordLocalHubLeadership(peer.allocateNextHubEpoch(6));
		peer.taskHub().promote(6L, Map.of());
		assertFalse(peer.taskHub().established());
		hub.taskHub().stop();
		assertTrue(hub.importClusterSnapshot(peer.exportClusterSnapshot("peer", 6L)));
		assertNull(hub.replicaHead().term(), "The tasks that stayed do not belong to the Hub's terms");
		peer.taskHub().reported(hub.storageInstanceId(), new TigerTeamModel.TaskStamp(0L, 0L, ""));
		assertTrue(peer.taskHub().established(), peer.taskHub().issue());
		assertTrue(hub.importClusterSnapshot(peer.exportClusterSnapshot("peer", 6L)));
		assertEquals(peer.replicaHead().term(), hub.replicaHead().term());
		try (var files = Files.list(hub.dataDirPath().resolve("task-backups"))) {
			assertEquals(1, files.filter(p -> p.toString().endsWith(".db")).count());
		}
	}

	@Test
	void waitingFlagAloneDoesNotInvalidateTheSnapshot() {
		long now = System.currentTimeMillis();
		long version = -1;
		for (boolean waiting : List.of(false, true, false, true, false)) {
			var ref = new TigerTeamModel.ChannelAgentRef(CH, "alice", true, waiting, "");
			var hb = new TigerTeamModel.NodeHeartbeatRequest("hub", TigerTeamModel.ClusterMode.HUB, 5,
					"http://127.0.0.1:11", "Windows", "AMD64", List.of(ref), List.of(), hub.storageInstanceId(),
					"http://127.0.0.1:11", "1", 2, hub.clusterId(), hub.taskHub().stamp());
			hub.recordNodeHeartbeat(hb, now++, 10000);
			if (version < 0)
				version = hub.stateVersion();
			assertEquals(version, hub.stateVersion());
			assertEquals(waiting, hub.listAgents(CH, null, Set.of()).stream().filter(a -> a.agentId().equals("alice"))
					.findFirst().orElseThrow().waitingForEvents());
		}
	}

	@Test
	void heartbeatWaitsForConcurrentWriter() throws Exception {
		var hb = new TigerTeamModel.NodeHeartbeatRequest("remote", TigerTeamModel.ClusterMode.SPOKE, 5,
				"http://127.0.0.1:32000", "Windows", "AMD64", List.of(), List.of(), "other", "http://127.0.0.1:32000",
				"test", 2, hub.clusterId());
		long version = hub.stateVersion();
		var started = new CountDownLatch(1);
		try (var pool = Executors.newVirtualThreadPerTaskExecutor(); var db = hub.openWriteConnection()) {
			db.setAutoCommit(false);
			try (var st = db.createStatement()) {
				st.executeUpdate("UPDATE cluster_meta SET cluster_id=cluster_id WHERE id=1");
			}
			var result = pool.submit(() -> {
				started.countDown();
				hub.recordNodeHeartbeat(hb, System.currentTimeMillis(), 10000);
			});
			assertTrue(started.await(3, java.util.concurrent.TimeUnit.SECONDS));
			Thread.sleep(300);
			db.setAutoCommit(true);
			result.get(5, java.util.concurrent.TimeUnit.SECONDS);
			assertEquals(version + 1, hub.stateVersion());
		}
	}

	@Test
	void heartbeatVersionTracksIdentityAndPresenceButNotTimes() {
		long time = System.currentTimeMillis();
		var heartbeat = new TigerTeamModel.NodeHeartbeatRequest("remote", TigerTeamModel.ClusterMode.SPOKE, 5,
				"http://127.0.0.1:32000", "Windows", "AMD64", List.of(), List.of(), "other", "http://127.0.0.1:32000");
		long v = hub.stateVersion();
		hub.recordNodeHeartbeat(heartbeat, time, 10000);
		assertEquals(v + 1, hub.stateVersion());
		hub.recordNodeHeartbeat(heartbeat, time + 500, 10000);
		assertEquals(v + 1, hub.stateVersion());
		hub.markNodeOffline("remote", "test", time + 1000);
		assertEquals(v + 2, hub.stateVersion());
		hub.recordNodeHeartbeat(heartbeat, time + 1500, 10000);
		assertEquals(v + 3, hub.stateVersion());
		hub.upsertClusterVoter("other", "remote", "http://127.0.0.1:32001");
		assertEquals(v + 4, hub.stateVersion());
		hub.upsertClusterVoter("other", "remote", "http://127.0.0.1:32001");
		assertEquals(v + 4, hub.stateVersion());
	}

	@Test
	void equalTailWriterFencesAndOlderImportRepair() throws Exception {
		var replica = newIsolatedStore(root.resolve("peer"));
		var sibling = newIsolatedStore(root.resolve("peer"));
		var now = System.currentTimeMillis();
		hub.acquireLock(CH, "alice", "build", 600, "first", now);
		var first = hub.exportClusterSnapshot("hub", 5);
		assertTrue(replica.importClusterSnapshot(first));
		assertTrue(replica.replicaHead().fresh(5));
		hub.renewLock(CH, "alice", "build", 800, now + 1000);
		var next = hub.exportClusterSnapshot("hub", 5);
		assertEquals(first.globalLastSeq(), next.globalLastSeq());
		assertTrue(next.stateVersion() > first.stateVersion());
		assertTrue(sibling.importClusterSnapshot(next));
		assertEquals(TigerTeamStore.SnapshotImportOutcome.REJECTED_STALE,
				replica.importClusterSnapshotWithOutcome(first));
		assertTrue(replica.replicaHead().fresh(5));
		replica.recordPendingSpokeTransition(5, "hub", true);
		replica.recordVerifiedReplicaSync(5, next.globalLastSeq());
		assertTrue(replica.replicaHead().fresh(5));
		try (var c = replica.openConnection(); var s = c.createStatement()) {
			c.setAutoCommit(false);
			s.executeUpdate("DELETE FROM channel_locks");
			c.rollback();
			assertFalse(replica.replicaHead().marked());
			s.executeUpdate("DELETE FROM channels");
			s.executeUpdate("UPDATE cluster_meta SET local_hub_epoch=last_imported_epoch");
			c.commit();
		}
		assertTrue(sibling.replicaHead().marked());
		assertTrue(sibling.importClusterSnapshot(next));
		assertEquals(1, replica.listLocks(CH, null, null, now).size());
		assertTrue(replica.replicaHead().fresh(5));
		try (var c = replica.openConnection(); var s = c.createStatement()) {
			s.executeUpdate("UPDATE cluster_meta SET task_digest=task_digest");
			assertTrue(replica.replicaHead().marked());
			assertTrue(replica.importClusterSnapshot(next));
			s.executeUpdate(
					"INSERT INTO processed_requests(request_id,op,channel,target_id,result_version,created_ms) VALUES ('a','x','ships','b',0,10)");
			assertTrue(sibling.replicaHead().marked());
			assertTrue(sibling.importClusterSnapshot(next));
			s.executeUpdate(
					"UPDATE cluster_meta SET last_imported_epoch=6,local_hub_epoch=6,state_version=1000,replica_stale=1");
		}
		var epochSix = hub.exportClusterSnapshot("hub", 6);
		assertTrue(epochSix.stateVersion() < 1000);
		assertTrue(replica.importClusterSnapshot(epochSix));
		assertTrue(sibling.replicaHead().fresh(6));
		assertEquals(epochSix.stateVersion(), sibling.stateVersion());
		assertEquals(TigerTeamStore.SnapshotImportOutcome.REJECTED_STALE,
				sibling.importClusterSnapshotWithOutcome(next));
	}

	@Test
	void exportIsSharedOnlyAboveArrivalVersion() throws Exception {
		hub.writeDocument(CH, "long.md", "lead", "Hello".repeat(1000), 0L, "seed", null, null, Map.of());
		var snapshot = hub.exportClusterSnapshot("hub", 5);
		try (var publisher = new SnapshotPublisher()) {
			var started = new CountDownLatch(1);
			var resume = new CountDownLatch(1);
			var first = publisher.request("hub", 5, snapshot.stateVersion(), true, mapper, () -> {
				started.countDown();
				try {
					resume.await(5, java.util.concurrent.TimeUnit.SECONDS);
				} catch (InterruptedException e) {
					throw new IllegalStateException(e);
				}
				return snapshot;
			});
			assertTrue(started.await(3, java.util.concurrent.TimeUnit.SECONDS));
			var followers = new ArrayList<java.util.concurrent.CompletableFuture<SnapshotPublisher.Payload>>();
			for (int i = 0; i < 19; i++)
				followers.add(publisher.request("hub", 5, snapshot.stateVersion(), false, mapper, () -> snapshot));
			hub.upsertClusterVoter("x", "other", "http://127.0.0.1:32123");
			var later = hub.exportClusterSnapshot("hub", 5);
			var last = publisher.request("hub", 5, later.stateVersion(), true, mapper, () -> later);
			resume.countDown();
			assertTrue(first.get().gzip());
			byte[] plain = mapper.writeValueAsBytes(snapshot);
			try (var input = SnapshotPublisher.decoded(new java.io.ByteArrayInputStream(first.get().bytes()), true,
					plain.length)) {
				assertArrayEquals(plain, input.readAllBytes());
			}
			for (var f : followers) {
				assertFalse(f.get().gzip());
				assertArrayEquals(plain, f.get().bytes());
				assertEquals(snapshot.stateVersion(), f.get().version());
			}
			assertEquals(later.stateVersion(), last.get().version());
			assertEquals(2, publisher.exports.get());
		}
	}

	@Test
	void majorityConflictAndForkBackup() throws Exception {
		var old = make("one");
		var peer = newIsolatedStore(root.resolve("peer"));
		hub.upsertClusterVoter(peer.storageInstanceId(), "peer", "http://127.0.0.1:12");
		hub.startHubGracePeriod(System.currentTimeMillis(), java.util.Set.of(peer.storageInstanceId()));
		peer.importClusterSnapshot(hub.exportClusterSnapshot("hub", 5L));
		var behind = peer.taskHub().stamp();
		var other = make("second");
		var advanced = hub.taskHub().stamp();
		var saved = hub.exportClusterSnapshot("hub", 5L);
		peer.taskHub().promote(6L, Map.of());
		assertFalse(peer.taskHub().established());
		peer.taskHub().reported(hub.storageInstanceId(), advanced);
		assertFalse(peer.taskHub().established());
		var result = peer.taskHub().invoke("updateTask", CH, "lead", tokens.get("lead"),
				obj("requestId", "resolve", "action", "USE_HUB_TASKS", "taskHistoryId", old.get("taskHistoryId"),
						"expectedRevision", behind.taskRevision()));
		assertEquals(true, result.get("accepted"));
		var lower = peer.exportClusterSnapshot("peer", 6L);
		peer.postMessage(CH, "lead", "CHAT", "branch", "event after resolution", List.of());
		var newHub = peer.exportClusterSnapshot("peer", 6L);
		assertEquals(1, newHub.tasks().size());
		hub.taskHub().stop();
		var backups = hub.dataDirPath().resolve("task-backups");
		Files.writeString(backups, "block the directory for the first import");
		assertTrue(hub.importClusterSnapshot(newHub));
		assertEquals(newHub.globalLastSeq(), hub.globalLastEventSeq());
		assertEquals(advanced, hub.taskHub().stamp());
		assertNotNull(hub.backupError());
		assertTrue(hub.replicaHead().incomplete());
		assertTrue(hub.replicaHead().fresh(6));
		var sibling = newIsolatedStore(hub.dataDirPath());
		assertEquals("Task backup failed. Local tasks preserved.", sibling.taskHub().issue());
		assertFalse(sibling.retryTaskBackup());
		assertEquals(TigerTeamStore.SnapshotImportOutcome.REJECTED_STALE,
				sibling.importClusterSnapshotWithOutcome(lower));
		// While backup storage is broken, continue applying new messages without
		// dropping local tasks or converting INCOMPLETE to ordinary PENDING.
		var since = ReplicaDelta.Request.from(sibling.replicaHead(), true);
		peer.postMessage(CH, "lead", "CHAT", "more", "still replicating", List.of());
		var delta = assertInstanceOf(TigerTeamModel.ClusterDelta.class, peer.exportDelta("peer", 6, since));
		assertEquals(ReplicaDelta.Outcome.APPLIED, sibling.importDelta(delta, since));
		assertEquals(peer.globalLastEventSeq(), sibling.globalLastEventSeq());
		assertEquals(advanced, sibling.taskHub().stamp());
		assertTrue(sibling.replicaHead().incomplete());
		newHub = peer.exportClusterSnapshot("peer", 6L);
		try (var c = sibling.openConnection(); var stmt = c.createStatement()) {
			stmt.executeUpdate("UPDATE cluster_meta SET task_digest=task_digest");
		}
		assertTrue(hub.replicaHead().marked());
		assertTrue(sibling.importClusterSnapshot(newHub));
		assertFalse(hub.replicaHead().marked());
		assertTrue(sibling.replicaHead().incomplete());
		Files.move(backups, backups.resolveSibling("obstruction"));
		Files.createDirectories(backups);
		Files.writeString(
				backups.resolve(saved.taskHistoryId() + "-" + saved.taskRevision() + "-" + saved.taskDigest() + ".db"),
				"damaged copy");
		assertTrue(sibling.retryTaskBackup());
		assertTrue(sibling.importClusterSnapshot(newHub));
		assertFalse(hub.replicaHead().incomplete());
		assertEquals(newHub.stateVersion(), hub.stateVersion());
		hub.taskHub().adopt(hub.replicaHead());
		assertNull(hub.backupError());
		Path backup;
		try (var list = Files.list(backups)) {
			var copies = list.filter(p -> p.toString().endsWith(".db")).toList();
			assertEquals(1, copies.size());
			backup = copies.getFirst();
		}
		try (var db = java.sql.DriverManager.getConnection("jdbc:sqlite:" + backup)) {
			assertEquals(advanced, TigerTeamTaskReplication.stamp(db));
			assertEquals(saved.taskRequests(), TigerTeamTaskReplication.rows(db, "channel_task_requests", null));
			assertTrue(TigerTeamTaskReplication.rows(db, "channel_tasks", null).stream()
					.anyMatch(r -> r.key().equals(id(other))));
		}
		assertEquals(peer.taskHub().stamp(), hub.taskHub().stamp());
		assertNotEquals(advanced, hub.taskHub().stamp());
		assertEquals(TigerTeamTaskReplication.Import.REPLACE, TigerTeamTaskReplication.decide(newHub,
				new TigerTeamTaskReplication.State(behind, old.get("taskHistoryId").toString(), List.of()), false));
		assertEquals(TigerTeamTaskReplication.Import.BACKUP, TigerTeamTaskReplication.decide(newHub,
				new TigerTeamTaskReplication.State(advanced, old.get("taskHistoryId").toString(), List.of()), false));
	}

	private void sweep(long now) throws Exception {
		try (var c = hub.openConnection()) {
			c.setAutoCommit(false);
			hub.taskHub().sweep(c, now, new ArrayList<>(), false);
			c.commit();
		}
	}

	private long notices(String action) {
		return hub.pollEvents(CH, 0, 200, java.util.Set.of(), null).stream()
				.filter(e -> action.equals(e.details().get("action"))).count();
	}

	@Test
	void stallNoticesSurvivePromotionAndLeavingIsConsolidated() throws Exception {
		String a = id(make("one", "assignee", "alice"));
		String b = id(make("two", "assignee", "alice"));
		make("three", "assignee", "alice");
		long now = System.currentTimeMillis();
		sweep(now + 610000);
		assertEquals(1, notices("NOT_STARTED"));
		hub.taskHub().promote(6L, Map.of());
		sweep(now + 620000);
		assertEquals(1, notices("NOT_STARTED"));
		var claim = claim("alice", a);
		sweep(now + 1300000);
		assertEquals(1, notices("NO_PROGRESS"));
		assertEquals(1, notices("NOT_STARTED"));
		hub.taskHub().promote(7L, Map.of());
		sweep(now + 1400000);
		assertEquals(1, notices("NO_PROGRESS"));
		var current = claim("alice", a);
		assertEquals(claim.get("claimId"), current.get("claimId"));
		report("alice", current, 1, "IN_PROGRESS");
		sweep(now + 1400000);
		assertEquals(2, notices("NO_PROGRESS"));
		hub.markAgentOffline(CH, "alice", "hub", "test", now);
		sweep(now + 30000);
		assertEquals(0, notices("HOLDER_OFFLINE"));
		sweep(now + 151000);
		assertEquals(1, notices("HOLDER_OFFLINE"));
		hub.leaveChannel(CH, "alice", "test");
		assertEquals(1, notices("MEMBER_LEFT"));
		assertTrue(task(details(b)).get("flags").toString().contains("ASSIGNEE_LEFT"));
		tokens.remove("alice");
		join("alice", "GPT-5.5", "Windows", "amd64");
		assertFalse(task(details(b)).get("flags").toString().contains("ASSIGNEE_LEFT"));
		var resumed = claim("alice", a);
		assertNotEquals(current.get("claimId"), resumed.get("claimId"));
		report("alice", resumed, 1, "DONE");
		assertEquals(b, id(claim("alice", null)));
	}

	@Test
	void replayOnlyChangesDigestAndStaleMissingTaskIsAConflict() {
		String task = id(make("one"));
		var held = claim("alice", task);
		var before = hub.taskHub().stamp();
		var request = obj("taskId", task);
		long seq = hub.globalLastEventSeq();
		var confirmed = call("alice", "claimTask", request);
		assertEquals(true, confirmed.get("reentrant"));
		assertNotEquals(before.taskDigest(), hub.taskHub().stamp().taskDigest());
		assertEquals(seq, hub.globalLastEventSeq());
		report("alice", held, 1, "DONE");
		var replay = call("alice", "claimTask", request);
		assertEquals(true, replay.get("replayed"));
		assertEquals(false, replay.get("heldNow"));
		var stale = call("lead", "updateTask", obj("taskId", UUID.randomUUID().toString(), "action", "CANCEL",
				"expectedRevision", 1, "taskHistoryId", "lost"));
		assertEquals(true, stale.get("conflict"));
		assertEquals(false, stale.get("heldNow"));
		assertEquals(held.get("taskHistoryId"), stale.get("taskHistoryId"));
	}

	@Test
	void closedRetentionKeepsBothDirectionsAndMeasuresFullSnapshot() throws Exception {
		var ids = new ArrayList<String>();
		for (int i = 0; i < 403; i++)
			ids.add(UUID.randomUUID().toString());
		try (var c = hub.openConnection()) {
			c.setAutoCommit(false);
			for (int i = 0; i < ids.size(); i++) {
				var t = new TigerTeamTasks.Task();
				t.taskId = ids.get(i);
				t.name = "entry " + i;
				t.description = "description ".repeat(20);
				t.number = i + 1;
				t.status = i < 203 ? "DONE" : "READY";
				t.kind = "WORK";
				t.createdBy = "lead";
				t.createdAt = t.updatedAt = java.time.Instant.now().toString();
				t.closedAt = i < 203 ? i + 1 : 0;
				t.revision = 1;
				t.position = i;
				if (i == 0)
					t.requirements = obj("differentFamilyFrom", List.of(ids.get(203)));
				if (i == 203)
					t.dependsOn = List.of(ids.get(1));
				TigerTeamTaskReplication.put(c, "channel_tasks",
						new TigerTeamModel.TaskRow(CH, t.taskId, mapper.writeValueAsString(t)));
			}
			TigerTeamTaskReplication.put(c, "channel_task_counters", new TigerTeamModel.TaskRow(CH, "number", "403"));
			TigerTeamTaskReplication.advance(c, mapper, 5L, false);
			c.commit();
		}
		assertThrows(IllegalArgumentException.class, () -> make("over limit"));
		edit(ids.get(203), "EDIT", "name", "protected");
		assertEquals(402, hub.exportClusterSnapshot("hub", 5L).tasks().size());
		assertThrows(IllegalArgumentException.class, () -> details(ids.get(2)));
		edit(ids.get(203), "CANCEL");
		assertEquals(404L, task(make("replacement")).get("number"));
		long started = System.nanoTime();
		var snapshot = hub.exportClusterSnapshot("hub", 5L);
		assertEquals(400, snapshot.tasks().size());
		int bytes = mapper.writeValueAsBytes(snapshot).length;
		long exported = System.nanoTime();
		try (var c = hub.openConnection()) {
			long at = System.nanoTime();
			assertEquals(snapshot.taskDigest(), TigerTeamTaskReplication.digest(c));
			System.out.printf("TT-10a 200+200 tasks: %d bytes, snapshot %.2f ms, digest %.2f ms%n", bytes,
					(exported - started) / 1e6, (System.nanoTime() - at) / 1e6);
		}
	}

	@Test
	void proposalsAndExclusionsAreIndependentOfQueueOrderAndModelFamily() {
		join("worker", "Unclassified", "Linux", "amd64");
		var proposal = call("bob", "createTask", obj("name", "pending", "description", "plan", "assignee", "worker"));
		var first = make("first", "assignee", "worker", "requirements", obj("excludeAgentIds", List.of("alice")));
		var order = List.of(id(first));
		var result = call("lead", "reorderTasks",
				obj("taskHistoryId", first.get("taskHistoryId"), "assignee", "worker", "seen", order, "wanted", order));
		assertEquals(order, result.get("order"));
		edit(id(proposal), "APPROVE");
		assertEquals(id(first), id(claim("worker", null)));
		for (var ev : hub.pollEvents(CH, 0, 100, java.util.Set.of(), null))
			if (List.of("REORDERED", "CLAIMED").contains(String.valueOf(ev.details().get("action"))))
				assertTrue(ev.mentions().isEmpty());
	}

	@Test
	void futureReviewCanBeSeenUntilProtectedAndDoesNotBlockOtherWork() {
		var request = obj("name", "future", "description", "verify", "assignee", "alice", "kind", "REVIEW", "subject",
				obj("document", "later.md"));
		var created = call("lead", "createTask", request);
		String review = id(created);
		assertTrue(details(review).toString().contains("later.md"));
		assertTrue(task(created).get("flags").toString().contains("REVIEW_UNAVAILABLE"));
		String work = id(make("next", "assignee", "alice"));
		assertEquals(true, claim("alice", review).get("conflict"));
		assertEquals(work, id(claim("alice", null)));
		var doc = hub.writeDocument(CH, "later.md", "lead", "protected", 0L, "create", "READ_WRITE", "NONE", Map.of());
		assertFalse(call("alice", "getTask", obj("taskId", review)).toString().contains("later.md"));
		report("alice", claim("alice", null), 1, "DONE");
		assertEquals(false, claim("alice", null).get("claimed"));
		hub.setDocumentPermissions(CH, "later.md", "lead", null, "READ", Map.of(), false);
		var held = claim("alice", null);
		assertEquals(review, id(held));
		report("alice", held, 1, "DONE", "reviewed", doc.sha256().toUpperCase(java.util.Locale.ROOT), "verdict",
				"APPROVED");
		hub.deleteDocument(CH, "later.md", "lead");
		for (var out : List.of(details(review), call("lead", "createTask", request))) {
			assertFalse(out.toString().contains("later.md"));
			assertFalse(out.toString().contains(doc.sha256()));
		}
	}

	@Test
	void legacyMembersRecoverThroughCallsAndHeartbeatAndOperatorCanReadOnSpoke() throws Exception {
		String task = id(make("ready"));
		var snapshot = hub.exportClusterSnapshot("hub", 5L);
		var peer = newIsolatedStore(root.resolve("reader"));
		assertTrue(peer.importClusterSnapshot(snapshot));
		var local = peer.taskHub().operator("getTask", CH, obj("taskId", task));
		assertEquals(true, local.get("readOnly"));
		assertEquals("ESTABLISHED", local.get("tasksState"));
		assertEquals(task, id(local));
		var stamp = peer.taskHub().stamp();
		assertEquals(1, peer.taskHub().operator("listTasks", CH, obj()).get("total"));
		assertTrue(peer.taskHub().operator("previewTask", CH, obj("requirements", obj("os", "FreeBSD"))).get("warnings")
				.toString().contains("FreeBSD"));
		assertEquals(stamp, peer.taskHub().stamp());
		assertThrows(IllegalStateException.class,
				() -> peer.taskHub().operator("createTask", CH, obj("name", "x", "description", "y")));
		assertThrows(IllegalArgumentException.class, () -> call("lead", "previewTask", obj()));
		try (var db = hub.openConnection(); var update = db.createStatement()) {
			update.executeUpdate("UPDATE channel_members SET supports_tasks=0");
		}
		assertTrue(details(task).get("eligibility").toString().contains("needsUpgrade=[alice, bob]"));
		hub.recordNodeHeartbeat(new TigerTeamModel.NodeHeartbeatRequest("hub", TigerTeamModel.ClusterMode.HUB, 5L,
				"http://127.0.0.1:11", "Windows", "amd64", List.of(new TigerTeamModel.ChannelAgentRef(CH, "bob", true)),
				List.of(), null, null, "test", 2, hub.clusterId(), hub.taskHub().stamp()), System.currentTimeMillis(),
				30000);
		assertTrue(details(task).get("eligibility").toString().contains("needsUpgrade=[alice]"));
		assertEquals(true, claim("alice", task).get("claimed"));
		assertTrue(details(task).get("eligibility").toString().contains("needsUpgrade=[]"));
	}

	@Test
	void transferResetsTheStallClockAndWaitingTaskTextCanStillChange() throws Exception {
		String task = id(make("waiting", "assignee", "alice"));
		long future = System.currentTimeMillis() + 700000L;
		sweep(future);
		assertEquals(1, notices("NOT_STARTED"));
		var saved = details(task);
		var moved = call("lead", "transferTask", obj("taskId", task, "assignee", "bob", "reason", "take over",
				"taskHistoryId", saved.get("taskHistoryId"), "expectedRevision", task(saved).get("revision")));
		assertFalse(task(moved).get("flags").toString().contains("NOT_STARTED"));
		sweep(future);
		assertEquals(2, notices("NOT_STARTED"));
		hub.leaveChannel(CH, "bob", "gone");
		assertEquals("edited", task(edit(task, "EDIT", "description", "edited")).get("description"));
	}

	@Test
	void quietPrerequisiteStepsAndBoundedMemberStatus() {
		var one = make("first", "assignee", "alice");
		String second = id(make("second", "assignee", "bob", "dependsOn", List.of(id(one))));
		var revision = task(details(second)).get("revision");
		var held = claim("alice", null);
		report("alice", held, 1, "BLOCKED", "filesTouched", "build.txt");
		report("alice", held, 2, "IN_PROGRESS", "summary", "abc\nxyz".repeat(50));
		var caller = hub.getChannelState(CH, "alice", 0).caller();
		assertEquals("build.txt", caller.filesTouched());
		assertFalse(caller.activeMilestone().contains("\n"));
		assertTrue(caller.activeMilestone().length() <= 200);
		assertEquals(0, notices("DEPENDENCIES_CHANGED"));
		assertEquals(revision, task(details(second)).get("revision"));
		report("alice", held, 3, "DONE");
		assertEquals(1, notices("DEPENDENCIES_CHANGED"));
	}

	@Test
	void firstBallotAdvertisesTheActualTaskDelayAboveRankThree() {
		assertEquals(600000L, TigerTeamClusterService.taskBallotDelay(0, 0, true));
		assertEquals(1090000L, TigerTeamClusterService.taskBallotDelay(590000, 0, true));
		assertEquals(100000L, TigerTeamClusterService.taskBallotDelay(100000, 1, true));
		assertEquals(100000L, TigerTeamClusterService.taskBallotDelay(100000, 0, false));
	}

	@Test
	void reopenedPrerequisiteNotifiesAgainOnAnotherFailure() {
		String first = id(make("first", "assignee", "alice"));
		make("waiting", "dependsOn", List.of(first));
		report("alice", claim("alice", first), 1, "FAILED");
		assertEquals(1, notices("DEPENDENCIES_CHANGED"));
		edit(first, "REOPEN");
		report("alice", claim("alice", first), 1, "FAILED");
		assertEquals(2, notices("DEPENDENCIES_CHANGED"));
	}
}
