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
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import io.quarkiverse.mcp.server.McpConnection;
import se.hirt.mcp.tigerteam.TigerTeamEventHub.EventPage;
import se.hirt.mcp.tigerteam.TigerTeamModel.ClusterSnapshot;
import se.hirt.mcp.tigerteam.TigerTeamStore.SnapshotImportOutcome;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.ObjectMapper;
import tools.jackson.databind.node.ObjectNode;

import static org.junit.jupiter.api.Assertions.*;

/** Readers whose cursor belongs to a history that another Hub's history replaced. */
class HistoryResetTest {
	private static final String CH = "team", OTHER = "other";
	private final ObjectMapper mapper = new ObjectMapper();
	private final List<TigerTeamStore> stores = new ArrayList<>();
	private final List<TigerTeamEventHub> hubs = new ArrayList<>();
	@TempDir
	Path root;

	@AfterEach
	void close() {
		hubs.forEach(TigerTeamEventHub::shutdown);
		stores.forEach(TigerTeamStore::close);
	}

	private static TigerTeamConfig config(Path dir) {
		return (TigerTeamConfig) Proxy.newProxyInstance(TigerTeamConfig.class.getClassLoader(),
				new Class<?>[] {TigerTeamConfig.class}, (proxy, method, args) -> switch (method.getName()) {
				case "dataDir" -> dir.toAbsolutePath().toString();
				case "leaseTimeoutSeconds" -> 10;
				case "offlineMemberTtlSeconds", "reservedMemberTtlSeconds" -> 100;
				case "lockDefaultTtlSeconds", "lockMaxTtlSeconds" -> 3600;
				case "lockOfflineGraceSeconds", "maxWaitSeconds" -> 30;
				default -> {
					Class<?> type = method.getReturnType();
					yield type == boolean.class ? Boolean.FALSE
							: type == int.class ? Integer.valueOf(0) : type == Optional.class ? Optional.empty() : null;
				}
				});
	}

	private TigerTeamStore open(String name) {
		var store = new TigerTeamStore();
		store.mapper = mapper;
		store.config = config(root.resolve(name));
		store.init();
		stores.add(store);
		return store;
	}

	private TigerTeamEventHub events(TigerTeamStore store) {
		var hub = new TigerTeamEventHub();
		hub.store = store;
		hub.mapper = mapper;
		hub.config = store.config;
		hub.init();
		hubs.add(hub);
		return hub;
	}

	private static McpConnection session(String id, boolean stateless) {
		return (McpConnection) Proxy.newProxyInstance(McpConnection.class.getClassLoader(),
				new Class<?>[] {McpConnection.class}, (proxy, method, args) -> switch (method.getName()) {
				case "id" -> id;
				case "isTransient" -> stateless;
				case "status" -> McpConnection.Status.IN_OPERATION;
				case "hashCode" -> id.hashCode();
				case "equals" -> proxy == args[0];
				case "toString" -> id;
				default -> null;
				});
	}

	private static void promote(TigerTeamStore store, long floor) {
		assertEquals(floor, store.allocateNextHubEpoch(floor));
		store.recordLocalHubLeadership(floor);
	}

	private static long post(TigerTeamStore store, String channel, String text) {
		return store.postMessage(channel, "operator", "CHAT", null, text, List.of()).seq();
	}

	private static ClusterSnapshot snapshot(TigerTeamStore store) {
		return store.exportClusterSnapshot("node", store.replicaHead().imported());
	}

	/**
	 * Two stores with the same two channels. Their last common event is the current one of both.
	 */
	private TigerTeamStore[] pair() {
		var a = open("a" + stores.size());
		var b = open("b" + stores.size());
		promote(a, 5);
		a.createChannel(CH, "", "operator", "plan");
		a.createChannel(OTHER, "", "operator", "plan");
		assertEquals(SnapshotImportOutcome.APPLIED, b.importClusterSnapshotWithOutcome(snapshot(a)));
		return new TigerTeamStore[] {a, b};
	}

	private static List<String> texts(EventPage page) {
		return page.poll().events().stream().map(e -> String.valueOf(e.details().get("body"))).toList();
	}

	private static EventPage poll(TigerTeamEventHub hub, McpConnection session, String channel, long after) {
		return poll(hub, session, channel, after, null);
	}

	private static EventPage poll(
		TigerTeamEventHub hub, McpConnection session, String channel, long after, Long known) {
		return poll(hub, session, channel, after, known, null);
	}

	private static EventPage poll(
		TigerTeamEventHub hub, McpConnection session, String channel, long after, Long known, String viewer) {
		var cursor = hub.cursor(session, channel, viewer, false, known, after);
		var page = new EventPage(hub.store.pollEventsWithCursor(channel, cursor.start(), 50, Set.of(), null), cursor);
		hub.answered(cursor, page.poll());
		return page;
	}

	private static CompletableFuture<EventPage> waiting(
		TigerTeamEventHub hub, McpConnection session, String channel, long after) {
		return hub
				.waitForEvents(hub.cursor(session, channel, null, true, null, after), 50, 20, Set.of(), null, null,
						null, null)
				.invoke(page -> hub.answered(page.cursor(), page.poll())).subscribeAsCompletionStage();
	}

	/** The real tools on a Hub's store. */
	private TigerTeamTools tools(TigerTeamEventHub hub) {
		var tools = new TigerTeamTools();
		tools.mapper = mapper;
		tools.store = hub.store;
		tools.eventHub = hub;
		tools.cluster = new TigerTeamClusterService() {
			@Override
			public TigerTeamModel.ClusterMode mode() {
				return TigerTeamModel.ClusterMode.HUB;
			}

			@Override
			TigerTeamModel.PollResult pollEventsWithCursor(
				String channel, long after, int limit, Set<TigerTeamModel.EventType> filter, String target, Long thread,
				boolean replies, TigerTeamEventView view) {
				return view
						.apply(hub.store.pollEventsWithCursor(channel, after, limit, filter, target, thread, replies));
			}
		};
		return tools;
	}

	private JsonNode pollTool(TigerTeamTools tools, McpConnection session, String channel, long after) {
		return mapper.readTree(tools.pollEvents(channel, after, 50, null, false, null, session));
	}

	private CompletableFuture<JsonNode> waitTool(
		TigerTeamTools tools, McpConnection session, String channel, long after) {
		return tools.waitForEvents(channel, after, 1, 50, null, false, null, session, null, null, null)
				.map(answer -> mapper.readTree(answer.content().getFirst().asText().text()))
				.subscribeAsCompletionStage();
	}

	private static List<String> texts(JsonNode answer) {
		var texts = new ArrayList<String>();
		answer.get("events").forEach(e -> texts.add(e.get("details").get("body").asString()));
		return texts;
	}

	private static boolean wentBack(JsonNode answer) {
		return answer.has("historyReset");
	}

	/** Replaces the last events of {@code b} with those of {@code a}. */
	private static void replace(TigerTeamStore b, TigerTeamStore a, TigerTeamEventHub ... readers) {
		assertEquals(SnapshotImportOutcome.APPLIED, b.importClusterSnapshotWithOutcome(snapshot(a)));
		for (var hub : readers)
			hub.onReplicatedSnapshotApplied();
	}

	@Test
	void onlyAnImportThatReplacesEventsCountsAsReset() {
		var pair = pair();
		var a = pair[0];
		var b = pair[1];
		post(a, CH, "one");
		replace(b, a);
		promote(a, 6);
		post(a, CH, "two");
		replace(b, a);
		// The local tail equals the split point.
		promote(b, 7);
		promote(a, 8);
		post(a, CH, "three");
		replace(b, a);
		assertEquals(List.of(), b.historyResets());
		long split = b.globalLastEventSeq();
		promote(b, 9);
		post(b, CH, "lost");
		promote(a, 10);
		replace(b, a);
		assertEquals(List.of(new HistoryResets.Reset(1, split, split + 1)), b.historyResets());
		assertEquals(List.of(), a.historyResets());
	}

	@Test
	void aWaitingAgentGetsTheMessageThatTookTheNumberOfAnOfflineEvent() throws Exception {
		var pair = pair();
		var a = pair[0];
		var b = pair[1];
		a.joinChannel(CH, "worker", null, "agy", null, null, "COLLABORATOR", false, null);
		replace(b, a);
		long split = b.globalLastEventSeq();
		promote(b, 6);
		b.markAgentOffline(CH, "worker", null, "stopped", System.currentTimeMillis());
		assertEquals(split + 1, b.globalLastEventSeq());
		// The second process has its own store on the same database.
		var hub = events(b);
		var second = events(open(b.dataDirPath().getFileName().toString()));
		var here = waiting(hub, session("s", false), CH, split + 1);
		var there = waiting(second, session("t", false), CH, split + 1);
		promote(a, 7);
		post(a, CH, "at the same number");
		replace(b, a, hub);
		for (var call : List.of(here, there)) {
			var page = call.get(5, TimeUnit.SECONDS);
			assertTrue(page.cursor().rewound());
			assertEquals(split, page.cursor().start());
			assertEquals(List.of("at the same number"), texts(page));
		}
	}

	@Test
	void eachReaderAndChannelGetsEveryResetOnce() throws Exception {
		var pair = pair();
		var a = pair[0];
		var b = pair[1];
		var hub = events(b);
		var s = session("s", false);
		long split = b.globalLastEventSeq();
		promote(b, 6);
		for (int i = 0; i < 4; i++)
			post(b, i % 2 == 0 ? CH : OTHER, "lost " + i);
		long cursor = b.globalLastEventSeq();
		assertFalse(poll(hub, s, CH, cursor).cursor().rewound());
		var waiting = waiting(hub, s, CH, cursor);
		promote(a, 7);
		post(a, CH, "x");
		post(a, OTHER, "y");
		replace(b, a, hub);
		assertTrue(waiting.get(5, TimeUnit.SECONDS).cursor().rewound());
		// The waiting call and a look at old events do not use up the reset of the session's own polling.
		assertFalse(poll(hub, s, CH, 0).cursor().rewound());
		var first = poll(hub, s, CH, cursor);
		assertTrue(first.cursor().rewound());
		assertEquals(List.of("x"), texts(first));
		assertFalse(poll(hub, s, CH, first.poll().scannedThroughSeq()).cursor().rewound());
		assertEquals(List.of("y"), texts(poll(hub, s, OTHER, cursor)));
		// Two more replacements before the next call. The lower split counts.
		promote(b, 8);
		post(b, CH, "lost again");
		cursor = b.globalLastEventSeq();
		poll(hub, s, CH, cursor);
		promote(a, 9);
		post(a, CH, "z1");
		replace(b, a, hub);
		promote(b, 10);
		post(b, CH, "and again");
		promote(a, 11);
		post(a, CH, "z2");
		replace(b, a, hub);
		assertEquals(List.of("z1", "z2"), texts(poll(hub, s, CH, cursor)));
		assertFalse(poll(hub, s, CH, cursor).cursor().rewound());
		assertEquals(split, b.historyResets().getFirst().afterSeq());
	}

	@Test
	void aNewSessionIsOnlyRewoundIfItsCursorCanBeOld() {
		var pair = pair();
		var a = pair[0];
		var b = pair[1];
		long split = b.globalLastEventSeq();
		promote(b, 6);
		for (int i = 0; i < 5; i++)
			post(b, CH, "lost " + i);
		long old = b.globalLastEventSeq();
		promote(a, 7);
		long now = post(a, CH, "new");
		replace(b, a);
		var hub = events(b);
		var first = poll(hub, session("1", false), CH, old - 1);
		assertEquals(List.of("new"), texts(first));
		assertEquals(now, first.poll().scannedThroughSeq());
		// The same number can also be an old cursor of somebody else.
		assertTrue(poll(hub, session("2", false), CH, now).cursor().rewound());
		// A script with a new session for each call sends the counter, so that it does not read events again.
		assertFalse(poll(hub, session("2b", false), CH, now, 1L).cursor().rewound());
		assertFalse(poll(hub, session("3", false), CH, old + 1).cursor().rewound());
		// Without a session, only a name can identify the reader.
		assertTrue(poll(hub, session("4", true), CH, old, null, "worker").cursor().rewound());
		assertFalse(poll(hub, session("5", true), CH, old, null, "worker").cursor().rewound());
		assertTrue(poll(hub, session("5", true), CH, old, null, "another").cursor().rewound());
		assertTrue(poll(hub, session("5", true), CH, old).cursor().rewound());
		assertTrue(poll(hub, session("5", true), CH, old).cursor().rewound());
		// A watcher sends the counter that it saved with its cursor.
		assertTrue(poll(hub, session("6", false), CH, old, 0L).cursor().rewound());
		assertTrue(poll(hub, session("7", false), CH, old, 0L).cursor().rewound());
		assertFalse(poll(hub, session("8", false), CH, old, 1L).cursor().rewound());
		assertEquals(split, poll(hub, session("9", false), CH, old, 0L).cursor().start());
	}

	@Test
	void waitingDoesNotUseUpTheResetOfPolling() throws Exception {
		var pair = pair();
		var a = pair[0];
		var b = pair[1];
		var hub = events(b);
		var tools = tools(hub);
		var s = session("s", false);
		promote(b, 6);
		for (int i = 0; i < 4; i++)
			post(b, i % 2 == 0 ? CH : OTHER, "lost " + i);
		long cursor = b.globalLastEventSeq();
		assertFalse(wentBack(pollTool(tools, s, CH, cursor)));
		assertFalse(wentBack(waitTool(tools, s, CH, cursor).get(5, TimeUnit.SECONDS)));
		var waiting = waitTool(tools, s, CH, cursor);
		promote(a, 7);
		post(a, CH, "x");
		post(a, OTHER, "y");
		replace(b, a, hub);
		var woken = waiting.get(5, TimeUnit.SECONDS);
		assertTrue(wentBack(woken));
		assertEquals(List.of("x"), texts(woken));
		// The waiting call goes on from its answer. The session's polling still has its old cursor.
		long next = woken.get("lastSeq").asLong();
		assertFalse(wentBack(waitTool(tools, s, CH, next).get(5, TimeUnit.SECONDS)));
		var polled = pollTool(tools, s, CH, cursor);
		assertTrue(wentBack(polled));
		assertEquals(List.of("x"), texts(polled));
		assertEquals(1, polled.get("historyResets").asLong());
		assertFalse(wentBack(pollTool(tools, s, CH, polled.get("lastSeq").asLong())));
		// The other way round, and in the other channel.
		assertEquals(List.of("y"), texts(pollTool(tools, s, OTHER, cursor)));
		var other = waitTool(tools, s, OTHER, cursor).get(5, TimeUnit.SECONDS);
		assertTrue(wentBack(other));
		assertEquals(List.of("y"), texts(other));
	}

	private JsonNode lookUp(TigerTeamTools tools, McpConnection session, long seq, Long known) {
		return mapper
				.readTree(tools.pollEvents(CH, seq - 1, 1, null, false, null, true, null, null, true, known, session));
	}

	/** What the docs and the Codex instruction say about fetching one event by its number. */
	@Test
	void oneEventCanBeLookedUpAfterAReset() {
		var pair = pair();
		var a = pair[0];
		var b = pair[1];
		var tools = tools(events(b));
		promote(b, 6);
		for (int i = 0; i < 6; i++)
			post(b, CH, "lost " + i);
		promote(a, 7);
		post(a, CH, "unrelated 1");
		post(a, CH, "unrelated 2");
		long seq = post(a, CH, "wanted");
		replace(b, a);
		// A new session without the count gets the first replaced event instead.
		assertEquals(List.of("unrelated 1"), texts(lookUp(tools, session("new", false), seq, null)));
		long count = tools.eventHub.historyResets();
		var found = lookUp(tools, session("other", false), seq, count);
		assertFalse(wentBack(found));
		assertEquals(List.of("wanted"), texts(found));
		// A reset after the count was read. The answer has the new count for the next try.
		var late = lookUp(tools, session("late", false), seq, count - 1);
		assertTrue(wentBack(late));
		assertEquals(List.of("wanted"),
				texts(lookUp(tools, session("late", false), seq, late.get("historyResets").asLong())));
	}

	@Test
	void anotherClientsAnswerDoesNotHideAReset() throws Exception {
		var pair = pair();
		var a = pair[0];
		var b = pair[1];
		String token = a.joinChannel(CH, "worker", null, "agy", null, null, "COLLABORATOR", false, null)
				.reconnectToken();
		replace(b, a);
		var hub = events(b);
		var tools = tools(hub);
		promote(b, 6);
		post(b, CH, "lost 1");
		post(b, CH, "lost 2");
		long cursor = b.globalLastEventSeq();
		promote(a, 7);
		post(a, CH, "x");
		post(a, CH, "y");
		replace(b, a, hub);
		// The new history ends at the same number.
		assertEquals(cursor, b.globalLastEventSeq());
		var first = session("first", false);
		assertEquals(cursor, pollTool(tools, first, CH, 0).get("lastSeq").asLong());
		assertFalse(wentBack(pollTool(tools, first, CH, cursor)));
		waitTool(tools, first, CH, 0).get(5, TimeUnit.SECONDS);
		hub.bindSession(session("third", false), null, CH, "worker", token, cursor);
		// This client read "lost 2" before its server started again. It has the same number.
		var polled = pollTool(tools, session("second", false), CH, cursor);
		assertTrue(wentBack(polled));
		assertEquals(List.of("x", "y"), texts(polled));
		var woken = waitTool(tools, session("second", false), CH, cursor).get(5, TimeUnit.SECONDS);
		assertTrue(wentBack(woken));
		assertEquals(List.of("x", "y"), texts(woken));
		assertTrue(wentBack(pollTool(tools, session("third", false), CH, cursor)));
	}

	@Test
	void aReaderGoesBackFiveHundredEventsAtMost() {
		var pair = pair();
		var a = pair[0];
		var b = pair[1];
		long split = b.globalLastEventSeq();
		promote(a, 7);
		promote(b, 6);
		for (var store : pair)
			for (int i = 0; i < 510; i++)
				post(store, CH, "m" + i);
		long old = b.globalLastEventSeq();
		replace(b, a);
		var page = poll(events(b), session("s", false), CH, old);
		assertTrue(page.cursor().truncated());
		assertEquals(old - HistoryResets.MAX_EVENTS, page.cursor().start());
		assertEquals(split, b.historyResets().getFirst().afterSeq());
		assertFalse(poll(events(b), session("s", false), CH, split + 100).cursor().truncated());
	}

	@Test
	void departuresAfterTheSplitCompareWithTheNewNumbers() {
		var pair = pair();
		var a = pair[0];
		var b = pair[1];
		String token = a.joinChannel(CH, "worker", null, "agy", null, null, "COLLABORATOR", false, null)
				.reconnectToken();
		replace(b, a);
		var hub = events(b);
		promote(b, 6);
		for (int i = 0; i < 5; i++)
			post(b, CH, "lost " + i);
		var s = session("s", false);
		hub.bindSession(s, null, CH, "worker", token, b.globalLastEventSeq());
		promote(a, 7);
		a.leaveChannel(CH, "worker", "left at a lower number");
		assertTrue(a.globalLastEventSeq() < b.globalLastEventSeq());
		replace(b, a, hub);
		assertNull(hub.knownReconnectToken(CH, "worker"));
		assertNull(hub.boundReconnectToken(s, CH, "worker"));
	}

	@Test
	void rowsShowTheSplitIfTheHubSendsNoTerms() throws Exception {
		var pair = pair();
		var a = pair[0];
		var b = pair[1];
		post(a, CH, "common");
		replace(b, a);
		long split = b.globalLastEventSeq();
		promote(b, 6);
		post(b, CH, "lost");
		promote(a, 7);
		post(a, CH, "kept");
		// Even the time can be the same.
		for (var store : pair)
			try (var c = store.openConnection(); var st = c.createStatement()) {
				st.executeUpdate("UPDATE channel_events SET created_at='2026-12-28T12:00:00Z' WHERE seq>" + split);
			}
		ObjectNode wire = mapper.valueToTree(snapshot(a));
		wire.remove(List.of("terms", "quietProgress"));
		assertEquals(SnapshotImportOutcome.APPLIED,
				b.importClusterSnapshotWithOutcome(mapper.treeToValue(wire, ClusterSnapshot.class)));
		assertEquals(List.of(new HistoryResets.Reset(1, split, split + 1)), b.historyResets());
	}

	@Test
	void eventsThatTheReplicaNeverGotCountIfAnAgentSawThem() {
		var pair = pair();
		var a = pair[0];
		var b = pair[1];
		long split = b.globalLastEventSeq();
		String hub = a.storageInstanceId();
		var c = open("c");
		assertEquals(SnapshotImportOutcome.APPLIED, c.importClusterSnapshotWithOutcome(snapshot(a)));
		// Both spokes read from the Hub. Its last two events never reach a replica.
		b.delivered(hub, 5, split + 2);
		promote(c, 6);
		post(c, CH, "next");
		// Part of the new Hub's answers can arrive before its rows.
		b.delivered(c.storageInstanceId(), 6, split + 1);
		replace(b, c);
		assertEquals(List.of(new HistoryResets.Reset(1, split, split + 2)), b.historyResets());
		post(c, CH, "later");
		b.delivered(c.storageInstanceId(), 6, split + 2);
		replace(b, c);
		assertEquals(1, b.historyResets().size());
	}

	@Test
	void theOldestRowAnswersForThoseThatWereRemoved() throws Exception {
		var store = open("rows");
		try (var c = store.openConnection()) {
			for (int i = 1; i <= 250; i++)
				HistoryResets.add(c, 1000 - i, 2000);
			var rows = HistoryResets.read(c);
			assertEquals(100, rows.size());
			assertEquals(151, rows.getFirst().id());
			assertEquals(849, rows.getFirst().afterSeq());
			HistoryResets.add(c, 5, 2000);
			HistoryResets.add(c, 900, 2000);
			for (int i = 0; i < 150; i++)
				HistoryResets.add(c, 950, 2000);
			assertEquals(5, HistoryResets.start(HistoryResets.read(c), 10L, 1500));
			assertEquals(950, HistoryResets.start(HistoryResets.read(c), 390L, 1500));
		}
	}
}
