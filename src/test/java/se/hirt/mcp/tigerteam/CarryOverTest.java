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
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Random;
import java.util.Set;
import java.util.TreeMap;
import java.util.UUID;
import java.util.function.Consumer;
import java.util.function.Function;
import java.util.stream.Collectors;
import java.util.stream.IntStream;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import se.hirt.mcp.tigerteam.TigerTeamModel.AccessLevel;
import se.hirt.mcp.tigerteam.TigerTeamModel.CarriedItem;
import se.hirt.mcp.tigerteam.TigerTeamModel.CarryReply;
import se.hirt.mcp.tigerteam.TigerTeamModel.CarryRequest;
import se.hirt.mcp.tigerteam.TigerTeamModel.ChannelEvent;
import se.hirt.mcp.tigerteam.TigerTeamModel.ClusterSnapshot;
import se.hirt.mcp.tigerteam.TigerTeamModel.DocumentSummary;
import se.hirt.mcp.tigerteam.TigerTeamModel.EventType;
import se.hirt.mcp.tigerteam.TigerTeamTasks.Task;
import tools.jackson.databind.ObjectMapper;

import static org.junit.jupiter.api.Assertions.*;
import static se.hirt.mcp.tigerteam.TigerTeamModel.AccessLevel.*;
import static se.hirt.mcp.tigerteam.TigerTeamTasks.obj;

/** What a Hub does with the work of a history that gave way. The calls go directly to its store. */
class CarryOverTest {
	private static final String CH = "team";
	private final ObjectMapper mapper = new ObjectMapper();
	private final List<TigerTeamStore> stores = new ArrayList<>();
	private final Map<TigerTeamStore, String> nodes = new HashMap<>();
	private final Map<TigerTeamStore, CarryOver> workers = new HashMap<>();
	/** Changes a request on its way. Returning null loses it. */
	private Function<CarryRequest, CarryRequest> sending = r -> r;
	/** Sees every answer. An exception loses it. */
	private Consumer<CarryReply> answering = r -> {
	};
	/** Whether the store with the copy gets the Hub's data, and the Hub its notice. */
	private boolean replicating = true, telling = true;
	private boolean mirroring;
	/** Whether the Hub takes tasks. Older versions do not. */
	private boolean takesTasks = true;
	private final Map<TigerTeamStore, Map<String, String>> tokens = new HashMap<>();
	/** The present history, and one that worked apart from it. */
	private TigerTeamStore hub, lone;
	@TempDir
	Path root;

	@AfterEach
	void close() {
		stores.forEach(TigerTeamStore::close);
	}

	private TigerTeamStore open(String name) {
		int number = stores.size() + 1;
		var store = new TigerTeamStore();
		store.mapper = mapper;
		store.config = (TigerTeamConfig) Proxy.newProxyInstance(TigerTeamConfig.class.getClassLoader(),
				new Class<?>[] {TigerTeamConfig.class}, (proxy, method, args) -> switch (method.getName()) {
				case "dataDir" -> root.resolve(name + number).toAbsolutePath().toString();
				case "leaseTimeoutSeconds" -> 10;
				case "offlineMemberTtlSeconds", "reservedMemberTtlSeconds" -> 100_000;
				case "lockDefaultTtlSeconds", "lockMaxTtlSeconds" -> 3600;
				case "lockOfflineGraceSeconds" -> 30;
				case "approvalPendingSeconds", "approvalGrantSeconds", "approvalRetentionSeconds" -> 600;
				case "approvalCoordinatorTimeoutSeconds", "approvalDenyCooldownSeconds" -> 600;
				case "approvalMaxOpen" -> 8;
				case "mirrorMarkdown" -> mirroring;
				default -> {
					Class<?> type = method.getReturnType();
					yield type == boolean.class ? Boolean.FALSE
							: type == int.class ? Integer.valueOf(0) : type == Optional.class ? Optional.empty() : null;
				}
				});
		store.init();
		stores.add(store);
		nodes.put(store, name + String.format("-%08d", number));
		return store;
	}

	private static long promote(TigerTeamStore store, long floor) {
		long epoch = store.allocateNextHubEpoch(floor);
		store.recordLocalHubLeadership(epoch);
		return epoch;
	}

	private ClusterSnapshot snapshot(TigerTeamStore store) {
		return store.exportClusterSnapshot(nodes.get(store), store.replicaHead().imported());
	}

	private void follow(TigerTeamStore spoke, TigerTeamStore hub) {
		spoke.taskHub().stop();
		tokens.put(spoke, new HashMap<>(tokens.getOrDefault(hub, Map.of())));
		var outcome = spoke.importClusterSnapshotWithOutcome(snapshot(hub));
		assertTrue(outcome == TigerTeamStore.SnapshotImportOutcome.APPLIED
				|| outcome == TigerTeamStore.SnapshotImportOutcome.ALREADY_CURRENT, outcome.toString());
	}

	private String join(TigerTeamStore store, String agent, String role) {
		String token = store.joinChannel(CH, agent, agent, "test", null, null, role, false, null).reconnectToken();
		tokens.computeIfAbsent(store, s -> new HashMap<>()).put(agent, token);
		return token;
	}

	private static TigerTeamModel.ChannelState state(TigerTeamStore store, String channel) {
		return store.getChannelState(channel, "operator", 1);
	}

	private static String guid(TigerTeamStore store, String agent) {
		return state(store, CH).members().stream().filter(m -> m.agentId().equals(agent)).findFirst().orElseThrow()
				.agentGuid();
	}

	/** A common history with a coordinator and two others, then a split. */
	private void apart(Consumer<TigerTeamStore> before) {
		hub = open("hub");
		lone = open("lone");
		promote(hub, 5);
		hub.createChannel(CH, "", "operator", "plan");
		join(hub, "lead", "COORDINATOR");
		join(hub, "alice", null);
		join(hub, "bob", null);
		hub.upsertClusterVoter(hub.storageInstanceId(), nodes.get(hub), "http://hub", 3);
		hub.upsertClusterVoter(lone.storageInstanceId(), nodes.get(lone), "http://lone", 3);
		before.accept(hub);
		follow(lone, hub);
		promote(lone, 6);
		promote(hub, 8);
	}

	private void apart() {
		apart(store -> {
		});
	}

	private <T> T wire(T value, Class<T> type) {
		return mapper.readValue(mapper.writeValueAsBytes(value), type);
	}

	private CarryOver worker(TigerTeamStore from, TigerTeamStore to) {
		var worker = new CarryOver(new CarryOver.Node() {
			@Override
			public String nodeId() {
				return nodes.get(from);
			}

			@Override
			public CarryOver.Hub carryTarget() {
				return new CarryOver.Hub() {
					@Override
					public CarryReply send(CarryRequest request) throws Exception {
						var sent = sending.apply(wire(request, CarryRequest.class));
						if (sent == null)
							throw new java.io.IOException("request lost");
						var reply = wire(to.carried().handle(sent), CarryReply.class);
						answering.accept(reply);
						if (replicating)
							follow(from, to);
						return reply;
					}

					@Override
					public boolean takesTasks() {
						return takesTasks;
					}
				};
			}

			@Override
			public void reportSavedHistories() {
				if (!telling)
					return;
				for (var report : from.waitingSplitReports(nodes.get(from))) {
					to.tellChannels(wire(report, TigerTeamModel.SplitReport.class));
					from.splitReportTold(report.file());
				}
				follow(from, to);
			}

			@Override
			public boolean stopping() {
				return false;
			}
		}, from, mapper);
		worker.setPauseForTest(0);
		return worker;
	}

	private CarryOver.Job job(TigerTeamStore store) {
		try (var c = store.openConnection()) {
			return new ArrayList<>(CarryOver.jobs(c).values()).getLast();
		} catch (java.sql.SQLException e) {
			throw new IllegalStateException(e);
		}
	}

	/** {@code from} follows {@code to} and brings its work along. */
	private void merge(TigerTeamStore from, TigerTeamStore to) {
		follow(from, to);
		worker(from, to).tick();
		var job = job(from);
		assertEquals(CarryOver.DONE, job.state(), job.reason());
	}

	private void merge() {
		merge(lone, hub);
	}

	private static List<ChannelEvent> events(TigerTeamStore store, String channel) {
		List<ChannelEvent> all = new ArrayList<>();
		for (var page = store.pollEventsWithCursor(channel, 0, 500, Set.of(), null); !page.events()
				.isEmpty(); page = store.pollEventsWithCursor(channel, all.getLast().seq(), 500, Set.of(), null))
			all.addAll(page.events());
		return all;
	}

	private static List<ChannelEvent> kind(TigerTeamStore store, String kind) {
		return events(store, CH).stream().filter(e -> kind.equals(e.details().get("kind"))).toList();
	}

	private static List<ChannelEvent> carried(TigerTeamStore store) {
		return kind(store, CarriedItems.MESSAGE);
	}

	private static String body(ChannelEvent event) {
		return event.details().get("body").toString();
	}

	private static String original(ChannelEvent event) {
		return body(event).substring(body(event).indexOf("*\n\n") + 3);
	}

	@SuppressWarnings("unchecked")
	private static Map<String, Object> origin(ChannelEvent event) {
		return (Map<String, Object>) event.details().get(CarriedItems.ORIGIN);
	}

	private static ChannelEvent summary(TigerTeamStore store) {
		var summaries = kind(store, CarriedItems.SUMMARY);
		assertEquals(1, summaries.size(), summaries.toString());
		return summaries.getFirst();
	}

	private static ChannelEvent post(TigerTeamStore store, String actor, String kind, String text, Long replyTo) {
		return store.postMessage(CH, actor, kind, null, text, List.of(), replyTo, false);
	}

	private static ChannelEvent post(TigerTeamStore store, String actor, String text) {
		return post(store, actor, "CHAT", text, null);
	}

	private static void write(TigerTeamStore store, String agent, String name, String text) {
		store.writeDocument(CH, name, agent, text, null, "by " + agent, null, null, null);
	}

	private static String text(TigerTeamStore store, String name) {
		return store.readDocument(CH, name, "operator", null).content();
	}

	private static Map<String, DocumentSummary> documents(TigerTeamStore store) {
		return store.listDocuments(CH, "operator").stream().collect(Collectors.toMap(DocumentSummary::name, d -> d));
	}

	private static List<CarriedItem> results(TigerTeamStore store) {
		try (var c = store.openConnection()) {
			return CarriedItems.export(c, null);
		} catch (java.sql.SQLException e) {
			throw new IllegalStateException(e);
		}
	}

	private static CarriedItem result(TigerTeamStore store, String prefix) {
		var found = results(store).stream().filter(r -> r.key().startsWith(prefix)).toList();
		assertEquals(1, found.size(), found.toString());
		return found.getFirst();
	}

	private static void sql(TigerTeamStore store, String statement) throws Exception {
		try (var c = store.openConnection(); var st = c.createStatement()) {
			st.execute(statement);
		}
	}

	// ── Messages ───────────────────────────────────────────────────────────

	@Test
	void oldMessagesFollowInOrderAndWakeNobody() {
		apart();
		post(hub, "bob", "here");
		var first = lone.postMessage(CH, "operator", "DIRECTIVE", "Stop", "@all stop T-17 and #12 now, @bob",
				List.of("all", "bob"), null, false);
		post(lone, "alice", "PERMISSION_REQUEST", "may I?", null);
		long before = hub.globalLastEventSeq();
		merge();
		var told = kind(hub, SavedHistories.KIND).getFirst();
		assertEquals("Changes from lone are being carried over", told.details().get("subject"));
		var messages = carried(hub);
		assertEquals(List.of("operator", "alice"), messages.stream().map(ChannelEvent::actorId).toList());
		// A copy says that the access check was made in another history, if it was.
		assertEquals("carried", messages.get(0).details().get("operatorAuthMethod"));
		assertEquals(false, messages.get(0).details().get("operatorVerified"));
		assertFalse(messages.get(1).details().containsKey("operatorAuthMethod"));
		var stop = messages.getFirst();
		assertTrue(stop.seq() > before);
		assertEquals(List.of(), stop.mentions());
		assertEquals(EventType.MESSAGE_POSTED, stop.type());
		assertTrue(stop.summary().startsWith("operator: [CARRIED_OVER] [from lone, "), stop.summary());
		assertTrue(stop.details().get("subject").toString().endsWith("UTC, #" + first.seq() + "] Stop"));
		assertTrue(body(stop).startsWith("> *Carried over from lone · "), body(stop));
		assertTrue(body(stop).contains(" · was a DIRECTIVE · Old message: check the current state"), body(stop));
		assertEquals("@all stop T-17 and #12 now, @bob", original(stop));
		assertEquals("DIRECTIVE", origin(stop).get("kind"));
		assertEquals(List.of("all", "bob"), origin(stop).get("mentions"));
		assertEquals(first.seq(), ((Number) origin(stop).get("number")).longValue());
		assertEquals(first.createdAt(), origin(stop).get("at"));
		assertNull(stop.housekeeping());
		assertEquals("may I?", original(messages.getLast()));
		assertTrue(body(messages.getLast()).contains("was a PERMISSION_REQUEST"));

		var summary = summary(hub);
		assertEquals(told.seq(), summary.threadSeq());
		assertTrue(summary.threadBroadcast());
		// The coordinator, and bob, whom the old message named. Not everybody.
		assertEquals(Set.of("coordinator", "bob"), new HashSet<>(summary.mentions()));
		assertTrue(body(summary).contains("- 2 messages: #" + stop.seq() + " to #" + messages.getLast().seq() + "\n"),
				body(summary));
		assertTrue(body(summary).startsWith("**Work from `lone` was carried over** (written "), body(summary));
		assertTrue(body(summary).contains("` on `lone`"), body(summary));
		assertEquals(true, summary.housekeeping());
		for (String agent : List.of("lead", "alice", "bob")) {
			var woken = hub.pollEventsWithCursor(CH, before, 100, Set.of(), agent).events();
			assertEquals(agent.equals("alice") ? List.of() : List.of(summary.seq()),
					woken.stream().map(ChannelEvent::seq).toList(), agent);
		}
		assertEquals(messages, carried(lone));
	}

	@Test
	void threadsStayTogether() {
		long[] old = new long[1];
		apart(store -> old[0] = post(store, "alice", "before").seq());
		post(hub, "alice", "same");
		long same = post(lone, "alice", "same").seq();
		long asked = post(lone, "bob", "question").seq();
		post(lone, "alice", "CHAT", "to an old one", old[0]);
		long answer = post(lone, "alice", "CHAT", "answer", asked).seq();
		post(lone, "operator", "CHAT", "to the answer", answer);
		post(lone, "bob", "CHAT", "to the same", same);
		merge();
		var by = carried(hub).stream().collect(Collectors.toMap(CarryOverTest::original, e -> e));
		assertEquals(5, by.size());
		assertEquals(old[0], by.get("to an old one").threadSeq());
		long question = by.get("question").seq();
		assertEquals(0, by.get("question").threadSeq());
		assertEquals(question, by.get("answer").threadSeq());
		assertEquals(question, by.get("to the answer").threadSeq());
		assertEquals(by.get("answer").seq(), by.get("to the answer").replyToSeq());
		// This one is here under another number.
		long here = events(hub, CH).stream().filter(e -> "same".equals(e.details().get("body"))).findFirst()
				.orElseThrow().seq();
		assertEquals(here, by.get("to the same").threadSeq());
		assertTrue(body(summary(hub)).contains("1 message was already here"), body(summary(hub)));
		// Old advice is no advice now, and old answers make nobody a participant.
		var thread = hub.getThread(CH, question, 0, 50);
		assertFalse(thread.hasOperatorAdvice());
		assertEquals(List.of("bob"), thread.participants());
		assertEquals(2, thread.replyCount());
		assertTrue(hub.listThreadSummaries(CH).stream().noneMatch(TigerTeamModel.ThreadSummary::hasOperatorAdvice));
	}

	@Test
	void anAnswerToAMissingMessageBecomesANormalOne() {
		apart();
		long asked = post(lone, "bob", "question").seq();
		post(lone, "alice", "CHAT", "answer", asked);
		// The same words, but not an answer to anything.
		post(hub, "alice", "answer");
		sending = this::withoutTheQuestion;
		merge();
		var answer = carried(hub).getFirst();
		assertEquals(0, answer.threadSeq());
		assertTrue(body(answer).contains("It answered #" + asked + ", which is not here."), body(answer));
		assertEquals("answer", original(answer));
		assertTrue(body(summary(hub)).contains("Not carried over: 1 message (a message without text)"),
				body(summary(hub)));
	}

	private CarryRequest withoutTheQuestion(CarryRequest r) {
		return r.items() == null ? r
				: mapper.readValue(mapper.writeValueAsString(r).replace("\"question\"", "\" \""), CarryRequest.class);
	}

	@Test
	void anAnswerInAThreadIsNotAnotherAnswerThere() {
		long[] thread = new long[1];
		apart(store -> thread[0] = post(store, "bob", "topic").seq());
		long asked = post(lone, "bob", "CHAT", "question", thread[0]).seq();
		post(lone, "alice", "CHAT", "answer", asked);
		post(hub, "alice", "CHAT", "answer", thread[0]);
		sending = this::withoutTheQuestion;
		merge();
		var answer = carried(hub).getFirst();
		assertEquals("answer", original(answer));
		assertEquals(thread[0], answer.threadSeq());
	}

	@Test
	void aMessageThatWasSentAgainAppearsOnce() throws Exception {
		long[] threads = new long[2];
		apart(store -> {
			threads[0] = post(store, "bob", "one").seq();
			threads[1] = post(store, "bob", "two").seq();
		});
		lone.executeIdempotentRpc("r-1", "postMessage", () -> post(lone, "alice", "first try"));
		hub.executeIdempotentRpc("r-1", "postMessage", () -> post(hub, "alice", "second try"));
		post(lone, "alice", "no ID");
		post(hub, "alice", "no ID");
		post(lone, "alice", "CHAT", "Done", threads[0]);
		post(hub, "alice", "CHAT", "Done", threads[1]);
		// The same name, but not the same session.
		post(lone, "bob", "from bob");
		hub.leaveChannel(CH, "bob", "");
		join(hub, "bob", null);
		post(hub, "bob", "from bob");
		merge();
		assertEquals(List.of("Done", "from bob"), carried(hub).stream().map(CarryOverTest::original).toList());
		assertEquals(threads[0], carried(hub).getFirst().threadSeq());
		assertEquals(2, results(hub).stream()
				.filter(r -> r.key().startsWith("M:") && r.outcome().equals(CarriedItems.DUPLICATE)).count());
	}

	@Test
	void onlyAProvenSessionIsNamed() {
		apart();
		String alice = guid(hub, "alice");
		post(lone, "alice", "still me");
		post(lone, "bob", "before I left");
		lone.leaveChannel(CH, "bob", "");
		join(lone, "bob", null);
		post(lone, "bob", "somebody else");
		String other = guid(lone, "bob");
		lone.joinChannel(CH, "guest", "", "", null, null, null, false, null);
		post(lone, "guest", "only here");
		lone.leaveChannel(CH, "guest", "");
		merge();
		var guids = new HashMap<String, Object>();
		carried(hub).forEach(e -> guids.put(original(e), origin(e).get("agentGuid")));
		assertEquals(alice, guids.get("still me"));
		assertNull(guids.get("before I left"));
		assertEquals(other, guids.get("somebody else"));
		assertTrue(guids.containsKey("only here"));
		assertNull(guids.get("only here"));
		assertEquals("guest", carried(hub).getLast().actorId());
	}

	@Test
	void noticesOfTheServerStay() {
		apart();
		lone.acquireLock(CH, "alice", "build", 600, "");
		lone.tellChannels(new TigerTeamModel.SplitReport("third-00000009", "x.db", "2026-12-28T10:00:00Z",
				Map.of(CH, 2), Set.of()));
		lone.updateMemberStatus(CH, "alice", "BUSY", null, null, null, null);
		merge();
		assertEquals(List.of(), carried(hub));
		var summary = summary(hub);
		assertEquals("Nothing from lone had to be carried over", summary.details().get("subject"));
		assertTrue(body(summary).contains("Not carried over: 1 lock"), body(summary));
		assertEquals(List.of(), summary.mentions());
	}

	// ── At most once ───────────────────────────────────────────────────────

	private void someWork() {
		for (int i = 0; i < 5; i++)
			post(lone, i % 2 == 0 ? "alice" : "bob", "message " + i);
		write(lone, "alice", "new.md", "new");
		write(lone, "lead", "PLAN.md", "other plan");
		write(hub, "lead", "PLAN.md", "this plan");
	}

	private void assertSomeWorkOnce() {
		assertEquals(IntStream.range(0, 5).mapToObj(i -> "message " + i).toList(),
				carried(hub).stream().map(CarryOverTest::original).toList());
		assertEquals("new", text(hub, "new.md"));
		assertEquals("this plan", text(hub, "PLAN.md"));
		assertEquals(3, documents(hub).size(), documents(hub).keySet().toString());
		assertEquals(1, documents(hub).get("new.md").version());
		assertTrue(body(summary(hub)).contains("- 5 messages: #"), body(summary(hub)));
	}

	@Test
	void aBrokenConnectionAtAnyTimeCarriesNothingTwice() {
		for (boolean lostAnswer : new boolean[] {false, true}) {
			boolean broke = true;
			for (int at = 1; broke; at++) {
				apart();
				someWork();
				int fail = at;
				int[] calls = new int[1];
				boolean[] failed = new boolean[1];
				sending = r -> {
					// One item per call, so that every place between two of them is tried.
					if (r.items() != null && r.items().size() > 1)
						fail("one item per call expected");
					failed[0] |= ++calls[0] == fail;
					return calls[0] == fail && !lostAnswer ? null : r;
				};
				answering = r -> {
					if (calls[0] == fail && lostAnswer)
						throw new IllegalStateException("answer lost");
				};
				follow(lone, hub);
				var worker = worker(lone, hub);
				worker.setBatchForTest(1);
				worker.tick();
				broke = failed[0];
				if (broke) {
					assertEquals(CarryOver.RUNNING, job(lone).state());
					worker = worker(lone, hub);
					worker.setBatchForTest(1);
					worker.tick();
				}
				assertEquals(CarryOver.DONE, job(lone).state(), "call " + at);
				assertSomeWorkOnce();
				assertTrue(at < 30);
			}
			sending = r -> r;
			answering = r -> {
			};
		}
	}

	@Test
	void aFinishedJobDoesNotStartAgain() {
		apart();
		someWork();
		merge();
		sending = r -> fail("nothing to do");
		worker(lone, hub).tick();
		assertFalse(worker(lone, hub).retry(job(lone).file()));
		assertSomeWorkOnce();
	}

	@Test
	void theHubThatConfirmedDisappears() {
		apart();
		someWork();
		var third = open("third");
		follow(third, hub);
		follow(lone, hub);
		// The Hub has everything, but nobody else has seen it.
		answering = r -> {
			if (r.results().stream().anyMatch(i -> i.key().startsWith("S:")))
				throw new IllegalStateException("gone");
		};
		var saved = snapshot(hub);
		worker(lone, hub).tick();
		assertEquals(CarryOver.RUNNING, job(lone).state());
		answering = r -> {
		};
		third.importClusterSnapshotWithOutcome(saved);
		promote(third, 20);
		follow(lone, third);
		worker(lone, third).tick();
		hub = third;
		// This store had followed the Hub that disappeared, so there is a copy of that history too.
		assertEquals(2, lone.historyCopies().size());
		var summaries = kind(third, CarriedItems.SUMMARY);
		assertEquals(List.of("Work from lone was carried over", "Everything from hub was already here"),
				summaries.stream().map(e -> e.details().get("subject")).toList());
		assertEquals(5, carried(third).size());
		assertEquals("new", text(third, "new.md"));
		assertEquals(3, documents(third).size());
	}

	@Test
	void anAnswerOfTheHubIsNotEnough() {
		apart();
		someWork();
		var third = open("third");
		follow(third, hub);
		follow(lone, hub);
		replicating = false;
		worker(lone, hub).tick();
		assertEquals(5, carried(hub).size(), "the Hub has everything");
		assertEquals(CarryOver.RUNNING, job(lone).state(), "but this store does not know it for sure");
		// The Hub is gone for good.
		replicating = true;
		promote(third, 20);
		hub = third;
		merge();
		assertSomeWorkOnce();
	}

	@Test
	void theNoticeComesFirst() {
		apart();
		post(lone, "alice", "text");
		follow(lone, hub);
		telling = false;
		worker(lone, hub).tick();
		assertEquals(List.of(), carried(hub));
		assertEquals(CarryOver.WAITING, job(lone).state());
		telling = true;
		merge();
		assertEquals(kind(hub, SavedHistories.KIND).getFirst().seq(), summary(hub).threadSeq());
	}

	@Test
	void whatTheHubHasFromTheSameHistoryStaysOut() {
		apart();
		var other = open("other");
		hub.upsertClusterVoter(other.storageInstanceId(), nodes.get(other), "http://other", 3);
		var shared = post(lone, "alice", "both have it");
		write(lone, "alice", "both.md", "text");
		follow(other, lone);
		post(lone, "alice", "only here");
		// The job starts under one Hub. Then another one leads, whose history has a part of this work.
		follow(lone, hub);
		promote(other, 40);
		other.upsertClusterVoter(lone.storageInstanceId(), nodes.get(lone), "http://lone", 3);
		write(other, "lead", "both.md", "later text");
		hub = other;
		merge();
		assertEquals(List.of("only here"), carried(other).stream().map(CarryOverTest::original).toList());
		assertEquals(shared, events(other, CH).stream().filter(e -> e.seq() == shared.seq()).findFirst().orElseThrow());
		assertEquals("later text", text(other, "both.md"));
		assertEquals(Set.of("PLAN.md", "both.md"), documents(other).keySet());
	}

	@Test
	void workThatReturnsToItsOwnHistoryIsNotNew() {
		apart();
		var twin = open("twin");
		var first = post(lone, "alice", "from the first");
		write(lone, "alice", "a.md", "first");
		write(lone, "alice", "b.md", "only once");
		follow(twin, lone);
		post(lone, "alice", "after that");
		merge();
		// The present history has them under other numbers, and somebody answers there.
		var here = carried(hub).stream().filter(e -> original(e).equals("from the first")).findFirst().orElseThrow();
		assertNotEquals(first.seq(), here.seq());
		post(hub, "bob", "CHAT", "answer", here.seq());
		// Then the other store with the first history leads. It has the originals.
		promote(twin, 40);
		twin.upsertClusterVoter(hub.storageInstanceId(), nodes.get(hub), "http://hub", 3);
		write(twin, "lead", "a.md", "edited here");
		merge(hub, twin);
		assertEquals(List.of("after that", "answer"), carried(twin).stream().map(CarryOverTest::original).toList());
		assertEquals(first.seq(), carried(twin).getLast().threadSeq());
		assertEquals(first, events(twin, CH).stream().filter(e -> e.seq() == first.seq()).findFirst().orElseThrow());
		var result = results(twin).stream().filter(r -> r.key().equals(origin(here).get("key"))).findFirst()
				.orElseThrow();
		assertEquals(CarriedItems.DUPLICATE, result.outcome());
		assertEquals(first.seq(), result.anchorSeq());
		assertEquals(Set.of("PLAN.md", "a.md", "b.md"), documents(twin).keySet());
		assertEquals("edited here", text(twin, "a.md"));
		assertEquals(2, documents(twin).get("a.md").version());
		assertEquals(1, documents(twin).get("b.md").version());
	}

	@Test
	void anAnswerFindsAnOriginalThatNobodySent() {
		apart();
		var twin = open("twin");
		var first = post(lone, "alice", "from the first");
		follow(twin, lone);
		merge();
		long here = carried(hub).getFirst().seq();
		// Another store joins, works alone for a while and gives way. The message is not its work.
		var second = open("second");
		hub.upsertClusterVoter(second.storageInstanceId(), nodes.get(second), "http://second", 3);
		follow(second, hub);
		promote(second, 20);
		post(second, "bob", "CHAT", "answer", here);
		promote(hub, 30);
		follow(second, hub);
		assertTrue(job(second).split().seq() > here);
		// Before it can send that, a store leads that has the original.
		promote(twin, 40);
		twin.upsertClusterVoter(second.storageInstanceId(), nodes.get(second), "http://second", 3);
		var asked = new ArrayList<String>();
		sending = r -> {
			if (r.items() != null)
				r.items().forEach(i -> asked.add(i.at().key()));
			return r;
		};
		merge(second, twin);
		assertTrue(asked.getFirst().endsWith(":" + origin(carried(twin).getFirst()).get("number")), asked.toString());
		assertEquals(List.of("answer"), carried(twin).stream().map(CarryOverTest::original).toList());
		assertEquals(first.seq(), carried(twin).getFirst().threadSeq());
	}

	@Test
	void aDocumentKeepsItsNameOnADetour() {
		apart();
		var third = open("third");
		follow(third, hub);
		promote(third, 30);
		hub.upsertClusterVoter(third.storageInstanceId(), nodes.get(third), "http://third", 3);
		third.upsertClusterVoter(lone.storageInstanceId(), nodes.get(lone), "http://lone", 3);
		third.upsertClusterVoter(hub.storageInstanceId(), nodes.get(hub), "http://hub", 3);
		write(lone, "alice", "a.md", "first");
		follow(lone, hub);
		// The Hub has it, and this store is gone before it knows.
		replicating = false;
		worker(lone, hub).tick();
		replicating = true;
		String key = result(hub, "D:").key();
		merge(hub, third);
		assertEquals("first", text(third, "a.md"));
		assertEquals(key, result(third, "D:").key());
		write(third, "lead", "a.md", "edited here");
		hub = third;
		merge();
		assertEquals("edited here", text(third, "a.md"));
		assertEquals(Set.of("PLAN.md", "a.md"), documents(third).keySet());
	}

	@Test
	void anItemKeepsItsNameOnEveryDetour() throws Exception {
		apart();
		var second = open("twin");
		hub.upsertClusterVoter(second.storageInstanceId(), nodes.get(second), "http://twin", 3);
		var third = open("third");
		follow(third, hub);
		promote(third, 30);
		hub.upsertClusterVoter(third.storageInstanceId(), nodes.get(third), "http://third", 3);
		var first = post(lone, "alice", "from the first");
		write(lone, "alice", "a.md", "text");
		post(lone, "bob", "same");
		post(hub, "bob", "same");
		follow(second, lone);
		merge();
		// The second history gives way to a third one.
		merge(hub, third);
		var messages = carried(third);
		assertEquals(List.of("same", "from the first").stream().sorted().toList(),
				messages.stream().map(CarryOverTest::original).sorted().toList());
		var again = messages.stream().filter(e -> original(e).equals("from the first")).findFirst().orElseThrow();
		assertEquals("lone", origin(again).get("machine"));
		assertEquals(first.seq(), ((Number) origin(again).get("number")).longValue());
		assertEquals(
				body(carried(hub).stream().filter(e -> original(e).equals("from the first")).findFirst().orElseThrow()),
				body(again));
		assertEquals(1, body(again).split("Carried over from", -1).length - 1);
		assertEquals("text", text(third, "a.md"));
		assertEquals(1, kind(third, CarriedItems.SUMMARY).size());
		// Later, a machine with the first history comes back.
		merge(second, third);
		assertEquals(2, carried(third).size());
		assertEquals(1, documents(third).get("a.md").version());
		assertEquals(2, documents(third).size());
		var last = kind(third, CarriedItems.SUMMARY).getLast();
		assertEquals("Everything from lone was already here", last.details().get("subject"));
		assertEquals(List.of(), last.mentions());
	}

	@Test
	void aResultCountsOnlyWithItsEvent() throws Exception {
		apart();
		long asked = post(lone, "alice", "question").seq();
		post(lone, "bob", "CHAT", "answer", asked);
		var old = snapshot(hub);
		follow(lone, hub);
		answering = r -> {
			if (r.results().stream().anyMatch(i -> i.key().startsWith("M:")))
				throw new IllegalStateException("gone");
		};
		var worker = worker(lone, hub);
		worker.setBatchForTest(1);
		worker.tick();
		assertEquals(1, carried(hub).size());
		long number = carried(hub).getFirst().seq();
		follow(lone, hub);
		assertEquals(1, results(lone).size());
		// A Hub without this table continues from an earlier state. The number gets another meaning there.
		var older = open("older");
		older.importClusterSnapshotWithOutcome(old);
		promote(older, 40);
		post(older, "bob", "one more");
		while (older.globalLastEventSeq() < number)
			post(older, "bob", "something else");
		sql(older, "DELETE FROM carried_items");
		follow(lone, older);
		assertTrue(results(lone).size() >= 1);
		answering = r -> {
		};
		hub = older;
		worker(lone, older).tick();
		assertEquals(List.of("question", "answer"), carried(older).stream().map(CarryOverTest::original).toList());
		assertEquals(carried(older).getFirst().seq(), carried(older).getLast().threadSeq());
	}

	@Test
	void aHubThatLeadsAgainChecksItsOwnResults() throws Exception {
		apart();
		post(lone, "alice", "question");
		var old = snapshot(hub);
		follow(lone, hub);
		answering = r -> {
			if (r.results().stream().anyMatch(i -> i.key().startsWith("S:")))
				throw new IllegalStateException("gone");
		};
		worker(lone, hub).tick();
		long number = carried(hub).getFirst().seq();
		// An older Hub leads for a while, and the number belongs to another message.
		var older = open("older");
		older.importClusterSnapshotWithOutcome(old);
		promote(older, 40);
		while (older.globalLastEventSeq() < number + 2)
			post(older, "bob", "something else");
		sql(older, "DELETE FROM carried_items");
		follow(hub, older);
		assertTrue(results(hub).stream().anyMatch(i -> i.anchorSeq() == number), "it has kept them");
		assertEquals(List.of(), carried(hub));
		promote(hub, 50);
		follow(lone, hub);
		answering = r -> {
		};
		worker(lone, hub).tick();
		assertEquals(List.of("question"), carried(hub).stream().map(CarryOverTest::original).toList());
		assertEquals(1, carried(lone).size());
	}

	@Test
	void lostResultsComeBackFromTheEvents() throws Exception {
		apart();
		someWork();
		follow(lone, hub);
		answering = r -> {
			if (r.results().stream().anyMatch(i -> i.key().startsWith("S:")))
				throw new IllegalStateException("gone");
		};
		worker(lone, hub).tick();
		sql(hub, "DELETE FROM carried_items");
		sql(lone, "DELETE FROM carried_items");
		var told = summary(hub);
		answering = r -> {
		};
		worker(lone, hub).tick();
		assertEquals(CarryOver.DONE, job(lone).state());
		assertEquals(5, carried(hub).size());
		assertEquals(3, documents(hub).size());
		assertEquals(told, summary(hub));
		assertEquals(told.seq(), result(hub, "S:").anchorSeq());
	}

	private Map<String, String> documentResults() {
		return results(hub).stream().filter(r -> r.key().startsWith("D:"))
				.collect(Collectors.toMap(r -> r.key(), r -> r.outcome() + r.target() + r.anchorSeq()));
	}

	@Test
	void restoredResultsKeepPrivateNames() throws Exception {
		apart(store -> List.of("kept.md", "both.md").forEach(name -> write(store, "lead", name, "base")));
		lone.setDocumentPermissions(CH, "kept.md", "lead", null, "NONE", Map.of(), false);
		write(lone, "lead", "kept.md", "secret");
		lone.writeDocument(CH, "secret.md", "lead", "secret", null, "", "READ_WRITE", "NONE", Map.of());
		write(lone, "alice", "open.md", "text");
		write(lone, "lead", "both.md", "there");
		write(hub, "lead", "both.md", "here");
		follow(lone, hub);
		sending = r -> r.summary() == null ? r : null;
		worker(lone, hub).tick();
		var before = documentResults();
		assertEquals(4, before.size());
		sql(hub, "DELETE FROM carried_items");
		sql(lone, "DELETE FROM carried_items");
		// It is public here now, but nobody said so on the other side.
		hub.setDocumentPermissions(CH, "secret.md", "lead", null, "READ", Map.of(), false);
		sending = r -> r;
		worker(lone, hub).tick();
		assertEquals(before, documentResults());
		String summary = body(summary(hub));
		assertTrue(summary.contains("- 2 new documents: `open.md`\n"), summary);
		assertTrue(summary.contains("`both.md`, the other version is `both.from-lone-"), summary);
		assertFalse(summary.contains("secret"), summary);
		assertFalse(summary.contains("kept"), summary);
	}

	@Test
	void aNameThatBecamePrivateIsNotInTheSummary() {
		apart(store -> List.of("both.md", "gone.md").forEach(name -> write(store, "lead", name, "base")));
		for (String name : List.of("open.md", "new.md", "removed.md"))
			write(lone, "alice", name, "text");
		write(lone, "lead", "both.md", "there");
		write(hub, "lead", "both.md", "here");
		lone.deleteDocument(CH, "gone.md", "lead");
		sending = r -> {
			if (r.summary() != null) {
				for (String name : List.of("both.md", "gone.md", "new.md"))
					hub.setDocumentPermissions(CH, name, "lead", null, "NONE", Map.of(), false);
				hub.deleteDocument(CH, "removed.md", "lead");
			}
			return r;
		};
		merge();
		String summary = body(summary(hub));
		assertTrue(summary.contains("- 3 new documents: `open.md`\n"), summary);
		assertTrue(summary.contains("**1 document changed on both sides**\n"), summary);
		assertTrue(summary.contains("Not carried over: 1 deleted document\n"), summary);
	}

	@Test
	void aLaterChangeOfACarriedDocumentStays() {
		apart();
		write(lone, "alice", "edited.md", "old");
		write(lone, "alice", "deleted.md", "old");
		var twin = open("twin");
		follow(twin, lone);
		hub.upsertClusterVoter(twin.storageInstanceId(), nodes.get(twin), "http://twin", 3);
		merge();
		write(hub, "alice", "edited.md", "new");
		hub.deleteDocument(CH, "deleted.md", "operator");
		merge(twin, hub);
		assertEquals("new", text(hub, "edited.md"));
		assertEquals(Set.of("PLAN.md", "edited.md"), documents(hub).keySet());
	}

	@Test
	void theResultsReachEveryStore() {
		apart();
		var spoke = open("spoke");
		follow(spoke, hub);
		var before = spoke.replicaHead();
		var request = ReplicaDelta.Request.from(before, true);
		someWork();
		merge();
		var delta = (TigerTeamModel.ClusterDelta) hub.exportDelta(nodes.get(hub), hub.replicaHead().imported(),
				request);
		assertEquals(8, delta.carriedItems().size());
		assertDoesNotThrow(() -> assertEquals(ReplicaDelta.Outcome.APPLIED,
				spoke.importDelta(wire(delta, TigerTeamModel.ClusterDelta.class), request)));
		assertEquals(new HashSet<>(results(hub)), new HashSet<>(results(spoke)));
		// A snapshot from an older Hub does not have them. They stay.
		var s = snapshot(hub);
		var older = mapper.readValue(mapper.writeValueAsString(s).replace("\"carriedItems\"", "\"unknown\""),
				ClusterSnapshot.class);
		assertNull(older.carriedItems());
		spoke.importClusterSnapshotWithOutcome(older);
		assertEquals(8, results(spoke).size());
	}

	// ── Documents ──────────────────────────────────────────────────────────

	private static final String DAY = java.time.format.DateTimeFormatter.ofPattern("yyyyMMdd")
			.withZone(java.time.ZoneOffset.UTC).format(java.time.Instant.now());

	/** The name may contain the date before midnight. */
	private static String beside(TigerTeamStore store, String start) {
		var names = documents(store).keySet().stream().filter(n -> n.startsWith(start + ".from-lone-")).toList();
		assertEquals(1, names.size(), documents(store).keySet().toString());
		return names.getFirst();
	}

	@Test
	void everyKindOfDocumentChange() {
		var names = List.of("changed.md", "same.md", "both.md", "gone-here.md", "gone-there.md", "access.md",
				"again-there.md", "again-here.md", "access-here.md", "status/alice.md", "status/bob.md");
		apart(store -> names.forEach(name -> write(store, "lead", name, "base")));
		write(lone, "lead", "changed.md", "a");
		write(lone, "lead", "changed.md", "b");
		write(lone, "lead", "same.md", "equal");
		write(hub, "lead", "same.md", "equal");
		write(lone, "lead", "both.md", "there");
		write(hub, "lead", "both.md", "here");
		write(lone, "lead", "gone-here.md", "there");
		hub.deleteDocument(CH, "gone-here.md", "lead");
		lone.deleteDocument(CH, "gone-there.md", "lead");
		lone.setDocumentPermissions(CH, "access.md", "lead", null, "READ_WRITE", null, false);
		lone.deleteDocument(CH, "again-there.md", "lead");
		write(lone, "lead", "again-there.md", "again");
		write(lone, "lead", "again-here.md", "there");
		hub.deleteDocument(CH, "again-here.md", "lead");
		write(hub, "lead", "again-here.md", "base");
		write(lone, "lead", "access-here.md", "there");
		hub.setDocumentPermissions(CH, "access-here.md", "lead", null, "READ_WRITE", null, false);
		write(lone, "lead", "status/alice.md", "there");
		write(lone, "lead", "status/bob.md", "there");
		write(hub, "lead", "status/bob.md", "here");
		write(lone, "alice", "new.md", "there");
		write(lone, "alice", "new-both.md", "there");
		write(hub, "bob", "new-both.md", "here");
		write(lone, "alice", "for-a-while.md", "there");
		lone.deleteDocument(CH, "for-a-while.md", "lead");
		merge();
		var text = new TreeMap<String, String>();
		documents(hub).keySet()
				.forEach(name -> text.put(name.replaceFirst("from-lone-\\d{8}", "BESIDE"), text(hub, name)));
		assertEquals(new TreeMap<>(Map.ofEntries(Map.entry("PLAN.md", text(hub, "PLAN.md")),
				Map.entry("changed.md", "b"), Map.entry("same.md", "equal"), Map.entry("both.md", "here"),
				Map.entry("both.BESIDE.md", "there"), Map.entry("gone-here.BESIDE.md", "there"),
				Map.entry("gone-there.md", "base"), Map.entry("access.md", "base"), Map.entry("again-there.md", "base"),
				Map.entry("again-there.BESIDE.md", "again"), Map.entry("again-here.md", "base"),
				Map.entry("again-here.BESIDE.md", "there"), Map.entry("access-here.md", "base"),
				Map.entry("access-here.BESIDE.md", "there"), Map.entry("status/alice.md", "there"),
				Map.entry("status/bob.md", "here"), Map.entry("new.md", "there"), Map.entry("new-both.md", "here"),
				Map.entry("new-both.BESIDE.md", "there"))), text);
		var changed = documents(hub).get("changed.md");
		assertEquals(2, changed.version());
		assertEquals("lead", changed.updatedBy());
		assertEquals("system", documents(hub).get(beside(hub, "both")).createdBy());
		assertEquals("alice", documents(hub).get("new.md").createdBy());
		String summary = body(summary(hub));
		assertTrue(summary.contains("- 2 documents updated: `changed.md` (the last of 2 versions), `status/alice.md`"),
				summary);
		assertTrue(summary.contains("- 1 new document: `new.md`"), summary);
		assertTrue(summary.contains("- 1 document was already the same here"), summary);
		assertTrue(summary.contains("- **6 documents changed on both sides**: `both.md`, the other version is `"
				+ beside(hub, "both") + "`"), summary);
		assertTrue(summary.contains("1 deleted document: `gone-there.md`"), summary);
		assertTrue(summary.contains("1 document with changed permissions: `access.md`"), summary);
		assertTrue(summary.contains("1 status document changed on both sides: `status/bob.md`"), summary);
		assertEquals(Set.of("coordinator"), new HashSet<>(summary(hub).mentions()));
		// A changed plan wakes the agents. An old one does not.
		assertEquals(text, documents(lone).keySet().stream().collect(Collectors.toMap(
				n -> n.replaceFirst("from-lone-\\d{8}", "BESIDE"), n -> text(lone, n), (a, b) -> a, TreeMap::new)));
	}

	@Test
	void aPlanFollowsTheSameRules() {
		apart();
		write(lone, "lead", "PLAN.md", "next plan");
		long before = hub.globalLastEventSeq();
		merge();
		assertEquals("next plan", text(hub, "PLAN.md"));
		assertEquals(List.of(), hub.pollEventsWithCursor(CH, before, 50, Set.of(), "alice").events());
	}

	@Test
	void theHubDecidesWithItsStateAtThatMoment() {
		apart(store -> write(store, "lead", "a.md", "base"));
		write(lone, "lead", "a.md", "there");
		sending = r -> {
			if (r.items() != null && documents(hub).get("a.md").version() == 1)
				write(hub, "lead", "a.md", "just now");
			return r;
		};
		merge();
		assertEquals("just now", text(hub, "a.md"));
		assertEquals("there", text(hub, beside(hub, "a")));
	}

	private boolean canRead(TigerTeamStore store, String name, String agent) {
		try {
			store.readDocument(CH, name, agent, null);
			return true;
		} catch (SecurityException denied) {
			return false;
		}
	}

	@Test
	void privateTextDoesNotBecomePublic() {
		apart(store -> write(store, "lead", "a.md", "base"));
		lone.setDocumentPermissions(CH, "a.md", "lead", null, "NONE", Map.of("alice", READ), false);
		write(lone, "lead", "a.md", "secret");
		merge();
		assertEquals("base", text(hub, "a.md"));
		String beside = beside(hub, "a");
		assertEquals("secret", text(hub, beside));
		assertFalse(canRead(hub, beside, "bob"));
		assertFalse(canRead(hub, beside, null));
		assertTrue(canRead(hub, beside, "alice"));
		assertTrue(canRead(hub, beside, "lead"));
		String summary = body(summary(hub));
		assertTrue(summary.contains("**1 document not replaced, because more people can read the one here**\n"),
				summary);
		assertFalse(summary.contains("a.from"), summary);
		assertFalse(summary.contains("a.md"), summary);
	}

	@Test
	void anotherSessionWithTheSameNameInheritsNothing() {
		apart(store -> List.of("a.md", "b.md").forEach(name -> {
			write(store, "lead", name, "base");
			store.setDocumentPermissions(CH, name, "lead", null, "NONE", Map.of("alice", READ_WRITE), false);
		}));
		write(lone, "lead", "a.md", "for alice");
		write(lone, "lead", "b.md", "for alice");
		lone.writeDocument(CH, "new.md", "lead", "also for alice", null, "", "READ_WRITE", "NONE",
				Map.of("alice", READ_WRITE, "bob", READ));
		lone.writeDocument(CH, "hers.md", "alice", "mine", null, "", "READ", "READ", Map.of("alice", READ_WRITE));
		hub.resetMemberSessionToken(CH, "alice", "operator", "");
		join(hub, "alice", null);
		hub.setDocumentPermissions(CH, "a.md", "lead", null, null, Map.of("alice", READ_WRITE), false);
		merge();
		// The reset took her permission away. That also counts as a change here.
		assertEquals("base", text(hub, "b.md"));
		assertFalse(canRead(hub, beside(hub, "b"), "alice"));
		assertEquals("base", text(hub, "a.md"));
		assertTrue(canRead(hub, "a.md", "alice"));
		assertFalse(canRead(hub, beside(hub, "a"), "alice"));
		assertFalse(canRead(hub, "new.md", "alice"));
		assertTrue(canRead(hub, "new.md", "bob"));
		assertEquals("system", documents(hub).get("hers.md").createdBy());
	}

	/** Older versions kept the exceptions of a member that left. Nothing proves whose they are. */
	@Test
	void anExceptionEndsWithTheMembership() throws Exception {
		apart(store -> join(store, "carol", null));
		lone.writeDocument(CH, "new.md", "lead", "text", null, "", "READ_WRITE", "NONE", Map.of("carol", READ));
		lone.writeDocument(CH, "other.md", "lead", "text", null, "", "READ_WRITE", "NONE", Map.of("bob", READ));
		sql(lone, "CREATE TABLE kept AS SELECT * FROM document_agent_permissions");
		sql(lone, "CREATE TABLE session AS SELECT * FROM channel_members WHERE agent_id='carol'");
		// Somebody else has the name for a while.
		lone.leaveChannel(CH, "carol", "");
		join(lone, "carol", null);
		sql(lone, "UPDATE channel_members SET session_token_hash=(SELECT session_token_hash FROM session) "
				+ "WHERE agent_id='carol'");
		sql(lone, "DROP TABLE session");
		sql(lone, "INSERT OR IGNORE INTO document_agent_permissions SELECT * FROM kept");
		sql(lone, "DROP TABLE kept");
		sql(lone, "DELETE FROM channel_events WHERE event_type='PERMISSIONS_UPDATED'");
		assertEquals(guid(hub, "carol"), guid(lone, "carol"));
		assertTrue(canRead(lone, "new.md", "carol"));
		merge();
		assertFalse(canRead(hub, "new.md", "carol"));
		assertTrue(canRead(hub, "other.md", "bob"));
	}

	private static final List<String> READERS = Arrays.asList("lead", "alice", "bob", null);

	@Test
	void nobodyCanDoMoreThanOnEitherSide() {
		var levels = AccessLevel.values();
		record Rights(AccessLevel coordinator, AccessLevel collaborator, AccessLevel alice) {
		}
		var sides = new ArrayList<Rights>();
		for (var c : levels)
			for (var o : levels)
				for (var a : new AccessLevel[] {null, NONE, READ, READ_WRITE})
					if (c.canWrite())
						sides.add(new Rights(c, o, a));
		var pairs = new ArrayList<Rights[]>();
		for (var a : sides)
			for (var b : sides)
				pairs.add(new Rights[] {a, b});
		apart(store -> {
			for (int i = 0; i < pairs.size(); i++)
				write(store, "lead", "d" + i + ".md", "base");
		});
		for (int i = 0; i < pairs.size(); i++) {
			for (int side = 0; side < 2; side++) {
				var store = side == 0 ? hub : lone;
				var r = pairs.get(i)[side];
				store.setDocumentPermissions(CH, "d" + i + ".md", "lead", r.coordinator().name(),
						r.collaborator().name(), r.alice() == null ? Map.of() : Map.of("alice", r.alice()), true);
			}
			write(lone, "lead", "d" + i + ".md", "text of the other side");
		}
		var there = new HashMap<String, Set<String>>();
		for (int i = 0; i < pairs.size(); i++) {
			String name = "d" + i + ".md";
			there.put(name, READERS.stream().filter(r -> canRead(lone, name, r)).map(String::valueOf)
					.collect(Collectors.toSet()));
		}
		merge();
		for (int i = 0; i < pairs.size(); i++) {
			String name = "d" + i + ".md", beside = beside(hub, "d" + i);
			var acl = documents(hub).get(beside).acl();
			var a = pairs.get(i)[0];
			var b = pairs.get(i)[1];
			assertEquals(CarriedItems.Access.lower(a.coordinator(), b.coordinator()), acl.coordinatorAccess());
			assertEquals(CarriedItems.Access.lower(a.collaborator(), b.collaborator()), acl.collaboratorAccess());
			for (String reader : READERS)
				if (canRead(hub, beside, reader))
					assertTrue(canRead(hub, name, reader) && there.get(name).contains(String.valueOf(reader)),
							reader + " " + Arrays.toString(pairs.get(i)));
			// The example of the design: the exception holds the lower of what she could really do.
			if (a.equals(new Rights(READ_WRITE, NONE, READ_WRITE)) && b.equals(new Rights(READ_WRITE, READ, null)))
				assertEquals(Map.of("alice", READ), acl.agentOverrides());
		}
	}

	@Test
	void anExceptionBelongsToASession() {
		var alice = Map.of("alice", "a1");
		var there = new CarriedItems.Access(false, READ_WRITE, READ, Map.of("alice", READ_WRITE), alice);
		assertTrue(new CarriedItems.Access(false, READ_WRITE, READ, Map.of("alice", READ), alice).within(there));
		for (var other : List.of(Map.<String, String> of(), Map.of("alice", "a2"))) {
			var here = new CarriedItems.Access(false, READ_WRITE, READ, Map.of("alice", READ), other);
			assertFalse(here.within(there));
			assertFalse(there.within(here));
			assertEquals(Map.of("alice", NONE), here.lower(there).exceptions());
			assertEquals(Map.of("alice", NONE), there.lower(here).exceptions());
			assertEquals(Map.of("alice", NONE), there.alone(other).exceptions());
		}
		assertEquals(Map.of("alice", READ_WRITE), there.alone(alice).exceptions());
		// The coordinator reads the plan in any case, but not what is beside it.
		var plan = new CarriedItems.Access(true, NONE, READ, Map.of(), alice);
		assertFalse(plan.within(new CarriedItems.Access(false, NONE, READ, Map.of(), alice)));
		assertEquals(NONE, plan.lower(plan).coordinator());
	}

	@Test
	void anExceptionStaysOnlyForAProvenSession() {
		apart(store -> List.of("a.md", "open.md").forEach(name -> write(store, "lead", name, "base")));
		join(lone, "carol", null);
		String there = guid(lone, "carol");
		lone.setDocumentPermissions(CH, "a.md", "lead", null, "NONE", Map.of("carol", READ), false);
		lone.setDocumentPermissions(CH, "open.md", "lead", null, null, Map.of("carol", READ_WRITE), false);
		for (String name : List.of("a.md", "open.md")) {
			write(lone, "lead", name, "there");
			write(hub, "lead", name, "here");
		}
		merge();
		String open = beside(hub, "open");
		for (String name : List.of(beside(hub, "a"), open))
			assertEquals(Map.of("carol", NONE), documents(hub).get(name).acl().agentOverrides());
		// Somebody else with this name.
		join(hub, "carol", null);
		assertNotEquals(there, guid(hub, "carol"));
		assertTrue(canRead(hub, "a.md", "carol"));
		assertFalse(canRead(hub, beside(hub, "a"), "carol"));
		// The role changes later. Nothing from the other side may outlast that.
		assertTrue(canRead(hub, open, "bob"));
		hub.setDocumentPermissions(CH, open, "lead", null, "NONE", Map.of(), false);
		assertFalse(canRead(hub, open, "bob"));
		assertFalse(canRead(hub, open, "carol"));
	}

	@Test
	void theLowerRightsOfAllCombinations() {
		var levels = AccessLevel.values();
		var own = new AccessLevel[] {null, NONE, READ, READ_WRITE};
		var sides = new ArrayList<CarriedItems.Access>();
		for (var coordinator : levels)
			for (var collaborator : levels)
				for (var level : own)
					for (String guid : new String[] {null, "one", "two"})
						sides.add(new CarriedItems.Access(false, coordinator, collaborator,
								level == null ? Map.of() : Map.of("carol", level),
								guid == null ? Map.of() : Map.of("carol", guid)));
		for (var here : sides)
			for (var there : sides) {
				var low = here.lower(there);
				var level = low.exceptions().get("carol");
				if (level == null) {
					assertEquals(Map.of(), here.exceptions());
					assertEquals(Map.of(), there.exceptions());
					continue;
				}
				for (var side : List.of(here, there))
					assertTrue(level.compareTo(side.exceptions().getOrDefault("carol", READ_WRITE)) <= 0,
							here + " " + there);
				String one = here.guids().get("carol"), two = there.guids().get("carol");
				if (one == null || !one.equals(two))
					assertEquals(NONE, level, here + " " + there);
			}
	}

	@Test
	void somebodyWhoIsAwayKeepsNoWayIn() {
		apart(store -> {
			join(store, "carol", null);
			write(store, "lead", "a.md", "base");
		});
		lone.setDocumentPermissions(CH, "a.md", "lead", null, null, Map.of("carol", NONE), false);
		write(lone, "lead", "a.md", "not for carol");
		hub.leaveChannel(CH, "carol", "");
		merge();
		assertEquals("base", text(hub, "a.md"));
		join(hub, "carol", null);
		assertTrue(canRead(hub, "a.md", "carol"));
		assertFalse(canRead(hub, beside(hub, "a"), "carol"));
	}

	@Test
	void namesBesideADocument() {
		String at = "2026-12-24T03:40:00Z";
		assertEquals("foo.from-macmini-20261224.md", CarriedItems.nameBeside("foo.md", "macmini", at, 1));
		assertEquals("a/b/foo.x.from-mac-mini-20261224-3.md",
				CarriedItems.nameBeside("a/b/foo.x.md", "mac mini", at, 3));
		assertEquals("notes.from-m-20261224", CarriedItems.nameBeside("notes", "m", at, 1));
		assertEquals("a.b/.env.from-m-20261224", CarriedItems.nameBeside("a.b/.env", "m", at, 1));
		String wide = "\uD83D\uDE00".repeat(80) + ".md", name = CarriedItems.nameBeside("d/" + wide, "m", at, 12);
		assertTrue(name.getBytes(StandardCharsets.UTF_8).length <= 242, name);
		assertTrue(name.matches("d/(\uD83D\uDE00)+\\.from-m-20261224-12\\.md"), name);
		assertEquals("another-machine", CarriedItems.plain(" ".strip()));
	}

	@Test
	void aTakenNameGetsANumber() {
		apart();
		write(lone, "alice", "a.md", "there");
		write(hub, "bob", "a.md", "here");
		write(hub, "bob", "a.from-lone-" + DAY + ".md", "taken");
		merge();
		assertEquals("there", text(hub, "a.from-lone-" + DAY + "-2.md"));
	}

	// ── Channels ───────────────────────────────────────────────────────────

	@Test
	void aChannelOfTheOtherSide() {
		apart();
		lone.createChannel("only-there", "What for", "operator", "their plan");
		String token = lone.joinChannel("only-there", "alice", "", "", null, null, "COORDINATOR", false, null)
				.reconnectToken();
		assertNotNull(token);
		lone.postMessage("only-there", "alice", "CHAT", null, "hello", List.of());
		lone.writeDocument("only-there", "x.md", "alice", "x", null, "", "READ_WRITE", "NONE", Map.of("bob", READ));
		lone.createChannel("both", "", "operator", "plan 1");
		hub.createChannel("both", "", "operator", "plan 2");
		merge();
		var state = state(hub, "only-there");
		assertEquals("What for", state.channel().description());
		assertTrue(state.channel().coordinatorId() == null || state.channel().coordinatorId().isEmpty());
		assertEquals(List.of(), state.members());
		assertEquals("their plan", hub.readDocument("only-there", "PLAN.md", "operator", null).content());
		var plan = events(hub, "only-there").stream().filter(e -> "PLAN.md".equals(e.targetId())).findFirst()
				.orElseThrow();
		assertEquals("operator", plan.actorId());
		assertEquals("carried", plan.details().get("operatorAuthMethod"));
		assertEquals(false, plan.details().get("operatorVerified"));
		assertEquals(Map.of("bob", NONE), hub.listDocuments("only-there", "operator").stream()
				.filter(d -> d.name().equals("x.md")).findFirst().orElseThrow().acl().agentOverrides());
		assertTrue(events(hub, "only-there").stream().anyMatch(CarriedItems::carried));
		assertEquals(1, events(hub, "only-there").stream()
				.filter(e -> CarriedItems.SUMMARY.equals(e.details().get("kind"))).count());
		assertEquals("plan 2", hub.readDocument("both", "PLAN.md", "operator", null).content());
		assertEquals(2, hub.listDocuments("both", "operator").size());
		// The first coordinator to join gets the seat.
		hub.joinChannel("only-there", "bob", "", "", null, null, "COORDINATOR", false, null);
		assertEquals("bob", state(hub, "only-there").channel().coordinatorId());
	}

	// ── Jobs ───────────────────────────────────────────────────────────────

	@Test
	void twoCopiesOneAfterTheOther() {
		apart();
		someWork();
		var twin = open("twin");
		follow(twin, lone);
		hub.upsertClusterVoter(twin.storageInstanceId(), nodes.get(twin), "http://twin", 3);
		follow(twin, hub);
		boolean[] tried = new boolean[1];
		sending = r -> {
			if (r.storageId().equals(lone.storageInstanceId()) && r.items() != null && !tried[0]) {
				tried[0] = true;
				worker(twin, hub).tick();
				assertEquals(CarryOver.RUNNING, job(twin).state());
				assertEquals(List.of(), carried(hub));
			}
			return r;
		};
		merge();
		assertTrue(tried[0]);
		assertSomeWorkOnce();
	}

	@Test
	void theNamesOfTheOperatorFollow() throws Exception {
		apart();
		var key = new OperatorTestKeys.Passkey("mac");
		var name = OperatorNameInClusterTest.name(key, lone.clusterId(), 1, "Marcus", "marcus", "");
		lone.signedWrite((conn, emitted) -> {
			lone.mergeOperatorNames(conn, List.of(name), null);
			return null;
		});
		post(lone, "operator", "signed there");
		merge();
		for (var store : List.of(hub, lone))
			try (var c = store.openConnection()) {
				assertEquals(List.of(name), OperatorNamesStore.exportRows(c));
			}
		assertEquals(1, carried(hub).size());
	}

	@Test
	void aCopyOfAnOlderVersionHasNoNames() throws Exception {
		apart();
		post(lone, "alice", "older work");
		follow(lone, hub);
		try (var c = java.sql.DriverManager.getConnection("jdbc:sqlite:" + Path.of(job(lone).file()));
				var st = c.createStatement()) {
			st.execute("DROP TABLE operator_names");
		}
		worker(lone, hub).tick();
		assertEquals(CarryOver.DONE, job(lone).state(), job(lone).reason());
		assertEquals(1, carried(hub).size());
	}

	@Test
	void anUnknownStoreOrHistoryIsRefused() {
		apart();
		post(lone, "alice", "text");
		follow(lone, hub);
		sending = r -> new CarryRequest(r.clusterId(), "somebody", r.carryId(), r.node(), r.machine(), r.terms(),
				r.seq(), r.channels(), r.ask(), r.items(), r.summary());
		worker(lone, hub).tick();
		assertEquals(CarryOver.RUNNING, job(lone).state());
		sending = r -> new CarryRequest(r.clusterId(), r.storageId(), r.carryId(), r.node(), r.machine(),
				List.of(new TigerTeamModel.ClusterTerm("other", 3L, "x", 0L, 0L, 0L)), r.seq(), r.channels(), r.ask(),
				r.items(), r.summary());
		worker(lone, hub).tick();
		sending = r -> new CarryRequest("other", r.storageId(), r.carryId(), r.node(), r.machine(), r.terms(), r.seq(),
				r.channels(), r.ask(), r.items(), r.summary());
		worker(lone, hub).tick();
		assertEquals(List.of(), carried(hub));
		assertEquals(0, results(hub).size());
	}

	@Test
	void itemsThatDoNotFitOrAreRefused() {
		apart();
		post(lone, "alice", "first");
		write(lone, "alice", "large.md", "x".repeat(5 * 1024 * 1024));
		write(lone, "alice", "too-large.md", "y".repeat(16 * 1024 * 1024));
		write(lone, "alice", "damaged.md", "z");
		write(lone, "alice", "refused.md", "z");
		post(lone, "bob", "last");
		int[] largest = new int[1];
		sending = r -> {
			int size = mapper.writeValueAsBytes(r).length;
			largest[0] = Math.max(largest[0], size);
			String json = mapper.writeValueAsString(r);
			return json.contains("refused.md") || json.contains("damaged.md")
					? mapper.readValue(json.replace("\"name\":\"refused.md\"", "\"name\":\"re<used.md\"")
							.replaceFirst("(\"name\":\"damaged.md\".*?\"content\":\")z", "$1a"), CarryRequest.class)
					: r;
		};
		merge();
		assertTrue(largest[0] < 16 * 1024 * 1024 && largest[0] > 5 * 1024 * 1024, "" + largest[0]);
		assertEquals(5 * 1024 * 1024, text(hub, "large.md").length());
		assertEquals(Set.of("PLAN.md", "large.md"), documents(hub).keySet());
		assertEquals(List.of("first", "last"), carried(hub).stream().map(CarryOverTest::original).toList());
		String summary = body(summary(hub));
		assertTrue(summary.contains("1 document (too large)"), summary);
		assertTrue(summary.contains("1 document (refused)"), summary);
		assertTrue(summary.contains("1 document (its content was damaged): `damaged.md`"), summary);
		assertFalse(summary.contains("re<used"), summary);
	}

	@Test
	void aRefusedItemLeavesNothingBehind() throws Exception {
		apart();
		post(lone, "alice", "text");
		// The last step for the message fails, after its event is in the log.
		sql(hub, "CREATE TRIGGER refuse BEFORE INSERT ON carried_items WHEN NEW.item_key LIKE 'M:%' "
				+ "AND NEW.outcome='CARRIED' BEGIN SELECT RAISE(ABORT,'refused by a test'); END");
		var sent = new ArrayList<Long>();
		hub.addMutationListener(m -> sent.add(m.event().seq()));
		merge();
		assertEquals(List.of(), carried(hub));
		assertEquals(CarriedItems.NOT_CARRIED, result(hub, "M:").outcome());
		var present = events(hub, CH).stream().map(ChannelEvent::seq).toList();
		assertEquals(List.of(kind(hub, SavedHistories.KIND).getFirst().seq(), summary(hub).seq()), sent);
		assertTrue(present.containsAll(sent));
	}

	private static String mirror(TigerTeamStore store, String name) throws Exception {
		var file = store.dataDirPath().resolve("channels").resolve(CH).resolve("docs").resolve(name);
		return Files.exists(file) ? Files.readString(file) : null;
	}

	@Test
	void aRefusedDocumentChangesNoFile() throws Exception {
		mirroring = true;
		apart(store -> write(store, "lead", "a.md", "base"));
		write(lone, "lead", "a.md", "changed");
		write(lone, "lead", "new.md", "new");
		write(lone, "lead", "good.md", "good");
		sql(hub, "CREATE TRIGGER refuse BEFORE INSERT ON carried_items WHEN NEW.item_key LIKE 'D:%' "
				+ "AND NEW.item_key NOT LIKE '%good.md' AND NEW.outcome='CARRIED' "
				+ "BEGIN SELECT RAISE(ABORT,'refused by a test'); END");
		merge();
		assertEquals(Set.of("PLAN.md", "a.md", "good.md"), documents(hub).keySet());
		assertEquals("base", mirror(hub, "a.md"));
		assertNull(mirror(hub, "new.md"));
		assertEquals("good", mirror(hub, "good.md"));
	}

	@Test
	void aChangeThatWasNotSavedChangesNoFile() throws Exception {
		mirroring = true;
		apart(store -> write(store, "lead", "a.md", "base"));
		assertEquals("base", mirror(hub, "a.md"));
		sql(hub, "CREATE TRIGGER refuse BEFORE UPDATE OF state_version ON cluster_meta "
				+ "BEGIN SELECT RAISE(ABORT,'refused by a test'); END");
		assertThrows(IllegalStateException.class, () -> write(hub, "lead", "a.md", "changed"));
		assertThrows(IllegalStateException.class, () -> hub.deleteDocument(CH, "a.md", "lead"));
		assertEquals("base", mirror(hub, "a.md"));
		sql(hub, "DROP TRIGGER refuse");
		// Nothing of the failed changes is left for the next one.
		write(hub, "lead", "b.md", "text");
		assertEquals("base", mirror(hub, "a.md"));
		hub.deleteDocument(CH, "a.md", "lead");
		assertNull(mirror(hub, "a.md"));
	}

	@Test
	void aMissingOrDamagedCopyCanBeTriedAgain() throws Exception {
		apart();
		someWork();
		follow(lone, hub);
		Path file = Path.of(job(lone).file()), away = root.resolve("away.db");
		Files.move(file, away);
		var worker = worker(lone, hub);
		worker.tick();
		assertEquals(CarryOver.FAILED, job(lone).state());
		assertEquals("The copy is missing", job(lone).reason());
		Files.write(file, "this is no database, but it is long enough to look at it".repeat(100)
				.getBytes(StandardCharsets.UTF_8));
		var shown = lone.historyCopies().getFirst();
		assertEquals(CarryOver.FAILED, shown.carryOver());
		assertEquals("The copy is missing", shown.carryOverReason());
		assertTrue(worker.retry(file.toString()));
		worker.tick();
		assertEquals("The copy is damaged", job(lone).reason());
		Files.copy(away, file, java.nio.file.StandardCopyOption.REPLACE_EXISTING);
		assertTrue(worker.retry(file.toString()));
		assertEquals(CarryOver.WAITING, lone.historyCopies().getFirst().carryOver());
		worker.tick();
		assertEquals(CarryOver.DONE, lone.historyCopies().getFirst().carryOver());
		assertNull(lone.historyCopies().getFirst().carryOverReason());
		assertSomeWorkOnce();
	}

	@Test
	void aJobGivesUpAfterThirtyDays() throws Exception {
		apart();
		someWork();
		follow(lone, hub);
		sql(lone, "UPDATE carry_over_jobs SET since_ms=since_ms-31*86400000");
		worker(lone, hub).tick();
		assertEquals(CarryOver.FAILED, job(lone).state());
		assertTrue(worker(lone, hub).retry(job(lone).file()));
		worker(lone, hub).tick();
		assertSomeWorkOnce();
	}

	@Test
	void anotherProcessOnTheSameFilesWaits() throws Exception {
		apart();
		someWork();
		follow(lone, hub);
		ReplicaSync.withLock(lone.dataDirPath(), "carry-over", ignored -> {
			worker(lone, hub).tick();
			assertEquals(CarryOver.WAITING, job(lone).state());
			return true;
		});
		worker(lone, hub).tick();
		assertSomeWorkOnce();
	}

	@Test
	void rowsOfUnknownOriginStayInTheCopy() throws Exception {
		apart();
		post(lone, "alice", "text");
		sql(lone, "UPDATE cluster_meta SET replica_source=''");
		follow(lone, hub);
		assertEquals(1, lone.historyCopies().size());
		assertNull(lone.historyCopies().getFirst().carryOver());
	}

	@Test
	void withoutACommonTermTheWorkStaysInTheCopy() throws Exception {
		apart();
		post(lone, "alice", "text");
		sql(lone, "DELETE FROM cluster_terms WHERE epoch<6");
		follow(lone, hub);
		assertEquals(1, lone.historyCopies().size());
		assertNull(lone.historyCopies().getFirst().carryOver());
	}

	// ── Tasks ──────────────────────────────────────────────────────────────

	private static void establish(TigerTeamStore store) {
		store.taskHub().promote(store.replicaHead().localHub(), Map.of(), 1);
		assertTrue(store.taskHub().established(), store.taskHub().issue());
	}

	/** Like {@link #apart(Consumer)}, and both sides can change tasks. */
	private void working(Consumer<TigerTeamStore> before) {
		apart(store -> {
			establish(store);
			before.accept(store);
		});
		establish(lone);
		establish(hub);
	}

	private void working() {
		working(store -> {
		});
	}

	private Map<String, Object> act(TigerTeamStore store, String agent, String op, Object ... options) {
		var args = obj(options);
		args.putIfAbsent("requestId", UUID.randomUUID().toString());
		if (op.startsWith("report") || op.startsWith("reorder") || op.startsWith("transfer"))
			args.put("taskHistoryId", store.replicaHead().taskHistory());
		var out = store.taskHub().invoke(op, CH, agent, tokens.get(store).get(agent), args);
		assertNotEquals(true, out.get("conflict"), out.toString());
		return out;
	}

	private String make(TigerTeamStore store, String agent, String name, Object ... options) {
		var args = new ArrayList<Object>(List.of("name", name, "description", "Do " + name));
		args.addAll(List.of(options));
		return act(store, agent, "createTask", args.toArray()).get("taskId").toString();
	}

	private String make(TigerTeamStore store, String name) {
		return make(store, "lead", name);
	}

	private static List<Task> tasks(TigerTeamStore store) {
		try (var c = store.openConnection()) {
			return TigerTeamTaskReplication.rows(c, TigerTeamTaskReplication.TASKS, CH).stream()
					.map(row -> store.mapper.readValue(row.payload(), Task.class))
					.sorted(java.util.Comparator.comparingLong(t -> t.number)).toList();
		} catch (java.sql.SQLException e) {
			throw new IllegalStateException(e);
		}
	}

	private static Task task(TigerTeamStore store, String id) {
		return tasks(store).stream().filter(t -> t.taskId.equals(id)).findFirst().orElse(null);
	}

	private void update(TigerTeamStore store, String id, String action, Object ... options) {
		var args = new ArrayList<Object>(List.of("taskId", id, "action", action, "taskHistoryId",
				store.replicaHead().taskHistory(), "expectedRevision", task(store, id).revision));
		args.addAll(List.of(options));
		act(store, "lead", "updateTask", args.toArray());
	}

	private Map<String, Object> claim(TigerTeamStore store, String agent, String id) {
		return act(store, agent, "claimTask", "taskId", id);
	}

	private void report(TigerTeamStore store, String agent, String id, String outcome, Object ... options) {
		var t = task(store, id);
		var args = new ArrayList<Object>(List.of("taskId", id, "claimId", t.claim.get("claimId"), "reportNumber",
				t.lastReport + 1, "outcome", outcome, "summary", outcome + " on " + nodes.get(store)));
		args.addAll(List.of(options));
		act(store, agent, "reportTask", args.toArray());
	}

	private void finish(TigerTeamStore store, String agent, String id, Object ... options) {
		claim(store, agent, id);
		report(store, agent, id, "DONE", options);
	}

	private void transfer(TigerTeamStore store, String id, String assignee) {
		act(store, "lead", "transferTask", "taskId", id, "assignee", assignee, "reason", "test", "expectedRevision",
				task(store, id).revision);
	}

	private static List<String> queue(TigerTeamStore store, String assignee) {
		return tasks(store).stream()
				.filter(t -> !t.closed() && !t.status.equals("PROPOSED") && t.assignee.equals(assignee))
				.sorted(TigerTeamTasks.ORDER).map(t -> t.name).toList();
	}

	private void reorder(TigerTeamStore store, String assignee, String ... ids) {
		var seen = tasks(store).stream()
				.filter(t -> !t.closed() && !t.status.equals("PROPOSED") && t.assignee.equals(assignee))
				.sorted(TigerTeamTasks.ORDER).map(t -> t.taskId).toList();
		act(store, "lead", "reorderTasks", "assignee", assignee, "seen", seen, "wanted", List.of(ids));
	}

	private static ChannelEvent report(TigerTeamStore store) {
		var reports = kind(store, CarriedTasks.REPORT);
		assertEquals(1, reports.size(), reports.toString());
		return reports.getFirst();
	}

	private static long staged(TigerTeamStore store) {
		try (var c = store.openConnection()) {
			return CarriedItems.number(c, "SELECT COUNT(*) FROM carry_over_staging");
		} catch (java.sql.SQLException e) {
			throw new IllegalStateException(e);
		}
	}

	@Test
	void changedTasksFollowInOneReply() {
		String[] id = new String[4];
		working(store -> {
			id[0] = make(store, "first");
			id[1] = make(store, "lead", "second", "assignee", "alice");
			id[2] = make(store, "untouched");
		});
		var untouched = task(hub, id[2]);
		update(lone, id[0], "EDIT", "description", "changed text");
		id[3] = make(lone, "lead", "third", "dependsOn", List.of(id[1]));
		finish(lone, "alice", id[1]);
		long before = hub.globalLastEventSeq();
		merge();
		assertEquals("changed text", task(hub, id[0]).description);
		assertEquals("DONE", task(hub, id[1]).status);
		assertEquals("alice", task(hub, id[1]).claim.get("agent"));
		var third = task(hub, id[3]);
		assertEquals("READY", third.status);
		assertEquals(4, third.number);
		assertEquals(hub.replicaHead().term(), third.lastChange.termId());
		assertEquals("lone", third.carriedOver.get("machine"));
		assertTrue(third.carriedOver.get("key").toString().startsWith("T:"));
		assertEquals(third.carriedOver, act(hub, "lead", "getTask", "taskId", id[3]).get("task") instanceof Map<?, ?> m
				? mapper.convertValue(m.get("carriedOver"), Map.class) : null);
		assertEquals(mapper.writeValueAsString(untouched), mapper.writeValueAsString(task(hub, id[2])));

		var summary = summary(hub);
		assertEquals("Tasks from lone are being carried over", summary.details().get("subject"));
		assertTrue(body(summary).contains("- Still to come, in a reply: 3 changed tasks"), body(summary));
		assertFalse(body(summary).contains("Not carried over"), body(summary));
		var report = report(hub);
		assertEquals("Tasks from lone were carried over", report.details().get("subject"));
		assertEquals(summary.threadSeq(), report.threadSeq());
		assertEquals(summary.seq(), report.replyToSeq());
		assertEquals(List.of(), report.mentions());
		assertFalse(report.threadBroadcast());
		assertEquals(true, report.housekeeping());
		assertTrue(body(report).contains("- 1 new task: T-4\n- 2 tasks updated: T-1, T-2\n- Copy: `"), body(report));
		// Nobody is woken by the tasks. The coordinator hears of the summary, as before.
		assertTrue(hub.pollEventsWithCursor(CH, summary.seq(), 100, Set.of(), "bob").events().isEmpty());
		assertEquals(1, events(hub, CH).stream().filter(e -> e.seq() > before)
				.filter(e -> CarriedTasks.ACTION.equals(e.details().get("action"))).count());
		assertEquals(0, job(lone).tasks());
		assertEquals(0, staged(hub));
		assertEquals(tasks(hub).size(), tasks(lone).size());

		long last = hub.globalLastEventSeq();
		worker(lone, hub).tick();
		assertEquals(last, hub.globalLastEventSeq());
		// The next number is free.
		assertEquals(5, task(hub, make(hub, "next")).number);
	}

	@Test
	void whatBothSidesChangedStays() {
		String[] id = new String[4];
		working(store -> {
			for (int i = 0; i < 4; i++)
				id[i] = make(store, "t" + i);
		});
		update(lone, id[0], "EDIT", "description", "theirs");
		update(hub, id[0], "EDIT", "description", "ours");
		update(lone, id[1], "EDIT", "description", "same");
		update(hub, id[1], "EDIT", "description", "same");
		claim(lone, "bob", id[2]);
		update(hub, id[2], "CANCEL", "reason", "no more");
		update(lone, id[3], "EDIT", "description", "only theirs");
		merge();
		assertEquals("ours", task(hub, id[0]).description);
		assertEquals("CANCELLED", task(hub, id[2]).status);
		assertEquals("only theirs", task(hub, id[3]).description);
		var report = report(hub);
		assertEquals(List.of("coordinator"), report.mentions());
		assertTrue(report.threadBroadcast());
		assertTrue(
				body(report).contains("- **2 tasks changed on both sides** and stay as they are here: "
						+ "T-1 (here READY, there READY), T-3 (here CANCELLED, there IN_PROGRESS by bob)\n"),
				body(report));
		assertTrue(body(report).contains("- 1 task updated: T-4\n"), body(report));
		assertTrue(body(report).contains("- 1 change was already here\n"), body(report));
		assertEquals(3, results(hub).stream().filter(r -> r.key().startsWith("T:"))
				.filter(r -> !r.outcome().equals(CarriedItems.CARRIED)).count());
	}

	@Test
	void aUsedNumberKeepsItsMeaning() {
		String[] id = new String[4];
		working(store -> id[0] = make(store, "old"));
		id[1] = make(lone, "theirs");
		id[2] = make(lone, "lead", "after theirs", "dependsOn", List.of(id[1]));
		id[3] = make(hub, "ours");
		merge();
		assertEquals(List.of("old", "ours", "after theirs", "theirs"), tasks(hub).stream().map(t -> t.name).toList());
		// Counters never go back, and the numbers above ours stay free of other meanings.
		assertEquals(2, task(hub, id[3]).number);
		assertEquals(4, task(hub, id[1]).number);
		assertEquals(3, task(hub, id[2]).number);
		// Work started here in the meantime. The coordinator has to look first.
		assertEquals("PROPOSED", task(hub, id[1]).status);
		assertEquals("Carried over from lone: the tasks here changed too", task(hub, id[1]).reason);
		var report = report(hub);
		assertEquals(List.of("coordinator"), report.mentions());
		assertTrue(body(report).contains("- **2 tasks wait for approval**: T-3 (the tasks here changed too), "
				+ "T-4 (the tasks here changed too)\n- New number: T-2 is now T-4\n"), body(report));
		update(hub, id[1], "APPROVE");
		update(hub, id[2], "APPROVE");
		assertEquals("READY", task(hub, id[1]).status);
		assertEquals("BLOCKED", task(hub, id[2]).status);
		assertEquals(5, task(hub, make(hub, "next")).number);
	}

	@Test
	void aClaimContinuesOnlyIfItIsTheSame() {
		String[] id = new String[5];
		working(store -> {
			for (int i = 0; i < 5; i++)
				id[i] = make(store, "lead", "t" + i, "assignee", i < 2 ? "alice" : "");
			claim(store, "alice", id[0]);
			claim(store, "bob", id[3]);
			report(store, "bob", id[3], "BLOCKED");
			claim(store, "lead", id[4]);
		});
		var claim = task(hub, id[0]).claim.get("claimId");
		report(lone, "alice", id[0], "IN_PROGRESS", "phase", "half");
		// Bob goes on there with one task, and starts another one here.
		report(lone, "bob", id[3], "IN_PROGRESS");
		claim(hub, "bob", id[2]);
		report(lone, "lead", id[4], "DONE");
		merge();
		var first = task(hub, id[0]);
		assertEquals("IN_PROGRESS", first.status);
		assertEquals(claim, first.claim.get("claimId"));
		assertEquals("half", first.progress.getLast().get("phase"));
		report(hub, "alice", id[0], "DONE");
		var fourth = task(hub, id[3]);
		assertEquals(List.of("BLOCKED", "AGENT", "T-3 is in progress"),
				List.of(fourth.status, fourth.blockedBy, fourth.reason));
		assertEquals("bob", fourth.holder());
		assertEquals("DONE", task(hub, id[4]).status);
		assertEquals(List.of(), report(hub).mentions());
	}

	@Test
	void aClaimOfTheOtherSideIsOnlyHistory() {
		String[] id = new String[4];
		working(store -> {
			id[0] = make(store, "lead", "a", "assignee", "alice");
			id[1] = make(store, "lead", "b", "assignee", "alice");
			id[2] = make(store, "c");
			id[3] = make(store, "lead", "d", "assignee", "@coordinator");
		});
		claim(lone, "alice", id[0]);
		report(lone, "alice", id[0], "IN_PROGRESS", "phase", "half");
		claim(lone, "bob", id[2]);
		claim(lone, "lead", id[3]);
		merge();
		for (String one : List.of(id[0], id[2], id[3])) {
			var t = task(hub, one);
			assertEquals("READY", t.status, t.name);
			assertEquals(Map.of(), t.claim);
			assertTrue(t.history.getLast().get("reason").toString().contains("on lone"));
		}
		assertEquals("half", task(hub, id[0]).progress.getLast().get("phase"));
		assertEquals(List.of("b", "a"), queue(hub, "alice"));
		assertEquals(List.of("c"), queue(hub, "bob"));
		assertEquals(List.of("d"), queue(hub, "@coordinator"));
		assertTrue(body(report(hub)).contains("- To be claimed again: T-1 (alice), T-3 (bob), T-4 (lead)\n"),
				body(report(hub)));
		finish(hub, "alice", id[1]);
		claim(hub, "alice", id[0]);
	}

	@Test
	void uncertainWorkWaitsForApproval() {
		String[] id = new String[7];
		working(store -> {
			id[0] = make(store, "lead", "both", "assignee", "alice");
			// As an older version leaves it.
			assertDoesNotThrow(
					() -> sql(store, "UPDATE channel_tasks SET payload=json_remove(payload,'$.lastChange')"));
			id[6] = make(store, "far");
		});
		id[1] = make(lone, "alice", "a proposal");
		lone.leaveChannel(CH, "bob", "");
		join(lone, "bob", null);
		id[2] = make(lone, "lead", "for another bob", "assignee", "bob");
		id[3] = make(lone, "lead", "for alice", "assignee", "alice");
		update(lone, id[0], "EDIT", "description", "theirs");
		id[4] = make(lone, "lead", "after both", "dependsOn", List.of(id[0]));
		id[5] = make(lone, "lead", "closed", "dependsOn", List.of(id[0]));
		update(lone, id[5], "CANCEL", "reason", "no");
		hub.leaveChannel(CH, "bob", "");
		join(hub, "bob", null);
		merge();
		assertEquals("Do both", task(hub, id[0]).description);
		assertEquals("PROPOSED", task(hub, id[1]).status);
		assertEquals("PROPOSED", task(hub, id[2]).status);
		assertEquals("READY", task(hub, id[3]).status);
		assertEquals("PROPOSED", task(hub, id[4]).status);
		assertEquals("CANCELLED", task(hub, id[5]).status);
		assertTrue(body(report(hub)).contains("- **3 tasks wait for approval**: T-3 (a proposal there), "
				+ "T-4 (bob is not known to be the same agent here), T-6 (a prerequisite was not carried over)\n"),
				body(report(hub)));
		assertTrue(body(report(hub)).contains("Not carried over: 1 task (nobody knows when they changed last)"),
				body(report(hub)));
	}

	@Test
	void anApprovalCountsOnlyForItsDocument() {
		String[] id = new String[8];
		working(store -> {
			write(store, "lead", "both.md", "base");
			write(store, "lead", "theirs.md", "base");
			write(store, "lead", "large.md", "base");
			// The numbers of the versions differ.
			write(store, "lead", "again.md", "base");
			id[7] = make(store, "lead", "old review", "kind", "REVIEW", "subject", obj("document", "both.md"));
		});
		write(hub, "lead", "both.md", "ours");
		for (String name : List.of("both", "theirs", "large", "again"))
			write(lone, "lead", name + ".md", name.equals("large") ? "x".repeat(16 * 1024 * 1024) : "text of " + name);
		write(lone, "lead", "again.md", "text two");
		int n = 0;
		for (String name : List.of("both", "theirs", "large", "again")) {
			String review = make(lone, "lead", "review " + name, "kind", "REVIEW", "subject",
					obj("document", name + ".md"));
			claim(lone, "bob", review);
			report(lone, "bob", review, "DONE", "verdict", "APPROVED", "reviewed",
					((Map<?, ?>) task(lone, review).claim.get("subject")).get("sha256"));
			id[n++] = make(lone, "lead", "after " + name, "dependsOn", List.of(review));
			assertEquals("READY", task(lone, id[n - 1]).status);
		}
		id[4] = make(lone, "lead", "of large", "kind", "REVIEW", "subject", obj("document", "large.md"));
		id[5] = make(lone, "lead", "of both", "kind", "REVIEW", "subject", obj("document", "both.md"));
		update(lone, id[7], "EDIT", "name", "old review of both");
		merge();
		var beside = documents(hub).keySet().stream().filter(name -> name.startsWith("both.from-")).findFirst()
				.orElseThrow();
		// Dependents of these reviews can start, because the text they are about is here.
		for (int i : new int[] {0, 1, 3})
			assertEquals("READY", task(hub, id[i]).status, task(hub, id[i]).reason);
		assertTrue(task(hub, id[2]).status.equals("BLOCKED"), task(hub, id[2]).status);
		assertTrue(task(hub, id[2]).reason.contains("approved v2, current is v1"), task(hub, id[2]).reason);
		assertEquals("PROPOSED", task(hub, id[4]).status);
		assertEquals(true, task(hub, id[4]).subject.get("unavailable"));
		assertEquals(beside, task(hub, id[5]).subject.get("document"));
		assertEquals(beside, task(hub, id[7]).subject.get("document"));
		assertFalse(task(hub, id[5]).subject.containsKey("sha256"));
		assertTrue(body(report(hub)).contains("(its document is not available here)"), body(report(hub)));
		assertFalse(body(report(hub)).contains(".md"), body(report(hub)));
	}

	/** 200 closed tasks and up to 200 open ones, of about 12 KB each. Each needs the one before. */
	private List<String> many(TigerTeamStore store, int all) {
		List<String> ids = new ArrayList<>();
		for (int i = 0; i < all; i++) {
			String id = make(store, "lead", "t" + i, "description", "\u8a9e".repeat(4000), "dependsOn",
					i == 0 ? List.of() : List.of(ids.getLast()));
			ids.add(id);
			if (i < 200)
				update(store, id, "CANCEL", "reason", "enough");
		}
		return ids;
	}

	@Test
	void manyTasksArriveTogether() throws Exception {
		working();
		many(lone, 400);
		var version = new ArrayList<Long>();
		var sizes = new ArrayList<Integer>();
		int[] parts = new int[1];
		sending = r -> {
			if (r.tasks() != null) {
				// Nothing of the parts is visible, and nobody has to copy anything because of them.
				assertEquals(List.of(), tasks(hub));
				version.add(hub.replicaHead().version());
				sizes.add(mapper.writeValueAsBytes(r).length);
				if (r.tasks().part() != null && ++parts[0] == 2)
					return null;
			}
			return r;
		};
		follow(lone, hub);
		worker(lone, hub).tick();
		assertEquals(CarryOver.RUNNING, job(lone).state());
		assertEquals(1, staged(hub));
		// The Hub changes. Parts of the former one do not count, so all come again.
		hub.taskHub().stop();
		assertEquals(0, staged(hub));
		establish(hub);
		version.clear();
		worker(lone, hub).tick();
		assertEquals(CarryOver.DONE, job(lone).state(), job(lone).reason());
		assertEquals(400, tasks(hub).size());
		assertEquals(1, version.stream().distinct().count());
		assertTrue(sizes.size() > 5, sizes.toString());
		assertTrue(sizes.stream().allMatch(size -> size <= CarryOver.MAX_BATCH_BYTES), sizes.toString());
		assertEquals(0, staged(hub));
		assertTrue(body(report(hub)).contains("- 400 new tasks: "), body(report(hub)));
		assertTrue(body(report(hub)).contains("T-20 and 380 more\n"), body(report(hub)));
		assertEquals(tasks(hub).stream().map(t -> t.dependsOn).toList(),
				tasks(lone).stream().map(t -> t.dependsOn).toList());
	}

	@Test
	void theStateAtTheEndDecides() {
		String[] id = new String[2];
		working(store -> {
			id[0] = make(store, "a");
			id[1] = make(store, "b");
		});
		update(lone, id[0], "EDIT", "description", "theirs");
		update(lone, id[1], "EDIT", "description", "theirs");
		many(lone, 398);
		make(hub, "c");
		make(hub, "d");
		int[] parts = new int[1];
		sending = r -> {
			if (r.tasks() != null && r.tasks().part() != null && ++parts[0] == 2)
				claim(hub, "bob", id[0]);
			return r;
		};
		merge();
		assertEquals("bob", task(hub, id[0]).holder());
		assertEquals("Do a", task(hub, id[0]).description);
		assertEquals("theirs", task(hub, id[1]).description);
		// 200 open tasks are the limit, with the four that are here.
		assertEquals(200, tasks(hub).stream().filter(t -> !t.closed()).count());
		assertTrue(body(report(hub)).contains("- Not carried over: 2 tasks (already 200 open tasks)"),
				body(report(hub)));
	}

	@Test
	void aLostAnswerAppliesNothingTwice() {
		String[] id = new String[1];
		working(store -> id[0] = make(store, "a"));
		update(lone, id[0], "EDIT", "description", "theirs");
		make(lone, "new");
		follow(lone, hub);
		replicating = false;
		boolean[] lost = new boolean[1];
		answering = r -> {
			if (r.results().stream().anyMatch(row -> row.key().startsWith("R:")) && !lost[0]) {
				lost[0] = true;
				throw new IllegalStateException("answer lost");
			}
		};
		worker(lone, hub).tick();
		assertTrue(lost[0]);
		assertNotEquals(CarryOver.DONE, job(lone).state());
		update(hub, id[0], "EDIT", "description", "later");
		replicating = true;
		worker(lone, hub).tick();
		worker(lone, hub).tick();
		assertEquals(CarryOver.DONE, job(lone).state(), job(lone).reason());
		assertEquals("later", task(hub, id[0]).description);
		assertEquals(2, tasks(hub).size());
		report(hub);
	}

	@Test
	void messagesDoNotWaitForTasks() {
		apart(store -> {
			establish(store);
			make(store, "old");
		});
		hub.taskHub().stop();
		establish(lone);
		String id = make(lone, "new");
		post(lone, "alice", "text");
		follow(lone, hub);
		// Not enough stores have told this Hub about their tasks yet.
		assertFalse(hub.taskHub().established());
		var worker = worker(lone, hub);
		worker.tick();
		assertEquals(CarryOver.TASKS_WAITING, job(lone).state());
		assertEquals(1, job(lone).tasks());
		assertEquals(CarryOver.TASKS_WAITING, lone.historyCopies().getFirst().carryOver());
		assertEquals(1, carried(hub).size());
		assertTrue(body(summary(hub)).contains("Still to come, in a reply: 1 changed task\n"), body(summary(hub)));
		assertEquals(List.of(), kind(hub, CarriedTasks.REPORT));
		assertNull(task(hub, id));
		long seq = hub.globalLastEventSeq();
		worker(lone, hub).tick();
		assertEquals(seq, hub.globalLastEventSeq());
		establish(hub);
		worker(lone, hub).tick();
		assertEquals(CarryOver.DONE, job(lone).state());
		assertEquals("READY", task(hub, id).status);
		assertEquals(summary(hub).seq(), report(hub).replyToSeq());
	}

	@Test
	void anotherCopyDoesNotWaitForTasksEither() {
		apart();
		establish(lone);
		make(lone, "new");
		follow(lone, hub);
		var worker = worker(lone, hub);
		worker.tick();
		assertEquals(CarryOver.TASKS_WAITING, job(lone).state());
		promote(lone, 20);
		post(lone, "alice", "second");
		promote(hub, 30);
		follow(lone, hub);
		// The same worker. It looks at the first copy again only after a while.
		worker.tick();
		assertEquals(List.of("second"), carried(hub).stream().map(CarryOverTest::original).toList());
	}

	@Test
	void anOlderHubGetsTheTasksLater() throws Exception {
		working();
		String id = make(lone, "new");
		post(lone, "alice", "text");
		takesTasks = false;
		var asked = new ArrayList<CarryRequest>();
		sending = r -> {
			asked.add(r);
			return r;
		};
		follow(lone, hub);
		worker(lone, hub).tick();
		assertEquals(CarryOver.TASKS_WAITING, job(lone).state());
		assertTrue(asked.stream().allMatch(r -> r.tasks() == null));
		assertTrue(body(summary(hub)).contains("Not carried over: 1 changed task\n"), body(summary(hub)));
		int calls = asked.size();
		worker(lone, hub).tick();
		assertEquals(calls, asked.size());
		// The version before this one wrote DONE and the number of the tasks.
		sql(lone, "UPDATE carry_over_jobs SET state='DONE'");
		assertEquals(1, job(lone).tasks());
		takesTasks = true;
		worker(lone, hub).tick();
		assertEquals(CarryOver.DONE, job(lone).state());
		assertEquals(0, job(lone).tasks());
		assertEquals("READY", task(hub, id).status);
		assertEquals(1, carried(hub).size());
		assertEquals(summary(hub).seq(), report(hub).replyToSeq());
	}

	@Test
	void theOrderFollowsIfNobodyChangedTheTasksHere() {
		String[] id = new String[3];
		Consumer<TigerTeamStore> three = store -> {
			for (int i = 0; i < 3; i++)
				id[i] = make(store, "t" + i);
		};
		working(three);
		reorder(lone, "", id[2], id[0], id[1]);
		merge();
		assertEquals(List.of("t2", "t0", "t1"), queue(hub, ""));
		assertTrue(body(summary(hub)).contains("Still to come, in a reply: the order of 1 queue\n"),
				body(summary(hub)));
		assertTrue(body(report(hub)).contains("- The order of 1 queue as on lone: backlog\n"), body(report(hub)));

		working(three);
		reorder(lone, "", id[2], id[0], id[1]);
		update(lone, id[2], "EDIT", "description", "changed there");
		String fourth = make(lone, "t3");
		update(hub, id[1], "EDIT", "description", "changed");
		merge();
		assertEquals(List.of("t0", "t1", "t2"), queue(hub, ""));
		assertEquals("PROPOSED", task(hub, fourth).status);
		assertTrue(body(report(hub)).contains(
				"- The order of 1 queue stays as it is here, because " + "the tasks here changed too: backlog\n"),
				body(report(hub)));

		working(three);
		reorder(lone, "", id[2], id[0], id[1]);
		reorder(hub, "", id[2], id[0], id[1]);
		merge();
		assertEquals(CarriedItems.DUPLICATE, result(hub, "Q:").outcome());
	}

	@Test
	void tooManyBytesStayInTheCopy() throws Exception {
		working();
		make(lone, "new");
		post(lone, "alice", "text");
		sending = r -> r.tasks() == null ? r : with(r, r.tasks(), CarriedTasks.MAX_BYTES + 1);
		merge();
		assertEquals(List.of(), tasks(hub));
		assertTrue(body(report(hub)).contains("- Not carried over: 1 task (too large)"), body(report(hub)));
		assertEquals("Changed tasks from lone were not carried over", report(hub).details().get("subject"));
		assertEquals(1, carried(hub).size());

		// The Hub counts for itself.
		var last = new CarryRequest[1];
		sending = r -> {
			if (r.tasks() == null)
				return r;
			last[0] = r;
			return null;
		};
		working();
		make(lone, "new");
		follow(lone, hub);
		worker(lone, hub).tick();
		var parts = IntStream.range(0, 6).mapToObj(i -> i + "x".repeat(12 * 1024 * 1024)).toList();
		var hashes = parts.stream().map(CarriedTasks::hash).toList();
		var t = last[0].tasks();
		for (int i = 0; i < 6; i++) {
			var reply = hub.carried().handle(with(last[0], new TigerTeamModel.CarryTasks(CH, t.taskRevision(), t.keys(),
					null, hashes, 100L, i, parts.get(i), null), 100L));
			assertTrue(reply.ok());
			assertEquals(i < 5, reply.results().isEmpty(), "part " + i);
		}
		assertEquals("too large", result(hub, "T:").reason());
		assertEquals(0, staged(hub));
	}

	private static CarryRequest with(CarryRequest r, TigerTeamModel.CarryTasks t, long bytes) {
		return new CarryRequest(r.clusterId(), r.storageId(), r.carryId(), r.node(), r.machine(), r.terms(), r.seq(),
				r.channels(), r.ask(), r.items(), r.summary(), new TigerTeamModel.CarryTasks(t.channel(),
						t.taskRevision(), t.keys(), t.earlier(), t.parts(), bytes, t.part(), t.content(), t.file()));
	}

	@Test
	void damagedTasksChangeNothing() {
		working();
		String good = make(lone, "good"), bad = make(lone, "bad");
		post(lone, "alice", "text");
		boolean[] damaged = {true};
		sending = r -> !damaged[0] || r.tasks() == null || r.tasks().content() == null ? r
				: mapper.readValue(mapper.writeValueAsString(r).replace("Do good", "Do food"), CarryRequest.class);
		follow(lone, hub);
		worker(lone, hub).tick();
		assertEquals(CarryOver.RUNNING, job(lone).state());
		assertEquals(List.of(), tasks(hub));
		assertEquals(0, staged(hub));
		damaged[0] = false;
		// One of them could never have been created here.
		var file = Path.of(job(lone).file());
		assertDoesNotThrow(() -> {
			try (var c = java.sql.DriverManager.getConnection("jdbc:sqlite:" + file); var st = c.createStatement()) {
				st.execute(
						"UPDATE channel_tasks SET payload=json_set(payload,'$.name','') WHERE item_key='" + bad + "'");
			}
		});
		worker(lone, hub).tick();
		assertEquals(CarryOver.DONE, job(lone).state(), job(lone).reason());
		assertEquals("READY", task(hub, good).status);
		assertNull(task(hub, bad));
		assertTrue(body(report(hub)).contains("Not carried over: 1 task (refused)"), body(report(hub)));
	}

	@Test
	void refusedTasksLeaveNothingBehind() throws Exception {
		String[] id = new String[1];
		working(store -> id[0] = make(store, "a"));
		update(lone, id[0], "EDIT", "description", "theirs");
		make(lone, "new");
		post(lone, "alice", "text");
		sql(hub, "CREATE TRIGGER refuse BEFORE INSERT ON channel_tasks WHEN NEW.payload LIKE '%\"new\"%' "
				+ "BEGIN SELECT RAISE(ABORT,'refused by a test'); END");
		var sent = new ArrayList<Long>();
		hub.addMutationListener(m -> sent.add(m.event().seq()));
		merge();
		assertEquals("Do a", task(hub, id[0]).description);
		assertEquals(1, tasks(hub).size());
		assertTrue(events(hub, CH).stream().map(ChannelEvent::seq).toList().containsAll(sent));
		// The number of an event that was taken back is used again.
		assertEquals(sent.stream().distinct().toList(), sent);
		assertTrue(events(hub, CH).stream().noneMatch(e -> CarriedTasks.ACTION.equals(e.details().get("action"))));
		assertTrue(body(report(hub)).contains("Not carried over: 2 tasks (refused)"), body(report(hub)));
	}

	@Test
	void twoCopiesOfOneHistoryBringTasksOnce() {
		String[] id = new String[2];
		working(store -> id[0] = make(store, "a"));
		update(lone, id[0], "EDIT", "description", "one");
		id[1] = make(lone, "new");
		// The second store has the same history, and then a little more.
		var twin = open("twin");
		hub.upsertClusterVoter(twin.storageInstanceId(), nodes.get(twin), "http://twin", 3);
		follow(twin, lone);
		update(lone, id[0], "EDIT", "description", "two");
		make(lone, "newer");
		merge(twin, hub);
		assertEquals("one", task(hub, id[0]).description);
		merge(lone, hub);
		assertEquals("two", task(hub, id[0]).description);
		assertEquals(List.of("a", "new", "newer"), tasks(hub).stream().map(t -> t.name).toList());
		assertEquals(List.of("READY", "READY", "READY"), tasks(hub).stream().map(t -> t.status).toList());
		assertEquals(2, kind(hub, CarriedTasks.REPORT).size());
	}

	/** A store that has the history of the other side up to now. */
	private TigerTeamStore twin() {
		var twin = open("twin");
		hub.upsertClusterVoter(twin.storageInstanceId(), nodes.get(twin), "http://twin", 3);
		follow(twin, lone);
		return twin;
	}

	/** The other side starts a new term. The Hub needs a higher epoch then. */
	private void restart(TigerTeamStore store, long floor) {
		promote(store, floor);
		store.upsertClusterVoter(store.storageInstanceId(), nodes.get(store), "http://restarted", 3);
		establish(store);
		promote(hub, floor + 10);
		establish(hub);
	}

	private static List<String> outcomes(TigerTeamStore store, String kind, String of) {
		return results(store).stream().filter(r -> r.key().startsWith(kind) && r.key().endsWith(of))
				.map(CarriedItem::outcome).sorted().toList();
	}

	@Test
	void anOlderCopyDoesNotUndoANewerChange() {
		for (boolean restarted : List.of(false, true))
			for (String last : List.of("two", "Do b")) {
				String[] id = new String[2];
				working(store -> {
					id[0] = make(store, "a");
					id[1] = make(store, "b");
				});
				// Both copies have this one, so it proves nothing about the other task.
				update(lone, id[0], "EDIT", "description", "common");
				update(lone, id[1], "EDIT", "description", "one");
				var twin = twin();
				if (restarted)
					restart(lone, 20);
				update(lone, id[1], "EDIT", "description", last);
				merge(lone, hub);
				merge(twin, hub);
				assertEquals(last, task(hub, id[1]).description);
				assertEquals("common", task(hub, id[0]).description);
				assertEquals(CarriedItems.DUPLICATE, outcomes(hub, "T:", id[1]).getLast());
				assertEquals(0, outcomes(hub, "T:", id[1])
						.indexOf(last.equals("two") ? CarriedItems.CARRIED : CarriedItems.DUPLICATE));
				// Nobody has to look at this.
				var reports = kind(hub, CarriedTasks.REPORT);
				assertEquals(2, reports.size());
				assertTrue(reports.stream().allMatch(e -> e.mentions().isEmpty()), reports.toString());
				assertTrue(body(reports.getLast()).contains("1 change was already here"), body(reports.getLast()));
			}
	}

	@Test
	void anOlderCopyIsNoDuplicateIfTheNewerOneStayedOut() {
		String[] id = new String[1];
		working(store -> id[0] = make(store, "a"));
		update(lone, id[0], "EDIT", "description", "one");
		var twin = twin();
		update(lone, id[0], "EDIT", "description", "two");
		update(hub, id[0], "EDIT", "description", "here");
		merge(lone, hub);
		merge(twin, hub);
		assertEquals("here", task(hub, id[0]).description);
		assertEquals(List.of(CarriedItems.NOT_CARRIED, CarriedItems.NOT_CARRIED), outcomes(hub, "T:", id[0]));
	}

	@Test
	void theKeysCountTowardsTheSizeOfACall() {
		working();
		many(lone, 380);
		var sizes = new ArrayList<Integer>();
		sending = r -> {
			if (r.tasks() != null && r.tasks().part() != null)
				sizes.add(mapper.writeValueAsBytes(r).length);
			return r;
		};
		follow(lone, hub);
		var worker = worker(lone, hub);
		// Only the bytes limit the parts.
		worker.setBatchForTest(1000);
		worker.tick();
		assertEquals(CarryOver.DONE, job(lone).state(), job(lone).reason());
		assertEquals(380, tasks(hub).size());
		assertTrue(
				sizes.size() > 1 && sizes.stream().allMatch(size -> size <= CarryOver.MAX_BATCH_BYTES)
						&& sizes.stream().anyMatch(size -> size > CarryOver.MAX_BATCH_BYTES - 200_000),
				sizes.toString());
	}

	@Test
	void twoBranchesOfOneHistoryStayApart() {
		for (boolean twinFirst : List.of(false, true)) {
			String[] id = new String[2];
			working(store -> {
				id[0] = make(store, "a");
				id[1] = make(store, "b");
			});
			update(lone, id[0], "EDIT", "description", "common");
			var twin = twin();
			restart(twin, 20);
			update(twin, id[1], "EDIT", "description", "from the twin");
			update(lone, id[1], "EDIT", "description", "from lone");
			String fourth = make(lone, "new");
			merge(twinFirst ? twin : lone, hub);
			merge(twinFirst ? lone : twin, hub);
			assertEquals(twinFirst ? "from the twin" : "from lone", task(hub, id[1]).description);
			var last = kind(hub, CarriedTasks.REPORT).getLast();
			assertTrue(body(last).contains("**1 task changed on both sides**"), body(last));
			assertEquals(List.of("coordinator"), last.mentions());
			assertEquals(twinFirst ? "PROPOSED" : "READY", task(hub, fourth).status);
		}
	}

	@Test
	void theOrdersOfTwoCopiesArriveInEitherOrder() {
		for (boolean newerFirst : List.of(false, true))
			for (boolean back : List.of(false, true)) {
				String[] id = new String[5];
				working(store -> {
					for (int i = 0; i < 5; i++)
						id[i] = make(store, "lead", "t" + i, "assignee", i < 3 ? "" : "alice");
				});
				// Both copies have this order, so it proves nothing about the other queue.
				reorder(lone, "alice", id[4], id[3]);
				reorder(lone, "", id[2], id[0], id[1]);
				var twin = twin();
				if (back)
					reorder(lone, "", id[0], id[1], id[2]);
				else
					reorder(lone, "", id[1], id[2], id[0]);
				merge(newerFirst ? lone : twin, hub);
				merge(newerFirst ? twin : lone, hub);
				assertEquals(back ? List.of("t0", "t1", "t2") : List.of("t1", "t2", "t0"), queue(hub, ""));
				assertEquals(List.of("t4", "t3"), queue(hub, "alice"));
				assertEquals(2, outcomes(hub, "Q:", CH + "/").size());
				assertFalse(outcomes(hub, "Q:", CH + "/").contains(CarriedItems.NOT_CARRIED));
			}

		// Somebody reordered the tasks here in between.
		String[] id = new String[3];
		working(store -> {
			for (int i = 0; i < 3; i++)
				id[i] = make(store, "t" + i);
		});
		reorder(lone, "", id[2], id[0], id[1]);
		var twin = twin();
		reorder(lone, "", id[1], id[2], id[0]);
		merge(twin, hub);
		reorder(hub, "", id[0], id[2], id[1]);
		merge(lone, hub);
		assertEquals(List.of("t0", "t2", "t1"), queue(hub, ""));
		assertEquals(List.of(CarriedItems.CARRIED, CarriedItems.NOT_CARRIED), outcomes(hub, "Q:", CH + "/"));
	}

	@Test
	void theOrderOfAnotherBranchStaysOut() {
		String[] id = new String[3];
		working(store -> {
			for (int i = 0; i < 3; i++)
				id[i] = make(store, "t" + i);
		});
		var twin = twin();
		restart(twin, 20);
		reorder(twin, "", id[2], id[0], id[1]);
		reorder(lone, "", id[1], id[2], id[0]);
		merge(twin, hub);
		merge(lone, hub);
		assertEquals(List.of("t2", "t0", "t1"), queue(hub, ""));
		assertEquals(List.of(CarriedItems.CARRIED, CarriedItems.NOT_CARRIED), outcomes(hub, "Q:", CH + "/"));
	}

	@Test
	void aTaskThatMovesLeavesTheOrderOfItsQueue() {
		String[] id = new String[3];
		working(store -> {
			for (int i = 0; i < 3; i++)
				id[i] = make(store, "t" + i);
		});
		reorder(lone, "", id[2], id[0], id[1]);
		var first = twin();
		transfer(lone, id[0], "alice");
		var second = twin();
		String fourth = make(lone, "new");
		merge(first, hub);
		merge(second, hub);
		assertEquals(List.of("t0"), queue(hub, "alice"));
		merge(lone, hub);
		// Nobody changed anything here, so the new task does not wait.
		assertEquals("READY", task(hub, fourth).status);
		assertEquals(List.of("t2", "t1", "new"), queue(hub, ""));
	}

	@Test
	void anOrderKeepsItsKeyOnADetour() {
		String[] id = new String[3];
		working(store -> {
			for (int i = 0; i < 3; i++)
				id[i] = make(store, "t" + i);
		});
		var third = open("third");
		follow(third, hub);
		promote(third, 30);
		third.upsertClusterVoter(third.storageInstanceId(), nodes.get(third), "http://third", 3);
		establish(third);
		reorder(lone, "", id[2], id[0], id[1]);
		var twin = twin();
		third.upsertClusterVoter(lone.storageInstanceId(), nodes.get(lone), "http://lone", 3);
		String term = lone.replicaHead().term();
		reorder(lone, "", id[1], id[2], id[0]);
		merge(twin, hub);
		merge(hub, third);
		assertEquals(List.of("t2", "t0", "t1"), queue(third, ""));
		assertTrue(result(third, "Q:").key().startsWith("Q:" + term + ":"), result(third, "Q:").key());
		// So a later order from the first history still counts.
		merge(lone, third);
		assertEquals(List.of("t1", "t2", "t0"), queue(third, ""));
	}

	/** Results whose event is not in the log prove nothing, also about the order of a queue. */
	@Test
	void anOrderWithoutAValidResultHasNoProof() throws Exception {
		for (String damage : List.of("anchor_hash='replaced'", "anchor_seq=anchor_seq+1000", "")) {
			String[] id = new String[3];
			working(store -> {
				for (int i = 0; i < 3; i++)
					id[i] = make(store, "t" + i);
			});
			var third = open("third");
			follow(third, hub);
			reorder(lone, "", id[2], id[0], id[1]);
			var twin = twin();
			reorder(lone, "", id[1], id[2], id[0]);
			merge(twin, hub);
			var row = result(hub, "Q:");
			if (damage.isEmpty())
				// The search does not stop at a damaged one before the valid one.
				sql(hub, """
						INSERT INTO carried_items(rowid,item_key,channel,carry_id,outcome,target,reason,anchor_seq,
							anchor_hash,added_version)
						SELECT -1,'Q:00000000-0000-0000-0000-000000000000:1:' || substr(item_key,-5),channel,carry_id,
							outcome,target,reason,anchor_seq,'replaced',added_version
						FROM carried_items WHERE item_key LIKE 'Q:%'""");
			else
				sql(hub, "UPDATE carried_items SET " + damage + " WHERE item_key LIKE 'Q:%'");
			var before = task(hub, id[0]).queueChange;

			// A detour of this order through the third history.
			var copy = open("copy");
			follow(copy, hub);
			promote(third, 30);
			third.upsertClusterVoter(third.storageInstanceId(), nodes.get(third), "http://third", 3);
			establish(third);
			third.upsertClusterVoter(copy.storageInstanceId(), nodes.get(copy), "http://copy", 3);
			merge(copy, third);
			assertEquals(List.of("t2", "t0", "t1"), queue(third, ""), damage);
			assertEquals(
					damage.isEmpty() ? row.key()
							: "Q:" + before.termId() + ":" + before.taskRevision() + ":" + CH + "/",
					result(third, "Q:").key(), damage);

			// The later order of the first history.
			merge(lone, hub);
			assertEquals(damage.isEmpty() ? List.of("t1", "t2", "t0") : List.of("t2", "t0", "t1"), queue(hub, ""),
					damage);
		}
	}

	@Test
	void copiesOfOneHistoryArriveInEitherOrder() {
		int older = 0;
		for (int seed = 0; seed < 25; seed++) {
			var random = new Random(seed);
			var ids = new ArrayList<String>();
			working(store -> {
				for (int i = 0; i < 6; i++)
					ids.add(make(store, "lead", "t" + i, "assignee", i % 3 == 0 ? "alice" : ""));
				for (int i = 0; i < 6; i++)
					something(store, random, ids);
			});
			make(lone, "first");
			for (int i = random.nextInt(12); i > 0; i--)
				something(lone, random, ids);
			var twin = twin();
			if (seed % 3 == 0)
				restart(lone, 20);
			for (int i = random.nextInt(12); i > 0; i--)
				something(lone, random, ids);
			var theirs = tasks(lone);
			var heldThere = new HashSet<String>();
			for (var store : List.of(lone, twin))
				tasks(store).stream().filter(Task::held).forEach(t -> heldThere.add(t.taskId));
			var same = theirs.stream().map(t -> t.taskId).filter(id -> !heldThere.contains(id))
					.collect(Collectors.toSet());
			// The other side follows the Hub later.
			var theirOrder = order(lone, same);
			String at = "seed " + seed;
			boolean newerFirst = random.nextBoolean();
			merge(newerFirst ? lone : twin, hub);
			var between = mapper.writeValueAsString(tasks(hub));
			merge(newerFirst ? twin : lone, hub);
			if (newerFirst) {
				older++;
				assertEquals(between, mapper.writeValueAsString(tasks(hub)), at);
			}
			assertEquals(theirs.stream().map(t -> t.taskId).sorted().toList(),
					tasks(hub).stream().map(t -> t.taskId).sorted().toList(), at);
			for (var t : theirs) {
				var now = task(hub, t.taskId);
				assertEquals(List.of(t.number, t.name, t.description, t.dependsOn, t.closed(), t.progress),
						List.of(now.number, now.name, now.description, now.dependsOn, now.closed(), now.progress), at);
				assertEquals(t.status.equals("PROPOSED"), now.status.equals("PROPOSED"), at + now.reason);
			}
			assertEquals(theirOrder, order(hub, same), at);
			assertTrue(results(hub).stream().noneMatch(r -> r.outcome().equals(CarriedItems.NOT_CARRIED)),
					at + results(hub));
			for (var report : kind(hub, CarriedTasks.REPORT))
				assertTrue(body(report).replace("(a proposal there)", "").lines()
						.noneMatch(line -> line.contains("for approval") && line.contains("(")), at + body(report));
		}
		assertTrue(older > 5, String.valueOf(older));
		assertTrue(IntStream.of(worked).allMatch(n -> n > 5), java.util.Arrays.toString(worked));
	}

	@Test
	void lostResultsDoNotBringTasksBack() throws Exception {
		String[] id = new String[1];
		working(store -> id[0] = make(store, "a"));
		update(lone, id[0], "EDIT", "description", "theirs");
		follow(lone, hub);
		replicating = false;
		worker(lone, hub).tick();
		assertEquals(CarryOver.RUNNING, job(lone).state());
		assertEquals("theirs", task(hub, id[0]).description);
		update(hub, id[0], "EDIT", "description", "later");
		// An older Hub did not know the results.
		sql(hub, "DELETE FROM carried_items");
		replicating = true;
		worker(lone, hub).tick();
		worker(lone, hub).tick();
		assertEquals(CarryOver.DONE, job(lone).state(), job(lone).reason());
		assertEquals("later", task(hub, id[0]).description);
		assertEquals(CarriedItems.DUPLICATE, result(hub, "T:").outcome());
		report(hub);
		summary(hub);
	}

	@Test
	void theSecondOfTwoOtherHistoriesDoesNotReplaceTheFirst() {
		String[] id = new String[1];
		working(store -> id[0] = make(store, "a"));
		var third = open("third");
		hub.upsertClusterVoter(third.storageInstanceId(), nodes.get(third), "http://third", 3);
		follow(third, hub);
		promote(third, 30);
		promote(hub, 40);
		establish(hub);
		establish(third);
		update(third, id[0], "EDIT", "description", "from the third");
		update(lone, id[0], "EDIT", "description", "from the second");
		merge();
		assertEquals("from the second", task(hub, id[0]).description);
		merge(third, hub);
		assertEquals("from the second", task(hub, id[0]).description);
		assertTrue(body(kind(hub, CarriedTasks.REPORT).getLast()).contains("changed on both sides"));
	}

	@Test
	void tasksDoNotComeBackOnADetour() {
		String[] id = new String[2];
		working(store -> id[0] = make(store, "a"));
		var third = open("third");
		follow(third, hub);
		promote(third, 30);
		third.upsertClusterVoter(third.storageInstanceId(), nodes.get(third), "http://third", 3);
		establish(third);
		hub.upsertClusterVoter(third.storageInstanceId(), nodes.get(third), "http://third", 3);
		update(lone, id[0], "EDIT", "description", "theirs");
		id[1] = make(lone, "new");
		var second = open("twin");
		third.upsertClusterVoter(second.storageInstanceId(), nodes.get(second), "http://twin", 3);
		follow(second, lone);
		// The work goes to the Hub, and from there to a third store that knows only the beginning.
		merge();
		assertEquals("theirs", task(hub, id[0]).description);
		update(hub, id[1], "EDIT", "description", "changed on the way");
		merge(hub, third);
		assertEquals("theirs", task(third, id[0]).description);
		assertEquals("lone", task(third, id[0]).carriedOver.get("machine"));
		assertEquals("changed on the way", task(third, id[1]).description);
		assertEquals(List.of("a", "new"), tasks(third).stream().map(t -> t.name).toList());
		update(third, id[0], "EDIT", "description", "later");
		long reports = kind(third, CarriedTasks.REPORT).size();
		// Later, a machine with the first history comes back.
		merge(second, third);
		assertEquals("later", task(third, id[0]).description);
		assertEquals("changed on the way", task(third, id[1]).description);
		assertEquals(reports, kind(third, CarriedTasks.REPORT).size());
	}

	@Test
	void aHubThatStopsChangesNoTasks() {
		String[] id = new String[1];
		working(store -> id[0] = make(store, "a"));
		update(lone, id[0], "EDIT", "description", "theirs");
		// It is no Hub any more when the call gets its turn.
		sending = r -> {
			if (r.tasks() != null)
				hub.taskHub().stop();
			return r;
		};
		follow(lone, hub);
		long version = hub.replicaHead().version();
		worker(lone, hub).tick();
		assertEquals(CarryOver.TASKS_WAITING, job(lone).state());
		assertEquals("Do a", task(hub, id[0]).description);
		assertEquals(0, staged(hub));
		assertTrue(results(hub).stream().noneMatch(r -> r.key().startsWith("T:")));
		assertTrue(hub.replicaHead().version() > version);
	}

	@Test
	void partsThatNobodyAsksAboutAreDeleted() {
		working();
		many(lone, 201);
		int[] calls = new int[1];
		sending = r -> r.tasks() != null && ++calls[0] == 3 ? null : r;
		follow(lone, hub);
		worker(lone, hub).tick();
		assertEquals(1, staged(hub));
		hub.carried().forgetParts(System.currentTimeMillis() - 3_600_000);
		assertEquals(1, staged(hub));
		hub.carried().forgetParts(System.currentTimeMillis());
		assertEquals(0, staged(hub));
		worker(lone, hub).tick();
		assertEquals(201, tasks(hub).size());
	}

	@Test
	void aRefusedCopyDoesNotStopTheOthers() throws Exception {
		apart();
		post(lone, "alice", "first");
		follow(lone, hub);
		String first = job(lone).id();
		promote(lone, 20);
		post(lone, "alice", "second");
		promote(hub, 30);
		follow(lone, hub);
		assertNotEquals(first, job(lone).id());
		int[] calls = new int[1];
		sending = r -> {
			if (!r.carryId().equals(first))
				return r;
			calls[0]++;
			return new CarryRequest(r.clusterId(), r.storageId(), r.carryId(), r.node(), r.machine(),
					List.of(new TigerTeamModel.ClusterTerm("other", 3L, "x", 0L, 0L, 0L)), r.seq(), r.channels(),
					r.ask(), r.items(), r.summary());
		};
		var worker = worker(lone, hub);
		worker.tick();
		worker.tick();
		assertEquals(List.of("second"), carried(hub).stream().map(CarryOverTest::original).toList());
		assertEquals(CarryOver.DONE, job(lone).state());
		// The refused one waits for a while. A connection error would stop both.
		int before = calls[0];
		worker.tick();
		assertEquals(before, calls[0]);
	}

	@Test
	void progressWithoutAnEventCountsAsAChange() {
		String[] id = new String[2];
		working(store -> {
			for (int i = 0; i < 2; i++) {
				id[i] = make(store, "t" + i);
				claim(store, i == 0 ? "alice" : "bob", id[i]);
				report(store, i == 0 ? "alice" : "bob", id[i], "IN_PROGRESS", "phase", "before");
			}
		});
		long events = hub.globalLastEventSeq();
		report(lone, "alice", id[0], "IN_PROGRESS", "phase", "there");
		report(lone, "bob", id[1], "IN_PROGRESS", "phase", "there");
		report(hub, "bob", id[1], "IN_PROGRESS", "phase", "here");
		assertEquals(events, hub.globalLastEventSeq());
		merge();
		assertEquals("there", task(hub, id[0]).progress.getLast().get("phase"));
		assertEquals("here", task(hub, id[1]).progress.getLast().get("phase"));
		assertEquals(2, task(hub, id[1]).progress.size());
		assertTrue(body(report(hub)).contains("- **1 task changed on both sides** and stays as it is here: T-2 "
				+ "(here IN_PROGRESS by bob, there IN_PROGRESS by bob)\n"), body(report(hub)));
	}

	@Test
	void tasksNeverNeedEachOther() {
		String[] id = new String[3];
		working(store -> {
			for (int i = 0; i < 3; i++)
				id[i] = make(store, "t" + i);
		});
		update(lone, id[0], "EDIT", "dependsOn", List.of(id[1]));
		update(lone, id[2], "EDIT", "dependsOn", List.of(id[1]));
		update(hub, id[1], "EDIT", "dependsOn", List.of(id[0]));
		merge();
		assertEquals(List.of(), task(hub, id[0]).dependsOn);
		assertEquals(List.of(id[0]), task(hub, id[1]).dependsOn);
		assertEquals(List.of(id[1]), task(hub, id[2]).dependsOn);
		assertTrue(body(report(hub)).contains("- Not carried over: 1 task (they would need each other)\n"),
				body(report(hub)));
	}

	@Test
	void oldClosedTasksDoNotReplaceOnesHere() {
		String[] id = new String[2];
		working(store -> {
			for (int i = 0; i < 2; i++) {
				id[i] = make(store, "old" + i);
				update(store, id[i], "CANCEL", "reason", "no");
			}
		});
		String needed = make(lone, "needed");
		update(lone, needed, "CANCEL", "reason", "no");
		String other = make(lone, "other");
		update(lone, other, "CANCEL", "reason", "no");
		make(lone, "lead", "new", "dependsOn", List.of(needed));
		update(lone, id[0], "REOPEN");
		String without = make(lone, "lead", "without", "dependsOn", List.of(id[1]));
		var here = new HashSet<String>();
		for (int i = 0; i < 200; i++) {
			here.add(make(hub, "c" + i));
			update(hub, tasks(hub).getLast().taskId, "CANCEL", "reason", "no");
		}
		merge();
		assertTrue(tasks(hub).stream().map(t -> t.taskId).toList().containsAll(here));
		assertEquals("CANCELLED", task(hub, needed).status);
		assertNull(task(hub, other));
		// This one was here, and then there were too many.
		assertNull(task(hub, id[0]));
		assertTrue(
				body(report(hub))
						.contains("- Not carried over: 1 task (no longer here); 1 task (already 200 closed tasks)\n"),
				body(report(hub)));
		assertEquals("Carried over from lone: the tasks here changed too, a prerequisite is missing",
				task(hub, without).reason);
	}

	/** How often each action of {@link #something} changed the tasks. */
	private final int[] worked = new int[9];

	/** Something that an agent or the coordinator does. It may be impossible, as in real life. */
	private void something(TigerTeamStore store, Random random, List<String> ids) {
		var before = store.taskHub().stamp();
		int kind = random.nextInt(worked.length);
		String agent = random.nextBoolean() ? "alice" : "bob", one = ids.get(random.nextInt(ids.size()));
		var t = task(store, one);
		try {
			switch (kind) {
			case 0, 1 -> ids.add(make(store, random.nextInt(4) == 0 ? agent : "lead", "n" + random.nextInt(1000),
					"assignee", random.nextBoolean() ? agent : "", "dependsOn",
					t != null && random.nextBoolean() ? List.of(one) : List.of()));
			case 2 -> update(store, one, "EDIT", "description", "d" + random.nextInt(3));
			case 3 -> update(store, one, "EDIT", "dependsOn", List.of(ids.get(random.nextInt(ids.size()))));
			case 4 -> update(store, one, random.nextBoolean() ? "CANCEL" : "REOPEN", "reason", "r");
			case 5 -> act(store, agent, "claimTask");
			case 6 -> {
				var held = tasks(store).stream().filter(Task::held).toList();
				var work = held.get(random.nextInt(held.size()));
				report(store, work.holder(), work.taskId,
						List.of("IN_PROGRESS", "BLOCKED", "DONE", "RELEASED", "FAILED").get(random.nextInt(5)));
			}
			case 7 -> transfer(store, one, random.nextBoolean() ? agent : "");
			default -> {
				var queue = new ArrayList<>(tasks(store).stream()
						.filter(q -> !q.closed() && !q.status.equals("PROPOSED") && q.assignee.isEmpty())
						.map(q -> q.taskId).toList());
				java.util.Collections.shuffle(queue, random);
				reorder(store, "", queue.toArray(String[]::new));
			}
			}
		} catch (RuntimeException | AssertionError impossible) {
			// Nothing happened then.
		}
		if (!before.equals(store.taskHub().stamp()))
			worked[kind]++;
	}

	/** The queues. A proposal is in none and gets its place with the approval. */
	private static List<String> order(TigerTeamStore store, Set<String> of) {
		return tasks(store).stream().filter(t -> !t.closed() && !t.status.equals("PROPOSED") && of.contains(t.taskId))
				.sorted(TigerTeamTasks.ORDER).map(t -> t.assignee + "/" + t.taskId)
				.sorted(java.util.Comparator.comparing(s -> s.split("/")[0])).toList();
	}

	@Test
	void everyTaskHasExactlyOneResult() {
		int carried = 0, kept = 0;
		for (int seed = 0; seed < 50; seed++) {
			var random = new Random(seed);
			var ids = new ArrayList<String>();
			working(store -> {
				for (int i = 0; i < 6; i++)
					ids.add(make(store, "lead", "t" + i, "assignee", i % 3 == 0 ? "alice" : ""));
				for (int i = 0; i < 10; i++)
					something(store, random, ids);
			});
			var there = new ArrayList<>(ids);
			for (int i = random.nextInt(25); i > 0; i--)
				something(lone, random, there);
			var here = new ArrayList<>(ids);
			for (int i = seed % 3 == 0 ? 0 : random.nextInt(12); i > 0; i--)
				something(hub, random, here);
			var before = tasks(hub);
			var theirs = tasks(lone);
			String at = "seed " + seed;
			String term = hub.replicaHead().term(), other = lone.replicaHead().term();
			if (theirs.stream().noneMatch(t -> other.equals(t.lastChange.termId())
					|| t.queueChange != null && other.equals(t.queueChange.termId())))
				continue;
			boolean busy = before.stream().anyMatch(t -> term.equals(t.lastChange.termId())
					|| t.queueChange != null && term.equals(t.queueChange.termId()));
			var order = order(hub, before.stream().map(t -> t.taskId).collect(Collectors.toSet()));
			merge();
			var after = tasks(hub).stream().collect(Collectors.toMap(t -> t.taskId, t -> t));

			// What changed here is as it was.
			for (var t : before) {
				if (!term.equals(t.lastChange.termId()))
					continue;
				var now = after.get(t.taskId);
				assertEquals(List.of(t.number, t.name, t.description, t.assignee, t.claim, t.result, t.dependsOn), List
						.of(now.number, now.name, now.description, now.assignee, now.claim, now.result, now.dependsOn),
						at);
				assertNull(now.carriedOver, at);
			}
			if (busy) {
				var same = before.stream().map(t -> t.taskId)
						.filter(id -> after.get(id).carriedOver == null && !after.get(id).closed())
						.collect(Collectors.toSet());
				assertEquals(order.stream().filter(s -> same.contains(s.split("/")[1])).toList(), order(hub, same), at);
			}
			// Every change there has one result, and what was carried over is the same work.
			var results = results(hub).stream().filter(r -> r.key().startsWith("T:")).toList();
			var changed = theirs.stream().filter(t -> other.equals(t.lastChange.termId())).toList();
			assertEquals(changed.stream().map(t -> "T:" + other + ":" + t.lastChange.taskRevision() + ":" + t.taskId)
					.sorted().toList(), results.stream().map(CarriedItem::key).sorted().toList(), at);
			for (var t : changed) {
				var result = results.stream().filter(r -> r.key().endsWith(t.taskId)).findFirst().orElseThrow();
				if (result.outcome().equals(CarriedItems.CARRIED)) {
					carried++;
					var now = after.get(t.taskId);
					assertEquals(List.of(t.name, t.description, t.dependsOn, t.closed(), t.progress),
							List.of(now.name, now.description, now.dependsOn, now.closed(), now.progress), at);
				} else
					kept++;
			}
			// Everything is as if somebody had done it here.
			assertEquals(after.size(), after.values().stream().map(t -> t.number).distinct().count(), at);
			var busyAgents = after.values().stream().filter(t -> t.status.equals("IN_PROGRESS")).map(Task::holder)
					.toList();
			assertEquals(busyAgents.stream().distinct().toList(), busyAgents, at);
			for (var t : after.values()) {
				assertEquals(term, t.lastChange.termId().equals(other) ? "a foreign mark" : term, at);
				assertTrue(t.queueChange == null || !t.queueChange.termId().equals(other), at);
				assertEquals(t.status.equals("IN_PROGRESS"),
						t.held() && !"AGENT".equals(t.blockedBy) && !t.status.equals("BLOCKED"), at + t.status);
				if (t.status.equals("READY"))
					assertTrue(t.dependsOn.stream()
							.allMatch(id -> after.containsKey(id) && after.get(id).status.equals("DONE")), at);
			}
			long next = task(hub, make(hub, "next")).number;
			assertTrue(after.values().stream().allMatch(t -> t.number < next), at);
			// Nothing comes a second time.
			long last = hub.globalLastEventSeq();
			worker(lone, hub).tick();
			assertEquals(last, hub.globalLastEventSeq(), at);
			assertEquals(changed.isEmpty() && kind(hub, CarriedTasks.REPORT).isEmpty() ? 0 : 1,
					kind(hub, CarriedTasks.REPORT).size(), at);
		}
		assertTrue(carried > 50 && kept > 10, carried + " " + kept);
		assertTrue(IntStream.of(worked).allMatch(n -> n > 5), java.util.Arrays.toString(worked));
	}

	// ── Everything ─────────────────────────────────────────────────────────

	@Test
	void everyItemHasExactlyOneResult() {
		for (int seed = 0; seed < 6; seed++) {
			var random = new Random(seed);
			apart(store -> IntStream.range(0, 6).forEach(i -> write(store, "lead", "d" + i + ".md", "base")));
			var expected = new HashSet<Long>();
			for (var store : List.of(lone, hub)) {
				var roots = new ArrayList<Long>();
				for (int i = 0; i < 60; i++) {
					String doc = "d" + random.nextInt(9) + ".md";
					boolean exists = documents(store).containsKey(doc);
					switch (random.nextInt(5)) {
					case 0, 1 -> {
						Long root = roots.isEmpty() || random.nextBoolean() ? null
								: roots.get(random.nextInt(roots.size()));
						long seq = post(store, random.nextBoolean() ? "alice" : "bob", "CHAT", "m" + random.nextInt(30),
								root).seq();
						roots.add(seq);
						if (store == lone)
							expected.add(seq);
					}
					case 2 -> write(store, "lead", doc, "text " + random.nextInt(4));
					case 3 -> {
						if (exists)
							store.deleteDocument(CH, doc, "lead");
					}
					default -> {
						if (exists)
							store.setDocumentPermissions(CH, doc, "lead", null, random.nextBoolean() ? "NONE" : "READ",
									null, false);
					}
					}
				}
			}
			var before = events(hub, CH);
			var texts = documents(hub).keySet().stream().collect(Collectors.toMap(n -> n, n -> text(hub, n)));
			merge();
			// The present history is still there, unchanged.
			assertEquals(before, events(hub, CH).subList(0, before.size()));
			var messages = results(hub).stream().filter(r -> r.key().startsWith("M:")).toList();
			assertEquals(expected, messages.stream().map(r -> Long.valueOf(r.key().replaceFirst(".*:", "")))
					.collect(Collectors.toSet()));
			assertEquals(expected.size(), messages.size());
			var updated = results(hub).stream()
					.filter(r -> r.key().startsWith("D:") && r.outcome().equals(CarriedItems.CARRIED))
					.map(r -> hub.fromJson(r.target()).get("name").toString()).collect(Collectors.toSet());
			texts.forEach((name, text) -> {
				if (!updated.contains(name))
					assertEquals(text, text(hub, name), name);
			});
			assertEquals(results(hub).size(), results(hub).stream().map(CarriedItem::key).distinct().count());
			summary(hub);
			int jobs = results(hub).size();
			worker(lone, hub).tick();
			assertEquals(jobs, results(hub).size());
		}
	}
}
