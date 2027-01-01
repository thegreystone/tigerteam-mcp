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

import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpServer;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.DisabledOnOs;
import org.junit.jupiter.api.condition.EnabledIfEnvironmentVariable;
import org.junit.jupiter.api.condition.OS;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.node.ArrayNode;
import tools.jackson.databind.node.ObjectNode;

import java.io.ByteArrayOutputStream;
import java.io.File;
import java.io.IOException;
import java.io.PrintStream;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.attribute.PosixFilePermissions;
import java.util.ArrayList;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.TimeUnit;
import java.util.function.BooleanSupplier;
import java.util.stream.IntStream;

import static org.junit.jupiter.api.Assertions.*;
import static se.hirt.mcp.tigerteam.WatchMcpClient.JSON;

/** Runs the adapter against a loopback gateway and a Codex child that follows a script. */
class TigerTeamCodexWatchTest {
	@TempDir
	Path temp;
	private Path work, fake, state, locks;
	private HttpServer gateway;
	private String endpoint;
	private final List<ObjectNode> events = new CopyOnWriteArrayList<>();
	private volatile boolean refuse, outage, holdStatus;
	private volatile String cluster = "cluster", database = "db-a";
	private volatile long polled;
	private volatile Long resets;
	private volatile long resetAfter;
	// For each poll, whether it named a count of resets.
	private final List<Boolean> known = new CopyOnWriteArrayList<>();
	private final ByteArrayOutputStream stderr = new ByteArrayOutputStream();
	private CodexApprovals.Callback approvals;

	@BeforeEach
	void start() throws IOException {
		temp = temp.toRealPath();
		work = Files.createDirectory(temp.resolve("work space"));
		fake = Files.createDirectory(temp.resolve("fake"));
		state = temp.resolve("private").resolve("codex.json");
		locks = temp.resolve("locks");
		Files.writeString(fake.resolve("state-path"), state.toString());
		gateway = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
		gateway.setExecutor(task -> Thread.startVirtualThread(task));
		gateway.createContext("/mcp", this::respond);
		gateway.start();
		endpoint = "http://127.0.0.1:" + gateway.getAddress().getPort() + "/mcp";
	}

	@AfterEach
	void stop() {
		gateway.stop(0);
	}

	private void respond(HttpExchange ex) throws IOException {
		try (ex) {
			if (!"POST".equals(ex.getRequestMethod())) {
				ex.sendResponseHeaders(204, -1);
				return;
			}
			if (refuse || outage) {
				ex.sendResponseHeaders(refuse ? 403 : 503, -1);
				return;
			}
			JsonNode rpc = JSON.readTree(ex.getRequestBody().readAllBytes());
			String method = rpc.path("method").asString();
			if (method.startsWith("notifications/")) {
				ex.sendResponseHeaders(202, -1);
				return;
			}
			Object result = Map.of("protocolVersion", "2025-06-18");
			if (method.equals("initialize")) {
				ex.getResponseHeaders().add("Mcp-Session-Id", "s");
			} else {
				JsonNode args = rpc.path("params").path("arguments");
				Object inner = switch (rpc.path("params").path("name").asString()) {
				case "getClusterStatus" -> {
					while (holdStatus)
						pause();
					ObjectNode status = JSON.createObjectNode().put("nodeId", "n").put("mode", "HUB").put("epoch", 1)
							.put("protocolVersion", 2).put("clusterId", cluster);
					if (resets != null)
						status.put("historyResets", resets);
					if (database != null)
						status.put("storageInstanceId", database);
					yield status;
				}
				case "listChannels" -> Map.of("channels",
						List.of(Map.of("name", "team", "coordinatorId", "boss", "lastEventSeq", tail())));
				default -> page(args);
				};
				result = Map.of("content", List.of(Map.of("type", "text", "text", JSON.writeValueAsString(inner))));
			}
			byte[] bytes = JSON.writeValueAsBytes(Map.of("jsonrpc", "2.0", "id", rpc.get("id"), "result", result));
			ex.getResponseHeaders().add("Content-Type", "application/json");
			ex.sendResponseHeaders(200, bytes.length);
			ex.getResponseBody().write(bytes);
		}
	}

	private long tail() {
		return events.isEmpty() ? 0 : events.getLast().path("seq").asLong();
	}

	private ObjectNode page(JsonNode args) {
		long after = args.path("afterSeq").asLong();
		known.add(args.has("knownResets"));
		for (int i = 0; args.has("timeoutSeconds") && i < 10 && tail() <= after; i++)
			pause();
		ObjectNode page = JSON.createObjectNode().put("channel", "team").put("afterSeq", after);
		var list = page.putArray("events");
		if (resets != null) {
			page.put("historyResets", resets);
			if (args.path("knownResets").asLong(resets) < resets && after > resetAfter)
				return page.put("historyReset", true).put("historyResetAfterSeq", resetAfter).put("lastSeq", after)
						.put("count", 0);
		}
		long last = after;
		for (ObjectNode event : events)
			if (event.path("seq").asLong() > after && list.size() < 4) {
				list.add(event);
				last = event.path("seq").asLong();
			}
		polled = Math.max(polled, after);
		return page.put("lastSeq", last).put("count", list.size());
	}

	private static void pause() {
		try {
			Thread.sleep(10);
		} catch (InterruptedException ex) {
			Thread.currentThread().interrupt();
		}
	}

	private void event(long seq, String actor) {
		ObjectNode e = JSON.createObjectNode().put("channel", "team").put("seq", seq).put("type", "MESSAGE_POSTED")
				.put("actorId", actor).put("createdAt", "2026-01-01T00:00:00Z");
		e.putObject("details").put("subject", "Task " + seq).put("body", "PRIVATE BODY");
		e.putArray("mentions").add("codex");
		events.add(e);
	}

	private static String java() {
		return Path.of(System.getProperty("java.home"), "bin",
				System.getProperty("os.name").startsWith("Windows") ? "java.exe" : "java").toString();
	}

	private List<String> fakeArguments() throws Exception {
		Set<String> path = new LinkedHashSet<>();
		for (Class<?> c : List.of(FakeCodex.class, tools.jackson.databind.ObjectMapper.class,
				tools.jackson.core.JsonParser.class, com.fasterxml.jackson.annotation.JsonInclude.class))
			path.add(Path.of(c.getProtectionDomain().getCodeSource().getLocation().toURI()).toString());
		return List.of("-XX:TieredStopAtLevel=1", "-cp", String.join(File.pathSeparator, path),
				FakeCodex.class.getName(), fake.toString());
	}

	private String[] arguments(String ... more) {
		List<String> args = new ArrayList<>(List.of("--watch", "--codex", "--state", state.toString(), "--codex-bin",
				java(), "--workspace", work.toString(), "--channel", "team", "--agent", "codex", "--cluster-id",
				"cluster", "--endpoint", endpoint, "--relevant-only", "--ignore-self"));
		args.addAll(List.of(more));
		return args.toArray(String[]::new);
	}

	private CompletableFuture<Integer> launch(String ... more) {
		return CompletableFuture.supplyAsync(
				() -> TigerTeamCodexWatch.run(arguments(more), new PrintStream(stderr, true), locks,
						assertDoesNotThrow(this::fakeArguments), approvals),
				r -> Thread.ofPlatform().daemon().start(r));
	}

	private int finish(CompletableFuture<Integer> run) {
		return assertDoesNotThrow(() -> run.get(30, TimeUnit.SECONDS), stderr::toString);
	}

	/** Ends a healthy adapter: the gateway refuses it, and a running turn is waited for. */
	private void shutDown(CompletableFuture<Integer> run) {
		refuse = true;
		assertEquals(5, finish(run), stderr::toString);
		refuse = false;
	}

	private void await(BooleanSupplier condition) {
		long end = System.nanoTime() + TimeUnit.SECONDS.toNanos(30);
		while (!condition.getAsBoolean()) {
			assertTrue(System.nanoTime() < end, () -> "Timed out. " + stderr);
			pause();
		}
	}

	private int reconcile(String decision, String id) {
		return TigerTeamCodexWatch.run(new String[] {"--watch", "--codex", "--state", state.toString(), decision, id},
				new PrintStream(stderr, true));
	}

	private void script(String script) throws IOException {
		Files.writeString(fake.resolve("script"), script);
	}

	private JsonNode saved() {
		return assertDoesNotThrow(
				() -> Files.exists(state) ? JSON.readTree(Files.readAllBytes(state)) : JSON.createObjectNode());
	}

	private List<JsonNode> sent(String method) {
		return assertDoesNotThrow(() -> Files.exists(fake.resolve("log")) ? Files.readAllLines(fake.resolve("log"))
				.stream().map(JSON::readTree).filter(m -> m.path("method").asString("").equals(method)).toList()
				: List.of());
	}

	private static JsonNode output(JsonNode turnStart) {
		return JSON.readTree(turnStart.path("params").path("toolOutput").path("output").asString());
	}

	private static List<String> seqs(JsonNode batch) {
		return batch.path("events").valueStream().map(e -> e.path("seq").asString()).toList();
	}

	private boolean settledThrough(long seq) {
		if (!Files.exists(state))
			return false;
		JsonNode s = saved();
		return s.path("scannedSeq").asString().equals(Long.toString(seq)) && s.path("pending").isEmpty();
	}

	@Test
	void quietPagesStartNoTurnAndABurstStartsOne() throws IOException {
		for (int i = 1; i <= 400; i++)
			event(i, "codex");
		var run = launch("--after", "0", "--create-thread");
		await(() -> polled >= 400);
		assertEquals(0, sent("turn/start").size());
		assertEquals("0", saved().path("emittedThrough").asString());
		event(401, "boss");
		await(() -> settledThrough(401));
		shutDown(run);
		assertEquals(1, sent("turn/start").size());
		JsonNode params = sent("turn/start").getFirst().path("params"), batch = output(sent("turn/start").getFirst());
		assertTrue(params.path("input").isArray() && params.path("input").isEmpty());
		assertEquals("0", batch.path("afterSeq").asString());
		assertEquals("2026-01-01T00:00:00Z", batch.path("events").path(0).path("createdAt").asString());
		assertFalse(batch.has("historyResets"));
		assertEquals("401", batch.path("lastSeq").asString());
		assertEquals(List.of("401"), seqs(batch));
		assertTrue(batch.path("deliveryId").asString().startsWith("d-"));
		// The state was on disk before Codex got the request.
		JsonNode then = JSON.readTree(Files.readAllLines(fake.resolve("states")).getFirst());
		assertEquals("dispatching", then.path("inFlight").path("phase").asString());
		assertEquals(batch.path("deliveryId"), then.path("inFlight").path("deliveryId"));
		assertEquals(TigerTeamCodexWatch.INSTRUCTIONS,
				sent("thread/start").getFirst().path("params").path("developerInstructions").asString());
		assertFalse(Files.readString(state).contains("PRIVATE") || stderr.toString().contains("PRIVATE"));
		if (!System.getProperty("os.name").startsWith("Windows"))
			assertEquals("rw-------", PosixFilePermissions.toString(Files.getPosixFilePermissions(state)));
	}

	@Test
	void resumeContinuesWithoutRepeating() {
		event(1, "boss");
		var run = launch("--after", "0", "--create-thread");
		await(() -> settledThrough(1));
		shutDown(run);
		event(2, "boss");
		run = launch("--resume");
		await(() -> settledThrough(2));
		shutDown(run);
		assertEquals(List.of(List.of("1"), List.of("2")),
				sent("turn/start").stream().map(t -> seqs(output(t))).toList());
		assertEquals(1, sent("thread/start").size());
		assertEquals(saved().path("thread").path("id"),
				sent("thread/resume").getFirst().path("params").path("threadId"));
	}

	@Test
	void anUnusedThreadIsReplacedAfterARestart() {
		var run = launch("--after", "0", "--create-thread");
		await(() -> Files.exists(state));
		shutDown(run);
		JsonNode first = saved().path("thread").path("id");
		event(1, "boss");
		run = launch("--resume");
		await(() -> settledThrough(1));
		shutDown(run);
		assertNotEquals(first, saved().path("thread").path("id"));
		assertEquals(2, sent("thread/start").size());
		assertEquals(1, sent("turn/start").size());
	}

	@Test
	void arrivalsDuringATurnWaitAndShareTheNextOne() throws IOException {
		script("hold");
		event(1, "boss");
		var run = launch("--after", "0", "--create-thread");
		await(() -> sent("turn/start").size() == 1);
		for (int i = 2; i <= 9; i++) {
			event(i, "boss");
			long seq = i;
			await(() -> saved().path("scannedSeq").asString().equals(Long.toString(seq)));
		}
		assertEquals(1, sent("turn/start").size());
		script("ok");
		await(() -> settledThrough(9));
		shutDown(run);
		assertEquals(2, sent("turn/start").size());
		JsonNode batch = output(sent("turn/start").getLast());
		assertEquals(List.of("2", "3", "4", "5", "6", "7", "8", "9"), seqs(batch));
		assertEquals("1", batch.path("afterSeq").asString());
		assertEquals("9", batch.path("lastSeq").asString());
	}

	@Test
	void aThreadThatIsBusyWithSomethingElseIsLeftAlone() throws IOException {
		script("busy");
		event(1, "boss");
		var run = launch("--after", "0", "--create-thread");
		await(() -> settledThrough(1));
		event(2, "boss");
		event(3, "boss");
		await(() -> saved().path("scannedSeq").asString().equals("3"));
		for (int i = 0; i < 20; i++) {
			assertTrue(saved().path("inFlight").isNull());
			pause();
		}
		script("ok");
		await(() -> settledThrough(3));
		shutDown(run);
		assertEquals(List.of("2", "3"), seqs(output(sent("turn/start").getLast())));
	}

	@Test
	void aFullQueuePausesTheScanAndLosesNothing() throws IOException {
		script("hold");
		int count = 300;
		for (int i = 1; i <= count; i++)
			event(i, "boss");
		var run = launch("--after", "0", "--create-thread");
		await(() -> stderr.toString().contains("the queue is full"));
		assertEquals(Integer.toString(CodexDeliveryState.MAX_HEADERS), saved().path("scannedSeq").asString());
		script("ok");
		await(() -> settledThrough(count));
		shutDown(run);
		assertEquals(IntStream.rangeClosed(1, count).mapToObj(Integer::toString).toList(),
				sent("turn/start").stream().flatMap(t -> seqs(output(t)).stream()).toList());
	}

	@Test
	void aThreadOfAnotherWorkspaceIsRefused() throws IOException {
		ObjectNode history = JSON.createObjectNode();
		history.putObject("thread").put("id", "thr").put("cwd", temp.toString()).putObject("status").put("type",
				"idle");
		history.putArray("turns");
		Files.write(fake.resolve("history.json"), JSON.writeValueAsBytes(history));
		event(1, "boss");
		assertEquals(6, finish(launch("--after", "0", "--thread", "thr")), stderr::toString);
		assertFalse(Files.exists(state));
		assertEquals(0, sent("turn/start").size());
		((ObjectNode) history.path("thread")).put("cwd", work.toString());
		Files.write(fake.resolve("history.json"), JSON.writeValueAsBytes(history));
		var run = launch("--after", "0", "--thread", "thr");
		await(() -> settledThrough(1));
		shutDown(run);
	}

	/** A state with waiting events and nothing in flight. */
	private void eventsWait(int count) throws IOException {
		script("refuse");
		event(1, "boss");
		assertEquals(6, finish(launch("--after", "0", "--create-thread")), stderr::toString);
		ObjectNode doc = (ObjectNode) saved();
		JsonNode batch = doc.path("pending").path(0).deepCopy();
		var pending = doc.putArray("pending");
		for (int i = 1; i <= count; i++) {
			ObjectNode next = (ObjectNode) batch.deepCopy();
			next.put("afterSeq", Integer.toString(i - 1)).put("lastSeq", Integer.toString(i));
			((ObjectNode) next.path("events").path(0)).put("seq", Integer.toString(i));
			pending.add(next);
			if (i > 1)
				event(i, "boss");
		}
		doc.put("scannedSeq", Integer.toString(count)).put("emittedThrough", Integer.toString(count)).put("pinned", 0);
		Files.write(state, JSON.writeValueAsBytes(doc));
		script("ok");
	}

	@ParameterizedTest
	@ValueSource(ints = {1, CodexDeliveryState.MAX_HEADERS})
	void savedEventsWaitUntilTheGatewayIsConfirmed(int count) throws IOException {
		eventsWait(count);
		JsonNode before = saved().path("pending");
		int turns = sent("turn/start").size();
		// Another cluster answers at the old address, and it takes its time.
		cluster = "other";
		holdStatus = true;
		int threads = stderr.toString().split("using Codex thread", -1).length;
		var run = launch("--resume");
		await(() -> stderr.toString().split("using Codex thread", -1).length > threads);
		for (int i = 0; i < 30; i++)
			pause();
		assertEquals(turns, sent("turn/start").size());
		holdStatus = false;
		assertEquals(6, finish(run), stderr::toString);
		cluster = "cluster";
		refuse = true;
		assertEquals(5, finish(launch("--resume")), stderr::toString);
		refuse = false;
		assertEquals(turns, sent("turn/start").size());
		assertEquals(before, saved().path("pending"));
		// The right one, with one more event.
		event(count + 1, "boss");
		run = launch("--resume");
		await(() -> settledThrough(count + 1));
		shutDown(run);
		assertEquals(IntStream.rangeClosed(1, count + 1).mapToObj(Integer::toString).toList(),
				sent("turn/start").stream().skip(turns).flatMap(t -> seqs(output(t)).stream()).toList());
	}

	/** Without the thread. One that had no turn yet is replaced at every start. */
	private JsonNode positionAndQueue() {
		ObjectNode doc = (ObjectNode) saved();
		doc.remove("thread");
		return doc;
	}

	/**
	 * The server at the address changes its database. Both count one reset, and the numbers
	 * overlap.
	 */
	@Test
	void anotherDatabaseStopsTheAdapterUntilTheOperatorChoosesAPosition() throws IOException {
		resets = 1L;
		resetAfter = 100;
		script("refuse");
		event(110, "boss");
		event(125, "codex");
		assertEquals(6,
				finish(launch("--after", "105", "--history-resets", "1", "--storage-id", "db-a", "--create-thread")));
		script("ok");
		// Scan to 125 on the first database, without sending what waits.
		ObjectNode doc = (ObjectNode) saved();
		Files.write(state, JSON.writeValueAsBytes(doc.put("scannedSeq", "125")));
		JsonNode before = positionAndQueue();
		int turns = sent("turn/start").size();
		database = "db-b";
		events.clear();
		event(112, "boss");
		event(130, "codex");
		for (String missing : new String[] {"db-b", null}) {
			database = missing;
			assertEquals(6, finish(launch("--resume")), stderr::toString);
			assertEquals(before, positionAndQueue());
		}
		assertTrue(stderr.toString().contains("db-b instead of db-a"), stderr::toString);
		database = "db-b";
		// A position for yet another database changes nothing.
		assertEquals(6, finish(launch("--resume", "--after", "100", "--history-resets", "1", "--storage-id", "db-c")));
		assertEquals(before, positionAndQueue());
		assertEquals(turns, sent("turn/start").size());
		var run = launch("--resume", "--after", "100", "--history-resets", "1", "--storage-id", "db-b");
		await(() -> settledThrough(130));
		shutDown(run);
		assertEquals(List.of(List.of("110"), List.of("112")),
				sent("turn/start").stream().skip(turns).map(t -> seqs(output(t))).toList());
		assertEquals("db-b", saved().path("storageInstanceId").asString());
		JsonNode audit = saved().path("audit").path(0);
		assertEquals("rebase", audit.path("decision").asString());
		assertEquals("db-a", audit.path("storageInstanceId").asString());
		assertEquals("125", audit.path("scannedSeq").asString());
		assertEquals("db-b", audit.path("to").path("storageInstanceId").asString());
		assertEquals("100", audit.path("to").path("scannedSeq").asString());
	}

	@ParameterizedTest
	@ValueSource(booleans = {false, true})
	void aDatabaseThatChangesDuringTheRunStopsTheScan(boolean afterAnOutage) throws IOException {
		event(1, "boss");
		var run = launch("--after", "0", "--create-thread");
		await(() -> settledThrough(1));
		if (afterAnOutage) {
			outage = true;
			await(() -> stderr.toString().contains("gateway unavailable"));
		}
		database = "db-b";
		event(2, "boss");
		outage = false;
		assertEquals(6, finish(run), stderr::toString);
		assertEquals("1", saved().path("scannedSeq").asString());
		assertEquals("db-a", saved().path("storageInstanceId").asString());
		assertEquals(1, sent("turn/start").size());
	}

	@Test
	void anOpenDeliveryComesBeforeANewPosition() throws IOException {
		crashAfterTheTurn("turn-1");
		JsonNode before = saved();
		assertEquals(6, finish(launch("--resume", "--after", "0", "--history-resets", "0", "--storage-id", "db-a")));
		assertEquals(before, saved());
		assertTrue(stderr.toString().contains("still open"));
	}

	@Test
	void aGatewayThatDoesNotNameItsDatabaseIsRefused() {
		database = null;
		event(1, "boss");
		assertEquals(6, finish(launch("--after", "0", "--create-thread")), stderr::toString);
		assertTrue(stderr.toString().contains("needs an upgrade"));
		assertEquals(0, sent("turn/start").size());
	}

	@Test
	void aNewPositionIsSavedOnlyOnceTheGatewayAnswers() throws IOException {
		event(1, "boss");
		var run = launch("--after", "0", "--create-thread");
		await(() -> settledThrough(1));
		shutDown(run);
		JsonNode before = saved();
		assertEquals(2, finish(launch("--resume", "--history-resets", "0", "--storage-id", "db-a")));
		event(5, "boss");
		event(7, "boss");
		outage = true;
		run = launch("--resume", "--after", "5", "--history-resets", "0", "--storage-id", "db-a");
		await(() -> stderr.toString().contains("gateway unavailable"));
		assertEquals(before, saved());
		outage = false;
		await(() -> settledThrough(7));
		shutDown(run);
		assertEquals(List.of("7"), seqs(output(sent("turn/start").getLast())));
	}

	@Test
	void aCountWithoutItsDatabaseIsNotUsed() throws IOException {
		resets = 1L;
		resetAfter = 3;
		event(4, "boss");
		event(9, "codex");
		var run = launch("--after", "9", "--history-resets", "1", "--create-thread");
		await(() -> known.size() > 0);
		shutDown(run);
		assertFalse(known.getFirst());
	}

	@Test
	void anUnusedThreadIsKeptWhenCodexRefusesItForAnotherReason() throws IOException {
		var run = launch("--after", "0", "--create-thread");
		await(() -> Files.exists(state));
		shutDown(run);
		JsonNode before = saved();
		script("thread-in-use");
		assertEquals(6, finish(launch("--resume")), stderr::toString);
		assertEquals(before, saved());
		assertEquals(1, sent("thread/start").size());
	}

	/** Leaves a delivery open, as after a crash, although its turn completed. */
	private ObjectNode crashAfterTheTurn(String turnId) throws IOException {
		event(1, "boss");
		script("die-completed");
		assertEquals(8, finish(launch("--after", "0", "--create-thread")), stderr::toString);
		script("ok");
		ObjectNode doc = (ObjectNode) saved();
		if (turnId == null)
			((ObjectNode) doc.path("inFlight")).put("phase", "dispatching").putNull("turnId");
		else
			((ObjectNode) doc.path("inFlight")).put("turnId", turnId);
		Files.write(state, JSON.writeValueAsBytes(doc));
		return doc;
	}

	@Test
	void withoutATurnIdTheDeliveryIdSettles() throws IOException {
		crashAfterTheTurn(null);
		// The newest turn is not ours.
		ObjectNode history = history();
		((ArrayNode) history.path("turns")).addObject().put("id", "turn-later").put("status", "failed")
				.putArray("items");
		Files.write(fake.resolve("history.json"), JSON.writeValueAsBytes(history));
		var run = launch("--resume");
		await(() -> settledThrough(1));
		shutDown(run);
		assertEquals(1, sent("turn/start").size());
	}

	private ObjectNode history() throws IOException {
		return (ObjectNode) JSON.readTree(Files.readAllBytes(fake.resolve("history.json")));
	}

	@Test
	void anAcceptedTurnWithoutTheEventsDoesNotSettle() throws IOException {
		crashAfterTheTurn("turn-1");
		ObjectNode history = history();
		((ObjectNode) history.path("turns").path(0)).putArray("items");
		Files.write(fake.resolve("history.json"), JSON.writeValueAsBytes(history));
		assertEquals(8, finish(launch("--resume")), stderr::toString);
		assertEquals("paused", saved().path("inFlight").path("phase").asString());
		assertEquals(1, saved().path("pending").size());
	}

	@Test
	void anotherTurnWithTheSameDeliveryIdDoesNotSettleIt() throws IOException {
		ObjectNode before = crashAfterTheTurn("turn-other");
		assertEquals(8, finish(launch("--resume")), stderr::toString);
		assertEquals("paused", saved().path("inFlight").path("phase").asString());
		assertEquals(before.path("pending"), saved().path("pending"));
		assertEquals(1, sent("turn/start").size());
	}

	@Test
	void anUnreportedHistoryResetIsRememberedAcrossARestart() throws IOException {
		var run = launch("--after", "0", "--create-thread");
		await(() -> Files.exists(state));
		shutDown(run);
		// As after going back to an earlier number, and a quiet page.
		ObjectNode earlier = (ObjectNode) saved();
		Files.write(state, JSON.writeValueAsBytes(earlier.put("reset", true)));
		event(1, "boss");
		run = launch("--resume");
		await(() -> settledThrough(1));
		shutDown(run);
		assertTrue(output(sent("turn/start").getFirst()).path("historyReset").asBoolean());
		assertFalse(saved().path("reset").asBoolean());
	}

	@Test
	void aFailingGatewayStillLetsTheTurnFinish() throws IOException {
		script("hold");
		event(1, "boss");
		var run = launch("--after", "0", "--create-thread");
		await(() -> saved().path("inFlight").path("phase").asString("").equals("accepted"));
		refuse = true;
		await(() -> stderr.toString().contains("Waiting for the running turn"));
		assertFalse(run.isDone());
		script("ok");
		assertEquals(5, finish(run));
		assertTrue(settledThrough(1));
	}

	@Test
	void waitingEventsAreNotSentDuringAnOutage() throws IOException {
		script("hold");
		event(1, "boss");
		var run = launch("--after", "0", "--create-thread");
		await(() -> sent("turn/start").size() == 1);
		event(2, "boss");
		await(() -> saved().path("pending").size() == 2);
		outage = true;
		await(() -> stderr.toString().contains("gateway unavailable"));
		script("ok");
		await(() -> saved().path("pending").size() == 1);
		for (int i = 0; i < 30; i++)
			pause();
		assertEquals(1, sent("turn/start").size());
		assertTrue(saved().path("inFlight").isNull());
		outage = false;
		await(() -> settledThrough(2));
		shutDown(run);
		assertEquals(2, sent("turn/start").size());
	}

	@Test
	void notificationsBeforeTheReplyCount() throws IOException {
		script("early");
		event(1, "boss");
		var run = launch("--after", "0", "--create-thread");
		await(() -> settledThrough(1));
		shutDown(run);
	}

	@Test
	void aTurnThatCompletedBeforeTheCrashIsNotRepeated() throws IOException {
		script("die-completed");
		event(1, "boss");
		assertEquals(8, finish(launch("--after", "0", "--create-thread")));
		assertEquals("accepted", saved().path("inFlight").path("phase").asString());
		script("ok");
		var run = launch("--resume");
		await(() -> settledThrough(1));
		shutDown(run);
		assertEquals(1, sent("turn/start").size());
	}

	@ParameterizedTest
	@ValueSource(strings = {"die-unseen", "die-before-reply", "die-running", "fail", "no-output"})
	void anUncertainDeliveryWaitsForTheOperator(String script) throws IOException {
		event(1, "boss");
		var run = launch("--after", "0", "--create-thread");
		await(() -> settledThrough(1));
		shutDown(run);
		script(script);
		event(2, "boss");
		event(3, "boss");
		assertEquals(8, finish(launch("--resume")), stderr::toString);
		script("ok");
		if (script.startsWith("die"))
			assertNotEquals("paused", saved().path("inFlight").path("phase").asString());
		assertEquals(8, finish(launch("--resume")), stderr::toString);
		JsonNode before = saved();
		String id = before.path("inFlight").path("deliveryId").asString();
		assertEquals("paused", before.path("inFlight").path("phase").asString());
		assertTrue(stderr.toString().contains(id) && stderr.toString().contains("events 2,3"), stderr::toString);
		// Paused means that Codex is not started again.
		int starts = sent("initialize").size();
		assertEquals(8, finish(launch("--resume")));
		assertEquals(starts, sent("initialize").size());
		assertEquals(2, sent("turn/start").size());

		assertEquals(6, reconcile("--reconcile-retry", "d-wrong"));
		assertEquals(before, saved());
		assertEquals(0, reconcile("--reconcile-retry", id));
		assertEquals(before.path("pending"), saved().path("pending"));
		assertEquals("retry", saved().path("audit").path(0).path("decision").asString());
		assertEquals(6, reconcile("--reconcile-drop", id));
		run = launch("--resume");
		await(() -> settledThrough(3));
		shutDown(run);
		JsonNode again = output(sent("turn/start").getLast());
		assertEquals(List.of("2", "3"), seqs(again));
		assertNotEquals(id, again.path("deliveryId").asString());
	}

	@Test
	void droppingKeepsLaterArrivals() throws IOException {
		script("hold");
		event(1, "boss");
		var run = launch("--after", "0", "--create-thread");
		await(() -> sent("turn/start").size() == 1);
		event(2, "boss");
		await(() -> saved().path("pending").size() == 2);
		script("fail");
		// The held turn ends normally. The next one fails.
		assertEquals(8, finish(run), stderr::toString);
		event(3, "boss");
		String id = saved().path("inFlight").path("deliveryId").asString();
		assertEquals(0, reconcile("--reconcile-drop", id));
		JsonNode audit = saved().path("audit").path(0);
		assertEquals("drop", audit.path("decision").asString());
		assertEquals("2", audit.path("events").path(0).asString());
		assertEquals("2", saved().path("scannedSeq").asString());
		script("ok");
		run = launch("--resume");
		await(() -> settledThrough(3));
		shutDown(run);
		assertEquals(List.of("3"), seqs(output(sent("turn/start").getLast())));
	}

	@Test
	void aRefusedRequestKeepsTheQueue() throws IOException {
		script("refuse");
		event(1, "boss");
		assertEquals(6, finish(launch("--after", "0", "--create-thread")));
		assertTrue(saved().path("inFlight").isNull());
		assertEquals(1, saved().path("pending").size());
		assertFalse(stderr.toString().contains("PRIVATE"));
	}

	@Test
	void aHistoryResetIsScannedAgainAndSurvivesARestart() throws IOException {
		resets = 0L;
		for (int i = 1; i <= 6; i++)
			event(i, "boss");
		var run = launch("--after", "0", "--history-resets", "0", "--storage-id", "db-a", "--create-thread");
		await(() -> settledThrough(6));
		shutDown(run);
		assertEquals("0", saved().path("historyResets").asString());
		assertEquals("0", output(sent("turn/start").getFirst()).path("historyResets").asString());
		// Another history replaced everything after 3 while the adapter was down. It is shorter.
		resets = 1L;
		resetAfter = 3;
		events.removeIf(e -> e.path("seq").asLong() > 3);
		event(5, "boss");
		int before = sent("turn/start").size();
		run = launch("--resume");
		await(() -> settledThrough(5));
		shutDown(run);
		assertEquals("1", saved().path("historyResets").asString());
		JsonNode batch = output(sent("turn/start").get(before));
		assertEquals(List.of("5"), seqs(batch));
		assertTrue(batch.path("historyReset").asBoolean());
		assertEquals("3", batch.path("afterSeq").asString());
	}

	@Test
	void otherSettingsOrASecondOwnerAreRefused() {
		event(1, "boss");
		var run = launch("--after", "0", "--create-thread");
		await(() -> settledThrough(1));
		assertEquals(7, finish(launch("--resume")), stderr::toString);
		Path mine = state;
		String thread = saved().path("thread").path("id").asString();
		state = temp.resolve("private").resolve("other.json");
		assertEquals(7, finish(launch("--after", "0", "--thread", thread)), stderr::toString);
		assertFalse(Files.exists(state));
		state = mine;
		shutDown(run);
		JsonNode before = saved();
		assertEquals(6, finish(launch("--resume", "--event-types", "MESSAGE_POSTED")));
		assertEquals(2, finish(launch("--after", "0", "--create-thread")));
		assertEquals(before, saved());
	}

	@Test
	void invalidCommandsCreateNothing() {
		for (String[] more : List.of(new String[] {}, new String[] {"--after", "0"},
				new String[] {"--after", "0", "--create-thread", "--thread", "t"},
				new String[] {"--resume", "--after", "0"},
				new String[] {"--resume", "--after", "0", "--history-resets", "0"},
				new String[] {"--resume", "--after", "0", "--storage-id", "db"},
				new String[] {"--resume", "--create-thread"}, new String[] {"--resume", "--once"},
				new String[] {"--resume", "--max-wait", "3"}, new String[] {"--resume", "--reconcile-retry", "d"},
				new String[] {"--resume", "--resume"}))
			assertEquals(2, finish(launch(more)), () -> String.join(" ", more));
		state = work.resolve("sub").resolve("state.json");
		assertEquals(2, finish(launch("--after", "0", "--create-thread")));
		assertFalse(Files.exists(work.resolve("sub")));
		assertFalse(Files.exists(fake.resolve("log")));
		assertEquals(0,
				TigerTeamWatch.run(new String[] {"--watch", "--codex", "--help"}, null, new PrintStream(stderr, true)));
	}

	@Test
	void aDamagedStateIsLeftAlone() throws IOException {
		var run = launch("--after", "0", "--create-thread");
		await(() -> Files.exists(state));
		shutDown(run);
		String damaged = Files.readString(state).replace("scannedSeq", "scanned");
		Files.writeString(state, damaged);
		assertEquals(7, finish(launch("--resume")));
		assertEquals(damaged, Files.readString(state));
		Files.writeString(state, "");
		assertEquals(7, finish(launch("--resume")));
	}

	@Test
	@DisabledOnOs(OS.WINDOWS)
	void aStateThatCannotBeSavedStopsTheScan() throws IOException {
		var run = launch("--after", "0", "--create-thread");
		// The thread is saved first and the store of the first scan just after it: copy the state once both are in.
		await(() -> "db-a".equals(saved().path("storageInstanceId").asString("")));
		String before = Files.readString(state);
		Files.setPosixFilePermissions(state.getParent(), PosixFilePermissions.fromString("r-x------"));
		try {
			event(1, "boss");
			assertEquals(7, finish(run), stderr::toString);
			assertEquals(before, Files.readString(state));
			assertEquals(0, sent("turn/start").size());
		} finally {
			Files.setPosixFilePermissions(state.getParent(), PosixFilePermissions.fromString("rwx------"));
		}
		Files.setPosixFilePermissions(state, PosixFilePermissions.fromString("rw-r--r--"));
		assertEquals(7, finish(launch("--resume")));
	}

	private List<String> decisions() {
		return assertDoesNotThrow(() -> Files.exists(fake.resolve("log"))
				? Files.readAllLines(fake.resolve("log")).stream().map(JSON::readTree).filter(m -> !m.has("method"))
						.map(m -> m.path("result").path("decision").asString("")).toList()
				: List.of());
	}

	@Test
	void approvalsAreDeclinedWithoutABroker() throws IOException {
		script("command");
		event(1, "boss");
		var run = launch("--after", "0", "--create-thread");
		await(() -> settledThrough(1) && decisions().size() == 1);
		shutDown(run);
		assertEquals(List.of("decline"), decisions());
	}

	@Test
	void aBrokerCanAllowOneCallWhileTheTurnRuns() throws IOException {
		List<CodexApprovals.Request> asked = new CopyOnWriteArrayList<>();
		approvals = request -> {
			asked.add(request);
			return CompletableFuture
					.completedFuture(new CodexApprovals.Decision(CodexApprovals.Verdict.ALLOW_ONCE, null));
		};
		script("hold");
		event(1, "boss");
		var run = launch("--after", "0", "--create-thread");
		await(() -> sent("turn/start").size() == 1);
		script("ok");
		await(() -> settledThrough(1));
		script("file");
		event(2, "boss");
		await(() -> !decisions().isEmpty());
		shutDown(run);
		assertEquals(List.of("accept"), decisions());
		assertEquals(new CodexApprovals.FileChange(List.of(new CodexApprovals.Change("/w/a", "add", null, "hello\n"))),
				asked.getFirst().action());
		assertEquals(2, sent("turn/start").size());
	}

	@Test
	void theChannelCanAllowACommandAndAFileChange() throws IOException {
		Path data = temp.resolve("data");
		try (var server = new FakeApprovalServer(data, "n1", "team", "codex")) {
			script("command");
			event(1, "boss");
			var run = launch("--after", "0", "--create-thread", "--approvals", "--data-dir", data.toString(),
					"--approval-wait", "600");
			await(() -> !decisions().isEmpty() && settledThrough(1));
			server.result = "PENDING";
			script("file");
			event(2, "boss");
			await(() -> decisions().size() == 2 && settledThrough(2));
			shutDown(run);
			assertEquals(List.of("accept", "decline"), decisions());
			assertEquals(2, server.asked.size());
			JsonNode first = JSON.readTree(server.asked.getFirst());
			assertEquals("{\"command\":\"echo hi\"}", first.path("input").asString());
			assertEquals(600, first.path("waitSeconds").asInt());
			assertEquals(TigerTeamCodexWatch.INSTRUCTIONS + TigerTeamCodexWatch.APPROVALS,
					sent("thread/start").getFirst().path("params").path("developerInstructions").asString());
		}
	}

	@Test
	void anotherClusterCannotAllowACommand() throws IOException {
		Path data = temp.resolve("data");
		try (var other = new FakeApprovalServer(data, "n1", "team", "codex")) {
			other.cluster = "other";
			script("command");
			event(1, "boss");
			var run = launch("--after", "0", "--create-thread", "--approvals", "--data-dir", data.toString());
			await(() -> !decisions().isEmpty() && settledThrough(1));
			shutDown(run);
			assertEquals(List.of("decline"), decisions());
			assertEquals(List.of(), other.asked);
		}
	}

	@Test
	void theThreadRepeatsOnlyItsOwnAllowedAction() {
		String text = TigerTeamCodexWatch.APPROVALS.replaceAll("\\s+", " ");
		for (String rule : List.of("Do not try to get the same result in another way", "It is not a new task",
				"once, and only if all of this is true", "type is ACTION", "harness is codex",
				"requesterId is your agentId", "state is ALLOWED", "consumedAt is empty", "grantExpiresAt is not over",
				"exactly one that this thread tried and that was declined", "still assigned to you and not cancelled",
				"nothing of the action was done meanwhile", "In any other case, do not repeat it",
				"An allowed QUESTION is an answer and permits no command or file change"))
			assertTrue(text.contains(rule), rule);
	}

	@Test
	void withoutTheSessionTheChannelIsNotAsked() throws IOException {
		script("command");
		event(1, "boss");
		var run = launch("--after", "0", "--create-thread", "--approvals", "--data-dir",
				temp.resolve("data").toString(), "--on-unavailable", "local");
		await(() -> !decisions().isEmpty() && settledThrough(1));
		shutDown(run);
		assertEquals(List.of("decline"), decisions());
		assertTrue(stderr.toString().contains("Join the channel first"), stderr::toString);
	}

	@Test
	void approvalOptionsNeedTheirSwitchAndValidValues() {
		for (List<String> wrong : List.of(List.of("--approval-wait", "5"), List.of("--never-route", "x"),
				List.of("--data-dir", "/d"), List.of("--on-unavailable", "deny"),
				List.of("--approvals", "--approval-wait", "3601"), List.of("--approvals", "--approval-wait", "x"),
				List.of("--approvals", "--on-unavailable", "allow"), List.of("--approvals", "--never-route", "("),
				List.of("--approvals", "--approvals"))) {
			List<String> args = new ArrayList<>(List.of("--after", "0", "--create-thread"));
			args.addAll(wrong);
			assertEquals(2, finish(launch(args.toArray(String[]::new))), wrong::toString);
		}
		var parsed = TigerTeamCodexWatch.Options.parse(arguments("--resume", "--approvals", "--never-route", "a",
				"--never-route", "b", "--data-dir", temp.toString())).approvals();
		assertEquals(List.of("a", "b"), parsed.never().stream().map(Object::toString).toList());
		assertEquals(120, parsed.waitSeconds());
		assertFalse(parsed.local());
		assertNull(TigerTeamCodexWatch.Options.parse(arguments("--resume")).approvals());
		// The state must not be where the server keeps its data.
		assertEquals(2,
				finish(launch("--after", "0", "--create-thread", "--approvals", "--data-dir", temp.toString())));
		assertTrue(stderr.toString().contains("data directory"), stderr::toString);
	}

	/**
	 * Opt-in: the installed Codex with its own empty home and a model on loopback that always says
	 * "done". It costs nothing and does not touch the user's Codex configuration.
	 */
	@Test
	@EnabledIfEnvironmentVariable(named = "TIGERTEAM_TEST_CODEX", matches = ".+")
	void theInstalledCodexTakesTheEvents() throws Exception {
		List<String> asked = new CopyOnWriteArrayList<>();
		gateway.createContext("/v1", ex -> {
			try (ex) {
				String body = new String(ex.getRequestBody().readAllBytes(), StandardCharsets.UTF_8);
				if (!"POST".equals(ex.getRequestMethod())) {
					ex.sendResponseHeaders(404, -1);
					return;
				}
				asked.add(body);
				String text = """
						event: response.created
						data: {"type":"response.created","response":{"id":"r"}}

						event: response.output_item.done
						data: {"type":"response.output_item.done","output_index":0,"item":{"type":"message","role":"assistant","id":"m","content":[{"type":"output_text","text":"done"}]}}

						event: response.completed
						data: {"type":"response.completed","response":{"id":"r","usage":{"input_tokens":1,"output_tokens":1,"total_tokens":2}}}

						""";
				byte[] bytes = text.getBytes(StandardCharsets.UTF_8);
				ex.getResponseHeaders().add("Content-Type", "text/event-stream");
				ex.sendResponseHeaders(200, bytes.length);
				ex.getResponseBody().write(bytes);
			}
		});
		Path home = Files.createDirectory(temp.resolve("codex-home"));
		Files.writeString(home.resolve("config.toml"), """
				model = "fake"
				model_provider = "fake"
				[model_providers.fake]
				name = "fake"
				base_url = "%s"
				wire_api = "responses"
				request_max_retries = 0
				""".formatted(endpoint.replace("/mcp", "/v1")));
		// The child inherits the environment, so CODEX_HOME has to come through a small launcher.
		Path launcher = Files.writeString(temp.resolve("codex"), "#!/bin/sh\nCODEX_HOME='" + home + "' exec '"
				+ System.getenv("TIGERTEAM_TEST_CODEX") + "' app-server --listen stdio://\n");
		Files.setPosixFilePermissions(launcher, PosixFilePermissions.fromString("rwx------"));
		event(1, "boss");
		for (String[] start : List.of(new String[] {"--after", "0", "--create-thread"}, new String[] {"--resume"})) {
			List<String> args = new ArrayList<>(List.of(arguments(start)));
			args.set(args.indexOf("--codex-bin") + 1, launcher.toString());
			var run = CompletableFuture.supplyAsync(() -> TigerTeamCodexWatch.run(args.toArray(String[]::new),
					new PrintStream(stderr, true), locks, List.of(), null), r -> Thread.ofPlatform().daemon().start(r));
			long last = tail();
			await(() -> settledThrough(last) || run.isDone());
			shutDown(run);
			event(last + 1, "boss");
		}
		assertEquals(2, asked.size());
		assertTrue(asked.getFirst().contains("woken by the TigerTeam watcher"));
		assertTrue(asked.getLast().contains("Task 2"));
		System.out.println("Installed Codex: " + stderr.toString().lines().findFirst().orElse(""));
	}
}
