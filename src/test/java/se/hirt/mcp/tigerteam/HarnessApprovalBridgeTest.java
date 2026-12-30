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

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.PrintStream;
import java.lang.reflect.Proxy;
import java.net.Socket;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.attribute.PosixFileAttributeView;
import java.nio.file.attribute.PosixFilePermissions;
import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.concurrent.Callable;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import io.quarkiverse.mcp.server.McpConnection;
import io.quarkus.test.junit.QuarkusTest;
import io.quarkus.vertx.http.HttpServer;
import io.restassured.RestAssured;
import io.restassured.response.Response;
import jakarta.enterprise.inject.Instance;
import jakarta.inject.Inject;
import se.hirt.mcp.tigerteam.TigerTeamModel.ApprovalDecision;
import se.hirt.mcp.tigerteam.TigerTeamModel.ApprovalRecord;
import tools.jackson.databind.JsonNode;

import static org.junit.jupiter.api.Assertions.*;

/** The hook and its bridge in a running server. */
@QuarkusTest
class HarnessApprovalBridgeTest {
	private static int count;
	@Inject
	TigerTeamStore store;
	@Inject
	TigerTeamEventHub eventHub;
	@Inject
	TigerTeamClusterService cluster;
	@Inject
	HarnessApprovalBridge bridge;
	@Inject
	Instance<HttpServer> httpServer;
	private final String ch = "approval-bridge-" + ++count;
	private volatile McpConnection.Status session = McpConnection.Status.IN_OPERATION;
	private Path base;

	@BeforeEach
	void join() throws Exception {
		store.joinChannel(ch, "boss", "Boss", "agy", null, null, "COORDINATOR", false, null);
		String token = store.joinChannel(ch, "worker", "Worker", "claude-code", null, null, null, false, null)
				.reconnectToken();
		bind(count, token);
		base = HarnessApprovalBridge.runFile(store.dataDirPath(), cluster.nodeId());
		await(() -> Files.exists(file(".json")));
	}

	private void bind(int id, String token) {
		eventHub.bindSession(connection(id), null, ch, "worker", token);
	}

	private McpConnection connection(int id) {
		return (McpConnection) Proxy.newProxyInstance(McpConnection.class.getClassLoader(),
				new Class<?>[] {McpConnection.class}, (proxy, method, args) -> switch (method.getName()) {
				case "id", "toString" -> "bridge-connection-" + id;
				case "status" -> session;
				case "isTransient" -> false;
				case "hashCode" -> id;
				case "equals" -> proxy == args[0];
				default -> null;
				});
	}

	private Path file(String ending) {
		return base.resolveSibling(base.getFileName() + ending);
	}

	private static void await(Callable<Boolean> check) throws Exception {
		long end = System.nanoTime() + TimeUnit.SECONDS.toNanos(15);
		while (!check.call()) {
			assertTrue(System.nanoTime() < end, "timeout");
			Thread.sleep(20);
		}
	}

	private String hook(String command, int wait) {
		String input = "{\"cwd\":\"/w\",\"hook_event_name\":\"PermissionRequest\",\"tool_name\":\"Bash\","
				+ "\"tool_input\":{\"command\":\"" + command + "\",\"description\":\"try " + System.nanoTime() + "\"}}";
		var out = new ByteArrayOutputStream();
		TigerTeamApprovalHook.run(
				new String[] {"--approval-hook", "claude-code", "--channel", ch, "--agent", "worker", "--data-dir",
						store.dataDirPath().toString(), "--wait", Integer.toString(wait)},
				new ByteArrayInputStream(input.getBytes(StandardCharsets.UTF_8)), new PrintStream(out), System.err);
		return out.toString(StandardCharsets.UTF_8);
	}

	private List<ApprovalRecord> requests() {
		return store.approvals().list(ch, null, null).approvals();
	}

	private ApprovalRecord decide(ApprovalRecord r, String decision) {
		return store.approvals().operatorResolve(ch, r.approvalId(), decision, "said so", r.fingerprint(), false,
				"console-loopback", cluster.getLocalClusterStatus().epoch());
	}

	@Test
	void aCallWaitsForTheDecisionAndRunsOnce() throws Exception {
		var waiting = CompletableFuture.supplyAsync(() -> hook("ls", 30));
		await(() -> !requests().isEmpty());
		var request = requests().getFirst();
		assertEquals("{\"cwd\":\"/w\",\"harness\":\"claude-code\",\"input\":{\"command\":\"ls\"},\"tool\":\"Bash\"}",
				request.action());
		assertTrue(request.reason().startsWith("try "));
		Thread.sleep(2500);
		assertFalse(waiting.isDone());
		decide(request, "ALLOW");
		assertTrue(waiting.get(10, TimeUnit.SECONDS).contains("\"behavior\":\"allow\""));
		assertFalse(store.approvals().get(ch, request.approvalId()).consumedAt().isEmpty());
		// The same call again needs a new decision. This one comes after the hook has ended.
		assertTrue(hook("ls", 0).contains("is pending. It was not refused"));
		assertEquals(2, requests().size());
		decide(store.approvals().list(ch, "PENDING", null).approvals().getFirst(), "ALLOW");
		assertTrue(hook("ls", 0).contains("\"behavior\":\"allow\""));
		assertEquals(2, requests().size());
	}

	@Test
	void aRefusalAndAnEndedRequestAreAnswers() throws Exception {
		for (String end : List.of("DENY", "CANCEL")) {
			var waiting = CompletableFuture.supplyAsync(() -> hook("rm " + end, 30));
			await(() -> !store.approvals().list(ch, "PENDING", null).approvals().isEmpty());
			var request = store.approvals().list(ch, "PENDING", null).approvals().getFirst();
			if (end.equals("DENY"))
				decide(request, end);
			else
				store.approvals().resolve(ch, request.approvalId(), "worker", eventHub.liveSessionToken(ch, "worker"),
						end, "said so", null, null);
			String answer = waiting.get(10, TimeUnit.SECONDS);
			assertTrue(answer.contains("\"behavior\":\"deny\"") && answer.contains("said so"), answer);
			assertEquals(0, store.approvals().list(ch, "PENDING", null).approvals().size(), "no new request");
		}
	}

	@Test
	void oneCallOfTheHookIsOneCallToTheCluster() {
		var calls = new java.util.ArrayList<String>();
		var bridge = new HarnessApprovalBridge();
		bridge.eventHub = eventHub;
		bridge.cluster = new TigerTeamClusterService() {
			@Override
			ApprovalDecision decideAction(
				String channel, String agent, String harness, String tool, String cwd, String input, String reason,
				int waitSeconds) {
				calls.add(agent + " " + tool + " " + waitSeconds);
				return new ApprovalDecision("PENDING", "ap_1", "");
			}
		};
		var request = ApprovalAction.EXACT.createObjectNode().put("channel", ch).put("agentId", "worker").put("tool",
				"Bash");
		assertEquals("PENDING", bridge.decide(request.put("waitSeconds", 77)).result());
		bridge.decide(request.put("waitSeconds", 99999));
		assertEquals(List.of("worker Bash 77", "worker Bash 3600"), calls);
	}

	@Test
	void anotherSessionOfTheSameNameLosesNothing() throws Exception {
		var waiting = CompletableFuture.supplyAsync(() -> hook("ls", 30));
		await(() -> !requests().isEmpty());
		var old = requests().getFirst();
		// The agent starts again without its token, asks for the same and gets it.
		store.leaveChannel(ch, "worker", "restart");
		String token = store.joinChannel(ch, "worker", "Worker", "claude-code", null, null, null, false, null)
				.reconnectToken();
		bind(1000 + count, token);
		var fresh = store.approvals().matchOrCreate(ch, "worker", token, old.action(), "");
		assertNotEquals(old.approvalId(), fresh.approvalId());
		decide(fresh, "ALLOW");
		assertTrue(waiting.get(10, TimeUnit.SECONDS).contains("\"behavior\":\"deny\""));
		assertEquals("", store.approvals().get(ch, fresh.approvalId()).consumedAt());
		assertEquals(2, requests().size(), "no request for the old call");
		assertTrue(hook("ls", 0).contains("\"behavior\":\"allow\""));
	}

	@Test
	void anApprovalThatIsTakenBackAtOnceIsNoNewRequest() throws Exception {
		String token = eventHub.liveSessionToken(ch, "worker");
		var cancelled = new CompletableFuture<Boolean>();
		// The first listener for the decision, so it acts before the waiting call does.
		Runnable stop = eventHub.subscribeSse(event -> {
			if (event.details() != null && event.details().get("approval") instanceof Map<?, ?> approval
					&& "ALLOWED".equals(approval.get("state")) && ch.equals(event.channel()) && !cancelled.isDone()) {
				store.approvals().resolve(ch, approval.get("approvalId").toString(), "worker", token, "CANCEL",
						"changed", null, null);
				cancelled.complete(true);
			}
		});
		try {
			var waiting = CompletableFuture.supplyAsync(() -> hook("ls", 30));
			await(() -> !requests().isEmpty());
			decide(requests().getFirst(), "ALLOW");
			String answer = waiting.get(10, TimeUnit.SECONDS);
			assertTrue(cancelled.isDone());
			assertTrue(answer.contains("\"behavior\":\"deny\"") && answer.contains("CANCELLED"), answer);
			assertEquals(1, requests().size());
		} finally {
			stop.run();
		}
	}

	@Test
	void ofTwoIdenticalCallsOneIsAllowed() throws Exception {
		var both = List.of(CompletableFuture.supplyAsync(() -> hook("ls", 4)),
				CompletableFuture.supplyAsync(() -> hook("ls", 4)));
		await(() -> !requests().isEmpty());
		Thread.sleep(500);
		assertEquals(1, requests().size());
		decide(requests().getFirst(), "ALLOW");
		int allowed = 0;
		for (var one : both)
			if (one.get(20, TimeUnit.SECONDS).contains("\"behavior\":\"allow\""))
				allowed++;
		assertEquals(1, allowed);
	}

	@Test
	void onlyTheWaitItselfIsInterrupted() throws Exception {
		var inCall = new java.util.concurrent.CountDownLatch(1);
		var interrupted = new CompletableFuture<Boolean>();
		Thread waiting = Thread.startVirtualThread(() -> {
			// As in a call to the Hub.
			while (inCall.getCount() > 0)
				try {
					inCall.await();
				} catch (InterruptedException e) {
					interrupted.complete(true);
				}
			try {
				Thread.sleep(20_000);
			} catch (InterruptedException e) {
				interrupted.complete(false);
			}
		});
		Thread end = Thread.startVirtualThread(() -> HarnessApprovalBridge.endWait(waiting));
		Thread.sleep(300);
		assertFalse(interrupted.isDone());
		inCall.countDown();
		assertFalse(interrupted.get(5, TimeUnit.SECONDS));
		assertTrue(end.join(java.time.Duration.ofSeconds(5)));
	}

	@Test
	void withoutTheSessionNothingIsAsked() {
		session = McpConnection.Status.CLOSED;
		assertTrue(hook("ls", 0).contains("holds a live session of worker in #" + ch));
		assertEquals(List.of(), requests());
	}

	private Response post(String path, String body, String key, String nonce) {
		String ts = Long.toString(Instant.now().getEpochSecond());
		return RestAssured.given().header("Content-Type", "application/json")
				.header(TigerTeamTlsAndAuth.HEADER_AUTH_TS, ts).header(TigerTeamTlsAndAuth.HEADER_AUTH_NONCE, nonce)
				.header(TigerTeamTlsAndAuth.HEADER_AUTH_SIG,
						HarnessApprovalBridge.requestSignature(key, cluster.nodeId(), path, ts, nonce,
								body.getBytes(StandardCharsets.UTF_8)))
				.body(body.getBytes(StandardCharsets.UTF_8)).post(path);
	}

	@Test
	void theRoutesNeedTheirOwnKey() throws Exception {
		String key = Files.readString(file(".key")), nonce = TigerTeamTlsAndAuth.randomHex(16);
		String body = "{\"channel\":\"" + ch + "\",\"agentId\":\"worker\"}";
		Response good = post(HarnessApprovalBridge.SESSION, body, key, nonce);
		assertEquals(200, good.statusCode());
		assertEquals("{\"clusterId\":\"" + cluster.adoptedClusterId() + "\",\"sessions\":[{\"channel\":\"" + ch
				+ "\",\"agentId\":\"worker\"}]}", good.asString());
		assertEquals(HarnessApprovalBridge.responseSignature(key, cluster.nodeId(), nonce, good.asByteArray()),
				good.header(HarnessApprovalBridge.HEADER_RESPONSE_SIG));
		assertEquals(401, post(HarnessApprovalBridge.SESSION, body, key, nonce).statusCode(), "a repetition");
		for (String other : List.of(body.replace("worker", "boss"), body.replace(ch, "another")))
			assertEquals("{\"clusterId\":\"" + cluster.adoptedClusterId() + "\",\"sessions\":[]}",
					post(HarnessApprovalBridge.SESSION, other, key, TigerTeamTlsAndAuth.randomHex(16)).asString());
		String decide = "{\"channel\":\"" + ch + "\",\"agentId\":\"worker\",\"harness\":\"claude-code\","
				+ "\"tool\":\"Bash\",\"cwd\":\"/w\",\"input\":\"{}\",\"waitSeconds\":0}";
		for (String wrong : List.of(cluster.effectiveLoopbackClusterSecret(), "00".repeat(32)))
			for (String path : List.of(HarnessApprovalBridge.SESSION, HarnessApprovalBridge.DECIDE))
				assertEquals(401, post(path, decide, wrong, TigerTeamTlsAndAuth.randomHex(16)).statusCode());
		assertEquals(401, RestAssured.given().body(decide).post(HarnessApprovalBridge.DECIDE).statusCode());
		// The signature of one route does not open the other, and a page cannot use any.
		String ts = Long.toString(Instant.now().getEpochSecond()), other = TigerTeamTlsAndAuth.randomHex(16);
		String signature = HarnessApprovalBridge.requestSignature(key, cluster.nodeId(), HarnessApprovalBridge.SESSION,
				ts, other, decide.getBytes(StandardCharsets.UTF_8));
		var headers = Map.of(TigerTeamTlsAndAuth.HEADER_AUTH_TS, ts, TigerTeamTlsAndAuth.HEADER_AUTH_NONCE, other,
				TigerTeamTlsAndAuth.HEADER_AUTH_SIG, signature);
		assertEquals(401, RestAssured.given().headers(headers).body(decide.getBytes(StandardCharsets.UTF_8))
				.post(HarnessApprovalBridge.DECIDE).statusCode());
		for (var header : Map.of("Origin", "http://127.0.0.1", "Sec-Fetch-Site", "same-origin", "Host", "example.com")
				.entrySet())
			assertEquals(403, RestAssured.given().headers(headers).header(header.getKey(), header.getValue())
					.body(decide.getBytes(StandardCharsets.UTF_8)).post(HarnessApprovalBridge.SESSION).statusCode());
		assertEquals(List.of(), requests());
	}

	@Test
	void aGrantIsNotUsedForAHookThatHasEnded() throws Exception {
		byte[] body = ("{\"channel\":\"" + ch
				+ "\",\"agentId\":\"worker\",\"harness\":\"claude-code\",\"tool\":\"Bash\","
				+ "\"cwd\":\"/w\",\"input\":\"{}\",\"reason\":\"\",\"waitSeconds\":30}")
				.getBytes(StandardCharsets.UTF_8);
		String ts = Long.toString(Instant.now().getEpochSecond()), nonce = TigerTeamTlsAndAuth.randomHex(16);
		try (Socket socket = new Socket("127.0.0.1", RestAssured.port)) {
			socket.getOutputStream()
					.write(("POST " + HarnessApprovalBridge.DECIDE + " HTTP/1.1\r\nHost: 127.0.0.1\r\nContent-Length: "
							+ body.length + "\r\n" + TigerTeamTlsAndAuth.HEADER_AUTH_TS + ": " + ts + "\r\n"
							+ TigerTeamTlsAndAuth.HEADER_AUTH_NONCE + ": " + nonce + "\r\n"
							+ TigerTeamTlsAndAuth.HEADER_AUTH_SIG + ": "
							+ HarnessApprovalBridge.requestSignature(Files.readString(file(".key")), cluster.nodeId(),
									HarnessApprovalBridge.DECIDE, ts, nonce, body)
							+ "\r\n\r\n").getBytes(StandardCharsets.UTF_8));
			socket.getOutputStream().write(body);
			await(() -> !requests().isEmpty());
		}
		Thread.sleep(300);
		var request = decide(requests().getFirst(), "ALLOW");
		Thread.sleep(3000);
		assertEquals("", store.approvals().get(ch, request.approvalId()).consumedAt());
	}

	@Test
	void aServerOfAnotherClusterMakesNoRequest() throws Exception {
		String own = cluster.adoptedClusterId();
		assertFalse(own.isBlank());
		var body = ApprovalAction.EXACT.createObjectNode().put("channel", ch).put("agentId", "worker")
				.put("harness", "codex").put("tool", "commandExecution").put("cwd", "/w")
				.put("input", "{\"command\":\"ls\"}").put("reason", "").put("waitSeconds", 0);
		for (String wrong : List.of("other", "")) {
			var answer = bridge.decide(body.deepCopy().put("clusterId", wrong));
			assertEquals("UNAVAILABLE", answer.result());
			assertTrue(answer.reason().contains("cluster"), answer.reason());
		}
		assertEquals(0, requests().size());
		assertEquals("PENDING", bridge.decide(body.deepCopy().put("clusterId", own)).result());
		assertEquals("PENDING", bridge.decide(body).result(), "the hook names no cluster");
		assertEquals(1, requests().size());
		String key = Files.readString(file(".key")), nonce = TigerTeamTlsAndAuth.randomHex(16);
		String request = "{\"channel\":\"" + ch + "\",\"agentId\":\"worker\"}";
		assertEquals(own,
				ApprovalAction.EXACT.readTree(post(HarnessApprovalBridge.SESSION, request, key, nonce).asString())
						.path("clusterId").asString());
	}

	@Test
	void aMergeDuringTheWaitAllowsNothing() {
		var merging = new HarnessApprovalBridge();
		merging.eventHub = eventHub;
		var id = new java.util.concurrent.atomic.AtomicReference<>("before");
		merging.cluster = new TigerTeamClusterService() {
			@Override
			String adoptedClusterId() {
				return id.get();
			}

			@Override
			ApprovalDecision decideAction(
				String channel, String agent, String harness, String tool, String cwd, String input, String reason,
				int waitSeconds) {
				id.set("after");
				return new ApprovalDecision("ALLOW", "ap_1", "");
			}
		};
		var request = ApprovalAction.EXACT.createObjectNode().put("channel", ch).put("agentId", "worker")
				.put("tool", "commandExecution").put("clusterId", "before");
		assertEquals("UNAVAILABLE", merging.decide(request).result());
	}

	@Test
	void aRequestThatCodexWithdrawsUsesNoApproval() throws Exception {
		var broker = new CodexApprovalBroker(
				new CodexApprovalBroker.Settings(30, false, List.of(), store.dataDirPath()), cluster.adoptedClusterId(),
				ch, "worker", "http://127.0.0.1:" + RestAssured.port + "/mcp", Path.of("/w"), System.err);
		var asked = List.of("first", "second").stream()
				.map(id -> new CodexApprovals.Request(id, "t", "u", id, new CodexApprovals.Command("ls", "/w"),
						java.util.Set.of(CodexApprovals.Verdict.ALLOW_ONCE), Instant.now().plusSeconds(60)))
				.toList();
		var waiting = CompletableFuture.supplyAsync(
				() -> broker.decide(asked.getFirst()).toCompletableFuture().join().verdict(),
				task -> Thread.startVirtualThread(task));
		await(() -> !requests().isEmpty());
		assertEquals(
				"{\"cwd\":\"/w\",\"harness\":\"codex\",\"input\":{\"command\":\"ls\"},\"tool\":\"commandExecution\"}",
				requests().getFirst().action());
		broker.retired("first");
		assertEquals(CodexApprovals.Verdict.DENY, waiting.get(5, TimeUnit.SECONDS));
		Thread.sleep(300);
		var request = decide(requests().getFirst(), "ALLOW");
		Thread.sleep(1000);
		assertEquals("", store.approvals().get(ch, request.approvalId()).consumedAt());
		// Codex asks again for the identical command, and that runs without another request.
		assertEquals(CodexApprovals.Verdict.ALLOW_ONCE,
				broker.decide(asked.getLast()).toCompletableFuture().join().verdict());
		assertEquals(1, requests().size());
		assertFalse(store.approvals().get(ch, request.approvalId()).consumedAt().isEmpty());
	}

	@Test
	void theFilesAreForTheOwnerOnly() throws Exception {
		JsonNode doc = ApprovalAction.EXACT.readTree(Files.readString(file(".json")));
		assertEquals(ProcessHandle.current().pid(), doc.get("pid").asLong());
		assertEquals("http://127.0.0.1:" + RestAssured.port, doc.get("url").asString());
		assertFalse(doc.toString().contains(Files.readString(file(".key"))));
		if (Files.getFileAttributeView(base.getParent(), PosixFileAttributeView.class) != null) {
			assertEquals("rwx------", PosixFilePermissions.toString(Files.getPosixFilePermissions(base.getParent())));
			for (String ending : List.of(".json", ".key"))
				assertEquals("rw-------", PosixFilePermissions.toString(Files.getPosixFilePermissions(file(ending))));
		} else {
			var view = Files.getFileAttributeView(file(".key"), java.nio.file.attribute.AclFileAttributeView.class);
			assertFalse(CodexDeliveryState.othersMay(view.getAcl(), view.getOwner(), false));
		}
	}

	/** A hook that finds no files tells its agent to join a channel, although it just did. */
	@Test
	void anAgentWithASessionFindsTheFiles(
		@TempDir
		Path dir) {
		var early = new HarnessApprovalBridge();
		early.httpServer = httpServer;
		early.cluster = new TigerTeamClusterService();
		early.eventHub = new TigerTeamEventHub();
		early.store = new TigerTeamStore() {
			@Override
			public Path dataDirPath() {
				return dir;
			}
		};
		early.onStart(null);
		Path address = HarnessApprovalBridge.runFile(dir, early.cluster.nodeId() + ".json");
		assertFalse(Files.exists(address));
		early.eventHub.bindSession(connection(4711), null, ch, "worker", null);
		assertTrue(Files.exists(address));
		early.unpublish();
	}

	@Test
	void aServerCleansUpAfterItselfAndAfterCrashes(
		@TempDir
		Path dir) throws Exception {
		var bridge = new HarnessApprovalBridge();
		bridge.cluster = new TigerTeamClusterService();
		bridge.store = new TigerTeamStore() {
			@Override
			public Path dataDirPath() {
				return dir;
			}
		};
		Path run = dir.resolve("run");
		CodexDeliveryState.privateDirectory(run);
		long me = ProcessHandle.current().pid(), start = HarnessApprovalBridge.startedAt(ProcessHandle.current());
		for (var other : Map
				.of("crashed", Integer.MAX_VALUE + ",\"startedAt\":1", "alive", me + ",\"startedAt\":" + start)
				.entrySet()) {
			Files.writeString(run.resolve(other.getKey() + ".key"), "k");
			Files.writeString(run.resolve(other.getKey() + ".json"), "{\"v\":1,\"pid\":" + other.getValue() + "}");
		}
		Files.writeString(run.resolve("broken.json"), "{");
		bridge.publish(4711);
		Path own = HarnessApprovalBridge.runFile(dir, bridge.cluster.nodeId());
		assertTrue(Files.exists(own.resolveSibling(own.getFileName() + ".key")));
		assertFalse(Files.exists(run.resolve("crashed.key")) || Files.exists(run.resolve("crashed.json")));
		assertTrue(Files.exists(run.resolve("alive.key")) && Files.exists(run.resolve("alive.json")));
		bridge.unpublish();
		try (var left = Files.list(run)) {
			assertEquals(List.of("alive.json", "alive.key", "broken.json"),
					left.map(p -> p.getFileName().toString()).sorted().toList());
		}
		// A late start event does not bring them back.
		bridge.publish(4711);
		assertFalse(Files.exists(own.resolveSibling(own.getFileName() + ".json")));
	}
}
