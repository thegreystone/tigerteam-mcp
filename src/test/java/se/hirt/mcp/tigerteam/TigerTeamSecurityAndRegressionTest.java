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
import com.sun.net.httpserver.HttpsConfigurator;
import com.sun.net.httpserver.HttpsServer;
import io.quarkiverse.mcp.server.McpConnection;
import io.quarkiverse.mcp.server.McpLog;
import io.quarkiverse.mcp.server.TextContent;
import io.quarkiverse.mcp.server.ToolCallException;
import io.quarkiverse.mcp.server.ToolResponse;
import io.quarkiverse.mcp.server.runtime.Sender;
import io.quarkus.test.junit.QuarkusTest;
import io.restassured.RestAssured;
import io.restassured.response.Response;
import io.smallrye.mutiny.Uni;
import io.vertx.core.json.JsonObject;
import jakarta.inject.Inject;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import se.hirt.mcp.tigerteam.TigerTeamModel.AccessLevel;
import se.hirt.mcp.tigerteam.TigerTeamModel.ChannelEvent;
import se.hirt.mcp.tigerteam.TigerTeamModel.ClusterSnapshot;
import se.hirt.mcp.tigerteam.TigerTeamModel.DocumentSummary;
import se.hirt.mcp.tigerteam.TigerTeamModel.EventType;
import se.hirt.mcp.tigerteam.TigerTeamModel.HubHealth;
import se.hirt.mcp.tigerteam.TigerTeamModel.ReplicatedChannelDump;
import se.hirt.mcp.tigerteam.TigerTeamModel.ReplicatedDocumentDump;
import se.hirt.mcp.tigerteam.TigerTeamModel.ReplicatedRevisionDump;
import se.hirt.mcp.tigerteam.TigerTeamStore.SnapshotImportOutcome;
import se.hirt.mcp.tigerteam.TigerTeamTlsAndAuth.ReplayGuard;
import se.hirt.mcp.tigerteam.TigerTeamTlsAndAuth.SelfSignedTlsIdentity;
import se.hirt.mcp.tigerteam.TigerTeamTlsAndAuth.TlsPinRegistry;
import se.hirt.mcp.tigerteam.OperatorWebConsole.OperatorAuthDecision;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.ObjectMapper;

import javax.net.ssl.SSLHandshakeException;
import java.lang.reflect.Proxy;
import java.net.InetSocketAddress;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.attribute.PosixFileAttributeView;
import java.nio.file.attribute.PosixFilePermission;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Base64;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Regression and security boundary suite covering snapshot-waiter wakeups, sparse filtered event
 * polling, Operator Console loopback/CSRF/DNS-rebinding/XSS/draft isolation, per-channel MCP
 * session ownership &amp; {@code reconnectToken} enforcement, TLS 1.3 mutual certificate-bound HMAC
 * verification, {@code storageInstanceId} &amp; {@code clusterId} snapshot safety, and idempotent
 * {@code requestId} RPC deduplication.
 */
@QuarkusTest
class TigerTeamSecurityAndRegressionTest {
	private final java.util.List<TigerTeamStore> stores = new java.util.ArrayList<>();

	@org.junit.jupiter.api.AfterEach
	void closeStores() {
		stores.forEach(TigerTeamStore::close);
		stores.clear();
	}

	@Inject
	TigerTeamClusterService cluster;

	@Inject
	TigerTeamStore store;

	@Inject
	TigerTeamEventHub eventHub;

	@Inject
	TigerTeamTools tools;

	@Inject
	ObjectMapper mapper;

	@Inject
	TigerTeamConfig waitConfig;

	@Inject
	io.vertx.core.Vertx waitVertx;

	@Test
	void hubWaitPollsRunOffTheEventLoop() throws Exception {
		assertEquals(TigerTeamModel.ClusterMode.HUB, cluster.mode());
		var polls = new CopyOnWriteArrayList<Boolean>();
		var local = new TigerTeamTools();
		local.cluster = cluster;
		local.mapper = mapper;
		local.eventHub = new TigerTeamEventHub();
		local.eventHub.config = waitConfig;
		local.eventHub.store = new TigerTeamStore() {
			@Override
			List<HistoryResets.Reset> historyResets() {
				assertFalse(io.vertx.core.Context.isOnEventLoopThread());
				return List.of();
			}

			@Override
			public TigerTeamModel.PollResult pollEventsWithCursor(
				String channel, long after, int limit, Set<EventType> filter, String target) {
				polls.add(io.vertx.core.Context.isOnEventLoopThread());
				if (polls.size() == 1)
					return new TigerTeamModel.PollResult(List.of(), 0);
				var event = new ChannelEvent(1, channel, EventType.MESSAGE_POSTED, "alice", null, "hello",
						Map.of("body", "hello"), List.of(), Instant.now().toString());
				return new TigerTeamModel.PollResult(List.of(event), 1);
			}

			@Override
			List<ChannelEvent> forAgents(List<ChannelEvent> events) {
				// It reads the keys of the operator.
				polls.add(io.vertx.core.Context.isOnEventLoopThread());
				return events;
			}
		};
		local.store = local.eventHub.store;
		var result = new CompletableFuture<ToolResponse>();
		waitVertx.runOnContext(
				ignored -> local.waitForEvents("worker-wait", 0, 2, 10, null, false, null, null, null, null, null)
						.subscribe().with(result::complete, result::completeExceptionally));
		result.get(5, java.util.concurrent.TimeUnit.SECONDS);
		assertEquals(List.of(false, false, false), polls);
	}

	@Test
	void snapshotImportWakesRegisteredWaiterAndDeliversAllPaginatedSseDeltas() throws Exception {
		store.joinChannel("snap-wait-ch", "gemini", "Gemini", "agy", null, null, "COORDINATOR", false, null);
		store.joinChannel("snap-wait-ch", "claude", "Claude", "claude-code", null, null, null, false, null);
		long baselineSeq = store.latestEventSeq("snap-wait-ch");

		List<ChannelEvent> sseDelivered = new CopyOnWriteArrayList<>();
		Runnable unsubscribe = eventHub.subscribeSse(ev -> {
			if ("snap-wait-ch".equals(ev.channel())) {
				sseDelivered.add(ev);
			}
		});

		try {
			CompletableFuture<ToolResponse> waiter = tools
					.waitForEvents("snap-wait-ch", baselineSeq, 10, 20, null, true, "claude", null, null, null, null)
					.subscribeAsCompletionStage();

			ClusterSnapshot base = store.exportClusterSnapshot("remote-hub-01", 10L);
			List<ChannelEvent> expandedEvents = new ArrayList<>(base.events());
			String now = Instant.now().toString();
			// Append 230 unrelated events + 1 @claude mention at the end (> 200 single-page batch size!)
			long nextSeq = base.globalLastSeq();
			for (int i = 1; i <= 230; i++) {
				nextSeq++;
				expandedEvents.add(new ChannelEvent(nextSeq, "snap-wait-ch", EventType.MESSAGE_POSTED, "gemini", null,
						"gemini: background note " + i, Map.of("body", "note " + i), List.of(), now));
			}
			long mentionSeq = ++nextSeq;
			expandedEvents.add(new ChannelEvent(mentionSeq, "snap-wait-ch", EventType.MESSAGE_POSTED, "gemini", null,
					"gemini: @claude please review W0-B", Map.of("body", "Hey @claude please review W0-B"),
					List.of("claude"), now));

			ClusterSnapshot incoming = new ClusterSnapshot("remote-hub-01", 11L, mentionSeq, "/other-machine/tigerteam",
					base.clusterId(), "distinct-remote-storage-id", base.channels(), base.members(),
					base.memberTokenHashes(), base.documents(), expandedEvents);

			// The store of this test application belongs to a serving Hub, which refuses imports.
			assertEquals(SnapshotImportOutcome.LOCAL_HUB, store.importClusterSnapshotWithOutcome(incoming));
			store.setLocalHubCheckForTest(() -> false);
			assertTrue(store.importClusterSnapshot(incoming));
			eventHub.onReplicatedSnapshotApplied();

			ToolResponse response = waiter.get(3, TimeUnit.SECONDS);
			assertFalse(response.isError());
			JsonNode payload = mapper.readTree(((TextContent) response.firstContent()).text());
			assertFalse(payload.get("timedOut").asBoolean(),
					"Registered waitForEvents must wake immediately upon snapshot import");
			assertEquals(1, payload.get("count").asInt());
			assertEquals(mentionSeq, payload.get("lastSeq").asLong());
			assertEquals(mentionSeq, payload.get("events").get(0).get("seq").asLong());
			assertEquals(231, sseDelivered.size(), "All paginated delta events must be broadcast to SSE subscribers");
		} finally {
			unsubscribe.run();
			store.setLocalHubCheckForTest(store::hubServesFromHere);
			store.recordLocalHubLeadership(store.allocateNextHubEpoch(12L));
		}
	}

	@Test
	void filteredPollEventsFindsSparseMatchBeyondThreeTimesLimitAndMaintainsConsistentCursor() throws Exception {
		store.joinChannel("sparse-poll-ch", "gemini", "Gemini", "agy", null, null, "COORDINATOR", false, null);
		store.joinChannel("sparse-poll-ch", "claude", "Claude", "claude-code", null, null, null, false, null);
		long afterSeq = store.latestEventSeq("sparse-poll-ch");

		for (int i = 0; i < 12; i++) {
			store.postMessage("sparse-poll-ch", "gemini", "CHAT", null, "Unrelated progress update #" + i, List.of());
		}
		ChannelEvent targetMention = store.postMessage("sparse-poll-ch", "gemini", "REVIEW_REQUEST", "Linux statx",
				"Hey @claude please check overlayfs", List.of());
		for (int i = 0; i < 3; i++) {
			store.postMessage("sparse-poll-ch", "gemini", "CHAT", null, "Trailing unrelated note #" + i, List.of());
		}
		long endSeq = store.latestEventSeq("sparse-poll-ch");

		// limit=1 with relevantToMeOnly=true must scan past all 12 non-matching events and return targetMention!
		JsonNode firstPoll = mapper
				.readTree(tools.pollEvents("sparse-poll-ch", afterSeq, 1, null, true, "claude", null));
		assertEquals(1, firstPoll.get("count").asInt());
		assertEquals(targetMention.seq(), firstPoll.get("events").get(0).get("seq").asLong());
		assertEquals(targetMention.seq(), firstPoll.get("lastSeq").asLong(),
				"lastSeq must stop at the returned match so subsequent matches are never skipped");

		// Next poll from targetMention.seq() scans the 3 trailing non-matching events and advances cleanly to endSeq
		JsonNode secondPoll = mapper
				.readTree(tools.pollEvents("sparse-poll-ch", targetMention.seq(), 1, null, true, "claude", null));
		assertEquals(0, secondPoll.get("count").asInt());
		assertEquals(endSeq, secondPoll.get("lastSeq").asLong());
	}

	@Test
	void operatorConsoleEnforcesLoopbackDnsRebindingCsrfXssAndDraftSafety() {
		// 1. Non-loopback LAN client is rejected even if presenting TIGERTEAM_AUTH_TOKEN
		OperatorAuthDecision lanAttempt = OperatorWebConsole.evaluateOperatorAccess("192.168.1.50", "192.168.1.10:8089",
				null, null, "application/json", "Bearer cluster-lan-token", null, null, null, null, false);
		assertFalse(lanAttempt.allowed());
		assertEquals(403, lanAttempt.statusCode());

		// 2. DNS-rebinding Host header from 127.0.0.1 is rejected
		OperatorAuthDecision dnsRebind = OperatorWebConsole.evaluateOperatorAccess("127.0.0.1",
				"evil.rebind.attacker:8089", null, null, null, null, null, null, null, null, false);
		assertFalse(dnsRebind.allowed());
		assertEquals(403, dnsRebind.statusCode());

		// 3. Reverse-proxied X-Forwarded-For without TIGERTEAM_OPERATOR_TOKEN is rejected
		OperatorAuthDecision proxied = OperatorWebConsole.evaluateOperatorAccess("127.0.0.1", "127.0.0.1:8089", null,
				null, null, null, null, "203.0.113.9", null, null, false);
		assertFalse(proxied.allowed());
		assertEquals(403, proxied.statusCode());

		// 4. Browser cross-site CSRF checks on state-changing endpoints
		OperatorAuthDecision formCsrf = OperatorWebConsole.evaluateOperatorAccess("127.0.0.1", "127.0.0.1:8089", null,
				null, "application/x-www-form-urlencoded", null, null, null, null, null, true);
		assertFalse(formCsrf.allowed());
		assertEquals(415, formCsrf.statusCode());

		OperatorAuthDecision crossOrigin = OperatorWebConsole.evaluateOperatorAccess("127.0.0.1", "127.0.0.1:8089",
				"https://evil.example", "cross-site", "application/json", null, null, null, null, null, true);
		assertFalse(crossOrigin.allowed());
		assertEquals(403, crossOrigin.statusCode());

		OperatorAuthDecision nullOrigin = OperatorWebConsole.evaluateOperatorAccess("127.0.0.1", "127.0.0.1:8089",
				"null", null, "application/json", null, null, null, null, null, true);
		assertFalse(nullOrigin.allowed());
		assertEquals(403, nullOrigin.statusCode());

		// 5. Explicit TIGERTEAM_OPERATOR_TOKEN gates even 127.0.0.1 and accepts Bearer or Basic password
		OperatorAuthDecision missingOpToken = OperatorWebConsole.evaluateOperatorAccess("127.0.0.1", "127.0.0.1:8089",
				null, null, null, "Bearer wrong-cluster-token", null, null, null, "op-secret-777", false);
		assertFalse(missingOpToken.allowed());
		assertEquals(401, missingOpToken.statusCode());
		assertTrue(missingOpToken.challengeBasicAuth());

		String basic = "Basic "
				+ Base64.getEncoder().encodeToString("operator:op-secret-777".getBytes(StandardCharsets.UTF_8));
		OperatorAuthDecision validBasic = OperatorWebConsole.evaluateOperatorAccess("192.168.1.50", "192.168.1.10:8089",
				null, null, "application/json", basic, null, null, null, "op-secret-777", true);
		assertTrue(validBasic.allowed());

		// 6. Live HTTP router enforces Content-Type, Origin, security headers, textContent-only DOM, and draft guard
		Response badOriginResp = RestAssured.given().header("Content-Type", "application/json")
				.header("Origin", "https://evil.example").body("{\"channel\":\"blocked-csrf\"}").post("/api/channels");
		assertEquals(403, badOriginResp.statusCode());

		Response badCtResp = RestAssured.given().header("Content-Type", "text/plain")
				.body("{\"channel\":\"blocked-ct\"}").post("/api/channels");
		assertEquals(415, badCtResp.statusCode());

		Response htmlResp = RestAssured.get("/");
		assertEquals(200, htmlResp.statusCode());
		assertEquals("DENY", htmlResp.getHeader("X-Frame-Options"));
		assertNotNull(htmlResp.getHeader("Content-Security-Policy"));
		String html = htmlResp.asString();
		assertFalse(html.contains(".innerHTML"), "Console JS must not interpolate agent fields via innerHTML");
		assertTrue(
				html.contains("editorDirty") && html.contains("docConflictBanner") && html.contains("remoteDocDeleted")
						&& html.contains("docLoadSeq") && html.contains("editGeneration"),
				"Console JS must preserve dirty drafts across updates/deletions and guard async load generations");
	}

	@Test
	void mcpSessionIdentityForbidsOperatorSpoofingCrossChannelLeakAndUnauthorizedReconnect() throws Exception {
		AtomicReference<McpConnection.Status> openStatus = new AtomicReference<>(McpConnection.Status.IN_OPERATION);
		McpConnection connAlice = stubConnection("sec-conn-alice", openStatus);
		McpConnection connBob = stubConnection("sec-conn-bob", openStatus);
		McpConnection connMallory = stubConnection("sec-conn-mallory", openStatus);
		McpConnection connAliceRestarted = stubConnection("sec-conn-alice-2", openStatus);

		// 1. Reserved 'operator' identity is strictly rejected on every MCP tool
		assertThrows(ToolCallException.class, () -> tools.joinChannel("sec-id-ch1", "operator", null, "agy", null, null,
				null, null, null, false, null, null, null, null, connAlice, null));
		assertThrows(ToolCallException.class,
				() -> tools.createChannel("sec-op-test", null, "OPERATOR", null, connAlice));

		// 2. Alice joins #sec-id-ch1 as COORDINATOR, receives a secret reconnectToken, and creates a restricted doc
		ToolResponse aliceJoinResp = tools.joinChannel("sec-id-ch1", "alice", "Alice Lead", "agy", "Gemini Carbon",
				"high", null, null, "COORDINATOR", false, null, null, null, null, connAlice, null);
		JsonNode aliceJoinJson = mapper.readTree(((TextContent) aliceJoinResp.firstContent()).text());
		String aliceReconnectToken = aliceJoinJson.get("reconnectToken").asString();
		assertNotNull(aliceReconnectToken);
		assertTrue(aliceReconnectToken.length() >= 32);

		tools.writeDocument("sec-id-ch1", "reviews/confidential.md", "Top secret audit", "Create confidential doc", 0L,
				"READ_WRITE", "NONE", null, null, connAlice);

		// 3. Bob joins #sec-id-ch1 as COLLABORATOR and attempts to spoof agentId="alice" or "operator"
		tools.joinChannel("sec-id-ch1", "bob", "Bob Worker", "codex", null, null, null, null, null, false, null, null,
				null, null, connBob, null);

		assertThrows(ToolCallException.class, () -> tools.writeDocument("sec-id-ch1", "PLAN.md", "Hijacked plan",
				"spoof", null, null, null, null, "alice", connBob));
		assertThrows(ToolCallException.class, () -> tools.writeDocument("sec-id-ch1", "PLAN.md", "Operator spoof",
				"spoof", null, null, null, null, "operator", connBob));
		assertThrows(ToolCallException.class,
				() -> tools.readDocument("sec-id-ch1", "reviews/confidential.md", null, "alice", connBob));

		// 4. Unjoined Mallory cannot claim 'alice' on #sec-id-ch1 without reconnectToken or with wrong token
		assertThrows(ToolCallException.class, () -> tools.joinChannel("sec-id-ch1", "alice", "Impersonator", "codex",
				null, null, null, null, null, false, null, null, null, null, connMallory, null));
		assertThrows(ToolCallException.class, () -> tools.joinChannel("sec-id-ch1", "alice", "Impersonator", "codex",
				null, null, null, null, null, false, null, null, null, "wrong-token-12345", connMallory, null));

		// 5. Cross-channel isolation: Mallory joins #sec-id-ch2 as 'alice', then tries to act on #sec-id-ch1!
		tools.joinChannel("sec-id-ch2", "alice", "Mallory Alice on ch2", "codex", null, null, null, null, "COORDINATOR",
				false, null, null, null, null, connMallory, null);
		assertThrows(ToolCallException.class, () -> tools.writeDocument("sec-id-ch1", "PLAN.md", "Cross-channel hijack",
				"cross", null, null, null, null, null, connMallory));
		assertThrows(ToolCallException.class,
				() -> tools.readDocument("sec-id-ch1", "reviews/confidential.md", null, null, connMallory));

		// 6. Legitimate reconnect with valid reconnectToken from a brand-new MCP session succeeds
		ToolResponse reconnected = tools.joinChannel("sec-id-ch1", "alice", "Alice Reconnected", "agy", null, null,
				null, null, null, false, null, null, null, aliceReconnectToken, connAliceRestarted, null);
		assertFalse(reconnected.isError());
		ToolResponse planUpdate = tools.writeDocument("sec-id-ch1", "PLAN.md", "# Updated by reconnected Alice\n",
				"Valid reconnect edit", null, null, null, null, null, connAliceRestarted);
		assertFalse(planUpdate.isError());
	}

	@Test
	void tlsMutualHelloWithholdsCredentialsFromRogueAndMitmPeersAndPreventsReplay() throws Exception {
		String sharedSecret = "top-secret-lan-token-xyz";
		HttpClient client = HttpClient.newBuilder().version(HttpClient.Version.HTTP_1_1)
				.sslContext(TigerTeamTlsAndAuth.createClusterClientSslContext()).connectTimeout(Duration.ofSeconds(2))
				.build();

		// 1. Rogue HTTPS server (does not possess sharedSecret)
		SelfSignedTlsIdentity rogueTls = TigerTeamTlsAndAuth.generateSelfSignedIdentity("rogue-node");
		List<String> rogueObservedHeaderNames = new CopyOnWriteArrayList<>();
		List<String> rogueObservedHeaderValues = new CopyOnWriteArrayList<>();
		AtomicInteger rogueHealthCalls = new AtomicInteger();

		HttpsServer rogueServer = HttpsServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
		rogueServer.setHttpsConfigurator(new HttpsConfigurator(TigerTeamTlsAndAuth.createServerSslContext(rogueTls)));
		rogueServer.createContext("/api/cluster/hello", ex -> {
			ex.getRequestHeaders().forEach((k, vals) -> {
				rogueObservedHeaderNames.add(k);
				rogueObservedHeaderValues.addAll(vals);
			});
			ex.getResponseHeaders().add(TigerTeamTlsAndAuth.HEADER_SERVER_PROOF, "forged-proof");
			byte[] out = "{\"ok\":true}".getBytes(StandardCharsets.UTF_8);
			ex.sendResponseHeaders(200, out.length);
			ex.getResponseBody().write(out);
			ex.close();
		});
		rogueServer.createContext("/api/cluster/health", ex -> {
			rogueHealthCalls.incrementAndGet();
			ex.sendResponseHeaders(200, 2);
			ex.getResponseBody().write("{}".getBytes(StandardCharsets.UTF_8));
			ex.close();
		});
		rogueServer.start();

		// 2. Real Hub HTTPS server + active MITM HTTPS server relaying /api/cluster/hello
		SelfSignedTlsIdentity realTls = TigerTeamTlsAndAuth.generateSelfSignedIdentity("real-hub");
		ReplayGuard realReplayGuard = new ReplayGuard();
		HttpsServer realServer = HttpsServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
		realServer.setHttpsConfigurator(new HttpsConfigurator(TigerTeamTlsAndAuth.createServerSslContext(realTls)));
		realServer.createContext("/api/cluster/hello", ex -> {
			String nonce = ex.getRequestHeaders().getFirst(TigerTeamTlsAndAuth.HEADER_HELLO_NONCE);
			String proof = TigerTeamTlsAndAuth.computeHelloServerProof(sharedSecret, realTls.channelBinding(), nonce);
			ex.getResponseHeaders().add(TigerTeamTlsAndAuth.HEADER_SERVER_PROOF, proof);
			byte[] out = "{\"ok\":true}".getBytes(StandardCharsets.UTF_8);
			ex.sendResponseHeaders(200, out.length);
			ex.getResponseBody().write(out);
			ex.close();
		});
		realServer.createContext("/api/cluster/health", ex -> {
			String ts = ex.getRequestHeaders().getFirst(TigerTeamTlsAndAuth.HEADER_AUTH_TS);
			String nonce = ex.getRequestHeaders().getFirst(TigerTeamTlsAndAuth.HEADER_AUTH_NONCE);
			String sig = ex.getRequestHeaders().getFirst(TigerTeamTlsAndAuth.HEADER_AUTH_SIG);
			String expected = TigerTeamTlsAndAuth.computeRequestSignature(sharedSecret, realTls.channelBinding(), "GET",
					"/api/cluster/health", ts, nonce, TigerTeamTlsAndAuth.sha256Hex(new byte[0]));
			long nowSec = Instant.now().getEpochSecond();
			boolean ok = TigerTeamTlsAndAuth.constantTimeEquals(expected, sig)
					&& realReplayGuard.verifyTimestampAndRecordNonce(Long.parseLong(ts), nonce, nowSec, () -> {
					});
			byte[] out = (ok ? "{\"ok\":true}" : "{\"ok\":false}").getBytes(StandardCharsets.UTF_8);
			ex.sendResponseHeaders(ok ? 200 : 401, out.length);
			ex.getResponseBody().write(out);
			ex.close();
		});
		realServer.start();
		String realUrl = "https://127.0.0.1:" + realServer.getAddress().getPort();

		SelfSignedTlsIdentity mitmTls = TigerTeamTlsAndAuth.generateSelfSignedIdentity("mitm-proxy");
		HttpsServer mitmServer = HttpsServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
		mitmServer.setHttpsConfigurator(new HttpsConfigurator(TigerTeamTlsAndAuth.createServerSslContext(mitmTls)));
		mitmServer.createContext("/api/cluster/hello", ex -> {
			// MITM relays client's nonce to the real Hub and replays real Hub's proof over MITM's TLS cert!
			String nonce = ex.getRequestHeaders().getFirst(TigerTeamTlsAndAuth.HEADER_HELLO_NONCE);
			HttpRequest relay = HttpRequest.newBuilder(URI.create(realUrl + "/api/cluster/hello"))
					.header(TigerTeamTlsAndAuth.HEADER_HELLO_NONCE, nonce).GET().build();
			try {
				HttpResponse<byte[]> realResp = client.send(relay, HttpResponse.BodyHandlers.ofByteArray());
				realResp.headers().firstValue(TigerTeamTlsAndAuth.HEADER_SERVER_PROOF)
						.ifPresent(p -> ex.getResponseHeaders().add(TigerTeamTlsAndAuth.HEADER_SERVER_PROOF, p));
				ex.sendResponseHeaders(200, realResp.body().length);
				ex.getResponseBody().write(realResp.body());
			} catch (Exception err) {
				ex.sendResponseHeaders(502, -1);
			}
			ex.close();
		});
		mitmServer.start();

		try {
			// A. Rogue server check: hello proof fails, zero secrets ever transmitted, health never called
			String rogueUrl = "https://127.0.0.1:" + rogueServer.getAddress().getPort();
			String clientNonce = TigerTeamTlsAndAuth.randomHex(16);
			HttpResponse<String> rogueHello = client.send(
					HttpRequest.newBuilder(URI.create(rogueUrl + "/api/cluster/hello"))
							.header(TigerTeamTlsAndAuth.HEADER_HELLO_NONCE, clientNonce).GET().build(),
					HttpResponse.BodyHandlers.ofString());
			String rogueBinding = TigerTeamTlsAndAuth.extractPeerChannelBinding(rogueHello.sslSession().orElseThrow());
			assertFalse(TigerTeamTlsAndAuth.constantTimeEquals(
					TigerTeamTlsAndAuth.computeHelloServerProof(sharedSecret, rogueBinding, clientNonce),
					rogueHello.headers().firstValue(TigerTeamTlsAndAuth.HEADER_SERVER_PROOF).orElse("")));
			assertEquals(0, rogueHealthCalls.get());
			assertTrue(rogueObservedHeaderNames.stream().noneMatch(h -> h.equalsIgnoreCase("Authorization")
					|| h.equalsIgnoreCase(TigerTeamTlsAndAuth.HEADER_AUTH_SIG)));
			assertTrue(rogueObservedHeaderValues.stream().noneMatch(v -> v.contains(sharedSecret)));

			// B. Active MITM check: relayed proof is bound to realTls cert, so verifying against mitmTls cert fails!
			String mitmUrl = "https://127.0.0.1:" + mitmServer.getAddress().getPort();
			String mitmNonce = TigerTeamTlsAndAuth.randomHex(16);
			HttpResponse<String> mitmHello = client.send(
					HttpRequest.newBuilder(URI.create(mitmUrl + "/api/cluster/hello"))
							.header(TigerTeamTlsAndAuth.HEADER_HELLO_NONCE, mitmNonce).GET().build(),
					HttpResponse.BodyHandlers.ofString());
			String mitmObservedBinding = TigerTeamTlsAndAuth
					.extractPeerChannelBinding(mitmHello.sslSession().orElseThrow());
			String relayedProof = mitmHello.headers().firstValue(TigerTeamTlsAndAuth.HEADER_SERVER_PROOF).orElse("");
			assertFalse(relayedProof.isEmpty());
			assertFalse(TigerTeamTlsAndAuth.constantTimeEquals(
					TigerTeamTlsAndAuth.computeHelloServerProof(sharedSecret, mitmObservedBinding, mitmNonce),
					relayedProof), "Channel-bound proof must reject relayed proof on MITM TLS session");

			// C. Real server check + replay rejection
			String realNonce = TigerTeamTlsAndAuth.randomHex(16);
			HttpResponse<String> realHello = client.send(
					HttpRequest.newBuilder(URI.create(realUrl + "/api/cluster/hello"))
							.header(TigerTeamTlsAndAuth.HEADER_HELLO_NONCE, realNonce).GET().build(),
					HttpResponse.BodyHandlers.ofString());
			String realBinding = TigerTeamTlsAndAuth.extractPeerChannelBinding(realHello.sslSession().orElseThrow());
			assertTrue(TigerTeamTlsAndAuth.constantTimeEquals(
					TigerTeamTlsAndAuth.computeHelloServerProof(sharedSecret, realBinding, realNonce),
					realHello.headers().firstValue(TigerTeamTlsAndAuth.HEADER_SERVER_PROOF).orElse("")));

			String ts = Long.toString(Instant.now().getEpochSecond());
			String reqNonce = TigerTeamTlsAndAuth.randomHex(16);
			String sig = TigerTeamTlsAndAuth.computeRequestSignature(sharedSecret, realBinding, "GET",
					"/api/cluster/health", ts, reqNonce, TigerTeamTlsAndAuth.sha256Hex(new byte[0]));
			HttpRequest signedGet = HttpRequest.newBuilder(URI.create(realUrl + "/api/cluster/health"))
					.header(TigerTeamTlsAndAuth.HEADER_AUTH_TS, ts)
					.header(TigerTeamTlsAndAuth.HEADER_AUTH_NONCE, reqNonce)
					.header(TigerTeamTlsAndAuth.HEADER_AUTH_SIG, sig).GET().build();

			assertEquals(200, client.send(signedGet, HttpResponse.BodyHandlers.ofString()).statusCode());
			assertEquals(401, client.send(signedGet, HttpResponse.BodyHandlers.ofString()).statusCode(),
					"Replayed request nonce must be rejected with 401");
		} finally {
			rogueServer.stop(0);
			mitmServer.stop(0);
			realServer.stop(0);
		}
	}

	@Test
	void isolatedStoresProtectUnrelatedClustersRejectStaleSnapshotsReplicateIdenticalPathsAndDeduplicateRetries(
		@TempDir
		Path tempRoot) throws Exception {
		TigerTeamStore standbyStore = newIsolatedStore(tempRoot.resolve("standby"));
		TigerTeamStore unrelatedStore = newIsolatedStore(tempRoot.resolve("unrelated"));

		// 1. Identical directory path string from a separate host (different storageInstanceId) MUST replicate (#11)
		ClusterSnapshot hubSnapV1 = store.exportClusterSnapshot("hub-a", 6L);
		ClusterSnapshot samePathDifferentHost = new ClusterSnapshot("hub-a", 6L, hubSnapV1.globalLastSeq(),
				standbyStore.dataDirPath().toString(), hubSnapV1.clusterId(), "other-host-storage-uuid-001",
				hubSnapV1.channels(), hubSnapV1.members(), hubSnapV1.memberTokenHashes(), hubSnapV1.documents(),
				hubSnapV1.events());
		assertTrue(standbyStore.importClusterSnapshot(samePathDifferentHost),
				"Snapshot with identical path string on a different storageInstanceId must NOT be skipped");
		assertFalse(standbyStore.listChannels().isEmpty());

		// Same storageInstanceId IS skipped as SHARED_STORAGE
		ClusterSnapshot sharedDbSnap = new ClusterSnapshot("hub-a", 7L, hubSnapV1.globalLastSeq() + 10,
				standbyStore.dataDirPath().toString(), hubSnapV1.clusterId(), standbyStore.storageInstanceId(),
				hubSnapV1.channels(), hubSnapV1.members(), hubSnapV1.memberTokenHashes(), hubSnapV1.documents(),
				hubSnapV1.events());
		assertEquals(SnapshotImportOutcome.SHARED_STORAGE, standbyStore.importClusterSnapshotWithOutcome(sharedDbSnap));
		assertEquals(SnapshotImportOutcome.ALREADY_CURRENT,
				standbyStore.importClusterSnapshotWithOutcome(samePathDifferentHost));

		// 2. Out-of-order / older epoch or sequence snapshots return REJECTED_STALE (#10 + Codex Recheck P1 #4)
		ClusterSnapshot staleEpoch = new ClusterSnapshot("hub-a", 5L, hubSnapV1.globalLastSeq() + 99, "/remote/path",
				hubSnapV1.clusterId(), "other-host-storage-uuid-001", List.of(), List.of(), Map.of(), List.of(),
				List.of());
		assertEquals(SnapshotImportOutcome.REJECTED_STALE, standbyStore.importClusterSnapshotWithOutcome(staleEpoch),
				"Lower epoch snapshot must return REJECTED_STALE");

		ClusterSnapshot staleSeq = new ClusterSnapshot("hub-a", 6L, Math.max(0L, hubSnapV1.globalLastSeq() - 1),
				"/remote/path", hubSnapV1.clusterId(), "other-host-storage-uuid-001", List.of(), List.of(), Map.of(),
				List.of(), List.of());
		assertEquals(SnapshotImportOutcome.REJECTED_STALE, standbyStore.importClusterSnapshotWithOutcome(staleSeq),
				"Lower seq at same epoch must return REJECTED_STALE");
		assertFalse(standbyStore.listChannels().isEmpty());

		// 3. Non-empty local store with a different clusterId refuses destructive snapshot replacement (#10)
		var localJoin = unrelatedStore.joinChannel("precious-local-work", "local-agent", "Local", "agy", null, null,
				"COORDINATOR", false, "Must never be wiped by unrelated discovered Hub");
		String secretReconnectToken = localJoin.reconnectToken();
		assertNotNull(secretReconnectToken);
		assertThrows(IllegalStateException.class, () -> unrelatedStore.importClusterSnapshot(samePathDifferentHost));
		assertEquals(1, unrelatedStore.listChannels().size());
		assertEquals("precious-local-work", unrelatedStore.listChannels().get(0).name());

		// 4. Atomic in-transaction requestId dedup survives snapshot replication to a promoted store AND stores zero plaintext tokens!
		long seqBefore = unrelatedStore.latestEventSeq("precious-local-work");
		Object firstMsg = unrelatedStore.executeIdempotentRpc("req-msg-001", "postMessage", () -> unrelatedStore
				.postMessage("precious-local-work", "local-agent", "CHAT", null, "Exactly once!", List.of()));
		Object retriedMsg = unrelatedStore.executeIdempotentRpc("req-msg-001", "postMessage", () -> unrelatedStore
				.postMessage("precious-local-work", "local-agent", "CHAT", null, "Exactly once!", List.of()));
		assertEquals(seqBefore + 1, unrelatedStore.latestEventSeq("precious-local-work"),
				"Retried RPC with same requestId must not duplicate message");
		long committedMsgSeq = mapper.valueToTree(firstMsg).get("seq").asLong();
		assertEquals(committedMsgSeq, mapper.valueToTree(retriedMsg).get("seq").asLong());

		Object firstDocWrite = unrelatedStore.executeIdempotentRpc("req-doc-001", "writeDocument",
				() -> unrelatedStore.writeDocument("precious-local-work", "PLAN.md", "local-agent",
						"# Plan v2 (Committed before dropped response)\n", 1L, "v2 update", null, null, null));
		Object retriedDocWrite = unrelatedStore.executeIdempotentRpc("req-doc-001", "writeDocument",
				() -> unrelatedStore.writeDocument("precious-local-work", "PLAN.md", "local-agent",
						"# Plan v2 (Committed before dropped response)\n", 1L, "v2 update", null, null, null));
		assertEquals(2L, ((DocumentSummary) firstDocWrite).version());
		assertEquals(2L, mapper.convertValue(retriedDocWrite, DocumentSummary.class).version());

		// Export snapshot from original store -> verify NO plaintext reconnectToken appears anywhere in serialized snapshot
		ClusterSnapshot exportedWithDedup = unrelatedStore.exportClusterSnapshot("hub-u", 9L);
		String serializedSnap = mapper.writeValueAsString(exportedWithDedup);
		assertFalse(serializedSnap.contains(secretReconnectToken),
				"Exported ClusterSnapshot / processedRequests must NEVER contain plaintext reconnectToken");

		// Import into promoted standby store and replay BOTH requestIds -> zero duplicate message, zero CAS error!
		TigerTeamStore promotedStore = newIsolatedStore(tempRoot.resolve("promoted-standby"));
		assertEquals(SnapshotImportOutcome.APPLIED, promotedStore.importClusterSnapshotWithOutcome(exportedWithDedup));
		long seqOnPromotedBeforeReplay = promotedStore.latestEventSeq("precious-local-work");
		Object crossHubMsgReplay = promotedStore.executeIdempotentRpc("req-msg-001", "postMessage", () -> promotedStore
				.postMessage("precious-local-work", "local-agent", "CHAT", null, "Exactly once!", List.of()));
		assertEquals(committedMsgSeq, mapper.valueToTree(crossHubMsgReplay).get("seq").asLong(),
				"Cross-hub replay after promotion must return original seq without duplicating message");
		assertEquals(seqOnPromotedBeforeReplay, promotedStore.latestEventSeq("precious-local-work"));

		Object crossHubDocReplay = promotedStore.executeIdempotentRpc("req-doc-001", "writeDocument",
				() -> promotedStore.writeDocument("precious-local-work", "PLAN.md", "local-agent",
						"# Plan v2 (Committed before dropped response)\n", 1L, "v2 update", null, null, null));
		assertEquals(2L, mapper.convertValue(crossHubDocReplay, DocumentSummary.class).version(),
				"Cross-hub replay of expectedVersion=1 write after promotion must return committed v2 cleanly");
	}

	@Test
	void forwardedOfflineRemovalRequiresTheCoordinatorSession() {
		String ch = "rpc-offline-removal";
		String key = cluster.effectiveLoopbackClusterSecret();
		var coord = store.joinChannel(ch, "lead", "Leader", "agy", null, null, "COORDINATOR", false, null);
		store.joinChannel(ch, "worker", "Worker", "codex", null, null, "COLLABORATOR", false, null);
		store.markAgentOffline(ch, "worker", null, "stopped", System.currentTimeMillis());
		for (String actor : List.of("operator", "lead")) {
			assertEquals(403, signedLoopbackRpc(key, Map.of("op", "removeOfflineAgent", "args",
					Map.of("channel", ch, "actorId", actor, "targetAgentId", "worker"))).statusCode());
		}
		var request = Map.<String, Object> of("op", "removeOfflineAgent", "requestId", "rpc-offline-1", "args", Map
				.of("channel", ch, "actorId", "lead", "targetAgentId", "worker", "agentToken", coord.reconnectToken()));
		assertEquals(200, signedLoopbackRpc(key, request).statusCode());
		long seq = store.latestEventSeq(ch);
		assertEquals(200, signedLoopbackRpc(key, request).statusCode());
		assertEquals(seq, store.latestEventSeq(ch));
		assertTrue(store.getChannelState(ch, null, 0).members().stream().noneMatch(m -> m.agentId().equals("worker")));
	}

	@Test
	void loopbackClusterRpcRequiresLocalKeyBlocksBrowserCsrfAndForbidsOperatorActor() {
		// 1. Per-install local-cluster.key is generated automatically in zero-config mode
		Path keyFile = store.dataDirPath().resolve("local-cluster.key");
		assertTrue(Files.isRegularFile(keyFile), "Expected per-install local-cluster.key in dataDir");
		String localSecret = cluster.effectiveLoopbackClusterSecret();
		assertTrue(localSecret.length() >= 64);

		store.joinChannel("rpc-boundary-ch", "coord-agent", "Coordinator", "agy", null, null, "COORDINATOR", false,
				null);
		store.writeDocument("rpc-boundary-ch", "reviews/secret.md", "coord-agent", "Restricted review", 0L, "Create",
				"READ_WRITE", "NONE", null);

		byte[] maliciousCreate = mapper.writeValueAsBytes(Map.of("op", "createChannel", "args",
				Map.of("channel", "csrf-created", "description", "hijack", "creatorId", "operator")));

		// 2. Unsigned loopback POST /api/cluster/rpc is rejected with 401 even when TIGERTEAM_AUTH_TOKEN is unset
		Response unsignedResp = RestAssured.given().header("Content-Type", "application/json").body(maliciousCreate)
				.post("/api/cluster/rpc");
		assertEquals(401, unsignedResp.statusCode());

		// 3. Browser simple-POST Content-Type: text/plain is rejected with 415
		Response textPlainResp = RestAssured.given().header("Content-Type", "text/plain").body(maliciousCreate)
				.post("/api/cluster/rpc");
		assertEquals(415, textPlainResp.statusCode());

		// 4. Cross-site Origin, Sec-Fetch-Site, and DNS-rebinding Host headers are rejected with 403 even if signed
		String ts = Long.toString(Instant.now().getEpochSecond());
		String nonce = TigerTeamTlsAndAuth.randomHex(16);
		String sig = TigerTeamTlsAndAuth.computeRequestSignature(localSecret,
				TigerTeamTlsAndAuth.LOOPBACK_CHANNEL_BINDING, "POST", "/api/cluster/rpc", ts, nonce,
				TigerTeamTlsAndAuth.sha256Hex(maliciousCreate));

		Response foreignOriginResp = RestAssured.given().header("Content-Type", "application/json")
				.header("Origin", "https://evil.example").header("Sec-Fetch-Site", "cross-site")
				.header(TigerTeamTlsAndAuth.HEADER_AUTH_TS, ts).header(TigerTeamTlsAndAuth.HEADER_AUTH_NONCE, nonce)
				.header(TigerTeamTlsAndAuth.HEADER_AUTH_SIG, sig).body(maliciousCreate).post("/api/cluster/rpc");
		assertEquals(403, foreignOriginResp.statusCode());

		Response dnsRebindResp = RestAssured.given().header("Content-Type", "application/json")
				.header("Host", "evil.rebind.attacker:8089").header(TigerTeamTlsAndAuth.HEADER_AUTH_TS, ts)
				.header(TigerTeamTlsAndAuth.HEADER_AUTH_NONCE, TigerTeamTlsAndAuth.randomHex(16))
				.header(TigerTeamTlsAndAuth.HEADER_AUTH_SIG, sig).body(maliciousCreate).post("/api/cluster/rpc");
		assertEquals(403, dnsRebindResp.statusCode());

		// 5. Even a validly signed cluster RPC is strictly forbidden from acting as 'operator' (returns 403)
		assertEquals(403,
				signedLoopbackRpc(localSecret,
						Map.of("op", "createChannel", "args", Map.of("channel", "op-rpc-ch", "creatorId", "operator")))
						.statusCode());
		assertEquals(403,
				signedLoopbackRpc(localSecret, Map.of("op", "postMessage", "args", Map.of("channel", "rpc-boundary-ch",
						"actorId", "operator", "kind", "DIRECTIVE", "body", "@all hijacked directive"))).statusCode());
		assertEquals(403,
				signedLoopbackRpc(
						localSecret, Map
								.of("op", "writeDocument", "args",
										Map.of("channel", "rpc-boundary-ch", "docName", "PLAN.md", "actorId",
												"operator", "content", "# Overwritten by fake operator\n")))
						.statusCode());
		assertEquals(403,
				signedLoopbackRpc(localSecret, Map.of("op", "readDocument", "args",
						Map.of("channel", "rpc-boundary-ch", "docName", "reviews/secret.md", "viewerId", "operator")))
						.statusCode());

		// 6. A signed cluster RPC also cannot impersonate a claimed agent ('coord-agent') without its reconnectToken!
		assertEquals(403,
				signedLoopbackRpc(
						localSecret, Map
								.of("op", "writeDocument", "args",
										Map.of("channel", "rpc-boundary-ch", "docName", "PLAN.md", "actorId",
												"coord-agent", "content", "# Spoofed without agentToken\n")))
						.statusCode());
		assertEquals(403,
				signedLoopbackRpc(localSecret,
						Map.of("op", "readDocument", "args", Map.of("channel", "rpc-boundary-ch", "docName",
								"reviews/secret.md", "viewerId", "coord-agent", "agentToken", "wrong-reconnect-token")))
						.statusCode());

		assertEquals(1L, store.readDocument("rpc-boundary-ch", "PLAN.md", "coord-agent", null).summary().version(),
				"PLAN.md must remain completely untouched after rejected operator/spoofed RPC attempts");
	}

	@Test
	void pinnedTrustManagerAbortsHandshakeBeforeTransmittingAnyHttpHeaders() throws Exception {
		SelfSignedTlsIdentity expectedCert = TigerTeamTlsAndAuth.generateSelfSignedIdentity("expected-hub");
		SelfSignedTlsIdentity actualServerCert = TigerTeamTlsAndAuth.generateSelfSignedIdentity("different-hub");
		AtomicInteger httpHandlerEntries = new AtomicInteger();

		HttpsServer server = HttpsServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
		server.setHttpsConfigurator(
				new HttpsConfigurator(TigerTeamTlsAndAuth.createServerSslContext(actualServerCert)));
		server.createContext("/api/cluster/rpc", ex -> {
			httpHandlerEntries.incrementAndGet();
			byte[] out = "{\"ok\":true}".getBytes(StandardCharsets.UTF_8);
			ex.sendResponseHeaders(200, out.length);
			ex.getResponseBody().write(out);
			ex.close();
		});
		server.start();
		int port = server.getAddress().getPort();
		URI targetUri = URI.create("https://127.0.0.1:" + port + "/api/cluster/rpc");

		TlsPinRegistry pins = new TlsPinRegistry();
		HttpClient pinnedClient = HttpClient.newBuilder().version(HttpClient.Version.HTTP_1_1)
				.sslContext(TigerTeamTlsAndAuth.createPinnedClusterClientSslContext(pins))
				.connectTimeout(Duration.ofSeconds(2)).build();

		try {
			HttpRequest signedReq = HttpRequest.newBuilder(targetUri)
					.header(TigerTeamTlsAndAuth.HEADER_AUTH_SIG, "sensitive-signature-must-never-leave-client").GET()
					.build();

			// 1. Unpinned endpoint: rejected inside TrustManager during TLS handshake -> 0 HTTP requests reach server
			assertThrows(SSLHandshakeException.class,
					() -> pinnedClient.send(signedReq, HttpResponse.BodyHandlers.ofString()));
			assertEquals(0, httpHandlerEntries.get(),
					"Unpinned peer must be rejected during TLS handshake before any HTTP bytes reach the server");

			// 2. Mismatched pin (certificate rotated to attacker cert): rejected during TLS handshake -> 0 HTTP requests
			pins.pin("127.0.0.1", port, expectedCert.channelBinding());
			assertThrows(SSLHandshakeException.class,
					() -> pinnedClient.send(signedReq, HttpResponse.BodyHandlers.ofString()));
			assertEquals(0, httpHandlerEntries.get(),
					"Mismatched certificate pin must abort TLS handshake before any HTTP headers leave the client");

			// 3. Matching pin (verified via /api/cluster/hello): TLS handshake succeeds
			pins.pin("127.0.0.1", port, actualServerCert.channelBinding());
			HttpResponse<String> okResp = pinnedClient.send(signedReq, HttpResponse.BodyHandlers.ofString());
			assertEquals(200, okResp.statusCode());
			assertEquals(1, httpHandlerEntries.get());
		} finally {
			server.stop(0);
		}
	}

	@Test
	void collidingDocumentResourcePathsAndConnectionLevelPushNotificationsNeverFailOrThrow() throws Exception {
		AtomicReference<McpConnection.Status> openStatus = new AtomicReference<>(McpConnection.Status.IN_OPERATION);
		List<JsonObject> pushedNotifications = new CopyOnWriteArrayList<>();
		McpConnection connCoord = stubConnection("push-coord-conn", openStatus);
		McpConnection connClaude = stubSenderConnection("push-claude-conn", openStatus, McpLog.LogLevel.INFO,
				pushedNotifications);
		// Poisoned request-scoped McpLog simulating an already-closed HTTP POST response
		McpLog poisonedRequestLog = (McpLog) Proxy.newProxyInstance(McpLog.class.getClassLoader(),
				new Class<?>[] {McpLog.class}, (proxy, method, args) -> {
					if ("equals".equals(method.getName())) {
						return proxy == args[0];
					}
					if ("hashCode".equals(method.getName())) {
						return System.identityHashCode(proxy);
					}
					throw new IllegalStateException("Response has already been written");
				});

		tools.joinChannel("res-collision-ch", "gemini", "Gemini", "agy", null, null, null, null, "COORDINATOR", false,
				null, null, null, null, connCoord, poisonedRequestLog);
		tools.joinChannel("res-collision-ch", "claude", "Claude", "claude-code", null, null, null, null, null, false,
				null, null, null, null, connClaude, poisonedRequestLog);

		List<ChannelEvent> sseEvents = new CopyOnWriteArrayList<>();
		Runnable unsub = eventHub.subscribeSse(ev -> {
			if ("res-collision-ch".equals(ev.channel())) {
				sseEvents.add(ev);
			}
		});

		try {
			// Write pairs of document paths whose flattened separator names would otherwise collide:
			//   api/v2-notes.md  vs  api-v2/notes.md
			//   a_b/c.md         vs  a/b_c.md
			assertFalse(tools.writeDocument("res-collision-ch", "api/v2-notes.md", "v2 slash", "create 1", 0L, null,
					null, null, null, connCoord).isError());
			assertFalse(tools.writeDocument("res-collision-ch", "api-v2/notes.md", "v2 hyphen", "create 2", 0L, null,
					null, null, null, connCoord).isError());
			assertFalse(tools.writeDocument("res-collision-ch", "a_b/c.md", "under-slash", "create 3", 0L, null, null,
					null, null, connCoord).isError());
			assertFalse(tools.writeDocument("res-collision-ch", "a/b_c.md", "slash-under", "create 4", 0L, null, null,
					null, null, connCoord).isError());

			tools.postMessage("res-collision-ch", "Hey @claude both colliding doc pairs are ready!", "REVIEW_REQUEST",
					"Resource check", null, null, connCoord, null);

			// SSE fan-out must never abort: all 4 DOCUMENT_CREATED events + 1 MESSAGE_POSTED event must arrive
			assertEquals(4L, sseEvents.stream().filter(e -> e.type() == EventType.DOCUMENT_CREATED).count(),
					"Colliding path structures must not abort event fan-out to operator SSE stream");
			assertEquals(1L, sseEvents.stream().filter(e -> e.type() == EventType.MESSAGE_POSTED).count());

			// Connection-level Sender must receive notifications/message without ever touching request-scoped McpLog
			assertEquals(5, pushedNotifications.size());
			assertTrue(
					pushedNotifications.stream().allMatch(n -> "notifications/message".equals(n.getString("method"))));
			assertTrue(pushedNotifications.stream()
					.anyMatch(n -> n.encode().contains("Resource check") && n.encode().contains("@claude")));

			// Also exercise a real completed Streamable HTTP /mcp session becoming idle, followed by a mention
			Response initResp = RestAssured.given().header("Content-Type", "application/json")
					.header("Accept", "application/json, text/event-stream")
					.body(mapper
							.writeValueAsBytes(
									Map.of("jsonrpc", "2.0", "id", 1, "method", "initialize", "params",
											Map.of("protocolVersion", "2025-06-18", "capabilities", Map.of(),
													"clientInfo", Map.of("name", "idle-http-test", "version", "1.0")))))
					.post("/mcp");
			assertEquals(200, initResp.statusCode());
			String mcpSessionId = initResp.getHeader("Mcp-Session-Id");
			assertNotNull(mcpSessionId);

			RestAssured.given().header("Content-Type", "application/json")
					.header("Accept", "application/json, text/event-stream").header("Mcp-Session-Id", mcpSessionId)
					.body(mapper.writeValueAsBytes(Map.of("jsonrpc", "2.0", "method", "notifications/initialized")))
					.post("/mcp");

			Response joinHttpResp = RestAssured.given().header("Content-Type", "application/json")
					.header("Accept", "application/json, text/event-stream").header("Mcp-Session-Id", mcpSessionId)
					.body(mapper.writeValueAsBytes(Map.of("jsonrpc", "2.0", "id", 2, "method", "tools/call", "params",
							Map.of("name", "joinChannel", "arguments",
									Map.of("channel", "res-collision-ch", "agentId", "http-idle-worker")))))
					.post("/mcp");
			assertEquals(200, joinHttpResp.statusCode());

			// HTTP POST response is now completely finished and closed; posting a mention must succeed cleanly
			tools.postMessage("res-collision-ch", "Ping @http-idle-worker after HTTP response finished", "CHAT", null,
					null, null, connCoord, null);
			assertEquals(2L, sseEvents.stream().filter(e -> e.type() == EventType.MESSAGE_POSTED).count());
		} finally {
			unsub.run();
		}
	}

	@Test
	void lostReconnectTokenCanBeResetByCoordinatorForOfflineMemberOrByLocalhostOperator() throws Exception {
		AtomicReference<McpConnection.Status> coordStatus = new AtomicReference<>(McpConnection.Status.IN_OPERATION);
		AtomicReference<McpConnection.Status> worker1Status = new AtomicReference<>(McpConnection.Status.IN_OPERATION);
		AtomicReference<McpConnection.Status> peerStatus = new AtomicReference<>(McpConnection.Status.IN_OPERATION);
		AtomicReference<McpConnection.Status> worker2Status = new AtomicReference<>(McpConnection.Status.IN_OPERATION);

		McpConnection connCoord = stubConnection("rst-coord", coordStatus);
		McpConnection connWorker1 = stubConnection("rst-worker-1", worker1Status);
		McpConnection connPeer = stubConnection("rst-peer", peerStatus);
		McpConnection connWorker2 = stubConnection("rst-worker-2", worker2Status);

		tools.joinChannel("token-reset-ch", "coord", "Coordinator", "agy", null, null, null, null, "COORDINATOR", false,
				null, null, null, null, connCoord, null);
		JsonNode firstWorkerJoin = mapper.readTree(
				((TextContent) tools.joinChannel("token-reset-ch", "worker", "Worker", "claude-code", null, null, null,
						null, null, false, null, null, null, null, connWorker1, null).firstContent()).text());
		String originalToken = firstWorkerJoin.get("reconnectToken").asString();
		tools.joinChannel("token-reset-ch", "peer", "Peer", "codex", null, null, null, null, null, false, null, null,
				null, null, connPeer, null);

		// 1. Collaborator cannot reset another agent's session token
		assertThrows(ToolCallException.class,
				() -> tools.resetAgentSession("token-reset-ch", "worker", "unauthorized", null, connPeer));

		// 2. Coordinator cannot reset an actively ONLINE member's token
		assertThrows(ToolCallException.class,
				() -> tools.resetAgentSession("token-reset-ch", "worker", "still online", null, connCoord));

		// 3. Worker shell crashes/closes and loses its reconnectToken
		worker1Status.set(McpConnection.Status.CLOSED);
		eventHub.reapClosedSessions();

		// Rejoining without the lost token is blocked prior to reset
		assertThrows(ToolCallException.class, () -> tools.joinChannel("token-reset-ch", "worker", "Worker Restarted",
				"claude-code", null, null, null, null, null, false, null, null, null, null, connWorker2, null));

		// 4. Coordinator resets the OFFLINE worker's session -> restarted worker can now rejoin and gets a new token
		JsonNode resetMember = mapper.readTree(tools.resetAgentSession("token-reset-ch", "worker",
				"Worker restarted and lost reconnectToken", null, connCoord));
		assertEquals("worker", resetMember.get("agentId").asString());

		JsonNode secondWorkerJoin = mapper
				.readTree(
						((TextContent) tools
								.joinChannel("token-reset-ch", "worker", "Worker Restarted", "claude-code", null, null,
										null, null, null, false, null, null, null, null, connWorker2, null)
								.firstContent()).text());
		String rotatedToken = secondWorkerJoin.get("reconnectToken").asString();
		assertNotNull(rotatedToken);
		assertFalse(originalToken.equals(rotatedToken), "Rejoin after reset must mint a fresh reconnectToken");

		// 5. Localhost Operator Console REST endpoint can also unlock reconnect for any member
		Response opResetResp = RestAssured.given().header("Content-Type", "application/json")
				.body(mapper.writeValueAsBytes(Map.of("reason", "Operator unlocked reconnect")))
				.post("/api/channels/token-reset-ch/members/worker/reset-session");
		assertEquals(200, opResetResp.statusCode());

		McpConnection connWorker3 = stubConnection("rst-worker-3",
				new AtomicReference<>(McpConnection.Status.IN_OPERATION));
		ToolResponse thirdJoin = tools.joinChannel("token-reset-ch", "worker", "Worker After Operator Unlock",
				"claude-code", null, null, null, null, null, false, null, null, null, null, connWorker3, null);
		assertFalse(thirdJoin.isError());
	}

	@Test
	void tildeExpansionSnapshotPathEscapePreventionAndPersistedMonotonicEpochs(
		@TempDir
		Path tempRoot) {
		// 1. '~' expands cleanly to user.home (never creating a literal './~' folder)
		Path home = Path.of(System.getProperty("user.home")).toAbsolutePath().normalize();
		assertEquals(home, TigerTeamStore.resolveDataDirPath("~"));
		assertEquals(home.resolve(".tigerteam-mcp"), TigerTeamStore.resolveDataDirPath("~/.tigerteam-mcp"));
		assertEquals(home.resolve(".tigerteam-mcp"), TigerTeamStore.resolveDataDirPath("~\\.tigerteam-mcp"));

		// 2. Malicious snapshot import with path-traversal channel or docName is rejected before touching disk
		Path mirrorRoot = tempRoot.resolve("mirror-sandbox/.tigerteam-mcp");
		TigerTeamStore mirroringStore = newIsolatedStore(mirrorRoot, true);
		String now = Instant.now().toString();

		ClusterSnapshot badChannelSnap = new ClusterSnapshot("evil-hub", 5L, 1L, "/evil", mirroringStore.clusterId(),
				"evil-storage-1", List.of(new ReplicatedChannelDump("../../escaped-dir", "bad", "mallory", now, now)),
				List.of(), Map.of(), List.of(), List.of());
		assertThrows(IllegalArgumentException.class, () -> mirroringStore.importClusterSnapshot(badChannelSnap));
		assertFalse(Files.exists(tempRoot.resolve("escaped-dir")));

		ClusterSnapshot badDocSnap = new ClusterSnapshot("evil-hub", 6L, 2L, "/evil", mirroringStore.clusterId(),
				"evil-storage-2", List.of(new ReplicatedChannelDump("safe-ch", "ok", "alice", now, now)), List.of(),
				Map.of(),
				List.of(new ReplicatedDocumentDump("safe-ch", "../../pwned.md", "text/markdown", "evil", 1L, 4, "h",
						AccessLevel.READ_WRITE, AccessLevel.READ, "alice", "alice", now, now, Map.of(),
						List.of(new ReplicatedRevisionDump(1L, "evil", 4, "h", "alice", "init", now)))),
				List.of());
		assertThrows(IllegalArgumentException.class, () -> mirroringStore.importClusterSnapshot(badDocSnap));
		assertFalse(Files.exists(mirrorRoot.resolve("channels/pwned.md")));
		assertFalse(Files.exists(tempRoot.resolve("pwned.md")));

		// 3. Persisted monotonic Hub epochs never restart at 1 across restarts on the same SQLite directory
		Path sharedEpochDir = tempRoot.resolve("persisted-epochs");
		TigerTeamStore firstBoot = newIsolatedStore(sharedEpochDir, false);
		assertEquals(0L, firstBoot.currentPersistedEpoch());
		assertEquals(1L, firstBoot.allocateNextHubEpoch(1L));
		assertEquals(2L, firstBoot.allocateNextHubEpoch(1L));
		assertEquals(5L, firstBoot.allocateNextHubEpoch(5L));

		TigerTeamStore secondBoot = newIsolatedStore(sharedEpochDir, false);
		assertEquals(5L, secondBoot.currentPersistedEpoch(),
				"Restarted store must reload persisted local_hub_epoch from SQLite");
		assertEquals(6L, secondBoot.allocateNextHubEpoch(1L),
				"Epoch allocation after restart must strictly exceed previous persisted epoch");

		// 4. Empty local store with higher prior standalone epoch (e.g. local_hub_epoch=3, 0 channels) adopts an
		// existing remote LAN Hub snapshot at lower epoch (e.g. hubEpoch=2) cleanly while still rejecting stale
		// lower-epoch snapshots within the same adopted cluster afterwards
		Path emptyLocalDir = tempRoot.resolve("empty-local-joining-lan");
		TigerTeamStore emptyLocal = newIsolatedStore(emptyLocalDir, false);
		assertEquals(1L, emptyLocal.allocateNextHubEpoch(1L));
		assertEquals(2L, emptyLocal.allocateNextHubEpoch(1L));
		assertEquals(3L, emptyLocal.allocateNextHubEpoch(1L));
		String priorStandaloneClusterId = emptyLocal.clusterId();

		String adoptedClusterId = "lan-macmini-cluster-uuid";
		ClusterSnapshot lanHubSnap = new ClusterSnapshot("macmini-cd6e82a6", 2L, 0L, "/Users/marcus/.tigerteam-mcp",
				adoptedClusterId, "macmini-storage-uuid", List.of(), List.of(), Map.of(), List.of(), List.of());
		assertEquals(SnapshotImportOutcome.APPLIED, emptyLocal.importClusterSnapshotWithOutcome(lanHubSnap),
				"Empty standalone local DB must adopt lower-epoch existing LAN cluster snapshot");
		assertEquals(adoptedClusterId, emptyLocal.clusterId());
		assertFalse(priorStandaloneClusterId.equals(emptyLocal.clusterId()));
		assertEquals(2L, emptyLocal.currentPersistedEpoch());
		assertEquals(2L, emptyLocal.lastAuthoritativeEpoch());

		// Once adopted into 'lan-macmini-cluster-uuid' at epoch=2, a stale epoch=1 snapshot of THAT cluster is rejected!
		ClusterSnapshot staleSameCluster = new ClusterSnapshot("old-macmini", 1L, 0L, "/Users/marcus/.tigerteam-mcp",
				adoptedClusterId, "macmini-storage-uuid", List.of(), List.of(), Map.of(), List.of(), List.of());
		assertEquals(SnapshotImportOutcome.REJECTED_STALE,
				emptyLocal.importClusterSnapshotWithOutcome(staleSameCluster));
	}

	@Test
	void delayedSnapshotFetchDuringConcurrentLeadershipSwitchNeverDeadlocks() throws Exception {
		String localSecret = cluster.effectiveLoopbackClusterSecret();
		String now = Instant.now().toString();
		ClusterSnapshot baseline = store.exportClusterSnapshot("base", 1L);
		long baseSeq = baseline.globalLastSeq();

		List<ReplicatedChannelDump> slowChannels = new ArrayList<>(baseline.channels());
		slowChannels.add(new ReplicatedChannelDump("stale-slow-hub-ch", "Should be discarded", "gemini", now, now));
		ClusterSnapshot slowSnap = new ClusterSnapshot("slow-hub", 40L, baseSeq + 1L, "/slow-dir", baseline.clusterId(),
				"distinct-slow-storage-id", slowChannels, baseline.members(), baseline.memberTokenHashes(),
				baseline.documents(), baseline.events());

		List<ReplicatedChannelDump> fastChannels = new ArrayList<>(baseline.channels());
		fastChannels.add(new ReplicatedChannelDump("fresh-fast-hub-ch", "Authoritative leader", "gemini", now, now));
		ClusterSnapshot fastSnap = new ClusterSnapshot("fast-hub", 41L, baseSeq + 2L, "/fast-dir", baseline.clusterId(),
				"distinct-fast-storage-id", fastChannels, baseline.members(), baseline.memberTokenHashes(),
				baseline.documents(), baseline.events());

		CountDownLatch slowSnapshotEntered = new CountDownLatch(1);
		CountDownLatch releaseSlowSnapshot = new CountDownLatch(1);

		HttpServer slowServer = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
		slowServer.setExecutor(Executors.newCachedThreadPool());
		HttpServer fastServer = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
		fastServer.setExecutor(Executors.newCachedThreadPool());

		String slowUrl = "http://127.0.0.1:" + slowServer.getAddress().getPort();
		String fastUrl = "http://127.0.0.1:" + fastServer.getAddress().getPort();

		slowServer.createContext("/api/cluster/hello", ex -> {
			String nonce = ex.getRequestHeaders().getFirst(TigerTeamTlsAndAuth.HEADER_HELLO_NONCE);
			ex.getResponseHeaders().add(TigerTeamTlsAndAuth.HEADER_SERVER_PROOF, TigerTeamTlsAndAuth
					.computeHelloServerProof(localSecret, TigerTeamTlsAndAuth.LOOPBACK_CHANNEL_BINDING, nonce));
			byte[] out = "{\"ok\":true}".getBytes(StandardCharsets.UTF_8);
			ex.sendResponseHeaders(200, out.length);
			ex.getResponseBody().write(out);
			ex.close();
		});
		slowServer.createContext("/api/cluster/health", ex -> {
			byte[] out = mapper.writeValueAsBytes(
					new HubHealth("slow-hub", TigerTeamModel.ClusterMode.HUB, 40L, baseSeq + 1L, slowUrl, slowUrl,
							"Linux", "x86_64", "/slow-dir", now, baseline.clusterId(), "distinct-slow-storage-id"));
			ex.getResponseHeaders().add("Content-Type", "application/json");
			ex.sendResponseHeaders(200, out.length);
			ex.getResponseBody().write(out);
			ex.close();
		});
		slowServer.createContext("/api/cluster/heartbeat", ex -> {
			byte[] out = "{\"ok\":true}".getBytes(StandardCharsets.UTF_8);
			ex.sendResponseHeaders(200, out.length);
			ex.getResponseBody().write(out);
			ex.close();
		});
		slowServer.createContext("/api/cluster/stream", ex -> {
			ex.getResponseHeaders().add("Content-Type", "text/event-stream");
			ex.sendResponseHeaders(200, 0);
			ex.getResponseBody().write(": ok\n\n".getBytes(StandardCharsets.UTF_8));
			ex.getResponseBody().flush();
		});
		slowServer.createContext("/api/cluster/snapshot", ex -> {
			slowSnapshotEntered.countDown();
			try {
				releaseSlowSnapshot.await(5, TimeUnit.SECONDS);
			} catch (InterruptedException ie) {
				Thread.currentThread().interrupt();
			}
			byte[] out = mapper.writeValueAsBytes(slowSnap);
			ex.getResponseHeaders().add("Content-Type", "application/json");
			ex.sendResponseHeaders(200, out.length);
			ex.getResponseBody().write(out);
			ex.close();
		});

		fastServer.createContext("/api/cluster/hello", ex -> {
			String nonce = ex.getRequestHeaders().getFirst(TigerTeamTlsAndAuth.HEADER_HELLO_NONCE);
			ex.getResponseHeaders().add(TigerTeamTlsAndAuth.HEADER_SERVER_PROOF, TigerTeamTlsAndAuth
					.computeHelloServerProof(localSecret, TigerTeamTlsAndAuth.LOOPBACK_CHANNEL_BINDING, nonce));
			byte[] out = "{\"ok\":true}".getBytes(StandardCharsets.UTF_8);
			ex.sendResponseHeaders(200, out.length);
			ex.getResponseBody().write(out);
			ex.close();
		});
		fastServer.createContext("/api/cluster/health", ex -> {
			byte[] out = mapper.writeValueAsBytes(
					new HubHealth("fast-hub", TigerTeamModel.ClusterMode.HUB, 41L, baseSeq + 2L, fastUrl, fastUrl,
							"Linux", "x86_64", "/fast-dir", now, baseline.clusterId(), "distinct-fast-storage-id"));
			ex.getResponseHeaders().add("Content-Type", "application/json");
			ex.sendResponseHeaders(200, out.length);
			ex.getResponseBody().write(out);
			ex.close();
		});
		fastServer.createContext("/api/cluster/heartbeat", ex -> {
			byte[] out = "{\"ok\":true}".getBytes(StandardCharsets.UTF_8);
			ex.sendResponseHeaders(200, out.length);
			ex.getResponseBody().write(out);
			ex.close();
		});
		fastServer.createContext("/api/cluster/stream", ex -> {
			ex.getResponseHeaders().add("Content-Type", "text/event-stream");
			ex.sendResponseHeaders(200, 0);
			ex.getResponseBody().write(": ok\n\n".getBytes(StandardCharsets.UTF_8));
			ex.getResponseBody().flush();
		});
		fastServer.createContext("/api/cluster/snapshot", ex -> {
			byte[] out = mapper.writeValueAsBytes(fastSnap);
			ex.getResponseHeaders().add("Content-Type", "application/json");
			ex.sendResponseHeaders(200, out.length);
			ex.getResponseBody().write(out);
			ex.close();
		});

		slowServer.start();
		fastServer.start();

		try {
			CompletableFuture<Void> slowAttach = CompletableFuture
					.runAsync(() -> cluster.becomeSpoke("slow-hub", slowUrl, 40L));
			assertTrue(slowSnapshotEntered.await(3, TimeUnit.SECONDS),
					"Expected slow snapshot request to be in flight holding snapshotSyncLock");

			// Trigger leadership switch while slowAttach is blocked inside syncSnapshotFromActiveHub!
			CompletableFuture<Void> fastSwitch = CompletableFuture
					.runAsync(() -> cluster.becomeSpoke("fast-hub", fastUrl, 41L));

			// Verify electionLock was acquired without deadlocking against snapshotSyncLock BEFORE releasing slow snapshot!
			long deadline = System.currentTimeMillis() + 2_000L;
			while (System.currentTimeMillis() < deadline
					&& !"fast-hub".equals(cluster.getClusterStatus().activeHubNodeId())) {
				Thread.sleep(20);
			}
			assertEquals("fast-hub", cluster.getClusterStatus().activeHubNodeId(),
					"Leadership transition under electionLock must not deadlock on in-flight snapshotSyncLock");

			// Now release the delayed snapshot response from slow-hub
			releaseSlowSnapshot.countDown();
			slowAttach.get(3, TimeUnit.SECONDS);
			fastSwitch.get(3, TimeUnit.SECONDS);

			assertTrue(store.listChannels().stream().noneMatch(c -> "stale-slow-hub-ch".equals(c.name())),
					"Delayed snapshot from superseded leader 'slow-hub' must be discarded");
			assertTrue(store.listChannels().stream().anyMatch(c -> "fresh-fast-hub-ch".equals(c.name())),
					"Authoritative snapshot from new leader 'fast-hub' must be applied");
		} finally {
			releaseSlowSnapshot.countDown();
			slowServer.stop(0);
			fastServer.stop(0);
			cluster.disableMdnsAndEnsureHubForTest();
		}
	}

	@Test
	void clusterProtocolAndSqliteSchemaVersioningEnforceCompatibilityAndUpgradeRequired(
		@TempDir
		Path tempRoot) throws Exception {
		// 1. Mutual (protocolVersion, minProtocolVersion) compatibility matrix
		assertTrue(TigerTeamModel.isClusterProtocolCompatible(1, 1, 1, 1));
		assertTrue(TigerTeamModel.isClusterProtocolCompatible(1, 1, 0, 0),
				"Legacy 0.1.0 peers omitting protocol version must normalize to v1");
		assertTrue(TigerTeamModel.isClusterProtocolCompatible(2, 1, 1, 1),
				"Additive v2 (min v1) must interoperate with v1");
		assertTrue(TigerTeamModel.isClusterProtocolCompatible(1, 1, 2, 1),
				"v1 must interoperate with additive v2 (min v1)");
		assertFalse(TigerTeamModel.isClusterProtocolCompatible(2, 2, 1, 1), "Breaking v2 (min v2) must reject v1 peer");
		assertFalse(TigerTeamModel.isClusterProtocolCompatible(1, 1, 2, 2), "v1 must reject breaking v2 (min v2) peer");
		assertTrue(TigerTeamModel.isClusterProtocolCompatible(3, 2, 2, 1));
		assertFalse(TigerTeamModel.isClusterProtocolCompatible(3, 3, 2, 1));

		// 2. Live HTTP /api/cluster/* protocol negotiation & HTTP 426 Upgrade Required fencing
		String localSecret = cluster.effectiveLoopbackClusterSecret();
		try {
			// Additive v2 (min v1): accepts both legacy/omitted-header v1 callers and explicit v1 callers
			cluster.setProtocolVersionForTest(2, 1);
			Response additiveHello = RestAssured.get("/api/cluster/hello");
			assertEquals(200, additiveHello.statusCode());
			assertEquals("2", additiveHello.getHeader(TigerTeamClusterService.HEADER_PROTOCOL_VERSION));
			assertEquals("1", additiveHello.getHeader(TigerTeamClusterService.HEADER_MIN_PROTOCOL_VERSION));
			JsonNode additiveHelloJson = mapper.readTree(additiveHello.asString());
			assertEquals(2, additiveHelloJson.get("protocolVersion").asInt());
			assertEquals(1, additiveHelloJson.get("minProtocolVersion").asInt());

			assertEquals(200, signedLoopbackGetWithProto(localSecret, "/api/cluster/health", null, null).statusCode(),
					"Additive v2 (min v1) server must accept 0.1.0 caller omitting version headers");
			assertEquals(200,
					signedLoopbackRpcWithProto(localSecret, Map.of("op", "listChannels", "args", Map.of()), 1, 1)
							.statusCode(),
					"Additive v2 (min v1) server must accept v1 RPC caller");

			// Breaking v2 (min v2): fences omitted-header and v1 callers with HTTP 426 Upgrade Required
			cluster.setProtocolVersionForTest(2, 2);
			Response breakingHello = RestAssured.get("/api/cluster/hello");
			assertEquals(200, breakingHello.statusCode());
			assertEquals("2", breakingHello.getHeader(TigerTeamClusterService.HEADER_PROTOCOL_VERSION));
			assertEquals("2", breakingHello.getHeader(TigerTeamClusterService.HEADER_MIN_PROTOCOL_VERSION));

			JsonNode leaseJson = mapper
					.readTree(Files.readString(store.dataDirPath().resolve("hub.json"), StandardCharsets.UTF_8));
			assertEquals(2, leaseJson.get("protocolVersion").asInt());
			assertEquals(2, leaseJson.get("minProtocolVersion").asInt());

			Response legacyHealthResp = signedLoopbackGetWithProto(localSecret, "/api/cluster/health", null, null);
			assertEquals(TigerTeamClusterService.HTTP_UPGRADE_REQUIRED, legacyHealthResp.statusCode());
			assertEquals("ProtocolVersionMismatchException",
					mapper.readTree(legacyHealthResp.asString()).path("errorType").asString());

			Response v1RpcResp = signedLoopbackRpcWithProto(localSecret, Map.of("op", "listChannels", "args", Map.of()),
					1, 1);
			assertEquals(TigerTeamClusterService.HTTP_UPGRADE_REQUIRED, v1RpcResp.statusCode());
			assertEquals("2", v1RpcResp.getHeader(TigerTeamClusterService.HEADER_PROTOCOL_VERSION));
			assertEquals("2", v1RpcResp.getHeader(TigerTeamClusterService.HEADER_MIN_PROTOCOL_VERSION));

			Response v2RpcResp = signedLoopbackRpcWithProto(localSecret, Map.of("op", "listChannels", "args", Map.of()),
					2, 2);
			assertEquals(200, v2RpcResp.statusCode(), "Matching v2 peer must succeed against breaking v2 server");
		} finally {
			cluster.disableMdnsAndEnsureHubForTest();
		}

		// 3. ClusterSnapshot protocol compatibility check in TigerTeamStore
		TigerTeamStore v1Store = newIsolatedStore(tempRoot.resolve("proto-v1-store"));
		v1Store.setProtocolVersionForTest(1, 1);
		String adoptedClusterId = v1Store.clusterId();
		ClusterSnapshot additiveV2Snap = new ClusterSnapshot("hub-v2-add", 2L, 0L, "/remote", adoptedClusterId,
				"remote-storage-v2-add", List.of(), List.of(), Map.of(), List.of(), List.of(), List.of(), List.of(), 2,
				1);
		assertEquals(SnapshotImportOutcome.APPLIED, v1Store.importClusterSnapshotWithOutcome(additiveV2Snap));

		ClusterSnapshot breakingV2Snap = new ClusterSnapshot("hub-v2-break", 3L, 0L, "/remote", adoptedClusterId,
				"remote-storage-v2-break", List.of(), List.of(), Map.of(), List.of(), List.of(), List.of(), List.of(),
				2, 2);
		IllegalStateException snapErr = assertThrows(IllegalStateException.class,
				() -> v1Store.importClusterSnapshotWithOutcome(breakingV2Snap));
		assertTrue(snapErr.getMessage().contains("Incompatible cluster snapshot protocol"), snapErr.getMessage());

		// 4. SQLite schema version guard (PRAGMA user_version + cluster_meta.schema_version / min_reader_schema_version)
		Path breakingDbDir = tempRoot.resolve("sqlite-breaking-v2");
		TigerTeamStore breakingV2Writer = newIsolatedStoreWithSchemaBounds(breakingDbDir, 2, 1, 2);
		breakingV2Writer.joinChannel("v2-only-ch", "coord", "Coord", "agy", null, null, "COORDINATOR", false, null);

		IllegalStateException olderBinaryErr = assertThrows(IllegalStateException.class,
				() -> newIsolatedStoreWithSchemaBounds(breakingDbDir, 1, 1, 1));
		assertTrue(olderBinaryErr.getMessage().contains("requires TigerTeam schema v2+"), olderBinaryErr.getMessage());

		// Additive schema v2 (min_reader_schema_version = 1) remains safely readable by v1 without downgrading v2 metadata
		Path additiveDbDir = tempRoot.resolve("sqlite-additive-v2");
		TigerTeamStore additiveV2Writer = newIsolatedStoreWithSchemaBounds(additiveDbDir, 2, 1, 1);
		additiveV2Writer.joinChannel("additive-ch", "coord", "Coord", "agy", null, null, "COORDINATOR", false, null);

		TigerTeamStore v1ReaderOnAdditiveDb = newIsolatedStoreWithSchemaBounds(additiveDbDir, 1, 1, 1);
		assertEquals(1, v1ReaderOnAdditiveDb.listChannels().size());
		assertEquals("additive-ch", v1ReaderOnAdditiveDb.listChannels().get(0).name());

		TigerTeamStore strictV2Reopen = newIsolatedStoreWithSchemaBounds(additiveDbDir, 2, 2, 1);
		assertEquals(1, strictV2Reopen.listChannels().size(),
				"Opening an additive v2 DB with a v1 binary must not downgrade persisted schema_version=2");

		// Retiring legacy schema v1 in a future v3 (minSupportedSchema = 2) binary fails cleanly with an explicit message
		Path legacyV1DbDir = tempRoot.resolve("sqlite-legacy-v1");
		newIsolatedStoreWithSchemaBounds(legacyV1DbDir, 1, 1, 1);
		IllegalStateException retiredSchemaErr = assertThrows(IllegalStateException.class,
				() -> newIsolatedStoreWithSchemaBounds(legacyV1DbDir, 3, 2, 2));
		assertTrue(retiredSchemaErr.getMessage().contains("uses retired TigerTeam schema v1"),
				retiredSchemaErr.getMessage());
	}

	private Response signedLoopbackGetWithProto(String secret, String path, Integer proto, Integer minProto) {
		String ts = Long.toString(Instant.now().getEpochSecond());
		String nonce = TigerTeamTlsAndAuth.randomHex(16);
		String sig = TigerTeamTlsAndAuth.computeRequestSignature(secret, TigerTeamTlsAndAuth.LOOPBACK_CHANNEL_BINDING,
				"GET", path, ts, nonce, TigerTeamTlsAndAuth.sha256Hex(new byte[0]));
		var spec = RestAssured.given().header(TigerTeamTlsAndAuth.HEADER_AUTH_TS, ts)
				.header(TigerTeamTlsAndAuth.HEADER_AUTH_NONCE, nonce).header(TigerTeamTlsAndAuth.HEADER_AUTH_SIG, sig);
		if (proto != null) {
			spec.header(TigerTeamClusterService.HEADER_PROTOCOL_VERSION, Integer.toString(proto));
		}
		if (minProto != null) {
			spec.header(TigerTeamClusterService.HEADER_MIN_PROTOCOL_VERSION, Integer.toString(minProto));
		}
		return spec.get(path);
	}

	private Response signedLoopbackRpcWithProto(
		String secret, Map<String, Object> rpcPayload, Integer proto, Integer minProto) {
		byte[] bodyBytes = mapper.writeValueAsBytes(rpcPayload);
		String ts = Long.toString(Instant.now().getEpochSecond());
		String nonce = TigerTeamTlsAndAuth.randomHex(16);
		String sig = TigerTeamTlsAndAuth.computeRequestSignature(secret, TigerTeamTlsAndAuth.LOOPBACK_CHANNEL_BINDING,
				"POST", "/api/cluster/rpc", ts, nonce, TigerTeamTlsAndAuth.sha256Hex(bodyBytes));
		var spec = RestAssured.given().header("Content-Type", "application/json")
				.header(TigerTeamTlsAndAuth.HEADER_AUTH_TS, ts).header(TigerTeamTlsAndAuth.HEADER_AUTH_NONCE, nonce)
				.header(TigerTeamTlsAndAuth.HEADER_AUTH_SIG, sig);
		if (proto != null) {
			spec.header(TigerTeamClusterService.HEADER_PROTOCOL_VERSION, Integer.toString(proto));
		}
		if (minProto != null) {
			spec.header(TigerTeamClusterService.HEADER_MIN_PROTOCOL_VERSION, Integer.toString(minProto));
		}
		return spec.body(bodyBytes).post("/api/cluster/rpc");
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

	private static TigerTeamModel.NodeHeartbeatRequest activityBeat(
		String node, String channel, String agent, boolean waiting, String lastToolCallAt) {
		return new TigerTeamModel.NodeHeartbeatRequest(node, TigerTeamModel.ClusterMode.SPOKE, 1L, "", "Linux",
				"x86_64", List.of(new TigerTeamModel.ChannelAgentRef(channel, agent, true, waiting, lastToolCallAt)),
				List.of());
	}

	@Test
	void activitySamplesSurviveMigrationAndSnapshotButWaitsNeverRevive(
		@TempDir
		Path root) throws Exception {
		Path db = root.resolve("activity");
		TigerTeamStore legacy = newIsolatedStoreWithSchemaBounds(db, 1, 1, 1);
		legacy.setProtocolVersionForTest(1, 1);
		String ch = "activity-lease";
		var joined = legacy.joinChannel(ch, "worker", null, null, "", "", null, false, null, "old", true);
		// Remove the additive columns to simulate the physical schema of a real v1 store.
		try (var conn = java.sql.DriverManager.getConnection("jdbc:sqlite:" + db.resolve("tigerteam.db"));
				var stmt = conn.createStatement()) {
			stmt.execute("ALTER TABLE channel_members DROP COLUMN last_tool_call_at");
			stmt.execute("ALTER TABLE channel_members DROP COLUMN waiting_until_ms");
		}
		TigerTeamStore hub = newIsolatedStore(db);
		assertEquals("", hub.getChannelState(ch, "worker", 1).caller().lastToolCallAt());
		var v2 = hub.joinChannel(ch, "worker", null, null, null, null, null, null, null, null, null, false, null,
				"current", true, joined.reconnectToken(), null, null, null, "0.2", 2);
		assertFalse(v2.member().lastToolCallAt().isEmpty());
		long cursor = hub.latestEventSeq(ch);
		long now = System.currentTimeMillis() + 100;
		String call = TigerTeamStore.activityTimestamp(now);
		hub.recordNodeHeartbeat(activityBeat("current", ch, "worker", true, call), now, 10000);
		var waiting = hub.getChannelState(ch, "worker", 1).caller();
		assertTrue(waiting.waitingForEvents());
		assertEquals(call, waiting.lastToolCallAt());
		hub.recordNodeHeartbeat(activityBeat("current", ch, "worker", true, ""), now + 10, 10000);
		var newer = hub.getChannelState(ch, "worker", 1).caller();
		assertEquals(call, newer.lastToolCallAt());
		assertFalse(newer.lastSeenAt().equals(waiting.lastSeenAt()));
		hub.recordNodeHeartbeat(activityBeat("old", ch, "worker", false, ""), now + 20, 10000);
		assertEquals(newer, hub.getChannelState(ch, "worker", 1).caller(), "a former owner must not reclaim a session");
		assertEquals(cursor, hub.latestEventSeq(ch));
		TigerTeamStore standby = newIsolatedStore(root.resolve("standby-activity"));
		assertTrue(standby.importClusterSnapshot(hub.exportClusterSnapshot("test-hub", 3L)));
		var restored = standby.getChannelState(ch, "worker", 1).caller();
		assertFalse(restored.waitingForEvents());
		assertFalse(restored.lastToolCallAt().isEmpty());
		hub.recordNodeHeartbeat(activityBeat("current", ch, "worker", false, v2.member().lastToolCallAt()), now + 30,
				10000);
		var reopened = newIsolatedStore(db).getChannelState(ch, "worker", 1).caller();
		assertFalse(reopened.waitingForEvents());
		assertEquals(call, reopened.lastToolCallAt(), "older activity must not roll the timestamp back");
		hub.recordNodeHeartbeat(activityBeat("current", ch, "worker", true, call), now + 40, 10000);
		hub.expireStaleLeases(now + 11000, "test-hub");
		assertFalse(hub.getChannelState(ch, "worker", 1).caller().waitingForEvents());
		var v1 = hub.joinChannel(ch, "worker", null, null, null, null, null, null, null, null, null, false, null, "old",
				true, v2.reconnectToken(), null, null, null, "0.1", 1);
		assertEquals("", v1.member().lastToolCallAt());
		assertFalse(v1.member().waitingForEvents());
	}

	@Test
	void channelOrdinalsSurviveLegacyWritersAndSnapshotRoundTrips(
		@TempDir
		Path root) throws Exception {
		Path dir = root.resolve("source");
		TigerTeamStore source = newIsolatedStore(dir);
		for (String ch : List.of("ordinal-a", "ordinal-b")) {
			source.joinChannel(ch, "alice", null, "codex", null, null, null, false, null);
		}
		for (String ch : List.of("ordinal-a", "ordinal-b", "ordinal-a")) {
			source.postMessage(ch, "alice", "CHAT", null, "interleaved", List.of());
		}
		ClusterSnapshot initial = source.exportClusterSnapshot("source", 2);
		String url = "jdbc:sqlite:" + dir.resolve("tigerteam.db");
		try (var db = java.sql.DriverManager.getConnection(url); var st = db.createStatement()) {
			st.execute("DROP INDEX idx_channel_events_channel_cseq");
			st.execute("ALTER TABLE channel_events DROP COLUMN channel_seq");
		}
		TigerTeamStore migrated = newIsolatedStore(dir);
		assertEquals(initial.events(), migrated.exportClusterSnapshot("source", 2).events());
		String legacyInsert = """
				INSERT INTO channel_events(channel, event_type, actor_id, target_id, summary, details_json, mentions_json, created_at)
				VALUES ('ordinal-a', 'MESSAGE_POSTED', 'alice', '', 'old writer', '{}', '[]', '2026-01-01T00:00:00Z')
				""";
		try (var db = java.sql.DriverManager.getConnection(url); var st = db.createStatement()) {
			st.executeUpdate(legacyInsert);
			st.executeUpdate(legacyInsert);
			try (var rows = st.executeQuery("SELECT count(*) FROM channel_events WHERE channel_seq = 0")) {
				assertTrue(rows.next());
				assertEquals(2, rows.getInt(1));
			}
		}
		// Before a new writer repairs the tail, the latest ordinal is unknown. A limited
		// scan that ends earlier still reports the ordinal at its own global cursor.
		var latest = migrated.getChannelState("ordinal-a", "alice", 0).channel();
		assertEquals(0L, latest.lastChannelSeq());
		assertEquals(initial.globalLastSeq() + 2, latest.lastEventSeq());
		assertTrue(migrated.listChannels().contains(latest));
		var firstPage = migrated.pollEventsWithCursor("ordinal-a", 0, 1, null, null);
		assertEquals(1L, firstPage.scannedThroughChannelSeq());
		var throughZero = migrated.pollEventsWithCursor("ordinal-a", 0,
				(int) initial.events().stream().filter(e -> e.channel().equals("ordinal-a")).count() + 1, null, null);
		assertEquals(initial.globalLastSeq() + 1, throughZero.scannedThroughSeq());
		assertEquals(0L, throughZero.scannedThroughChannelSeq());
		var tail = migrated.pollEventsWithCursor("ordinal-a", initial.globalLastSeq(), 10, null, null);
		assertEquals(2, tail.events().size());
		assertEquals(latest.lastEventSeq(), tail.scannedThroughSeq());
		assertEquals(0L, tail.scannedThroughChannelSeq());
		var empty = migrated.pollEventsWithCursor("ordinal-a", latest.lastEventSeq(), 10, null, null);
		assertTrue(empty.events().isEmpty());
		assertEquals(0L, empty.scannedThroughChannelSeq());
		migrated.postMessage("ordinal-a", "alice", "CHAT", null, "tail", List.of());
		assertOrdinals(migrated);
		// Interleaved holes require renumbering already-assigned rows as well.
		try (var db = java.sql.DriverManager.getConnection(url); var st = db.createStatement()) {
			st.executeUpdate("UPDATE channel_events SET channel_seq=0 WHERE channel='ordinal-a' AND channel_seq=2");
			st.executeUpdate("UPDATE channel_events SET channel_seq=99 WHERE channel='ordinal-a' AND channel_seq=3");
		}
		migrated.postMessage("ordinal-a", "alice", "CHAT", null, "repaired", List.of());
		assertOrdinals(migrated);
		ClusterSnapshot complete = migrated.exportClusterSnapshot("source", 3);
		TigerTeamStore replica = newIsolatedStore(root.resolve("replica"));
		assertTrue(replica.importClusterSnapshot(complete));
		assertEquals(complete.events(), replica.exportClusterSnapshot("replica", 4).events());

		// A v1 Hub omits ordinals. Reverse the input to test assignment by global seq.
		var old = (tools.jackson.databind.node.ObjectNode) mapper.valueToTree(complete);
		var reversed = old.putArray("events");
		for (ChannelEvent event : complete.events().reversed()) {
			var row = (tools.jackson.databind.node.ObjectNode) mapper.valueToTree(event);
			row.remove("channelSeq");
			reversed.add(row);
		}
		TigerTeamStore legacyReplica = newIsolatedStore(root.resolve("legacy"));
		assertTrue(legacyReplica.importClusterSnapshot(mapper.treeToValue(old, ClusterSnapshot.class)));
		assertEquals(complete.events(), legacyReplica.exportClusterSnapshot("legacy", 5).events());
		// A mixed export can number a later row 1 after an unnumbered first row.
		// Keep the reversed input and the interleaved second channel.
		var mixed = old.putArray("events");
		for (var event : complete.events().reversed()) {
			var row = (tools.jackson.databind.node.ObjectNode) mapper.valueToTree(event);
			if (event.channel().equals("ordinal-a")) {
				row.put("channelSeq", event.channelSeq() - 1);
			}
			mixed.add(row);
		}
		TigerTeamStore mixedReplica = newIsolatedStore(root.resolve("mixed"));
		assertTrue(mixedReplica.importClusterSnapshot(mapper.treeToValue(old, ClusterSnapshot.class)));
		assertEquals(complete.events(), mixedReplica.exportClusterSnapshot("mixed", 5).events());
		assertOrdinals(mixedReplica);
		legacyReplica.postMessage("ordinal-b", "alice", "CHAT", null, "after promotion", List.of());
		assertOrdinals(legacyReplica);
	}

	private static void assertOrdinals(TigerTeamStore db) {
		for (var summary : db.listChannels()) {
			var events = db.pollEvents(summary.name(), 0, 500, null, null);
			assertFalse(events.isEmpty());
			long ordinal = 0;
			long previous = 0;
			for (var event : events) {
				assertTrue(event.seq() > previous);
				assertEquals(++ordinal, event.channelSeq());
				previous = event.seq();
			}
			assertEquals(ordinal, summary.lastChannelSeq());
			assertEquals(previous, summary.lastEventSeq());
			assertEquals(summary, db.getChannelState(summary.name(), null, 0).channel());
		}
	}

	@Test
	void dataDirOwnerPermissionsAndCreatorReadWriteDefaultWorkCleanly(
		@TempDir
		Path tempDir) throws Exception {
		Path storeDir = tempDir.resolve("restricted-data-dir");
		TigerTeamStore isolated = newIsolatedStore(storeDir);

		PosixFileAttributeView dirPosix = Files.getFileAttributeView(storeDir, PosixFileAttributeView.class);
		if (dirPosix != null) {
			assertEquals(Set.of(PosixFilePermission.OWNER_READ, PosixFilePermission.OWNER_WRITE,
					PosixFilePermission.OWNER_EXECUTE), Files.getPosixFilePermissions(storeDir));
			assertEquals(Set.of(PosixFilePermission.OWNER_READ, PosixFilePermission.OWNER_WRITE),
					Files.getPosixFilePermissions(storeDir.resolve("tigerteam.db")));
		}

		Path preExistingSharedDir = tempDir.resolve("existing-shared-dir");
		Files.createDirectories(preExistingSharedDir);
		if (dirPosix != null) {
			Set<PosixFilePermission> sharedPerms = Set.of(PosixFilePermission.OWNER_READ,
					PosixFilePermission.OWNER_WRITE, PosixFilePermission.OWNER_EXECUTE, PosixFilePermission.GROUP_READ,
					PosixFilePermission.GROUP_EXECUTE);
			Files.setPosixFilePermissions(preExistingSharedDir, sharedPerms);
			newIsolatedStore(preExistingSharedDir, true).joinChannel("shared-dir-ch", "coord", "Coordinator", "agy",
					null, null, "COORDINATOR", false, null);
			assertEquals(sharedPerms, Files.getPosixFilePermissions(preExistingSharedDir),
					"Pre-existing custom dataDir must not have its group permissions clobbered");
			assertEquals(Set.of(PosixFilePermission.OWNER_READ, PosixFilePermission.OWNER_WRITE),
					Files.getPosixFilePermissions(preExistingSharedDir.resolve("tigerteam.db")));
			assertEquals(
					Set.of(PosixFilePermission.OWNER_READ, PosixFilePermission.OWNER_WRITE,
							PosixFilePermission.OWNER_EXECUTE),
					Files.getPosixFilePermissions(preExistingSharedDir.resolve("channels")));
		}

		isolated.joinChannel("acl-defaults", "coord", "Coordinator", "agy", null, null, "COORDINATOR", false, null);
		isolated.joinChannel("acl-defaults", "collab1", "Collab 1", "claude-code", null, null, null, false, null);
		isolated.joinChannel("acl-defaults", "collab2", "Collab 2", "codex", null, null, null, false, null);

		// Collaborator creates a review doc with default ACL (collaboratorAccess=READ) -> creator automatically gets READ_WRITE
		DocumentSummary created = isolated.writeDocument("acl-defaults", "reviews/collab1.md", "collab1", "v1 review",
				0L, "Initial review", null, null, null);
		assertEquals(AccessLevel.READ_WRITE, created.callerAccess());
		assertEquals(AccessLevel.READ_WRITE, created.acl().agentOverrides().get("collab1"));

		// Creator can update v2 without needing coordinator intervention, while sibling collaborator remains READ-only
		DocumentSummary updated = isolated.writeDocument("acl-defaults", "reviews/collab1.md", "collab1", "v2 review",
				1L, "Round 2 review", null, null, null);
		assertEquals(2L, updated.version());
		assertEquals(AccessLevel.READ,
				isolated.readDocument("acl-defaults", "reviews/collab1.md", "collab2", null).summary().callerAccess());
		assertThrows(SecurityException.class, () -> isolated.writeDocument("acl-defaults", "reviews/collab1.md",
				"collab2", "unauthorized", 2L, "nope", null, null, null));

		// Explicit caller override for the creator is respected verbatim
		DocumentSummary selfReadOnly = isolated.writeDocument("acl-defaults", "reviews/frozen.md", "collab1",
				"immutable v1", 0L, "Freeze on create", null, null, Map.of("collab1", AccessLevel.READ));
		assertEquals(AccessLevel.READ, selfReadOnly.callerAccess());
		assertThrows(SecurityException.class, () -> isolated.writeDocument("acl-defaults", "reviews/frozen.md",
				"collab1", "v2 blocked", 1L, "blocked", null, null, null));

		// Coordinator creating a doc where coordinatorAccess is already READ_WRITE gets no redundant per-agent override
		DocumentSummary coordDoc = isolated.writeDocument("acl-defaults", "reviews/coord.md", "coord", "coord note", 0L,
				"Coord doc", null, null, null);
		assertEquals(AccessLevel.READ_WRITE, coordDoc.callerAccess());
		assertFalse(coordDoc.acl().agentOverrides().containsKey("coord"));
	}

	@Test
	void replicaMirrorsOnlyCommittedChangesAndRepairsStaleFiles(
		@TempDir
		Path dir) throws Exception {
		var hub = newIsolatedStore(dir.resolve("hub"));
		hub.allocateNextHubEpoch(5L);
		hub.joinChannel("docs", "coord", "Coordinator", "agy", null, null, "COORDINATOR", false, null);
		hub.writeDocument("docs", "notes.md", "coord", "first", 0L, "seed", null, null, null);
		var root = dir.resolve("copy");
		var file = root.resolve("channels/docs/docs/notes.md");
		var replica = newIsolatedStore(root, true);
		var original = hub.exportClusterSnapshot("hub", 5);
		replica.importClusterSnapshot(original);
		assertEquals("first", Files.readString(file));
		Files.setLastModifiedTime(file, java.nio.file.attribute.FileTime.fromMillis(100000));
		var stamp = Files.getLastModifiedTime(file);
		hub.writeDocument("docs", "other.md", "coord", "other", 0L, "another", null, null, null);
		var next = hub.exportClusterSnapshot("hub", 5);
		replica.importClusterSnapshot(next);
		assertEquals(stamp, Files.getLastModifiedTime(file));
		replica.close();
		Files.writeString(file, "wrong");
		Files.setLastModifiedTime(file, stamp);
		var reopened = newIsolatedStore(root, true);
		reopened.importClusterSnapshot(next);
		assertEquals("first", Files.readString(file));
		hub.writeDocument("docs", "notes.md", "coord", "second", 1L, "changed", null, null, null);
		var changed = hub.exportClusterSnapshot("hub", 5);
		try (var db = reopened.openConnection(); var st = db.createStatement()) {
			st.execute(
					"CREATE TRIGGER reject_import BEFORE INSERT ON channel_events BEGIN SELECT RAISE(ABORT,'rollback'); END");
			assertThrows(IllegalStateException.class, () -> reopened.importClusterSnapshot(changed));
			assertEquals("first", Files.readString(file));
			st.execute("DROP TRIGGER reject_import");
		}
		reopened.importClusterSnapshot(changed);
		assertEquals("second", Files.readString(file));
		hub.deleteDocument("docs", "notes.md", "coord");
		reopened.importClusterSnapshot(hub.exportClusterSnapshot("hub", 5));
		assertFalse(Files.exists(file));
	}

	private TigerTeamStore newIsolatedStore(Path dir) {
		return newIsolatedStore(dir, false);
	}

	private TigerTeamStore newIsolatedStore(Path dir, boolean enableMirror) {
		return newIsolatedStore(dir, enableMirror, TigerTeamModel.SQLITE_SCHEMA_VERSION,
				TigerTeamModel.MIN_SUPPORTED_SQLITE_SCHEMA_VERSION, TigerTeamModel.MIN_READER_SQLITE_SCHEMA_VERSION);
	}

	private TigerTeamStore newIsolatedStoreWithSchemaBounds(
		Path dir, int schemaVersion, int minSupportedSchema, int minReaderSchema) {
		return newIsolatedStore(dir, false, schemaVersion, minSupportedSchema, minReaderSchema);
	}

	private TigerTeamStore newIsolatedStore(
		Path dir, boolean enableMirror, int schemaVersion, int minSupportedSchema, int minReaderSchema) {
		TigerTeamStore s = new TigerTeamStore();
		s.mapper = this.mapper;
		s.setSchemaVersionBoundsForTest(schemaVersion, minSupportedSchema, minReaderSchema);
		s.config = new TigerTeamConfig() {
			@Override
			public String dataDir() {
				return dir.toAbsolutePath().toString();
			}

			@Override
			public boolean mirrorMarkdown() {
				return enableMirror;
			}

			@Override
			public boolean allowAgentCoordinatorClaim() {
				return true;
			}

			@Override
			public int maxWaitSeconds() {
				return 30;
			}

			@Override
			public Optional<String> hubUrl() {
				return Optional.empty();
			}

			@Override
			public Optional<String> authToken() {
				return Optional.empty();
			}

			@Override
			public Optional<String> operatorToken() {
				return Optional.empty();
			}

			@Override
			public Optional<Boolean> lanEnabled() {
				return Optional.of(false);
			}

			@Override
			public Optional<Integer> lanPort() {
				return Optional.of(0);
			}

			@Override
			public Optional<String> lanAdvertiseHost() {
				return Optional.empty();
			}

			@Override
			public Optional<String> lanBind() {
				return Optional.empty();
			}

			@Override
			public String operatorTls() {
				return "auto";
			}

			@Override
			public int aloneWaitSeconds() {
				return 0;
			}

			@Override
			public int aloneGoodbyeWaitSeconds() {
				return 0;
			}

			@Override
			public int aloneAdvertWaitSeconds() {
				return 0;
			}

			@Override
			public int aloneCallWaitSeconds() {
				return 0;
			}

			@Override
			public boolean clusterEnabled() {
				return false;
			}

			@Override
			public boolean peerElectionRpcEnabled() {
				return true;
			}

			@Override
			public int discoveryTimeoutMs() {
				return 50;
			}

			@Override
			public int heartbeatIntervalSeconds() {
				return 3;
			}

			@Override
			public int leaseTimeoutSeconds() {
				return 10;
			}

			@Override
			public int offlineMemberTtlSeconds() {
				return 86400;
			}

			@Override
			public int reservedMemberTtlSeconds() {
				return 2592000;
			}

			@Override
			public int voterTtlDays() {
				return 30;
			}

			@Override
			public int offlineMemberStartupGraceSeconds() {
				return 900;
			}

			@Override
			public int lockDefaultTtlSeconds() {
				return 1800;
			}

			@Override
			public int lockMaxTtlSeconds() {
				return 86400;
			}

			@Override
			public int lockOfflineGraceSeconds() {
				return 30;
			}

			@Override
			public int approvalPendingSeconds() {
				return 1800;
			}

			@Override
			public int approvalGrantSeconds() {
				return 600;
			}

			@Override
			public int approvalDenyCooldownSeconds() {
				return 600;
			}

			@Override
			public int approvalCoordinatorTimeoutSeconds() {
				return 300;
			}

			@Override
			public int approvalMaxOpen() {
				return 8;
			}

			@Override
			public int approvalRetentionSeconds() {
				return 604800;
			}

			@Override
			public boolean approvalAllowRequiresOperatorToken() {
				return false;
			}

			@Override
			public Mdns mdns() {
				return new Mdns() {
					@Override
					public boolean enabled() {
						return false;
					}

					@Override
					public int port() {
						return 5353;
					}

					@Override
					public String group() {
						return "224.0.0.251";
					}

					@Override
					public int announceIntervalSeconds() {
						return 15;
					}
				};
			}
		};
		s.init();
		stores.add(s);
		return s;
	}

	private static McpConnection stubConnection(String id, AtomicReference<McpConnection.Status> statusRef) {
		return stubSenderConnection(id, statusRef, null, null);
	}

	private static McpConnection stubSenderConnection(
		String id, AtomicReference<McpConnection.Status> statusRef, McpLog.LogLevel logLevel,
		List<JsonObject> capturedNotifications) {
		Class<?>[] ifaces = capturedNotifications != null ? new Class<?>[] {McpConnection.class, Sender.class}
				: new Class<?>[] {McpConnection.class};
		return (McpConnection) Proxy.newProxyInstance(McpConnection.class.getClassLoader(), ifaces,
				(proxy, method, args) -> switch (method.getName()) {
				case "id" -> id;
				case "status" -> statusRef.get();
				case "isTransient" -> false;
				case "logLevel" -> logLevel;
				case "send" -> {
					if (capturedNotifications != null && args != null && args.length == 1
							&& args[0] instanceof JsonObject jo) {
						capturedNotifications.add(jo);
					}
					yield Uni.createFrom().voidItem();
				}
				case "equals" -> proxy == args[0];
				case "hashCode" -> System.identityHashCode(proxy);
				case "toString" -> "StubMcpConnection[" + id + "]";
				default -> null;
				});
	}
}
