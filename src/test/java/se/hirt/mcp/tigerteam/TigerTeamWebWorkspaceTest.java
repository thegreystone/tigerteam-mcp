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
import io.quarkus.test.common.http.TestHTTPResource;
import io.quarkus.test.junit.QuarkusTest;
import io.quarkus.test.junit.QuarkusTestProfile;
import io.quarkus.test.junit.TestProfile;
import io.restassured.RestAssured;
import io.restassured.http.ContentType;
import io.restassured.response.Response;
import jakarta.inject.Inject;
import org.junit.jupiter.api.Assumptions;
import org.junit.jupiter.api.Test;
import se.hirt.mcp.tigerteam.TigerTeamModel.ChannelEvent;
import se.hirt.mcp.tigerteam.TigerTeamModel.ClusterMode;
import se.hirt.mcp.tigerteam.TigerTeamModel.ClusterSnapshot;
import se.hirt.mcp.tigerteam.TigerTeamModel.HubHealth;
import se.hirt.mcp.tigerteam.TigerTeamModel.LockListing;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.ObjectMapper;

import java.io.BufferedReader;
import java.io.IOException;
import java.io.InputStreamReader;
import java.net.InetSocketAddress;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Verification suite for Stage 5b (TT-5b): Slack-style Live Web Workspace HTML/CSP/XSS safety,
 * unfiltered classpath resource loading, backward/forward history pagination, historical document
 * revisions, C1 subscribe-before-connected SSE ordering, single-source Spoke local-store reads +
 * Hub-outage fallback, and strict replyToSeq validation.
 */
@QuarkusTest
@TestProfile(TigerTeamWebWorkspaceTest.OwnServer.class)
class TigerTeamWebWorkspaceTest {

	public static class OwnServer implements QuarkusTestProfile {
	}

	@TestHTTPResource("/")
	URI rootUri;

	@Inject
	TigerTeamStore store;

	@Inject
	TigerTeamClusterService cluster;

	@Inject
	TigerTeamEventHub eventHub;

	@Inject
	ObjectMapper mapper;

	@Test
	void consoleHtmlHeadersCspStaticSafetyTemplateLiteralsAndRouteGuards() {
		String ch = "ws-sec-ch";
		store.joinChannel(ch, "coord", "Coord", "agy", null, null, "COORDINATOR", false, null);

		Response htmlResp = RestAssured.get("/");
		assertEquals(200, htmlResp.statusCode());
		assertEquals("DENY", htmlResp.getHeader("X-Frame-Options"));
		assertEquals("nosniff", htmlResp.getHeader("X-Content-Type-Options"));
		assertEquals("no-referrer", htmlResp.getHeader("Referrer-Policy"));
		String csp = htmlResp.getHeader("Content-Security-Policy");
		assertNotNull(csp);
		for (String directive : List.of("img-src 'self'", "base-uri 'none'", "form-action 'none'",
				"frame-ancestors 'none'")) {
			assertTrue(csp.contains(directive), "Missing CSP directive " + directive + " in: " + csp);
		}
		assertFalse(csp.contains("img-src *") || csp.contains("data:"),
				"CSP must keep external and data: images blocked: " + csp);

		String html = htmlResp.asString();
		assertTrue(html.contains("<title>TigerTeam MCP — Live Operator Console</title>"));
		assertTrue(html.contains("<img class=\"brand-mark\" src=\"/icon-64.png\""),
				"Console topbar must render brushed-gold /icon-64.png brand mark");
		for (String iconHref : List.of("/favicon.ico", "/icon-16.png", "/icon-32.png", "/apple-touch-icon.png")) {
			assertTrue(html.contains("href=\"" + iconHref + "\""), "Console head must link " + iconHref);
		}
		assertTrue(html.contains(OperatorWebConsole.WORKSPACE_ROOT_HTML_MARKER),
				"Console HTML must contain shared workspace marker: " + OperatorWebConsole.WORKSPACE_ROOT_HTML_MARKER);
		for (String forbidden : List.of(".innerHTML", "outerHTML", "insertAdjacentHTML", "document.write", "eval(",
				"new Function(", "<form")) {
			assertFalse(html.contains(forbidden), "Console HTML must not contain forbidden substring: " + forbidden);
		}
		for (String anchor : List.of("editorDirty", "docConflictBanner", "remoteDocDeleted", "docLoadSeq",
				"editGeneration", "docEditor", "docSummary", "saveDocBtn", "discardDraftBtn")) {
			assertTrue(html.contains(anchor), "Console HTML must preserve anchor: " + anchor);
		}

		// Verify Maven resource filtering did not alter any JS/CSS expressions and resource matches consoleIndexHtml()
		assertEquals(OperatorWebConsole.consoleIndexHtml(), html);

		// Loopback/proxy & DNS-rebinding guards apply to all new GET routes and static console icons
		for (String route : List.of("/api/channels/" + ch + "/events?afterSeq=0",
				"/api/channels/" + ch + "/docs/revisions?name=PLAN.md", "/api/channels/" + ch + "/locks",
				"/favicon.ico", "/icon-16.png", "/icon-32.png", "/icon-64.png", "/apple-touch-icon.png")) {
			RestAssured.given().header("X-Forwarded-For", "203.0.113.42").get(route).then().statusCode(403);
			RestAssured.given().header("Host", "evil.example:8089").get(route).then().statusCode(403);
		}

		for (String pngRoute : List.of("/icon-16.png", "/icon-32.png", "/icon-64.png", "/apple-touch-icon.png")) {
			Response iconResp = RestAssured.get(pngRoute);
			assertEquals(200, iconResp.statusCode(), pngRoute);
			assertEquals("image/png", iconResp.getHeader("Content-Type"), pngRoute);
			assertEquals("nosniff", iconResp.getHeader("X-Content-Type-Options"), pngRoute);
			assertTrue(iconResp.getHeader("Content-Security-Policy").contains("img-src 'self'"), pngRoute);
			byte[] body = iconResp.asByteArray();
			assertTrue(
					body.length > 64 && (body[0] & 0xFF) == 0x89 && body[1] == 'P' && body[2] == 'N' && body[3] == 'G',
					"Expected valid PNG magic bytes from " + pngRoute);
		}
		Response icoResp = RestAssured.get("/favicon.ico");
		assertEquals(200, icoResp.statusCode());
		assertEquals("image/x-icon", icoResp.getHeader("Content-Type"));
		assertEquals("nosniff", icoResp.getHeader("X-Content-Type-Options"));
		byte[] ico = icoResp.asByteArray();
		assertTrue(ico.length > 32 && ico[0] == 0 && ico[1] == 0 && ico[2] == 1 && ico[3] == 0,
				"Expected valid ICO header from /favicon.ico");
	}

	@Test
	void deterministicConsoleJavaScriptHarnessPassesUnderNode() throws Exception {
		boolean nodeAvailable;
		try {
			Process verProc = new ProcessBuilder("node", "--version").redirectErrorStream(true).start();
			verProc.getInputStream().readAllBytes();
			nodeAvailable = verProc.waitFor(5, TimeUnit.SECONDS) && verProc.exitValue() == 0;
		} catch (IOException unavailable) {
			nodeAvailable = false;
		}
		Assumptions.assumeTrue(nodeAvailable, "Node.js is not installed on PATH; skipping console JS harness");

		Path scriptPath = Path.of("src", "test", "resources", "verify-console.mjs").toAbsolutePath();
		Path htmlPath = Path.of("src", "main", "resources", "tigerteam-console.html").toAbsolutePath();
		assertTrue(Files.isRegularFile(scriptPath), "Expected JS harness at " + scriptPath);
		assertTrue(Files.isRegularFile(htmlPath), "Expected console HTML at " + htmlPath);

		Process proc = new ProcessBuilder("node", scriptPath.toString(), htmlPath.toString()).redirectErrorStream(true)
				.start();
		CompletableFuture<String> outFuture = new CompletableFuture<>();
		Thread.ofVirtual().start(() -> {
			try (var in = proc.getInputStream()) {
				outFuture.complete(new String(in.readAllBytes(), StandardCharsets.UTF_8));
			} catch (Exception e) {
				outFuture.completeExceptionally(e);
			}
		});
		boolean finished = proc.waitFor(30, TimeUnit.SECONDS);
		if (!finished) {
			proc.destroyForcibly();
		}
		String output = outFuture.get(5, TimeUnit.SECONDS);
		assertTrue(finished, "Console JS harness timed out:\n" + output);
		assertEquals(0, proc.exitValue(), "Console JS harness failed:\n" + output);
		assertTrue(output.contains("ALL CONSOLE VERIFICATION SUITES PASSED!"), "Unexpected harness output:\n" + output);
	}

	@Test
	void historyPaginationBackwardAndForwardTrimmingAndMalformedReplyToSeqValidation() {
		String ch = "ws-paging-ch";
		store.joinChannel(ch, "alice", "Alice", "agy", null, null, "COORDINATOR", false, null);
		store.joinChannel(ch, "bob", "Bob", "codex", null, null, null, false, null);

		ChannelEvent m1 = store.postMessage(ch, "alice", "PROPOSAL", "Root", "Root proposal", List.of());
		ChannelEvent r1NonBcast = store.postMessage(ch, "bob", "COMMENT", null, "Hidden reply 1", List.of(), m1.seq(),
				false);
		ChannelEvent r2Bcast = store.postMessage(ch, "alice", "ADVICE", null, "Broadcast reply 2", List.of(), m1.seq(),
				true);
		ChannelEvent m2 = store.postMessage(ch, "bob", "CHAT", null, "Top-level 2", List.of());
		ChannelEvent m3 = store.postMessage(ch, "alice", "DECISION", null, "Top-level 3", List.of());

		// 1. Backward paging with includeThreadReplies=false skips non-broadcast r1 while keeping broadcast r2
		JsonNode back1 = mapper.readTree(RestAssured.given()
				.get("/api/channels/" + ch + "/events?beforeSeq=" + m3.seq() + "&limit=2&includeThreadReplies=false")
				.then().statusCode(200).extract().asString());
		assertEquals("before", back1.path("mode").asString(""));
		assertTrue(back1.path("hasMore").asBoolean());
		assertEquals(2, back1.path("count").asInt());
		assertEquals(r2Bcast.seq(), back1.path("events").get(0).path("seq").asLong());
		assertEquals(m2.seq(), back1.path("events").get(1).path("seq").asLong());
		assertEquals(r2Bcast.seq(), back1.path("oldestSeq").asLong());

		// Backward paging all the way to channel beginning reaches oldestChannelSeq == 1 with hasMore == false
		JsonNode backToStart = mapper
				.readTree(
						RestAssured.given()
								.get("/api/channels/" + ch + "/events?beforeSeq=" + r2Bcast.seq()
										+ "&limit=50&includeThreadReplies=false")
								.then().statusCode(200).extract().asString());
		assertFalse(backToStart.path("hasMore").asBoolean());
		assertEquals(1L, backToStart.path("oldestChannelSeq").asLong());

		// 2. Forward paging trims at limit and keeps lastSeq & lastChannelSeq paired on the last returned row!
		JsonNode fwd1 = mapper.readTree(
				RestAssured.given().get("/api/channels/" + ch + "/events?afterSeq=" + (m1.seq() - 1) + "&limit=2")
						.then().statusCode(200).extract().asString());
		assertEquals("after", fwd1.path("mode").asString(""));
		assertTrue(fwd1.path("hasMore").asBoolean());
		assertEquals(2, fwd1.path("count").asInt());
		assertEquals(m1.seq(), fwd1.path("events").get(0).path("seq").asLong());
		assertEquals(r1NonBcast.seq(), fwd1.path("events").get(1).path("seq").asLong());
		assertEquals(r1NonBcast.seq(), fwd1.path("lastSeq").asLong());
		assertEquals(r1NonBcast.channelSeq(), fwd1.path("lastChannelSeq").asLong());

		JsonNode fwd2 = mapper.readTree(RestAssured.given()
				.get("/api/channels/" + ch + "/events?afterSeq=" + fwd1.path("lastSeq").asLong() + "&limit=10").then()
				.statusCode(200).extract().asString());
		assertFalse(fwd2.path("hasMore").asBoolean());
		assertEquals(3, fwd2.path("count").asInt());
		assertEquals(m3.seq(), fwd2.path("lastSeq").asLong());

		// Validation rejections (400) on /events and /api/channels/:ch?recentEventLimit
		RestAssured.given().get("/api/channels/" + ch + "/events?beforeSeq=10&afterSeq=0").then().statusCode(400);
		RestAssured.given().get("/api/channels/" + ch + "/events?beforeSeq=0").then().statusCode(400);
		RestAssured.given().get("/api/channels/" + ch + "/events?beforeSeq=abc").then().statusCode(400);
		RestAssured.given().get("/api/channels/" + ch + "/events?afterSeq=-1").then().statusCode(400);
		RestAssured.given().get("/api/channels/" + ch + "/events?types=NOT_AN_EVENT").then().statusCode(400);
		RestAssured.given().get("/api/channels/" + ch + "/events?includeThreadReplies=maybe").then().statusCode(400);
		RestAssured.given().get("/api/channels/nonexistent-ws-ch/events?beforeSeq=10").then().statusCode(400);
		RestAssured.given().get("/api/channels/" + ch + "?recentEventLimit=-1").then().statusCode(400);
		RestAssured.given().get("/api/channels/" + ch + "?recentEventLimit=abc").then().statusCode(400);
		JsonNode zeroEventsState = mapper.readTree(RestAssured.given()
				.get("/api/channels/" + ch + "?recentEventLimit=0").then().statusCode(200).extract().asString());
		assertEquals(0, zeroEventsState.path("recentEvents").size());

		// Codex TT-5a P2-1: Malformed replyToSeq values (blank, fractional, BigInteger overflow) return 400 with NO new event!
		long seqBeforeBadPosts = store.latestEventSeq(ch);
		for (String rawJsonBody : List.of("{\"body\":\"blank target\",\"replyToSeq\":\"\"}",
				"{\"body\":\"spaces target\",\"replyToSeq\":\"   \"}", "{\"body\":\"fractional\",\"replyToSeq\":1.5}",
				"{\"body\":\"overflow\",\"replyToSeq\":99999999999999999999999999999}")) {
			RestAssured.given().contentType(ContentType.JSON).body(rawJsonBody)
					.post("/api/channels/" + ch + "/messages").then().statusCode(400);
		}
		assertEquals(seqBeforeBadPosts, store.latestEventSeq(ch),
				"Malformed replyToSeq requests must insert zero events");
	}

	@Test
	void documentRevisionsHistoricalReadsAndSseSubscribeBeforeConnected() throws Exception {
		String ch = "ws-docs-sse-ch";
		store.joinChannel(ch, "coord", "Coord", "agy", null, null, "COORDINATOR", false, null);
		store.writeDocument(ch, "PLAN.md", "coord", "# Plan v2\nUpdated content", 1L, "v2 update", null, null, null);

		JsonNode revs = mapper
				.readTree(RestAssured.given().get("/api/channels/" + ch + "/docs/revisions?name=PLAN.md&limit=10")
						.then().statusCode(200).extract().asString());
		assertEquals("PLAN.md", revs.path("document").asString(""));
		assertEquals(2, revs.path("revisions").size());
		assertEquals(2L, revs.path("revisions").get(0).path("version").asLong());
		assertEquals(1L, revs.path("revisions").get(1).path("version").asLong());

		JsonNode v1Snap = mapper
				.readTree(RestAssured.given().get("/api/channels/" + ch + "/docs?name=PLAN.md&version=1").then()
						.statusCode(200).extract().asString());
		assertEquals(1L, v1Snap.path("summary").path("version").asLong());
		assertFalse(v1Snap.path("content").asString("").contains("Plan v2"));

		JsonNode v2Snap = mapper.readTree(RestAssured.given().get("/api/channels/" + ch + "/docs?name=PLAN.md").then()
				.statusCode(200).extract().asString());
		assertEquals(2L, v2Snap.path("summary").path("version").asLong());
		assertTrue(v2Snap.path("content").asString("").contains("Plan v2"));

		RestAssured.given().get("/api/channels/" + ch + "/docs/revisions").then().statusCode(400);
		RestAssured.given().get("/api/channels/" + ch + "/docs/revisions?name=PLAN.md&limit=0").then().statusCode(400);
		RestAssured.given().get("/api/channels/" + ch + "/docs?name=PLAN.md&version=0").then().statusCode(400);
		RestAssured.given().get("/api/channels/" + ch + "/docs?name=PLAN.md&version=abc").then().statusCode(400);
		RestAssured.given().get("/api/channels/" + ch + "/docs?version=1").then().statusCode(400);

		// C1: An event published immediately after observing `: connected` MUST arrive on the SSE stream without loss!
		URI streamUri = rootUri.resolve("/api/events/stream?channel=" + ch);
		HttpClient http = HttpClient.newBuilder().version(HttpClient.Version.HTTP_1_1)
				.connectTimeout(Duration.ofSeconds(3)).build();
		HttpResponse<java.io.InputStream> sseResp = http.send(
				HttpRequest.newBuilder(streamUri).timeout(Duration.ofSeconds(5)).GET().build(),
				HttpResponse.BodyHandlers.ofInputStream());
		assertEquals(200, sseResp.statusCode());

		CompletableFuture<Void> sawConnected = new CompletableFuture<>();
		CompletableFuture<String> firstDataLine = new CompletableFuture<>();
		Thread readerThread = Thread.ofVirtual().start(() -> {
			try (BufferedReader br = new BufferedReader(
					new InputStreamReader(sseResp.body(), StandardCharsets.UTF_8))) {
				String line;
				while ((line = br.readLine()) != null) {
					if (line.startsWith(": connected")) {
						sawConnected.complete(null);
					} else if (line.startsWith("data: ")) {
						firstDataLine.complete(line.substring("data: ".length()));
						break;
					}
				}
			} catch (Exception e) {
				firstDataLine.completeExceptionally(e);
			}
		});
		try {
			sawConnected.get(3, TimeUnit.SECONDS);
			ChannelEvent posted = store.postMessage(ch, "coord", "CHAT", null, "Immediate post right after connected",
					List.of());
			JsonNode received = mapper.readTree(firstDataLine.get(3, TimeUnit.SECONDS));
			assertEquals(posted.seq(), received.path("seq").asLong());
		} finally {
			sseResp.body().close();
			readerThread.join(1000);
		}
	}

	@Test
	void aPageLearnsThatAnotherHistoryReplacedItsEvents() throws Exception {
		String ch = "ws-reset-ch";
		store.joinChannel(ch, "coord", "Coord", "agy", null, null, "COORDINATOR", false, null);
		var shared = store.postMessage(ch, "coord", "CHAT", null, "both have this", List.of());
		store.postMessage(ch, "coord", "CHAT", null, "the other one", List.of());
		long before = eventHub.historyResets();
		var client = HttpClient.newBuilder().version(HttpClient.Version.HTTP_1_1).build();
		HttpResponse<java.io.InputStream> stream = client.send(
				HttpRequest.newBuilder(rootUri.resolve("/api/events/stream")).GET().build(),
				HttpResponse.BodyHandlers.ofInputStream());
		try (var lines = new BufferedReader(new InputStreamReader(stream.body(), StandardCharsets.UTF_8))) {
			try (var c = store.openConnection()) {
				HistoryResets.add(c, shared.seq(), shared.seq() + 5);
			}
			eventHub.onReplicatedSnapshotApplied();
			String expected = "data: {\"historyResets\":" + (before + 1) + "}";
			assertTrue(CompletableFuture.supplyAsync(() -> lines.lines().anyMatch(expected::equals)).get(5,
					TimeUnit.SECONDS));
		}
		var channels = mapper.readTree(RestAssured.given().get("/api/channels?knownResets=" + before).then()
				.statusCode(200).extract().asString());
		assertEquals(before + 1, channels.path("historyResets").asLong());
		assertEquals(shared.seq(), channels.path("resetAfterSeq").asLong());
		assertEquals(shared.channelSeq(), channels.path("resetChannelSeqs").path(ch).asLong());
		var current = mapper.readTree(RestAssured.given().get("/api/channels?knownResets=" + (before + 1)).then()
				.statusCode(200).extract().asString());
		assertTrue(current.path("resetAfterSeq").isMissingNode());
		var events = mapper.readTree(RestAssured.given().get("/api/channels/" + ch + "/events?afterSeq=0").then()
				.statusCode(200).extract().asString());
		assertEquals(before + 1, events.path("historyResets").asLong());
	}

	@Test
	void spokeSingleSourceLocalReadsRestrictedDocParityAndHubOutageFallback() throws Exception {
		String ch = "ws-spoke-ch";
		store.joinChannel(ch, "coord", "Coord", "agy", null, null, "COORDINATOR", false, null);
		store.writeDocument(ch, "reviews/private.md", "coord", "Restricted coordinator notes v1", 0L, "v1",
				"READ_WRITE", "NONE", null);
		store.writeDocument(ch, "reviews/private.md", "coord", "Restricted coordinator notes v2", 1L, "v2",
				"READ_WRITE", "NONE", null);
		ChannelEvent m1 = store.postMessage(ch, "coord", "PROPOSAL", null, "Spoke root", List.of());
		store.postMessage(ch, "coord", "COMMENT", null, "Spoke reply", List.of(), m1.seq(), false);
		store.acquireLock(ch, "coord", "build:spoke", 300, "spoke lock check");

		String secret = cluster.effectiveLoopbackClusterSecret();
		String now = Instant.now().toString();
		ClusterSnapshot baseline = store.exportClusterSnapshot("base", 1L);
		long hubEpoch = cluster.getClusterStatus().epoch() + 2;
		long hubSeq = baseline.globalLastSeq() + 1;
		List<String> seenRpcOps = new CopyOnWriteArrayList<>();
		AtomicBoolean hubRpcDown = new AtomicBoolean(false);

		HttpServer hubServer = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
		hubServer.setExecutor(Executors.newCachedThreadPool());
		String hubUrl = "http://127.0.0.1:" + hubServer.getAddress().getPort();
		ClusterSnapshot hubSnapshot = new ClusterSnapshot("ws-hub", hubEpoch, hubSeq, "/ws-dir", baseline.clusterId(),
				"ws-hub-storage-id", baseline.channels(), baseline.members(), baseline.memberTokenHashes(),
				baseline.documents(), baseline.events(), baseline.voters(), baseline.processedRequests(), 2, 1,
				baseline.locks());

		hubServer.createContext("/api/cluster/hello", ex -> {
			String nonce = ex.getRequestHeaders().getFirst(TigerTeamTlsAndAuth.HEADER_HELLO_NONCE);
			ex.getResponseHeaders().add(TigerTeamTlsAndAuth.HEADER_SERVER_PROOF, TigerTeamTlsAndAuth
					.computeHelloServerProof(secret, TigerTeamTlsAndAuth.LOOPBACK_CHANNEL_BINDING, nonce));
			respond(ex, 200, "{\"ok\":true}");
		});
		hubServer
				.createContext("/api/cluster/health",
						ex -> respond(ex, 200,
								mapper.writeValueAsString(new HubHealth("ws-hub", ClusterMode.HUB, hubEpoch, hubSeq,
										hubUrl, hubUrl, "Linux", "x86_64", "/ws-dir", now, baseline.clusterId(),
										"ws-hub-storage-id"))));
		hubServer.createContext("/api/cluster/heartbeat", ex -> respond(ex, 200, "{\"ok\":true}"));
		hubServer.createContext("/api/cluster/stream", ex -> {
			ex.getResponseHeaders().add("Content-Type", "text/event-stream");
			ex.sendResponseHeaders(200, 0);
			ex.getResponseBody().write(": ok\n\n".getBytes(StandardCharsets.UTF_8));
			ex.getResponseBody().flush();
		});
		hubServer.createContext("/api/cluster/snapshot",
				ex -> respond(ex, 200, mapper.writeValueAsString(hubSnapshot)));
		hubServer.createContext("/api/cluster/rpc", ex -> {
			JsonNode req = mapper.readTree(ex.getRequestBody().readAllBytes());
			String op = req.path("op").asString("");
			seenRpcOps.add(op);
			assertFalse(req.toString().contains("\"operator\""), "Must never forward 'operator' over /api/cluster/rpc");
			if (hubRpcDown.get()) {
				respond(ex, 503, "{\"ok\":false,\"errorType\":\"IllegalStateException\",\"error\":\"Hub down\"}");
				return;
			}
			if ("listLocks".equals(op)) {
				LockListing live = store.lockListing(ch, null, null);
				respond(ex, 200, mapper.writeValueAsString(Map.of("ok", true, "result", live)));
			} else if ("listAgents".equals(op)) {
				respond(ex, 200, mapper.writeValueAsString(Map.of("ok", true, "result", List.of())));
			} else {
				respond(ex, 400,
						"{\"ok\":false,\"errorType\":\"IllegalArgumentException\",\"error\":\"Unexpected op\"}");
			}
		});
		hubServer.start();

		try {
			cluster.becomeSpoke("ws-hub", hubUrl, hubEpoch);
			assertEquals(ClusterMode.SPOKE, cluster.getClusterStatus().mode());
			seenRpcOps.clear();

			// 1. Local-store-only routes (Y-1, Y-3): zero Hub RPCs, full restricted doc parity, 400 on unknown channel!
			String tasks = "/api/channels/" + ch + "/tasks";
			RestAssured.get(tasks).then().statusCode(200).body("readOnly", org.hamcrest.Matchers.is(true))
					.body("legacyHub", org.hamcrest.Matchers.is(true));
			RestAssured.given().contentType(ContentType.JSON).body("{}").post(tasks + "/preview").then()
					.statusCode(200);
			for (String suffix : List.of("", "/reorder", "/use-hub", "/bad-id", "/bad-id/transfer"))
				RestAssured.given().contentType(ContentType.JSON).body("{}").post(tasks + suffix).then()
						.statusCode(409);

			RestAssured.given().get("/api/channels").then().statusCode(200);
			JsonNode stateJson = mapper.readTree(
					RestAssured.given().get("/api/channels/" + ch).then().statusCode(200).extract().asString());
			assertTrue(stateJson.path("documents").toString().contains("reviews/private.md"));
			JsonNode privV1 = mapper
					.readTree(RestAssured.given().get("/api/channels/" + ch + "/docs?name=reviews/private.md&version=1")
							.then().statusCode(200).extract().asString());
			assertEquals("Restricted coordinator notes v1", privV1.path("content").asString(""));
			RestAssured.given().get("/api/channels/" + ch + "/docs/revisions?name=reviews/private.md").then()
					.statusCode(200);
			RestAssured.given().get("/api/channels/" + ch + "/events?afterSeq=0").then().statusCode(200);
			JsonNode backJson = mapper
					.readTree(RestAssured.given().get("/api/channels/" + ch + "/events?beforeSeq=" + (m1.seq() + 1))
							.then().statusCode(200).extract().asString());
			assertTrue(backJson.path("replicaLocal").asBoolean());
			RestAssured.given().get("/api/channels/unknown-spoke-ch").then().statusCode(400);
			RestAssured.given().get("/api/channels/unknown-spoke-ch/locks").then().statusCode(400);
			assertTrue(seenRpcOps.isEmpty(),
					"Local-store & unknown-channel routes must make zero Hub RPCs: " + seenRpcOps);

			// 2. Healthy Hub: /locks returns live Hub LockListing with empty note
			JsonNode healthyLocks = mapper.readTree(RestAssured.given().get("/api/channels/" + ch + "/locks").then()
					.statusCode(200).extract().asString());
			assertEquals(1, healthyLocks.path("locks").size());
			assertEquals("", healthyLocks.path("note").asString(""));

			// 3. Hub outage (Y-2): /api/channels/:ch stays 200, /api/agents returns 409, /locks returns 200 with note!
			hubRpcDown.set(true);
			RestAssured.given().get("/api/channels/" + ch).then().statusCode(200);
			RestAssured.given().get("/api/agents?channel=" + ch).then().statusCode(409);
			JsonNode degradedLocks = mapper.readTree(RestAssured.given().get("/api/channels/" + ch + "/locks").then()
					.statusCode(200).extract().asString());
			assertEquals(1, degradedLocks.path("locks").size());
			assertTrue(degradedLocks.path("note").asString("").contains("Hub unreachable"),
					"Expected replica fallback note during Hub outage: " + degradedLocks);

			// All mutating routes return 409 on Spoke
			RestAssured.given().contentType(ContentType.JSON).body(Map.of("channel", "blocked")).post("/api/channels")
					.then().statusCode(409);
			RestAssured.given().contentType(ContentType.JSON).body(Map.of("agentId", "coord"))
					.post("/api/channels/" + ch + "/coordinator").then().statusCode(409);
			RestAssured.given().contentType(ContentType.JSON).body(Map.of("reason", "r"))
					.post("/api/channels/" + ch + "/members/coord/reset-session").then().statusCode(409);
			RestAssured.given().contentType(ContentType.JSON).body(Map.of("lockKey", "build:spoke", "reason", "r"))
					.post("/api/channels/" + ch + "/locks/force-release").then().statusCode(409);
			RestAssured.given().contentType(ContentType.JSON).body(Map.of("name", "PLAN.md", "content", "x"))
					.put("/api/channels/" + ch + "/docs").then().statusCode(409);
			RestAssured.given().contentType(ContentType.JSON).body(Map.of("body", "x"))
					.post("/api/channels/" + ch + "/messages").then().statusCode(409);
			RestAssured.given().contentType(ContentType.JSON).body(Map.of())
					.post("/api/machines/" + store.storageInstanceId() + "/forget").then().statusCode(409)
					.body("error", org.hamcrest.Matchers.containsString("This node is a SPOKE"));

			// The second local process reads the same database. It still needs the Hub's task state.
			assertEquals("ESTABLISHED", baseline.tasksState());
			assertEquals(TigerTeamStore.SnapshotImportOutcome.SHARED_STORAGE,
					store.importClusterSnapshotWithOutcome(baseline));
			RestAssured.get(tasks).then().statusCode(200).body("readOnly", org.hamcrest.Matchers.is(true))
					.body("legacyHub", org.hamcrest.Matchers.is(false))
					.body("tasksState", org.hamcrest.Matchers.is("ESTABLISHED"));
		} finally {
			hubServer.stop(0);
			cluster.disableMdnsAndEnsureHubForTest();
		}
		assertEquals(ClusterMode.HUB, cluster.getClusterStatus().mode());
	}

	private static void respond(HttpExchange ex, int status, String body) throws IOException {
		byte[] bytes = body.getBytes(StandardCharsets.UTF_8);
		ex.getResponseHeaders().add("Content-Type", "application/json; charset=utf-8");
		ex.getResponseHeaders().add(TigerTeamClusterService.HEADER_PROTOCOL_VERSION, "2");
		ex.sendResponseHeaders(status, bytes.length);
		ex.getResponseBody().write(bytes);
		ex.getResponseBody().close();
	}
}
