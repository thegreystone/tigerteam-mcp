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

import tools.jackson.databind.JsonNode;
import tools.jackson.databind.ObjectMapper;
import io.quarkiverse.mcp.server.McpConnection;
import io.quarkiverse.mcp.server.TextContent;
import io.quarkiverse.mcp.server.ToolCallException;
import io.quarkiverse.mcp.server.ToolResponse;
import io.quarkus.test.junit.QuarkusTest;
import io.restassured.RestAssured;
import io.restassured.response.Response;
import jakarta.inject.Inject;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import se.hirt.mcp.tigerteam.TigerTeamModel.AccessLevel;
import se.hirt.mcp.tigerteam.TigerTeamModel.ChannelEvent;
import se.hirt.mcp.tigerteam.TigerTeamModel.ChannelRole;
import se.hirt.mcp.tigerteam.TigerTeamModel.ChannelState;
import se.hirt.mcp.tigerteam.TigerTeamModel.DocumentSnapshot;
import se.hirt.mcp.tigerteam.TigerTeamModel.DocumentSummary;
import se.hirt.mcp.tigerteam.TigerTeamModel.EventType;
import se.hirt.mcp.tigerteam.TigerTeamModel.JoinResult;

import java.io.BufferedReader;
import java.io.InputStream;
import java.io.InputStreamReader;
import java.lang.reflect.Proxy;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

@QuarkusTest
class TigerTeamMcpServerTest {

	@Inject
	TigerTeamStore store;

	@Inject
	TigerTeamTools tools;

	@Inject
	ObjectMapper mapper;

	@Test
	void coordinatorRoleTransferAutomaticallyMovesPlanOwnershipAndEnforcesPerAgentDocumentAcls() throws Exception {
		// 1. Gemini creates & joins #diskspace -> becomes initial COORDINATOR with PLAN.md (v1) + status/gemini.md
		JoinResult geminiJoin = store.joinChannel("diskspace", "gemini", "Gemini Coordinator", "antigravity",
				"C:/Users/Marcus/git/me/diskspace", "linux-improvements", null, true, "DiskSpace multi-agent Wave 1");
		assertTrue(geminiJoin.createdChannel());
		assertEquals(ChannelRole.COORDINATOR, geminiJoin.member().role());
		assertEquals("gemini", geminiJoin.state().channel().coordinatorId());

		// 2. Claude and Codex join #diskspace -> both default to COLLABORATOR with single-writer status docs
		JoinResult claudeJoin = store.joinChannel("diskspace", "claude", "Claude Windows Scanning", "claude-code",
				"C:/Users/Marcus/git/me/diskspace-worktrees/windows-scanning", "windows-scanning", null, true, null);
		JoinResult codexJoin = store.joinChannel("diskspace", "codex", "Codex Visualization", "codex",
				"C:/Users/Marcus/git/me/diskspace-worktrees/visualization-and-coloring", "visualization-and-coloring",
				null, true, null);
		assertEquals(ChannelRole.COLLABORATOR, claudeJoin.member().role());
		assertEquals(ChannelRole.COLLABORATOR, codexJoin.member().role());

		// 3. Gemini (COORDINATOR) updates PLAN.md (v1 -> v2) and mirrored file lands on disk
		DocumentSummary planV2 = store.writeDocument("diskspace", "PLAN.md", "gemini",
				"# DiskSpace Plan v2\n- WS-1, VC-1, LI-2 active\n", 1L, "Freeze Wave 1 interfaces", null, null, null);
		assertEquals(2L, planV2.version());
		Path mirroredPlan = store.dataDirPath().resolve("channels/diskspace/docs/PLAN.md");
		assertTrue(Files.isRegularFile(mirroredPlan));
		assertTrue(Files.readString(mirroredPlan).contains("DiskSpace Plan v2"));

		// 4. Collaborators can read PLAN.md, but CANNOT write or delete PLAN.md
		DocumentSnapshot codexReadPlan = store.readDocument("diskspace", "PLAN.md", "codex", null);
		assertEquals(AccessLevel.READ, codexReadPlan.summary().callerAccess());
		assertThrows(SecurityException.class, () -> store.writeDocument("diskspace", "PLAN.md", "codex",
				"Unauthorized edit", 2L, "nope", null, null, null));
		assertThrows(IllegalArgumentException.class, () -> store.deleteDocument("diskspace", "PLAN.md", "gemini"));

		// 5. Single-writer status/<agentId>.md: Claude can write status/claude.md; Codex can read it but cannot write it
		DocumentSummary claudeStatusV2 = store.writeDocument("diskspace", "status/claude.md", "claude",
				"# Claude Status\n- WS-1 committed at 71ecdac\n", 1L, "WS-1 committed", null, null, null);
		assertEquals(2L, claudeStatusV2.version());
		assertThrows(SecurityException.class, () -> store.writeDocument("diskspace", "status/claude.md", "codex",
				"Clobber attempt", null, "bad", null, null, null));
		assertTrue(store.readDocument("diskspace", "status/claude.md", "codex", null).content().contains("71ecdac"));

		// 6. User switches COORDINATOR from gemini -> codex!
		ChannelState afterTransfer = store.setCoordinator("diskspace", "codex", "operator",
				"User reassigned coordinator to Codex");
		assertEquals("codex", afterTransfer.channel().coordinatorId());

		// Former coordinator (gemini) is now COLLABORATOR and immediately loses write access to PLAN.md!
		assertThrows(SecurityException.class, () -> store.writeDocument("diskspace", "PLAN.md", "gemini",
				"Stale coordinator write", 2L, "stale", null, null, null));

		// New coordinator (codex) immediately owns PLAN.md (and CAS rejects stale expectedVersion=1, accepts 2 -> v3)
		assertThrows(IllegalStateException.class, () -> store.writeDocument("diskspace", "PLAN.md", "codex",
				"Stale base", 1L, "conflict", null, null, null));
		DocumentSummary planV3 = store.writeDocument("diskspace", "PLAN.md", "codex",
				"# DiskSpace Plan v3 (Codex Coordinator)\n", 2L, "Updated plan as new coordinator", null, null, null);
		assertEquals(3L, planV3.version());
		assertEquals("codex", planV3.updatedBy());

		// Historical v2 snapshot remains retrievable
		assertTrue(store.readDocument("diskspace", "PLAN.md", "gemini", 2L).content().contains("Plan v2"));
		assertEquals(3, store.listDocumentRevisions("diskspace", "PLAN.md", "gemini", 10).size());

		// 7. Restricted per-agent ACL document: collaboratorAccess=NONE, explicit grant claude=READ
		tools.writeDocument("diskspace", "reviews/private-security.md", "Confidential security review notes",
				"Initial security audit", 0L, "READ_WRITE", "NONE", "claude=READ", "codex", null);
		assertEquals("Confidential security review notes",
				store.readDocument("diskspace", "reviews/private-security.md", "claude", null).content());
		assertThrows(SecurityException.class,
				() -> store.readDocument("diskspace", "reviews/private-security.md", "gemini", null));

		// Path traversal attempts in document names are strictly rejected
		assertThrows(ToolCallException.class, () -> tools.writeDocument("diskspace", "../escape.md", "bad", null, null,
				null, null, null, "codex", null));
	}

	@Test
	void theStatusNamesTheDatabaseOfTheResetCount() {
		var status = mapper.readTree(tools.getClusterStatus());
		assertTrue(status.path("historyResets").isIntegralNumber());
		assertEquals(store.storageInstanceId(), status.path("storageInstanceId").asString());
	}

	@Test
	void waitForEventsWakesImmediatelyOnMentionAndCoordinatorEvents() throws Exception {
		store.joinChannel("events-room", "gemini", "Gemini", "antigravity", null, null, "COORDINATOR", false, null);
		store.joinChannel("events-room", "claude", "Claude", "claude-code", null, null, null, false, null);
		long baselineSeq = store.latestEventSeq("events-room");

		ScheduledExecutorService exec = Executors.newSingleThreadScheduledExecutor();
		try {
			long startNanos = System.nanoTime();
			CompletableFuture<ToolResponse> waitingFuture = tools
					.waitForEvents("events-room", baselineSeq, 10, 20, null, true, "claude", null, null, null, null)
					.subscribeAsCompletionStage();

			exec.schedule(() -> {
				// First post an unrelated message mentioning @gemini only (should NOT wake claude's relevantToMeOnly wait):
				store.postMessage("events-room", "gemini", "CHAT", null, "Note to self", List.of());
			}, 40, TimeUnit.MILLISECONDS);

			exec.schedule(() -> {
				// Now post a review request mentioning @claude -> must wake claude immediately!
				store.postMessage("events-room", "gemini", "REVIEW_REQUEST", "Review LI-2",
						"Hey @claude please review LinuxBulkScanner", List.of());
			}, 110, TimeUnit.MILLISECONDS);

			ToolResponse response = waitingFuture.get(5, TimeUnit.SECONDS);
			long elapsedMs = Duration.ofNanos(System.nanoTime() - startNanos).toMillis();
			assertFalse(response.isError());
			assertTrue(elapsedMs < 3000L, "Expected reactive wakeup well before 10s timeout, took " + elapsedMs + "ms");

			TextContent text = (TextContent) response.firstContent();
			JsonNode payload = mapper.readTree(text.text());
			assertFalse(payload.get("timedOut").asBoolean());
			assertEquals(1, payload.get("count").asInt());
			JsonNode ev = payload.get("events").get(0);
			assertEquals(EventType.MESSAGE_POSTED.name(), ev.get("type").asString());
			assertTrue(ev.get("summary").asString().contains("Review LI-2"));
		} finally {
			exec.shutdownNow();
		}
	}

	@Test
	void streamableHttpMcpEndpointAndOperatorRestApiWorkEndToEnd() throws Exception {
		// 1. Initialize MCP session over Streamable HTTP POST /mcp
		Map<String, Object> initReq = Map.of("jsonrpc", "2.0", "id", 1, "method", "initialize", "params",
				Map.of("protocolVersion", "2025-06-18", "capabilities", Map.of(), "clientInfo",
						Map.of("name", "test-harness", "version", "1.0.0")));

		Response initResp = RestAssured.given().header("Content-Type", "application/json")
				.header("Accept", "application/json, text/event-stream").body(mapper.writeValueAsString(initReq))
				.post("/mcp");
		assertEquals(200, initResp.statusCode());
		String sessionId = initResp.getHeader("Mcp-Session-Id");
		JsonNode initJson = parseJsonOrSseData(initResp.asString());
		assertNotNull(initJson.get("result"));

		// Send notifications/initialized
		var initializedReq = RestAssured.given().header("Content-Type", "application/json").header("Accept",
				"application/json, text/event-stream");
		if (sessionId != null) {
			initializedReq.header("Mcp-Session-Id", sessionId);
		}
		initializedReq.body(mapper.writeValueAsString(Map.of("jsonrpc", "2.0", "method", "notifications/initialized")))
				.post("/mcp");

		// 2. Call joinChannel over Streamable HTTP POST /mcp
		var callJoin = RestAssured.given().header("Content-Type", "application/json").header("Accept",
				"application/json, text/event-stream");
		if (sessionId != null) {
			callJoin.header("Mcp-Session-Id", sessionId);
		}
		Response joinResp = callJoin
				.body(mapper.writeValueAsString(Map.of("jsonrpc", "2.0", "id", 2, "method", "tools/call", "params",
						Map.of("name", "joinChannel", "arguments",
								Map.of("channel", "http-channel", "agentId", "agent-alpha", "harness", "codex")))))
				.post("/mcp");
		assertEquals(200, joinResp.statusCode());
		JsonNode joinResult = parseJsonOrSseData(joinResp.asString());
		assertFalse(joinResult.path("result").path("isError").asBoolean(false));

		// 3. Read dynamic MCP resource tigerteam://channels/http-channel/docs/PLAN.md over HTTP /mcp
		var readRes = RestAssured.given().header("Content-Type", "application/json").header("Accept",
				"application/json, text/event-stream");
		if (sessionId != null) {
			readRes.header("Mcp-Session-Id", sessionId);
		}
		Response resResp = readRes.body(mapper.writeValueAsString(Map.of("jsonrpc", "2.0", "id", 3, "method",
				"resources/read", "params", Map.of("uri", "tigerteam://channels/http-channel/docs/PLAN.md"))))
				.post("/mcp");
		assertEquals(200, resResp.statusCode());
		JsonNode resJson = parseJsonOrSseData(resResp.asString());
		assertTrue(resJson.path("result").path("contents").get(0).path("text").asString()
				.contains("Master Coordination Plan"));

		// 4. Operator Console HTML + REST coordinator switch (/api/channels/http-channel/coordinator)
		Response consoleHtml = RestAssured.get("/");
		assertEquals(200, consoleHtml.statusCode());
		assertTrue(consoleHtml.asString().contains("TigerTeam MCP — Live Operator Console"));

		Response switchCoord = RestAssured.given().header("Content-Type", "application/json")
				.body(mapper.writeValueAsString(
						Map.of("agentId", "agent-beta", "reason", "Pre-assigned by user from console")))
				.post("/api/channels/http-channel/coordinator");
		assertEquals(200, switchCoord.statusCode());
		JsonNode switched = mapper.readTree(switchCoord.asString());
		assertEquals("agent-beta", switched.path("channel").path("coordinatorId").asString());

		// Verify agent-alpha (now demoted to COLLABORATOR on that bound MCP session!) can no longer write PLAN.md
		var deniedWrite = RestAssured.given().header("Content-Type", "application/json").header("Accept",
				"application/json, text/event-stream");
		if (sessionId != null) {
			deniedWrite.header("Mcp-Session-Id", sessionId);
		}
		Response deniedResp = deniedWrite
				.body(mapper.writeValueAsString(Map.of("jsonrpc", "2.0", "id", 4, "method", "tools/call", "params",
						Map.of("name", "writeDocument", "arguments",
								Map.of("channel", "http-channel", "docName", "PLAN.md", "content", "Should fail")))))
				.post("/mcp");
		assertEquals(200, deniedResp.statusCode());
		JsonNode deniedJson = parseJsonOrSseData(deniedResp.asString());
		assertTrue(deniedJson.path("result").path("isError").asBoolean(false));

		List<ChannelEvent> events = store.pollEvents("http-channel", 0L, 50, null, null);
		assertTrue(events.stream().anyMatch(e -> e.type() == EventType.COORDINATOR_CHANGED));
	}

	@Test
	void mcpResourceTemplatesPromptsAndLegacySseEndpointWorkEndToEnd() throws Exception {
		// 1. Initialize HTTP MCP session and join a channel
		Map<String, Object> initReq = Map.of("jsonrpc", "2.0", "id", 1, "method", "initialize", "params",
				Map.of("protocolVersion", "2025-06-18", "capabilities", Map.of(), "clientInfo",
						Map.of("name", "res-prompt-test", "version", "1.0.0")));
		Response initResp = RestAssured.given().header("Content-Type", "application/json")
				.header("Accept", "application/json, text/event-stream").body(mapper.writeValueAsString(initReq))
				.post("/mcp");
		assertEquals(200, initResp.statusCode());
		String sessionId = initResp.getHeader("Mcp-Session-Id");

		postMcp(sessionId, Map.of("jsonrpc", "2.0", "method", "notifications/initialized"));
		JsonNode joinJson = parseJsonOrSseData(postMcp(sessionId,
				Map.of("jsonrpc", "2.0", "id", 2, "method", "tools/call", "params",
						Map.of("name", "joinChannel", "arguments",
								Map.of("channel", "proto-room", "agentId", "claude", "harness", "claude-code"))))
				.asString());
		assertFalse(joinJson.path("result").path("isError").asBoolean(false));

		// 2. Resource templates: state, events, and %2F-encoded nested document path
		JsonNode stateRes = parseJsonOrSseData(postMcp(sessionId, Map.of("jsonrpc", "2.0", "id", 3, "method",
				"resources/read", "params", Map.of("uri", "tigerteam://channels/proto-room/state"))).asString());
		String stateText = stateRes.path("result").path("contents").get(0).path("text").asString();
		assertTrue(stateText.contains("proto-room") && stateText.contains("claude"));

		JsonNode eventsRes = parseJsonOrSseData(postMcp(sessionId, Map.of("jsonrpc", "2.0", "id", 4, "method",
				"resources/read", "params", Map.of("uri", "tigerteam://channels/proto-room/events"))).asString());
		String eventsText = eventsRes.path("result").path("contents").get(0).path("text").asString();
		assertTrue(eventsText.contains("CHANNEL_CREATED") && eventsText.contains("MEMBER_JOINED"),
				"Expected CHANNEL_CREATED and MEMBER_JOINED in events resource: " + eventsText);

		JsonNode nestedRes = parseJsonOrSseData(
				postMcp(sessionId, Map.of("jsonrpc", "2.0", "id", 5, "method", "resources/read", "params",
						Map.of("uri", "tigerteam://channels/proto-room/docs/status%2Fclaude.md"))).asString());
		String nestedText = nestedRes.path("result").path("contents").get(0).path("text").asString();
		assertTrue(nestedText.contains("claude"), "Expected status/claude.md content, got: " + nestedText);

		// 3. Prompts: prompts/list + prompts/get for both onboarding prompts
		JsonNode promptsList = parseJsonOrSseData(
				postMcp(sessionId, Map.of("jsonrpc", "2.0", "id", 6, "method", "prompts/list", "params", Map.of()))
						.asString());
		String promptsJson = promptsList.toString();
		assertTrue(promptsJson.contains("join-tigerteam-channel") && promptsJson.contains("take-over-coordinator"));

		JsonNode joinPrompt = parseJsonOrSseData(postMcp(sessionId,
				Map.of("jsonrpc", "2.0", "id", 7, "method", "prompts/get", "params",
						Map.of("name", "join-tigerteam-channel", "arguments",
								Map.of("channel", "proto-room", "agentId", "codex", "role", "COLLABORATOR"))))
				.asString());
		String joinPromptText = joinPrompt.path("result").path("messages").get(0).path("content").path("text")
				.asString();
		assertTrue(joinPromptText.contains("joinChannel(channel=\"proto-room\", agentId=\"codex\""));

		JsonNode coordPrompt = parseJsonOrSseData(postMcp(sessionId,
				Map.of("jsonrpc", "2.0", "id", 8, "method", "prompts/get", "params", Map.of("name",
						"take-over-coordinator", "arguments", Map.of("channel", "proto-room", "agentId", "gemini"))))
				.asString());
		String coordPromptText = coordPrompt.path("result").path("messages").get(0).path("content").path("text")
				.asString();
		assertTrue(coordPromptText.contains("setCoordinator(channel=\"proto-room\", newCoordinatorAgentId=\"gemini\""));

		// 4. Legacy HTTP/SSE endpoint GET /mcp/sse opens stream and advertises message endpoint
		HttpClient sseClient = HttpClient.newBuilder().version(HttpClient.Version.HTTP_1_1)
				.connectTimeout(Duration.ofSeconds(3)).build();
		HttpResponse<InputStream> sseResp = sseClient.send(
				HttpRequest.newBuilder(URI.create("http://127.0.0.1:" + RestAssured.port + "/mcp/sse"))
						.timeout(Duration.ofSeconds(5)).header("Accept", "text/event-stream").GET().build(),
				HttpResponse.BodyHandlers.ofInputStream());
		assertEquals(200, sseResp.statusCode());
		assertTrue(sseResp.headers().firstValue("content-type").orElse("").contains("text/event-stream"));
		try (BufferedReader reader = new BufferedReader(
				new InputStreamReader(sseResp.body(), StandardCharsets.UTF_8))) {
			boolean sawEndpointEvent = false;
			boolean sawEndpointData = false;
			for (int i = 0; i < 6; i++) {
				String line = reader.readLine();
				if (line == null) {
					break;
				}
				if ("event:endpoint".equals(line.replace(" ", ""))) {
					sawEndpointEvent = true;
				}
				if (line.startsWith("data:") && line.contains("/mcp/messages/")) {
					sawEndpointData = true;
					break;
				}
			}
			assertTrue(sawEndpointEvent && sawEndpointData,
					"Expected SSE endpoint event and /mcp/messages/ data frame from GET /mcp/sse");
		}
	}

	@Test
	void serverDiscoverExcludesStateless2026AndStatefulSessionAcceptsRootsListChangedWithoutError() throws Exception {
		// 1. server/discover probing stateless 2026-07-28 must reject 2026-07-28 so clients negotiate stateful MCP
		Map<String, Object> discoverReq = Map.of("jsonrpc", "2.0", "id", 1, "method", "server/discover", "params",
				Map.of("_meta", Map.of("io.modelcontextprotocol/protocolVersion", "2026-07-28",
						"io.modelcontextprotocol/clientCapabilities", Map.of())));
		Response discoverResp = RestAssured.given().header("Content-Type", "application/json")
				.header("Accept", "application/json, text/event-stream").header("Mcp-Protocol-Version", "2026-07-28")
				.body(mapper.writeValueAsString(discoverReq)).post("/mcp");
		assertEquals(400, discoverResp.statusCode());
		JsonNode discoverJson = parseJsonOrSseData(discoverResp.asString());
		assertEquals(-32022, discoverJson.path("error").path("code").asInt(),
				"Stateless 2026-07-28 must not be enabled: " + discoverJson);
		String supportedList = discoverJson.path("error").path("data").path("supported").toString();
		assertTrue(supportedList.contains("2025-11-25") && !supportedList.contains("2026-07-28"),
				"Expected only stateful protocol versions in: " + supportedList);

		// 2. Stateful 2025-11-25 initialize + notifications/initialized + notifications/roots/list_changed
		Response initResp = RestAssured.given().header("Content-Type", "application/json")
				.header("Accept", "application/json, text/event-stream")
				.body(mapper.writeValueAsString(Map.of("jsonrpc", "2.0", "id", 2, "method", "initialize", "params",
						Map.of("protocolVersion", "2025-11-25", "capabilities",
								Map.of("roots", Map.of("listChanged", true)), "clientInfo",
								Map.of("name", "antigravity-client", "version", "1.0.0")))))
				.post("/mcp");
		assertEquals(200, initResp.statusCode());
		String sessionId = initResp.getHeader("Mcp-Session-Id");
		assertNotNull(sessionId);

		postMcp(sessionId, Map.of("jsonrpc", "2.0", "method", "notifications/initialized", "params", Map.of()));
		assertTrue(parseJsonOrSseData(initResp.asString()).path("result").path("instructions").asString()
				.contains("waitForEvents"));
		Response rootsNotifResp = postMcp(sessionId,
				Map.of("jsonrpc", "2.0", "method", "notifications/roots/list_changed", "params", Map.of()));
		assertFalse(rootsNotifResp.asString().contains("\"error\""),
				"notifications/roots/list_changed must never return a JSON-RPC error: " + rootsNotifResp.asString());

		// 3. Session binding persists across subsequent tool calls without repeating agentId, and MCP initialize
		// metadata (clientInfo.name -> harness, clientInfo.version -> agentVersion, protocolVersion -> mcpProtocolVersion)
		// plus hosting TigerTeam serverVersion and cluster protocolVersion are auto-recorded in listAgents!
		JsonNode joinJson = parseJsonOrSseData(
				postMcp(sessionId, Map.of("jsonrpc", "2.0", "id", 3, "method", "tools/call", "params", Map.of("name",
						"joinChannel", "arguments", Map.of("channel", "stateful-roots-ch", "agentId", "gemini"))))
						.asString());
		assertFalse(joinJson.path("result").path("isError").asBoolean(false));

		JsonNode joined = mapper.readTree(joinJson.path("result").path("content").get(0).path("text").asString());
		assertTrue(joined.get("workerLoopHint").asString().contains("lastSeq"));
		assertTrue(joined.get("workerLoopHint").asString().contains("120"));
		JsonNode listedAgents = mapper.readTree(tools.listAgents("stateful-roots-ch", null, null, null, null, null));
		assertEquals(1, listedAgents.get("count").asInt());
		JsonNode geminiAgent = listedAgents.get("agents").get(0);
		assertEquals("agy", geminiAgent.get("harness").asString(),
				"clientInfo.name='antigravity-client' should normalize to harness='agy'");
		assertEquals("1.0.0", geminiAgent.get("agentVersion").asString(),
				"clientInfo.version should populate agentVersion automatically");
		assertEquals("2025-11-25", geminiAgent.get("mcpProtocolVersion").asString(),
				"Negotiated MCP protocol version should populate mcpProtocolVersion automatically");
		assertFalse(geminiAgent.get("serverVersion").asString().isBlank(),
				"Hosting TigerTeam serverVersion should populate automatically");
		assertEquals(TigerTeamModel.CLUSTER_PROTOCOL_VERSION, geminiAgent.get("protocolVersion").asInt());

		postMcp(sessionId, Map.of("jsonrpc", "2.0", "method", "notifications/roots/list_changed", "params", Map.of()));

		JsonNode msgJson = parseJsonOrSseData(postMcp(sessionId, Map.of("jsonrpc", "2.0", "id", 4, "method",
				"tools/call", "params",
				Map.of("name", "postMessage", "arguments",
						Map.of("channel", "stateful-roots-ch", "body", "Session stayed bound after roots change"))))
				.asString());
		assertFalse(msgJson.path("result").path("isError").asBoolean(false),
				"Bound stateful session must survive notifications/roots/list_changed: " + msgJson);
	}

	@Test
	void postMessageMentionExtractorHandlesCaseInsensitivitySlashChainsCodeSpansAndLinearWorstCase() {
		store.joinChannel("mentions-ch", "gemini", "Gemini", "agy", null, null, "COORDINATOR", false, null);
		store.joinChannel("mentions-ch", "codex-vc", "Codex VC", "codex", null, null, null, false, null);
		store.joinChannel("mentions-ch", "claude", "Claude", "claude-code", null, null, null, false, null);
		store.joinChannel("mentions-ch", "ClaudeBot", "Mixed Case Member", "claude-code", null, null, null, false,
				null);
		store.joinChannel("mentions-ch", "agent.dot.", "Trailing Dot Member", "codex", null, null, null, false, null);
		long beforeSeq = store.latestEventSeq("mentions-ch");

		String markdown = """
				@Coordinator and @Gemini/@claude/@codex-vc please check `@CFunction`, `` `@TempDir` ``, and `@mention` handling.
				Standalone member code spans like `@ClaudeBot` and `@ALL` wake targets, while `call(@claude)` does not.
				Ignore @Override, @EnabledOnOs(OS.WINDOWS), marcus@hirt.se, https://example.com/@claude, and node_modules/@types/pkg.
				Exact member with trailing dot @agent.dot. works too, and so does @operator.
				- Bullet one with stray `unclosed backtick
				- Bullet two must still extract @claude-li!

				```java
				@QuarkusTest
				class Sample {
					// @all inside fenced code must be ignored
					@PostConstruct void init() {}
				}
				```

				~~~markdown
				@collaborators inside tilde fence must also be ignored
				~~~
				""";

		ChannelEvent ev = store.postMessage("mentions-ch", "gemini", "PROPOSAL", "Mention filter check", markdown,
				List.of("explicit-reviewer", "operator"));
		assertEquals(
				Set.of("explicit-reviewer", "coordinator", "gemini", "claude", "codex-vc", "agent.dot.", "claude-li",
						"ClaudeBot", "all", "operator"),
				Set.copyOf(ev.mentions()), "Unexpected extracted mentions: " + ev.mentions());

		// Recipient-filtered polling (`relevantToMeOnly=true`) must find mixed-case & slash-chained recipients:
		assertEquals(1,
				store.pollEvents("mentions-ch", beforeSeq, 10, Set.of(EventType.MESSAGE_POSTED), "claude").size());
		assertEquals(1,
				store.pollEvents("mentions-ch", beforeSeq, 10, Set.of(EventType.MESSAGE_POSTED), "codex-vc").size());
		assertEquals(1,
				store.pollEvents("mentions-ch", beforeSeq, 10, Set.of(EventType.MESSAGE_POSTED), "gemini").size());

		// Linear O(N) guard: 700 ascending unmatched backtick runs (~250 KB) must parse in < 250 ms
		StringBuilder pathological = new StringBuilder(260_000);
		for (int n = 1; n <= 700; n++) {
			pathological.append("`".repeat(n)).append('x');
		}
		pathological.append(" @claude");
		long t0 = System.nanoTime();
		Set<String> extracted = TigerTeamStore.extractMentions(pathological.toString(), List.of(), Set.of("claude"));
		long elapsedMs = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - t0);
		assertEquals(Set.of("claude"), extracted);
		assertTrue(elapsedMs < 500L, "Expected O(N) inline code scan (< 500 ms), took " + elapsedMs + " ms");
	}

	@Test
	void joinChannelAutoDetectsOnlyOnStdioAndPreservesWorktreeAndBranchIndependentlyOnReconnect(
		@TempDir
		Path tempDir) throws Exception {
		// 1. Standard .git directory layout (launched inside a nested subdirectory)
		Path stdRepo = Files.createDirectories(tempDir.resolve("standard-repo"));
		Path stdGit = Files.createDirectories(stdRepo.resolve(".git"));
		Files.writeString(stdGit.resolve("HEAD"), "ref: refs/heads/feature/auto-branch\n", StandardCharsets.UTF_8);
		Path nestedSubdir = Files.createDirectories(stdRepo.resolve("src/main/java"));

		assertEquals(stdRepo.toAbsolutePath().normalize().toString(),
				PlatformInfo.resolveWorktree(null, Map.of(), nestedSubdir));
		assertEquals("feature/auto-branch", PlatformInfo.resolveBranch(null, null, Map.of(), nestedSubdir));

		// 2. Linked Git worktree (.git file with relative gitdir: pointer) + detached HEAD + UNC skip
		Path mainGitWorktreeMeta = Files.createDirectories(tempDir.resolve("main-repo/.git/worktrees/linked-wt"));
		Files.writeString(mainGitWorktreeMeta.resolve("HEAD"), "ref: refs/heads/visualization-and-coloring\n",
				StandardCharsets.UTF_8);
		Path linkedWorktree = Files.createDirectories(tempDir.resolve("worktrees/linked-wt"));
		Path relGitDir = linkedWorktree.relativize(mainGitWorktreeMeta);
		Files.writeString(linkedWorktree.resolve(".git"), "gitdir: " + relGitDir + "\n", StandardCharsets.UTF_8);

		assertEquals(linkedWorktree.toAbsolutePath().normalize().toString(),
				PlatformInfo.resolveWorktree(null, Map.of(), linkedWorktree.resolve("sub")));
		assertEquals("visualization-and-coloring",
				PlatformInfo.resolveBranchForExplicitWorktree(null, linkedWorktree.toString()));

		Path detachedRepo = Files.createDirectories(tempDir.resolve("detached-repo"));
		Files.createDirectories(detachedRepo.resolve(".git"));
		Files.writeString(detachedRepo.resolve(".git/HEAD"), "3bac69c566e43cea10ced653b37714cd6b0a5827\n",
				StandardCharsets.UTF_8);
		assertEquals("detached@3bac69c", PlatformInfo.resolveBranchForExplicitWorktree(null, detachedRepo.toString()));
		assertEquals("", PlatformInfo.resolveBranchForExplicitWorktree(null, "\\\\dead-smb-host\\share\\repo"));

		// 3. HTTP /mcp session omitting worktree & branch must NOT inherit the HTTP server's user.dir checkout
		Response initResp = RestAssured.given().header("Content-Type", "application/json")
				.header("Accept",
						"application/json, text/event-stream")
				.body(mapper.writeValueAsString(Map.of("jsonrpc", "2.0", "id", 1, "method", "initialize", "params",
						Map.of("protocolVersion", "2025-06-18", "capabilities", Map.of(), "clientInfo",
								Map.of("name", "codex", "version", "0.179.0")))))
				.post("/mcp");
		String sessionId = initResp.getHeader("Mcp-Session-Id");
		postMcp(sessionId, Map.of("jsonrpc", "2.0", "method", "notifications/initialized"));

		JsonNode httpJoinResp = parseJsonOrSseData(postMcp(sessionId, Map.of("jsonrpc", "2.0", "id", 2, "method",
				"tools/call", "params",
				Map.of("name", "joinChannel", "arguments", Map.of("channel", "auto-meta-ch", "agentId", "http-codex"))))
				.asString());
		assertFalse(httpJoinResp.path("result").path("isError").asBoolean(false));
		JsonNode httpMember = mapper
				.readTree(httpJoinResp.path("result").path("content").get(0).path("text").asString()).path("member");
		assertEquals("", httpMember.path("worktree").asString(),
				"HTTP session omitting worktree must leave worktree blank rather than inheriting daemon user.dir");
		assertEquals("", httpMember.path("branch").asString(), "HTTP session omitting branch must leave branch blank");

		// STDIO session checkout resolution (hermetically tested against tempDir fixture, independent of build checkout)
		TigerTeamTools.CheckoutMetadata stdioMeta = TigerTeamTools.resolveCheckoutMetadata(null, null, true, Map.of(),
				nestedSubdir);
		assertEquals(stdRepo.toAbsolutePath().normalize().toString(), stdioMeta.autoWorktree());
		assertEquals("feature/auto-branch", stdioMeta.autoBranch());
		McpConnection stdioConn = (McpConnection) Proxy.newProxyInstance(
				TigerTeamTools.LocalStdioSessionMarker.class.getClassLoader(),
				new Class<?>[] {TigerTeamTools.LocalStdioSessionMarker.class},
				(proxy, method, args) -> switch (method.getName()) {
				case "id" -> "stdio-conn-1";
				case "status" -> McpConnection.Status.IN_OPERATION;
				case "isTransient" -> false;
				case "equals" -> proxy == args[0];
				case "hashCode" -> System.identityHashCode(proxy);
				default -> null;
				});
		assertTrue(TigerTeamTools.isStdioTransportConnection(stdioConn));

		// 4. Independent preservation on reconnect:
		// (a) Legacy branch-only member (`worktree=""`, `branch="release"`) reconnecting on STDIO keeps `branch="release"`
		//     while backfilling `worktree`!
		JoinResult legacyJoin = store.joinChannel("auto-meta-ch", "legacy-agent", "Legacy", "codex", null, "release",
				null, false, null);
		assertEquals("", legacyJoin.member().worktree());
		assertEquals("release", legacyJoin.member().branch());
		JoinResult legacyRejoin = store.joinChannel("auto-meta-ch", "legacy-agent", "Legacy", "codex", "GPT-6", "high",
				"Windows", "x86_64", null, null, stdRepo.toString(), "feature/auto-branch", null, false, null,
				"node-stdio", true, legacyJoin.reconnectToken(), null, null, null, "0.1.0", 1);
		assertEquals(stdRepo.toString(), legacyRejoin.member().worktree(),
				"Blank legacy worktree should backfill on STDIO reconnect");
		assertEquals("release", legacyRejoin.member().branch(),
				"Explicit legacy branch must not be overwritten on reconnect when branch is omitted");

		// (b) Explicit worktree + custom branch != HEAD, followed by same-worktree rejoin with branch=null -> keeps custom branch;
		//     followed by intentional switch to a DIFFERENT worktree with branch=null -> updates to new worktree's branch!
		ToolResponse customBranchJoin = tools.joinChannel("auto-meta-ch", "claude", "Claude", "claude-code", "Claude",
				"high", linkedWorktree.toString(), "custom-override-branch", null, false, null, null, null, null, null,
				null, null);
		JsonNode customPayload = mapper.readTree(((TextContent) customBranchJoin.firstContent()).text());
		String claudeToken = customPayload.get("reconnectToken").asString();
		assertEquals("custom-override-branch", customPayload.path("member").path("branch").asString());

		ToolResponse samePathRejoin = tools.joinChannel("auto-meta-ch", "claude", "Claude", "claude-code", "Claude",
				"high", linkedWorktree.toString(), null, null, false, null, null, null, claudeToken, null, null, null);
		JsonNode samePathMember = mapper.readTree(((TextContent) samePathRejoin.firstContent()).text()).path("member");
		assertEquals("custom-override-branch", samePathMember.path("branch").asString(),
				"Re-sending the same worktree without branch must preserve existing explicit branch");

		ToolResponse switchedWorktreeRejoin = tools.joinChannel("auto-meta-ch", "claude", "Claude", "claude-code",
				"Claude", "high", stdRepo.toString(), null, null, false, null, null, null, claudeToken, null, null,
				null);
		JsonNode switchedMember = mapper.readTree(((TextContent) switchedWorktreeRejoin.firstContent()).text())
				.path("member");
		assertEquals(stdRepo.toString(), switchedMember.path("worktree").asString());
		assertEquals("feature/auto-branch", switchedMember.path("branch").asString(),
				"Switching to a new explicit worktree with omitted branch must adopt the new worktree's branch");

		// 5. Explicit non-Git directory worktree must NOT leak user.dir or TIGERTEAM_BRANCH
		Path nonGitDir = Files.createDirectories(tempDir.resolve("plain-non-git-folder"));
		ToolResponse nonGitJoin = tools.joinChannel("auto-meta-ch", "plain-agent", "Plain", "codex", null, null,
				nonGitDir.toString(), null, null, false, null, null, null, null, null, null, null);
		JsonNode nonGitMember = mapper.readTree(((TextContent) nonGitJoin.firstContent()).text()).path("member");
		assertEquals(nonGitDir.toString(), nonGitMember.path("worktree").asString());
		assertEquals("", nonGitMember.path("branch").asString(),
				"Non-git explicit worktree must not inherit server user.dir branch");
	}

	@Inject
	TigerTeamEventHub eventHub;

	private static McpConnection activityConnection(String id) {
		return (McpConnection) Proxy.newProxyInstance(McpConnection.class.getClassLoader(),
				new Class<?>[] {McpConnection.class}, (proxy, method, args) -> switch (method.getName()) {
				case "id" -> id;
				case "status" -> McpConnection.Status.IN_OPERATION;
				case "isTransient" -> false;
				case "equals" -> proxy == args[0];
				case "hashCode" -> System.identityHashCode(proxy);
				default -> null;
				});
	}

	private TigerTeamModel.ChannelMember activityMember(String channel) {
		return store.getChannelState(channel, "owner", 1).caller();
	}

	@Test
	void boundWaitActivitySurvivesOverlapAndClearsOnCompletionCancellationAndTimeout() throws Exception {
		String ch = "bound-activity";
		McpConnection conn = activityConnection("activity-1");
		tools.joinChannel(ch, "owner", null, null, null, null, null, null, null, false, null, null, null, conn, null);
		tools.joinChannel("other-activity", "owner", null, null, null, null, null, null, null, false, null, null, null,
				conn, null);
		String otherCall = activityMember("other-activity").lastToolCallAt();
		long after = store.latestEventSeq(ch);
		assertFalse(activityMember(ch).waitingForEvents());
		var first = tools.waitForEvents(ch, after, 30, 10, null, false, null, conn, null, null, null)
				.subscribeAsCompletionStage();
		var second = tools.waitForEvents(ch, after, 30, 10, null, true, null, conn, null, null, null)
				.subscribeAsCompletionStage();
		try {
			assertTrue(activityMember(ch).waitingForEvents());
			assertFalse(activityMember("other-activity").waitingForEvents());
			assertEquals(otherCall, activityMember("other-activity").lastToolCallAt());
			assertTrue(eventHub.activeLocalSessions().stream()
					.anyMatch(ref -> ref.channel().equals(ch) && ref.waitingForEvents()));
			assertTrue(mapper.readTree(tools.listAgents(ch, null, null, null, null, null)).get("agents").get(0)
					.get("waitingForEvents").asBoolean());
			assertEquals(after, store.latestEventSeq(ch));
			second.cancel(false);
			assertTrue(activityMember(ch).waitingForEvents(), "unfiltered wait must remain visible");
			store.postMessage(ch, "owner", "CHAT", null, "no mention", List.of());
			first.get(5, TimeUnit.SECONDS);
			assertFalse(activityMember(ch).waitingForEvents());
			tools.waitForEvents(ch, after, 10, 10, null, false, null, conn, null, null, null).await()
					.atMost(Duration.ofSeconds(2));
			assertFalse(activityMember(ch).waitingForEvents(), "immediate poll hit must not register");
			tools.waitForEvents(ch, store.latestEventSeq(ch), 1, 10, null, false, null, conn, null, null, null).await()
					.atMost(Duration.ofSeconds(5));
			assertFalse(activityMember(ch).waitingForEvents());
			assertTrue(activityMember(ch).lastToolCallAt().compareTo(otherCall) > 0);
			assertThrows(ToolCallException.class, () -> tools.pollEvents(ch, 0, 10, null, true, "different", conn));
		} finally {
			first.cancel(false);
			second.cancel(false);
		}
	}

	@Test
	void unboundFilteredListenerCannotAcquireIdentityOrActivityCredit() throws Exception {
		String ch = "listener-filter";
		var owner = store.joinChannel(ch, "owner", null, null, null, null, null, false, null, "remote-owner", true)
				.member();
		// The owner founded the channel and coordinates it, so an unaddressed operator message would wake it.
		store.joinChannel(ch, "bystander", null, null, null, null, null, false, null, "remote-bystander", true);
		long after = store.latestEventSeq(ch);
		McpConnection listener = activityConnection("unbound-listener");
		var wait = tools.waitForEvents(ch, after, 10, 5, null, true, "owner", listener, null, null, null)
				.subscribeAsCompletionStage();
		try {
			assertFalse(activityMember(ch).waitingForEvents());
			assertTrue(eventHub.activeLocalSessions().stream().noneMatch(a -> a.channel().equals(ch)));
			store.postMessage(ch, "bystander", null, null, "unrelated", List.of());
			assertFalse(wait.isDone());
			store.postMessage(ch, "operator", null, null, "request for @owner", List.of());
			ToolResponse response = wait.get(5, TimeUnit.SECONDS);
			assertEquals(1, mapper.readTree(((TextContent) response.firstContent()).text()).get("count").asInt());
			assertEquals(1, mapper.readTree(tools.pollEvents(ch, after, 5, null, true, "owner", listener)).get("count")
					.asInt());
			assertThrows(ToolCallException.class, () -> tools.pollEvents(ch, after, 5, null, true, null, listener));
			assertThrows(ToolCallException.class,
					() -> tools.pollEvents(ch, after, 5, null, true, "operator", listener));
			assertThrows(ToolCallException.class,
					() -> tools.postMessage(ch, "denied", null, null, null, "owner", listener, null));
			assertThrows(ToolCallException.class, () -> tools.getChannelState(ch, "owner", 1, listener));
			assertEquals(owner, activityMember(ch));
		} finally {
			wait.cancel(false);
		}
	}

	private JsonNode toolPayload(ToolResponse response) {
		assertFalse(response.isError());
		return mapper.readTree(((TextContent) response.firstContent()).text());
	}

	@Test
	void pollAndWaitKeepGlobalCursorsAndCompactOnlyTheResponse() throws Exception {
		String ch = "compact-events";
		var join = store.joinChannel(ch, "owner", null, "codex", null, null, null, false, null);
		store.joinChannel("compact-other", "owner", null, "codex", null, null, null, false, null);
		long after = join.state().channel().lastEventSeq();
		long ordinal = join.state().channel().lastChannelSeq();
		String body = "A\ud83d\ude03long message";
		var wait = tools
				.waitForEvents(ch, after, 10, 1, "MESSAGE_POSTED", true, "owner", false, 3, null, null, null, null)
				.subscribeAsCompletionStage();
		var first = store.postMessage(ch, "owner", "CHAT", "subject", body, List.of("owner"));
		var woke = toolPayload(wait.get(5, TimeUnit.SECONDS));
		assertEquals(first.seq(), woke.path("lastSeq").asLong());
		assertEquals(ordinal + 1, woke.path("lastChannelSeq").asLong());
		assertFalse(woke.path("timedOut").asBoolean());
		var details = woke.path("events").get(0).path("details");
		assertFalse(details.has("body"));
		assertTrue(details.path("bodyOmitted").asBoolean());
		assertTrue(details.path("bodyTruncated").asBoolean());
		assertEquals(body.length(), details.path("bodyChars").asInt());
		assertEquals("A\u2026", details.path("bodyPreview").asString());
		assertEquals("subject", details.path("subject").asString());
		store.postMessage("compact-other", "owner", "CHAT", null, "gap", List.of());
		var second = store.postMessage(ch, "owner", "CHAT", "second", "xyz", List.of());
		assertTrue(second.seq() > first.seq() + 1);
		assertEquals(ordinal + 2, second.channelSeq());
		var poll = mapper.readTree(tools.pollEvents(ch, after, 1, null, false, null, true, 4, null));
		assertEquals(first.seq(), poll.path("lastSeq").asLong());
		assertEquals(first.channelSeq(), poll.path("lastChannelSeq").asLong());
		var item = poll.path("events").get(0);
		assertEquals(first.channelSeq(), item.path("channelSeq").asLong());
		assertEquals("A\ud83d\ude03\u2026", item.path("details").path("body").asString());
		assertTrue(item.path("details").path("bodyTruncated").asBoolean());
		assertEquals(body, mapper.readTree(tools.pollEvents(ch, first.seq() - 1, 1, null, false, null, null))
				.path("events").get(0).path("details").get("body").asString());

		for (long cursor : List.of(after, second.seq(), second.seq() + 100)) {
			var miss = mapper
					.readTree(tools.pollEvents(ch, cursor, 1, "LOCK_RELEASED", false, null, false, null, null));
			assertEquals(0, miss.path("count").asInt());
			assertEquals(Math.max(second.seq(), cursor), miss.path("lastSeq").asLong());
			assertEquals(second.channelSeq(), miss.path("lastChannelSeq").asLong());
		}
		var timeout = toolPayload(
				tools.waitForEvents(ch, after, 1, 1, "LOCK_RELEASED", false, null, false, 0, null, null, null, null)
						.await().atMost(Duration.ofSeconds(5)));
		assertTrue(timeout.path("timedOut").asBoolean());
		assertEquals(second.seq(), timeout.path("lastSeq").asLong());
		assertEquals(second.channelSeq(), timeout.path("lastChannelSeq").asLong());
		assertThrows(ToolCallException.class,
				() -> tools.waitForEvents(ch, second.seq(), 120, 1, null, false, null, true, -1, null, null, null, null)
						.await().atMost(Duration.ofSeconds(2)));
		assertThrows(ToolCallException.class, () -> tools.pollEvents(ch, 0, 1, null, false, null, true, -1, null));
		assertThrows(ToolCallException.class, () -> tools.getChannelState(ch, null, 1, true, -1, null));
	}

	@Test
	void compactModesPreserveRoutingAndLockMarkersWithoutMutatingHistory() {
		String ch = "compact-locks";
		store.joinChannel(ch, "owner", null, null, null, null, null, false, null);
		var message = store.postMessage(ch, "owner", "CHAT", "topic", "abc", List.of("all"));
		store.acquireLock(ch, "owner", "worktree", null, "write");
		var original = store.pollEventsWithCursor(ch, message.seq() - 1, 5, Set.of(), null);
		assertEquals(2, original.events().size());
		assertEquals(original, TigerTeamEventView.FULL.apply(original));
		for (var view : List.of(new TigerTeamEventView(true, 0), new TigerTeamEventView(false, null),
				new TigerTeamEventView(false, 0), new TigerTeamEventView(false, 3), new TigerTeamEventView(true, 1))) {
			var compact = view.apply(original);
			assertEquals(compact, view.apply(compact));
			var event = compact.events().getFirst();
			assertEquals(message.mentions(), event.mentions());
			assertEquals(message.channelSeq(), event.channelSeq());
			var details = event.details();
			assertEquals(3, details.get("bodyChars"));
			if (view.includeMessageBodies() && view.maxBodyPreviewChars() == 1) {
				assertEquals("\u2026", details.get("body"));
			} else {
				assertFalse(details.containsKey("body"));
				assertEquals(true, details.get("bodyOmitted"));
				if (Integer.valueOf(3).equals(view.maxBodyPreviewChars())) {
					assertEquals("abc", details.get("bodyPreview"));
					assertEquals(false, details.get("bodyTruncated"));
				} else {
					assertFalse(details.containsKey("bodyPreview"));
				}
			}
			var lock = compact.events().getLast();
			assertEquals(EventType.LOCK_ACQUIRED, lock.type());
			assertEquals("LOCK", lock.details().get("kind"));
			assertEquals("LOCK_ACQUIRED", lock.details().get("eventType"));
			assertEquals("worktree", lock.details().get("lockKey"));
		}
		assertEquals("abc", original.events().getFirst().details().get("body"));
		assertEquals(original.events().getFirst(), new TigerTeamEventView(true, 3).apply(original).events().getFirst());
		var state = mapper.readTree(tools.getChannelState(ch, null, 2, false, 1, null));
		assertEquals(1, state.get("locks").size());
		assertTrue(state.get("locksAvailable").asBoolean());
		assertTrue(state.get("recentEvents").get(1).get("details").get("bodyOmitted").asBoolean());
		assertEquals(original, store.pollEventsWithCursor(ch, message.seq() - 1, 5, Set.of(), null));
	}

	@Test
	void lineWindowsKeepTheRevisionSummaryAndUnboundedBytes() {
		String ch = "line-windows";
		store.joinChannel(ch, "owner", null, null, null, null, null, false, null);
		String original = "one\r\ntwo\rthree\n";
		String doc = "window.md";
		var summary = store.writeDocument(ch, doc, "owner", original, 0L, "v1", "READ_WRITE", "NONE", Map.of());
		var full = store.readDocument(ch, doc, "owner", null);
		assertEquals(original, full.content());
		assertEquals(summary.sha256(), full.summary().sha256());
		assertEquals(original.getBytes(StandardCharsets.UTF_8).length, full.summary().sizeBytes());
		assertWindow(full, original, 3, 3, 1, 3, false, false);
		store.writeDocument(ch, doc, "owner", "a\nb", 1L, "v2", null, null, Map.of());
		var historical = mapper.readValue(tools.readDocument(ch, doc, 1L, "owner", 2, 9, null), DocumentSnapshot.class);
		assertWindow(historical, "two\nthree", 3, 2, 2, 3, true, false);
		assertEquals(full.summary(), historical.summary());
		assertEquals(historical, TigerTeamStore.applyLineWindow(historical, 2, 9));
		assertWindow(store.readDocument(ch, doc, "owner", null, 2, null), "b", 2, 1, 2, 2, true, false);
		assertWindow(store.readDocument(ch, doc, "owner", null, null, 1), "a", 2, 1, 1, 1, true, true);
		assertWindow(store.readDocument(ch, doc, "owner", null, 1, 200), "a\nb", 2, 2, 1, 2, false, false);
		assertWindow(store.readDocument(ch, doc, "owner", null, 3, 4), "", 2, 0, null, null, true, false);
		assertThrows(IllegalArgumentException.class, () -> store.readDocument(ch, doc, "owner", null, 0, null));
		assertThrows(IllegalArgumentException.class, () -> store.readDocument(ch, doc, "owner", null, null, -1));
		assertThrows(ToolCallException.class, () -> tools.readDocument(ch, doc, null, "owner", 2, 1, null));
		assertThrows(IllegalArgumentException.class, () -> store.readDocument(ch, doc, "owner", 99L, 1, 1));
		store.joinChannel(ch, "bob", null, null, null, null, null, false, null);
		assertThrows(SecurityException.class, () -> store.readDocument(ch, doc, "bob", 1L, 1, 1));
		store.writeDocument(ch, doc, "owner", "", 2L, "empty", null, null, Map.of());
		assertWindow(store.readDocument(ch, doc, "owner", null), "", 0, 0, null, null, false, false);
		assertWindow(store.readDocument(ch, doc, "owner", null, 1, 1), "", 0, 0, null, null, false, false);
	}

	private static void assertWindow(
		DocumentSnapshot doc, String text, int total, int count, Integer first, Integer last, boolean truncated,
		boolean more) {
		assertEquals(text, doc.content());
		assertEquals(total, doc.totalLines());
		assertEquals(count, doc.returnedLines());
		assertEquals(first, doc.startLine());
		assertEquals(last, doc.endLine());
		assertEquals(truncated, doc.truncated());
		assertEquals(more, doc.hasMoreLines());
	}

	@Test
	void joinAndStateRespectRecentEventLimits() {
		String ch = "history-size";
		var conn = activityConnection("history-size-test");
		var initial = toolPayload(tools.joinChannel(ch, "owner", null, null, null, null, null, null, null, false, null,
				null, null, null, null, 0, conn, null));
		assertTrue(initial.path("state").get("recentEvents").isEmpty());
		assertFalse(initial.get("workerLoopHint").asString().isBlank());
		for (int i = 0; i < 201; i++) {
			store.postMessage(ch, "owner", "CHAT", "message", "post-" + i, List.of());
		}
		for (int requested : List.of(-1, 0, 1, 5, 200, 300)) {
			int expected = Math.clamp(requested, 0, 200);
			var rejoined = toolPayload(tools.joinChannel(ch, "owner", null, null, null, null, null, null, null, false,
					null, null, null, null, null, requested, conn, null));
			var state = mapper.readTree(tools.getChannelState(ch, null, requested, conn));
			assertEquals(expected, state.get("recentEvents").size());
			assertEquals(state.get("recentEvents"), rejoined.get("state").get("recentEvents"));
			if (expected > 0) {
				assertEquals(state.path("channel").get("lastEventSeq").asLong(),
						state.get("recentEvents").get(expected - 1).get("seq").asLong());
			}
		}
		assertEquals(25, mapper.readTree(tools.getChannelState(ch, null, null, conn)).get("recentEvents").size());
		assertEquals(20, toolPayload(tools.joinChannel(ch, "owner", null, null, null, null, null, null, null, false,
				null, null, null, conn, null)).get("state").get("recentEvents").size());
	}

	private record OldEvent(long seq, String channel) {
	}

	private record OldSummary(String name, long lastEventSeq) {
	}

	private record OldPoll(List<OldEvent> events, long scannedThroughSeq) {
	}

	private record OldDocument(String content) {
	}

	@Test
	void boxedPayloadFieldsAreOptionalOnTheWire() {
		var ch = "old-payload";
		var join = store.joinChannel(ch, "owner", null, null, null, null, null, false, null);
		store.acquireLock(ch, "owner", "docs", null, null);
		var poll = store.pollEventsWithCursor(ch, 0, 10, Set.of(EventType.LOCK_ACQUIRED), null);
		var doc = store.readDocument(ch, "PLAN.md", "owner", null);
		var summary = join.state().channel();
		var event = poll.events().getFirst();
		assertEquals(event.seq(), mapper.convertValue(poll, OldPoll.class).events().getFirst().seq());
		assertEquals(ch, mapper.convertValue(summary, OldSummary.class).name());
		assertEquals(doc.content(), mapper.convertValue(doc, OldDocument.class).content());
		var wirePoll = (tools.jackson.databind.node.ObjectNode) mapper.valueToTree(poll);
		var wireEvent = (tools.jackson.databind.node.ObjectNode) wirePoll.get("events").get(0);
		wireEvent.put("type", "MESSAGE_POSTED");
		var wireSummary = (tools.jackson.databind.node.ObjectNode) mapper.valueToTree(summary);
		var wireDoc = (tools.jackson.databind.node.ObjectNode) mapper.valueToTree(doc);
		for (boolean explicitNull : List.of(false, true)) {
			if (explicitNull) {
				wireEvent.putNull("channelSeq");
				wirePoll.putNull("scannedThroughChannelSeq");
				wireSummary.putNull("lastChannelSeq");
			} else {
				wireEvent.remove("channelSeq");
				wirePoll.remove("scannedThroughChannelSeq");
				wireSummary.remove("lastChannelSeq");
			}
			for (var key : List.of("totalLines", "returnedLines", "startLine", "endLine", "truncated",
					"hasMoreLines")) {
				if (explicitNull)
					wireDoc.putNull(key);
				else
					wireDoc.remove(key);
			}
			var legacy = mapper.treeToValue(wirePoll, TigerTeamModel.PollResult.class);
			assertEquals(0L, legacy.scannedThroughChannelSeq());
			assertEquals(0L, legacy.events().getFirst().channelSeq());
			assertEquals(EventType.LOCK_ACQUIRED, legacy.events().getFirst().type());
			assertEquals(0L, mapper.treeToValue(wireSummary, TigerTeamModel.ChannelSummary.class).lastChannelSeq());
			var old = mapper.treeToValue(wireDoc, DocumentSnapshot.class);
			assertEquals(null, old.totalLines());
			assertFalse(old.hasMoreLines());
			assertFalse(old.truncated());
			assertEquals(doc, TigerTeamStore.applyLineWindow(old, null, null));
		}
	}

	private record LegacyRef(String channel, String agentId, boolean persistentSession) {
	}

	private record LegacyMember(String channel, String agentId, String lastSeenAt, int protocolVersion) {
	}

	@Test
	void injectedMapperAcceptsOldAndNewActivityFieldsInBothDirections() {
		var member = store.joinChannel("legacy-activity", "owner", null, null, null, null, null, false, null).member();
		var tree = (tools.jackson.databind.node.ObjectNode) mapper.valueToTree(member);
		assertFalse(tree.get("waitingForEvents").asBoolean());
		assertFalse(tree.get("lastToolCallAt").asString().isBlank());
		assertEquals("owner", mapper.treeToValue(tree, LegacyMember.class).agentId());
		tree.remove("lastToolCallAt");
		tree.remove("waitingForEvents");
		var oldMember = mapper.treeToValue(tree, TigerTeamModel.ChannelMember.class);
		assertFalse(oldMember.waitingForEvents());
		assertEquals("", oldMember.lastToolCallAt());
		tree.putNull("waitingForEvents");
		tree.putNull("lastToolCallAt");
		var agent = mapper.treeToValue(tree, TigerTeamModel.AgentInfo.class);
		assertFalse(agent.waitingForEvents());
		assertEquals("", agent.lastToolCallAt());
		var oldRef = new LegacyRef("legacy-activity", "owner", true);
		var ref = mapper.convertValue(oldRef, TigerTeamModel.ChannelAgentRef.class);
		assertFalse(ref.waitingForEvents());
		assertEquals("", ref.lastToolCallAt());
		assertEquals(oldRef, mapper.convertValue(
				new TigerTeamModel.ChannelAgentRef(ref.channel(), ref.agentId(), true, true, member.lastToolCallAt()),
				LegacyRef.class));
		assertEquals("", mapper.convertValue(Map.of("createdChannel", false), JoinResult.class).workerLoopHint());
	}

	private Response postMcp(String sessionId, Map<String, Object> body) throws Exception {
		var req = RestAssured.given().header("Content-Type", "application/json").header("Accept",
				"application/json, text/event-stream");
		if (sessionId != null) {
			req.header("Mcp-Session-Id", sessionId);
		}
		Response resp = req.body(mapper.writeValueAsString(body)).post("/mcp");
		assertTrue(resp.statusCode() == 200 || resp.statusCode() == 202,
				"Unexpected HTTP status from /mcp: " + resp.statusCode());
		return resp;
	}

	private JsonNode parseJsonOrSseData(String raw) throws Exception {
		String trimmed = raw.trim();
		if (trimmed.startsWith("{")) {
			return mapper.readTree(trimmed);
		}
		for (String line : trimmed.lines().toList()) {
			if (line.startsWith("data:")) {
				String json = line.substring("data:".length()).trim();
				if (json.startsWith("{")) {
					return mapper.readTree(json);
				}
			}
		}
		throw new AssertionError("Could not parse JSON or SSE data frame from response: " + raw);
	}
}
