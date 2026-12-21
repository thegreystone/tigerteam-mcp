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
import io.quarkiverse.mcp.server.TextContent;
import io.quarkiverse.mcp.server.ToolCallException;
import io.quarkiverse.mcp.server.ToolResponse;
import io.quarkus.test.junit.QuarkusTest;
import io.restassured.RestAssured;
import io.restassured.response.Response;
import jakarta.inject.Inject;
import org.junit.jupiter.api.Test;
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
