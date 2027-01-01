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
import org.junit.jupiter.api.condition.EnabledIfSystemProperty;
import org.junit.jupiter.api.io.TempDir;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.ObjectMapper;

import java.io.ByteArrayOutputStream;
import java.io.File;
import java.io.InputStream;
import java.io.OutputStream;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.List;
import java.util.UUID;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * End-to-end sanity test for the compiled GraalVM native executable.
 * <p>
 * Spawns the native binary with <b>zero CLI flags</b> over piped STDIO (verifying
 * {@link TigerTeamMain}'s zero-config STDIO auto-detection, SQLite JDBC native feature, and Jackson
 * 3 reflection metadata), exercises tools ({@code joinChannel}, {@code listAgents},
 * {@code writeDocument}, {@code readDocument}, {@code postMessage}, {@code pollEvents}), MCP
 * resources &amp; prompts ({@code resources/read}, {@code prompts/list}, {@code prompts/get}), and
 * the co-hosted loopback HTTP Operator Console ({@code /}, {@code /api/channels}) and Streamable
 * HTTP MCP endpoint ({@code /mcp}).
 * <p>
 * Skipped unless {@code -Dnative.image.path=...} is set:
 *
 * <pre>
 *   mvn -B test-compile failsafe:integration-test failsafe:verify -Dnative.image.path=target/tigerteam-mcp-server-0.8.0-runner
 * </pre>
 */
class NativeImageSanityIT {

	/**
	 * An {@code agentGuid} field holding a version 8 UUID, in tool output as it sits inside a
	 * JSON-RPC response line (quotes escaped) or on its own.
	 */
	private static final Pattern SESSION_GUID_FIELD = Pattern.compile(
			"agentGuid\\\\?\"\\s*:\\s*\\\\?\"([0-9a-f]{8}-[0-9a-f]{4}-8[0-9a-f]{3}-[89ab][0-9a-f]{3}-[0-9a-f]{12})\\\\?\"");

	private final ObjectMapper mapper = new ObjectMapper();

	@Test
	@EnabledIfSystemProperty(named = "native.image.path", matches = ".+")
	void helpAndVersionLeaveTheDataDirectoryAlone(
		@TempDir
		Path dir) throws Exception {
		Path data = dir.resolve("data");
		for (String flag : List.of("--version", "-V", "--help", "-h")) {
			var builder = new ProcessBuilder(
					Path.of(System.getProperty("native.image.path")).toAbsolutePath().toString(), flag);
			builder.environment().put("TIGERTEAM_DATA_DIR", data.toString());
			Process p = builder.start();
			try {
				assertTrue(p.waitFor(10, java.util.concurrent.TimeUnit.SECONDS), flag + " did not end");
				String text = new String(p.getInputStream().readAllBytes(), StandardCharsets.UTF_8);
				assertEquals(0, p.exitValue(), text);
				assertTrue(flag.toLowerCase().contains("v")
						? text.matches("tigerteam-mcp-server \\d+\\.\\d+\\.\\d+\\S*\\R")
						: text.startsWith("Usage: tigerteam-mcp-server"), text);
				assertFalse(Files.exists(data), flag);
			} finally {
				p.destroyForcibly();
			}
		}
	}

	/**
	 * On macOS this also tests the entitlements: without {@code allow-jit}, a signed binary cannot
	 * create the callback of the prompt. Shows nothing. The answer depends on the computer.
	 */
	@Test
	@EnabledIfSystemProperty(named = "native.image.path", matches = ".+")
	void theCodeOfTheOsPromptWorks(
		@TempDir
		Path dir) throws Exception {
		Path data = dir.resolve("data"), output = dir.resolve("output");
		var builder = new ProcessBuilder(Path.of(System.getProperty("native.image.path")).toAbsolutePath().toString(),
				TigerTeamMain.CHECK_OS_PROMPT).redirectErrorStream(true).redirectOutput(output.toFile());
		builder.environment().put("TIGERTEAM_DATA_DIR", data.toString());
		Process p = builder.start();
		try {
			assertTrue(p.waitFor(60, java.util.concurrent.TimeUnit.SECONDS), "did not end");
			String text = Files.readString(output);
			assertEquals(0, p.exitValue(), text);
			// On macOS, null means that the callback never came.
			assertTrue(text.contains("=") && !text.contains("reply=null"), text);
			assertFalse(Files.exists(data));
		} finally {
			p.destroyForcibly();
		}
	}

	@Test
	@EnabledIfSystemProperty(named = "native.image.path", matches = ".+")
	void nativeBinaryZeroConfigStdioSqliteResourcesPromptsAndHttpWorkEndToEnd(
		@TempDir
		Path tempDataDir) throws Exception {
		String binaryPath = System.getProperty("native.image.path");
		Path binary = Path.of(binaryPath);
		assertTrue(Files.exists(binary), "Native binary not found at: " + binaryPath);

		ProcessBuilder pb = new ProcessBuilder(binary.toAbsolutePath().toString());
		pb.environment().put("TIGERTEAM_DATA_DIR", tempDataDir.toAbsolutePath().toString());
		pb.environment().put("TIGERTEAM_PORT", "0");
		pb.environment().put("TIGERTEAM_MDNS_ENABLED", "false");
		// Step 11 signs with the key in the data directory. A configured token would replace that key.
		pb.environment().remove("TIGERTEAM_AUTH_TOKEN");
		pb.redirectErrorStream(false);
		Process process = pb.start();

		try {
			OutputStream stdin = process.getOutputStream();
			InputStream stdout = process.getInputStream();

			// 0. server/discover probing stateless 2026-07-28 must reject 2026-07-28 so harnesses fall back to stateful MCP
			sendLine(stdin,
					"{\"jsonrpc\":\"2.0\",\"id\":100,\"method\":\"server/discover\",\"params\":{\"_meta\":{"
							+ "\"io.modelcontextprotocol/protocolVersion\":\"2026-07-28\","
							+ "\"io.modelcontextprotocol/clientCapabilities\":{}}}}");
			String discoverResp = readResponse(stdout, 100, 10_000);
			assertNotNull(discoverResp, "No response from native binary for server/discover");
			JsonNode discoverJson = mapper.readTree(discoverResp);
			assertEquals(-32022, discoverJson.path("error").path("code").asInt(),
					"Expected -32022 for stateless 2026-07-28 in native server/discover: " + discoverResp);
			String supportedVersions = discoverJson.path("error").path("data").path("supported").toString();
			assertTrue(supportedVersions.contains("2025-11-25") && !supportedVersions.contains("2026-07-28"),
					"Expected stateless 2026-07-28 to be excluded from supported list in native server/discover: "
							+ discoverResp);

			// 1. MCP initialize handshake (stateful 2025-11-25) + notifications/roots/list_changed
			sendLine(stdin,
					"{\"jsonrpc\":\"2.0\",\"id\":1,\"method\":\"initialize\",\"params\":{"
							+ "\"protocolVersion\":\"2025-11-25\",\"capabilities\":{\"roots\":{\"listChanged\":true}},"
							+ "\"clientInfo\":{\"name\":\"native-sanity\",\"version\":\"1.0\"}}}");
			String initResp = readResponse(stdout, 1, 10_000);
			assertNotNull(initResp, "No response from native binary for initialize");
			assertTrue(initResp.contains("\"tigerteam-mcp-server\""), "Expected serverInfo in: " + initResp);

			sendLine(stdin, "{\"jsonrpc\":\"2.0\",\"method\":\"notifications/initialized\"}");
			sendLine(stdin, "{\"jsonrpc\":\"2.0\",\"method\":\"notifications/roots/list_changed\",\"params\":{}}");

			// 2. tools/list
			sendLine(stdin, "{\"jsonrpc\":\"2.0\",\"id\":2,\"method\":\"tools/list\",\"params\":{}}");
			String toolsResp = readResponse(stdout, 2, 10_000);
			assertNotNull(toolsResp, "No response for tools/list");
			assertTrue(
					toolsResp.contains("\"joinChannel\"") && toolsResp.contains("\"listAgents\"")
							&& toolsResp.contains("\"writeDocument\"") && toolsResp.contains("\"postMessage\""),
					"Expected core tools in: " + toolsResp);
			assertTrue(toolsResp.contains("\"acquireLock\"") && toolsResp.contains("\"renewLock\"")
					&& toolsResp.contains("\"releaseLock\"") && toolsResp.contains("\"forceReleaseLock\"")
					&& toolsResp.contains("\"listLocks\""), "Expected advisory lock tools in: " + toolsResp);

			// 3. joinChannel + SQLite WAL + model/effort/harness + auto OS/arch
			sendLine(stdin,
					"{\"jsonrpc\":\"2.0\",\"id\":3,\"method\":\"tools/call\",\"params\":{"
							+ "\"name\":\"joinChannel\",\"arguments\":{"
							+ "\"channel\":\"native-smoke\",\"agentId\":\"gemini\",\"harness\":\"agy\","
							+ "\"model\":\"Gemini Carbon\",\"effort\":\"high\"}}}");
			String joinResp = readResponse(stdout, 3, 10_000);
			assertNotNull(joinResp, "No response for joinChannel");
			assertTrue(joinResp.contains("workerLoopHint"));
			assertTrue(joinResp.contains("COORDINATOR") && joinResp.contains("PLAN.md"),
					"Expected COORDINATOR + PLAN.md in joinChannel response: " + joinResp);
			// The session GUID needs SHA-256 and the new record component at run time.
			Matcher guidInJoin = SESSION_GUID_FIELD.matcher(joinResp);
			assertTrue(guidInJoin.find(), "Expected a version 8 agentGuid in joinChannel response: " + joinResp);
			String sessionGuid = guidInJoin.group(1);

			// 4. listAgents verifies Jackson 3 reflection + platform/runtime/version serialization
			sendLine(stdin, "{\"jsonrpc\":\"2.0\",\"id\":4,\"method\":\"tools/call\",\"params\":{"
					+ "\"name\":\"listAgents\",\"arguments\":{\"channel\":\"native-smoke\"}}}");
			String listResp = readResponse(stdout, 4, 10_000);
			assertNotNull(listResp, "No response for listAgents");
			assertTrue(
					listResp.contains("Gemini Carbon") && listResp.contains("agy") && listResp.contains("2025-11-25")
							&& listResp.contains("protocolVersion") && listResp.contains("waitingForEvents")
							&& listResp.contains("lastToolCallAt"),
					"Expected runtime and protocol metadata in listAgents response: " + listResp);
			Matcher guidInList = SESSION_GUID_FIELD.matcher(listResp);
			assertTrue(guidInList.find() && sessionGuid.equals(guidInList.group(1)),
					"Expected agentGuid " + sessionGuid + " in listAgents response: " + listResp);

			// 5. writeDocument + readDocument + mirrored Markdown on disk
			sendLine(stdin,
					"{\"jsonrpc\":\"2.0\",\"id\":5,\"method\":\"tools/call\",\"params\":{"
							+ "\"name\":\"writeDocument\",\"arguments\":{"
							+ "\"channel\":\"native-smoke\",\"docName\":\"PLAN.md\","
							+ "\"content\":\"# Native Plan v2\\nVerified end-to-end.\\n\","
							+ "\"expectedVersion\":1,\"changeSummary\":\"native sanity update\"}}}");
			String writeResp = readResponse(stdout, 5, 10_000);
			assertNotNull(writeResp, "No response for writeDocument");
			assertFalse(mapper.readTree(writeResp).path("result").path("isError").asBoolean(false),
					"writeDocument returned error: " + writeResp);
			Path mirroredPlan = tempDataDir.resolve("channels/native-smoke/docs/PLAN.md");
			assertTrue(Files.isRegularFile(mirroredPlan), "Mirrored PLAN.md should exist on disk");
			assertTrue(Files.readString(mirroredPlan, StandardCharsets.UTF_8).contains("Native Plan v2"));

			sendLine(stdin, "{\"jsonrpc\":\"2.0\",\"id\":6,\"method\":\"tools/call\",\"params\":{"
					+ "\"name\":\"readDocument\",\"arguments\":{\"channel\":\"native-smoke\",\"docName\":\"PLAN.md\"}}}");
			String readResp = readResponse(stdout, 6, 10_000);
			assertNotNull(readResp, "No response for readDocument");
			assertTrue(readResp.contains("Native Plan v2"), "Expected updated PLAN.md content in: " + readResp);

			// 6. postMessage + pollEvents
			sendLine(stdin,
					"{\"jsonrpc\":\"2.0\",\"id\":7,\"method\":\"tools/call\",\"params\":{"
							+ "\"name\":\"postMessage\",\"arguments\":{"
							+ "\"channel\":\"native-smoke\",\"body\":\"Native smoke wave ready @all\"}}}");
			String postResp = readResponse(stdout, 7, 10_000);
			assertNotNull(postResp, "No response for postMessage");
			JsonNode rootPosted = toolJson(postResp, "postMessage");
			long rootMessageSeq = rootPosted.path("seq").asLong();
			assertTrue(rootMessageSeq > 0L, "Expected positive seq on posted root message: " + rootPosted);

			sendLine(stdin, "{\"jsonrpc\":\"2.0\",\"id\":8,\"method\":\"tools/call\",\"params\":{"
					+ "\"name\":\"pollEvents\",\"arguments\":{\"channel\":\"native-smoke\",\"afterSeq\":0}}}");
			String pollResp = readResponse(stdout, 8, 10_000);
			assertNotNull(pollResp, "No response for pollEvents");
			assertTrue(pollResp.contains("MESSAGE_POSTED") && pollResp.contains("Native smoke wave ready"),
					"Expected MESSAGE_POSTED in pollEvents response: " + pollResp);

			sendLine(stdin,
					"{\"jsonrpc\":\"2.0\",\"id\":30,\"method\":\"tools/call\",\"params\":{"
							+ "\"name\":\"readDocument\",\"arguments\":{\"channel\":\"native-smoke\","
							+ "\"docName\":\"PLAN.md\",\"startLine\":2,\"endLine\":2}}}");
			JsonNode slice = toolJson(readResponse(stdout, 30, 10_000), "readDocument");
			assertEquals("Verified end-to-end.", slice.get("content").asString());
			assertEquals(2, slice.get("totalLines").asInt());
			assertEquals(1, slice.get("returnedLines").asInt());
			assertTrue(slice.get("truncated").asBoolean());
			for (int id : new int[] {31, 32}) {
				String tool = id == 31 ? "pollEvents" : "waitForEvents";
				sendLine(stdin,
						"{\"jsonrpc\":\"2.0\",\"id\":" + id + ",\"method\":\"tools/call\",\"params\":{" + "\"name\":\""
								+ tool + "\",\"arguments\":{\"channel\":\"native-smoke\","
								+ "\"afterSeq\":0,\"eventTypes\":\"MESSAGE_POSTED\",\"includeMessageBodies\":false,"
								+ "\"maxBodyPreviewChars\":4}}}");
				JsonNode result = toolJson(readResponse(stdout, id, 10_000), tool);
				JsonNode message = result.get("events").get(0);
				assertTrue(message.get("channelSeq").asLong() > 0);
				assertTrue(result.get("lastChannelSeq").asLong() >= message.get("channelSeq").asLong());
				assertTrue(message.get("details").get("bodyOmitted").asBoolean());
				assertFalse(message.get("details").has("body"));
				assertEquals("Nat\u2026", message.get("details").get("bodyPreview").asString());
			}

			// 6a. 1-level message threads & ThreadSummary/ThreadView native reflection
			sendLine(stdin,
					"{\"jsonrpc\":\"2.0\",\"id\":33,\"method\":\"tools/call\",\"params\":{"
							+ "\"name\":\"postMessage\",\"arguments\":{\"channel\":\"native-smoke\","
							+ "\"kind\":\"SUGGESTION\",\"replyToSeq\":" + rootMessageSeq
							+ ",\"body\":\"Native thread suggestion\"}}}");
			JsonNode replyPosted = toolJson(readResponse(stdout, 33, 10_000), "postMessage");
			assertEquals(rootMessageSeq, replyPosted.path("details").path("threadSeq").asLong());
			assertEquals("SUGGESTION", replyPosted.path("details").path("kind").asString(""));

			sendLine(stdin,
					"{\"jsonrpc\":\"2.0\",\"id\":34,\"method\":\"tools/call\",\"params\":{"
							+ "\"name\":\"pollEvents\",\"arguments\":{\"channel\":\"native-smoke\","
							+ "\"afterSeq\":0,\"threadSeq\":" + rootMessageSeq + "}}}");
			JsonNode threadPoll = toolJson(readResponse(stdout, 34, 10_000), "pollEvents");
			assertEquals(2, threadPoll.path("count").asInt(), "Expected root + 1 reply in thread poll: " + threadPoll);

			// 6b. Advisory locks: lock records through native reflection, the lock table, typed lock events
			sendLine(stdin,
					"{\"jsonrpc\":\"2.0\",\"id\":20,\"method\":\"tools/call\",\"params\":{"
							+ "\"name\":\"acquireLock\",\"arguments\":{\"channel\":\"native-smoke\","
							+ "\"lockKey\":\"Build:Native\",\"ttlSeconds\":120,\"purpose\":\"native sanity\"}}}");
			JsonNode acquired = toolJson(readResponse(stdout, 20, 10_000), "acquireLock");
			assertTrue(acquired.path("acquired").asBoolean(false) && acquired.path("held").asBoolean(false),
					"Expected the lock to be taken: " + acquired);
			assertEquals("build:native", acquired.path("lock").path("lockKey").asString(""));
			assertEquals("gemini", acquired.path("lock").path("ownerAgentId").asString(""));
			assertEquals(120L, acquired.path("lock").path("ttlSeconds").asLong());

			sendLine(stdin, "{\"jsonrpc\":\"2.0\",\"id\":21,\"method\":\"tools/call\",\"params\":{"
					+ "\"name\":\"listLocks\",\"arguments\":{\"channel\":\"native-smoke\"}}}");
			JsonNode listed = toolJson(readResponse(stdout, 21, 10_000), "listLocks");
			assertTrue(listed.path("locksAvailable").asBoolean(false), "Expected locksAvailable: " + listed);
			assertEquals(1, listed.path("locks").size(), "Expected one held lock: " + listed);

			sendLine(stdin,
					"{\"jsonrpc\":\"2.0\",\"id\":22,\"method\":\"tools/call\",\"params\":{"
							+ "\"name\":\"releaseLock\",\"arguments\":{\"channel\":\"native-smoke\","
							+ "\"lockKey\":\"build:native\"}}}");
			JsonNode released = toolJson(readResponse(stdout, 22, 10_000), "releaseLock");
			assertTrue(released.path("released").asBoolean(false), "Expected the lock to be released: " + released);

			// 6c. Approvals: records, table and tools
			assertTrue(
					List.of("requestApproval", "resolveApproval", "getApproval", "listApprovals", "waitForApproval")
							.stream().allMatch(name -> toolsResp.contains("\"" + name + "\"")),
					"Expected approval tools in: " + toolsResp);
			sendLine(stdin,
					"{\"jsonrpc\":\"2.0\",\"id\":24,\"method\":\"tools/call\",\"params\":{"
							+ "\"name\":\"requestApproval\",\"arguments\":{\"channel\":\"native-smoke\","
							+ "\"question\":\"May I publish?\"}}}");
			JsonNode asked = toolJson(readResponse(stdout, 24, 10_000), "requestApproval");
			String approvalId = asked.path("approvalId").asString("");
			assertTrue(approvalId.matches("ap_[a-z2-7]{26}"), "Expected an approval ID: " + asked);
			sendLine(stdin,
					"{\"jsonrpc\":\"2.0\",\"id\":25,\"method\":\"tools/call\",\"params\":{"
							+ "\"name\":\"resolveApproval\",\"arguments\":{\"channel\":\"native-smoke\","
							+ "\"approvalId\":\"" + approvalId + "\",\"decision\":\"CANCEL\"}}}");
			assertEquals("CANCELLED",
					toolJson(readResponse(stdout, 25, 10_000), "resolveApproval").path("state").asString(""));
			sendLine(stdin,
					"{\"jsonrpc\":\"2.0\",\"id\":26,\"method\":\"tools/call\",\"params\":{"
							+ "\"name\":\"waitForApproval\",\"arguments\":{\"channel\":\"native-smoke\","
							+ "\"approvalId\":\"" + approvalId + "\",\"timeoutSeconds\":5}}}");
			assertEquals("CANCELLED",
					toolJson(readResponse(stdout, 26, 10_000), "waitForApproval").path("state").asString(""));
			sendLine(stdin, "{\"jsonrpc\":\"2.0\",\"id\":27,\"method\":\"tools/call\",\"params\":{"
					+ "\"name\":\"listApprovals\",\"arguments\":{\"channel\":\"native-smoke\"}}}");
			JsonNode approvals = toolJson(readResponse(stdout, 27, 10_000), "listApprovals");
			assertTrue(approvals.path("approvalsAvailable").asBoolean(false), "Expected approvals: " + approvals);
			assertEquals(1, approvals.path("approvals").size(), "Expected one approval: " + approvals);

			sendLine(stdin,
					"{\"jsonrpc\":\"2.0\",\"id\":23,\"method\":\"tools/call\",\"params\":{"
							+ "\"name\":\"pollEvents\",\"arguments\":{\"channel\":\"native-smoke\",\"afterSeq\":0,"
							+ "\"eventTypes\":\"LOCK_ACQUIRED,LOCK_RELEASED\"}}}");
			String lockPollResp = readResponse(stdout, 23, 10_000);
			assertNotNull(lockPollResp, "No response for pollEvents with lock event types");
			assertTrue(
					lockPollResp.contains("LOCK_ACQUIRED") && lockPollResp.contains("LOCK_RELEASED")
							&& !lockPollResp.contains("Native smoke wave ready"),
					"Expected only the two lock events, under their own types: " + lockPollResp);

			// 7. MCP resources (state, events, PLAN.md, and %2F-encoded nested status/gemini.md)
			sendLine(stdin, "{\"jsonrpc\":\"2.0\",\"id\":9,\"method\":\"resources/read\",\"params\":{"
					+ "\"uri\":\"tigerteam://channels/native-smoke/state\"}}");
			String stateRes = readResponse(stdout, 9, 10_000);
			assertNotNull(stateRes, "No response for state resource");
			assertTrue(stateRes.contains("native-smoke") && stateRes.contains("gemini"),
					"Expected channel state in resource response: " + stateRes);

			sendLine(stdin, "{\"jsonrpc\":\"2.0\",\"id\":10,\"method\":\"resources/read\",\"params\":{"
					+ "\"uri\":\"tigerteam://channels/native-smoke/events\"}}");
			String eventsRes = readResponse(stdout, 10, 10_000);
			assertNotNull(eventsRes, "No response for events resource");
			assertTrue(eventsRes.contains("DOCUMENT_UPDATED") && eventsRes.contains("MESSAGE_POSTED"),
					"Expected events in resource response: " + eventsRes);

			sendLine(stdin, "{\"jsonrpc\":\"2.0\",\"id\":11,\"method\":\"resources/read\",\"params\":{"
					+ "\"uri\":\"tigerteam://channels/native-smoke/docs/status%2Fgemini.md\"}}");
			String nestedDocRes = readResponse(stdout, 11, 10_000);
			assertNotNull(nestedDocRes, "No response for nested status doc resource");
			assertTrue(nestedDocRes.contains("gemini") && !nestedDocRes.contains("\"error\""),
					"Expected nested status doc in resource response: " + nestedDocRes);

			// 8. MCP prompts (prompts/list + prompts/get)
			sendLine(stdin, "{\"jsonrpc\":\"2.0\",\"id\":12,\"method\":\"prompts/list\",\"params\":{}}");
			String promptsList = readResponse(stdout, 12, 10_000);
			assertNotNull(promptsList, "No response for prompts/list");
			assertTrue(promptsList.contains("join-tigerteam-channel") && promptsList.contains("take-over-coordinator"),
					"Expected prompts in prompts/list: " + promptsList);

			sendLine(stdin, "{\"jsonrpc\":\"2.0\",\"id\":13,\"method\":\"prompts/get\",\"params\":{"
					+ "\"name\":\"join-tigerteam-channel\","
					+ "\"arguments\":{\"channel\":\"native-smoke\",\"agentId\":\"codex\",\"role\":\"COLLABORATOR\"}}}");
			String joinPrompt = readResponse(stdout, 13, 10_000);
			assertNotNull(joinPrompt, "No response for prompts/get join-tigerteam-channel");
			assertTrue(joinPrompt.contains("native-smoke") && joinPrompt.contains("codex"),
					"Expected rendered prompt in: " + joinPrompt);

			sendLine(stdin,
					"{\"jsonrpc\":\"2.0\",\"id\":14,\"method\":\"prompts/get\",\"params\":{"
							+ "\"name\":\"take-over-coordinator\","
							+ "\"arguments\":{\"channel\":\"native-smoke\",\"agentId\":\"claude\"}}}");
			String coordPrompt = readResponse(stdout, 14, 10_000);
			assertNotNull(coordPrompt, "No response for prompts/get take-over-coordinator");
			assertTrue(coordPrompt.contains("setCoordinator") && coordPrompt.contains("claude"),
					"Expected rendered coordinator prompt in: " + coordPrompt);

			// 9. Co-hosted loopback HTTP Operator Console (/) + /api/channels + Streamable HTTP (/mcp)
			String loopbackBaseUrl = awaitHubLoopbackUrl(tempDataDir.resolve("hub.json"), 5_000);
			Path watchData = tempDataDir.resolve("unused-watch-data");
			var watchBuilder = new ProcessBuilder(binary.toAbsolutePath().toString(), "--watch", "--once", "--endpoint",
					loopbackBaseUrl + "/mcp", "--channel", "native-smoke", "--after", "0", "--max-wait", "8");
			watchBuilder.environment().put("TIGERTEAM_DATA_DIR", watchData.toString());
			Process watcher = watchBuilder.start();
			try {
				assertTrue(watcher.waitFor(12, java.util.concurrent.TimeUnit.SECONDS), "Native --watch stalled");
				assertEquals(0, watcher.exitValue(),
						new String(watcher.getErrorStream().readAllBytes(), StandardCharsets.UTF_8));
				String line = new String(watcher.getInputStream().readAllBytes(), StandardCharsets.UTF_8);
				assertEquals(1L, line.lines().count());
				assertEquals("native-smoke",
						new tools.jackson.databind.ObjectMapper().readTree(line).path("channel").asString());
				assertFalse(Files.exists(watchData));
			} finally {
				if (watcher.isAlive())
					watcher.destroyForcibly();
			}
			HttpClient http = HttpClient.newBuilder().version(HttpClient.Version.HTTP_1_1)
					.connectTimeout(Duration.ofSeconds(3)).build();

			// The command from joinChannel, as an agent runs it, ends when somebody writes to the agent.
			String watchCommand = toolJson(joinResp, "joinChannel").path("watchCommand").asString("");
			assertTrue(watchCommand.contains(loopbackBaseUrl + "/mcp"), watchCommand);
			HttpResponse<String> told = http.send(HttpRequest
					.newBuilder(URI.create(loopbackBaseUrl + "/api/channels/native-smoke/messages"))
					.header("Content-Type", "application/json").timeout(Duration.ofSeconds(5))
					.POST(HttpRequest.BodyPublishers.ofString("{\"body\":\"@gemini go\",\"kind\":\"CHAT\"}")).build(),
					HttpResponse.BodyHandlers.ofString());
			assertEquals(200, told.statusCode(), told.body());
			JsonNode toldDetails = mapper.readTree(told.body()).path("details");
			assertEquals("loopback", toldDetails.path("operatorAuthMethod").asString(""), told.body());
			assertFalse(toldDetails.path("operatorVerified").asBoolean(true), told.body());
			if (File.separatorChar == '/') {
				Process agentWatch = new ProcessBuilder("sh", "-c", watchCommand).start();
				try {
					assertTrue(agentWatch.waitFor(12, java.util.concurrent.TimeUnit.SECONDS), "watchCommand stalled");
					assertEquals(0, agentWatch.exitValue(),
							new String(agentWatch.getErrorStream().readAllBytes(), StandardCharsets.UTF_8));
					assertEquals(mapper.readTree(told.body()).path("seq").asString(),
							mapper.readTree(agentWatch.getInputStream().readAllBytes()).path("events").path(0)
									.path("seq").asString());
				} finally {
					agentWatch.destroyForcibly();
				}
			}

			// R-4 #4: the page is served on localhost only; the loopback address is sent there.
			int consolePort = URI.create(loopbackBaseUrl).getPort();
			HttpResponse<String> redirectResp = http.send(HttpRequest.newBuilder(URI.create(loopbackBaseUrl + "/"))
					.timeout(Duration.ofSeconds(5)).GET().build(), HttpResponse.BodyHandlers.ofString());
			assertEquals(307, redirectResp.statusCode(), "Operator Console on the loopback address must redirect");
			assertEquals("http://localhost:" + consolePort + "/",
					redirectResp.headers().firstValue("Location").orElse(""));
			HttpResponse<String> consoleResp = http
					.send(HttpRequest.newBuilder(URI.create("http://localhost:" + consolePort + "/"))
							.timeout(Duration.ofSeconds(5)).GET().build(), HttpResponse.BodyHandlers.ofString());
			assertEquals(200, consoleResp.statusCode(), "Operator Console / must return 200 in native mode");
			assertTrue(
					consoleResp.body().contains("TigerTeam MCP")
							&& consoleResp.body().contains(OperatorWebConsole.WORKSPACE_ROOT_HTML_MARKER),
					"Expected Operator Console HTML");

			HttpResponse<String> channelsResp = http
					.send(HttpRequest.newBuilder(URI.create(loopbackBaseUrl + "/api/channels"))
							.timeout(Duration.ofSeconds(5)).GET().build(), HttpResponse.BodyHandlers.ofString());
			assertEquals(200, channelsResp.statusCode(), "GET /api/channels must return 200 in native mode");
			assertTrue(channelsResp.body().contains("native-smoke"),
					"Expected native-smoke channel in /api/channels: " + channelsResp.body());

			HttpResponse<String> threadsResp = http
					.send(HttpRequest.newBuilder(URI.create(loopbackBaseUrl + "/api/channels/native-smoke/threads"))
							.timeout(Duration.ofSeconds(5)).GET().build(), HttpResponse.BodyHandlers.ofString());
			assertEquals(200, threadsResp.statusCode(), "GET /threads must return 200 in native mode");
			JsonNode threadsJson = mapper.readTree(threadsResp.body());
			// The newest first: the cancelled approval, then the message.
			assertEquals(2, threadsJson.path("count").asInt(), "Expected 2 thread summaries: " + threadsResp.body());
			assertEquals(asked.path("requestSeq").asLong(),
					threadsJson.path("threads").path(0).path("threadSeq").asLong());
			assertEquals(rootMessageSeq, threadsJson.path("threads").path(1).path("threadSeq").asLong());

			HttpResponse<String> threadViewResp = http.send(HttpRequest
					.newBuilder(URI.create(loopbackBaseUrl + "/api/channels/native-smoke/threads/" + rootMessageSeq))
					.timeout(Duration.ofSeconds(5)).GET().build(), HttpResponse.BodyHandlers.ofString());
			assertEquals(200, threadViewResp.statusCode(), "GET /threads/:seq must return 200 in native mode");
			JsonNode threadViewJson = mapper.readTree(threadViewResp.body());
			assertEquals(1, threadViewJson.path("replyCount").asInt(),
					"Expected 1 thread reply in ThreadView: " + threadViewResp.body());
			assertTrue(threadViewJson.path("notifyOnOperatorReply").toString().contains("gemini"),
					"Expected gemini in notifyOnOperatorReply: " + threadViewResp.body());

			HttpResponse<String> eventsPageResp = http.send(
					HttpRequest.newBuilder(URI.create(loopbackBaseUrl + "/api/channels/native-smoke/events?afterSeq=0"))
							.timeout(Duration.ofSeconds(5)).GET().build(),
					HttpResponse.BodyHandlers.ofString());
			assertEquals(200, eventsPageResp.statusCode(), "GET /events?afterSeq=0 must return 200 in native mode");
			assertTrue(mapper.readTree(eventsPageResp.body()).path("count").asInt() >= 2,
					"Expected events from /api/channels/native-smoke/events: " + eventsPageResp.body());

			HttpResponse<String> docRevsResp = http.send(HttpRequest
					.newBuilder(URI.create(loopbackBaseUrl + "/api/channels/native-smoke/docs/revisions?name=PLAN.md"))
					.timeout(Duration.ofSeconds(5)).GET().build(), HttpResponse.BodyHandlers.ofString());
			assertEquals(200, docRevsResp.statusCode(), "GET /docs/revisions must return 200 in native mode");
			assertTrue(mapper.readTree(docRevsResp.body()).path("revisions").size() >= 2,
					"Expected >=2 PLAN.md revisions in native mode: " + docRevsResp.body());

			HttpResponse<byte[]> iconResp = http
					.send(HttpRequest.newBuilder(URI.create(loopbackBaseUrl + "/icon-64.png"))
							.timeout(Duration.ofSeconds(5)).GET().build(), HttpResponse.BodyHandlers.ofByteArray());
			assertEquals(200, iconResp.statusCode(), "GET /icon-64.png must return 200 in native mode");
			assertTrue(iconResp.body().length > 64 && (iconResp.body()[0] & 0xFF) == 0x89 && iconResp.body()[1] == 'P',
					"Expected bundled PNG bytes from /icon-64.png in native mode");

			// 10. The approval hook as a process of its own, with the call of a harness on stdin
			Process hook = new ProcessBuilder(binary.toAbsolutePath().toString(), "--approval-hook", "agy", "--channel",
					"native-smoke", "--agent", "gemini", "--data-dir", tempDataDir.toString(), "--wait", "0").start();
			try (var in = hook.getOutputStream()) {
				in.write(("{\"cwd\":\"/w\",\"hookEventName\":\"PreToolUse\",\"toolCall\":{\"name\":\"run_command\","
						+ "\"args\":{\"CommandLine\":\"ls\",\"BypassSandbox\":true}}}")
						.getBytes(StandardCharsets.UTF_8));
			}
			String verdict = new String(hook.getInputStream().readAllBytes(), StandardCharsets.UTF_8);
			assertEquals(0, hook.waitFor());
			assertEquals("deny", mapper.readTree(verdict).path("decision").asString(""), verdict);
			assertTrue(verdict.contains("is pending"), verdict);

			HttpResponse<String> mcpHttpInit = http.send(HttpRequest.newBuilder(URI.create(loopbackBaseUrl + "/mcp"))
					.timeout(Duration.ofSeconds(5)).header("Content-Type", "application/json")
					.header("Accept", "application/json, text/event-stream")
					.POST(HttpRequest.BodyPublishers
							.ofString("{\"jsonrpc\":\"2.0\",\"id\":1,\"method\":\"initialize\",\"params\":{"
									+ "\"protocolVersion\":\"2025-06-18\",\"capabilities\":{},"
									+ "\"clientInfo\":{\"name\":\"native-http-sanity\",\"version\":\"1.0\"}}}"))
					.build(), HttpResponse.BodyHandlers.ofString());
			assertEquals(200, mcpHttpInit.statusCode(), "Streamable HTTP POST /mcp must return 200 in native mode");
			assertTrue(mcpHttpInit.body().contains("tigerteam-mcp-server"),
					"Expected serverInfo from native HTTP /mcp: " + mcpHttpInit.body());

			// 11. A machine with 0.7.0 keeps the cluster from enrolling a Creator key, and the answer names it.
			String heartbeat = "{\"nodeId\":\"old-machine\",\"mode\":\"SPOKE\",\"epoch\":0,\"baseUrl\":\"\","
					+ "\"serverVersion\":\"0.7.0\",\"protocolVersion\":2}";
			String ts = Long.toString(System.currentTimeMillis() / 1000), nonce = UUID.randomUUID().toString();
			HttpResponse<String> heard = http.send(
					HttpRequest.newBuilder(URI.create(loopbackBaseUrl + "/api/cluster/heartbeat"))
							.timeout(Duration.ofSeconds(5)).header("Content-Type", "application/json")
							.header(TigerTeamTlsAndAuth.HEADER_AUTH_TS, ts)
							.header(TigerTeamTlsAndAuth.HEADER_AUTH_NONCE, nonce)
							.header(TigerTeamTlsAndAuth.HEADER_AUTH_SIG, TigerTeamTlsAndAuth.computeRequestSignature(
									TigerTeamTlsAndAuth.loadOrCreateLocalClusterKey(tempDataDir),
									TigerTeamTlsAndAuth.LOOPBACK_CHANNEL_BINDING, "POST", "/api/cluster/heartbeat", ts,
									nonce, TigerTeamTlsAndAuth.sha256Hex(heartbeat.getBytes(StandardCharsets.UTF_8))))
							.POST(HttpRequest.BodyPublishers.ofString(heartbeat)).build(),
					HttpResponse.BodyHandlers.ofString());
			assertEquals(200, heard.statusCode(), heard.body());
			// The body is not a signed request, so this can never get as far as the prompt of the OS.
			String console = "http://localhost:" + consolePort;
			HttpResponse<String> refused = http.send(
					HttpRequest.newBuilder(URI.create(console + "/api/operator/enroll")).timeout(Duration.ofSeconds(5))
							.header("Content-Type", "application/json").header("X-TigerTeam-Operator", "1")
							.header("Origin", console).header("Sec-Fetch-Site", "same-origin")
							.POST(HttpRequest.BodyPublishers.ofString("{}")).build(),
					HttpResponse.BodyHandlers.ofString());
			assertEquals(409, refused.statusCode(), refused.body());
			JsonNode refusal = mapper.readTree(refused.body());
			assertEquals("older_machines", refusal.path("code").asString(""), refused.body());
			assertEquals(1, refusal.path("blockers").size(), refused.body());
			JsonNode blocker = refusal.path("blockers").path(0);
			assertEquals("old-machine", blocker.path("nodeId").asString(""), refused.body());
			assertEquals("0.7.0", blocker.path("serverVersion").asString(""), refused.body());
			assertTrue(blocker.path("online").asBoolean(false), refused.body());
			assertEquals(OperatorEnrollment.ONLINE_REMEDIATION, blocker.path("remediation").asString(""),
					refused.body());
		} finally {
			try {
				process.getOutputStream().close();
			} catch (Exception ignored) {
			}
			process.descendants().forEach(ProcessHandle::destroyForcibly);
			process.destroyForcibly();
			process.waitFor();
		}
	}

	/**
	 * The JSON a tool returned as its text content. Fails if the call returned an error or nothing.
	 */
	private JsonNode toolJson(String response, String tool) {
		assertNotNull(response, "No response for " + tool);
		JsonNode result = mapper.readTree(response).path("result");
		assertFalse(result.path("isError").asBoolean(false), tool + " returned error: " + response);
		return mapper.readTree(result.path("content").path(0).path("text").asString(""));
	}

	private static void sendLine(OutputStream stdin, String json) throws Exception {
		stdin.write((json + "\n").getBytes(StandardCharsets.UTF_8));
		stdin.flush();
	}

	private String awaitHubLoopbackUrl(Path hubJsonFile, long timeoutMs) throws Exception {
		long deadline = System.currentTimeMillis() + timeoutMs;
		while (System.currentTimeMillis() < deadline) {
			if (Files.isRegularFile(hubJsonFile)) {
				String raw = Files.readString(hubJsonFile, StandardCharsets.UTF_8).trim();
				if (!raw.isEmpty()) {
					JsonNode node = mapper.readTree(raw);
					String url = node.path("url").asString("");
					if (!url.isBlank()) {
						return url;
					}
				}
			}
			Thread.sleep(50);
		}
		throw new AssertionError("hub.json did not record url within " + timeoutMs + "ms at " + hubJsonFile);
	}

	private static String readResponse(InputStream stdout, int expectedId, long timeoutMs) throws Exception {
		long deadline = System.currentTimeMillis() + timeoutMs;
		String idToken = "\"id\":" + expectedId;
		String idTokenSpaced = "\"id\": " + expectedId;
		ByteArrayOutputStream lineBytes = new ByteArrayOutputStream(512);
		while (System.currentTimeMillis() < deadline) {
			if (stdout.available() > 0) {
				int b = stdout.read();
				if (b == -1) {
					break;
				}
				if (b == '\n') {
					String line = lineBytes.toString(StandardCharsets.UTF_8).trim();
					lineBytes.reset();
					if (!line.isEmpty() && (line.contains(idToken) || line.contains(idTokenSpaced))) {
						return line;
					}
				} else {
					lineBytes.write(b);
				}
			} else {
				Thread.sleep(25);
			}
		}
		String remaining = lineBytes.toString(StandardCharsets.UTF_8).trim();
		return (!remaining.isEmpty() && (remaining.contains(idToken) || remaining.contains(idTokenSpaced))) ? remaining
				: null;
	}
}
