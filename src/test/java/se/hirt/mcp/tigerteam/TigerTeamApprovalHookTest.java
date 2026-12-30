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
import java.io.InputStream;
import java.io.PrintStream;
import java.net.InetAddress;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.attribute.PosixFileAttributeView;
import java.nio.file.attribute.PosixFilePermissions;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.stream.Stream;

import com.sun.net.httpserver.HttpServer;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Assumptions;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import tools.jackson.databind.JsonNode;

import static org.junit.jupiter.api.Assertions.*;

/** What the hook prints for each answer and each failure. The server is a fake with a real key. */
class TigerTeamApprovalHookTest {
	private static final String KEY = "ab".repeat(32);
	private static final String CLAUDE = """
			{"session_id":"s","cwd":"/w","permission_mode":"default","hook_event_name":"PermissionRequest",
			"tool_name":"Bash","tool_input":{"command":"ls","description":"List files"}}""";
	private static final String AGY = """
			{"conversationId":"c","cwd":"/w","hookEventName":"PreToolUse","lastUserInput":"private",
			"toolCall":{"id":"t","name":"run_command","args":{"CommandLine":"ls","BypassSandbox":true,
			"toolSummary":"List files"}}}""";
	private static final String TEAM = "--channel=team", AGENT = "--agent=writer";

	@TempDir
	Path data;
	private final List<HttpServer> servers = new ArrayList<>();
	private final List<String> asked = new CopyOnWriteArrayList<>();
	private volatile String sessions = "[{\"channel\":\"team\",\"agentId\":\"writer\"}]";
	private volatile String decision = "{\"result\":\"ALLOW\",\"approvalId\":\"ap_1\",\"reason\":\"\"}";
	private volatile String signingKey = KEY;
	private volatile int status = 200;
	private String err;

	@AfterEach
	void stop() {
		servers.forEach(server -> server.stop(0));
		TigerTeamApprovalHook.grace = 25;
	}

	private String server(String node) throws Exception {
		HttpServer server = HttpServer.create(new InetSocketAddress(InetAddress.getByName("127.0.0.1"), 0), 0);
		servers.add(server);
		server.createContext("/", exchange -> {
			String path = exchange.getRequestURI().getPath();
			byte[] in = exchange.getRequestBody().readAllBytes();
			var headers = exchange.getRequestHeaders();
			String nonce = headers.getFirst(TigerTeamTlsAndAuth.HEADER_AUTH_NONCE);
			assertEquals(
					HarnessApprovalBridge.requestSignature(KEY, node, path,
							headers.getFirst(TigerTeamTlsAndAuth.HEADER_AUTH_TS), nonce, in),
					headers.getFirst(TigerTeamTlsAndAuth.HEADER_AUTH_SIG));
			if (path.equals(HarnessApprovalBridge.DECIDE))
				asked.add(new String(in, StandardCharsets.UTF_8));
			byte[] out = (path.equals(HarnessApprovalBridge.SESSION) ? "{\"sessions\":" + sessions + "}" : decision)
					.getBytes(StandardCharsets.UTF_8);
			exchange.getResponseHeaders().add(HarnessApprovalBridge.HEADER_RESPONSE_SIG,
					HarnessApprovalBridge.responseSignature(signingKey, node, nonce, out));
			exchange.sendResponseHeaders(status, out.length);
			exchange.getResponseBody().write(out);
			exchange.close();
		});
		server.start();
		String url = "http://127.0.0.1:" + server.getAddress().getPort();
		runFile(node, ProcessHandle.current(), 0, url, KEY);
		return url;
	}

	private void runFile(String node, ProcessHandle process, long shift, String url, String key) throws Exception {
		Path base = HarnessApprovalBridge.runFile(data, node);
		CodexDeliveryState.privateDirectory(base.getParent());
		Files.writeString(base.resolveSibling(node + ".key"), key);
		Files.writeString(base.resolveSibling(node + ".json"),
				"{\"v\":1,\"nodeId\":\"" + node + "\",\"pid\":" + process.pid() + ",\"startedAt\":"
						+ (HarnessApprovalBridge.startedAt(process) + shift) + ",\"url\":\"" + url + "\"}");
	}

	/** Checks the rules for every run: exit code 0 and one line with one JSON object. */
	private String run(String input, String ... args) {
		return run(new ByteArrayInputStream(input.getBytes(StandardCharsets.UTF_8)), args);
	}

	private String run(InputStream input, String ... args) {
		var out = new ByteArrayOutputStream();
		var errors = new ByteArrayOutputStream();
		String[] all = Stream.concat(Stream.of("--data-dir=" + data), Stream.of(args)).toArray(String[]::new);
		assertEquals(0, TigerTeamApprovalHook.run(all, input, new PrintStream(out), new PrintStream(errors)));
		err = errors.toString(StandardCharsets.UTF_8);
		String text = out.toString(StandardCharsets.UTF_8);
		assertTrue(text.endsWith("\n"));
		assertEquals(1, text.lines().count(), text);
		assertTrue(ApprovalAction.EXACT.readTree(text).isObject());
		return text.trim();
	}

	private String claude(String ... more) {
		return run(CLAUDE, Stream.concat(Stream.of("--approval-hook", "claude-code", TEAM, AGENT), Stream.of(more))
				.toArray(String[]::new));
	}

	private String agy(String ... more) {
		return run(AGY, Stream.concat(Stream.of("--approval-hook", "agy", TEAM, AGENT), Stream.of(more))
				.toArray(String[]::new));
	}

	private static String claudeDenies(String reason) {
		return "{\"hookSpecificOutput\":{\"hookEventName\":\"PermissionRequest\",\"decision\":{\"behavior\":\"deny\","
				+ "\"message\":\"TigerTeam: " + reason + "\"}}}";
	}

	private static String agyDenies(String reason) {
		return "{\"decision\":\"deny\",\"reason\":\"TigerTeam: " + reason + "\"}";
	}

	/** The message of a refusal. Anything else fails. */
	private static String denied(String output) {
		JsonNode json = ApprovalAction.EXACT.readTree(output),
				decision = json.path("hookSpecificOutput").path("decision");
		if (json.has("decision")) {
			assertEquals("deny", json.path("decision").asString());
			return json.path("reason").asString();
		}
		assertEquals("deny", decision.path("behavior").asString(""), output);
		return decision.path("message").asString();
	}

	@Test
	void eachResultHasItsFormInEachHarness() throws Exception {
		server("n1");
		assertEquals("{\"hookSpecificOutput\":{\"hookEventName\":\"PermissionRequest\",\"decision\":"
				+ "{\"behavior\":\"allow\"}}}", claude());
		// In agy, "allow" is no approval.
		assertEquals("{\"decision\":\"auto_approve\"}", agy());
		for (String result : List.of("DENY", "PENDING", "UNAVAILABLE")) {
			decision = "{\"result\":\"" + result + "\",\"approvalId\":\"\",\"reason\":\"because\"}";
			assertEquals(claudeDenies("because"), claude());
			assertEquals(agyDenies("because"), agy("--on-unavailable", "deny"));
			// Only a missing decision goes back to the harness.
			boolean local = result.equals("UNAVAILABLE");
			assertEquals(local ? "{}" : claudeDenies("because"), claude("--on-unavailable", "local"));
			// In agy, {} would run the call if its own rules do not ask.
			assertEquals(local ? agyDenies("because").replace("\"deny\"", "\"ask\"") : agyDenies("because"),
					agy("--on-unavailable", "ask"));
		}
		for (String odd : List.of("{}", "[]", "nonsense", "{\"result\":\"allow\"}", "{\"result\":\"ALLOWED\"}")) {
			decision = odd;
			denied(claude());
		}
	}

	@Test
	void theCompleteCallIsSentOnceAndNothingElse() throws Exception {
		server("n1");
		server("n2");
		sessions = "[]";
		denied(claude());
		assertEquals(List.of(), asked);
		stop();
		servers.clear();
		Files.delete(data.resolve("run/n2.json"));
		sessions = "[{\"channel\":\"team\",\"agentId\":\"writer\"}]";
		server("n1");
		claude("--wait", "7");
		assertEquals("{\"channel\":\"team\",\"agentId\":\"writer\",\"harness\":\"claude-code\",\"tool\":\"Bash\","
				+ "\"cwd\":\"/w\",\"input\":\"{\\\"command\\\":\\\"ls\\\"}\",\"reason\":\"List files\","
				+ "\"waitSeconds\":7}", asked.getFirst());
		run(AGY, "--approval-hook=agy", TEAM, "--agent-id", "writer", "--wait-seconds=0");
		assertEquals("{\"channel\":\"team\",\"agentId\":\"writer\",\"harness\":\"agy\",\"tool\":\"run_command\","
				+ "\"cwd\":\"/w\",\"input\":\"{\\\"BypassSandbox\\\":true,\\\"CommandLine\\\":\\\"ls\\\"}\","
				+ "\"reason\":\"List files\",\"waitSeconds\":0}", asked.getLast());
		assertEquals(2, asked.size());
		// Long numbers keep their digits, and a long note does not stop the call.
		run(CLAUDE.replace("\"command\":\"ls\"", "\"id\":12345678901234567890123,\"x\":0.1000000000000000000001")
				.replace("List files", "\u00e4".repeat(3000)), "--approval-hook", "claude-code", TEAM, AGENT);
		assertTrue(asked.getLast().contains("12345678901234567890123"), asked.getLast());
		assertTrue(asked.getLast().contains("0.1000000000000000000001"), asked.getLast());
		assertTrue(ApprovalAction.EXACT.readTree(asked.getLast()).get("reason").asString()
				.getBytes(StandardCharsets.UTF_8).length <= 1024);
	}

	@Test
	void agyKeepsItsOwnRulesForWhatNeedsNoPermission() throws Exception {
		server("n1");
		for (String call : List.of("{\"name\":\"run_command\",\"args\":{\"CommandLine\":\"ls\"}}",
				"{\"name\":\"run_command\",\"args\":{\"CommandLine\":\"ls\",\"BypassSandbox\":false}}",
				"{\"name\":\"view_file\",\"args\":{\"AbsolutePath\":\"/w/a\"}}",
				"{\"name\":\"grep_search\",\"args\":{\"Query\":\"a\"}}",
				"{\"name\":\"read_file\",\"args\":{\"Path\":\"/w/a\"}}", "{\"name\":\"update_steps\",\"args\":{}}",
				"{\"name\":\"manage_task\",\"args\":{\"Action\":\"list\"}}",
				"{\"name\":\"manage_task\",\"args\":{\"Action\":\"status\",\"TaskId\":\"1\"}}",
				"{\"name\":\"manage_subagents\",\"args\":{\"Action\":\"list\"}}",
				"{\"name\":\"mcp_tigerteam_pollEvents\",\"args\":{}}",
				"{\"name\":\"mcp_tigerteam_joinChannel\",\"args\":{\"reconnectToken\":\"" + "0a".repeat(24) + "\"}}",
				"{\"name\":\"call_mcp_tool\",\"args\":{\"ServerName\":\"tigerteam\",\"ToolName\":\"pollEvents\"}}",
				"{\"name\":\"mcp_tigerteam-mcp_pollEvents\",\"args\":{}}",
				"{\"name\":\"list_resources\",\"args\":{\"ServerName\":\"tigerteam-mcp\"}}",
				"{\"name\":\"read_resource\",\"args\":{\"ServerName\":\"tigerteam\",\"Uri\":\"tigerteam://x\"}}"))
			assertEquals("{}", run("{\"cwd\":\"/w\",\"toolCall\":" + call + "}", "--approval-hook", "agy", TEAM, AGENT),
					call);
		assertEquals(List.of(), asked);
		var others = List.of("{\"name\":\"write_file\",\"args\":{\"Path\":\"/w/a\"}}",
				"{\"name\":\"search_web\",\"args\":{\"query\":\"a\"}}",
				"{\"name\":\"manage_task\",\"args\":{\"Action\":\"kill\"}}",
				"{\"name\":\"manage_task\",\"args\":{\"Action\":\"send_input\"}}",
				"{\"name\":\"manage_subagents\",\"args\":{\"Action\":\"kill_all\"}}",
				"{\"name\":\"call_mcp_tool\",\"args\":{\"ServerName\":\"other\",\"ToolName\":\"pollEvents\"}}",
				"{\"name\":\"call_mcp_tool\",\"args\":{\"ServerName\":\"my-tigerteam\",\"ToolName\":\"pollEvents\"}}",
				"{\"name\":\"call_mcp_tool\",\"args\":{\"ServerName\":\"tigerteam\",\"ToolName\":\"runAnything\"}}",
				"{\"name\":\"read_resource\",\"args\":{\"ServerName\":\"tigerteam2\"}}",
				"{\"name\":\"mcp_nottigerteam_pollEvents\",\"args\":{}}",
				"{\"name\":\"mcp_tigerteam_x_pollEvents\",\"args\":{}}",
				"{\"name\":\"run_command\",\"args\":{\"BypassSandbox\":true,\"toolAction\":\"a\"}}",
				"{\"name\":\"tigerteam_format_disk\",\"args\":{}}");
		for (String call : others)
			assertTrue(run("{\"cwd\":\"/w\",\"toolCall\":" + call + "}", "--approval-hook", "agy", TEAM, AGENT)
					.contains("auto_approve"), call);
		assertEquals(others.size(), asked.size());
	}

	@Test
	void theListOfOwnToolsIsComplete() {
		assertEquals(
				Stream.of(TigerTeamTools.class.getDeclaredMethods())
						.filter(method -> method.isAnnotationPresent(io.quarkiverse.mcp.server.Tool.class))
						.map(java.lang.reflect.Method::getName).collect(java.util.stream.Collectors.toSet()),
				TigerTeamApprovalHook.OWN_TOOLS);
	}

	@Test
	void fieldsOfOtherToolsAreShownAndCount() throws Exception {
		server("n1");
		// Only the text that agy itself adds to a command is left out.
		for (String tool : List.of("mcp_deploy_run", "write_file", "call_mcp_tool"))
			for (String value : List.of("staging", "production"))
				run("{\"cwd\":\"/w\",\"toolCall\":{\"name\":\"" + tool + "\",\"args\":{\"toolAction\":\"" + value
						+ "\",\"toolSummary\":\"" + value + "\"}}}", "--approval-hook", "agy", TEAM, AGENT);
		run(CLAUDE.replace("Bash", "mcp__deploy__run"), "--approval-hook", "claude-code", TEAM, AGENT);
		assertEquals(7, asked.size());
		assertEquals(7, asked.stream().distinct().count());
		for (int i = 0; i < 6; i++) {
			var sent = ApprovalAction.EXACT.readTree(asked.get(i));
			String value = i % 2 == 0 ? "staging" : "production";
			assertEquals("{\"toolAction\":\"" + value + "\",\"toolSummary\":\"" + value + "\"}",
					sent.get("input").asString());
			assertEquals("", sent.get("reason").asString());
			assertNotEquals(
					ApprovalAction.of("agy", sent.get("tool").asString(), "/w", sent.get("input").asString())
							.fingerprint(),
					ApprovalAction.of("agy", sent.get("tool").asString(), "/w", "{}").fingerprint());
		}
		assertTrue(asked.getLast().contains("\\\"description\\\""), asked.getLast());
	}

	/** The same call of a TigerTeam tool in both forms that agy has. */
	private static List<String> ownCalls(String tool, String args) {
		return List.of("{\"cwd\":\"/w\",\"toolCall\":{\"name\":\"mcp_tigerteam_" + tool + "\",\"args\":" + args + "}}",
				"{\"cwd\":\"/w\",\"toolCall\":{\"name\":\"call_mcp_tool\",\"args\":{\"ServerName\":\"tigerteam\","
						+ "\"ToolName\":\"" + tool + "\",\"Arguments\":" + args + "}}}");
	}

	@Test
	void onlyTheTokenForJoiningIsNoCredential() {
		String token = "0a".repeat(24), field = "\"reconnectToken\":\"" + token + "\"",
				secret = "MY_TOKEN=abcdefghijkl";
		String[] team = {"--approval-hook", "agy", TEAM, AGENT, "--on-unavailable", "local"};
		for (String call : ownCalls("joinChannel", "{\"channel\":\"team\"," + field + "}")) {
			assertEquals("{}", run(call, team));
			assertTrue(denied(run(call, "--approval-hook", "agy", TEAM, AGENT, "--never-route", token))
					.contains("not sent"));
			assertTrue(denied(run(call.replace("\"toolCall\"", "\"sensitive\":true,\"toolCall\""), team))
					.contains("sensitive"));
		}
		// There is no server here, so a refusal cannot have asked one.
		var refused = new ArrayList<String>();
		refused.addAll(ownCalls("postMessage", "{\"body\":\"" + secret + "\"}"));
		refused.addAll(ownCalls("postMessage", "{\"body\":\"reconnectToken: " + token + "\"}"));
		refused.addAll(ownCalls("postMessage", "{\"body\":\"x\"," + field + "}"));
		refused.addAll(ownCalls("writeDocument", "{\"content\":\"-----BEGIN PRIVATE" + " KEY-----\"}"));
		refused.addAll(ownCalls("joinChannel", "{\"displayName\":\"" + secret + "\"," + field + "}"));
		refused.addAll(ownCalls("joinChannel", "{\"reconnectToken\":\"" + secret + "\"}"));
		refused.addAll(ownCalls("joinChannel", "{\"nested\":{" + field + "}}"));
		for (String call : refused)
			assertTrue(denied(run(call, team)).contains("not sent for approval"), call);
		for (String call : ownCalls("postMessage", "{\"body\":\"Tests pass\"}"))
			assertEquals("{}", run(call, team));
	}

	@Test
	void whatIsRefusedHereNeedsNoServer() throws Exception {
		String read = "{\"cwd\":\"/w\",\"toolCall\":{\"name\":\"read_file\",\"args\":{\"Path\":\"/w/private\"}}}";
		String marked = read.replace("{\"name\"", "{\"sensitive\":true,\"name\"");
		String own = "{\"cwd\":\"/w\",\"toolCall\":{\"name\":\"mcp_tigerteam_postMessage\",\"args\":{\"body\":\"private\"}}}";
		String[] team = {"--approval-hook", "agy", TEAM, AGENT, "--on-unavailable", "local", "--never-route",
				"private"};
		String[] auto = {"--approval-hook", "agy", "--on-unavailable", "local", "--never-route", "private"};
		String secret = AGY.replace("\"ls\"", "\"MY_TOKEN=abcdefghijkl\"");
		for (boolean running : new boolean[] {false, true}) {
			if (running)
				server("n1");
			for (String call : List.of(read, marked, own, secret, secret.replace("true", "false")))
				assertTrue(denied(run(call, team)).contains("not sent for approval"), call);
			assertTrue(denied(run(marked, "--approval-hook", "agy", TEAM, AGENT)).contains("sensitive"));
			for (String call : List.of(read, marked, secret))
				if (running)
					denied(run(call, auto));
				else
					assertEquals("{}", run(call, auto), "not in a team");
		}
		// An unknown state is no reason to ask at the prompt either.
		servers.getFirst().stop(0);
		denied(run(secret, auto));
		assertEquals(List.of(), asked);
	}

	@Test
	void claudeCodeGetsARefusalForWhatAPermissionCannotAnswer() throws Exception {
		server("n1");
		for (String tool : List.of("mcp__tigerteam__pollEvents", "mcp__tigerteam__postMessage", "AskUserQuestion",
				"ExitPlanMode"))
			denied(run(CLAUDE.replace("Bash", tool), "--approval-hook", "claude-code", TEAM, AGENT));
		assertEquals(List.of(), asked);
		// Claude Code asks its hook only instead of a prompt, so reading is sent like everything else.
		for (String tool : List.of("Read", "mcp__nottigerteam__pollEvents", "mcp__tigerteam__runAnything"))
			run(CLAUDE.replace("Bash", tool), "--approval-hook", "claude-code", TEAM, AGENT);
		assertEquals(3, asked.size());
		// The other event has another form of refusal.
		assertEquals("{\"hookSpecificOutput\":{\"hookEventName\":\"PreToolUse\",\"permissionDecision\":\"deny\","
				+ "\"permissionDecisionReason\":\"TigerTeam: The hook has to be set up for PermissionRequest\"}}",
				run(CLAUDE.replace("PermissionRequest", "PreToolUse"), "--approval-hook", "claude-code", TEAM, AGENT));
	}

	private String command(String command) {
		var payload = (tools.jackson.databind.node.ObjectNode) ApprovalAction.EXACT.readTree(CLAUDE);
		payload.putObject("tool_input").put("command", command);
		return run(payload.toString(), "--approval-hook", "claude-code", TEAM, AGENT, "--on-unavailable", "local",
				"--never-route", "forbidden-\\d+");
	}

	@Test
	void aCredentialStaysHere() throws Exception {
		server("n1");
		String x = "x1Y2".repeat(10);
		for (String secret : List.of("echo '-----BEGIN RSA PRIVATE" + " KEY-----'", "aws AKIA" + "ABCDEFGHIJKLMNOP",
				"git clone https://me:" + "hunter22@example.com/r", "curl -H 'Authorization: Bearer " + x + "'",
				"export MY_TOKEN=" + x, "export MY_TOKEN=\"" + x + "\"", "DB_PASSWORD='" + x + "' run",
				"tool --password " + x, "tool --api-key=" + x, "echo gh" + "p_" + x, "echo sk-" + x,
				"echo xox" + "b-1234567890-abc", "echo AIza" + x.substring(5), "echo eyJ" + x + ".eyJ" + x + ".sig",
				"reconnectToken: " + "0a".repeat(24), "forbidden-1")) {
			String message = denied(command(secret));
			assertTrue(message.contains("not sent for approval"), secret);
			assertFalse(message.contains(x), message);
			assertFalse(err.contains(x), err);
		}
		assertEquals(List.of(), asked);
		// The note and other fields count too.
		assertTrue(denied(
				run(CLAUDE.replace("List files", "MY_TOKEN=" + x), "--approval-hook", "claude-code", TEAM, AGENT))
				.contains("not sent"));
		assertTrue(denied(run(CLAUDE.replace("\"tool_name\"", "\"sensitive\":true,\"tool_name\""), "--approval-hook",
				"claude-code", TEAM, AGENT)).contains("sensitive"));
		assertEquals(List.of(), asked);
		var harmless = List.of("export MY_TOKEN=\"$OTHER_TOKEN\"", "MY_TOKEN=$(cat /run/token-file) run",
				"tool --password-file /etc/pw", "git clone https://example.com/a:b", "String token = readToken();",
				"unset TIGERTEAM_AUTH_TOKEN", "tool --token --verbose-output", "curl -H \"Authorization: Bearer $T\"");
		for (String command : harmless)
			assertTrue(command(command).contains("allow"), command);
		assertEquals(harmless.size(), asked.size());
	}

	@Test
	void withoutASessionATeamGetsNoPermissionAndOthersAreLeftAlone() throws Exception {
		String[] auto = {"--approval-hook", "claude-code"};
		assertEquals("{}", run(CLAUDE, auto));
		assertTrue(denied(claude()).contains("Join the channel first"));
		assertEquals("{}", claude("--on-unavailable", "local"));
		assertTrue(denied(run(CLAUDE, "--approval-hook", "claude-code", "--mode", "team")).contains("Join"));
		denied(run(CLAUDE, "--approval-hook", "claude-code", AGENT));
		server("n1");
		sessions = "[]";
		assertEquals("{}", run(CLAUDE, auto));
		assertTrue(denied(claude()).contains("writer in #team"));
		// A solo session is not bothered with the rules for secrets.
		assertEquals("{}", run(CLAUDE.replace("ls", "MY_TOKEN=abcdefghijkl"), auto));
		sessions = "[{\"channel\":\"team\",\"agentId\":\"writer\"}]";
		assertTrue(run(CLAUDE, auto).contains("allow"));
		sessions = "[{\"channel\":\"team\",\"agentId\":\"writer\"},{\"channel\":\"other\",\"agentId\":\"writer\"}]";
		assertTrue(denied(run(CLAUDE, auto)).contains("Several"));
		assertEquals(1, asked.size());
	}

	@Test
	void theCallGoesToExactlyOneServer() throws Exception {
		String first = server("n1");
		server("n2");
		assertTrue(denied(claude()).contains("Several"));
		assertEquals(List.of(), asked);
		assertTrue(claude("--endpoint", first).contains("allow"));
		assertTrue(claude("--endpoint=" + first + "/mcp").contains("allow"));
		assertEquals(2, asked.size());
		denied(claude("--endpoint", "http://127.0.0.1:1"));
		// One that does not answer could hold the same session.
		servers.getLast().stop(0);
		assertTrue(denied(claude()).contains("does not answer"));
		assertTrue(denied(run(CLAUDE, "--approval-hook", "claude-code")).contains("does not answer"));
		assertTrue(claude("--endpoint", first).contains("allow"));
		runFile("n2", ProcessHandle.current(), 0, "http://127.0.0.1:1", "short");
		assertTrue(denied(claude()).contains("its key"));
		assertTrue(claude("--endpoint", first).contains("allow"));
		runFile("n2", ProcessHandle.current(), -60_000, "http://127.0.0.1:1", "short");
		assertTrue(claude().contains("allow"), "its process has ended");
		assertEquals(5, asked.size());
	}

	@Test
	void onlyTheOwnerOfTheKeyIsBelieved() throws Exception {
		String url = server("n1");
		signingKey = "cd".repeat(32);
		assertTrue(denied(claude()).contains("not signed"));
		assertTrue(denied(run(CLAUDE, "--approval-hook", "claude-code")).contains("not signed"));
		signingKey = KEY;
		status = 500;
		assertTrue(denied(claude()).contains("HTTP 500"));
		status = 200;
		runFile("n1", ProcessHandle.current(), 0, url, "short");
		assertTrue(denied(claude()).contains("its key"));
		runFile("n1", ProcessHandle.current(), 0, url.replace("127.0.0.1", "127.0.0.2"), KEY);
		assertTrue(denied(claude()).contains("its key"));
		Files.writeString(data.resolve("run/n1.json"), "{");
		assertTrue(denied(claude()).contains("Cannot read"));
		runFile("n1", ProcessHandle.current(), 0, url, KEY);
		Files.delete(data.resolve("run/n1.key"));
		assertTrue(denied(run(CLAUDE, "--approval-hook", "claude-code")).contains("Cannot read"));
		assertEquals(List.of(), asked);
	}

	@Test
	void filesOfAnEndedProcessDoNotCount() throws Exception {
		String url = server("n1");
		// Another process has the number now.
		runFile("n1", ProcessHandle.current(), -60_000, url, KEY);
		Assumptions.assumeTrue(HarnessApprovalBridge.startedAt(ProcessHandle.current()) != 0);
		assertTrue(denied(claude()).contains("Join"));
		assertEquals("{}", run(CLAUDE, "--approval-hook", "claude-code"));
		Files.writeString(data.resolve("run/n1.json"), "{\"v\":1,\"nodeId\":\"n1\",\"pid\":" + Integer.MAX_VALUE
				+ ",\"startedAt\":1,\"url\":\"" + url + "\"}");
		assertEquals("{}", run(CLAUDE, "--approval-hook", "claude-code"));
		assertEquals(List.of(), asked);
	}

	@Test
	void aDirectoryThatOthersCanChangeIsNotUsed() throws Exception {
		server("n1");
		Path run = data.resolve("run");
		Assumptions.assumeTrue(Files.getFileAttributeView(run, PosixFileAttributeView.class) != null);
		Files.setPosixFilePermissions(run, PosixFilePermissions.fromString("rwxrwxrwx"));
		assertTrue(denied(claude()).contains("Other users"));
		denied(run(CLAUDE, "--approval-hook", "claude-code"));
	}

	@Test
	void aMistakeIsARefusalInTheRightForm() throws Exception {
		server("n1");
		for (String[] args : new String[][] {{"--approval-hook"}, {"--approval-hook", "codex"},
				{"--approval-hook", "claude-code", "--wait", "x"}, {"--approval-hook", "claude-code", "--wait", "9999"},
				{"--approval-hook", "claude-code", "--unknown", "x"},
				{"--approval-hook", "claude-code", "--never-route=("},
				{"--approval-hook", "claude-code", "--endpoint", "http://example.com:80"},
				{"--approval-hook", "claude-code", "--channel"}, {"--approval-hook", "claude-code", TEAM, TEAM},
				{"--approval-hook", "claude-code", "--on-unavailable", "allow"}}) {
			assertTrue(run(CLAUDE, args).contains("\"behavior\":\"deny\""), String.join(" ", args));
			assertTrue(run(AGY, args).startsWith("{\"decision\":\"deny\""), String.join(" ", args));
		}
		for (String input : List.of("", "nonsense", AGY))
			for (String[] args : new String[][] {{"--approval-hook=agy", "--wait=x"},
					{"--approval-hook", "agy", "--wait", "x"}})
				assertTrue(run(input, args).startsWith("{\"decision\":\"deny\""), input);
		for (String input : List.of("", "nonsense", "[]", "{}", CLAUDE + CLAUDE,
				CLAUDE.replace("\"cwd\"", "\"tool_name\":\"Read\",\"cwd\""), CLAUDE.replace("Bash", ""),
				CLAUDE.replace("PermissionRequest", "Stop"), CLAUDE.replace("\"cwd\":\"/w\",", ""))) {
			denied(run(input, "--approval-hook", "claude-code", TEAM, AGENT));
			assertTrue(run(input, "--approval-hook", "agy", TEAM, AGENT).startsWith("{\"decision\":\"deny\""), input);
		}
		assertTrue(denied(run(CLAUDE.replace("\"ls\"", "\"" + "x".repeat(70_000) + "\""), "--approval-hook",
				"claude-code", TEAM, AGENT, "--on-unavailable", "local")).contains("larger"));
		assertTrue(denied(run("x".repeat(9 * 1024 * 1024), "--approval-hook", "claude-code", TEAM, AGENT))
				.contains("too large"));
		assertEquals(List.of(), asked);
	}

	@Test
	void aHangingHarnessStillGetsItsAnswer() {
		TigerTeamApprovalHook.grace = 1;
		InputStream never = new InputStream() {
			@Override
			public int read() {
				try {
					Thread.sleep(60_000);
				} catch (InterruptedException ignored) {
				}
				return -1;
			}
		};
		assertEquals(agyDenies("The approval hook took too long"),
				run(never, "--approval-hook", "agy", TEAM, AGENT, "--wait", "0"));
	}

	@Test
	void helpIsForPeople() {
		var out = new ByteArrayOutputStream();
		assertEquals(0, TigerTeamApprovalHook.run(new String[] {"--approval-hook", "--help"},
				InputStream.nullInputStream(), new PrintStream(out), new PrintStream(out)));
		assertEquals(TigerTeamApprovalHook.HELP, out.toString(StandardCharsets.UTF_8));
	}
}
