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

import java.io.IOException;
import java.io.InputStream;
import java.io.PrintStream;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.nio.file.DirectoryStream;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.atomic.AtomicReference;
import java.util.regex.Pattern;
import java.util.regex.PatternSyntaxException;
import java.util.stream.Stream;

import tools.jackson.core.JacksonException;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.node.ObjectNode;

/**
 * The command that a harness runs before a tool call. It asks the server that holds the session of
 * its agent, waits for the decision and prints it in the form of that harness. It always exits with
 * 0 and exactly one JSON answer: agy lets the call through if a hook fails in any other way.
 */
final class TigerTeamApprovalHook {
	static final String HELP = """
			Usage: --approval-hook (claude-code | agy) [--channel NAME --agent ID] [--mode team|auto]
			       [--wait SECONDS] [--on-unavailable deny|local] [--never-route REGEX]...
			       [--data-dir DIR] [--endpoint http://127.0.0.1:PORT]
			Reads the hook input of the harness on stdin and prints its answer on stdout.
			--wait            Seconds to wait for a decision, 120 by default, at most 3600. Set the timeout of
			                  the hook in the harness 30 seconds higher.
			--on-unavailable  What happens if no decision is possible: deny (default), or local for the
			                  harness's own prompt. ask means the same as local.
			--never-route     Never send a call that matches. It is denied here. Can be repeated.
			--mode            team is the default with --channel or --agent: without a session there is no
			                  permission. auto leaves the harness alone if no agent on this machine is in a
			                  channel.
			--agent-id and --wait-seconds are other names for --agent and --wait.
			""";
	static final String CLAUDE = "claude-code", AGY = "agy";
	private static final int MAX_INPUT = 8 * 1024 * 1024;
	/** Seconds beyond the wait after which the hook answers in any case. */
	static int grace = 25;

	/** Common forms of credentials. A help against accidents, not a guarantee. */
	static final List<Pattern> CREDENTIALS = List.of(Pattern.compile("-----BEGIN [A-Z ]*PRIVATE KEY"),
			Pattern.compile("\\b(AKIA|ASIA)[0-9A-Z]{16}\\b"),
			Pattern.compile("\\b(gh[pousr]_[A-Za-z0-9]{30,}|github_pat_[A-Za-z0-9_]{20,}|glpat-[A-Za-z0-9_-]{20,})"),
			Pattern.compile("\\bsk-[A-Za-z0-9_-]{20,}"), Pattern.compile("\\bxox[abeoprs]-[A-Za-z0-9-]{10,}"),
			Pattern.compile("\\bAIza[0-9A-Za-z_-]{35}"),
			Pattern.compile("\\beyJ[A-Za-z0-9_-]{8,}\\.eyJ[A-Za-z0-9_-]{8,}\\."),
			Pattern.compile("(?i)\\bauthorization:\\s*(bearer|basic|token)\\s+[A-Za-z0-9._~+/=-]{8,}"),
			Pattern.compile("://[^/\\s:@\"']+:[^/\\s@$\"'{<]{3,}@"),
			// NAME=value as in a shell or an .env file, and options. A variable or command as value is fine.
			Pattern.compile("\\b[A-Z0-9_]*(PASSWORD|PASSWD|SECRET|TOKEN|API_?KEY)=[\"']?[^\\s\"'$`(<{]{8,}"),
			Pattern.compile("(?i)--(password|token|secret|api-?key)[= ][\"']?[^\\s\"'$`(<{-][^\\s\"'$`(<{]{7,}"),
			Pattern.compile("(?i)reconnect_?token\\W{1,6}[0-9a-f]{32,}"));
	/**
	 * These change nothing, and agy asks its hooks before every call. The second line has names of
	 * older versions. search_web is not here, because it sends its query to a service.
	 */
	private static final Set<String> AGY_READS = Set.of("read_file", "update_steps", //
			"view_file", "view_file_outline", "view_code_item", "view_content_chunk", "list_dir", "grep_search",
			"find_by_name", "codebase_search", "command_status");
	/** The names of the server in the configuration of a harness. */
	private static final Set<String> SERVERS = Set.of("tigerteam", "tigerteam-mcp");
	/** Other servers can have similar names, so only these tools count as TigerTeam's own. */
	static final Set<String> OWN_TOOLS = Set.of("acquireLock", "claimTask", "createChannel", "createTask",
			"deleteDocument", "forceReleaseLock", "getApproval", "getChannelState", "getClusterStatus", "getTask",
			"getVersion", "joinChannel", "leaveChannel", "listAgents", "listApprovals", "listChannels",
			"listDocumentRevisions", "listDocuments", "listLocks", "listTasks", "pollEvents", "postMessage",
			"readDocument", "releaseLock", "removeOfflineAgent", "renewLock", "reorderTasks", "reportTask",
			"requestApproval", "resetAgentSession", "resolveApproval", "setCoordinator", "setDocumentPermissions",
			"transferTask", "updateStatus", "updateTask", "waitForApproval", "waitForEvents", "writeDocument");

	/** {@code NOT_APPLICABLE} leaves the call to the harness. */
	record Answer(String result, String reason) {
	}

	private record Options(String harness, String channel, String agent, boolean team, int waitSeconds, boolean local,
			List<Pattern> never, Path dataDir, String endpoint) {
		static Options parse(String[] args) {
			Map<String, String> names = Map.of("--agent-id", "--agent", "--wait-seconds", "--wait");
			Set<String> known = Set.of("--approval-hook", "--channel", "--agent", "--mode", "--wait",
					"--on-unavailable", "--data-dir", "--endpoint");
			Map<String, String> opts = new TreeMap<>();
			List<Pattern> never = new ArrayList<>();
			for (int i = 0; i < args.length; i++) {
				int equals = args[i].indexOf('=');
				boolean inline = args[i].startsWith("--") && equals > 0;
				String name = inline ? args[i].substring(0, equals) : args[i];
				name = names.getOrDefault(name, name);
				if (!known.contains(name) && !name.equals("--never-route"))
					throw new IllegalArgumentException("Unknown option " + name);
				String value = inline ? args[i].substring(equals + 1) : i + 1 < args.length ? args[++i] : "";
				if (value.isBlank() || (!inline && value.startsWith("--")))
					throw new IllegalArgumentException(name + " needs a value");
				if (name.equals("--never-route"))
					try {
						never.add(Pattern.compile(value));
					} catch (PatternSyntaxException e) {
						throw new IllegalArgumentException("--never-route is not a valid regular expression");
					}
				else if (opts.put(name, value.trim()) != null)
					throw new IllegalArgumentException(name + " is given twice");
			}
			String harness = one(opts, "--approval-hook", "", CLAUDE, AGY);
			String channel = opts.getOrDefault("--channel", "").toLowerCase(Locale.ROOT);
			String agent = opts.getOrDefault("--agent", "");
			String mode = one(opts, "--mode", channel.isEmpty() && agent.isEmpty() ? "auto" : "team", "team", "auto");
			String unavailable = one(opts, "--on-unavailable", "deny", "deny", "local", "ask");
			String wait = opts.getOrDefault("--wait", "120"), endpoint = opts.getOrDefault("--endpoint", "");
			if (!wait.matches("[0-9]{1,4}") || Integer.parseInt(wait) > HarnessApprovalBridge.MAX_WAIT_SECONDS)
				throw new IllegalArgumentException("--wait needs 0 to " + HarnessApprovalBridge.MAX_WAIT_SECONDS);
			if (endpoint.endsWith("/mcp"))
				endpoint = endpoint.substring(0, endpoint.length() - 4);
			if (!endpoint.isEmpty() && !loopback(endpoint))
				throw new IllegalArgumentException("--endpoint needs http://127.0.0.1:PORT");
			String dir = opts.getOrDefault("--data-dir",
					System.getProperty("tigerteam.data-dir", System.getenv("TIGERTEAM_DATA_DIR")));
			return new Options(harness, channel, agent, mode.equals("team"), Integer.parseInt(wait),
					!unavailable.equals("deny"), never, TigerTeamStore.resolveDataDirPath(dir), endpoint);
		}

		private static String one(Map<String, String> opts, String name, String fallback, String ... allowed) {
			String value = opts.getOrDefault(name, fallback);
			if (!List.of(allowed).contains(value))
				throw new IllegalArgumentException(name + " needs one of " + String.join(", ", allowed));
			return value;
		}
	}

	/** One tool call as the harness describes it. The note is its own text about the call. */
	private record Call(String tool, JsonNode input, String cwd, String note) {
	}

	private record Server(String nodeId, String url, String key) {
	}

	private record Owner(Server server, String channel, String agent) {
	}

	private final HttpClient http = HttpClient.newBuilder().proxy(HttpClient.Builder.NO_PROXY)
			.version(HttpClient.Version.HTTP_1_1).connectTimeout(Duration.ofSeconds(2))
			.followRedirects(HttpClient.Redirect.NEVER).build();
	private final Options opts;

	private TigerTeamApprovalHook(Options opts) {
		this.opts = opts;
	}

	private static boolean loopback(String url) {
		return url.matches("http://127\\.0\\.0\\.1:[0-9]{1,5}");
	}

	private static Answer unavailable(String reason) {
		return new Answer("UNAVAILABLE", reason);
	}

	/** Always returns 0, after exactly one answer on {@code out}. */
	static int run(String[] args, InputStream in, PrintStream out, PrintStream err) {
		if (List.of(args).contains("--help")) {
			out.print(HELP);
			out.flush();
			return 0;
		}
		Options parsed = null;
		String usage = null;
		try {
			parsed = Options.parse(args);
		} catch (RuntimeException e) {
			usage = "The approval hook is not set up correctly: " + e.getMessage();
		}
		Options opts = parsed;
		String wrong = usage;
		// Known before the answer, so that a late one still has the right form.
		var harness = new AtomicReference<>(opts != null ? opts.harness()
				: List.of(args).contains(AGY) || List.of(args).contains("--approval-hook=" + AGY) ? AGY : CLAUDE);
		var event = new AtomicReference<>("PermissionRequest");
		var answer = new AtomicReference<>(unavailable("The approval hook took too long"));
		Thread worker = Thread.ofPlatform().daemon().name("approval-hook").start(() -> {
			try {
				byte[] input = in.readNBytes(MAX_INPUT + 1);
				if (input.length > MAX_INPUT) {
					answer.set(new Answer("DENY", "The call is too large to be sent for approval"));
					return;
				}
				JsonNode payload = ApprovalAction.EXACT.readTree(input);
				if (opts == null && payload.has("toolCall"))
					harness.set(AGY);
				if (payload.path("hook_event_name").isString())
					event.set(payload.path("hook_event_name").asString());
				answer.set(opts == null ? unavailable(wrong) : new TigerTeamApprovalHook(opts).answer(payload));
			} catch (IOException | JacksonException e) {
				answer.set(unavailable(wrong != null ? wrong : "The harness sent no valid hook input"));
			} catch (Throwable e) {
				answer.set(unavailable("The approval hook failed: " + e.getMessage()));
			}
		});
		try {
			worker.join(Duration.ofSeconds((opts == null ? 0 : opts.waitSeconds()) + (long) grace));
		} catch (InterruptedException e) {
			Thread.currentThread().interrupt();
		}
		Answer last = answer.get();
		if (last.result().equals("UNAVAILABLE"))
			err.println("tigerteam approval hook: " + last.reason());
		boolean local = last.result().equals("UNAVAILABLE") && opts != null && opts.local();
		byte[] json = format(harness.get(), event.get(), last, local).getBytes(StandardCharsets.UTF_8);
		out.write(json, 0, json.length);
		out.write('\n');
		out.flush();
		return 0;
	}

	/** Never more than this one call: no changed input and no lasting permission. */
	private static String format(String harness, String event, Answer answer, boolean local) {
		// In agy this means the normal rules, which can run a call without a prompt. Claude Code shows its prompt.
		if (answer.result().equals("NOT_APPLICABLE") || (local && !harness.equals(AGY)))
			return "{}";
		boolean allow = answer.result().equals("ALLOW");
		String reason = "TigerTeam: " + answer.reason();
		ObjectNode out = ApprovalAction.EXACT.createObjectNode();
		if (harness.equals(AGY)) {
			// "allow" would only mean that the hook has no objection, and agy would still prompt.
			out.put("decision", allow ? "auto_approve" : local ? "ask" : "deny");
			if (!allow)
				out.put("reason", reason);
			return out.toString();
		}
		ObjectNode specific = out.putObject("hookSpecificOutput").put("hookEventName", event);
		if (event.equals("PreToolUse"))
			// Set up for the wrong event. This is how that one says no.
			specific.put("permissionDecision", "deny").put("permissionDecisionReason", reason);
		else {
			ObjectNode decision = specific.putObject("decision").put("behavior", allow ? "allow" : "deny");
			if (!allow)
				decision.put("message", reason);
		}
		return out.toString();
	}

	// ── The call ───────────────────────────────────────────────────────────

	private Answer answer(JsonNode payload) throws Exception {
		boolean agy = opts.harness().equals(AGY);
		String event = payload.path(agy ? "hookEventName" : "hook_event_name").asString("");
		String expected = agy ? "PreToolUse" : "PermissionRequest";
		if (!event.equals(expected) && !(agy && event.isEmpty()))
			return unavailable("The hook has to be set up for " + expected);
		JsonNode named = agy ? payload.path("toolCall") : payload;
		String tool = named.path(agy ? "name" : "tool_name").asString("");
		JsonNode input = named.path(agy ? "args" : "tool_input");
		if (tool.isBlank() || !input.isObject())
			return unavailable("The harness did not say which call it wants to make");
		Call call = new Call(tool, input, payload.path("cwd").asString(""),
				!agy ? input.path("description").asString("")
						: tool.equals("run_command") ? input.path("toolSummary").asString("") : "");

		// In a team, what is refused here is refused in any case. A harness without a session is left alone.
		Answer refused = refusal(payload, named, call);
		if (refused != null && opts.team())
			return refused;
		if (refused == null && agy && needsNoPermission(call))
			return new Answer("NOT_APPLICABLE", "");
		var owner = owner();
		if (owner.answer() != null && owner.answer().result().equals("NOT_APPLICABLE"))
			return owner.answer();
		if (refused != null)
			return refused;
		return owner.answer() != null ? owner.answer() : decide(owner.owner(), call);
	}

	/** Calls that stay with the rules of agy itself. */
	private static boolean needsNoPermission(Call call) {
		String action = call.input().path("Action").asString("");
		return AGY_READS.contains(call.tool()) || own(call) || switch (call.tool()) {
		case "run_command" -> !call.input().path("BypassSandbox").asBoolean(false);
		case "manage_task" -> action.equals("list") || action.equals("status");
		case "manage_subagents" -> action.equals("list");
		default -> false;
		};
	}

	/** An agent that needs a permission to read its permission could not continue. */
	private static boolean own(Call call) {
		String server = call.input().path("ServerName").asString("");
		return switch (call.tool()) {
		case "call_mcp_tool" ->
			SERVERS.contains(server) && OWN_TOOLS.contains(call.input().path("ToolName").asString(""));
		case "list_resources", "read_resource" -> SERVERS.contains(server);
		default -> SERVERS.stream().flatMap(name -> Stream.of("mcp_" + name + "_", "mcp__" + name + "__")).anyMatch(
				start -> call.tool().startsWith(start) && OWN_TOOLS.contains(call.tool().substring(start.length())));
		};
	}

	/** What is denied here, before the call leaves this process. */
	private Answer refusal(JsonNode payload, JsonNode named, Call call) {
		if (!opts.harness().equals(AGY)) {
			if (own(call))
				return new Answer("DENY", "The tools of TigerTeam are not sent for approval. Put them on the allow list"
						+ " of Claude Code");
			if (Set.of("AskUserQuestion", "ExitPlanMode").contains(call.tool()))
				return new Answer("DENY", call.tool() + " needs an answer that a permission does not carry. Ask in the"
						+ " channel instead");
		}
		if (matches(opts.never(), call, call.input()) || matches(CREDENTIALS, call, withoutReconnectToken(call)))
			return new Answer("DENY",
					"The call was refused here and not sent for approval, because it seems to"
							+ " contain a credential or matches a --never-route pattern. Every member of the channel"
							+ " could read it. Take the secret from a file or a variable");
		if (payload.path("sensitive").asBoolean(false) || named.path("sensitive").asBoolean(false))
			return new Answer("DENY", "The harness marks this call as sensitive, so it was not sent for approval");
		return null;
	}

	private static boolean matches(List<Pattern> patterns, Call call, JsonNode input) {
		List<String> texts = new ArrayList<>();
		texts.add(call.tool());
		texts.add(call.cwd());
		texts.add(ApprovalAction.EXACT.writeValueAsString(input));
		strings(input, texts);
		return patterns.stream().anyMatch(pattern -> texts.stream().anyMatch(text -> pattern.matcher(text).find()));
	}

	/**
	 * An agent has to give its token to joinChannel to come back. Everything else in the calls of
	 * TigerTeam's own tools is checked, because messages and documents go to the channel.
	 */
	private static JsonNode withoutReconnectToken(Call call) {
		boolean lazy = call.tool().equals("call_mcp_tool");
		if (!own(call) || !(lazy ? call.input().path("ToolName").asString("") : call.tool()).endsWith("joinChannel"))
			return call.input();
		JsonNode input = call.input().deepCopy();
		if ((lazy ? input.path("Arguments") : input) instanceof ObjectNode args
				&& args.path("reconnectToken").asString("").matches("[0-9a-f]{32,128}"))
			args.remove("reconnectToken");
		return input;
	}

	private static void strings(JsonNode node, List<String> into) {
		if (node.isString())
			into.add(node.stringValue());
		else
			node.forEach(child -> strings(child, into));
	}

	/** The Hub takes a note of 1 KiB. */
	private static String shortened(String note) {
		String text = note.substring(0, Math.min(note.length(), 1000));
		while (text.getBytes(StandardCharsets.UTF_8).length > 1000)
			text = text.substring(0, text.length() - 1);
		return text;
	}

	private Answer decide(Owner owner, Call call) {
		ApprovalAction action;
		try {
			action = ApprovalAction.of(opts.harness(), call.tool(), call.cwd(),
					ApprovalAction.EXACT.writeValueAsString(call.input()));
		} catch (IllegalArgumentException e) {
			return new Answer("DENY", e.getMessage());
		}
		ObjectNode body = ApprovalAction.EXACT.createObjectNode().put("channel", owner.channel())
				.put("agentId", owner.agent()).put("harness", opts.harness()).put("tool", call.tool())
				.put("cwd", call.cwd())
				.put("input", ApprovalAction.EXACT.readTree(action.json()).get("input").toString())
				.put("reason", shortened(call.note())).put("waitSeconds", opts.waitSeconds());
		try {
			JsonNode reply = post(owner.server(), HarnessApprovalBridge.DECIDE, body, opts.waitSeconds() + 15);
			String result = reply.path("result").asString("");
			if (Set.of("ALLOW", "DENY", "PENDING", "UNAVAILABLE").contains(result))
				return new Answer(result, reply.path("reason").asString(""));
			return unavailable("The server gave an unknown answer");
		} catch (IOException e) {
			return unavailable("The server gave no decision: " + e.getMessage());
		} catch (InterruptedException e) {
			Thread.currentThread().interrupt();
			return unavailable("Interrupted");
		}
	}

	// ── The server ─────────────────────────────────────────────────────────

	/** Either the one session to act for, or the answer without one. */
	private record Found(Owner owner, Answer answer) {
	}

	private Found owner() throws IOException {
		List<String> errors = java.util.Collections.synchronizedList(new ArrayList<>());
		List<CompletableFuture<List<Owner>>> queries = new ArrayList<>();
		for (Server server : servers(errors))
			queries.add(CompletableFuture.supplyAsync(() -> sessions(server, errors),
					task -> Thread.ofVirtual().start(task)));
		List<Owner> owners = queries.stream().flatMap(query -> query.join().stream()).toList();
		String who = (opts.agent().isEmpty() ? "an agent" : opts.agent())
				+ (opts.channel().isEmpty() ? "" : " in #" + opts.channel());
		if (owners.size() > 1)
			return new Found(null, unavailable("Several sessions of " + who + " are open. Name one with --channel and"
					+ " --agent, and close the others"));
		// A server that did not answer could hold another session of the same name.
		if (!errors.isEmpty())
			return new Found(null, unavailable(errors.getFirst()));
		if (owners.size() == 1)
			return new Found(owners.getFirst(), null);
		if (!opts.team())
			return new Found(null, new Answer("NOT_APPLICABLE", ""));
		return new Found(null, unavailable("No TigerTeam server with " + opts.dataDir() + " holds a live session of "
				+ who + ". Join the channel first"));
	}

	private List<Server> servers(List<String> errors) {
		List<Server> servers = new ArrayList<>();
		Path dir = opts.dataDir().resolve("run");
		if (!Files.exists(dir))
			return servers;
		try {
			CodexDeliveryState.privateDirectory(dir);
		} catch (IOException | RuntimeException e) {
			errors.add(dir + " is not usable. Other users must not be able to write to it");
			return servers;
		}
		try (DirectoryStream<Path> files = Files.newDirectoryStream(dir, "*.json")) {
			for (Path file : files) {
				try {
					JsonNode doc = ApprovalAction.EXACT.readTree(Files.readString(file));
					String node = doc.path("nodeId").asString(""), url = doc.path("url").asString("");
					boolean other = !opts.endpoint().isEmpty() && !opts.endpoint().equals(url);
					if (other || !HarnessApprovalBridge.running(doc.path("pid").asLong(-1),
							doc.path("startedAt").asLong(0)))
						continue;
					String name = file.getFileName().toString();
					String key = Files.readString(file.resolveSibling(name.substring(0, name.length() - 5) + ".key"));
					if (doc.path("v").asInt(0) != 1 || node.isBlank() || !loopback(url) || !key.matches("[0-9a-f]{64}"))
						throw new IOException("unknown content");
					servers.add(new Server(node, url, key));
				} catch (IOException | RuntimeException e) {
					// A server that stops meanwhile takes its files along.
					if (Files.exists(file))
						errors.add("Cannot read " + file + " or its key. Delete both if their server has ended");
				}
			}
		} catch (IOException e) {
			errors.add("Cannot read " + dir);
		}
		return servers;
	}

	private List<Owner> sessions(Server server, List<String> errors) {
		List<Owner> owners = new ArrayList<>();
		try {
			JsonNode reply = post(server, HarnessApprovalBridge.SESSION,
					ApprovalAction.EXACT.createObjectNode().put("channel", opts.channel()).put("agentId", opts.agent()),
					4);
			for (JsonNode session : reply.path("sessions"))
				owners.add(new Owner(server, session.path("channel").asString(), session.path("agentId").asString()));
		} catch (IOException | RuntimeException e) {
			errors.add("The TigerTeam server at " + server.url() + " does not answer: " + e.getMessage() + ". If it has"
					+ " ended, delete the files of " + server.nodeId() + " in " + opts.dataDir().resolve("run")
					+ ", or name another one with --endpoint");
		} catch (InterruptedException e) {
			Thread.currentThread().interrupt();
			errors.add("Interrupted");
		}
		return owners;
	}

	/** Returns only what the owner of the key answered to this very request. */
	private JsonNode post(Server server, String path, ObjectNode content, int seconds)
			throws IOException, InterruptedException {
		byte[] body = content.toString().getBytes(StandardCharsets.UTF_8);
		String ts = Long.toString(Instant.now().getEpochSecond()), nonce = TigerTeamTlsAndAuth.randomHex(16);
		var reply = http.send(
				HttpRequest.newBuilder(URI.create(server.url() + path)).timeout(Duration.ofSeconds(seconds))
						.header("Content-Type", "application/json").header(TigerTeamTlsAndAuth.HEADER_AUTH_TS, ts)
						.header(TigerTeamTlsAndAuth.HEADER_AUTH_NONCE, nonce)
						.header(TigerTeamTlsAndAuth.HEADER_AUTH_SIG,
								HarnessApprovalBridge.requestSignature(server.key(), server.nodeId(), path, ts, nonce,
										body))
						.POST(HttpRequest.BodyPublishers.ofByteArray(body)).build(),
				HttpResponse.BodyHandlers.ofByteArray());
		if (reply.statusCode() != 200)
			throw new IOException("HTTP " + reply.statusCode());
		if (!TigerTeamTlsAndAuth.constantTimeEquals(
				HarnessApprovalBridge.responseSignature(server.key(), server.nodeId(), nonce, reply.body()),
				reply.headers().firstValue(HarnessApprovalBridge.HEADER_RESPONSE_SIG).orElse(null)))
			throw new IOException("the answer is not signed by it");
		try {
			return ApprovalAction.EXACT.readTree(reply.body());
		} catch (JacksonException e) {
			throw new IOException("the answer is not valid");
		}
	}
}
