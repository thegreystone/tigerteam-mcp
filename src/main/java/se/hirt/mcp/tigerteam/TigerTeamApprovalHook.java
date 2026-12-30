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
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;
import java.util.concurrent.atomic.AtomicReference;
import java.util.regex.Pattern;
import java.util.regex.PatternSyntaxException;
import java.util.stream.Stream;

import se.hirt.mcp.tigerteam.HarnessApprovalClient.Answer;
import tools.jackson.core.JacksonException;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.node.ObjectNode;

import static se.hirt.mcp.tigerteam.HarnessApprovalClient.unavailable;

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
			if (!endpoint.isEmpty() && !HarnessApprovalClient.loopback(endpoint))
				throw new IllegalArgumentException("--endpoint needs http://127.0.0.1:PORT");
			return new Options(harness, channel, agent, mode.equals("team"), Integer.parseInt(wait),
					!unavailable.equals("deny"), never, HarnessApprovalClient.dataDir(opts.get("--data-dir")),
					endpoint);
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

	private final Options opts;

	private final HarnessApprovalClient client;

	private TigerTeamApprovalHook(Options opts) {
		this.opts = opts;
		client = new HarnessApprovalClient(opts.dataDir(), opts.channel(), opts.agent(), opts.team(), opts.endpoint(),
				"");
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
		var owner = client.owner();
		if (owner.answer() != null && owner.answer().result().equals("NOT_APPLICABLE"))
			return owner.answer();
		if (refused != null)
			return refused;
		return owner.answer() != null ? owner.answer() : client.decide(owner.owner(), opts.harness(), call.tool(),
				call.cwd(), call.input(), call.note(), opts.waitSeconds());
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
		if (HarnessApprovalClient.matches(opts.never(), call.tool(), call.cwd(), call.input()) || HarnessApprovalClient
				.matches(HarnessApprovalClient.CREDENTIALS, call.tool(), call.cwd(), withoutReconnectToken(call)))
			return HarnessApprovalClient.REFUSED;
		if (payload.path("sensitive").asBoolean(false) || named.path("sensitive").asBoolean(false))
			return new Answer("DENY", "The harness marks this call as sensitive, so it was not sent for approval");
		return null;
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
}
