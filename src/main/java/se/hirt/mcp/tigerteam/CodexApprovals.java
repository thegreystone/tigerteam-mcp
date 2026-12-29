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
import tools.jackson.databind.node.ObjectNode;

import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.ScheduledThreadPoolExecutor;
import java.util.concurrent.TimeUnit;
import java.util.function.Predicate;

import static se.hirt.mcp.tigerteam.WatchMcpClient.JSON;

/**
 * Answers the approval requests of one Codex child. A request goes to the callback only if its
 * complete action is known and Codex offers to allow it once. Everything else, and every request
 * without a callback, is declined here. No answer is ever wider than one call.
 */
final class CodexApprovals implements AutoCloseable {
	/** What Codex wants to do, complete and unchanged. */
	sealed interface Action permits Command, FileChange {
	}

	record Command(String command, String cwd) implements Action {
	}

	/** The diff is the whole content for an added or deleted file. */
	record Change(String path, String kind, String movePath, String diff) {
	}

	record FileChange(List<Change> changes) implements Action {
	}

	enum Verdict {
		ALLOW_ONCE, DENY, NO_DECISION
	}

	/** The local ID names one pending request of one child. It is no authorization by itself. */
	record Request(String localId, String threadId, String turnId, String itemId, Action action, Set<Verdict> permitted,
			Instant expiresAt) {
	}

	/** Codex takes no text with a decline, so the reason is for the callback's own records. */
	record Decision(Verdict verdict, String reason) {
	}

	/** Decides outside the turn. Anything but a timely ALLOW_ONCE declines the request. */
	interface Callback {
		CompletionStage<Decision> decide(Request request);

		/** The request was answered, withdrawn or cut off. A later decision has no effect. */
		default void retired(String localId) {
		}
	}

	interface Reply {
		void send(JsonNode id, String field, ObjectNode content);
	}

	private record Pending(JsonNode id, Request request) {
	}

	static final int MAX_ACTION_BYTES = 64 * 1024;
	private static final String COMMAND = "item/commandExecution/requestApproval",
			FILE_CHANGE = "item/fileChange/requestApproval";
	// A field outside these lists could change what an approval means, so the request is declined.
	private static final Map<String, Set<String>> KNOWN = Map.of(COMMAND,
			Set.of("kind", "threadId", "turnId", "itemId", "startedAtMs", "environmentId", "reason", "command", "cwd",
					"commandActions", "proposedExecpolicyAmendment", "availableDecisions"),
			FILE_CHANGE, Set.of("threadId", "turnId", "itemId", "startedAtMs", "reason", "availableDecisions"));

	private final Callback callback;
	private final Duration lifetime;
	private final Reply reply;
	private final ScheduledThreadPoolExecutor timers = new ScheduledThreadPoolExecutor(1,
			Thread.ofPlatform().daemon().name("codex-approval-expiry").factory());
	private final Map<String, JsonNode> items = new HashMap<>();
	private final Map<JsonNode, Pending> pending = new HashMap<>();
	private String threadId;

	CodexApprovals(Callback callback, Duration lifetime, Reply reply) {
		this.callback = callback;
		this.lifetime = lifetime;
		this.reply = reply;
		timers.setRemoveOnCancelPolicy(true);
	}

	synchronized void bind(String threadId) {
		this.threadId = threadId;
	}

	/** Looks at every message of the child, in order. It never blocks. */
	void onMessage(JsonNode message) {
		String method = message.path("method").asString("");
		JsonNode params = message.path("params");
		if (message.has("id")) {
			request(message.get("id"), method, params);
			return;
		}
		switch (method) {
		case "item/started" -> track(params, params.path("item"));
		case "item/fileChange/patchUpdated" -> patch(params);
		case "item/completed" -> finish(params, params.path("item").path("id").asString(""));
		case "turn/completed" -> endTurn(params);
		case "serverRequest/resolved" -> {
			if (ours(params))
				retire(params.path("requestId"));
		}
		default -> {
		}
		}
	}

	private static String key(JsonNode params, String itemId) {
		return params.path("turnId").asString("") + '\n' + itemId;
	}

	private synchronized boolean ours(JsonNode params) {
		return threadId != null && threadId.equals(params.path("threadId").asString(""));
	}

	private synchronized void track(JsonNode params, JsonNode item) {
		String type = item.path("type").asString("");
		if (ours(params) && (type.equals("commandExecution") || type.equals("fileChange")))
			items.put(key(params, item.path("id").asString("")), item);
	}

	private synchronized void patch(JsonNode params) {
		String key = key(params, params.path("itemId").asString(""));
		if (ours(params) && items.get(key) instanceof ObjectNode item) {
			ObjectNode updated = item.deepCopy();
			updated.set("changes", params.path("changes"));
			items.put(key, updated);
		}
	}

	private void finish(JsonNode params, String itemId) {
		List<Pending> over;
		synchronized (this) {
			if (!ours(params))
				return;
			items.remove(key(params, itemId));
			over = take(p -> p.request().itemId().equals(itemId)
					&& p.request().turnId().equals(params.path("turnId").asString("")));
		}
		over.forEach(p -> callback.retired(p.request().localId()));
	}

	private void endTurn(JsonNode params) {
		String turn = params.path("turn").path("id").asString("");
		List<Pending> over;
		synchronized (this) {
			if (!ours(params))
				return;
			items.keySet().removeIf(key -> key.startsWith(turn + '\n'));
			over = take(p -> p.request().turnId().equals(turn));
		}
		over.forEach(p -> callback.retired(p.request().localId()));
	}

	/**
	 * Removes requests in the same step as their items, so that no decision can still answer them.
	 */
	private List<Pending> take(Predicate<Pending> which) {
		List<Pending> over = pending.values().stream().filter(which).toList();
		over.forEach(p -> pending.remove(p.id()));
		return over;
	}

	private void request(JsonNode id, String method, JsonNode params) {
		if (!KNOWN.containsKey(method)) {
			reply.send(id, "error", JSON.createObjectNode().put("code", -32601).put("message", "Not supported here"));
			return;
		}
		// An ID that is still pending is ambiguous. Neither request may be allowed.
		boolean reused;
		synchronized (this) {
			reused = pending.containsKey(id);
		}
		if (reused)
			retire(id);
		Pending added = null;
		synchronized (this) {
			Action action = callback == null || reused ? null : action(method, params);
			if (action != null) {
				added = new Pending(id,
						new Request(UUID.randomUUID().toString(), threadId, params.path("turnId").asString(),
								params.path("itemId").asString(), action, Set.of(Verdict.ALLOW_ONCE, Verdict.DENY),
								Instant.now().plus(lifetime)));
				pending.put(id, added);
			}
		}
		if (added == null) {
			answer(id, false);
			return;
		}
		Pending asked = added;
		timers.schedule(() -> resolve(asked, method, params, null), lifetime.toMillis(), TimeUnit.MILLISECONDS);
		Thread.startVirtualThread(() -> {
			try {
				callback.decide(asked.request())
						.whenComplete((decision, failure) -> resolve(asked, method, params, decision));
			} catch (RuntimeException ex) {
				resolve(asked, method, params, null);
			}
		});
	}

	/** Returns null unless the request states one complete action that can be allowed once. */
	private Action action(String method, JsonNode params) {
		if (!ours(params) || !params.path("turnId").isString() || !params.path("itemId").isString())
			return null;
		for (var field : params.properties())
			if (!KNOWN.get(method).contains(field.getKey()) && !field.getValue().isNull())
				return null;
		if (params.hasNonNull("availableDecisions")) {
			boolean offered = false;
			for (JsonNode decision : params.path("availableDecisions"))
				offered |= decision.isString() && decision.asString().equals("accept");
			if (!offered)
				return null;
		}
		JsonNode item = items.get(key(params, params.path("itemId").asString()));
		if (item == null)
			return null;
		Action action = method.equals(COMMAND) ? command(params, item) : fileChange(item);
		return action != null && size(action) <= MAX_ACTION_BYTES ? action : null;
	}

	private static Command command(JsonNode params, JsonNode item) {
		String command = params.path("command").asString(""), cwd = params.path("cwd").asString("");
		if (!item.path("type").asString("").equals("commandExecution") || command.isBlank() || cwd.isBlank()
				|| (params.hasNonNull("kind") && !params.path("kind").asString("").equals("command"))
				|| (params.hasNonNull("environmentId") && !params.path("environmentId").asString("").equals("local"))
				|| !command.equals(item.path("command").asString("")) || !cwd.equals(item.path("cwd").asString("")))
			return null;
		return new Command(command, cwd);
	}

	private static FileChange fileChange(JsonNode item) {
		if (!item.path("type").asString("").equals("fileChange") || item.path("changes").isEmpty())
			return null;
		List<Change> changes = new ArrayList<>();
		for (JsonNode change : item.path("changes")) {
			JsonNode kind = change.path("kind"), move = kind.path("move_path");
			String type = kind.path("type").asString("");
			if (change.path("path").asString("").isBlank() || !change.path("diff").isString()
					|| !Set.of("add", "delete", "update").contains(type)
					|| !(move.isMissingNode() || move.isNull() || move.isString()))
				return null;
			changes.add(new Change(change.path("path").asString(), type, move.isString() ? move.asString() : null,
					change.path("diff").asString()));
		}
		return new FileChange(List.copyOf(changes));
	}

	private static long size(Action action) {
		return switch (action) {
		case Command c -> bytes(c.command()) + bytes(c.cwd());
		case FileChange f -> f.changes().stream()
				.mapToLong(c -> bytes(c.path()) + bytes(c.diff()) + (c.movePath() == null ? 0 : bytes(c.movePath())))
				.sum();
		};
	}

	private static long bytes(String text) {
		return text.getBytes(StandardCharsets.UTF_8).length;
	}

	/** Answers once, and only while the same request for the same action is still pending. */
	private void resolve(Pending asked, String method, JsonNode params, Decision decision) {
		synchronized (this) {
			if (pending.get(asked.id()) != asked)
				return;
			pending.remove(asked.id());
			boolean allow = decision != null && decision.verdict() == Verdict.ALLOW_ONCE
					&& Instant.now().isBefore(asked.request().expiresAt())
					&& asked.request().action().equals(action(method, params));
			answer(asked.id(), allow);
		}
		callback.retired(asked.request().localId());
	}

	private void answer(JsonNode id, boolean allow) {
		reply.send(id, "result", JSON.createObjectNode().put("decision", allow ? "accept" : "decline"));
	}

	private void retire(JsonNode id) {
		Pending over;
		synchronized (this) {
			over = pending.remove(id);
		}
		if (over != null)
			callback.retired(over.request().localId());
	}

	@Override
	public void close() {
		List<Pending> over;
		synchronized (this) {
			over = List.copyOf(pending.values());
			pending.clear();
			items.clear();
			threadId = null;
		}
		timers.shutdownNow();
		over.forEach(p -> callback.retired(p.request().localId()));
	}
}
