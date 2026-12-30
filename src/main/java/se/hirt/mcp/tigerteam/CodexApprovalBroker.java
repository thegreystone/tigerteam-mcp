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
import java.io.PrintStream;
import java.nio.file.Path;
import java.time.Duration;
import java.time.Instant;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;
import java.util.regex.Pattern;

import se.hirt.mcp.tigerteam.CodexApprovals.Decision;
import se.hirt.mcp.tigerteam.CodexApprovals.Request;
import se.hirt.mcp.tigerteam.CodexApprovals.Verdict;
import se.hirt.mcp.tigerteam.HarnessApprovalClient.Answer;
import tools.jackson.databind.node.ObjectNode;

/**
 * Asks the channel about the approval requests of a Codex thread, for the session that the thread
 * itself has in the channel. If Codex withdraws a request, the wait for it ends, so that nobody's
 * approval is used up for a call that no longer runs. Only servers of the watched cluster are
 * asked.
 */
final class CodexApprovalBroker implements CodexApprovals.Callback {
	/** Seconds between the end of the wait and the time when Codex gets its answer in any case. */
	static final int MARGIN = 10;

	/**
	 * The options for it. {@code local} only names the result, because Codex has no prompt here.
	 */
	record Settings(int waitSeconds, boolean local, List<Pattern> never, Path dataDir) {
		/** How long a request may stay open. It includes the search for the server. */
		Duration lifetime() {
			return Duration.ofSeconds(waitSeconds + 30L);
		}
	}

	private static final class Call {
		Thread thread;
		boolean started, over;
	}

	private final Settings settings;
	private final String cwd;
	private final PrintStream err;
	private final HarnessApprovalClient named, any;
	private final Map<String, Call> calls = new HashMap<>();

	/** The working directory stands for a file change, which has none of its own. */
	CodexApprovalBroker(Settings settings, String cluster, String channel, String agent, String endpoint,
			Path workspace, PrintStream err) {
		this.settings = settings;
		this.cwd = workspace.toString();
		this.err = err;
		String url = endpoint.endsWith("/mcp") ? endpoint.substring(0, endpoint.length() - 4) : endpoint;
		named = HarnessApprovalClient.loopback(url)
				? new HarnessApprovalClient(settings.dataDir(), channel, agent, true, url, cluster) : null;
		any = new HarnessApprovalClient(settings.dataDir(), channel, agent, true, "", cluster);
	}

	/** Runs on a thread of its own and waits there. */
	@Override
	public CompletionStage<Decision> decide(Request request) {
		String id = request.localId();
		synchronized (calls) {
			Call call = calls.computeIfAbsent(id, key -> new Call());
			call.started = true;
			if (call.over) {
				calls.remove(id);
				return CompletableFuture.completedFuture(new Decision(Verdict.NO_DECISION, "The request has ended"));
			}
			call.thread = Thread.currentThread();
		}
		Answer answer;
		try {
			answer = ask(request);
		} catch (IOException | RuntimeException e) {
			answer = HarnessApprovalClient.unavailable("The request for approval failed: " + e.getMessage());
		}
		synchronized (calls) {
			Call call = calls.get(id);
			if (call == null)
				answer = HarnessApprovalClient.unavailable("Codex has withdrawn the request");
			else
				call.thread = null;
		}
		boolean allow = answer.result().equals("ALLOW");
		// The reason can hold text from the channel, and this can be a terminal.
		String reason = answer.reason().replaceAll("\\p{Cntrl}+", " ");
		err.println("watch: approval " + answer.result()
				+ (reason.isBlank() ? "" : ": " + reason.substring(0, Math.min(reason.length(), 400))));
		return CompletableFuture.completedFuture(new Decision(allow ? Verdict.ALLOW_ONCE
				: settings.local() && answer.result().equals("UNAVAILABLE") ? Verdict.NO_DECISION : Verdict.DENY,
				answer.reason()));
	}

	/** Comes once for each request, before, during or after its decision. */
	@Override
	public void retired(String localId) {
		synchronized (calls) {
			Call call = calls.computeIfAbsent(localId, key -> new Call());
			call.over = true;
			if (call.started)
				calls.remove(localId);
			if (call.thread != null)
				call.thread.interrupt();
		}
	}

	private Answer ask(Request request) throws IOException {
		ObjectNode input = ApprovalAction.EXACT.createObjectNode();
		String tool, dir = cwd;
		switch (request.action()) {
		case CodexApprovals.Command command -> {
			tool = "commandExecution";
			dir = command.cwd();
			input.put("command", command.command());
		}
		case CodexApprovals.FileChange change -> {
			tool = "fileChange";
			var changes = input.putArray("changes");
			for (var one : change.changes()) {
				ObjectNode entry = changes.addObject().put("path", one.path()).put("kind", one.kind());
				if (one.movePath() != null)
					entry.put("movePath", one.movePath());
				entry.put("diff", one.diff());
			}
		}
		}
		if (HarnessApprovalClient.matches(settings.never(), tool, dir, input)
				|| HarnessApprovalClient.matches(HarnessApprovalClient.CREDENTIALS, tool, dir, input))
			return HarnessApprovalClient.REFUSED;
		// The thread often has a server of its own, and not the one that the watcher listens to.
		HarnessApprovalClient client = named;
		var found = named == null ? null : named.owner();
		if (found == null || found.owner() == null) {
			client = any;
			found = any.owner();
		}
		if (found.owner() == null)
			return found.answer();
		long left = Duration.between(Instant.now(), request.expiresAt()).toSeconds() - MARGIN;
		if (left < 0)
			return HarnessApprovalClient.unavailable("There is no time left for a decision");
		return client.decide(found.owner(), "codex", tool, dir, input, "",
				(int) Math.min(settings.waitSeconds(), left));
	}
}
