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

import se.hirt.mcp.tigerteam.TigerTeamModel.EventType;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.node.ObjectNode;

import java.io.IOException;
import java.io.PrintStream;
import java.net.URI;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;
import java.util.TreeSet;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ThreadLocalRandom;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;

import static se.hirt.mcp.tigerteam.WatchMcpClient.JSON;
import static se.hirt.mcp.tigerteam.WatchMcpClient.earlier;

/** A foreground, unbound event consumer. Only matching pages go to stdout. */
final class TigerTeamWatch {
	static final String HELP = """
			Usage: --watch (--once | --stream) --channel NAME --after SEQ
			       [--agent ID] [--relevant-only] [--ignore-self] [--event-types TYPE,TYPE]
			       [--endpoint http://127.0.0.1:8089/mcp] [--cluster-id ID] [--max-wait SECONDS]
			Use the session's getClusterStatus.localUrl plus /mcp and the channel's lastEventSeq.
			Both identity filters require --agent. Omit --max-wait to keep waiting.
			       [--history-resets N --storage-id ID]
			After a batch, pass its lastSeq, historyResets and storageInstanceId as --after, --history-resets
			and --storage-id. The count is valid only for the database with this ID.
			       [--wake-codex [--codex-thread ID] [--codex-bin FILE]]
			With --once, --wake-codex queues a notice in the open Codex conversation after a match, and after
			exit 4 or 6 if the gateway had answered before. It needs --agent and --cluster-id. The conversation is
			the one of CODEX_THREAD_ID, or ID. FILE is an absolute path. Without it, codex must be on the PATH.
			To start turns in a dedicated Codex thread, see --watch --codex --help.
			stdout: one compact NDJSON batch per match. Diagnostics go to stderr.
			Exit 0 match/help, 2 usage, 3 quiet timeout, 4 transport, 5 authorization,
			6 identity/protocol/cursor, 7 output, 8 Codex delivery needs attention,
			9 match, but --wake-codex failed, 130 interrupt.
			""";

	static final class Failure extends RuntimeException {
		final int code;

		Failure(int code, String message) {
			super(message);
			this.code = code;
		}
	}

	record Options(URI endpoint, boolean once, String channel, long after, String agent, boolean relevant,
			boolean ignoreSelf, String types, long maxWait, String clusterId, Long resets, String storage,
			boolean wakeCodex, String codexThread, String codexBin) {
		static Options parse(String[] args) {
			Set<String> flags = Set.of("--watch", "--once", "--stream", "--relevant-only", "--ignore-self",
					"--wake-codex");
			Set<String> keys = Set.of("--endpoint", "--agent", "--channel", "--after", "--max-wait", "--event-types",
					"--cluster-id", "--history-resets", "--storage-id", "--codex-thread", "--codex-bin");
			Map<String, String> opts = new HashMap<>();
			for (int i = 0; i < args.length; i++) {
				String arg = args[i];
				if (opts.containsKey(arg))
					throw new IllegalArgumentException();
				if (flags.contains(arg))
					opts.put(arg, "true");
				else if (keys.contains(arg) && i + 1 < args.length && !args[i + 1].isBlank()
						&& !args[i + 1].startsWith("--"))
					opts.put(arg, args[++i].trim());
				else
					throw new IllegalArgumentException();
			}
			String channel = opts.getOrDefault("--channel", "").toLowerCase(Locale.ROOT);
			String agent = opts.get("--agent");
			boolean relevant = opts.containsKey("--relevant-only"), ignore = opts.containsKey("--ignore-self");
			if (!opts.containsKey("--watch") || opts.containsKey("--once") == opts.containsKey("--stream")
					|| !channel.matches("[a-z0-9][a-z0-9._-]{0,63}") || (agent == null && (relevant || ignore))
					|| (agent != null && (!agent.matches("[a-zA-Z0-9][a-zA-Z0-9._-]{0,63}")
							|| Set.of("all", "operator", "coordinator", "collaborators")
									.contains(agent.toLowerCase(Locale.ROOT)))))
				throw new IllegalArgumentException();
			URI endpoint = URI.create(opts.getOrDefault("--endpoint", "http://127.0.0.1:8089/mcp"));
			if (!endpoint.toString().matches("http://(127\\.0\\.0\\.1|\\[::1\\]):[0-9]{1,5}/mcp")
					|| endpoint.getPort() < 1 || endpoint.getPort() > 65535)
				throw new IllegalArgumentException();
			long after = Long.parseLong(opts.getOrDefault("--after", "-1"));
			long maxWait = Long.parseLong(opts.getOrDefault("--max-wait", "0"));
			Long resets = opts.containsKey("--history-resets") ? Long.valueOf(opts.get("--history-resets")) : null;
			String storage = opts.get("--storage-id");
			if (after < 0 || (resets != null && resets < 0) || (storage != null && storage.length() > 128)
					|| (opts.containsKey("--max-wait") && (maxWait <= 0 || maxWait > Integer.MAX_VALUE)))
				throw new IllegalArgumentException();
			boolean wake = opts.containsKey("--wake-codex");
			String thread = opts.get("--codex-thread"), codexBin = opts.get("--codex-bin");
			// The notice names the cluster and the agent, so both have to be given and harmless.
			if (!wake ? thread != null || codexBin != null
					: (thread != null && !CodexQueue.validThread(thread)) || !opts.containsKey("--once")
							|| agent == null
							|| !opts.getOrDefault("--cluster-id", "").matches("[A-Za-z0-9][A-Za-z0-9._-]{0,127}"))
				throw new IllegalArgumentException();
			Set<String> types = new TreeSet<>();
			if (opts.containsKey("--event-types"))
				for (String raw : opts.get("--event-types").split(",", -1))
					types.add(EventType.parse(raw).name());
			return new Options(endpoint, opts.containsKey("--once"), channel, after, agent, relevant, ignore,
					String.join(",", types), maxWait, opts.get("--cluster-id"), resets, storage, wake, thread,
					codexBin);
		}
	}

	/**
	 * The state of a scan after a page. The count of resets belongs to the database with the ID
	 * {@code storage}. The last two tell that a history reset was not reported yet.
	 */
	record Progress(long scanned, long emittedThrough, Long resets, String storage, boolean reset,
			boolean resetTruncated) {
	}

	/** Receives every confirmed page. */
	interface Consumer {
		/**
		 * Takes the cursor of a page together with its batch, which is null without a match. If it
		 * returns false, the scan stays where it was and reads the page again after awaitRoom.
		 */
		boolean commit(Progress progress, ObjectNode batch);

		default void awaitRoom() throws InterruptedException {
		}

		/**
		 * True once the gateway has shown the expected cluster and a channel that is not behind the
		 * cursor. False from the start of an outage until it has shown that again.
		 */
		default void confirmed(boolean gateway) {
		}

		/** True if a gateway that does not name its database is refused. */
		default boolean needsStorage() {
			return false;
		}
	}

	static int run(String[] args, PrintStream out, PrintStream err) {
		if (List.of(args).contains("--codex"))
			return TigerTeamCodexWatch.run(args, err);
		if (args.length == 2 && List.of(args).contains("--help")) {
			err.print(HELP);
			return 0;
		}
		Options opts;
		try {
			opts = Options.parse(args);
		} catch (IllegalArgumentException ex) {
			err.println(
					"watch: invalid options. Separate flags and values with spaces. Use a loopback --endpoint ending in /mcp.");
			err.print(HELP);
			return 2;
		}
		CodexQueue codex = null;
		if (opts.wakeCodex())
			try {
				// Checked now, because the match can be hours away.
				codex = CodexQueue.open(opts, System::getenv, UserHome.windows(), err);
			} catch (Failure ex) {
				err.println("watch: " + ex.getMessage());
				return ex.code;
			}
		var output = new Consumer() {
			private ObjectNode last;
			private boolean answered;

			@Override
			public boolean commit(Progress progress, ObjectNode batch) {
				last = batch;
				return print(batch, out);
			}

			@Override
			public void confirmed(boolean gateway) {
				answered |= gateway;
			}
		};
		int code = scan(new TigerTeamWatch(opts, start(opts), output, err), err);
		if (codex == null)
			return code;
		try {
			if (code == 0)
				codex.matched(output.last);
			// A watcher that never reached the gateway wakes nobody. Otherwise a turn that starts it again
			// during a long outage would be followed by the next turn, without an end.
			else if ((code == 4 || code == 6) && output.answered)
				codex.stopped(code);
			return code;
		} catch (InterruptedException ex) {
			Thread.currentThread().interrupt();
			return 130;
		} catch (Failure ex) {
			err.println("watch: " + ex.getMessage());
			return code == 0 ? ex.code : code;
		}
	}

	private static int scan(TigerTeamWatch watcher, PrintStream err) {
		Thread hook = new Thread(watcher::stop, "stop-tigerteam-watch");
		Runtime.getRuntime().addShutdownHook(hook);
		try {
			return watcher.scan();
		} catch (InterruptedException ex) {
			Thread.currentThread().interrupt();
			return 130;
		} catch (Failure ex) {
			err.println("watch: " + ex.getMessage());
			return ex.code;
		} catch (RuntimeException ex) {
			err.println("watch: invalid gateway response or client failure");
			return 6;
		} finally {
			watcher.stop();
			try {
				Runtime.getRuntime().removeShutdownHook(hook);
			} catch (IllegalStateException ignored) {
			}
		}
	}

	private final Options opts;
	private final Consumer consumer;
	private final PrintStream err;
	private volatile WatchMcpClient client;
	private long cursor, emittedThrough, deadline;
	private String clusterId, legacyNode, storage;
	// The number of times that another history replaced events on the gateway. Null if unknown.
	private Long resets;
	private boolean countsResets, reset, resetTruncated;
	static final int LIMIT = 4;

	private record Gateway(String node, String mode, String hub, long epoch) {
		boolean spoke() {
			return mode.equals("SPOKE");
		}
	}

	private static final class Divergence extends IOException {
		Divergence(String reason) {
			super(reason);
		}
	}

	static Progress start(Options opts) {
		return new Progress(opts.after(), opts.after(), opts.resets(), opts.storage(), false, false);
	}

	TigerTeamWatch(Options opts, Progress from, Consumer consumer, PrintStream err) {
		this.opts = opts;
		this.consumer = consumer;
		this.err = err;
		cursor = from.scanned();
		emittedThrough = from.emittedThrough();
		clusterId = opts.clusterId();
		resets = from.resets();
		storage = from.storage();
		reset = from.reset();
		resetTruncated = from.resetTruncated();
		resetDeadline();
	}

	private void resetDeadline() {
		deadline = System.nanoTime()
				+ TimeUnit.SECONDS.toNanos(opts.maxWait() == 0 ? Integer.MAX_VALUE : opts.maxWait());
	}

	void stop() {
		WatchMcpClient c = client;
		if (c != null)
			c.close();
	}

	// HttpClient construction itself can block on cold JVM provider initialization.
	// A late client never starts a session and is closed even if the caller was interrupted.
	private WatchMcpClient open(long until) throws InterruptedException {
		CompletableFuture<WatchMcpClient> pending = CompletableFuture.supplyAsync(
				() -> new WatchMcpClient(opts.endpoint()),
				r -> Thread.ofPlatform().daemon().name("watch-client-init").start(r));
		try {
			return pending.get(until - System.nanoTime(), TimeUnit.NANOSECONDS);
		} catch (ExecutionException ex) {
			throw new Failure(4, "Cannot initialize MCP client");
		} catch (TimeoutException | InterruptedException ex) {
			pending.thenAccept(WatchMcpClient::close);
			if (ex instanceof InterruptedException interrupted)
				throw interrupted;
			throw new Failure(3, "Client initialization deadline reached");
		}
	}

	// Reserve time for a late HTTP response and confirmation at EVERY whole-second boundary.
	static int waitSeconds(long leftMillis, boolean spoke) {
		return (int) Math.min(spoke ? 15 : 120, Math.max(0L, leftMillis - 500) / 1000);
	}

	int scan() throws InterruptedException {
		long outageEnd = 0;
		int pause = 250;
		Failure outage = null;
		boolean confirmed = false;
		boolean retryingWait = false;
		while (true) {
			try {
				long until = outage == null ? deadline : earlier(deadline, outageEnd);
				try (WatchMcpClient c = open(until)) {
					client = c;
					c.initialize(until);
					Gateway gateway = status(until);
					String coordinator = checkTail(until);
					// Only an authoritative, caught-up tail invalidates an earlier divergence.
					if (outage != null && outage.code == 6)
						outage = new Failure(4, "MCP gateway unavailable");
					consumer.confirmed(true);
					boolean poll = true;
					while (true) {
						if (Thread.interrupted())
							throw new InterruptedException();
						long left = WatchMcpClient.remaining(until);
						int seconds = poll ? 0 : waitSeconds(left, gateway.spoke());
						boolean wait = seconds > 0;
						boolean finalPoll = !poll && !wait;
						// No full wait fits. Keep listening until near expiry, then do one
						// immediate Hub-routed poll with time left to confirm its cursor.
						if (finalPoll && left > 250)
							Thread.sleep(left - 250);
						JsonNode page;
						try {
							page = fetch(seconds, until);
						} catch (IOException failure) {
							retryingWait |= wait;
							throw failure;
						}
						if (rewind(page)) {
							poll = true;
							continue;
						}
						// A recovered Spoke wait is only a hint. Allow one bounded
						// confirmation past the retry budget, never past the outer deadline.
						if (wait && retryingWait && gateway.spoke())
							until = earlier(deadline, outageEnd + TimeUnit.SECONDS.toNanos(2));
						if (wait)
							retryingWait = false;
						Gateway after = status(until);
						if (!gateway.equals(after)) {
							gateway = after;
							coordinator = checkTail(until);
							poll = true;
							continue;
						}
						// A Spoke wait reads the local replica. Always confirm via the Hub from the old cursor.
						if (wait && gateway.spoke()) {
							poll = true;
							continue;
						}
						if (legacyNode != null || page.path("events").isEmpty()) {
							long asked = cursor;
							coordinator = checkTail(until);
							if (cursor != asked) {
								poll = true;
								continue;
							}
						}
						List<JsonNode> accepted = validate(page, coordinator);
						long next = number(page, "lastSeq");
						if (countsResets)
							resets = page.path("historyResets").asLong(0);
						confirmed = true;
						// A successful catch-up poll alone cannot repair a repeatedly failing wait endpoint.
						if (outage != null && (!retryingWait || next > cursor)) {
							err.println("watch: gateway recovered");
							outage = null;
							retryingWait = false;
							pause = 250;
						}
						ObjectNode batch = accepted.isEmpty() ? null : batch(next, accepted);
						Progress progress = batch == null
								? new Progress(next, emittedThrough, resets, storage, reset, resetTruncated)
								: new Progress(next, next, resets, storage, false, false);
						if (!consumer.commit(progress, batch)) {
							consumer.awaitRoom();
							poll = true;
							continue;
						}
						if (batch != null) {
							emittedThrough = next;
							reset = resetTruncated = false;
							if (opts.once())
								return 0;
							resetDeadline();
						}
						cursor = next;
						if (finalPoll && accepted.isEmpty())
							throw new Failure(3, "Quiet timeout");
						until = outage == null ? deadline : earlier(deadline, outageEnd);
						poll = page.path("events").size() >= LIMIT;
					}
				}
			} catch (Failure failure) {
				if (failure.code != 3)
					throw failure;
				if (outage != null)
					throw outage;
				if (!confirmed)
					throw new Failure(4, "Watch deadline elapsed before a confirmed gateway response");
				throw new Failure(3, "Quiet timeout, lastSeq=" + cursor);
			} catch (IOException e) {
				consumer.confirmed(false);
				if (outage == null) {
					outageEnd = System.nanoTime() + TimeUnit.SECONDS.toNanos(30);
					err.println("watch: gateway unavailable or behind, reconnecting from lastSeq=" + cursor);
				}
				// A final retry may have only milliseconds left. Its timeout cannot
				// supersede an observed cursor mismatch on the same outage.
				if (e instanceof Divergence)
					outage = new Failure(6, e.getMessage());
				else if (outage == null)
					outage = new Failure(4, "MCP gateway unavailable");
				long remaining = TimeUnit.NANOSECONDS.toMillis(earlier(outageEnd, deadline) - System.nanoTime());
				if (remaining <= 0)
					throw outage;
				Thread.sleep(Math.min(remaining, ThreadLocalRandom.current().nextInt(pause / 2, pause + 1)));
				pause = Math.min(5000, pause * 2);
			}
		}
	}

	private Gateway status(long until) throws IOException, InterruptedException {
		JsonNode status = client.call("getClusterStatus", Map.of(), until);
		String node = required(status, "nodeId"), mode = required(status, "mode");
		String id = status.path("clusterId").asString("");
		if (!mode.equals("HUB") && !mode.equals("SPOKE"))
			throw new Failure(6, "Unknown gateway role");
		if (id.isBlank()) {
			if (mode.equals("SPOKE") && status.path("clusterId").isNull() && number(status, "protocolVersion") >= 2)
				throw new Divergence("Spoke has not adopted its cluster ID");
			if (clusterId != null)
				throw new Failure(6, "Pinned cluster ID missing");
			if (number(status, "protocolVersion") != 1) {
				throw new Failure(6, "Gateway needs an upgrade for cluster identity");
			}
			if (legacyNode == null) {
				legacyNode = node;
				err.println("watch: protocol 1 gateway lacks cluster ID, pinning this node only");
				if (opts.types().contains("LOCK_"))
					throw new Failure(6, "Legacy gateway lacks lock event filters");
			}
			if (!legacyNode.equals(node))
				throw new Failure(6, "Legacy gateway node changed");
		} else {
			if (legacyNode != null || id.length() > 128 || (clusterId != null && !clusterId.equals(id)))
				throw new Failure(6, "Gateway cluster identity changed");
			clusterId = id;
		}
		countsResets = status.path("historyResets").isIntegralNumber();
		checkStorage(status.path("storageInstanceId").asString(""));
		return new Gateway(node, mode, status.path("activeHubNodeId").asString(""), number(status, "epoch"));
	}

	/**
	 * Each database counts its own resets, and an address can lead to another one. Equal counts of
	 * two databases say nothing, so a scan never moves from one to the other by itself.
	 */
	private void checkStorage(String id) {
		if (id.length() > 128)
			throw new Failure(6, "Invalid storageInstanceId");
		if (id.isBlank() && storage == null) {
			if (consumer.needsStorage())
				throw new Failure(6, "Gateway needs an upgrade. It does not report storageInstanceId");
		} else if (storage == null) {
			storage = id;
			// Nothing tells which database this count is from. Without it, the gateway goes back if needed.
			resets = null;
		} else if (!storage.equals(id)) {
			throw new Failure(6,
					"The gateway uses another database, " + (id.isBlank() ? "which it does not name" : id)
							+ " instead of " + storage
							+ ". Its events can differ. Check the channel there before you choose a new position");
		}
	}

	private String checkTail(long until) throws IOException, InterruptedException {
		JsonNode channels = client.call("listChannels", Map.of(), until).path("channels");
		if (!channels.isArray())
			throw new Failure(6, "Invalid channel list");
		for (JsonNode channel : channels) {
			if (opts.channel().equals(channel.path("name").asString(""))) {
				long tail = number(channel, "lastEventSeq");
				if (tail < cursor && countsResets)
					rewind(fetch(0, until));
				if (tail < cursor)
					throw new Divergence("Channel " + opts.channel() + " tail " + tail + " is behind " + cursor
							+ ". Start from the channel's lastEventSeq, never globalLastSeq.");
				return channel.path("coordinatorId").asString("");
			}
		}
		throw new Divergence("Channel absent from authoritative listChannels");
	}

	/**
	 * Goes back if the gateway replaced events that this watcher may have passed. The next poll
	 * reads them from their new place.
	 */
	private boolean rewind(JsonNode page) {
		if (!page.path("historyReset").asBoolean(false))
			return false;
		long start = number(page, "historyResetAfterSeq");
		if (start >= cursor)
			throw new Failure(6, "Inconsistent history reset");
		err.println("watch: another history replaced events, reading again from lastSeq=" + start);
		cursor = emittedThrough = start;
		resets = number(page, "historyResets");
		reset = true;
		resetTruncated |= page.path("historyResetTruncated").asBoolean(false);
		return true;
	}

	private JsonNode fetch(int seconds, long until) throws IOException, InterruptedException {
		Map<String, Object> args = new LinkedHashMap<>();
		args.put("channel", opts.channel());
		args.put("afterSeq", cursor);
		args.put("limit", LIMIT);
		if (!opts.types().isEmpty())
			args.put("eventTypes", opts.types());
		if (legacyNode == null) {
			args.put("includeMessageBodies", false);
			args.put("maxBodyPreviewChars", 0);
			if (opts.relevant()) {
				args.put("relevantToMeOnly", true);
				args.put("agentId", opts.agent());
			}
		}
		if (seconds > 0)
			args.put("timeoutSeconds", seconds);
		if (countsResets && resets != null)
			args.put("knownResets", resets);
		return client.call(seconds > 0 ? "waitForEvents" : "pollEvents", args, until);
	}

	private static long number(JsonNode node, String field) {
		JsonNode n = node.path(field);
		if (!n.isIntegralNumber() || !n.canConvertToLong() || n.asLong() < 0)
			throw new Failure(6, "Invalid event cursor or numeric metadata");
		return n.asLong();
	}

	private static String required(JsonNode node, String field) {
		JsonNode n = node.path(field);
		if (!n.isString() || n.asString().isBlank())
			throw new Failure(6, "Missing gateway or event field");
		return n.asString();
	}

	private List<JsonNode> validate(JsonNode page, String coordinator) {
		JsonNode events = page.path("events");
		long next = number(page, "lastSeq");
		if (!opts.channel().equals(required(page, "channel")) || number(page, "afterSeq") != cursor || next < cursor
				|| !events.isArray() || events.size() > LIMIT || number(page, "count") != events.size())
			throw new Failure(6, "Inconsistent event page");
		long prev = cursor;
		List<JsonNode> accepted = new ArrayList<>();
		for (JsonNode event : events) {
			long seq = number(event, "seq");
			if (seq <= prev || seq > next || !opts.channel().equals(required(event, "channel")))
				throw new Failure(6, "Event outside requested cursor range");
			prev = seq;
			String type = required(event, "type");
			if (legacyNode != null && opts.relevant() && !legacyRelevant(event, type, opts.agent(), coordinator))
				continue;
			if (opts.ignoreSelf() && opts.agent().equals(event.path("actorId").asString("")))
				continue;
			accepted.add(event);
		}
		return accepted;
	}

	// Legacy wait/poll require a joined session for relevantToMeOnly. Filter the public feed instead.
	static boolean legacyRelevant(JsonNode event, String type, String agent, String coordinator) {
		String target = event.path("targetId").asString("");
		if (type.equals("COORDINATOR_CHANGED") || target.equals(agent) || (target.equals("PLAN.md")
				&& (type.equals("DOCUMENT_UPDATED") || type.equals("PERMISSIONS_UPDATED"))))
			return true;
		String role = agent.equals(coordinator) ? "coordinator" : "collaborators";
		// As on a current server: the coordinator hears the operator's unaddressed top-level messages.
		if (agent.equals(coordinator) && type.equals("MESSAGE_POSTED")
				&& "operator".equals(event.path("actorId").asString(""))
				&& event.path("mentions").valueStream().allMatch(m -> "operator".equals(m.asString("")))
				&& event.path("details").path("threadSeq").asLong(0) <= 0
				&& !event.path("housekeeping").asBoolean(false) && !event.path("details").has("carriedOver")
				&& !"TASK".equals(event.path("details").path("kind").asString("")))
			return true;
		for (JsonNode mention : event.path("mentions")) {
			String m = mention.asString("");
			if (m.equalsIgnoreCase(agent) || m.equalsIgnoreCase("all") || m.equalsIgnoreCase(role))
				return true;
		}
		return false;
	}

	private static void display(ObjectNode header, JsonNode source, String key, int max) {
		JsonNode value = source.path(key);
		if (!value.isString())
			return;
		String s = value.asString();
		if (s.codePointCount(0, s.length()) > max) {
			header.put("truncated", true);
			s = s.substring(0, s.offsetByCodePoints(0, max));
		}
		header.put(key, s);
	}

	private ObjectNode batch(long next, List<JsonNode> matches) {
		ObjectNode batch = JSON.createObjectNode();
		batch.put("v", 1).put("clusterId", clusterId).put("channel", opts.channel());
		if (opts.agent() != null)
			batch.put("agentId", opts.agent());
		batch.put("afterSeq", Long.toString(emittedThrough)).put("lastSeq", Long.toString(next));
		if (legacyNode != null)
			batch.put("gatewayNodeId", legacyNode);
		if (resets != null && (resets > 0 || countsResets))
			batch.put("historyResets", Long.toString(resets));
		if (storage != null)
			batch.put("storageInstanceId", storage);
		if (reset)
			batch.put("historyReset", true);
		if (resetTruncated)
			batch.put("historyResetTruncated", true);
		var events = batch.putArray("events");
		for (JsonNode event : matches) {
			ObjectNode h = events.addObject();
			h.put("seq", Long.toString(number(event, "seq"))).put("type", required(event, "type"));
			// Tells events apart that had the same number in different histories.
			display(h, event, "createdAt", 40);
			display(h, event, "actorId", 64);
			display(h, event, "targetId", 96);
			JsonNode details = event.path("details");
			// Only what the server says. An older one says nothing, and nothing is checked here.
			JsonNode verified = details.path("operatorVerified");
			if ("operator".equals(event.path("actorId").asString("")) && verified.isBoolean())
				h.put("operatorVerified", verified.asBoolean());
			display(h, details, "kind", 36);
			display(h, details, "subject", 128);
			if (details.path("threadSeq").isIntegralNumber())
				h.put("threadSeq", Long.toString(number(details, "threadSeq")));
			var mentioned = h.putArray("mentions");
			for (JsonNode m : event.path("mentions")) {
				if (mentioned.size() >= 8 || !m.isString() || m.asString().length() > 64) {
					h.put("truncated", true);
					break;
				}
				mentioned.add(m.asString());
			}
		}
		byte[] bytes = JSON.writeValueAsBytes(batch);
		if (bytes.length >= 2048) {
			for (JsonNode h : events) {
				ObjectNode obj = (ObjectNode) h;
				obj.remove("subject");
				obj.remove("targetId");
				obj.remove("mentions");
				obj.put("truncated", true);
			}
			bytes = JSON.writeValueAsBytes(batch);
		}
		if (bytes.length >= 2048)
			throw new Failure(6, "Cannot fit required event IDs in one batch");
		return batch;
	}

	private static boolean print(ObjectNode batch, PrintStream out) {
		if (batch == null)
			return true;
		byte[] bytes = JSON.writeValueAsBytes(batch);
		out.write(bytes, 0, bytes.length);
		out.write('\n');
		out.flush();
		if (out.checkError())
			throw new Failure(7, "Cannot write watch output");
		return true;
	}
}
