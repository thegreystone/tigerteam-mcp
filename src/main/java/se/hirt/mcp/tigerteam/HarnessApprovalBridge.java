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
import java.nio.charset.StandardCharsets;
import java.nio.file.DirectoryStream;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.time.Instant;

import io.quarkus.runtime.ShutdownEvent;
import io.quarkus.runtime.StartupEvent;
import io.quarkus.vertx.http.HttpServer;
import io.quarkus.vertx.http.HttpServerStart;
import io.vertx.ext.web.Router;
import io.vertx.ext.web.RoutingContext;
import io.vertx.ext.web.handler.BodyHandler;
import jakarta.enterprise.context.ApplicationScoped;
import jakarta.enterprise.event.Observes;
import jakarta.enterprise.event.ObservesAsync;
import jakarta.enterprise.inject.Instance;
import jakarta.inject.Inject;
import org.jboss.logging.Logger;

import se.hirt.mcp.tigerteam.TigerTeamModel.ApprovalDecision;
import tools.jackson.core.JacksonException;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.node.ObjectNode;

/**
 * Lets the approval hook of a harness reach the server that holds the session of its agent. A hook
 * is a process of its own without a session, so it proves with a key file that it belongs to the
 * same user. The key opens nothing but the two routes here, and they exist only on the loopback
 * listener. See {@link TigerTeamApprovalHook} for the other end.
 */
@ApplicationScoped
class HarnessApprovalBridge {
	static final String SESSION = "/api/harness/v1/session", DECIDE = "/api/harness/v1/decide";
	static final String HEADER_RESPONSE_SIG = "X-TigerTeam-Response-Sig";
	static final int MAX_WAIT_SECONDS = 3600;
	private static final int MAX_BODY = 1024 * 1024;
	private static final String OTHER_CLUSTER = "This server does not belong to the cluster of the watcher";
	private static final Logger LOG = Logger.getLogger(HarnessApprovalBridge.class);

	@Inject
	TigerTeamStore store;
	@Inject
	TigerTeamEventHub eventHub;
	@Inject
	TigerTeamClusterService cluster;
	@Inject
	Instance<HttpServer> httpServer;

	private final TigerTeamTlsAndAuth.ReplayGuard replays = new TigerTeamTlsAndAuth.ReplayGuard();
	private volatile String key;
	private volatile boolean published;
	private boolean stopped, warned;

	// ── Files ──────────────────────────────────────────────────────────────

	/** The name of a node's files, without the ending. */
	static Path runFile(Path dataDir, String nodeId) {
		return dataDir.resolve("run").resolve(nodeId.replaceAll("[^A-Za-z0-9._-]", "_"));
	}

	private static Path with(Path base, String ending) {
		return base.resolveSibling(base.getFileName() + ending);
	}

	/** In milliseconds, or 0 if the system does not tell. */
	static long startedAt(ProcessHandle process) {
		return process.info().startInstant().map(Instant::toEpochMilli).orElse(0L);
	}

	/**
	 * Whether that very process still runs, and not another one with its number. Also true if the
	 * system does not tell the start time. Then only a signed answer proves that it is the same
	 * one.
	 */
	static boolean running(long pid, long startedAt) {
		var process = ProcessHandle.of(pid).filter(ProcessHandle::isAlive).orElse(null);
		if (process == null)
			return false;
		long now = startedAt(process);
		// Linux calculates the time from the clock, so it can move a little.
		return now == 0 || startedAt == 0 || Math.abs(now - startedAt) <= 2000;
	}

	/**
	 * The event below arrives some time after the port has opened. A hook looks for the files as
	 * soon as its agent has a session, so a session comes after them.
	 */
	void onStart(
		@Observes
		StartupEvent event) {
		eventHub.beforeSession(() -> {
			if (!published)
				publish(httpServer.get().getPort());
		});
	}

	void onHttpServerStart(
		@ObservesAsync
		HttpServerStart start) {
		publish(httpServer.get().getPort());
	}

	/** Writes both files once. The address comes last, because hooks look for it. */
	synchronized void publish(int port) {
		if (published || stopped || port <= 0)
			return;
		Path base = runFile(store.dataDirPath(), cluster.nodeId());
		try {
			CodexDeliveryState.privateDirectory(base.getParent());
			removeStale(base.getParent());
			String fresh = TigerTeamTlsAndAuth.randomHex(32);
			write(with(base, ".key"), fresh);
			key = fresh;
			ProcessHandle me = ProcessHandle.current();
			ObjectNode doc = ApprovalAction.EXACT.createObjectNode().put("v", 1).put("nodeId", cluster.nodeId())
					.put("pid", me.pid()).put("startedAt", startedAt(me)).put("url", "http://127.0.0.1:" + port);
			write(with(base, ".json"), doc.toString());
			published = true;
		} catch (IOException | RuntimeException e) {
			if (!warned)
				LOG.warnf("Approval hooks cannot reach this server, because %s is not usable: %s", base.getParent(),
						e.getMessage());
			warned = true;
		}
	}

	private static void write(Path file, String content) throws IOException {
		Path tmp = CodexDeliveryState.scratch(file);
		try {
			Files.writeString(tmp, content);
			Files.move(tmp, file, StandardCopyOption.ATOMIC_MOVE);
		} finally {
			Files.deleteIfExists(tmp);
		}
	}

	/** Files of processes that ended without a shutdown. */
	private static void removeStale(Path dir) throws IOException {
		try (DirectoryStream<Path> files = Files.newDirectoryStream(dir, "*.json")) {
			for (Path file : files) {
				try {
					JsonNode doc = ApprovalAction.EXACT.readTree(Files.readString(file));
					if (!doc.path("pid").isIntegralNumber()
							|| running(doc.path("pid").asLong(), doc.path("startedAt").asLong(0)))
						continue;
					String name = file.getFileName().toString();
					Files.deleteIfExists(file.resolveSibling(name.substring(0, name.length() - 5) + ".key"));
					Files.deleteIfExists(file);
				} catch (IOException | JacksonException e) {
					LOG.debugf("Could not clean up %s: %s", file, e.getMessage());
				}
			}
		}
	}

	void onStop(
		@Observes
		ShutdownEvent event) {
		unpublish();
	}

	synchronized void unpublish() {
		stopped = true;
		key = null;
		if (!published)
			return;
		published = false;
		Path base = runFile(store.dataDirPath(), cluster.nodeId());
		try {
			Files.deleteIfExists(with(base, ".json"));
			Files.deleteIfExists(with(base, ".key"));
		} catch (IOException e) {
			LOG.debugf("Could not remove %s: %s", base, e.getMessage());
		}
	}

	// ── Signatures ─────────────────────────────────────────────────────────

	static String requestSignature(String key, String nodeId, String path, String ts, String nonce, byte[] body) {
		return TigerTeamTlsAndAuth.computeRequestSignature(key, "harness-v1:" + nodeId, "POST", path, ts, nonce,
				TigerTeamTlsAndAuth.sha256Hex(body));
	}

	/** Ties the answer to one request, so the hook knows that the owner of the key gave it. */
	static String responseSignature(String key, String nodeId, String nonce, byte[] body) {
		return TigerTeamTlsAndAuth.hmacSha256Hex(key,
				"RES\nharness-v1:" + nodeId + "\n" + nonce + "\n" + TigerTeamTlsAndAuth.sha256Hex(body));
	}

	// ── Routes ─────────────────────────────────────────────────────────────

	void registerRoutes(
		@Observes
		Router router) {
		router.post(SESSION).handler(BodyHandler.create(false).setBodyLimit(MAX_BODY)).handler(ctx -> {
			JsonNode request = authorized(ctx);
			if (request == null)
				return;
			var context = ctx.vertx().getOrCreateContext();
			// The cluster can be busy with an election, and its ID comes from the database.
			Thread.startVirtualThread(() -> {
				ObjectNode answer = sessions(text(request, "channel"), text(request, "agentId"));
				context.runOnContext(ignored -> reply(ctx, answer));
			});
		});
		router.post(DECIDE).handler(BodyHandler.create(false).setBodyLimit(MAX_BODY)).handler(ctx -> {
			JsonNode request = authorized(ctx);
			if (request == null)
				return;
			var context = ctx.vertx().getOrCreateContext();
			// This can wait for minutes, so it gets a thread of its own instead of a worker.
			Thread waiting = Thread.startVirtualThread(() -> {
				ApprovalDecision decision = decide(request);
				context.runOnContext(
						ignored -> reply(ctx, ApprovalAction.EXACT.createObjectNode().put("result", decision.result())
								.put("approvalId", decision.approvalId()).put("reason", decision.reason())));
			});
			ctx.response().closeHandler(closed -> Thread.startVirtualThread(() -> endWait(waiting)));
			if (ctx.response().closed())
				Thread.startVirtualThread(() -> endWait(waiting));
		});
	}

	/**
	 * Ends the wait for a hook that has ended. A grant would be used up although nobody runs the
	 * call. Only the wait itself is interrupted: a call to the Hub waits without a time limit, and
	 * an interrupted one would look like a failure of the Hub.
	 */
	static void endWait(Thread waiting) {
		try {
			while (waiting.isAlive()) {
				if (waiting.getState() == Thread.State.TIMED_WAITING) {
					waiting.interrupt();
					return;
				}
				Thread.sleep(10);
			}
		} catch (InterruptedException e) {
			Thread.currentThread().interrupt();
		}
	}

	/** Returns the request, or null after a refusal. */
	private JsonNode authorized(RoutingContext ctx) {
		var request = ctx.request();
		String host = request.getHeader("Host");
		if (request.getHeader("Origin") != null || request.getHeader("Sec-Fetch-Site") != null
				|| !TigerTeamClusterService.isDirectLoopbackRequest(ctx) || host == null
				|| !TigerTeamTlsAndAuth.isLoopbackHost(OperatorWebConsole.extractHostPart(host)))
			return refuse(ctx, 403, "Only for approval hooks on this machine");
		String secret = key, ts = request.getHeader(TigerTeamTlsAndAuth.HEADER_AUTH_TS),
				nonce = request.getHeader(TigerTeamTlsAndAuth.HEADER_AUTH_NONCE),
				signature = request.getHeader(TigerTeamTlsAndAuth.HEADER_AUTH_SIG);
		byte[] body = ctx.body() == null || ctx.body().buffer() == null ? new byte[0] : ctx.body().buffer().getBytes();
		if (secret == null || ts == null || !ts.matches("[0-9]{1,12}") || nonce == null
				|| !TigerTeamTlsAndAuth.constantTimeEquals(
						requestSignature(secret, cluster.nodeId(), request.path(), ts, nonce, body), signature)
				|| !replays.verifyTimestampAndRecordNonce(Long.parseLong(ts), nonce, Instant.now().getEpochSecond(),
						() -> {
						}))
			return refuse(ctx, 401, "The signature is not valid");
		try {
			JsonNode parsed = ApprovalAction.EXACT.readTree(body);
			if (parsed.isObject())
				return parsed;
		} catch (JacksonException ignored) {
		}
		return refuse(ctx, 400, "The request is not a JSON object");
	}

	private static JsonNode refuse(RoutingContext ctx, int status, String error) {
		ctx.response().setStatusCode(status).putHeader("Content-Type", "application/json")
				.end(ApprovalAction.EXACT.createObjectNode().put("error", error).toString());
		return null;
	}

	private void reply(RoutingContext ctx, ObjectNode answer) {
		String secret = key;
		if (ctx.response().closed() || ctx.response().ended())
			return;
		if (secret == null) {
			refuse(ctx, 503, "The server is stopping");
			return;
		}
		byte[] body = answer.toString().getBytes(StandardCharsets.UTF_8);
		ctx.response().putHeader("Content-Type", "application/json")
				.putHeader(HEADER_RESPONSE_SIG,
						responseSignature(secret, cluster.nodeId(),
								ctx.request().getHeader(TigerTeamTlsAndAuth.HEADER_AUTH_NONCE), body))
				.end(io.vertx.core.buffer.Buffer.buffer(body));
	}

	private static String text(JsonNode node, String field) {
		return node.path(field).asString("");
	}

	/** The live sessions of this process. An empty name means any. */
	private ObjectNode sessions(String channel, String agent) {
		// Null as long as this server has not joined a cluster.
		ObjectNode answer = ApprovalAction.EXACT.createObjectNode().put("clusterId", cluster.adoptedClusterId());
		var list = answer.putArray("sessions");
		for (var session : eventHub.activeLocalSessions())
			if ((channel.isEmpty() || channel.equals(session.channel()))
					&& (agent.isEmpty() || agent.equals(session.agentId())))
				list.addObject().put("channel", session.channel()).put("agentId", session.agentId());
		return answer;
	}

	/** One call of the hook is one call here, so that it keeps its session and its request. */
	ApprovalDecision decide(JsonNode request) {
		String channel = text(request, "channel"), agent = text(request, "agentId");
		try {
			if (!eventHub.hasBoundSession(channel, agent))
				return unavailable("This server has no live session of the agent");
			if (inOtherCluster(request))
				return unavailable(OTHER_CLUSTER);
			var decision = cluster.decideAction(channel, agent, text(request, "harness"), text(request, "tool"),
					text(request, "cwd"), text(request, "input"), text(request, "reason"),
					Math.clamp(request.path("waitSeconds").asInt(0), 0, MAX_WAIT_SECONDS));
			// Clusters can merge during the wait.
			return inOtherCluster(request) ? unavailable(OTHER_CLUSTER) : decision;
		} catch (RuntimeException e) {
			return unavailable("No decision is possible at the moment: " + e.getMessage());
		}
	}

	/** Codex names the cluster that its watcher is bound to. The hook names none. */
	private boolean inOtherCluster(JsonNode request) {
		return request.has("clusterId") && !text(request, "clusterId").equals(cluster.adoptedClusterId());
	}

	private static ApprovalDecision unavailable(String reason) {
		return new ApprovalDecision("UNAVAILABLE", "", reason);
	}
}
