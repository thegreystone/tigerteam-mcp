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

import tools.jackson.core.type.TypeReference;
import tools.jackson.databind.ObjectMapper;
import io.vertx.core.http.HttpServerResponse;
import io.vertx.ext.web.Router;
import io.vertx.ext.web.RoutingContext;
import io.vertx.ext.web.handler.BodyHandler;
import jakarta.enterprise.context.ApplicationScoped;
import jakarta.enterprise.event.Observes;
import jakarta.inject.Inject;
import se.hirt.mcp.tigerteam.TigerTeamModel.AgentInfo;
import se.hirt.mcp.tigerteam.TigerTeamModel.ChannelEvent;
import se.hirt.mcp.tigerteam.TigerTeamModel.ChannelState;
import se.hirt.mcp.tigerteam.TigerTeamModel.ChannelSummary;
import se.hirt.mcp.tigerteam.TigerTeamModel.DocumentSnapshot;
import se.hirt.mcp.tigerteam.TigerTeamModel.DocumentSummary;
import se.hirt.mcp.tigerteam.TigerTeamModel.ThreadSummary;
import se.hirt.mcp.tigerteam.TigerTeamModel.ThreadView;

import java.net.URI;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Base64;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Optional;

/**
 * Lightweight zero-dependency localhost Operator Console ({@code http://127.0.0.1:8089/}) and REST
 * + SSE API allowing the user to monitor channels live, reassign the {@code COORDINATOR} role at
 * any time, inspect or edit {@code PLAN.md} and channel documents, and send directives to all
 * connected agent harnesses.
 * <p>
 * Security boundary: strictly gated to direct loopback connections (with DNS-rebinding {@code Host}
 * and browser {@code Origin}/{@code Sec-Fetch-Site} CSRF checks), or authenticated via
 * {@code TIGERTEAM_OPERATOR_TOKEN} when configured. Cluster tokens ({@code TIGERTEAM_AUTH_TOKEN})
 * never grant operator privileges.
 */
@ApplicationScoped
public class OperatorWebConsole {

	private static final TypeReference<Map<String, Object>> JSON_MAP = new TypeReference<>() {
	};

	public record OperatorAuthDecision(boolean allowed, int statusCode, String reason, boolean challengeBasicAuth) {
		public static OperatorAuthDecision ok() {
			return new OperatorAuthDecision(true, 200, null, false);
		}
	}

	@Inject
	TigerTeamConfig config;

	@Inject
	TigerTeamStore store;

	@Inject
	TigerTeamClusterService cluster;

	@Inject
	TigerTeamEventHub eventHub;

	@Inject
	ObjectMapper mapper;

	void registerRoutes(
		@Observes
		Router router) {
		BodyHandler bodyHandler = BodyHandler.create().setBodyLimit(4L * 1024L * 1024L);

		router.get("/").handler(ctx -> {
			if (!authorizeOperator(ctx, false)) {
				return;
			}
			ctx.response().putHeader("Content-Type", "text/html; charset=utf-8").putHeader("X-Frame-Options", "DENY")
					.putHeader("X-Content-Type-Options", "nosniff")
					.putHeader("Content-Security-Policy",
							"default-src 'self'; style-src 'unsafe-inline'; script-src 'unsafe-inline'; connect-src 'self'; frame-ancestors 'none'")
					.end(INDEX_HTML);
		});

		router.get("/api/channels").handler(ctx -> {
			if (!authorizeOperator(ctx, false)) {
				return;
			}
			runBlocking(ctx, () -> {
				List<ChannelSummary> channels = store.listChannels();
				writeJson(ctx, 200, Map.of("channels", channels, "cluster", cluster.getClusterStatus()));
			});
		});

		router.get("/api/agents").handler(ctx -> {
			if (!authorizeOperator(ctx, false)) {
				return;
			}
			runBlocking(ctx, () -> {
				String channel = ctx.request().getParam("channel");
				String role = ctx.request().getParam("role");
				String os = ctx.request().getParam("os");
				String arch = ctx.request().getParam("arch");
				String harness = ctx.request().getParam("harness");
				String model = ctx.request().getParam("model");
				List<AgentInfo> agents = cluster.listAgents(channel, role, os, arch, harness, model);
				writeJson(ctx, 200, Map.of("count", agents.size(), "agents", agents));
			});
		});

		router.post("/api/channels").handler(bodyHandler).handler(ctx -> {
			if (!authorizeOperator(ctx, true)) {
				return;
			}
			runBlocking(ctx, () -> {
				requireLocalHubForOperatorWrite();
				Map<String, Object> body = parseBody(ctx);
				ChannelSummary created = store.createChannel(str(body.get("channel")), str(body.get("description")),
						TigerTeamModel.OPERATOR_ACTOR, str(body.get("initialPlan")));
				writeJson(ctx, 200, created);
			});
		});

		router.get("/api/channels/:channel").handler(ctx -> {
			if (!authorizeOperator(ctx, false)) {
				return;
			}
			runBlocking(ctx, () -> {
				String channel = ctx.pathParam("channel");
				ChannelState state = store.getChannelState(channel, TigerTeamModel.OPERATOR_ACTOR, 60);
				writeJson(ctx, 200, state);
			});
		});

		router.post("/api/channels/:channel/coordinator").handler(bodyHandler).handler(ctx -> {
			if (!authorizeOperator(ctx, true)) {
				return;
			}
			runBlocking(ctx, () -> {
				requireLocalHubForOperatorWrite();
				String channel = ctx.pathParam("channel");
				Map<String, Object> body = parseBody(ctx);
				ChannelState state = store.setCoordinator(channel, str(body.get("agentId")),
						TigerTeamModel.OPERATOR_ACTOR, str(body.get("reason")));
				writeJson(ctx, 200, state);
			});
		});

		router.post("/api/channels/:channel/members/:agentId/reset-session").handler(bodyHandler).handler(ctx -> {
			if (!authorizeOperator(ctx, true)) {
				return;
			}
			runBlocking(ctx, () -> {
				requireLocalHubForOperatorWrite();
				String channel = ctx.pathParam("channel");
				String targetAgentId = ctx.pathParam("agentId");
				Map<String, Object> body = parseBody(ctx);
				eventHub.unbindAgentSession(channel, targetAgentId);
				var reset = store.resetMemberSessionToken(channel, targetAgentId, TigerTeamModel.OPERATOR_ACTOR,
						str(body.get("reason")));
				writeJson(ctx, 200, reset);
			});
		});

		router.post("/api/channels/:channel/locks/force-release").handler(bodyHandler).handler(ctx -> {
			if (!authorizeOperator(ctx, true)) {
				return;
			}
			runBlocking(ctx, () -> {
				requireLocalHubForOperatorWrite();
				String channel = ctx.pathParam("channel");
				Map<String, Object> body = parseBody(ctx);
				var released = store.forceReleaseLock(channel, str(body.get("lockKey")), TigerTeamModel.OPERATOR_ACTOR,
						str(body.get("reason")));
				writeJson(ctx, 200, released);
			});
		});

		router.get("/api/channels/:channel/docs").handler(ctx -> {
			if (!authorizeOperator(ctx, false)) {
				return;
			}
			runBlocking(ctx, () -> {
				String channel = ctx.pathParam("channel");
				String docName = ctx.request().getParam("name");
				if (docName == null || docName.isBlank()) {
					writeJson(ctx, 200, store.listDocuments(channel, TigerTeamModel.OPERATOR_ACTOR));
				} else {
					DocumentSnapshot snap = store.readDocument(channel, docName, TigerTeamModel.OPERATOR_ACTOR, null);
					writeJson(ctx, 200, snap);
				}
			});
		});

		router.put("/api/channels/:channel/docs").handler(bodyHandler).handler(ctx -> {
			if (!authorizeOperator(ctx, true)) {
				return;
			}
			runBlocking(ctx, () -> {
				requireLocalHubForOperatorWrite();
				String channel = ctx.pathParam("channel");
				Map<String, Object> body = parseBody(ctx);
				Long expectedVersion = body.get("expectedVersion") instanceof Number n ? n.longValue() : null;
				DocumentSummary saved = store.writeDocument(channel, str(body.get("name")),
						TigerTeamModel.OPERATOR_ACTOR,
						body.get("content") != null ? body.get("content").toString() : "", expectedVersion,
						str(body.get("summary")), str(body.get("coordinatorAccess")),
						str(body.get("collaboratorAccess")), null);
				writeJson(ctx, 200, saved);
			});
		});

		router.post("/api/channels/:channel/messages").handler(bodyHandler).handler(ctx -> {
			if (!authorizeOperator(ctx, true)) {
				return;
			}
			runBlocking(ctx, () -> {
				requireLocalHubForOperatorWrite();
				String channel = ctx.pathParam("channel");
				Map<String, Object> body = parseBody(ctx);
				Long replyToSeq = parseOptionalPositiveLongField(body.get("replyToSeq"), "replyToSeq");
				Boolean broadcast = parseOptionalBooleanField(body.get("broadcast"), "broadcast");
				List<String> mentions = parseOptionalMentionsField(body.get("mentions"));
				String rawKind = str(body.get("kind"));
				String effectiveKind = (rawKind != null && !rawKind.isBlank()) ? rawKind
						: (replyToSeq != null ? "COMMENT" : "DIRECTIVE");
				ChannelEvent ev = store.postMessage(channel, TigerTeamModel.OPERATOR_ACTOR, effectiveKind,
						str(body.get("subject")), str(body.get("body")), mentions, replyToSeq, broadcast);
				writeJson(ctx, 200, ev);
			});
		});

		router.get("/api/channels/:channel/threads").handler(ctx -> {
			if (!authorizeOperator(ctx, false)) {
				return;
			}
			runBlocking(ctx, () -> {
				String channel = ctx.pathParam("channel");
				List<ThreadSummary> threads = store.listThreadSummaries(channel);
				writeJson(ctx, 200, Map.of("channel", TigerTeamStore.normalizeChannelName(channel), "count",
						threads.size(), "threads", threads));
			});
		});

		router.get("/api/channels/:channel/threads/:threadSeq").handler(ctx -> {
			if (!authorizeOperator(ctx, false)) {
				return;
			}
			runBlocking(ctx, () -> {
				String channel = ctx.pathParam("channel");
				long threadSeq = parsePositiveLongParam(ctx.pathParam("threadSeq"), "threadSeq");
				long afterSeq = parseNonNegativeLongParam(ctx.request().getParam("afterSeq"), "afterSeq", 0L);
				int limit = parsePositiveBoundedIntParam(ctx.request().getParam("limit"), "limit", 200, 500);
				ThreadView view = store.getThread(channel, threadSeq, afterSeq, limit);
				writeJson(ctx, 200, view);
			});
		});

		router.get("/api/events/stream").handler(this::handleSseStream);
	}

	private void handleSseStream(RoutingContext ctx) {
		if (!authorizeOperator(ctx, false)) {
			return;
		}
		String channelFilter = ctx.request().getParam("channel");
		HttpServerResponse resp = ctx.response();
		resp.setChunked(true);
		resp.putHeader("Content-Type", "text/event-stream; charset=utf-8");
		resp.putHeader("Cache-Control", "no-cache");
		resp.write(": connected\n\n");

		Runnable unsubscribe = eventHub.subscribeSse(ev -> {
			if (channelFilter != null && !channelFilter.isBlank()
					&& !ev.channel().equalsIgnoreCase(channelFilter.trim())) {
				return;
			}
			if (resp.closed()) {
				return;
			}
			try {
				String payload = mapper.writeValueAsString(ev);
				resp.write("id: " + ev.seq() + "\nevent: tigerteam\ndata: " + payload + "\n\n");
			} catch (Exception ignored) {
			}
		});
		resp.closeHandler(v -> unsubscribe.run());
		resp.exceptionHandler(t -> unsubscribe.run());
	}

	private boolean authorizeOperator(RoutingContext ctx, boolean stateChanging) {
		String remoteIp = ctx.request().remoteAddress() != null ? ctx.request().remoteAddress().hostAddress() : null;
		Optional<String> configuredOpToken = config.operatorToken().map(String::trim).filter(s -> !s.isEmpty());
		OperatorAuthDecision decision = evaluateOperatorAccess(remoteIp, ctx.request().getHeader("Host"),
				ctx.request().getHeader("Origin"), ctx.request().getHeader("Sec-Fetch-Site"),
				ctx.request().getHeader("Content-Type"), ctx.request().getHeader("Authorization"),
				ctx.request().getHeader("X-TigerTeam-Operator-Token"), ctx.request().getHeader("X-Forwarded-For"),
				ctx.request().getHeader("Forwarded"), configuredOpToken.orElse(null), stateChanging);
		if (decision.allowed()) {
			return true;
		}
		if (decision.challengeBasicAuth()) {
			ctx.response().putHeader("WWW-Authenticate", "Basic realm=\"TigerTeam MCP Operator\"");
		}
		writeJson(ctx, decision.statusCode(), Map.of("error", decision.reason()));
		return false;
	}

	static OperatorAuthDecision evaluateOperatorAccess(
		String remoteHostAddress, String hostHeader, String originHeader, String secFetchSiteHeader,
		String contentTypeHeader, String authorizationHeader, String operatorTokenHeader, String xForwardedFor,
		String forwarded, String configuredOperatorToken, boolean stateChanging) {
		boolean tokenConfigured = configuredOperatorToken != null && !configuredOperatorToken.isBlank();
		boolean tokenValid = tokenConfigured
				&& matchesOperatorCredentials(configuredOperatorToken.trim(), authorizationHeader, operatorTokenHeader);

		if (tokenConfigured && !tokenValid) {
			return new OperatorAuthDecision(false, 401, "Operator authentication required (TIGERTEAM_OPERATOR_TOKEN)",
					true);
		}

		if (!tokenValid) {
			if (!TigerTeamTlsAndAuth.isLoopbackHost(remoteHostAddress)) {
				return new OperatorAuthDecision(false, 403,
						"Operator Console is restricted to localhost loopback connections", false);
			}
			if ((xForwardedFor != null && !xForwardedFor.isBlank()) || (forwarded != null && !forwarded.isBlank())) {
				return new OperatorAuthDecision(false, 403,
						"Proxied requests to Operator Console require TIGERTEAM_OPERATOR_TOKEN", false);
			}
			if (hostHeader == null || !TigerTeamTlsAndAuth.isLoopbackHost(extractHostPart(hostHeader))) {
				return new OperatorAuthDecision(false, 403,
						"Rejected non-loopback Host header on Operator Console (DNS-rebinding protection)", false);
			}
		}

		if (stateChanging) {
			if (contentTypeHeader == null
					|| !contentTypeHeader.trim().toLowerCase(Locale.ROOT).startsWith("application/json")) {
				return new OperatorAuthDecision(false, 415,
						"Operator state-changing endpoints require Content-Type: application/json", false);
			}
			if (!tokenValid) {
				if (originHeader != null && !originHeader.isBlank()) {
					if ("null".equalsIgnoreCase(originHeader.trim()) || !isLoopbackOrigin(originHeader)) {
						return new OperatorAuthDecision(false, 403, "Cross-origin request to Operator Console rejected",
								false);
					}
				}
				if (secFetchSiteHeader != null && !secFetchSiteHeader.isBlank()) {
					String sfs = secFetchSiteHeader.trim().toLowerCase(Locale.ROOT);
					if (!"same-origin".equals(sfs) && !"none".equals(sfs)) {
						return new OperatorAuthDecision(false, 403,
								"Cross-site browser request to Operator Console rejected", false);
					}
				}
			}
		}
		return OperatorAuthDecision.ok();
	}

	private static boolean matchesOperatorCredentials(
		String expectedToken, String authorizationHeader, String customHeader) {
		if (customHeader != null && TigerTeamTlsAndAuth.constantTimeEquals(expectedToken, customHeader.trim())) {
			return true;
		}
		if (authorizationHeader == null || authorizationHeader.isBlank()) {
			return false;
		}
		String trimmed = authorizationHeader.trim();
		if (trimmed.regionMatches(true, 0, "Bearer ", 0, 7)) {
			String candidate = trimmed.substring(7).trim();
			return TigerTeamTlsAndAuth.constantTimeEquals(expectedToken, candidate);
		}
		if (trimmed.regionMatches(true, 0, "Basic ", 0, 6)) {
			try {
				byte[] decoded = Base64.getDecoder().decode(trimmed.substring(6).trim());
				String creds = new String(decoded, StandardCharsets.UTF_8);
				int colon = creds.indexOf(':');
				String password = colon >= 0 ? creds.substring(colon + 1) : creds;
				return TigerTeamTlsAndAuth.constantTimeEquals(expectedToken, password);
			} catch (IllegalArgumentException ignored) {
				return false;
			}
		}
		return false;
	}

	private static boolean isLoopbackOrigin(String origin) {
		try {
			URI uri = URI.create(origin.trim());
			return TigerTeamTlsAndAuth.isLoopbackHost(uri.getHost());
		} catch (Exception e) {
			return false;
		}
	}

	private void requireLocalHubForOperatorWrite() {
		if (cluster.mode() != TigerTeamModel.ClusterMode.HUB) {
			throw new IllegalStateException(
					"This node is a SPOKE; perform operator mutations on the active Hub console ("
							+ cluster.activeHubUrl() + ")");
		}
	}

	static String extractHostPart(String rawHostHeader) {
		String h = rawHostHeader.trim();
		if (h.startsWith("[")) {
			int close = h.indexOf(']');
			return close > 0 ? h.substring(1, close) : h;
		}
		int colon = h.indexOf(':');
		return colon >= 0 ? h.substring(0, colon) : h;
	}

	private void runBlocking(RoutingContext ctx, ThrowingRunnable action) {
		ctx.vertx().executeBlocking(() -> {
			action.run();
			return null;
		}).onFailure(err -> {
			int status = (err instanceof IllegalArgumentException) ? 400
					: (err instanceof SecurityException) ? 403 : (err instanceof IllegalStateException) ? 409 : 500;
			writeJson(ctx, status, Map.of("error", err.getMessage() != null ? err.getMessage() : err.toString()));
		});
	}

	private Map<String, Object> parseBody(RoutingContext ctx) throws Exception {
		String raw = ctx.body() != null ? ctx.body().asString() : null;
		if (raw == null || raw.isBlank()) {
			return Map.of();
		}
		return mapper.readValue(raw, JSON_MAP);
	}

	private void writeJson(RoutingContext ctx, int status, Object payload) {
		if (ctx.response().ended()) {
			return;
		}
		try {
			String json = mapper.writeValueAsString(payload);
			ctx.response().setStatusCode(status).putHeader("Content-Type", "application/json; charset=utf-8").end(json);
		} catch (Exception e) {
			ctx.response().setStatusCode(500).end("{\"error\":\"serialization failed\"}");
		}
	}

	private static String str(Object o) {
		return o == null ? null : o.toString();
	}

	private static Long parseOptionalPositiveLongField(Object raw, String fieldName) {
		if (raw == null) {
			return null;
		}
		if (raw instanceof Number n) {
			if (raw instanceof Double || raw instanceof Float) {
				double d = n.doubleValue();
				if (!Double.isFinite(d) || d != Math.rint(d)) {
					throw new IllegalArgumentException(fieldName + " must be a positive integer");
				}
			}
			long v = n.longValue();
			if (v <= 0L) {
				throw new IllegalArgumentException(fieldName + " must be positive");
			}
			return v;
		}
		String s = raw.toString().trim();
		if (s.isEmpty()) {
			return null;
		}
		return parsePositiveLongParam(s, fieldName);
	}

	private static Boolean parseOptionalBooleanField(Object raw, String fieldName) {
		if (raw == null) {
			return Boolean.FALSE;
		}
		if (raw instanceof Boolean b) {
			return b;
		}
		String s = raw.toString().trim();
		if (s.isEmpty()) {
			return Boolean.FALSE;
		}
		if ("true".equalsIgnoreCase(s)) {
			return Boolean.TRUE;
		}
		if ("false".equalsIgnoreCase(s)) {
			return Boolean.FALSE;
		}
		throw new IllegalArgumentException(fieldName + " must be a boolean");
	}

	private static List<String> parseOptionalMentionsField(Object raw) {
		if (raw == null) {
			return List.of();
		}
		if (raw instanceof List<?> list) {
			List<String> out = new ArrayList<>(list.size());
			for (Object item : list) {
				if (item != null && !item.toString().isBlank()) {
					out.add(item.toString().trim());
				}
			}
			return out;
		}
		String s = raw.toString().trim();
		if (s.isEmpty()) {
			return List.of();
		}
		List<String> out = new ArrayList<>();
		for (String part : s.split(",")) {
			if (!part.isBlank()) {
				out.add(part.trim());
			}
		}
		return out;
	}

	private static long parsePositiveLongParam(String raw, String paramName) {
		if (raw == null || raw.isBlank()) {
			throw new IllegalArgumentException(paramName + " is required");
		}
		try {
			long v = Long.parseLong(raw.trim());
			if (v <= 0L) {
				throw new IllegalArgumentException(paramName + " must be positive");
			}
			return v;
		} catch (NumberFormatException e) {
			throw new IllegalArgumentException(paramName + " must be a valid integer");
		}
	}

	private static long parseNonNegativeLongParam(String raw, String paramName, long defaultValue) {
		if (raw == null || raw.isBlank()) {
			return defaultValue;
		}
		try {
			long v = Long.parseLong(raw.trim());
			if (v < 0L) {
				throw new IllegalArgumentException(paramName + " cannot be negative");
			}
			return v;
		} catch (NumberFormatException e) {
			throw new IllegalArgumentException(paramName + " must be a valid integer");
		}
	}

	private static int parsePositiveBoundedIntParam(String raw, String paramName, int defaultValue, int maxValue) {
		if (raw == null || raw.isBlank()) {
			return defaultValue;
		}
		try {
			int v = Integer.parseInt(raw.trim());
			if (v <= 0) {
				throw new IllegalArgumentException(paramName + " must be positive");
			}
			return Math.min(maxValue, v);
		} catch (NumberFormatException e) {
			throw new IllegalArgumentException(paramName + " must be a valid integer");
		}
	}

	@FunctionalInterface
	private interface ThrowingRunnable {
		void run() throws Exception;
	}

	static String consoleIndexHtml() {
		return INDEX_HTML;
	}

	private static final String INDEX_HTML = """
			<!DOCTYPE html>
			<html lang="en">
			<head>
			<meta charset="UTF-8">
			<title>TigerTeam MCP — Live Operator Console</title>
			<style>
			  :root { --bg:#0f1419; --panel:#18202a; --border:#2a3748; --fg:#e6edf3; --muted:#8b949e; --accent:#58a6ff; --coord:#d29922; --ok:#3fb950; --warn:#f0883e; }
			  * { box-sizing:border-box; }
			  body { margin:0; font-family:system-ui,-apple-system,Segoe UI,sans-serif; background:var(--bg); color:var(--fg); display:grid; grid-template-columns:250px 1fr 420px; height:100vh; }
			  aside, main, section { padding:14px; overflow:auto; border-right:1px solid var(--border); }
			  section { border-right:none; display:flex; flex-direction:column; gap:10px; }
			  h2, h3 { margin:0 0 10px; font-size:15px; }
			  button { background:#212c3b; color:var(--fg); border:1px solid var(--border); border-radius:6px; padding:5px 10px; cursor:pointer; font-size:12px; }
			  button:hover { border-color:var(--accent); }
			  button.primary { background:#1f6feb; border-color:#388bfd; }
			  input, textarea, select { width:100%; background:#0d1117; color:var(--fg); border:1px solid var(--border); border-radius:6px; padding:6px 8px; font-family:inherit; font-size:12px; }
			  textarea.doc { height:320px; font-family:ui-monospace,Consolas,monospace; }
			  .card { background:var(--panel); border:1px solid var(--border); border-radius:8px; padding:10px; margin-bottom:8px; }
			  .banner { display:none; background:rgba(240,136,62,0.16); border:1px solid var(--warn); color:var(--fg); border-radius:6px; padding:8px 10px; margin-bottom:8px; font-size:12px; }
			  .badge { display:inline-block; padding:2px 6px; border-radius:4px; font-size:11px; font-weight:600; margin-left:4px; }
			  .badge.COORDINATOR { background:rgba(210,153,34,0.2); color:var(--coord); border:1px solid var(--coord); }
			  .badge.COLLABORATOR { background:rgba(88,166,255,0.15); color:var(--accent); }
			  .badge.ONLINE { background:rgba(63,185,80,0.18); color:var(--ok); }
			  .badge.IDLE { background:rgba(210,153,34,0.15); color:var(--coord); }
			  .badge.OFFLINE { background:rgba(248,81,73,0.18); color:#f85149; }
			  .muted { color:var(--muted); font-size:11px; }
			  .ch-item { cursor:pointer; padding:8px; border-radius:6px; margin-bottom:4px; }
			  .ch-item.active, .ch-item:hover { background:var(--panel); }
			  .ev { font-size:12px; border-left:3px solid var(--accent); padding:6px 8px; background:var(--panel); border-radius:0 6px 6px 0; }
			  .row { display:flex; gap:6px; align-items:center; justify-content:space-between; }
			</style>
			</head>
			<body>
			<aside>
			  <div class="row"><h2>Channels</h2><button id="newChannelBtn" type="button">+ New</button></div>
			  <div class="muted" style="margin-bottom:10px">MCP: <code id="mcpEndpointLabel"></code></div>
			  <div id="channelList"></div>
			</aside>
			<main>
			  <div class="row">
			    <h2 id="chTitle">Select or create a channel</h2>
			    <div class="row">
			      <input id="preassignInput" placeholder="Pre-assign agentId..." style="width:150px">
			      <button id="assignCoordBtn" type="button">Set Coordinator</button>
			    </div>
			  </div>
			  <h3>Agents &amp; Roles</h3>
			  <div id="memberList" class="muted">No channel selected.</div>
			  <h3 style="margin-top:14px">Advisory Locks</h3>
			  <div id="lockList" class="muted">No channel selected.</div>
			  <h3 style="margin-top:14px">Channel Documents &amp; ACLs</h3>
			  <div id="docList" style="display:flex;gap:6px;flex-wrap:wrap;margin-bottom:8px"></div>
			  <div id="docMeta" class="muted" style="margin-bottom:6px"></div>
			  <div id="docConflictBanner" class="banner"></div>
			  <textarea id="docEditor" class="doc" placeholder="Select a document (e.g. PLAN.md)..."></textarea>
			  <div class="row" style="margin-top:6px">
			    <input id="docSummary" placeholder="Revision summary...">
			    <button id="discardDraftBtn" type="button" style="display:none">Discard Draft</button>
			    <button id="saveDocBtn" class="primary" type="button">Save Document</button>
			  </div>
			</main>
			<section>
			  <h2>Live Event Feed</h2>
			  <div class="card">
			    <div class="row" style="margin-bottom:6px">
			      <select id="msgKind" style="width:140px">
			        <option value="DIRECTIVE">DIRECTIVE</option>
			        <option value="DECISION">DECISION</option>
			        <option value="CHAT">CHAT</option>
			      </select>
			      <input id="msgSubject" placeholder="Subject (optional)">
			    </div>
			    <textarea id="msgBody" rows="3" placeholder="Send instruction to @all, @coordinator, or @agent..."></textarea>
			    <div style="text-align:right;margin-top:6px"><button id="sendMsgBtn" class="primary" type="button">Post to Channel</button></div>
			  </div>
			  <div id="eventFeed" style="display:flex;flex-direction:column;gap:6px;overflow:auto;flex:1"></div>
			</section>
			<script>
			let currentChannel = null;
			let currentDoc = null;
			let currentDocVersion = null;
			let loadedDocContent = '';
			let editorDirty = false;
			let remoteDocVersion = null;
			let remoteDocDeleted = false;
			let docLoadSeq = 0;
			let channelLoadSeq = 0;
			let editGeneration = 0;

			document.getElementById('mcpEndpointLabel').textContent = window.location.origin + '/mcp';
			document.getElementById('newChannelBtn').addEventListener('click', promptCreateChannel);
			document.getElementById('assignCoordBtn').addEventListener('click', assignTypedCoordinator);
			document.getElementById('saveDocBtn').addEventListener('click', saveDoc);
			document.getElementById('discardDraftBtn').addEventListener('click', () => {
			  editorDirty = false;
			  if (remoteDocDeleted) {
			    remoteDocDeleted = false;
			    openDoc('PLAN.md', true);
			  } else if (currentDoc) {
			    openDoc(currentDoc, true);
			  }
			});
			document.getElementById('sendMsgBtn').addEventListener('click', sendMsg);
			document.getElementById('docEditor').addEventListener('input', () => {
			  editGeneration++;
			  editorDirty = remoteDocDeleted || document.getElementById('docEditor').value !== loadedDocContent;
			  updateDraftControls();
			});

			async function api(path, opts) {
			  const init = Object.assign({}, opts || {});
			  init.headers = Object.assign({'Content-Type': 'application/json', 'X-TigerTeam-Operator': '1'}, init.headers || {});
			  const res = await fetch(path, init);
			  const data = await res.json();
			  if (!res.ok) throw new Error(data.error || res.statusText);
			  return data;
			}

			function makeEl(tag, className, text) {
			  const el = document.createElement(tag);
			  if (className) el.className = className;
			  if (text !== undefined && text !== null) el.textContent = String(text);
			  return el;
			}

			function updateDraftControls() {
			  const discardBtn = document.getElementById('discardDraftBtn');
			  const banner = document.getElementById('docConflictBanner');
			  discardBtn.style.display = editorDirty ? 'inline-block' : 'none';
			  banner.replaceChildren();
			  if (editorDirty && remoteDocDeleted) {
			    banner.style.display = 'block';
			    const msg = makeEl('div', null,
			      `Document '${currentDoc}' was deleted remotely while editing. Your draft was preserved — click Save Document to recreate it, or Discard Draft to switch to PLAN.md.`);
			    banner.appendChild(msg);
			  } else if (editorDirty && remoteDocVersion !== null && currentDocVersion !== null && remoteDocVersion > currentDocVersion) {
			    banner.style.display = 'block';
			    const msg = makeEl('div', null,
			      `Newer version v${remoteDocVersion} arrived while editing your draft (base v${currentDocVersion}). Your draft was preserved.`);
			    const actions = makeEl('div', 'row');
			    actions.style.marginTop = '6px';
			    const reloadBtn = makeEl('button', null, `Reload v${remoteDocVersion} (discard draft)`);
			    reloadBtn.type = 'button';
			    reloadBtn.addEventListener('click', () => openDoc(currentDoc, true));
			    const rebaseBtn = makeEl('button', null, `Use v${remoteDocVersion} as save target`);
			    rebaseBtn.type = 'button';
			    rebaseBtn.addEventListener('click', () => {
			      currentDocVersion = remoteDocVersion;
			      updateDraftControls();
			    });
			    actions.append(reloadBtn, rebaseBtn);
			    banner.append(msg, actions);
			  } else {
			    banner.style.display = 'none';
			  }
			}

			async function loadChannels() {
			  const data = await api('/api/channels');
			  const list = document.getElementById('channelList');
			  list.replaceChildren();
			  data.channels.forEach(c => {
			    const el = makeEl('div', 'ch-item' + (c.name === currentChannel ? ' active' : ''));
			    const titleRow = makeEl('div');
			    titleRow.appendChild(makeEl('strong', null, '#' + c.name));
			    const metaRow = makeEl('div', 'muted',
			      `coord: ${c.coordinatorId || 'vacant'} · ${c.memberCount} agents · seq ${c.lastEventSeq}`);
			    el.append(titleRow, metaRow);
			    el.addEventListener('click', () => selectChannel(c.name, false));
			    list.appendChild(el);
			  });
			  if (!currentChannel && data.channels.length > 0) {
			    await selectChannel(data.channels[0].name, true);
			  }
			}

			async function selectChannel(name, liveRefreshOnly) {
			  const switchingChannel = currentChannel !== name;
			  if (switchingChannel && editorDirty && !liveRefreshOnly) {
			    if (!confirm('Discard unsaved document draft on #' + currentChannel + '?')) return;
			    editorDirty = false;
			    remoteDocDeleted = false;
			  }
			  currentChannel = name;
			  const chReqSeq = ++channelLoadSeq;
			  const state = await api('/api/channels/' + encodeURIComponent(name));
			  if (chReqSeq !== channelLoadSeq || currentChannel !== name) return;
			  document.getElementById('chTitle').textContent =
			    '#' + state.channel.name + ' — Coordinator: ' + (state.channel.coordinatorId || '(vacant)');

			  const membersEl = document.getElementById('memberList');
			  membersEl.replaceChildren();
			  if (!state.members.length) {
			    membersEl.appendChild(makeEl('div', 'muted', 'No agents joined yet.'));
			  } else {
			    state.members.forEach(m => membersEl.appendChild(renderMemberCard(m)));
			  }

			  const locksEl = document.getElementById('lockList');
			  locksEl.replaceChildren();
			  const locks = state.locks || [];
			  if (!locks.length) {
			    locksEl.appendChild(makeEl('div', 'muted', 'No locks held.'));
			  } else {
			    locks.forEach(l => locksEl.appendChild(renderLockCard(l)));
			  }

			  const docsEl = document.getElementById('docList');
			  docsEl.replaceChildren();
			  const currentExistsRemotely = state.documents.some(d => d.name === currentDoc);
			  const preserveDeletedDraft = !switchingChannel && editorDirty && currentDoc && !currentExistsRemotely;
			  const targetDoc = currentExistsRemotely ? currentDoc
			    : (preserveDeletedDraft ? currentDoc : (state.documents.length > 0 ? 'PLAN.md' : null));
			  state.documents.forEach(d => {
			    const b = makeEl('button', d.name === targetDoc ? 'primary' : '', `${d.name} (v${d.version})`);
			    b.type = 'button';
			    b.addEventListener('click', () => {
			      if (editorDirty && d.name !== currentDoc) {
			        if (!confirm('Discard unsaved edits to ' + currentDoc + '?')) return;
			      }
			      remoteDocDeleted = false;
			      openDoc(d.name, true);
			    });
			    docsEl.appendChild(b);
			  });

			  if (preserveDeletedDraft) {
			    remoteDocDeleted = true;
			    currentDocVersion = 0;
			    remoteDocVersion = null;
			    updateDraftControls();
			  } else if (targetDoc) {
			    remoteDocDeleted = false;
			    const docSummary = state.documents.find(d => d.name === targetDoc);
			    remoteDocVersion = docSummary ? docSummary.version : null;
			    if (switchingChannel || currentDoc !== targetDoc) {
			      await openDoc(targetDoc, true);
			    } else if (!editorDirty && remoteDocVersion !== null && remoteDocVersion !== currentDocVersion) {
			      await openDoc(targetDoc, true);
			    } else {
			      updateDraftControls();
			    }
			  }

			  const feed = document.getElementById('eventFeed');
			  feed.replaceChildren();
			  state.recentEvents.slice().reverse().forEach(renderEvent);
			  await loadChannels();
			}

			function renderMemberCard(m) {
			  const card = makeEl('div', 'card');
			  const topRow = makeEl('div', 'row');
			  const left = makeEl('div');
			  left.appendChild(makeEl('strong', null, m.agentId));

			  const roleClass = m.role === 'COORDINATOR' ? 'COORDINATOR' : 'COLLABORATOR';
			  left.appendChild(makeEl('span', 'badge ' + roleClass, m.role));

			  const pres = m.presence || 'ONLINE';
			  const presClass = (pres === 'ONLINE' || pres === 'IDLE' || pres === 'OFFLINE') ? pres : 'ONLINE';
			  left.appendChild(makeEl('span', 'badge ' + presClass, pres));
			  if (m.waitingForEvents) left.appendChild(makeEl('span', 'badge ONLINE', 'Listening'));

			  const harnessLabel = [m.harness, m.agentVersion].filter(Boolean).join(' ');
			  const runtime = [m.model, m.effort, harnessLabel].filter(Boolean).join(', ');
			  const plat = [m.os, m.arch].filter(Boolean).join(', ');
			  const protoParts = ['proto v' + (m.protocolVersion || 1)];
			  if (m.serverVersion) protoParts.unshift('tt ' + m.serverVersion);
			  if (m.mcpProtocolVersion) protoParts.push('mcp ' + m.mcpProtocolVersion);
			  const infoParts = [];
			  if (runtime) infoParts.push(runtime);
			  if (plat) infoParts.push('[' + plat + ']');
			  infoParts.push('(' + protoParts.join(', ') + ')');
			  if (m.ownerNodeId) infoParts.push('@ ' + m.ownerNodeId);
			  if (infoParts.length) {
			    const metaSpan = makeEl('span', 'muted', ' ' + infoParts.join(' '));
			    left.appendChild(metaSpan);
			  }
			  topRow.appendChild(left);

			  const actions = makeEl('div', 'row');
			  const resetBtn = makeEl('button', null, 'Unlock Reconnect');
			  resetBtn.type = 'button';
			  resetBtn.addEventListener('click', () => resetMemberSession(m.agentId));
			  actions.appendChild(resetBtn);
			  if (m.role !== 'COORDINATOR') {
			    const btn = makeEl('button', null, 'Make Coordinator');
			    btn.type = 'button';
			    btn.addEventListener('click', () => makeCoord(m.agentId));
			    actions.appendChild(btn);
			  }
			  topRow.appendChild(actions);
			  card.appendChild(topRow);

			  const statusLine = makeEl('div', 'muted');
			  statusLine.style.marginTop = '4px';
			  statusLine.appendChild(document.createTextNode('Status: '));
			  statusLine.appendChild(makeEl('strong', null, m.status || ''));
			  const extras = [];
			  if (m.activeMilestone) extras.push(m.activeMilestone);
			  if (m.branch) extras.push('branch: ' + m.branch);
			  if (extras.length) {
			    statusLine.appendChild(document.createTextNode(' · ' + extras.join(' · ')));
			  }
			  card.appendChild(statusLine);
			  card.appendChild(makeEl('div', 'muted', 'Last tool call: ' + (m.lastToolCallAt || 'unknown')
			    + ' · Last seen: ' + (m.lastSeenAt || 'unknown')));

			  if (m.filesTouched) {
			    card.appendChild(makeEl('div', 'muted', 'Files: ' + m.filesTouched));
			  }
			  return card;
			}

			function renderLockCard(l) {
			  const card = makeEl('div', 'card');
			  const topRow = makeEl('div', 'row');
			  const left = makeEl('div');
			  left.appendChild(makeEl('strong', null, l.lockKey));
			  left.appendChild(makeEl('span', 'muted', ' held by ' + l.ownerAgentId
			    + (l.ownerNodeId ? ' @ ' + l.ownerNodeId : '')));
			  topRow.appendChild(left);
			  const btn = makeEl('button', null, 'Force Release');
			  btn.type = 'button';
			  btn.addEventListener('click', () => forceReleaseLock(l.lockKey, l.ownerAgentId));
			  topRow.appendChild(btn);
			  card.appendChild(topRow);
			  const until = l.expiresAt ? new Date(l.expiresAt).toLocaleTimeString() : 'unknown';
			  card.appendChild(makeEl('div', 'muted', 'Until ' + until + ' · taken ' + (l.acquiredAt || 'unknown')
			    + (l.purpose ? ' · ' + l.purpose : '')));
			  if (l.waiters && l.waiters.length) {
			    card.appendChild(makeEl('div', 'muted', 'Waiting: ' + l.waiters.join(', ')));
			  }
			  return card;
			}

			async function forceReleaseLock(lockKey, ownerAgentId) {
			  if (!currentChannel) return;
			  const reason = prompt('Take lock "' + lockKey + '" from ' + ownerAgentId + '? Give a reason:');
			  if (!reason || !reason.trim()) return;
			  await api(`/api/channels/${encodeURIComponent(currentChannel)}/locks/force-release`, {
			    method: 'POST',
			    body: JSON.stringify({ lockKey, reason: reason.trim() })
			  });
			  await selectChannel(currentChannel, true);
			}

			async function openDoc(name, forceOverwrite) {
			  if (!currentChannel) return;
			  if (editorDirty && !forceOverwrite) {
			    updateDraftControls();
			    return;
			  }
			  const reqChannel = currentChannel;
			  const reqDocSeq = ++docLoadSeq;
			  const startEditGen = editGeneration;
			  currentDoc = name;
			  const snap = await api(`/api/channels/${encodeURIComponent(reqChannel)}/docs?name=${encodeURIComponent(name)}`);
			  if (reqDocSeq !== docLoadSeq || currentChannel !== reqChannel || currentDoc !== name) {
			    return;
			  }
			  if (editGeneration !== startEditGen && editorDirty) {
			    remoteDocVersion = snap.summary.version;
			    updateDraftControls();
			    return;
			  }
			  remoteDocDeleted = false;
			  currentDocVersion = snap.summary.version;
			  remoteDocVersion = snap.summary.version;
			  loadedDocContent = snap.content;
			  editorDirty = false;
			  document.getElementById('docEditor').value = snap.content;
			  const acl = snap.summary.acl;
			  const overrides = Object.entries(acl.agentOverrides || {}).map(([k,v]) => `${k}=${v}`).join(', ');
			  document.getElementById('docMeta').textContent =
			    `${name} v${snap.summary.version} · updated by ${snap.summary.updatedBy} · Roles: COORDINATOR=${acl.coordinatorAccess}, COLLABORATOR=${acl.collaboratorAccess}`
			    + (overrides ? ` · Agent overrides: ${overrides}` : '');
			  updateDraftControls();
			}

			async function saveDoc() {
			  if (!currentChannel || !currentDoc) return;
			  try {
			    await api(`/api/channels/${encodeURIComponent(currentChannel)}/docs`, {
			      method: 'PUT',
			      body: JSON.stringify({
			        name: currentDoc,
			        content: document.getElementById('docEditor').value,
			        expectedVersion: currentDocVersion,
			        summary: document.getElementById('docSummary').value || 'Edited via Operator Console'
			      })
			    });
			    document.getElementById('docSummary').value = '';
			    editorDirty = false;
			    await openDoc(currentDoc, true);
			    await selectChannel(currentChannel, true);
			  } catch (err) {
			    alert('Save failed: ' + err.message);
			    await selectChannel(currentChannel, true);
			  }
			}

			async function makeCoord(agentId) {
			  if (!currentChannel) return;
			  await api(`/api/channels/${encodeURIComponent(currentChannel)}/coordinator`, {
			    method: 'POST',
			    body: JSON.stringify({ agentId, reason: 'Assigned by operator via web console' })
			  });
			  await selectChannel(currentChannel, true);
			}

			async function resetMemberSession(agentId) {
			  if (!currentChannel) return;
			  await api(`/api/channels/${encodeURIComponent(currentChannel)}/members/${encodeURIComponent(agentId)}/reset-session`, {
			    method: 'POST',
			    body: JSON.stringify({ reason: 'Reset by operator via web console' })
			  });
			  await selectChannel(currentChannel, true);
			}

			async function assignTypedCoordinator() {
			  const val = document.getElementById('preassignInput').value.trim();
			  if (!val) return;
			  await makeCoord(val);
			  document.getElementById('preassignInput').value = '';
			}

			async function promptCreateChannel() {
			  const name = prompt('New channel name (e.g. diskspace):');
			  if (!name) return;
			  const description = prompt('Short channel description:') || '';
			  await api('/api/channels', { method:'POST', body: JSON.stringify({ channel: name, description }) });
			  await selectChannel(name.trim().toLowerCase(), false);
			}

			async function sendMsg() {
			  if (!currentChannel) return;
			  const body = document.getElementById('msgBody').value.trim();
			  if (!body) return;
			  await api(`/api/channels/${encodeURIComponent(currentChannel)}/messages`, {
			    method: 'POST',
			    body: JSON.stringify({
			      kind: document.getElementById('msgKind').value,
			      subject: document.getElementById('msgSubject').value,
			      body
			    })
			  });
			  document.getElementById('msgBody').value = '';
			  document.getElementById('msgSubject').value = '';
			}

			function renderEvent(ev) {
			  const feed = document.getElementById('eventFeed');
			  const div = makeEl('div', 'ev');
			  div.appendChild(makeEl('div', 'muted', `#${ev.seq} · ${ev.type} · ${ev.createdAt}`));
			  div.appendChild(makeEl('div', null, ev.summary || ''));
			  if (ev.details && ev.details.body && ev.details.body !== ev.summary) {
			    const bodyDiv = makeEl('div', null, ev.details.body);
			    bodyDiv.style.marginTop = '4px';
			    bodyDiv.style.whiteSpace = 'pre-wrap';
			    div.appendChild(bodyDiv);
			  }
			  feed.prepend(div);
			}

			// Waiting and tool activity change independently of the event feed. Leave open editor drafts alone.
			async function refreshRoster() {
			  const name = currentChannel;
			  const revision = channelLoadSeq;
			  try {
			    if (!name || document.hidden) return;
			    const roster = await api('/api/agents?channel=' + encodeURIComponent(name));
			    if (name !== currentChannel || revision !== channelLoadSeq) return;
			    const list = document.getElementById('memberList');
			    list.replaceChildren(...roster.agents.map(renderMemberCard));
			    if (!roster.agents.length) list.appendChild(makeEl('div', 'muted', 'No agents joined yet.'));
			  } catch (e) {
			    console.warn('Could not refresh activity', e);
			  } finally {
			    setTimeout(refreshRoster, 3000);
			  }
			}
			setTimeout(refreshRoster, 3000);

			const es = new EventSource('/api/events/stream');
			es.addEventListener('tigerteam', e => {
			  const ev = JSON.parse(e.data);
			  loadChannels();
			  if (ev.channel === currentChannel) selectChannel(currentChannel, true);
			});
			loadChannels();
			</script>
			</body>
			</html>
			""";
}
