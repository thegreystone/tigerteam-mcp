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

import io.vertx.core.buffer.Buffer;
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
import se.hirt.mcp.tigerteam.TigerTeamModel.ClusterMode;
import se.hirt.mcp.tigerteam.TigerTeamModel.DocumentRevision;
import se.hirt.mcp.tigerteam.TigerTeamModel.DocumentSnapshot;
import se.hirt.mcp.tigerteam.TigerTeamModel.DocumentSummary;
import se.hirt.mcp.tigerteam.TigerTeamModel.EventType;
import se.hirt.mcp.tigerteam.TigerTeamModel.LockListing;
import se.hirt.mcp.tigerteam.TigerTeamModel.PollResult;
import se.hirt.mcp.tigerteam.TigerTeamModel.ThreadSummary;
import se.hirt.mcp.tigerteam.TigerTeamModel.ThreadView;
import se.hirt.mcp.tigerteam.TigerTeamStore.BeforeEventsPage;
import tools.jackson.core.type.TypeReference;
import tools.jackson.databind.ObjectMapper;

import java.io.IOException;
import java.io.InputStream;
import java.math.BigDecimal;
import java.math.BigInteger;
import java.net.URI;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Base64;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

/**
 * Zero-dependency localhost Slack-style Operator Workspace ({@code http://127.0.0.1:8089/}) and
 * REST + SSE API allowing the human operator to monitor multi-agent channels live, participate in
 * 1-level message threads with comments/suggestions/advice, review {@code PERMISSION_REQUEST}s,
 * inspect or edit {@code PLAN.md} and channel documents (including historical revisions), and
 * manage coordinator assignments and advisory locks.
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

	static final String WORKSPACE_ROOT_HTML_MARKER = "id=\"paneThread\"";

	private record ConsoleIconAsset(String contentType, byte[] bytes) {
	}

	private static final String INDEX_HTML = loadConsoleIndexHtml();

	private static final Pattern INLINE_SCRIPT = Pattern.compile("<script(\\s[^>]*)?>(.*?)</script>",
			Pattern.DOTALL | Pattern.CASE_INSENSITIVE);

	/**
	 * TT-12c §2.3.1: scripts only from this origin and the console's own inline script, named by
	 * its hash, so a script that an attacker gets into the page does not run.
	 */
	static final String CONSOLE_CSP = "default-src 'self'; style-src 'unsafe-inline'; script-src 'self'"
			+ inlineScriptHashes(INDEX_HTML) + "; img-src 'self'; connect-src 'self'; "
			+ "frame-ancestors 'none'; base-uri 'none'; form-action 'none'";

	/**
	 * {@code 'sha256-…'} for each inline script, each preceded by a space. A browser turns CRLF and
	 * CR into LF before it hashes a script, and the page of a Windows checkout has CRLF (T-103).
	 */
	static String inlineScriptHashes(String html) {
		StringBuilder out = new StringBuilder();
		Matcher m = INLINE_SCRIPT.matcher(html);
		while (m.find()) {
			String attributes = m.group(1) == null ? "" : m.group(1).toLowerCase(Locale.ROOT);
			if (attributes.contains("src="))
				continue;
			String script = m.group(2).replace("\r\n", "\n").replace('\r', '\n');
			byte[] hash = TigerTeamTaskReplication.sha().digest(script.getBytes(StandardCharsets.UTF_8));
			out.append(" 'sha256-").append(Base64.getEncoder().encodeToString(hash)).append('\'');
		}
		return out.toString();
	}

	private static final Map<String, ConsoleIconAsset> CONSOLE_ICONS = loadConsoleIcons();
	/** The console's own scripts (#5355). One that this build does not have is not served. */
	static final List<String> CONSOLE_SCRIPT_NAMES = List.of("/operator-auth.js", "/operator-notifications.js",
			"/operator-pairing.js");
	private static final Map<String, byte[]> CONSOLE_SCRIPTS = loadConsoleScripts();

	private static Map<String, byte[]> loadConsoleScripts() {
		Map<String, byte[]> out = new LinkedHashMap<>();
		for (String name : CONSOLE_SCRIPT_NAMES)
			try (InputStream in = OperatorWebConsole.class.getResourceAsStream(name)) {
				if (in != null)
					out.put(name, in.readAllBytes());
			} catch (IOException e) {
				throw new IllegalStateException("Failed to load " + name, e);
			}
		return Map.copyOf(out);
	}

	private static String loadConsoleIndexHtml() {
		return new String(loadClasspathBytes("/tigerteam-console.html"), StandardCharsets.UTF_8);
	}

	private static Map<String, ConsoleIconAsset> loadConsoleIcons() {
		Map<String, ConsoleIconAsset> out = new LinkedHashMap<>();
		out.put("/favicon.ico", new ConsoleIconAsset("image/x-icon", loadClasspathBytes("/icons/favicon.ico")));
		out.put("/icon-16.png", new ConsoleIconAsset("image/png", loadClasspathBytes("/icons/icon-16.png")));
		out.put("/icon-32.png", new ConsoleIconAsset("image/png", loadClasspathBytes("/icons/icon-32.png")));
		out.put("/icon-64.png", new ConsoleIconAsset("image/png", loadClasspathBytes("/icons/icon-64.png")));
		out.put("/apple-touch-icon.png",
				new ConsoleIconAsset("image/png", loadClasspathBytes("/icons/apple-touch-icon.png")));
		return Map.copyOf(out);
	}

	private static byte[] loadClasspathBytes(String resourcePath) {
		try (InputStream in = OperatorWebConsole.class.getResourceAsStream(resourcePath)) {
			if (in == null) {
				throw new IllegalStateException("Missing classpath resource " + resourcePath);
			}
			return in.readAllBytes();
		} catch (IOException e) {
			throw new IllegalStateException("Failed to load " + resourcePath, e);
		}
	}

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

	@Inject
	OperatorLoopback loopback;

	@Inject
	OperatorRoutes operatorRoutes;

	void registerRoutes(
		@Observes
		Router router) {
		mount(router, false);
	}

	/**
	 * The console's routes for a paired phone, on the TLS listener (c1d-3c-2, #5558 item 3). The
	 * page, its scripts and icons, and the retry of a copy on this machine stay on loopback. Every
	 * request here is marked first, so a route that the gate does not cover refuses it.
	 */
	void mountPhone(Router router) {
		router.route().handler(ctx -> {
			ctx.put(OperatorRoutes.PHONE_SURFACE, Boolean.TRUE);
			ctx.next();
		});
		// Three routes: Vert.x reads the body only in a route of its own, after the limit and before the check.
		router.routeWithRegex(PHONE_PATHS).handler(operatorRoutes::phoneLimit);
		router.routeWithRegex(PHONE_PATHS).handler(BodyHandler.create().setBodyLimit(OperatorRoutes.MAX_PHONE_BODY));
		router.routeWithRegex(PHONE_PATHS).handler(operatorRoutes::phoneRead);
		mount(router, true);
		operatorRoutes.mountPhone(router);
	}

	/** The paths of the phone's surface, each checked once by the gate. */
	static final String PHONE_PATHS = "^/api/(channels(/.*)?|agents|events/stream|machines/[^/]+/forget"
			+ "|operator/(status|devices|devices/revoke|name))$";

	private void mount(Router router, boolean phone) {
		BodyHandler bodyHandler = BodyHandler.create().setBodyLimit(4L * 1024L * 1024L);
		if (!phone)
			mountPage(router);
		mountApi(router, bodyHandler, phone);
	}

	private void mountPage(Router router) {
		router.get("/").handler(ctx -> {
			if (!authorizeOperator(ctx, false)) {
				return;
			}
			String location = localhostRedirect(ctx.request().getHeader("Host"), ctx.request().query(),
					loopback.passkeysAllowed() ? loopback.port() : 0);
			if (location != null) {
				// R-4 #4: a passkey belongs to localhost, so the page is used only there.
				ctx.response().setStatusCode(307).putHeader("Location", location).putHeader("Cache-Control", "no-store")
						.putHeader("X-Content-Type-Options", "nosniff").putHeader("Referrer-Policy", "no-referrer")
						.end();
				return;
			}
			ctx.response().putHeader("Content-Type", "text/html; charset=utf-8").putHeader("X-Frame-Options", "DENY")
					.putHeader("X-Content-Type-Options", "nosniff").putHeader("Referrer-Policy", "no-referrer")
					.putHeader("Content-Security-Policy", CONSOLE_CSP).end(INDEX_HTML);
		});

		CONSOLE_ICONS.forEach((routePath, asset) -> router.get(routePath).handler(ctx -> {
			if (!authorizeOperator(ctx, false)) {
				return;
			}
			ctx.response().putHeader("Content-Type", asset.contentType())
					.putHeader("Cache-Control", "private, max-age=3600").putHeader("X-Frame-Options", "DENY")
					.putHeader("X-Content-Type-Options", "nosniff").putHeader("Referrer-Policy", "no-referrer")
					.putHeader("Content-Security-Policy", CONSOLE_CSP).end(Buffer.buffer(asset.bytes()));
		}));

		CONSOLE_SCRIPTS.forEach((routePath, bytes) -> router.get(routePath).handler(ctx -> {
			if (!authorizeOperator(ctx, false)) {
				return;
			}
			ctx.response().putHeader("Content-Type", "text/javascript; charset=utf-8")
					.putHeader("Cache-Control", "no-cache").putHeader("X-Content-Type-Options", "nosniff")
					.putHeader("Referrer-Policy", "no-referrer").end(Buffer.buffer(bytes));
		}));
	}

	private void mountApi(Router router, BodyHandler bodyHandler, boolean phone) {
		router.get("/api/channels").handler(ctx -> {
			if (!authorizeOperator(ctx, false)) {
				return;
			}
			runBlocking(ctx, () -> {
				long known = parseNonNegativeLongParam(ctx.request().getParam("knownResets"), "knownResets", 0L);
				// Read the resets first. The live stream reports one that comes later.
				var resets = store.historyResets();
				Map<String, Object> resp = new LinkedHashMap<>();
				resp.put("channels", store.listChannels());
				resp.put("cluster", cluster.getClusterStatus());
				resp.put("historyResets", HistoryResets.counter(resets));
				long shared = HistoryResets.start(resets, known, Long.MAX_VALUE);
				if (shared != Long.MAX_VALUE) {
					resp.put("resetAfterSeq", shared);
					resp.put("resetChannelSeqs", store.channelSeqsAt(shared));
				}
				writeJson(ctx, 200, resp);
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
			if (operatorRoutes.handleSigned(ctx, "createChannel", null)) {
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
				int recentLimit = parseNonNegativeBoundedIntParam(ctx.request().getParam("recentEventLimit"),
						"recentEventLimit", 60, 200);
				ChannelState state = store.getChannelState(channel, TigerTeamModel.OPERATOR_ACTOR, recentLimit);
				writeJson(ctx, 200, store.forConsole(state));
			});
		});

		router.post("/api/channels/:channel/coordinator").handler(bodyHandler).handler(ctx -> {
			if (!authorizeOperator(ctx, true)) {
				return;
			}
			if (operatorRoutes.handleSigned(ctx, "setCoordinator", ctx.pathParam("channel"))) {
				return;
			}
			runBlocking(ctx, () -> {
				requireLocalHubForOperatorWrite();
				String channel = ctx.pathParam("channel");
				Map<String, Object> body = parseBody(ctx);
				ChannelState state = store.setCoordinator(channel, str(body.get("agentId")),
						TigerTeamModel.OPERATOR_ACTOR, str(body.get("reason")));
				writeJson(ctx, 200, store.forConsole(state));
			});
		});

		router.post("/api/channels/:channel/members/:agentId/remove").handler(bodyHandler).handler(ctx -> {
			if (!authorizeOperator(ctx, true)) {
				return;
			}
			if (operatorRoutes.handleSigned(ctx, "removeMember", ctx.pathParam("channel"),
					Map.of("agentId", ctx.pathParam("agentId")))) {
				return;
			}
			runBlocking(ctx, () -> {
				requireLocalHubForOperatorWrite();
				Map<String, Object> body = parseBody(ctx);
				var event = store.removeOfflineAgent(ctx.pathParam("channel"), ctx.pathParam("agentId"),
						TigerTeamModel.OPERATOR_ACTOR, null, str(body.get("reason")),
						str(body.get("expectedAgentGuid")));
				eventHub.unbindDepartedSession(event);
				writeJson(ctx, 200, store.forConsole(event));
			});
		});

		router.post("/api/channels/:channel/members/:agentId/reset-session").handler(bodyHandler).handler(ctx -> {
			if (!authorizeOperator(ctx, true)) {
				return;
			}
			if (operatorRoutes.handleSigned(ctx, "resetSession", ctx.pathParam("channel"),
					Map.of("agentId", ctx.pathParam("agentId")))) {
				return;
			}
			runBlocking(ctx, () -> {
				requireLocalHubForOperatorWrite();
				String channel = ctx.pathParam("channel");
				String targetAgentId = ctx.pathParam("agentId");
				Map<String, Object> body = parseBody(ctx);
				var ending = eventHub.sessionGuids(channel, targetAgentId);
				var reset = store.resetMemberSessionToken(channel, targetAgentId, TigerTeamModel.OPERATOR_ACTOR,
						str(body.get("reason")));
				eventHub.unbindSessions(channel, targetAgentId, ending);
				writeJson(ctx, 200, reset);
			});
		});

		router.post("/api/machines/:storageId/forget").handler(bodyHandler).handler(ctx -> {
			if (!authorizeOperator(ctx, true)) {
				return;
			}
			if (operatorRoutes.handleSigned(ctx, "forgetMachine", "",
					Map.of("storageInstanceId", ctx.pathParam("storageId")))) {
				return;
			}
			runBlocking(ctx, () -> {
				requireLocalHubForOperatorWrite();
				String storage = ctx.pathParam("storageId");
				boolean pending = store.forgetVoter(storage, System.currentTimeMillis());
				writeJson(ctx, 200, Map.of("storageInstanceId", storage, "pending", pending));
			});
		});

		// The copy and its job are on this machine, so this one does not need the Hub.
		if (!phone)
			router.post("/api/history-copies/retry").handler(bodyHandler).handler(ctx -> {
				if (!authorizeOperator(ctx, true)) {
					return;
				}
				if (operatorRoutes.handleSignedRetry(ctx)) {
					return;
				}
				runBlocking(ctx, () -> {
					String file = str(parseBody(ctx).get("file"));
					if (file == null || !cluster.carryOver().retry(file))
						throw new IllegalArgumentException("No failed carry-over for this copy on this machine");
					writeJson(ctx, 200, Map.of("file", file, "carryOver", CarryOver.WAITING));
				});
			});

		router.get("/api/channels/:channel/reserved-members").handler(ctx -> {
			if (!authorizeOperator(ctx, false)) {
				return;
			}
			runBlocking(ctx, () -> writeJson(ctx, 200,
					Map.of("reservedMembers", store.listReservedMembers(ctx.pathParam("channel")))));
		});

		router.post("/api/channels/:channel/members/:agentId/release").handler(bodyHandler).handler(ctx -> {
			if (!authorizeOperator(ctx, true)) {
				return;
			}
			if (operatorRoutes.handleSigned(ctx, "releaseName", ctx.pathParam("channel"),
					Map.of("agentId", ctx.pathParam("agentId")))) {
				return;
			}
			runBlocking(ctx, () -> {
				requireLocalHubForOperatorWrite();
				Map<String, Object> body = parseBody(ctx);
				writeJson(ctx, 200, store.releaseReservedMember(ctx.pathParam("channel"), ctx.pathParam("agentId"),
						str(body.get("reason")), str(body.get("expectedAgentGuid"))));
			});
		});

		// Exact POST paths precede the UUID route, including the pending-history decision.
		String tasks = "/api/channels/:channel/tasks";
		router.get(tasks).handler(ctx -> taskRoute(ctx, "listTasks", false));
		router.get(tasks + "/:id").handler(ctx -> taskRoute(ctx, "getTask", false));
		router.post(tasks + "/preview").handler(bodyHandler).handler(ctx -> taskRoute(ctx, "previewTask", false));
		router.post(tasks + "/reorder").handler(bodyHandler).handler(ctx -> taskRoute(ctx, "reorderTasks", true));
		router.post(tasks + "/use-hub").handler(bodyHandler).handler(ctx -> taskRoute(ctx, "useHub", true));
		router.post(tasks).handler(bodyHandler).handler(ctx -> taskRoute(ctx, "createTask", true));
		router.post(tasks + "/:id/transfer").handler(bodyHandler).handler(ctx -> taskRoute(ctx, "transferTask", true));
		router.post(tasks + "/:id").handler(bodyHandler).handler(ctx -> taskRoute(ctx, "updateTask", true));

		router.get("/api/channels/:channel/locks").handler(ctx -> {
			if (!authorizeOperator(ctx, false)) {
				return;
			}
			runBlocking(ctx, () -> {
				String channel = ctx.pathParam("channel");
				String ownerAgentId = ctx.request().getParam("ownerAgentId");
				String keyPrefix = ctx.request().getParam("keyPrefix");
				// Validate channel & parameters locally first so unknown channel / bad args return 400 with zero Hub RPCs.
				LockListing local = store.lockListing(channel, ownerAgentId, keyPrefix);
				if (cluster.mode() == ClusterMode.HUB) {
					writeJson(ctx, 200, local);
					return;
				}
				try {
					writeJson(ctx, 200, cluster.listLocks(channel, ownerAgentId, keyPrefix));
				} catch (IllegalStateException hubUnavailable) {
					writeJson(ctx, 200, new LockListing(local.locks(), local.locksAvailable(), local.serverTime(),
							"Hub unreachable — showing local replica (countdowns paused)"));
				}
			});
		});

		router.post("/api/channels/:channel/locks/force-release").handler(bodyHandler).handler(ctx -> {
			if (!authorizeOperator(ctx, true)) {
				return;
			}
			if (operatorRoutes.handleSigned(ctx, "forceReleaseLock", ctx.pathParam("channel"))) {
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

		router.get("/api/channels/:channel/approvals").handler(ctx -> {
			if (!authorizeOperator(ctx, false))
				return;
			runBlocking(ctx, () -> writeJson(ctx, 200, cluster.listApprovals(ctx.pathParam("channel"),
					ctx.request().getParam("state"), ctx.request().getParam("requesterId"))));
		});

		router.get("/api/channels/:channel/approvals/:approvalId").handler(ctx -> {
			if (!authorizeOperator(ctx, false))
				return;
			runBlocking(ctx, () -> writeJson(ctx, 200,
					cluster.getApproval(ctx.pathParam("channel"), ctx.pathParam("approvalId"))));
		});

		router.post("/api/channels/:channel/approvals/:approvalId/resolve").handler(bodyHandler)
				.handler(ctx -> approvalRoute(ctx, "resolve",
						List.of("decision", "reason", "expectedFingerprint", "addToCoordinatorList")));

		router.get("/api/channels/:channel/approval-policy").handler(ctx -> {
			if (!authorizeOperator(ctx, false))
				return;
			runBlocking(ctx,
					() -> writeJson(ctx, 200,
							Map.of("policy", cluster.approvalPolicy(ctx.pathParam("channel")), "canDecide",
									cluster.mode() == ClusterMode.HUB
											|| config.operatorToken().filter(t -> !t.isBlank()).isPresent())));
		});

		router.put("/api/channels/:channel/approval-policy").handler(bodyHandler)
				.handler(ctx -> approvalRoute(ctx, "policy", List.of("mode", "remove", "revision")));

		router.get("/api/channels/:channel/docs").handler(ctx -> {
			if (!authorizeOperator(ctx, false)) {
				return;
			}
			runBlocking(ctx, () -> {
				String channel = ctx.pathParam("channel");
				String docName = ctx.request().getParam("name");
				String versionRaw = ctx.request().getParam("version");
				if (docName == null || docName.isBlank()) {
					if (versionRaw != null && !versionRaw.isBlank()) {
						throw new IllegalArgumentException("version requires a document name");
					}
					writeJson(ctx, 200, store.listDocuments(channel, TigerTeamModel.OPERATOR_ACTOR));
				} else {
					Long version = (versionRaw != null && !versionRaw.isBlank())
							? parsePositiveLongParam(versionRaw, "version") : null;
					if (versionRaw != null && versionRaw.isBlank()) {
						throw new IllegalArgumentException("version must be a positive integer");
					}
					DocumentSnapshot snap = store.readDocument(channel, docName, TigerTeamModel.OPERATOR_ACTOR,
							version);
					writeJson(ctx, 200, snap);
				}
			});
		});

		router.get("/api/channels/:channel/docs/revisions").handler(ctx -> {
			if (!authorizeOperator(ctx, false)) {
				return;
			}
			runBlocking(ctx, () -> {
				String channel = ctx.pathParam("channel");
				String docName = ctx.request().getParam("name");
				if (docName == null || docName.isBlank()) {
					throw new IllegalArgumentException("Document 'name' query parameter is required");
				}
				int limit = parsePositiveBoundedIntParam(ctx.request().getParam("limit"), "limit", 50, 200);
				List<DocumentRevision> revisions = store.listDocumentRevisions(channel, docName,
						TigerTeamModel.OPERATOR_ACTOR, limit);
				writeJson(ctx, 200, Map.of("channel", TigerTeamStore.normalizeChannelName(channel), "document",
						TigerTeamStore.normalizeDocName(docName), "revisions", revisions));
			});
		});

		router.put("/api/channels/:channel/docs").handler(bodyHandler).handler(ctx -> {
			if (!authorizeOperator(ctx, true)) {
				return;
			}
			if (operatorRoutes.handleSigned(ctx, "writeDocument", ctx.pathParam("channel"))) {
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

		router.get("/api/channels/:channel/events").handler(ctx -> {
			if (!authorizeOperator(ctx, false)) {
				return;
			}
			runBlocking(ctx, () -> {
				String channel = ctx.pathParam("channel");
				String normChannel = TigerTeamStore.normalizeChannelName(channel);
				String beforeRaw = ctx.request().getParam("beforeSeq");
				String afterRaw = ctx.request().getParam("afterSeq");
				if (beforeRaw != null && afterRaw != null) {
					throw new IllegalArgumentException("Specify either beforeSeq or afterSeq, not both");
				}
				Set<EventType> types = parseEventTypesParam(ctx.request().getParam("types"));
				boolean includeThreadReplies = parseBooleanParam(ctx.request().getParam("includeThreadReplies"),
						"includeThreadReplies", true);
				String threadSeqRaw = ctx.request().getParam("threadSeq");

				if (beforeRaw != null) {
					if (threadSeqRaw != null) {
						throw new IllegalArgumentException("threadSeq is only supported with forward afterSeq queries");
					}
					long beforeSeq = parsePositiveLongParam(beforeRaw, "beforeSeq");
					int limit = parsePositiveBoundedIntParam(ctx.request().getParam("limit"), "limit", 50, 200);
					BeforeEventsPage page = store.pollEventsBeforeSeq(normChannel, beforeSeq, limit, types,
							includeThreadReplies);
					List<ChannelEvent> events = page.events();
					long oldestSeq = events.isEmpty() ? beforeSeq : events.getFirst().seq();
					long oldestChannelSeq = events.isEmpty() ? 0L : events.getFirst().channelSeq();
					Map<String, Object> resp = new LinkedHashMap<>();
					resp.put("channel", normChannel);
					resp.put("mode", "before");
					resp.put("beforeSeq", beforeSeq);
					resp.put("oldestSeq", oldestSeq);
					resp.put("oldestChannelSeq", oldestChannelSeq);
					resp.put("hasMore", page.hasMore());
					resp.put("count", events.size());
					resp.put("replicaLocal", cluster.mode() == ClusterMode.SPOKE);
					resp.put("events", store.forConsole(events));
					writeJson(ctx, 200, resp);
				} else {
					long afterSeq = parseNonNegativeLongParam(afterRaw, "afterSeq", 0L);
					int limit = parsePositiveBoundedIntParam(ctx.request().getParam("limit"), "limit", 100, 200);
					Long threadSeq = threadSeqRaw != null ? parsePositiveLongParam(threadSeqRaw, "threadSeq") : null;
					long historyResets = eventHub.historyResets();
					PollResult poll = store.pollEventsWithCursor(normChannel, afterSeq, limit + 1, types, null,
							threadSeq, includeThreadReplies);
					List<ChannelEvent> all = poll.events();
					boolean hasMore = all.size() > limit;
					List<ChannelEvent> trimmed = hasMore ? List.copyOf(all.subList(0, limit)) : all;
					long lastSeq;
					long lastChannelSeq;
					if (hasMore) {
						ChannelEvent lastRow = trimmed.get(trimmed.size() - 1);
						lastSeq = lastRow.seq();
						lastChannelSeq = lastRow.channelSeq();
					} else {
						lastSeq = poll.scannedThroughSeq();
						lastChannelSeq = poll.scannedThroughChannelSeq();
					}
					Map<String, Object> resp = new LinkedHashMap<>();
					resp.put("channel", normChannel);
					resp.put("mode", "after");
					resp.put("historyResets", historyResets);
					resp.put("afterSeq", afterSeq);
					resp.put("lastSeq", lastSeq);
					resp.put("lastChannelSeq", lastChannelSeq);
					resp.put("count", trimmed.size());
					resp.put("hasMore", hasMore);
					resp.put("events", store.forConsole(trimmed));
					writeJson(ctx, 200, resp);
				}
			});
		});

		router.post("/api/channels/:channel/messages").handler(bodyHandler).handler(ctx -> {
			if (!authorizeOperator(ctx, true)) {
				return;
			}
			if (operatorRoutes.handleSigned(ctx, "postMessage", ctx.pathParam("channel"))) {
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
				writeJson(ctx, 200, store.forConsole(ev));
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
				writeJson(ctx, 200, store.forConsole(view));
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
		// c1d-3c-2: a phone's stream ends when its key is revoked or the root is reset.
		String reader = ctx.get(OperatorRoutes.PHONE_READER);
		Runnable recheck = reader == null ? () -> {
		} : () -> ctx.vertx().executeBlocking(() -> cluster.operatorDispatcher().stillValid(reader), false)
				.onSuccess(valid -> {
					if (!valid && !finished(resp))
						resp.end();
				});
		resp.setChunked(true);
		resp.putHeader("X-Content-Type-Options", "nosniff");
		resp.putHeader("Content-Type", "text/event-stream; charset=utf-8");
		resp.putHeader("Cache-Control", "no-cache");

		// C1: Register subscriber BEFORE writing `: connected\n\n` so no event committed right as the client
		// observes stream readiness can slip between response headers and listener registration.
		Runnable unsubscribe = eventHub.subscribeSse(ev -> {
			if (channelFilter != null && !channelFilter.isBlank()
					&& !ev.channel().equalsIgnoreCase(channelFilter.trim())) {
				return;
			}
			if (finished(resp)) {
				return;
			}
			try {
				String payload = mapper.writeValueAsString(shown(ev));
				resp.write("id: " + ev.seq() + "\nevent: tigerteam\ndata: " + payload + "\n\n");
			} catch (Exception ignored) {
			}
			// After the event, which tells the phone why its stream ends.
			Object type = ev.details() == null ? null : ev.details().get("eventType");
			if (TigerTeamStore.DEVICE_REVOKED.equals(type) || OperatorEnrollment.RESET.equals(type))
				recheck.run();
		});
		Runnable forgetResets = eventHub.subscribeResets(counter -> writeResets(resp, counter));
		// Also without an event, as when the keys arrive in a copy of the Hub's state.
		long timer = reader == null ? -1 : ctx.vertx().setPeriodic(PHONE_STREAM_RECHECK_MS, id -> recheck.run());
		var ended = new java.util.concurrent.atomic.AtomicBoolean();
		Runnable end = () -> {
			if (!ended.compareAndSet(false, true))
				return;
			unsubscribe.run();
			forgetResets.run();
			if (timer >= 0)
				ctx.vertx().cancelTimer(timer);
		};
		// claude-windows #5716: a revoked phone's stream ends, but its connection can stay open.
		resp.endHandler(v -> end.run());
		resp.closeHandler(v -> end.run());
		resp.exceptionHandler(t -> end.run());
		if (resp.closed()) {
			end.run();
			return;
		}
		resp.write(": connected\n\n");
		// A page that was away learns here whether its events are still valid.
		if (eventHub.appliedResets() > 0)
			writeResets(resp, eventHub.appliedResets());
	}

	/** If the keys cannot be read now, the page still gets the event, but not as the operator's. */
	private ChannelEvent shown(ChannelEvent event) {
		try {
			return store.forConsole(event);
		} catch (RuntimeException e) {
			return OperatorEventMatcher.project(event, OperatorEventMatcher.Proof.failed(OperatorIdentity.UNKNOWN_KEY),
					true);
		}
	}

	/** How often a phone's stream checks its key without an event. */
	static final long PHONE_STREAM_RECHECK_MS = 15_000;

	/** The stream was ended here or its connection closed: nothing more is written to it. */
	private static boolean finished(HttpServerResponse resp) {
		return resp.ended() || resp.closed();
	}

	private static void writeResets(HttpServerResponse resp, long counter) {
		if (!finished(resp))
			resp.write("event: history\ndata: {\"historyResets\":" + counter + "}\n\n");
	}

	private boolean authorizeOperator(RoutingContext ctx, boolean stateChanging) {
		if (OperatorRoutes.onPhone(ctx)) {
			// c1d-3c-2: a read was signed in its headers; a write goes on to its signed path or 401.
			if (!stateChanging && ctx.get(OperatorRoutes.PHONE_READER) == null) {
				OperatorRoutes.refuseOnPhone(ctx);
				return false;
			}
			cluster.alone().demand();
			return true;
		}
		String remoteIp = ctx.request().remoteAddress() != null ? ctx.request().remoteAddress().hostAddress() : null;
		Optional<String> configuredOpToken = config.operatorToken().map(String::trim).filter(s -> !s.isEmpty());
		OperatorAuthDecision decision = evaluateOperatorAccess(remoteIp, ctx.request().getHeader("Host"),
				ctx.request().getHeader("Origin"), ctx.request().getHeader("Sec-Fetch-Site"),
				ctx.request().getHeader("Content-Type"), ctx.request().getHeader("Authorization"),
				ctx.request().getHeader("X-TigerTeam-Operator-Token"), ctx.request().getHeader("X-Forwarded-For"),
				ctx.request().getHeader("Forwarded"), configuredOpToken.orElse(null), stateChanging);
		if (decision.allowed()) {
			ctx.put("taskOperatorMethod", configuredOpToken.isPresent() ? "token" : "loopback-no-token");
			ctx.put(OperatorAuth.METHOD_FIELD,
					configuredOpToken.isPresent() ? OperatorAuth.TOKEN : OperatorAuth.LOOPBACK);
			cluster.alone().demand();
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

	/**
	 * A decision or policy change. Another node than the Hub sends it on, but only with the
	 * operator token, because the Hub cannot see who sits at this machine.
	 */
	private void approvalRoute(RoutingContext ctx, String action, List<String> fields) {
		if (!authorizeOperator(ctx, true))
			return;
		String approvalId = ctx.pathParam("approvalId");
		if (operatorRoutes.handleSigned(ctx, action.equals("resolve") ? "resolveApproval" : "setApprovalPolicy",
				ctx.pathParam("channel"), approvalId == null ? Map.of() : Map.of("approvalId", approvalId)))
			return;
		runBlocking(ctx, () -> {
			var body = parseBody(ctx);
			Map<String, Object> args = new LinkedHashMap<>();
			args.put("action", action);
			args.put("channel", ctx.pathParam("channel"));
			if (ctx.pathParam("approvalId") != null)
				args.put("approvalId", ctx.pathParam("approvalId"));
			for (String key : fields)
				if (body.containsKey(key))
					args.put(key, body.get(key));
			// authorizeOperator has compared the token of the request with this one.
			String token = config.operatorToken().map(String::trim).orElse("");
			if (cluster.mode() == ClusterMode.HUB) {
				writeJson(ctx, 200,
						cluster.operatorApproval(args, token.isEmpty() ? "console-loopback" : "console-token"));
				return;
			}
			if (token.isEmpty())
				requireLocalHubForOperatorWrite();
			writeJson(ctx, 200, cluster.forwardOperatorApproval(args, token));
		});
	}

	private void taskRoute(RoutingContext ctx, String op, boolean mutation) {
		if (!authorizeOperator(ctx, mutation))
			return;
		if (mutation) {
			String action = switch (op) {
			case "createTask" -> "task.create";
			case "updateTask" -> "task.update";
			case "transferTask" -> "task.transfer";
			case "reorderTasks" -> "task.reorder";
			default -> "task.useHub";
			};
			String id = ctx.pathParam("id");
			if (operatorRoutes.handleSigned(ctx, action, ctx.pathParam("channel"),
					id == null ? Map.of() : Map.of("taskId", id)))
				return;
		}
		runBlocking(ctx, () -> {
			if (mutation)
				requireLocalHubForOperatorWrite();
			Map<String, Object> args = new LinkedHashMap<>();
			if (mutation || op.equals("previewTask")) {
				// Neither the actor, its credentials, nor the audit method comes from the browser.
				var body = parseBody(ctx);
				var fields = switch (op) {
				case "createTask", "updateTask" -> List.of("name", "description", "kind", "subject", "assignee",
						"requirements", "dependsOn", "sourceEventSeq", "action", "reason");
				case "transferTask" -> List.of("assignee", "requirements", "position", "reason");
				case "reorderTasks" -> List.of("assignee", "seen", "wanted");
				case "previewTask" -> List.of("assignee", "requirements", "taskId");
				default -> List.<String> of();
				};
				for (String key : List.of("requestId", "taskHistoryId", "expectedRevision", "selected"))
					if (body.containsKey(key))
						args.put(key, body.get(key));
				for (String key : fields)
					if (body.containsKey(key))
						args.put(key, body.get(key));
			} else if (ctx.request().getParam("selected") != null)
				args.put("selected", ctx.request().getParam("selected"));
			String id = ctx.pathParam("id");
			if (id != null)
				args.put("taskId", mutation ? TigerTeamTasks.uuid(id) : id);
			else if (!op.equals("previewTask"))
				args.remove("taskId");
			if (op.equals("useHub"))
				args.put("action", "USE_HUB_TASKS");
			else if ("USE_HUB_TASKS".equals(TigerTeamTasks.str(args, "action")))
				throw new IllegalArgumentException("Use the Hub selection route");
			var answer = store.taskHub().operator(op.equals("useHub") ? "updateTask" : op, ctx.pathParam("channel"),
					args, ctx.get("taskOperatorMethod"));
			answer.put("spoke", cluster.mode() != ClusterMode.HUB);
			if (cluster.mode() != ClusterMode.HUB) {
				answer.put("readOnly", true);
				answer.put("hubUrl", cluster.activeHubUrl());
			}
			ctx.response().putHeader("Cache-Control", "no-store");
			writeJson(ctx, Boolean.TRUE.equals(answer.get("conflict")) ? 409 : 200, answer);
		});
	}

	private void requireLocalHubForOperatorWrite() {
		cluster.awaitChangesAllowed();
		if (cluster.mode() != ClusterMode.HUB) {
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
		String method = ctx.get(OperatorAuth.METHOD_FIELD);
		if (OperatorRoutes.onPhone(ctx) && ctx.get(OperatorRoutes.PHONE_READER) == null) {
			// The phone's surface runs only signed writes, which never come here.
			OperatorRoutes.refuseOnPhone(ctx);
			return;
		}
		ctx.vertx().executeBlocking(() -> OperatorAuth.with(method, () -> {
			// §4: a locked route takes an unsigned body only until the cluster has a Creator key.
			if (OperatorRoutes.unsignedWrite(ctx) && store.operatorLocked()) {
				writeJson(ctx, 401, Map.of("error", OperatorRoutes.SIGNATURE_REQUIRED_TEXT, "code",
						OperatorRoutes.SIGNATURE_REQUIRED));
				return null;
			}
			action.run();
			return null;
		})).onFailure(err -> {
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
		ctx.response().putHeader("X-Content-Type-Options", "nosniff");
		try {
			String json = mapper.writeValueAsString(payload);
			ctx.response().setStatusCode(status).putHeader("Content-Type", "application/json; charset=utf-8").end(json);
		} catch (Exception e) {
			ctx.response().setStatusCode(500).end("{\"error\":\"serialization failed\"}");
		}
	}

	/**
	 * Where {@code GET /} goes when it was asked for by address ({@code 127.0.0.1} or
	 * {@code [::1]}): {@code http://localhost:<port>/} with the same query, or null to serve the
	 * page. {@code port} is 0 while this process does not own both loopback addresses.
	 */
	static String localhostRedirect(String hostHeader, String query, int port) {
		if (port <= 0 || hostHeader == null || !OperatorLoopback.byAddress(extractHostPart(hostHeader)))
			return null;
		return "http://localhost:" + port + "/" + (query == null || query.isEmpty() ? "" : "?" + query);
	}

	private static String str(Object o) {
		return o == null ? null : o.toString();
	}

	private static Long parseOptionalPositiveLongField(Object raw, String fieldName) {
		if (raw == null) {
			return null;
		}
		if (raw instanceof BigInteger bi) {
			if (bi.compareTo(BigInteger.ONE) < 0 || bi.compareTo(BigInteger.valueOf(Long.MAX_VALUE)) > 0) {
				throw new IllegalArgumentException(fieldName + " must be a positive 64-bit integer");
			}
			return bi.longValueExact();
		}
		if (raw instanceof BigDecimal bd) {
			final long exact;
			try {
				exact = bd.longValueExact();
			} catch (ArithmeticException e) {
				throw new IllegalArgumentException(fieldName + " must be a positive 64-bit integer");
			}
			if (exact <= 0L) {
				throw new IllegalArgumentException(fieldName + " must be positive");
			}
			return exact;
		}
		if (raw instanceof Double || raw instanceof Float) {
			double d = ((Number) raw).doubleValue();
			if (!Double.isFinite(d) || d != Math.rint(d) || d < 1.0 || d >= 9007199254740992.0) {
				throw new IllegalArgumentException(fieldName + " must be a positive integer");
			}
			return (long) d;
		}
		if (raw instanceof Number n) {
			long v = n.longValue();
			if (v <= 0L) {
				throw new IllegalArgumentException(fieldName + " must be positive");
			}
			return v;
		}
		String s = raw.toString().trim();
		if (s.isEmpty()) {
			throw new IllegalArgumentException(fieldName + " cannot be blank");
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

	private static boolean parseBooleanParam(String raw, String paramName, boolean defaultValue) {
		if (raw == null || raw.isBlank()) {
			return defaultValue;
		}
		String s = raw.trim();
		if ("true".equalsIgnoreCase(s)) {
			return true;
		}
		if ("false".equalsIgnoreCase(s)) {
			return false;
		}
		throw new IllegalArgumentException(paramName + " must be 'true' or 'false'");
	}

	private static Set<EventType> parseEventTypesParam(String rawCsv) {
		if (rawCsv == null || rawCsv.isBlank()) {
			return Set.of();
		}
		Set<EventType> types = new LinkedHashSet<>();
		for (String part : rawCsv.split(",")) {
			String trimmed = part.trim();
			if (!trimmed.isEmpty()) {
				types.add(EventType.valueOf(trimmed.toUpperCase(Locale.ROOT).replace('-', '_')));
			}
		}
		return Set.copyOf(types);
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
			throw new IllegalArgumentException(paramName + " cannot be negative or non-numeric");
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

	private static int parseNonNegativeBoundedIntParam(String raw, String paramName, int defaultValue, int maxValue) {
		if (raw == null || raw.isBlank()) {
			return defaultValue;
		}
		try {
			int v = Integer.parseInt(raw.trim());
			if (v < 0) {
				throw new IllegalArgumentException(paramName + " cannot be negative");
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
}
