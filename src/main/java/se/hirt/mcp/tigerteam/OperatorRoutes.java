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

import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;

import io.vertx.ext.web.Router;
import io.vertx.ext.web.RoutingContext;
import io.vertx.ext.web.handler.BodyHandler;
import jakarta.enterprise.context.ApplicationScoped;
import jakarta.enterprise.event.Observes;
import jakarta.inject.Inject;
import org.jboss.logging.Logger;

import se.hirt.mcp.tigerteam.OperatorKeys.PairedOperatorKey;
import se.hirt.mcp.tigerteam.OperatorProofs.ProofException;
import se.hirt.mcp.tigerteam.TigerTeamModel.ChannelEvent;
import se.hirt.mcp.tigerteam.TigerTeamModel.ChannelState;
import se.hirt.mcp.tigerteam.TigerTeamModel.ClusterMode;
import se.hirt.mcp.tigerteam.TigerTeamStore.OperatorRefusal;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.ObjectMapper;

/**
 * The Creator key routes of the console (TT-12c §2.3, §2.4.1): enrollment and the signed reset,
 * which only {@code localhost} on the Hub accepts, and the status and device list.
 */
@ApplicationScoped
public class OperatorRoutes {
	private static final Logger LOG = Logger.getLogger(OperatorRoutes.class);
	static final String ENROLL = "/api/operator/enroll";
	static final String RESET = "/api/operator/reset";
	static final String STATUS = "/api/operator/status";
	static final String DEVICES = "/api/operator/devices";
	/** Set on a signed write's {@code 200}: whether it was answered from its receipt. */
	static final String REPLAYED_HEADER = "X-TigerTeam-Replayed";
	static final String DEVICES_REVOKE = "/api/operator/devices/revoke";
	/** TT-12d §2.2: the operator's name. */
	static final String NAME = "/api/operator/name";
	/** §2.3.4: a second browser's passkey, its approval and its denial. */
	static final String PASSKEY_REQUEST = "/api/operator/passkey/request", PAIR_CONFIRM = "/api/operator/pair/confirm",
			PAIR_CANCEL = "/api/operator/pair/cancel";
	/** TT-12e: a phone's QR pairing, started and watched by the console. */
	static final String PAIR_START = "/api/operator/pair/start", PAIR_STATUS = "/api/operator/pair/:pairId";
	private static final long MAX_PASSKEY_REQUEST = 16 * 1024;
	/** The answer of a locked route to an unsigned body (§4). */
	static final String SIGNATURE_REQUIRED = "OPERATOR_SIGNATURE_REQUIRED";
	private static final String UNSIGNED_WRITE = "tigerteam.unsignedOperatorWrite";
	static final String SIGNATURE_REQUIRED_TEXT = "This cluster has a Creator key, so the console must sign this"
			+ " request with a passkey.";
	private static final long MAX_BODY = 32 * 1024;

	@Inject
	TigerTeamConfig config;

	@Inject
	TigerTeamStore store;

	@Inject
	TigerTeamClusterService cluster;

	@Inject
	OperatorLoopback loopback;

	@Inject
	ObjectMapper mapper;

	/** Null for {@link SystemGate}, which is made only when it is first needed. */
	private volatile OperatorOsGate osGate;

	/** §2.3.2, §2.4.1: 3 enrollments in 5 minutes per address, and one at a time. */
	private volatile OperatorRateLimiter limiter = new OperatorRateLimiter(System::nanoTime);

	private static final class SystemGate {
		static final OperatorOsGate GATE = OperatorOsGate.system();
	}

	void registerRoutes(
		@Observes
		Router router) {
		mount(router, false);
	}

	/**
	 * c1d-3c-2 (#5558 item 3): the routes that a paired phone uses on the TLS listener. Enrollment,
	 * reset and the console's own pairing routes stay on loopback.
	 */
	void mountPhone(Router router) {
		mount(router, true);
	}

	private void mount(Router router, boolean phone) {
		BodyHandler body = BodyHandler.create().setBodyLimit(MAX_BODY);
		router.post(DEVICES_REVOKE).handler(body)
				.handler(ctx -> blocking(ctx, () -> signed(ctx, "revokeDevice", "", Map.of())));
		router.post(NAME).handler(body)
				.handler(ctx -> blocking(ctx, () -> signed(ctx, OperatorNamesStore.ACTION, "", Map.of())));
		router.get(STATUS).handler(ctx -> {
			if (consoleRead(ctx))
				blocking(ctx, () -> reply(ctx, 200, status()));
		});
		router.get(DEVICES).handler(ctx -> {
			if (consoleRead(ctx))
				blocking(ctx, () -> reply(ctx, 200, devicesAnswer()));
		});
		if (phone)
			return;
		router.post(ENROLL).handler(body).handler(ctx -> blocking(ctx, () -> enroll(ctx)));
		router.post(RESET).handler(body).handler(ctx -> blocking(ctx, () -> reset(ctx)));
		router.post(PASSKEY_REQUEST).handler(BodyHandler.create().setBodyLimit(MAX_PASSKEY_REQUEST))
				.handler(ctx -> blocking(ctx, () -> passkeyRequest(ctx)));
		router.post(PAIR_CONFIRM).handler(body).handler(ctx -> blocking(ctx, () -> pairConsole(ctx, "pairDevice")));
		router.post(PAIR_CANCEL).handler(body).handler(ctx -> blocking(ctx, () -> pairConsole(ctx, "pairCancel")));
		router.post(PAIR_START).handler(body).handler(ctx -> blocking(ctx, () -> pairConsole(ctx, "pairStart")));
		router.get(PAIR_STATUS).handler(ctx -> {
			if (consoleRead(ctx))
				blocking(ctx, () -> pairStatus(ctx));
		});
	}

	/** Set on every request of the phone's TLS surface (c1d-3c-2). */
	static final String PHONE_SURFACE = "tigerteam.operator.phone";
	/** On the phone's surface: the key that signed the read, once the gate has checked it. */
	static final String PHONE_READER = "tigerteam.operator.phoneReader";
	static final String CLAIMS_HEADER = "X-TigerTeam-Operator-Claims", PROOF_HEADER = "X-TigerTeam-Operator-Proof";
	/** The largest body on the phone's surface, as for the console's own routes. */
	static final long MAX_PHONE_BODY = 4L * 1024L * 1024L;

	static boolean onPhone(RoutingContext ctx) {
		return Boolean.TRUE.equals(ctx.get(PHONE_SURFACE));
	}

	/**
	 * A read on the phone's surface: every GET, and the task preview, which changes nothing. Each
	 * is signed in its headers; everything else is a write, signed in its body.
	 */
	static boolean isPhoneRead(String method, String path) {
		return "GET".equals(method) || "POST".equals(method) && path != null && path.endsWith("/tasks/preview");
	}

	/**
	 * c1d-3c-2: first in front of every console route on the TLS listener, before its body is read.
	 * Neither the operator token nor a loopback address counts here: only a signature.
	 */
	void phoneLimit(RoutingContext ctx) {
		ctx.put(PHONE_SURFACE, Boolean.TRUE);
		var r = ctx.request();
		String peer = r.remoteAddress() == null ? "" : r.remoteAddress().hostAddress();
		// Gemini B1 (§1.1.3): before anything else, as for hello and the pairing routes.
		if (!cluster.isAllowedOperatorPeer(peer)) {
			reply(ctx, 403,
					Map.of("error", "Operator routes are not served to this address", "code", "forbidden_source"));
			return;
		}
		// The phone's app sends neither header; a web page in a browser sends at least one of them.
		if (present(r.getHeader("Origin")) || present(r.getHeader("Sec-Fetch-Site"))) {
			reply(ctx, 403,
					Map.of("error", "The phone's routes are not served to a web page.", "code", "forbidden_origin"));
			return;
		}
		boolean read = isPhoneRead(r.method().name(), r.path());
		long wait = limiter.tryAcquire(
				read ? OperatorRateLimiter.Limit.OPERATOR_READ : OperatorRateLimiter.Limit.OPERATOR_WRITE, peer);
		if (wait > 0) {
			ctx.response().putHeader("Retry-After", Long.toString(wait));
			reply(ctx, 429, Map.of("error", "Too many requests. Try again in " + wait + " seconds.", "code",
					"rate_limited", "retryAfterSeconds", wait));
			return;
		}
		String type = r.getHeader("Content-Type");
		if (!"GET".equals(r.method().name())
				&& (type == null || !type.trim().toLowerCase(Locale.ROOT).startsWith("application/json"))) {
			reply(ctx, 415,
					Map.of("error", "This request needs Content-Type: application/json.", "code", "bad_request"));
			return;
		}
		ctx.next();
	}

	private static boolean present(String header) {
		return header != null && !header.isBlank();
	}

	/**
	 * c1d-3c-2: after the body is read. A read is checked here, against this machine's copy of the
	 * keys; a write goes on to its route, which takes only a signed body here.
	 */
	void phoneRead(RoutingContext ctx) {
		var r = ctx.request();
		if (!isPhoneRead(r.method().name(), r.path())) {
			ctx.next();
			return;
		}
		String claims = r.getHeader(CLAIMS_HEADER), proof = r.getHeader(PROOF_HEADER);
		// Gemini #5609: the same path as the cluster's own signed requests, also for an absolute URI.
		String method = r.method().name(), uri = TigerTeamClusterService.rawPathAndQuery(ctx);
		ctx.vertx()
				.executeBlocking(
						() -> cluster.operatorDispatcher().authorizeRead(claims, proof, method, uri, liveOrigin()),
						false)
				.onSuccess(keyId -> {
					ctx.put(PHONE_READER, keyId);
					ctx.next();
				}).onFailure(err -> {
					if (err instanceof OperatorRefusal refusal) {
						if (refusal.retryAfterSeconds > 0)
							ctx.response().putHeader("Retry-After", Long.toString(refusal.retryAfterSeconds));
						reply(ctx, refusal.status, Map.of("error", refusal.getMessage(), "code", refusal.code));
					} else
						reply(ctx, 500, Map.of("error", "The request failed", "code", "internal"));
				});
	}

	/**
	 * The origin a WebAuthn proof made in this console carries. Until the loopback listener knows
	 * its port, a request is answered with 503 and asked again, not with 500 (#5647).
	 */
	private OperatorProofs.Origin liveOrigin() throws OperatorRefusal {
		int port = loopback.port();
		if (port < 1)
			throw new OperatorRefusal(503, "not_ready", "The console is still starting. Try again in a second.")
					.retryAfter(1);
		return OperatorProofs.Origin.live(port);
	}

	/** On the phone's surface: the answer to a body that is not signed. */
	static void refuseOnPhone(RoutingContext ctx) {
		if (ctx.response().ended())
			return;
		ctx.response().setStatusCode(401).putHeader("Content-Type", "application/json; charset=utf-8")
				.putHeader("X-Content-Type-Options", "nosniff").putHeader("Cache-Control", "no-store")
				.end("{\"error\":\"This request must be signed by a paired device.\",\"code\":\"" + SIGNATURE_REQUIRED
						+ "\"}");
	}

	@FunctionalInterface
	private interface Action {
		void run() throws Exception;
	}

	private void blocking(RoutingContext ctx, Action action) {
		ctx.vertx().executeBlocking(() -> {
			try {
				action.run();
			} catch (OperatorRefusal r) {
				Map<String, Object> out = new LinkedHashMap<>();
				out.put("error", r.getMessage());
				out.put("code", r.code);
				// As the answer of a signed action: a client reads the nameId of stale_name at the top.
				if (r.details instanceof Map<?, ?> m)
					m.forEach((k, v) -> out.putIfAbsent(String.valueOf(k), v));
				else if (r.details != null)
					out.put("blockers", r.details);
				if (r.retryAfterSeconds > 0) {
					out.put("retryAfterSeconds", r.retryAfterSeconds);
					ctx.response().putHeader("Retry-After", Long.toString(r.retryAfterSeconds));
				}
				reply(ctx, r.status, out);
			} catch (ProofException p) {
				reply(ctx, proofStatus(p.code), Map.of("error", p.getMessage(), "code", p.code));
			}
			return null;
		}, false).onFailure(err -> {
			LOG.warn("Operator route failed: " + err.getMessage());
			reply(ctx, 500, Map.of("error", "The request failed", "code", "internal"));
		});
	}

	static int proofStatus(String code) {
		return switch (code) {
		case "bad_request", "clock_skew" -> 400;
		case "generation_mismatch" -> 409;
		case "fresh_touch_required", "insufficient_level" -> 403;
		default -> 401;
		};
	}

	/**
	 * For tests: another check than the operating system's, or null for the operating system's. A
	 * method, so tests reach the bean through its proxy.
	 */
	void useOsGate(OperatorOsGate gate) {
		osGate = gate;
	}

	/**
	 * For tests: a limiter with its own clock, or null for a new one on {@link System#nanoTime}.
	 */
	void useRateLimiter(OperatorRateLimiter rateLimiter) {
		limiter = rateLimiter == null ? new OperatorRateLimiter(System::nanoTime) : rateLimiter;
	}

	private OperatorOsGate osGate() {
		OperatorOsGate gate = osGate;
		return gate == null ? SystemGate.GATE : gate;
	}

	/**
	 * §2.3.4 step 1, self-authenticated (R-9): the new passkey proves itself, so this also works
	 * after enrollment. Only from this machine's browser, 10 a minute.
	 */
	private void passkeyRequest(RoutingContext ctx) throws Exception {
		requireLocalhostMutation(ctx);
		long wait = limiter.tryAcquire(OperatorRateLimiter.Limit.PASSKEY_REQUEST,
				ctx.request().remoteAddress().hostAddress());
		if (wait > 0)
			throw new OperatorRefusal(429, "rate_limited",
					"Too many passkey requests. Try again in " + wait + " seconds.").retryAfter(wait);
		Map<String, Object> answer = cluster.operatorPasskeyRequest(ctx.body().asString(), liveOrigin());
		if (Boolean.TRUE.equals(answer.get("ok"))) {
			reply(ctx, 200, answer.get("result"));
			return;
		}
		Map<String, Object> out = new LinkedHashMap<>(answer);
		out.remove("ok");
		out.remove("status");
		reply(ctx, answer.get("status") instanceof Number n ? n.intValue() : 500, out);
	}

	/** §2.3.2 step 1–4. */
	private void enroll(RoutingContext ctx) throws Exception {
		requireLocalhostMutation(ctx);
		requireHubWithPasskeys();
		if (store.operatorLocked())
			throw new OperatorRefusal(409, "already_enrolled", "This cluster already has a Creator key.");
		gate(store);
		var signed = OperatorEnrollment.signed(json(ctx), "request");
		String clusterId = store.clusterId();
		long now = System.currentTimeMillis();
		var next = OperatorEnrollment.nextAfterRecovery(store.operatorKeys());
		PairedOperatorKey root = OperatorEnrollment.verifiedRoot(signed, clusterId, loopback.port(), now,
				next.generation(), next.previousRootKeyId());
		long epoch = cluster.epoch();
		try (var slot = limiter.enroll(ctx.request().remoteAddress().hostAddress())) {
			if (slot.retryAfterSeconds > 0)
				throw new OperatorRefusal(429, "rate_limited",
						"Too many enrollments, or another one is waiting for its answer. Try again in "
								+ slot.retryAfterSeconds + " seconds.")
						.retryAfter(slot.retryAfterSeconds);
			var answer = osGate().verify(OperatorOsGate.Purpose.ENROLL, OperatorEnrollment.fingerprint16(root.keyId()));
			if (answer == null || !answer.verified())
				throw new OperatorRefusal(answer == null ? 412 : answer.httpStatus(),
						answer == null ? "os_gate_unavailable" : answer.errorCode(),
						answer == null ? "The operating system did not confirm the Creator key." : answer.message());
			var out = store.enrollOperatorRoot(root, proofOf(signed), conn -> recheck(epoch));
			LOG.infof("Enrolled Creator key %s (%s)", OperatorEnrollment.fingerprint16(root.keyId()),
					root.deviceName());
			reply(ctx, 200,
					Map.of("enrolled", out.state().current() != null, "rootKeyId", root.keyId(), "fingerprint16",
							OperatorEnrollment.fingerprint16(root.keyId()), "rootGeneration", root.rootGeneration()));
		}
	}

	/** §2.3.3 (V-1): the new root and the signed end of the old one, in one request. */
	private void reset(RoutingContext ctx) throws Exception {
		requireLocalhostMutation(ctx);
		requireHubWithPasskeys();
		JsonNode body = json(ctx);
		var enroll = OperatorEnrollment.signed(body.get("enrollRoot"), "enrollRoot");
		var reset = OperatorEnrollment.signed(body.get("resetOperator"), "resetOperator");
		String clusterId = store.clusterId();
		long now = System.currentTimeMillis();
		var trust = OperatorTrustAnchor.read(store.dataDirPath());
		if (trust.current() == null)
			throw new OperatorRefusal(409, "not_enrolled", "This cluster has no trusted Creator key to replace.");
		var rows = store.operatorKeys();
		var lookup = OperatorKeyChain.lookup(rows);
		var outgoing = lookup.find(trust.current().rootKeyId());
		if (outgoing == null || outgoing.revokedMs() != null)
			throw new OperatorRefusal(409, "root_changed", "The trusted Creator key is no longer active.");
		long g = outgoing.rootGeneration();
		var newRoot = OperatorEnrollment.verifiedRoot(enroll, clusterId, loopback.port(), now, g + 1, outgoing.keyId());
		OperatorEnrollment.checkReset(reset, clusterId, now, g, newRoot.keyId());
		String signerId = reset.claims().path("keyId").asString("");
		var signer = lookup.find(signerId);
		var chain = new OperatorKeyChain(lookup, clusterId, trust);
		if (signer == null || !OperatorKeys.LEVEL_APPROVE.equals(signer.level()) || signer.rootGeneration() != g
				|| chain.verify(signerId, OperatorKeyChain.Mode.LIVE, now, null) != OperatorKeyChain.Result.VALID)
			throw new OperatorRefusal(403, "insufficient_level",
					"The reset must be signed by an active APPROVE key of the current Creator key.");
		OperatorProofs.verify(reset.proof(), OperatorProofs.claimsInput(reset.claimsBytes()), signer.signer(),
				OperatorProofs.Level.APPROVE, liveOrigin(), clusterId, now, false);
		long epoch = cluster.epoch();
		long ts = reset.claims().path("ts").asLong();
		var out = store.resetOperatorRoot(outgoing.keyId(), ts, signerId, OperatorProofs.b64u(reset.claimsBytes()),
				reset.proof().toString(), newRoot, proofOf(reset), conn -> recheck(epoch));
		LOG.infof("Replaced Creator key %s with %s", OperatorEnrollment.fingerprint16(outgoing.keyId()),
				OperatorEnrollment.fingerprint16(newRoot.keyId()));
		reply(ctx, 200, Map.of("reset", true, "rootKeyId", newRoot.keyId(), "fingerprint16",
				OperatorEnrollment.fingerprint16(newRoot.keyId()), "rootGeneration", newRoot.rootGeneration(),
				"trusted", out.state().current() != null && newRoot.keyId().equals(out.state().current().rootKeyId())));
	}

	private void requireHubWithPasskeys() throws OperatorRefusal {
		if (cluster.mode() != ClusterMode.HUB) {
			String hub = cluster.activeHubNodeId();
			throw new OperatorRefusal(409, "not_hub", "Only the Hub enrolls a Creator key. Open the console on "
					+ (hub == null || hub.isEmpty() ? "the Hub" : hub) + ".");
		}
		if (!loopback.passkeysAllowed())
			throw new OperatorRefusal(409, "ipv6_loopback_occupied", loopback.problem());
	}

	/** Option A (#3688 #1), before the prompt and again in the transaction. */
	private void gate(TigerTeamStore s) throws OperatorRefusal {
		var blockers = OperatorEnrollment.blockers(s.listClusterVoters(), s.listNodes(System.currentTimeMillis()),
				cluster.nodeId(), s.storageInstanceId());
		if (!blockers.isEmpty())
			throw new OperatorRefusal(409, "older_machines", "Every machine of the cluster needs TigerTeam 0.8.0 "
					+ "or later before a Creator key can be enrolled.", blockers);
	}

	private void recheck(long epoch) throws OperatorRefusal {
		if (cluster.mode() != ClusterMode.HUB || cluster.epoch() != epoch)
			throw new OperatorRefusal(409, "hub_changed", "The Hub changed meanwhile. Nothing was changed; try again.");
		gate(store);
	}

	private static Map<String, Object> proofOf(OperatorEnrollment.Signed s) {
		return OperatorEnrollment.operatorProof(OperatorProofs.b64u(s.claimsBytes()), s.proof());
	}

	/**
	 * For a console route that also takes a signed body (§2.2.1): if the body is signed, this runs
	 * it and answers, and the route does nothing more.
	 *
	 * @param channel
	 *            the channel of the route, or null if the claims name it
	 * @return false for a body without claims, which the route handles as before
	 */
	boolean handleSigned(RoutingContext ctx, String action, String channel) {
		return handleSigned(ctx, action, channel, Map.of());
	}

	/** A signed retry of a failed carry-over: on this machine, where the copy and its job are. */
	boolean handleSignedRetry(RoutingContext ctx) {
		if (!hasClaims(ctx) && onPhone(ctx)) {
			refuseOnPhone(ctx);
			return true;
		}
		if (!hasClaims(ctx))
			return refuseUnsigned(ctx);
		blocking(ctx, () -> {
			requireLocalhostMutation(ctx);
			var claims = cluster.operatorDispatcher().authorizeLocal(json(ctx), liveOrigin());
			if (!"retryCarryOver".equals(claims.path("action").asString(null)))
				throw new OperatorRefusal(400, "route_mismatch", "The claims are signed for another action.");
			String file = claims.path("file").asString(null);
			if (file == null || file.isEmpty())
				throw new OperatorRefusal(400, "bad_request", "claims.file must name a copy");
			if (!cluster.carryOver().retry(file))
				throw new OperatorRefusal(404, "no_failed_copy", "No failed carry-over for this copy on this machine.");
			ctx.response().putHeader(REPLAYED_HEADER, "false");
			reply(ctx, 200, Map.of("file", file, "carryOver", CarryOver.WAITING));
		});
		return true;
	}

	private static boolean hasClaims(RoutingContext ctx) {
		String raw = ctx.body() == null ? null : ctx.body().asString();
		try {
			JsonNode body = raw == null || raw.isBlank() ? null : OperatorProofs.STRICT.readTree(raw);
			return body != null && body.isObject() && body.has("claims");
		} catch (RuntimeException e) {
			return false;
		}
	}

	/**
	 * @param pinned
	 *            claims that must name what the route's path names, such as the agent
	 */
	boolean handleSigned(RoutingContext ctx, String action, String channel, Map<String, String> pinned) {
		// Every body that is not a signed one, also one the strict parser refuses, is unsigned here.
		if (!hasClaims(ctx) && onPhone(ctx)) {
			// The phone's surface has no unsigned code to fall back to, enrolled or not.
			refuseOnPhone(ctx);
			return true;
		}
		if (!hasClaims(ctx))
			return refuseUnsigned(ctx);
		blocking(ctx, () -> signed(ctx, action, channel, pinned));
		return true;
	}

	/**
	 * §4 (#448–450): once a Creator key exists, a locked route takes only a signed body. Before
	 * that, the old body still works.
	 *
	 * @return false: the caller runs its unsigned code, which refuses it when locked
	 */
	static boolean refuseUnsigned(RoutingContext ctx) {
		// The route's own code goes on; it checks the lock where it may block (runBlocking).
		ctx.put(UNSIGNED_WRITE, Boolean.TRUE);
		return false;
	}

	/** Whether a locked route got an unsigned body, which it may run only before enrollment. */
	static boolean unsignedWrite(RoutingContext ctx) {
		return Boolean.TRUE.equals(ctx.get(UNSIGNED_WRITE));
	}

	/** §2.4.2: the Hub runs it, a Spoke forwards it; the answer is the Hub's. */
	private void signed(RoutingContext ctx, String action, String channel, Map<String, String> pinned)
			throws Exception {
		// On the phone's surface, the signature is the only proof of who sends it (#5558 item 3).
		if (!onPhone(ctx))
			requireLocalhostMutation(ctx);
		else if (!hasClaims(ctx))
			throw new OperatorRefusal(401, SIGNATURE_REQUIRED, "This request must be signed by a paired device.");
		String raw = ctx.body().asString();
		var claims = OperatorEnrollment.signed(json(ctx), "request").claims();
		if (!action.equals(claims.path("action").asString(null))
				|| channel != null && !channel.equals(claims.path("channel").asString(null)) || pinned.entrySet()
						.stream().anyMatch(p -> !p.getValue().equals(claims.path(p.getKey()).asString(null))))
			throw new OperatorRefusal(400, "route_mismatch",
					"The claims are signed for another action, channel or target than this route.");
		Map<String, Object> answer = cluster.operatorSignedAction(raw, liveOrigin());
		if (Boolean.TRUE.equals(answer.get("ok"))) {
			// The body is the same object as the unsigned route's; the replay is in a header.
			ctx.response().putHeader(REPLAYED_HEADER, String.valueOf(Boolean.TRUE.equals(answer.get("replayed"))));
			reply(ctx, 200, shown(action, answer.get("result")));
			return;
		}
		Map<String, Object> out = new LinkedHashMap<>(answer);
		out.remove("ok");
		out.remove("status");
		reply(ctx, answer.get("status") instanceof Number n ? n.intValue() : 500, out);
	}

	/**
	 * The Hub answers with the stored event. This node checks it, as for every read (TT-12d §3.3).
	 */
	private Object shown(String action, Object result) {
		return switch (action) {
		case "postMessage", "removeMember" -> store.forConsole(mapper.convertValue(result, ChannelEvent.class));
		case "setCoordinator" -> store.forConsole(mapper.convertValue(result, ChannelState.class));
		default -> result;
		};
	}

	/**
	 * Start, confirm and cancel share one console pairing quota of 10 a minute (TT-12de §4.4,
	 * TT-12bc §2.4.1, T-124): each request is charged once, before it is read, and a refused one
	 * changes nothing. TT-12e §4.3: the answer of start has the one-time secret, so no cache may
	 * keep it.
	 */
	private void pairConsole(RoutingContext ctx, String action) throws Exception {
		requireLocalhostMutation(ctx);
		var r = ctx.request();
		long wait = limiter.tryAcquire(OperatorRateLimiter.Limit.PAIR_CONSOLE,
				r.remoteAddress() == null ? "" : r.remoteAddress().hostAddress());
		if (wait > 0)
			throw new OperatorRefusal(429, "rate_limited", "Too many pairings. Try again in " + wait + " seconds.")
					.retryAfter(wait);
		ctx.response().putHeader("Cache-Control", "no-store");
		signed(ctx, action, "", Map.of());
	}

	/** The console's view of the pairing, for a read signed in its session. */
	private void pairStatus(RoutingContext ctx) throws Exception {
		var r = ctx.request();
		cluster.operatorDispatcher().authorizeRead(r.getHeader("X-TigerTeam-Operator-Claims"),
				r.getHeader("X-TigerTeam-Operator-Proof"), "GET", TigerTeamClusterService.rawPathAndQuery(ctx),
				liveOrigin());
		Map<String, Object> answer = cluster.operatorPairStatus(ctx.pathParam("pairId"));
		ctx.response().putHeader("Cache-Control", "no-store");
		if (Boolean.TRUE.equals(answer.get("ok"))) {
			reply(ctx, 200, answer.get("result"));
			return;
		}
		Map<String, Object> out = new LinkedHashMap<>(answer);
		out.remove("ok");
		out.remove("status");
		reply(ctx, answer.get("status") instanceof Number n ? n.intValue() : 500, out);
	}

	/** §2.3.3. */
	Map<String, Object> status() {
		Map<String, Object> out = new LinkedHashMap<>();
		boolean hub = cluster.mode() == ClusterMode.HUB;
		// After --reset-operator: the command reads this status once so the channels hear of it now.
		if (hub)
			store.announceOsRecoveries();
		var trust = OperatorTrustAnchor.read(store.dataDirPath());
		var rows = store.operatorKeys();
		var current = trust.current() == null ? null : OperatorKeyChain.lookup(rows).find(trust.current().rootKeyId());
		out.put("enrolled", store.operatorLocked());
		out.put("rootKeySha256", trust.current() == null ? null : trust.current().rootKeyId());
		out.put("rootFingerprint16",
				trust.current() == null ? null : OperatorEnrollment.fingerprint16(trust.current().rootKeyId()));
		out.put("rootDeviceName", current == null ? null : current.deviceName());
		out.put("enrolledAt", current == null ? null : java.time.Instant.ofEpochMilli(current.createdMs()).toString());
		out.put("rootGeneration", trust.current() == null ? null : trust.current().rootGeneration());
		out.put("pendingSignedReset", trust.pending() != null);
		// §2.3.4 step 2: what the console shows with They match and Deny.
		out.put("pendingPasskeyRequest", cluster.pendingPasskey());
		out.put("ipv6LoopbackOccupied", loopback.occupied());
		if (loopback.occupied())
			out.put("ipv6LoopbackProblem", loopback.problem());
		out.put("hub", hub);
		// --reset-operator checks that it asks the Hub of its own data directory, and names the Hub if not.
		out.put("storageInstanceId", store.storageInstanceId());
		out.put("activeHubNodeId", cluster.activeHubNodeId());
		out.put("activeHubUrl", hub ? null : cluster.activeHubUrl());
		// Every claim names the cluster; resolveApproval with ALLOW signs the epoch of the active Hub (#5355).
		out.put("clusterId", store.clusterId());
		out.put("hubEpoch", hub ? store.approvalEpoch() : cluster.activeHubEpoch());
		out.put("olderHubWarning", cluster.olderHubWarning());
		// TT-12d §2.4: what the next request signs as its nameId.
		out.put("currentName", OperatorCommandDispatcher.currentName(store.operatorName()));
		long active = rows.stream().filter(PairedOperatorKey::active).count();
		out.put("activeKeys", active);
		out.put("revokedKeys", rows.size() - active);
		return out;
	}

	/**
	 * #5368: the keys, all names of the operator with their proofs (TT-12d §2.2) and the machines
	 * that can vote, which the console lists next to the devices.
	 */
	Map<String, Object> devicesAnswer() {
		Map<String, Object> out = new LinkedHashMap<>();
		out.put("keys", devices());
		out.put("names", store.operatorNames());
		var voters = cluster.getClusterStatus().voters();
		out.put("machines", voters == null ? List.of() : voters);
		return out;
	}

	/** #3874: active and revoked keys, with the claims and proofs that let a client check them. */
	List<Map<String, Object>> devices() {
		return deviceRows(store.operatorKeys());
	}

	/** Also what a phone reads after its pairing (TT-12e §4.4). */
	static List<Map<String, Object>> deviceRows(List<OperatorKeys.PairedOperatorKey> rows) {
		List<Map<String, Object>> out = new ArrayList<>();
		for (var k : rows) {
			Map<String, Object> m = new LinkedHashMap<>();
			m.put("keyId", k.keyId());
			m.put("fingerprint16", OperatorEnrollment.fingerprint16(k.keyId()));
			m.put("deviceId", k.deviceId());
			m.put("deviceName", k.deviceName());
			m.put("keyType", k.keyType());
			m.put("level", k.level());
			m.put("rootGeneration", k.rootGeneration());
			m.put("isRoot", k.isRoot());
			m.put("parentKeyId", k.parentKeyId());
			m.put("createdMs", k.createdMs());
			m.put("lastUsedMs", k.lastUsedMs());
			m.put("revokedMs", k.revokedMs());
			m.put("revokedByKeyId", k.revokedByKeyId());
			m.put("publicKeySpki", k.publicKeySpki());
			m.put("credentialId", k.credentialId());
			m.put("rpId", k.rpId());
			m.put("grantClaims", k.grantClaims());
			m.put("grantProof", k.grantProof());
			m.put("revocationClaims", k.revocationClaims());
			m.put("revocationProof", k.revocationProof());
			out.add(m);
		}
		return out;
	}

	/**
	 * §2.3.2: enrollment and reset come only from the page on {@code localhost} of this process,
	 * never through a proxy and never with the operator token alone.
	 */
	private void requireLocalhostMutation(RoutingContext ctx) throws OperatorRefusal {
		var r = ctx.request();
		String remote = r.remoteAddress() != null ? r.remoteAddress().hostAddress() : null;
		String refusal = localhostMutationRefusal(remote, r.getHeader("Host"), r.getHeader("Origin"),
				r.getHeader("Sec-Fetch-Site"), r.getHeader("Content-Type"), r.getHeader("X-Forwarded-For"),
				r.getHeader("Forwarded"), loopback.port());
		for (String name : List.of("Host", "Origin", "Sec-Fetch-Site", "Content-Type"))
			if (r.headers().getAll(name).size() > 1)
				refusal = "The request repeats its " + name + " header.";
		if (refusal != null)
			throw new OperatorRefusal(403, "localhost_only", refusal);
	}

	static String localhostMutationRefusal(
		String remote, String host, String origin, String secFetchSite, String contentType, String xForwardedFor,
		String forwarded, int port) {
		if (port <= 0)
			return "The console has not finished starting.";
		if (!TigerTeamTlsAndAuth.isLoopbackHost(remote))
			return "A Creator key is enrolled only on this machine.";
		if (xForwardedFor != null && !xForwardedFor.isBlank() || forwarded != null && !forwarded.isBlank())
			return "A Creator key is never enrolled through a proxy.";
		String local = "localhost:" + port;
		if (host == null || !host.trim().equalsIgnoreCase(local))
			return "Open the console as http://" + local + "/ to use a passkey.";
		if (origin == null || !origin.trim().equals("http://" + local))
			return "This request must come from the console page on http://" + local + ".";
		if (secFetchSite == null || !"same-origin".equals(secFetchSite.trim().toLowerCase(Locale.ROOT)))
			return "This request must come from the console page itself.";
		if (contentType == null || !contentType.trim().toLowerCase(Locale.ROOT).startsWith("application/json"))
			return "This request needs Content-Type: application/json.";
		return null;
	}

	/** Console reads: loopback, or the operator token where it is configured (as the console). */
	private boolean consoleRead(RoutingContext ctx) {
		if (onPhone(ctx)) {
			if (ctx.get(PHONE_READER) != null)
				return true;
			refuseOnPhone(ctx);
			return false;
		}
		var r = ctx.request();
		String remote = r.remoteAddress() != null ? r.remoteAddress().hostAddress() : null;
		var decision = OperatorWebConsole.evaluateOperatorAccess(remote, r.getHeader("Host"), r.getHeader("Origin"),
				r.getHeader("Sec-Fetch-Site"), r.getHeader("Content-Type"), r.getHeader("Authorization"),
				r.getHeader("X-TigerTeam-Operator-Token"), r.getHeader("X-Forwarded-For"), r.getHeader("Forwarded"),
				config.operatorToken().map(String::trim).filter(s -> !s.isEmpty()).orElse(null), false);
		if (decision.allowed())
			return true;
		reply(ctx, decision.statusCode(), Map.of("error", decision.reason()));
		return false;
	}

	private JsonNode json(RoutingContext ctx) throws ProofException {
		String raw = ctx.body() == null ? null : ctx.body().asString();
		if (raw == null || raw.isBlank())
			throw new ProofException("bad_request", "The request has no body");
		try {
			return OperatorProofs.STRICT.readTree(raw);
		} catch (RuntimeException e) {
			throw new ProofException("bad_request", "The body is not valid JSON");
		}
	}

	private void reply(RoutingContext ctx, int status, Object payload) {
		if (ctx.response().ended())
			return;
		String json;
		try {
			json = mapper.writeValueAsString(payload);
		} catch (RuntimeException e) {
			status = 500;
			json = "{\"error\":\"serialization failed\"}";
		}
		ctx.response().setStatusCode(status).putHeader("Content-Type", "application/json; charset=utf-8")
				.putHeader("X-Content-Type-Options", "nosniff").putHeader("Cache-Control", "no-store").end(json);
	}
}
