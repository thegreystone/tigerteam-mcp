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

import java.nio.charset.StandardCharsets;
import java.security.SecureRandom;
import java.sql.Connection;
import java.sql.SQLException;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Base64;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.function.LongSupplier;

import se.hirt.mcp.tigerteam.OperatorKeys.PairedOperatorKey;
import se.hirt.mcp.tigerteam.OperatorProofs.Level;
import se.hirt.mcp.tigerteam.OperatorProofs.Origin;
import se.hirt.mcp.tigerteam.OperatorProofs.ProofException;
import se.hirt.mcp.tigerteam.TigerTeamModel.ChannelEvent;
import se.hirt.mcp.tigerteam.TigerTeamModel.ChannelMember;
import se.hirt.mcp.tigerteam.TigerTeamModel.ClusterVoter;
import se.hirt.mcp.tigerteam.TigerTeamModel.DocumentSummary;
import se.hirt.mcp.tigerteam.TigerTeamModel.MessageKind;
import se.hirt.mcp.tigerteam.TigerTeamModel.ProcessedRequestRecord;
import se.hirt.mcp.tigerteam.TigerTeamStore.OperatorRefusal;
import se.hirt.mcp.tigerteam.TigerTeamStore.StoreMutation;
import tools.jackson.databind.JsonNode;

/**
 * Runs a signed request of the operator on the Hub in one write transaction (TT-12c §2.4.2): the
 * claims, the key chain, the level and the proof come first, then the receipt of an earlier copy,
 * then the action. Each event the action writes carries the proof, and must read back as
 * {@code verified} before the transaction commits; otherwise the request is refused with
 * {@code 422}, because the server would have stored something other than what was signed.
 */
final class OperatorCommandDispatcher {
	/** §2.4.2: the most a forwarded envelope may have. */
	static final int MAX_FORWARDED_BYTES = 16 * 1024;
	/** The actions of this stage and the level each needs (§2.2.2). */
	static final Map<String, Level> ACTIONS = Map.ofEntries(Map.entry("postMessage", Level.SIGN),
			Map.entry("writeDocument", Level.SIGN), Map.entry("createChannel", Level.SIGN),
			Map.entry("forceReleaseLock", Level.SIGN), Map.entry("revokeDevice", Level.APPROVE),
			Map.entry("setCoordinator", Level.APPROVE), Map.entry("removeMember", Level.APPROVE),
			Map.entry("resetSession", Level.APPROVE), Map.entry("releaseName", Level.APPROVE),
			Map.entry("forgetMachine", Level.APPROVE), Map.entry("retryCarryOver", Level.SIGN),
			Map.entry("task.create", Level.SIGN), Map.entry("task.update", Level.SIGN),
			Map.entry("task.transfer", Level.SIGN), Map.entry("task.reorder", Level.SIGN),
			Map.entry("task.useHub", Level.SIGN), Map.entry("resolveApproval", Level.SIGN),
			Map.entry("setApprovalPolicy", Level.APPROVE), Map.entry("pairDevice", Level.APPROVE),
			Map.entry("pairCancel", Level.SIGN), Map.entry("pairStart", Level.APPROVE),
			Map.entry(OperatorNamesStore.ACTION, Level.APPROVE));
	/** The engine's operation for each task action. */
	private static final Map<String, String> TASK_OPS = Map.of("task.create", "createTask", "task.update", "updateTask",
			"task.transfer", "transferTask", "task.reorder", "reorderTasks", "task.useHub", "updateTask");
	/**
	 * These run on the machine whose console got them, never at the Hub (§2.2.2: "None (local)").
	 */
	static final Set<String> LOCAL = Set.of("retryCarryOver");
	/** Signed with {@code channel: ""}, because they concern the whole cluster. */
	private static final Set<String> CLUSTER = Set.of("revokeDevice", "forgetMachine", "retryCarryOver", "pairDevice",
			"pairCancel", "pairStart", OperatorNamesStore.ACTION);

	/** What the dispatcher answers. {@code result} is what the route returns as JSON. */
	record Outcome(String action, boolean replayed, Object result, Runnable afterCommit) {
		Outcome(String action, boolean replayed, Object result) {
			this(action, replayed, result, null);
		}
	}

	private final TigerTeamStore store;
	private final LongSupplier clock;

	private final OperatorPasskeyPairingService passkeys;
	private final OperatorPairingService pairings;
	private final PairingNetwork network;

	/** What {@code pairStart} needs of the cluster: a listener for phones, and its addresses. */
	interface PairingNetwork {
		/** No listener and no machines: a QR pairing cannot start. */
		PairingNetwork NONE = new PairingNetwork() {
			@Override
			public void prepare() {
			}

			@Override
			public List<ClusterVoter> voters() {
				return List.of();
			}
		};

		/**
		 * Starts the listener for phones where the configuration allows it. Called before the
		 * transaction, because it can wait for a socket.
		 */
		void prepare();

		/** The machines for the QR code, with the addresses that phones can reach. */
		List<ClusterVoter> voters();
	}

	OperatorCommandDispatcher(TigerTeamStore store, LongSupplier clock) {
		this(store, clock, new OperatorPasskeyPairingService(java.time.InstantSource.system(), () -> -1));
	}

	OperatorCommandDispatcher(TigerTeamStore store, LongSupplier clock, OperatorPasskeyPairingService passkeys) {
		this(store, clock, passkeys,
				new OperatorPairingService(java.time.InstantSource.system(), new SecureRandom(), () -> -1),
				PairingNetwork.NONE);
	}

	/**
	 * @param passkeys
	 *            the Hub's waiting passkey requests (§2.3.4), which {@code pairDevice} confirms
	 * @param pairings
	 *            the Hub's QR pairing of a phone (TT-12e), which {@code pairStart} starts
	 */
	OperatorCommandDispatcher(TigerTeamStore store, LongSupplier clock, OperatorPasskeyPairingService passkeys,
			OperatorPairingService pairings, PairingNetwork network) {
		this.store = store;
		this.clock = clock;
		this.passkeys = passkeys;
		this.pairings = pairings;
		this.network = network;
	}

	/**
	 * @param origin
	 *            the console's own origin for a request from this machine's browser, or
	 *            {@link Origin#FORWARDED} for one that a Spoke forwarded
	 */
	Outcome execute(JsonNode request, Origin origin) throws OperatorRefusal {
		if (isPairStart(request)) {
			// Only for the operator: nobody else may open a socket. The transaction checks it again.
			authorizePairStart(request, origin);
			network.prepare();
		}
		Outcome out = executeInTx(request, origin);
		// The task engine counts the voters again, after the commit, as for the unsigned route.
		if ("forgetMachine".equals(out.action()) && !out.replayed())
			store.votersChanged();
		if (out.afterCommit() != null)
			out.afterCommit().run();
		return out;
	}

	private Outcome executeInTx(JsonNode request, Origin origin) throws OperatorRefusal {
		OperatorEnrollment.Signed s;
		try {
			s = OperatorEnrollment.signed(request, "request");
		} catch (ProofException e) {
			throw refusal(e);
		}
		JsonNode c = s.claims();
		JsonNode payload = request.get("payload");
		if (payload != null && !payload.isNull() && !payload.isObject())
			throw new OperatorRefusal(400, "bad_request", "payload must be an object");
		String action = text(c, "action");
		Level listed = action == null ? null : ACTIONS.get(action);
		if (listed == null || LOCAL.contains(action))
			throw new OperatorRefusal(400, "unknown_action", "This server cannot run the action '" + action + "'.");
		// §2.2.2: a denial is signed in a session, an allow needs a fresh touch.
		Level required = action.equals("resolveApproval") && "ALLOW".equals(text(c, "decision")) ? Level.APPROVE
				: listed;
		long now = clock.getAsLong();
		String clusterId = store.clusterId();
		common(c, clusterId, action, now);
		String keyId = c.path("keyId").asString();
		String requestId = c.path("requestId").asString();
		String claimsSha = OperatorProofs.sha256Hex(s.claimsBytes());
		String claimsB64u = OperatorProofs.b64u(s.claimsBytes());
		Map<String, Object> operatorProof = OperatorEnrollment.operatorProof(claimsB64u, s.proof());

		// What a refused or failed request must undo outside the database, such as a confirmation.
		List<Runnable> undo = new ArrayList<>();
		try {
			return signedWrite(s, c, payload, action, required, origin, clusterId, now, keyId, requestId, claimsSha,
					claimsB64u, operatorProof, undo);
		} catch (OperatorRefusal | RuntimeException e) {
			undo.forEach(Runnable::run);
			throw e;
		}
	}

	private Outcome signedWrite(
		OperatorEnrollment.Signed s, JsonNode c, JsonNode payload, String action, Level required, Origin origin,
		String clusterId, long now, String keyId, String requestId, String claimsSha, String claimsB64u,
		Map<String, Object> operatorProof, List<Runnable> undo) throws OperatorRefusal {
		return store.signedWrite((conn, emitted) -> {
			// Authenticate and authorize first (T-10 #3): nobody learns whether a request ID was used.
			var auth = authenticate(conn, s, action, required, origin, clusterId, now);
			PairedOperatorKey key = auth.key();
			OperatorProofs.Verified verified = auth.verified();

			ProcessedRequestRecord receipt;
			try {
				receipt = TigerTeamStore.findSignedReceiptInTx(conn, requestId, action, claimsSha);
			} catch (TigerTeamStore.ReceiptConflict e) {
				throw new OperatorRefusal(409, "request_id_reused", e.getMessage());
			}
			if (receipt != null)
				return new Outcome(action, true, replay(conn, action, receipt, c, payload, claimsB64u, now));

			// After the receipt: a copy of an old request is answered also after a change of the name.
			var name = store.operatorName(conn);
			if (!action.equals(OperatorNamesStore.ACTION)) // It compares its gen as well.
				requireCurrentName(c, name);

			int before = emitted.size();
			Done done;
			try {
				done = OperatorAuth.signed(verified.method().wire, operatorProof,
						() -> run(conn, emitted, action, c, payload, key, claimsB64u, s.proof().toString(),
								operatorProof, verified.method().wire, now, undo));
			} catch (OperatorRefusal | SQLException e) {
				throw e;
			} catch (IllegalArgumentException e) {
				throw new OperatorRefusal(400, "bad_request", e.getMessage());
			} catch (SecurityException e) {
				throw new OperatorRefusal(403, "forbidden", e.getMessage());
			} catch (IllegalStateException e) {
				// The state moved on since the operator looked: an old policy revision or Hub epoch.
				throw new OperatorRefusal(409, "conflict", e.getMessage());
			} catch (Exception e) {
				throw new IllegalStateException(e.getMessage(), e);
			}
			requireStoredAsSigned(emitted.subList(before, emitted.size()), c,
					name == null ? null : name.operatorAlias());
			OperatorKeys.touch(conn, keyId, now);
			TigerTeamStore.recordSignedReceiptInTx(conn, requestId, action, claimsSha, done.channel, done.target,
					done.version, now);
			return new Outcome(action, false, done.result, done.afterCommit);
		});
	}

	private record Authenticated(PairedOperatorKey key, OperatorProofs.Verified verified) {
	}

	private Authenticated authenticate(
		Connection conn, OperatorEnrollment.Signed s, String action, Level required, Origin origin, String clusterId,
		long now) throws OperatorRefusal, SQLException {
		return authenticate(OperatorKeys.all(conn), s, action, required, origin, clusterId, now);
	}

	private Authenticated authenticate(
		List<PairedOperatorKey> rows, OperatorEnrollment.Signed s, String action, Level required, Origin origin,
		String clusterId, long now) throws OperatorRefusal {
		String keyId = s.claims().path("keyId").asString();
		var trust = OperatorTrustAnchor.read(store.dataDirPath());
		var lookup = OperatorKeyChain.lookup(rows);
		var chain = new OperatorKeyChain(lookup, clusterId, trust);
		var result = chain.verify(keyId, OperatorKeyChain.Mode.LIVE, now, null);
		if (result != OperatorKeyChain.Result.VALID)
			throw new OperatorRefusal(403, result.code, "The key that signed this request is not valid here.");
		PairedOperatorKey key = lookup.find(keyId);
		if (!key.grantedLevel().covers(required))
			throw new OperatorRefusal(403, "insufficient_level", action + " needs a key of level " + required);
		OperatorProofs.Verified verified;
		try {
			verified = OperatorProofs.verify(s.proof(), OperatorProofs.claimsInput(s.claimsBytes()), key.signer(),
					key.grantedLevel(), origin, clusterId, now, required == Level.SIGN);
		} catch (ProofException e) {
			throw refusal(e);
		}
		if (!verified.level().covers(required))
			throw new OperatorRefusal(403, "insufficient_level", action + " needs a fresh passkey touch");
		return new Authenticated(key, verified);
	}

	/**
	 * The fields of a signed read (§2.2.1). It names itself with {@code nonce}, as the console and
	 * the phone sign it, or with {@code requestId} (#5558), never with both.
	 */
	private static final Set<String> READ_FIELDS = Set.of("v", "clusterId", "keyId", "ts", "action", "method", "path");
	private static final Set<String> READ_OPTIONAL = Set.of("nameId", "channel");
	/** Nonces of signed reads, until they are too old to be accepted again. */
	private final Map<String, Long> readNonces = new LinkedHashMap<>();
	static final int MAX_READ_NONCES = 65_536;

	/**
	 * A signed read: claims and proof from the {@code X-TigerTeam-Operator-Claims} and
	 * {@code X-TigerTeam-Operator-Proof} headers, each base64url. It is checked against this
	 * machine's copy of the keys and writes nothing. A {@code SIGN} key or its session is enough.
	 *
	 * @param pathAndQuery
	 *            the request's raw path with its query, which the claims must name
	 * @return the key that signed it
	 */
	String authorizeRead(String claimsHeader, String proofHeader, String method, String pathAndQuery, Origin origin)
			throws OperatorRefusal {
		if (claimsHeader == null || claimsHeader.isBlank() || proofHeader == null || proofHeader.isBlank())
			throw new OperatorRefusal(401, "OPERATOR_SIGNATURE_REQUIRED",
					"This read needs the X-TigerTeam-Operator-Claims and X-TigerTeam-Operator-Proof headers.");
		OperatorEnrollment.Signed s;
		try {
			byte[] bytes = OperatorProofs.b64uDecode(claimsHeader.trim(), "claims");
			JsonNode claims = OperatorProofs.parseStrict(bytes, OperatorProofs.MAX_CLAIMS_BYTES, "claims");
			// #5558: the console sends the proof in base64url, the phone as JSON.
			String proofText = proofHeader.trim();
			byte[] proofBytes = proofText.startsWith("{") ? proofText.getBytes(StandardCharsets.UTF_8)
					: OperatorProofs.b64uDecode(proofText, "proof");
			JsonNode proof = OperatorProofs.parseStrict(proofBytes, OperatorProofs.MAX_CLAIMS_BYTES, "proof");
			if (claims == null || !claims.isObject() || proof == null || !proof.isObject())
				throw new ProofException("bad_request", "claims and proof must be objects");
			s = new OperatorEnrollment.Signed(bytes, claims, proof);
		} catch (ProofException e) {
			throw refusal(e);
		}
		JsonNode c = s.claims();
		var names = new java.util.HashSet<String>();
		c.propertyNames().forEach(names::add);
		boolean byNonce = names.remove("nonce"), byRequestId = names.remove("requestId");
		names.removeAll(READ_OPTIONAL);
		if (!names.equals(READ_FIELDS) || byNonce == byRequestId)
			throw new OperatorRefusal(400, "bad_request",
					"A signed read has the fields " + READ_FIELDS + " and either nonce or requestId");
		for (String optional : READ_OPTIONAL)
			if (c.has(optional) && !"".equals(text(c, optional)))
				throw new OperatorRefusal(400, "bad_request", "A signed read has " + optional + " '' or none");
		long now = clock.getAsLong();
		String clusterId = store.clusterId();
		if (!OperatorProofs.isOne(c.get("v")) || !clusterId.equals(text(c, "clusterId")))
			throw new OperatorRefusal(400, "bad_request", "claims need v 1 and this cluster's clusterId");
		if (!OperatorProofs.isKeyId(text(c, "keyId")))
			throw new OperatorRefusal(400, "bad_request", "claims.keyId must be a key ID");
		if (!"read".equals(text(c, "action")) || !method.equals(text(c, "method"))
				|| !pathAndQuery.equals(text(c, "path")))
			throw new OperatorRefusal(400, "route_mismatch", "The read is signed for another method or path.");
		long ts;
		String nonce = byNonce ? text(c, "nonce") : text(c, "requestId");
		try {
			ts = OperatorProofs.epochMs(c.get("ts"));
			if (byNonce && (nonce == null || OperatorProofs.b64uDecode(nonce, "claims.nonce").length != 16))
				throw new ProofException("bad_request", "claims.nonce must be 16 bytes in base64url");
			if (byRequestId && (nonce == null || nonce.length() < 16 || nonce.length() > 64))
				throw new ProofException("bad_request", "claims.requestId must have 16 to 64 characters");
		} catch (ProofException e) {
			throw refusal(e);
		}
		if (Math.abs(now - ts) > OperatorProofs.MAX_CLOCK_SKEW_MS)
			throw new OperatorRefusal(400, "clock_skew", "claims.ts is more than 5 minutes from this machine's clock");
		var auth = authenticate(store.operatorKeys(), s, "read", Level.SIGN, origin, clusterId, now);
		// Last, so a refused read uses no nonce. Older than twice the allowed skew, a copy fails on ts.
		synchronized (readNonces) {
			var it = readNonces.values().iterator();
			while (it.hasNext()) {
				long seen = it.next();
				if (readNonces.size() < MAX_READ_NONCES && now - seen <= 2 * OperatorProofs.MAX_CLOCK_SKEW_MS)
					break;
				it.remove();
			}
			if (readNonces.putIfAbsent(auth.key().keyId() + " " + nonce, now) != null)
				throw new OperatorRefusal(409, "read_replayed", "This signed read was sent before. Sign it again.");
		}
		return auth.key().keyId();
	}

	/**
	 * For a stream that a signed read opened (c1d-3c-2): whether its key is still valid here. A
	 * revoked key, or one whose root was reset, ends the stream.
	 */
	boolean stillValid(String keyId) {
		try {
			var chain = new OperatorKeyChain(OperatorKeyChain.lookup(store.operatorKeys()), store.clusterId(),
					OperatorTrustAnchor.read(store.dataDirPath()));
			return chain.verify(keyId, OperatorKeyChain.Mode.LIVE, clock.getAsLong(),
					null) == OperatorKeyChain.Result.VALID;
		} catch (RuntimeException e) {
			return false;
		}
	}

	/**
	 * A local action: checked here against this machine's copy of the keys, and done by the caller.
	 * It writes no event and no receipt, so a copy of it is just done again.
	 *
	 * @return the verified claims
	 */
	JsonNode authorizeLocal(JsonNode request, Origin origin) throws OperatorRefusal {
		OperatorEnrollment.Signed s;
		try {
			s = OperatorEnrollment.signed(request, "request");
		} catch (ProofException e) {
			throw refusal(e);
		}
		JsonNode c = s.claims();
		String action = text(c, "action");
		if (action == null || !LOCAL.contains(action))
			throw new OperatorRefusal(400, "unknown_action", "'" + action + "' is not an action of this machine.");
		long now = clock.getAsLong();
		String clusterId = store.clusterId();
		common(c, clusterId, action, now);
		// Read only: a Spoke must not write its replicated tables (last_used is the Hub's).
		store.signedWrite((conn, emitted) -> {
			var auth = authenticate(conn, s, action, ACTIONS.get(action), origin, clusterId, now);
			requireCurrentName(c, store.operatorName(conn));
			return auth;
		});
		return c;
	}

	/**
	 * TT-12d §2.4: each event keeps the name that its request was signed with, so that must be the
	 * one that counts now.
	 */
	private static void requireCurrentName(JsonNode c, OperatorNames.Entry current) throws OperatorRefusal {
		if (!c.path("nameId").asString("").equals(current == null ? "" : current.nameId()))
			throw staleName(current);
	}

	/** The client signs again with this {@code nameId}. */
	private static OperatorRefusal staleName(OperatorNames.Entry current) {
		Map<String, Object> details = new LinkedHashMap<>();
		details.put("nameId", current == null ? "" : current.nameId());
		details.put("currentName", currentName(current));
		return new OperatorRefusal(409, "stale_name",
				"The operator's name has changed in the meantime. Sign again with the current name.", details);
	}

	/** Null without a name. A name that was removed has its own row, with empty texts. */
	static Map<String, Object> currentName(OperatorNames.Entry entry) {
		return entry == null ? null
				: nameFields(entry.nameId(), entry.gen(), entry.operatorName(), entry.operatorAlias());
	}

	private static Map<String, Object> nameFields(String nameId, long gen, String name, String alias) {
		Map<String, Object> out = new LinkedHashMap<>();
		out.put("nameId", nameId);
		out.put("gen", gen);
		out.put("name", name);
		out.put("alias", alias);
		return out;
	}

	/** The same for a copy of the request: its claims are the row, and its ID is their hash. */
	private static Map<String, Object> nameResult(JsonNode c, String claimsB64u) throws OperatorRefusal {
		var out = nameFields(claimsSha(claimsB64u), number(c, "gen"), textOrRefuse(c, "name"),
				textOrRefuse(c, "alias"));
		out.put("signedMs", number(c, "ts"));
		return out;
	}

	/** What the receipt keeps of a request: enough to answer a copy of it again. */
	private record Done(Object result, String channel, String target, long version, Runnable afterCommit) {
		Done(Object result, String channel, String target, long version) {
			this(result, channel, target, version, null);
		}
	}

	private Done run(
		Connection conn, List<StoreMutation> emitted, String action, JsonNode c, JsonNode payload,
		PairedOperatorKey key, String claimsB64u, String proofJson, Map<String, Object> operatorProof, String method,
		long now, List<Runnable> undo) throws OperatorRefusal, SQLException {
		String channel = c.path("channel").asString();
		return switch (action) {
		case "postMessage" -> {
			String body = payloadText(payload, "body");
			requireSha(c, "bodySha256", body);
			if (body.isBlank())
				throw unstorable("The message body is empty.");
			String kindText = textOrRefuse(c, "kind");
			MessageKind kind;
			try {
				kind = MessageKind.valueOf(kindText);
			} catch (IllegalArgumentException e) {
				throw new OperatorRefusal(400, "bad_request", "Unknown message kind '" + kindText + "'.");
			}
			String subject = textOrRefuse(c, "subject");
			if (!subject.equals(subject.trim()))
				throw unstorable("The subject has spaces at its start or end.");
			long replyTo = number(c, "replyToSeq");
			boolean broadcast = flag(c, "broadcast");
			List<String> mentions = texts(c, "mentions");
			ChannelEvent e = store.signedPostMessageInTx(conn, emitted, channel, kind, subject, body, mentions,
					replyTo == 0 ? null : replyTo, broadcast);
			yield new Done(e, channel, Long.toString(e.seq()), e.seq());
		}
		case "writeDocument" -> {
			String content = payloadText(payload, "content");
			requireSha(c, "contentSha256", content);
			String docName = textOrRefuse(c, "docName");
			if (!docName.equals(TigerTeamStore.normalizeDocName(docName)))
				throw unstorable(
						"The document name would be stored as '" + TigerTeamStore.normalizeDocName(docName) + "'.");
			String summary = textOrRefuse(c, "summary");
			if (!summary.equals(summary.trim()))
				throw unstorable("The summary has spaces at its start or end.");
			JsonNode expected = c.get("expectedVersion");
			if (expected == null || !expected.isNull() && !expected.isIntegralNumber())
				throw new OperatorRefusal(400, "bad_request", "claims.expectedVersion must be a number or null.");
			var doc = store.writeDocumentInTx(conn, emitted, channel, docName, TigerTeamModel.OPERATOR_ACTOR, content,
					expected.isNull() ? null : expected.longValue(), summary, textOrRefuse(c, "coordinatorAccess"),
					textOrRefuse(c, "collaboratorAccess"), null);
			// T-113/T-139: the receipt keeps the event of this revision, not its number, which a
			// document written again at the same path starts over.
			long writeSeq = 0;
			for (var m : emitted)
				if (m.event() != null && docName.equals(m.event().targetId())
						&& (m.event().type() == TigerTeamModel.EventType.DOCUMENT_CREATED
								|| m.event().type() == TigerTeamModel.EventType.DOCUMENT_UPDATED))
					writeSeq = m.event().seq();
			if (writeSeq == 0)
				throw new IllegalStateException("The write of " + docName + " left no event.");
			yield new Done(doc, channel, docName, writeSeq);
		}
		case "createChannel" -> {
			String plan = payloadText(payload, "initialPlan");
			requireSha(c, "initialPlanSha256", plan);
			if (plan.isBlank())
				throw unstorable("The first PLAN.md is empty.");
			String description = textOrRefuse(c, "description");
			if (!description.equals(description.trim()))
				throw unstorable("The description has spaces at its start or end.");
			var created = store.signedCreateChannelInTx(conn, emitted, channel, description, plan);
			yield new Done(created, channel, channel, 1);
		}
		case "forceReleaseLock" -> {
			String lockKey = textOrRefuse(c, "lockKey");
			if (!lockKey.equals(TigerTeamStore.normalizeLockKey(lockKey)))
				throw unstorable("The lock key would be stored as '" + TigerTeamStore.normalizeLockKey(lockKey) + "'.");
			String reason = textOrRefuse(c, "reason");
			if (!reason.equals(reason.trim()) || reason.length() > TigerTeamStore.MAX_LOCK_PURPOSE_CHARS)
				throw unstorable("The reason must have no spaces at its start or end and at most "
						+ TigerTeamStore.MAX_LOCK_PURPOSE_CHARS + " characters.");
			var forced = store.signedForceReleaseLockInTx(conn, emitted, channel, lockKey, reason, now);
			// The receipt keeps the release event, or 0 when there was no lock (as the unsigned route).
			yield new Done(forced.result(), channel, lockKey, forced.seq());
		}
		case "revokeDevice" -> {
			String deviceId = textOrRefuse(c, "deviceId");
			String reason = textOrRefuse(c, "reason");
			if (deviceId.isEmpty() || reason.length() > OperatorEnrollment.MAX_REASON)
				throw new OperatorRefusal(400, "bad_request",
						"claims.deviceId must name a device and claims.reason have at most 512 characters.");
			var revoked = store.revokeDeviceInTx(conn, emitted, deviceId, reason, key.keyId(), c.path("ts").asLong(),
					claimsB64u, proofJson, operatorProof);
			yield new Done(Map.of("deviceId", deviceId, "revokedKeyIds", revoked), "", deviceId, revoked.size());
		}
		case OperatorNamesStore.ACTION -> {
			OperatorNames.Entry entry;
			try {
				entry = store.setOperatorNameInTx(conn, emitted, claimsB64u, proofJson, operatorProof, now);
			} catch (OperatorNamesStore.StaleNameException e) {
				throw staleName(e.current);
			} catch (OperatorNamesStore.NameTakenException e) {
				throw new OperatorRefusal(409, "name_taken", e.getMessage(), Map.of("conflicts", e.conflicts));
			}
			yield new Done(nameResult(c, claimsB64u), "", entry.nameId(), entry.gen());
		}
		case "setCoordinator" -> {
			String agentId = agentOrRefuse(c);
			String reason = reasonOrRefuse(c);
			var state = store.setCoordinatorInTx(conn, emitted, channel, agentId, TigerTeamModel.OPERATOR_ACTOR,
					reason);
			yield new Done(state, channel, agentId, 0);
		}
		case "removeMember" -> {
			String agentId = agentOrRefuse(c);
			String guid = textOrRefuse(c, "expectedAgentGuid");
			String reason = reasonOrRefuse(c);
			var event = store.signedRemoveMemberInTx(conn, emitted, channel, agentId, guid, reason);
			yield new Done(event, channel, agentId, event.seq());
		}
		case "resetSession" -> {
			String agentId = agentOrRefuse(c);
			int start = emitted.size();
			var member = store.signedResetSessionInTx(conn, emitted, channel, agentId, reasonOrRefuse(c));
			// T-115: the receipt keeps the reset event, so that a copy answers only for this membership.
			long resetSeq = 0;
			for (var m : emitted.subList(start, emitted.size()))
				if (m.event() != null && Boolean.TRUE.equals(m.event().details().get("sessionTokenReset"))) {
					resetSeq = m.event().seq();
					break;
				}
			yield new Done(member, channel, agentId, resetSeq);
		}
		case "releaseName" -> {
			String agentId = agentOrRefuse(c);
			String guid = textOrRefuse(c, "expectedAgentGuid");
			var event = store.releaseNameInTx(conn, emitted, channel, agentId, reasonOrRefuse(c), guid);
			yield new Done(TigerTeamStore.releasedMember(event), channel, agentId, event.seq());
		}
		case "forgetMachine" -> {
			String storage = textOrRefuse(c, "storageInstanceId");
			if (storage.isEmpty())
				throw new OperatorRefusal(400, "bad_request", "claims.storageInstanceId must name a machine");
			boolean pending = store.forgetVoterInTx(conn, storage, now);
			yield new Done(Map.of("storageInstanceId", storage, "pending", pending), "", storage, pending ? 1 : 0);
		}
		case "pairDevice" -> {
			// The same claims for both: a phone's QR pairing (TT-12e §4.4) or the passkey of a second
			// browser (§2.3.4), whose pairId is its requestId (R-8).
			String pairId = canonical(c, "pairId");
			String transcript = textOrRefuse(c, "transcript");
			String deviceId = canonical(c, "deviceId");
			String deviceName = canonical(c, "deviceName");
			var keys = pairKeys(c);
			Runnable completed, close;
			if (isQrPairing(pairId)) {
				OperatorPairingService.Confirmation confirmation;
				try {
					confirmation = pairings
							.confirm(pairId,
									new OperatorPairingService.Device(transcript, deviceId, deviceName,
											keys.stream()
													.map(k -> new OperatorPairingService.Key(k.keyId(), k.keyType(),
															k.level(), k.publicKeySpki(), k.credentialId(), k.rpId()))
													.toList()));
				} catch (OperatorPairingService.EndedException e) {
					throw ended();
				} catch (IllegalStateException e) {
					throw new OperatorRefusal(409, "pair_conflict", e.getMessage());
				}
				completed = confirmation::paired;
				close = confirmation::close;
			} else {
				OperatorPasskeyPairingService.Confirmation confirmation;
				try {
					confirmation = passkeys.confirm(pairId, transcript, deviceId, deviceName, keys, registered(conn));
				} catch (IllegalStateException e) {
					throw new OperatorRefusal(409, "pair_conflict", e.getMessage());
				}
				completed = confirmation::completed;
				close = confirmation::close;
			}
			undo.add(close);
			var keyIds = store.pairDeviceInTx(conn, emitted, key, deviceId, deviceName, keys, c.path("ts").asLong(),
					claimsB64u, proofJson, operatorProof);
			yield new Done(Map.of("deviceId", deviceId, "keyIds", keyIds), "", deviceId, keyIds.size(), () -> {
				completed.run();
				close.run();
			});
		}
		case "pairCancel" -> {
			String pairId = canonical(c, "pairId");
			boolean cancelled;
			try {
				if (isQrPairing(pairId)) {
					cancelled = pairings.status(pairId).state().open();
					pairings.cancel(pairId);
				} else {
					cancelled = passkeys.deny(pairId);
				}
			} catch (OperatorPairingService.EndedException e) {
				cancelled = false;
			} catch (IllegalStateException e) {
				throw new OperatorRefusal(409, "pair_conflict", e.getMessage());
			}
			yield new Done(Map.of("pairId", pairId, "cancelled", cancelled), "", pairId, cancelled ? 1 : 0);
		}
		case "pairStart" -> {
			// TT-12e §4.3: the receipt has no answer, because the answer has the secret.
			if (!c.path("pairId").asString("").isEmpty())
				throw new OperatorRefusal(400, "bad_request",
						"The Hub chooses the pairId. Sign pairStart without one.");
			var trust = OperatorTrustAnchor.read(store.dataDirPath());
			if (trust.current() == null)
				throw new OperatorRefusal(409, "not_enrolled", "This cluster has no Creator key to pair a phone with.");
			OperatorPairingService.Started started;
			try {
				started = pairings.start(c.path("requestId").asString(), claimsSha(claimsB64u), store.clusterId(),
						trust.current().rootKeyId(), network.voters());
			} catch (IllegalStateException e) {
				throw new OperatorRefusal(409, "pair_unavailable", e.getMessage());
			}
			undo.add(() -> {
				try {
					pairings.cancel(started.pairId());
				} catch (RuntimeException ignored) {
					// It ended already.
				}
			});
			yield new Done(started, "", started.pairId(), 0);
		}
		case "task.create", "task.update", "task.transfer", "task.reorder", "task.useHub" -> {
			var signed = store.taskHub().signedInTx(conn, emitted, TASK_OPS.get(action), channel,
					taskArgs(action, c, payload));
			Object taskId = signed.result().get("taskId");
			yield new Done(signed.result(), channel, taskId == null ? "" : taskId.toString(), 0, signed.afterCommit());
		}
		case "resolveApproval" -> {
			String decision = textOrRefuse(c, "decision");
			if (!decision.equals("ALLOW") && !decision.equals("DENY"))
				throw new OperatorRefusal(400, "bad_request", "claims.decision must be ALLOW or DENY");
			String approvalId = canonical(c, "approvalId");
			String fingerprint = textOrRefuse(c, "expectedFingerprint");
			String reason = reasonOrRefuse(c);
			boolean add = flag(c, "addToCoordinatorList");
			Long hubEpoch;
			if (decision.equals("ALLOW"))
				hubEpoch = number(c, "hubEpoch");
			else if (c.has("hubEpoch"))
				throw new OperatorRefusal(400, "bad_request", "A denial is signed without hubEpoch");
			else
				hubEpoch = null;
			var record = store.approvals().operatorResolveInTx(conn, now, emitted, channel, approvalId, decision,
					reason, fingerprint, add, method, hubEpoch);
			yield new Done(record, channel, approvalId, 0);
		}
		case "setApprovalPolicy" -> {
			String mode = textOrRefuse(c, "mode");
			if (!Set.of(ApprovalStore.OPERATOR_ONLY, ApprovalStore.EXACT_LIST, ApprovalStore.COORDINATOR_ANY)
					.contains(mode))
				throw new OperatorRefusal(400, "bad_request",
						"claims.mode must be OPERATOR_ONLY, EXACT_LIST or COORDINATOR_ANY");
			JsonNode revision = c.get("revision");
			String seen;
			if (revision != null && revision.isString())
				seen = revision.asString();
			else if (revision != null && revision.isIntegralNumber())
				seen = Long.toString(revision.asLong());
			else
				throw new OperatorRefusal(400, "bad_request", "claims.revision must be the revision that was read");
			var policy = store.approvals().setPolicyInTx(conn, now, emitted, channel, mode, texts(c, "remove"), seen,
					method);
			yield new Done(policy, channel, mode, 0);
		}
		default -> throw new IllegalStateException(action);
		};
	}

	/**
	 * Names stay as the operator signed them: the store would refuse or rewrite another spelling.
	 */
	private static String agentOrRefuse(JsonNode c) throws OperatorRefusal {
		String agentId = textOrRefuse(c, "agentId");
		String valid;
		try {
			valid = TigerTeamStore.validateAgentId(agentId, false);
		} catch (IllegalArgumentException e) {
			throw new OperatorRefusal(400, "bad_request", e.getMessage());
		}
		if (!valid.equals(agentId))
			throw unstorable("The agent ID would be stored as '" + valid + "'.");
		return agentId;
	}

	/** Optional: "" for none. The store keeps it as it is. */
	private static String reasonOrRefuse(JsonNode c) throws OperatorRefusal {
		String reason = textOrRefuse(c, "reason");
		if (!reason.equals(reason.trim()) || reason.length() > OperatorEnrollment.MAX_REASON)
			throw unstorable("The reason must have no spaces at its start or end and at most "
					+ OperatorEnrollment.MAX_REASON + " characters.");
		return reason;
	}

	/** Whether {@code pairId} is the Hub's QR pairing rather than a second browser's request. */
	private boolean isQrPairing(String pairId) {
		try {
			pairings.status(pairId);
			return true;
		} catch (OperatorPairingService.EndedException e) {
			return false;
		}
	}

	private static OperatorRefusal ended() {
		return new OperatorRefusal(410, "pairing_ended", new OperatorPairingService.EndedException().getMessage());
	}

	private static String claimsSha(String claimsB64u) {
		return OperatorProofs.sha256Hex(Base64.getUrlDecoder().decode(claimsB64u));
	}

	private void authorizePairStart(JsonNode request, Origin origin) throws OperatorRefusal {
		OperatorEnrollment.Signed s;
		try {
			s = OperatorEnrollment.signed(request, "request");
		} catch (ProofException e) {
			throw refusal(e);
		}
		long now = clock.getAsLong();
		String clusterId = store.clusterId();
		common(s.claims(), clusterId, "pairStart", now);
		authenticate(store.operatorKeys(), s, "pairStart", Level.APPROVE, origin, clusterId, now);
	}

	/** Only a look at the action, to start the listener before the transaction. */
	private static boolean isPairStart(JsonNode request) {
		try {
			return "pairStart".equals(OperatorEnrollment.signed(request, "request").claims().path("action").asString());
		} catch (ProofException | RuntimeException e) {
			return false;
		}
	}

	/** The keys of {@code pairDevice}, each with all six fields as texts. */
	private static List<OperatorPasskeyPairingService.Key> pairKeys(JsonNode c) throws OperatorRefusal {
		JsonNode keys = c.get("keys");
		if (keys == null || !keys.isArray() || keys.isEmpty() || keys.size() > 4)
			throw new OperatorRefusal(400, "bad_request", "claims.keys must list one to four keys");
		List<OperatorPasskeyPairingService.Key> out = new ArrayList<>();
		for (JsonNode k : keys) {
			if (!k.isObject())
				throw new OperatorRefusal(400, "bad_request", "claims.keys must list objects");
			out.add(new OperatorPasskeyPairingService.Key(textOrRefuse(k, "keyId"), textOrRefuse(k, "keyType"),
					textOrRefuse(k, "level"), textOrRefuse(k, "publicKeySpki"), textOrRefuse(k, "credentialId"),
					textOrRefuse(k, "rpId")));
		}
		return out;
	}

	/** Read in the transaction that stores the keys (R-8). */
	private static OperatorPasskeyPairingService.Registered registered(Connection conn) {
		return new OperatorPasskeyPairingService.Registered() {
			@Override
			public boolean device(String deviceId) {
				try {
					return OperatorKeys.deviceExists(conn, deviceId);
				} catch (SQLException e) {
					throw new IllegalStateException(e.getMessage(), e);
				}
			}

			@Override
			public boolean key(String keyId) {
				try {
					return OperatorKeys.find(conn, keyId) != null;
				} catch (SQLException e) {
					throw new IllegalStateException(e.getMessage(), e);
				}
			}
		};
	}

	/** A text that the store keeps as it is: not empty, no spaces at its start or end. */
	private static String canonical(JsonNode c, String name) throws OperatorRefusal {
		String v = textOrRefuse(c, name);
		if (v.isEmpty() || !v.equals(v.trim()))
			throw unstorable("claims." + name + " must be a text without spaces at its start or end.");
		return v;
	}

	/** {@code ""} or a text without spaces at its start or end. */
	private static String canonicalOrEmpty(JsonNode c, String name) throws OperatorRefusal {
		String v = textOrRefuse(c, name);
		return v.isEmpty() ? v : canonical(c, name);
	}

	private static final tools.jackson.databind.ObjectMapper CLAIM_MAPPER = new tools.jackson.databind.ObjectMapper();

	private Map<String, Object> object(JsonNode c, String name) throws OperatorRefusal {
		JsonNode v = c.get(name);
		if (v == null || !v.isObject())
			throw new OperatorRefusal(400, "bad_request", "claims." + name + " must be an object");
		@SuppressWarnings("unchecked")
		// Not store.mapper: in the server the store is a CDI proxy, whose fields are not set (#5632).
		Map<String, Object> map = CLAIM_MAPPER.convertValue(v, Map.class);
		return map;
	}

	/** {@code null} for a field the operator leaves as it is. */
	private static boolean unchanged(JsonNode c, String name) throws OperatorRefusal {
		JsonNode v = c.get(name);
		if (v == null)
			throw new OperatorRefusal(400, "bad_request", "claims." + name + " is missing; null keeps it");
		return v.isNull();
	}

	/**
	 * The engine's arguments for a task action (#5368, #5424). The claims name every field; the
	 * engine takes a field it should leave as it is by its absence: null for an assignee,
	 * requirements or dependencies, '' for a text, {} for the subject and 0 for the source event.
	 */
	private Map<String, Object> taskArgs(String action, JsonNode c, JsonNode payload) throws OperatorRefusal {
		Map<String, Object> a = new LinkedHashMap<>();
		a.put("requestId", textOrRefuse(c, "requestId"));
		switch (action) {
		case "task.create" -> {
			// Optional: a client without a board history creates the task unchecked.
			if (c.has("taskHistoryId") && !canonicalOrEmpty(c, "taskHistoryId").isEmpty())
				a.put("taskHistoryId", text(c, "taskHistoryId"));
			a.put("name", canonical(c, "name"));
			a.put("description", description(c, payload));
			taskFields(a, c);
		}
		case "task.update" -> {
			taskRef(a, c);
			a.put("action", canonical(c, "operation"));
			a.put("reason", reasonOrRefuse(c));
			a.put("selected", textOrRefuse(c, "selected"));
			if (!textOrRefuse(c, "name").isEmpty())
				a.put("name", canonical(c, "name"));
			if (!textOrRefuse(c, "descriptionSha256").isEmpty())
				a.put("description", description(c, payload));
			taskFields(a, c);
		}
		case "task.transfer" -> {
			taskRef(a, c);
			a.put("assignee", canonicalOrEmpty(c, "assignee"));
			if (!unchanged(c, "requirements"))
				a.put("requirements", object(c, "requirements"));
			a.put("reason", canonical(c, "reason"));
			String position = textOrRefuse(c, "position");
			if (!Set.of("FIRST", "LAST", "").contains(position))
				throw new OperatorRefusal(400, "bad_request", "claims.position must be FIRST, LAST or ''");
			a.put("position", position);
		}
		case "task.reorder" -> {
			a.put("taskHistoryId", canonical(c, "taskHistoryId"));
			a.put("assignee", canonicalOrEmpty(c, "assignee"));
			a.put("seen", texts(c, "seen"));
			a.put("wanted", texts(c, "wanted"));
		}
		default -> {
			a.put("taskHistoryId", canonical(c, "taskHistoryId"));
			a.put("expectedRevision", number(c, "expectedRevision"));
			a.put("selected", textOrRefuse(c, "selected"));
			a.put("action", "USE_HUB_TASKS");
		}
		}
		return a;
	}

	private static void taskRef(Map<String, Object> a, JsonNode c) throws OperatorRefusal {
		String taskId = canonical(c, "taskId");
		String uuid;
		try {
			uuid = TigerTeamTasks.uuid(taskId);
		} catch (IllegalArgumentException e) {
			throw new OperatorRefusal(400, "bad_request", e.getMessage());
		}
		if (!uuid.equals(taskId))
			throw unstorable("The task ID would be stored as '" + uuid + "'.");
		a.put("taskId", taskId);
		a.put("expectedRevision", number(c, "expectedRevision"));
		a.put("taskHistoryId", canonical(c, "taskHistoryId"));
	}

	/** The fields that create names and update may leave as they are. */
	private void taskFields(Map<String, Object> a, JsonNode c) throws OperatorRefusal {
		boolean create = action(c).equals("task.create");
		String kind = textOrRefuse(c, "kind");
		if (!kind.isEmpty()) {
			if (!kind.equals(kind.trim().toUpperCase(java.util.Locale.ROOT)))
				throw unstorable(
						"The kind would be stored as '" + kind.trim().toUpperCase(java.util.Locale.ROOT) + "'.");
			a.put("kind", kind);
		}
		var subject = object(c, "subject");
		if (!subject.isEmpty())
			a.put("subject", subject);
		// A new task has every field; its defaults are '', {} and [].
		if (create && (unchanged(c, "assignee") || unchanged(c, "requirements") || unchanged(c, "dependsOn")))
			throw new OperatorRefusal(400, "bad_request", "task.create names assignee, requirements and dependsOn");
		if (!unchanged(c, "assignee")) {
			String assignee = canonicalOrEmpty(c, "assignee");
			if (!assignee.isEmpty() || !create)
				a.put("assignee", assignee);
		}
		if (!unchanged(c, "requirements")) {
			var requirements = object(c, "requirements");
			if (!requirements.isEmpty() || !create)
				a.put("requirements", requirements);
		}
		if (!unchanged(c, "dependsOn")) {
			var dependsOn = texts(c, "dependsOn");
			if (!dependsOn.isEmpty() || !create)
				a.put("dependsOn", dependsOn);
		}
		long source = number(c, "sourceEventSeq");
		if (source > 0)
			a.put("sourceEventSeq", source);
	}

	private static String action(JsonNode c) {
		return c.path("action").asString("");
	}

	private static String description(JsonNode c, JsonNode payload) throws OperatorRefusal {
		String description = payloadText(payload, "description");
		requireSha(c, "descriptionSha256", description);
		if (description.isBlank() || !description.equals(description.trim()))
			throw unstorable("The description must have no spaces at its start or end.");
		return description;
	}

	/** A copy of a request that was done: the same answer, from the tables. */
	private Object replay(
		Connection conn, String action, ProcessedRequestRecord r, JsonNode c, JsonNode payload, String claimsB64u,
		long now) throws SQLException, OperatorRefusal {
		return switch (action) {
		case "postMessage" -> store.findEventBySeqInTx(conn, r.resultVersion());
		case "writeDocument" -> writtenDocument(conn, r, c);
		case "createChannel" -> store.channelSummaryInTx(conn, r.channel());
		case "forceReleaseLock" -> store.forcedReleaseReplayInTx(conn, r.resultVersion(), now);
		case "setCoordinator" -> store.channelStateInTx(conn, r.channel(), r.targetId());
		case "removeMember" -> store.findEventBySeqInTx(conn, r.resultVersion());
		case "resetSession" -> resetMember(conn, r);
		case "releaseName" -> TigerTeamStore.releasedMember(store.findEventBySeqInTx(conn, r.resultVersion()));
		case "forgetMachine" -> Map.of("storageInstanceId", r.targetId(), "pending", r.resultVersion() > 0);
		case "task.create", "task.update", "task.transfer", "task.reorder", "task.useHub" ->
			store.taskHub().signedReplayInTx(conn, TASK_OPS.get(action), r.channel(), taskArgs(action, c, payload));
		case OperatorNamesStore.ACTION -> nameResult(c, claimsB64u);
		case "resolveApproval" -> store.approvals().recordInTx(conn, r.channel(), r.targetId());
		case "pairCancel" -> Map.of("pairId", r.targetId(), "cancelled", r.resultVersion() > 0);
		case "pairStart" -> {
			// Only this Hub's memory has the answer, and only while the pairing is open (TT-12e §4.3).
			try {
				yield pairings.repeatStart(r.requestId(), claimsSha(claimsB64u));
			} catch (OperatorPairingService.EndedException e) {
				throw ended();
			}
		}
		case "pairDevice" -> {
			List<String> keyIds = new ArrayList<>();
			for (var k : OperatorKeys.all(conn))
				if (k.deviceId().equals(r.targetId()) && claimsB64u.equals(k.grantClaims()))
					keyIds.add(k.keyId());
			yield Map.of("deviceId", r.targetId(), "keyIds", keyIds);
		}
		case "setApprovalPolicy" -> store.approvals().policyInTx(conn, r.channel());
		default -> {
			// The keys that this very revocation ended.
			List<String> revoked = new ArrayList<>();
			for (var k : OperatorKeys.all(conn))
				if (k.deviceId().equals(r.targetId()) && claimsB64u.equals(k.revocationClaims()))
					revoked.add(k.keyId());
			yield Map.of("deviceId", r.targetId(), "revokedKeyIds", revoked);
		}
		};
	}

	/**
	 * T-113, T-139: the revision that this very write made, or a refusal. The receipt names the
	 * event of the write. A document that was removed since, also one written again at the same
	 * path with the same text, must not answer for the one that was signed.
	 */
	private DocumentSummary writtenDocument(Connection conn, ProcessedRequestRecord r, JsonNode c)
			throws SQLException, OperatorRefusal {
		ChannelEvent written = store.findEventBySeqInTx(conn, r.resultVersion());
		if (written == null || !r.targetId().equals(written.targetId())
				|| !(written.details().get("version") instanceof Number version)
				|| store.documentDeletedAfterInTx(conn, r.channel(), r.targetId(), written.seq()))
			throw resultUnavailable(DOCUMENT_GONE);
		DocumentSummary doc;
		try {
			doc = store.documentAtVersionInTx(conn, r.channel(), r.targetId(), version.longValue());
		} catch (IllegalStateException e) {
			throw resultUnavailable(DOCUMENT_GONE);
		}
		if (doc.version() != version.longValue() || !c.path("contentSha256").asString("").equals(doc.sha256()))
			throw resultUnavailable(DOCUMENT_GONE);
		return doc;
	}

	private static final String DOCUMENT_GONE = "The document has been removed since";
	private static final String MEMBER_GONE = "The member has been removed since, or the name belongs to another member now";

	/**
	 * T-115: the member whose session this very request reset. Once it was removed, or its name
	 * went to another member, the copy is refused instead of answering for someone else or with
	 * nothing.
	 */
	private ChannelMember resetMember(Connection conn, ProcessedRequestRecord r) throws SQLException, OperatorRefusal {
		ChannelMember member = store.memberInTx(conn, r.channel(), r.targetId());
		if (member == null)
			throw resultUnavailable(MEMBER_GONE);
		if (r.resultVersion() > 0) {
			ChannelEvent reset = store.findEventBySeqInTx(conn, r.resultVersion());
			if (reset == null || joinedAfter(member, reset))
				throw resultUnavailable(MEMBER_GONE);
		}
		return member;
	}

	/** A member that joined after the reset is another membership under the same name. */
	private static boolean joinedAfter(ChannelMember member, ChannelEvent reset) {
		try {
			return Instant.parse(member.joinedAt()).isAfter(Instant.parse(reset.createdAt()));
		} catch (RuntimeException e) {
			return member.joinedAt().compareTo(reset.createdAt()) > 0;
		}
	}

	private static OperatorRefusal resultUnavailable(String why) {
		return new OperatorRefusal(409, "result_unavailable", "This signed request was done before. " + why
				+ ", so its result is no longer available. It was not done again.");
	}

	/**
	 * No silent normalization (§2.2.1): every event the operator wrote must read back as what was
	 * signed, as every reader checks it.
	 *
	 * @param alias
	 *            of the name in the claims: a mention of it is stored as the operator (TT-12d §2.6)
	 */
	private static void requireStoredAsSigned(List<StoreMutation> mutations, JsonNode claims, String alias)
			throws OperatorRefusal {
		for (StoreMutation m : mutations) {
			ChannelEvent e = m.event();
			if (e == null || !TigerTeamModel.OPERATOR_ACTOR.equals(e.actorId())
					|| Boolean.TRUE.equals(e.housekeeping()))
				continue;
			if (!OperatorEventMatcher.VERIFIED.equals(OperatorEventMatcher.check(e, claims, alias)))
				throw unstorable("The server would store this " + e.type() + " differently from what was signed.");
		}
	}

	// ── Claims ─────────────────────────────────────────────────────────────

	private static void common(JsonNode c, String clusterId, String action, long now) throws OperatorRefusal {
		if (!OperatorProofs.isOne(c.get("v")) || !clusterId.equals(text(c, "clusterId")))
			throw new OperatorRefusal(400, "bad_request", "claims need v 1 and this cluster's clusterId");
		if (!OperatorProofs.isKeyId(text(c, "keyId")))
			throw new OperatorRefusal(400, "bad_request", "claims.keyId must be a key ID");
		String requestId = text(c, "requestId");
		if (requestId == null || requestId.length() < 16 || requestId.length() > 64)
			throw new OperatorRefusal(400, "bad_request", "claims.requestId must have 16 to 64 characters");
		if (text(c, "nameId") == null)
			throw new OperatorRefusal(400, "bad_request", "claims.nameId must be a text");
		long ts;
		try {
			ts = OperatorProofs.epochMs(c.get("ts"));
		} catch (ProofException e) {
			throw refusal(e);
		}
		if (Math.abs(now - ts) > OperatorProofs.MAX_CLOCK_SKEW_MS)
			throw new OperatorRefusal(400, "clock_skew", "claims.ts is more than 5 minutes from this machine's clock");
		String channel = text(c, "channel");
		if (channel == null)
			throw new OperatorRefusal(400, "bad_request", "claims.channel must be a text");
		if (CLUSTER.contains(action)) {
			if (!channel.isEmpty())
				throw new OperatorRefusal(400, "bad_request", action + " is signed with channel ''");
		} else {
			String normalized;
			try {
				normalized = TigerTeamStore.normalizeChannelName(channel);
			} catch (IllegalArgumentException e) {
				throw new OperatorRefusal(400, "bad_request", e.getMessage());
			}
			if (!normalized.equals(channel))
				throw unstorable("The channel would be stored as '" + normalized + "'.");
		}
	}

	private static String text(JsonNode c, String name) {
		JsonNode v = c.get(name);
		return v != null && v.isString() ? v.asString() : null;
	}

	private static String textOrRefuse(JsonNode c, String name) throws OperatorRefusal {
		String v = text(c, name);
		if (v == null)
			throw new OperatorRefusal(400, "bad_request", "claims." + name + " must be a text");
		return v;
	}

	private static long number(JsonNode c, String name) throws OperatorRefusal {
		JsonNode v = c.get(name);
		if (v == null || !v.isIntegralNumber() || !v.canConvertToLong() || v.asLong() < 0)
			throw new OperatorRefusal(400, "bad_request", "claims." + name + " must be a number of at least 0");
		return v.asLong();
	}

	private static boolean flag(JsonNode c, String name) throws OperatorRefusal {
		JsonNode v = c.get(name);
		if (v == null || !v.isBoolean())
			throw new OperatorRefusal(400, "bad_request", "claims." + name + " must be true or false");
		return v.asBoolean();
	}

	private static List<String> texts(JsonNode c, String name) throws OperatorRefusal {
		JsonNode v = c.get(name);
		if (v == null || !v.isArray())
			throw new OperatorRefusal(400, "bad_request", "claims." + name + " must be a list of texts");
		List<String> out = new ArrayList<>();
		for (JsonNode m : v) {
			if (!m.isString())
				throw new OperatorRefusal(400, "bad_request", "claims." + name + " must be a list of texts");
			out.add(m.asString());
		}
		return out;
	}

	private static String payloadText(JsonNode payload, String name) throws OperatorRefusal {
		JsonNode v = payload == null ? null : payload.get(name);
		if (v == null || !v.isString())
			throw new OperatorRefusal(400, "bad_request", "payload." + name + " must be a text");
		return v.asString();
	}

	private static void requireSha(JsonNode c, String name, String text) throws OperatorRefusal {
		String signed = textOrRefuse(c, name);
		if (!signed.equals(OperatorProofs.sha256Hex(text.getBytes(StandardCharsets.UTF_8))))
			throw unstorable("payload does not match claims." + name);
	}

	private static OperatorRefusal unstorable(String message) {
		return new OperatorRefusal(422, "not_as_signed", message);
	}

	private static OperatorRefusal refusal(ProofException e) {
		return new OperatorRefusal(OperatorRoutes.proofStatus(e.code), e.code, e.getMessage());
	}
}
