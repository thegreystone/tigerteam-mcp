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

import se.hirt.mcp.tigerteam.OperatorEventMatcher.Proof;
import se.hirt.mcp.tigerteam.OperatorKeys.PairedOperatorKey;
import se.hirt.mcp.tigerteam.OperatorProofs.Level;
import se.hirt.mcp.tigerteam.OperatorProofs.Method;
import se.hirt.mcp.tigerteam.OperatorProofs.Origin;
import se.hirt.mcp.tigerteam.OperatorProofs.ProofException;
import se.hirt.mcp.tigerteam.OperatorProofs.Verified;
import se.hirt.mcp.tigerteam.OperatorVerificationCache.Certificate;
import se.hirt.mcp.tigerteam.OperatorVerificationCache.Session;
import se.hirt.mcp.tigerteam.TigerTeamModel.ChannelEvent;
import tools.jackson.core.JacksonException;
import tools.jackson.databind.JsonNode;

import java.security.GeneralSecurityException;
import java.security.PublicKey;
import java.security.Signature;
import java.time.DateTimeException;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Set;

/**
 * Finds out, when an event is read, whether the operator signed it (TT-12d §3). It has to be the
 * last step on the node that the reader is connected to, and it needs the whole event with its
 * body. What was stored or received about the signature does not count. It never runs when events
 * are written, exported or imported.
 */
final class OperatorIdentity {
	static final String UNKNOWN_KEY = "unknown_key", UNTRUSTED_KEY = "untrusted_key",
			INSUFFICIENT_LEVEL = "insufficient_level", BAD_SIGNATURE = "bad_signature";

	/** The levels of TT-12c §2.2.2, for the actions that write an event. */
	private static final Set<String> SIGN_ACTIONS = Set.of("postMessage", "writeDocument", "createChannel",
			"forceReleaseLock", "task.create", "task.update", "task.transfer", "task.reorder", "task.useHub");
	private static final Set<String> APPROVE_ACTIONS = Set.of("setApprovalPolicy", "setCoordinator", "removeMember",
			"resetSession", "releaseName", "enrollRoot", "pairDevice", "revokeDevice", "setOperatorName",
			"resetOperator");

	enum NameState {
		VALID,
		/** This machine does not have the name, or cannot check it yet. */
		UNKNOWN_KEY,
		INVALID
	}

	record Name(NameState state, String name, String alias) {
		private static final Name NONE = new Name(NameState.VALID, "", "");
	}

	interface NameLookup {
		Name find(String nameId);
	}

	/**
	 * What this machine knows about the operator.
	 *
	 * @param stamp
	 *            changes with each change of anything else in here, also if another process made
	 *            it. It must not be newer than the rest, so read it first or in the same
	 *            transaction
	 */
	record Snapshot(String stamp, String clusterId, OperatorKeyChain.Lookup keys, OperatorTrustAnchor.State trust,
			NameLookup names) {
	}

	interface Source {
		Snapshot read();
	}

	private record Current(Snapshot snapshot, OperatorKeyChain chain, long generation) {
	}

	private final Source source;
	private final OperatorVerificationCache<Proof> cache;

	OperatorIdentity(Source source, OperatorVerificationCache<Proof> cache) {
		this.source = source;
		this.cache = cache;
	}

	/**
	 * @param keepProof
	 *            true for the console and the app, which checks it again. MCP answers leave it out,
	 *            because it is large
	 */
	ChannelEvent project(ChannelEvent event, boolean keepProof) {
		return projectAll(List.of(event), keepProof).getFirst();
	}

	List<ChannelEvent> projectAll(List<ChannelEvent> events, boolean keepProof) {
		Current current = null;
		var shown = new ArrayList<ChannelEvent>(events.size());
		for (ChannelEvent event : events) {
			Proof proof = null;
			if (hasProof(event)) {
				if (current == null)
					current = current();
				proof = proof(event, current);
			}
			shown.add(OperatorEventMatcher.project(event, proof, keepProof));
		}
		return shown;
	}

	private static boolean hasProof(ChannelEvent event) {
		return TigerTeamModel.OPERATOR_ACTOR.equals(event.actorId()) && !Boolean.TRUE.equals(event.housekeeping())
				&& event.details() != null && event.details().get(OperatorEventMatcher.PROOF) != null
				&& !CarriedItems.carried(event);
	}

	// ── Cache ──────────────────────────────────────────────────────────────

	private Current current() {
		Snapshot s = source.read();
		long generation;
		// Without a change in between, everything of this generation belongs to this stamp.
		do {
			generation = cache.generation();
			cache.follow(s.stamp());
		} while (cache.generation() != generation);
		return new Current(s, new OperatorKeyChain(s.keys(), s.clusterId(), s.trust()), generation);
	}

	/**
	 * Another reader can have seen a change in the meantime. Then the result of this older snapshot
	 * must not be remembered, or a revoked key would stay valid.
	 */
	private Proof proof(ChannelEvent event, Current current) {
		Proof known = cache.event(event,
				() -> cache.generation() == current.generation() ? verify(event, current) : null);
		return known != null && cache.generation() == current.generation() ? known : verify(event, current);
	}

	// ── Check ──────────────────────────────────────────────────────────────

	/** Everything except the comparison with the event, which {@link OperatorEventMatcher} does. */
	private Proof verify(ChannelEvent event, Current current) {
		Snapshot s = current.snapshot();
		String signed;
		byte[] input;
		JsonNode claims, proof;
		try {
			JsonNode envelope = OperatorProofs.STRICT.valueToTree(event.details().get(OperatorEventMatcher.PROOF));
			signed = text(envelope, "claims");
			byte[] bytes = OperatorProofs.b64uDecode(signed, "claims");
			input = OperatorProofs.claimsInput(bytes);
			claims = OperatorProofs.parseStrict(bytes, OperatorProofs.MAX_CLAIMS_BYTES, "claims");
			proof = envelope.path("proof");
			String type = text(envelope, "type");
			if (!isOne(envelope.get("v")) || !isOne(claims.get("v")) || type == null
					|| !type.equals(text(proof, "type")))
				return Proof.failed(BAD_SIGNATURE);
		} catch (ProofException | JacksonException e) {
			return Proof.failed(BAD_SIGNATURE);
		}
		String keyId = text(claims, "keyId"), nameId = text(claims, "nameId");
		JsonNode ts = claims.get("ts");
		if (keyId == null || nameId == null || !isLong(ts))
			return Proof.failed(BAD_SIGNATURE);
		if (!s.clusterId().equals(text(claims, "clusterId")))
			return Proof.failed(UNTRUSTED_KEY);
		Level required = required(claims);
		Long createdMs = millis(event.createdAt());
		if (required == null || createdMs == null)
			return Proof.failed(OperatorEventMatcher.CONTENT_MISMATCH);

		OperatorKeyChain.Result chain;
		try {
			chain = current.chain().verify(keyId, OperatorKeyChain.Mode.HISTORICAL, createdMs, signed);
		} catch (JacksonException e) {
			// A row that another machine sent has unusable values.
			chain = OperatorKeyChain.Result.UNTRUSTED_KEY;
		}
		if (chain != OperatorKeyChain.Result.VALID)
			return Proof.failed(chain.code);
		PairedOperatorKey key = s.keys().find(keyId);
		Verified verified;
		try {
			if (!key.grantedLevel().covers(required))
				return Proof.failed(INSUFFICIENT_LEVEL);
			verified = "session".equals(text(proof, "type")) && required == Level.SIGN
					? session(proof, input, key, s.clusterId(), ts.longValue()) : OperatorProofs.verify(proof, input,
							key.signer(), key.grantedLevel(), Origin.FORWARDED, s.clusterId(), ts.longValue(), false);
		} catch (ProofException e) {
			return Proof.failed(e.code.equals(INSUFFICIENT_LEVEL) || e.code.equals("fresh_touch_required")
					? INSUFFICIENT_LEVEL : BAD_SIGNATURE);
		} catch (JacksonException e) {
			return Proof.failed(BAD_SIGNATURE);
		}

		Name name = nameId.isEmpty() ? Name.NONE : s.names().find(nameId);
		return switch (name.state()) {
		case UNKNOWN_KEY -> Proof.failed(UNKNOWN_KEY);
		case INVALID -> Proof.failed(OperatorEventMatcher.CONTENT_MISMATCH);
		case VALID -> new Proof(null, claims, verified.method().wire, verified.level().name(), name.name(),
				name.alias(), key.deviceName());
		};
	}

	/** Null for an action that writes no event. */
	private static Level required(JsonNode claims) {
		String action = text(claims, "action");
		if (action == null)
			return null;
		if (action.equals("resolveApproval")) // A session is enough to deny a tool call.
			return "DENY".equals(text(claims, "decision")) ? Level.SIGN : Level.APPROVE;
		return SIGN_ACTIONS.contains(action) ? Level.SIGN : APPROVE_ACTIONS.contains(action) ? Level.APPROVE : null;
	}

	/**
	 * Many events have the certificate of the same session. The first one is checked completely,
	 * and for the others only what is different.
	 */
	private Verified session(JsonNode proof, byte[] input, PairedOperatorKey parent, String clusterId, long signedMs)
			throws ProofException {
		if (parent.grantedLevel() != Level.APPROVE)
			throw new ProofException(INSUFFICIENT_LEVEL, "only an APPROVE key can issue a session");
		var certificate = new Certificate(clusterId, "forwarded", parent.keyId(), parent.keyType(),
				parent.publicKeySpki(), text(proof, "sessionCert"), proof.path("sessionCertProof").toString());
		var complete = new Verified[1];
		Session session = cache.session(certificate, signedMs, () -> {
			complete[0] = OperatorProofs.verify(proof, input, parent.signer(), Level.APPROVE, Origin.FORWARDED,
					clusterId, signedMs, true);
			JsonNode cert = OperatorProofs.parseStrict(
					OperatorProofs.b64uDecode(certificate.sessionCert(), "sessionCert"),
					OperatorProofs.MAX_SESSION_CERT_BYTES, "sessionCert");
			PublicKey key = OperatorProofs.publicKey(OperatorProofs.KEY_IOS_P256,
					OperatorProofs.b64uDecode(text(cert, "sessionPublicKeySpki"), "sessionPublicKeySpki"));
			return new Session(complete[0].sessionKeyId(), key, cert.path("issuedAtMs").longValue(),
					cert.path("expiresAtMs").longValue());
		});
		if (complete[0] != null)
			return complete[0];
		if (session == null || !isOne(proof.get("v")) || !"webauthn".equals(text(proof, "sessionCertProofType"))
				|| !"p1363".equals(text(proof, "sigFormat"))
				|| !signedBy(session.sessionKey(), input, OperatorProofs.b64uDecode(text(proof, "sig"), "sig")))
			throw new ProofException(BAD_SIGNATURE, "the session does not cover this event");
		return new Verified(Level.SIGN, Method.SESSION, session.sessionKeyId());
	}

	private static boolean signedBy(PublicKey key, byte[] input, byte[] signature) {
		try {
			var verifier = Signature.getInstance("SHA256withECDSAinP1363Format");
			verifier.initVerify(key);
			verifier.update(input);
			return signature.length == 64 && verifier.verify(signature);
		} catch (GeneralSecurityException e) {
			return false;
		}
	}

	// ── Values ─────────────────────────────────────────────────────────────

	private static String text(JsonNode node, String name) {
		JsonNode value = node.get(name);
		return value != null && value.isString() ? value.stringValue() : null;
	}

	private static boolean isLong(JsonNode value) {
		return value != null && value.isIntegralNumber() && value.canConvertToLong();
	}

	private static boolean isOne(JsonNode value) {
		return isLong(value) && value.longValue() == 1;
	}

	private static Long millis(String time) {
		try {
			return time == null ? null : (Long) Instant.parse(time).toEpochMilli();
		} catch (DateTimeException | ArithmeticException e) {
			return null;
		}
	}
}
