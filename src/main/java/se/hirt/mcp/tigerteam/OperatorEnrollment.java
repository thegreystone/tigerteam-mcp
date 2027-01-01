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

import java.time.Instant;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;

import io.quarkus.runtime.annotations.RegisterForReflection;
import se.hirt.mcp.tigerteam.OperatorKeys.PairedOperatorKey;
import se.hirt.mcp.tigerteam.OperatorProofs.ProofException;
import se.hirt.mcp.tigerteam.TigerTeamModel.ClusterVoter;
import se.hirt.mcp.tigerteam.TigerTeamModel.NodeLeaseInfo;
import tools.jackson.databind.JsonNode;

/**
 * The checks of an enrollment and a signed reset (TT-12c §2.3.2, §2.3.3) that need neither HTTP nor
 * SQLite: the {@code 0.8.0} gate over voters and nodes (Option A, #3688 #1), and the verification
 * of a signed {@code enrollRoot} or {@code resetOperator} on {@code localhost}.
 */
final class OperatorEnrollment {
	/** The first version that checks signed operator requests. */
	static final String MIN_SERVER_VERSION = "0.8.0";
	static final String ENROLLED = "OPERATOR_ENROLLED";
	static final String RESET = "OPERATOR_RESET";
	static final String OFFLINE_REMEDIATION = "Start this machine with TigerTeam 0.8.0+, or remove it from cluster "
			+ "voters via Forget Machine.";
	static final String ONLINE_REMEDIATION = "Update this machine to TigerTeam 0.8.0 or later.";

	private OperatorEnrollment() {
	}

	/** A machine that keeps the cluster from enrolling, as the {@code 409} body names it. */
	@RegisterForReflection
	record Blocker(String nodeId, String storageInstanceId, String serverVersion, Integer reconcile, boolean online,
			String lastContactAt, String remediation) {
	}

	/**
	 * Option A (#3688 #1): every voter that has not reported support for paired keys, and every
	 * other online node below {@link #MIN_SERVER_VERSION}. The Hub that runs this check is never
	 * listed: it runs this code, whatever its version string or its last stored report says.
	 */
	static List<Blocker> blockers(
		List<ClusterVoter> voters, List<NodeLeaseInfo> nodes, String selfNodeId, String selfStorageId) {
		Map<String, NodeLeaseInfo> byNode = new HashMap<>();
		for (var n : nodes)
			byNode.put(n.nodeId(), n);
		List<Blocker> out = new ArrayList<>();
		Set<String> listed = new HashSet<>();
		// Every row, a pending addition included: it becomes a voter without another check.
		for (var v : voters) {
			// This Hub runs this code. Its row is not listed, so another process on the same store
			// is still checked below by its node.
			if (v.storageInstanceId().equals(selfStorageId))
				continue;
			if (TigerTeamClusterService.checksOperatorRequests(v.reconcile()))
				continue;
			var n = byNode.get(v.nodeId());
			boolean online = n != null && n.online();
			String contact = v.lastContactMs() != null ? Instant.ofEpochMilli(v.lastContactMs()).toString()
					: n != null ? n.lastHeartbeatAt() : null;
			out.add(new Blocker(v.nodeId(), v.storageInstanceId(), n != null ? n.serverVersion() : "", v.reconcile(),
					online, contact, online ? ONLINE_REMEDIATION : OFFLINE_REMEDIATION));
			listed.add(v.nodeId());
		}
		for (var n : nodes) {
			if (!n.online() || n.nodeId().equals(selfNodeId) || listed.contains(n.nodeId())
					|| compareVersions(n.serverVersion(), MIN_SERVER_VERSION) >= 0)
				continue;
			out.add(new Blocker(n.nodeId(), "", n.serverVersion(), null, true, n.lastHeartbeatAt(),
					ONLINE_REMEDIATION));
		}
		return out;
	}

	/**
	 * Compares the numbers before any {@code -} or {@code +}. A version without numbers, such as an
	 * empty one from a store that never sent it, is older than every real one.
	 */
	static int compareVersions(String a, String b) {
		long[] x = numbers(a), y = numbers(b);
		for (int i = 0; i < 3; i++)
			if (x[i] != y[i])
				return Long.compare(x[i], y[i]);
		return 0;
	}

	private static long[] numbers(String v) {
		long[] out = {-1, -1, -1};
		if (v == null)
			return out;
		String core = v.trim();
		int cut = core.length();
		for (char c : new char[] {'-', '+', ' '}) {
			int i = core.indexOf(c);
			if (i >= 0)
				cut = Math.min(cut, i);
		}
		String[] parts = core.substring(0, cut).split("\\.", -1);
		for (int i = 0; i < 3 && i < parts.length; i++) {
			try {
				out[i] = Long.parseLong(parts[i]);
			} catch (NumberFormatException e) {
				return new long[] {-1, -1, -1};
			}
		}
		for (int i = parts.length; i < 3; i++)
			if (out[0] >= 0)
				out[i] = 0;
		return out;
	}

	/** The first 16 hex digits of a key ID, as the OS prompt and the console show them. */
	static String fingerprint16(String keyId) {
		return keyId.substring(0, 16);
	}

	/** {@code {claims, proof}} of a request body, with the claims decoded. */
	record Signed(byte[] claimsBytes, JsonNode claims, JsonNode proof) {
	}

	static Signed signed(JsonNode request, String what) throws ProofException {
		if (request == null || !request.isObject())
			throw new ProofException("bad_request", what + " must be an object with claims and proof");
		JsonNode c = request.get("claims"), p = request.get("proof");
		if (c == null || !c.isString() || p == null || !p.isObject())
			throw new ProofException("bad_request", what + " needs claims (base64url) and proof (object)");
		byte[] bytes = OperatorProofs.b64uDecode(c.asString(), what + ".claims");
		JsonNode claims = OperatorProofs.parseStrict(bytes, OperatorProofs.MAX_CLAIMS_BYTES, what + ".claims");
		return new Signed(bytes, claims, p);
	}

	/**
	 * A root row from a signed {@code enrollRoot}, verified as a live ceremony on
	 * {@code http://localhost:<livePort>} and as the row that every other machine will check.
	 *
	 * @param generation
	 *            the generation the new root must have
	 * @param previousRootKeyId
	 *            {@code ""} for a first root and after an OS recovery, else the root it replaces
	 */
	static PairedOperatorKey verifiedRoot(
		Signed s, String clusterId, int livePort, long nowMs, long generation, String previousRootKeyId)
			throws ProofException {
		JsonNode c = s.claims();
		if (!"enrollRoot".equals(c.path("action").asString("")))
			throw new ProofException("bad_request", "claims.action must be enrollRoot");
		common(c, clusterId, nowMs);
		JsonNode key = c.path("key");
		String keyId = c.path("keyId").asString("");
		String keyType = key.path("keyType").asString("");
		String spkiText = key.path("publicKeySpki").asString("");
		if (!keyType.equals(OperatorProofs.KEY_WEBAUTHN_ES256) && !keyType.equals(OperatorProofs.KEY_WEBAUTHN_RS256))
			throw new ProofException("bad_request", "A root is a passkey (webauthn_es256 or webauthn_rs256)");
		byte[] spki = OperatorProofs.b64uDecode(spkiText, "key.publicKeySpki");
		if (!OperatorProofs.sha256Hex(spki).equals(keyId) || !keyId.equals(key.path("keyId").asString(null)))
			throw new ProofException("bad_request", "keyId must be the SHA-256 of publicKeySpki");
		if (!OperatorKeys.LEVEL_APPROVE.equals(key.path("level").asString(""))
				|| !"localhost".equals(key.path("rpId").asString("")))
			throw new ProofException("bad_request", "A root has level APPROVE and rpId localhost");
		if (!c.path("rootGeneration").isIntegralNumber() || c.path("rootGeneration").asLong() != generation)
			throw new ProofException("generation_mismatch", "claims.rootGeneration must be " + generation);
		if (!previousRootKeyId.equals(c.path("previousRootKeyId").asString(null)))
			throw new ProofException("generation_mismatch",
					"claims.previousRootKeyId must be '" + previousRootKeyId + "'");
		String deviceId = c.path("deviceId").asString(""), deviceName = c.path("deviceName").asString("");
		String credentialId = key.path("credentialId").asString("");
		if (deviceId.isEmpty() || deviceId.length() > 128 || deviceName.isEmpty() || deviceName.length() > 128
				|| credentialId.isEmpty())
			throw new ProofException("bad_request", "deviceId, deviceName and key.credentialId are required");
		long ts = c.path("ts").asLong();
		var row = new PairedOperatorKey(keyId, deviceId, deviceName, keyType, OperatorKeys.LEVEL_APPROVE, spkiText,
				credentialId, "localhost", generation, true, "", OperatorProofs.b64u(s.claimsBytes()),
				s.proof().toString(), ts, 0, null, "", "", "");
		// The live ceremony: this origin, a fresh touch, no session.
		OperatorProofs.verify(s.proof(), OperatorProofs.claimsInput(s.claimsBytes()), row.signer(),
				OperatorProofs.Level.APPROVE, OperatorProofs.Origin.live(livePort), clusterId, nowMs, false);
		// And the row as every other machine checks it, so none of them refuses what this Hub stored.
		if (!OperatorKeyChain.isValidRoot(row, clusterId))
			throw new ProofException("bad_signature", "The root row does not verify");
		return row;
	}

	/**
	 * A signed {@code resetOperator} of the outgoing root's generation (V-1), naming the new root.
	 * The caller checks that the signer is an active {@code APPROVE} key of that generation.
	 */
	static void checkReset(Signed s, String clusterId, long nowMs, long generation, String nextRootKeyId)
			throws ProofException {
		JsonNode c = s.claims();
		if (!"resetOperator".equals(c.path("action").asString("")))
			throw new ProofException("bad_request", "resetOperator.claims.action must be resetOperator");
		common(c, clusterId, nowMs);
		if (!c.path("generation").isIntegralNumber() || c.path("generation").asLong() != generation)
			throw new ProofException("generation_mismatch", "resetOperator.generation must be " + generation);
		if (!nextRootKeyId.equals(c.path("nextRootKeyId").asString(null)))
			throw new ProofException("generation_mismatch", "resetOperator.nextRootKeyId must name the new root");
		// OperatorEventMatcher compares it with the event, so it must be a string.
		JsonNode reason = c.get("reason");
		if (reason == null || !reason.isString() || reason.asString().length() > MAX_REASON)
			throw new ProofException("bad_request", "resetOperator.reason must be a text of at most 512 characters");
	}

	static final int MAX_REASON = 512;

	private static void common(JsonNode c, String clusterId, long nowMs) throws ProofException {
		// operator-auth.js signs with the operator's current name, "" before there is one.
		String nameId = c.path("nameId").isString() ? c.path("nameId").asString() : null;
		if (!OperatorProofs.isOne(c.get("v")) || !clusterId.equals(c.path("clusterId").asString(null))
				|| !"".equals(c.path("channel").asString(null)) || nameId == null
				|| !nameId.isEmpty() && !OperatorProofs.isKeyId(nameId))
			throw new ProofException("bad_request",
					"claims need v 1, this clusterId, channel '' and nameId '' or a name ID");
		if (!OperatorProofs.isKeyId(c.path("keyId").asString("")))
			throw new ProofException("bad_request", "claims.keyId must be a key ID");
		String requestId = c.path("requestId").asString("");
		if (requestId.length() < 16 || requestId.length() > 64)
			throw new ProofException("bad_request", "claims.requestId must have 16 to 64 characters");
		long ts = OperatorProofs.epochMs(c.get("ts"));
		if (Math.abs(nowMs - ts) > OperatorProofs.MAX_CLOCK_SKEW_MS)
			throw new ProofException("clock_skew", "claims.ts is more than 5 minutes from this machine's clock");
	}

	/**
	 * {@code details.operatorProof} of an event (TT-12de §1.3): what {@code OperatorIdentity}
	 * checks again on every read.
	 */
	static Map<String, Object> operatorProof(String claimsB64u, JsonNode proof) {
		Map<String, Object> m = new LinkedHashMap<>();
		m.put("v", 1);
		m.put("claims", claimsB64u);
		m.put("type", proof.path("type").asString(""));
		m.put("proof", proof);
		return m;
	}

	/** {@code details.operator} of OPERATOR_ENROLLED: the fields OperatorEventMatcher compares. */
	static Map<String, Object> enrolled(PairedOperatorKey root) {
		Map<String, Object> m = new LinkedHashMap<>();
		m.put("deviceId", root.deviceId());
		m.put("deviceName", root.deviceName());
		m.put("keyId", root.keyId());
		m.put("rootGeneration", root.rootGeneration());
		m.put("previousRootKeyId", claimText(root.grantClaims(), "previousRootKeyId"));
		m.put("fingerprint16", fingerprint16(root.keyId()));
		return m;
	}

	/** {@code details.operator} of OPERATOR_RESET, from the signed {@code resetOperator}. */
	static Map<String, Object> reset(long generation, String nextRootKeyId, String resetClaimsB64u) {
		Map<String, Object> m = new LinkedHashMap<>();
		m.put("generation", generation);
		m.put("nextRootKeyId", nextRootKeyId);
		m.put("reason", claimText(resetClaimsB64u, "reason"));
		m.put("fingerprint16", fingerprint16(nextRootKeyId));
		return m;
	}

	private static String claimText(String claimsB64u, String name) {
		try {
			byte[] bytes = OperatorProofs.b64uDecode(claimsB64u, "claims");
			return OperatorProofs.parseStrict(bytes, OperatorProofs.MAX_CLAIMS_BYTES, "claims").path(name).asString("");
		} catch (ProofException e) {
			return "";
		}
	}

	/** The generation and predecessor a new root must name after {@code rows}. */
	record Next(long generation, String previousRootKeyId) {
	}

	/**
	 * After an OS recovery or for a first root: one above every root so far, with no predecessor.
	 */
	static Next nextAfterRecovery(List<PairedOperatorKey> rows) {
		long max = 0;
		for (var k : rows)
			if (k.isRoot())
				max = Math.max(max, k.rootGeneration());
		return new Next(max + 1, "");
	}
}
