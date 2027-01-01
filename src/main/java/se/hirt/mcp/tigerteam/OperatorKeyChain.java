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
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;

import tools.jackson.databind.JsonNode;

import se.hirt.mcp.tigerteam.OperatorKeys.PairedOperatorKey;
import se.hirt.mcp.tigerteam.OperatorProofs.ProofException;
import se.hirt.mcp.tigerteam.OperatorTrustAnchor.Ended;
import se.hirt.mcp.tigerteam.OperatorTrustAnchor.State;

/**
 * Decides whether a registered key may sign (TT-12c §2.1.4): its grant chain must lead to the root
 * that this machine trusts, and no key on the way may be revoked. {@link Mode#LIVE} judges a
 * request now; {@link Mode#HISTORICAL} judges an event at the time it was made.
 */
final class OperatorKeyChain {
	private static final int MAX_DEPTH = 16;
	/** How long after a revocation the revoking event itself still verifies. */
	private static final long AUDIT_GRACE_MS = 600_000;

	enum Mode {
		LIVE, HISTORICAL
	}

	enum Result {
		VALID("valid"), UNKNOWN_KEY("unknown_key"), REVOKED_KEY("revoked_key"), UNTRUSTED_KEY("untrusted_key");

		final String code;

		Result(String code) {
			this.code = code;
		}
	}

	interface Lookup {
		PairedOperatorKey find(String keyId);
	}

	static Lookup lookup(List<PairedOperatorKey> rows) {
		Map<String, PairedOperatorKey> byId = new HashMap<>();
		for (PairedOperatorKey k : rows)
			byId.put(k.keyId(), k);
		return byId::get;
	}

	/** A valid signed reset: its time and the root that it announces. */
	record Reset(long ts, String nextRootKeyId) {
	}

	private final Lookup keys;
	private final String clusterId;
	private final State trust;

	OperatorKeyChain(Lookup keys, String clusterId, State trust) {
		this.keys = keys;
		this.clusterId = clusterId;
		this.trust = trust;
	}

	/**
	 * @param eventClaimsB64u
	 *            for {@link Mode#HISTORICAL}: the claims of the event being checked, so that the
	 *            event that revoked a key still verifies; null otherwise
	 */
	Result verify(String keyId, Mode mode, long atMs, String eventClaimsB64u) {
		return verify(keyId, mode, atMs, eventClaimsB64u, 0, Set.of());
	}

	/**
	 * @param checking
	 *            keys whose revocation an outer call is checking already. A key that revoked
	 *            itself, as a root does in a reset, would otherwise be checked forever.
	 */
	private Result verify(String keyId, Mode mode, long atMs, String eventClaimsB64u, int depth, Set<String> checking) {
		if (depth > MAX_DEPTH)
			return Result.UNTRUSTED_KEY;
		PairedOperatorKey leaf = keys.find(keyId);
		if (leaf == null)
			return Result.UNKNOWN_KEY;
		if (!sameKey(leaf))
			return Result.UNTRUSTED_KEY;
		if (leaf.revokedMs() != null) {
			// A live request never comes from a revoked key, whatever the clocks say.
			if (mode == Mode.LIVE)
				return Result.REVOKED_KEY;
			if (!checking.contains(leaf.keyId()) && !revocationIsGenuine(leaf, depth, checking))
				return Result.UNTRUSTED_KEY;
			boolean selfAudit = eventClaimsB64u != null && eventClaimsB64u.equals(leaf.revocationClaims());
			if (selfAudit ? atMs > leaf.revokedMs() + AUDIT_GRACE_MS : atMs >= leaf.revokedMs())
				return Result.REVOKED_KEY;
		}
		Set<String> visited = new HashSet<>();
		PairedOperatorKey cur = leaf;
		for (int i = 0; i < MAX_DEPTH; i++) {
			if (!visited.add(cur.keyId()))
				return Result.UNTRUSTED_KEY;
			if (cur.isRoot()) {
				if (!cur.parentKeyId().isEmpty() || !isValidRoot(cur, clusterId))
					return Result.UNTRUSTED_KEY;
				return rootTrusted(cur, mode, atMs, eventClaimsB64u, depth) ? Result.VALID : Result.UNTRUSTED_KEY;
			}
			PairedOperatorKey parent = keys.find(cur.parentKeyId());
			if (parent == null || parent.rootGeneration() != cur.rootGeneration()
					|| !OperatorKeys.LEVEL_APPROVE.equals(parent.level()))
				return Result.UNTRUSTED_KEY;
			// Only the parent's state when the child was made counts: a later revocation does not undo the child.
			if (parent.revokedMs() != null && cur.createdMs() >= parent.revokedMs())
				return Result.UNTRUSTED_KEY;
			if (!isValidChild(cur, parent, clusterId))
				return Result.UNTRUSTED_KEY;
			cur = parent;
		}
		return Result.UNTRUSTED_KEY;
	}

	private boolean rootTrusted(PairedOperatorKey root, Mode mode, long atMs, String eventClaims, int depth) {
		if (trust.current() != null && root.keyId().equals(trust.current().rootKeyId()))
			return true;
		if (mode == Mode.LIVE)
			return false;
		for (Ended e : trust.previous())
			if (e.rootKeyId().equals(root.keyId()) && (atMs < e.endedMs() || isEndingEvent(root, eventClaims)))
				return true;
		// R-7: a machine that joined later knows only the newest root. It follows the signed resets backward.
		List<String> trustedRoots = new java.util.ArrayList<>();
		if (trust.current() != null)
			trustedRoots.add(trust.current().rootKeyId());
		for (Ended e : trust.previous())
			trustedRoots.add(e.rootKeyId());
		for (String start : trustedRoots) {
			PairedOperatorKey r = keys.find(start);
			Set<String> seen = new HashSet<>();
			for (int i = 0; r != null && i < MAX_DEPTH && seen.add(r.keyId()); i++) {
				if (!r.isRoot() || !isValidRoot(r, clusterId))
					break;
				JsonNode claims = claims(r.grantClaims());
				String prevId = claims == null ? "" : claims.path("previousRootKeyId").asString("");
				if (prevId.isEmpty())
					break;
				PairedOperatorKey prev = keys.find(prevId);
				if (prev == null || !prev.isRoot() || prev.rootGeneration() + 1 != r.rootGeneration())
					break;
				Reset reset = validReset(prev, keys, clusterId);
				if (reset == null || !reset.nextRootKeyId().equals(r.keyId()))
					break;
				if (prev.keyId().equals(root.keyId()))
					return atMs < prev.revokedMs() || isEndingEvent(prev, eventClaims);
				r = prev;
			}
		}
		return false;
	}

	/**
	 * Whether {@code leaf}'s revocation counts here, an {@code os-recovery} of this machine
	 * included.
	 */
	boolean revocationCounts(PairedOperatorKey leaf) {
		return leaf.revokedMs() != null && revocationIsGenuine(leaf, 0, Set.of());
	}

	/**
	 * Whether {@code leaf}'s revocation is signed by an {@code APPROVE} key of its chain that was
	 * allowed to sign then (§2.1.4). An unsigned {@code os-recovery} never counts here: it is valid
	 * only on the machine that recovered, never as a row that another machine sends.
	 */
	boolean signedRevocationIsGenuine(PairedOperatorKey leaf) {
		return leaf.revokedMs() != null && !OperatorKeys.OS_RECOVERY.equals(leaf.revokedByKeyId())
				&& revocationIsGenuine(leaf, 0, Set.of());
	}

	/**
	 * The root that {@code key} descends from, by parent IDs of its own generation; null if none.
	 */
	private PairedOperatorKey rootOf(PairedOperatorKey key) {
		Set<String> seen = new HashSet<>();
		PairedOperatorKey cur = key;
		for (int i = 0; cur != null && i < MAX_DEPTH && seen.add(cur.keyId()); i++) {
			if (cur.isRoot())
				return cur.rootGeneration() == key.rootGeneration() ? cur : null;
			PairedOperatorKey parent = keys.find(cur.parentKeyId());
			if (parent == null || parent.rootGeneration() != key.rootGeneration())
				return null;
			cur = parent;
		}
		return null;
	}

	private static boolean isEndingEvent(PairedOperatorKey root, String eventClaims) {
		return eventClaims != null && eventClaims.equals(root.revocationClaims());
	}

	/** The row's ID is the hash of its key, so a row cannot claim another key's ID. */
	private static boolean sameKey(PairedOperatorKey k) {
		try {
			return OperatorProofs.sha256Hex(OperatorProofs.b64uDecode(k.publicKeySpki(), "publicKeySpki"))
					.equals(k.keyId());
		} catch (ProofException e) {
			return false;
		}
	}

	/**
	 * A revocation that its claims and proof support, by an {@code APPROVE} key of the same chain.
	 */
	private boolean revocationIsGenuine(PairedOperatorKey leaf, int depth, Set<String> checking) {
		if (OperatorKeys.OS_RECOVERY.equals(leaf.revokedByKeyId())) {
			// Unsigned: valid only for a key of a root that this machine itself gave up through
			// local recovery, and only at or before that time. Another root's recovery says nothing.
			PairedOperatorKey root = rootOf(leaf);
			if (root == null)
				return false;
			for (Ended e : trust.previous())
				if (OperatorTrustAnchor.OS_RECOVERY.equals(e.endReason()) && e.rootKeyId().equals(root.keyId())
						&& leaf.revokedMs() <= e.endedMs())
					return true;
			return false;
		}
		JsonNode c = claims(leaf.revocationClaims());
		if (c == null || !commonFields(c) || !leaf.revokedByKeyId().equals(c.path("keyId").asString(null))
				|| !integral(c, "ts", leaf.revokedMs()))
			return false;
		String action = c.path("action").asString("");
		if ("revokeDevice".equals(action)) {
			if (!leaf.deviceId().equals(c.path("deviceId").asString(null)))
				return false;
		} else if ("resetOperator".equals(action)) {
			if (!integral(c, "generation", leaf.rootGeneration()))
				return false;
		} else
			return false;
		PairedOperatorKey signer = keys.find(leaf.revokedByKeyId());
		if (signer == null || !OperatorKeys.LEVEL_APPROVE.equals(signer.level())
				|| signer.rootGeneration() != leaf.rootGeneration() || !proofVerifies(leaf.revocationClaims(),
						leaf.revocationProof(), signer, OperatorProofs.Level.APPROVE, clusterId))
			return false;
		// The signer must itself have been allowed to sign at that moment, judged by the revocation's own claims.
		Set<String> inner = new HashSet<>(checking);
		inner.add(leaf.keyId());
		return verify(signer.keyId(), Mode.HISTORICAL, leaf.revokedMs(), leaf.revocationClaims(), depth + 1,
				inner) == Result.VALID;
	}

	/** The self-proof of a root: {@code enrollRoot} claims for exactly this key, signed by it. */
	static boolean isValidRoot(PairedOperatorKey row, String clusterId) {
		if (!row.isRoot() || !row.parentKeyId().isEmpty() || !OperatorKeys.LEVEL_APPROVE.equals(row.level()))
			return false;
		JsonNode c = claims(row.grantClaims());
		if (c == null || !commonFields(c, clusterId) || !"enrollRoot".equals(c.path("action").asString(""))
				|| !row.keyId().equals(c.path("keyId").asString(null)) || !integral(c, "ts", row.createdMs())
				|| !integral(c, "rootGeneration", row.rootGeneration()) || !c.path("previousRootKeyId").isString()
				|| !row.deviceId().equals(c.path("deviceId").asString(null))
				|| !row.deviceName().equals(c.path("deviceName").asString(null)) || !keyMatches(c.path("key"), row))
			return false;
		return proofVerifies(row.grantClaims(), row.grantProof(), row, OperatorProofs.Level.APPROVE, clusterId);
	}

	/** §2.1.2: the root that a signed reset announced, with matching predecessor and generation. */
	static boolean isValidResetSuccessor(
		PairedOperatorKey row, String expectedRootKeyId, String expectedPrevRootKeyId, long expectedGen,
		String clusterId) {
		if (row == null || !row.isRoot() || !row.keyId().equals(expectedRootKeyId)
				|| row.rootGeneration() != expectedGen)
			return false;
		JsonNode c = claims(row.grantClaims());
		return c != null && expectedPrevRootKeyId.equals(c.path("previousRootKeyId").asString(null))
				&& isValidRoot(row, clusterId);
	}

	/**
	 * A signed {@code resetOperator} on a root row: for this generation, naming its successor, and
	 * signed by an {@code APPROVE} key of the generation that chains to this root.
	 *
	 * @return null if the row carries no valid reset
	 */
	static Reset validReset(PairedOperatorKey root, Lookup keys, String clusterId) {
		if (root.revokedMs() == null || !isValidRoot(root, clusterId))
			return null;
		JsonNode c = claims(root.revocationClaims());
		if (c == null || !commonFields(c, clusterId) || !"resetOperator".equals(c.path("action").asString(""))
				|| !integral(c, "generation", root.rootGeneration()) || !integral(c, "ts", root.revokedMs())
				|| !OperatorProofs.isKeyId(c.path("nextRootKeyId").asString(""))
				|| !root.revokedByKeyId().equals(c.path("keyId").asString(null)))
			return null;
		PairedOperatorKey signer = keys.find(root.revokedByKeyId());
		if (signer == null || !OperatorKeys.LEVEL_APPROVE.equals(signer.level())
				|| signer.rootGeneration() != root.rootGeneration() || signer.createdMs() > root.revokedMs())
			return null;
		// The signer leads to this root through valid grants, each made while its parent was still active.
		PairedOperatorKey cur = signer;
		Set<String> seen = new HashSet<>();
		for (int i = 0; i < MAX_DEPTH && !cur.keyId().equals(root.keyId()); i++) {
			if (!seen.add(cur.keyId()) || cur.isRoot())
				return null;
			PairedOperatorKey parent = keys.find(cur.parentKeyId());
			if (parent == null || parent.rootGeneration() != cur.rootGeneration()
					|| parent.revokedMs() != null && cur.createdMs() >= parent.revokedMs()
					|| !isValidChild(cur, parent, clusterId))
				return null;
			cur = parent;
		}
		if (!cur.keyId().equals(root.keyId()))
			return null;
		if (!proofVerifies(root.revocationClaims(), root.revocationProof(), signer, OperatorProofs.Level.APPROVE,
				clusterId))
			return null;
		return new Reset(root.revokedMs(), c.path("nextRootKeyId").asString());
	}

	/** A {@code pairDevice} grant by {@code parent} that lists exactly this key. */
	static boolean isValidChild(PairedOperatorKey child, PairedOperatorKey parent, String clusterId) {
		JsonNode c = claims(child.grantClaims());
		if (c == null || !commonFields(c, clusterId) || !"pairDevice".equals(c.path("action").asString(""))
				|| !parent.keyId().equals(c.path("keyId").asString(null))
				|| !child.deviceId().equals(c.path("deviceId").asString(null))
				|| !child.deviceName().equals(c.path("deviceName").asString(null))
				|| !integral(c, "ts", child.createdMs()))
			return false;
		boolean listed = false;
		for (JsonNode k : c.path("keys"))
			listed |= keyMatches(k, child);
		return listed && proofVerifies(child.grantClaims(), child.grantProof(), parent, OperatorProofs.Level.APPROVE,
				clusterId);
	}

	private boolean commonFields(JsonNode c) {
		return commonFields(c, clusterId);
	}

	private static boolean commonFields(JsonNode c, String clusterId) {
		return OperatorProofs.isOne(c.get("v")) && clusterId.equals(c.path("clusterId").asString(null))
				&& "".equals(c.path("channel").asString(null));
	}

	private static boolean keyMatches(JsonNode k, PairedOperatorKey row) {
		return k.isObject() && row.keyId().equals(k.path("keyId").asString(null))
				&& row.keyType().equals(k.path("keyType").asString(null))
				&& row.level().equals(k.path("level").asString(null))
				&& row.publicKeySpki().equals(k.path("publicKeySpki").asString(null))
				&& row.credentialId().equals(k.path("credentialId").asString(null))
				&& row.rpId().equals(k.path("rpId").asString(null));
	}

	private static boolean integral(JsonNode c, String field, long expected) {
		JsonNode n = c.get(field);
		return n != null && n.isIntegralNumber() && n.canConvertToLong() && n.asLong() == expected;
	}

	/** Parses stored claims, or null if they are not valid signed JSON. */
	static JsonNode claims(String b64u) {
		if (b64u == null || b64u.isEmpty())
			return null;
		try {
			return OperatorProofs.parseStrict(OperatorProofs.b64uDecode(b64u, "claims"),
					OperatorProofs.MAX_CLAIMS_BYTES, "claims");
		} catch (ProofException e) {
			return null;
		}
	}

	/** Stored grants and revocations need a fresh touch: a session can never stand behind them. */
	private static boolean proofVerifies(
		String claimsB64u, String proofJson, PairedOperatorKey signer, OperatorProofs.Level level, String clusterId) {
		try {
			byte[] claims = OperatorProofs.b64uDecode(claimsB64u, "claims");
			JsonNode proof = OperatorProofs.STRICT.readTree(proofJson.getBytes(StandardCharsets.UTF_8));
			OperatorProofs.verify(proof, OperatorProofs.claimsInput(claims), signer.signer(), level,
					OperatorProofs.Origin.FORWARDED, clusterId, 0, false);
			return true;
		} catch (ProofException | RuntimeException e) {
			return false;
		}
	}
}
