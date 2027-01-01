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

import java.sql.Connection;
import java.sql.SQLException;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;

import io.quarkus.runtime.annotations.RegisterForReflection;

import se.hirt.mcp.tigerteam.OperatorKeys.PairedOperatorKey;
import se.hirt.mcp.tigerteam.OperatorTrustAnchor.State;

/**
 * Key rows that a Spoke has and its Hub has not, for instance after two histories met (TT-12c
 * §2.1.5, #4638). The Spoke sends them; the Hub keeps only what proves itself:
 * <ul>
 * <li>a key that chains to the root the Hub trusts,</li>
 * <li>a revocation signed by an {@code APPROVE} key of the chain, never an unsigned
 * {@code os-recovery},</li>
 * <li>a root only as the successor that a signed reset of the Hub's own root announced.</li>
 * </ul>
 * So a revocation that either side saw holds in the whole cluster, and a Spoke can neither bring in
 * a root of its own nor lift a revocation.
 */
final class OperatorKeyPush {
	static final String PATH = "/api/cluster/operator-keys";
	private static final int MAX_PASSES = 16;
	static final int MAX_ROWS = 256;

	private OperatorKeyPush() {
	}

	@RegisterForReflection
	record Request(String clusterId, String nodeId, List<PairedOperatorKey> operatorKeys) {
	}

	@RegisterForReflection
	record Reply(int offered, int accepted, String operatorDigest, List<String> acceptedKeyIds) {
		Reply {
			acceptedKeyIds = acceptedKeyIds == null ? List.of() : List.copyOf(acceptedKeyIds);
		}
	}

	/**
	 * What a Spoke has sent to one Hub in one epoch (#4638, T-81). A page goes out once for each
	 * state of both sides, so a refused page is not sent again with every delta. A row that the Hub
	 * refused waits until the Hub's rows change, since it may depend on a row that came since; rows
	 * never offered go first. Each page either brings the Hub a row or marks rows refused, so the
	 * whole difference goes out in bounded work, without a retry loop.
	 */
	static final class Pager {
		private String hub = "";
		private String sent = "";
		private String sentHubDigest = "";
		private final Map<String, String> refusedAt = new HashMap<>();
		/** Grows with every refused row, so the page after a refused one goes out at once. */
		private long refusals;

		/** The next page for this state, or an empty list if there is nothing new to send. */
		synchronized List<PairedOperatorKey> next(
			String hubAtEpoch, List<PairedOperatorKey> missing, String localDigest, String hubDigest) {
			if (!hub.equals(hubAtEpoch)) {
				hub = hubAtEpoch;
				sent = "";
				refusedAt.clear();
			}
			String state = localDigest + "@" + hubDigest + "@" + refusals;
			if (state.equals(sent))
				return List.of();
			List<PairedOperatorKey> fresh = new ArrayList<>(), again = new ArrayList<>();
			for (var k : missing) {
				String at = refusedAt.get(rowId(k));
				if (at == null)
					fresh.add(k);
				else if (!at.equals(hubDigest))
					again.add(k);
			}
			fresh.addAll(again);
			if (fresh.isEmpty())
				return List.of();
			sent = state;
			sentHubDigest = hubDigest;
			return List.copyOf(fresh.subList(0, Math.min(MAX_ROWS, fresh.size())));
		}

		/** After the Hub's reply: the rows of the page whose key it did not take are refused. */
		synchronized void answered(String hubAtEpoch, List<PairedOperatorKey> page, Reply reply) {
			if (!hub.equals(hubAtEpoch))
				return;
			var taken = new java.util.HashSet<>(reply.acceptedKeyIds());
			for (var k : page)
				if (!taken.contains(k.keyId())) {
					refusedAt.put(rowId(k), sentHubDigest);
					refusals++;
				}
		}

		/** The send failed: the same page may go out again with the next delta. */
		synchronized void failed(String hubAtEpoch) {
			if (hub.equals(hubAtEpoch))
				sent = "";
		}

		private static String rowId(PairedOperatorKey k) {
			return k.keyId() + "@" + (k.revokedMs() == null ? "" : k.revokedMs() + "@" + k.revocationClaims());
		}
	}

	/**
	 * The rows of {@code mine} that {@code hubRows} lacks: keys it does not have, revocations of
	 * keys it has as active, and revocations earlier than its own ({@link #revokedEarlier}).
	 * Parents come before their children, so a page that the Hub takes never waits for a later one.
	 */
	static List<PairedOperatorKey> missingAt(List<PairedOperatorKey> mine, List<PairedOperatorKey> hubRows) {
		Map<String, PairedOperatorKey> hub = new LinkedHashMap<>();
		for (var k : hubRows)
			hub.put(k.keyId(), k);
		List<PairedOperatorKey> out = new ArrayList<>();
		for (var k : mine) {
			var there = hub.get(k.keyId());
			if (there == null || replaces(k, there))
				out.add(k);
		}
		Map<String, PairedOperatorKey> byId = new LinkedHashMap<>();
		for (var k : mine)
			byId.put(k.keyId(), k);
		out.sort(java.util.Comparator.comparingInt((PairedOperatorKey k) -> depth(byId, k))
				.thenComparing(k -> k.revokedMs() != null).thenComparing(PairedOperatorKey::keyId));
		return out;
	}

	/** How many parents {@code k} has in {@code rows}: 0 for a root. */
	private static int depth(Map<String, PairedOperatorKey> rows, PairedOperatorKey k) {
		int d = 0;
		for (var cur = k; cur != null && !cur.isRoot() && d < MAX_PASSES; d++)
			cur = rows.get(cur.parentKeyId());
		return d;
	}

	/**
	 * §2.1.5: whether {@code a} is revoked before {@code b}. Of two revocations of one key that
	 * both count, every machine keeps the earlier, and at the same time the smaller evidence, so
	 * that the machines end with the same rows and the same digest whichever they saw first.
	 */
	static boolean revokedEarlier(PairedOperatorKey a, PairedOperatorKey b) {
		if (a.revokedMs() == null)
			return false;
		if (b.revokedMs() == null)
			return true;
		int c = Long.compare(a.revokedMs(), b.revokedMs());
		if (c != 0)
			return c < 0;
		return evidence(a).compareTo(evidence(b)) < 0;
	}

	/**
	 * Whether the revocation of {@code row} takes the place of {@code stored}'s state: any
	 * revocation of an active key, and an earlier one of a revoked device. A root keeps its first
	 * revocation: that is a signed reset, which names the successor. Two resets of one root are a
	 * conflict (#4082), not a choice.
	 */
	static boolean replaces(PairedOperatorKey row, PairedOperatorKey stored) {
		return row.revokedMs() != null
				&& (stored.revokedMs() == null || !stored.isRoot() && revokedEarlier(row, stored));
	}

	private static String evidence(PairedOperatorKey k) {
		return k.revokedByKeyId() + "\n" + k.revocationClaims() + "\n" + k.revocationProof();
	}

	/**
	 * What the Hub may add to {@code stored} from {@code offered}, given the trust that it holds:
	 * each row as {@link OperatorKeys#merge} takes it. Rows are tried again while any was taken,
	 * because a child may arrive before its parent, and a successor root before the reset.
	 */
	static List<PairedOperatorKey> acceptable(
		List<PairedOperatorKey> stored, List<PairedOperatorKey> offered, State trust, String clusterId, long nowMs) {
		Map<String, PairedOperatorKey> work = new LinkedHashMap<>();
		for (var k : stored)
			work.put(k.keyId(), k);
		State state = trust;
		boolean changed = true;
		for (int pass = 0; changed && pass < MAX_PASSES; pass++) {
			changed = false;
			for (var row : offered) {
				if (row == null || !row.wellFormed())
					continue;
				var existing = work.get(row.keyId());
				if (existing == null) {
					var key = withoutRevocation(row);
					if (keyFits(work, key, state, clusterId, nowMs)) {
						work.put(key.keyId(), key);
						existing = key;
						changed = true;
						// The successor root is now the trusted one, so its own children can follow.
						if (key.isRoot())
							state = OperatorTrustAnchor.reconcile(state, List.copyOf(work.values()), clusterId, nowMs)
									.state();
					}
				}
				if (existing != null && replaces(row, existing) && sameKey(existing, row)) {
					var revoked = existing.revoked(row.revokedMs(), row.revokedByKeyId(), row.revocationClaims(),
							row.revocationProof());
					Map<String, PairedOperatorKey> next = new LinkedHashMap<>(work);
					next.put(revoked.keyId(), revoked);
					if (chain(next, state, clusterId).signedRevocationIsGenuine(revoked)) {
						work = next;
						changed = true;
						// A signed reset of the trusted root moves the trust on to the announced successor.
						if (revoked.isRoot())
							state = OperatorTrustAnchor.reconcile(state, List.copyOf(work.values()), clusterId, nowMs)
									.state();
					}
				}
			}
		}
		Map<String, PairedOperatorKey> before = new LinkedHashMap<>();
		for (var k : stored)
			before.put(k.keyId(), k);
		List<PairedOperatorKey> out = new ArrayList<>();
		for (var k : work.values())
			if (!k.equals(before.get(k.keyId())))
				out.add(k);
		return out;
	}

	/**
	 * As Hub: stores what {@link #acceptable} returned. {@link OperatorKeys#merge} keeps the first
	 * revocation that it sees, so an earlier one that counts (§2.1.5) replaces it here.
	 */
	static boolean storeAccepted(Connection conn, List<PairedOperatorKey> accepted) throws SQLException {
		boolean changed = OperatorKeys.merge(conn, accepted);
		for (var k : accepted)
			if (k.revokedMs() != null)
				changed |= OperatorKeys.replaceRevocation(conn, k);
		return changed;
	}

	/**
	 * An import from the Hub (#4669): every row is added, but a revocation only if it counts here.
	 * A revocation that does not prove itself would otherwise lock a real key, and block the real
	 * revocation from ever being stored. Then {@link #repair} heals what arrived wrong before.
	 */
	static boolean importRows(Connection conn, List<PairedOperatorKey> rows, State trust, String clusterId)
			throws SQLException {
		if (rows == null || rows.isEmpty())
			return false;
		boolean changed = false;
		for (var row : rows)
			if (row != null && row.wellFormed())
				changed |= OperatorKeys.insert(conn, withoutRevocation(row));
		State start = trust;
		if (start.neverTrustedRoot())
			changed |= takeEarlierRecoveries(conn, rows, clusterId);
		// The trust that these rows give, as the reconcile after the commit will find it: on a first
		// import this machine trusts no root yet, and the revocations must count all the same.
		trust = OperatorTrustAnchor.reconcile(start, OperatorKeys.all(conn), clusterId, System.currentTimeMillis())
				.state();
		for (int pass = 0; pass < MAX_PASSES; pass++) {
			Map<String, PairedOperatorKey> work = new LinkedHashMap<>();
			for (var k : OperatorKeys.all(conn))
				work.put(k.keyId(), k);
			boolean more = false;
			for (var row : rows) {
				if (row == null || !row.wellFormed() || row.revokedMs() == null)
					continue;
				var stored = work.get(row.keyId());
				if (stored == null || !replaces(row, stored) || !sameKey(stored, row))
					continue;
				var revoked = stored.revoked(row.revokedMs(), row.revokedByKeyId(), row.revocationClaims(),
						row.revocationProof());
				Map<String, PairedOperatorKey> next = new LinkedHashMap<>(work);
				next.put(revoked.keyId(), revoked);
				// A later revocation that counts gives way to an earlier one that counts too (§2.1.5).
				if (stored.revokedMs() != null && !chain(work, trust, clusterId).revocationCounts(stored))
					continue; // That is repair's case: a stored revocation that does not count.
				if (chain(next, trust, clusterId).revocationCounts(revoked) && (stored.revokedMs() == null
						? OperatorKeys.revoke(conn, row.keyId(), row.revokedMs(), row.revokedByKeyId(),
								row.revocationClaims(), row.revocationProof())
						: OperatorKeys.replaceRevocation(conn, revoked))) {
					work = next;
					more = changed = true;
				}
			}
			if (!more)
				break;
		}
		return repair(conn, rows, trust, clusterId) | changed;
	}

	/**
	 * #4681: a machine that never trusted a root joins after an OS recovery. The Hub's rows hold
	 * the old root, revoked by {@code os-recovery}, and the new one. If the old root stayed active
	 * here, the first import would see two roots and trust neither. So, only while there is exactly
	 * one valid active root in the batch, {@code os-recovery} revocations of older generations are
	 * taken over. They give no trust: events of those generations still show no badge here.
	 */
	private static boolean takeEarlierRecoveries(Connection conn, List<PairedOperatorKey> rows, String clusterId)
			throws SQLException {
		PairedOperatorKey active = null;
		for (var row : rows) {
			if (row == null || !row.wellFormed() || !row.isRoot() || row.revokedMs() != null
					|| !OperatorKeyChain.isValidRoot(row, clusterId))
				continue;
			if (active != null && !active.keyId().equals(row.keyId()))
				return false;
			active = row;
		}
		if (active == null)
			return false;
		boolean changed = false;
		for (var row : rows)
			if (row != null && row.wellFormed() && row.revokedMs() != null
					&& OperatorKeys.OS_RECOVERY.equals(row.revokedByKeyId())
					&& row.rootGeneration() < active.rootGeneration())
				changed |= OperatorKeys.revoke(conn, row.keyId(), row.revokedMs(), row.revokedByKeyId(),
						row.revocationClaims(), row.revocationProof());
		return changed;
	}

	/**
	 * #4662: an import only adds, so a row that arrived first with a wrong proof would hide the
	 * right one forever. Where a stored row does not prove itself and the same key arrives with a
	 * grant or a revocation that does, that part is replaced. A row is never deleted, and a
	 * revocation never removed. Runs after {@link OperatorKeys#merge} in the same transaction.
	 */
	static boolean repair(Connection conn, List<PairedOperatorKey> rows, State trust, String clusterId)
			throws SQLException {
		if (rows == null || rows.isEmpty())
			return false;
		Map<String, PairedOperatorKey> work = new LinkedHashMap<>();
		for (var k : OperatorKeys.all(conn))
			work.put(k.keyId(), k);
		boolean changed = false;
		for (var row : rows) {
			if (row == null || !row.wellFormed())
				continue;
			var stored = work.get(row.keyId());
			if (stored == null || stored.equals(row))
				continue;
			if (!sameKey(stored, row) && !grantHolds(work, stored, trust, clusterId)) {
				var mixed = withGrantOf(stored, row);
				if (grantHolds(work, mixed, trust, clusterId) && OperatorKeys.replaceGrant(conn, mixed)) {
					work.put(mixed.keyId(), mixed);
					stored = mixed;
					changed = true;
				}
			}
			if (stored.revokedMs() != null && row.revokedMs() != null && !sameRevocation(stored, row)
					&& !chain(work, trust, clusterId).revocationCounts(stored)) {
				var mixed = stored.revoked(row.revokedMs(), row.revokedByKeyId(), row.revocationClaims(),
						row.revocationProof());
				Map<String, PairedOperatorKey> next = new LinkedHashMap<>(work);
				next.put(mixed.keyId(), mixed);
				if (chain(next, trust, clusterId).revocationCounts(mixed)
						&& OperatorKeys.replaceRevocation(conn, mixed)) {
					work = next;
					changed = true;
				}
			}
		}
		return changed;
	}

	private static boolean grantHolds(
		Map<String, PairedOperatorKey> work, PairedOperatorKey row, State trust, String clusterId) {
		if (row.isRoot())
			return OperatorKeyChain.isValidRoot(row, clusterId);
		Map<String, PairedOperatorKey> next = new LinkedHashMap<>(work);
		next.put(row.keyId(), row);
		return chain(next, trust, clusterId).verify(row.keyId(), OperatorKeyChain.Mode.HISTORICAL, row.createdMs(),
				null) == OperatorKeyChain.Result.VALID;
	}

	private static boolean sameRevocation(PairedOperatorKey a, PairedOperatorKey b) {
		return Objects.equals(a.revokedMs(), b.revokedMs()) && a.revokedByKeyId().equals(b.revokedByKeyId())
				&& a.revocationClaims().equals(b.revocationClaims()) && a.revocationProof().equals(b.revocationProof());
	}

	/** {@code grant}'s content with {@code stored}'s revocation and last use. */
	private static PairedOperatorKey withGrantOf(PairedOperatorKey stored, PairedOperatorKey grant) {
		return new PairedOperatorKey(stored.keyId(), grant.deviceId(), grant.deviceName(), grant.keyType(),
				grant.level(), grant.publicKeySpki(), grant.credentialId(), grant.rpId(), grant.rootGeneration(),
				grant.isRoot(), grant.parentKeyId(), grant.grantClaims(), grant.grantProof(), grant.createdMs(),
				stored.lastUsedMs(), stored.revokedMs(), stored.revokedByKeyId(), stored.revocationClaims(),
				stored.revocationProof());
	}

	private static boolean keyFits(
		Map<String, PairedOperatorKey> work, PairedOperatorKey key, State state, String clusterId, long nowMs) {
		Map<String, PairedOperatorKey> next = new LinkedHashMap<>(work);
		next.put(key.keyId(), key);
		if (!key.isRoot())
			return chain(next, state, clusterId).verify(key.keyId(), OperatorKeyChain.Mode.LIVE, nowMs,
					null) == OperatorKeyChain.Result.VALID;
		// A root only as the successor that a signed reset of the trusted root announced: the reset
		// moved the trust to pending, and with this row reconcile makes it current.
		if (state.pending() == null || !OperatorTrustAnchor.SIGNED_RESET.equals(state.pending().source())
				|| !key.keyId().equals(state.pending().rootKeyId()))
			return false;
		var after = OperatorTrustAnchor.reconcile(state, List.copyOf(next.values()), clusterId, nowMs).state();
		return after.current() != null && key.keyId().equals(after.current().rootKeyId());
	}

	private static OperatorKeyChain chain(Map<String, PairedOperatorKey> rows, State state, String clusterId) {
		return new OperatorKeyChain(rows::get, clusterId, state);
	}

	/** The same key and grant: a revocation must not come with other content. */
	private static boolean sameKey(PairedOperatorKey a, PairedOperatorKey b) {
		return a.keyId().equals(b.keyId()) && a.publicKeySpki().equals(b.publicKeySpki())
				&& a.grantClaims().equals(b.grantClaims()) && a.grantProof().equals(b.grantProof())
				&& a.level().equals(b.level()) && a.rootGeneration() == b.rootGeneration() && a.isRoot() == b.isRoot()
				&& Objects.equals(a.parentKeyId(), b.parentKeyId());
	}

	private static PairedOperatorKey withoutRevocation(PairedOperatorKey k) {
		return new PairedOperatorKey(k.keyId(), k.deviceId(), k.deviceName(), k.keyType(), k.level(), k.publicKeySpki(),
				k.credentialId(), k.rpId(), k.rootGeneration(), k.isRoot(), k.parentKeyId(), k.grantClaims(),
				k.grantProof(), k.createdMs(), 0, null, "", "", "");
	}
}
