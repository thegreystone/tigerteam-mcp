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
import java.security.MessageDigest;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.sql.Types;
import java.util.ArrayList;
import java.util.HexFormat;
import java.util.List;

import io.quarkus.runtime.annotations.RegisterForReflection;

/**
 * The operator's public keys (TT-12c §2.1.1): one row per key, grouped by device. Rows are never
 * deleted and their grant never changes, so an old event can still be checked after its key was
 * revoked. The table holds no private key.
 */
final class OperatorKeys {
	static final String TABLE = "paired_operator_keys";
	static final String LEVEL_APPROVE = "APPROVE";
	static final String LEVEL_SIGN = "SIGN";
	static final String OS_RECOVERY = "os-recovery";

	private OperatorKeys() {
	}

	/**
	 * One row of {@code paired_operator_keys}. {@code revokedMs} is null while the key is active.
	 */
	@RegisterForReflection
	record PairedOperatorKey(String keyId, String deviceId, String deviceName, String keyType, String level,
			String publicKeySpki, String credentialId, String rpId, long rootGeneration, boolean isRoot,
			String parentKeyId, String grantClaims, String grantProof, long createdMs, long lastUsedMs, Long revokedMs,
			String revokedByKeyId, String revocationClaims, String revocationProof) {

		boolean active() {
			return revokedMs == null;
		}

		/** Every text column has a value, as SQLite requires. A row from a Hub may lack one. */
		boolean wellFormed() {
			for (String v : new String[] {keyId, deviceId, deviceName, keyType, level, publicKeySpki, credentialId,
					rpId, parentKeyId, grantClaims, grantProof, revokedByKeyId, revocationClaims, revocationProof})
				if (v == null)
					return false;
			return true;
		}

		OperatorProofs.SignerKey signer() {
			return new OperatorProofs.SignerKey(keyId, keyType, publicKeySpki);
		}

		OperatorProofs.Level grantedLevel() {
			return LEVEL_APPROVE.equals(level) ? OperatorProofs.Level.APPROVE : OperatorProofs.Level.SIGN;
		}

		PairedOperatorKey revoked(long atMs, String byKeyId, String claims, String proof) {
			return new PairedOperatorKey(keyId, deviceId, deviceName, keyType, level, publicKeySpki, credentialId, rpId,
					rootGeneration, isRoot, parentKeyId, grantClaims, grantProof, createdMs, lastUsedMs, atMs, byKeyId,
					claims, proof);
		}
	}

	static void init(Connection conn) throws SQLException {
		try (Statement st = conn.createStatement()) {
			st.execute("""
					CREATE TABLE IF NOT EXISTS paired_operator_keys (
						key_id TEXT PRIMARY KEY,
						device_id TEXT NOT NULL,
						device_name TEXT NOT NULL,
						key_type TEXT NOT NULL,
						level TEXT NOT NULL,
						public_key_spki TEXT NOT NULL,
						credential_id TEXT NOT NULL DEFAULT '',
						rp_id TEXT NOT NULL DEFAULT '',
						root_generation INTEGER NOT NULL DEFAULT 1,
						is_root INTEGER NOT NULL DEFAULT 0,
						parent_key_id TEXT NOT NULL DEFAULT '',
						grant_claims TEXT NOT NULL,
						grant_proof TEXT NOT NULL,
						created_ms INTEGER NOT NULL,
						last_used_ms INTEGER NOT NULL DEFAULT 0,
						revoked_ms INTEGER,
						revoked_by_key_id TEXT NOT NULL DEFAULT '',
						revocation_claims TEXT NOT NULL DEFAULT '',
						revocation_proof TEXT NOT NULL DEFAULT ''
					)
					""");
			st.execute("CREATE INDEX IF NOT EXISTS idx_paired_operator_keys_device ON paired_operator_keys(device_id)");
			st.execute(
					"CREATE INDEX IF NOT EXISTS idx_paired_operator_keys_gen ON paired_operator_keys(root_generation, is_root)");
		}
	}

	private static final String COLUMNS = """
			key_id, device_id, device_name, key_type, level, public_key_spki, credential_id, rp_id, root_generation,
			is_root, parent_key_id, grant_claims, grant_proof, created_ms, last_used_ms, revoked_ms, revoked_by_key_id,
			revocation_claims, revocation_proof""";

	static List<PairedOperatorKey> all(Connection conn) throws SQLException {
		List<PairedOperatorKey> out = new ArrayList<>();
		try (PreparedStatement ps = conn
				.prepareStatement("SELECT " + COLUMNS + " FROM paired_operator_keys ORDER BY created_ms, key_id");
				ResultSet rs = ps.executeQuery()) {
			while (rs.next())
				out.add(read(rs));
		}
		return out;
	}

	static PairedOperatorKey find(Connection conn, String keyId) throws SQLException {
		try (PreparedStatement ps = conn
				.prepareStatement("SELECT " + COLUMNS + " FROM paired_operator_keys WHERE key_id=?")) {
			ps.setString(1, keyId);
			try (ResultSet rs = ps.executeQuery()) {
				return rs.next() ? read(rs) : null;
			}
		}
	}

	static boolean anyActive(Connection conn) throws SQLException {
		try (Statement st = conn.createStatement();
				ResultSet rs = st.executeQuery("SELECT 1 FROM paired_operator_keys WHERE revoked_ms IS NULL LIMIT 1")) {
			return rs.next();
		}
	}

	static boolean deviceExists(Connection conn, String deviceId) throws SQLException {
		try (PreparedStatement ps = conn.prepareStatement("SELECT 1 FROM paired_operator_keys WHERE device_id=?")) {
			ps.setString(1, deviceId);
			try (ResultSet rs = ps.executeQuery()) {
				return rs.next();
			}
		}
	}

	/**
	 * Stores a row as it arrived. Its grant is not checked here: a row with a bad proof never
	 * verifies in {@link OperatorKeyChain}, and keeping it lets both sides compute the same digest.
	 *
	 * @return false if a row with the same key ID exists
	 */
	static boolean insert(Connection conn, PairedOperatorKey k) throws SQLException {
		try (PreparedStatement ps = conn.prepareStatement("INSERT OR IGNORE INTO paired_operator_keys (" + COLUMNS
				+ ") VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)")) {
			ps.setString(1, k.keyId());
			ps.setString(2, k.deviceId());
			ps.setString(3, k.deviceName());
			ps.setString(4, k.keyType());
			ps.setString(5, k.level());
			ps.setString(6, k.publicKeySpki());
			ps.setString(7, k.credentialId());
			ps.setString(8, k.rpId());
			ps.setLong(9, k.rootGeneration());
			ps.setInt(10, k.isRoot() ? 1 : 0);
			ps.setString(11, k.parentKeyId());
			ps.setString(12, k.grantClaims());
			ps.setString(13, k.grantProof());
			ps.setLong(14, k.createdMs());
			ps.setLong(15, k.lastUsedMs());
			if (k.revokedMs() == null)
				ps.setNull(16, Types.INTEGER);
			else
				ps.setLong(16, k.revokedMs());
			ps.setString(17, k.revokedByKeyId());
			ps.setString(18, k.revocationClaims());
			ps.setString(19, k.revocationProof());
			return ps.executeUpdate() == 1;
		}
	}

	/** Replaces everything but the revocation and the last use of a stored row, see #4662. */
	static boolean replaceGrant(Connection conn, PairedOperatorKey k) throws SQLException {
		try (PreparedStatement ps = conn.prepareStatement("""
				UPDATE paired_operator_keys
				SET device_id=?, device_name=?, key_type=?, level=?, public_key_spki=?, credential_id=?, rp_id=?,
				    root_generation=?, is_root=?, parent_key_id=?, grant_claims=?, grant_proof=?, created_ms=?
				WHERE key_id=?
				""")) {
			ps.setString(1, k.deviceId());
			ps.setString(2, k.deviceName());
			ps.setString(3, k.keyType());
			ps.setString(4, k.level());
			ps.setString(5, k.publicKeySpki());
			ps.setString(6, k.credentialId());
			ps.setString(7, k.rpId());
			ps.setLong(8, k.rootGeneration());
			ps.setInt(9, k.isRoot() ? 1 : 0);
			ps.setString(10, k.parentKeyId());
			ps.setString(11, k.grantClaims());
			ps.setString(12, k.grantProof());
			ps.setLong(13, k.createdMs());
			ps.setString(14, k.keyId());
			return ps.executeUpdate() == 1;
		}
	}

	/** Replaces a stored revocation, which stays a revocation, see #4662. */
	static boolean replaceRevocation(Connection conn, PairedOperatorKey k) throws SQLException {
		try (PreparedStatement ps = conn.prepareStatement("""
				UPDATE paired_operator_keys
				SET revoked_ms=?, revoked_by_key_id=?, revocation_claims=?, revocation_proof=?
				WHERE key_id=? AND revoked_ms IS NOT NULL
				""")) {
			ps.setLong(1, k.revokedMs());
			ps.setString(2, k.revokedByKeyId());
			ps.setString(3, k.revocationClaims());
			ps.setString(4, k.revocationProof());
			ps.setString(5, k.keyId());
			return ps.executeUpdate() == 1;
		}
	}

	/**
	 * Marks an active key revoked. A revoked key keeps its first revocation.
	 *
	 * @return false if the key is missing or already revoked
	 */
	static boolean revoke(Connection conn, String keyId, long atMs, String byKeyId, String claims, String proof)
			throws SQLException {
		try (PreparedStatement ps = conn.prepareStatement("""
				UPDATE paired_operator_keys
				SET revoked_ms=?, revoked_by_key_id=?, revocation_claims=?, revocation_proof=?
				WHERE key_id=? AND revoked_ms IS NULL
				""")) {
			ps.setLong(1, atMs);
			ps.setString(2, byKeyId);
			ps.setString(3, claims);
			ps.setString(4, proof);
			ps.setString(5, keyId);
			return ps.executeUpdate() == 1;
		}
	}

	/**
	 * Adds rows from a Hub or another history (§2.1.5) without taking anything away: a missing row
	 * is inserted as it arrived, and a revocation is added to an active key. A stored row and its
	 * first revocation never change, so a Hub cannot bring back a key that this machine saw revoked
	 * (N-1). An honest Hub never deletes or un-revokes a row, so both sides still end equal.
	 *
	 * @return whether a row was inserted or revoked
	 */
	static boolean merge(Connection conn, List<PairedOperatorKey> rows) throws SQLException {
		boolean changed = false;
		if (rows != null)
			for (var k : rows) {
				if (k == null || !k.wellFormed())
					continue;
				changed |= insert(conn, k);
				if (k.revokedMs() != null)
					changed |= revoke(conn, k.keyId(), k.revokedMs(), k.revokedByKeyId(), k.revocationClaims(),
							k.revocationProof());
			}
		return changed;
	}

	/**
	 * {@code operatorDigest} (§1.4): every column but {@code last_used_ms}, in key order. Each
	 * value is framed by its length, so no two tables give the same input.
	 */
	static String digest(Connection conn) throws SQLException {
		return digestOfSorted(sorted(conn));
	}

	/** The same digest over rows such as a Hub's delta carries them. */
	static String digest(List<PairedOperatorKey> rows) {
		List<PairedOperatorKey> sorted = new ArrayList<>(rows);
		sorted.sort(java.util.Comparator.comparing(PairedOperatorKey::keyId));
		return digestOfSorted(sorted);
	}

	private static String digestOfSorted(List<PairedOperatorKey> rows) {
		MessageDigest d = TigerTeamTaskReplication.sha();
		for (var k : rows)
			for (String part : new String[] {k.keyId(), k.deviceId(), k.deviceName(), k.keyType(), k.level(),
					k.publicKeySpki(), k.credentialId(), k.rpId(), Long.toString(k.rootGeneration()),
					k.isRoot() ? "1" : "0", k.parentKeyId(), k.grantClaims(), k.grantProof(),
					Long.toString(k.createdMs()), k.revokedMs() == null ? "" : Long.toString(k.revokedMs()),
					k.revokedByKeyId(), k.revocationClaims(), k.revocationProof()})
				TigerTeamTaskReplication.feed(d, part.getBytes(StandardCharsets.UTF_8));
		return HexFormat.of().formatHex(d.digest());
	}

	private static List<PairedOperatorKey> sorted(Connection conn) throws SQLException {
		List<PairedOperatorKey> out = new ArrayList<>();
		try (PreparedStatement ps = conn
				.prepareStatement("SELECT " + COLUMNS + " FROM paired_operator_keys ORDER BY key_id");
				ResultSet rs = ps.executeQuery()) {
			while (rs.next())
				out.add(read(rs));
		}
		return out;
	}

	/** Advisory only, and left out of the replication digest. */
	static void touch(Connection conn, String keyId, long nowMs) throws SQLException {
		try (PreparedStatement ps = conn
				.prepareStatement("UPDATE paired_operator_keys SET last_used_ms=? WHERE key_id=? AND last_used_ms<?")) {
			ps.setLong(1, nowMs);
			ps.setString(2, keyId);
			ps.setLong(3, nowMs);
			ps.executeUpdate();
		}
	}

	private static PairedOperatorKey read(ResultSet rs) throws SQLException {
		long revoked = rs.getLong(16);
		Long revokedMs = rs.wasNull() ? null : revoked;
		return new PairedOperatorKey(rs.getString(1), rs.getString(2), rs.getString(3), rs.getString(4),
				rs.getString(5), rs.getString(6), rs.getString(7), rs.getString(8), rs.getLong(9), rs.getInt(10) == 1,
				rs.getString(11), rs.getString(12), rs.getString(13), rs.getLong(14), rs.getLong(15), revokedMs,
				rs.getString(17), rs.getString(18), rs.getString(19));
	}
}
