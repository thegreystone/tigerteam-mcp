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

import io.quarkus.runtime.annotations.RegisterForReflection;
import se.hirt.mcp.tigerteam.OperatorNames.Conflict;
import se.hirt.mcp.tigerteam.OperatorNames.Entry;
import se.hirt.mcp.tigerteam.OperatorNames.Holder;
import tools.jackson.core.JacksonException;
import tools.jackson.core.StreamReadFeature;
import tools.jackson.databind.DeserializationFeature;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.json.JsonMapper;

import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.util.ArrayList;
import java.util.Base64;
import java.util.Comparator;
import java.util.HexFormat;
import java.util.List;
import java.util.Optional;
import java.util.regex.Pattern;

/**
 * The table {@code operator_names} (TT-12d §2.2 to §2.4): every name the operator ever signed. Rows
 * are never deleted, because old events refer to them. Callers own the transaction.
 */
final class OperatorNamesStore {
	static final String TABLE = "operator_names", ACTION = "setOperatorName";
	private static final int MAX_CLAIMS_BYTES = 16 * 1024, MAX_PROOF_CHARS = 64 * 1024;
	private static final Pattern NAME_ID = Pattern.compile("[0-9a-f]{64}");
	private static final JsonMapper STRICT = JsonMapper.builder().enable(StreamReadFeature.STRICT_DUPLICATE_DETECTION)
			.enable(DeserializationFeature.FAIL_ON_TRAILING_TOKENS).build();
	private static final String COLUMNS = "name_id,gen,claims,proof,signed_ms";

	/** A row as it is stored and replicated. */
	@RegisterForReflection
	record ReplicatedOperatorName(String nameId, long gen, String claims, String proof, long signedMs) {
	}

	enum Verification {
		VALID,
		/**
		 * Not yet: this machine may still get the key, or the reset that makes its root trusted.
		 */
		UNKNOWN_KEY,
		/** Never. The row is not worth keeping. */
		INVALID
	}

	/**
	 * Checks the signature, the key's chain, and that the key could approve at {@code signedMs}. A
	 * key that was revoked later is still {@code VALID}.
	 */
	@FunctionalInterface
	interface Verifier {
		Verification verify(byte[] claimsBytes, String keyId, long signedMs, String proofJson);
	}

	/** {@code 409}: the operator signed this for another current name. */
	static final class StaleNameException extends IllegalStateException {
		private static final long serialVersionUID = 1L;
		/** Null if there is no name yet. */
		final transient Entry current;

		StaleNameException(Entry current) {
			super("The operator's name has changed in the meantime. Look at the current name and sign again.");
			this.current = current;
		}
	}

	/** {@code 409}: agents use this name or alias. */
	static final class NameTakenException extends IllegalStateException {
		private static final long serialVersionUID = 1L;
		final transient List<Conflict> conflicts;

		NameTakenException(List<Conflict> conflicts) {
			super("Agents already use this name or alias. Choose another alias or no alias, or remove the members first.");
			this.conflicts = List.copyOf(conflicts);
		}
	}

	/** {@code previousNameId} is the name that was current for the device, or empty. */
	private record Signed(Entry entry, byte[] bytes, String keyId, String previousNameId) {
		Verification verify(Verifier verifier, String proof) {
			return verifier.verify(bytes.clone(), keyId, entry.signedMs(), proof);
		}
	}

	private OperatorNamesStore() {
	}

	static void createSchema(Connection conn) throws SQLException {
		try (Statement st = conn.createStatement()) {
			st.execute("""
					CREATE TABLE IF NOT EXISTS operator_names (
						name_id TEXT PRIMARY KEY,
						gen INTEGER NOT NULL,
						claims TEXT NOT NULL,
						proof TEXT NOT NULL,
						signed_ms INTEGER NOT NULL
					)
					""");
		}
	}

	// ── Reading ────────────────────────────────────────────────────────────

	/** All rows for a replica, also those that cannot be verified here. */
	static List<ReplicatedOperatorName> exportRows(Connection conn) throws SQLException {
		return rows(conn, "ORDER BY gen,signed_ms,name_id");
	}

	/** The same for the same rows in any order. */
	static String digest(List<ReplicatedOperatorName> rows) {
		MessageDigest digest = sha256();
		for (var row : rows.stream().sorted(Comparator.comparing(ReplicatedOperatorName::nameId)).toList())
			for (String part : List.of(row.nameId(), Long.toString(row.gen()), row.claims(), row.proof(),
					Long.toString(row.signedMs()))) {
				byte[] bytes = part.getBytes(StandardCharsets.UTF_8);
				digest.update(ByteBuffer.allocate(4).putInt(bytes.length).flip());
				digest.update(bytes);
			}
		return HexFormat.of().formatHex(digest.digest());
	}

	/** The name that counts now, or null. The same row as {@link OperatorNames#current}. */
	static Entry current(Connection conn, String clusterId, Verifier verifier) throws SQLException {
		// The newest first, so that usually only one signature is checked.
		for (var row : rows(conn, "ORDER BY gen DESC,signed_ms DESC,name_id DESC")) {
			Entry entry = verified(clusterId, row, verifier);
			if (entry != null)
				return entry;
		}
		return null;
	}

	/** The name that the claims of an event refer to, also if it is not the current one. */
	static Optional<Entry> findVerified(Connection conn, String clusterId, String nameId, Verifier verifier)
			throws SQLException {
		var row = find(conn, nameId);
		return row == null ? Optional.empty() : Optional.ofNullable(verified(clusterId, row, verifier));
	}

	/** The name in this row, for the events that refer to it. */
	static OperatorIdentity.Name name(String clusterId, ReplicatedOperatorName row, Verifier verifier) {
		Signed signed = parse(clusterId, row);
		var state = signed == null ? Verification.INVALID : signed.verify(verifier, row.proof());
		return state == Verification.VALID
				? new OperatorIdentity.Name(OperatorIdentity.NameState.VALID, signed.entry().operatorName(),
						signed.entry().operatorAlias())
				: new OperatorIdentity.Name(state == Verification.INVALID ? OperatorIdentity.NameState.INVALID
						: OperatorIdentity.NameState.UNKNOWN_KEY, "", "");
	}

	/** Every agent that uses a name: members, and removed members whose name is still reserved. */
	static List<Holder> holders(Connection conn, long reservedTtlSeconds) throws SQLException {
		var holders = new ArrayList<Holder>();
		try (Statement st = conn.createStatement();
				ResultSet rs = st.executeQuery(
						"SELECT channel,agent_id,display_name FROM channel_members ORDER BY channel,agent_id")) {
			while (rs.next())
				holders.add(Holder.member(rs.getString(1), rs.getString(2), rs.getString(3)));
		}
		for (var row : ReservedMembers.list(conn))
			holders.add(Holder.reserved(row, reservedTtlSeconds));
		return holders;
	}

	// ── Writing ────────────────────────────────────────────────────────────

	/**
	 * Stores a new name on the Hub. The caller has checked the time of the request, and holds the
	 * writer lock, so no agent can join under this name in between.
	 *
	 * @throws IllegalArgumentException
	 *             if the claims are malformed or the name is not allowed
	 * @throws SecurityException
	 *             if the signature does not count
	 */
	static Entry appendOnHub(
		Connection conn, String clusterId, String claims, String proof, Verifier verifier, long reservedTtlSeconds,
		long nowEpochSec) throws SQLException {
		if (conn.getAutoCommit())
			throw new IllegalStateException("A new name needs a transaction");
		Signed signed = parse(clusterId, claims, proof);
		if (signed.verify(verifier, proof) != Verification.VALID)
			throw new SecurityException("The signature of the new name does not count");
		Entry entry = signed.entry(), current = current(conn, clusterId, verifier);
		if (!signed.previousNameId().equals(current == null ? "" : current.nameId())
				|| entry.gen() - 1 != (current == null ? 0 : current.gen()))
			throw new StaleNameException(current);
		if (count(conn) >= OperatorNames.MAX_HUB_NAME_ROWS)
			throw new IllegalStateException("The operator's name was changed " + OperatorNames.MAX_HUB_NAME_ROWS
					+ " times. That is the limit.");
		var conflicts = OperatorNames.conflicts(new OperatorNames.Name(entry.operatorName(), entry.operatorAlias()),
				holders(conn, reservedTtlSeconds), nowEpochSec);
		if (!conflicts.isEmpty())
			throw new NameTakenException(conflicts);
		put(conn, new ReplicatedOperatorName(entry.nameId(), entry.gen(), claims, proof, entry.signedMs()));
		return entry;
	}

	/**
	 * Adds the rows of another machine, and never removes any. A row whose key is not known yet is
	 * stored and does not count.
	 *
	 * @param rows
	 *            null from an older Hub
	 * @return how many rows were added or got a valid proof. Results that somebody remembered are
	 *         out of date if it is not 0
	 */
	static int importRows(Connection conn, String clusterId, List<ReplicatedOperatorName> rows, Verifier verifier)
			throws SQLException {
		int changed = 0;
		for (var row : rows == null ? List.<ReplicatedOperatorName> of() : rows) {
			Signed signed = parse(clusterId, row);
			Verification found = signed == null ? Verification.INVALID : signed.verify(verifier, row.proof());
			if (found == Verification.INVALID)
				continue;
			var known = find(conn, row.nameId());
			// The ID does not cover the proof. Without this, a wrong proof that came before the key would
			// keep the right one out forever.
			if (known == null || found == Verification.VALID && !known.equals(row)
					&& verified(clusterId, known, verifier) == null) {
				put(conn, row);
				changed++;
			}
		}
		return changed;
	}

	private static void put(Connection conn, ReplicatedOperatorName row) throws SQLException {
		try (PreparedStatement ps = conn
				.prepareStatement("INSERT OR REPLACE INTO operator_names(" + COLUMNS + ") VALUES(?,?,?,?,?)")) {
			ps.setString(1, row.nameId());
			ps.setLong(2, row.gen());
			ps.setString(3, row.claims());
			ps.setString(4, row.proof());
			ps.setLong(5, row.signedMs());
			ps.executeUpdate();
		}
	}

	private static ReplicatedOperatorName find(Connection conn, String nameId) throws SQLException {
		var found = nameId == null ? List.<ReplicatedOperatorName> of() : rows(conn, "WHERE name_id=?", nameId);
		return found.isEmpty() ? null : found.getFirst();
	}

	private static List<ReplicatedOperatorName> rows(Connection conn, String rest, String ... values)
			throws SQLException {
		var rows = new ArrayList<ReplicatedOperatorName>();
		try (PreparedStatement ps = conn.prepareStatement("SELECT " + COLUMNS + " FROM operator_names " + rest)) {
			for (int i = 0; i < values.length; i++)
				ps.setString(i + 1, values[i]);
			try (ResultSet rs = ps.executeQuery()) {
				while (rs.next())
					rows.add(new ReplicatedOperatorName(rs.getString(1), rs.getLong(2), rs.getString(3),
							rs.getString(4), rs.getLong(5)));
			}
		}
		return rows;
	}

	private static int count(Connection conn) throws SQLException {
		try (Statement st = conn.createStatement();
				ResultSet rs = st.executeQuery("SELECT COUNT(*) FROM operator_names")) {
			return rs.next() ? rs.getInt(1) : 0;
		}
	}

	// ── Claims ─────────────────────────────────────────────────────────────

	private static Entry verified(String clusterId, ReplicatedOperatorName row, Verifier verifier) {
		Signed signed = parse(clusterId, row);
		return signed != null && signed.verify(verifier, row.proof()) == Verification.VALID ? signed.entry() : null;
	}

	/** Null if the row is malformed or its columns differ from what was signed. */
	private static Signed parse(String clusterId, ReplicatedOperatorName row) {
		if (row == null)
			return null;
		try {
			Signed signed = parse(clusterId, row.claims(), row.proof());
			Entry entry = signed.entry();
			return entry.nameId().equals(row.nameId()) && entry.gen() == row.gen() && entry.signedMs() == row.signedMs()
					? signed : null;
		} catch (IllegalArgumentException e) {
			return null;
		}
	}

	private static Signed parse(String clusterId, String claims, String proof) {
		byte[] bytes = decode(claims);
		if (proof == null || proof.length() > MAX_PROOF_CHARS)
			throw malformed("the proof is missing or too long");
		object(proof.getBytes(StandardCharsets.UTF_8), "the proof");
		JsonNode c = object(bytes, "the claims");
		if (number(c, "v") != 1 || !text(c, "clusterId").equals(clusterId) || !text(c, "action").equals(ACTION)
				|| !text(c, "channel").isEmpty())
			throw malformed("they are for something else");
		String keyId = text(c, "keyId"), previous = text(c, "nameId");
		long gen = number(c, "gen"), signedMs = number(c, "ts");
		if (keyId.isEmpty() || text(c, "requestId").isEmpty() || gen < 1 || signedMs < 1
				|| !previous.isEmpty() && !NAME_ID.matcher(previous).matches())
			throw malformed("a field has a wrong value");
		var name = OperatorNames.validate(text(c, "name"), text(c, "alias"));
		String nameId = HexFormat.of().formatHex(sha256().digest(bytes));
		return new Signed(new Entry(nameId, gen, name.operatorName(), name.operatorAlias(), signedMs), bytes, keyId,
				previous);
	}

	private static byte[] decode(String text) {
		if (text == null || text.length() > MAX_CLAIMS_BYTES * 4 / 3 + 4)
			throw malformed("they are missing or too long");
		try {
			byte[] bytes = Base64.getUrlDecoder().decode(text);
			// The same bytes must have only one text, or the same row could have two digests.
			if (Base64.getUrlEncoder().withoutPadding().encodeToString(bytes).equals(text))
				return bytes;
		} catch (IllegalArgumentException e) {
			// The same answer.
		}
		throw malformed("they are not base64url without padding");
	}

	private static JsonNode object(byte[] json, String what) {
		try {
			JsonNode node = STRICT.readTree(json);
			if (node != null && node.isObject())
				return node;
		} catch (JacksonException e) {
			// The same answer.
		}
		throw malformed(what + " must be one JSON object without repeated fields");
	}

	private static String text(JsonNode claims, String field) {
		JsonNode value = claims.get(field);
		if (value == null || !value.isString())
			throw malformed(field + " must be a text");
		return value.stringValue();
	}

	private static long number(JsonNode claims, String field) {
		JsonNode value = claims.get(field);
		if (value == null || !value.isIntegralNumber() || !value.canConvertToLong())
			throw malformed(field + " must be a whole number");
		return value.longValue();
	}

	private static IllegalArgumentException malformed(String why) {
		return new IllegalArgumentException("The signed claims of the name cannot be used: " + why);
	}

	private static MessageDigest sha256() {
		try {
			return MessageDigest.getInstance("SHA-256");
		} catch (NoSuchAlgorithmException e) {
			throw new IllegalStateException(e);
		}
	}
}
