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

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import se.hirt.mcp.tigerteam.OperatorNames.Entry;
import se.hirt.mcp.tigerteam.OperatorNamesStore.NameTakenException;
import se.hirt.mcp.tigerteam.OperatorNamesStore.ReplicatedOperatorName;
import se.hirt.mcp.tigerteam.OperatorNamesStore.StaleNameException;
import se.hirt.mcp.tigerteam.OperatorNamesStore.Verification;
import se.hirt.mcp.tigerteam.OperatorNamesStore.Verifier;
import tools.jackson.databind.ObjectMapper;

import java.nio.charset.StandardCharsets;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.SQLException;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Base64;
import java.util.Collections;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Random;
import java.util.Set;
import java.util.concurrent.atomic.AtomicInteger;

import static org.junit.jupiter.api.Assertions.*;

class OperatorNamesStoreTest {
	private static final ObjectMapper JSON = new ObjectMapper();
	private static final String CLUSTER = "cluster", GOOD = "{\"v\":1,\"sig\":\"good\"}",
			BAD = "{\"v\":1,\"sig\":\"bad\"}";
	private static final long TS = 1_798_718_400_000L, NOW = TS / 1000, DAYS_30 = 30L * 24 * 3600;

	private final Set<String> keys = new HashSet<>(Set.of("mac"));
	private final AtomicInteger checks = new AtomicInteger();
	private final Verifier verifier = (claims, keyId, signedMs, proof) -> {
		checks.incrementAndGet();
		return !keys.contains(keyId) ? Verification.UNKNOWN_KEY
				: proof.equals(GOOD) ? Verification.VALID : Verification.INVALID;
	};
	private Connection hub, spoke;

	@BeforeEach
	void open() throws SQLException {
		hub = database();
		spoke = database();
	}

	@AfterEach
	void close() throws SQLException {
		hub.close();
		spoke.close();
	}

	private static Connection database() throws SQLException {
		Connection conn = DriverManager.getConnection("jdbc:sqlite::memory:");
		try (var st = conn.createStatement()) {
			st.execute("CREATE TABLE cluster_meta (id INTEGER PRIMARY KEY, replica_stale INTEGER NOT NULL)");
			st.execute("CREATE TABLE channel_members (channel TEXT, agent_id TEXT, display_name TEXT)");
		}
		ReservedMembers.init(conn);
		OperatorNamesStore.createSchema(conn);
		OperatorNamesStore.createSchema(conn);
		conn.setAutoCommit(false);
		return conn;
	}

	private static Map<String, Object> claims(long gen, String name, String alias, String previous) {
		var claims = new LinkedHashMap<String, Object>();
		claims.put("v", 1);
		claims.put("clusterId", CLUSTER);
		claims.put("keyId", "mac");
		claims.put("requestId", "0123456789abcdef");
		claims.put("ts", TS + gen);
		claims.put("nameId", previous);
		claims.put("action", "setOperatorName");
		claims.put("channel", "");
		claims.put("gen", gen);
		claims.put("name", name);
		claims.put("alias", alias);
		return claims;
	}

	private static String encode(String json) {
		return Base64.getUrlEncoder().withoutPadding().encodeToString(json.getBytes(StandardCharsets.UTF_8));
	}

	private static String encode(Map<String, Object> claims) {
		return encode(JSON.writeValueAsString(claims));
	}

	private static ReplicatedOperatorName row(Map<String, Object> claims, String proof) {
		String text = encode(claims);
		return new ReplicatedOperatorName(id(text), ((Number) claims.get("gen")).longValue(), text, proof,
				((Number) claims.get("ts")).longValue());
	}

	private static String id(String claims) {
		try {
			return java.util.HexFormat.of().formatHex(
					java.security.MessageDigest.getInstance("SHA-256").digest(Base64.getUrlDecoder().decode(claims)));
		} catch (java.security.NoSuchAlgorithmException e) {
			throw new IllegalStateException(e);
		}
	}

	private Entry append(Map<String, Object> claims) throws SQLException {
		return OperatorNamesStore.appendOnHub(hub, CLUSTER, encode(claims), GOOD, verifier, DAYS_30, NOW);
	}

	private Entry current(Connection conn) throws SQLException {
		return OperatorNamesStore.current(conn, CLUSTER, verifier);
	}

	private int load(Connection conn, ReplicatedOperatorName ... rows) throws SQLException {
		return OperatorNamesStore.importRows(conn, CLUSTER, List.of(rows), verifier);
	}

	private static int count(Connection conn) throws SQLException {
		return OperatorNamesStore.exportRows(conn).size();
	}

	@Test
	void anOldNameStaysReadable() throws SQLException {
		assertNull(current(hub));
		Entry first = append(claims(1, "Marcus", "marcus", ""));
		assertEquals(first, current(hub));
		Entry second = append(claims(2, "Marcus H", "", first.nameId()));
		Entry none = append(claims(3, "", "", second.nameId()));
		assertEquals(none, current(hub));
		assertEquals("", none.operatorName());
		assertEquals(first, OperatorNamesStore.findVerified(hub, CLUSTER, first.nameId(), verifier).orElseThrow());
		for (String unknown : new String[] {null, "", "x"})
			assertTrue(OperatorNamesStore.findVerified(hub, CLUSTER, unknown, verifier).isEmpty());
	}

	@Test
	void aDeviceWithAnOldNameHasToSignAgain() throws SQLException {
		Entry none = assertStale(claims(2, "Marcus", "", ""));
		assertNull(none);
		assertStale(claims(1, "Marcus", "", "0".repeat(64)));
		Entry first = append(claims(1, "Marcus", "", ""));
		assertEquals(first, assertStale(claims(1, "Eve", "", "")));
		assertEquals(first, assertStale(claims(2, "Eve", "", "")));
		assertEquals(first, assertStale(claims(1, "Eve", "", first.nameId())));
		assertEquals(first, assertStale(claims(3, "Eve", "", first.nameId())));
		assertEquals(1, count(hub));
	}

	private Entry assertStale(Map<String, Object> claims) {
		return assertThrows(StaleNameException.class, () -> append(claims)).current;
	}

	@Test
	void onlyAValidSignatureAddsAName() throws SQLException {
		String claims = encode(claims(1, "Marcus", "", ""));
		assertThrows(SecurityException.class,
				() -> OperatorNamesStore.appendOnHub(hub, CLUSTER, claims, BAD, verifier, DAYS_30, NOW));
		keys.clear();
		assertThrows(SecurityException.class,
				() -> OperatorNamesStore.appendOnHub(hub, CLUSTER, claims, GOOD, verifier, DAYS_30, NOW));
		assertEquals(0, count(hub));
		hub.setAutoCommit(true);
		keys.add("mac");
		assertThrows(IllegalStateException.class, () -> append(claims(1, "Marcus", "", "")));
	}

	@Test
	void agentsKeepTheirNames() throws SQLException {
		try (var st = hub.createStatement()) {
			st.execute("INSERT INTO channel_members VALUES('team','marcus','Helper'),('ops','codex','MARCUS')");
			String removed = Instant.ofEpochSecond(NOW - 10).toString(),
					old = Instant.ofEpochSecond(NOW - DAYS_30 - 10).toString();
			st.execute("INSERT INTO channel_reserved_members VALUES('team','x','Marcus','h','" + removed
					+ "','operator',''),('team','y','Marcus','h','" + old + "','operator','')");
		}
		var taken = assertThrows(NameTakenException.class, () -> append(claims(1, "Marcus", "marcus", "")));
		assertEquals(List.of("codex", "marcus", "x"), taken.conflicts.stream().map(c -> c.agentId()).toList());
		assertEquals(0, count(hub));
		assertEquals("Anna", append(claims(1, "Anna", "anna", "")).operatorName());
	}

	@Test
	void theHubHasALimitAndAnImportHasNone() throws SQLException {
		var rows = new ArrayList<ReplicatedOperatorName>();
		for (int gen = 1; gen <= 250; gen++)
			rows.add(row(claims(gen, "Name" + gen, "", ""), GOOD));
		assertEquals(199, load(hub, rows.subList(0, 199).toArray(ReplicatedOperatorName[]::new)));
		Entry last = append(claims(200, "Last", "", rows.get(198).nameId()));
		var full = assertThrows(IllegalStateException.class, () -> append(claims(201, "More", "", last.nameId())));
		assertFalse(full instanceof StaleNameException);
		assertEquals(200, count(hub));
		assertEquals(51, load(hub, rows.toArray(ReplicatedOperatorName[]::new)));
		assertEquals("Name250", current(hub).operatorName());
	}

	@Test
	void twoHistoriesJoinWithoutLosingARow() throws SQLException {
		Entry first = append(claims(1, "Marcus", "", ""));
		load(spoke, OperatorNamesStore.exportRows(hub).getFirst());
		var here = row(claims(2, "Here", "", first.nameId()), GOOD);
		var there = claims(2, "There", "", first.nameId());
		there.put("ts", TS + 3);
		load(hub, here);
		load(spoke, row(there, GOOD));
		var fromHub = OperatorNamesStore.exportRows(hub);
		assertEquals(1, load(hub, OperatorNamesStore.exportRows(spoke).toArray(ReplicatedOperatorName[]::new)));
		assertEquals(1, load(spoke, fromHub.toArray(ReplicatedOperatorName[]::new)));
		assertEquals("There", current(hub).operatorName());
		assertEquals(current(hub), current(spoke));
		assertEquals(OperatorNamesStore.exportRows(hub), OperatorNamesStore.exportRows(spoke));
		// An old snapshot, and a Hub that does not know names.
		assertEquals(0, load(hub, fromHub.toArray(ReplicatedOperatorName[]::new)));
		assertEquals(0, OperatorNamesStore.importRows(hub, CLUSTER, null, verifier));
		assertEquals(3, count(hub));
	}

	@Test
	void aRowWaitsForItsKey() throws SQLException {
		var claims = claims(2, "Later", "", "");
		claims.put("keyId", "phone");
		assertEquals(2, load(spoke, row(claims(1, "Marcus", "", ""), GOOD), row(claims, GOOD)));
		assertEquals("Marcus", current(spoke).operatorName());
		assertTrue(OperatorNamesStore.findVerified(spoke, CLUSTER, row(claims, GOOD).nameId(), verifier).isEmpty());
		keys.add("phone");
		assertEquals("Later", current(spoke).operatorName());
	}

	@Test
	void aWrongProofDoesNotKeepTheRightOneOut() throws SQLException {
		var claims = claims(1, "Marcus", "", "");
		claims.put("keyId", "phone");
		assertEquals(1, load(spoke, row(claims, BAD)));
		// Without the key nobody can tell which of the two is right.
		assertEquals(0, load(spoke, row(claims, GOOD)));
		keys.add("phone");
		assertNull(current(spoke));
		assertEquals(1, load(spoke, row(claims, GOOD)));
		assertEquals("Marcus", current(spoke).operatorName());
		assertEquals(0, load(spoke, row(claims, BAD)));
		assertEquals(List.of(row(claims, GOOD)), OperatorNamesStore.exportRows(spoke));
	}

	@Test
	void malformedRowsAreNotStored() throws SQLException {
		var good = row(claims(1, "Marcus", "marcus", ""), GOOD);
		var rows = new ArrayList<ReplicatedOperatorName>();
		rows.add(null);
		rows.add(new ReplicatedOperatorName(null, 1, null, null, 0));
		rows.add(row(claims(1, "Marcus", "marcus", ""), BAD));
		rows.add(new ReplicatedOperatorName("0".repeat(64), good.gen(), good.claims(), GOOD, good.signedMs()));
		rows.add(new ReplicatedOperatorName(good.nameId(), 2, good.claims(), GOOD, good.signedMs()));
		rows.add(new ReplicatedOperatorName(good.nameId(), 1, good.claims(), GOOD, good.signedMs() + 1));
		for (String proof : new String[] {null, "", "[]", "{\"v\":1,\"v\":1}", GOOD + "{}"})
			rows.add(new ReplicatedOperatorName(good.nameId(), 1, good.claims(), proof, good.signedMs()));
		assertEquals(0, OperatorNamesStore.importRows(spoke, CLUSTER, rows, (c, k, s, p) -> GOOD.equals(p)
				? Verification.VALID : p.equals(BAD) ? Verification.INVALID : Verification.VALID));
		assertEquals(0, OperatorNamesStore.importRows(spoke, "other", List.of(good), verifier));
		assertEquals(0, count(spoke));
		assertEquals(1, load(spoke, good));
	}

	@Test
	void malformedClaimsAreRefused() throws SQLException {
		String json = JSON.writeValueAsString(claims(1, "Marcus", "marcus", ""));
		var refused = new ArrayList<String>();
		for (String[] change : new String[][] {{"\"v\":1", "\"v\":2"}, {"\"v\":1", "\"v\":\"1\""},
				{"\"clusterId\":\"cluster\"", "\"clusterId\":\"other\""}, {"setOperatorName", "postMessage"},
				{"\"channel\":\"\"", "\"channel\":\"team\""}, {"\"keyId\":\"mac\"", "\"keyId\":\"\""},
				{"0123456789abcdef", ""}, {"\"gen\":1", "\"gen\":0"}, {"\"gen\":1", "\"gen\":1.0"},
				{"\"gen\":1", "\"gen\":\"1\""}, {"\"gen\":1", "\"gen\":18446744073709551617"},
				{"\"gen\":1", "\"gen\":1,\"gen\":1"}, {"\"ts\":" + (TS + 1), "\"ts\":null"},
				{"\"ts\":" + (TS + 1), "\"ts\":-1"}, {"\"nameId\":\"\"", "\"nameId\":\"x\""},
				{",\"alias\":\"marcus\"", ""}, {"\"alias\":\"marcus\"", "\"alias\":null"},
				{"\"alias\":\"marcus\"", "\"alias\":\"Marcus\""}, {"\"name\":\"Marcus\"", "\"name\":\" Marcus\""},
				{"\"name\":\"Marcus\"", "\"name\":\"operator\""}, {"}", "}{}"}}) {
			assertTrue(json.contains(change[0]), change[0]);
			refused.add(encode(json.replace(change[0], change[1])));
		}
		refused.addAll(java.util.Arrays.asList(null, "", encode("[]"), encode("null"), encode(json) + "=",
				encode(json) + "\n", "+/+/", encode("{\"x\":\"" + "x".repeat(20_000) + "\"}")));
		for (String claims : refused)
			assertThrows(IllegalArgumentException.class,
					() -> OperatorNamesStore.appendOnHub(hub, CLUSTER, claims, GOOD, verifier, DAYS_30, NOW), claims);
		assertEquals(0, checks.get());
		assertNotNull(OperatorNamesStore.appendOnHub(hub, CLUSTER, encode(json), GOOD, verifier, DAYS_30, NOW));
	}

	/** "e30" and "e31" both decode to "{}". Only the first is what an encoder writes. */
	@Test
	void theSameClaimsHaveOnlyOneText() {
		String claims = encode(claims(1, "Marcus", "", ""));
		while (claims.length() % 4 == 0)
			claims = encode(JSON.writeValueAsString(claims(1, "Marcus", "", "")) + " ".repeat(1));
		char last = claims.charAt(claims.length() - 1);
		String other = claims.substring(0, claims.length() - 1) + (char) (last + 1);
		assertArrayEquals(Base64.getUrlDecoder().decode(claims), Base64.getUrlDecoder().decode(other));
		assertThrows(IllegalArgumentException.class,
				() -> OperatorNamesStore.appendOnHub(hub, CLUSTER, other, GOOD, verifier, DAYS_30, NOW));
	}

	@Test
	void theCurrentNameIsTheSameAsInTheRules() throws SQLException {
		var random = new Random(7);
		var entries = new ArrayList<Entry>();
		var rows = new ArrayList<ReplicatedOperatorName>();
		for (int i = 0; i < 60; i++) {
			var claims = claims(1 + random.nextInt(4), "Name" + i, "", "");
			claims.put("ts", TS + random.nextInt(3));
			var row = row(claims, GOOD);
			rows.add(row);
			entries.add(new Entry(row.nameId(), row.gen(), "Name" + i, "", row.signedMs()));
			load(hub, row);
			checks.set(0);
			assertEquals(OperatorNames.current(entries), current(hub));
			assertEquals(1, checks.get(), "only the newest signature is checked");
		}
		String digest = OperatorNamesStore.digest(OperatorNamesStore.exportRows(hub));
		Collections.shuffle(rows, random);
		assertEquals(digest, OperatorNamesStore.digest(rows));
		var first = rows.getFirst();
		rows.set(0, new ReplicatedOperatorName(first.nameId(), first.gen(), first.claims(), BAD, first.signedMs()));
		assertNotEquals(digest, OperatorNamesStore.digest(rows));
		assertNotEquals(digest, OperatorNamesStore.digest(rows.subList(1, rows.size())));
	}

	@Test
	void aRowSurvivesJson() {
		var row = row(claims(1, "Zoë", "", ""), GOOD);
		assertEquals(row, JSON.readValue(JSON.writeValueAsString(row), ReplicatedOperatorName.class));
	}
}
