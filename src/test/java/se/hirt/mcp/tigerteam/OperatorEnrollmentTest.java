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

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static se.hirt.mcp.tigerteam.ReplicaSyncTest.open;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.sql.DriverManager;
import java.sql.SQLException;
import java.util.ArrayList;
import java.util.Base64;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import se.hirt.mcp.tigerteam.OperatorKeys.PairedOperatorKey;
import se.hirt.mcp.tigerteam.OperatorProofs.ProofException;
import se.hirt.mcp.tigerteam.OperatorTestKeys.Passkey;
import se.hirt.mcp.tigerteam.TigerTeamModel.ClusterMode;
import se.hirt.mcp.tigerteam.TigerTeamModel.ClusterVoter;
import se.hirt.mcp.tigerteam.TigerTeamModel.NodeLeaseInfo;
import se.hirt.mcp.tigerteam.TigerTeamStore.OperatorRefusal;
import tools.jackson.databind.ObjectMapper;
import tools.jackson.databind.node.ObjectNode;

/** TT-12c §2.3.1–§2.3.3: the checks of enrollment and reset, and the store's commit. */
class OperatorEnrollmentTest {
	private static final String CLUSTER = OperatorTestKeys.CLUSTER;
	private static final ObjectMapper JSON = new ObjectMapper();
	private static final int PORT = 8089;

	/** {@code {claims, proof}} of an {@code enrollRoot}, as the console sends it. */
	static ObjectNode enrollRequest(Passkey p, String cluster, long generation, String previous, long ts) {
		return enrollRequest(p, cluster, generation, previous, ts, "");
	}

	static ObjectNode enrollRequest(
		Passkey p, String cluster, long generation, String previous, long ts, String nameId) {
		ObjectNode c = JSON.createObjectNode();
		c.put("v", 1);
		c.put("clusterId", cluster);
		c.put("keyId", p.keyId);
		c.put("requestId", "req-" + p.keyId.substring(0, 20));
		c.put("ts", ts);
		c.put("nameId", nameId);
		c.put("action", "enrollRoot");
		c.put("channel", "");
		c.put("deviceId", p.deviceId);
		c.put("deviceName", p.deviceName);
		c.put("rootGeneration", generation);
		c.put("previousRootKeyId", previous);
		c.set("key", p.keyObject(OperatorKeys.LEVEL_APPROVE));
		return signed(p, c);
	}

	static ObjectNode signed(Passkey signer, ObjectNode claims) {
		byte[] bytes = JSON.writeValueAsString(claims).getBytes(StandardCharsets.UTF_8);
		ObjectNode r = JSON.createObjectNode();
		r.put("claims", OperatorProofs.b64u(bytes));
		r.set("proof", signer.proveClaims(bytes));
		return r;
	}

	private static PairedOperatorKey root(Passkey p, long gen, String prev, long ts) throws ProofException {
		return OperatorEnrollment.verifiedRoot(OperatorEnrollment.signed(enrollRequest(p, CLUSTER, gen, prev, ts), "r"),
				CLUSTER, PORT, ts, gen, prev);
	}

	@Test
	void aVerifiedRootIsTheRowEveryMachineAccepts() throws Exception {
		long now = System.currentTimeMillis();
		var p = new Passkey("laptop");
		var row = root(p, 1, "", now);
		assertEquals(p.keyId, row.keyId());
		assertTrue(row.isRoot());
		assertEquals(OperatorKeys.LEVEL_APPROVE, row.level());
		assertTrue(OperatorKeyChain.isValidRoot(row, CLUSTER));
		assertEquals(p.keyId.substring(0, 16), OperatorEnrollment.fingerprint16(row.keyId()));
	}

	@Test
	void anEnrollmentIsRefusedForAnotherOriginAWeakTouchOrWrongFields() throws Exception {
		long now = System.currentTimeMillis();
		var other = new Passkey("other port");
		other.origin = "http://localhost:9999";
		assertEquals("bad_origin", code(() -> root(other, 1, "", now)));
		var noUv = new Passkey("no uv");
		noUv.flags = 0x01;
		assertEquals("user_not_verified", code(() -> root(noUv, 1, "", now)));
		var p = new Passkey("laptop");
		// The generation and the predecessor that the Hub expects.
		assertEquals("generation_mismatch",
				code(() -> OperatorEnrollment.verifiedRoot(
						OperatorEnrollment.signed(enrollRequest(p, CLUSTER, 2, "", now), "r"), CLUSTER, PORT, now, 1,
						"")));
		assertEquals("generation_mismatch",
				code(() -> OperatorEnrollment.verifiedRoot(
						OperatorEnrollment.signed(enrollRequest(p, CLUSTER, 1, "", now), "r"), CLUSTER, PORT, now, 1,
						"a".repeat(64))));
		// Another cluster, an old timestamp.
		assertEquals("bad_request",
				code(() -> OperatorEnrollment.verifiedRoot(
						OperatorEnrollment.signed(enrollRequest(p, "other", 1, "", now), "r"), CLUSTER, PORT, now, 1,
						"")));
		assertEquals("clock_skew",
				code(() -> OperatorEnrollment.verifiedRoot(
						OperatorEnrollment.signed(enrollRequest(p, CLUSTER, 1, "", now - 400_000), "r"), CLUSTER, PORT,
						now, 1, "")));
		// A key ID that is not the hash of the key.
		ObjectNode req = enrollRequest(p, CLUSTER, 1, "", now);
		ObjectNode c = (ObjectNode) JSON.readTree(Base64.getUrlDecoder().decode(req.get("claims").asString()));
		((ObjectNode) c.get("key")).put("publicKeySpki", new Passkey("x").spki);
		assertEquals("bad_request", code(() -> OperatorEnrollment
				.verifiedRoot(OperatorEnrollment.signed(signed(p, c), "r"), CLUSTER, PORT, now, 1, "")));
		// Duplicate fields in the claims.
		String dup = "{\"v\":1,\"v\":1}";
		ObjectNode dupReq = JSON.createObjectNode();
		dupReq.put("claims", OperatorProofs.b64u(dup.getBytes(StandardCharsets.UTF_8)));
		dupReq.set("proof", JSON.createObjectNode());
		assertThrows(ProofException.class, () -> OperatorEnrollment.signed(dupReq, "r"));
		// B4: operator-auth.js signs with the operator's name ID once there is one.
		String nameId = "d".repeat(64);
		assertEquals(p.keyId,
				OperatorEnrollment
						.verifiedRoot(OperatorEnrollment.signed(enrollRequest(p, CLUSTER, 1, "", now, nameId), "r"),
								CLUSTER, PORT, now, 1, "")
						.keyId());
		assertEquals("bad_request",
				code(() -> OperatorEnrollment.verifiedRoot(
						OperatorEnrollment.signed(enrollRequest(p, CLUSTER, 1, "", now, "not a name"), "r"), CLUSTER,
						PORT, now, 1, "")));
	}

	/** {@code {claims, proof}} of a {@code resetOperator}, as the console sends it. */
	static ObjectNode resetRequest(
		Passkey signer, String cluster, long generation, String nextRootKeyId, String reason, long ts) {
		ObjectNode c = JSON.createObjectNode();
		c.put("v", 1);
		c.put("clusterId", cluster);
		c.put("keyId", signer.keyId);
		c.put("requestId", "req-" + java.util.UUID.randomUUID());
		c.put("ts", ts);
		c.put("nameId", "");
		c.put("action", "resetOperator");
		c.put("channel", "");
		c.put("generation", generation);
		c.put("nextRootKeyId", nextRootKeyId);
		if (reason != null)
			c.put("reason", reason);
		return signed(signer, c);
	}

	@Test
	void aResetNeedsItsReasonAsText() throws Exception {
		long now = System.currentTimeMillis();
		var p = new Passkey("laptop");
		String next = "e".repeat(64);
		OperatorEnrollment.checkReset(OperatorEnrollment.signed(resetRequest(p, CLUSTER, 1, next, "", now), "r"),
				CLUSTER, now, 1, next);
		assertEquals("bad_request",
				code(() -> OperatorEnrollment.checkReset(
						OperatorEnrollment.signed(resetRequest(p, CLUSTER, 1, next, null, now), "r"), CLUSTER, now, 1,
						next)));
		assertEquals("bad_request",
				code(() -> OperatorEnrollment.checkReset(
						OperatorEnrollment.signed(resetRequest(p, CLUSTER, 1, next, "x".repeat(513), now), "r"),
						CLUSTER, now, 1, next)));
	}

	/** B1–B3: what OperatorIdentity says about an event when it is read. */
	private static Map<String, Object> asRead(TigerTeamStore store, Path dir, TigerTeamModel.ChannelEvent e) {
		var snapshot = new OperatorIdentity.Snapshot("1", CLUSTER, OperatorKeyChain.lookup(store.operatorKeys()),
				OperatorTrustAnchor.read(dir),
				id -> new OperatorIdentity.Name(OperatorIdentity.NameState.VALID, "", ""));
		return new OperatorIdentity(() -> snapshot, new OperatorVerificationCache<>()).project(e, true).details();
	}

	private static void assertVerified(Map<String, Object> details) {
		assertEquals("verified", details.get("operatorVerification"), details::toString);
		assertEquals(true, details.get(OperatorAuth.VERIFIED_FIELD));
	}

	@FunctionalInterface
	private interface Call {
		void run() throws Exception;
	}

	private static String code(Call c) {
		var e = assertThrows(ProofException.class, c::run);
		return e.code;
	}

	@Test
	void everyVoterNeedsSupportSixAndEveryOtherOnlineNodeVersionEightButNotThisHub() {
		var voters = List.of(new ClusterVoter("s-self", "self", "u", "t", 5),
				new ClusterVoter("s-new", "new", "u", "t", 6), new ClusterVoter("s-old", "old", "u", "t", 5),
				new ClusterVoter("s-gone", "gone", "u", "t", null, null, 1_798_694_527_000L));
		var nodes = List.of(node("self", "0.7.0", true), node("new", "0.8.0", true), node("old", "0.7.0", true),
				node("spoke", "0.7.9", true), node("dev", "0.8.0-SNAPSHOT", true), node("away", "0.6.0", false));
		var b = OperatorEnrollment.blockers(voters, nodes, "self", "s-self");
		assertEquals(List.of("old", "gone", "spoke"), b.stream().map(OperatorEnrollment.Blocker::nodeId).toList());
		assertEquals(OperatorEnrollment.ONLINE_REMEDIATION, b.get(0).remediation());
		assertEquals(OperatorEnrollment.OFFLINE_REMEDIATION, b.get(1).remediation());
		assertFalse(b.get(1).online());
		assertNull(b.get(1).reconcile());
		assertEquals("2026-12-31T05:22:07Z", b.get(1).lastContactAt());
		assertEquals("0.7.9", b.get(2).serverVersion());
		assertTrue(OperatorEnrollment.blockers(List.of(), List.of(), "self", "s-self").isEmpty());
		// B5: the row of this store names an older process on it, which is still checked by its node.
		var sibling = OperatorEnrollment.blockers(List.of(new ClusterVoter("s-self", "sib", "u", "t", 5)),
				List.of(node("self", "0.8.0", true), node("sib", "0.7.0", true)), "self", "s-self");
		assertEquals(List.of("sib"), sibling.stream().map(OperatorEnrollment.Blocker::nodeId).toList());
		assertTrue(OperatorEnrollment.compareVersions("0.10.0", "0.8.0") > 0);
		assertTrue(OperatorEnrollment.compareVersions("", "0.8.0") < 0);
		assertTrue(OperatorEnrollment.compareVersions("unknown", "0.8.0") < 0);
		assertEquals(0, OperatorEnrollment.compareVersions("0.8", "0.8.0"));
	}

	private static NodeLeaseInfo node(String id, String version, boolean online) {
		return new NodeLeaseInfo(id, ClusterMode.SPOKE, "u", "Linux", "x86_64", 0, "t", "t", online, version, 2);
	}

	@Test
	void enrollmentAndResetComeOnlyFromThePageOnLocalhost() {
		String ok = null;
		assertEquals(ok, OperatorRoutes.localhostMutationRefusal("127.0.0.1", "localhost:8089", "http://localhost:8089",
				"same-origin", "application/json", null, null, PORT));
		assertNotNull(OperatorRoutes.localhostMutationRefusal("127.0.0.1", "127.0.0.1:8089", "http://localhost:8089",
				"same-origin", "application/json", null, null, PORT));
		assertNotNull(OperatorRoutes.localhostMutationRefusal("127.0.0.1", "localhost:8089", "http://localhost:9000",
				"same-origin", "application/json", null, null, PORT));
		assertNotNull(OperatorRoutes.localhostMutationRefusal("127.0.0.1", "localhost:8089", "http://localhost:8089",
				null, "application/json", null, null, PORT));
		assertNotNull(OperatorRoutes.localhostMutationRefusal("127.0.0.1", "localhost:8089", "http://localhost:8089",
				"same-site", "application/json", null, null, PORT));
		assertNotNull(OperatorRoutes.localhostMutationRefusal("127.0.0.1", "localhost:8089", "http://localhost:8089",
				"same-origin", "text/plain", null, null, PORT));
		assertNotNull(OperatorRoutes.localhostMutationRefusal("127.0.0.1", "localhost:8089", "http://localhost:8089",
				"same-origin", "application/json", "10.0.0.1", null, PORT));
		assertNotNull(OperatorRoutes.localhostMutationRefusal("192.168.1.6", "localhost:8089", "http://localhost:8089",
				"same-origin", "application/json", null, null, PORT));
		assertNotNull(OperatorRoutes.localhostMutationRefusal("127.0.0.1", "localhost:8089", "http://localhost:8089",
				"same-origin", "application/json", null, null, 0));
		assertEquals(403, OperatorRoutes.proofStatus("fresh_touch_required"));
		assertEquals(409, OperatorRoutes.proofStatus("generation_mismatch"));
		assertEquals(401, OperatorRoutes.proofStatus("bad_signature"));
	}

	@Test
	void theConsoleRedirectsToLocalhostOnlyWhenItOwnsBothAddresses() {
		assertEquals("http://localhost:8089/", OperatorWebConsole.localhostRedirect("127.0.0.1:8089", null, PORT));
		assertEquals("http://localhost:8089/?channel=team",
				OperatorWebConsole.localhostRedirect("127.0.0.1:8089", "channel=team", PORT));
		assertEquals("http://localhost:8089/", OperatorWebConsole.localhostRedirect("[::1]:8089", "", PORT));
		assertNull(OperatorWebConsole.localhostRedirect("localhost:8089", null, PORT));
		assertNull(OperatorWebConsole.localhostRedirect("127.0.0.1:8089", null, 0));
		assertNull(OperatorWebConsole.localhostRedirect(null, null, PORT));
		assertTrue(OperatorLoopback.allowed(OperatorLoopback.State.OWNED));
		assertTrue(OperatorLoopback.allowed(OperatorLoopback.State.NO_IPV6));
		for (var s : List.of(OperatorLoopback.State.PENDING, OperatorLoopback.State.OCCUPIED,
				OperatorLoopback.State.NOT_LOOPBACK))
			assertFalse(OperatorLoopback.allowed(s), s.name());
	}

	@Test
	void theScriptPolicyNamesTheInlineScriptByItsHashOnly() throws Exception {
		String html = "<p>x</p><script>alert(1)</script><script src=\"/a.js\"></script>";
		String expected = Base64.getEncoder().encodeToString(
				java.security.MessageDigest.getInstance("SHA-256").digest("alert(1)".getBytes(StandardCharsets.UTF_8)));
		assertEquals(" 'sha256-" + expected + "'", OperatorWebConsole.inlineScriptHashes(html));
		String csp = OperatorWebConsole.CONSOLE_CSP;
		String scriptSrc = csp.substring(csp.indexOf("script-src"), csp.indexOf(';', csp.indexOf("script-src")));
		assertFalse(scriptSrc.contains("unsafe-inline"), csp);
		assertTrue(scriptSrc.startsWith("script-src 'self' 'sha256-"), csp);
		assertEquals(2, scriptSrc.split(" ").length - 1, "one inline script in the console: " + scriptSrc);
	}

	/**
	 * T-103: a browser hashes a script with LF, whatever the file has. A Windows checkout has CRLF.
	 */
	@Test
	void theScriptPolicyIsTheSameForEveryLineEnding() throws Exception {
		String first = "\nlet a = `1\n\n2`;\n", second = "\nlet b;\n";
		String page = "<p>\nx</p>\n<script>" + first
				+ "</script>\n<script\n src=\"/a.js\">\n</script>\n<script type=\"module\">" + second + "</script>\n";
		String expected = scriptSource(first) + scriptSource(second);
		assertEquals(expected, OperatorWebConsole.inlineScriptHashes(page));
		assertEquals(expected, OperatorWebConsole.inlineScriptHashes(page.replace("\n", "\r\n")));
		assertEquals(expected, OperatorWebConsole.inlineScriptHashes(page.replace('\n', '\r')));
		assertEquals(expected, OperatorWebConsole.inlineScriptHashes(page.replace("\n\n", "\r\n\r")));

		// The real page, as this build has it.
		String console = OperatorWebConsole.consoleIndexHtml().replace("\r\n", "\n");
		int start = console.indexOf("<script>") + "<script>".length();
		String inBrowser = scriptSource(console.substring(start, console.indexOf("</script>", start)));
		assertTrue(OperatorWebConsole.CONSOLE_CSP.contains("script-src 'self'" + inBrowser + ";"),
				OperatorWebConsole.CONSOLE_CSP);
		assertEquals(inBrowser, OperatorWebConsole.inlineScriptHashes(console.replace("\n", "\r\n")));
	}

	private static String scriptSource(String script) throws Exception {
		return " 'sha256-" + Base64.getEncoder().encodeToString(
				java.security.MessageDigest.getInstance("SHA-256").digest(script.getBytes(StandardCharsets.UTF_8)))
				+ "'";
	}

	@Test
	void onlyTheExactPolkitCommandLineIsAccepted() {
		assertEquals(0, TigerTeamMain
				.verifyEnrollExitCode(new String[] {"--internal-verify-enroll", "--key=0123456789abcdef"}));
		assertEquals(2, TigerTeamMain.verifyEnrollExitCode(new String[] {"--internal-verify-enroll"}));
		assertEquals(2, TigerTeamMain
				.verifyEnrollExitCode(new String[] {"--internal-verify-enroll", "--key=0123456789ABCDEF"}));
		assertEquals(2, TigerTeamMain.verifyEnrollExitCode(
				new String[] {"--internal-verify-enroll", "--key=0123456789abcdef", "--data-dir=/x"}));
		assertEquals(2, TigerTeamMain
				.verifyEnrollExitCode(new String[] {"--key=0123456789abcdef", "--internal-verify-enroll"}));
	}

	@Test
	void theRoutesAskTheOperatingSystemUnlessATestSaysOtherwise() throws Exception {
		var routes = new OperatorRoutes();
		var field = OperatorRoutes.class.getDeclaredField("osGate");
		field.setAccessible(true);
		assertNull(field.get(routes), "null means the operating system's own prompt");
		routes.useOsGate(OperatorOsGate.REFUSE);
		assertEquals(OperatorOsGate.REFUSE, field.get(routes));
		routes.useOsGate(null);
		assertNull(field.get(routes));
	}

	private static void setClusterId(Path dir) throws Exception {
		try (var c = DriverManager.getConnection("jdbc:sqlite:" + dir.resolve("tigerteam.db"));
				var ps = c.prepareStatement("UPDATE cluster_meta SET cluster_id=? WHERE id=1")) {
			ps.setString(1, CLUSTER);
			ps.executeUpdate();
		}
	}

	private static int minReader(Path dir) throws Exception {
		try (var c = DriverManager.getConnection("jdbc:sqlite:" + dir.resolve("tigerteam.db"));
				var st = c.createStatement();
				var rs = st.executeQuery("SELECT min_reader_schema_version FROM cluster_meta WHERE id=1")) {
			return rs.next() ? rs.getInt(1) : -1;
		}
	}

	@Test
	void anEnrollmentCommitsTheRootTellsEveryChannelAndTrustsIt(
		@TempDir
		Path dir) throws Exception {
		try (var store = open(dir)) {
			setClusterId(dir);
			store.createChannel("team", "", "operator", "plan");
			store.createChannel("ops", "", "operator", "plan");
			long now = System.currentTimeMillis();
			var p = new Passkey("laptop");
			var row = root(p, 1, "", now);
			var out = store.enrollOperatorRoot(row,
					OperatorEnrollment.operatorProof(row.grantClaims(), JSON.readTree(row.grantProof())), conn -> {
					});
			assertEquals(p.keyId, out.state().current().rootKeyId());
			assertEquals(OperatorTrustAnchor.LOCAL_ENROLL, out.state().current().source());
			assertNull(out.state().pending());
			assertTrue(store.operatorLocked());
			assertEquals(3, minReader(dir));
			for (String ch : List.of("team", "ops")) {
				var events = store.pollEvents(ch, 0, 100, null, null);
				var enrolled = events.stream()
						.filter(e -> OperatorEnrollment.ENROLLED.equals(e.details().get("eventType"))).toList();
				assertEquals(1, enrolled.size(), ch);
				assertEquals("OPERATOR", enrolled.get(0).details().get("kind"));
				assertEquals(TigerTeamModel.OPERATOR_ACTOR, enrolled.get(0).actorId());
				assertVerified(asRead(store, dir, enrolled.get(0)));
			}
			// Enrolled: a second root is refused and nothing changes.
			var second = root(new Passkey("second"), 1, "", now);
			var refused = assertThrows(OperatorRefusal.class, () -> store.enrollOperatorRoot(second, Map.of(), conn -> {
			}));
			assertEquals("already_enrolled", refused.code);
			assertEquals(1, store.operatorKeys().size());
		}
	}

	/**
	 * #5769: an event stream checks an event as soon as it is told. So the new root must be trusted
	 * by then, or the page shows its own enrollment as not verified, and a phone of the replaced
	 * root keeps its stream until the next check. T-103: the trust file is free again by then.
	 */
	@Test
	void whoHearsOfAnEnrollmentOrAResetAlreadyFindsTheNewRootTrusted(
		@TempDir
		Path dir) throws Exception {
		try (var store = open(dir)) {
			setClusterId(dir);
			store.createChannel("team", "", "operator", "plan");
			var heard = new ArrayList<List<Object>>();
			store.addMutationListener(m -> {
				var e = m.event();
				if (e != null && "OPERATOR".equals(e.details().get("kind"))) {
					var trust = OperatorTrustAnchor.read(dir);
					heard.add(List.of(e.details().get("eventType"),
							trust.current() == null ? "no root" : trust.current().rootKeyId(),
							trust.pending() == null ? "none pending" : trust.pending().rootKeyId(),
							asRead(store, dir, e).get("operatorVerification"), trustFileLock(dir)));
				}
			});
			long now = System.currentTimeMillis();
			Passkey first = new Passkey("first"), next = new Passkey("next");
			var root = root(first, 1, "", now);
			store.enrollOperatorRoot(root,
					OperatorEnrollment.operatorProof(root.grantClaims(), JSON.readTree(root.grantProof())), conn -> {
					});
			assertEquals(List.of(List.of(OperatorEnrollment.ENROLLED, first.keyId, "none pending", "verified", "free")),
					heard);
			heard.clear();
			var reset = OperatorTestKeys.reset(root, first, next.keyId, now + 2);
			store.resetOperatorRoot(root.keyId(), reset.revokedMs(), reset.revokedByKeyId(), reset.revocationClaims(),
					reset.revocationProof(), root(next, 2, first.keyId, now + 1),
					OperatorEnrollment.operatorProof(reset.revocationClaims(), JSON.readTree(reset.revocationProof())),
					conn -> {
					});
			assertEquals(List.of(List.of(OperatorEnrollment.RESET, next.keyId, "none pending", "verified", "free")),
					heard);
		}
	}

	/** Whether another thread gets the lock of the trust file now. */
	private static String trustFileLock(Path dir) {
		return CompletableFuture.supplyAsync(() -> {
			try (var held = OperatorTrustAnchor.lock(dir)) {
				return "free";
			}
		}).completeOnTimeout("held", 10, TimeUnit.SECONDS).join();
	}

	@Test
	void nobodyHearsOfAnEnrollmentThatCouldNotBeSaved(
		@TempDir
		Path dir) throws Exception {
		try (var store = open(dir)) {
			setClusterId(dir);
			store.createChannel("team", "", "operator", "plan");
			var heard = new ArrayList<Object>();
			store.addMutationListener(m -> heard.add(m));
			var row = root(new Passkey("laptop"), 1, "", System.currentTimeMillis());
			// The last write before the commit fails. By then the events are written, but not saved.
			assertThrows(IllegalStateException.class, () -> store.enrollOperatorRoot(row, Map.of(), conn -> {
				try (var st = conn.createStatement()) {
					st.executeUpdate("CREATE TEMP TRIGGER full BEFORE UPDATE OF state_version ON cluster_meta "
							+ "BEGIN SELECT RAISE(ABORT, 'no space left'); END");
				}
			}));
			assertEquals(List.of(), heard);
			assertTrue(store.operatorKeys().isEmpty());
			assertEquals(OperatorTrustAnchor.State.EMPTY, OperatorTrustAnchor.read(dir));
		}
	}

	/** The rows are stored by then, so a broken trust file must not keep the event back. */
	@Test
	void everyChannelHearsOfAStoredRootAlsoIfTheTrustFileCannotBeRead(
		@TempDir
		Path dir) throws Exception {
		TigerTeamStore.OperatorRecheck damage = conn -> {
			try {
				Files.writeString(dir.resolve(OperatorTrustAnchor.FILE_NAME), "damaged");
			} catch (IOException e) {
				throw new SQLException(e);
			}
		};
		try (var store = open(dir)) {
			setClusterId(dir);
			store.createChannel("team", "", "operator", "plan");
			var heard = new ArrayList<Object>();
			store.addMutationListener(m -> {
				if (m.event() != null)
					heard.add(m.event().details().get("eventType"));
			});
			long now = System.currentTimeMillis();
			Passkey first = new Passkey("first"), next = new Passkey("next");
			var root = root(first, 1, "", now);
			assertThrows(IllegalStateException.class, () -> store.enrollOperatorRoot(root, Map.of(), damage));
			assertEquals(1, store.operatorKeys().size());
			assertEquals(List.of(OperatorEnrollment.ENROLLED), heard);

			Files.delete(dir.resolve(OperatorTrustAnchor.FILE_NAME));
			assertEquals(first.keyId, store.reconcileOperatorTrust().state().current().rootKeyId());
			heard.clear();
			var reset = OperatorTestKeys.reset(root, first, next.keyId, now + 2);
			var successor = root(next, 2, first.keyId, now + 1);
			assertThrows(IllegalStateException.class,
					() -> store.resetOperatorRoot(root.keyId(), reset.revokedMs(), reset.revokedByKeyId(),
							reset.revocationClaims(), reset.revocationProof(), successor, Map.of(), damage));
			assertEquals(2, store.operatorKeys().size());
			assertEquals(List.of(OperatorEnrollment.RESET), heard);
		}
	}

	@Test
	void aRefusedTransactionLeavesNoPendingRootBehind(
		@TempDir
		Path dir) throws Exception {
		try (var store = open(dir)) {
			setClusterId(dir);
			var row = root(new Passkey("laptop"), 1, "", System.currentTimeMillis());
			var refused = assertThrows(OperatorRefusal.class, () -> store.enrollOperatorRoot(row, Map.of(), conn -> {
				throw new OperatorRefusal(409, "hub_changed", "changed");
			}));
			assertEquals("hub_changed", refused.code);
			// S-2: the pending entry is gone again, and no row was stored.
			var trust = OperatorTrustAnchor.read(dir);
			assertNull(trust.pending());
			assertNull(trust.current());
			assertTrue(store.operatorKeys().isEmpty());
			assertFalse(store.operatorLocked());
			// Nothing is left that would stop the next enrollment.
			var later = root(new Passkey("later"), 1, "", System.currentTimeMillis());
			store.enrollOperatorRoot(later, Map.of(), conn -> {
			});
			assertTrue(store.operatorLocked());
		}
	}

	@Test
	void aSignedResetReplacesTheRootInOneStepOrChangesNothing(
		@TempDir
		Path dir) throws Exception {
		try (var store = open(dir)) {
			setClusterId(dir);
			store.createChannel("team", "", "operator", "plan");
			long now = System.currentTimeMillis();
			var oldKey = new Passkey("old");
			var oldRoot = root(oldKey, 1, "", now);
			store.enrollOperatorRoot(oldRoot, Map.of(), conn -> {
			});
			var newKey = new Passkey("new");
			var newRoot = root(newKey, 2, oldKey.keyId, now + 1);
			var reset = OperatorTestKeys.reset(oldRoot, oldKey, newKey.keyId, now + 2);

			// A successor that names another predecessor: refused, nothing changed (V-1).
			var stranger = root(new Passkey("stranger"), 2, "b".repeat(64), now + 1);
			var mismatch = assertThrows(OperatorRefusal.class,
					() -> store.resetOperatorRoot(oldRoot.keyId(), reset.revokedMs(), reset.revokedByKeyId(),
							reset.revocationClaims(), reset.revocationProof(), stranger, Map.of(), conn -> {
							}));
			assertEquals("reset_mismatch", mismatch.code);
			assertEquals(1, store.operatorKeys().size());
			assertNull(store.operatorKeys().get(0).revokedMs());

			var out = store.resetOperatorRoot(oldRoot.keyId(), reset.revokedMs(), reset.revokedByKeyId(),
					reset.revocationClaims(), reset.revocationProof(), newRoot,
					OperatorEnrollment.operatorProof(reset.revocationClaims(), JSON.readTree(reset.revocationProof())),
					conn -> {
					});
			assertEquals(newKey.keyId, out.state().current().rootKeyId());
			assertEquals(2, out.state().current().rootGeneration());
			var rows = OperatorKeyChain.lookup(store.operatorKeys());
			assertEquals(reset.revokedMs(), rows.find(oldKey.keyId).revokedMs());
			assertNull(rows.find(newKey.keyId).revokedMs());
			var resetEvents = store.pollEvents("team", 0, 100, null, null).stream()
					.filter(e -> OperatorEnrollment.RESET.equals(e.details().get("eventType"))).toList();
			assertEquals(1, resetEvents.size());
			assertVerified(asRead(store, dir, resetEvents.get(0)));
			// The old root is gone: the same reset again is refused.
			var again = assertThrows(OperatorRefusal.class,
					() -> store.resetOperatorRoot(oldRoot.keyId(), reset.revokedMs(), reset.revokedByKeyId(),
							reset.revocationClaims(), reset.revocationProof(), newRoot, Map.of(), conn -> {
							}));
			assertEquals("root_changed", again.code);
		}
	}
}
