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
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static se.hirt.mcp.tigerteam.ReplicaSyncTest.open;

import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.PrintStream;
import java.net.URI;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.sql.DriverManager;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicInteger;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import se.hirt.mcp.tigerteam.OperatorKeys.PairedOperatorKey;
import se.hirt.mcp.tigerteam.OperatorTestKeys.Passkey;
import se.hirt.mcp.tigerteam.OperatorTrustAnchor.State;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.ObjectMapper;
import tools.jackson.databind.node.ObjectNode;

/** TT-12c §2.3.3: {@code --reset-operator} and {@code --trust-operator-root}. */
class OperatorRecoveryCliTest {
	private static final String CLUSTER = OperatorTestKeys.CLUSTER;
	private static final ObjectMapper JSON = new ObjectMapper();
	private static final URI BASE = URI.create("http://127.0.0.1:8089");

	/** What the command saw and printed. */
	private static final class Run {
		final ByteArrayOutputStream out = new ByteArrayOutputStream(), err = new ByteArrayOutputStream();
		final AtomicInteger asked = new AtomicInteger(), statusReads = new AtomicInteger();
		final List<JsonNode> answers = new ArrayList<>();
		boolean allow = true;
		long now;
		Runnable onRead = () -> {
		};
		OperatorRecoveryCli.TrustWriter writer = OperatorTrustAnchor::write;

		Run(long now) {
			this.now = now;
		}

		OperatorRecoveryCli.Env env(Path dir) {
			OperatorOsGate gate = (purpose, fingerprint) -> {
				asked.incrementAndGet();
				return allow ? new OperatorOsGate.Result(true, 200, "", "")
						: new OperatorOsGate.Result(false, 412, "os_prompt_denied", "The operating system said no.");
			};
			OperatorRecoveryCli.StatusReader status = base -> {
				int i = statusReads.getAndIncrement();
				onRead.run();
				if (answers.isEmpty())
					throw new IOException("Connection refused");
				return answers.get(Math.min(i, answers.size() - 1));
			};
			return new OperatorRecoveryCli.Env(dir, gate, status, () -> now,
					new PrintStream(out, true, StandardCharsets.UTF_8),
					new PrintStream(err, true, StandardCharsets.UTF_8), writer);
		}

		String err() {
			return err.toString(StandardCharsets.UTF_8);
		}
	}

	private static ObjectNode status(boolean hub, String storage) {
		ObjectNode s = JSON.createObjectNode();
		s.put("hub", hub);
		s.put("storageInstanceId", storage);
		s.put("activeHubNodeId", hub ? "self" : "macbook-1234");
		if (!hub)
			s.put("activeHubUrl", "https://192.168.1.15:18089");
		return s;
	}

	/** A Hub with root (generation 1) and a paired child, both active, and two channels. */
	private static Passkey[] enrolled(TigerTeamStore store, Path dir, long t) throws Exception {
		setClusterId(dir);
		store.createChannel("team", "", "operator", "plan");
		store.createChannel("ops", "", "operator", "plan");
		var root = new Passkey("laptop");
		var row = OperatorTestKeys.root(root, 1, "", t);
		store.enrollOperatorRoot(row,
				OperatorEnrollment.operatorProof(row.grantClaims(), JSON.readTree(row.grantProof())), conn -> {
				});
		var phone = new Passkey("phone");
		insert(dir, OperatorTestKeys.child(phone, OperatorKeys.LEVEL_APPROVE, root, 1, t + 1000));
		return new Passkey[] {root, phone};
	}

	@Test
	void aResetOnTheHubRevokesEveryKeyEndsTheRootAndIsAnnouncedOnce(
		@TempDir
		Path dir) throws Exception {
		long t = System.currentTimeMillis();
		try (var store = open(dir)) {
			var keys = enrolled(store, dir, t - 60_000);
			assertTrue(store.operatorLocked());
			var run = new Run(t);
			run.answers.add(status(true, store.storageInstanceId()));
			// The last read is the Hub's own status, which announces the reset.
			run.onRead = () -> {
				if (run.statusReads.get() == 3)
					store.announceOsRecoveries();
			};

			assertEquals(OperatorRecoveryCli.OK,
					OperatorRecoveryCli.run(new String[] {OperatorRecoveryCli.RESET}, run.env(dir)), run::err);
			assertEquals(1, run.asked.get());
			assertEquals(3, run.statusReads.get());

			// One transaction: every key ends at the same time as the root in the trust file.
			var rows = store.operatorKeys();
			assertEquals(2, rows.size());
			for (var k : rows) {
				assertEquals(t, k.revokedMs());
				assertEquals(OperatorKeys.OS_RECOVERY, k.revokedByKeyId());
			}
			State trust = OperatorTrustAnchor.read(dir);
			assertNull(trust.current());
			assertNull(trust.pending());
			var ended = trust.previous().get(trust.previous().size() - 1);
			assertEquals(new OperatorTrustAnchor.Ended(keys[0].keyId, 1, t, OperatorTrustAnchor.OS_RECOVERY), ended);
			assertEquals(CLUSTER, trust.clusterId());
			assertFalse(store.operatorLocked());
			// These revocations count on this machine (G-c1a-1), and the next root starts afresh.
			var chain = new OperatorKeyChain(OperatorKeyChain.lookup(rows), CLUSTER, trust);
			for (var k : rows)
				assertTrue(chain.revocationCounts(k), k.deviceName());
			assertEquals(new OperatorEnrollment.Next(2, ""), OperatorEnrollment.nextAfterRecovery(rows));

			for (String channel : List.of("team", "ops")) {
				var resets = resets(store, channel);
				assertEquals(1, resets.size(), channel);
				var operator = (Map<?, ?>) resets.get(0).details().get("operator");
				assertEquals(keys[0].keyId, operator.get("endedRootKeyId"));
				assertEquals(t, ((Number) operator.get("endedMs")).longValue());
				assertEquals("os-recovery", operator.get("reason"));
				assertFalse(resets.get(0).details().containsKey(OperatorEventMatcher.PROOF));
				// Nobody signed it, and readers see that.
				assertEquals(OperatorEventMatcher.UNSIGNED,
						asRead(store, dir, resets.get(0)).get("operatorVerification"));
			}
			// A restart, a failover or the console's next status read never tells the channels twice.
			store.announceOsRecoveries();
			store.announceOsRecoveries();
			assertEquals(1, resets(store, "team").size());
			assertEquals(1, resets(store, "ops").size());

			// Nothing left to reset: the command says so and does not ask the operating system.
			var again = new Run(t + 5000);
			again.answers.add(status(true, store.storageInstanceId()));
			assertEquals(OperatorRecoveryCli.OK,
					OperatorRecoveryCli.run(new String[] {OperatorRecoveryCli.RESET}, again.env(dir)));
			assertEquals(0, again.asked.get());
		}
	}

	/**
	 * T-106: the keys are revoked, then the trust file cannot be written. The command says so, and
	 * a later run finishes the reset at the time of the revocation, so the Hub still tells every
	 * channel once.
	 */
	@Test
	void aResetInterruptedAfterTheRevocationsIsFinishedLaterAtItsOwnTime(
		@TempDir
		Path dir) throws Exception {
		long t = System.currentTimeMillis();
		try (var store = open(dir)) {
			var keys = enrolled(store, dir, t - 60_000);
			String trustBefore = Files.readString(dir.resolve(OperatorTrustAnchor.FILE_NAME));
			var broken = new Run(t);
			broken.answers.add(status(true, store.storageInstanceId()));
			broken.writer = (d, state) -> {
				throw new IllegalStateException("Cannot write the trust file: disk full");
			};
			assertEquals(OperatorRecoveryCli.INCOMPLETE,
					OperatorRecoveryCli.run(new String[] {OperatorRecoveryCli.RESET}, broken.env(dir)), broken::err);
			assertFalse(broken.err().contains("Nothing was changed"), broken::err);
			assertTrue(broken.err().contains("keys are revoked"), broken::err);
			assertTrue(broken.err().contains(OperatorRecoveryCli.RESET + " again"), broken::err);
			for (var k : store.operatorKeys())
				assertEquals(t, k.revokedMs());
			assertEquals(trustBefore, Files.readString(dir.resolve(OperatorTrustAnchor.FILE_NAME)));
			// Nothing can be announced yet: the trust file does not say that the root ended.
			store.announceOsRecoveries();
			assertTrue(resets(store, "team").isEmpty());

			var retry = new Run(t + 5000);
			retry.answers.add(status(true, store.storageInstanceId()));
			retry.onRead = () -> {
				if (retry.statusReads.get() == 3)
					store.announceOsRecoveries();
			};
			assertEquals(OperatorRecoveryCli.OK,
					OperatorRecoveryCli.run(new String[] {OperatorRecoveryCli.RESET}, retry.env(dir)), retry::err);
			State trust = OperatorTrustAnchor.read(dir);
			assertNull(trust.current());
			assertEquals(new OperatorTrustAnchor.Ended(keys[0].keyId, 1, t, OperatorTrustAnchor.OS_RECOVERY),
					trust.previous().get(trust.previous().size() - 1));
			for (var k : store.operatorKeys())
				assertEquals(t, k.revokedMs(), k.deviceName());
			store.announceOsRecoveries();
			store.announceOsRecoveries();
			for (String channel : List.of("team", "ops")) {
				var resets = resets(store, channel);
				assertEquals(1, resets.size(), channel);
				var operator = (Map<?, ?>) resets.get(0).details().get("operator");
				assertEquals(t, ((Number) operator.get("endedMs")).longValue(), channel);
				assertEquals(OperatorEventMatcher.UNSIGNED,
						asRead(store, dir, resets.get(0)).get("operatorVerification"));
			}
		}
	}

	@Test
	void aResetIsRefusedOffTheHubForAnotherStoreWithoutAServerOrWhenTheSystemSaysNo(
		@TempDir
		Path dir) throws Exception {
		long t = System.currentTimeMillis();
		try (var store = open(dir)) {
			enrolled(store, dir, t - 60_000);
			String self = store.storageInstanceId();
			String before = Files.readString(dir.resolve(OperatorTrustAnchor.FILE_NAME));

			// N-5: a Spoke names the Hub and asks nothing.
			var spoke = new Run(t);
			spoke.answers.add(status(false, self));
			assertEquals(OperatorRecoveryCli.REFUSED,
					OperatorRecoveryCli.run(new String[] {OperatorRecoveryCli.RESET}, spoke.env(dir)));
			assertTrue(spoke.err().contains("macbook-1234"), spoke::err);
			assertTrue(spoke.err().contains("https://192.168.1.15:18089"), spoke::err);
			assertEquals(0, spoke.asked.get());

			// A server of another data directory answers on the port.
			var other = new Run(t);
			other.answers.add(status(true, "another-store"));
			assertEquals(OperatorRecoveryCli.REFUSED,
					OperatorRecoveryCli.run(new String[] {OperatorRecoveryCli.RESET}, other.env(dir)));
			assertTrue(other.err().contains("another data directory"), other::err);
			assertEquals(0, other.asked.get());

			// No server: start the Hub first.
			var none = new Run(t);
			assertEquals(OperatorRecoveryCli.REFUSED,
					OperatorRecoveryCli.run(new String[] {OperatorRecoveryCli.RESET}, none.env(dir)));
			assertTrue(none.err().contains("Start the Hub"), none::err);

			// The operating system says no.
			var denied = new Run(t);
			denied.allow = false;
			denied.answers.add(status(true, self));
			assertEquals(OperatorRecoveryCli.REFUSED,
					OperatorRecoveryCli.run(new String[] {OperatorRecoveryCli.RESET}, denied.env(dir)));
			assertEquals(1, denied.asked.get());

			// This machine stopped being the Hub while the prompt was open.
			var lost = new Run(t);
			lost.answers.add(status(true, self));
			lost.answers.add(status(false, self));
			assertEquals(OperatorRecoveryCli.REFUSED,
					OperatorRecoveryCli.run(new String[] {OperatorRecoveryCli.RESET}, lost.env(dir)));
			assertEquals(1, lost.asked.get());

			// None of these changed anything.
			assertEquals(before, Files.readString(dir.resolve(OperatorTrustAnchor.FILE_NAME)));
			assertTrue(store.operatorKeys().stream().allMatch(PairedOperatorKey::active));
			assertTrue(store.operatorLocked());
			store.announceOsRecoveries();
			assertTrue(resets(store, "team").isEmpty());
		}
	}

	@Test
	void aMachineTrustsTheNewRootAndThenTheHubsRecoveryOfTheOldOne(
		@TempDir
		Path dir) throws Exception {
		long t = System.currentTimeMillis();
		try (var store = open(dir)) {
			setClusterId(dir);
			store.createChannel("team", "", "operator", "plan");
			var old = new Passkey("laptop");
			var oldRow = OperatorTestKeys.root(old, 1, "", t - 600_000);
			insert(dir, oldRow);
			store.reconcileOperatorTrust();
			assertEquals(old.keyId, OperatorTrustAnchor.read(dir).current().rootKeyId());
			// The Hub was reset a minute ago and enrolled a new root; this Spoke has both rows.
			var next = new Passkey("new laptop");
			insert(dir, OperatorTestKeys.root(next, 2, "", t - 30_000));
			revoke(dir, old.keyId, t - 60_000);
			var rows = store.operatorKeys();
			var oldNow = rows.stream().filter(k -> k.keyId().equals(old.keyId)).findFirst().orElseThrow();
			// Before: an unsigned recovery of the Hub does not count here (N-1).
			assertFalse(new OperatorKeyChain(OperatorKeyChain.lookup(rows), CLUSTER, OperatorTrustAnchor.read(dir))
					.revocationCounts(oldNow));

			var run = new Run(t);
			assertEquals(OperatorRecoveryCli.OK,
					OperatorRecoveryCli.run(new String[] {OperatorRecoveryCli.TRUST + "=" + next.keyId}, run.env(dir)),
					run::err);
			assertEquals(1, run.asked.get());
			assertEquals(0, run.statusReads.get());
			State trust = OperatorTrustAnchor.read(dir);
			assertEquals(next.keyId, trust.current().rootKeyId());
			assertEquals(2, trust.current().rootGeneration());
			assertEquals(OperatorTrustAnchor.OS_RECOVERY, trust.current().source());
			assertEquals(new OperatorTrustAnchor.Ended(old.keyId, 1, t, OperatorTrustAnchor.OS_RECOVERY),
					trust.previous().get(trust.previous().size() - 1));
			assertEquals(3, minReader(dir));
			assertTrue(new OperatorKeyChain(OperatorKeyChain.lookup(rows), CLUSTER, trust).revocationCounts(oldNow));
			// A reconciliation keeps the trusted root.
			store.reconcileOperatorTrust();
			assertEquals(next.keyId, OperatorTrustAnchor.read(dir).current().rootKeyId());
			// This machine revoked nothing itself, so it never announces a reset, even as Hub later.
			store.announceOsRecoveries();
			assertTrue(resets(store, "team").isEmpty());

			// The same root again changes nothing.
			String file = Files.readString(dir.resolve(OperatorTrustAnchor.FILE_NAME));
			assertEquals(OperatorRecoveryCli.OK, OperatorRecoveryCli
					.run(new String[] {OperatorRecoveryCli.TRUST + "=" + next.keyId}, new Run(t + 1000).env(dir)));
			assertEquals(file, Files.readString(dir.resolve(OperatorTrustAnchor.FILE_NAME)));
		}
	}

	@Test
	void theOldRootEndsNoEarlierThanAKnownRecoveryAndAClockFarBehindIsRefused(
		@TempDir
		Path dir) throws Exception {
		long t = System.currentTimeMillis();
		try (var store = open(dir)) {
			setClusterId(dir);
			var old = new Passkey("laptop");
			insert(dir, OperatorTestKeys.root(old, 1, "", t - 600_000));
			store.reconcileOperatorTrust();
			String next = "b".repeat(64);
			// The Hub's clock is two minutes ahead: the end follows the recovery, so it counts here.
			revoke(dir, old.keyId, t + 120_000);
			var run = new Run(t);
			assertEquals(OperatorRecoveryCli.OK,
					OperatorRecoveryCli.run(new String[] {OperatorRecoveryCli.TRUST + "=" + next}, run.env(dir)),
					run::err);
			State trust = OperatorTrustAnchor.read(dir);
			assertEquals(t + 120_000, trust.previous().get(trust.previous().size() - 1).endedMs());
			// By ID alone (V-2): the generation is not known before the row arrives.
			assertEquals(0, trust.current().rootGeneration());
			assertTrue(new OperatorKeyChain(OperatorKeyChain.lookup(store.operatorKeys()), CLUSTER, trust)
					.revocationCounts(store.operatorKeys().get(0)));
		}
		Path other = dir.resolve("other");
		try (var store = open(other)) {
			setClusterId(other);
			var old = new Passkey("laptop");
			insert(other, OperatorTestKeys.root(old, 1, "", t - 600_000));
			store.reconcileOperatorTrust();
			revoke(other, old.keyId, t + OperatorRecoveryCli.MAX_AHEAD_MS + 60_000);
			String before = Files.readString(other.resolve(OperatorTrustAnchor.FILE_NAME));
			var run = new Run(t);
			assertEquals(OperatorRecoveryCli.REFUSED, OperatorRecoveryCli
					.run(new String[] {OperatorRecoveryCli.TRUST + "=" + "c".repeat(64)}, run.env(other)));
			assertTrue(run.err().contains("clocks"), run::err);
			assertEquals(before, Files.readString(other.resolve(OperatorTrustAnchor.FILE_NAME)));
		}
	}

	@Test
	void theSystemDecidesAndOnlyAKeyIdIsTaken(
		@TempDir
		Path dir) throws Exception {
		long t = System.currentTimeMillis();
		try (var store = open(dir)) {
			setClusterId(dir);
			var denied = new Run(t);
			denied.allow = false;
			assertEquals(OperatorRecoveryCli.REFUSED, OperatorRecoveryCli
					.run(new String[] {OperatorRecoveryCli.TRUST + "=" + "d".repeat(64)}, denied.env(dir)));
			assertFalse(Files.exists(dir.resolve(OperatorTrustAnchor.FILE_NAME)));
			assertTrue(minReader(dir) < 3);

			for (String bad : List.of("", "D".repeat(64), "d".repeat(63), "not a key"))
				assertEquals(OperatorRecoveryCli.USAGE, OperatorRecoveryCli
						.run(new String[] {OperatorRecoveryCli.TRUST + "=" + bad}, new Run(t).env(dir)), bad);
			assertEquals(OperatorRecoveryCli.USAGE,
					OperatorRecoveryCli.run(
							new String[] {OperatorRecoveryCli.RESET, OperatorRecoveryCli.TRUST + "=" + "d".repeat(64)},
							new Run(t).env(dir)));
			assertEquals(OperatorRecoveryCli.USAGE,
					OperatorRecoveryCli.run(new String[] {OperatorRecoveryCli.RESET, "--port=9"}, new Run(t).env(dir)));
		}
		// No database: nothing is created.
		Path empty = dir.resolve("empty");
		var run = new Run(t);
		assertEquals(OperatorRecoveryCli.REFUSED, OperatorRecoveryCli
				.run(new String[] {OperatorRecoveryCli.TRUST + "=" + "d".repeat(64)}, run.env(empty)));
		assertFalse(Files.exists(empty.resolve(OperatorTrustAnchor.FILE_NAME)));
	}

	@Test
	void theCommandFindsTheHubOfItsDataDirectoryOnLoopbackOnly(
		@TempDir
		Path dir) throws Exception {
		assertEquals(BASE, OperatorRecoveryCli.localServer(dir));
		Files.writeString(dir.resolve("hub.json"), "{\"nodeId\":\"n\",\"url\":\"http://127.0.0.1:41234\"}");
		assertEquals(URI.create("http://127.0.0.1:41234"), OperatorRecoveryCli.localServer(dir));
		// Never another machine: its answer says nothing about this data directory.
		Files.writeString(dir.resolve("hub.json"), "{\"nodeId\":\"n\",\"url\":\"http://192.168.1.15:8089\"}");
		assertEquals(BASE, OperatorRecoveryCli.localServer(dir));
		Files.writeString(dir.resolve("hub.json"), "not json");
		assertEquals(BASE, OperatorRecoveryCli.localServer(dir));

		assertTrue(OperatorRecoveryCli.handles(new String[] {"--data-dir=x", OperatorRecoveryCli.RESET}));
		assertTrue(OperatorRecoveryCli.handles(new String[] {OperatorRecoveryCli.TRUST + "=" + "a".repeat(64)}));
		assertFalse(OperatorRecoveryCli.handles(new String[] {"--daemon"}));
		assertEquals(dir.resolve("d").toAbsolutePath().normalize(),
				OperatorRecoveryCli.dataDir(new String[] {"--data-dir=" + dir.resolve("d")}, Map.of()));
		assertEquals(dir.resolve("e").toAbsolutePath().normalize(),
				OperatorRecoveryCli.dataDir(new String[0], Map.of("TIGERTEAM_DATA_DIR", dir.resolve("e").toString())));
		assertTrue(TigerTeamMain.HELP.contains(OperatorRecoveryCli.RESET));
		assertTrue(TigerTeamMain.HELP.contains(OperatorRecoveryCli.TRUST + "="));
	}

	// ── Helpers ─────────────────────────────────────────────────────────

	private static List<TigerTeamModel.ChannelEvent> resets(TigerTeamStore store, String channel) {
		return store.pollEvents(channel, 0, 100, null, null).stream()
				.filter(e -> OperatorEnrollment.RESET.equals(e.details().get("eventType"))).toList();
	}

	private static Map<String, Object> asRead(TigerTeamStore store, Path dir, TigerTeamModel.ChannelEvent e) {
		var snapshot = new OperatorIdentity.Snapshot("1", CLUSTER, OperatorKeyChain.lookup(store.operatorKeys()),
				OperatorTrustAnchor.read(dir),
				id -> new OperatorIdentity.Name(OperatorIdentity.NameState.VALID, "", ""));
		return new OperatorIdentity(() -> snapshot, new OperatorVerificationCache<>()).project(e, true).details();
	}

	private static void insert(Path dir, PairedOperatorKey row) throws Exception {
		try (var c = DriverManager.getConnection("jdbc:sqlite:" + dir.resolve("tigerteam.db"))) {
			OperatorKeys.insert(c, row);
		}
	}

	/** As a Hub's {@code --reset-operator} that reached this machine. */
	private static void revoke(Path dir, String keyId, long atMs) throws Exception {
		try (var c = DriverManager.getConnection("jdbc:sqlite:" + dir.resolve("tigerteam.db"))) {
			assertTrue(OperatorKeys.revoke(c, keyId, atMs, OperatorKeys.OS_RECOVERY, "", ""));
		}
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
}
