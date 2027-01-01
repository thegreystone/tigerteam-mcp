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
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static se.hirt.mcp.tigerteam.ReplicaSyncTest.open;

import java.nio.file.Path;
import java.sql.DriverManager;
import java.util.List;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import tools.jackson.databind.node.ArrayNode;
import tools.jackson.databind.node.ObjectNode;

import se.hirt.mcp.tigerteam.OperatorKeys.PairedOperatorKey;
import se.hirt.mcp.tigerteam.OperatorTestKeys.Passkey;
import se.hirt.mcp.tigerteam.ReplicaDelta.Outcome;
import se.hirt.mcp.tigerteam.TigerTeamModel.ClusterDelta;

/** TT-12c §2.1.5: the key rows travel with snapshots and deltas, and an import only adds. */
class OperatorKeyReplicationTest {
	private static final long T0 = 1_798_677_727_000L;

	private record Cluster(TigerTeamStore hub, TigerTeamStore spoke, Path spokeDir, PairedOperatorKey root,
			PairedOperatorKey child, Passkey rootKey) implements AutoCloseable {
		@Override
		public void close() {
			hub.close();
			spoke.close();
		}
	}

	/** A Hub with a root and a paired phone, and a Spoke that has a snapshot of it. */
	private static Cluster cluster(Path dir, boolean keysInSnapshot) throws Exception {
		Path hubDir = dir.resolve("hub");
		Path spokeDir = dir.resolve("spoke");
		var hub = open(hubDir);
		var spoke = open(spokeDir);
		setClusterId(hubDir, OperatorTestKeys.CLUSTER);
		hub.upsertClusterVoter(hub.storageInstanceId(), "hub", "http://127.0.0.1:5190");
		hub.createChannel("team", "", "operator", "plan");
		Passkey rootKey = new Passkey("laptop");
		var root = OperatorTestKeys.root(rootKey, 1, "", T0);
		var child = OperatorTestKeys.child(new Passkey("phone"), OperatorKeys.LEVEL_SIGN, rootKey, 1, T0 + 1000);
		if (keysInSnapshot)
			hub.storeOperatorKeys(List.of(root, child));
		assertTrue(spoke.importClusterSnapshot(hub.exportClusterSnapshot("hub", 5)));
		return new Cluster(hub, spoke, spokeDir, root, child, rootKey);
	}

	private static ClusterDelta delta(TigerTeamStore hub, ReplicaDelta.Request request) {
		var wire = hub.mapper
				.writeValueAsBytes(assertInstanceOf(ClusterDelta.class, hub.exportDelta("hub", 5, request)));
		return hub.mapper.readValue(wire, ClusterDelta.class);
	}

	private static ReplicaDelta.Request request(TigerTeamStore spoke) {
		return ReplicaDelta.Request.from(spoke.replicaHead(), true).withOperatorDigest(spoke.operatorDigest());
	}

	@Test
	void aSnapshotCarriesTheKeysAndTheSpokeTrustsTheirRoot(
		@TempDir
		Path dir) throws Exception {
		try (var c = cluster(dir, true)) {
			assertEquals(c.hub().operatorKeys(), c.spoke().operatorKeys());
			assertEquals(c.hub().operatorDigest(), c.spoke().operatorDigest());
			// S-1: the trust file follows the committed rows, and the Spoke is locked (N-1).
			assertEquals(c.root().keyId(), OperatorTrustAnchor.read(c.spokeDir()).current().rootKeyId());
			assertTrue(c.spoke().operatorLocked());
		}
	}

	@Test
	void aDeltaBringsTheRowsOnlyToASpokeWithAnotherDigest(
		@TempDir
		Path dir) throws Exception {
		try (var c = cluster(dir, false)) {
			assertTrue(c.spoke().operatorKeys().isEmpty());
			c.hub().storeOperatorKeys(List.of(c.root(), c.child()));
			var sent = request(c.spoke());
			var d = delta(c.hub(), sent);
			assertEquals(2, d.operatorKeys().size());
			assertEquals(c.hub().operatorDigest(), d.operatorDigest());
			assertEquals(Outcome.APPLIED, c.spoke().importDelta(d, sent));
			assertEquals(c.hub().operatorKeys(), c.spoke().operatorKeys());
			assertEquals(c.root().keyId(), OperatorTrustAnchor.read(c.spokeDir()).current().rootKeyId());

			// Now equal: the next delta names the digest and leaves the rows out.
			c.hub().postMessage("team", "operator", "CHAT", null, "after", List.of());
			var again = delta(c.hub(), request(c.spoke()));
			assertNull(again.operatorKeys());
			assertEquals(c.hub().operatorDigest(), again.operatorDigest());
			// A Spoke older than TT-12c sends no digest and gets no rows.
			assertNull(delta(c.hub(), ReplicaDelta.Request.from(c.spoke().replicaHead(), true)).operatorKeys());
		}
	}

	@Test
	void aRevocationReachesTheSpokeAndLocksTheKeyThere(
		@TempDir
		Path dir) throws Exception {
		try (var c = cluster(dir, true)) {
			c.hub().storeOperatorKeys(List.of(OperatorTestKeys.revokeDevice(c.child(), c.rootKey(), T0 + 5000)));
			var sent = request(c.spoke());
			assertEquals(Outcome.APPLIED, c.spoke().importDelta(delta(c.hub(), sent), sent));
			var child = c.spoke().operatorKeys().stream().filter(k -> k.keyId().equals(c.child().keyId())).findFirst()
					.orElseThrow();
			assertEquals(T0 + 5000, child.revokedMs());
			assertEquals(c.hub().operatorDigest(), c.spoke().operatorDigest());
		}
	}

	@Test
	void aHubCanNeitherRemoveNorRestoreAKeyOnTheSpoke(
		@TempDir
		Path dir) throws Exception {
		try (var c = cluster(dir, true)) {
			c.hub().storeOperatorKeys(List.of(OperatorTestKeys.revokeDevice(c.child(), c.rootKey(), T0 + 5000)));
			assertTrue(c.spoke().importClusterSnapshot(c.hub().exportClusterSnapshot("hub", 5)));
			String before = c.spoke().operatorDigest();
			c.hub().postMessage("team", "operator", "CHAT", null, "after", List.of());
			// A Hub that sends the phone as active again, without the root, plus a row it cannot store.
			var sent = request(c.spoke()).withOperatorDigest("different");
			ObjectNode tree = c.hub().mapper.valueToTree(delta(c.hub(), sent));
			ArrayNode keys = (ArrayNode) tree.get("operatorKeys");
			ArrayNode tampered = tree.putArray("operatorKeys");
			for (var k : keys) {
				ObjectNode row = (ObjectNode) k;
				if (row.get("keyId").asString().equals(c.root().keyId()))
					continue;
				row.putNull("revokedMs");
				row.put("revokedByKeyId", "");
				row.put("revocationClaims", "");
				row.put("revocationProof", "");
				tampered.add(row);
			}
			// A row with every number but no grant: it deserializes, and the merge skips it.
			ObjectNode broken = ((ObjectNode) keys.get(0)).deepCopy();
			broken.put("keyId", "f".repeat(64));
			broken.putNull("grantClaims");
			tampered.add(broken);
			var forged = c.hub().mapper.treeToValue(tree, ClusterDelta.class);
			assertEquals(Outcome.APPLIED, c.spoke().importDelta(forged, sent));
			var rows = c.spoke().operatorKeys();
			assertEquals(2, rows.size());
			var child = rows.stream().filter(k -> k.keyId().equals(c.child().keyId())).findFirst().orElseThrow();
			assertNotNull(child.revokedMs());
			assertEquals(before, c.spoke().operatorDigest());
		}
	}

	@Test
	void aDeltaOrSnapshotWithoutKeysFromAnOlderHubChangesNothing(
		@TempDir
		Path dir) throws Exception {
		try (var c = cluster(dir, true)) {
			String digest = c.spoke().operatorDigest();
			c.hub().postMessage("team", "operator", "CHAT", null, "after", List.of());
			var sent = request(c.spoke()).withOperatorDigest("different");
			ObjectNode tree = c.hub().mapper.valueToTree(delta(c.hub(), sent));
			tree.remove("operatorKeys");
			tree.remove("operatorDigest");
			var older = c.hub().mapper.treeToValue(tree, ClusterDelta.class);
			assertNull(older.operatorKeys());
			assertEquals(Outcome.APPLIED, c.spoke().importDelta(older, sent));
			ObjectNode snapshot = c.hub().mapper.valueToTree(c.hub().exportClusterSnapshot("hub", 5));
			snapshot.remove("operatorKeys");
			// Same version as the delta: the rows are current, and the import still runs its merge.
			assertEquals(TigerTeamStore.SnapshotImportOutcome.ALREADY_CURRENT,
					c.spoke().importClusterSnapshotWithOutcome(
							c.hub().mapper.treeToValue(snapshot, TigerTeamModel.ClusterSnapshot.class)));
			assertEquals(digest, c.spoke().operatorDigest());
			assertTrue(c.spoke().operatorLocked());
		}
	}

	@Test
	void theDigestLeavesOutOnlyTheLastUse(
		@TempDir
		Path dir) throws Exception {
		try (var c = cluster(dir, true)) {
			String digest = c.hub().operatorDigest();
			try (var db = DriverManager.getConnection("jdbc:sqlite:" + dir.resolve("hub").resolve("tigerteam.db"))) {
				OperatorKeys.touch(db, c.child().keyId(), T0 + 9000);
				assertEquals(digest, OperatorKeys.digest(db));
				try (var st = db.createStatement()) {
					st.executeUpdate("UPDATE paired_operator_keys SET device_name='renamed' WHERE key_id='"
							+ c.child().keyId() + "'");
				}
				assertNotEquals(digest, OperatorKeys.digest(db));
			}
		}
	}

	@Test
	void aSignedReceiptReplaysOnlyTheSameClaimsAndReachesTheSpoke(
		@TempDir
		Path dir) throws Exception {
		String claims = "a".repeat(64);
		try (var c = cluster(dir, true)) {
			try (var db = DriverManager.getConnection("jdbc:sqlite:" + dir.resolve("hub").resolve("tigerteam.db"))) {
				assertNull(TigerTeamStore.findSignedReceiptInTx(db, "req-1", "postMessage", claims));
				TigerTeamStore.recordSignedReceiptInTx(db, "req-1", "postMessage", claims, "team", "42", 7, T0);
				var r = TigerTeamStore.findSignedReceiptInTx(db, "req-1", "postMessage", claims);
				assertEquals(claims, r.claimsSha256());
				assertEquals("42", r.targetId());
				// The same ID with other claims, or for another action: 409.
				assertThrows(TigerTeamStore.ReceiptConflict.class,
						() -> TigerTeamStore.findSignedReceiptInTx(db, "req-1", "postMessage", "b".repeat(64)));
				assertThrows(TigerTeamStore.ReceiptConflict.class,
						() -> TigerTeamStore.findSignedReceiptInTx(db, "req-1", "resolveApproval", claims));
				// A receipt without a real claims hash is refused, and nothing but metadata is kept.
				assertThrows(IllegalArgumentException.class,
						() -> TigerTeamStore.recordSignedReceiptInTx(db, "req-2", "pairStart", "", "", "", 0, T0));
				try (var st = db.createStatement();
						var rs = st.executeQuery(
								"SELECT response_json FROM processed_requests WHERE request_id='req-1'")) {
					assertTrue(rs.next());
					assertEquals("", rs.getString(1));
				}
			}
			// A new Hub after failover checks the same claims (T-10 #3).
			assertTrue(c.spoke().importClusterSnapshot(c.hub().exportClusterSnapshot("hub", 6)));
			try (var db = DriverManager.getConnection("jdbc:sqlite:" + c.spokeDir().resolve("tigerteam.db"))) {
				assertEquals(claims,
						TigerTeamStore.findSignedReceiptInTx(db, "req-1", "postMessage", claims).claimsSha256());
				// Kept for 15 minutes, which is longer than the 5 minutes a request may be off.
				assertTrue(TigerTeamStore.RECEIPT_RETENTION_MS > 2 * TigerTeamStore.SIGNED_REQUEST_SKEW_MS);
				TigerTeamStore.recordSignedReceiptInTx(db, "req-3", "postMessage", claims, "team", "43", 8,
						T0 + TigerTeamStore.RECEIPT_RETENTION_MS + 1);
				assertNull(TigerTeamStore.findSignedReceiptInTx(db, "req-1", "postMessage", claims));
			}
		}
	}

	/**
	 * A delta from the Hub whose key rows are replaced by {@code rows}, as a changed Hub could
	 * send.
	 */
	private static void importForged(Cluster c, List<PairedOperatorKey> rows, String text) throws Exception {
		c.hub().postMessage("team", "operator", "CHAT", null, text, List.of());
		var sent = request(c.spoke()).withOperatorDigest("different");
		ObjectNode tree = c.hub().mapper.valueToTree(delta(c.hub(), sent));
		tree.set("operatorKeys", c.hub().mapper.valueToTree(rows));
		assertEquals(Outcome.APPLIED,
				c.spoke().importDelta(c.hub().mapper.treeToValue(tree, ClusterDelta.class), sent));
	}

	private static PairedOperatorKey on(TigerTeamStore store, String keyId) {
		return store.operatorKeys().stream().filter(k -> k.keyId().equals(keyId)).findFirst().orElseThrow();
	}

	@Test
	void aRowWithAWrongProofThatCameFirstGivesWayToTheRightOne(
		@TempDir
		Path dir) throws Exception {
		try (var c = cluster(dir, true)) {
			var tablet = OperatorTestKeys.child(new Passkey("tablet"), OperatorKeys.LEVEL_SIGN, c.rootKey(), 1,
					T0 + 6000);
			var wrongGrant = new PairedOperatorKey(tablet.keyId(), tablet.deviceId(), "Evil tablet", tablet.keyType(),
					tablet.level(), tablet.publicKeySpki(), tablet.credentialId(), tablet.rpId(),
					tablet.rootGeneration(), tablet.isRoot(), tablet.parentKeyId(), tablet.grantClaims(),
					c.child().grantProof(), tablet.createdMs(), 0, null, "", "", "");
			importForged(c, List.of(wrongGrant), "first");
			assertEquals("Evil tablet", on(c.spoke(), tablet.keyId()).deviceName());
			importForged(c, List.of(tablet), "second");
			assertEquals(tablet, on(c.spoke(), tablet.keyId()));
			// A valid row is never replaced, not even by a Hub that sends the wrong one again.
			importForged(c, List.of(wrongGrant), "third");
			assertEquals(tablet, on(c.spoke(), tablet.keyId()));

			// #4669: a revocation from the Hub that does not prove itself is not stored at all.
			var revoked = OperatorTestKeys.revokeDevice(tablet, c.rootKey(), T0 + 8000);
			var wrongRevocation = tablet.revoked(T0 + 7000, c.root().keyId(), revoked.revocationClaims(),
					c.child().grantProof());
			importForged(c, List.of(wrongRevocation), "fourth");
			assertNull(on(c.spoke(), tablet.keyId()).revokedMs());
			importForged(c, List.of(revoked), "fifth");
			assertEquals(revoked, on(c.spoke(), tablet.keyId()));
			importForged(c, List.of(wrongRevocation), "sixth");
			assertEquals(revoked, on(c.spoke(), tablet.keyId()));
		}
	}

	@Test
	void aNewMachineJoiningAfterAnOsRecoveryTrustsTheNewRootAndMatchesTheHub(
		@TempDir
		Path dir) throws Exception {
		// #4681: R1 ended by a recovery through the OS, R2 is the root now.
		Path hubDir = dir.resolve("hub");
		try (var hub = open(hubDir); var spoke = open(dir.resolve("spoke"))) {
			setClusterId(hubDir, OperatorTestKeys.CLUSTER);
			hub.upsertClusterVoter(hub.storageInstanceId(), "hub", "http://127.0.0.1:5190");
			Passkey oldKey = new Passkey("old"), newKey = new Passkey("new");
			long recovered = T0 + 20_000;
			var oldRoot = OperatorTestKeys.root(oldKey, 1, "", T0).revoked(recovered, OperatorKeys.OS_RECOVERY, "", "");
			var oldChild = OperatorTestKeys
					.child(new Passkey("old phone"), OperatorKeys.LEVEL_SIGN, oldKey, 1, T0 + 1000)
					.revoked(recovered, OperatorKeys.OS_RECOVERY, "", "");
			var newRoot = OperatorTestKeys.root(newKey, 2, "", T0 + 30_000);
			var newChild = OperatorTestKeys.child(new Passkey("new phone"), OperatorKeys.LEVEL_SIGN, newKey, 2,
					T0 + 31_000);
			hub.storeOperatorKeys(List.of(oldRoot, oldChild, newRoot, newChild));
			assertTrue(spoke.importClusterSnapshot(hub.exportClusterSnapshot("hub", 6)));
			var trust = OperatorTrustAnchor.read(dir.resolve("spoke"));
			assertEquals(newRoot.keyId(), trust.current().rootKeyId());
			assertEquals(OperatorTrustAnchor.FIRST_IMPORT, trust.current().source());
			assertEquals(hub.operatorDigest(), spoke.operatorDigest());
			// The recovery gives no trust here: generation 1 is not part of this machine's history.
			var chain = new OperatorKeyChain(OperatorKeyChain.lookup(spoke.operatorKeys()), OperatorTestKeys.CLUSTER,
					trust);
			assertEquals(OperatorKeyChain.Result.VALID,
					chain.verify(newChild.keyId(), OperatorKeyChain.Mode.LIVE, T0 + 40_000, null));
			assertTrue(chain.verify(oldChild.keyId(), OperatorKeyChain.Mode.HISTORICAL, T0 + 2000,
					null) != OperatorKeyChain.Result.VALID);
		}
		// A machine that already trusts R1 keeps it active: the unsigned row changes nothing there.
		try (var c = cluster(dir.resolve("locked"), true)) {
			var recovery = c.root().revoked(T0 + 20_000, OperatorKeys.OS_RECOVERY, "", "");
			var replacement = OperatorTestKeys.root(new Passkey("other"), 2, "", T0 + 30_000);
			importForged(c, List.of(recovery, replacement), "recovered elsewhere");
			assertNull(on(c.spoke(), c.root().keyId()).revokedMs());
		}
	}

	@Test
	void aFirstSnapshotKeepsTheRevocationsOfTheRootItBrings(
		@TempDir
		Path dir) throws Exception {
		Path hubDir = dir.resolve("hub");
		try (var hub = open(hubDir); var spoke = open(dir.resolve("spoke"))) {
			setClusterId(hubDir, OperatorTestKeys.CLUSTER);
			hub.upsertClusterVoter(hub.storageInstanceId(), "hub", "http://127.0.0.1:5190");
			Passkey rootKey = new Passkey("laptop");
			var root = OperatorTestKeys.root(rootKey, 1, "", T0);
			var phone = OperatorTestKeys.child(new Passkey("phone"), OperatorKeys.LEVEL_SIGN, rootKey, 1, T0 + 1000);
			var revoked = OperatorTestKeys.revokeDevice(phone, rootKey, T0 + 2000);
			hub.storeOperatorKeys(List.of(root, revoked));
			assertTrue(spoke.importClusterSnapshot(hub.exportClusterSnapshot("hub", 6)));
			assertEquals(revoked, on(spoke, phone.keyId()));
			assertEquals(hub.operatorDigest(), spoke.operatorDigest());
		}
	}

	@Test
	void aHubTakesTheVerifiedRowsThatASpokeHasAndPassesThemOn(
		@TempDir
		Path dir) throws Exception {
		try (var c = cluster(dir, true)) {
			// The Spoke saw a revocation and a new key that the Hub did not (two histories met).
			var revoked = OperatorTestKeys.revokeDevice(c.child(), c.rootKey(), T0 + 5000);
			var tablet = OperatorTestKeys.child(new Passkey("tablet"), OperatorKeys.LEVEL_SIGN, c.rootKey(), 1,
					T0 + 6000);
			var intruder = OperatorTestKeys.root(new Passkey("intruder"), 1, "", T0 + 7000);
			c.spoke().storeOperatorKeys(List.of(revoked, tablet));
			var offered = new java.util.ArrayList<>(
					OperatorKeyPush.missingAt(c.spoke().operatorKeys(), c.hub().operatorKeys()));
			offered.add(intruder);
			long before = c.hub().replicaHead().version();
			var reply = c.hub().acceptPushedOperatorKeys(offered);
			assertEquals(3, reply.offered());
			assertEquals(2, reply.accepted());
			assertEquals(c.hub().operatorDigest(), reply.operatorDigest());
			assertTrue(c.hub().replicaHead().version() > before);
			assertTrue(c.hub().operatorKeys().stream().noneMatch(k -> k.keyId().equals(intruder.keyId())));
			assertEquals(c.spoke().operatorDigest(), c.hub().operatorDigest());
			assertEquals(c.root().keyId(), OperatorTrustAnchor.read(dir.resolve("hub")).current().rootKeyId());
			// Sending the same rows again changes nothing.
			long after = c.hub().replicaHead().version();
			assertEquals(0, c.hub().acceptPushedOperatorKeys(offered).accepted());
			assertEquals(after, c.hub().replicaHead().version());
		}
	}

	@Test
	void aReceiptFromAnOlderStoreReadsAsUnsigned() {
		var mapper = new tools.jackson.databind.ObjectMapper();
		var older = mapper.readValue(
				"{\"requestId\":\"r\",\"op\":\"postMessage\",\"channel\":\"\",\"targetId\":\"\",\"resultVersion\":1,"
						+ "\"createdAtMs\":2}",
				TigerTeamModel.ProcessedRequestRecord.class);
		assertEquals("", older.claimsSha256());
		assertEquals(older, new TigerTeamModel.ProcessedRequestRecord("r", "postMessage", "", "", 1, 2));
		// An unsigned receipt sends no claims field to an older store.
		assertTrue(!mapper.writeValueAsString(older).contains("claimsSha256"));
	}

	@Test
	void theSupportLevelAnnouncesPairedKeysAndOlderCandidatesAreNotTrusted() {
		assertEquals(6, ClusterMerge.PAIRED_OPERATOR_KEYS);
		assertTrue(TigerTeamClusterService.checksOperatorRequests(ClusterMerge.SUPPORT));
		// #3688 #1: 0.7.0 announces 5, and a store before rounds announces nothing.
		assertTrue(TigerTeamClusterService.checksOperatorRequests(6));
		assertTrue(!TigerTeamClusterService.checksOperatorRequests(5));
		assertTrue(!TigerTeamClusterService.checksOperatorRequests(null));
	}

	private static void setClusterId(Path dir, String id) throws Exception {
		try (var c = DriverManager.getConnection("jdbc:sqlite:" + dir.resolve("tigerteam.db"));
				var ps = c.prepareStatement("UPDATE cluster_meta SET cluster_id=? WHERE id=1")) {
			ps.setString(1, id);
			ps.executeUpdate();
		}
	}
}
