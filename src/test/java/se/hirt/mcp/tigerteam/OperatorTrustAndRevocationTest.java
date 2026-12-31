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
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.attribute.PosixFilePermission;
import java.sql.DriverManager;
import java.util.ArrayList;
import java.util.List;
import java.util.Set;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import se.hirt.mcp.tigerteam.OperatorKeyChain.Mode;
import se.hirt.mcp.tigerteam.OperatorKeyChain.Result;
import se.hirt.mcp.tigerteam.OperatorKeys.PairedOperatorKey;
import se.hirt.mcp.tigerteam.OperatorTestKeys.Passkey;
import se.hirt.mcp.tigerteam.OperatorTrustAnchor.Ended;
import se.hirt.mcp.tigerteam.OperatorTrustAnchor.Pending;
import se.hirt.mcp.tigerteam.OperatorTrustAnchor.Root;
import se.hirt.mcp.tigerteam.OperatorTrustAnchor.State;

/** TT-12c §2.1 and the §4 cases that need no HTTP. */
class OperatorTrustAndRevocationTest {
	private static final String CLUSTER = OperatorTestKeys.CLUSTER;
	private static final long T0 = 1_798_677_727_000L;

	private static State trusting(String rootKeyId, long generation) {
		return new State(CLUSTER, new Root(rootKeyId, generation, "t", OperatorTrustAnchor.LOCAL_ENROLL), null,
				List.of());
	}

	private static OperatorKeyChain chain(List<PairedOperatorKey> rows, State trust) {
		return new OperatorKeyChain(OperatorKeyChain.lookup(rows), CLUSTER, trust);
	}

	private static State reconcile(State start, List<PairedOperatorKey> rows) {
		return OperatorTrustAnchor.reconcile(start, rows, CLUSTER, T0 + 99_000).state();
	}

	@Test
	void aChildIsValidOnlyThroughATrustedRoot() {
		Passkey rootKey = new Passkey("laptop");
		Passkey phone = new Passkey("phone");
		PairedOperatorKey root = OperatorTestKeys.root(rootKey, 1, "", T0);
		PairedOperatorKey child = OperatorTestKeys.child(phone, OperatorKeys.LEVEL_SIGN, rootKey, 1, T0 + 1000);
		List<PairedOperatorKey> rows = List.of(root, child);
		assertTrue(OperatorKeyChain.isValidRoot(root, CLUSTER));
		assertEquals(Result.VALID, chain(rows, trusting(root.keyId(), 1)).verify(child.keyId(), Mode.LIVE, T0, null));
		// No trusted root, or another one: the same rows prove nothing.
		assertEquals(Result.UNTRUSTED_KEY, chain(rows, State.EMPTY).verify(child.keyId(), Mode.LIVE, T0, null));
		assertEquals(Result.UNTRUSTED_KEY,
				chain(rows, trusting("a".repeat(64), 1)).verify(root.keyId(), Mode.LIVE, T0, null));
		assertEquals(Result.UNKNOWN_KEY,
				chain(rows, trusting(root.keyId(), 1)).verify("b".repeat(64), Mode.LIVE, T0, null));
		assertFalse(OperatorKeyChain.isValidRoot(root, "another-cluster"));
	}

	@Test
	void aChangedGrantOrAKeyUnderAnotherIdNeverVerifies() {
		Passkey rootKey = new Passkey("laptop");
		Passkey phone = new Passkey("phone");
		PairedOperatorKey root = OperatorTestKeys.root(rootKey, 1, "", T0);
		PairedOperatorKey child = OperatorTestKeys.child(phone, OperatorKeys.LEVEL_SIGN, rootKey, 1, T0 + 1000);
		// The row says APPROVE, but the grant was for SIGN.
		PairedOperatorKey raised = new PairedOperatorKey(child.keyId(), child.deviceId(), child.deviceName(),
				child.keyType(), OperatorKeys.LEVEL_APPROVE, child.publicKeySpki(), child.credentialId(), child.rpId(),
				1, false, child.parentKeyId(), child.grantClaims(), child.grantProof(), child.createdMs(), 0, null, "",
				"", "");
		assertEquals(Result.UNTRUSTED_KEY,
				chain(List.of(root, raised), trusting(root.keyId(), 1)).verify(raised.keyId(), Mode.LIVE, T0, null));
		// A row that claims another key's ID.
		Passkey other = new Passkey("other");
		PairedOperatorKey swapped = new PairedOperatorKey(child.keyId(), child.deviceId(), child.deviceName(),
				child.keyType(), child.level(), other.spki, child.credentialId(), child.rpId(), 1, false,
				child.parentKeyId(), child.grantClaims(), child.grantProof(), child.createdMs(), 0, null, "", "", "");
		assertEquals(Result.UNTRUSTED_KEY,
				chain(List.of(root, swapped), trusting(root.keyId(), 1)).verify(swapped.keyId(), Mode.LIVE, T0, null));
	}

	@Test
	void aRevokedKeyIsRefusedNowButItsEarlierEventsStillVerify() {
		Passkey rootKey = new Passkey("laptop");
		Passkey phone = new Passkey("phone");
		PairedOperatorKey root = OperatorTestKeys.root(rootKey, 1, "", T0);
		PairedOperatorKey child = OperatorTestKeys.child(phone, OperatorKeys.LEVEL_SIGN, rootKey, 1, T0 + 1000);
		PairedOperatorKey revoked = OperatorTestKeys.revokeDevice(child, rootKey, T0 + 10_000);
		var c = chain(List.of(root, revoked), trusting(root.keyId(), 1));
		// Live: refused at once, whatever time the caller claims.
		assertEquals(Result.REVOKED_KEY, c.verify(child.keyId(), Mode.LIVE, T0, null));
		assertEquals(Result.VALID, c.verify(child.keyId(), Mode.HISTORICAL, T0 + 5_000, null));
		assertEquals(Result.REVOKED_KEY, c.verify(child.keyId(), Mode.HISTORICAL, T0 + 10_000, null));
		// The revoking event itself verifies a little after the revocation.
		assertEquals(Result.VALID, c.verify(child.keyId(), Mode.HISTORICAL, T0 + 10_500, revoked.revocationClaims()));
	}

	@Test
	void aRevocationWithoutAValidProofIsNotTrustedAsHistory() {
		Passkey rootKey = new Passkey("laptop");
		Passkey phone = new Passkey("phone");
		PairedOperatorKey root = OperatorTestKeys.root(rootKey, 1, "", T0);
		PairedOperatorKey child = OperatorTestKeys.child(phone, OperatorKeys.LEVEL_SIGN, rootKey, 1, T0 + 1000);
		// N-1: a Hub cannot fake an unsigned recovery to rewrite history.
		PairedOperatorKey forged = child.revoked(T0 + 10_000, OperatorKeys.OS_RECOVERY, "", "");
		var c = chain(List.of(root, forged), trusting(root.keyId(), 1));
		assertEquals(Result.UNTRUSTED_KEY, c.verify(child.keyId(), Mode.HISTORICAL, T0 + 5_000, null));
		assertEquals(Result.REVOKED_KEY, c.verify(child.keyId(), Mode.LIVE, T0, null));
	}

	@Test
	void anUnsignedRecoveryCountsOnlyForTheRootThisMachineRecoveredAndNotLater() {
		// G-c1a-1: generation 1 ended here by local recovery, generation 2 is current.
		Passkey oldKey = new Passkey("old");
		Passkey oldPhone = new Passkey("old phone");
		Passkey newKey = new Passkey("new");
		Passkey newPhone = new Passkey("new phone");
		long recovered = T0 + 20_000;
		PairedOperatorKey oldRoot = OperatorTestKeys.root(oldKey, 1, "", T0).revoked(recovered,
				OperatorKeys.OS_RECOVERY, "", "");
		PairedOperatorKey oldChild = OperatorTestKeys.child(oldPhone, OperatorKeys.LEVEL_SIGN, oldKey, 1, T0 + 1000)
				.revoked(recovered, OperatorKeys.OS_RECOVERY, "", "");
		PairedOperatorKey newRoot = OperatorTestKeys.root(newKey, 2, "", T0 + 30_000);
		PairedOperatorKey newChild = OperatorTestKeys.child(newPhone, OperatorKeys.LEVEL_SIGN, newKey, 2, T0 + 31_000);
		State trust = new State(CLUSTER, new Root(newRoot.keyId(), 2, "t", OperatorTrustAnchor.OS_RECOVERY), null,
				List.of(new Ended(oldRoot.keyId(), 1, recovered, OperatorTrustAnchor.OS_RECOVERY)));
		// The recovered generation: its earlier events still verify.
		var c = chain(List.of(oldRoot, oldChild, newRoot, newChild), trust);
		assertEquals(Result.VALID, c.verify(oldChild.keyId(), Mode.HISTORICAL, T0 + 5_000, null));
		assertEquals(Result.REVOKED_KEY, c.verify(oldChild.keyId(), Mode.HISTORICAL, recovered, null));
		// A Hub marks a key of the current generation as recovered: not believed as history.
		PairedOperatorKey forged = newChild.revoked(T0 + 40_000, OperatorKeys.OS_RECOVERY, "", "");
		var f = chain(List.of(oldRoot, oldChild, newRoot, forged), trust);
		assertEquals(Result.UNTRUSTED_KEY, f.verify(forged.keyId(), Mode.HISTORICAL, T0 + 35_000, null));
		assertEquals(Result.REVOKED_KEY, f.verify(forged.keyId(), Mode.LIVE, T0, null));
		// Nor a recovery of the old generation dated after this machine's own.
		PairedOperatorKey late = oldChild.revoked(recovered + 1, OperatorKeys.OS_RECOVERY, "", "");
		assertEquals(Result.UNTRUSTED_KEY,
				chain(List.of(oldRoot, late, newRoot), trust).verify(late.keyId(), Mode.HISTORICAL, T0 + 5_000, null));
	}

	@Test
	void aChildMadeAfterItsParentWasRevokedIsUntrusted() {
		Passkey rootKey = new Passkey("laptop");
		Passkey backup = new Passkey("backup");
		Passkey phone = new Passkey("phone");
		PairedOperatorKey root = OperatorTestKeys.root(rootKey, 1, "", T0);
		PairedOperatorKey parent = OperatorTestKeys.revokeDevice(
				OperatorTestKeys.child(backup, OperatorKeys.LEVEL_APPROVE, rootKey, 1, T0 + 1000), rootKey, T0 + 5000);
		PairedOperatorKey before = OperatorTestKeys.child(phone, OperatorKeys.LEVEL_SIGN, backup, 1, T0 + 2000);
		var c = chain(List.of(root, parent, before), trusting(root.keyId(), 1));
		// A parent revoked later does not undo a child it made while active.
		assertEquals(Result.VALID, c.verify(before.keyId(), Mode.LIVE, T0, null));
		Passkey late = new Passkey("late");
		PairedOperatorKey after = OperatorTestKeys.child(late, OperatorKeys.LEVEL_SIGN, backup, 1, T0 + 6000);
		assertEquals(Result.UNTRUSTED_KEY, chain(List.of(root, parent, after), trusting(root.keyId(), 1))
				.verify(after.keyId(), Mode.LIVE, T0, null));
	}

	@Test
	void aMachineThatNeverTrustedARootTakesTheOnlyOne() {
		Passkey rootKey = new Passkey("laptop");
		PairedOperatorKey root = OperatorTestKeys.root(rootKey, 1, "", T0);
		State s = reconcile(State.EMPTY, List.of(root));
		assertEquals(root.keyId(), s.current().rootKeyId());
		assertEquals(OperatorTrustAnchor.FIRST_IMPORT, s.current().source());
		// No rows: nothing to trust and nothing to write.
		var none = OperatorTrustAnchor.reconcile(State.EMPTY, List.of(), CLUSTER, T0);
		assertFalse(none.changed());
		assertTrue(none.state().neverTrustedRoot());
	}

	@Test
	void twoActiveRootsAreAConflictAndNoneIsTrusted() {
		PairedOperatorKey a = OperatorTestKeys.root(new Passkey("a"), 1, "", T0);
		PairedOperatorKey b = OperatorTestKeys.root(new Passkey("b"), 1, "", T0 + 1);
		var out = OperatorTrustAnchor.reconcile(State.EMPTY, List.of(a, b), CLUSTER, T0);
		assertTrue(out.keyConflict());
		assertNull(out.state().current());
	}

	@Test
	void aRootWithABadSelfProofIsNeverImported() {
		Passkey rootKey = new Passkey("laptop");
		PairedOperatorKey good = OperatorTestKeys.root(rootKey, 1, "", T0);
		PairedOperatorKey bad = new PairedOperatorKey(good.keyId(), good.deviceId(), "renamed", good.keyType(),
				good.level(), good.publicKeySpki(), good.credentialId(), good.rpId(), 1, true, "", good.grantClaims(),
				good.grantProof(), good.createdMs(), 0, null, "", "", "");
		assertNull(reconcile(State.EMPTY, List.of(bad)).current());
	}

	@Test
	void aLocalEnrollmentIsPromotedWhenItsRowExistsAndForgottenOtherwise() {
		Passkey rootKey = new Passkey("laptop");
		PairedOperatorKey root = OperatorTestKeys.root(rootKey, 1, "", T0);
		State pending = new State(CLUSTER, null, new Pending(root.keyId(), 1, "", OperatorTrustAnchor.LOCAL_ENROLL),
				List.of());
		State promoted = reconcile(pending, List.of(root));
		assertEquals(root.keyId(), promoted.current().rootKeyId());
		assertEquals(OperatorTrustAnchor.LOCAL_ENROLL, promoted.current().source());
		assertNull(promoted.pending());
		// Crashed before the commit (R-3): the pending entry goes, and the machine can enroll again.
		State cleared = reconcile(pending, List.of());
		assertNull(cleared.pending());
		assertTrue(cleared.neverTrustedRoot());
	}

	@Test
	void aSignedResetMovesTrustToTheAnnouncedRootInOneImport() {
		Passkey oldKey = new Passkey("old");
		Passkey newKey = new Passkey("new");
		PairedOperatorKey newRoot = OperatorTestKeys.root(newKey, 2, oldKey.keyId, T0 + 5000);
		PairedOperatorKey oldRoot = OperatorTestKeys.reset(OperatorTestKeys.root(oldKey, 1, "", T0), oldKey,
				newRoot.keyId(), T0 + 5000);
		State s = reconcile(trusting(oldRoot.keyId(), 1), List.of(oldRoot, newRoot));
		assertEquals(newRoot.keyId(), s.current().rootKeyId());
		assertEquals(2, s.current().rootGeneration());
		assertNull(s.pending());
		Ended ended = s.previous().get(0);
		assertEquals(oldRoot.keyId(), ended.rootKeyId());
		assertEquals(OperatorTrustAnchor.SIGNED_RESET, ended.endReason());
		// The old root can no longer sign; the new one can.
		var c = chain(List.of(oldRoot, newRoot), s);
		assertEquals(Result.REVOKED_KEY, c.verify(oldRoot.keyId(), Mode.LIVE, T0, null));
		assertEquals(Result.VALID, c.verify(newRoot.keyId(), Mode.LIVE, T0, null));
		// Earlier events of the old root still verify.
		assertEquals(Result.VALID, c.verify(oldRoot.keyId(), Mode.HISTORICAL, T0 + 1000, null));
	}

	@Test
	void aResetWithoutItsSuccessorKeepsTheMachineLockedAcrossRestarts() {
		Passkey oldKey = new Passkey("old");
		Passkey newKey = new Passkey("new");
		PairedOperatorKey newRoot = OperatorTestKeys.root(newKey, 2, oldKey.keyId, T0 + 5000);
		PairedOperatorKey oldRoot = OperatorTestKeys.reset(OperatorTestKeys.root(oldKey, 1, "", T0), oldKey,
				newRoot.keyId(), T0 + 5000);
		// R-1: the Hub sends the reset and withholds the new root.
		State s = reconcile(trusting(oldRoot.keyId(), 1), List.of(oldRoot));
		assertNull(s.current());
		assertEquals(OperatorTrustAnchor.SIGNED_RESET, s.pending().source());
		assertTrue(s.locksWrites());
		// A restart reconciles the same rows again and stays locked.
		State again = reconcile(s, List.of(oldRoot));
		assertEquals(s, again);
		// Another root, even a valid one, is not accepted in its place.
		PairedOperatorKey foreign = OperatorTestKeys.root(new Passkey("foreign"), 2, oldKey.keyId, T0 + 6000);
		assertNull(reconcile(s, List.of(oldRoot, foreign)).current());
		// Only the announced root, once it arrives.
		assertEquals(newRoot.keyId(), reconcile(s, List.of(oldRoot, newRoot)).current().rootKeyId());
	}

	@Test
	void aSuccessorWithTheWrongPredecessorOrGenerationStaysPending() {
		Passkey oldKey = new Passkey("old");
		Passkey newKey = new Passkey("new");
		PairedOperatorKey oldRoot0 = OperatorTestKeys.root(oldKey, 1, "", T0);
		// #4085: the announced key, but naming another predecessor, or skipping a generation.
		PairedOperatorKey wrongPrev = OperatorTestKeys.root(newKey, 2, "c".repeat(64), T0 + 5000);
		PairedOperatorKey oldRoot = OperatorTestKeys.reset(oldRoot0, oldKey, wrongPrev.keyId(), T0 + 5000);
		State s = reconcile(trusting(oldRoot.keyId(), 1), List.of(oldRoot, wrongPrev));
		assertNull(s.current());
		assertNotNull(s.pending());
		assertEquals(s, reconcile(s, List.of(oldRoot, wrongPrev)));
		PairedOperatorKey wrongGen = OperatorTestKeys.root(newKey, 3, oldKey.keyId, T0 + 5000);
		assertNull(reconcile(s, List.of(oldRoot, wrongGen)).current());
		PairedOperatorKey valid = OperatorTestKeys.root(newKey, 2, oldKey.keyId, T0 + 5000);
		assertEquals(valid.keyId(), reconcile(s, List.of(oldRoot, valid)).current().rootKeyId());
	}

	@Test
	void aRootTrustedByIdAloneTakesItsGenerationFromTheRow() {
		// V-2: --trust-operator-root knows only the key ID, at generation 7, before the row arrives.
		Passkey key7 = new Passkey("gen7");
		Passkey key8 = new Passkey("gen8");
		State byId = new State(CLUSTER, new Root(key7.keyId, 0, "t", OperatorTrustAnchor.OS_RECOVERY), null, List.of());
		PairedOperatorKey root7 = OperatorTestKeys.root(key7, 7, "", T0);
		assertEquals(key7.keyId, reconcile(byId, List.of(root7)).current().rootKeyId());
		PairedOperatorKey root8 = OperatorTestKeys.root(key8, 8, key7.keyId, T0 + 5000);
		PairedOperatorKey reset7 = OperatorTestKeys.reset(root7, key7, root8.keyId(), T0 + 5000);
		// In the same import ...
		State s = reconcile(byId, List.of(reset7, root8));
		assertEquals(root8.keyId(), s.current().rootKeyId());
		assertEquals(8, s.current().rootGeneration());
		// ... and with a restart before the successor arrives.
		State waiting = reconcile(byId, List.of(reset7));
		assertEquals(8, waiting.pending().rootGeneration());
		assertEquals(root8.keyId(), reconcile(waiting, List.of(reset7, root8)).current().rootKeyId());
	}

	@Test
	void aResetSignedByAKeyOutsideTheChainIsIgnored() {
		Passkey oldKey = new Passkey("old");
		Passkey intruder = new Passkey("intruder");
		Passkey newKey = new Passkey("new");
		PairedOperatorKey newRoot = OperatorTestKeys.root(newKey, 2, oldKey.keyId, T0 + 5000);
		PairedOperatorKey oldRoot = OperatorTestKeys.reset(OperatorTestKeys.root(oldKey, 1, "", T0), intruder,
				newRoot.keyId(), T0 + 5000);
		PairedOperatorKey intruderRow = OperatorTestKeys.root(intruder, 1, "", T0);
		State s = reconcile(trusting(oldRoot.keyId(), 1), List.of(oldRoot, intruderRow, newRoot));
		assertEquals(oldRoot.keyId(), s.current().rootKeyId());
		assertNull(s.pending());
	}

	@Test
	void aMachineThatJoinedLaterFollowsSignedResetsBackward() {
		// R-7: it knows only generation 2, and checks a message of generation 1.
		Passkey oldKey = new Passkey("old");
		Passkey phone = new Passkey("phone");
		Passkey newKey = new Passkey("new");
		PairedOperatorKey newRoot = OperatorTestKeys.root(newKey, 2, oldKey.keyId, T0 + 5000);
		PairedOperatorKey oldRoot = OperatorTestKeys.reset(OperatorTestKeys.root(oldKey, 1, "", T0), oldKey,
				newRoot.keyId(), T0 + 5000);
		PairedOperatorKey oldPhone = OperatorTestKeys.child(phone, OperatorKeys.LEVEL_SIGN, oldKey, 1, T0 + 1000);
		var c = chain(List.of(oldRoot, oldPhone, newRoot), trusting(newRoot.keyId(), 2));
		assertEquals(Result.VALID, c.verify(oldPhone.keyId(), Mode.HISTORICAL, T0 + 2000, null));
		assertEquals(Result.UNTRUSTED_KEY, c.verify(oldPhone.keyId(), Mode.HISTORICAL, T0 + 6000, null));
		assertEquals(Result.UNTRUSTED_KEY, c.verify(oldPhone.keyId(), Mode.LIVE, T0, null));
	}

	@Test
	void theTrustFileIsOwnerOnlyAndAbsentUntilARootExists(
		@TempDir
		Path dir) throws Exception {
		try (var store = ReplicaSyncTest.open(dir)) {
			assertFalse(Files.exists(dir.resolve(OperatorTrustAnchor.FILE_NAME)));
			assertFalse(store.operatorLocked());
			Passkey rootKey = new Passkey("laptop");
			// Rows are stored with this test's cluster ID. Give the store the same one.
			setClusterId(dir, CLUSTER);
			var out = store.storeOperatorKeys(List.of(OperatorTestKeys.root(rootKey, 1, "", T0)));
			assertEquals(rootKey.keyId, out.state().current().rootKeyId());
			Path file = dir.resolve(OperatorTrustAnchor.FILE_NAME);
			assertTrue(Files.exists(file));
			if (dir.getFileSystem().supportedFileAttributeViews().contains("posix"))
				assertEquals(Set.of(PosixFilePermission.OWNER_READ, PosixFilePermission.OWNER_WRITE),
						Files.getPosixFilePermissions(file));
			assertTrue(store.operatorLocked());
			// R-5: a 0.7.0 binary can no longer open this data directory.
			assertEquals(3, readInt(dir, "SELECT min_reader_schema_version FROM cluster_meta WHERE id=1"));
			assertEquals(3, readInt(dir, "PRAGMA user_version"));
		}
	}

	@Test
	void anUnreadableTrustFileKeepsTheMachineLocked(
		@TempDir
		Path dir) throws Exception {
		try (var store = ReplicaSyncTest.open(dir)) {
			Files.writeString(dir.resolve(OperatorTrustAnchor.FILE_NAME), "{broken", StandardCharsets.UTF_8);
			assertTrue(store.operatorLocked());
		}
	}

	@Test
	void anEmptyKeyListFromTheHubLeavesAnEnrolledMachineLocked(
		@TempDir
		Path dir) throws Exception {
		// N-1: trust lives in the local file, not in what the Hub sends.
		try (var store = ReplicaSyncTest.open(dir)) {
			setClusterId(dir, CLUSTER);
			store.storeOperatorKeys(List.of(OperatorTestKeys.root(new Passkey("laptop"), 1, "", T0)));
		}
		Files.delete(dir.resolve("tigerteam.db"));
		for (String suffix : List.of("-wal", "-shm"))
			Files.deleteIfExists(dir.resolve("tigerteam.db" + suffix));
		try (var store = ReplicaSyncTest.open(dir)) {
			assertTrue(store.operatorLocked());
			assertEquals(new ArrayList<>(), store.operatorKeys());
		}
	}

	private static void setClusterId(Path dir, String id) throws Exception {
		try (var c = DriverManager.getConnection("jdbc:sqlite:" + dir.resolve("tigerteam.db"));
				var ps = c.prepareStatement("UPDATE cluster_meta SET cluster_id=? WHERE id=1")) {
			ps.setString(1, id);
			ps.executeUpdate();
		}
	}

	private static int readInt(Path dir, String sql) throws Exception {
		try (var c = DriverManager.getConnection("jdbc:sqlite:" + dir.resolve("tigerteam.db"));
				var st = c.createStatement();
				var rs = st.executeQuery(sql)) {
			assertTrue(rs.next());
			return rs.getInt(1);
		}
	}
}
