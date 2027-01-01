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
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.sql.Connection;
import java.sql.DriverManager;
import java.util.ArrayList;
import java.util.List;
import java.util.Set;

import org.junit.jupiter.api.Test;

import se.hirt.mcp.tigerteam.OperatorKeys.PairedOperatorKey;
import se.hirt.mcp.tigerteam.OperatorTestKeys.Passkey;
import se.hirt.mcp.tigerteam.OperatorTrustAnchor.Root;
import se.hirt.mcp.tigerteam.OperatorTrustAnchor.State;

/** #4638: a Hub keeps from a Spoke's key rows only what proves itself. */
class OperatorKeyPushTest {
	private static final String CLUSTER = OperatorTestKeys.CLUSTER;
	private static final long T0 = 1_798_677_727_000L;
	private static final long NOW = T0 + 99_000;

	private static State trusting(PairedOperatorKey root) {
		return new State(CLUSTER, new Root(root.keyId(), root.rootGeneration(), "t", OperatorTrustAnchor.LOCAL_ENROLL),
				null, List.of());
	}

	private static List<PairedOperatorKey> accept(
		List<PairedOperatorKey> stored, List<PairedOperatorKey> offered, State trust) {
		return OperatorKeyPush.acceptable(stored, offered, trust, CLUSTER, NOW);
	}

	private static List<String> ids(List<PairedOperatorKey> rows) {
		return rows.stream().map(PairedOperatorKey::keyId).toList();
	}

	@Test
	void aChildOfTheTrustedRootIsTakenEvenBeforeItsParent() {
		Passkey rootKey = new Passkey("laptop"), backup = new Passkey("backup"), phone = new Passkey("phone");
		var root = OperatorTestKeys.root(rootKey, 1, "", T0);
		var mid = OperatorTestKeys.child(backup, OperatorKeys.LEVEL_APPROVE, rootKey, 1, T0 + 1000);
		var leaf = OperatorTestKeys.child(phone, OperatorKeys.LEVEL_SIGN, backup, 1, T0 + 2000);
		var taken = accept(List.of(root), List.of(leaf, mid), trusting(root));
		assertEquals(List.of(mid.keyId(), leaf.keyId()), ids(taken));
		// Nothing new: nothing to add.
		assertEquals(List.of(), accept(List.of(root, mid, leaf), List.of(leaf, mid), trusting(root)));
	}

	@Test
	void aKeyOfAnotherRootAndASecondRootAreRefused() {
		Passkey rootKey = new Passkey("laptop"), intruder = new Passkey("intruder");
		var root = OperatorTestKeys.root(rootKey, 1, "", T0);
		var other = OperatorTestKeys.root(intruder, 1, "", T0 + 1);
		var otherChild = OperatorTestKeys.child(new Passkey("x"), OperatorKeys.LEVEL_SIGN, intruder, 1, T0 + 2);
		assertEquals(List.of(), accept(List.of(root), List.of(other, otherChild), trusting(root)));
		// #4082: a Hub that trusts no root does not take one from a Spoke either.
		assertEquals(List.of(), accept(List.of(), List.of(other), State.EMPTY));
	}

	@Test
	void aSignedRevocationIsTakenButAnUnsignedRecoveryOrAnAlteredRowIsNot() {
		Passkey rootKey = new Passkey("laptop"), phone = new Passkey("phone");
		var root = OperatorTestKeys.root(rootKey, 1, "", T0);
		var child = OperatorTestKeys.child(phone, OperatorKeys.LEVEL_SIGN, rootKey, 1, T0 + 1000);
		var revoked = OperatorTestKeys.revokeDevice(child, rootKey, T0 + 5000);
		var taken = accept(List.of(root, child), List.of(revoked), trusting(root));
		assertEquals(1, taken.size());
		assertEquals(T0 + 5000, taken.get(0).revokedMs());
		// A key that the Hub lacks arrives with its revocation.
		assertEquals(T0 + 5000, accept(List.of(root), List.of(revoked), trusting(root)).get(0).revokedMs());

		var recovery = child.revoked(T0 + 5000, OperatorKeys.OS_RECOVERY, "", "");
		assertEquals(List.of(), accept(List.of(root, child), List.of(recovery), trusting(root)));
		var recoveredRoot = root.revoked(T0 + 5000, OperatorKeys.OS_RECOVERY, "", "");
		assertEquals(List.of(), accept(List.of(root), List.of(recoveredRoot), trusting(root)));
		// The same revocation on a row with another grant: refused, the Hub keeps its own row.
		var forged = OperatorTestKeys.revokeDevice(
				OperatorTestKeys.child(new Passkey("other"), OperatorKeys.LEVEL_SIGN, rootKey, 1, T0 + 1000), rootKey,
				T0 + 5000);
		var renamed = new PairedOperatorKey(child.keyId(), forged.deviceId(), forged.deviceName(), forged.keyType(),
				forged.level(), forged.publicKeySpki(), forged.credentialId(), forged.rpId(), forged.rootGeneration(),
				forged.isRoot(), forged.parentKeyId(), forged.grantClaims(), forged.grantProof(), forged.createdMs(), 0,
				forged.revokedMs(), forged.revokedByKeyId(), forged.revocationClaims(), forged.revocationProof());
		assertEquals(List.of(), accept(List.of(root, child), List.of(renamed), trusting(root)));
	}

	@Test
	void aSignedResetBringsItsSuccessorAndTheSuccessorsChildren() {
		Passkey oldKey = new Passkey("old"), newKey = new Passkey("new"), phone = new Passkey("phone");
		var oldRoot = OperatorTestKeys.root(oldKey, 1, "", T0);
		var newRoot = OperatorTestKeys.root(newKey, 2, oldKey.keyId, T0 + 5000);
		var reset = OperatorTestKeys.reset(oldRoot, oldKey, newRoot.keyId(), T0 + 5000);
		var newChild = OperatorTestKeys.child(phone, OperatorKeys.LEVEL_SIGN, newKey, 2, T0 + 6000);
		var taken = accept(List.of(oldRoot), List.of(newChild, newRoot, reset), trusting(oldRoot));
		assertEquals(Set.of(oldRoot.keyId(), newRoot.keyId(), newChild.keyId()), Set.copyOf(ids(taken)));
		// Without the reset, the new root is just another root.
		assertEquals(List.of(), accept(List.of(oldRoot), List.of(newRoot, newChild), trusting(oldRoot)));
	}

	@Test
	void aStoredRevocationThatDoesNotCountGivesWayToTheSignedOne() throws Exception {
		Passkey rootKey = new Passkey("laptop"), phone = new Passkey("phone");
		var root = OperatorTestKeys.root(rootKey, 1, "", T0);
		var child = OperatorTestKeys.child(phone, OperatorKeys.LEVEL_SIGN, rootKey, 1, T0 + 1000);
		var revoked = OperatorTestKeys.revokeDevice(child, rootKey, T0 + 5000);
		var wrong = child.revoked(T0 + 4000, root.keyId(), revoked.revocationClaims(), child.grantProof());
		try (Connection db = DriverManager.getConnection("jdbc:sqlite::memory:")) {
			OperatorKeys.init(db);
			OperatorKeys.merge(db, List.of(root, wrong));
			// An import never stores a revocation that does not count, and heals one stored before.
			assertTrue(OperatorKeyPush.importRows(db, List.of(revoked), trusting(root), CLUSTER));
			assertEquals(List.of(root, revoked),
					OperatorKeys.all(db).stream().sorted((a, b) -> Boolean.compare(b.isRoot(), a.isRoot())).toList());
			// And a counting revocation is never replaced.
			assertTrue(!OperatorKeyPush.importRows(db, List.of(wrong), trusting(root), CLUSTER));
		}
	}

	@Test
	void theSpokeSendsOnlyWhatTheHubLacks() {
		Passkey rootKey = new Passkey("laptop");
		var root = OperatorTestKeys.root(rootKey, 1, "", T0);
		var a = OperatorTestKeys.child(new Passkey("a"), OperatorKeys.LEVEL_SIGN, rootKey, 1, T0 + 1000);
		var b = OperatorTestKeys.child(new Passkey("b"), OperatorKeys.LEVEL_SIGN, rootKey, 1, T0 + 2000);
		var bRevoked = OperatorTestKeys.revokeDevice(b, rootKey, T0 + 3000);
		List<PairedOperatorKey> mine = new ArrayList<>(List.of(root, a, bRevoked));
		assertEquals(List.of(a.keyId(), b.keyId()), ids(OperatorKeyPush.missingAt(mine, List.of(root, b))));
		assertEquals(List.of(), OperatorKeyPush.missingAt(mine, List.of(root, a, bRevoked)));
		// The Hub's revocation is never sent back as missing.
		assertEquals(List.of(), OperatorKeyPush.missingAt(List.of(root, b), List.of(root, bRevoked)));
		assertTrue(OperatorKeyPush.MAX_ROWS >= 64);
	}

	/** T-81 #1: the earliest revocation that counts wins, whichever side saw it first. */
	@Test
	void everyMachineKeepsTheEarliestRevocationThatCounts() throws Exception {
		Passkey rootKey = new Passkey("laptop"), phone = new Passkey("phone");
		var root = OperatorTestKeys.root(rootKey, 1, "", T0);
		var child = OperatorTestKeys.child(phone, OperatorKeys.LEVEL_SIGN, rootKey, 1, T0 + 1000);
		var at5 = OperatorTestKeys.revokeDevice(child, rootKey, T0 + 5000);
		var at9 = OperatorTestKeys.revokeDevice(child, rootKey, T0 + 9000);
		// Earlier, but its proof belongs to another revocation: it does not count.
		var at3 = child.revoked(T0 + 3000, root.keyId(), at5.revocationClaims(), at9.revocationProof());

		// The Spoke has the earlier one: it sends it, and the Hub takes and stores it.
		assertEquals(List.of(child.keyId()), ids(OperatorKeyPush.missingAt(List.of(root, at5), List.of(root, at9))));
		assertEquals(List.of(), OperatorKeyPush.missingAt(List.of(root, at9), List.of(root, at5)));
		assertEquals(List.of(at5), accept(List.of(root, at9), List.of(at5), trusting(root)));
		assertEquals(List.of(), accept(List.of(root, at5), List.of(at9), trusting(root)));
		assertEquals(List.of(), accept(List.of(root, at9), List.of(at3), trusting(root)));
		try (Connection hub = DriverManager.getConnection("jdbc:sqlite::memory:");
				Connection other = DriverManager.getConnection("jdbc:sqlite::memory:")) {
			OperatorKeys.init(hub);
			OperatorKeys.init(other);
			OperatorKeys.merge(hub, List.of(root, at9));
			OperatorKeys.merge(other, List.of(root, at5));
			assertTrue(OperatorKeyPush.storeAccepted(hub, accept(OperatorKeys.all(hub), List.of(at5), trusting(root))));
			assertEquals(OperatorKeys.digest(other), OperatorKeys.digest(hub));
		}

		// The import, in both directions, and with the earlier row that does not count.
		try (Connection later = DriverManager.getConnection("jdbc:sqlite::memory:");
				Connection earlier = DriverManager.getConnection("jdbc:sqlite::memory:")) {
			OperatorKeys.init(later);
			OperatorKeys.init(earlier);
			OperatorKeys.merge(later, List.of(root, at9));
			OperatorKeys.merge(earlier, List.of(root, at5));
			assertFalse(OperatorKeyPush.importRows(later, List.of(at3), trusting(root), CLUSTER));
			assertTrue(OperatorKeyPush.importRows(later, List.of(at5), trusting(root), CLUSTER));
			assertFalse(OperatorKeyPush.importRows(earlier, List.of(at9), trusting(root), CLUSTER));
			assertFalse(OperatorKeyPush.importRows(earlier, List.of(at3), trusting(root), CLUSTER));
			assertEquals(OperatorKeys.digest(earlier), OperatorKeys.digest(later));
			assertEquals(List.of(root, at5), OperatorKeys.all(later).stream()
					.sorted((a, b) -> Boolean.compare(b.isRoot(), a.isRoot())).toList());
		}

		// At the same time, the smaller evidence; a root keeps its first revocation, the signed reset.
		var same = child.revoked(at5.revokedMs(), at9.revokedByKeyId(), at9.revocationClaims(), at9.revocationProof());
		assertTrue(OperatorKeyPush.revokedEarlier(same, at5) != OperatorKeyPush.revokedEarlier(at5, same));
		var resetEarly = OperatorTestKeys.reset(root, rootKey, "a".repeat(64), T0 + 5000);
		var resetLate = OperatorTestKeys.reset(root, rootKey, "b".repeat(64), T0 + 9000);
		assertFalse(OperatorKeyPush.replaces(resetEarly, resetLate));
		assertTrue(OperatorKeyPush.replaces(resetEarly, root));
	}

	private static OperatorKeyPush.Reply took(List<PairedOperatorKey> page, List<PairedOperatorKey> taken) {
		return new OperatorKeyPush.Reply(page.size(), taken.size(), "d", ids(taken));
	}

	/**
	 * T-81 #2: more rows than one page all reach the Hub, and a refused page is not sent in a loop.
	 */
	@Test
	void everyRowReachesTheHubInPagesAndARefusedPageIsNotRepeated() {
		Passkey rootKey = new Passkey("laptop");
		var root = OperatorTestKeys.root(rootKey, 1, "", T0);
		List<PairedOperatorKey> mine = new ArrayList<>(List.of(root));
		for (int i = 0; i <= OperatorKeyPush.MAX_ROWS; i++)
			mine.add(OperatorTestKeys.child(new Passkey("k" + i), OperatorKeys.LEVEL_SIGN, rootKey, 1, T0 + 1000 + i));
		// One of them is revoked: a revocation must not be the row that never arrives.
		mine.set(1, OperatorTestKeys.revokeDevice(mine.get(1), rootKey, T0 + 5000));
		String local = OperatorKeys.digest(mine);

		var pager = new OperatorKeyPush.Pager();
		List<PairedOperatorKey> hubRows = new ArrayList<>(List.of(root));
		var page = pager.next("hub@1", OperatorKeyPush.missingAt(mine, hubRows), local, OperatorKeys.digest(hubRows));
		assertEquals(OperatorKeyPush.MAX_ROWS, page.size());
		assertTrue(page.stream().allMatch(k -> k.revokedMs() == null), "active keys first");
		// The same state again: nothing is sent twice.
		assertEquals(List.of(),
				pager.next("hub@1", OperatorKeyPush.missingAt(mine, hubRows), local, OperatorKeys.digest(hubRows)));
		pager.answered("hub@1", page, took(page, page));
		hubRows.addAll(page);
		var rest = pager.next("hub@1", OperatorKeyPush.missingAt(mine, hubRows), local, OperatorKeys.digest(hubRows));
		assertEquals(1, rest.size());
		assertTrue(rest.get(0).revokedMs() != null);
		pager.answered("hub@1", rest, took(rest, rest));
		hubRows.add(rest.get(0));
		assertEquals(List.of(), OperatorKeyPush.missingAt(mine, hubRows));

		// A Hub that refuses the first page: the remaining row follows at once, then nothing more.
		var refusing = new OperatorKeyPush.Pager();
		List<PairedOperatorKey> bare = List.of(root);
		String bareDigest = OperatorKeys.digest(bare);
		var first = refusing.next("hub@2", OperatorKeyPush.missingAt(mine, bare), local, bareDigest);
		refusing.answered("hub@2", first, took(first, List.of()));
		var second = refusing.next("hub@2", OperatorKeyPush.missingAt(mine, bare), local, bareDigest);
		assertEquals(1, second.size());
		assertFalse(ids(first).contains(second.get(0).keyId()));
		refusing.answered("hub@2", second, took(second, List.of()));
		for (int i = 0; i < 3; i++)
			assertEquals(List.of(), refusing.next("hub@2", OperatorKeyPush.missingAt(mine, bare), local, bareDigest));
		// Once the Hub's rows change, the refused rows may fit and are offered again.
		var changed = List.of(root, mine.get(2));
		assertEquals(OperatorKeyPush.MAX_ROWS, refusing
				.next("hub@2", OperatorKeyPush.missingAt(mine, changed), local, OperatorKeys.digest(changed)).size());
		// A failed send goes out again with the next delta.
		var failing = new OperatorKeyPush.Pager();
		var sent = failing.next("hub@3", OperatorKeyPush.missingAt(mine, bare), local, bareDigest);
		failing.failed("hub@3");
		assertEquals(sent, failing.next("hub@3", OperatorKeyPush.missingAt(mine, bare), local, bareDigest));
	}
}
