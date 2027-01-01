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

import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.sql.DriverManager;
import java.util.List;
import java.util.Map;
import java.util.UUID;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import se.hirt.mcp.tigerteam.OperatorKeys.PairedOperatorKey;
import se.hirt.mcp.tigerteam.OperatorTestKeys.Passkey;
import se.hirt.mcp.tigerteam.TigerTeamModel.ChannelEvent;
import se.hirt.mcp.tigerteam.TigerTeamStore.OperatorRefusal;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.ObjectMapper;
import tools.jackson.databind.node.ObjectNode;

/** TT-12c §2.4.2: signed operator requests, in one transaction on the Hub. */
class OperatorCommandDispatcherTest {
	private static final String CLUSTER = OperatorTestKeys.CLUSTER;
	private static final ObjectMapper JSON = new ObjectMapper();
	private static final OperatorProofs.Origin LIVE = OperatorProofs.Origin.live(8089);

	/** A store with a root, a paired APPROVE phone and a SIGN laptop key, and a channel. */
	private static final class Cluster {
		final TigerTeamStore store;
		final Path dir;
		final Passkey root = new Passkey("desk"), phone = new Passkey("phone"), signer = new Passkey("laptop");
		/** Not final: a test may give it the Hub's waiting passkeys. */
		OperatorCommandDispatcher dispatcher;

		Cluster(TigerTeamStore store, Path dir) throws Exception {
			this.store = store;
			this.dir = dir;
			long t = System.currentTimeMillis() - 60_000;
			setClusterId(dir);
			store.createChannel("team", "", "operator", "plan");
			var row = OperatorTestKeys.root(root, 1, "", t);
			store.enrollOperatorRoot(row,
					OperatorEnrollment.operatorProof(row.grantClaims(), JSON.readTree(row.grantProof())), conn -> {
					});
			insert(dir, OperatorTestKeys.child(phone, OperatorKeys.LEVEL_APPROVE, root, 1, t + 1000));
			insert(dir, OperatorTestKeys.child(signer, OperatorKeys.LEVEL_SIGN, root, 1, t + 2000));
			dispatcher = new OperatorCommandDispatcher(store, System::currentTimeMillis);
		}

		ObjectNode claims(Passkey key, String action, String channel) {
			ObjectNode c = OperatorTestKeys.common(key.keyId, action, System.currentTimeMillis());
			c.put("channel", channel);
			return c;
		}

		ObjectNode request(Passkey key, ObjectNode claims, ObjectNode payload) {
			byte[] bytes = OperatorTestKeys.bytes(claims);
			ObjectNode r = JSON.createObjectNode();
			r.put("claims", OperatorProofs.b64u(bytes));
			r.set("proof", key.proveClaims(bytes));
			if (payload != null)
				r.set("payload", payload);
			return r;
		}

		OperatorCommandDispatcher.Outcome run(JsonNode request) throws OperatorRefusal {
			return dispatcher.execute(request, LIVE);
		}

		String readAs(ChannelEvent e) {
			var snapshot = new OperatorIdentity.Snapshot("1", CLUSTER, OperatorKeyChain.lookup(store.operatorKeys()),
					OperatorTrustAnchor.read(dir),
					id -> new OperatorIdentity.Name(OperatorIdentity.NameState.VALID, "", ""));
			return (String) new OperatorIdentity(() -> snapshot, new OperatorVerificationCache<>()).project(e, true)
					.details().get("operatorVerification");
		}

		List<ChannelEvent> events(String channel) {
			return store.pollEvents(channel, 0, 500, null, null);
		}

		PairedOperatorKey key(Passkey p) {
			return store.operatorKeys().stream().filter(k -> k.keyId().equals(p.keyId)).findFirst().orElseThrow();
		}
	}

	private static ObjectNode message(Cluster cl, Passkey key, String body) {
		ObjectNode c = cl.claims(key, "postMessage", "team");
		c.put("kind", "DIRECTIVE");
		c.put("subject", "Plan");
		c.put("bodySha256", sha(body));
		c.put("replyToSeq", 0);
		c.put("broadcast", false);
		c.putArray("mentions");
		return c;
	}

	private static ObjectNode payload(String field, String text) {
		ObjectNode p = JSON.createObjectNode();
		p.put(field, text);
		return p;
	}

	@Test
	void aSignedMessageIsStoredOnceAsSignedAndReadsBackVerified(
		@TempDir
		Path dir) throws Exception {
		try (var store = open(dir)) {
			var cl = new Cluster(store, dir);
			var claims = message(cl, cl.signer, "Ship it");
			var request = cl.request(cl.signer, claims, payload("body", "Ship it"));
			int before = cl.events("team").size();

			var done = cl.run(request);
			assertFalse(done.replayed());
			var event = (ChannelEvent) done.result();
			assertEquals("Ship it", event.details().get("body"));
			assertNotNull(event.details().get(OperatorEventMatcher.PROOF));
			assertEquals(OperatorEventMatcher.VERIFIED, cl.readAs(cl.events("team").getLast()));
			assertTrue(cl.key(cl.signer).lastUsedMs() > 0);

			// A lost answer: the same request again gives the same event, and writes nothing.
			var again = cl.run(request);
			assertTrue(again.replayed());
			assertEquals(event.seq(), ((ChannelEvent) again.result()).seq());
			assertEquals(before + 1, cl.events("team").size());

			// The same request ID with other claims.
			var other = message(cl, cl.signer, "Other");
			other.put("requestId", claims.get("requestId").asString());
			var conflict = assertThrows(OperatorRefusal.class,
					() -> cl.run(cl.request(cl.signer, other, payload("body", "Other"))));
			assertEquals(409, conflict.status);
			assertEquals(before + 1, cl.events("team").size());
		}
	}

	/**
	 * #5305: a lost answer, then the operator's name changes. The copy is answered from its
	 * receipt, so the app's new request after a {@code 409 stale_name} cannot post the message
	 * twice.
	 */
	@Test
	void aReceiptAnswersBeforeTheNameIsChecked(
		@TempDir
		Path dir) throws Exception {
		try (var store = open(dir)) {
			var cl = new Cluster(store, dir);
			var first = (ChannelEvent) cl
					.run(cl.request(cl.signer, message(cl, cl.signer, "Once"), payload("body", "Once"))).result();
			// Accepted while the name was name-1; that name is gone now (this server knows none yet).
			var claims = message(cl, cl.signer, "Once");
			claims.put("nameId", "name-1");
			var request = cl.request(cl.signer, claims, payload("body", "Once"));
			String sha = OperatorProofs.sha256Hex(OperatorEnrollment.signed(request, "request").claimsBytes());
			store.signedWrite((conn, emitted) -> {
				TigerTeamStore.recordSignedReceiptInTx(conn, claims.get("requestId").asString(), "postMessage", sha,
						"team", Long.toString(first.seq()), first.seq(), System.currentTimeMillis());
				return null;
			});
			int before = cl.events("team").size();

			var again = cl.run(request);
			assertTrue(again.replayed());
			assertEquals(first.seq(), ((ChannelEvent) again.result()).seq());
			assertEquals(before, cl.events("team").size());

			// Without a receipt the same name is refused.
			var fresh = message(cl, cl.signer, "Twice");
			fresh.put("nameId", "name-1");
			var stale = assertThrows(OperatorRefusal.class,
					() -> cl.run(cl.request(cl.signer, fresh, payload("body", "Twice"))));
			assertEquals("stale_name", stale.code);
			assertEquals(before, cl.events("team").size());
		}
	}

	@Test
	void everyCheckComesBeforeTheReceiptAndARefusalChangesNothing(
		@TempDir
		Path dir) throws Exception {
		try (var store = open(dir)) {
			var cl = new Cluster(store, dir);
			var claims = message(cl, cl.signer, "Hi");
			var good = cl.request(cl.signer, claims, payload("body", "Hi"));
			cl.run(good);
			int count = cl.events("team").size();
			long used = cl.key(cl.signer).lastUsedMs();

			// Signed by another key than the claims name: refused before the receipt is found.
			var forged = cl.request(cl.phone, claims, payload("body", "Hi"));
			assertEquals(401, assertThrows(OperatorRefusal.class, () -> cl.run(forged)).status);

			// The payload is not what was signed.
			var changed = cl.request(cl.signer, message(cl, cl.signer, "Hi"), payload("body", "Bye"));
			assertEquals(422, assertThrows(OperatorRefusal.class, () -> cl.run(changed)).status);

			// The server would trim the subject: refused, not stored otherwise.
			var spaced = message(cl, cl.signer, "Hi");
			spaced.put("subject", "Plan ");
			assertEquals(422, assertThrows(OperatorRefusal.class,
					() -> cl.run(cl.request(cl.signer, spaced, payload("body", "Hi")))).status);

			// A kind as the server would write it, not as it was signed.
			var lower = message(cl, cl.signer, "Hi");
			lower.put("kind", "directive");
			assertEquals(400, assertThrows(OperatorRefusal.class,
					() -> cl.run(cl.request(cl.signer, lower, payload("body", "Hi")))).status);

			// A SIGN key cannot approve; a session never revokes.
			var revoke = cl.claims(cl.signer, "revokeDevice", "");
			revoke.put("deviceId", cl.phone.deviceId);
			revoke.put("reason", "lost");
			assertEquals(403,
					assertThrows(OperatorRefusal.class, () -> cl.run(cl.request(cl.signer, revoke, null))).status);
			var bySession = cl.claims(cl.root, "revokeDevice", "");
			bySession.put("deviceId", cl.phone.deviceId);
			bySession.put("reason", "lost");
			ObjectNode session = JSON.createObjectNode();
			session.put("claims", OperatorProofs.b64u(OperatorTestKeys.bytes(bySession)));
			session.putObject("proof").put("v", 1).put("type", "session");
			var touch = assertThrows(OperatorRefusal.class, () -> cl.run(session));
			assertEquals("fresh_touch_required", touch.code);

			// Another cluster, an old request, a name this server does not have.
			var foreign = message(cl, cl.signer, "Hi");
			foreign.put("clusterId", UUID.randomUUID().toString());
			assertEquals(400, assertThrows(OperatorRefusal.class,
					() -> cl.run(cl.request(cl.signer, foreign, payload("body", "Hi")))).status);
			var old = message(cl, cl.signer, "Hi");
			old.put("ts", System.currentTimeMillis() - 400_000);
			assertEquals("clock_skew", assertThrows(OperatorRefusal.class,
					() -> cl.run(cl.request(cl.signer, old, payload("body", "Hi")))).code);
			var named = message(cl, cl.signer, "Hi");
			named.put("nameId", "a".repeat(64));
			assertEquals("stale_name", assertThrows(OperatorRefusal.class,
					() -> cl.run(cl.request(cl.signer, named, payload("body", "Hi")))).code);

			// An unknown action.
			var unknown = cl.claims(cl.signer, "task.delete", "team");
			assertEquals("unknown_action",
					assertThrows(OperatorRefusal.class, () -> cl.run(cl.request(cl.signer, unknown, null))).code);

			assertEquals(count, cl.events("team").size());
			assertEquals(used, cl.key(cl.signer).lastUsedMs());
		}
	}

	@Test
	void documentsChannelsAndLocksAreSignedAsTheyAreStored(
		@TempDir
		Path dir) throws Exception {
		try (var store = open(dir)) {
			var cl = new Cluster(store, dir);
			var doc = cl.claims(cl.signer, "writeDocument", "team");
			doc.put("docName", "notes.md");
			doc.put("contentSha256", sha("# Notes\n"));
			doc.putNull("expectedVersion");
			doc.put("summary", "First notes");
			doc.put("coordinatorAccess", "");
			doc.put("collaboratorAccess", "");
			var written = cl.run(cl.request(cl.signer, doc, payload("content", "# Notes\n")));
			assertEquals(1L, ((TigerTeamModel.DocumentSummary) written.result()).version());
			assertEquals(OperatorEventMatcher.VERIFIED, cl.readAs(cl.events("team").getLast()));
			var replayed = cl.run(cl.request(cl.signer, doc, payload("content", "# Notes\n")));
			assertTrue(replayed.replayed());
			assertEquals(1L, ((TigerTeamModel.DocumentSummary) replayed.result()).version());

			var channel = cl.claims(cl.signer, "createChannel", "launch");
			channel.put("description", "Launch work");
			channel.put("initialPlanSha256", sha("# Launch\n"));
			cl.run(cl.request(cl.signer, channel, payload("initialPlan", "# Launch\n")));
			var created = cl.events("launch");
			assertEquals(2, created.size());
			for (var e : created)
				assertEquals(OperatorEventMatcher.VERIFIED, cl.readAs(e), e.type().name());
			// The channel is there now: a new request to create it is refused.
			var twice = cl.claims(cl.signer, "createChannel", "launch");
			twice.put("description", "Launch work");
			twice.put("initialPlanSha256", sha("# Launch\n"));
			assertEquals(409, assertThrows(OperatorRefusal.class,
					() -> cl.run(cl.request(cl.signer, twice, payload("initialPlan", "# Launch\n")))).status);

			store.joinChannel("team", "worker", "Worker", "codex", null, null, "COLLABORATOR", false, "");
			store.acquireLock("team", "worker", "build:x", 60, "build");
			var force = cl.claims(cl.signer, "forceReleaseLock", "team");
			force.put("lockKey", "build:x");
			force.put("reason", "stuck");
			var released = cl.run(cl.request(cl.signer, force, null));
			var result = (TigerTeamModel.LockResult) released.result();
			assertTrue(result.released());
			assertEquals("build:x", result.lock().lockKey());
			var lockEvent = cl.events("team").getLast();
			assertEquals(TigerTeamModel.EventType.LOCK_RELEASED, lockEvent.type());
			assertEquals(OperatorEventMatcher.VERIFIED, cl.readAs(lockEvent));
			// A lost answer: the same LockResult, from the release event.
			var again = (TigerTeamModel.LockResult) cl.run(cl.request(cl.signer, force, null)).result();
			assertTrue(again.released() && again.replayed());
			assertEquals("build:x", again.lock().lockKey());
			assertEquals("worker", again.lock().ownerAgentId());

			// No lock: 200 with nothing released, also when sent again.
			var none = cl.claims(cl.signer, "forceReleaseLock", "team");
			none.put("lockKey", "build:gone");
			none.put("reason", "");
			var nothing = (TigerTeamModel.LockResult) cl.run(cl.request(cl.signer, none, null)).result();
			assertFalse(nothing.released());
			assertNull(nothing.lock());
			var nothingAgain = (TigerTeamModel.LockResult) cl.run(cl.request(cl.signer, none, null)).result();
			assertFalse(nothingAgain.released());
			assertTrue(nothingAgain.replayed());
		}
	}

	private static ObjectNode writeClaims(Cluster cl, String content, Long expectedVersion) {
		var doc = cl.claims(cl.signer, "writeDocument", "team");
		doc.put("docName", "notes.md");
		doc.put("contentSha256", sha(content));
		if (expectedVersion == null)
			doc.putNull("expectedVersion");
		else
			doc.put("expectedVersion", expectedVersion);
		doc.put("summary", "Notes");
		doc.put("coordinatorAccess", "");
		doc.put("collaboratorAccess", "");
		return doc;
	}

	/**
	 * T-113: a copy of a signed write answers with the revision that it made, or with a refusal. It
	 * never answers with another document at the same path, and it never writes again.
	 */
	@Test
	void aCopyOfASignedWriteNeverAnswersForAnotherDocument(
		@TempDir
		Path dir) throws Exception {
		try (var store = open(dir)) {
			var cl = new Cluster(store, dir);
			var first = writeClaims(cl, "First", null);
			var a = cl.request(cl.signer, first, payload("content", "First"));
			var written = (TigerTeamModel.DocumentSummary) cl.run(a).result();
			assertEquals(1L, written.version());
			assertEquals(sha("First"), written.sha256());

			// A later ordinary edit: the copy still answers with its own revision.
			var edit = writeClaims(cl, "Second", 1L);
			assertEquals(2L, ((TigerTeamModel.DocumentSummary) cl
					.run(cl.request(cl.signer, edit, payload("content", "Second"))).result()).version());
			var copy = cl.run(a);
			assertTrue(copy.replayed());
			var old = (TigerTeamModel.DocumentSummary) copy.result();
			assertEquals(1L, old.version());
			assertEquals(sha("First"), old.sha256());

			// Removed: the result is gone, and nothing is written.
			store.deleteDocument("team", "notes.md", TigerTeamModel.OPERATOR_ACTOR);
			int events = cl.events("team").size();
			var gone = assertThrows(OperatorRefusal.class, () -> cl.run(a));
			assertEquals(409, gone.status);
			assertEquals("result_unavailable", gone.code);
			assertEquals(events, cl.events("team").size());

			// Written again at the same path, again at version 1: still not the signed document.
			var replacement = writeClaims(cl, "Replacement", null);
			assertEquals(1L,
					((TigerTeamModel.DocumentSummary) cl
							.run(cl.request(cl.signer, replacement, payload("content", "Replacement"))).result())
							.version());
			events = cl.events("team").size();
			var other = assertThrows(OperatorRefusal.class, () -> cl.run(a));
			assertEquals("result_unavailable", other.code);
			assertEquals(events, cl.events("team").size());
			assertEquals(sha("Replacement"),
					store.readDocument("team", "notes.md", TigerTeamModel.OPERATOR_ACTOR, null).summary().sha256());

			// T-139: the same text again at version 1, but with other access: still another document.
			store.deleteDocument("team", "notes.md", TigerTeamModel.OPERATOR_ACTOR);
			var same = writeClaims(cl, "First", null);
			same.put("collaboratorAccess", "NONE");
			var sameDoc = (TigerTeamModel.DocumentSummary) cl
					.run(cl.request(cl.signer, same, payload("content", "First"))).result();
			assertEquals(1L, sameDoc.version());
			assertEquals(sha("First"), sameDoc.sha256());
			assertEquals(TigerTeamModel.AccessLevel.NONE, sameDoc.acl().collaboratorAccess());
			events = cl.events("team").size();
			assertEquals("result_unavailable", assertThrows(OperatorRefusal.class, () -> cl.run(a)).code);
			assertEquals(events, cl.events("team").size());
		}
	}

	/** B3 (#5344): an optional text that the operator left empty is signed and stored as "". */
	@Test
	void emptyOptionalTextsAreStoredAsSigned(
		@TempDir
		Path dir) throws Exception {
		try (var store = open(dir)) {
			var cl = new Cluster(store, dir);
			var channel = cl.claims(cl.signer, "createChannel", "quiet");
			channel.put("description", "");
			channel.put("initialPlanSha256", sha("# Quiet\n"));
			cl.run(cl.request(cl.signer, channel, payload("initialPlan", "# Quiet\n")));
			assertEquals("", store.listChannels().stream().filter(s -> s.name().equals("quiet")).findFirst()
					.orElseThrow().description());
			for (var e : cl.events("quiet"))
				assertEquals(OperatorEventMatcher.VERIFIED, cl.readAs(e), e.type().name());

			var doc = cl.claims(cl.signer, "writeDocument", "quiet");
			doc.put("docName", "notes.md");
			doc.put("contentSha256", sha("x"));
			doc.putNull("expectedVersion");
			doc.put("summary", "");
			doc.put("coordinatorAccess", "");
			doc.put("collaboratorAccess", "");
			cl.run(cl.request(cl.signer, doc, payload("content", "x")));
			var written = cl.events("quiet").getLast();
			assertEquals("", written.details().get("summary"));
			assertEquals(OperatorEventMatcher.VERIFIED, cl.readAs(written));

			// Spaces around a text would still be stored differently.
			var spaced = cl.claims(cl.signer, "writeDocument", "quiet");
			spaced.put("docName", "notes.md");
			spaced.put("contentSha256", sha("y"));
			spaced.put("expectedVersion", 1);
			spaced.put("summary", " ");
			spaced.put("coordinatorAccess", "");
			spaced.put("collaboratorAccess", "");
			assertEquals("not_as_signed", assertThrows(OperatorRefusal.class,
					() -> cl.run(cl.request(cl.signer, spaced, payload("content", "y")))).code);
		}
	}

	@Test
	void aDeviceIsRevokedWithItsSignedRequestButNeverTheRootsOrTheLastApprover(
		@TempDir
		Path dir) throws Exception {
		try (var store = open(dir)) {
			var cl = new Cluster(store, dir);
			var revoke = cl.claims(cl.root, "revokeDevice", "");
			revoke.put("deviceId", cl.phone.deviceId);
			revoke.put("reason", "lost");
			// Signed half a minute ago: the key ends when it was signed, not when it arrived.
			long ts = System.currentTimeMillis() - 30_000;
			revoke.put("ts", ts);
			var request = cl.request(cl.root, revoke, null);
			var done = cl.run(request);
			assertEquals(List.of(cl.phone.keyId), ((Map<?, ?>) done.result()).get("revokedKeyIds"));
			// A lost answer names the same keys.
			var replayed = cl.run(request);
			assertTrue(replayed.replayed());
			assertEquals(List.of(cl.phone.keyId), ((Map<?, ?>) replayed.result()).get("revokedKeyIds"));

			var phone = cl.key(cl.phone);
			assertEquals(ts, phone.revokedMs());
			assertEquals(cl.root.keyId, phone.revokedByKeyId());
			// Every machine that gets the row counts this revocation.
			var chain = new OperatorKeyChain(OperatorKeyChain.lookup(store.operatorKeys()), CLUSTER,
					OperatorTrustAnchor.read(dir));
			assertTrue(chain.revocationCounts(phone));
			var event = cl.events("team").getLast();
			assertEquals(TigerTeamStore.DEVICE_REVOKED, event.details().get("eventType"));
			assertEquals(OperatorEventMatcher.VERIFIED, cl.readAs(event));

			// The revoked phone can sign nothing more.
			var late = message(cl, cl.phone, "Still here");
			assertEquals(403, assertThrows(OperatorRefusal.class,
					() -> cl.run(cl.request(cl.phone, late, payload("body", "Still here")))).status);

			// The root's device ends only with a reset.
			var rootDevice = cl.claims(cl.root, "revokeDevice", "");
			rootDevice.put("deviceId", cl.root.deviceId);
			rootDevice.put("reason", "oops");
			assertEquals("root_device",
					assertThrows(OperatorRefusal.class, () -> cl.run(cl.request(cl.root, rootDevice, null))).code);
			var again = cl.claims(cl.root, "revokeDevice", "");
			again.put("deviceId", cl.phone.deviceId);
			again.put("reason", "lost");
			assertEquals("already_revoked",
					assertThrows(OperatorRefusal.class, () -> cl.run(cl.request(cl.root, again, null))).code);
			assertTrue(cl.key(cl.root).active());
			assertTrue(cl.key(cl.signer).active());
		}
	}

	/** c1d-2a: the member actions need APPROVE, and each event reads back as signed. */
	@Test
	void theMemberActionsAreSignedByTheCreatorAndStoredAsSigned(
		@TempDir
		Path dir) throws Exception {
		try (var store = open(dir)) {
			var cl = new Cluster(store, dir);
			store.joinChannel("team", "worker", "Worker", "codex", "", "", null, true, "", "node", false);
			store.joinChannel("team", "other", "Other", "codex", "", "", null, true, "", "node", false);
			// T-10 #4: with a Creator key, even a vacant seat is the Creator's to give.
			assertThrows(SecurityException.class, () -> store.setCoordinator("team", "other", "other", null));

			var seat = cl.claims(cl.phone, "setCoordinator", "team");
			seat.put("agentId", "worker");
			seat.put("reason", "");
			// A SIGN key cannot choose the coordinator.
			var weak = cl.claims(cl.signer, "setCoordinator", "team");
			weak.put("agentId", "worker");
			weak.put("reason", "");
			assertEquals("insufficient_level",
					assertThrows(OperatorRefusal.class, () -> cl.run(cl.request(cl.signer, weak, null))).code);
			var chosen = cl.run(cl.request(cl.phone, seat, null));
			assertEquals("worker", ((TigerTeamModel.ChannelState) chosen.result()).channel().coordinatorId());
			allVerified(cl, "team");
			assertTrue(cl.run(cl.request(cl.phone, seat, null)).replayed());
			// The coordinator may hand the seat on; nobody else takes it.
			assertThrows(SecurityException.class, () -> store.setCoordinator("team", "other", "other", null));
			store.setCoordinator("team", "other", "worker", "handover");
			assertEquals("other", store.getChannelState("team", null, 0).channel().coordinatorId());

			// Reset the session of a member that is still in the channel.
			var reset = cl.claims(cl.phone, "resetSession", "team");
			reset.put("agentId", "worker");
			reset.put("reason", "lost token");
			var member = (TigerTeamModel.ChannelMember) cl.run(cl.request(cl.phone, reset, null)).result();
			assertEquals(TigerTeamModel.AgentPresence.OFFLINE, member.presence());
			allVerified(cl, "team");

			// Remove it, offline now, then release its name.
			String guid = memberOf(store, "worker").agentGuid();
			var remove = cl.claims(cl.phone, "removeMember", "team");
			remove.put("agentId", "worker");
			remove.put("expectedAgentGuid", guid);
			remove.put("reason", "");
			var left = (ChannelEvent) cl.run(cl.request(cl.phone, remove, null)).result();
			assertEquals(TigerTeamModel.EventType.MEMBER_LEFT, left.type());
			allVerified(cl, "team");
			assertEquals(left.seq(), ((ChannelEvent) cl.run(cl.request(cl.phone, remove, null)).result()).seq());

			store.joinChannel("team", "gone", "Gone", "codex", "", "", null, true, "", "node", false);
			store.markAgentOffline("team", "gone", "node", "test", System.currentTimeMillis());
			store.removeOfflineAgent("team", "gone", "operator", null, "away", null);
			String reservedGuid = store.listReservedMembers("team").stream().filter(r -> r.agentId().equals("gone"))
					.findFirst().orElseThrow().agentGuid();
			var resetRemoved = cl.claims(cl.phone, "resetSession", "team");
			resetRemoved.put("agentId", "gone");
			resetRemoved.put("reason", "");
			assertEquals("unknown_member",
					assertThrows(OperatorRefusal.class, () -> cl.run(cl.request(cl.phone, resetRemoved, null))).code);
			var release = cl.claims(cl.phone, "releaseName", "team");
			release.put("agentId", "gone");
			release.put("expectedAgentGuid", reservedGuid);
			release.put("reason", "done");
			var released = (TigerTeamModel.ChannelMember) cl.run(cl.request(cl.phone, release, null)).result();
			assertEquals("gone", released.agentId());
			assertTrue(store.listReservedMembers("team").stream().noneMatch(r -> r.agentId().equals("gone")));
			allVerified(cl, "team");
			assertEquals("gone",
					((TigerTeamModel.ChannelMember) cl.run(cl.request(cl.phone, release, null)).result()).agentId());

			// A name spelled otherwise would be stored otherwise.
			var spelled = cl.claims(cl.phone, "resetSession", "team");
			spelled.put("agentId", "other ");
			spelled.put("reason", "");
			assertEquals("not_as_signed",
					assertThrows(OperatorRefusal.class, () -> cl.run(cl.request(cl.phone, spelled, null))).code);
		}
	}

	/**
	 * T-115: a copy of a signed resetSession answers with the member it reset. Once that member is
	 * removed, or its name belongs to a new member, the copy is refused and changes nothing.
	 */
	@Test
	void aCopyOfAResetSessionAnswersOnlyForTheMemberItReset(
		@TempDir
		Path dir) throws Exception {
		try (var store = open(dir)) {
			var cl = new Cluster(store, dir);
			store.joinChannel("team", "worker", "Worker", "codex", "", "", null, true, "", "node", false);
			var reset = cl.claims(cl.phone, "resetSession", "team");
			reset.put("agentId", "worker");
			reset.put("reason", "lost token");
			var a = cl.request(cl.phone, reset, null);
			assertEquals("worker", ((TigerTeamModel.ChannelMember) cl.run(a).result()).agentId());
			var copy = cl.run(a);
			assertTrue(copy.replayed());
			assertEquals("worker", ((TigerTeamModel.ChannelMember) copy.result()).agentId());

			// Removed: nothing to answer with, and nothing is done again.
			var remove = cl.claims(cl.phone, "removeMember", "team");
			remove.put("agentId", "worker");
			remove.put("expectedAgentGuid", memberOf(store, "worker").agentGuid());
			remove.put("reason", "");
			cl.run(cl.request(cl.phone, remove, null));
			int events = cl.events("team").size();
			var gone = assertThrows(OperatorRefusal.class, () -> cl.run(a));
			assertEquals(409, gone.status);
			assertEquals("result_unavailable", gone.code);
			assertEquals(events, cl.events("team").size());

			// A new member takes the name: still not the member that was reset.
			Thread.sleep(5);
			store.joinChannel("team", "worker", "Worker again", "codex", "", "", null, true, "", "node", false);
			events = cl.events("team").size();
			assertEquals("result_unavailable", assertThrows(OperatorRefusal.class, () -> cl.run(a)).code);
			assertEquals(events, cl.events("team").size());
			assertEquals(TigerTeamModel.AgentPresence.ONLINE, memberOf(store, "worker").presence());
		}
	}

	private static ObjectNode naming(Cluster cl, Passkey key, long gen, String name, String alias, String nameId) {
		ObjectNode c = cl.claims(key, "setOperatorName", "");
		c.put("nameId", nameId);
		c.put("gen", gen);
		c.put("name", name);
		c.put("alias", alias);
		return c;
	}

	private static OperatorRefusal refused(Cluster cl, Passkey key, ObjectNode claims, ObjectNode payload) {
		return assertThrows(OperatorRefusal.class, () -> cl.run(cl.request(key, claims, payload)));
	}

	/** TT-12d §2.2, §2.4. */
	@Test
	void theOperatorsNameIsSignedAndEveryRequestNamesTheCurrentOne(
		@TempDir
		Path dir) throws Exception {
		try (var store = open(dir)) {
			var cl = new Cluster(store, dir);
			store.createChannel("second", "", "operator", "plan");
			store.joinChannel("team", "worker", "Worker Bee", "codex", "", "", null, true, "", "node", false);
			var early = cl.request(cl.signer, message(cl, cl.signer, "Early"), payload("body", "Early"));
			long earlySeq = ((ChannelEvent) cl.run(early).result()).seq();
			int before = cl.events("team").size();

			assertEquals("insufficient_level",
					refused(cl, cl.signer, naming(cl, cl.signer, 1, "Marcus", "marcus", ""), null).code);
			assertEquals("bad_request",
					refused(cl, cl.phone, naming(cl, cl.phone, 1, "Marcus ", "marcus", ""), null).code);
			assertEquals("stale_name",
					refused(cl, cl.phone, naming(cl, cl.phone, 2, "Marcus", "marcus", ""), null).code);
			var taken = refused(cl, cl.phone, naming(cl, cl.phone, 1, "WORKER bee", "marcus", ""), null);
			assertEquals("name_taken", taken.code);
			var conflict = (OperatorNames.Conflict) ((List<?>) ((Map<?, ?>) taken.details).get("conflicts")).getFirst();
			assertEquals("worker", conflict.agentId());
			assertEquals(before, cl.events("team").size());
			assertNull(store.operatorName());

			var set = cl.request(cl.phone, naming(cl, cl.phone, 1, "Marcus", "marcus", ""), null);
			var done = cl.run(set);
			var result = (Map<?, ?>) done.result();
			String first = store.operatorName().nameId();
			assertEquals(List.of(first, 1L, "Marcus", "marcus", store.operatorName().signedMs()),
					List.copyOf(result.values()));
			for (String channel : List.of("team", "second")) {
				var event = store.forConsole(cl.events(channel)).getLast();
				assertEquals("OPERATOR_NAME_UPDATED", event.details().get("eventType"));
				assertEquals(OperatorEventMatcher.VERIFIED, event.details().get("operatorVerification"));
				assertEquals("Operator name: Marcus", event.summary());
			}

			// A copy of a request from before the name is answered from its receipt.
			var copy = cl.run(early);
			assertTrue(copy.replayed());
			assertEquals(earlySeq, ((ChannelEvent) copy.result()).seq());
			// A new one must name the current name.
			var unnamed = refused(cl, cl.signer, message(cl, cl.signer, "Hi"), payload("body", "Hi"));
			assertEquals("stale_name", unnamed.code);
			var details = (Map<?, ?>) unnamed.details;
			assertEquals(first, details.get("nameId"));
			assertEquals(Map.of("nameId", first, "gen", 1L, "name", "Marcus", "alias", "marcus"),
					details.get("currentName"));

			// The alias is stored as the operator, and that is still what was signed.
			var named = message(cl, cl.signer, "Hi");
			named.put("nameId", first);
			named.putArray("mentions").add("marcus");
			var said = store
					.forConsole((ChannelEvent) cl.run(cl.request(cl.signer, named, payload("body", "Hi"))).result());
			assertEquals(List.of("operator"), said.mentions());
			assertEquals(OperatorEventMatcher.VERIFIED, said.details().get("operatorVerification"));
			assertEquals("Marcus", said.details().get("operatorName"));

			// A local action too.
			var retry = cl.claims(cl.signer, "retryCarryOver", "");
			assertEquals("stale_name", assertThrows(OperatorRefusal.class,
					() -> cl.dispatcher.authorizeLocal(cl.request(cl.signer, retry, null), LIVE)).code);
			retry.put("nameId", first);
			cl.dispatcher.authorizeLocal(cl.request(cl.signer, retry, null), LIVE);

			// An empty name removes it, and is a row of its own.
			cl.run(cl.request(cl.root, naming(cl, cl.root, 2, "", "", first), null));
			var removed = OperatorCommandDispatcher.currentName(store.operatorName());
			assertEquals("", removed.get("name"));
			assertEquals(2L, removed.get("gen"));
			assertEquals("Operator name removed", store.forConsole(cl.events("team").getLast()).summary());
			// The first answer again, although the name has changed since, and older events keep theirs.
			var again = cl.run(set);
			assertTrue(again.replayed());
			assertEquals(result, again.result());
			assertEquals("Marcus", store.forConsole(store.pollEvents("team", said.seq() - 1, 1, null, null)).getFirst()
					.details().get("operatorName"));
			assertEquals(2, store.operatorNames().size());
		}
	}

	@Test
	void aMachineIsForgottenOnlyWithAFreshTouch(
		@TempDir
		Path dir) throws Exception {
		try (var store = open(dir)) {
			var cl = new Cluster(store, dir);
			var forget = cl.claims(cl.signer, "forgetMachine", "");
			forget.put("storageInstanceId", "no-such-machine");
			assertEquals("insufficient_level",
					assertThrows(OperatorRefusal.class, () -> cl.run(cl.request(cl.signer, forget, null))).code);
			var inChannel = cl.claims(cl.phone, "forgetMachine", "team");
			inChannel.put("storageInstanceId", "no-such-machine");
			assertEquals(400,
					assertThrows(OperatorRefusal.class, () -> cl.run(cl.request(cl.phone, inChannel, null))).status);

			// A carry-over is retried where its copy is: checked here, never sent to the Hub.
			var retry = cl.claims(cl.signer, "retryCarryOver", "");
			retry.put("file", "copy-1.db");
			var request = cl.request(cl.signer, retry, null);
			assertEquals("copy-1.db", cl.dispatcher.authorizeLocal(request, LIVE).path("file").asString());
			assertEquals("unknown_action", assertThrows(OperatorRefusal.class, () -> cl.run(request)).code);
			// A revoked key retries nothing.
			var revoke = cl.claims(cl.root, "revokeDevice", "");
			revoke.put("deviceId", cl.signer.deviceId);
			revoke.put("reason", "");
			cl.run(cl.request(cl.root, revoke, null));
			var late = cl.claims(cl.signer, "retryCarryOver", "");
			late.put("file", "copy-1.db");
			assertEquals(403, assertThrows(OperatorRefusal.class,
					() -> cl.dispatcher.authorizeLocal(cl.request(cl.signer, late, null), LIVE)).status);
			// Local actions only.
			var notLocal = cl.claims(cl.phone, "forgetMachine", "");
			notLocal.put("storageInstanceId", "x");
			assertEquals("unknown_action", assertThrows(OperatorRefusal.class,
					() -> cl.dispatcher.authorizeLocal(cl.request(cl.phone, notLocal, null), LIVE)).code);
		}
	}

	/** A store whose task Hub and approvals work, as on an active Hub. */
	private static TigerTeamStore openHub(Path dir) {
		var s = new TigerTeamStore();
		s.mapper = new ObjectMapper();
		s.config = (TigerTeamConfig) java.lang.reflect.Proxy.newProxyInstance(TigerTeamConfig.class.getClassLoader(),
				new Class<?>[] {TigerTeamConfig.class}, (proxy, method, args) -> switch (method.getName()) {
				case "dataDir" -> dir.toAbsolutePath().toString();
				case "leaseTimeoutSeconds" -> 10;
				case "reservedMemberTtlSeconds", "lockMaxTtlSeconds" -> 3600;
				case "lockDefaultTtlSeconds", "lockOfflineGraceSeconds" -> 60;
				case "approvalPendingSeconds" -> 1800;
				case "approvalGrantSeconds", "approvalDenyCooldownSeconds" -> 600;
				case "approvalCoordinatorTimeoutSeconds" -> 300;
				case "approvalMaxOpen" -> 8;
				case "approvalRetentionSeconds" -> 604800;
				// A signed allow counts as much as one with the operator token.
				case "approvalAllowRequiresOperatorToken" -> true;
				default -> {
					Class<?> type = method.getReturnType();
					yield type == boolean.class ? Boolean.FALSE : type == int.class ? Integer.valueOf(0)
							: type == java.util.Optional.class ? java.util.Optional.empty() : null;
				}
				});
		s.init();
		long epoch = s.allocateNextHubEpoch(5L);
		s.recordLocalHubLeadership(epoch);
		s.upsertClusterVoter(s.storageInstanceId(), "hub", "http://127.0.0.1:11");
		s.taskHub().promote(epoch, Map.of());
		assertTrue(s.taskHub().established(), s.taskHub().issue());
		return s;
	}

	private static ObjectNode taskUpdate(
		Cluster cl, Map<String, Object> task, String history, String operation, String reason) {
		var c = cl.claims(cl.signer, "task.update", "team");
		c.put("taskId", (String) task.get("taskId"));
		c.put("expectedRevision", ((Number) task.get("revision")).longValue());
		c.put("taskHistoryId", history);
		c.putNull("assignee");
		c.putNull("requirements");
		c.put("reason", reason);
		c.put("operation", operation);
		c.put("name", "");
		c.put("descriptionSha256", "");
		c.put("kind", "");
		c.putObject("subject");
		c.putNull("dependsOn");
		c.put("sourceEventSeq", 0);
		c.put("selected", (String) task.get("taskId"));
		return c;
	}

	private static ObjectNode taskCreate(Cluster cl, String name, String history) {
		var c = cl.claims(cl.signer, "task.create", "team");
		c.put("name", name);
		c.put("descriptionSha256", sha("Do " + name));
		c.put("kind", "WORK");
		c.putObject("subject");
		c.put("assignee", "");
		c.putObject("requirements");
		c.putArray("dependsOn");
		c.put("sourceEventSeq", 0);
		c.put("taskHistoryId", history);
		return c;
	}

	@SuppressWarnings("unchecked")
	private static Map<String, Object> task(OperatorCommandDispatcher.Outcome out) {
		var result = (Map<String, Object>) out.result();
		return (Map<String, Object>) result.get("task");
	}

	/** #5618: after a conflict, the signed choice of this Hub's tasks is accepted and read back. */
	@Test
	void aSignedUseHubChoosesThisHubsTasks(
		@TempDir
		Path dir) throws Exception {
		try (var store = openHub(dir)) {
			var cl = new Cluster(store, dir);
			String history = (String) store.taskHub().operator("listTasks", "team", Map.of()).get("taskHistoryId");
			task(cl.run(cl.request(cl.signer, taskCreate(cl, "Build", history), payload("description", "Do Build"))));
			// A second voter reports a later history, so this Hub's tasks wait for a choice.
			store.upsertClusterVoter("other-store", "other", "http://127.0.0.1:12");
			var ours = store.taskHub().stamp();
			var theirs = new TigerTeamModel.TaskStamp(ours.taskEpoch() + 5, ours.taskRevision() + 7, "f".repeat(64));
			store.taskHub().promote(ours.taskEpoch() + 1, Map.of("other-store", theirs));
			assertFalse(store.taskHub().established());
			var board = store.taskHub().operator("listTasks", "team", Map.of());
			var useHub = cl.claims(cl.signer, "task.useHub", "team");
			useHub.put("taskHistoryId", (String) board.get("taskHistoryId"));
			useHub.put("expectedRevision", ((Number) board.get("taskRevision")).longValue());
			useHub.put("selected", "");
			// Another revision is still refused, and changes nothing.
			var stale = useHub.deepCopy().put("expectedRevision", ((Number) board.get("taskRevision")).longValue() + 1);
			assertEquals("task_conflict",
					assertThrows(OperatorRefusal.class, () -> cl.run(cl.request(cl.signer, stale, null))).code);
			assertFalse(store.taskHub().established());
			var chosen = (Map<?, ?>) cl.run(cl.request(cl.signer, useHub, null)).result();
			assertEquals(Boolean.TRUE, chosen.get("accepted"), chosen::toString);
			assertTrue(store.taskHub().established());
			allVerified(cl, "team");
		}
	}

	/**
	 * c1d-2b: tasks, decisions and the policy, signed with the claims the console sends (#5424).
	 */
	@Test
	void tasksAndApprovalsAreSignedAndStoredAsSigned(
		@TempDir
		Path dir) throws Exception {
		try (var store = openHub(dir)) {
			var cl = new Cluster(store, dir);
			String history = (String) store.taskHub().operator("listTasks", "team", Map.of()).get("taskHistoryId");

			// Create, and a copy of it.
			var create = taskCreate(cl, "Build", history);
			var createRequest = cl.request(cl.signer, create, payload("description", "Do Build"));
			var created = task(cl.run(createRequest));
			assertEquals("Build", created.get("name"));
			allVerified(cl, "team");
			var again = cl.run(createRequest);
			assertTrue(again.replayed());
			assertEquals(created.get("taskId"), task(again).get("taskId"));
			// Another history: refused, and nothing is saved.
			var stale = taskCreate(cl, "Late", "not-this-history");
			assertEquals(409, assertThrows(OperatorRefusal.class,
					() -> cl.run(cl.request(cl.signer, stale, payload("description", "Do Late")))).status);
			// A name the engine would trim.
			var spaced = taskCreate(cl, " Spaced", history);
			assertEquals("not_as_signed", assertThrows(OperatorRefusal.class,
					() -> cl.run(cl.request(cl.signer, spaced, payload("description", "Do  Spaced")))).code);

			// Transfer to the front of the backlog.
			var second = task(
					cl.run(cl.request(cl.signer, taskCreate(cl, "Test", history), payload("description", "Do Test"))));
			var transfer = cl.claims(cl.signer, "task.transfer", "team");
			transfer.put("taskId", (String) second.get("taskId"));
			transfer.put("expectedRevision", ((Number) second.get("revision")).longValue());
			transfer.put("taskHistoryId", history);
			transfer.put("assignee", "");
			transfer.putNull("requirements");
			transfer.put("reason", "first");
			transfer.put("position", "FIRST");
			cl.run(cl.request(cl.signer, transfer, null));
			allVerified(cl, "team");

			// Reorder the backlog as the operator saw it.
			var third = task(
					cl.run(cl.request(cl.signer, taskCreate(cl, "Ship", history), payload("description", "Do Ship"))));
			var reorder = cl.claims(cl.signer, "task.reorder", "team");
			reorder.put("taskHistoryId", history);
			reorder.put("assignee", "");
			reorder.putArray("seen").add((String) second.get("taskId")).add((String) created.get("taskId"))
					.add((String) third.get("taskId"));
			reorder.putArray("wanted").add((String) third.get("taskId")).add((String) second.get("taskId"))
					.add((String) created.get("taskId"));
			cl.run(cl.request(cl.signer, reorder, null));
			allVerified(cl, "team");
			created = task(cl
					.run(cl.request(cl.signer, taskCreate(cl, "Build", history), payload("description", "Do Build"))));

			// Cancel; then the same revision again is a conflict with the board, and saves nothing.
			var cancel = taskUpdate(cl, created, history, "CANCEL", "old");
			var cancelled = task(cl.run(cl.request(cl.signer, cancel, null)));
			assertEquals("CANCELLED", cancelled.get("status"));
			allVerified(cl, "team");
			int events = cl.events("team").size();
			var late = taskUpdate(cl, created, history, "REOPEN", "");
			var conflict = assertThrows(OperatorRefusal.class, () -> cl.run(cl.request(cl.signer, late, null)));
			assertEquals("task_conflict", conflict.code);
			assertTrue(((Map<?, ?>) conflict.details).get("tasks") instanceof List<?>);
			assertEquals(events, cl.events("team").size());

			// The tasks of this Hub are chosen already; a choice without the revision is not signed.
			var useHub = cl.claims(cl.signer, "task.useHub", "team");
			useHub.put("taskHistoryId", history);
			useHub.put("selected", "");
			assertEquals("bad_request",
					assertThrows(OperatorRefusal.class, () -> cl.run(cl.request(cl.signer, useHub, null))).code);
			useHub.put("expectedRevision", 1);
			assertEquals("task_conflict",
					assertThrows(OperatorRefusal.class, () -> cl.run(cl.request(cl.signer, useHub, null))).code);

			// Approvals: a denial in a session, an allow only with a fresh touch and this Hub's epoch.
			String token = store.joinChannel("team", "worker", "worker", "claude-code", null, null, null, null, null,
					null, null, false, null, "", true, null).reconnectToken();
			var ls = store.approvals().matchOrCreate("team", "worker", token,
					ApprovalAction.of("claude-code", "Bash", "/work", "{\"command\":\"ls\"}").json(), "look");
			var deny = cl.claims(cl.signer, "resolveApproval", "team");
			deny.put("approvalId", ls.approvalId());
			deny.put("decision", "DENY");
			deny.put("expectedFingerprint", ls.fingerprint());
			deny.put("reason", "");
			deny.put("addToCoordinatorList", false);
			var denied = (TigerTeamModel.ApprovalRecord) cl.run(cl.request(cl.signer, deny, null)).result();
			assertEquals(ApprovalStore.DENIED, denied.state());
			allVerified(cl, "team");

			var pwd = store.approvals().matchOrCreate("team", "worker", token,
					ApprovalAction.of("claude-code", "Bash", "/work", "{\"command\":\"pwd\"}").json(), "look");
			long epoch = (Long) store.taskHub().operator("listTasks", "team", Map.of()).get("taskEpoch");
			var allow = cl.claims(cl.signer, "resolveApproval", "team");
			allow.put("approvalId", pwd.approvalId());
			allow.put("decision", "ALLOW");
			allow.put("expectedFingerprint", pwd.fingerprint());
			allow.put("reason", "fine");
			allow.put("addToCoordinatorList", false);
			allow.put("hubEpoch", epoch);
			assertEquals(403,
					assertThrows(OperatorRefusal.class, () -> cl.run(cl.request(cl.signer, allow, null))).status);
			var touched = cl.claims(cl.phone, "resolveApproval", "team");
			touched.setAll(allow);
			touched.put("keyId", cl.phone.keyId);
			touched.put("requestId", UUID.randomUUID().toString());
			touched.put("hubEpoch", epoch + 1);
			assertEquals(409,
					assertThrows(OperatorRefusal.class, () -> cl.run(cl.request(cl.phone, touched, null))).status);
			touched.put("hubEpoch", epoch);
			touched.put("requestId", UUID.randomUUID().toString());
			var allowed = (TigerTeamModel.ApprovalRecord) cl.run(cl.request(cl.phone, touched, null)).result();
			assertEquals(ApprovalStore.ALLOWED, allowed.state());
			allVerified(cl, "team");

			// The policy needs a fresh touch and the revision that was read.
			var policy = cl.claims(cl.phone, "setApprovalPolicy", "team");
			policy.put("mode", "EXACT_LIST");
			policy.putArray("remove");
			policy.put("revision", store.approvals().policy("team").revision());
			var weak = cl.claims(cl.signer, "setApprovalPolicy", "team");
			weak.setAll(policy);
			weak.put("keyId", cl.signer.keyId);
			assertEquals(403,
					assertThrows(OperatorRefusal.class, () -> cl.run(cl.request(cl.signer, weak, null))).status);
			var set = (TigerTeamModel.ApprovalPolicy) cl.run(cl.request(cl.phone, policy, null)).result();
			assertEquals("EXACT_LIST", set.mode());
			allVerified(cl, "team");
		}
	}

	/**
	 * c1d-3a (§4): every path of an unsigned operator write is closed once a Creator key exists.
	 */
	@Test
	void anUnsignedOperatorWriteIsRefusedOnceACreatorKeyExists(
		@TempDir
		Path dir) throws Exception {
		try (var store = openHub(dir)) {
			String operator = TigerTeamModel.OPERATOR_ACTOR;
			store.createChannel("before", "", operator, "plan");
			// Before enrollment, the console and the token still write without a signature.
			OperatorAuth.with(OperatorAuth.LOOPBACK,
					() -> store.postMessage("before", operator, "CHAT", "", "open", List.of()));
			OperatorAuth.with(OperatorAuth.TOKEN,
					() -> store.approvals().setPolicy("before", "OPERATOR_ONLY", List.of(), "", "console-token"));

			var cl = new Cluster(store, dir);
			int events = cl.events("before").size();
			for (String method : List.of(OperatorAuth.LOOPBACK, OperatorAuth.TOKEN)) {
				var e = assertThrows(SecurityException.class, () -> OperatorAuth.with(method,
						() -> store.postMessage("before", operator, "CHAT", "", "closed", List.of())));
				assertTrue(e.getMessage().startsWith(OperatorRoutes.SIGNATURE_REQUIRED), e.getMessage());
				assertThrows(SecurityException.class, () -> OperatorAuth.with(method,
						() -> store.approvals().setPolicy("before", "OPERATOR_ONLY", List.of(), "", "console-token")));
			}
			assertEquals(events, cl.events("before").size());
			// forgetMachine writes no event, so the store checks it by itself (Gemini B1, #5515).
			for (String method : List.of(OperatorAuth.LOOPBACK, OperatorAuth.TOKEN)) {
				var e = assertThrows(SecurityException.class,
						() -> OperatorAuth.with(method, () -> store.forgetVoter("nobody", System.currentTimeMillis())));
				assertTrue(e.getMessage().startsWith(OperatorRoutes.SIGNATURE_REQUIRED), e.getMessage());
			}
			// What the server writes by itself, outside any operator request, is not an operator write.
			store.postMessage("before", operator, "CHAT", "", "internal", List.of());
			// A signed write still works.
			cl.run(cl.request(cl.signer, message(cl, cl.signer, "signed"), payload("body", "signed")));
			allVerified(cl, "team");
		}
	}

	private static OperatorPasskeyPairingService.Pending ask(
		OperatorPasskeyPairingService passkeys, TigerTeamStore store, Passkey p) throws Exception {
		var key = new OperatorPasskeyPairingService.Key(p.keyId, OperatorProofs.KEY_WEBAUTHN_ES256,
				OperatorKeys.LEVEL_APPROVE, p.spki, p.credentialId, "localhost");
		var r = new OperatorPasskeyPairingService.Request("request-of-" + p.deviceId, p.deviceId, p.deviceName, key);
		var rows = store.operatorKeys();
		return passkeys.request(CLUSTER, r, p.assertion(OperatorPasskeyPairingService.signedInput(CLUSTER, r)),
				OperatorProofs.Origin.FORWARDED, new OperatorPasskeyPairingService.Registered() {
					@Override
					public boolean device(String deviceId) {
						return rows.stream().anyMatch(k -> k.deviceId().equals(deviceId));
					}

					@Override
					public boolean key(String keyId) {
						return rows.stream().anyMatch(k -> k.keyId().equals(keyId));
					}
				});
	}

	private static ObjectNode pairDevice(
		Cluster cl, Passkey signer, OperatorPasskeyPairingService.Pending pending, Passkey added, String transcript) {
		var c = cl.claims(signer, "pairDevice", "");
		c.put("pairId", pending.requestId());
		c.put("transcript", transcript);
		c.put("deviceId", added.deviceId);
		c.put("deviceName", added.deviceName);
		c.putArray("keys").add(added.keyObject(OperatorKeys.LEVEL_APPROVE));
		return c;
	}

	/**
	 * c1d-3b (§2.3.4): the passkey of a second browser, added with a fresh touch or denied in a
	 * session.
	 */
	@Test
	void aSecondBrowsersPasskeyIsPairedOrDenied(
		@TempDir
		Path dir) throws Exception {
		try (var store = open(dir)) {
			var cl = new Cluster(store, dir);
			var passkeys = new OperatorPasskeyPairingService(java.time.InstantSource.system(), () -> 7);
			cl.dispatcher = new OperatorCommandDispatcher(store, System::currentTimeMillis, passkeys);
			var backup = new Passkey("backup");
			var pending = ask(passkeys, store, backup);

			// Only a fresh touch of a key that can approve adds it.
			var weak = pairDevice(cl, cl.signer, pending, backup, pending.transcriptHex());
			assertEquals(403,
					assertThrows(OperatorRefusal.class, () -> cl.run(cl.request(cl.signer, weak, null))).status);
			// Another transcript: refused, nothing is stored, and the request still waits.
			var wrong = pairDevice(cl, cl.phone, pending, backup, "0".repeat(64));
			assertEquals("pair_conflict",
					assertThrows(OperatorRefusal.class, () -> cl.run(cl.request(cl.phone, wrong, null))).code);
			assertNotNull(passkeys.pending());
			assertEquals(3, store.operatorKeys().size());

			var request = cl.request(cl.phone, pairDevice(cl, cl.phone, pending, backup, pending.transcriptHex()),
					null);
			var done = cl.run(request);
			assertEquals(List.of(backup.keyId), ((Map<?, ?>) done.result()).get("keyIds"));
			// Every channel hears of it, and reads it as signed.
			var event = cl.events("team").getLast();
			assertEquals(TigerTeamStore.DEVICE_PAIRED, event.details().get("eventType"));
			assertEquals(OperatorEventMatcher.VERIFIED, cl.readAs(event));
			assertNull(passkeys.pending());
			var row = cl.key(backup);
			assertEquals(cl.phone.keyId, row.parentKeyId());
			assertEquals(OperatorKeyChain.Result.VALID,
					new OperatorKeyChain(OperatorKeyChain.lookup(store.operatorKeys()), CLUSTER,
							OperatorTrustAnchor.read(dir))
							.verify(backup.keyId, OperatorKeyChain.Mode.LIVE, System.currentTimeMillis(), null));
			allVerified(cl, "team");
			// A copy gets the same answer; the same device cannot ask again (R-8).
			var again = cl.run(request);
			assertTrue(again.replayed());
			assertEquals(List.of(backup.keyId), ((Map<?, ?>) again.result()).get("keyIds"));
			assertThrows(IllegalStateException.class, () -> ask(passkeys, store, backup));

			// A key of the same device arrives before the operator confirms (R-8): confirm checks again in
			// the same transaction, refuses, and lets go, so the request can still be denied.
			var twin = new Passkey("twin");
			var waiting = ask(passkeys, store, twin);
			var o = OperatorTestKeys.child(new Passkey("other"), OperatorKeys.LEVEL_SIGN, cl.root, 1,
					System.currentTimeMillis());
			insert(dir,
					new PairedOperatorKey(o.keyId(), twin.deviceId, o.deviceName(), o.keyType(), o.level(),
							o.publicKeySpki(), o.credentialId(), o.rpId(), o.rootGeneration(), o.isRoot(),
							o.parentKeyId(), o.grantClaims(), o.grantProof(), o.createdMs(), o.lastUsedMs(),
							o.revokedMs(), o.revokedByKeyId(), o.revocationClaims(), o.revocationProof()));
			var twice = pairDevice(cl, cl.phone, waiting, twin, waiting.transcriptHex());
			assertEquals("pair_conflict",
					assertThrows(OperatorRefusal.class, () -> cl.run(cl.request(cl.phone, twice, null))).code);
			assertTrue(store.operatorKeys().stream().noneMatch(k -> k.keyId().equals(twin.keyId)));
			assertTrue(passkeys.deny(waiting.requestId()));

			// Deny: a session is enough, and a second denial finds nothing.
			var stranger = ask(passkeys, store, new Passkey("stranger"));
			var cancel = cl.claims(cl.signer, "pairCancel", "");
			cancel.put("pairId", stranger.requestId());
			assertEquals(Boolean.TRUE,
					((Map<?, ?>) cl.run(cl.request(cl.signer, cancel, null)).result()).get("cancelled"));
			assertNull(passkeys.pending());
			var late = cl.claims(cl.signer, "pairCancel", "");
			late.put("pairId", stranger.requestId());
			assertEquals(Boolean.FALSE,
					((Map<?, ?>) cl.run(cl.request(cl.signer, late, null)).result()).get("cancelled"));
			assertEquals(5, store.operatorKeys().size());
		}
	}

	/** A phone that does what the iOS app does, from the QR text (TT-12e §4.4). */
	static final class QrPhone {
		final OperatorPairingService pairings;
		final OperatorPairingCodec.Invitation invitation;
		final java.security.KeyPair sign = ecKeys(), approve = ecKeys();
		final byte[] nonce = new java.security.SecureRandom().generateSeed(32);
		final OperatorPairingCodec.Claim claim;

		QrPhone(OperatorPairingService pairings, OperatorPairingService.Started started) {
			this.pairings = pairings;
			invitation = OperatorPairingCodec.Invitation.parse(started.qrText());
			claim = new OperatorPairingCodec.Claim(invitation.clusterId(), invitation.pairId(), point(sign),
					point(approve), "Test iPhone", OperatorPairingCodec.commit(nonce));
		}

		/** Claims and reveals: the console then shows the code and the device. */
		OperatorPairingService.Device pair() throws Exception {
			var claimed = pairings.claim(claim.pairId(), claim.signKey(), claim.approveKey(), claim.deviceName(),
					claim.commit(), claim.mac(invitation.secret()));
			byte[] input = OperatorPairingCodec.possessionInput(claim.transcript(claimed.serverNonce(), nonce));
			pairings.reveal(claim.pairId(), nonce, ecSign(sign, input), ecSign(approve, input));
			return pairings.status(claim.pairId()).device();
		}

		static java.security.KeyPair ecKeys() {
			try {
				var generator = java.security.KeyPairGenerator.getInstance("EC");
				generator.initialize(new java.security.spec.ECGenParameterSpec("secp256r1"));
				return generator.generateKeyPair();
			} catch (java.security.GeneralSecurityException e) {
				throw new IllegalStateException(e);
			}
		}

		static byte[] point(java.security.KeyPair pair) {
			return java.util.Arrays.copyOfRange(pair.getPublic().getEncoded(), 26, 91);
		}

		static byte[] ecSign(java.security.KeyPair pair, byte[] input) throws Exception {
			var signature = java.security.Signature.getInstance("SHA256withECDSA");
			signature.initSign(pair.getPrivate());
			signature.update(input);
			return signature.sign();
		}
	}

	/** A machine with an address that a phone can reach, as the QR code needs. */
	static TigerTeamModel.ClusterVoter phoneReachableVoter() {
		var key = QrPhone.ecKeys().getPublic().getEncoded();
		return new TigerTeamModel.ClusterVoter("storage-1", "node-1", "https://192.168.1.10:18089", "", null, null,
				null, java.util.Base64.getUrlEncoder().withoutPadding().encodeToString(key),
				List.of("192.168.1.10:18089"));
	}

	private static ObjectNode confirmPhone(Cluster cl, Passkey signer, String pairId, OperatorPairingService.Device d) {
		var c = cl.claims(signer, "pairDevice", "");
		c.put("pairId", pairId);
		c.put("transcript", d.transcript());
		c.put("deviceId", d.deviceId());
		c.put("deviceName", d.deviceName());
		var keys = c.putArray("keys");
		for (var k : d.keys())
			keys.addObject().put("keyId", k.keyId()).put("keyType", k.keyType()).put("level", k.level())
					.put("publicKeySpki", k.publicKeySpki()).put("credentialId", k.credentialId())
					.put("rpId", k.rpId());
		return c;
	}

	@Test
	void aPhoneIsPairedByItsQrCode(
		@TempDir
		Path dir) throws Exception {
		try (var store = open(dir)) {
			var cl = new Cluster(store, dir);
			var pairings = new OperatorPairingService(java.time.InstantSource.system(),
					new java.security.SecureRandom(), () -> 7);
			int[] prepared = {0};
			var voters = List.of(phoneReachableVoter());
			cl.dispatcher = new OperatorCommandDispatcher(store, System::currentTimeMillis,
					new OperatorPasskeyPairingService(java.time.InstantSource.system(), () -> 7), pairings,
					new OperatorCommandDispatcher.PairingNetwork() {
						@Override
						public void prepare() {
							prepared[0]++;
						}

						@Override
						public List<TigerTeamModel.ClusterVoter> voters() {
							return voters;
						}
					});

			// A session or a SIGN key cannot start it, and then no listener starts either.
			var weak = cl.request(cl.signer, cl.claims(cl.signer, "pairStart", ""), null);
			assertEquals("insufficient_level", assertThrows(OperatorRefusal.class, () -> cl.run(weak)).code);
			assertEquals(0, prepared[0]);
			var chosen = cl.claims(cl.phone, "pairStart", "");
			chosen.put("pairId", "mine-0123456789abcdef");
			assertEquals(400,
					assertThrows(OperatorRefusal.class, () -> cl.run(cl.request(cl.phone, chosen, null))).status);

			var start = cl.request(cl.phone, cl.claims(cl.phone, "pairStart", ""), null);
			var started = (OperatorPairingService.Started) cl.run(start).result();
			assertTrue(prepared[0] > 0);
			var invitation = OperatorPairingCodec.Invitation.parse(started.qrText());
			assertEquals(store.clusterId(), invitation.clusterId());
			assertEquals(OperatorTrustAnchor.read(dir).current().rootKeyId(), invitation.rootKeySha256());
			// The receipt has no answer; a copy is answered from the Hub's memory while the pairing is open.
			var copy = cl.run(start);
			assertTrue(copy.replayed());
			assertEquals(started.pairId(), ((OperatorPairingService.Started) copy.result()).pairId());

			var phone = new QrPhone(pairings, started);
			var device = phone.pair();
			assertEquals(2, device.keys().size());
			// A device other than the one shown is refused, and the pairing still waits.
			var other = new OperatorPairingService.Device(device.transcript(), device.deviceId(), "Other iPhone",
					device.keys());
			assertEquals("pair_conflict", assertThrows(OperatorRefusal.class, () -> cl
					.run(cl.request(cl.phone, confirmPhone(cl, cl.phone, started.pairId(), other), null))).code);
			assertEquals(OperatorPairingService.State.COMPARING, pairings.status(started.pairId()).state());

			var done = cl.run(cl.request(cl.phone, confirmPhone(cl, cl.phone, started.pairId(), device), null));
			var keyIds = ((Map<?, ?>) done.result()).get("keyIds");
			assertEquals(device.keys().stream().map(OperatorPairingService.Key::keyId).toList(), keyIds);
			assertEquals(OperatorPairingService.State.PAIRED, pairings.status(started.pairId()).state());
			var event = cl.events("team").getLast();
			assertEquals(TigerTeamStore.DEVICE_PAIRED, event.details().get("eventType"));
			assertEquals(OperatorEventMatcher.VERIFIED, cl.readAs(event));
			var chain = new OperatorKeyChain(OperatorKeyChain.lookup(store.operatorKeys()), CLUSTER,
					OperatorTrustAnchor.read(dir));
			for (var k : device.keys()) {
				var row = store.operatorKeys().stream().filter(r -> r.keyId().equals(k.keyId())).findFirst()
						.orElseThrow();
				assertEquals(cl.phone.keyId, row.parentKeyId());
				assertEquals(OperatorPairingService.PHONE_KEY_TYPE, row.keyType());
				assertEquals(k.level(), row.level());
				assertEquals(OperatorKeyChain.Result.VALID,
						chain.verify(k.keyId(), OperatorKeyChain.Mode.LIVE, System.currentTimeMillis(), null));
			}
			// A paired device is revoked, not cancelled.
			var cancelPaired = cl.claims(cl.signer, "pairCancel", "");
			cancelPaired.put("pairId", started.pairId());
			assertEquals("pair_conflict",
					assertThrows(OperatorRefusal.class, () -> cl.run(cl.request(cl.signer, cancelPaired, null))).code);

			// A new pairing ends the old answer: a copy of the first start now gets 410.
			var second = (OperatorPairingService.Started) cl
					.run(cl.request(cl.phone, cl.claims(cl.phone, "pairStart", ""), null)).result();
			assertEquals(410, assertThrows(OperatorRefusal.class, () -> cl.run(start)).status);
			// Cancel: a session is enough, and a second cancel finds nothing open.
			var cancel = cl.claims(cl.signer, "pairCancel", "");
			cancel.put("pairId", second.pairId());
			assertEquals(Boolean.TRUE,
					((Map<?, ?>) cl.run(cl.request(cl.signer, cancel, null)).result()).get("cancelled"));
			assertEquals(OperatorPairingService.State.CANCELLED, pairings.status(second.pairId()).state());
			var late = cl.claims(cl.signer, "pairCancel", "");
			late.put("pairId", second.pairId());
			assertEquals(Boolean.FALSE,
					((Map<?, ?>) cl.run(cl.request(cl.signer, late, null)).result()).get("cancelled"));
			// Confirming a pairing that ended: 410, so the console offers a new code.
			var third = (OperatorPairingService.Started) cl
					.run(cl.request(cl.phone, cl.claims(cl.phone, "pairStart", ""), null)).result();
			var thirdDevice = new QrPhone(pairings, third).pair();
			var cancelThird = cl.claims(cl.signer, "pairCancel", "");
			cancelThird.put("pairId", third.pairId());
			cl.run(cl.request(cl.signer, cancelThird, null));
			assertEquals(410, assertThrows(OperatorRefusal.class, () -> cl
					.run(cl.request(cl.phone, confirmPhone(cl, cl.phone, third.pairId(), thirdDevice), null))).status);
			assertEquals(5, store.operatorKeys().size());
			allVerified(cl, "team");
		}
	}

	private ObjectNode read(Cluster cl, Passkey key, String method, String path) {
		ObjectNode c = JSON.createObjectNode();
		c.put("v", 1);
		c.put("clusterId", CLUSTER);
		c.put("keyId", key.keyId);
		c.put("ts", System.currentTimeMillis());
		c.put("nonce", OperatorProofs.b64u(new java.security.SecureRandom().generateSeed(16)));
		c.put("action", "read");
		c.put("method", method);
		c.put("path", path);
		return c;
	}

	private String[] headers(Passkey key, ObjectNode claims, boolean proofAsJson) throws Exception {
		byte[] bytes = OperatorTestKeys.bytes(claims);
		String proof = JSON.writeValueAsString(key.proveClaims(bytes));
		return new String[] {OperatorProofs.b64u(bytes),
				proofAsJson ? proof : OperatorProofs.b64u(proof.getBytes(StandardCharsets.UTF_8))};
	}

	/** §2.2.1, #5558: a signed read, as the console and the phone send it in two headers. */
	@Test
	void aSignedReadNamesItsPathAndIsSentOnce(
		@TempDir
		Path dir) throws Exception {
		try (var store = open(dir)) {
			var cl = new Cluster(store, dir);
			String path = "/api/operator/pair/abc?x=1";
			var claims = read(cl, cl.signer, "GET", path);
			var h = headers(cl.signer, claims, false);
			assertEquals(cl.signer.keyId, cl.dispatcher.authorizeRead(h[0], h[1], "GET", path, LIVE));
			// The same read again, another path or method, no headers: refused.
			assertEquals("read_replayed", assertThrows(OperatorRefusal.class,
					() -> cl.dispatcher.authorizeRead(h[0], h[1], "GET", path, LIVE)).code);
			var h2 = headers(cl.signer, read(cl, cl.signer, "GET", path), false);
			assertEquals("route_mismatch", assertThrows(OperatorRefusal.class,
					() -> cl.dispatcher.authorizeRead(h2[0], h2[1], "GET", "/api/operator/pair/abc", LIVE)).code);
			assertEquals("route_mismatch", assertThrows(OperatorRefusal.class,
					() -> cl.dispatcher.authorizeRead(h2[0], h2[1], "POST", path, LIVE)).code);
			assertEquals(401, assertThrows(OperatorRefusal.class,
					() -> cl.dispatcher.authorizeRead(null, h2[1], "GET", path, LIVE)).status);
			// The refused reads used no nonce: the right one still works, and a proof as JSON too.
			assertEquals(cl.signer.keyId, cl.dispatcher.authorizeRead(h2[0], h2[1], "GET", path, LIVE));
			var h3 = headers(cl.signer, read(cl, cl.signer, "GET", path), true);
			assertEquals(cl.signer.keyId, cl.dispatcher.authorizeRead(h3[0], h3[1], "GET", path, LIVE));
			// With requestId instead of the nonce, and nameId and channel only as "".
			var byId = read(cl, cl.signer, "GET", path);
			byId.remove("nonce");
			byId.put("requestId", UUID.randomUUID().toString());
			byId.put("nameId", "");
			byId.put("channel", "");
			var h4 = headers(cl.signer, byId, false);
			assertEquals(cl.signer.keyId, cl.dispatcher.authorizeRead(h4[0], h4[1], "GET", path, LIVE));
			var both = read(cl, cl.signer, "GET", path);
			both.put("requestId", UUID.randomUUID().toString());
			var h5 = headers(cl.signer, both, false);
			assertEquals(400, assertThrows(OperatorRefusal.class,
					() -> cl.dispatcher.authorizeRead(h5[0], h5[1], "GET", path, LIVE)).status);
			var named = read(cl, cl.signer, "GET", path);
			named.put("channel", "team");
			var h6 = headers(cl.signer, named, false);
			assertEquals(400, assertThrows(OperatorRefusal.class,
					() -> cl.dispatcher.authorizeRead(h6[0], h6[1], "GET", path, LIVE)).status);
			// Another key than the one that signed: refused.
			var forged = read(cl, cl.signer, "GET", path);
			var h7 = headers(cl.phone, forged, false);
			assertEquals(401, assertThrows(OperatorRefusal.class,
					() -> cl.dispatcher.authorizeRead(h7[0], h7[1], "GET", path, LIVE)).status);
			// A wrong cluster.
			var elsewhere = read(cl, cl.signer, "GET", path);
			elsewhere.put("clusterId", UUID.randomUUID().toString());
			var h8 = headers(cl.signer, elsewhere, false);
			assertEquals(400, assertThrows(OperatorRefusal.class,
					() -> cl.dispatcher.authorizeRead(h8[0], h8[1], "GET", path, LIVE)).status);
		}
	}

	private static void allVerified(Cluster cl, String channel) {
		for (var e : cl.events(channel))
			if (TigerTeamModel.OPERATOR_ACTOR.equals(e.actorId()) && !Boolean.TRUE.equals(e.housekeeping())
					&& e.details().get(OperatorEventMatcher.PROOF) != null)
				assertEquals(OperatorEventMatcher.VERIFIED, cl.readAs(e), e.type() + " " + e.summary());
	}

	private static TigerTeamModel.ChannelMember memberOf(TigerTeamStore s, String agentId) {
		return s.getChannelState("team", null, 0).members().stream().filter(m -> m.agentId().equals(agentId))
				.findFirst().orElseThrow();
	}

	// ── Helpers ─────────────────────────────────────────────────────────

	private static String sha(String text) {
		return OperatorProofs.sha256Hex(text.getBytes(StandardCharsets.UTF_8));
	}

	private static void insert(Path dir, PairedOperatorKey row) throws Exception {
		try (var c = DriverManager.getConnection("jdbc:sqlite:" + dir.resolve("tigerteam.db"))) {
			OperatorKeys.insert(c, row);
		}
	}

	private static void setClusterId(Path dir) throws Exception {
		try (var c = DriverManager.getConnection("jdbc:sqlite:" + dir.resolve("tigerteam.db"));
				var ps = c.prepareStatement("UPDATE cluster_meta SET cluster_id=? WHERE id=1")) {
			ps.setString(1, CLUSTER);
			ps.executeUpdate();
		}
	}
}
