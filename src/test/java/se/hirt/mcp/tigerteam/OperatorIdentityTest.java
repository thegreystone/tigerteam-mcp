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

import org.junit.jupiter.api.DynamicTest;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestFactory;
import se.hirt.mcp.tigerteam.OperatorIdentity.Name;
import se.hirt.mcp.tigerteam.OperatorIdentity.NameState;
import se.hirt.mcp.tigerteam.OperatorIdentity.Snapshot;
import se.hirt.mcp.tigerteam.OperatorKeys.PairedOperatorKey;
import se.hirt.mcp.tigerteam.OperatorTestKeys.Passkey;
import se.hirt.mcp.tigerteam.OperatorTrustAnchor.Ended;
import se.hirt.mcp.tigerteam.OperatorTrustAnchor.Root;
import se.hirt.mcp.tigerteam.OperatorTrustAnchor.State;
import se.hirt.mcp.tigerteam.TigerTeamModel.ChannelEvent;
import se.hirt.mcp.tigerteam.TigerTeamModel.EventType;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.ObjectMapper;
import tools.jackson.databind.node.ObjectNode;

import java.nio.charset.StandardCharsets;
import java.security.KeyPair;
import java.time.Instant;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.function.Consumer;
import java.util.stream.Stream;

import static org.junit.jupiter.api.Assertions.*;

class OperatorIdentityTest {
	private static final ObjectMapper JSON = new ObjectMapper();
	private static final long TS = 1_798_718_400_000L, HOUR = 3_600_000;
	/** TT-12c §2.2.2: everything else needs APPROVE. */
	private static final Set<String> SIGN_IS_ENOUGH = Set.of("postMessage", "writeDocument", "createChannel",
			"forceReleaseLock", "task.create", "task.update", "task.transfer", "task.reorder", "task.useHub");

	private final Passkey mac = new Passkey("Mac"), signer = new Passkey("Old browser");
	private final KeyPair phone = new Passkey("").pair, browserSession = new Passkey("").pair;
	private final PairedOperatorKey root = OperatorTestKeys.root(mac, 1, "", TS - 48 * HOUR);
	private final Map<String, PairedOperatorKey> keys = new HashMap<>();
	private final Map<String, Name> names = new HashMap<>();
	private final OperatorVerificationCache<OperatorEventMatcher.Proof> cache = new OperatorVerificationCache<>();
	private State trust = new State(OperatorTestKeys.CLUSTER, new Root(mac.keyId, 1, "", ""), null, List.of());
	private String stamp = "1";
	private int reads, lookups;
	private Runnable duringLookup = () -> {
	};
	private final OperatorIdentity identity = new OperatorIdentity(this::read, cache);

	OperatorIdentityTest() {
		put(root);
		put(OperatorTestKeys.child(signer, "SIGN", mac, 1, TS - 24 * HOUR));
		put(phoneKey("SIGN"));
	}

	private void put(PairedOperatorKey key) {
		keys.put(key.keyId(), key);
	}

	/** Copies, as if from the database. */
	private Snapshot read() {
		reads++;
		var rows = Map.copyOf(keys);
		var known = Map.copyOf(names);
		return new Snapshot(stamp, OperatorTestKeys.CLUSTER, id -> {
			lookups++;
			duringLookup.run();
			return rows.get(id);
		}, trust, id -> known.getOrDefault(id, new Name(NameState.UNKNOWN_KEY, null, null)));
	}

	private void changed() {
		stamp += "+";
	}

	private PairedOperatorKey phoneKey(String level) {
		String spki = OperatorProofs.b64u(phone.getPublic().getEncoded());
		String id = OperatorProofs.sha256Hex(phone.getPublic().getEncoded());
		ObjectNode c = OperatorTestKeys.common(mac.keyId, "pairDevice", TS - 24 * HOUR);
		c.put("deviceId", "phone").put("deviceName", "iPhone");
		c.putArray("keys").addObject().put("keyId", id).put("keyType", "ios_se_p256").put("level", level)
				.put("publicKeySpki", spki).put("credentialId", "").put("rpId", "");
		byte[] claims = OperatorTestKeys.bytes(c);
		return new PairedOperatorKey(id, "phone", "iPhone", "ios_se_p256", level, spki, "", "", 1, false, mac.keyId,
				OperatorProofs.b64u(claims), JSON.writeValueAsString(mac.proveClaims(claims)), TS - 24 * HOUR, 0, null,
				"", "", "");
	}

	private String phoneId() {
		return OperatorProofs.sha256Hex(phone.getPublic().getEncoded());
	}

	// ── Signed events ──

	private interface Prover {
		ObjectNode prove(byte[] claims);
	}

	private ObjectNode byPhone(byte[] claims) {
		return JSON.createObjectNode().put("v", 1).put("type", "p256").put("sig", OperatorProofs
				.b64u(OperatorTestKeys.sign("SHA256withECDSA", phone, OperatorProofs.claimsInput(claims))));
	}

	private ObjectNode bySession(byte[] claims) {
		return bySession(claims, mac, TS - HOUR, TS + HOUR, cert -> {
		});
	}

	private ObjectNode bySession(byte[] claims, Passkey parent, long from, long until, Consumer<ObjectNode> change) {
		byte[] spki = browserSession.getPublic().getEncoded();
		ObjectNode cert = JSON.createObjectNode().put("v", 1).put("clusterId", OperatorTestKeys.CLUSTER)
				.put("parentKeyId", parent.keyId).put("sessionKeyId", OperatorProofs.sha256Hex(spki))
				.put("sessionPublicKeySpki", OperatorProofs.b64u(spki)).put("level", "SIGN").put("issuedAtMs", from)
				.put("expiresAtMs", until);
		change.accept(cert);
		// The same bytes and signature again, as from a real session.
		return sessions.computeIfAbsent(cert.toString(), k -> {
			byte[] bytes = OperatorTestKeys.bytes(cert);
			ObjectNode proof = JSON.createObjectNode().put("v", 1).put("type", "session")
					.put("sessionCert", OperatorProofs.b64u(bytes)).put("sessionCertProofType", "webauthn")
					.put("sigFormat", "p1363");
			proof.set("sessionCertProof", parent.assertion(OperatorProofs.sessionCertInput(bytes)));
			return proof;
		}).deepCopy().put("sig", OperatorProofs.b64u(OperatorTestKeys.sign("SHA256withECDSAinP1363Format",
				browserSession, OperatorProofs.claimsInput(claims))));
	}

	private final Map<String, ObjectNode> sessions = new HashMap<>();

	private static ObjectNode envelope(byte[] claims, ObjectNode proof) {
		ObjectNode envelope = JSON.createObjectNode().put("v", 1).put("claims", OperatorProofs.b64u(claims)).put("type",
				proof.path("type").asString(""));
		envelope.set("proof", proof);
		return envelope;
	}

	private static ChannelEvent with(ChannelEvent event, Object proof) {
		var details = new LinkedHashMap<>(event.details());
		// Nothing that is stored about this may count.
		details.put("operatorVerified", true);
		details.put("operatorName", "Mallory");
		details.put("operatorLevel", "APPROVE");
		details.put("operatorProof", proof instanceof JsonNode n ? JSON.convertValue(n, Object.class) : proof);
		return new ChannelEvent(event.seq(), event.channel(), event.type(), event.actorId(), event.targetId(),
				event.summary(), details, event.mentions(), event.createdAt(), event.channelSeq(),
				event.housekeeping());
	}

	private static ObjectNode messageClaims(String keyId, String body, long ts) {
		return OperatorTestKeys.common(keyId, "postMessage", ts).put("channel", "team").put("kind", "CHAT")
				.put("subject", "").put("bodySha256", OperatorProofs.sha256Hex(body.getBytes(StandardCharsets.UTF_8)))
				.put("replyToSeq", 0).put("broadcast", false).set("mentions", JSON.createArrayNode());
	}

	private static ChannelEvent message(String body, long ts) {
		return new ChannelEvent(ts - TS + 100, "team", EventType.MESSAGE_POSTED, "operator", null, "operator: " + body,
				new LinkedHashMap<>(Map.of("kind", "CHAT", "body", body, "operatorAuthMethod", "loopback")), List.of(),
				Instant.ofEpochMilli(ts + 1000).toString(), 1L);
	}

	private static ChannelEvent message(String keyId, Prover prover, long ts, Consumer<ObjectNode> change) {
		ObjectNode c = messageClaims(keyId, "Hello " + ts, ts);
		change.accept(c);
		byte[] claims = OperatorTestKeys.bytes(c);
		return with(message("Hello " + ts, ts), envelope(claims, prover.prove(claims)));
	}

	private static ChannelEvent message(String keyId, Prover prover) {
		return message(keyId, prover, TS, c -> {
		});
	}

	private String result(ChannelEvent event) {
		var details = identity.project(event, false).details();
		boolean verified = "verified".equals(details.get("operatorVerification"));
		assertEquals(verified, details.get("operatorVerified"));
		for (String field : List.of("operatorName", "operatorLevel", "operatorDevice", "operatorKeyId"))
			assertTrue(verified || !details.containsKey(field), field);
		return (String) details.get("operatorVerification");
	}

	// ── The cases that the server and the app share ──

	@TestFactory
	Stream<DynamicTest> sharedCases() throws Exception {
		JsonNode vectors;
		try (var in = OperatorIdentityTest.class.getResourceAsStream("/operator-event-match-vectors.json")) {
			vectors = JSON.readTree(in);
		}
		return vectors.path("cases").valueStream()
				.map(c -> DynamicTest.dynamicTest(c.path("name").stringValue(), () -> {
					var event = JSON.treeToValue(c.path("event"), ChannelEvent.class);
					String expected = c.path("expect").stringValue();
					if (!c.path("claims").path("ts").isIntegralNumber())
						expected = "bad_signature";
					String alias = c.path("alias").isString() ? c.path("alias").stringValue() : "";
					names.put("n-1", new Name(NameState.VALID, "Marcus", alias));
					changed();
					if (Boolean.TRUE.equals(event.housekeeping())) {
						var details = identity.project(with(event, Map.of()), true).details();
						assertTrue(details.keySet().stream().noneMatch(k -> k.startsWith("operator")));
						return;
					}
					assertEquals(expected, result(signed(event, c, mac.keyId, mac::proveClaims)));
					if (!expected.equals("verified"))
						return;
					var claims = c.path("claims");
					String action = claims.path("action").stringValue();
					boolean enough = SIGN_IS_ENOUGH.contains(action)
							|| action.equals("resolveApproval") && claims.path("decision").stringValue().equals("DENY");
					expected = enough ? "verified" : "insufficient_level";
					assertEquals(expected, result(signed(event, c, signer.keyId, signer::proveClaims)));
					assertEquals(expected, result(signed(event, c, phoneId(), this::byPhone)));
					assertEquals(expected, result(signed(event, c, mac.keyId, this::bySession)));
				}));
	}

	private ChannelEvent signed(ChannelEvent event, JsonNode vector, String keyId, Prover prover) {
		var claims = ((ObjectNode) vector.path("claims")).deepCopy().put("clusterId", OperatorTestKeys.CLUSTER)
				.put("keyId", keyId).put("nameId", "n-1");
		byte[] bytes = OperatorTestKeys.bytes(claims);
		return with(event, envelope(bytes, prover.prove(bytes)));
	}

	// ── Results ──

	@Test
	void showsWhoSignedAndHow() {
		names.put("n-1", new Name(NameState.VALID, "Marcus", "marcus"));
		Consumer<ObjectNode> named = c -> c.put("nameId", "n-1");
		var passkey = identity.project(message(mac.keyId, mac::proveClaims, TS, named), false).details();
		assertEquals(Map.of("kind", "CHAT", "body", "Hello " + TS, "operatorVerified", true, "operatorVerification",
				"verified", "operatorAuthMethod", "passkey", "operatorLevel", "APPROVE", "operatorKeyId", mac.keyId,
				"operatorName", "Marcus", "operatorDevice", "Mac"), passkey);
		var session = identity.project(message(mac.keyId, this::bySession, TS, named), false).details();
		assertEquals(List.of("session", "SIGN", "Mac", mac.keyId),
				Stream.of("operatorAuthMethod", "operatorLevel", "operatorDevice", "operatorKeyId").map(session::get)
						.toList());
		var ios = identity.project(message(phoneId(), this::byPhone), false).details();
		assertEquals(List.of("ios", "SIGN", "iPhone"),
				Stream.of("operatorAuthMethod", "operatorLevel", "operatorDevice").map(ios::get).toList());
		assertFalse(ios.containsKey("operatorName"), "there was no name yet");
		put(phoneKey("APPROVE"));
		changed();
		assertEquals("APPROVE",
				identity.project(message(phoneId(), this::byPhone), false).details().get("operatorLevel"));
	}

	@Test
	void keepsTheProofOnlyIfAsked() {
		var event = message(mac.keyId, mac::proveClaims);
		for (int i = 0; i < 2; i++) {
			assertEquals(event.details().get("operatorProof"),
					identity.project(event, true).details().get("operatorProof"));
			assertFalse(identity.project(event, false).details().containsKey("operatorProof"));
		}
	}

	@Test
	void eventsWithoutAProofNeedNoKeys() {
		var unsigned = message("Hello", TS);
		var agent = new ChannelEvent(1, "team", EventType.MESSAGE_POSTED, "claude", null, "",
				Map.of("body", "x", "operatorVerified", true, "operatorProof", Map.of()), List.of(), "", 1L);
		var noDetails = new ChannelEvent(1, "team", EventType.MESSAGE_POSTED, "operator", null, "", null, List.of(), "",
				1L);
		var shown = identity.projectAll(List.of(unsigned, agent, noDetails), true);
		assertEquals("unsigned", shown.getFirst().details().get("operatorVerification"));
		assertEquals("loopback", shown.getFirst().details().get("operatorAuthMethod"));
		assertEquals(Map.of("body", "x"), shown.get(1).details());
		assertSame(noDetails, shown.get(2));

		// The proof of these two does not count either.
		var signed = message(mac.keyId, mac::proveClaims);
		var automatic = new ChannelEvent(1, "team", signed.type(), "operator", null, "", signed.details(), List.of(),
				signed.createdAt(), 1L, true);
		var details = new LinkedHashMap<>(signed.details());
		details.put("carriedOver", Map.of("key", "k"));
		var carried = new ChannelEvent(1, "team", signed.type(), "operator", null, "", details, List.of(),
				signed.createdAt(), 1L);
		assertFalse(identity.project(automatic, false).details().containsKey("operatorVerified"));
		assertEquals("carried", result(carried));
		assertEquals(0, reads);
	}

	@Test
	void aPageKeepsItsOrderAndReadsTheKeysOnce() {
		var events = new ArrayList<ChannelEvent>();
		for (int i = 0; i < 5; i++) {
			events.add(message(mac.keyId, this::bySession, TS + i, c -> {
			}));
			events.add(message("Hello", TS + 50 + i));
		}
		var shown = identity.projectAll(events, false);
		assertEquals(events.stream().map(ChannelEvent::seq).toList(), shown.stream().map(ChannelEvent::seq).toList());
		assertEquals(5, shown.stream().filter(e -> Boolean.TRUE.equals(e.details().get("operatorVerified"))).count());
		assertEquals(1, reads);
	}

	@Test
	void malformedProofsAreBadSignatures() {
		var good = message(mac.keyId, mac::proveClaims);
		assertEquals("verified", result(good));
		for (Object proof : new Object[] {"text", 1, List.of(), Map.of(), Map.of("v", 1, "type", "webauthn")})
			assertEquals("bad_signature", result(with(good, proof)), () -> "" + proof);
		ObjectNode envelope = JSON.valueToTree(good.details().get("operatorProof"));
		var changes = new ArrayList<Consumer<ObjectNode>>(List.of(e -> e.put("v", 2), e -> e.put("v", "1"),
				e -> e.put("v", 1.0), e -> e.remove("v"), e -> e.put("type", "p256"), e -> e.remove("type"),
				e -> e.put("type", "none"), e -> e.put("claims", e.path("claims").stringValue() + "="),
				e -> e.put("claims", 7), e -> e.remove("claims"), e -> e.remove("proof"), e -> e.put("proof", "x"),
				e -> ((ObjectNode) e.path("proof")).put("v", 2), e -> ((ObjectNode) e.path("proof")).put("sig", "AA"),
				e -> ((ObjectNode) e.path("proof")).put("type", "session")));
		for (String claims : new String[] {"", "[]", "{", "{\"v\":1,\"v\":1}", "{\"v\":1} {}", "null"})
			changes.add(e -> e.put("claims", OperatorProofs.b64u(claims.getBytes(StandardCharsets.UTF_8))));
		for (int i = 0; i < changes.size(); i++) {
			var changed = envelope.deepCopy();
			changes.get(i).accept(changed);
			assertEquals("bad_signature", result(with(good, changed)), "change " + i);
		}
		for (Consumer<ObjectNode> change : List.<Consumer<ObjectNode>> of(c -> c.put("v", 2), c -> c.remove("v"),
				c -> c.remove("keyId"), c -> c.put("keyId", 1), c -> c.remove("ts"), c -> c.put("ts", "1"),
				c -> c.put("ts", 1.5).put("clusterId", "other"),
				c -> c.put("ts", new java.math.BigInteger("9".repeat(30))),
				c -> c.put("v", new java.math.BigInteger("9".repeat(30))), c -> c.remove("nameId"),
				c -> c.putNull("nameId")))
			assertEquals("bad_signature", result(message(mac.keyId, mac::proveClaims, TS, change)));
	}

	@Test
	void theSignatureHasToFit() {
		var other = new Passkey("Other");
		assertEquals("bad_signature", result(message(mac.keyId, other::proveClaims)));
		assertEquals("bad_signature", result(message(mac.keyId, this::byPhone)));
		assertEquals("bad_signature", result(message(phoneId(), mac::proveClaims)));
		mac.origin = "https://localhost:8089";
		assertEquals("bad_signature", result(message(mac.keyId, mac::proveClaims)));
		mac.origin = "http://localhost:12345";
		assertEquals("verified", result(message(mac.keyId, mac::proveClaims)), "a console on another machine");
		mac.flags = 1;
		assertEquals("bad_signature", result(message(mac.keyId, mac::proveClaims)));
	}

	@Test
	void theEventHasToFit() {
		var event = message(mac.keyId, mac::proveClaims);
		var other = new LinkedHashMap<>(event.details());
		other.put("body", "Something else");
		assertEquals("content_mismatch", result(new ChannelEvent(event.seq(), "team", event.type(), "operator", null,
				"", other, List.of(), event.createdAt(), 1L)));
		for (String time : new String[] {null, "", "yesterday", "2026-12-31T15:00:00Z"})
			assertEquals("content_mismatch", result(new ChannelEvent(event.seq(), "team", event.type(), "operator",
					null, "", event.details(), List.of(), time, 1L)), time);
		for (String action : new String[] {"pairStart", "forgetMachine", "read", ""})
			assertEquals("content_mismatch",
					result(message(signer.keyId, signer::proveClaims, TS, c -> c.put("action", action))), action);
		assertEquals("content_mismatch", result(message(mac.keyId, mac::proveClaims, TS, c -> c.remove("action"))));
	}

	@Test
	void theKeyHasToLeadToTheTrustedRoot() {
		assertEquals("untrusted_key",
				result(message(mac.keyId, mac::proveClaims, TS, c -> c.put("clusterId", "other"))));
		var stranger = new Passkey("Stranger");
		var event = message(stranger.keyId, stranger::proveClaims);
		assertEquals("unknown_key", result(event));
		put(OperatorTestKeys.root(stranger, 1, "", TS - HOUR));
		assertEquals("unknown_key", result(event), "the stamp says that nothing changed");
		changed();
		assertEquals("untrusted_key", result(event));
		var late = message(signer.keyId, signer::proveClaims);
		assertEquals("verified", result(late));
		trust = State.EMPTY;
		changed();
		assertEquals("untrusted_key", result(late));
	}

	@Test
	void aRevocationCountsFromItsTimeOn() {
		put(OperatorTestKeys.revokeDevice(keys.get(signer.keyId), mac, TS));
		assertEquals("verified", result(message(signer.keyId, signer::proveClaims, TS - 2000, c -> {
		})));
		// The time of the event counts. It is one second later than that of the claims.
		assertEquals("revoked_key", result(message(signer.keyId, signer::proveClaims, TS - 1000, c -> {
		})));
	}

	@Test
	void theEventOfAResetIsStillVerified() {
		var next = new Passkey("New Mac");
		var ended = OperatorTestKeys.reset(root, mac, next.keyId, TS);
		put(ended);
		put(OperatorTestKeys.root(next, 2, mac.keyId, TS + 1));
		trust = new State(OperatorTestKeys.CLUSTER, new Root(next.keyId, 2, "", ""), null,
				List.of(new Ended(mac.keyId, 1, TS, "signed_reset")));
		var details = Map.<String, Object> of("kind", "OPERATOR", "eventType", "OPERATOR_RESET", "operator",
				Map.of("generation", 1, "nextRootKeyId", next.keyId, "reason", "rotation"));
		var event = with(
				new ChannelEvent(9, "team", EventType.MESSAGE_POSTED, "operator", null, "", details, List.of(),
						Instant.ofEpochMilli(TS + 500).toString(), 1L),
				Map.of("v", 1, "type", "webauthn", "claims", ended.revocationClaims(), "proof",
						JSON.convertValue(JSON.readTree(ended.revocationProof()), Object.class)));
		assertEquals("verified", result(event));
		assertEquals("revoked_key", result(message(mac.keyId, mac::proveClaims)));
		assertEquals("verified", result(message(next.keyId, next::proveClaims)));
	}

	@Test
	void theNameIsTheOneInTheClaims() {
		var event = message(mac.keyId, mac::proveClaims, TS, c -> c.put("nameId", "n-1"));
		assertEquals("unknown_key", result(event));
		names.put("n-1", new Name(NameState.INVALID, null, null));
		changed();
		assertEquals("content_mismatch", result(event));
		names.put("n-1", new Name(NameState.VALID, "Marcus", ""));
		names.put("n-2", new Name(NameState.VALID, "Somebody", ""));
		changed();
		assertEquals("Marcus", identity.project(event, false).details().get("operatorName"));
	}

	// ── Sessions ──

	@Test
	void sessionsGetTheSameResultWithAndWithoutTheCache() {
		var bad = new LinkedHashMap<String, Consumer<ObjectNode>>();
		bad.put("version", p -> p.put("v", 2));
		bad.put("certificate type", p -> p.put("sessionCertProofType", "p256"));
		bad.put("format", p -> p.put("sigFormat", "der"));
		bad.put("no signature", p -> p.remove("sig"));
		bad.put("short signature", p -> p.put("sig", "AAAA"));
		bad.put("padded signature", p -> {
			byte[] sig = java.util.Base64.getUrlDecoder().decode(p.path("sig").stringValue());
			p.put("sig", OperatorProofs.b64u(java.nio.ByteBuffer.allocate(66).put((byte) 0).put(sig, 0, 32)
					.put((byte) 0).put(sig, 32, 32).array()));
		});
		bad.put("signature of other claims",
				p -> p.put("sig", bySession("{}".getBytes(StandardCharsets.UTF_8)).path("sig").stringValue()));
		bad.put("DER signature", p -> p.put("sig",
				OperatorProofs.b64u(OperatorTestKeys.sign("SHA256withECDSA", browserSession, new byte[] {1}))));
		bad.put("other certificate proof",
				p -> p.set("sessionCertProof", mac.assertion("other".getBytes(StandardCharsets.UTF_8))));
		bad.put("no certificate proof", p -> p.remove("sessionCertProof"));
		bad.put("no certificate", p -> p.remove("sessionCert"));
		for (boolean warm : new boolean[] {false, true})
			bad.forEach((name, change) -> {
				cache.invalidate();
				if (warm)
					assertEquals("verified", result(message(mac.keyId, this::bySession, TS + 1, c -> {
					})));
				assertEquals("bad_signature", result(message(mac.keyId, claims -> {
					var proof = bySession(claims);
					change.accept(proof);
					return proof;
				})), name + ", warm: " + warm);
				assertEquals("verified", result(message(mac.keyId, this::bySession, TS + 2, c -> {
				})));
			});
	}

	@Test
	void aSessionCountsOnlyInItsTime() {
		// The signed time counts here, because nobody knows when the event will be read.
		for (long[] c : new long[][] {{TS - HOUR, 1}, {TS, 1}, {TS + HOUR - 1, 1}, {TS + HOUR, 0},
				{TS - HOUR - 300_000, 1}, {TS - HOUR - 300_001, 0}})
			for (boolean warm : new boolean[] {false, true}) {
				cache.invalidate();
				if (warm)
					result(message(mac.keyId, this::bySession));
				assertEquals(c[1] == 1 ? "verified" : "bad_signature",
						result(message(mac.keyId, this::bySession, c[0], x -> {
						})), c[0] - TS + ", warm: " + warm);
			}
	}

	@Test
	void onlyAnApproveKeyCanIssueASession() {
		assertEquals("insufficient_level",
				result(message(signer.keyId, claims -> bySession(claims, signer, TS - HOUR, TS + HOUR, cert -> {
				}))));
		assertEquals("bad_signature", result(message(mac.keyId, claims -> bySession(claims, mac, TS - HOUR, TS + HOUR,
				cert -> cert.put("parentKeyId", signer.keyId)))));
	}

	@Test
	void hugeNumbersDoNotBreakThePage() {
		var huge = new java.math.BigInteger("9".repeat(30));
		for (String field : List.of("v", "issuedAtMs", "expiresAtMs"))
			assertEquals("bad_signature",
					result(message(mac.keyId,
							claims -> bySession(claims, mac, TS - HOUR, TS + HOUR, cert -> cert.put(field, huge)))),
					field);
		ObjectNode grant = (ObjectNode) OperatorKeyChain.claims(root.grantClaims());
		String changed = OperatorProofs.b64u(OperatorTestKeys.bytes(grant.put("v", huge)));
		put(new PairedOperatorKey(root.keyId(), root.deviceId(), root.deviceName(), root.keyType(), root.level(),
				root.publicKeySpki(), root.credentialId(), root.rpId(), 1, true, "", changed, root.grantProof(),
				root.createdMs(), 0, null, "", "", ""));
		changed();
		assertEquals("untrusted_key", result(message(mac.keyId, mac::proveClaims)));
	}

	// ── Cache ──

	@Test
	void checksEachEventOnlyOnce() {
		var event = message(mac.keyId, mac::proveClaims);
		identity.project(event, false);
		int before = lookups;
		identity.project(event, true);
		assertEquals(before, lookups);
		changed();
		identity.project(event, false);
		assertTrue(lookups > before);
	}

	@Test
	void checksTheCertificateOfASessionOnlyOnce() {
		identity.project(message(mac.keyId, this::bySession), false);
		var proof = sessions.values().iterator().next();
		var certificate = new OperatorVerificationCache.Certificate(OperatorTestKeys.CLUSTER, "forwarded", mac.keyId,
				root.keyType(), mac.spki, proof.path("sessionCert").stringValue(),
				proof.path("sessionCertProof").toString());
		var known = cache.session(certificate, TS, () -> fail("checked again"));
		assertEquals(OperatorProofs.sha256Hex(browserSession.getPublic().getEncoded()), known.sessionKeyId());
		assertEquals(List.of(TS - HOUR, TS + HOUR), List.of(known.issuedAtMs(), known.expiresAtMs()));
	}

	/** Reader 1 has the old keys. Before it is done, reader 2 sees the revocation. */
	@Test
	void anOldReaderCannotBringBackARevokedKey() {
		var event = message(signer.keyId, signer::proveClaims);
		var revoked = OperatorTestKeys.revokeDevice(keys.get(signer.keyId), mac, TS - HOUR);
		boolean[] done = {false};
		var seen = new ArrayList<String>();
		duringLookup = () -> {
			if (done[0])
				return;
			done[0] = true;
			put(revoked);
			changed();
			seen.add(result(event));
		};
		assertEquals("verified", result(event), "its keys were still the old ones");
		assertEquals(List.of("revoked_key"), seen);
		assertEquals("revoked_key", result(event));

		// The same with several events: the change comes between two of them.
		keys.put(signer.keyId, OperatorTestKeys.child(signer, "SIGN", mac, 1, TS - 24 * HOUR));
		changed();
		var second = message(signer.keyId, signer::proveClaims, TS + 1, c -> {
		});
		done[0] = false;
		assertEquals(List.of("verified", "verified"), identity.projectAll(List.of(event, second), false).stream()
				.map(e -> e.details().get("operatorVerification")).toList());
		assertEquals("revoked_key", result(event));
		assertEquals("revoked_key", result(second));
	}

	/** The new reader must not get what a reader with the old stamp stored after it. */
	@Test
	void aReaderWithAnOlderStampDoesNotDisturbTheOthers() {
		var event = message(signer.keyId, signer::proveClaims);
		var old = read();
		put(OperatorTestKeys.revokeDevice(keys.get(signer.keyId), mac, TS - HOUR));
		changed();
		assertEquals("revoked_key", result(event));
		assertEquals(true,
				new OperatorIdentity(() -> old, cache).project(event, false).details().get("operatorVerified"));
		assertEquals("revoked_key", result(event));

		// Here the old reader comes in while the new one works on a page.
		var other = message(mac.keyId, mac::proveClaims);
		changed();
		boolean[] done = {false};
		duringLookup = () -> {
			if (done[0])
				return;
			done[0] = true;
			new OperatorIdentity(() -> old, cache).project(event, false);
		};
		assertEquals(List.of("verified", "revoked_key"), identity.projectAll(List.of(other, event), false).stream()
				.map(e -> e.details().get("operatorVerification")).toList());
	}
}
