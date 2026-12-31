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

import org.junit.jupiter.api.Test;
import se.hirt.mcp.tigerteam.OperatorPasskeyPairingService.Confirmation;
import se.hirt.mcp.tigerteam.OperatorPasskeyPairingService.Key;
import se.hirt.mcp.tigerteam.OperatorPasskeyPairingService.Pending;
import se.hirt.mcp.tigerteam.OperatorPasskeyPairingService.Registered;
import se.hirt.mcp.tigerteam.OperatorPasskeyPairingService.Request;
import se.hirt.mcp.tigerteam.OperatorProofs.Origin;
import se.hirt.mcp.tigerteam.OperatorProofs.ProofException;
import se.hirt.mcp.tigerteam.OperatorTestKeys.Passkey;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.node.ObjectNode;

import java.nio.ByteBuffer;
import java.security.KeyPair;
import java.security.KeyPairGenerator;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Base64;
import java.util.HashSet;
import java.util.List;
import java.util.Set;

import static org.junit.jupiter.api.Assertions.*;
import static se.hirt.mcp.tigerteam.OperatorTestKeys.CLUSTER;

class OperatorPasskeyPairingServiceTest {
	private static final String ES256 = "webauthn_es256", RS256 = "webauthn_rs256";
	private long now = 1_798_718_400_000L, epoch = 7;
	private final Set<String> devices = new HashSet<>(), keys = new HashSet<>();
	private final OperatorPasskeyPairingService service = new OperatorPasskeyPairingService(
			() -> Instant.ofEpochMilli(now), () -> epoch);
	private final Registered registered = new Registered() {
		@Override
		public boolean device(String deviceId) {
			assertFalse(Thread.holdsLock(service), "the database is not read under the lock");
			return devices.contains(deviceId);
		}

		@Override
		public boolean key(String keyId) {
			return keys.contains(keyId);
		}
	};
	private final Passkey laptop = new Passkey("Laptop"), other = new Passkey("Other");

	private static Key key(Passkey p) {
		return new Key(p.keyId, ES256, "APPROVE", p.spki, p.credentialId, "localhost");
	}

	private static Request request(Passkey p) {
		return new Request("request-of-" + p.deviceName, p.deviceId, p.deviceName, key(p));
	}

	private static JsonNode proof(Passkey p, Request r) {
		return p.assertion(OperatorPasskeyPairingService.signedInput(CLUSTER, r));
	}

	private Pending send(Passkey p, Request r) throws ProofException {
		return service.request(CLUSTER, r, proof(p, r), Origin.FORWARDED, registered);
	}

	private Pending send(Passkey p) throws ProofException {
		return send(p, request(p));
	}

	private Confirmation confirm(Pending p) {
		return service.confirm(p.requestId(), p.transcriptHex(), p.deviceId(), p.deviceName(), List.of(p.key()),
				registered);
	}

	private static void conflict(org.junit.jupiter.api.function.Executable call) {
		assertThrows(IllegalStateException.class, call);
	}

	// ── New browser ──

	/** The browser code (T-67) gets the same values. */
	@Test
	void theSignedBytesAreFixed() {
		var r = new Request("req-passkey-0001", "device-0001", "B\u00fcro-PC",
				new Key("1".repeat(64), ES256, "APPROVE", "TEST", "Y3JlZA", "localhost"));
		byte[] input = OperatorPasskeyPairingService.signedInput(CLUSTER, r);
		assertEquals(205, input.length);
		assertEquals("1625061ecd3b5e00a0e09829c1167b836a64356a90bce20bf11dc6dcc2c62ace",
				OperatorProofs.sha256Hex(input));
		assertEquals("FiUGHs07XgCg4JgpwRZ7g2pkNWqQvOIL8R3G3MLGKs4", OperatorProofs.webauthnChallenge(input));
	}

	@Test
	void showsTheRequestToTheOperator() throws Exception {
		assertNull(service.pending());
		var r = request(laptop);
		var expected = new Pending("request-of-Laptop", laptop.deviceId, "Laptop", laptop.keyId.substring(0, 16), 180,
				OperatorProofs.sha256Hex(OperatorPasskeyPairingService.signedInput(CLUSTER, r)), key(laptop));
		assertEquals(expected, send(laptop));
		assertEquals(expected, service.pending());
		now += 1;
		assertEquals(180, service.pending().remainingSeconds());
		now += 178_999;
		assertEquals(1, service.pending().remainingSeconds());
		now += 999;
		assertEquals(1, service.pending().remainingSeconds());
		now += 1;
		assertNull(service.pending());
	}

	@Test
	void theSameRequestCanComeAgain() throws Exception {
		var first = send(laptop);
		now += 60_000;
		var second = send(laptop);
		assertEquals(120, second.remainingSeconds(), "it does not get more time");
		assertEquals(first.transcriptHex(), second.transcriptHex());
		var r = request(laptop);
		conflict(() -> send(laptop, new Request(r.requestId(), r.deviceId(), "Renamed", r.key())));
		var otherCluster = "another-cluster";
		conflict(() -> service.request(otherCluster, r,
				laptop.assertion(OperatorPasskeyPairingService.signedInput(otherCluster, r)), Origin.FORWARDED,
				registered));
		assertEquals("Laptop", service.pending().deviceName());
	}

	@Test
	void onlyOneRequestCanWait() throws Exception {
		send(laptop);
		conflict(() -> send(other));
		now += 179_999;
		conflict(() -> send(other));
		now += 1;
		assertEquals("Other", send(other).deviceName());
	}

	@Test
	void refusesWhatIsAlreadyRegistered() throws Exception {
		devices.add(laptop.deviceId);
		conflict(() -> send(laptop));
		devices.clear();
		keys.add(laptop.keyId);
		conflict(() -> send(laptop));
		assertNull(service.pending());
		keys.clear();
		send(laptop);
	}

	@Test
	void refusesMalformedRequests() {
		var k = key(laptop);
		var bad = new ArrayList<Request>();
		for (String id : new String[] {null, "", "x".repeat(15), "x".repeat(65), "with space in the ID",
				"r\u00e9quest-0123456789"})
			bad.add(new Request(id, "device", "Laptop", k));
		for (String id : new String[] {null, "", " ", "x".repeat(65), "a\nb"})
			bad.add(new Request("x".repeat(16), id, "Laptop", k));
		for (String name : new String[] {null, "", " \t", "x".repeat(81), "a\nb", "a\u202eb", "a\u200bb", "a\u2028b",
				"a\u2029b", "a\ud83d", "a\u0000"})
			bad.add(new Request("x".repeat(16), "device", name, k));
		bad.add(new Request("x".repeat(16), "device", "Laptop", null));
		bad.add(null);
		for (Key wrong : new Key[] {
				new Key(k.keyId(), "ios_se_p256", "APPROVE", k.publicKeySpki(), "Y3JlZA", "localhost"),
				new Key(k.keyId(), null, "APPROVE", k.publicKeySpki(), "Y3JlZA", "localhost"),
				new Key(k.keyId(), ES256, "SIGN", k.publicKeySpki(), "Y3JlZA", "localhost"),
				new Key(k.keyId(), ES256, "APPROVE", k.publicKeySpki(), "Y3JlZA", "example.com"),
				new Key(k.keyId(), ES256, "APPROVE", k.publicKeySpki(), "Y3JlZA", null),
				new Key(k.keyId(), ES256, "APPROVE", k.publicKeySpki(), OperatorProofs.b64u(new byte[1024]),
						"localhost"),
				new Key(other.keyId, ES256, "APPROVE", k.publicKeySpki(), "Y3JlZA", "localhost"),
				new Key(k.keyId().toUpperCase(java.util.Locale.ROOT), ES256, "APPROVE", k.publicKeySpki(), "Y3JlZA",
						"localhost")})
			bad.add(new Request("x".repeat(16), "device", "Laptop", wrong));
		for (Request r : bad)
			assertThrows(IllegalArgumentException.class,
					() -> service.request(CLUSTER, r, JSON_NULL, Origin.FORWARDED, registered), () -> "" + r);
		for (Key wrong : new Key[] {new Key(k.keyId(), ES256, "APPROVE", k.publicKeySpki(), "", "localhost"),
				new Key(k.keyId(), ES256, "APPROVE", k.publicKeySpki(), "Y3JlZA==", "localhost"),
				new Key(k.keyId(), ES256, "APPROVE", null, "Y3JlZA", "localhost"),
				new Key(OperatorProofs.sha256Hex(new byte[] {1, 2, 3}), ES256, "APPROVE", "AQID", "Y3JlZA",
						"localhost")}) {
			var r = new Request("x".repeat(16), "device", "Laptop", wrong);
			assertThrows(ProofException.class,
					() -> service.request(CLUSTER, r, laptop.assertion(new byte[] {1}), Origin.FORWARDED, registered),
					() -> "" + r);
		}
		assertNull(service.pending());
	}

	private static final JsonNode JSON_NULL = null;

	@Test
	void acceptsTheLongestValues() throws Exception {
		var k = new Key(laptop.keyId, ES256, "APPROVE", laptop.spki, OperatorProofs.b64u(new byte[1023]), "localhost");
		send(laptop, new Request("r".repeat(64), "d".repeat(64), "\u00e9".repeat(76) + " \ud83d\udc2f!", k));
	}

	@Test
	void theNewPasskeyHasToSignExactlyThis() throws Exception {
		var r = request(laptop);
		var k = r.key();
		for (Request signed : new Request[] {new Request("another-request-id", r.deviceId(), r.deviceName(), k),
				new Request(r.requestId(), "another", r.deviceName(), k),
				new Request(r.requestId(), r.deviceId(), "Another", k), new Request(r.requestId(), r.deviceId(),
						r.deviceName(), new Key(k.keyId(), ES256, "APPROVE", k.publicKeySpki(), "AAAA", "localhost"))})
			refused("bad_signature", r, proof(laptop, signed));
		refused("bad_signature", r, proof(other, r));
		refused("bad_signature", r, laptop.assertion(OperatorPasskeyPairingService.signedInput("other", r)));
		// The hash is made once, not twice.
		refused("bad_signature", r,
				laptop.assertion(OperatorProofs.sha256(OperatorPasskeyPairingService.signedInput(CLUSTER, r))));
		refused("bad_signature", r, null);
		refused("bad_signature", r, ((ObjectNode) proof(laptop, r)).put("v", 2));
		refused("bad_signature", r, ((ObjectNode) proof(laptop, r)).put("v", new java.math.BigInteger("9".repeat(30))));
		refused("bad_signature", r, ((ObjectNode) proof(laptop, r)).put("type", "p256"));
		refused("fresh_touch_required", r, ((ObjectNode) proof(laptop, r)).put("type", "session"));
		laptop.flags = 1;
		refused("user_not_verified", r, proof(laptop, r));
		laptop.flags = 4;
		refused("user_not_verified", r, proof(laptop, r));
		assertNull(service.pending());
	}

	private void refused(String code, Request r, JsonNode proof) {
		var e = assertThrows(ProofException.class,
				() -> service.request(CLUSTER, r, proof, Origin.FORWARDED, registered));
		assertEquals(code, e.code, e.getMessage());
	}

	@Test
	void theOwnConsoleAcceptsOnlyItsOwnPort() throws Exception {
		var r = request(laptop);
		var proof = proof(laptop, r);
		assertEquals(OperatorPasskeyPairingService.verify(CLUSTER, r, proof, Origin.live(8089)),
				OperatorPasskeyPairingService.verify(CLUSTER, r, proof, Origin.FORWARDED));
		var e = assertThrows(ProofException.class,
				() -> service.request(CLUSTER, r, proof, Origin.live(9000), registered));
		assertEquals("bad_origin", e.code);
	}

	@Test
	void acceptsRsaPasskeys() throws Exception {
		KeyPairGenerator generator = KeyPairGenerator.getInstance("RSA");
		generator.initialize(2048);
		KeyPair pair = generator.generateKeyPair();
		byte[] spki = pair.getPublic().getEncoded();
		var k = new Key(OperatorProofs.sha256Hex(spki), RS256, "APPROVE", OperatorProofs.b64u(spki), "Y3JlZA",
				"localhost");
		var r = new Request("request-with-rsa", "device", "Windows Hello", k);
		var proof = (ObjectNode) proof(laptop, r);
		var decoder = Base64.getUrlDecoder();
		byte[] authData = decoder.decode(proof.path("authenticatorData").stringValue());
		byte[] clientData = decoder.decode(proof.path("clientDataJSON").stringValue());
		proof.put("sig", OperatorProofs.b64u(OperatorTestKeys.sign("SHA256withRSA", pair, ByteBuffer
				.allocate(authData.length + 32).put(authData).put(OperatorProofs.sha256(clientData)).array())));
		assertEquals(k, service.request(CLUSTER, r, proof, Origin.FORWARDED, registered).key());
	}

	// ── Console ──

	@Test
	void addsThePasskey() throws Exception {
		var pending = send(laptop);
		try (var confirmation = confirm(pending)) {
			confirmation.completed();
			assertNull(service.pending());
		}
		keys.add(laptop.keyId);
		send(other);
		conflict(() -> confirm(pending));
		assertEquals("Other", service.pending().deviceName());
	}

	@Test
	void theOperatorSignsExactlyThisPasskey() throws Exception {
		conflict(() -> service.confirm("request-of-Laptop", "", "", "", List.of(), registered));
		var p = send(laptop);
		var k = p.key();
		var id = p.requestId();
		var hex = p.transcriptHex();
		var device = p.deviceId();
		var one = List.of(k);
		conflict(() -> service.confirm("request-of-Other", hex, device, "Laptop", one, registered));
		conflict(() -> service.confirm(null, hex, device, "Laptop", one, registered));
		conflict(() -> service.confirm(id, "0".repeat(64), device, "Laptop", one, registered));
		conflict(() -> service.confirm(id, null, device, "Laptop", one, registered));
		conflict(() -> service.confirm(id, hex, "other", "Laptop", one, registered));
		conflict(() -> service.confirm(id, hex, device, "Other", one, registered));
		conflict(() -> service.confirm(id, hex, device, "Laptop", List.of(), registered));
		conflict(() -> service.confirm(id, hex, device, "Laptop", null, registered));
		conflict(() -> service.confirm(id, hex, device, "Laptop", List.of(k, key(other)), registered));
		conflict(() -> service.confirm(id, hex, device, "Laptop", List.of(key(other)), registered));
		conflict(() -> service.confirm(id, hex, device, "Laptop",
				List.of(new Key(k.keyId(), RS256, "APPROVE", k.publicKeySpki(), k.credentialId(), "localhost")),
				registered));
		confirm(p).completed();
	}

	/** Another request can have used the ID after this one began to wait. */
	@Test
	void checksAgainWhetherItIsRegistered() throws Exception {
		var pending = send(laptop);
		devices.add(laptop.deviceId);
		conflict(() -> confirm(pending));
		devices.clear();
		keys.add(laptop.keyId);
		conflict(() -> confirm(pending));
		keys.clear();
		assertThrows(UnsupportedOperationException.class, () -> service.confirm(pending.requestId(),
				pending.transcriptHex(), pending.deviceId(), "Laptop", List.of(pending.key()), new Registered() {
					@Override
					public boolean device(String deviceId) {
						throw new UnsupportedOperationException("the database is broken");
					}

					@Override
					public boolean key(String keyId) {
						return false;
					}
				}));
		confirm(pending).completed();
		assertNull(service.pending());
	}

	@Test
	void theOperatorCanTryAgainIfItWasNotStored() throws Exception {
		var pending = send(laptop);
		var first = confirm(pending);
		conflict(() -> confirm(pending));
		first.close();
		var second = confirm(pending);
		first.close();
		first.completed();
		conflict(() -> confirm(pending));
		assertNotNull(service.pending(), "the first one is over");
		second.completed();
		second.close();
		assertNull(service.pending());
	}

	@Test
	void nothingEndsItWhileItIsStored() throws Exception {
		var pending = send(laptop);
		now += 179_999;
		var confirmation = confirm(pending);
		now += 60_000;
		assertEquals(0, service.pending().remainingSeconds());
		conflict(() -> service.deny(pending.requestId()));
		conflict(() -> send(other));
		assertEquals(pending.transcriptHex(), send(laptop).transcriptHex());
		confirmation.close();
		assertNull(service.pending(), "now its time is over");
		conflict(() -> confirm(pending));
	}

	@Test
	void theOperatorCanDeny() throws Exception {
		assertFalse(service.deny("request-of-Laptop"));
		var pending = send(laptop);
		assertFalse(service.deny("request-of-Other"));
		assertFalse(service.deny(null));
		assertNotNull(service.pending());
		assertTrue(service.deny(pending.requestId()));
		assertNull(service.pending());
		conflict(() -> confirm(pending));
		send(other);
		assertFalse(service.deny(pending.requestId()));
		now += 180_000;
		assertFalse(service.deny("request-of-Other"));
	}

	@Test
	void aRequestDoesNotSurviveAChangeOfTheHub() throws Exception {
		var pending = send(laptop);
		var confirmation = confirm(pending);
		epoch = 8;
		assertNull(service.pending());
		var next = send(laptop);
		confirmation.completed();
		confirmation.close();
		assertEquals(next, service.pending(), "the old confirmation does not end the new request");
		epoch = -1;
		assertNull(service.pending());
		conflict(() -> confirm(next));
		conflict(() -> send(laptop));
		epoch = 8;
		assertNull(service.pending());
	}
}
