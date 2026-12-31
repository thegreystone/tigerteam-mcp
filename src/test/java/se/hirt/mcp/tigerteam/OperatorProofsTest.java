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

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.math.BigInteger;
import java.nio.charset.StandardCharsets;
import java.security.KeyPair;
import java.security.KeyPairGenerator;
import java.security.interfaces.ECPublicKey;
import java.security.spec.ECFieldFp;
import java.security.spec.ECGenParameterSpec;
import java.security.spec.ECParameterSpec;
import java.security.spec.ECPoint;
import java.security.spec.EllipticCurve;
import java.util.HexFormat;

import org.junit.jupiter.api.Test;

import tools.jackson.databind.node.ObjectNode;

import se.hirt.mcp.tigerteam.OperatorProofs.Level;
import se.hirt.mcp.tigerteam.OperatorProofs.Method;
import se.hirt.mcp.tigerteam.OperatorProofs.Origin;
import se.hirt.mcp.tigerteam.OperatorProofs.ProofException;
import se.hirt.mcp.tigerteam.OperatorTestKeys.Passkey;

class OperatorProofsTest {
	private static final String ONES = "1".repeat(64);
	private static final long NOW = 1_798_677_727_000L;

	/** §3, with the inputs from the spec's first version (#4435). */
	@Test
	void theSharedVectorsReproduce() {
		byte[] claims = ("{\"v\":1,\"clusterId\":\"66d0b9fd-c404-414a-8d2a-127601722f41\",\"keyId\":\"" + ONES
				+ "\",\"requestId\":\"req-test-1\",\"ts\":1798677727000,\"nameId\":\"\",\"action\":\"postMessage\","
				+ "\"channel\":\"team\",\"kind\":\"DIRECTIVE\",\"subject\":\"\",\"bodySha256\":"
				+ "\"e9c4c5b53d6a5f7fa18a788bd91be90701eb02e2ca234b9696c598c3310b7612\",\"replyToSeq\":0,"
				+ "\"broadcast\":false,\"mentions\":[]}").getBytes(StandardCharsets.UTF_8);
		assertEquals("e9c4c5b53d6a5f7fa18a788bd91be90701eb02e2ca234b9696c598c3310b7612",
				OperatorProofs.sha256Hex("Hello team".getBytes(StandardCharsets.UTF_8)));
		assertEquals("0d784dc088964983f4d964b70c0d69e1014f27c51cad8fb95971992227273f71",
				OperatorProofs.sha256Hex(claims));
		assertEquals("b54482e13f54a8a725b2bcf82f84c8ca21740da55793bb994a8b6b93c05b2ffe",
				OperatorProofs.sha256Hex(OperatorProofs.claimsInput(claims)));
		assertEquals("tUSC4T9UqKclsrz4L4TIyiF0DaVXk7uZSotrk8BbL_4",
				OperatorProofs.webauthnChallenge(OperatorProofs.claimsInput(claims)));
		assertEquals("49960de5880e8c687434170f6476605b8fe4aeb9a28632c7995cf3ba831d9763",
				HexFormat.of().formatHex(OperatorProofs.LOCALHOST_RP_ID_HASH));
		byte[] cert = ("{\"v\":1,\"clusterId\":\"66d0b9fd-c404-414a-8d2a-127601722f41\",\"parentKeyId\":\"" + ONES
				+ "\",\"sessionKeyId\":\"" + "2".repeat(64) + "\",\"sessionPublicKeySpki\":\"TEST\",\"level\":\"SIGN\","
				+ "\"issuedAtMs\":1798677727000,\"expiresAtMs\":1798706527000}").getBytes(StandardCharsets.UTF_8);
		assertEquals("32f56186a1e87e25c63895074c2b312f659a3f2e039dd1e41322c7f4ab4b5b51",
				OperatorProofs.sha256Hex(OperatorProofs.sessionCertInput(cert)));
		assertEquals("MvVhhqHofiXGOJUHTCsxL2WaPy4DndHkEyLH9KtLW1E",
				OperatorProofs.webauthnChallenge(OperatorProofs.sessionCertInput(cert)));
	}

	@Test
	void encFramesEachPartWithItsLength() {
		assertArrayEquals(new byte[] {0, 0, 0, 1, 'a', 0, 0, 0, 0}, OperatorProofs.enc("a", ""));
	}

	@Test
	void aRepeatedFieldOrTrailingDataIsRefused() {
		assertThrows(ProofException.class,
				() -> OperatorProofs.parseStrict("{\"v\":1,\"v\":2}".getBytes(StandardCharsets.UTF_8), 100, "claims"));
		assertThrows(ProofException.class,
				() -> OperatorProofs.parseStrict("{\"v\":1} {}".getBytes(StandardCharsets.UTF_8), 100, "claims"));
		assertThrows(ProofException.class, () -> OperatorProofs.parseStrict("[1]".getBytes(), 100, "claims"));
		assertThrows(ProofException.class, () -> OperatorProofs.parseStrict(new byte[200], 100, "claims"));
	}

	@Test
	void base64urlHasOneSpellingOnly() throws ProofException {
		assertArrayEquals(new byte[] {(byte) 0xfb}, OperatorProofs.b64uDecode("-w", "x"));
		assertThrows(ProofException.class, () -> OperatorProofs.b64uDecode("-w==", "x"));
		assertThrows(ProofException.class, () -> OperatorProofs.b64uDecode("+w", "x"));
		// The last character carries unused bits that must be zero.
		assertThrows(ProofException.class, () -> OperatorProofs.b64uDecode("-x", "x"));
	}

	@Test
	void aPasskeyAssertionVerifiesOnlyForItsRequestOriginAndAuthenticator() throws Exception {
		Passkey p = new Passkey("laptop");
		byte[] input = OperatorProofs.claimsInput("{\"v\":1}".getBytes(StandardCharsets.UTF_8));
		ObjectNode proof = p.assertion(input);
		var ok = OperatorProofs.verify(proof, input, p.signer(), Level.APPROVE, Origin.live(8089),
				OperatorTestKeys.CLUSTER, NOW, false);
		assertEquals(Level.APPROVE, ok.level());
		assertEquals(Method.PASSKEY, ok.method());
		// Any localhost port for a forwarded proof, but only this console's port for a live one.
		OperatorProofs.verify(proof, input, p.signer(), Level.APPROVE, Origin.FORWARDED, OperatorTestKeys.CLUSTER, NOW,
				false);
		assertCode("bad_origin", () -> OperatorProofs.verify(proof, input, p.signer(), Level.APPROVE, Origin.live(9000),
				OperatorTestKeys.CLUSTER, NOW, false));
		byte[] other = OperatorProofs.claimsInput("{\"v\":2}".getBytes(StandardCharsets.UTF_8));
		assertCode("bad_signature", () -> OperatorProofs.verify(proof, other, p.signer(), Level.APPROVE,
				Origin.FORWARDED, OperatorTestKeys.CLUSTER, NOW, false));
		Passkey stranger = new Passkey("other");
		assertCode("bad_signature", () -> OperatorProofs.verify(proof, input, stranger.signer(), Level.APPROVE,
				Origin.FORWARDED, OperatorTestKeys.CLUSTER, NOW, false));

		p.flags = 0x01;
		ObjectNode noUv = p.assertion(input);
		assertCode("user_not_verified", () -> OperatorProofs.verify(noUv, input, p.signer(), Level.APPROVE,
				Origin.FORWARDED, OperatorTestKeys.CLUSTER, NOW, false));
		p.flags = 0x05;
		p.origin = "https://localhost:8089";
		ObjectNode https = p.assertion(input);
		assertCode("bad_origin", () -> OperatorProofs.verify(https, input, p.signer(), Level.APPROVE, Origin.FORWARDED,
				OperatorTestKeys.CLUSTER, NOW, false));
		p.origin = OperatorTestKeys.ORIGIN;
		p.rpIdHash = OperatorProofs.sha256("example.com".getBytes(StandardCharsets.US_ASCII));
		ObjectNode otherRp = p.assertion(input);
		assertCode("bad_signature", () -> OperatorProofs.verify(otherRp, input, p.signer(), Level.APPROVE,
				Origin.FORWARDED, OperatorTestKeys.CLUSTER, NOW, false));
	}

	@Test
	void aSignatureWithAnExtraByteIsRefused() {
		Passkey p = new Passkey("laptop");
		byte[] input = OperatorProofs.claimsInput("{}".getBytes(StandardCharsets.UTF_8));
		ObjectNode proof = p.assertion(input);
		byte[] sig = java.util.Base64.getUrlDecoder().decode(proof.path("sig").asString());
		assertTrue(OperatorProofs.isStrictDerEcdsa(sig));
		byte[] longer = java.util.Arrays.copyOf(sig, sig.length + 1);
		assertFalse(OperatorProofs.isStrictDerEcdsa(longer));
		proof.put("sig", OperatorProofs.b64u(longer));
		assertCode("bad_signature", () -> OperatorProofs.verify(proof, input, p.signer(), Level.APPROVE,
				Origin.FORWARDED, OperatorTestKeys.CLUSTER, NOW, false));
	}

	@Test
	void aKeyOffTheCurveOrWithCoordinatesAbovePIsRefused() throws Exception {
		KeyPairGenerator gen = KeyPairGenerator.getInstance("EC");
		gen.initialize(new ECGenParameterSpec("secp256r1"));
		ECPublicKey good = (ECPublicKey) gen.generateKeyPair().getPublic();
		assertTrue(OperatorProofs.isP256(good));
		BigInteger x = good.getW().getAffineX();
		BigInteger y = good.getW().getAffineY();
		BigInteger p = ((ECFieldFp) good.getParams().getCurve().getField()).getP();
		// The same point, written with x + p or y + p, and a point that is not on the curve.
		assertFalse(OperatorProofs.isP256(withPoint(good, new ECPoint(x.add(p), y))));
		assertFalse(OperatorProofs.isP256(withPoint(good, new ECPoint(x, y.add(p)))));
		assertFalse(OperatorProofs.isP256(withPoint(good, new ECPoint(x, y.add(BigInteger.ONE)))));
		// A curve with P-256's order, but another constant b.
		EllipticCurve c = good.getParams().getCurve();
		ECParameterSpec other = new ECParameterSpec(
				new EllipticCurve(c.getField(), c.getA(), c.getB().add(BigInteger.ONE)),
				good.getParams().getGenerator(), good.getParams().getOrder(), 1);
		assertFalse(OperatorProofs.isP256(new FakeKey(good.getW(), other)));
		// Through the SPKI: change the last byte of y.
		byte[] spki = good.getEncoded().clone();
		spki[spki.length - 1] ^= 1;
		assertThrows(ProofException.class, () -> OperatorProofs.publicKey(OperatorProofs.KEY_IOS_P256, spki));
	}

	private static ECPublicKey withPoint(ECPublicKey key, ECPoint w) {
		return new FakeKey(w, key.getParams());
	}

	/** A key as a decoder might produce it without checks of its own. */
	private record FakeKey(ECPoint getW, ECParameterSpec getParams) implements ECPublicKey {
		@Override
		public String getAlgorithm() {
			return "EC";
		}

		@Override
		public String getFormat() {
			return "X.509";
		}

		@Override
		public byte[] getEncoded() {
			return new byte[0];
		}
	}

	@Test
	void anIosKeySignsWithPlainP256AndAPasskeyCannot() throws Exception {
		KeyPairGenerator gen = KeyPairGenerator.getInstance("EC");
		gen.initialize(new ECGenParameterSpec("secp256r1"));
		KeyPair ios = gen.generateKeyPair();
		byte[] spki = ios.getPublic().getEncoded();
		var signer = new OperatorProofs.SignerKey(OperatorProofs.sha256Hex(spki), OperatorProofs.KEY_IOS_P256,
				OperatorProofs.b64u(spki));
		byte[] input = OperatorProofs.claimsInput("{}".getBytes(StandardCharsets.UTF_8));
		ObjectNode proof = OperatorTestKeys.JSON.createObjectNode();
		proof.put("v", 1);
		proof.put("type", "p256");
		proof.put("sig", OperatorProofs.b64u(OperatorTestKeys.sign("SHA256withECDSA", ios, input)));
		assertEquals(Method.IOS, OperatorProofs
				.verify(proof, input, signer, Level.SIGN, Origin.FORWARDED, OperatorTestKeys.CLUSTER, NOW, false)
				.method());
		Passkey p = new Passkey("laptop");
		assertCode("bad_signature", () -> OperatorProofs.verify(proof, input, p.signer(), Level.APPROVE,
				Origin.FORWARDED, OperatorTestKeys.CLUSTER, NOW, false));
	}

	@Test
	void aSessionSignsOnlyAtSignLevelWithinItsLifetime() throws Exception {
		Passkey parent = new Passkey("laptop");
		KeyPairGenerator gen = KeyPairGenerator.getInstance("EC");
		gen.initialize(new ECGenParameterSpec("secp256r1"));
		KeyPair session = gen.generateKeyPair();
		byte[] input = OperatorProofs.claimsInput("{\"action\":\"postMessage\"}".getBytes(StandardCharsets.UTF_8));
		ObjectNode proof = sessionProof(parent, session, input, NOW - 1000, NOW + 3_600_000);
		var v = OperatorProofs.verify(proof, input, parent.signer(), Level.APPROVE, Origin.FORWARDED,
				OperatorTestKeys.CLUSTER, NOW, true);
		assertEquals(Level.SIGN, v.level());
		assertEquals(Method.SESSION, v.method());
		assertEquals(OperatorProofs.sha256Hex(session.getPublic().getEncoded()), v.sessionKeyId());
		// An APPROVE action needs a fresh touch.
		assertCode("fresh_touch_required", () -> OperatorProofs.verify(proof, input, parent.signer(), Level.APPROVE,
				Origin.FORWARDED, OperatorTestKeys.CLUSTER, NOW, false));
		// Expired, too long, or another cluster.
		assertCode("session_expired", () -> OperatorProofs.verify(proof, input, parent.signer(), Level.APPROVE,
				Origin.FORWARDED, OperatorTestKeys.CLUSTER, NOW + 3_600_000, true));
		ObjectNode tooLong = sessionProof(parent, session, input, NOW,
				NOW + OperatorProofs.MAX_SESSION_LIFETIME_MS + 1);
		assertCode("bad_signature", () -> OperatorProofs.verify(tooLong, input, parent.signer(), Level.APPROVE,
				Origin.FORWARDED, OperatorTestKeys.CLUSTER, NOW, true));
		assertCode("bad_signature", () -> OperatorProofs.verify(proof, input, parent.signer(), Level.APPROVE,
				Origin.FORWARDED, "another-cluster", NOW, true));
		// A SIGN key cannot issue a session.
		assertCode("insufficient_level", () -> OperatorProofs.verify(proof, input, parent.signer(), Level.SIGN,
				Origin.FORWARDED, OperatorTestKeys.CLUSTER, NOW, true));
		// The session signature covers this request only.
		byte[] other = OperatorProofs.claimsInput("{\"action\":\"other\"}".getBytes(StandardCharsets.UTF_8));
		assertCode("bad_signature", () -> OperatorProofs.verify(proof, other, parent.signer(), Level.APPROVE,
				Origin.FORWARDED, OperatorTestKeys.CLUSTER, NOW, true));
	}

	@Test
	void aSessionLifetimeIsCheckedWithoutOverflowAndOnlyWithExactIntegers() throws Exception {
		// T-58: bounded epoch milliseconds, exact 8 hours, and v as the integer 1.
		Passkey parent = new Passkey("laptop");
		KeyPairGenerator gen = KeyPairGenerator.getInstance("EC");
		gen.initialize(new ECGenParameterSpec("secp256r1"));
		KeyPair session = gen.generateKeyPair();
		byte[] input = OperatorProofs.claimsInput("{\"action\":\"postMessage\"}".getBytes(StandardCharsets.UTF_8));
		long eight = OperatorProofs.MAX_SESSION_LIFETIME_MS;
		Call exact = () -> OperatorProofs.verify(sessionProof(parent, session, input, NOW - 1000, NOW - 1000 + eight),
				input, parent.signer(), Level.APPROVE, Origin.FORWARDED, OperatorTestKeys.CLUSTER, NOW, true);
		exact.run();
		assertCode("bad_signature",
				() -> OperatorProofs.verify(sessionProof(parent, session, input, NOW - 1000, NOW - 999 + eight), input,
						parent.signer(), Level.APPROVE, Origin.FORWARDED, OperatorTestKeys.CLUSTER, NOW, true));
		// Signed subtraction would wrap here: a huge negative start and a large end.
		assertCode("bad_signature",
				() -> OperatorProofs.verify(sessionProof(parent, session, input, Long.MIN_VALUE + 1, NOW + 1000), input,
						parent.signer(), Level.APPROVE, Origin.FORWARDED, OperatorTestKeys.CLUSTER, NOW, true));
		assertCode("bad_signature", () -> OperatorProofs.verify(sessionProof(parent, session, input, -1, NOW + 1000),
				input, parent.signer(), Level.APPROVE, Origin.FORWARDED, OperatorTestKeys.CLUSTER, NOW, true));
		assertCode("bad_signature",
				() -> OperatorProofs.verify(sessionProof(parent, session, input, Long.MAX_VALUE - 10, Long.MAX_VALUE),
						input, parent.signer(), Level.APPROVE, Origin.FORWARDED, OperatorTestKeys.CLUSTER,
						Long.MAX_VALUE - 5, true));
		// Not an integer, too large for a long, or a number whose low bits happen to be 1.
		for (var edit : java.util.List.<java.util.function.Consumer<ObjectNode>> of(
				c -> c.put("issuedAtMs", (double) (NOW - 1000)), c -> c.put("issuedAtMs", Long.toString(NOW - 1000)),
				c -> c.put("expiresAtMs", BigInteger.TWO.pow(64).add(BigInteger.valueOf(NOW))),
				c -> c.put("v", BigInteger.TWO.pow(32).add(BigInteger.ONE)), c -> c.put("v", 1.0), c -> c.put("v", "1"),
				c -> c.remove("expiresAtMs")))
			assertCode("bad_signature", () -> OperatorProofs
					.verify(sessionProof(parent, session, input, NOW - 1000, NOW + 1000, edit, p -> {
					}), input, parent.signer(), Level.APPROVE, Origin.FORWARDED, OperatorTestKeys.CLUSTER, NOW, true));
		assertCode("bad_signature",
				() -> OperatorProofs.verify(sessionProof(parent, session, input, NOW - 1000, NOW + 1000, c -> {
				}, p -> p.put("v", BigInteger.TWO.pow(32).add(BigInteger.ONE))), input, parent.signer(), Level.APPROVE,
						Origin.FORWARDED, OperatorTestKeys.CLUSTER, NOW, true));
		assertTrue(OperatorProofs.isOne(OperatorTestKeys.JSON.getNodeFactory().numberNode(1)));
		assertFalse(OperatorProofs.isOne(OperatorTestKeys.JSON.getNodeFactory().numberNode(1L << 32 | 1)));
	}

	private static ObjectNode sessionProof(Passkey parent, KeyPair session, byte[] input, long from, long until) {
		return sessionProof(parent, session, input, from, until, c -> {
		}, p -> {
		});
	}

	private static ObjectNode sessionProof(
		Passkey parent, KeyPair session, byte[] input, long from, long until,
		java.util.function.Consumer<ObjectNode> certEdit, java.util.function.Consumer<ObjectNode> proofEdit) {
		byte[] spki = session.getPublic().getEncoded();
		ObjectNode cert = OperatorTestKeys.JSON.createObjectNode();
		cert.put("v", 1);
		cert.put("clusterId", OperatorTestKeys.CLUSTER);
		cert.put("parentKeyId", parent.keyId);
		cert.put("sessionKeyId", OperatorProofs.sha256Hex(spki));
		cert.put("sessionPublicKeySpki", OperatorProofs.b64u(spki));
		cert.put("level", "SIGN");
		cert.put("issuedAtMs", from);
		cert.put("expiresAtMs", until);
		certEdit.accept(cert);
		byte[] certBytes = OperatorTestKeys.bytes(cert);
		ObjectNode proof = OperatorTestKeys.JSON.createObjectNode();
		proof.put("v", 1);
		proof.put("type", "session");
		proof.put("sessionCert", OperatorProofs.b64u(certBytes));
		proof.put("sessionCertProofType", "webauthn");
		proof.set("sessionCertProof", parent.assertion(OperatorProofs.sessionCertInput(certBytes)));
		proof.put("sigFormat", "p1363");
		proof.put("sig", OperatorProofs.b64u(OperatorTestKeys.sign("SHA256withECDSAinP1363Format", session, input)));
		proofEdit.accept(proof);
		return proof;
	}

	private interface Call {
		void run() throws Exception;
	}

	private static void assertCode(String code, Call call) {
		ProofException e = assertThrows(ProofException.class, call::run);
		assertEquals(code, e.code, e.getMessage());
	}
}
