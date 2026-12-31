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

import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.security.KeyPair;
import java.security.KeyPairGenerator;
import java.security.Signature;
import java.security.spec.ECGenParameterSpec;
import java.util.UUID;

import tools.jackson.databind.ObjectMapper;
import tools.jackson.databind.node.ArrayNode;
import tools.jackson.databind.node.ObjectNode;

import se.hirt.mcp.tigerteam.OperatorKeys.PairedOperatorKey;

/**
 * Test keys that sign like a Passkey: a P-256 key whose assertions carry the same
 * {@code authenticatorData} and {@code clientDataJSON} as a browser would produce.
 */
final class OperatorTestKeys {
	static final String CLUSTER = "66d0b9fd-c404-414a-8d2a-127601722f41";
	static final ObjectMapper JSON = new ObjectMapper();
	static final String ORIGIN = "http://localhost:8089";

	private OperatorTestKeys() {
	}

	static final class Passkey {
		final KeyPair pair;
		final String spki;
		final String keyId;
		final String credentialId;
		final String deviceId = UUID.randomUUID().toString();
		final String deviceName;
		/** Authenticator flags: UP and UV by default. */
		int flags = 0x05;
		String origin = ORIGIN;
		byte[] rpIdHash = OperatorProofs.LOCALHOST_RP_ID_HASH;

		Passkey(String deviceName) {
			try {
				KeyPairGenerator gen = KeyPairGenerator.getInstance("EC");
				gen.initialize(new ECGenParameterSpec("secp256r1"));
				pair = gen.generateKeyPair();
			} catch (Exception e) {
				throw new IllegalStateException(e);
			}
			byte[] der = pair.getPublic().getEncoded();
			spki = OperatorProofs.b64u(der);
			keyId = OperatorProofs.sha256Hex(der);
			credentialId = OperatorProofs.b64u(keyId.substring(0, 16).getBytes(StandardCharsets.US_ASCII));
			this.deviceName = deviceName;
		}

		OperatorProofs.SignerKey signer() {
			return new OperatorProofs.SignerKey(keyId, OperatorProofs.KEY_WEBAUTHN_ES256, spki);
		}

		ObjectNode keyObject(String level) {
			ObjectNode k = JSON.createObjectNode();
			k.put("keyId", keyId);
			k.put("keyType", OperatorProofs.KEY_WEBAUTHN_ES256);
			k.put("level", level);
			k.put("publicKeySpki", spki);
			k.put("credentialId", credentialId);
			k.put("rpId", "localhost");
			return k;
		}

		/** A WebAuthn assertion over {@code signedInput}. */
		ObjectNode assertion(byte[] signedInput) {
			String challenge = OperatorProofs.webauthnChallenge(signedInput);
			ObjectNode cd = JSON.createObjectNode();
			cd.put("type", "webauthn.get");
			cd.put("challenge", challenge);
			cd.put("origin", origin);
			cd.put("crossOrigin", false);
			byte[] clientData = JSON.writeValueAsString(cd).getBytes(StandardCharsets.UTF_8);
			byte[] authData = ByteBuffer.allocate(37).put(rpIdHash).put((byte) flags).putInt(1).array();
			byte[] data = ByteBuffer.allocate(authData.length + 32).put(authData).put(OperatorProofs.sha256(clientData))
					.array();
			ObjectNode proof = JSON.createObjectNode();
			proof.put("v", 1);
			proof.put("type", "webauthn");
			proof.put("authenticatorData", OperatorProofs.b64u(authData));
			proof.put("clientDataJSON", OperatorProofs.b64u(clientData));
			proof.put("sig", OperatorProofs.b64u(sign("SHA256withECDSA", pair, data)));
			return proof;
		}

		/** Proof over claims, as the console sends it. */
		ObjectNode proveClaims(byte[] claims) {
			return assertion(OperatorProofs.claimsInput(claims));
		}
	}

	static byte[] sign(String algorithm, KeyPair pair, byte[] data) {
		try {
			Signature s = Signature.getInstance(algorithm);
			s.initSign(pair.getPrivate());
			s.update(data);
			return s.sign();
		} catch (Exception e) {
			throw new IllegalStateException(e);
		}
	}

	static byte[] bytes(ObjectNode claims) {
		return JSON.writeValueAsString(claims).getBytes(StandardCharsets.UTF_8);
	}

	static ObjectNode common(String keyId, String action, long ts) {
		ObjectNode c = JSON.createObjectNode();
		c.put("v", 1);
		c.put("clusterId", CLUSTER);
		c.put("keyId", keyId);
		c.put("requestId", "req-" + UUID.randomUUID());
		c.put("ts", ts);
		c.put("nameId", "");
		c.put("action", action);
		c.put("channel", "");
		return c;
	}

	/** A self-signed root of {@code generation}. */
	static PairedOperatorKey root(Passkey p, long generation, String previousRootKeyId, long ts) {
		ObjectNode c = common(p.keyId, "enrollRoot", ts);
		c.put("deviceId", p.deviceId);
		c.put("deviceName", p.deviceName);
		c.put("rootGeneration", generation);
		c.put("previousRootKeyId", previousRootKeyId);
		c.set("key", p.keyObject(OperatorKeys.LEVEL_APPROVE));
		byte[] claims = bytes(c);
		return new PairedOperatorKey(p.keyId, p.deviceId, p.deviceName, OperatorProofs.KEY_WEBAUTHN_ES256,
				OperatorKeys.LEVEL_APPROVE, p.spki, p.credentialId, "localhost", generation, true, "",
				OperatorProofs.b64u(claims), JSON.writeValueAsString(p.proveClaims(claims)), ts, 0, null, "", "", "");
	}

	/** {@code child} paired by {@code parent} at {@code ts}. */
	static PairedOperatorKey child(Passkey child, String level, Passkey parent, long generation, long ts) {
		ObjectNode c = common(parent.keyId, "pairDevice", ts);
		c.put("pairId", "pair-" + UUID.randomUUID());
		c.put("transcript", "00");
		c.put("deviceId", child.deviceId);
		c.put("deviceName", child.deviceName);
		ArrayNode keys = c.putArray("keys");
		keys.add(child.keyObject(level));
		byte[] claims = bytes(c);
		return new PairedOperatorKey(child.keyId, child.deviceId, child.deviceName, OperatorProofs.KEY_WEBAUTHN_ES256,
				level, child.spki, child.credentialId, "localhost", generation, false, parent.keyId,
				OperatorProofs.b64u(claims), JSON.writeValueAsString(parent.proveClaims(claims)), ts, 0, null, "", "",
				"");
	}

	/** {@code row} revoked by a signed {@code revokeDevice} of {@code signer}. */
	static PairedOperatorKey revokeDevice(PairedOperatorKey row, Passkey signer, long ts) {
		ObjectNode c = common(signer.keyId, "revokeDevice", ts);
		c.put("deviceId", row.deviceId());
		c.put("reason", "lost");
		byte[] claims = bytes(c);
		return row.revoked(ts, signer.keyId, OperatorProofs.b64u(claims),
				JSON.writeValueAsString(signer.proveClaims(claims)));
	}

	/** {@code root} ended by a signed {@code resetOperator} naming {@code nextRootKeyId}. */
	static PairedOperatorKey reset(PairedOperatorKey root, Passkey signer, String nextRootKeyId, long ts) {
		ObjectNode c = common(signer.keyId, "resetOperator", ts);
		c.put("generation", root.rootGeneration());
		c.put("nextRootKeyId", nextRootKeyId);
		c.put("reason", "rotation");
		byte[] claims = bytes(c);
		return root.revoked(ts, signer.keyId, OperatorProofs.b64u(claims),
				JSON.writeValueAsString(signer.proveClaims(claims)));
	}
}
