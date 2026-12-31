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

import java.math.BigInteger;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.security.GeneralSecurityException;
import java.security.KeyFactory;
import java.security.MessageDigest;
import java.security.PublicKey;
import java.security.Signature;
import java.security.interfaces.ECPublicKey;
import java.security.interfaces.RSAPublicKey;
import java.security.spec.ECFieldFp;
import java.security.spec.ECParameterSpec;
import java.security.spec.ECPoint;
import java.security.spec.EllipticCurve;
import java.security.spec.X509EncodedKeySpec;
import java.util.Base64;
import java.util.HexFormat;
import java.util.regex.Pattern;

import tools.jackson.core.JacksonException;
import tools.jackson.core.StreamReadFeature;
import tools.jackson.databind.DeserializationFeature;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.json.JsonMapper;

/**
 * Verifies the proofs of signed operator requests (TT-12c §2.2). Every check that fails throws
 * {@link ProofException}, so a caller cannot forget to look at a result. Nothing here reads the
 * database: which key may sign is decided by {@link OperatorKeyChain}.
 */
final class OperatorProofs {
	static final String CLAIMS_LABEL = "tigerteam-operator-claims-v1";
	static final String SESSION_CERT_LABEL = "tigerteam-session-cert-v1";
	static final String PASSKEY_REQUEST_LABEL = "tigerteam-passkey-request-v1";

	static final int MAX_CLAIMS_BYTES = 16 * 1024;
	static final int MAX_SESSION_CERT_BYTES = 4 * 1024;
	static final long MAX_SESSION_LIFETIME_MS = 8L * 60 * 60 * 1000;
	static final long MAX_CLOCK_SKEW_MS = 5L * 60 * 1000;

	static final String KEY_WEBAUTHN_ES256 = "webauthn_es256";
	static final String KEY_WEBAUTHN_RS256 = "webauthn_rs256";
	static final String KEY_IOS_P256 = "ios_se_p256";

	/** {@code SHA-256("localhost")}: the only relying party a Passkey may be bound to. */
	static final byte[] LOCALHOST_RP_ID_HASH = sha256("localhost".getBytes(StandardCharsets.US_ASCII));
	private static final int FLAG_UP = 0x01;
	private static final int FLAG_UV = 0x04;
	private static final Pattern FORWARDED_ORIGIN = Pattern.compile("^http://localhost:([1-9][0-9]{0,4})$");
	private static final Pattern HEX64 = Pattern.compile("^[0-9a-f]{64}$");

	/** Rejects a repeated field name: two readers could otherwise see two different requests. */
	static final JsonMapper STRICT = JsonMapper.builder().enable(StreamReadFeature.STRICT_DUPLICATE_DETECTION)
			.enable(DeserializationFeature.FAIL_ON_TRAILING_TOKENS).build();

	private OperatorProofs() {
	}

	enum Level {
		SIGN, APPROVE;

		boolean covers(Level required) {
			return this == APPROVE || required == SIGN;
		}
	}

	/** How the operator proved presence, as stored with the event ({@code operatorAuthMethod}). */
	enum Method {
		PASSKEY("passkey"), SESSION("session"), IOS("ios");

		final String wire;

		Method(String wire) {
			this.wire = wire;
		}
	}

	/** A refused proof, with the code the API reports. */
	static final class ProofException extends Exception {
		private static final long serialVersionUID = 1L;
		final String code;

		ProofException(String code, String message) {
			super(message);
			this.code = code;
		}
	}

	/**
	 * Which {@code origin} a WebAuthn proof may carry: exactly the console of this process, or for
	 * a proof that was made on another machine and forwarded (or that is checked again when read),
	 * any {@code http://localhost:<port>}.
	 */
	record Origin(int livePort) {
		static final Origin FORWARDED = new Origin(0);

		static Origin live(int port) {
			if (port < 1 || port > 65535)
				throw new IllegalArgumentException("port " + port);
			return new Origin(port);
		}

		boolean accepts(String origin) {
			if (livePort > 0)
				return ("http://localhost:" + livePort).equals(origin);
			var m = FORWARDED_ORIGIN.matcher(origin);
			return m.matches() && Integer.parseInt(m.group(1)) <= 65535;
		}
	}

	/** A registered key as the proofs need it. */
	record SignerKey(String keyId, String keyType, String publicKeySpki) {
	}

	/** What a valid proof established. */
	record Verified(Level level, Method method, String sessionKeyId) {
	}

	/** {@code uint32be(len) || bytes} for each part. */
	static byte[] enc(byte[] ... parts) {
		int total = 0;
		for (byte[] p : parts)
			total += 4 + p.length;
		ByteBuffer out = ByteBuffer.allocate(total);
		for (byte[] p : parts)
			out.putInt(p.length).put(p);
		return out.array();
	}

	static byte[] enc(String ... parts) {
		byte[][] bytes = new byte[parts.length][];
		for (int i = 0; i < parts.length; i++)
			bytes[i] = parts[i].getBytes(StandardCharsets.UTF_8);
		return enc(bytes);
	}

	static byte[] claimsInput(byte[] claimsBytes) {
		return enc(CLAIMS_LABEL.getBytes(StandardCharsets.UTF_8), claimsBytes);
	}

	static byte[] sessionCertInput(byte[] certBytes) {
		return enc(SESSION_CERT_LABEL.getBytes(StandardCharsets.UTF_8), certBytes);
	}

	/** The {@code challenge} a WebAuthn assertion over {@code signedInput} must carry. */
	static String webauthnChallenge(byte[] signedInput) {
		return b64u(sha256(signedInput));
	}

	static String b64u(byte[] bytes) {
		return Base64.getUrlEncoder().withoutPadding().encodeToString(bytes);
	}

	/**
	 * Decodes unpadded base64url and refuses anything that does not encode back to the same text,
	 * so one value has exactly one spelling.
	 */
	static byte[] b64uDecode(String text, String what) throws ProofException {
		if (text == null || text.isEmpty() || text.indexOf('=') >= 0)
			throw new ProofException("bad_signature", what + " is not unpadded base64url");
		try {
			byte[] out = Base64.getUrlDecoder().decode(text);
			if (!b64u(out).equals(text))
				throw new ProofException("bad_signature", what + " is not canonical base64url");
			return out;
		} catch (IllegalArgumentException e) {
			throw new ProofException("bad_signature", what + " is not base64url");
		}
	}

	static byte[] sha256(byte[] data) {
		try {
			return MessageDigest.getInstance("SHA-256").digest(data);
		} catch (GeneralSecurityException e) {
			throw new IllegalStateException(e);
		}
	}

	static String sha256Hex(byte[] data) {
		return HexFormat.of().formatHex(sha256(data));
	}

	static boolean isKeyId(String s) {
		return s != null && HEX64.matcher(s).matches();
	}

	/** Parses signed JSON: one object, no repeated names, nothing after it. */
	static JsonNode parseStrict(byte[] json, int maxBytes, String what) throws ProofException {
		if (json.length > maxBytes)
			throw new ProofException("bad_signature", what + " is larger than " + maxBytes + " bytes");
		try {
			JsonNode n = STRICT.readTree(json);
			if (n == null || !n.isObject())
				throw new ProofException("bad_signature", what + " is not a JSON object");
			return n;
		} catch (JacksonException e) {
			throw new ProofException("bad_signature", what + " is not valid JSON: " + e.getOriginalMessage());
		}
	}

	/**
	 * Checks {@code proof} over {@code signedInput} for {@code signer}.
	 *
	 * @param signer
	 *            the registered key: the signing key itself, or the parent {@code APPROVE} key of a
	 *            session
	 * @param signerLevel
	 *            the level the key was registered with
	 * @param allowSession
	 *            false where a fresh touch is required ({@code APPROVE} actions, enrollment)
	 */
	static Verified verify(
		JsonNode proof, byte[] signedInput, SignerKey signer, Level signerLevel, Origin origin, String clusterId,
		long nowMs, boolean allowSession) throws ProofException {
		if (proof == null || !proof.isObject() || !isOne(proof.get("v")))
			throw new ProofException("bad_signature", "proof must be an object with v 1");
		String type = proof.path("type").asString("");
		switch (type) {
		case "p256" -> {
			if (!KEY_IOS_P256.equals(signer.keyType()))
				throw new ProofException("bad_signature", "a p256 proof needs an iOS key");
			verifyP256(publicKey(signer), signedInput, proof);
			return new Verified(signerLevel, Method.IOS, "");
		}
		case "webauthn" -> {
			verifyWebAuthn(signer, signedInput, proof, origin);
			return new Verified(signerLevel, Method.PASSKEY, "");
		}
		case "session" -> {
			if (!allowSession)
				throw new ProofException("fresh_touch_required", "this action needs a fresh Passkey touch");
			if (signerLevel != Level.APPROVE)
				throw new ProofException("insufficient_level", "only an APPROVE key can issue a session");
			String sessionKeyId = verifySession(signer, signedInput, proof, origin, clusterId, nowMs);
			return new Verified(Level.SIGN, Method.SESSION, sessionKeyId);
		}
		default -> throw new ProofException("bad_signature", "unknown proof type");
		}
	}

	static void verifyP256(PublicKey key, byte[] signedInput, JsonNode proof) throws ProofException {
		byte[] sig = b64uDecode(proof.path("sig").asString(""), "sig");
		if (!(key instanceof ECPublicKey) || !isStrictDerEcdsa(sig) || !check("SHA256withECDSA", key, signedInput, sig))
			throw new ProofException("bad_signature", "the signature does not verify");
	}

	static void verifyWebAuthn(SignerKey signer, byte[] signedInput, JsonNode proof, Origin origin)
			throws ProofException {
		boolean ec = KEY_WEBAUTHN_ES256.equals(signer.keyType());
		if (!ec && !KEY_WEBAUTHN_RS256.equals(signer.keyType()))
			throw new ProofException("bad_signature", "a webauthn proof needs a Passkey");
		byte[] authData = b64uDecode(proof.path("authenticatorData").asString(""), "authenticatorData");
		byte[] clientData = b64uDecode(proof.path("clientDataJSON").asString(""), "clientDataJSON");
		byte[] sig = b64uDecode(proof.path("sig").asString(""), "sig");
		JsonNode cd = parseStrict(clientData, 8 * 1024, "clientDataJSON");
		if (!"webauthn.get".equals(cd.path("type").asString("")))
			throw new ProofException("bad_signature", "clientDataJSON.type must be webauthn.get");
		byte[] expected = webauthnChallenge(signedInput).getBytes(StandardCharsets.US_ASCII);
		if (!MessageDigest.isEqual(expected, cd.path("challenge").asString("").getBytes(StandardCharsets.US_ASCII)))
			throw new ProofException("bad_signature", "the challenge does not match the request");
		JsonNode cross = cd.get("crossOrigin");
		if (cross != null && !(cross.isBoolean() && !cross.asBoolean()))
			throw new ProofException("bad_signature", "cross-origin assertions are refused");
		if (!cd.path("origin").isString() || !origin.accepts(cd.path("origin").asString()))
			throw new ProofException("bad_origin", "the Passkey was used on another origin");
		if (authData.length < 37)
			throw new ProofException("bad_signature", "authenticatorData is too short");
		if (!MessageDigest.isEqual(LOCALHOST_RP_ID_HASH, java.util.Arrays.copyOf(authData, 32)))
			throw new ProofException("bad_signature", "the Passkey belongs to another relying party");
		int flags = authData[32] & 0xff;
		if ((flags & (FLAG_UP | FLAG_UV)) != (FLAG_UP | FLAG_UV))
			throw new ProofException("user_not_verified", "the authenticator did not verify the user");
		byte[] data = new byte[authData.length + 32];
		System.arraycopy(authData, 0, data, 0, authData.length);
		System.arraycopy(sha256(clientData), 0, data, authData.length, 32);
		PublicKey key = publicKey(signer);
		boolean ok;
		if (ec)
			ok = key instanceof ECPublicKey && isStrictDerEcdsa(sig) && check("SHA256withECDSA", key, data, sig);
		else
			ok = key instanceof RSAPublicKey rsa && rsa.getModulus().bitLength() >= 2048
					&& check("SHA256withRSA", key, data, sig);
		if (!ok)
			throw new ProofException("bad_signature", "the signature does not verify");
	}

	/** The last millisecond of the year 9999: far beyond any session, and far from overflow. */
	static final long MAX_EPOCH_MS = 253_402_300_799_999L;

	/** Exactly the integer 1, not 1.0, "1" or a large number whose low bits are 1. */
	static boolean isOne(JsonNode n) {
		return n != null && n.isIntegralNumber() && n.canConvertToInt() && n.intValue() == 1;
	}

	/** A time in epoch milliseconds: an integer from 0 to {@link #MAX_EPOCH_MS}. */
	static long epochMs(JsonNode n) throws ProofException {
		if (n == null || !n.isIntegralNumber() || !n.canConvertToLong() || n.longValue() < 0
				|| n.longValue() > MAX_EPOCH_MS)
			throw new ProofException("bad_signature", "the session certificate has no valid lifetime");
		return n.longValue();
	}

	/** @return the session key ID */
	private static String verifySession(
		SignerKey parent, byte[] signedInput, JsonNode proof, Origin origin, String clusterId, long nowMs)
			throws ProofException {
		byte[] certBytes = b64uDecode(proof.path("sessionCert").asString(""), "sessionCert");
		JsonNode cert = parseStrict(certBytes, MAX_SESSION_CERT_BYTES, "sessionCert");
		if (!"webauthn".equals(proof.path("sessionCertProofType").asString(""))
				|| !"p1363".equals(proof.path("sigFormat").asString("")))
			throw new ProofException("bad_signature", "a session needs a webauthn certificate and a P1363 signature");
		if (!isOne(cert.get("v")) || !clusterId.equals(cert.path("clusterId").asString(null))
				|| !parent.keyId().equals(cert.path("parentKeyId").asString(null))
				|| !"SIGN".equals(cert.path("level").asString(null)))
			throw new ProofException("bad_signature", "the session certificate does not belong to this key");
		// T-58: both are bounded epoch milliseconds, so no difference or sum below can overflow.
		long from = epochMs(cert.get("issuedAtMs"));
		long until = epochMs(cert.get("expiresAtMs"));
		if (until <= from || until - from > MAX_SESSION_LIFETIME_MS)
			throw new ProofException("bad_signature", "a session lasts at most 8 hours");
		if (nowMs >= until || from - MAX_CLOCK_SKEW_MS > nowMs)
			throw new ProofException("session_expired", "the session has expired");
		// The certificate is signed by a fresh touch of the parent Passkey. A session cannot issue a session.
		JsonNode certProof = proof.path("sessionCertProof");
		verifyWebAuthn(parent, sessionCertInput(certBytes), certProof, origin);
		String spkiText = cert.path("sessionPublicKeySpki").asString("");
		byte[] spki = b64uDecode(spkiText, "sessionPublicKeySpki");
		if (!sha256Hex(spki).equals(cert.path("sessionKeyId").asString(null)))
			throw new ProofException("bad_signature", "sessionKeyId does not match the session key");
		PublicKey sessionKey = publicKey(KEY_IOS_P256, spki);
		byte[] sig = b64uDecode(proof.path("sig").asString(""), "sig");
		if (sig.length != 64 || !(sessionKey instanceof ECPublicKey)
				|| !check("SHA256withECDSAinP1363Format", sessionKey, signedInput, sig))
			throw new ProofException("bad_signature", "the session signature does not verify");
		return cert.path("sessionKeyId").asString();
	}

	static PublicKey publicKey(SignerKey key) throws ProofException {
		return publicKey(key.keyType(), b64uDecode(key.publicKeySpki(), "publicKeySpki"));
	}

	/** Parses an SPKI and checks that it is the kind of key its type promises. */
	static PublicKey publicKey(String keyType, byte[] spki) throws ProofException {
		try {
			if (KEY_WEBAUTHN_RS256.equals(keyType)) {
				PublicKey k = KeyFactory.getInstance("RSA").generatePublic(new X509EncodedKeySpec(spki));
				if (!(k instanceof RSAPublicKey rsa) || rsa.getModulus().bitLength() < 2048)
					throw new ProofException("bad_key", "an RSA Passkey needs at least 2048 bits");
				return k;
			}
			if (!KEY_WEBAUTHN_ES256.equals(keyType) && !KEY_IOS_P256.equals(keyType))
				throw new ProofException("bad_key", "unknown key type " + keyType);
			PublicKey k = KeyFactory.getInstance("EC").generatePublic(new X509EncodedKeySpec(spki));
			if (!(k instanceof ECPublicKey ec) || ec.getParams().getCurve().getField().getFieldSize() != 256
					|| !isP256(ec))
				throw new ProofException("bad_key", "only P-256 keys are accepted");
			return k;
		} catch (GeneralSecurityException | IllegalArgumentException e) {
			throw new ProofException("bad_key", "the public key cannot be read");
		}
	}

	private static final BigInteger P256_ORDER = new BigInteger(
			"ffffffff00000000ffffffffffffffffbce6faada7179e84f3b9cac2fc632551", 16);

	private static final BigInteger P256_P = new BigInteger(
			"ffffffff00000001000000000000000000000000ffffffffffffffffffffffff", 16);
	private static final BigInteger P256_A = P256_P.subtract(BigInteger.valueOf(3));
	private static final BigInteger P256_B = new BigInteger(
			"5ac635d8aa3a93e7b3ebbd55769886bc651d06b0cc53b0f63bce3c3e27d2604b", 16);
	private static final ECPoint P256_G = new ECPoint(
			new BigInteger("6b17d1f2e12c4247f8bce6e563a440f277037d812deb33a0f4a13945d898c296", 16),
			new BigInteger("4fe342e2fe1a7f9b8ee7eb4a7c0f9e162bce33576b315ececbb6406837bf51f5", 16));

	/**
	 * Exactly the curve P-256, also when the SPKI spells its parameters out, and a point on it
	 * whose coordinates are below p: a key has only one encoding and so only one key ID.
	 */
	static boolean isP256(ECPublicKey key) {
		ECParameterSpec params = key.getParams();
		EllipticCurve curve = params.getCurve();
		if (!(curve.getField() instanceof ECFieldFp field) || !field.getP().equals(P256_P)
				|| !curve.getA().equals(P256_A) || !curve.getB().equals(P256_B) || !params.getOrder().equals(P256_ORDER)
				|| params.getCofactor() != 1 || !params.getGenerator().equals(P256_G))
			return false;
		ECPoint w = key.getW();
		if (w == ECPoint.POINT_INFINITY)
			return false;
		BigInteger x = w.getAffineX();
		BigInteger y = w.getAffineY();
		if (x.signum() < 0 || x.compareTo(P256_P) >= 0 || y.signum() < 0 || y.compareTo(P256_P) >= 0)
			return false;
		BigInteger right = x.pow(3).add(P256_A.multiply(x)).add(P256_B).mod(P256_P);
		return y.multiply(y).mod(P256_P).equals(right);
	}

	private static boolean check(String algorithm, PublicKey key, byte[] data, byte[] sig) {
		try {
			Signature s = Signature.getInstance(algorithm);
			s.initVerify(key);
			s.update(data);
			return s.verify(sig);
		} catch (GeneralSecurityException | IllegalArgumentException e) {
			return false;
		}
	}

	/**
	 * An ECDSA signature in DER with minimal lengths and integers, and nothing after it: the same
	 * signature must have only one encoding.
	 */
	static boolean isStrictDerEcdsa(byte[] sig) {
		if (sig.length < 8 || sig.length > 72 || sig[0] != 0x30)
			return false;
		int len = sig[1] & 0xff;
		if (len >= 0x80 || len != sig.length - 2)
			return false;
		int pos = 2;
		for (int i = 0; i < 2; i++) {
			if (pos + 2 > sig.length || sig[pos] != 0x02)
				return false;
			int n = sig[pos + 1] & 0xff;
			pos += 2;
			if (n == 0 || n > 33 || pos + n > sig.length)
				return false;
			// Positive and minimal: no leading zero unless the next byte has its high bit set.
			if ((sig[pos] & 0x80) != 0)
				return false;
			if (n > 1 && sig[pos] == 0 && (sig[pos + 1] & 0x80) == 0)
				return false;
			pos += n;
		}
		return pos == sig.length;
	}
}
