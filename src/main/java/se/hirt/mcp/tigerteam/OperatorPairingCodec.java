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

import java.io.ByteArrayOutputStream;
import java.math.BigInteger;
import java.net.Inet6Address;
import java.net.InetAddress;
import java.net.UnknownHostException;
import java.nio.BufferUnderflowException;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.security.GeneralSecurityException;
import java.security.KeyFactory;
import java.security.MessageDigest;
import java.security.Signature;
import java.security.interfaces.ECPublicKey;
import java.security.spec.ECFieldFp;
import java.security.spec.EllipticCurve;
import java.security.spec.X509EncodedKeySpec;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Base64;
import java.util.HexFormat;
import java.util.List;
import java.util.Locale;
import java.util.UUID;

import javax.crypto.Mac;
import javax.crypto.spec.SecretKeySpec;

/**
 * TT-12e: the QR text, keys, hashes and codes for pairing a phone. Nothing is stored here. Values
 * that are not valid give an {@link IllegalArgumentException}, whose text never contains a secret.
 */
final class OperatorPairingCodec {
	static final int MAX_MACHINES = 5;
	private static final String QR_START = "tigerteam://pair?v=2&d=";
	private static final int QR_FORMAT = 2;
	private static final long MAX_UINT32 = 0xffff_ffffL;
	private static final int MAX_DEVICE_NAME = 80;
	/** An SPKI for P-256 is always these bytes and then the 65 bytes of the point. */
	private static final byte[] SPKI_START = HexFormat.of()
			.parseHex("3059301306072a8648ce3d020106082a8648ce3d030107034200");

	private OperatorPairingCodec() {
	}

	// ── QR text (§4.2) ──

	/**
	 * A machine that the phone can call.
	 *
	 * @param keySha256
	 *            hex, of the public machine key
	 * @param addresses
	 *            one or two, as {@link OperatorAddresses#hostPort} writes them
	 */
	record Machine(String keySha256, List<String> addresses) {
		Machine {
			hash(keySha256);
			addresses = List.copyOf(addresses);
			if (addresses.isEmpty() || addresses.size() > OperatorAddresses.MAX)
				throw new IllegalArgumentException("A machine needs 1 to " + OperatorAddresses.MAX + " addresses.");
			addresses.forEach(Address::parse);
		}
	}

	/** What the QR code contains. It has the one-time secret, so never log or store it. */
	record Invitation(String clusterId, String pairId, byte[] secret, long expiresEpochSec, String rootKeySha256,
			List<Machine> machines) {
		Invitation {
			uuid(clusterId);
			pairIdBytes(pairId);
			requireLength(secret, 32, "The secret");
			if (expiresEpochSec <= 0 || expiresEpochSec > MAX_UINT32)
				throw new IllegalArgumentException("The end of the pairing is not valid.");
			hash(rootKeySha256);
			machines = List.copyOf(machines);
			if (machines.isEmpty() || machines.size() > MAX_MACHINES)
				throw new IllegalArgumentException("A pairing code needs 1 to " + MAX_MACHINES + " machines.");
		}

		String qrText() {
			var out = new ByteArrayOutputStream();
			UUID cluster = uuid(clusterId);
			out.write(QR_FORMAT);
			out.writeBytes(ByteBuffer.allocate(16).putLong(cluster.getMostSignificantBits())
					.putLong(cluster.getLeastSignificantBits()).array());
			out.writeBytes(pairIdBytes(pairId));
			out.writeBytes(secret);
			out.writeBytes(ByteBuffer.allocate(4).putInt((int) expiresEpochSec).array());
			out.writeBytes(hash(rootKeySha256));
			out.write(machines.size());
			for (Machine machine : machines) {
				out.writeBytes(hash(machine.keySha256()));
				out.write(machine.addresses().size());
				for (String text : machine.addresses()) {
					Address address = Address.parse(text);
					out.write(address.ip() instanceof Inet6Address ? 6 : 4);
					out.writeBytes(address.ip().getAddress());
					out.write(address.port() >> 8);
					out.write(address.port());
				}
			}
			return QR_START + base64Url(out.toByteArray());
		}

		/**
		 * Accepts only what {@link #qrText} writes. Does not check whether the pairing has ended.
		 */
		static Invitation parse(String qrText) {
			if (qrText == null || !qrText.startsWith(QR_START))
				throw new IllegalArgumentException("This is not a pairing code of this version.");
			ByteBuffer in = ByteBuffer.wrap(fromBase64Url(qrText.substring(QR_START.length())));
			try {
				if (in.get() != QR_FORMAT)
					throw new IllegalArgumentException("This is not a pairing code of this version.");
				String clusterId = new UUID(in.getLong(), in.getLong()).toString();
				String pairId = base64Url(bytes(in, 16));
				byte[] secret = bytes(in, 32);
				long expires = in.getInt() & MAX_UINT32;
				String rootKey = HexFormat.of().formatHex(bytes(in, 32));
				var machines = new ArrayList<Machine>();
				for (int count = in.get(); machines.size() < count;) {
					String machineKey = HexFormat.of().formatHex(bytes(in, 32));
					var addresses = new ArrayList<String>();
					for (int addressCount = in.get(); addresses.size() < addressCount;)
						addresses.add(Address.read(in));
					machines.add(new Machine(machineKey, addresses));
				}
				if (in.hasRemaining())
					throw new IllegalArgumentException("The pairing code is too long.");
				return new Invitation(clusterId, pairId, secret, expires, rootKey, machines);
			} catch (BufferUnderflowException e) {
				throw new IllegalArgumentException("The pairing code is not complete.");
			}
		}
	}

	private record Address(InetAddress ip, int port) {
		Address {
			// The phone must never send anything to a public address, and it cannot use the others.
			switch (NetworkAddressFilter.classify(ip)) {
			case PRIVATE, TAILSCALE, UNIQUE_LOCAL -> {
			}
			default -> throw new IllegalArgumentException("A phone cannot use this address for pairing.");
			}
			if (port < 1 || port > 0xffff)
				throw new IllegalArgumentException("The port is not valid.");
		}

		static Address parse(String text) {
			int colon = text.lastIndexOf(':');
			if (colon > 0 && text.substring(colon + 1).matches("\\d{1,5}")) {
				InetAddress ip = NetworkAddressFilter.parseLiteral(text.substring(0, colon));
				int port = Integer.parseInt(text.substring(colon + 1));
				if (ip != null && OperatorAddresses.hostPort(ip, port).equals(text))
					return new Address(ip, port);
			}
			throw new IllegalArgumentException("'" + text + "' is not an IP address with a port.");
		}

		static String read(ByteBuffer in) {
			int type = in.get();
			if (type != 4 && type != 6)
				throw new IllegalArgumentException("The pairing code has an unknown type of address.");
			byte[] raw = bytes(in, type == 4 ? 4 : 16);
			try {
				InetAddress ip = InetAddress.getByAddress(raw);
				// Java turns ::ffff:a.b.c.d into IPv4. That address has a shorter form, so refuse it.
				if (ip.getAddress().length != raw.length)
					throw new IllegalArgumentException("The pairing code has an IPv4 address in the form of IPv6.");
				var address = new Address(ip, in.getShort() & 0xffff);
				return OperatorAddresses.hostPort(address.ip(), address.port());
			} catch (UnknownHostException impossible) {
				throw new IllegalStateException(impossible);
			}
		}
	}

	// ── Keys of the phone (§4.4) ──

	/**
	 * @param point
	 *            65 bytes (X9.63), as iOS returns a public key
	 */
	static ECPublicKey publicKey(byte[] point) {
		requireLength(point, 65, "The public key");
		ECPublicKey key;
		try {
			key = (ECPublicKey) KeyFactory.getInstance("EC").generatePublic(new X509EncodedKeySpec(spki(point)));
		} catch (GeneralSecurityException e) {
			throw new IllegalArgumentException("The public key is not valid.");
		}
		// Java does not promise to check this.
		EllipticCurve curve = key.getParams().getCurve();
		BigInteger p = ((ECFieldFp) curve.getField()).getP();
		BigInteger x = key.getW().getAffineX(), y = key.getW().getAffineY();
		BigInteger right = x.pow(3).add(curve.getA().multiply(x)).add(curve.getB());
		if (x.compareTo(p) >= 0 || y.compareTo(p) >= 0 || y.pow(2).subtract(right).mod(p).signum() != 0)
			throw new IllegalArgumentException("The public key is not a point on the curve.");
		return key;
	}

	static byte[] spki(byte[] point) {
		byte[] spki = Arrays.copyOf(SPKI_START, SPKI_START.length + point.length);
		System.arraycopy(point, 0, spki, SPKI_START.length, point.length);
		return spki;
	}

	static String keyId(byte[] point) {
		return TigerTeamTlsAndAuth.sha256Hex(spki(point));
	}

	// ── Messages (§4.4) ──

	/**
	 * The phone's first message.
	 *
	 * @param clusterId
	 *            of this Hub, not from the message
	 * @param pairId
	 *            of the open pairing, not from the message
	 */
	record Claim(String clusterId, String pairId, byte[] signKey, byte[] approveKey, String deviceName, byte[] commit) {
		Claim {
			uuid(clusterId);
			pairIdBytes(pairId);
			publicKey(signKey);
			publicKey(approveKey);
			if (Arrays.equals(signKey, approveKey))
				throw new IllegalArgumentException("The two keys must be different.");
			if (deviceName == null || deviceName.isBlank() || deviceName.length() > MAX_DEVICE_NAME)
				throw new IllegalArgumentException("The device name needs 1 to " + MAX_DEVICE_NAME + " characters.");
			requireLength(commit, 32, "The commitment");
		}

		byte[] mac(byte[] secret) {
			return hmac(secret, enc("tigerteam-pair-claim-v1", utf8(clusterId), utf8(pairId), signKey, approveKey,
					utf8(deviceName), commit));
		}

		boolean hasMac(byte[] secret, byte[] mac) {
			return MessageDigest.isEqual(mac(secret), mac);
		}

		/**
		 * Both sides calculate this, and it gives the {@link OperatorPairingCodec#code}. Refuses a
		 * {@code phoneNonce} that is not the one the phone committed to: with a free choice it
		 * could be changed until the codes are equal.
		 */
		byte[] transcript(byte[] serverNonce, byte[] phoneNonce) {
			requireLength(serverNonce, 32, "The server nonce");
			if (!MessageDigest.isEqual(commit, OperatorPairingCodec.commit(phoneNonce)))
				throw new IllegalArgumentException("The phone nonce does not match the commitment.");
			return sha256(enc("tigerteam-pair-transcript-v1", utf8(clusterId), utf8(pairId), signKey, approveKey,
					utf8(deviceName), commit, serverNonce, phoneNonce));
		}

		/** True if the phone holds both private keys. */
		boolean isSigned(byte[] transcript, byte[] signKeySignature, byte[] approveKeySignature) {
			byte[] input = possessionInput(transcript);
			return verify(signKey, input, signKeySignature) && verify(approveKey, input, approveKeySignature);
		}
	}

	static byte[] commit(byte[] phoneNonce) {
		requireLength(phoneNonce, 32, "The phone nonce");
		return sha256(enc("tigerteam-pair-commit-v1", phoneNonce));
	}

	/** The six digits that the operator compares on the two screens. */
	static String code(byte[] transcript) {
		requireLength(transcript, 32, "The transcript");
		long number = Long.remainderUnsigned(ByteBuffer.wrap(transcript).getLong(), 1_000_000);
		return String.format(Locale.ROOT, "%06d", number);
	}

	/** The phone signs this with each of its keys. */
	static byte[] possessionInput(byte[] transcript) {
		requireLength(transcript, 32, "The transcript");
		return enc("tigerteam-pair-possession-v1", transcript);
	}

	/** With this the phone asks for the result. */
	static byte[] pollMac(byte[] secret, String pairId) {
		pairIdBytes(pairId);
		return hmac(secret, enc("tigerteam-pair-poll-v1", utf8(pairId)));
	}

	static boolean isPollMac(byte[] secret, String pairId, byte[] mac) {
		return MessageDigest.isEqual(pollMac(secret, pairId), mac);
	}

	/**
	 * @param answer
	 *            the exact bytes that are sent
	 */
	static byte[] resultMac(byte[] secret, String pairId, byte[] answer) {
		pairIdBytes(pairId);
		return hmac(secret, enc("tigerteam-pair-result-v1", utf8(pairId), answer));
	}

	// ── Helpers ──

	/** Like {@link MachineIdentityKey#enc}, also for parts that are not text. */
	private static byte[] enc(String label, byte[] ... parts) {
		var out = new ByteArrayOutputStream();
		out.writeBytes(MachineIdentityKey.enc(label));
		for (byte[] part : parts) {
			out.writeBytes(ByteBuffer.allocate(4).putInt(part.length).array());
			out.writeBytes(part);
		}
		return out.toByteArray();
	}

	private static byte[] utf8(String text) {
		return text.getBytes(StandardCharsets.UTF_8);
	}

	private static byte[] sha256(byte[] input) {
		try {
			return MessageDigest.getInstance("SHA-256").digest(input);
		} catch (GeneralSecurityException e) {
			throw new IllegalStateException(e);
		}
	}

	private static byte[] hmac(byte[] secret, byte[] input) {
		requireLength(secret, 32, "The secret");
		try {
			Mac mac = Mac.getInstance("HmacSHA256");
			mac.init(new SecretKeySpec(secret, "HmacSHA256"));
			return mac.doFinal(input);
		} catch (GeneralSecurityException e) {
			throw new IllegalStateException(e);
		}
	}

	private static boolean verify(byte[] point, byte[] input, byte[] signature) {
		if (signature == null)
			return false;
		try {
			Signature verifier = Signature.getInstance("SHA256withECDSA");
			verifier.initVerify(publicKey(point));
			verifier.update(input);
			return verifier.verify(signature);
		} catch (GeneralSecurityException e) {
			return false;
		}
	}

	private static byte[] bytes(ByteBuffer in, int length) {
		var bytes = new byte[length];
		in.get(bytes);
		return bytes;
	}

	private static void requireLength(byte[] bytes, int length, String what) {
		if (bytes == null || bytes.length != length)
			throw new IllegalArgumentException(what + " must have " + length + " bytes.");
	}

	private static byte[] pairIdBytes(String pairId) {
		byte[] bytes = fromBase64Url(pairId);
		requireLength(bytes, 16, "The pairing ID");
		return bytes;
	}

	private static byte[] hash(String hex) {
		if (hex == null || !hex.matches("[0-9a-f]{64}"))
			throw new IllegalArgumentException("The hash of a key must have 64 hex digits in lower case.");
		return HexFormat.of().parseHex(hex);
	}

	/** Only the usual form, because the text itself goes into the hashes. */
	private static UUID uuid(String text) {
		UUID uuid = text == null ? null : UUID.fromString(text);
		if (uuid == null || !uuid.toString().equals(text))
			throw new IllegalArgumentException("The cluster ID must be a UUID in lower case.");
		return uuid;
	}

	private static String base64Url(byte[] bytes) {
		return Base64.getUrlEncoder().withoutPadding().encodeToString(bytes);
	}

	/** Without padding. Java also accepts other forms, but each value must have only one text. */
	private static byte[] fromBase64Url(String text) {
		byte[] bytes = Base64.getUrlDecoder().decode(text == null ? "" : text);
		if (!base64Url(bytes).equals(text))
			throw new IllegalArgumentException("The text is not base64url without padding.");
		return bytes;
	}
}
