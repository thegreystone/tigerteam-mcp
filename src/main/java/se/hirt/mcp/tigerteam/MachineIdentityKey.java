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

import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.channels.FileChannel;
import java.nio.channels.FileLock;
import java.nio.charset.StandardCharsets;
import java.nio.file.AtomicMoveNotSupportedException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.nio.file.StandardOpenOption;
import java.nio.file.attribute.PosixFilePermission;
import java.nio.file.attribute.PosixFilePermissions;
import java.security.GeneralSecurityException;
import java.security.KeyFactory;
import java.security.KeyPair;
import java.security.KeyPairGenerator;
import java.security.PrivateKey;
import java.security.PublicKey;
import java.security.SecureRandom;
import java.security.Signature;
import java.security.spec.ECGenParameterSpec;
import java.security.spec.PKCS8EncodedKeySpec;
import java.security.spec.X509EncodedKeySpec;
import java.time.Instant;
import java.util.Base64;
import java.util.Set;
import java.util.regex.Pattern;

import org.jboss.logging.Logger;

import tools.jackson.databind.JsonNode;
import tools.jackson.databind.ObjectMapper;
import tools.jackson.databind.node.ObjectNode;

/**
 * The long-lived P-256 key of one data directory, in {@code <dataDir>/machine-identity.key}. It
 * signs the TLS certificate of the running process in {@code hello}, so a client that knows the
 * machine can trust a certificate that changes on every start. It never leaves the machine and is
 * never stored in the database: only its public key is replicated.
 */
final class MachineIdentityKey {
	static final String FILE_NAME = "machine-identity.key";
	static final String HELLO_LABEL = "tigerteam-hello-v1";
	static final Pattern NONCE = Pattern.compile("^[A-Za-z0-9._-]{16,128}$");
	private static final Logger LOG = Logger.getLogger(MachineIdentityKey.class);
	private static final Object JVM_LOCK = new Object();
	private static final ObjectMapper JSON = new ObjectMapper();

	private final PrivateKey privateKey;
	private final PublicKey publicKey;
	private final byte[] spki;
	private final String sha256;

	private MachineIdentityKey(PrivateKey privateKey, PublicKey publicKey) {
		this.privateKey = privateKey;
		this.publicKey = publicKey;
		this.spki = publicKey.getEncoded();
		this.sha256 = TigerTeamTlsAndAuth.sha256Hex(spki);
	}

	/** {@code base64url(spkiDer)}, as it travels in heartbeats and {@code hello}. */
	String publicKeyBase64Url() {
		return Base64.getUrlEncoder().withoutPadding().encodeToString(spki);
	}

	/** {@code hex(SHA-256(spkiDer))}. */
	String sha256Hex() {
		return sha256;
	}

	PublicKey publicKey() {
		return publicKey;
	}

	/**
	 * Loads the key, or creates it when the file is missing and {@code mayCreate} is true. A
	 * damaged file is never replaced: the machine would get a new identity that its peers do not
	 * know, so startup stops and the user decides.
	 */
	static MachineIdentityKey loadOrCreate(Path dataDir, boolean mayCreate) {
		synchronized (JVM_LOCK) {
			Path keyFile = dataDir.resolve(FILE_NAME);
			try {
				Files.createDirectories(dataDir);
				try (FileChannel lockChannel = FileChannel.open(dataDir.resolve(FILE_NAME + ".lock"),
						StandardOpenOption.CREATE, StandardOpenOption.WRITE)) {
					FileLock lock = TigerTeamTlsAndAuth.acquireCrossProcessLockWithRetry(lockChannel);
					try {
						if (Files.exists(keyFile))
							return parse(Files.readString(keyFile, StandardCharsets.UTF_8), keyFile);
						if (!mayCreate)
							throw new IllegalStateException(keyFile + " is missing, but this machine's key is "
									+ "already known to the cluster. Restore the file from a backup, or remove the "
									+ "machine's voter entry on purpose before it gets a new identity.");
						MachineIdentityKey created = generate();
						write(dataDir, keyFile, created);
						return created;
					} finally {
						if (lock != null && lock.isValid())
							lock.release();
					}
				}
			} catch (IOException e) {
				throw new IllegalStateException("Cannot read or create " + keyFile, e);
			}
		}
	}

	static MachineIdentityKey parse(String text, Path where) {
		try {
			JsonNode n = JSON.readTree(text);
			if (n == null || !n.isObject() || n.path("v").asInt(0) != 1 || !"ES256".equals(n.path("alg").asString("")))
				throw new IllegalStateException("unknown format");
			byte[] pkcs8 = Base64.getDecoder().decode(n.path("pkcs8").asString(""));
			byte[] spki = Base64.getDecoder().decode(n.path("spki").asString(""));
			if (!TigerTeamTlsAndAuth.sha256Hex(spki).equals(n.path("sha256").asString("")))
				throw new IllegalStateException("sha256 does not match spki");
			KeyFactory kf = KeyFactory.getInstance("EC");
			MachineIdentityKey key = new MachineIdentityKey(kf.generatePrivate(new PKCS8EncodedKeySpec(pkcs8)),
					kf.generatePublic(new X509EncodedKeySpec(spki)));
			// The two halves must belong together, or every hello would fail later and look like an attack.
			byte[] probe = "tigerteam-machine-key-self-check".getBytes(StandardCharsets.UTF_8);
			if (!verify(key.publicKey, probe, key.sign(probe)))
				throw new IllegalStateException("private and public key do not match");
			return key;
		} catch (Exception e) {
			throw new IllegalStateException(where + " is damaged (" + e.getMessage() + "). TigerTeam does not "
					+ "replace it, because the machine would lose its identity. Restore it from a backup, or move "
					+ "it away on purpose to create a new one.", e);
		}
	}

	static MachineIdentityKey generate() {
		try {
			KeyPairGenerator gen = KeyPairGenerator.getInstance("EC");
			// No static SecureRandom: a native image would carry one seeded at build time.
			gen.initialize(new ECGenParameterSpec("secp256r1"));
			KeyPair pair = gen.generateKeyPair();
			return new MachineIdentityKey(pair.getPrivate(), pair.getPublic());
		} catch (GeneralSecurityException e) {
			throw new IllegalStateException("P-256 is not available", e);
		}
	}

	static void write(Path dataDir, Path keyFile, MachineIdentityKey key) throws IOException {
		ObjectNode n = JSON.createObjectNode();
		n.put("v", 1);
		n.put("alg", "ES256");
		n.put("pkcs8", Base64.getEncoder().encodeToString(key.privateKey.getEncoded()));
		n.put("spki", Base64.getEncoder().encodeToString(key.spki));
		n.put("sha256", key.sha256);
		n.put("createdAt", Instant.now().toString());
		byte[] suffix = new byte[6];
		new SecureRandom().nextBytes(suffix);
		Path tmp = dataDir.resolve(".tmp-machine-identity-" + java.util.HexFormat.of().formatHex(suffix) + ".key");
		try {
			// Owner-only before the secret is written, so it is never readable by others, not even briefly.
			if (dataDir.getFileSystem().supportedFileAttributeViews().contains("posix"))
				Files.createFile(tmp, PosixFilePermissions
						.asFileAttribute(Set.of(PosixFilePermission.OWNER_READ, PosixFilePermission.OWNER_WRITE)));
			else
				Files.createFile(tmp);
			if (!TigerTeamTlsAndAuth.restrictToOwnerOnly(tmp))
				LOG.warnf("Cannot limit %s to its owner on this file system. Protect the data directory instead.",
						keyFile);
			Files.writeString(tmp, JSON.writeValueAsString(n) + "\n", StandardCharsets.UTF_8,
					StandardOpenOption.TRUNCATE_EXISTING, StandardOpenOption.WRITE, StandardOpenOption.SYNC);
			try {
				Files.move(tmp, keyFile, StandardCopyOption.ATOMIC_MOVE);
			} catch (AtomicMoveNotSupportedException e) {
				Files.move(tmp, keyFile);
			}
		} finally {
			// Nothing of a failed write stays behind.
			Files.deleteIfExists(tmp);
		}
		TigerTeamTlsAndAuth.restrictToOwnerOnly(keyFile);
	}

	/** {@code enc("tigerteam-hello-v1", clusterId, nonce, certSha256)}. */
	static byte[] helloInput(String clusterId, String nonce, String certSha256Hex) {
		return enc(HELLO_LABEL, clusterId, nonce, certSha256Hex);
	}

	/** {@code base64url} of the DER ECDSA signature over {@link #helloInput}. */
	String helloProof(String clusterId, String nonce, String certSha256Hex) {
		return Base64.getUrlEncoder().withoutPadding()
				.encodeToString(sign(helloInput(clusterId, nonce, certSha256Hex)));
	}

	static boolean verifyHello(PublicKey key, String clusterId, String nonce, String certSha256Hex, String proof) {
		try {
			return verify(key, helloInput(clusterId, nonce, certSha256Hex), Base64.getUrlDecoder().decode(proof));
		} catch (IllegalArgumentException e) {
			return false;
		}
	}

	static PublicKey publicKeyFromBase64Url(String spki) throws GeneralSecurityException {
		return KeyFactory.getInstance("EC").generatePublic(new X509EncodedKeySpec(Base64.getUrlDecoder().decode(spki)));
	}

	/** Each part as a 4-byte big-endian length and its UTF-8 bytes. */
	static byte[] enc(String ... parts) {
		byte[][] bytes = new byte[parts.length][];
		int total = 0;
		for (int i = 0; i < parts.length; i++) {
			bytes[i] = parts[i].getBytes(StandardCharsets.UTF_8);
			total += 4 + bytes[i].length;
		}
		ByteBuffer out = ByteBuffer.allocate(total);
		for (byte[] b : bytes)
			out.putInt(b.length).put(b);
		return out.array();
	}

	private byte[] sign(byte[] data) {
		try {
			Signature s = Signature.getInstance("SHA256withECDSA");
			s.initSign(privateKey);
			s.update(data);
			return s.sign();
		} catch (GeneralSecurityException e) {
			throw new IllegalStateException("Cannot sign with the machine key", e);
		}
	}

	private static boolean verify(PublicKey key, byte[] data, byte[] signature) {
		try {
			Signature s = Signature.getInstance("SHA256withECDSA");
			s.initVerify(key);
			s.update(data);
			return s.verify(signature);
		} catch (GeneralSecurityException e) {
			return false;
		}
	}
}
