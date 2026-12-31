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

import javax.crypto.Mac;
import javax.crypto.spec.SecretKeySpec;
import javax.net.ssl.KeyManagerFactory;
import javax.net.ssl.SSLContext;
import javax.net.ssl.SSLEngine;
import javax.net.ssl.SSLSession;
import javax.net.ssl.TrustManager;
import javax.net.ssl.X509ExtendedTrustManager;
import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.math.BigInteger;
import java.net.InetAddress;
import java.net.InetSocketAddress;
import java.net.Socket;
import java.net.URI;
import java.nio.channels.FileChannel;
import java.nio.channels.FileLock;
import java.nio.channels.OverlappingFileLockException;
import java.nio.charset.StandardCharsets;
import java.nio.file.AtomicMoveNotSupportedException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.nio.file.StandardOpenOption;
import java.nio.file.attribute.AclEntry;
import java.nio.file.attribute.AclEntryPermission;
import java.nio.file.attribute.AclEntryType;
import java.nio.file.attribute.AclFileAttributeView;
import java.nio.file.attribute.PosixFilePermission;
import java.security.GeneralSecurityException;
import java.security.KeyPair;
import java.security.KeyPairGenerator;
import java.security.KeyStore;
import java.security.MessageDigest;
import java.security.PrivateKey;
import java.security.SecureRandom;
import java.security.Signature;
import java.security.cert.Certificate;
import java.security.cert.CertificateException;
import java.security.cert.CertificateFactory;
import java.security.cert.X509Certificate;
import java.security.spec.ECGenParameterSpec;
import java.time.Instant;
import java.time.ZoneOffset;
import java.time.format.DateTimeFormatter;
import java.time.temporal.ChronoUnit;
import java.util.HexFormat;
import java.util.Iterator;
import java.util.Locale;
import java.util.Map;
import java.util.EnumSet;
import java.util.List;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;

/**
 * Pure-JCA ephemeral EC P-256 self-signed TLS 1.3 identity generator and RFC 9266-style
 * TLS-certificate-bound mutual HMAC-SHA256 cluster authenticator.
 * <p>
 * Uses zero internal {@code sun.*} APIs and zero external cryptography dependencies so it works
 * identically across Java 25 JVMs and GraalVM native binaries on Windows, Linux, and macOS:
 * <ul>
 * <li><b>Zero-secret discovery proof ({@code GET /api/cluster/hello}):</b> Spokes send only a
 * random {@code X-TigerTeam-Nonce}. The Hub proves possession of {@code TIGERTEAM_AUTH_TOKEN} bound
 * to its active TLS leaf certificate ({@code tls-cert-sha256:<hex>}) before the Spoke ever sends an
 * authenticated request.</li>
 * <li><b>Channel-bound signed requests:</b> Every cluster request signs the peer TLS certificate
 * SHA-256, HTTP method, path+query, timestamp, random nonce, and SHA-256 of the body with
 * {@code HMAC-SHA256(TIGERTEAM_AUTH_TOKEN, ...)}, preventing credential leaks to rogue peers,
 * replay attacks, and active Wi-Fi MITM attacks.</li>
 * </ul>
 */
public final class TigerTeamTlsAndAuth {

	public static final String HEADER_HELLO_NONCE = "X-TigerTeam-Nonce";
	public static final String HEADER_SERVER_PROOF = "X-TigerTeam-Server-Proof";
	public static final String HEADER_AUTH_TS = "X-TigerTeam-Auth-Ts";
	public static final String HEADER_AUTH_NONCE = "X-TigerTeam-Auth-Nonce";
	public static final String HEADER_AUTH_SIG = "X-TigerTeam-Auth-Sig";

	public static final String LOOPBACK_CHANNEL_BINDING = "loopback-http";
	public static final String TLS_CERT_BINDING_PREFIX = "tls-cert-sha256:";
	/** Fixed label that separates session GUIDs from every other use of the token hash. */
	static final String AGENT_GUID_LABEL = "tigerteam/agent-guid/1\n";
	public static final long MAX_CLOCK_SKEW_SECONDS = 300L;

	private static final int MAX_NONCE_CACHE_SIZE = 16_384;
	private static final Object LOCAL_KEY_JVM_LOCK = new Object();
	private static final SecureRandom SECURE_RANDOM = new SecureRandom();
	private static final DateTimeFormatter GENERALIZED_TIME_FMT = DateTimeFormatter.ofPattern("yyyyMMddHHmmss'Z'")
			.withZone(ZoneOffset.UTC);

	// OID 1.2.840.10045.4.3.2 (ecdsa-with-SHA256)
	private static final byte[] OID_ECDSA_WITH_SHA256 = new byte[] {0x2A, (byte) 0x86, 0x48, (byte) 0xCE, 0x3D, 0x04,
			0x03, 0x02};
	// OID 2.5.4.3 (commonName)
	private static final byte[] OID_COMMON_NAME = new byte[] {0x55, 0x04, 0x03};
	// OID 2.5.29.19 (basicConstraints)
	private static final byte[] OID_BASIC_CONSTRAINTS = new byte[] {0x55, 0x1D, 0x13};

	private TigerTeamTlsAndAuth() {
	}

	public record SelfSignedTlsIdentity(PrivateKey privateKey, X509Certificate certificate, String certSha256Hex,
			byte[] pkcs12Bytes, String pkcs12Password) {

		public String channelBinding() {
			return TLS_CERT_BINDING_PREFIX + certSha256Hex;
		}
	}

	/**
	 * Generates an ephemeral EC P-256 ({@code secp256r1}) key pair and self-signed X.509v3
	 * end-entity certificate in memory, packaged as PKCS#12 bytes for Vert.x TLS 1.3.
	 */
	public static SelfSignedTlsIdentity generateSelfSignedIdentity(String nodeId) {
		try {
			KeyPairGenerator kpg = KeyPairGenerator.getInstance("EC");
			kpg.initialize(new ECGenParameterSpec("secp256r1"), SECURE_RANDOM);
			KeyPair kp = kpg.generateKeyPair();

			Instant now = Instant.now();
			Instant notBefore = now.minus(1, ChronoUnit.HOURS);
			Instant notAfter = now.plus(3650, ChronoUnit.DAYS);

			byte[] serialBytes = new byte[16];
			SECURE_RANDOM.nextBytes(serialBytes);
			serialBytes[0] &= 0x7F;
			if (serialBytes[0] == 0) {
				serialBytes[0] = 0x01;
			}
			BigInteger serial = new BigInteger(1, serialBytes);

			String cn = "tigerteam-mcp-" + (nodeId != null && !nodeId.isBlank() ? nodeId.trim() : "node");
			byte[] algId = derSequence(derOid(OID_ECDSA_WITH_SHA256));
			byte[] name = encodeX500CommonName(cn);
			byte[] validity = derSequence(derGeneralizedTime(notBefore), derGeneralizedTime(notAfter));
			byte[] subjectPublicKeyInfo = kp.getPublic().getEncoded();

			// BasicConstraints critical=true, cA=false (empty SEQUENCE)
			byte[] basicConstraintsExt = derSequence(derOid(OID_BASIC_CONSTRAINTS), derBooleanTrue(),
					derOctetString(derSequence()));
			byte[] extensions = derExplicitConstructed(3, derSequence(basicConstraintsExt));
			byte[] versionV3 = derExplicitConstructed(0, derInteger(BigInteger.TWO));

			byte[] tbsCert = derSequence(versionV3, derInteger(serial), algId, name, validity, name,
					subjectPublicKeyInfo, extensions);

			Signature signer = Signature.getInstance("SHA256withECDSA");
			signer.initSign(kp.getPrivate(), SECURE_RANDOM);
			signer.update(tbsCert);
			byte[] signatureBytes = signer.sign();

			byte[] certDer = derSequence(tbsCert, algId, derBitString(signatureBytes));

			CertificateFactory cf = CertificateFactory.getInstance("X.509");
			X509Certificate cert = (X509Certificate) cf.generateCertificate(new ByteArrayInputStream(certDer));
			cert.verify(kp.getPublic());

			String certSha256 = sha256Hex(cert.getEncoded());
			String pfxPassword = randomHex(16);
			KeyStore ks = KeyStore.getInstance("PKCS12");
			ks.load(null, null);
			ks.setKeyEntry("tigerteam-lan", kp.getPrivate(), pfxPassword.toCharArray(), new Certificate[] {cert});
			ByteArrayOutputStream pfxOut = new ByteArrayOutputStream();
			ks.store(pfxOut, pfxPassword.toCharArray());

			return new SelfSignedTlsIdentity(kp.getPrivate(), cert, certSha256, pfxOut.toByteArray(), pfxPassword);
		} catch (Exception e) {
			throw new IllegalStateException("Failed to generate ephemeral EC P-256 TLS certificate", e);
		}
	}

	/**
	 * Registry of peer TLS certificate SHA-256 bindings verified via {@code GET /api/cluster/hello}
	 * and enforced directly inside {@link X509ExtendedTrustManager} during the TLS 1.3 handshake
	 * before any signed HTTP request bytes leave the client.
	 */
	public static final class TlsPinRegistry {
		private final Map<String, String> pinsByEndpoint = new ConcurrentHashMap<>();

		public void pinUri(String baseUrl, String channelBinding) {
			URI uri = URI.create(baseUrl);
			int port = uri.getPort() > 0 ? uri.getPort() : 443;
			pin(uri.getHost(), port, channelBinding);
		}

		public void pin(String host, int port, String channelBinding) {
			if (host == null || host.isBlank() || port <= 0 || channelBinding == null || channelBinding.isBlank()) {
				throw new IllegalArgumentException("Invalid TLS pin arguments");
			}
			pinsByEndpoint.put(endpointKey(host, port), channelBinding);
		}

		public String expectedBinding(String host, int port) {
			if (host == null || port <= 0) {
				return null;
			}
			return pinsByEndpoint.get(endpointKey(host, port));
		}

		public void unpinUri(String baseUrl, String expectedBinding) {
			URI uri = URI.create(baseUrl);
			int port = uri.getPort() > 0 ? uri.getPort() : 443;
			String key = endpointKey(uri.getHost(), port);
			if (expectedBinding != null) {
				pinsByEndpoint.remove(key, expectedBinding);
			} else {
				pinsByEndpoint.remove(key);
			}
		}

		public void clear() {
			pinsByEndpoint.clear();
		}

		private static String endpointKey(String host, int port) {
			String h = host.trim().toLowerCase(Locale.ROOT);
			if (h.startsWith("[") && h.endsWith("]")) {
				h = h.substring(1, h.length() - 1);
			}
			return h + ":" + port;
		}
	}

	/**
	 * Creates an {@link SSLContext} used exclusively for unauthenticated
	 * {@code GET /api/cluster/hello} challenge probes (which transmit zero secrets) to obtain and
	 * verify the peer's leaf certificate proof before pinning it in {@link TlsPinRegistry}.
	 */
	public static SSLContext createClusterClientSslContext() {
		try {
			TrustManager tm = new X509ExtendedTrustManager() {
				@Override
				public void checkClientTrusted(X509Certificate[] chain, String authType) {
				}

				@Override
				public void checkServerTrusted(X509Certificate[] chain, String authType) throws CertificateException {
					if (chain == null || chain.length == 0 || chain[0] == null) {
						throw new CertificateException("Empty server certificate chain");
					}
				}

				@Override
				public X509Certificate[] getAcceptedIssuers() {
					return new X509Certificate[0];
				}

				@Override
				public void checkClientTrusted(X509Certificate[] chain, String authType, Socket socket) {
				}

				@Override
				public void checkServerTrusted(X509Certificate[] chain, String authType, Socket socket)
						throws CertificateException {
					checkServerTrusted(chain, authType);
				}

				@Override
				public void checkClientTrusted(X509Certificate[] chain, String authType, SSLEngine engine) {
				}

				@Override
				public void checkServerTrusted(X509Certificate[] chain, String authType, SSLEngine engine)
						throws CertificateException {
					checkServerTrusted(chain, authType);
				}
			};
			SSLContext ctx = SSLContext.getInstance("TLSv1.3");
			ctx.init(null, new TrustManager[] {tm}, SECURE_RANDOM);
			return ctx;
		} catch (GeneralSecurityException e) {
			throw new IllegalStateException("Failed to initialize TLSv1.3 hello probe SSLContext", e);
		}
	}

	/**
	 * Creates a strict certificate-pinning {@link SSLContext} for authenticated cluster requests:
	 * rejects the TLS 1.3 handshake inside {@code checkServerTrusted} before any HTTP headers or
	 * payload bytes are transmitted unless the server's leaf certificate matches the verified pin
	 * in {@code pinRegistry}.
	 */
	public static SSLContext createPinnedClusterClientSslContext(TlsPinRegistry pinRegistry) {
		try {
			TrustManager tm = new X509ExtendedTrustManager() {
				@Override
				public void checkClientTrusted(X509Certificate[] chain, String authType) throws CertificateException {
					throw new CertificateException("Client trust check not supported");
				}

				@Override
				public void checkServerTrusted(X509Certificate[] chain, String authType) throws CertificateException {
					throw new CertificateException("Endpoint-less TLS trust check rejected; peer host:port required");
				}

				@Override
				public X509Certificate[] getAcceptedIssuers() {
					return new X509Certificate[0];
				}

				@Override
				public void checkClientTrusted(X509Certificate[] chain, String authType, Socket socket)
						throws CertificateException {
					throw new CertificateException("Client trust check not supported");
				}

				@Override
				public void checkServerTrusted(X509Certificate[] chain, String authType, Socket socket)
						throws CertificateException {
					if (socket == null || !(socket.getRemoteSocketAddress() instanceof InetSocketAddress isa)) {
						throw new CertificateException("Missing remote socket address for TLS pin check");
					}
					verifyPinnedChain(chain, isa.getHostString(), isa.getPort());
				}

				@Override
				public void checkClientTrusted(X509Certificate[] chain, String authType, SSLEngine engine)
						throws CertificateException {
					throw new CertificateException("Client trust check not supported");
				}

				@Override
				public void checkServerTrusted(X509Certificate[] chain, String authType, SSLEngine engine)
						throws CertificateException {
					if (engine == null || engine.getPeerHost() == null || engine.getPeerPort() <= 0) {
						throw new CertificateException("Missing SSLEngine peer host/port for TLS pin check");
					}
					verifyPinnedChain(chain, engine.getPeerHost(), engine.getPeerPort());
				}

				private void verifyPinnedChain(X509Certificate[] chain, String peerHost, int peerPort)
						throws CertificateException {
					if (chain == null || chain.length == 0 || chain[0] == null) {
						throw new CertificateException("Empty server certificate chain");
					}
					String expected = pinRegistry.expectedBinding(peerHost, peerPort);
					if (expected == null) {
						throw new CertificateException("Unverified TLS peer " + peerHost + ":" + peerPort
								+ " (no hello proof pin registered)");
					}
					String actual = TLS_CERT_BINDING_PREFIX + sha256Hex(chain[0].getEncoded());
					if (!constantTimeEquals(expected, actual)) {
						throw new CertificateException("TLS certificate pin mismatch on " + peerHost + ":" + peerPort);
					}
				}
			};
			SSLContext ctx = SSLContext.getInstance("TLSv1.3");
			ctx.init(null, new TrustManager[] {tm}, SECURE_RANDOM);
			return ctx;
		} catch (GeneralSecurityException e) {
			throw new IllegalStateException("Failed to initialize pinned TLSv1.3 client SSLContext", e);
		}
	}

	/**
	 * Loads or atomically generates a 256-bit per-install local loopback secret stored in
	 * {@code <dataDir>/local-cluster.key} so same-machine cluster routes on {@code 127.0.0.1} are
	 * always authenticated even in zero-config mode without {@code TIGERTEAM_AUTH_TOKEN}.
	 */
	public static String loadOrCreateLocalClusterKey(Path dataDir) {
		synchronized (LOCAL_KEY_JVM_LOCK) {
			try {
				Files.createDirectories(dataDir);
				Path keyFile = dataDir.resolve("local-cluster.key");
				Path lockFile = dataDir.resolve("local-cluster.key.lock");
				try (FileChannel lockChannel = FileChannel.open(lockFile, StandardOpenOption.CREATE,
						StandardOpenOption.WRITE)) {
					FileLock lock = acquireCrossProcessLockWithRetry(lockChannel);
					try {
						if (Files.isRegularFile(keyFile)) {
							String existing = Files.readString(keyFile, StandardCharsets.UTF_8).trim();
							if (existing.length() >= 32) {
								return existing;
							}
						}
						String generated = randomHex(32);
						Path tmp = dataDir.resolve(".tmp-local-cluster-" + randomHex(6) + ".key");
						Files.writeString(tmp, generated + "\n", StandardCharsets.UTF_8, StandardOpenOption.CREATE_NEW,
								StandardOpenOption.WRITE);
						restrictToOwnerOnly(tmp);
						try {
							Files.move(tmp, keyFile, StandardCopyOption.REPLACE_EXISTING,
									StandardCopyOption.ATOMIC_MOVE);
						} catch (AtomicMoveNotSupportedException e) {
							Files.move(tmp, keyFile, StandardCopyOption.REPLACE_EXISTING);
						}
						restrictToOwnerOnly(keyFile);
						return generated;
					} finally {
						if (lock != null && lock.isValid()) {
							lock.release();
						}
					}
				}
			} catch (IOException e) {
				throw new IllegalStateException("Failed to initialize local cluster key in " + dataDir, e);
			}
		}
	}

	static FileLock acquireCrossProcessLockWithRetry(FileChannel channel) throws IOException {
		for (int i = 0; i < 60; i++) {
			try {
				FileLock lock = channel.tryLock();
				if (lock != null) {
					return lock;
				}
			} catch (OverlappingFileLockException ignored) {
			}
			try {
				Thread.sleep(25);
			} catch (InterruptedException ie) {
				Thread.currentThread().interrupt();
				throw new IOException("Interrupted waiting for local-cluster.key lock", ie);
			}
		}
		throw new IOException("Timed out acquiring local-cluster.key lock");
	}

	/**
	 * Lets only the file's owner read and write it: mode 0600 on POSIX, one ACL entry for the owner
	 * on Windows (NTFS). Best effort, as some file systems support neither.
	 *
	 * @return whether the file is owner-only now
	 */
	static boolean restrictToOwnerOnly(Path file) {
		try {
			Set<String> views = file.getFileSystem().supportedFileAttributeViews();
			if (views.contains("posix")) {
				Files.setPosixFilePermissions(file,
						Set.of(PosixFilePermission.OWNER_READ, PosixFilePermission.OWNER_WRITE));
				return true;
			}
			if (views.contains("acl")) {
				AclFileAttributeView acl = Files.getFileAttributeView(file, AclFileAttributeView.class);
				if (acl == null)
					return false;
				// Replacing the list also drops the entries the file inherited from its folder.
				acl.setAcl(List.of(AclEntry.newBuilder().setType(AclEntryType.ALLOW).setPrincipal(acl.getOwner())
						.setPermissions(EnumSet.allOf(AclEntryPermission.class)).build()));
				return true;
			}
		} catch (UnsupportedOperationException | IOException | SecurityException e) {
			// Reported by the caller, which knows what the file holds.
		}
		return false;
	}

	public static SSLContext createServerSslContext(SelfSignedTlsIdentity identity) {
		try {
			KeyStore ks = KeyStore.getInstance("PKCS12");
			ks.load(new ByteArrayInputStream(identity.pkcs12Bytes()), identity.pkcs12Password().toCharArray());
			KeyManagerFactory kmf = KeyManagerFactory.getInstance(KeyManagerFactory.getDefaultAlgorithm());
			kmf.init(ks, identity.pkcs12Password().toCharArray());
			SSLContext ctx = SSLContext.getInstance("TLSv1.3");
			ctx.init(kmf.getKeyManagers(), null, SECURE_RANDOM);
			return ctx;
		} catch (Exception e) {
			throw new IllegalStateException("Failed to initialize TLSv1.3 server SSLContext", e);
		}
	}

	public static String extractPeerChannelBinding(SSLSession sslSession) throws GeneralSecurityException {
		if (sslSession == null) {
			throw new GeneralSecurityException("Missing TLS SSLSession on HTTPS response");
		}
		final Certificate[] certs;
		try {
			certs = sslSession.getPeerCertificates();
		} catch (javax.net.ssl.SSLPeerUnverifiedException e) {
			throw new GeneralSecurityException("TLS peer unverified", e);
		}
		if (certs == null || certs.length == 0 || certs[0] == null) {
			throw new GeneralSecurityException("Missing peer TLS certificate");
		}
		return TLS_CERT_BINDING_PREFIX + sha256Hex(certs[0].getEncoded());
	}

	public static String computeHelloServerProof(String token, String channelBinding, String clientNonce) {
		String canonical = "HELLO\n" + channelBinding + "\n" + clientNonce;
		return hmacSha256Hex(token, canonical);
	}

	public static String computeRequestSignature(
		String token, String channelBinding, String method, String pathAndQuery, String timestampSec, String nonce,
		String bodySha256Hex) {
		String canonical = "REQ\n" + channelBinding + "\n" + method.toUpperCase(Locale.ROOT) + "\n" + pathAndQuery
				+ "\n" + timestampSec + "\n" + nonce + "\n" + bodySha256Hex;
		return hmacSha256Hex(token, canonical);
	}

	public static boolean constantTimeEquals(String expected, String actual) {
		if (expected == null || actual == null) {
			return false;
		}
		byte[] a = expected.getBytes(StandardCharsets.UTF_8);
		byte[] b = actual.getBytes(StandardCharsets.UTF_8);
		return MessageDigest.isEqual(a, b);
	}

	public static String hmacSha256Hex(String secret, String message) {
		try {
			Mac mac = Mac.getInstance("HmacSHA256");
			mac.init(new SecretKeySpec(secret.getBytes(StandardCharsets.UTF_8), "HmacSHA256"));
			byte[] raw = mac.doFinal(message.getBytes(StandardCharsets.UTF_8));
			return HexFormat.of().formatHex(raw);
		} catch (GeneralSecurityException e) {
			throw new IllegalStateException("HmacSHA256 unavailable", e);
		}
	}

	public static String sha256Hex(byte[] bytes) {
		try {
			MessageDigest md = MessageDigest.getInstance("SHA-256");
			return HexFormat.of().formatHex(md.digest(bytes != null ? bytes : new byte[0]));
		} catch (GeneralSecurityException e) {
			throw new IllegalStateException("SHA-256 unavailable", e);
		}
	}

	public static String randomHex(int numBytes) {
		byte[] buf = new byte[numBytes];
		SECURE_RANDOM.nextBytes(buf);
		return HexFormat.of().formatHex(buf);
	}

	/**
	 * The public session GUID of a channel member: an RFC 9562 version 8 UUID taken from SHA-256
	 * over a fixed label and the member's {@code session_token_hash}. One reconnect token gives one
	 * GUID, so it stays the same across reconnects and changes when the session is replaced. Empty
	 * when there is no session. It is for display only and is never accepted as proof of anything.
	 */
	public static String agentGuidForTokenHash(String sessionTokenHash) {
		if (sessionTokenHash == null || sessionTokenHash.isBlank()) {
			return "";
		}
		byte[] digest;
		try {
			digest = MessageDigest.getInstance("SHA-256")
					.digest((AGENT_GUID_LABEL + sessionTokenHash.trim().toLowerCase(Locale.ROOT))
							.getBytes(StandardCharsets.UTF_8));
		} catch (GeneralSecurityException e) {
			throw new IllegalStateException("SHA-256 unavailable", e);
		}
		digest[6] = (byte) ((digest[6] & 0x0f) | 0x80);
		digest[8] = (byte) ((digest[8] & 0x3f) | 0x80);
		String hex = HexFormat.of().formatHex(digest, 0, 16);
		return hex.substring(0, 8) + "-" + hex.substring(8, 12) + "-" + hex.substring(12, 16) + "-"
				+ hex.substring(16, 20) + "-" + hex.substring(20);
	}

	/** The session GUID for a reconnect token the caller holds; empty for a blank token. */
	public static String agentGuidForToken(String reconnectToken) {
		if (reconnectToken == null || reconnectToken.isBlank()) {
			return "";
		}
		return agentGuidForTokenHash(sha256Hex(reconnectToken.trim().getBytes(StandardCharsets.UTF_8)));
	}

	public static boolean isLoopbackHost(String host) {
		if (host == null || host.isBlank()) {
			return false;
		}
		String trimmed = host.trim();
		if (trimmed.startsWith("[") && trimmed.endsWith("]")) {
			trimmed = trimmed.substring(1, trimmed.length() - 1);
		}
		if ("127.0.0.1".equals(trimmed) || "::1".equals(trimmed) || "0:0:0:0:0:0:0:1".equals(trimmed)
				|| "localhost".equalsIgnoreCase(trimmed)) {
			return true;
		}
		// Numeric IPv4 127.x.y.z check without triggering DNS lookups on arbitrary hostnames
		if (trimmed.startsWith("127.")) {
			try {
				return InetAddress.getByName(trimmed).isLoopbackAddress();
			} catch (Exception e) {
				return false;
			}
		}
		return false;
	}

	/**
	 * Bounded replay-prevention window for signed cluster requests.
	 */
	public static final class ReplayGuard {
		private final Map<String, Long> seenNonces = new ConcurrentHashMap<>();

		public boolean verifyTimestampAndRecordNonce(
			long requestEpochSec, String nonce, long nowEpochSec, Runnable validSignatureMarker) {
			if (nonce == null || nonce.length() < 16 || nonce.length() > 128) {
				return false;
			}
			if (Math.abs(nowEpochSec - requestEpochSec) > MAX_CLOCK_SKEW_SECONDS) {
				return false;
			}
			validSignatureMarker.run();
			long expiry = nowEpochSec + MAX_CLOCK_SKEW_SECONDS + 30L;
			Long prev = seenNonces.putIfAbsent(nonce, expiry);
			if (prev != null && prev >= nowEpochSec) {
				return false;
			}
			if (prev != null) {
				seenNonces.put(nonce, expiry);
			}
			if (seenNonces.size() > MAX_NONCE_CACHE_SIZE) {
				evictExpired(nowEpochSec);
			}
			return true;
		}

		private void evictExpired(long nowEpochSec) {
			Iterator<Map.Entry<String, Long>> it = seenNonces.entrySet().iterator();
			while (it.hasNext()) {
				if (it.next().getValue() < nowEpochSec) {
					it.remove();
				}
			}
		}
	}

	// ── Minimal ASN.1 DER encoders for X.509v3 certificate generation ──────

	private static byte[] encodeX500CommonName(String cn) {
		byte[] cnAttr = derSequence(derOid(OID_COMMON_NAME), derUtf8String(cn));
		return derSequence(derSet(cnAttr));
	}

	private static byte[] derSequence(byte[] ... elements) {
		return derTag(0x30, concat(elements));
	}

	private static byte[] derSet(byte[] ... elements) {
		return derTag(0x31, concat(elements));
	}

	private static byte[] derExplicitConstructed(int tagNumber, byte[] inner) {
		return derTag(0xA0 | (tagNumber & 0x1F), inner);
	}

	private static byte[] derInteger(BigInteger value) {
		return derTag(0x02, value.toByteArray());
	}

	private static byte[] derBooleanTrue() {
		return derTag(0x01, new byte[] {(byte) 0xFF});
	}

	private static byte[] derBitString(byte[] bits) {
		byte[] payload = new byte[bits.length + 1];
		payload[0] = 0x00;
		System.arraycopy(bits, 0, payload, 1, bits.length);
		return derTag(0x03, payload);
	}

	private static byte[] derOctetString(byte[] octets) {
		return derTag(0x04, octets);
	}

	private static byte[] derOid(byte[] encodedOidBody) {
		return derTag(0x06, encodedOidBody);
	}

	private static byte[] derUtf8String(String s) {
		return derTag(0x0C, s.getBytes(StandardCharsets.UTF_8));
	}

	private static byte[] derGeneralizedTime(Instant instant) {
		String formatted = GENERALIZED_TIME_FMT.format(instant);
		return derTag(0x18, formatted.getBytes(StandardCharsets.US_ASCII));
	}

	private static byte[] derTag(int tag, byte[] content) {
		ByteArrayOutputStream out = new ByteArrayOutputStream(content.length + 6);
		out.write(tag);
		int len = content.length;
		if (len < 128) {
			out.write(len);
		} else if (len <= 0xFF) {
			out.write(0x81);
			out.write(len);
		} else if (len <= 0xFFFF) {
			out.write(0x82);
			out.write((len >>> 8) & 0xFF);
			out.write(len & 0xFF);
		} else {
			out.write(0x83);
			out.write((len >>> 16) & 0xFF);
			out.write((len >>> 8) & 0xFF);
			out.write(len & 0xFF);
		}
		out.writeBytes(content);
		return out.toByteArray();
	}

	private static byte[] concat(byte[] ... parts) {
		int total = 0;
		for (byte[] p : parts) {
			total += p.length;
		}
		byte[] out = new byte[total];
		int pos = 0;
		for (byte[] p : parts) {
			System.arraycopy(p, 0, out, pos, p.length);
			pos += p.length;
		}
		return out;
	}
}
