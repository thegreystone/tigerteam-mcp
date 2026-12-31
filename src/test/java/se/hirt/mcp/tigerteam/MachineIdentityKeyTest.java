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
import org.junit.jupiter.api.io.TempDir;

import java.nio.charset.StandardCharsets;
import java.nio.file.FileSystems;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.attribute.PosixFilePermission;
import java.security.MessageDigest;
import java.util.ArrayList;
import java.util.HexFormat;
import java.util.List;
import java.util.Set;
import java.util.concurrent.Callable;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/** TT-12b §1.2 and §1.3: the machine key and the signed hello. */
class MachineIdentityKeyTest {

	@TempDir
	Path dir;

	@Test
	void theHelloInputMatchesTheSharedVector() throws Exception {
		byte[] input = MachineIdentityKey.helloInput("66d0b9fd-c404-414a-8d2a-127601722f41",
				"00112233445566778899aabbccddeeff", "aa".repeat(32));
		assertEquals("f45995a5c175d72205c153973f36a7723de2dc664346ba50a8c2b87d24bd851f",
				HexFormat.of().formatHex(MessageDigest.getInstance("SHA-256").digest(input)));
	}

	@Test
	void createsOnceAndLoadsTheSameKey() throws Exception {
		MachineIdentityKey first = MachineIdentityKey.loadOrCreate(dir, true);
		MachineIdentityKey again = MachineIdentityKey.loadOrCreate(dir, false);
		assertEquals(first.publicKeyBase64Url(), again.publicKeyBase64Url());
		assertEquals(122, first.publicKeyBase64Url().length(), "91 bytes of P-256 SPKI");
		assertTrue(first.sha256Hex().matches("[0-9a-f]{64}"));
		var json = new tools.jackson.databind.ObjectMapper()
				.readTree(Files.readString(dir.resolve(MachineIdentityKey.FILE_NAME)));
		assertEquals(1, json.get("v").asInt());
		assertEquals("ES256", json.get("alg").asString());
		assertEquals(first.sha256Hex(), json.get("sha256").asString());
		if (FileSystems.getDefault().supportedFileAttributeViews().contains("posix"))
			assertEquals(Set.of(PosixFilePermission.OWNER_READ, PosixFilePermission.OWNER_WRITE),
					Files.getPosixFilePermissions(dir.resolve(MachineIdentityKey.FILE_NAME)));
		try (var files = Files.list(dir)) {
			assertTrue(files.noneMatch(p -> p.getFileName().toString().startsWith(".tmp-")), "no temporary file");
		}
	}

	@Test
	void aFailedWriteLeavesNoTemporaryFile() throws Exception {
		// A non-empty folder where the key belongs makes the final move fail.
		Path keyFile = dir.resolve(MachineIdentityKey.FILE_NAME);
		Files.createDirectories(keyFile.resolve("blocker"));
		assertThrows(java.io.IOException.class,
				() -> MachineIdentityKey.write(dir, keyFile, MachineIdentityKey.generate()));
		try (var files = Files.list(dir)) {
			assertTrue(files.noneMatch(p -> p.getFileName().toString().startsWith(".tmp-")), "no temporary file");
		}
	}

	@Test
	void onWindowsOnlyTheOwnerIsListed() throws Exception {
		var views = FileSystems.getDefault().supportedFileAttributeViews();
		org.junit.jupiter.api.Assumptions.assumeTrue(views.contains("acl") && !views.contains("posix"),
				"needs an ACL file system without POSIX modes, such as NTFS");
		MachineIdentityKey.loadOrCreate(dir, true);
		var acl = Files.getFileAttributeView(dir.resolve(MachineIdentityKey.FILE_NAME),
				java.nio.file.attribute.AclFileAttributeView.class);
		var entries = acl.getAcl();
		assertEquals(1, entries.size(), entries.toString());
		assertEquals(acl.getOwner(), entries.getFirst().principal());
		assertEquals(java.nio.file.attribute.AclEntryType.ALLOW, entries.getFirst().type());
	}

	@Test
	void concurrentStartsAgreeOnOneKey() throws Exception {
		var pool = Executors.newFixedThreadPool(8);
		try {
			List<Future<String>> keys = new ArrayList<>();
			for (int i = 0; i < 16; i++)
				keys.add(pool.submit(
						(Callable<String>) () -> MachineIdentityKey.loadOrCreate(dir, true).publicKeyBase64Url()));
			String first = keys.get(0).get();
			for (var k : keys)
				assertEquals(first, k.get());
		} finally {
			pool.shutdownNow();
		}
	}

	@Test
	void aDamagedFileIsNeverReplaced() throws Exception {
		MachineIdentityKey.loadOrCreate(dir, true);
		Path file = dir.resolve(MachineIdentityKey.FILE_NAME);
		String good = Files.readString(file);
		for (String bad : List.of("", "{", "{\"v\":2}", good.replaceFirst("\"sha256\":\"[0-9a-f]", "\"sha256\":\"x"),
				swappedPrivateKey(good))) {
			Files.writeString(file, bad, StandardCharsets.UTF_8);
			var e = assertThrows(IllegalStateException.class, () -> MachineIdentityKey.loadOrCreate(dir, true));
			assertTrue(e.getMessage().contains("damaged"), e.getMessage());
			assertEquals(bad, Files.readString(file), "the file is left as it is");
		}
	}

	@Test
	void aMissingFileIsNotRecreatedWhenTheClusterKnowsTheMachine() {
		var e = assertThrows(IllegalStateException.class, () -> MachineIdentityKey.loadOrCreate(dir, false));
		assertTrue(e.getMessage().contains("missing"), e.getMessage());
		assertFalse(Files.exists(dir.resolve(MachineIdentityKey.FILE_NAME)));
	}

	@Test
	void theProofBindsClusterNonceAndCertificate() throws Exception {
		MachineIdentityKey key = MachineIdentityKey.loadOrCreate(dir, true);
		String cluster = "66d0b9fd-c404-414a-8d2a-127601722f41", nonce = "00112233445566778899aabbccddeeff",
				cert = "aa".repeat(32);
		String proof = key.helloProof(cluster, nonce, cert);
		var pub = MachineIdentityKey.publicKeyFromBase64Url(key.publicKeyBase64Url());
		assertTrue(MachineIdentityKey.verifyHello(pub, cluster, nonce, cert, proof));
		assertFalse(MachineIdentityKey.verifyHello(pub, "other", nonce, cert, proof));
		assertFalse(MachineIdentityKey.verifyHello(pub, cluster, nonce + "x", cert, proof));
		assertFalse(MachineIdentityKey.verifyHello(pub, cluster, nonce, "bb".repeat(32), proof));
		assertFalse(MachineIdentityKey.verifyHello(pub, cluster, nonce, cert, "not base64!"));
		var other = MachineIdentityKey.generate();
		assertFalse(MachineIdentityKey.verifyHello(other.publicKey(), cluster, nonce, cert, proof));
	}

	@Test
	void nonceSyntax() {
		assertTrue(MachineIdentityKey.NONCE.matcher("abcdefghijklmnop").matches());
		assertTrue(MachineIdentityKey.NONCE.matcher("A-b_c.d" + "0".repeat(121)).matches());
		assertFalse(MachineIdentityKey.NONCE.matcher("short").matches());
		assertFalse(MachineIdentityKey.NONCE.matcher("x".repeat(129)).matches());
		assertFalse(MachineIdentityKey.NONCE.matcher("abcdefghijklmnop\n").matches());
		assertFalse(MachineIdentityKey.NONCE.matcher("abcdefgh ijklmnop").matches());
	}

	@Test
	void theRateLimitAllowsABurstAndThenOnePerSecond() {
		var limit = new OperatorRateLimit(60, 20);
		long t = 1_000_000_000L;
		for (int i = 0; i < 20; i++)
			assertTrue(limit.tryAcquire("192.168.1.6", t));
		assertFalse(limit.tryAcquire("192.168.1.6", t));
		assertTrue(limit.tryAcquire("192.168.1.7", t), "each address has its own bucket");
		assertFalse(limit.tryAcquire("192.168.1.6", t + 900_000_000L));
		assertTrue(limit.tryAcquire("192.168.1.6", t + 1_000_000_000L));
	}

	@Test
	void operatorAddressesPreferRealLanThenTailscaleAndStayShort() {
		var a = List.of(ip("fd7a:115c:a1e0::9"), ip("100.101.102.103"), ip("192.168.1.1"), ip("172.21.224.1"),
				ip("::1"), ip("fe80::1%1"));
		assertEquals(List.of("192.168.1.1:18089", "100.101.102.103:18089"),
				OperatorAddresses.select(a, 18089, x -> x.getHostAddress().startsWith("172.21.")));
		assertEquals(List.of("100.101.102.103:18089", "[fd7a:115c:a1e0:0:0:0:0:9]:18089"), OperatorAddresses
				.select(List.of(ip("fd7a:115c:a1e0::9"), ip("100.101.102.103"), ip("172.21.224.1")), 18089, x -> true));
		assertEquals("a:1,b:2", OperatorAddresses.format(List.of("a:1", " b:2 ", "c:3")));
		assertEquals(List.of("a:1", "b:2"), OperatorAddresses.parse("a:1, b:2"));
		assertEquals(List.of(), OperatorAddresses.parse(""));
		assertEquals("", OperatorAddresses.format(List.of("x,y:1")));
	}

	private static java.net.InetAddress ip(String literal) {
		return NetworkAddressFilter.parseLiteral(literal);
	}

	private static String swappedPrivateKey(String good) throws Exception {
		var other = new tools.jackson.databind.ObjectMapper().readTree(good);
		var gen = java.security.KeyPairGenerator.getInstance("EC");
		gen.initialize(new java.security.spec.ECGenParameterSpec("secp256r1"));
		var foreign = gen.generateKeyPair();
		((tools.jackson.databind.node.ObjectNode) other).put("pkcs8",
				java.util.Base64.getEncoder().encodeToString(foreign.getPrivate().getEncoded()));
		return other.toString();
	}
}
