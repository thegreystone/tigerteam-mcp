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
import se.hirt.mcp.tigerteam.OperatorPairingCodec.Claim;
import se.hirt.mcp.tigerteam.OperatorPairingCodec.Invitation;
import se.hirt.mcp.tigerteam.OperatorPairingCodec.Machine;

import java.nio.charset.StandardCharsets;
import java.security.GeneralSecurityException;
import java.security.KeyPair;
import java.security.KeyPairGenerator;
import java.security.Signature;
import java.security.spec.ECGenParameterSpec;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Base64;
import java.util.HexFormat;
import java.util.List;
import java.util.regex.Pattern;
import java.util.stream.IntStream;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/** TT-12e §4.2, §4.4 and §4.5. */
class OperatorPairingCodecTest {
	// ── The values of §4.5. The iOS app tests the same ones. ──
	private static final String CLUSTER = "66d0b9fd-c404-414a-8d2a-127601722f41";
	private static final String PAIR_ID = "oKGio6SlpqeoqaqrrK2urw";
	private static final byte[] SECRET = sequence(0, 32);
	private static final long END = 1798677727L;
	private static final String ROOT_KEY = "05".repeat(32);
	private static final byte[] SIGN_KEY = hex("0460fed4ba255a9d31c961eb74c6356d68c049b8923b61fa6ce669622e60f29fb6"
			+ "7903fe1008b8bc99a41ae9e95628bc64f2f1b20c2d7e9f5177a3c294d4462299");
	private static final byte[] APPROVE_KEY = hex("047cf27b188d034f7e8a52380304b51ac3c08969e277f21b35a60b48fc47669978"
			+ "07775510db8ed040293d9ac69f7430dbba7dade63ce982299e04b79d227873d1");
	private static final String DEVICE = "Test iPhone";
	private static final byte[] PHONE_NONCE = hex("03".repeat(32));
	private static final byte[] SERVER_NONCE = hex("04".repeat(32));
	private static final String QR_TEXT = "tigerteam://pair?v=2&d=AmbQuf3EBEFKjSoSdgFyL0GgoaKjpKWmp6ipqqusra6vAAECAwQF"
			+ "BgcICQoLDA0ODxAREhMUFRYXGBkaGxwdHh9rNaTfBQUFBQUFBQUFBQUFBQUFBQUFBQUFBQUFBQUFBQUFBQUBBgYGBgYGBgYGBgYG"
			+ "BgYGBgYGBgYGBgYGBgYGBgYGBgYBBMCoAQpGqQ";

	/** The four sizes in §4.2. */
	private static final Invitation ONE = invitation(1, "192.168.1.%d:18089");
	private static final Invitation THREE = invitation(3, "192.168.1.%d:18089", "100.64.0.%d:18089");
	private static final Invitation FIVE = invitation(5, "192.168.1.%d:18089", "100.64.0.%d:18089");
	private static final Invitation FIVE_IPV6 = invitation(5, "[fd00:0:0:0:0:0:0:%x]:18089",
			"[fd7a:115c:a1e0:0:0:0:0:%x]:18089");

	private static Invitation invitation(int machines, String ... addresses) {
		var list = new ArrayList<Machine>();
		for (int i = 0; i < machines; i++) {
			int last = 10 + i;
			list.add(new Machine("%02x".formatted(6 + i).repeat(32),
					Arrays.stream(addresses).map(a -> a.formatted(last)).toList()));
		}
		return new Invitation(CLUSTER, PAIR_ID, SECRET, END, ROOT_KEY, list);
	}

	private static byte[] sequence(int first, int length) {
		var bytes = new byte[length];
		for (int i = 0; i < length; i++)
			bytes[i] = (byte) (first + i);
		return bytes;
	}

	private static byte[] hex(String text) {
		return HexFormat.of().parseHex(text);
	}

	private static String hex(byte[] bytes) {
		return HexFormat.of().formatHex(bytes);
	}

	private static void refused(Runnable call, String what) {
		assertThrows(IllegalArgumentException.class, call::run, what);
	}

	@Test
	void hasTheValuesOfTheDesign() {
		assertEquals(PAIR_ID, Base64.getUrlEncoder().withoutPadding().encodeToString(sequence(0xa0, 16)));
		assertEquals(QR_TEXT, ONE.qrText());
		assertEquals("5a7a78cca4a0f420d9bc62bb669c3c2759e39f723d3ae10dcbe0f0815a07ecd4",
				OperatorPairingCodec.keyId(SIGN_KEY));
		assertEquals("dc0ce633dbcc913dafafa4b89ac44d8ce683fdfc3f60c8bdf21213b9f2b534ba",
				OperatorPairingCodec.keyId(APPROVE_KEY));

		byte[] commit = OperatorPairingCodec.commit(PHONE_NONCE);
		assertEquals("d0304803f82e6da609595e27793d3eaa7750ad0bdb996afae91905ddefa71ea4", hex(commit));
		var claim = new Claim(CLUSTER, PAIR_ID, SIGN_KEY, APPROVE_KEY, DEVICE, commit);
		assertEquals("441596ab34af08e5e151278f883996ee16b4ac8f7434d24e67941658b4759e23", hex(claim.mac(SECRET)));
		byte[] transcript = claim.transcript(SERVER_NONCE, PHONE_NONCE);
		assertEquals("5931007af2a5d389afd1f9e18b7d66ef5b037d79df63496ad7436a97e806f81a", hex(transcript));
		assertEquals("372425", OperatorPairingCodec.code(transcript));
		assertEquals("0108f27c6d847a54ef2dff83ca304b06eb2990ee1260d74e47d54a8d8e10f4b9",
				hex(OperatorPairingCodec.pollMac(SECRET, PAIR_ID)));
	}

	// ── QR text ──

	@Test
	void readsWhatItWrites() {
		for (Invitation invitation : List.of(ONE, THREE, FIVE, FIVE_IPV6)) {
			Invitation read = Invitation.parse(invitation.qrText());
			assertEquals(CLUSTER, read.clusterId());
			assertEquals(PAIR_ID, read.pairId());
			assertArrayEquals(SECRET, read.secret());
			assertEquals(END, read.expiresEpochSec());
			assertEquals(ROOT_KEY, read.rootKeySha256());
			assertEquals(invitation.machines(), read.machines());
		}
		var last = new Invitation(CLUSTER, PAIR_ID, SECRET, 0xffff_ffffL, ROOT_KEY, ONE.machines());
		assertEquals(0xffff_ffffL, Invitation.parse(last.qrText()).expiresEpochSec());
	}

	@Test
	void refusesOtherQrTexts() {
		for (String text : new String[] {null, "", "tigerteam://pair", QR_TEXT.replace("v=2", "v=1"),
				QR_TEXT.replace("v=2", "v=3"), QR_TEXT.replace("tigerteam", "TigerTeam"), QR_TEXT + "&x=1",
				QR_TEXT + "=", QR_TEXT + "==", QR_TEXT + " ", " " + QR_TEXT, QR_TEXT.replace("AmbQ", "Amb+"),
				// The last character has bits that do not belong to any byte.
				QR_TEXT.substring(0, QR_TEXT.length() - 1) + "R"})
			refused(() -> Invitation.parse(text), text);

		byte[] good = Base64.getUrlDecoder().decode(QR_TEXT.substring(QR_TEXT.indexOf("d=") + 2));
		assertEquals(142, good.length);
		assertEquals(QR_TEXT, qrText(good));
		for (int length = 0; length < good.length; length++) {
			String shorter = qrText(Arrays.copyOf(good, length));
			refused(() -> Invitation.parse(shorter), length + " bytes");
		}
		refused(() -> Invitation.parse(qrText(Arrays.copyOf(good, 143))), "one byte more");

		refusedWith(good, 0, "01", "format 1");
		refusedWith(good, 65, "00000000", "no end");
		for (String count : List.of("00", "02", "06", "ff"))
			refusedWith(good, 101, count, "number of machines " + count);
		for (String count : List.of("00", "02", "03", "ff"))
			refusedWith(good, 134, count, "number of addresses " + count);
		refusedWith(good, 135, "05", "type of address");
		for (String ip : List.of("08080808", "7f000001", "a9fe0101", "00000000", "ffffffff", "e0000001", "ac200001",
				"64800001"))
			refusedWith(good, 136, ip, "address " + ip);
		refusedWith(good, 140, "0000", "port 0");

		for (String ip : List.of("fe80" + "0".repeat(27) + "1", "0".repeat(31) + "1", "0".repeat(32),
				"20010db8" + "0".repeat(23) + "1", "fec0" + "0".repeat(27) + "1", "ff02" + "0".repeat(27) + "1",
				"0".repeat(20) + "ffffc0a8010a"))
			refused(() -> Invitation.parse(qrText(hex(hex(Arrays.copyOf(good, 135)) + "06" + ip + "46a9"))), ip);
	}

	private static String qrText(byte[] bytes) {
		return "tigerteam://pair?v=2&d=" + Base64.getUrlEncoder().withoutPadding().encodeToString(bytes);
	}

	private static void refusedWith(byte[] good, int position, String hex, String what) {
		byte[] bytes = good.clone(), change = hex(hex);
		System.arraycopy(change, 0, bytes, position, change.length);
		refused(() -> Invitation.parse(qrText(bytes)), what);
	}

	@Test
	void doesNotWriteWhatAPhoneCannotUse() {
		String key = "06".repeat(32);
		for (String address : List.of("10.0.0.1:1", "172.16.0.1:18089", "172.31.255.254:18089", "192.168.0.1:65535",
				"100.64.0.1:18089", "100.127.255.254:18089", "[fc00:0:0:0:0:0:0:1]:18089"))
			assertEquals(List.of(address), new Machine(key, List.of(address)).addresses());
		for (String address : List.of("8.8.8.8:18089", "127.0.0.1:18089", "169.254.1.1:18089", "0.0.0.0:18089",
				"172.15.0.1:18089", "172.32.0.1:18089", "100.63.0.1:18089", "100.128.0.1:18089", "224.0.0.1:18089",
				"[0:0:0:0:0:0:0:1]:18089", "[fe80:0:0:0:0:0:0:1]:18089", "[2001:db8:0:0:0:0:0:1]:18089",
				// Another form of a valid address, so the same address would have two texts
				"[fd00::1]:18089", "fd00:0:0:0:0:0:0:1:18089", "[0:0:0:0:0:ffff:c0a8:10a]:18089", "192.168.1.10:018089",
				"192.168.1.10", "192.168.1.10:", "192.168.1.10:0", "192.168.1.10:65536", "192.168.1.10:-1", "mac:18089",
				":18089", ""))
			refused(() -> new Machine(key, List.of(address)), address);
		refused(() -> new Machine(key, List.of()), "no address");
		refused(() -> new Machine(key, List.of("10.0.0.1:1", "10.0.0.2:1", "10.0.0.3:1")), "three addresses");
		refused(() -> new Machine("AB".repeat(32), List.of("10.0.0.1:1")), "upper case");
		refused(() -> new Machine("06", List.of("10.0.0.1:1")), "short hash");

		List<Machine> one = ONE.machines(), six = new ArrayList<>(FIVE.machines());
		six.add(one.getFirst());
		refused(() -> new Invitation(CLUSTER, PAIR_ID, SECRET, END, ROOT_KEY, List.of()), "no machine");
		refused(() -> new Invitation(CLUSTER, PAIR_ID, SECRET, END, ROOT_KEY, six), "six machines");
		refused(() -> new Invitation(CLUSTER.toUpperCase(), PAIR_ID, SECRET, END, ROOT_KEY, one), "upper case");
		refused(() -> new Invitation("1-1-1-1-1", PAIR_ID, SECRET, END, ROOT_KEY, one), "short UUID");
		refused(() -> new Invitation(CLUSTER, PAIR_ID + "A", SECRET, END, ROOT_KEY, one), "pairing ID");
		refused(() -> new Invitation(CLUSTER, PAIR_ID.replace('w', 'x'), SECRET, END, ROOT_KEY, one), "unused bits");
		refused(() -> new Invitation(CLUSTER, PAIR_ID, new byte[31], END, ROOT_KEY, one), "secret");
		for (long end : new long[] {-1, 0, 0x1_0000_0000L})
			refused(() -> new Invitation(CLUSTER, PAIR_ID, SECRET, end, ROOT_KEY, one), "end " + end);
	}

	// ── Keys ──

	@Test
	void refusesKeysThatAreNotOnTheCurve() {
		assertArrayEquals(OperatorPairingCodec.publicKey(SIGN_KEY).getEncoded(), OperatorPairingCodec.spki(SIGN_KEY));
		assertEquals(91, OperatorPairingCodec.spki(SIGN_KEY).length);

		byte[] otherY = SIGN_KEY.clone(), otherType = SIGN_KEY.clone();
		otherY[64] ^= 1;
		otherType[0] = 6;
		refused(() -> OperatorPairingCodec.publicKey(otherY), "not on the curve");
		refused(() -> OperatorPairingCodec.publicKey(otherType), "type");
		refused(() -> OperatorPairingCodec.publicKey(hex("04" + "00".repeat(64))), "zero");
		refused(() -> OperatorPairingCodec.publicKey(hex("02" + hex(SIGN_KEY).substring(2, 66))), "short form");
		refused(() -> OperatorPairingCodec.publicKey(new byte[1]), "infinity");
		refused(() -> OperatorPairingCodec.publicKey(Arrays.copyOf(SIGN_KEY, 66)), "too long");
		refused(() -> OperatorPairingCodec.publicKey(null), "null");

		// The point with x = 0. With x = p it would be the same point with another key ID.
		String y = "66485c780e2f83d72433bd5d84a06bb6541c2af31dae871728bf856a174f93f4";
		OperatorPairingCodec.publicKey(hex("04" + "00".repeat(32) + y));
		String p = "ffffffff00000001000000000000000000000000ffffffffffffffffffffffff";
		refused(() -> OperatorPairingCodec.publicKey(hex("04" + p + y)), "x = p");
	}

	// ── Messages ──

	private static Claim claim(byte[] signKey, byte[] approveKey, String deviceName) {
		return new Claim(CLUSTER, PAIR_ID, signKey, approveKey, deviceName, OperatorPairingCodec.commit(PHONE_NONCE));
	}

	@Test
	void refusesAnInvalidClaim() {
		refused(() -> claim(SIGN_KEY, SIGN_KEY.clone(), DEVICE), "equal keys");
		refused(() -> claim(new byte[65], APPROVE_KEY, DEVICE), "first key");
		refused(() -> claim(SIGN_KEY, new byte[65], DEVICE), "second key");
		for (String name : new String[] {null, "", " ", "x".repeat(81)})
			refused(() -> claim(SIGN_KEY, APPROVE_KEY, name), "name " + name);
		assertEquals(80, claim(SIGN_KEY, APPROVE_KEY, "x".repeat(80)).deviceName().length());
		refused(() -> new Claim(CLUSTER, PAIR_ID, SIGN_KEY, APPROVE_KEY, DEVICE, new byte[31]), "commitment");
	}

	@Test
	void everyFieldChangesTheMacAndTheTranscript() {
		byte[] commit = OperatorPairingCodec.commit(PHONE_NONCE);
		var claim = claim(SIGN_KEY, APPROVE_KEY, DEVICE);
		byte[] mac = claim.mac(SECRET), transcript = claim.transcript(SERVER_NONCE, PHONE_NONCE);
		assertTrue(claim.hasMac(SECRET, mac));
		for (Claim other : List.of(new Claim(CLUSTER.replace('6', '7'), PAIR_ID, SIGN_KEY, APPROVE_KEY, DEVICE, commit),
				new Claim(CLUSTER, PAIR_ID.replace('o', 'p'), SIGN_KEY, APPROVE_KEY, DEVICE, commit),
				claim(APPROVE_KEY, SIGN_KEY, DEVICE), claim(SIGN_KEY, APPROVE_KEY, "Test iPhone 2"))) {
			assertFalse(other.hasMac(SECRET, mac));
			assertFalse(Arrays.equals(transcript, other.transcript(SERVER_NONCE, PHONE_NONCE)));
		}
		assertFalse(new Claim(CLUSTER, PAIR_ID, SIGN_KEY, APPROVE_KEY, DEVICE, SERVER_NONCE).hasMac(SECRET, mac));
		assertFalse(Arrays.equals(transcript, claim.transcript(PHONE_NONCE, PHONE_NONCE)));

		assertFalse(claim.hasMac(sequence(1, 32), mac), "another secret");
		assertFalse(claim.hasMac(SECRET, Arrays.copyOf(mac, 31)));
		assertFalse(claim.hasMac(SECRET, new byte[0]));
		assertFalse(claim.hasMac(SECRET, null));
		refused(() -> claim.mac(new byte[0]), "no secret");
	}

	@Test
	void thePhoneCannotChangeItsNonce() {
		var claim = claim(SIGN_KEY, APPROVE_KEY, DEVICE);
		refused(() -> claim.transcript(SERVER_NONCE, SERVER_NONCE), "another nonce");
		refused(() -> claim.transcript(SERVER_NONCE, null), "no nonce");
		refused(() -> claim.transcript(new byte[31], PHONE_NONCE), "short server nonce");
	}

	@Test
	void thePhoneMustHoldBothKeys() throws Exception {
		KeyPair sign = keyPair(), approve = keyPair();
		var claim = claim(point(sign), point(approve), DEVICE);
		byte[] transcript = claim.transcript(SERVER_NONCE, PHONE_NONCE);
		byte[] input = OperatorPairingCodec.possessionInput(transcript);
		byte[] first = sign(sign, input), second = sign(approve, input);
		assertTrue(claim.isSigned(transcript, first, second));
		assertFalse(claim.isSigned(transcript, second, first));
		assertFalse(claim.isSigned(transcript, first, first));
		assertFalse(claim.isSigned(SERVER_NONCE, first, second), "another transcript");
		assertFalse(claim.isSigned(transcript, sign(sign, transcript), second), "without the label");
		for (byte[] bad : new byte[][] {null, {}, new byte[64], hex("3006020100020100"), Arrays.copyOf(first, 20)}) {
			assertFalse(claim.isSigned(transcript, bad, second));
			assertFalse(claim.isSigned(transcript, first, bad));
		}
	}

	private static KeyPair keyPair() throws GeneralSecurityException {
		var generator = KeyPairGenerator.getInstance("EC");
		generator.initialize(new ECGenParameterSpec("secp256r1"));
		return generator.generateKeyPair();
	}

	private static byte[] point(KeyPair pair) {
		return Arrays.copyOfRange(pair.getPublic().getEncoded(), 26, 91);
	}

	private static byte[] sign(KeyPair pair, byte[] input) throws GeneralSecurityException {
		var signature = Signature.getInstance("SHA256withECDSA");
		signature.initSign(pair.getPrivate());
		signature.update(input);
		return signature.sign();
	}

	@Test
	void theCodeAlwaysHasSixDigits() {
		assertEquals("000000", OperatorPairingCodec.code(new byte[32]));
		assertEquals("000042", OperatorPairingCodec.code(hex("000000000000002a" + "ff".repeat(24))));
		// 18446744073709551615, not -1
		assertEquals("551615", OperatorPairingCodec.code(hex("ff".repeat(32))));
		refused(() -> OperatorPairingCodec.code(new byte[8]), "short transcript");
	}

	@Test
	void theResultIsBoundToThePairing() {
		byte[] poll = OperatorPairingCodec.pollMac(SECRET, PAIR_ID), answer = "{}".getBytes(StandardCharsets.UTF_8);
		String other = PAIR_ID.replace('o', 'p');
		assertTrue(OperatorPairingCodec.isPollMac(SECRET, PAIR_ID, poll));
		assertFalse(OperatorPairingCodec.isPollMac(SECRET, other, poll));
		assertFalse(OperatorPairingCodec.isPollMac(sequence(1, 32), PAIR_ID, poll));
		assertFalse(OperatorPairingCodec.isPollMac(SECRET, PAIR_ID, null));
		// Calculated with Python
		assertEquals("622df5950f483987834423f586d5acfd01105b6012f6703146d9e0ac75015840",
				hex(OperatorPairingCodec.resultMac(SECRET, PAIR_ID, answer)));
	}

	// ── QR code ──

	/**
	 * SHA-256 over the matrices for the masks 0 to 7, made with segno 1.6.6: a line of 0 and 1 for
	 * each row. The text has the full length of versions 1 to 20.
	 */
	private static final List<String> FULL = List.of("26aa84a4afc7d3675859c8f997c12d34d8446b5c2dd59d31574e9c079f05055f",
			"2b5e3e2ee952512501f15840cc551ff7e172110c63b2c4b1bfd0eae94694e66f",
			"ae42c5020d4f4bc5b9c760beaf86ae6bde1198176b0cd9e305aa7fef238e05e2",
			"36ec293be3de1be081f5e5d4c97c34365068edd84e0de5af77de2380ed4c4392",
			"50ce36b3440d68b0f5be488a363c58f537dd395d1562c06ed1f6a2a6079acd02",
			"f7c3b58826a641fe6f064622577d5ca94db1b1a1cf432d494cbd53c2b3af93d6",
			"888520bd4f35142f9391e1e75509e98c8be4728882ed3e1de981c38184dff68a",
			"3bac1ab576a29c0a4656886c63ff2f39a2f1b1e4c377e48ff3474c43d83046fe",
			"452feed7b6332fc3def7b91116f1c51d4f5602750995cb7e9628ef9fe6111591",
			"c04512c5865d0e896bee37d308260a80b719f996cd768301c950a7fbef39a1b9",
			"867d88215e77f86d5d4ff2d4cc1bdcde5864454ba2ae54f88c0c6d8c109639c9",
			"cb9d7f29592f2da06569ec2644d9b16ca00419506a14d782041ea3a6a4409dea",
			"7a8d5851ae7f8d7d4f7cfc16e7505fb951503f925e506741aab5358128d8acff",
			"7fdfaf57e1799d9525f096fc2e1b619602245a67d63329d31644f723b8969950",
			"2e767dd5c935d7ef16b473bc992876919564b0e23ea1dbea2279810120941cc6",
			"01e6b178046281629bc8582a0fd6e238a48a425e84b1f3e790f427d246fdef60",
			"52de059bcb6127d285b5e544f927de5880a98c79e5efba3685cc34310dce5285",
			"b75e9bd2fb0e4800fcac580949a9fcc98aacd9602139009be4acbecfc7ecad97",
			"d722febc02d0e9a564b744e09408d3f8fee3f15eb446cdab21d667857ab5be67",
			"6054e1a8df7fed719e7900c26348d52918268527e9a60d89e9ed8823804d74fe");

	/**
	 * The same for the four sizes in §4.2, made with ZXing 3.5.3. Here segno writes one zero byte
	 * too many between the text and the filling bytes.
	 */
	private static final List<String> PAIRING = List.of(
			"a402194ebf3a1cbf60f146dfec36c4e86cdcaf834bb57b1d90985ae3b3cff7aa",
			"9af20c0a208c6188659f32ae556ddd5ac365007f450f4a04537f0472b78d3eb8",
			"c528b1834519a786ce21c270776fdd4f46c82e54010973afed2f835b7e7bc297",
			"d4847f4305987a20eac901268352faa9ec0b0c0e3faf45e30d2cb0681c39663f");

	@Test
	void hasTheSameMatrixAsAnIndependentEncoder() {
		for (int version = 1; version <= 20; version++) {
			String text = text(QrCode.capacity(version));
			assertEquals(version, QrCode.encode(text).version());
			assertEquals(FULL.get(version - 1), hashOfAllMasks(text), "version " + version);
			if (version < 20)
				assertEquals(version + 1, QrCode.encode(text + "x").version());
		}
		refused(() -> QrCode.encode(text(QrCode.capacity(20) + 1)), "too long");
		refused(() -> QrCode.encode("a", 8), "mask");
		assertEquals(1, QrCode.encode("").version());
	}

	@Test
	void pairingCodesHaveTheSizesOfTheDesign() {
		var invitations = List.of(ONE, THREE, FIVE, FIVE_IPV6);
		int[] lengths = {213, 347, 473, 633}, versions = {10, 14, 17, 20}, sizes = {57, 73, 85, 97};
		for (int i = 0; i < 4; i++) {
			String text = invitations.get(i).qrText();
			QrCode code = QrCode.encode(text);
			assertEquals(lengths[i], text.length());
			assertEquals(versions[i], code.version());
			assertEquals(sizes[i], code.size());
			assertEquals(PAIRING.get(i), hashOfAllMasks(text));
			assertTrue(IntStream.range(0, 8).anyMatch(mask -> rows(QrCode.encode(text, mask)).equals(rows(code))));
			checkFixedPatterns(code);
		}
	}

	private static void checkFixedPatterns(QrCode code) {
		int last = code.size() - 1;
		var large = List.of("#######.", "#.....#.", "#.###.#.", "#.###.#.", "#.###.#.", "#.....#.", "#######.",
				"........");
		var small = List.of("#####", "#...#", "#.#.#", "#...#", "#####");
		for (int y = 0; y < 8; y++) {
			for (int x = 0; x < 8; x++) {
				boolean dark = large.get(y).charAt(x) == '#';
				assertEquals(dark, code.dark(x, y));
				assertEquals(dark, code.dark(last - x, y));
				assertEquals(dark, code.dark(x, last - y));
			}
		}
		for (int y = 0; y < 5; y++) {
			for (int x = 0; x < 5; x++)
				assertEquals(small.get(y).charAt(x) == '#', code.dark(last - 8 + x, last - 8 + y));
		}
		for (int i = 8; i < last - 7; i++) {
			assertEquals(i % 2 == 0, code.dark(i, 6));
			assertEquals(i % 2 == 0, code.dark(6, i));
		}
		assertTrue(code.dark(8, last - 7));
		// Bits 14 and 13 say the level: 00 for M, changed by the fixed pattern 10.
		assertTrue(code.dark(0, 8));
		assertFalse(code.dark(1, 8));
	}

	@Test
	void theSvgShowsTheMatrixWithAWhiteMargin() {
		QrCode code = QrCode.encode(ONE.qrText());
		String svg = code.svg();
		assertTrue(svg.matches(
				"<svg xmlns=\"http://www.w3.org/2000/svg\" viewBox=\"0 0 65 65\" shape-rendering=\"crispEdges\">"
						+ "<rect width=\"65\" height=\"65\" fill=\"#fff\"/><path fill=\"#000\" d=\"[Mhvz0-9 -]+\"/></svg>"),
				svg);
		var drawn = new boolean[65][65];
		var run = Pattern.compile("M(\\d+) (\\d+)h(\\d+)v1h-\\3z").matcher(svg);
		while (run.find()) {
			int x = Integer.parseInt(run.group(1)), y = Integer.parseInt(run.group(2));
			Arrays.fill(drawn[y], x, x + Integer.parseInt(run.group(3)), true);
		}
		for (int y = 0; y < 65; y++) {
			for (int x = 0; x < 65; x++) {
				boolean inside = x >= 4 && y >= 4 && x < 61 && y < 61;
				assertEquals(inside && code.dark(x - 4, y - 4), drawn[y][x], x + ", " + y);
			}
		}
	}

	private static String text(int length) {
		var text = new StringBuilder();
		for (int i = 0; i < length; i++)
			text.append((char) (33 + (i * 7 + i / 94) % 94));
		return text.toString();
	}

	private static String hashOfAllMasks(String text) {
		var all = new StringBuilder();
		for (int mask = 0; mask < 8; mask++)
			all.append(rows(QrCode.encode(text, mask)));
		return TigerTeamTlsAndAuth.sha256Hex(all.toString().getBytes(StandardCharsets.UTF_8));
	}

	private static String rows(QrCode code) {
		var rows = new StringBuilder();
		for (int y = 0; y < code.size(); y++) {
			for (int x = 0; x < code.size(); x++)
				rows.append(code.dark(x, y) ? '1' : '0');
			rows.append('\n');
		}
		return rows.toString();
	}
}
