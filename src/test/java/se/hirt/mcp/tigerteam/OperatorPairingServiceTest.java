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
import org.junit.jupiter.api.function.Executable;
import se.hirt.mcp.tigerteam.OperatorPairingCodec.Claim;
import se.hirt.mcp.tigerteam.OperatorPairingCodec.Invitation;
import se.hirt.mcp.tigerteam.OperatorPairingCodec.Machine;
import se.hirt.mcp.tigerteam.OperatorPairingService.Answer;
import se.hirt.mcp.tigerteam.OperatorPairingService.Claimed;
import se.hirt.mcp.tigerteam.OperatorPairingService.Device;
import se.hirt.mcp.tigerteam.OperatorPairingService.EndedException;
import se.hirt.mcp.tigerteam.OperatorPairingService.Reason;
import se.hirt.mcp.tigerteam.OperatorPairingService.Started;
import se.hirt.mcp.tigerteam.OperatorPairingService.State;
import se.hirt.mcp.tigerteam.OperatorPairingService.Status;
import se.hirt.mcp.tigerteam.TigerTeamModel.ClusterVoter;

import java.nio.charset.StandardCharsets;
import java.security.GeneralSecurityException;
import java.security.KeyPair;
import java.security.KeyPairGenerator;
import java.security.SecureRandom;
import java.security.Signature;
import java.security.spec.ECGenParameterSpec;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Base64;
import java.util.HexFormat;
import java.util.List;
import java.util.concurrent.Callable;
import java.util.concurrent.CyclicBarrier;
import java.util.concurrent.Executors;
import java.util.concurrent.atomic.AtomicLong;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/** TT-12e §4.3. */
class OperatorPairingServiceTest {
	private static final String CLUSTER = "66d0b9fd-c404-414a-8d2a-127601722f41";
	private static final String ROOT_KEY = "05".repeat(32);
	private static final List<ClusterVoter> VOTERS = List.of(voter("one", "192.168.1.10:18089"));
	private static final long START = 1798677600L;

	private final AtomicLong now = new AtomicLong(START * 1000), epoch = new AtomicLong(7);
	private final OperatorPairingService service = new OperatorPairingService(() -> Instant.ofEpochMilli(now.get()),
			new SecureRandom(), epoch::get);

	/** The key can be any text here, because only its hash is used. */
	private static ClusterVoter voter(String key, String ... addresses) {
		return new ClusterVoter("storage", "node", "http://192.168.1.10:1", "", null, null, null,
				key == null ? null
						: Base64.getUrlEncoder().withoutPadding().encodeToString(key.getBytes(StandardCharsets.UTF_8)),
				addresses == null ? null : List.of(addresses));
	}

	private Started start(String requestId) {
		return service.start(requestId, "hash of " + requestId, CLUSTER, ROOT_KEY, VOTERS);
	}

	private void later(long seconds) {
		now.addAndGet(seconds * 1000);
	}

	private void assertState(State state, Started started) {
		assertEquals(state, service.status(started.pairId()).state());
	}

	private static void badRequest(Executable call) {
		assertThrows(IllegalArgumentException.class, call);
	}

	private static void forbidden(Executable call) {
		assertThrows(SecurityException.class, call);
	}

	private static void conflict(Executable call) {
		assertThrows(IllegalStateException.class, call);
	}

	private static void ended(Executable call) {
		assertThrows(EndedException.class, call);
	}

	/** Does what the iOS app does, and knows only the QR text. */
	private final class Phone {
		private final Invitation invitation;
		private final KeyPair sign = keyPair(), approve = keyPair();
		private final byte[] nonce = new SecureRandom().generateSeed(32);
		private final Claim claim;
		private Claimed claimed;

		private Phone(Started started) {
			invitation = Invitation.parse(started.qrText());
			claim = new Claim(invitation.clusterId(), invitation.pairId(), point(sign), point(approve), "Test iPhone",
					OperatorPairingCodec.commit(nonce));
		}

		private Phone claim() {
			claimed = claim(claim.mac(invitation.secret()));
			return this;
		}

		private Claimed claim(byte[] mac) {
			return service.claim(claim.pairId(), claim.signKey(), claim.approveKey(), claim.deviceName(),
					claim.commit(), mac);
		}

		private byte[] transcript() {
			return claim.transcript(claimed.serverNonce(), nonce);
		}

		private Phone reveal() {
			byte[] input = OperatorPairingCodec.possessionInput(transcript());
			service.reveal(claim.pairId(), nonce, sign(sign, input), sign(approve, input));
			return this;
		}

		private Answer poll() {
			byte[] mac = OperatorPairingCodec.pollMac(invitation.secret(), claim.pairId());
			Answer answer = service.poll(claim.pairId(), mac, state -> state.name().getBytes(StandardCharsets.UTF_8));
			assertArrayEquals(OperatorPairingCodec.resultMac(invitation.secret(), claim.pairId(), answer.body()),
					answer.mac());
			return answer;
		}

		private String state() {
			return new String(poll().body(), StandardCharsets.UTF_8);
		}
	}

	private static KeyPair keyPair() {
		try {
			var generator = KeyPairGenerator.getInstance("EC");
			generator.initialize(new ECGenParameterSpec("secp256r1"));
			return generator.generateKeyPair();
		} catch (GeneralSecurityException e) {
			throw new IllegalStateException(e);
		}
	}

	private static byte[] point(KeyPair pair) {
		return Arrays.copyOfRange(pair.getPublic().getEncoded(), 26, 91);
	}

	private static byte[] sign(KeyPair pair, byte[] input) {
		try {
			var signature = Signature.getInstance("SHA256withECDSA");
			signature.initSign(pair.getPrivate());
			signature.update(input);
			return signature.sign();
		} catch (GeneralSecurityException e) {
			throw new IllegalStateException(e);
		}
	}

	private Device deviceToConfirm(Started started) {
		return service.status(started.pairId()).device();
	}

	private void confirm(Started started) {
		try (var confirmation = service.confirm(started.pairId(), deviceToConfirm(started))) {
			confirmation.paired();
		}
	}

	// ── The whole way ──

	@Test
	void pairsAPhone() {
		Started started = start("request");
		assertEquals(new Status(started.pairId(), State.WAITING, null, 120, false, null, null, null),
				service.status(started.pairId()));

		var phone = new Phone(started).claim();
		assertEquals(new Status(started.pairId(), State.CLAIMED, null, 180, false, "Test iPhone", null, null),
				service.status(started.pairId()));
		assertEquals("CLAIMED", phone.state());

		phone.reveal();
		Status comparing = service.status(started.pairId());
		assertEquals(State.COMPARING, comparing.state());
		assertEquals(OperatorPairingCodec.code(phone.transcript()), comparing.code());
		Device device = comparing.device();
		assertEquals(HexFormat.of().formatHex(phone.transcript()), device.transcript());
		assertEquals(phone.claimed.deviceId(), device.deviceId());
		assertEquals("Test iPhone", device.deviceName());
		assertEquals(List.of("SIGN", "APPROVE"), device.keys().stream().map(k -> k.level()).toList());
		assertEquals(OperatorPairingCodec.keyId(point(phone.sign)), device.keys().getFirst().keyId());
		assertEquals(Base64.getUrlEncoder().withoutPadding().encodeToString(phone.approve.getPublic().getEncoded()),
				device.keys().getLast().publicKeySpki());
		assertEquals("COMPARING", phone.state());

		confirm(started);
		Status paired = service.status(started.pairId());
		assertEquals(State.PAIRED, paired.state());
		assertEquals(device, paired.device());
		assertNull(paired.code());
		assertEquals("PAIRED", phone.state());
		assertEquals("PAIRED", phone.state(), "the first answer was lost");
	}

	// ── Start ──

	@Test
	void theQrCodeHasTheValuesOfTheDesign() {
		var bytes = new byte[48];
		for (int i = 0; i < 48; i++)
			bytes[i] = (byte) (i < 16 ? 0xa0 + i : i - 16);
		var fixed = new SecureRandom() {
			private int next;

			@Override
			public void nextBytes(byte[] out) {
				System.arraycopy(bytes, next, out, 0, out.length);
				next += out.length;
			}
		};
		// 999 ms are cut off, so the code never says a later end than the Hub uses.
		var pairings = new OperatorPairingService(() -> Instant.ofEpochMilli(1798677607999L), fixed, () -> 1);
		Started started = pairings.start("request", "hash", CLUSTER, ROOT_KEY, VOTERS);
		String key = TigerTeamTlsAndAuth.sha256Hex("one".getBytes(StandardCharsets.UTF_8));
		var expected = new Invitation(CLUSTER, "oKGio6SlpqeoqaqrrK2urw", Arrays.copyOfRange(bytes, 16, 48), 1798677727L,
				ROOT_KEY, List.of(new Machine(key, List.of("192.168.1.10:18089"))));
		assertEquals(expected.qrText(), started.qrText());
		assertEquals(QrCode.encode(expected.qrText()).svg(), started.svg());
		assertEquals(1798677727L, started.expiresEpochSec());
	}

	@Test
	void repeatsTheAnswerOnlyWhileThePairingIsOpen() {
		Started started = start("request");
		assertSame(started, start("request"));
		assertSame(started, service.repeatStart("request", "hash of request"));
		conflict(() -> service.repeatStart("request", "other claims"));
		conflict(() -> service.start("request", "other claims", CLUSTER, ROOT_KEY, VOTERS));
		ended(() -> service.repeatStart("older request", "hash"));
		var phone = new Phone(started).claim().reveal();
		assertSame(started, start("request"));
		confirm(started);
		ended(() -> start("request"));
		assertEquals("PAIRED", phone.state());

		Started expired = start("second");
		later(120);
		ended(() -> start("second"));
		conflict(() -> service.repeatStart("second", "other claims"));
		assertState(State.EXPIRED, expired);

		Started cancelled = start("third");
		service.cancel(cancelled.pairId());
		ended(() -> start("third"));
	}

	@Test
	void aStartNeedsARequest() {
		for (String missing : new String[] {null, "", " "}) {
			badRequest(() -> service.start(missing, "hash", CLUSTER, ROOT_KEY, VOTERS));
			badRequest(() -> service.start("request", missing, CLUSTER, ROOT_KEY, VOTERS));
			badRequest(() -> service.repeatStart(missing, "hash"));
			badRequest(() -> service.repeatStart("request", missing));
		}
		conflict(() -> service.start("request", "hash", CLUSTER, ROOT_KEY, null));
		assertEquals(1, OperatorPairingService.machines(Arrays.asList(null, VOTERS.getFirst())).size());
	}

	@Test
	void aNewPairingCancelsTheOldOne() {
		Started first = start("first");
		var phone = new Phone(first).claim();
		Started second = start("second");
		assertNotEquals(first.pairId(), second.pairId());
		assertNotEquals(first.qrText(), second.qrText());
		ended(() -> service.status(first.pairId()));
		ended(phone::reveal);
		ended(phone::poll);
		ended(() -> service.repeatStart("first", "hash of first"));
		assertSame(second, start("second"));

		var cancelled = new Phone(second).claim();
		service.cancel(second.pairId());
		assertEquals("CANCELLED", cancelled.state());
		start("third");
		ended(cancelled::poll);
	}

	@Test
	void aFailedStartKeepsTheOldPairing() {
		Started started = start("first");
		conflict(() -> service.start("second", "hash", CLUSTER, ROOT_KEY, List.of()));
		conflict(() -> service.start("second", "hash", CLUSTER, ROOT_KEY,
				List.of(voter(null, "192.168.1.10:18089"), voter("one"), voter("one", "8.8.8.8:18089"))));
		assertState(State.WAITING, started);
	}

	@Test
	void joinsVotersWithTheSameMachineKey() {
		String one = TigerTeamTlsAndAuth.sha256Hex("one".getBytes(StandardCharsets.UTF_8));
		String two = TigerTeamTlsAndAuth.sha256Hex("two".getBytes(StandardCharsets.UTF_8));
		assertEquals(
				List.of(new Machine(one, List.of("192.168.1.10:18089", "100.64.0.10:18089")),
						new Machine(two, List.of("192.168.1.11:18089"))),
				OperatorPairingService.machines(List.of(voter("one", "192.168.1.10:18089"),
						voter("two", "169.254.1.1:18089", "192.168.1.11:18089"), voter("one", "192.168.1.10:18089"),
						voter("one", "100.64.0.10:18089", "10.0.0.10:18089"), voter("three", "not an address"),
						voter(null, "192.168.1.12:18089"), voter("", "192.168.1.12:18089"),
						voter("four", (String[]) null),
						new ClusterVoter("s", "n", "", "", null, null, null, "!", List.of("192.168.1.12:18089")))));
		var many = new ArrayList<ClusterVoter>();
		for (int i = 0; i < 7; i++)
			many.add(voter("machine " + i, "192.168.1." + (10 + i) + ":18089"));
		assertEquals(
				List.of("192.168.1.10:18089", "192.168.1.11:18089", "192.168.1.12:18089", "192.168.1.13:18089",
						"192.168.1.14:18089"),
				OperatorPairingService.machines(many).stream().map(m -> m.addresses().getFirst()).toList());
	}

	// ── Claim ──

	@Test
	void theThirdWrongMacCancels() {
		Started started = start("request");
		var phone = new Phone(started);
		for (int i = 0; i < 2; i++)
			forbidden(() -> phone.claim(new byte[32]));
		assertState(State.WAITING, started);
		forbidden(() -> phone.claim(new byte[32]));
		Status status = service.status(started.pairId());
		assertEquals(State.CANCELLED, status.state());
		assertEquals(Reason.WRONG_SECRET, status.reason());
		ended(phone::claim);
	}

	@Test
	void anInvalidClaimIsNotAWrongMac() {
		Started started = start("request");
		var phone = new Phone(started);
		Claim c = phone.claim;
		byte[] mac = c.mac(phone.invitation.secret());
		for (int i = 0; i < 5; i++) {
			badRequest(() -> service.claim(c.pairId(), new byte[65], c.approveKey(), "x", c.commit(), mac));
			badRequest(() -> service.claim(c.pairId(), c.signKey(), c.signKey(), "x", c.commit(), mac));
			badRequest(() -> service.claim(c.pairId(), c.signKey(), c.approveKey(), "", c.commit(), mac));
			badRequest(() -> service.claim(c.pairId(), c.signKey(), c.approveKey(), "x", null, mac));
			badRequest(() -> phone.claim(null));
			badRequest(() -> phone.claim(new byte[31]));
		}
		forbidden(() -> phone.claim(new byte[32]));
		forbidden(() -> phone.claim(new byte[32]));
		phone.claim();
		assertState(State.CLAIMED, started);
	}

	@Test
	void warnsAboutASecondDeviceWithTheCode() {
		Started started = start("request");
		var phone = new Phone(started).claim();
		var other = new Phone(started);
		// Whoever knows only the pairing ID must not be able to scare the operator, or to cancel.
		for (int i = 0; i < 5; i++)
			forbidden(() -> other.claim(new byte[32]));
		assertFalse(service.status(started.pairId()).otherDevice());

		conflict(other::claim);
		assertTrue(service.status(started.pairId()).otherDevice());
		phone.reveal();
		conflict(other::claim);
		Status status = service.status(started.pairId());
		assertTrue(status.otherDevice());
		assertEquals(phone.claimed.deviceId(), status.device().deviceId());
	}

	@Test
	void aPhoneCanRepeatItsMessages() {
		Started started = start("request");
		var phone = new Phone(started).claim();
		Claimed first = phone.claimed;
		later(100);
		phone.claim();
		assertEquals(first.deviceId(), phone.claimed.deviceId());
		assertArrayEquals(first.serverNonce(), phone.claimed.serverNonce());
		assertEquals(80, service.status(started.pairId()).remainingSeconds(), "no more time");
		phone.reveal();
		Status status = service.status(started.pairId());
		phone.claim().reveal();
		assertEquals(status, service.status(started.pairId()));
		assertFalse(status.otherDevice());
	}

	@Test
	void onlyOneOfManyDevicesGetsThePairing() throws Exception {
		Started started = start("request");
		var barrier = new CyclicBarrier(8);
		var claims = new ArrayList<Callable<Boolean>>();
		for (int i = 0; i < 8; i++) {
			var phone = new Phone(started);
			claims.add(() -> {
				barrier.await();
				try {
					phone.claim();
					return true;
				} catch (IllegalStateException e) {
					return false;
				}
			});
		}
		int successful = 0;
		try (var threads = Executors.newFixedThreadPool(8)) {
			for (var result : threads.invokeAll(claims))
				successful += result.get() ? 1 : 0;
		}
		assertEquals(1, successful);
		assertTrue(service.status(started.pairId()).otherDevice());
	}

	// ── Reveal ──

	@Test
	void aWrongRevealCancels() {
		for (int wrong = 0; wrong < 4; wrong++) {
			Started started = start("request " + wrong);
			var phone = new Phone(started).claim();
			byte[] input = OperatorPairingCodec.possessionInput(phone.transcript());
			byte[] sign = sign(phone.sign, input), approve = sign(phone.approve, input);
			byte[] nonce = wrong == 0 ? new byte[32] : wrong == 1 ? null : phone.nonce;
			forbidden(() -> service.reveal(started.pairId(), nonce, sign, sign));
			Status status = service.status(started.pairId());
			assertEquals(State.CANCELLED, status.state());
			assertEquals(Reason.WRONG_REVEAL, status.reason());
			assertNull(status.code());
			assertNull(status.device());
			// There is no second attempt.
			ended(() -> service.reveal(started.pairId(), phone.nonce, sign, approve));
			ended(phone::poll);
		}
	}

	@Test
	void aRevealAtTheWrongTimeChangesNothing() {
		Started started = start("request");
		conflict(() -> service.reveal(started.pairId(), new byte[32], new byte[1], new byte[1]));
		assertState(State.WAITING, started);
		var phone = new Phone(started).claim().reveal();
		String code = service.status(started.pairId()).code();
		conflict(() -> service.reveal(started.pairId(), new byte[32], new byte[1], new byte[1]));
		// The nonce alone does not show that it is the same phone.
		conflict(() -> service.reveal(started.pairId(), phone.nonce, new byte[1], new byte[1]));
		assertEquals(code, service.status(started.pairId()).code());
		assertEquals("COMPARING", phone.state());
	}

	// ── Confirm and cancel ──

	@Test
	void confirmsOnlyTheDeviceOnTheScreen() {
		Started started = start("request");
		conflict(() -> service.confirm(started.pairId(), null));
		var phone = new Phone(started).claim();
		conflict(() -> service.confirm(started.pairId(), null));
		phone.reveal();
		Device d = deviceToConfirm(started);
		for (Device other : new Device[] {null, new Device("00".repeat(32), d.deviceId(), d.deviceName(), d.keys()),
				new Device(d.transcript(), "other", d.deviceName(), d.keys()),
				new Device(d.transcript(), d.deviceId(), "Other", d.keys()),
				new Device(d.transcript(), d.deviceId(), d.deviceName(), d.keys().reversed()),
				new Device(d.transcript(), d.deviceId(), d.deviceName(), d.keys().subList(0, 1))})
			conflict(() -> service.confirm(started.pairId(), other));
		assertState(State.COMPARING, started);
		confirm(started);
		assertState(State.PAIRED, started);
		ended(() -> service.confirm(started.pairId(), d));
	}

	@Test
	void aFailedCommitAllowsAnotherAttempt() {
		Started started = start("request");
		var phone = new Phone(started).claim().reveal();
		service.confirm(started.pairId(), deviceToConfirm(started)).close();
		assertEquals("COMPARING", phone.state());
		confirm(started);
		assertEquals("PAIRED", phone.state());
	}

	@Test
	void nothingInterruptsTheCommit() {
		Started started = start("request");
		var phone = new Phone(started).claim().reveal();
		Device device = deviceToConfirm(started);
		try (var confirmation = service.confirm(started.pairId(), device)) {
			conflict(() -> service.confirm(started.pairId(), device));
			conflict(() -> service.cancel(started.pairId()));
			conflict(() -> start("another"));
			later(1000);
			assertEquals("COMPARING", phone.state());
			assertEquals(0, service.status(started.pairId()).remainingSeconds());
			confirmation.paired();
		}
		assertEquals("PAIRED", phone.state());

		Started second = start("second");
		var other = new Phone(second).claim().reveal();
		var failed = service.confirm(second.pairId(), deviceToConfirm(second));
		later(180);
		failed.close();
		assertState(State.EXPIRED, second);
		assertEquals("EXPIRED", other.state());
	}

	@Test
	void theOperatorCanCancelUntilTheDeviceIsPaired() {
		for (int step = 0; step < 3; step++) {
			Started started = start("request " + step);
			var phone = new Phone(started);
			if (step > 0)
				phone.claim();
			if (step > 1)
				phone.reveal();
			service.cancel(started.pairId());
			Status status = service.status(started.pairId());
			assertEquals(State.CANCELLED, status.state());
			assertEquals(Reason.OPERATOR, status.reason());
			assertEquals(0, status.remainingSeconds());
			ended(phone::claim);
			ended(() -> service.confirm(started.pairId(), null));
			if (step == 0) {
				ended(phone::poll);
				continue;
			}
			ended(phone::reveal);
			now.addAndGet(59_999);
			assertEquals("CANCELLED", phone.state());
			// Only the first one counts, so this gives no more time.
			assertDoesNotThrow(() -> service.cancel(started.pairId()));
			now.addAndGet(1);
			ended(phone::poll);
			assertEquals(status, service.status(started.pairId()));
		}
		Started started = start("paired");
		new Phone(started).claim().reveal();
		confirm(started);
		conflict(() -> service.cancel(started.pairId()));
		assertState(State.PAIRED, started);
	}

	// ── Time and Hub ──

	@Test
	void endsInTime() {
		Started waiting = start("waiting");
		later(119);
		assertEquals(1, service.status(waiting.pairId()).remainingSeconds());
		now.addAndGet(999);
		assertEquals(1, service.status(waiting.pairId()).remainingSeconds());
		now.addAndGet(1);
		assertState(State.EXPIRED, waiting);
		ended(() -> new Phone(waiting).claim());
		ended(() -> new Phone(waiting).poll());

		for (boolean reveal : new boolean[] {false, true}) {
			Started started = start("claimed " + reveal);
			later(119);
			var phone = new Phone(started).claim();
			later(179);
			if (reveal)
				phone.reveal();
			assertEquals(1, service.status(started.pairId()).remainingSeconds(), "a reveal gives no more time");
			later(1);
			assertState(State.EXPIRED, started);
			ended(phone::reveal);
			now.addAndGet(59_999);
			assertEquals("EXPIRED", phone.state());
			now.addAndGet(1);
			ended(phone::poll);
		}

		// The minute counts from the end, also if nobody asked in the meantime.
		Started unnoticed = start("unnoticed");
		var late = new Phone(unnoticed).claim();
		later(240);
		ended(late::poll);
		assertState(State.EXPIRED, unnoticed);

		Started started = start("paired");
		var phone = new Phone(started).claim().reveal();
		confirm(started);
		now.addAndGet(59_999);
		assertEquals("PAIRED", phone.state());
		now.addAndGet(1);
		ended(phone::poll);
		assertState(State.PAIRED, started);
	}

	@Test
	void doesNotSurviveAChangeOfTheHub() {
		for (int step = 0; step < 5; step++) {
			String request = "request " + step;
			Started started = start(request);
			var phone = new Phone(started);
			if (step > 0)
				phone.claim();
			if (step > 1)
				phone.reveal();
			if (step == 3)
				confirm(started);
			if (step == 4)
				service.cancel(started.pairId());
			// This node becomes the Hub again later, but may have missed something.
			epoch.incrementAndGet();
			ended(() -> service.status(started.pairId()));
			ended(phone::poll);
			ended(() -> service.repeatStart(request, "hash of " + request));
		}
		Started started = start("commit");
		var phone = new Phone(started).claim().reveal();
		try (var confirmation = service.confirm(started.pairId(), deviceToConfirm(started))) {
			epoch.set(-1);
			ended(phone::poll);
			confirmation.paired();
		}
		ended(phone::poll);
		conflict(() -> start("not the Hub"));
	}

	// ── The secret ──

	@Test
	void onlyThePhoneGetsTheResult() {
		Started started = start("request");
		var phone = new Phone(started);
		String id = started.pairId();
		for (byte[] mac : new byte[][] {null, {}, new byte[32],
				OperatorPairingCodec.resultMac(phone.invitation.secret(), id, new byte[0])})
			forbidden(() -> service.poll(id, mac, state -> {
				throw new AssertionError("must not be called");
			}));
		assertEquals("WAITING", phone.state());
		ended(() -> service.poll("oKGio6SlpqeoqaqrrK2urw", new byte[32], state -> new byte[0]));
		// The answer can read the database, so it must not hold the lock.
		service.poll(id, OperatorPairingCodec.pollMac(phone.invitation.secret(), id), state -> {
			assertFalse(Thread.holdsLock(service));
			return new byte[0];
		});
	}

	@Test
	void noTextContainsTheSecret() {
		Started started = start("request");
		var phone = new Phone(started);
		byte[] secret = phone.invitation.secret();
		var texts = new ArrayList<String>(List.of(started.toString(), phone.invitation.toString(), service.toString(),
				service.status(started.pairId()).toString()));
		for (Executable call : List.<Executable> of(() -> phone.claim(new byte[32]), () -> phone.claim(null),
				() -> service.repeatStart("request", "other"), () -> service.poll(started.pairId(), null, null)))
			texts.add(assertThrows(RuntimeException.class, call).toString());
		texts.add(phone.claim().claimed.toString());
		texts.add(phone.reveal().poll().toString());
		texts.add(service.status(started.pairId()).toString());
		confirm(started);
		texts.add(service.status(started.pairId()).toString());
		// The secret starts at byte 33, a multiple of 3, so its Base64 is a part of the QR text. The last character
		// also has bits of the next field.
		String base64 = Base64.getUrlEncoder().withoutPadding().encodeToString(secret).substring(0, 42);
		assertTrue(started.qrText().contains(base64));
		for (String text : texts) {
			assertFalse(text.contains(HexFormat.of().formatHex(secret)), text);
			assertFalse(text.contains(base64), text);
			assertFalse(text.contains("<svg"), text);
		}
	}
}
