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

import com.fasterxml.jackson.annotation.JsonInclude;
import io.quarkus.runtime.annotations.RegisterForReflection;
import se.hirt.mcp.tigerteam.OperatorPairingCodec.Claim;
import se.hirt.mcp.tigerteam.OperatorPairingCodec.Invitation;
import se.hirt.mcp.tigerteam.OperatorPairingCodec.Machine;
import se.hirt.mcp.tigerteam.TigerTeamModel.ClusterVoter;

import java.security.MessageDigest;
import java.security.SecureRandom;
import java.time.InstantSource;
import java.util.Arrays;
import java.util.Base64;
import java.util.HexFormat;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Set;
import java.util.UUID;
import java.util.function.Function;
import java.util.function.LongSupplier;

/**
 * TT-12e: the Hub's side of pairing a phone (§4.3). There is one pairing at a time, and only in
 * memory. The one-time secret must never get into a log, an event or the database, because agents
 * can read those.
 * <p>
 * Refusals use the exceptions that the routes already know: {@link IllegalArgumentException} is
 * 400, {@link SecurityException} 403 and {@link IllegalStateException} 409. New is
 * {@link EndedException} for 410.
 */
final class OperatorPairingService {
	private static final int CODE_SECONDS = 120;
	private static final long CLAIMED_MS = 180_000, RESULT_MS = 60_000;
	private static final int MAX_WRONG_MACS = 3;
	/** The key type of both keys of a phone. */
	static final String PHONE_KEY_TYPE = "ios_se_p256";

	enum State {
		WAITING, CLAIMED, COMPARING, PAIRED, CANCELLED, EXPIRED;

		boolean open() {
			return this == WAITING || this == CLAIMED || this == COMPARING;
		}
	}

	/** Why a pairing was cancelled. */
	enum Reason {
		OPERATOR, WRONG_SECRET, WRONG_REVEAL
	}

	/** This Hub does not have the pairing, or it is over. The console then offers a new code. */
	static final class EndedException extends RuntimeException {
		EndedException() {
			super("This pairing has ended. Start a new one.");
		}
	}

	/** Contains the secret, so the answer needs {@code Cache-Control: no-store}. */
	@RegisterForReflection
	record Started(String pairId, String qrText, String svg, long expiresEpochSec) {
		@Override
		public String toString() {
			return "Started[pairId=" + pairId + "]";
		}
	}

	record Claimed(String deviceId, byte[] serverNonce) {
	}

	/** Like an entry of {@code keys} in the claims of {@code pairDevice}. */
	@RegisterForReflection
	record Key(String keyId, String keyType, String level, String publicKeySpki, String credentialId, String rpId) {
		private static Key of(byte[] point, String level) {
			return new Key(OperatorPairingCodec.keyId(point), PHONE_KEY_TYPE, level,
					base64Url(OperatorPairingCodec.spki(point)), "", "");
		}
	}

	/** What the operator signs with {@code pairDevice}. */
	@RegisterForReflection
	record Device(String transcript, String deviceId, String deviceName, List<Key> keys) {
	}

	/**
	 * For the console.
	 *
	 * @param otherDevice
	 *            true if a second device had the code too. The operator should cancel.
	 * @param device
	 *            only from {@link State#COMPARING} on
	 */
	@RegisterForReflection
	@JsonInclude(JsonInclude.Include.NON_NULL)
	record Status(String pairId, State state, Reason reason, long remainingSeconds, boolean otherDevice,
			String deviceName, String code, Device device) {
	}

	/** The body must be sent exactly like this, because the phone checks the MAC. */
	record Answer(byte[] body, byte[] mac) {
	}

	private static final class Pairing {
		private final String requestId, claimsSha256, clusterId;
		private final long hubEpoch;
		private State state = State.WAITING;
		private Reason reason;
		private long endMs;
		/** This and the secret are null as soon as nobody needs them any more. */
		private Started started;
		private byte[] secret;
		private final String pairId;
		private int wrongMacs;
		private boolean otherDevice, confirming;
		private Claim claim;
		private String deviceId;
		private byte[] serverNonce, phoneNonce, transcript;

		private Pairing(String requestId, String claimsSha256, String clusterId, long hubEpoch, Started started,
				byte[] secret) {
			this.requestId = requestId;
			this.claimsSha256 = claimsSha256;
			this.clusterId = clusterId;
			this.hubEpoch = hubEpoch;
			this.started = started;
			this.secret = secret;
			pairId = started.pairId();
			endMs = started.expiresEpochSec() * 1000;
		}

		/**
		 * After a claim the phone can still ask for the result for a while. Without an answer it
		 * would have to search for its keys on all machines.
		 */
		private void end(State end, Reason why, long atMs) {
			state = end;
			reason = why;
			started = null;
			endMs = atMs + RESULT_MS;
			if (claim == null)
				forgetSecret();
		}

		/** Ends it without an answer for the phone. */
		private void drop(Reason why) {
			end(State.CANCELLED, why, 0);
			forgetSecret();
		}

		private void forgetSecret() {
			if (secret != null)
				Arrays.fill(secret, (byte) 0);
			secret = null;
		}

		private Device device() {
			return new Device(HexFormat.of().formatHex(transcript), deviceId, claim.deviceName(),
					List.of(Key.of(claim.signKey(), "SIGN"), Key.of(claim.approveKey(), "APPROVE")));
		}
	}

	private final InstantSource clock;
	private final SecureRandom random;
	private final LongSupplier hubEpoch;
	private Pairing pairing;

	/**
	 * @param hubEpoch
	 *            the epoch in which this node is the Hub, or a negative number if it is not. A
	 *            pairing does not survive a change. It is called under the lock, so it must not
	 *            wait.
	 */
	OperatorPairingService(InstantSource clock, SecureRandom random, LongSupplier hubEpoch) {
		this.clock = clock;
		this.random = random;
		this.hubEpoch = hubEpoch;
	}

	// ── Console ──

	/**
	 * Cancels the old pairing and starts a new one. The same request gets the same answer again.
	 * This knows only the last request, so look for a receipt first, see {@link #repeatStart}.
	 *
	 * @param rootKeySha256
	 *            the key ID of the operator's root key
	 * @param voters
	 *            best first, because a QR code has room for only 5 machines
	 */
	synchronized Started start(
		String requestId, String claimsSha256, String clusterId, String rootKeySha256, List<ClusterVoter> voters) {
		requireRequest(requestId, claimsSha256);
		refresh();
		if (pairing != null && pairing.requestId.equals(requestId))
			return repeatStart(requestId, claimsSha256);
		if (pairing != null && pairing.confirming)
			throw new IllegalStateException("A device is being paired right now. Try again.");
		long epoch = hubEpoch.getAsLong();
		if (epoch < 0)
			throw new IllegalStateException("Only the Hub can start a pairing.");
		List<Machine> machines = machines(voters);
		if (machines.isEmpty())
			throw new IllegalStateException("No machine has an address that a phone can reach.");
		String pairId = base64Url(random(16));
		byte[] secret = random(32);
		long end = clock.millis() / 1000 + CODE_SECONDS;
		String text = new Invitation(clusterId, pairId, secret, end, rootKeySha256, machines).qrText();
		var started = new Started(pairId, text, QrCode.encode(text).svg(), end);
		if (pairing != null)
			pairing.drop(Reason.OPERATOR);
		pairing = new Pairing(requestId, claimsSha256, clusterId, epoch, started, secret);
		return started;
	}

	/**
	 * For a request that has a receipt in {@code processed_requests}. The receipt has no answer,
	 * because that contains the secret.
	 */
	synchronized Started repeatStart(String requestId, String claimsSha256) {
		requireRequest(requestId, claimsSha256);
		refresh();
		if (pairing == null || !pairing.requestId.equals(requestId))
			throw new EndedException();
		if (!pairing.claimsSha256.equals(claimsSha256))
			throw new IllegalStateException("This requestId was already used for another request.");
		if (pairing.started == null)
			throw new EndedException();
		return pairing.started;
	}

	/**
	 * The machines for the QR code. Several voters can have the same machine key, and an address
	 * that a phone cannot use is left out.
	 */
	static List<Machine> machines(List<ClusterVoter> voters) {
		var addresses = new LinkedHashMap<String, Set<String>>();
		for (ClusterVoter voter : voters == null ? List.<ClusterVoter> of() : voters) {
			if (voter == null)
				continue;
			String spki = voter.machinePublicKey();
			if (spki == null || spki.isEmpty() || voter.operatorAddresses() == null)
				continue;
			for (String address : voter.operatorAddresses()) {
				try {
					String key = TigerTeamTlsAndAuth.sha256Hex(Base64.getUrlDecoder().decode(spki));
					new Machine(key, List.of(address));
					addresses.computeIfAbsent(key, k -> new LinkedHashSet<>()).add(address);
				} catch (IllegalArgumentException e) {
					// One bad row must not stop the pairing.
				}
			}
		}
		return addresses.entrySet().stream().limit(OperatorPairingCodec.MAX_MACHINES)
				.map(e -> new Machine(e.getKey(), e.getValue().stream().limit(OperatorAddresses.MAX).toList()))
				.toList();
	}

	synchronized Status status(String pairId) {
		Pairing p = find(pairId);
		long remaining = p.state.open() ? Math.max(0, Math.ceilDiv(p.endMs - clock.millis(), 1000)) : 0;
		return new Status(p.pairId, p.state, p.reason, remaining, p.otherDevice,
				p.claim == null ? null : p.claim.deviceName(),
				p.state == State.COMPARING ? OperatorPairingCodec.code(p.transcript) : null,
				p.state == State.COMPARING || p.state == State.PAIRED ? p.device() : null);
	}

	synchronized void cancel(String pairId) {
		Pairing p = find(pairId);
		if (p.state == State.PAIRED || p.confirming)
			throw new IllegalStateException("The device is paired already or right now. Revoke it instead.");
		if (p.state.open())
			p.end(State.CANCELLED, Reason.OPERATOR, clock.millis());
	}

	/**
	 * Checks what the operator has signed. The caller has already checked the signature, then
	 * stores the keys and calls {@link Confirmation#paired} after the commit. Until then the
	 * pairing can neither expire nor be cancelled.
	 */
	synchronized Confirmation confirm(String pairId, Device signed) {
		Pairing p = findOpen(pairId);
		if (p.state != State.COMPARING || p.confirming)
			throw new IllegalStateException("There is no device to confirm.");
		if (!p.device().equals(signed))
			throw new IllegalStateException("The confirmed device is not the one that wants to be paired.");
		p.confirming = true;
		return new Confirmation(p);
	}

	/** Without {@link #paired}, closing it lets the operator try again. */
	final class Confirmation implements AutoCloseable {
		private final Pairing confirmed;

		private Confirmation(Pairing confirmed) {
			this.confirmed = confirmed;
		}

		void paired() {
			synchronized (OperatorPairingService.this) {
				// A change of the Hub can have ended it. The phone then finds its keys in the device list.
				if (confirmed.state == State.COMPARING)
					confirmed.end(State.PAIRED, null, clock.millis());
			}
		}

		@Override
		public void close() {
			synchronized (OperatorPairingService.this) {
				confirmed.confirming = false;
			}
		}
	}

	// ── Phone ──

	/** A phone that did not get the answer can send the same claim again. */
	synchronized Claimed claim(
		String pairId, byte[] signKey, byte[] approveKey, String deviceName, byte[] commit, byte[] mac) {
		Pairing p = findOpen(pairId);
		// An invalid claim says nothing about the secret, so it does not count as a wrong MAC.
		if (mac == null || mac.length != 32)
			throw new IllegalArgumentException("The MAC must have 32 bytes.");
		var claim = new Claim(p.clusterId, p.pairId, signKey, approveKey, deviceName, commit);
		if (!claim.hasMac(p.secret, mac)) {
			if (p.state == State.WAITING && ++p.wrongMacs == MAX_WRONG_MACS)
				p.drop(Reason.WRONG_SECRET);
			throw new SecurityException("The device does not have this pairing code.");
		}
		if (p.state == State.WAITING) {
			p.claim = claim;
			p.deviceId = UUID.randomUUID().toString();
			p.serverNonce = random(32);
			p.state = State.CLAIMED;
			p.endMs = clock.millis() + CLAIMED_MS;
		} else if (!p.claim.hasMac(p.secret, mac)) {
			p.otherDevice = true;
			throw new IllegalStateException("Another device has already used this pairing code.");
		}
		return new Claimed(p.deviceId, p.serverNonce.clone());
	}

	/** Anything wrong ends the pairing, so there is only one attempt to get equal codes. */
	synchronized void reveal(String pairId, byte[] phoneNonce, byte[] signKeySignature, byte[] approveKeySignature) {
		Pairing p = findOpen(pairId);
		if (p.state == State.COMPARING && MessageDigest.isEqual(p.phoneNonce, phoneNonce)
				&& p.claim.isSigned(p.transcript, signKeySignature, approveKeySignature))
			return; // The phone did not get the first answer.
		if (p.state != State.CLAIMED)
			throw new IllegalStateException("The pairing does not wait for this message.");
		try {
			byte[] transcript = p.claim.transcript(p.serverNonce, phoneNonce);
			if (p.claim.isSigned(transcript, signKeySignature, approveKeySignature)) {
				p.phoneNonce = phoneNonce.clone();
				p.transcript = transcript;
				p.state = State.COMPARING;
				return;
			}
		} catch (IllegalArgumentException e) {
			// The nonce does not match the commitment.
		}
		p.drop(Reason.WRONG_REVEAL);
		throw new SecurityException("The device sent a wrong answer. The pairing was cancelled.");
	}

	/**
	 * @param body
	 *            creates the answer for a state. It can read the database, because it does not run
	 *            under the lock.
	 */
	Answer poll(String pairId, byte[] mac, Function<State, byte[]> body) {
		State state;
		byte[] secret;
		synchronized (this) {
			Pairing p = find(pairId);
			if (p.secret == null)
				throw new EndedException();
			if (!OperatorPairingCodec.isPollMac(p.secret, pairId, mac))
				throw new SecurityException("The device does not have this pairing code.");
			state = p.state;
			secret = p.secret.clone();
		}
		try {
			byte[] bytes = body.apply(state);
			return new Answer(bytes, OperatorPairingCodec.resultMac(secret, pairId, bytes));
		} finally {
			Arrays.fill(secret, (byte) 0);
		}
	}

	// ── Helpers ──

	/**
	 * Every call starts here, so no timer is needed. An old secret can stay in memory until the
	 * next call, but it opens nothing any more.
	 */
	private void refresh() {
		Pairing p = pairing;
		if (p == null)
			return;
		if (p.hubEpoch != hubEpoch.getAsLong()) {
			p.drop(null);
			pairing = null;
			return;
		}
		if (p.state.open() && !p.confirming && clock.millis() >= p.endMs)
			p.end(State.EXPIRED, null, p.endMs);
		if (!p.state.open() && clock.millis() >= p.endMs)
			p.forgetSecret();
	}

	private static void requireRequest(String requestId, String claimsSha256) {
		if (requestId == null || requestId.isBlank() || claimsSha256 == null || claimsSha256.isBlank())
			throw new IllegalArgumentException("The request needs a requestId and the hash of its claims.");
	}

	private Pairing find(String pairId) {
		refresh();
		if (pairing == null || !pairing.pairId.equals(pairId))
			throw new EndedException();
		return pairing;
	}

	private Pairing findOpen(String pairId) {
		Pairing p = find(pairId);
		if (!p.state.open())
			throw new EndedException();
		return p;
	}

	private byte[] random(int length) {
		var bytes = new byte[length];
		random.nextBytes(bytes);
		return bytes;
	}

	private static String base64Url(byte[] bytes) {
		return Base64.getUrlEncoder().withoutPadding().encodeToString(bytes);
	}
}
