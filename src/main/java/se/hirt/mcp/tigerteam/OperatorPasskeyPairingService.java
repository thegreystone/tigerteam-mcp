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

import io.quarkus.runtime.annotations.RegisterForReflection;
import se.hirt.mcp.tigerteam.OperatorProofs.Level;
import se.hirt.mcp.tigerteam.OperatorProofs.Origin;
import se.hirt.mcp.tigerteam.OperatorProofs.ProofException;
import se.hirt.mcp.tigerteam.OperatorProofs.SignerKey;
import tools.jackson.databind.JsonNode;

import java.time.InstantSource;
import java.util.List;
import java.util.function.LongSupplier;
import java.util.regex.Pattern;

/**
 * TT-12c §2.3.4: the Hub's side of adding a passkey from another browser. There is one request at a
 * time, and only in memory. The new browser proves that it has the key, but not who uses it. So the
 * operator compares the fingerprints on both screens before they sign {@code pairDevice}.
 * <p>
 * Refusals use the exceptions that the routes already know: {@link IllegalArgumentException} is
 * 400, {@link ProofException} is a wrong key or signature, and {@link IllegalStateException} is
 * 409.
 */
final class OperatorPasskeyPairingService {
	private static final long REQUEST_MS = 180_000;
	private static final int MAX_DEVICE_NAME = 80, MAX_CREDENTIAL_BYTES = 1023;
	/** Visible ASCII, so an ID looks the same everywhere. */
	private static final Pattern REQUEST_ID = Pattern.compile("[!-~]{16,64}"),
			DEVICE_ID = Pattern.compile("[!-~]{1,64}");

	/** Like an entry of {@code keys} in the claims of {@code pairDevice}. */
	@RegisterForReflection
	record Key(String keyId, String keyType, String level, String publicKeySpki, String credentialId, String rpId) {
	}

	@RegisterForReflection
	record Request(String requestId, String deviceId, String deviceName, Key key) {
	}

	/** For the console, which signs these values with {@code pairDevice}. */
	@RegisterForReflection
	record Pending(String requestId, String deviceId, String deviceName, String fingerprint16, long remainingSeconds,
			String transcriptHex, Key key) {
	}

	/** Whether {@code paired_operator_keys} has a row, also a revoked one. */
	interface Registered {
		boolean device(String deviceId);

		boolean key(String keyId);
	}

	private static final class Open {
		private final Request request;
		private final String transcript;
		private final long hubEpoch, endMs;
		private Confirmation confirmation;

		private Open(Request request, String transcript, long hubEpoch, long endMs) {
			this.request = request;
			this.transcript = transcript;
			this.hubEpoch = hubEpoch;
			this.endMs = endMs;
		}
	}

	private final InstantSource clock;
	private final LongSupplier hubEpoch;
	private Open open;

	/**
	 * @param hubEpoch
	 *            the epoch in which this node is the Hub, or a negative number if it is not. A
	 *            request does not survive a change. It is called under the lock, so it must not
	 *            wait.
	 */
	OperatorPasskeyPairingService(InstantSource clock, LongSupplier hubEpoch) {
		this.clock = clock;
		this.hubEpoch = hubEpoch;
	}

	// ── New browser ──

	/**
	 * What the new passkey signs. As for all other proofs, the WebAuthn challenge is
	 * {@code base64url(SHA-256(signedInput))}. The same hash in hex is the {@code transcript} in
	 * {@code pairDevice}, so nothing is hashed twice. The parts are the texts from the JSON: the
	 * key ID is hex, the public key and the credential ID are base64url.
	 */
	static byte[] signedInput(String clusterId, Request request) {
		Key key = request.key();
		return OperatorProofs.enc(OperatorProofs.PASSKEY_REQUEST_LABEL, clusterId, request.requestId(),
				request.deviceId(), request.deviceName(), key.keyId(), key.publicKeySpki(), key.credentialId());
	}

	/**
	 * Also for the machine where the new browser runs, before it asks the Hub.
	 *
	 * @param origin
	 *            the port of the own console there, and {@link Origin#FORWARDED} on the Hub
	 * @return the transcript in hex
	 */
	static String verify(String clusterId, Request request, JsonNode possessionProof, Origin origin)
			throws ProofException {
		if (request == null || request.key() == null || !matches(REQUEST_ID, request.requestId())
				|| !matches(DEVICE_ID, request.deviceId()) || !isDeviceName(request.deviceName()))
			throw new IllegalArgumentException("The request needs a requestId of 16 to 64 characters, a deviceId, a "
					+ "deviceName of at most " + MAX_DEVICE_NAME + " characters and a key.");
		Key key = request.key();
		boolean passkey = OperatorProofs.KEY_WEBAUTHN_ES256.equals(key.keyType())
				|| OperatorProofs.KEY_WEBAUTHN_RS256.equals(key.keyType());
		if (!passkey || !OperatorKeys.LEVEL_APPROVE.equals(key.level()) || !"localhost".equals(key.rpId()))
			throw new IllegalArgumentException("The key must be a passkey for localhost with the level APPROVE.");
		if (OperatorProofs.b64uDecode(key.credentialId(), "credentialId").length > MAX_CREDENTIAL_BYTES)
			throw new IllegalArgumentException("The credential ID is too long.");
		byte[] spki = OperatorProofs.b64uDecode(key.publicKeySpki(), "publicKeySpki");
		if (!OperatorProofs.sha256Hex(spki).equals(key.keyId()))
			throw new IllegalArgumentException("The key ID does not belong to the public key.");
		byte[] input = signedInput(clusterId, request);
		OperatorProofs.verify(possessionProof, input, new SignerKey(key.keyId(), key.keyType(), key.publicKeySpki()),
				Level.APPROVE, origin, clusterId, 0, false);
		return OperatorProofs.sha256Hex(input);
	}

	/** A browser that did not get the answer can send the same request again. */
	Pending request(String clusterId, Request request, JsonNode possessionProof, Origin origin, Registered registered)
			throws ProofException {
		String transcript = verify(clusterId, request, possessionProof, origin);
		requireNew(request, registered);
		synchronized (this) {
			long epoch = refresh();
			if (epoch < 0)
				throw new IllegalStateException("Only the Hub can accept a new passkey.");
			if (open == null)
				open = new Open(request, transcript, epoch, clock.millis() + REQUEST_MS);
			else if (!open.transcript.equals(transcript))
				throw new IllegalStateException("Another passkey is already waiting for the operator.");
			return pending();
		}
	}

	// ── Console ──

	/** Null if no passkey waits for the operator. */
	synchronized Pending pending() {
		refresh();
		if (open == null)
			return null;
		Request r = open.request;
		return new Pending(r.requestId(), r.deviceId(), r.deviceName(), r.key().keyId().substring(0, 16),
				Math.max(0, Math.ceilDiv(open.endMs - clock.millis(), 1000)), open.transcript, r.key());
	}

	/** @return false if this request does not wait any more */
	synchronized boolean deny(String requestId) {
		refresh();
		if (open == null || !open.request.requestId().equals(requestId))
			return false;
		if (open.confirmation != null)
			throw new IllegalStateException("The passkey is being added right now. Revoke it instead.");
		open = null;
		return true;
	}

	/**
	 * Checks what the operator has signed. The caller has already checked the signature, then
	 * stores the key and calls {@link Confirmation#completed} after the commit. Until then the
	 * request can neither expire nor be denied.
	 *
	 * @param registered
	 *            has to read in the transaction that stores the key
	 */
	Confirmation confirm(
		String pairId, String transcriptHex, String deviceId, String deviceName, List<Key> keys,
		Registered registered) {
		Confirmation confirmation;
		synchronized (this) {
			refresh();
			if (open == null || !open.request.requestId().equals(pairId))
				throw new IllegalStateException("This passkey does not wait for approval any more.");
			if (open.confirmation != null)
				throw new IllegalStateException("The passkey is being added right now.");
			Request r = open.request;
			if (!open.transcript.equals(transcriptHex) || !r.deviceId().equals(deviceId)
					|| !r.deviceName().equals(deviceName) || !List.of(r.key()).equals(keys))
				throw new IllegalStateException("The confirmed passkey is not the one that waits for approval.");
			confirmation = new Confirmation(open);
			open.confirmation = confirmation;
		}
		try {
			// This reads the database, so it must not hold the lock.
			requireNew(confirmation.confirmed.request, registered);
			return confirmation;
		} catch (RuntimeException e) {
			confirmation.close();
			throw e;
		}
	}

	/** Without {@link #completed}, closing it lets the operator try again. */
	final class Confirmation implements AutoCloseable {
		private final Open confirmed;

		private Confirmation(Open confirmed) {
			this.confirmed = confirmed;
		}

		void completed() {
			synchronized (OperatorPasskeyPairingService.this) {
				if (open == confirmed && confirmed.confirmation == this)
					open = null;
			}
		}

		@Override
		public void close() {
			synchronized (OperatorPasskeyPairingService.this) {
				if (confirmed.confirmation == this)
					confirmed.confirmation = null;
			}
		}
	}

	// ── Helpers ──

	/** Every call starts here, so no timer is needed. */
	private long refresh() {
		long epoch = hubEpoch.getAsLong();
		if (open != null && (open.hubEpoch != epoch || open.confirmation == null && clock.millis() >= open.endMs))
			open = null;
		return epoch;
	}

	private static void requireNew(Request request, Registered registered) {
		if (registered.device(request.deviceId()) || registered.key(request.key().keyId()))
			throw new IllegalStateException("This device or passkey is already registered.");
	}

	private static boolean matches(Pattern pattern, String text) {
		return text != null && pattern.matcher(text).matches();
	}

	/** Without invisible characters, because the operator reads it before they approve. */
	private static boolean isDeviceName(String name) {
		return name != null && !name.isBlank() && name.length() <= MAX_DEVICE_NAME
				&& name.codePoints().noneMatch(c -> switch (Character.getType(c)) {
				case Character.CONTROL, Character.FORMAT, Character.LINE_SEPARATOR, Character.PARAGRAPH_SEPARATOR,
						Character.SURROGATE ->
					true;
				default -> false;
				});
	}
}
