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

import se.hirt.mcp.tigerteam.TigerTeamModel.ChannelEvent;

import java.math.BigInteger;
import java.nio.ByteBuffer;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.security.PublicKey;
import java.util.HexFormat;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.TreeMap;
import java.util.function.Supplier;

/**
 * Remembers the results of signature checks, so that a page of events is not checked again for each
 * reader. In memory only, because a stored result could be forged. {@code R} is the result for an
 * event.
 * <p>
 * After a change of the operator's keys, the trusted root, the names or the {@code clusterId},
 * {@link #invalidate()} has to be called when the change can be read. Another process with the same
 * data directory cannot call it here. {@link #follow} is for its changes.
 */
final class OperatorVerificationCache<R> {
	static final int MAX_EVENTS = 10_000, MAX_SESSIONS = 1_024;
	static final long MAX_CLOCK_SKEW_MS = 300_000;

	/** A check that can refuse. What it throws is not remembered. */
	interface Check<T, E extends Exception> {
		T run() throws E;
	}

	/**
	 * Everything that decides whether the certificate of a session is valid, apart from the time.
	 * {@code originRule} says which origins are accepted, with the port if only one is.
	 */
	record Certificate(String clusterId, String originRule, String parentKeyId, String parentKeyType, String parentSpki,
			String sessionCert, String sessionCertProof) {
	}

	/** What a valid certificate says. */
	record Session(String sessionKeyId, PublicKey sessionKey, long issuedAtMs, long expiresAtMs) {
		boolean validAt(long ms) {
			return ms < expiresAtMs && issuedAtMs <= ms + MAX_CLOCK_SKEW_MS;
		}
	}

	private static final class Lru<V> extends LinkedHashMap<String, V> {
		private static final long serialVersionUID = 1L;
		private final int max;

		Lru(int max) {
			super(16, 0.75f, true);
			this.max = max;
		}

		@Override
		protected boolean removeEldestEntry(Map.Entry<String, V> eldest) {
			return size() > max;
		}
	}

	// Reading changes the order too, so every access needs the lock. No check runs while it is held.
	private final Object lock = new Object();
	private final Lru<R> events = new Lru<>(MAX_EVENTS);
	private final Lru<Session> sessions = new Lru<>(MAX_SESSIONS);
	private long generation;
	private String stamp;

	/** Forgets everything, also the results of checks that are running now. */
	void invalidate() {
		synchronized (lock) {
			generation++;
			events.clear();
			sessions.clear();
		}
	}

	/**
	 * Forgets everything if {@code current} is another value than in the previous call. It stands
	 * for the state of the keys, the root and the names, and has to be read before them.
	 */
	void follow(String current) {
		synchronized (lock) {
			if (!Objects.equals(stamp, current)) {
				stamp = current;
				invalidate();
			}
		}
	}

	long generation() {
		synchronized (lock) {
			return generation;
		}
	}

	/**
	 * The remembered result for exactly this event, or else that of {@code check}. The check has to
	 * read the keys and names itself, so that they are not older than this call.
	 */
	R event(ChannelEvent event, Supplier<R> check) {
		String key = key(event);
		return key == null ? check.get() : remember(events, key, check::get);
	}

	/**
	 * The session of a certificate, or null if it is not valid at {@code atMs}. That is the current
	 * time for a request, and the signed time for an event that is read later. The caller always
	 * checks the signature that the session key made.
	 */
	<E extends Exception> Session session(Certificate certificate, long atMs, Check<Session, E> check) throws E {
		Session session = remember(sessions, key(certificate), check);
		return session != null && session.validAt(atMs) ? session : null;
	}

	private <V, E extends Exception> V remember(Lru<V> cache, String key, Check<V, E> check) throws E {
		long before;
		synchronized (lock) {
			V known = cache.get(key);
			if (known != null)
				return known;
			before = generation;
		}
		V result = check.run();
		synchronized (lock) {
			// The check may have read the old keys.
			if (result != null && generation == before)
				cache.put(key, result);
		}
		return result;
	}

	// ── Keys ───────────────────────────────────────────────────────────────

	/**
	 * Covers the whole event, so that no difference can get the result of another one. Null if a
	 * value has an unknown type, and then nothing is remembered.
	 */
	static String key(ChannelEvent event) {
		var hash = new Hash();
		return hash.add(event.seq()) && hash.add(event.channel())
				&& hash.add(event.type() == null ? null : event.type().name()) && hash.add(event.actorId())
				&& hash.add(event.targetId()) && hash.add(event.summary()) && hash.add(event.details())
				&& hash.add(event.mentions()) && hash.add(event.createdAt()) && hash.add(event.channelSeq())
				&& hash.add(event.housekeeping()) ? hash.result() : null;
	}

	static String key(Certificate c) {
		var hash = new Hash();
		for (String part : new String[] {c.clusterId(), c.originRule(), c.parentKeyId(), c.parentKeyType(),
				c.parentSpki(), c.sessionCert(), c.sessionCertProof()})
			hash.add(part);
		return hash.result();
	}

	/** Each value goes in with its type and length, so no two different inputs look the same. */
	private static final class Hash {
		private final MessageDigest digest;

		Hash() {
			try {
				digest = MessageDigest.getInstance("SHA-256");
			} catch (NoSuchAlgorithmException e) {
				throw new IllegalStateException(e);
			}
		}

		String result() {
			return HexFormat.of().formatHex(digest.digest());
		}

		boolean add(Object value) {
			switch (value) {
			case null -> head('n', 0);
			case String s -> text('s', s);
			case Boolean b -> head('b', b ? 1 : 0);
			// The same number can be an Integer in one copy of an event and a Long in another.
			case Integer i -> text('i', i.toString());
			case Long l -> text('i', l.toString());
			case BigInteger i -> text('i', i.toString());
			case Double d -> text('d', d.toString());
			case List<?> list -> {
				head('l', list.size());
				for (Object item : list)
					if (!add(item))
						return false;
			}
			case Map<?, ?> map -> {
				var sorted = new TreeMap<String, Object>();
				for (var entry : map.entrySet()) {
					if (!(entry.getKey() instanceof String name))
						return false;
					sorted.put(name, entry.getValue());
				}
				head('m', sorted.size());
				for (var entry : sorted.entrySet()) {
					text('s', entry.getKey());
					if (!add(entry.getValue()))
						return false;
				}
			}
			default -> {
				return false;
			}
			}
			return true;
		}

		private void head(char type, int length) {
			digest.update(ByteBuffer.allocate(5).put((byte) type).putInt(length).flip());
		}

		/** In UTF-16, because in UTF-8 half of a character would become the same as '?'. */
		private void text(char type, String text) {
			head(type, text.length());
			var bytes = ByteBuffer.allocate(text.length() * 2);
			bytes.asCharBuffer().put(text);
			digest.update(bytes);
		}
	}
}
