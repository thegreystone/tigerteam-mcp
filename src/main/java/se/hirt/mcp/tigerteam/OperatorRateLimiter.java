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

import java.util.Arrays;
import java.util.LinkedHashMap;
import java.util.concurrent.TimeUnit;
import java.util.function.LongSupplier;

/**
 * Limits how often one address can call the operator's routes (TT-12c §2.4.1). Each address has a
 * token bucket for each {@link Limit}.
 * <p>
 * The table is bounded. An address that was quiet for some minutes has full buckets again, so it
 * can be forgotten. Only if more addresses than that are busy, the one that was quiet for the
 * longest time gets full buckets too early.
 */
final class OperatorRateLimiter {
	static final int MAX_IPS = 4_096;
	private static final long ENROLLING_RETRY_SECONDS = 5;

	enum Limit {
		HELLO(60, 1, 20),
		/** One bucket for {@code claim} and {@code reveal}. */
		PAIR_CLAIM_REVEAL(10, 1, 5),
		PAIR_RESULT(30, 1, 10),
		/** Only with {@link OperatorRateLimiter#enroll}. */
		ENROLL(3, 5, 3),
		PASSKEY_REQUEST(10, 1, 5),
		PAIR_CONSOLE(10, 1, 5),
		OPERATOR_READ(120, 1, 40),
		OPERATOR_WRITE(120, 1, 40);

		/** The time for one more token, and for all but one. */
		private final long tokenNanos, burstNanos;

		Limit(int requests, int minutes, int burst) {
			tokenNanos = TimeUnit.MINUTES.toNanos(minutes) / requests;
			burstNanos = tokenNanos * (burst - 1);
		}
	}

	private static final Limit[] LIMITS = Limit.values();
	/** After this time every bucket is full. */
	private static final long FULL_NANOS = Arrays.stream(LIMITS).mapToLong(l -> l.burstNanos + l.tokenNanos).max()
			.getAsLong();

	private static final class Buckets {
		/** How long each bucket needs until it is full, counted from {@code atNanos}. */
		private final long[] missingNanos = new long[LIMITS.length];
		private long atNanos;

		private Buckets(long nowNanos) {
			atNanos = nowNanos;
		}

		private void refill(long nowNanos) {
			long passed = nowNanos - atNanos;
			for (int i = 0; i < missingNanos.length; i++)
				missingNanos[i] = Math.max(0, missingNanos[i] - passed);
			atNanos = nowNanos;
		}
	}

	private final LongSupplier nanoTime;
	/** The address that was quiet for the longest time comes first. */
	private final LinkedHashMap<String, Buckets> addresses = new LinkedHashMap<>(64, 0.75f, true);
	private Enrollment enrolling;

	/**
	 * @param nanoTime
	 *            {@link System#nanoTime}
	 */
	OperatorRateLimiter(LongSupplier nanoTime) {
		this.nanoTime = nanoTime;
	}

	/**
	 * @param ip
	 *            the address of the connection, never one from a header
	 * @return 0 if the request is allowed, or else the seconds for {@code Retry-After}
	 */
	synchronized long tryAcquire(Limit limit, String ip) {
		if (limit == Limit.ENROLL)
			throw new IllegalArgumentException("An enrollment also has to wait for the one before.");
		return take(limit, ip);
	}

	/**
	 * Only one enrollment can run at a time, from whatever address, because each one asks the
	 * person at the screen. Close the result in every case.
	 */
	synchronized Enrollment enroll(String ip) {
		var enrollment = new Enrollment(enrolling != null ? ENROLLING_RETRY_SECONDS : take(Limit.ENROLL, ip));
		if (enrollment.retryAfterSeconds == 0)
			enrolling = enrollment;
		return enrollment;
	}

	final class Enrollment implements AutoCloseable {
		/** 0 if it can start. */
		final long retryAfterSeconds;

		private Enrollment(long retryAfterSeconds) {
			this.retryAfterSeconds = retryAfterSeconds;
		}

		@Override
		public void close() {
			synchronized (OperatorRateLimiter.this) {
				if (enrolling == this)
					enrolling = null;
			}
		}
	}

	synchronized int size() {
		return addresses.size();
	}

	private long take(Limit limit, String ip) {
		long now = nanoTime.getAsLong();
		Buckets buckets = addresses.computeIfAbsent(key(ip), k -> new Buckets(now));
		buckets.refill(now);
		forget(now);
		int i = limit.ordinal();
		long wait = buckets.missingNanos[i] - limit.burstNanos;
		if (wait > 0)
			return Math.ceilDiv(wait, TimeUnit.SECONDS.toNanos(1));
		buckets.missingNanos[i] += limit.tokenNanos;
		return 0;
	}

	private void forget(long now) {
		var eldest = addresses.values().iterator();
		while (eldest.hasNext()) {
			boolean full = now - eldest.next().atNanos >= FULL_NANOS;
			if (!full && addresses.size() <= MAX_IPS)
				return;
			eldest.remove();
		}
	}

	/**
	 * A program on this machine can use every address from 127.0.0.1 to 127.255.255.254, and ::1.
	 * They share their buckets, or else it would have no limit.
	 */
	private static String key(String ip) {
		return TigerTeamTlsAndAuth.isLoopbackHost(ip) ? "localhost" : ip;
	}
}
