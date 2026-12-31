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
import se.hirt.mcp.tigerteam.OperatorRateLimiter.Limit;

import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.*;
import static se.hirt.mcp.tigerteam.OperatorRateLimiter.MAX_IPS;

class OperatorRateLimiterTest {
	private static final long SECOND = 1_000_000_000;
	private static final String IP = "192.168.1.7";

	/** Close to the overflow, because {@code System.nanoTime} can be any number. */
	private long now = Long.MAX_VALUE - 100 * SECOND;
	private final OperatorRateLimiter limiter = new OperatorRateLimiter(this::nanoTime);

	private long nanoTime() {
		assertTrue(Thread.holdsLock(limiter), "many threads use it");
		return now;
	}

	private long take(Limit limit, String ip) {
		if (limit != Limit.ENROLL)
			return limiter.tryAcquire(limit, ip);
		try (var enrollment = limiter.enroll(ip)) {
			return enrollment.retryAfterSeconds;
		}
	}

	private int allowed(Limit limit, String ip) {
		int count = 0;
		while (take(limit, ip) == 0)
			count++;
		return count;
	}

	/** TT-12c §2.4.1: requests, in this many seconds, and at once. */
	@Test
	void followsTheTableOfTheDesign() {
		var table = Map.of(Limit.HELLO, List.of(60, 60, 20), Limit.PAIR_CLAIM_REVEAL, List.of(10, 60, 5),
				Limit.PAIR_RESULT, List.of(30, 60, 10), Limit.ENROLL, List.of(3, 300, 3), Limit.PASSKEY_REQUEST,
				List.of(10, 60, 5), Limit.PAIR_CONSOLE, List.of(10, 60, 5), Limit.OPERATOR_READ, List.of(120, 60, 40),
				Limit.OPERATOR_WRITE, List.of(120, 60, 40));
		assertEquals(Limit.values().length, table.size());
		table.forEach((limit, row) -> {
			int requests = row.get(0), burst = row.get(2);
			long period = row.get(1) * SECOND;
			assertEquals(burst, allowed(limit, IP), limit + " at once");
			int steady = 0;
			for (int i = 0; i < 10 * requests; i++) {
				now += period / requests;
				steady += allowed(limit, IP);
			}
			assertEquals(10 * requests, steady, limit + " in ten periods");
			now += period * burst / requests;
			assertEquals(burst, allowed(limit, IP), limit + " after a pause");
			now += 100 * period;
			assertEquals(burst, allowed(limit, IP), limit + " after a long pause");
		});
	}

	@Test
	void retryAfterIsTheTimeUntilTheNextToken() {
		allowed(Limit.PAIR_CLAIM_REVEAL, IP);
		assertEquals(6, take(Limit.PAIR_CLAIM_REVEAL, IP));
		now += 1;
		assertEquals(6, take(Limit.PAIR_CLAIM_REVEAL, IP), "rounded up");
		now += SECOND;
		assertEquals(5, take(Limit.PAIR_CLAIM_REVEAL, IP), "a refused request costs nothing");
		now += 5 * SECOND - 2;
		assertEquals(1, take(Limit.PAIR_CLAIM_REVEAL, IP), "never 0 for a refusal");
		now += 1;
		assertEquals(0, take(Limit.PAIR_CLAIM_REVEAL, IP));
		assertEquals(6, take(Limit.PAIR_CLAIM_REVEAL, IP));
	}

	/** {@code System.nanoTime} can start anywhere. */
	@Test
	void theStartOfTheClockDoesNotMatter() {
		for (long start : new long[] {Long.MIN_VALUE, -SECOND, 0, SECOND, Long.MAX_VALUE}) {
			now = start;
			assertEquals(5, allowed(Limit.PAIR_CONSOLE, "from-" + start));
		}
	}

	@Test
	void eachAddressAndEachLimitHasItsOwnBucket() {
		assertEquals(5, allowed(Limit.PAIR_CLAIM_REVEAL, IP));
		assertEquals(10, allowed(Limit.PAIR_RESULT, IP));
		assertEquals(5, allowed(Limit.PAIR_CLAIM_REVEAL, "192.168.1.8"));
		assertEquals(5, allowed(Limit.PAIR_CLAIM_REVEAL, null));
		assertEquals(0, allowed(Limit.PAIR_CLAIM_REVEAL, IP));
	}

	@Test
	void allLoopbackAddressesShareTheirBuckets() {
		assertEquals(3, allowed(Limit.ENROLL, "127.0.0.1"));
		for (String ip : new String[] {"127.0.0.2", "127.255.255.254", "::1", "0:0:0:0:0:0:0:1"})
			assertEquals(0, allowed(Limit.ENROLL, ip), ip);
		assertEquals(1, limiter.size());
	}

	@Test
	void manyAddressesDoNotFillTheMemory() {
		allowed(Limit.PAIR_CLAIM_REVEAL, "quiet");
		allowed(Limit.PAIR_CLAIM_REVEAL, "busy");
		for (int i = 0; i < 2 * MAX_IPS; i++) {
			take(Limit.HELLO, "scan-" + i);
			assertTrue(limiter.size() <= MAX_IPS);
			assertNotEquals(0, take(Limit.PAIR_CLAIM_REVEAL, "busy"), "a busy address stays limited");
		}
		assertEquals(MAX_IPS, limiter.size());
		assertEquals(5, allowed(Limit.PAIR_CLAIM_REVEAL, "quiet"), "forgotten");
		for (int i = 0; i < 3 * MAX_IPS; i++)
			take(Limit.HELLO, "more-" + i);
		assertEquals(MAX_IPS, limiter.size());
	}

	/** An address may be forgotten only when that makes no difference. */
	@Test
	void forgetsAnAddressWhenItsBucketsAreFull() {
		allowed(Limit.ENROLL, "one");
		now += SECOND;
		take(Limit.HELLO, "two");
		now += 299 * SECOND - 1;
		take(Limit.HELLO, "three");
		assertEquals(3, limiter.size());
		now += 1;
		take(Limit.HELLO, "three");
		assertEquals(2, limiter.size());
		now += 300 * SECOND;
		take(Limit.HELLO, "four");
		assertEquals(1, limiter.size());
	}

	@Test
	void onlyOneEnrollmentRunsAtATime() {
		var first = limiter.enroll("127.0.0.1");
		assertEquals(0, first.retryAfterSeconds);
		for (int i = 0; i < 10; i++)
			try (var second = limiter.enroll(IP)) {
				assertTrue(second.retryAfterSeconds > 0);
			}
		first.close();
		var third = limiter.enroll(IP);
		assertEquals(0, third.retryAfterSeconds, "the refused ones cost nothing and ended nothing");
		first.close();
		assertTrue(limiter.enroll("192.168.1.8").retryAfterSeconds > 0, "closing the first one again changes nothing");
		third.close();
		assertEquals(2, allowed(Limit.ENROLL, IP));
		assertEquals(100, limiter.enroll(IP).retryAfterSeconds);
		assertEquals(0, limiter.enroll("192.168.1.8").retryAfterSeconds, "a refused enrollment does not run");
		assertThrows(IllegalArgumentException.class, () -> limiter.tryAcquire(Limit.ENROLL, IP));
	}
}
