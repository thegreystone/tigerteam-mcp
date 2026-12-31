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
import se.hirt.mcp.tigerteam.OperatorVerificationCache.Certificate;
import se.hirt.mcp.tigerteam.OperatorVerificationCache.Session;
import se.hirt.mcp.tigerteam.TigerTeamModel.ChannelEvent;
import se.hirt.mcp.tigerteam.TigerTeamModel.EventType;
import tools.jackson.databind.ObjectMapper;

import java.io.IOException;
import java.math.BigDecimal;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.Callable;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executors;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

import static org.junit.jupiter.api.Assertions.*;

class OperatorVerificationCacheTest {
	private static final String AT = "2026-12-31T12:00:00.123456Z";
	private static final long START = 1_798_718_400_000L, HOURS_8 = 28_800_000L;
	private static final Certificate CERTIFICATE = new Certificate("cluster", "http://localhost:8089", "parent",
			"webauthn_es256", "spki", "cert", "{\"sig\":\"x\"}");
	private static final Session SESSION = new Session("session", null, START, START + HOURS_8);

	private final OperatorVerificationCache<String> cache = new OperatorVerificationCache<>();
	private final AtomicInteger checks = new AtomicInteger();

	private static Map<String, Object> details() {
		var details = new LinkedHashMap<String, Object>();
		details.put("kind", "DIRECTIVE");
		details.put("body", "Hello");
		details.put("threadSeq", 30);
		details.put("broadcast", true);
		details.put("operatorAuthMethod", "none");
		details.put("operatorProof", Map.of("v", 1, "claims", "eyJ2IjoxfQ", "type", "session", "proof",
				Map.of("sessionCert", "AAAA", "sig", "BBBB")));
		return details;
	}

	private static ChannelEvent event(long seq, Map<String, Object> details) {
		return new ChannelEvent(seq, "team", EventType.MESSAGE_POSTED, "operator", null, "summary", details,
				List.of("gemini"), AT, 7L);
	}

	private static ChannelEvent with(String name, Object value) {
		var details = details();
		details.put(name, value);
		return event(42, details);
	}

	private String check(ChannelEvent event) {
		return cache.event(event, () -> "result " + checks.incrementAndGet());
	}

	private Session session(long atMs) {
		return cache.session(CERTIFICATE, atMs, () -> {
			checks.incrementAndGet();
			return SESSION;
		});
	}

	@Test
	void theSameEventIsCheckedOnce() {
		assertEquals("result 1", check(event(42, details())));
		assertEquals("result 1", check(event(42, details())));
		// The order of the fields and the Java type of a number depend on where the event comes from.
		var other = new LinkedHashMap<String, Object>();
		new LinkedHashMap<>(details()).reversed().forEach(other::put);
		other.put("threadSeq", 30L);
		assertEquals("result 1", check(event(42, other)));
		var json = new ObjectMapper();
		assertEquals("result 1",
				check(json.readValue(json.writeValueAsString(event(42, details())), ChannelEvent.class)));
	}

	@Test
	void anyOtherEventIsCheckedAgain() {
		var e = event(42, details());
		var events = new ArrayList<>(List.of(e, event(43, details()),
				new ChannelEvent(42, "teal", e.type(), "operator", null, "summary", e.details(), e.mentions(), AT, 7L),
				new ChannelEvent(42, "team", EventType.DOCUMENT_CREATED, "operator", null, "summary", e.details(),
						e.mentions(), AT, 7L),
				new ChannelEvent(42, "team", e.type(), "operatoq", null, "summary", e.details(), e.mentions(), AT, 7L),
				new ChannelEvent(42, "team", e.type(), "operator", "", "summary", e.details(), e.mentions(), AT, 7L),
				new ChannelEvent(42, "team", e.type(), "operator", null, "summarz", e.details(), e.mentions(), AT, 7L),
				new ChannelEvent(42, "team", e.type(), "operator", null, "summary", e.details(), List.of(), AT, 7L),
				new ChannelEvent(42, "team", e.type(), "operator", null, "summary", e.details(), List.of("geminj"), AT,
						7L),
				new ChannelEvent(42, "team", e.type(), "operator", null, "summary", e.details(), e.mentions(),
						AT.replace("6Z", "7Z"), 7L),
				new ChannelEvent(42, "team", e.type(), "operator", null, "summary", e.details(), e.mentions(), AT, 8L),
				new ChannelEvent(42, "team", e.type(), "operator", null, "summary", e.details(), e.mentions(), AT, 7L,
						true),
				with("kind", "DECISION"), with("body", "Hellp"), with("body", "Hello "), with("threadSeq", 31),
				with("threadSeq", "30"), with("threadSeq", 30.0), with("threadSeq", null), with("broadcast", false),
				with("broadcast", 1), with("broadcast", "true"), with("operatorAuthMethod", "token"),
				with("operatorVerified", true), with("more", null), with("body", "?"), with("body", "\ud83d"),
				with("body", List.of("Hello")), with("body", Map.of("Hello", ""))));
		for (var proof : List.of(Map.of("sessionCert", "AAAB", "sig", "BBBB"),
				Map.of("sessionCert", "AAAA", "sig", "BBBC"), Map.of("sessionCert", "AAAAB", "sig", "BBB")))
			events.add(
					with("operatorProof", Map.of("v", 1, "claims", "eyJ2IjoxfQ", "type", "session", "proof", proof)));
		events.add(with("operatorProof", Map.of("v", 1, "claims", "eyJ2IjoyfQ", "type", "session", "proof",
				Map.of("sessionCert", "AAAA", "sig", "BBBB"))));
		events.forEach(this::check);
		assertEquals(events.size(), checks.get());
		assertEquals(events.size(), new HashSet<>(events.stream().map(OperatorVerificationCache::key).toList()).size());
	}

	@Test
	void anEventWithAnUnknownTypeOfValueIsNotRemembered() {
		assertEquals("result 1", check(with("body", new BigDecimal("1.5"))));
		assertEquals("result 2", check(with("body", new BigDecimal("1.5"))));
	}

	@Test
	void onlyTheLeastRecentlyUsedEventIsForgotten() {
		for (int i = 1; i <= OperatorVerificationCache.MAX_EVENTS; i++)
			check(event(i, Map.of()));
		assertEquals("result 1", check(event(1, Map.of())));
		check(event(10_001, Map.of()));
		assertEquals(10_001, checks.get());
		assertEquals("result 1", check(event(1, Map.of())));
		assertEquals("result 3", check(event(3, Map.of())));
		assertEquals("result 10002", check(event(2, Map.of())));
	}

	@Test
	void onlyTheLeastRecentlyUsedSessionIsForgotten() {
		for (int i = 1; i <= OperatorVerificationCache.MAX_SESSIONS + 1; i++)
			certificate(i);
		certificate(2);
		assertEquals(1025, checks.get());
		certificate(1);
		assertEquals(1026, checks.get());
	}

	private void certificate(int i) {
		var c = new Certificate("cluster", "http://localhost:8089", "parent", "webauthn_es256", "spki", "cert" + i, "");
		assertNotNull(cache.session(c, START, () -> {
			checks.incrementAndGet();
			return SESSION;
		}));
	}

	@Test
	void aChangeOfTheKeysForgetsEverything() {
		check(event(42, details()));
		session(START);
		long before = cache.generation();
		cache.invalidate();
		assertEquals(before + 1, cache.generation());
		assertEquals("result 3", check(event(42, details())));
		session(START);
		assertEquals(4, checks.get());
	}

	@Test
	void aChangeByAnotherProcessForgetsEverythingOnce() {
		cache.follow("a");
		check(event(42, details()));
		cache.follow("a");
		assertEquals("result 1", check(event(42, details())));
		cache.follow("b");
		assertEquals("result 2", check(event(42, details())));
	}

	@Test
	void aCheckThatRanDuringAChangeIsNotRemembered() {
		assertEquals("old", cache.event(event(42, details()), () -> {
			cache.invalidate();
			return "old";
		}));
		assertEquals("result 1", check(event(42, details())));
		cache.session(CERTIFICATE, START, () -> {
			cache.invalidate();
			return SESSION;
		});
		session(START);
		assertEquals(2, checks.get());
	}

	@Test
	void aSessionEndsWithoutAnyChange() {
		assertSame(SESSION, session(START));
		assertSame(SESSION, session(START + HOURS_8 - 1));
		assertNull(session(START + HOURS_8));
		assertNull(session(Long.MAX_VALUE));
		assertNull(session(Long.MIN_VALUE));
		// An older event of the ended session can still be read, and a clock can be 5 minutes behind.
		assertSame(SESSION, session(START - 300_000));
		assertNull(session(START - 300_001));
		assertEquals(1, checks.get());
	}

	@Test
	void anotherCertificateIsCheckedAgain() {
		var c = CERTIFICATE;
		var certificates = List.of(c,
				new Certificate("clustes", c.originRule(), "parent", c.parentKeyType(), "spki", "cert",
						c.sessionCertProof()),
				new Certificate("cluster", "http://localhost:8090", "parent", c.parentKeyType(), "spki", "cert",
						c.sessionCertProof()),
				new Certificate("cluster", c.originRule(), "parens", c.parentKeyType(), "spki", "cert",
						c.sessionCertProof()),
				new Certificate("cluster", c.originRule(), "parent", "webauthn_rs256", "spki", "cert",
						c.sessionCertProof()),
				new Certificate("cluster", c.originRule(), "parent", c.parentKeyType(), "spkj", "cert",
						c.sessionCertProof()),
				new Certificate("cluster", c.originRule(), "parent", c.parentKeyType(), "spki", "ceru",
						c.sessionCertProof()),
				new Certificate("cluster", c.originRule(), "parent", c.parentKeyType(), "spki", "cert",
						"{\"sig\":\"y\"}"),
				// The same characters, split at another place.
				new Certificate("cluster", c.originRule(), "parent", c.parentKeyType(), "spkic", "ert",
						c.sessionCertProof()));
		assertEquals(certificates.size(),
				new HashSet<>(certificates.stream().map(OperatorVerificationCache::key).toList()).size());
	}

	@Test
	void aRefusedCertificateIsNotRemembered() {
		for (int i = 0; i < 2; i++)
			assertThrows(IOException.class, () -> cache.session(CERTIFICATE, START, () -> {
				checks.incrementAndGet();
				throw new IOException("bad_signature");
			}));
		assertNull(cache.session(CERTIFICATE, START, () -> null));
		assertSame(SESSION, session(START));
		assertEquals(3, checks.get());
	}

	/** After each change, no reader that starts later may see a result from before it. */
	@Test
	void manyThreadsNeverSeeAnOldResult() throws Exception {
		var keys = new AtomicInteger();
		var results = new OperatorVerificationCache<Integer>();
		var failure = new AtomicReference<String>();
		var start = new CountDownLatch(1);
		var published = new AtomicInteger();
		try (var threads = Executors.newFixedThreadPool(9)) {
			var tasks = new ArrayList<Callable<Void>>();
			for (int t = 0; t < 8; t++)
				tasks.add(() -> {
					start.await();
					for (int i = 0; i < 20_000; i++) {
						int atLeast = published.get();
						int seen = results.event(event(i % 50, Map.of()), keys::get);
						if (seen < atLeast)
							failure.set(seen + " after " + atLeast);
					}
					return null;
				});
			tasks.add(() -> {
				start.await();
				for (int i = 1; i <= 2_000; i++) {
					keys.set(i);
					results.invalidate();
					published.set(i);
				}
				return null;
			});
			var running = tasks.stream().map(threads::submit).toList();
			start.countDown();
			for (var task : running)
				task.get();
		}
		assertNull(failure.get());
	}
}
