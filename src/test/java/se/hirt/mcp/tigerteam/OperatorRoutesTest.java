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

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.util.List;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;

import org.junit.jupiter.api.Test;

import io.quarkus.test.junit.QuarkusTest;
import io.quarkus.test.junit.QuarkusTestProfile;
import io.quarkus.test.junit.TestProfile;
import io.restassured.RestAssured;
import io.restassured.response.Response;
import io.restassured.specification.RequestSpecification;
import jakarta.inject.Inject;
import se.hirt.mcp.tigerteam.OperatorTestKeys.Passkey;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.ObjectMapper;

/** TT-12c §2.3: the console's enrollment, as a browser on this machine reaches it. */
@QuarkusTest
@TestProfile(OperatorRoutesTest.OwnServer.class)
class OperatorRoutesTest {

	/** Its own data directory: this test enrolls a Creator key. */
	public static class OwnServer implements QuarkusTestProfile {
	}

	@Inject
	OperatorRoutes routes;
	@Inject
	OperatorLoopback loopback;
	@Inject
	TigerTeamStore store;
	@Inject
	ObjectMapper mapper;

	private void awaitLoopback() throws InterruptedException {
		for (int i = 0; i < 100 && loopback.state() == OperatorLoopback.State.PENDING; i++)
			Thread.sleep(50);
		assertTrue(loopback.passkeysAllowed(), () -> loopback.state() + ": " + loopback.problem());
	}

	private RequestSpecification fromThePage(int port) {
		return RestAssured.given().header("Host", "localhost:" + port).header("Origin", "http://localhost:" + port)
				.header("Sec-Fetch-Site", "same-origin").contentType("application/json");
	}

	private JsonNode json(Response r, int status) {
		assertEquals(status, r.statusCode(), r::asString);
		assertEquals("nosniff", r.getHeader("X-Content-Type-Options"));
		return mapper.readTree(r.asString());
	}

	@Test
	void theConsoleOnlyEnrollsFromLocalhostAfterTheOperatingSystemAgrees() throws Exception {
		awaitLoopback();
		int port = RestAssured.port;
		assertEquals(port, loopback.port());

		// The numeric address leads to localhost, where the passkey's relying party is.
		Response page = RestAssured.given().redirects().follow(false).header("Host", "127.0.0.1:" + port)
				.get("/?channel=x");
		assertEquals(307, page.statusCode());
		assertEquals("http://localhost:" + port + "/?channel=x", page.getHeader("Location"));
		assertEquals(200, RestAssured.given().redirects().follow(false).header("Host", "localhost:" + port).get("/")
				.statusCode());

		JsonNode status = json(RestAssured.get("/api/operator/status"), 200);
		assertFalse(status.get("enrolled").asBoolean());
		assertTrue(status.get("hub").asBoolean());
		assertFalse(status.get("ipv6LoopbackOccupied").asBoolean());

		store.createChannel("enroll-a", "", "operator", "plan");
		long now = System.currentTimeMillis();
		var passkey = new Passkey("laptop");
		passkey.origin = "http://localhost:" + port;
		String body = mapper
				.writeValueAsString(OperatorEnrollmentTest.enrollRequest(passkey, store.clusterId(), 1, "", now));

		// Not from the page: no Origin, another Origin, a numeric Host.
		assertEquals("localhost_only",
				json(RestAssured.given().contentType("application/json").body(body).post("/api/operator/enroll"), 403)
						.get("code").asString());
		assertEquals("localhost_only",
				json(RestAssured.given().header("Host", "localhost:" + port).header("Origin", "http://evil.example")
						.header("Sec-Fetch-Site", "same-origin").contentType("application/json").body(body)
						.post("/api/operator/enroll"), 403).get("code").asString());
		assertEquals("localhost_only",
				json(RestAssured.given().header("Host", "127.0.0.1:" + port)
						.header("Origin", "http://localhost:" + port).header("Sec-Fetch-Site", "same-origin")
						.contentType("application/json").body(body).post("/api/operator/enroll"), 403).get("code")
						.asString());
		// Two Origin headers: one of them is not the page's.
		assertEquals("localhost_only",
				json(fromThePage(port).header("Origin", "http://evil.example").body(body).post("/api/operator/enroll"),
						403).get("code").asString());

		// A gate that never asks: nothing enrolls, and no prompt opens on this machine.
		AtomicLong clock = new AtomicLong(1_000_000_000L);
		routes.useRateLimiter(new OperatorRateLimiter(clock::get));
		routes.useOsGate(OperatorOsGate.REFUSE);
		try {
			assertEquals("os_gate_unavailable",
					json(fromThePage(port).body(body).post("/api/operator/enroll"), 412).get("code").asString());
			assertFalse(store.operatorLocked());

			// The operating system says no, twice.
			List<String> asked = new java.util.concurrent.CopyOnWriteArrayList<>();
			routes.useOsGate((purpose, fp) -> {
				asked.add(purpose + " " + fp);
				return new OperatorOsGate.Result(false, 412, "OS_PROMPT_DENIED", "Denied.");
			});
			for (int i = 0; i < 2; i++)
				assertEquals("OS_PROMPT_DENIED",
						json(fromThePage(port).body(body).post("/api/operator/enroll"), 412).get("code").asString());

			// Three tries in five minutes (§2.4.1): the fourth is refused before anybody is asked.
			Response limited = fromThePage(port).body(body).post("/api/operator/enroll");
			assertEquals("rate_limited", json(limited, 429).get("code").asString());
			assertTrue(Long.parseLong(limited.getHeader("Retry-After")) > 0, limited.getHeader("Retry-After"));
			assertEquals(2, asked.size());

			// Later the operating system says yes.
			clock.addAndGet(TimeUnit.MINUTES.toNanos(10));
			routes.useOsGate((purpose, fp) -> {
				asked.add(purpose + " " + fp);
				return new OperatorOsGate.Result(true, 200, "", "");
			});
			JsonNode enrolled = json(fromThePage(port).body(body).post("/api/operator/enroll"), 200);
			assertEquals(passkey.keyId, enrolled.get("rootKeyId").asString());
			String fp = passkey.keyId.substring(0, 16);
			assertEquals(fp, enrolled.get("fingerprint16").asString());
			assertEquals(List.of("ENROLL " + fp, "ENROLL " + fp, "ENROLL " + fp), asked);

			status = json(RestAssured.get("/api/operator/status"), 200);
			assertTrue(status.get("enrolled").asBoolean());
			assertEquals(passkey.keyId, status.get("rootKeySha256").asString());
			assertEquals("laptop", status.get("rootDeviceName").asString());
			assertTrue(store.pollEvents("enroll-a", 0, 100, null, null).stream()
					.anyMatch(e -> OperatorEnrollment.ENROLLED.equals(e.details().get("eventType"))));

			// Enrolled: the same request again is refused, and so is any other root.
			assertEquals("already_enrolled",
					json(fromThePage(port).body(body).post("/api/operator/enroll"), 409).get("code").asString());

			// §2.3.3 over HTTP: the root, an APPROVE key of its generation, signs its own end and names
			// the successor in the same request (V-1).
			var next = new Passkey("phone");
			next.origin = "http://localhost:" + port;
			long ts = System.currentTimeMillis();
			var successor = OperatorEnrollmentTest.enrollRequest(next, store.clusterId(), 2, passkey.keyId, ts);
			var wrong = mapper.createObjectNode();
			wrong.set("enrollRoot", successor);
			wrong.set("resetOperator",
					OperatorEnrollmentTest.resetRequest(passkey, store.clusterId(), 1, "c".repeat(64), "rotation", ts));
			assertEquals("generation_mismatch",
					json(fromThePage(port).body(mapper.writeValueAsString(wrong)).post("/api/operator/reset"), 409)
							.get("code").asString());
			status = json(RestAssured.get("/api/operator/status"), 200);
			assertEquals(passkey.keyId, status.get("rootKeySha256").asString());
			assertEquals(1, status.get("rootGeneration").asLong());

			var reset = mapper.createObjectNode();
			reset.set("enrollRoot", successor);
			reset.set("resetOperator",
					OperatorEnrollmentTest.resetRequest(passkey, store.clusterId(), 1, next.keyId, "rotation", ts));
			JsonNode replaced = json(
					fromThePage(port).body(mapper.writeValueAsString(reset)).post("/api/operator/reset"), 200);
			assertEquals(next.keyId, replaced.get("rootKeyId").asString());
			assertTrue(replaced.get("trusted").asBoolean());
			status = json(RestAssured.get("/api/operator/status"), 200);
			assertEquals(next.keyId, status.get("rootKeySha256").asString());
			assertEquals(2, status.get("rootGeneration").asLong());
			var resetEvent = store.pollEvents("enroll-a", 0, 100, null, null).stream()
					.filter(e -> OperatorEnrollment.RESET.equals(e.details().get("eventType"))).findFirst()
					.orElseThrow();
			assertEquals(next.keyId, ((java.util.Map<?, ?>) resetEvent.details().get("operator")).get("nextRootKeyId"));
		} finally {
			routes.useOsGate(OperatorOsGate.REFUSE);
			routes.useRateLimiter(null);
		}
	}
}
