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

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.nio.charset.StandardCharsets;
import java.util.List;
import java.util.concurrent.atomic.AtomicLong;
import java.util.Map;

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
import tools.jackson.databind.node.ObjectNode;

/** TT-12c §2.2.1, §2.4.2: the console's routes take a signed body, as the browser sends it. */
@QuarkusTest
@TestProfile(OperatorSignedRoutesTest.OwnServer.class)
class OperatorSignedRoutesTest {

	/** Its own data directory: this test enrolls a Creator key. */
	public static class OwnServer implements QuarkusTestProfile {
		/**
		 * A test must not bind :18089: the phone's TLS listener takes any free port on loopback,
		 * and the QR code gets its machines from the test.
		 */
		@Override
		public java.util.Map<String, String> getConfigOverrides() {
			return java.util.Map.of("tigerteam.operator-tls", "on", "tigerteam.lan-port", "0", "tigerteam.lan-bind",
					"127.0.0.1");
		}
	}

	@Inject
	OperatorLoopback loopback;
	@Inject
	TigerTeamStore store;
	@Inject
	ObjectMapper mapper;
	@Inject
	TigerTeamClusterService cluster;
	@Inject
	TigerTeamEventHub eventHub;
	@Inject
	OperatorRoutes routes;

	/** What the page and the phone sign as the current name. */
	private String nameId = "";

	private ObjectNode common(String keyId, String action, long now) {
		return OperatorTestKeys.common(keyId, action, now).put("nameId", nameId);
	}

	private RequestSpecification fromThePage(int port) {
		return RestAssured.given().header("Host", "localhost:" + port).header("Origin", "http://localhost:" + port)
				.header("Sec-Fetch-Site", "same-origin").contentType("application/json");
	}

	private JsonNode json(Response r, int status) {
		assertEquals(status, r.statusCode(), r::asString);
		return mapper.readTree(r.asString());
	}

	private ObjectNode message(Passkey key, String channel, String body) {
		ObjectNode c = common(key.keyId, "postMessage", System.currentTimeMillis());
		c.put("clusterId", store.clusterId());
		c.put("channel", channel);
		c.put("kind", "DIRECTIVE");
		c.put("subject", "");
		c.put("bodySha256", OperatorProofs.sha256Hex(body.getBytes(StandardCharsets.UTF_8)));
		c.put("replyToSeq", 0);
		c.put("broadcast", false);
		c.putArray("mentions");
		ObjectNode r = OperatorEnrollmentTest.signed(key, c);
		r.putObject("payload").put("body", body);
		return r;
	}

	/** #5355: the page loads its scripts, and the status has what every claim and an ALLOW sign. */
	@Test
	void theConsoleHasItsScriptsAndWhatItSigns() throws Exception {
		for (int i = 0; i < 100 && loopback.state() == OperatorLoopback.State.PENDING; i++)
			Thread.sleep(50);
		int port = RestAssured.port;
		var script = fromThePage(port).get("/operator-pairing.js");
		assertEquals(200, script.statusCode());
		assertTrue(script.contentType().startsWith("text/javascript"), script.contentType());
		assertEquals("nosniff", script.header("X-Content-Type-Options"));
		assertEquals("no-cache", script.header("Cache-Control"));
		assertEquals(200, fromThePage(port).get("/operator-notifications.js").statusCode());
		JsonNode status = json(fromThePage(port).get(OperatorRoutes.STATUS), 200);
		assertEquals(store.clusterId(), status.get("clusterId").asString());
		assertTrue(status.get("hubEpoch").isIntegralNumber());
		assertEquals(store.approvalEpoch(), status.get("hubEpoch").asLong());
	}

	@Test
	void theConsoleRoutesRunASignedBodyAndRefuseAnUnsignedOne() throws Exception {
		for (int i = 0; i < 100 && loopback.state() == OperatorLoopback.State.PENDING; i++)
			Thread.sleep(50);
		int port = RestAssured.port;
		String cluster = store.clusterId();
		store.createChannel("signed-a", "", "operator", "plan");
		var root = new Passkey("desk");
		root.origin = "http://localhost:" + port;
		long now = System.currentTimeMillis();
		var enroll = OperatorEnrollment.signed(OperatorEnrollmentTest.enrollRequest(root, cluster, 1, "", now),
				"request");
		var row = OperatorEnrollment.verifiedRoot(enroll, cluster, port, now, 1, "");
		store.enrollOperatorRoot(row, OperatorEnrollment.operatorProof(row.grantClaims(), enroll.proof()), conn -> {
		});

		String signed = mapper.writeValueAsString(message(root, "signed-a", "Signed hello"));
		// B1 (#5344): the body is the event, as for an unsigned post; the replay is in a header.
		var first = fromThePage(port).body(signed).post("/api/channels/signed-a/messages");
		JsonNode ok = json(first, 200);
		assertEquals("false", first.header(OperatorRoutes.REPLAYED_HEADER));
		assertEquals("Signed hello", ok.get("details").get("body").asString());
		assertEquals("MESSAGE_POSTED", ok.get("type").asString());
		var event = store.pollEvents("signed-a", 0, 100, null, null).getLast();
		assertNotNull(event.details().get(OperatorEventMatcher.PROOF));
		assertEquals("passkey", event.details().get(OperatorAuth.METHOD_FIELD));
		// A lost answer, sent again.
		var again = fromThePage(port).body(signed).post("/api/channels/signed-a/messages");
		assertEquals(ok.get("seq").asLong(), json(again, 200).get("seq").asLong());
		assertEquals("true", again.header(OperatorRoutes.REPLAYED_HEADER));

		// B2 (#5344): a stale name answers with the current nameId at the top.
		ObjectNode named = message(root, "signed-a", "Named");
		ObjectNode namedClaims = (ObjectNode) mapper
				.readTree(java.util.Base64.getUrlDecoder().decode(named.get("claims").asString()));
		namedClaims.put("nameId", "old-name");
		ObjectNode resigned = OperatorEnrollmentTest.signed(root, namedClaims);
		resigned.putObject("payload").put("body", "Named");
		JsonNode stale = json(
				fromThePage(port).body(mapper.writeValueAsString(resigned)).post("/api/channels/signed-a/messages"),
				409);
		assertEquals("stale_name", stale.get("code").asString());
		assertEquals("", stale.get("nameId").asString());

		// Signed for another channel than the route's.
		assertEquals("route_mismatch",
				json(fromThePage(port).body(mapper.writeValueAsString(message(root, "elsewhere", "Hi")))
						.post("/api/channels/signed-a/messages"), 400).get("code").asString());
		// Not from the console page.
		assertEquals("localhost_only", json(RestAssured.given().contentType("application/json").body(signed)
				.post("/api/channels/signed-a/messages"), 403).get("code").asString());

		// A device that is not there; the route needs the claims of revokeDevice.
		ObjectNode revoke = common(root.keyId, "revokeDevice", System.currentTimeMillis());
		revoke.put("clusterId", cluster);
		revoke.put("deviceId", "no-such-device");
		revoke.put("reason", "lost");
		assertEquals("unknown_device",
				json(fromThePage(port).body(mapper.writeValueAsString(OperatorEnrollmentTest.signed(root, revoke)))
						.post(OperatorRoutes.DEVICES_REVOKE), 404).get("code").asString());
		assertEquals("route_mismatch",
				json(fromThePage(port).body(signed).post(OperatorRoutes.DEVICES_REVOKE), 400).get("code").asString());

		// c1d-2: the path names the member, and the claims must name the same one.
		ObjectNode remove = common(root.keyId, "removeMember", System.currentTimeMillis());
		remove.put("clusterId", cluster);
		remove.put("channel", "signed-a");
		remove.put("agentId", "someone");
		remove.put("expectedAgentGuid", "");
		remove.put("reason", "");
		String removeBody = mapper.writeValueAsString(OperatorEnrollmentTest.signed(root, remove));
		assertEquals("route_mismatch",
				json(fromThePage(port).body(removeBody).post("/api/channels/signed-a/members/another/remove"), 400)
						.get("code").asString());
		assertEquals("bad_request",
				json(fromThePage(port).body(removeBody).post("/api/channels/signed-a/members/someone/remove"), 400)
						.get("code").asString());

		// c1d-2b: the task in the path is the one the claims name.
		ObjectNode update = common(root.keyId, "task.update", System.currentTimeMillis());
		update.put("clusterId", cluster);
		update.put("channel", "signed-a");
		update.put("taskId", "00000000-0000-4000-8000-000000000001");
		String updateBody = mapper.writeValueAsString(OperatorEnrollmentTest.signed(root, update));
		assertEquals("route_mismatch",
				json(fromThePage(port).body(updateBody)
						.post("/api/channels/signed-a/tasks/00000000-0000-4000-8000-000000000002"), 400).get("code")
						.asString());

		// c1d-3a: with a Creator key, a locked route takes only a signed body, and writes nothing.
		int before = json(fromThePage(port).get("/api/channels/signed-a/events?afterSeq=0&limit=500"), 200)
				.get("events").size();
		for (String[] route : new String[][] {{"/api/channels/signed-a/messages", "{\"body\":\"Unsigned hello\"}"},
				{"/api/channels/signed-a/tasks", "{\"name\":\"Unsigned\",\"description\":\"No\"}"},
				{"/api/channels/signed-a/coordinator", "{\"agentId\":\"someone\"}"},
				{"/api/channels", "{\"channel\":\"unsigned-b\"}"}, {"/api/history-copies/retry", "{\"file\":\"x\"}"},
				{"/api/machines/some-id/forget", "{}"},
				// Gemini B1 (#5515): a body the strict parser refuses is unsigned too, also where no event is written.
				{"/api/channels/signed-a/messages", "{\"body\":\"a\",\"body\":\"b\"}"},
				{"/api/machines/some-id/forget", "{\"a\":1,\"a\":2}"},
				{"/api/channels/signed-a/locks/force-release", "{\"name\":\"x\",\"name\":\"y\"}"},
				{"/api/history-copies/retry", "{\"file\":\"x\",\"file\":\"y\"}"}})
			assertEquals(OperatorRoutes.SIGNATURE_REQUIRED,
					json(fromThePage(port).body(route[1]).post(route[0]), 401).get("code").asString(), route[0]);
		assertEquals(OperatorRoutes.SIGNATURE_REQUIRED, json(
				fromThePage(port).body("{\"mode\":\"OPERATOR_ONLY\"}").put("/api/channels/signed-a/approval-policy"),
				401).get("code").asString());
		assertEquals(before, json(fromThePage(port).get("/api/channels/signed-a/events?afterSeq=0&limit=500"), 200)
				.get("events").size());
		// What only reads stays open (#5434).
		assertNotEquals(401, fromThePage(port).body("{\"name\":\"Look\",\"description\":\"Only a look\"}")
				.post("/api/channels/signed-a/tasks/preview").statusCode());
		// #5368: the devices, the names to come, and the machines.
		JsonNode devices = json(fromThePage(port).get("/api/operator/devices"), 200);
		assertEquals(1, devices.get("keys").size());
		assertTrue(devices.get("names").isArray());
		assertTrue(devices.get("machines").isArray());

		signedTasksThroughTheServer(port, root);
		theOperatorTakesAName(port, root);
		pairASecondBrowser(port, root);
		var phone = pairAPhone(port, root);
		thePhoneUsesItsKeysOverTls(port, root, phone);
	}

	/**
	 * #5632: through the real beans, where the store is a CDI proxy, a signed task with a subject
	 * and requirements is created and changed. The dispatcher's unit tests use the store itself.
	 */
	private void signedTasksThroughTheServer(int port, Passkey root) throws Exception {
		String history = json(fromThePage(port).get("/api/channels/signed-a/tasks"), 200).get("taskHistoryId")
				.asString();
		ObjectNode c = common(root.keyId, "task.create", System.currentTimeMillis());
		c.put("clusterId", store.clusterId());
		c.put("channel", "signed-a");
		c.put("name", "Build");
		c.put("descriptionSha256", OperatorProofs.sha256Hex("Do Build".getBytes(StandardCharsets.UTF_8)));
		c.put("kind", "WORK");
		c.putObject("subject");
		c.put("assignee", "");
		c.putObject("requirements").put("os", "Linux");
		c.putArray("dependsOn");
		c.put("sourceEventSeq", 0);
		c.put("taskHistoryId", history);
		ObjectNode create = OperatorEnrollmentTest.signed(root, c);
		create.putObject("payload").put("description", "Do Build");
		JsonNode task = json(
				fromThePage(port).body(mapper.writeValueAsString(create)).post("/api/channels/signed-a/tasks"), 200)
				.get("task");
		assertEquals("Build", task.get("name").asString());
		assertEquals("Linux", task.get("requirements").get("os").asString());
		String taskId = task.get("taskId").asString();
		ObjectNode u = common(root.keyId, "task.update", System.currentTimeMillis());
		u.put("clusterId", store.clusterId());
		u.put("channel", "signed-a");
		u.put("taskId", taskId);
		u.put("expectedRevision", task.get("revision").asLong());
		u.put("taskHistoryId", history);
		u.putNull("assignee");
		u.putObject("requirements").put("os", "macOS");
		u.put("reason", "");
		u.put("operation", "EDIT");
		u.put("name", "");
		u.put("descriptionSha256", "");
		u.put("kind", "");
		u.putObject("subject");
		u.putNull("dependsOn");
		u.put("sourceEventSeq", 0);
		u.put("selected", taskId);
		JsonNode edited = json(fromThePage(port).body(mapper.writeValueAsString(OperatorEnrollmentTest.signed(root, u)))
				.post("/api/channels/signed-a/tasks/" + taskId), 200).get("task");
		assertEquals("macOS", edited.get("requirements").get("os").asString(), edited::toString);
	}

	/**
	 * TT-12d: the name is set through the route, and everything after this runs with it. The page
	 * reads events as this node checked them, with the proof.
	 */
	private void theOperatorTakesAName(int port, Passkey root) throws Exception {
		assertTrue(json(fromThePage(port).get(OperatorRoutes.STATUS), 200).get("currentName").isNull());
		assertEquals("bad_request", json(fromThePage(port).body("{\"name\":\"Eve\"}").post(OperatorRoutes.NAME), 400)
				.get("code").asString());
		store.joinChannel("signed-a", "taken", "Taken", "codex", "", "", null, true, "", "node", false);
		ObjectNode c = common(root.keyId, "setOperatorName", System.currentTimeMillis());
		c.put("clusterId", store.clusterId());
		c.put("gen", 1);
		c.put("name", "Marcus");
		c.put("alias", "taken");
		JsonNode taken = json(fromThePage(port).body(mapper.writeValueAsString(OperatorEnrollmentTest.signed(root, c)))
				.post(OperatorRoutes.NAME), 409);
		assertEquals("name_taken", taken.get("code").asString());
		assertEquals("taken", taken.get("conflicts").get(0).get("agentId").asString());
		assertEquals("signed-a", taken.get("conflicts").get(0).get("channel").asString());
		c.put("alias", "marcus");
		c.put("requestId", java.util.UUID.randomUUID().toString());
		JsonNode set = json(fromThePage(port).body(mapper.writeValueAsString(OperatorEnrollmentTest.signed(root, c)))
				.post(OperatorRoutes.NAME), 200);
		assertEquals("Marcus", set.get("name").asString());
		// The answer names the current one at the top, and the page signs again.
		JsonNode stale = json(fromThePage(port).body(mapper.writeValueAsString(message(root, "signed-a", "Hi")))
				.post("/api/channels/signed-a/messages"), 409);
		assertEquals("stale_name", stale.get("code").asString());
		ObjectNode retry = common(root.keyId, "retryCarryOver", System.currentTimeMillis());
		retry.put("clusterId", store.clusterId());
		retry.put("file", "x");
		JsonNode local = json(
				fromThePage(port).body(mapper.writeValueAsString(OperatorEnrollmentTest.signed(root, retry)))
						.post("/api/history-copies/retry"),
				409);
		nameId = set.get("nameId").asString();
		assertEquals(nameId, stale.get("nameId").asString());
		assertEquals(nameId, local.get("nameId").asString());
		JsonNode current = json(fromThePage(port).get(OperatorRoutes.STATUS), 200).get("currentName");
		assertEquals("{\"nameId\":\"" + nameId + "\",\"gen\":1,\"name\":\"Marcus\",\"alias\":\"marcus\"}",
				current.toString());
		JsonNode row = json(fromThePage(port).get(OperatorRoutes.DEVICES), 200).get("names").get(0);
		assertEquals(nameId, row.get("nameId").asString());
		assertTrue(row.get("claims").isString() && row.get("proof").isString(), row::toString);

		JsonNode posted = json(fromThePage(port).body(mapper.writeValueAsString(message(root, "signed-a", "Named")))
				.post("/api/channels/signed-a/messages"), 200);
		long seq = posted.get("seq").asLong();
		isMarcus(posted);
		String channel = "/api/channels/signed-a";
		isMarcus(SignedClusterNodes.event(json(fromThePage(port).get(channel), 200).get("recentEvents"), seq));
		assertEquals("Marcus", json(fromThePage(port).get(channel), 200).get("operatorName").asString());
		isMarcus(json(fromThePage(port).get(channel + "/events?limit=1&afterSeq=" + (seq - 1)), 200).get("events")
				.get(0));
		isMarcus(json(fromThePage(port).get(channel + "/events?limit=1&beforeSeq=" + (seq + 1)), 200).get("events")
				.get(0));
		ObjectNode reply = message(root, "signed-a", "Reply");
		ObjectNode rc = (ObjectNode) mapper
				.readTree(OperatorProofs.b64uDecode(reply.get("claims").asString(), "claims"));
		rc.put("replyToSeq", seq);
		reply = OperatorEnrollmentTest.signed(root, rc);
		reply.putObject("payload").put("body", "Reply");
		json(fromThePage(port).body(mapper.writeValueAsString(reply)).post(channel + "/messages"), 200);
		JsonNode thread = json(fromThePage(port).get(channel + "/threads/" + seq), 200);
		isMarcus(thread.get("root"));
		isMarcus(thread.get("replies").get(0));
	}

	private static void isMarcus(JsonNode event) {
		JsonNode d = event.get("details");
		assertEquals("verified", d.path("operatorVerification").asString(null), event::toString);
		assertEquals("Marcus", d.path("operatorName").asString(null));
		assertTrue(d.path("operatorProof").has("claims"), event::toString);
	}

	/** The phone after its pairing: its SIGN key, and the device that holds it. */
	private record PairedPhone(java.security.KeyPair sign, String signKeyId, String deviceId) {
	}

	private RequestSpecification overTls() {
		int tls = cluster.operatorTlsPort();
		assertTrue(tls > 0, "The operator TLS listener runs");
		return RestAssured.given().baseUri("https://127.0.0.1").port(tls).relaxedHTTPSValidation();
	}

	private ObjectNode p256(PairedPhone phone, byte[] claims) {
		return mapper.createObjectNode().put("v", 1).put("type", "p256").put("sig", OperatorProofs
				.b64u(OperatorTestKeys.sign("SHA256withECDSA", phone.sign(), OperatorProofs.claimsInput(claims))));
	}

	/** A read signed as the phone signs it: the proof as raw JSON (#5558). */
	private RequestSpecification phoneRead(PairedPhone phone, String method, String path) throws Exception {
		ObjectNode c = mapper.createObjectNode();
		c.put("v", 1);
		c.put("clusterId", store.clusterId());
		c.put("keyId", phone.signKeyId());
		c.put("ts", System.currentTimeMillis());
		c.put("nonce", OperatorProofs.b64u(new java.security.SecureRandom().generateSeed(16)));
		c.put("action", "read");
		c.put("method", method);
		c.put("path", path);
		byte[] bytes = OperatorTestKeys.bytes(c);
		return overTls().header(OperatorRoutes.CLAIMS_HEADER, OperatorProofs.b64u(bytes))
				.header(OperatorRoutes.PROOF_HEADER, mapper.writeValueAsString(p256(phone, bytes)));
	}

	/**
	 * c1d-3c-2 (#5558 item 3): on the TLS listener a paired phone reads and writes with its own
	 * keys, nothing unsigned runs, the console's own routes are not there, and a revoked phone's
	 * stream ends.
	 */
	private void thePhoneUsesItsKeysOverTls(int port, Passkey root, PairedPhone phone) throws Exception {
		// Reads: each signed for its method and path, and only once.
		assertEquals(OperatorRoutes.SIGNATURE_REQUIRED,
				json(overTls().get(OperatorRoutes.STATUS), 401).get("code").asString());
		var status = phoneRead(phone, "GET", OperatorRoutes.STATUS);
		assertEquals(store.clusterId(), json(status.get(OperatorRoutes.STATUS), 200).get("clusterId").asString());
		assertEquals("read_replayed", json(status.get(OperatorRoutes.STATUS), 409).get("code").asString());
		// Gemini B1: an address outside the filter is refused before anything else, and so is a web page.
		cluster.useOperatorPeerForTests(peer -> "8.8.8.8");
		try {
			assertEquals("forbidden_source",
					json(phoneRead(phone, "GET", OperatorRoutes.STATUS).get(OperatorRoutes.STATUS), 403).get("code")
							.asString());
			assertEquals("forbidden_source",
					json(overTls().contentType("application/json").body("{}").post("/api/channels"), 403).get("code")
							.asString());
		} finally {
			cluster.useOperatorPeerForTests(null);
		}
		assertEquals("forbidden_origin", json(phoneRead(phone, "GET", OperatorRoutes.STATUS)
				.header("Origin", "https://example.com").get(OperatorRoutes.STATUS), 403).get("code").asString());
		assertEquals("forbidden_origin", json(phoneRead(phone, "GET", OperatorRoutes.STATUS)
				.header("Sec-Fetch-Site", "cross-site").get(OperatorRoutes.STATUS), 403).get("code").asString());
		// #5647: hello names the Creator key that the phone paired with.
		var hello = json(overTls().get("/api/operator/hello?nonce=phone-hello-0123456789"), 200);
		assertTrue(hello.get("operatorEnrolled").asBoolean(), hello::toString);
		assertEquals(root.keyId, hello.get("rootKeySha256").asString());
		// #5647: before the console knows its port, a signed read is asked again, not failed.
		var real = io.quarkus.arc.ClientProxy.unwrap(loopback);
		var portField = OperatorLoopback.class.getDeclaredField("port");
		portField.setAccessible(true);
		int was = portField.getInt(real);
		portField.setInt(real, 0);
		try {
			var early = phoneRead(phone, "GET", OperatorRoutes.STATUS).get(OperatorRoutes.STATUS);
			assertEquals(503, early.statusCode(), early.asString());
			assertEquals("1", early.header("Retry-After"));
			assertEquals("not_ready", mapper.readTree(early.asString()).get("code").asString());
		} finally {
			portField.setInt(real, was);
		}
		// The path with its query, as the client sends it.
		String path = "/api/channels/signed-a/events?afterSeq=0&limit=5";
		assertEquals("signed-a", json(phoneRead(phone, "GET", path).get(path), 200).get("channel").asString());
		assertEquals("route_mismatch",
				json(phoneRead(phone, "GET", path).get("/api/channels/signed-a/events"), 400).get("code").asString());
		assertEquals("route_mismatch",
				json(phoneRead(phone, "GET", "/api/channels").get("/api/agents"), 400).get("code").asString());
		assertTrue(json(phoneRead(phone, "GET", "/api/channels").get("/api/channels"), 200).get("channels").isArray());
		assertTrue(json(phoneRead(phone, "GET", OperatorRoutes.DEVICES).get(OperatorRoutes.DEVICES), 200).get("keys")
				.findValues("deviceId").stream().anyMatch(d -> d.asString().equals(phone.deviceId())));
		// The task preview reads, so it is signed in its headers too.
		String preview = "/api/channels/signed-a/tasks/preview";
		assertEquals(401, overTls().contentType("application/json").body("{}").post(preview).statusCode());
		assertNotEquals(401, phoneRead(phone, "POST", preview).contentType("application/json")
				.body("{\"name\":\"Look\",\"description\":\"Only a look\"}").post(preview).statusCode());

		// Writes: only a signed body, and without the console page's headers.
		int before = json(fromThePage(port).get("/api/channels/signed-a/events?afterSeq=0&limit=500"), 200)
				.get("events").size();
		for (String[] route : new String[][] {{"/api/channels/signed-a/messages", "{\"body\":\"Unsigned\"}"},
				{"/api/machines/some-id/forget", "{}"}, {"/api/channels", "{\"channel\":\"unsigned-c\"}"},
				{OperatorRoutes.DEVICES_REVOKE, "{\"deviceId\":\"x\"}"}, {OperatorRoutes.NAME, "{\"name\":\"Eve\"}"}})
			assertEquals(OperatorRoutes.SIGNATURE_REQUIRED,
					json(overTls().contentType("application/json").body(route[1]).post(route[0]), 401).get("code")
							.asString(),
					route[0]);
		assertEquals(415,
				overTls().contentType("text/plain").body("{}").post("/api/channels/signed-a/messages").statusCode());
		// The gate in front of the routes covers the name as well.
		assertEquals(415, overTls().contentType("text/plain").body("{}").post(OperatorRoutes.NAME).statusCode());
		ObjectNode c = common(phone.signKeyId(), "postMessage", System.currentTimeMillis());
		c.put("clusterId", store.clusterId());
		c.put("channel", "signed-a");
		c.put("kind", "DIRECTIVE");
		c.put("subject", "");
		c.put("bodySha256", OperatorProofs.sha256Hex("From the phone".getBytes(StandardCharsets.UTF_8)));
		c.put("replyToSeq", 0);
		c.put("broadcast", false);
		c.putArray("mentions");
		byte[] bytes = OperatorTestKeys.bytes(c);
		ObjectNode request = mapper.createObjectNode().put("claims", OperatorProofs.b64u(bytes));
		request.set("proof", p256(phone, bytes));
		request.putObject("payload").put("body", "From the phone");
		JsonNode posted = json(overTls().contentType("application/json").body(mapper.writeValueAsString(request))
				.post("/api/channels/signed-a/messages"), 200);
		assertEquals("From the phone", posted.get("details").get("body").asString());
		isMarcus(posted);
		assertEquals(nameId, json(phoneRead(phone, "GET", OperatorRoutes.DEVICES).get(OperatorRoutes.DEVICES), 200)
				.get("names").get(0).get("nameId").asString());
		// Its everyday key is not enough for the name.
		ObjectNode rename = common(phone.signKeyId(), "setOperatorName", System.currentTimeMillis());
		rename.put("clusterId", store.clusterId());
		rename.put("gen", 2);
		rename.put("name", "Boss");
		rename.put("alias", "");
		byte[] renameBytes = OperatorTestKeys.bytes(rename);
		ObjectNode renameRequest = mapper.createObjectNode().put("claims", OperatorProofs.b64u(renameBytes));
		renameRequest.set("proof", p256(phone, renameBytes));
		assertEquals("insufficient_level", json(overTls().contentType("application/json")
				.body(mapper.writeValueAsString(renameRequest)).post(OperatorRoutes.NAME), 403).get("code").asString());
		assertEquals(before + 1, json(fromThePage(port).get("/api/channels/signed-a/events?afterSeq=0&limit=500"), 200)
				.get("events").size());

		// The console's own routes are on loopback only.
		for (String[] route : new String[][] {{"GET", "/"}, {"GET", "/operator-pairing.js"},
				{"POST", OperatorRoutes.ENROLL}, {"POST", OperatorRoutes.RESET}, {"POST", OperatorRoutes.PAIR_START},
				{"POST", OperatorRoutes.PAIR_CONFIRM}, {"POST", OperatorRoutes.PASSKEY_REQUEST},
				{"POST", "/api/history-copies/retry"}})
			assertEquals(404,
					overTls().contentType("application/json").body("{}").request(route[0], route[1]).statusCode(),
					route[1]);
		String pairStatus = "/api/operator/pair/abc";
		assertEquals(404, phoneRead(phone, "GET", pairStatus).get(pairStatus).statusCode());

		// A stream that the phone opened ends when its device is revoked.
		int streamsBefore = eventHub.sseSubscriberCount();
		var stream = java.util.concurrent.CompletableFuture.supplyAsync(() -> {
			try {
				return phoneRead(phone, "GET", "/api/events/stream").get("/api/events/stream");
			} catch (Exception e) {
				throw new IllegalStateException(e);
			}
		});
		// T-131: revoke only once the stream is subscribed, however long this machine takes to get there.
		long subscribed = System.currentTimeMillis() + 30_000;
		while (eventHub.sseSubscriberCount() <= streamsBefore && !stream.isDone()
				&& System.currentTimeMillis() < subscribed)
			Thread.sleep(20);
		assertFalse(stream.isDone(), () -> "The stream ended before it was subscribed: " + stream.join().asString());
		assertTrue(eventHub.sseSubscriberCount() > streamsBefore, "The stream is subscribed");
		ObjectNode again = common(root.keyId, "setOperatorName", System.currentTimeMillis());
		again.put("clusterId", store.clusterId());
		again.put("gen", 2);
		again.put("name", "Marcus");
		again.put("alias", "");
		nameId = json(fromThePage(port).body(mapper.writeValueAsString(OperatorEnrollmentTest.signed(root, again)))
				.post(OperatorRoutes.NAME), 200).get("nameId").asString();
		json(fromThePage(port).body(mapper.writeValueAsString(message(root, "signed-a", "On the stream")))
				.post("/api/channels/signed-a/messages"), 200);
		ObjectNode revoke = common(root.keyId, "revokeDevice", System.currentTimeMillis());
		revoke.put("clusterId", store.clusterId());
		revoke.put("deviceId", phone.deviceId());
		revoke.put("reason", "lost");
		json(fromThePage(port).body(mapper.writeValueAsString(OperatorEnrollmentTest.signed(root, revoke)))
				.post(OperatorRoutes.DEVICES_REVOKE), 200);
		var ended = stream.get(30, java.util.concurrent.TimeUnit.SECONDS);
		assertEquals(200, ended.statusCode());
		assertTrue(ended.asString().contains(": connected"), ended::asString);
		// claude-windows #5716: its subscription goes with it, even while the connection stays open.
		long until = System.currentTimeMillis() + 5_000;
		while (eventHub.sseSubscriberCount() > streamsBefore && System.currentTimeMillis() < until)
			Thread.sleep(50);
		assertEquals(streamsBefore, eventHub.sseSubscriberCount(), "The ended stream is unsubscribed");
		var live = ended.asString().lines().filter(l -> l.startsWith("data: ") && l.contains("operatorProof"))
				.map(l -> mapper.readTree(l.substring(6))).toList();
		assertTrue(live.size() >= 2, ended::asString);
		live.forEach(OperatorSignedRoutesTest::isMarcus);
		assertTrue(
				live.stream()
						.anyMatch(e -> e.path("channel").asString().equals("signed-a")
								&& e.get("details").path("eventType").asString("").equals("OPERATOR_NAME_UPDATED")),
				ended::asString);
		// T-132: the stream hears of its own end before it closes.
		assertTrue(
				live.stream().anyMatch(
						e -> e.get("details").path("eventType").asString("").equals(TigerTeamStore.DEVICE_REVOKED)),
				ended::asString);
		// And the revoked key reads nothing more.
		assertNotEquals(200, phoneRead(phone, "GET", OperatorRoutes.STATUS).get(OperatorRoutes.STATUS).statusCode());
	}

	private String[] signedRead(Passkey key, String path) throws Exception {
		ObjectNode c = mapper.createObjectNode();
		c.put("v", 1);
		c.put("clusterId", store.clusterId());
		c.put("keyId", key.keyId);
		c.put("ts", System.currentTimeMillis());
		c.put("nonce", OperatorProofs.b64u(new java.security.SecureRandom().generateSeed(16)));
		c.put("action", "read");
		c.put("method", "GET");
		c.put("path", path);
		byte[] bytes = OperatorTestKeys.bytes(c);
		return new String[] {OperatorProofs.b64u(bytes), OperatorProofs
				.b64u(mapper.writeValueAsString(key.proveClaims(bytes)).getBytes(StandardCharsets.UTF_8))};
	}

	private JsonNode pairStatus(int port, Passkey key, String pairId) throws Exception {
		String path = "/api/operator/pair/" + pairId;
		var h = signedRead(key, path);
		return json(fromThePage(port).header("X-TigerTeam-Operator-Claims", h[0])
				.header("X-TigerTeam-Operator-Proof", h[1]).get(path), 200);
	}

	private Map<String, Object> phone(String op, ObjectNode body) throws Exception {
		return cluster.operatorPairPhone(op, mapper.writeValueAsString(body));
	}

	/**
	 * TT-12e (c1d-3c-1): the console starts and confirms, and the phone claims, reveals and polls.
	 */
	private PairedPhone pairAPhone(int port, Passkey root) throws Exception {
		cluster.usePairingVoters(() -> List.of(OperatorCommandDispatcherTest.phoneReachableVoter()));
		try {
			int before = json(fromThePage(port).get("/api/operator/devices"), 200).get("keys").size();
			ObjectNode s = common(root.keyId, "pairStart", System.currentTimeMillis());
			s.put("clusterId", store.clusterId());
			s.put("channel", "");
			var startResponse = fromThePage(port)
					.body(mapper.writeValueAsString(OperatorEnrollmentTest.signed(root, s)))
					.post(OperatorRoutes.PAIR_START);
			JsonNode started = json(startResponse, 200);
			assertEquals("no-store", startResponse.header("Cache-Control"));
			String pairId = started.get("pairId").asString();
			var invitation = OperatorPairingCodec.Invitation.parse(started.get("qrText").asString());
			assertEquals(pairId, invitation.pairId());
			// Unsigned, the console learns nothing of the pairing.
			assertEquals(401, fromThePage(port).get("/api/operator/pair/" + pairId).statusCode());
			assertEquals("WAITING", pairStatus(port, root, pairId).get("state").asString());

			var sign = OperatorCommandDispatcherTest.QrPhone.ecKeys();
			var approve = OperatorCommandDispatcherTest.QrPhone.ecKeys();
			byte[] nonce = new java.security.SecureRandom().generateSeed(32);
			var claim = new OperatorPairingCodec.Claim(invitation.clusterId(), pairId,
					OperatorCommandDispatcherTest.QrPhone.point(sign),
					OperatorCommandDispatcherTest.QrPhone.point(approve), "Test iPhone",
					OperatorPairingCodec.commit(nonce));
			ObjectNode claimBody = mapper.createObjectNode().put("pairId", pairId)
					.put("signKey", OperatorProofs.b64u(claim.signKey()))
					.put("approveKey", OperatorProofs.b64u(claim.approveKey())).put("deviceName", claim.deviceName())
					.put("commit", OperatorProofs.b64u(claim.commit()))
					.put("mac", OperatorProofs.b64u(claim.mac(invitation.secret())));
			// A field more or a wrong MAC: refused.
			assertEquals(400, phone("claim", claimBody.deepCopy().put("extra", "x")).get("status"));
			assertEquals(403,
					phone("claim", claimBody.deepCopy().put("mac", OperatorProofs.b64u(new byte[32]))).get("status"));
			var claimed = phone("claim", claimBody);
			assertEquals(Boolean.TRUE, claimed.get("ok"), claimed::toString);
			var result = (Map<?, ?>) claimed.get("result");
			byte[] serverNonce = OperatorProofs.b64uDecode((String) result.get("serverNonce"), "serverNonce");
			byte[] input = OperatorPairingCodec.possessionInput(claim.transcript(serverNonce, nonce));
			var revealed = phone("reveal",
					mapper.createObjectNode().put("pairId", pairId).put("phoneNonce", OperatorProofs.b64u(nonce))
							.put("signKeySignature",
									OperatorProofs.b64u(OperatorCommandDispatcherTest.QrPhone.ecSign(sign, input)))
							.put("approveKeySignature",
									OperatorProofs.b64u(OperatorCommandDispatcherTest.QrPhone.ecSign(approve, input))));
			assertEquals(Map.of("ok", true), revealed.get("result"), revealed::toString);

			JsonNode comparing = pairStatus(port, root, pairId);
			assertEquals("COMPARING", comparing.get("state").asString());
			assertEquals(OperatorPairingCodec.code(claim.transcript(serverNonce, nonce)),
					comparing.get("code").asString());
			JsonNode device = comparing.get("device");
			assertEquals(result.get("deviceId"), device.get("deviceId").asString());
			ObjectNode c = common(root.keyId, "pairDevice", System.currentTimeMillis());
			c.put("clusterId", store.clusterId());
			c.put("pairId", pairId);
			c.put("transcript", device.get("transcript").asString());
			c.put("deviceId", device.get("deviceId").asString());
			c.put("deviceName", device.get("deviceName").asString());
			c.set("keys", device.get("keys"));
			JsonNode paired = json(
					fromThePage(port).body(mapper.writeValueAsString(OperatorEnrollmentTest.signed(root, c)))
							.post(OperatorRoutes.PAIR_CONFIRM),
					200);
			assertEquals(2, paired.get("keyIds").size());
			assertEquals("PAIRED", pairStatus(port, root, pairId).get("state").asString());

			// The phone's result: exactly the bytes under the MAC, with its two keys.
			ObjectNode poll = mapper.createObjectNode().put("pairId", pairId).put("mac",
					OperatorProofs.b64u(OperatorPairingCodec.pollMac(invitation.secret(), pairId)));
			var answer = phone("result", poll);
			byte[] bytes = OperatorProofs.b64uDecode((String) answer.get("body"), "body");
			assertArrayEquals(OperatorPairingCodec.resultMac(invitation.secret(), pairId, bytes),
					OperatorProofs.b64uDecode((String) answer.get("mac"), "mac"));
			JsonNode body = mapper.readTree(bytes);
			assertEquals("PAIRED", body.get("state").asString());
			var keyIds = new java.util.ArrayList<String>();
			body.get("keys").forEach(k -> keyIds.add(k.get("keyId").asString()));
			assertTrue(keyIds.contains(paired.get("keyIds").get(0).asString())
					&& keyIds.contains(paired.get("keyIds").get(1).asString()), body::toString);
			assertTrue(body.get("machines").isArray());
			assertEquals(nameId, body.get("names").get(0).get("nameId").asString());
			assertEquals(403,
					phone("result", poll.deepCopy().put("mac", OperatorProofs.b64u(new byte[32]))).get("status"));
			assertEquals(before + 2, json(fromThePage(port).get("/api/operator/devices"), 200).get("keys").size());
			// The phone's routes are served only on the TLS listener, never on loopback.
			assertNotEquals(200, fromThePage(port).body(mapper.writeValueAsString(poll))
					.post("/api/operator/pair/result").statusCode());
			// Over TLS, the answer is the raw body, with its MAC in a header.
			var overTls = overTls().contentType("application/json").body(mapper.writeValueAsString(poll))
					.post("/api/operator/pair/result");
			assertEquals(200, overTls.statusCode(), overTls::asString);
			byte[] raw = overTls.asByteArray();
			assertArrayEquals(OperatorPairingCodec.resultMac(invitation.secret(), pairId, raw), OperatorProofs
					.b64uDecode(overTls.header(TigerTeamClusterService.PAIR_MAC_HEADER), "X-TigerTeam-Pair-Mac"));
			assertEquals("PAIRED", mapper.readTree(raw).get("state").asString());
			String signKeyId = null;
			for (JsonNode k : device.get("keys"))
				if ("SIGN".equals(k.get("level").asString()))
					signKeyId = k.get("keyId").asString();
			assertNotNull(signKeyId);
			return new PairedPhone(sign, signKeyId, device.get("deviceId").asString());
		} finally {
			cluster.usePairingVoters(null);
		}
	}

	/**
	 * c1d-3b (§2.3.4): a second browser asks with its own passkey, and the first adds or denies it.
	 */
	private void pairASecondBrowser(int port, Passkey root) throws Exception {
		String cluster = store.clusterId();
		var backup = new Passkey("backup");
		ObjectNode body = passkeyRequest(port, cluster, backup, "pair-backup-request");
		// Another name than the one signed: refused, and nothing waits.
		ObjectNode forged = body.deepCopy();
		forged.put("deviceName", "Not mine");
		assertEquals("bad_proof",
				json(fromThePage(port).body(mapper.writeValueAsString(forged)).post(OperatorRoutes.PASSKEY_REQUEST),
						403).get("code").asString());
		assertTrue(json(fromThePage(port).get(OperatorRoutes.STATUS), 200).path("pendingPasskeyRequest").isNull());
		// T-122: a field the contract does not name is refused, at the top and inside the key.
		ObjectNode extra = body.deepCopy();
		extra.put("additionalField", "x");
		ObjectNode extraKey = body.deepCopy();
		((ObjectNode) extraKey.get("key")).put("additionalField", "x");
		for (ObjectNode shape : List.of(extra, extraKey)) {
			assertEquals("bad_request",
					json(fromThePage(port).body(mapper.writeValueAsString(shape)).post(OperatorRoutes.PASSKEY_REQUEST),
							400).get("code").asString());
			assertTrue(json(fromThePage(port).get(OperatorRoutes.STATUS), 200).path("pendingPasskeyRequest").isNull());
		}

		JsonNode pending = json(
				fromThePage(port).body(mapper.writeValueAsString(body)).post(OperatorRoutes.PASSKEY_REQUEST), 200);
		assertEquals("pair-backup-request", pending.get("requestId").asString());
		JsonNode status = json(fromThePage(port).get(OperatorRoutes.STATUS), 200);
		assertEquals("pair-backup-request", status.path("pendingPasskeyRequest").path("requestId").asString(null),
				status::toString);
		// They match: a fresh touch of the first passkey adds the new one.
		ObjectNode c = common(root.keyId, "pairDevice", System.currentTimeMillis());
		c.put("clusterId", cluster);
		c.put("pairId", "pair-backup-request");
		c.put("transcript", pending.get("transcriptHex").asString());
		c.put("deviceId", backup.deviceId);
		c.put("deviceName", backup.deviceName);
		c.putArray("keys").add(backup.keyObject(OperatorKeys.LEVEL_APPROVE));
		String confirm = mapper.writeValueAsString(OperatorEnrollmentTest.signed(root, c));
		ObjectNode cancelClaims = common(root.keyId, "pairCancel", System.currentTimeMillis());
		cancelClaims.put("clusterId", cluster);
		cancelClaims.put("pairId", "pair-backup-request");
		String cancel = mapper.writeValueAsString(OperatorEnrollmentTest.signed(root, cancelClaims));
		// T-124: start, confirm and cancel share the console pairing quota. Spent, each is refused
		// before it is read, and the request still waits.
		AtomicLong clock = new AtomicLong(1_000_000_000L);
		var limiter = new OperatorRateLimiter(clock::get);
		routes.useRateLimiter(limiter);
		try {
			for (int i = 0; i < 100
					&& limiter.tryAcquire(OperatorRateLimiter.Limit.PAIR_CONSOLE, "127.0.0.1") == 0; i++)
				;
			for (var route : List.of(Map.entry(OperatorRoutes.PAIR_CONFIRM, confirm),
					Map.entry(OperatorRoutes.PAIR_CANCEL, cancel), Map.entry(OperatorRoutes.PAIR_START, "{}"))) {
				Response limited = fromThePage(port).body(route.getValue()).post(route.getKey());
				assertEquals("rate_limited", json(limited, 429).get("code").asString(), route.getKey());
				assertTrue(Long.parseLong(limited.getHeader("Retry-After")) > 0, route.getKey());
				assertEquals("no-store", limited.getHeader("Cache-Control"), route.getKey());
				assertEquals("pair-backup-request", json(fromThePage(port).get(OperatorRoutes.STATUS), 200)
						.path("pendingPasskeyRequest").path("requestId").asString(null), route.getKey());
			}
			assertEquals(1, json(fromThePage(port).get("/api/operator/devices"), 200).get("keys").size());
		} finally {
			routes.useRateLimiter(null);
		}
		JsonNode paired = json(fromThePage(port).body(confirm).post(OperatorRoutes.PAIR_CONFIRM), 200);
		assertEquals(backup.keyId, paired.get("keyIds").get(0).asString());
		assertEquals(2, json(fromThePage(port).get("/api/operator/devices"), 200).get("keys").size());
		assertTrue(json(fromThePage(port).get(OperatorRoutes.STATUS), 200).path("pendingPasskeyRequest").isNull());
		// Unsigned, the confirm route takes nothing.
		assertNotEquals(200,
				fromThePage(port).body("{\"pairId\":\"pair-backup\"}").post(OperatorRoutes.PAIR_CONFIRM).statusCode());

		// Deny, signed by the new passkey.
		passkeyRequest(port, cluster, new Passkey("stranger"), "pair-stranger-request");
		ObjectNode d = common(backup.keyId, "pairCancel", System.currentTimeMillis());
		d.put("clusterId", cluster);
		d.put("pairId", "pair-stranger-request");
		JsonNode denied = json(
				fromThePage(port).body(mapper.writeValueAsString(OperatorEnrollmentTest.signed(backup, d)))
						.post(OperatorRoutes.PAIR_CANCEL),
				200);
		assertTrue(denied.get("cancelled").asBoolean());
		assertTrue(json(fromThePage(port).get(OperatorRoutes.STATUS), 200).path("pendingPasskeyRequest").isNull());
		assertEquals(2, json(fromThePage(port).get("/api/operator/devices"), 200).get("keys").size());
	}

	/**
	 * @return the body of the request, which the new passkey signed
	 */
	private ObjectNode passkeyRequest(int port, String cluster, Passkey p, String requestId) throws Exception {
		p.origin = "http://localhost:" + port;
		var key = new OperatorPasskeyPairingService.Key(p.keyId, OperatorProofs.KEY_WEBAUTHN_ES256,
				OperatorKeys.LEVEL_APPROVE, p.spki, p.credentialId, "localhost");
		var request = new OperatorPasskeyPairingService.Request(requestId, p.deviceId, p.deviceName, key);
		ObjectNode body = mapper.valueToTree(request);
		body.set("possessionProof", p.assertion(OperatorPasskeyPairingService.signedInput(cluster, request)));
		if (requestId.equals("pair-stranger-request"))
			json(fromThePage(port).body(mapper.writeValueAsString(body)).post(OperatorRoutes.PASSKEY_REQUEST), 200);
		return body;
	}
}
