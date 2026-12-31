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

import java.lang.reflect.Proxy;
import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.Map;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import io.quarkiverse.mcp.server.McpConnection;
import io.quarkiverse.mcp.server.ToolCallException;
import io.quarkus.test.junit.QuarkusTest;
import io.restassured.RestAssured;
import io.restassured.http.ContentType;
import io.restassured.response.Response;
import io.restassured.specification.RequestSpecification;
import jakarta.inject.Inject;
import se.hirt.mcp.tigerteam.TigerTeamModel.ApprovalRecord;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.ObjectMapper;

import static org.hamcrest.Matchers.*;
import static org.junit.jupiter.api.Assertions.*;

/**
 * The MCP tools, the console routes and the signed cluster calls for approvals, in a running
 * server.
 */
@QuarkusTest
class ApprovalRoutesTest {
	private static int count;
	@Inject
	TigerTeamStore store;
	@Inject
	TigerTeamClusterService cluster;
	@Inject
	TigerTeamTools tools;
	@Inject
	ObjectMapper mapper;
	private final String ch = "approval-routes-" + ++count;
	private final String action = ApprovalAction.of("claude-code", "Bash", "/w", "{\"command\":\"ls\"}").json();
	private String boss;
	private String worker;

	@BeforeEach
	void join() {
		boss = store.joinChannel(ch, "boss", "Boss", "agy", null, null, "COORDINATOR", false, null).reconnectToken();
		worker = store.joinChannel(ch, "worker", "Worker", "agy", null, null, null, false, null).reconnectToken();
	}

	private static McpConnection connection() {
		return (McpConnection) Proxy.newProxyInstance(McpConnection.class.getClassLoader(),
				new Class<?>[] {McpConnection.class}, (proxy, method, args) -> switch (method.getName()) {
				case "id", "toString" -> "approval-connection";
				case "status" -> McpConnection.Status.IN_OPERATION;
				case "isTransient" -> false;
				case "hashCode" -> 7;
				case "equals" -> proxy == args[0];
				default -> null;
				});
	}

	private Response rpc(String op, Map<String, Object> args) {
		byte[] body = mapper.writeValueAsBytes(Map.of("op", op, "args", args));
		String ts = Long.toString(Instant.now().getEpochSecond()), nonce = TigerTeamTlsAndAuth.randomHex(16);
		String signature = TigerTeamTlsAndAuth.computeRequestSignature(cluster.effectiveLoopbackClusterSecret(),
				TigerTeamTlsAndAuth.LOOPBACK_CHANNEL_BINDING, "POST", "/api/cluster/rpc", ts, nonce,
				TigerTeamTlsAndAuth.sha256Hex(body));
		return RestAssured.given().header("Content-Type", "application/json")
				.header(TigerTeamTlsAndAuth.HEADER_AUTH_TS, ts).header(TigerTeamTlsAndAuth.HEADER_AUTH_NONCE, nonce)
				.header(TigerTeamTlsAndAuth.HEADER_AUTH_SIG, signature).body(body).post("/api/cluster/rpc");
	}

	private static RequestSpecification json(Map<String, ?> body) {
		return RestAssured.given().contentType(ContentType.JSON).body(body);
	}

	private String route(String rest) {
		return "/api/channels/" + ch + rest;
	}

	@Test
	void theConsoleDecidesOnlyWithTheFingerprint() {
		ApprovalRecord r = store.approvals().matchOrCreate(ch, "worker", worker, action, "");
		RestAssured.get(route("/approvals?state=PENDING")).then().statusCode(200)
				.body("approvals.approvalId", contains(r.approvalId())).body("approvalsAvailable", is(true))
				.body("open.approvalId", contains(r.approvalId()));
		String full = RestAssured.get(route("/approvals/" + r.approvalId())).then().statusCode(200)
				.body("action", is(action)).extract().asString();
		assertFalse(full.toLowerCase().contains("session"), full);
		String resolve = route("/approvals/" + r.approvalId() + "/resolve");
		json(Map.of("decision", "ALLOW")).post(resolve).then().statusCode(400).body("error",
				containsString("fingerprint"));
		// A page of another site cannot decide.
		json(Map.of("decision", "DENY")).header("Origin", "https://example.com").post(resolve).then().statusCode(403);
		assertEquals("PENDING", store.approvals().get(ch, r.approvalId()).state());
		json(Map.of("decision", "ALLOW", "expectedFingerprint", r.fingerprint(), "addToCoordinatorList", true))
				.post(resolve).then().statusCode(200).body("state", is("ALLOWED")).body("resolvedBy", is("operator"))
				.body("resolvedVia", is("console-loopback"));
		var decided = store.pollEvents(ch, 0, 200, java.util.Set.of(), null).stream()
				.filter(e -> "DECISION".equals(e.details().get("kind"))).findFirst().orElseThrow();
		assertEquals("loopback", decided.details().get("operatorAuthMethod"));
		assertEquals(false, decided.details().get("operatorVerified"));
		RestAssured.get(route("/approval-policy")).then().statusCode(200).body("canDecide", is(true))
				.body("policy.mode", is("OPERATOR_ONLY")).body("policy.exact.fingerprint", contains(r.fingerprint()));
		json(Map.of("mode", "EXACT_LIST")).put(route("/approval-policy")).then().statusCode(409).body("error",
				containsString("Read it again"));
		String revision = RestAssured.get(route("/approval-policy")).path("policy.revision");
		json(Map.of("mode", "EXACT_LIST", "revision", revision)).put(route("/approval-policy")).then().statusCode(200)
				.body("effectiveMode", is("EXACT_LIST")).body("exact.size()", is(1));
		json(Map.of("mode", "ANY")).put(route("/approval-policy")).then().statusCode(400);
		RestAssured.get(route("/approvals/ap_none")).then().statusCode(400);
	}

	@Test
	void theToolsAskAnswerAndWait() throws Exception {
		var connection = connection();
		tools.joinChannel(ch, "worker", "Worker", "agy", null, null, null, null, null, false, null, null, null, worker,
				connection, null);
		JsonNode asked = mapper.readTree(tools.requestApproval(ch, "May I push?", "", null, null, connection));
		String id = asked.path("approvalId").asString();
		assertEquals("QUESTION", asked.path("type").asString());
		assertThrows(ToolCallException.class, () -> tools.resolveApproval(ch, id, "ALLOW", "", null, null, connection));
		var early = tools.waitForApproval(ch, id, 0, null, connection).await().atMost(Duration.ofSeconds(5));
		assertTrue(early.content().toString().contains("PENDING"));
		var waiting = tools.waitForApproval(ch, id, 20, null, connection).subscribeAsCompletionStage();
		store.approvals().resolve(ch, id, "boss", boss, "ALLOW", "yes", null, cluster.getLocalClusterStatus().epoch());
		assertTrue(waiting.get(10, java.util.concurrent.TimeUnit.SECONDS).content().toString().contains("ALLOWED"));
		assertTrue(tools.getApproval(ch, id, null, connection).contains("\"yes\""));
		assertTrue(tools.listApprovals(ch, "ALLOWED", "worker", null, connection).contains(id));
	}

	@Test
	void aSignedCallStillNeedsTheTokenOfTheAgent() {
		Map<String, Object> ask = Map.of("channel", ch, "agentId", "worker", "action", action);
		assertEquals(403, rpc("matchOrCreateActionApproval", ask).statusCode());
		var stolen = new java.util.HashMap<>(ask);
		stolen.put("agentToken", boss);
		assertEquals(403, rpc("matchOrCreateActionApproval", stolen).statusCode());
		assertEquals(403, rpc("requestApproval", Map.of("channel", ch, "agentId", "operator", "question", "May I?"))
				.statusCode());
		assertTrue(store.approvals().list(ch, null, null).approvals().isEmpty());
		stolen.put("agentToken", worker);
		// The Hub computes the fingerprint itself.
		stolen.put("fingerprint", "0".repeat(64));
		rpc("matchOrCreateActionApproval", stolen).then().statusCode(200).body("result.state", is("PENDING"))
				.body("result.fingerprint", is(ApprovalAction.read(action).fingerprint()));
		ApprovalRecord r = store.approvals().list(ch, null, null).approvals().getFirst();
		Map<String, Object> decide = Map.of("channel", ch, "approvalId", r.approvalId(), "decision", "ALLOW",
				"expectedFingerprint", r.fingerprint());
		// The key of the cluster is not the authority of the operator.
		assertEquals(403, rpc("operatorApprovalAction", decide).statusCode());
		for (String agent : List.of("boss", "worker")) {
			var as = new java.util.HashMap<>(decide);
			as.put("agentId", agent);
			as.put("agentToken", agent.equals("boss") ? boss : worker);
			assertEquals(409, rpc("resolveApproval", as).statusCode(), "it does not name the Hub");
			as.put("hubEpoch", cluster.getLocalClusterStatus().epoch());
			assertEquals(403, rpc("resolveApproval", as).statusCode());
		}
		assertEquals("PENDING", store.approvals().get(ch, r.approvalId()).state());

		// Spaces around the IDs change nothing: the use is recorded, and it is the only one.
		store.approvals().operatorResolve(ch, " " + r.approvalId(), "ALLOW", "", r.fingerprint(), false,
				"console-loopback", cluster.getLocalClusterStatus().epoch());
		var use = new java.util.HashMap<String, Object>(Map.of("channel", ch, "agentId", "worker", "agentToken", worker,
				"approvalId", " " + r.approvalId() + " ", "fingerprint", r.fingerprint(), "invocationId", " one "));
		for (int i = 0; i < 2; i++)
			rpc("consumeApproval", use).then().statusCode(200).body("result.consumedBy", is("one"))
					.body("result.consumedAt", not(emptyString()));
		use.put("invocationId", "two");
		rpc("consumeApproval", use).then().statusCode(403).body("errorType", is("GrantUsedException"));
		assertEquals("one", store.approvals().get(ch, r.approvalId()).consumedBy());
	}
}
