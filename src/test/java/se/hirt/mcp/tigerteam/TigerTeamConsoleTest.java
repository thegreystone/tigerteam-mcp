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

import io.quarkus.test.junit.QuarkusTest;
import io.quarkus.test.junit.TestProfile;
import io.restassured.RestAssured;
import io.restassured.http.ContentType;
import io.restassured.response.Response;
import jakarta.inject.Inject;
import org.junit.jupiter.api.Test;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.ObjectMapper;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import static org.junit.jupiter.api.Assertions.*;

@QuarkusTest
@TestProfile(TigerTeamWebWorkspaceTest.OwnServer.class)
class TigerTeamConsoleTest {
	@Inject
	TigerTeamStore store;
	@Inject
	ObjectMapper mapper;

	private String channel() {
		String ch = "board-" + UUID.randomUUID();
		store.joinChannel(ch, "lead", "Lead", "codex", null, null, "COORDINATOR", false, null);
		return ch;
	}

	private String api(String ch) {
		return "/api/channels/" + ch + "/tasks";
	}

	private JsonNode json(Response r, int expected) {
		assertEquals(expected, r.statusCode(), r::asString);
		return mapper.readTree(r.asString());
	}

	private JsonNode post(String path, Map<String, Object> args, int expected) {
		return json(RestAssured.given().contentType(ContentType.JSON).body(mapper.writeValueAsString(args)).post(path),
				expected);
	}

	@Test
	void operatorRoutesAreLocalAndAuditOnlyTheServerDecision() {
		String ch = channel(), url = api(ch);
		for (String path : List.of(url, url + "/T-1")) {
			RestAssured.given().header("X-Forwarded-For", "203.0.113.42").get(path).then().statusCode(403);
		}
		for (String path : List.of("", "/reorder", "/use-hub", "/T-1", "/T-1/transfer")) {
			RestAssured.given().contentType(ContentType.JSON).header("Origin", "https://example.org").body("{}")
					.post(url + path).then().statusCode(403);
			RestAssured.given().contentType(ContentType.TEXT).body("{}").post(url + path).then().statusCode(415);
		}
		assertThrows(IllegalArgumentException.class, () -> TigerTeamStore.validateAgentId("System", false));
		assertEquals(401, OperatorWebConsole.evaluateOperatorAccess("127.0.0.1", "localhost", null, null,
				"application/json", null, null, null, null, "test-only", true).statusCode());
		assertTrue(OperatorWebConsole.evaluateOperatorAccess("127.0.0.1", "localhost", null, null, "application/json",
				null, "test-only", null, null, "test-only", true).allowed());
		var before = store.taskHub().stamp();
		var preview = post(url + "/preview", Map.of("requirements", Map.of("os", "FreeBSD")), 200);
		assertTrue(preview.path("warnings").toString().contains("FreeBSD"));
		assertEquals(before, store.taskHub().stamp());
		var made = post(url, Map.of("name", "<blip>", "description", "**work**", "operatorAuth", "spoof"), 200);
		String id = made.path("taskId").asString();
		assertEquals(1, made.path("tasks").size());
		assertTrue(made.path("task").has("flagTimestamps"));
		assertEquals(id, json(RestAssured.get(url + "/T-1"), 200).path("taskId").asString());
		assertEquals(id, json(RestAssured.get(url + "/" + id), 200).path("taskId").asString());
		var events = store.pollEvents(ch, 0, 100, Set.of(), null);
		assertTrue(events.stream().anyMatch(e -> "loopback-no-token".equals(e.details().get("operatorAuth"))));
		assertFalse(events.toString().contains("spoof"));
		store.taskHub().operator("createTask", ch, Map.of("name", "token test", "description", "read"), "token");
		assertTrue(store.pollEvents(ch, 0, 100, Set.of(), null).stream()
				.anyMatch(e -> "token".equals(e.details().get("operatorAuth"))));
		post(url + "/T-1", Map.of("action", "CANCEL"), 400);
		post(url + "/T-1/transfer", Map.of(), 400);
	}

	/** The events of the operator from {@code after} on, without what the server did by itself. */
	private List<TigerTeamModel.ChannelEvent> operatorEvents(String ch, long after) {
		return store.pollEvents(ch, after, 200, Set.of(), null).stream()
				.filter(e -> e.actorId().equals("operator") && !Boolean.TRUE.equals(e.housekeeping())).toList();
	}

	@Test
	void everyOperatorEventSaysHowTheRequestWasLetIn() {
		String ch = "auth-" + UUID.randomUUID(), root = "/api/channels/" + ch;
		post("/api/channels", Map.of("channel", ch, "description", "d"), 200);
		store.joinChannel(ch, "worker", "Worker", "codex", null, null, null, false, null);
		post(root + "/messages", Map.of("body", "hello", "operatorAuthMethod", "token", "operatorVerified", true), 200);
		post(root + "/coordinator", Map.of("agentId", "worker", "reason", "r"), 200);
		json(RestAssured.given().contentType(ContentType.JSON)
				.body(mapper.writeValueAsString(Map.of("name", "notes.md", "content", "text"))).put(root + "/docs"),
				200);
		store.acquireLock(ch, "worker", "build:x", 60, "p");
		post(root + "/locks/force-release", Map.of("lockKey", "build:x", "reason", "r"), 200);
		post(api(ch), Map.of("name", "one", "description", "first"), 200);
		var events = operatorEvents(ch, 0);
		var types = events.stream().map(e -> e.type().name()).toList();
		assertTrue(types.containsAll(List.of("CHANNEL_CREATED", "DOCUMENT_CREATED", "MESSAGE_POSTED",
				"COORDINATOR_CHANGED", "LOCK_RELEASED")), types::toString);
		for (var e : events) {
			assertEquals("loopback", e.details().get("operatorAuthMethod"), e::toString);
			assertEquals(false, e.details().get("operatorVerified"), e::toString);
		}
		assertTrue(store.pollEvents(ch, 0, 200, Set.of(), null).stream().filter(e -> !e.actorId().equals("operator"))
				.noneMatch(e -> e.details().containsKey("operatorAuthMethod")));
	}

	@Test
	void aTokenIsNamedAndACallWithoutACheckIsNot() throws Exception {
		String ch = channel();
		long before = store.pollEvents(ch, 0, 200, Set.of(), null).getLast().seq();
		store.taskHub().operator("createTask", ch, Map.of("name", "t", "description", "d"), "token");
		OperatorAuth.with(OperatorAuth.TOKEN, () -> store.postMessage(ch, "operator", "CHAT", null, "a", null));
		for (var e : operatorEvents(ch, before))
			assertEquals("token", e.details().get("operatorAuthMethod"), e::toString);
		long seq = store.postMessage(ch, "operator", "CHAT", null, "b", null).seq();
		assertEquals("none", operatorEvents(ch, seq - 1).getFirst().details().get("operatorAuthMethod"));
	}

	@Test
	void whatTheServerDoesByItselfDoesNotLookLikeTheOperator() {
		String ch = channel();
		store.joinChannel(ch, "worker", "Worker", "codex", null, null, null, false, null);
		store.acquireLock(ch, "worker", "build:y", 60, "p");
		store.leaveChannel(ch, "worker", "done");
		var released = store.pollEvents(ch, 0, 200, Set.of(), null).stream()
				.filter(e -> e.type().name().equals("LOCK_RELEASED")).findFirst().orElseThrow();
		assertEquals("operator", released.actorId());
		assertEquals(true, released.housekeeping());
		assertFalse(released.details().containsKey("operatorAuthMethod"));
	}

	@Test
	void theHubSelectionHasItsOwnRouteEvenWithSpacesAroundTheAction() {
		String url = api(channel());
		var made = post(url, Map.of("name", "one", "description", "first"), 200);
		for (String action : List.of("USE_HUB_TASKS", " USE_HUB_TASKS ")) {
			var refused = post(url + "/" + made.path("taskId").asString(),
					Map.of("action", action, "taskHistoryId", made.path("taskHistoryId").asString(), "expectedRevision",
							made.path("task").path("revision").asLong()),
					400);
			assertTrue(refused.toString().contains("Hub selection route"), refused::toString);
		}
	}

	@Test
	void onlyTheLocalOperatorCanForgetAMachineAndOnlyWhileItIsAway() {
		String gone = "gone-" + UUID.randomUUID(), url = "/api/machines/" + gone + "/forget";
		store.upsertClusterVoter(gone, "gone-node", "http://127.0.0.1:1");
		RestAssured.given().contentType(ContentType.JSON).header("Origin", "https://example.org").body("{}").post(url)
				.then().statusCode(403);
		RestAssured.given().contentType(ContentType.JSON).header("X-Forwarded-For", "203.0.113.42").body("{}").post(url)
				.then().statusCode(403);
		RestAssured.given().contentType(ContentType.TEXT).body("{}").post(url).then().statusCode(415);
		assertTrue(store.listClusterVoters().stream().anyMatch(v -> v.storageInstanceId().equals(gone)));
		post("/api/machines/" + store.storageInstanceId() + "/forget", Map.of(), 409);
		post("/api/machines/unknown/forget", Map.of(), 400);
		var forgotten = post(url, Map.of(), 200);
		assertEquals(gone, forgotten.path("storageInstanceId").asString());
		assertFalse(forgotten.path("pending").asBoolean(), "nobody else is there to confirm it");
		assertTrue(store.listClusterVoters().stream().noneMatch(v -> v.storageInstanceId().equals(gone)));
	}

	@Test
	void onlyAFailedCarryOverOfThisMachineCanStartAgain() throws Exception {
		String url = "/api/history-copies/retry", file = "C:/copies/" + UUID.randomUUID() + ".db";
		try (var c = store.openConnection();
				var p = c.prepareStatement(
						"INSERT INTO carry_over_jobs VALUES(?,?,'t',1,0,0,?,'FAILED','The copy is missing',0)")) {
			p.setString(1, file);
			p.setString(2, file);
			p.setLong(3, System.currentTimeMillis());
			p.executeUpdate();
		}
		try {
			RestAssured.given().contentType(ContentType.JSON).header("Origin", "https://example.org")
					.body(Map.of("file", file)).post(url).then().statusCode(403);
			post(url, Map.of(), 400);
			post(url, Map.of("file", file + "x"), 400);
			assertEquals("WAITING", post(url, Map.of("file", file), 200).path("carryOver").asString());
		} finally {
			try (var c = store.openConnection(); var p = c.prepareStatement("DELETE FROM carry_over_jobs")) {
				p.executeUpdate();
			}
		}
		RestAssured.given().contentType(ContentType.JSON).body("{}").post(CarryOver.PATH).then().statusCode(401);
	}

	@Test
	void staleTransferAndEditsReturnTheCurrentTaskAndQueues() {
		String url = api(channel());
		var a = post(url, Map.of("name", "one", "description", "first"), 200);
		var b = post(url, Map.of("name", "two", "description", "second"), 200);
		String x = a.path("taskId").asString(), y = b.path("taskId").asString();
		String history = a.path("taskHistoryId").asString();
		var reorder = Map.<String, Object> of("taskHistoryId", history, "assignee", "", "seen", List.of(x, y), "wanted",
				List.of(y, x));
		var reordered = post(url + "/reorder", reorder, 200);
		assertEquals(y, reordered.path("tasks").get(0).path("taskId").asString());
		assertEquals(y, post(url + "/reorder", reorder, 409).path("order").get(0).asString());
		var first = post(url + "/" + x + "/transfer",
				Map.of("taskHistoryId", history, "assignee", "lead", "expectedRevision", 0, "reason", "try"), 409);
		assertEquals(history, first.path("taskHistoryId").asString());
		long revision = first.path("task").path("revision").asLong();
		var edit = post(url + "/" + x,
				Map.of("action", "EDIT", "taskHistoryId", history, "expectedRevision", revision, "name", "updated"),
				200);
		var second = post(url + "/" + x + "/transfer",
				Map.of("taskHistoryId", history, "assignee", "lead", "expectedRevision", revision, "reason", "stale"),
				409);
		assertEquals("updated", second.path("task").path("name").asString());
		var moved = post(url + "/" + x + "/transfer", Map.of("taskHistoryId", history, "assignee", "lead",
				"expectedRevision", edit.path("task").path("revision").asLong(), "reason", "go", "selected", x), 200);
		assertEquals("lead", moved.path("selected").path("assignee").asString());
		var conflict = post(url + "/" + x, Map.of("action", "CANCEL", "taskHistoryId", "old", "expectedRevision",
				moved.path("task").path("revision").asLong()), 409);
		assertTrue(conflict.path("conflict").asBoolean());
		assertEquals(history, conflict.path("taskHistoryId").asString());
		assertEquals(2, json(RestAssured.get(url), 200).path("total").asInt());
	}
}
