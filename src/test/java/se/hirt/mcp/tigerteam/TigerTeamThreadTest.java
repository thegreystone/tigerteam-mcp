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

import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpServer;
import io.quarkiverse.mcp.server.McpConnection;
import io.quarkiverse.mcp.server.ToolResponse;
import io.quarkus.test.junit.QuarkusTest;
import io.quarkus.test.junit.QuarkusTestProfile;
import io.quarkus.test.junit.TestProfile;
import io.restassured.RestAssured;
import io.restassured.http.ContentType;
import jakarta.inject.Inject;
import org.junit.jupiter.api.Test;
import se.hirt.mcp.tigerteam.TigerTeamModel.ChannelEvent;
import se.hirt.mcp.tigerteam.TigerTeamModel.ChannelState;
import se.hirt.mcp.tigerteam.TigerTeamModel.ClusterMode;
import se.hirt.mcp.tigerteam.TigerTeamModel.ClusterSnapshot;
import se.hirt.mcp.tigerteam.TigerTeamModel.EventType;
import se.hirt.mcp.tigerteam.TigerTeamModel.HubHealth;
import se.hirt.mcp.tigerteam.TigerTeamModel.MessageKind;
import se.hirt.mcp.tigerteam.TigerTeamModel.PollResult;
import se.hirt.mcp.tigerteam.TigerTeamModel.ThreadSummary;
import se.hirt.mcp.tigerteam.TigerTeamModel.ThreadView;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.ObjectMapper;

import java.io.IOException;
import java.lang.reflect.Proxy;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.PreparedStatement;
import java.time.Instant;
import java.util.ArrayList;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Verification suite for Stage 5a (TT-5a): 1-level Slack-style message threads, human advice &
 * permission-request kinds, automatic wake-ups, cursor-preserving thread queries, legacy-Hub
 * fail-fast / local-replica fallback, and Operator thread REST endpoints.
 */
@QuarkusTest
@TestProfile(TigerTeamThreadTest.OwnServer.class)
class TigerTeamThreadTest {

	public static class OwnServer implements QuarkusTestProfile {
	}

	private static final Set<String> EXACT_CHANNEL_EVENT_JSON_KEYS = Set.of("seq", "channel", "type", "actorId",
			"targetId", "summary", "details", "mentions", "createdAt", "channelSeq");

	@Inject
	TigerTeamConfig config;

	@Inject
	TigerTeamStore store;

	@Inject
	TigerTeamClusterService cluster;

	@Inject
	TigerTeamTools tools;

	@Inject
	ObjectMapper mapper;

	@Test
	void channelEventJsonHasExactTenKeysAndZeroThreadBloatOnBothMappers() {
		String ch = "thread-json-keys-ch";
		store.joinChannel(ch, "alice", "Alice", "agy", null, null, "COORDINATOR", false, null);
		store.joinChannel(ch, "bob", "Bob", "codex", null, null, null, false, null);

		ChannelEvent topLevel = store.postMessage(ch, "alice", "CHAT", "top", "Top-level message", List.of());
		ChannelEvent nonBroadcastReply = store.postMessage(ch, "bob", "COMMENT", null, "First reply", List.of(),
				topLevel.seq(), false);
		ChannelEvent broadcastNestedReply = store.postMessage(ch, "alice", "ADVICE", null, "Broadcast nested reply",
				List.of(), nonBroadcastReply.seq(), true);

		ObjectMapper clusterWireMapper = TigerTeamClusterService.wireMapper(mapper);
		for (ObjectMapper m : List.of(mapper, clusterWireMapper)) {
			JsonNode topJson = m.readTree(m.writeValueAsString(topLevel));
			assertEquals(EXACT_CHANNEL_EVENT_JSON_KEYS, fieldNames(topJson));
			assertFalse(topJson.path("details").has("threadSeq"));
			assertFalse(topJson.path("details").has("replyToSeq"));
			assertFalse(topJson.path("details").has("broadcast"));

			JsonNode replyJson = m.readTree(m.writeValueAsString(nonBroadcastReply));
			assertEquals(EXACT_CHANNEL_EVENT_JSON_KEYS, fieldNames(replyJson));
			assertEquals(topLevel.seq(), replyJson.path("details").path("threadSeq").asLong());
			assertFalse(replyJson.path("details").has("replyToSeq"));
			assertFalse(replyJson.path("details").has("broadcast"));

			JsonNode broadcastJson = m.readTree(m.writeValueAsString(broadcastNestedReply));
			assertEquals(EXACT_CHANNEL_EVENT_JSON_KEYS, fieldNames(broadcastJson));
			assertEquals(topLevel.seq(), broadcastJson.path("details").path("threadSeq").asLong());
			assertEquals(nonBroadcastReply.seq(), broadcastJson.path("details").path("replyToSeq").asLong());
			assertTrue(broadcastJson.path("details").path("broadcast").asBoolean());

			ChannelEvent roundTripped = m.readValue(m.writeValueAsString(broadcastNestedReply), ChannelEvent.class);
			assertEquals(topLevel.seq(), roundTripped.threadSeq());
			assertEquals(nonBroadcastReply.seq(), roundTripped.replyToSeq());
			assertTrue(roundTripped.threadBroadcast());
		}
	}

	@Test
	void flatOneLevelThreadNormalizationAndConstructedRecordParentValidation() {
		String ch = "thread-norm-ch";
		String otherCh = "thread-other-ch";
		var joinEvent = store.joinChannel(ch, "alice", "Alice", "agy", null, null, "COORDINATOR", false, null);
		store.joinChannel(ch, "bob", "Bob", "claude-code", null, null, null, false, null);
		store.joinChannel(otherCh, "alice", "Alice", "agy", null, null, "COORDINATOR", false, null);

		ChannelEvent otherRoot = store.postMessage(otherCh, "alice", "CHAT", null, "Other channel root", List.of());
		store.writeDocument(ch, "notes.md", "alice", "hello", 0L, "init", null, null, null);
		ChannelEvent docEvent = store.pollEvents(ch, 0L, 50, Set.of(EventType.DOCUMENT_CREATED), null).getFirst();

		store.acquireLock(ch, "alice", "build:win", 60, "lock parent check");
		ChannelEvent lockAcq = store.pollEvents(ch, 0L, 50, Set.of(EventType.LOCK_ACQUIRED), null).getFirst();
		store.releaseLock(ch, "alice", "build:win");
		ChannelEvent lockRel = store.pollEvents(ch, 0L, 50, Set.of(EventType.LOCK_RELEASED), null).getFirst();

		ChannelEvent root = store.postMessage(ch, "alice", "PROPOSAL", "Root", "Proposal root", List.of());
		assertEquals(0L, root.threadSeq());
		assertEquals(0L, root.replyToSeq());
		assertFalse(root.threadBroadcast());

		ChannelEvent r1 = store.postMessage(ch, "bob", "COMMENT", null, "Reply 1", List.of(), root.seq(), false);
		assertEquals(root.seq(), r1.threadSeq());
		assertEquals(root.seq(), r1.replyToSeq());
		assertNull(r1.details().get("replyToSeq"));
		assertFalse(r1.threadBroadcast());

		ChannelEvent r2 = store.postMessage(ch, "alice", "SUGGESTION", null, "Reply to R1", List.of(), r1.seq(), false);
		assertEquals(root.seq(), r2.threadSeq());
		assertEquals(r1.seq(), r2.replyToSeq());
		assertEquals(r1.seq(), ((Number) r2.details().get("replyToSeq")).longValue());

		ChannelEvent r3 = store.postMessage(ch, "bob", "ADVICE", null, "Reply to R2", List.of(), r2.seq(), true);
		assertEquals(root.seq(), r3.threadSeq());
		assertEquals(r2.seq(), r3.replyToSeq());
		assertTrue(r3.threadBroadcast());

		// Validation rejections
		assertThrows(IllegalArgumentException.class,
				() -> store.postMessage(ch, "alice", "CHAT", null, "bad", List.of(), null, true));
		assertThrows(IllegalArgumentException.class,
				() -> store.postMessage(ch, "alice", "CHAT", null, "bad", List.of(), 0L, false));
		assertThrows(IllegalArgumentException.class,
				() -> store.postMessage(ch, "alice", "CHAT", null, "bad", List.of(), -5L, false));
		assertThrows(IllegalArgumentException.class,
				() -> store.postMessage(ch, "alice", "CHAT", null, "bad", List.of(), 999_999L, false));
		assertThrows(IllegalArgumentException.class,
				() -> store.postMessage(ch, "alice", "CHAT", null, "cross-channel", List.of(), otherRoot.seq(), false));

		long memberJoinedSeq = joinEvent.state().recentEvents().stream()
				.filter(e -> e.type() == EventType.MEMBER_JOINED).findFirst().orElseThrow().seq();
		assertThrows(IllegalArgumentException.class,
				() -> store.postMessage(ch, "alice", "CHAT", null, "member event", List.of(), memberJoinedSeq, false));
		assertThrows(IllegalArgumentException.class,
				() -> store.postMessage(ch, "alice", "CHAT", null, "doc event", List.of(), docEvent.seq(), false));
		assertThrows(IllegalArgumentException.class,
				() -> store.postMessage(ch, "alice", "CHAT", null, "lock acq", List.of(), lockAcq.seq(), false));
		assertThrows(IllegalArgumentException.class,
				() -> store.postMessage(ch, "alice", "CHAT", null, "lock rel", List.of(), lockRel.seq(), false));
	}

	@Test
	void newMessageKindsOperatorRoutesHasOperatorAdviceAndOrphanedRootResilience() throws Exception {
		for (MessageKind kind : MessageKind.values()) {
			boolean expectedV2 = Set
					.of(MessageKind.COMMENT, MessageKind.SUGGESTION, MessageKind.ADVICE, MessageKind.PERMISSION_REQUEST)
					.contains(kind);
			assertEquals(expectedV2, kind.isV2Only(), "Unexpected isV2Only for " + kind);
		}
		assertEquals(MessageKind.PERMISSION_REQUEST, MessageKind.parse("permission-request"));
		assertTrue(MessageKind.isV2Only("permission-request"));
		assertFalse(MessageKind.isV2Only("DIRECTIVE"));
		assertFalse(MessageKind.isV2Only("LOCK"));

		String ch = "thread-rest-ch";
		store.joinChannel(ch, "coord", "Coord", "agy", null, null, "COORDINATOR", false, null);
		store.joinChannel(ch, "codex", "Codex", "codex", null, null, null, false, null);

		// Top-level POST /messages without kind still defaults to DIRECTIVE
		JsonNode topPosted = mapper.readTree(
				RestAssured.given().contentType(ContentType.JSON).body(Map.of("body", "Top directive from operator"))
						.post("/api/channels/" + ch + "/messages").then().statusCode(200).extract().asString());
		assertEquals("DIRECTIVE", topPosted.path("details").path("kind").asString(""));

		// Threaded POST /messages without kind defaults to COMMENT
		ChannelEvent agentRoot = store.postMessage(ch, "codex", "PROPOSAL", "Design", "Please advise @coord",
				List.of());
		JsonNode replyComment = mapper.readTree(RestAssured.given().contentType(ContentType.JSON)
				.body(Map.of("body", "Looks promising", "replyToSeq", agentRoot.seq()))
				.post("/api/channels/" + ch + "/messages").then().statusCode(200).extract().asString());
		assertEquals("COMMENT", replyComment.path("details").path("kind").asString(""));
		assertEquals(agentRoot.seq(), replyComment.path("details").path("threadSeq").asLong());

		// Proxy header without operator token is rejected (403) on both new GET /threads routes
		RestAssured.given().header("X-Forwarded-For", "203.0.113.9").get("/api/channels/" + ch + "/threads").then()
				.statusCode(403);
		RestAssured.given().header("X-Forwarded-For", "203.0.113.9")
				.get("/api/channels/" + ch + "/threads/" + agentRoot.seq()).then().statusCode(403);

		// Invalid REST parameters -> 400
		RestAssured.given().contentType(ContentType.JSON).body(Map.of("body", "Broadcast no parent", "broadcast", true))
				.post("/api/channels/" + ch + "/messages").then().statusCode(400);
		RestAssured.given().contentType(ContentType.JSON).body(Map.of("body", "Bad parent", "replyToSeq", 0))
				.post("/api/channels/" + ch + "/messages").then().statusCode(400);
		RestAssured.given().get("/api/channels/nonexistent-ch/threads").then().statusCode(400);
		RestAssured.given().get("/api/channels/" + ch + "/threads/0").then().statusCode(400);
		RestAssured.given().get("/api/channels/" + ch + "/threads/not-a-number").then().statusCode(400);
		RestAssured.given().get("/api/channels/" + ch + "/threads/" + agentRoot.seq() + "?afterSeq=-1").then()
				.statusCode(400);

		store.acquireLock(ch, "coord", "build:check", 60, "test");
		long lockSeq = store.pollEvents(ch, 0L, 50, Set.of(EventType.LOCK_ACQUIRED), null).getFirst().seq();
		RestAssured.given().get("/api/channels/" + ch + "/threads/" + lockSeq).then().statusCode(400);

		// hasOperatorAdvice must be true for ANY operator reply kind (COMMENT, DIRECTIVE, SUGGESTION, ADVICE)
		for (String opKind : List.of("COMMENT", "DIRECTIVE", "SUGGESTION", "ADVICE")) {
			ChannelEvent r = store.postMessage(ch, "codex", "CHAT", null, "Root for " + opKind, List.of());
			assertFalse(store.getThread(ch, r.seq(), 0L, 50).hasOperatorAdvice());
			store.postMessage(ch, TigerTeamModel.OPERATOR_ACTOR, opKind, null, "Operator " + opKind, List.of(), r.seq(),
					false);
			ThreadView tv = store.getThread(ch, r.seq(), 0L, 50);
			assertTrue(tv.hasOperatorAdvice(), "Expected hasOperatorAdvice=true for operator kind " + opKind);
			ThreadSummary ts = store.listThreadSummaries(ch).stream().filter(s -> s.threadSeq() == r.seq()).findFirst()
					.orElseThrow();
			assertTrue(ts.hasOperatorAdvice(), "Expected ThreadSummary.hasOperatorAdvice=true for " + opKind);
		}

		// Agent-only thread has hasOperatorAdvice == false, supports reply-seq normalization & paging
		ChannelEvent agentOnlyRoot = store.postMessage(ch, "coord", "CHAT", null, "Agent-only root", List.of());
		ChannelEvent ar1 = store.postMessage(ch, "codex", "COMMENT", null, "Agent reply 1", List.of(),
				agentOnlyRoot.seq(), false);
		ChannelEvent ar2 = store.postMessage(ch, "coord", "COMMENT", null, "Agent reply 2", List.of(), ar1.seq(),
				false);
		JsonNode pagedView = mapper
				.readTree(RestAssured.given().get("/api/channels/" + ch + "/threads/" + ar1.seq() + "?limit=1").then()
						.statusCode(200).extract().asString());
		assertEquals(agentOnlyRoot.seq(), pagedView.path("threadSeq").asLong(), "Reply seq must normalize to root");
		assertEquals(2, pagedView.path("replyCount").asInt(), "Full-thread replyCount preserved on partial page");
		assertFalse(pagedView.path("hasOperatorAdvice").asBoolean());
		assertTrue(pagedView.path("hasMoreReplies").asBoolean());
		assertEquals(1, pagedView.path("replies").size());
		assertEquals(List.of("coord", "codex"), toStringList(pagedView.path("notifyOnOperatorReply")));

		// G-4: Orphaned reply pointing to a missing root is skipped gracefully by listThreadSummaries
		ChannelEvent doomedRoot = store.postMessage(ch, "coord", "CHAT", null, "Temporary root", List.of());
		store.postMessage(ch, "codex", "COMMENT", null, "Orphaned reply", List.of(), doomedRoot.seq(), false);
		Path dbPath = Path.of(config.dataDir(), "tigerteam.db");
		try (Connection conn = DriverManager.getConnection("jdbc:sqlite:" + dbPath);
				PreparedStatement ps = conn.prepareStatement("DELETE FROM channel_events WHERE seq = ?")) {
			ps.setLong(1, doomedRoot.seq());
			assertEquals(1, ps.executeUpdate());
		}
		JsonNode threadsAfterOrphan = mapper.readTree(RestAssured.given().get("/api/channels/" + ch + "/threads").then()
				.statusCode(200).extract().asString());
		assertTrue(threadsAfterOrphan.path("count").asInt() >= 5);
		for (JsonNode t : threadsAfterOrphan.path("threads")) {
			assertTrue(t.path("threadSeq").asLong() != doomedRoot.seq(), "Orphaned root should be skipped");
		}
	}

	@Test
	void automaticAgentOperatorAndPermissionRequestWakeUpsAndAutoMentions() throws Exception {
		String ch = "thread-wakeups-ch";
		McpConnection coordConn = stubConnection("wake-coord");
		McpConnection codexConn = stubConnection("wake-codex");
		McpConnection claudeConn = stubConnection("wake-claude");
		McpConnection geminiMacConn = stubConnection("wake-gemini-mac");

		tools.joinChannel(ch, "coord", "Coord", "agy", null, null, null, null, "COORDINATOR", false, null, null, null,
				null, coordConn, null);
		tools.joinChannel(ch, "codex", "Codex", "codex", null, null, null, null, null, false, null, null, null, null,
				codexConn, null);
		tools.joinChannel(ch, "claude", "Claude", "claude-code", null, null, null, null, null, false, null, null, null,
				null, claudeConn, null);
		tools.joinChannel(ch, "gemini-macos", "Gemini Mac", "agy", null, null, null, null, null, false, null, null,
				null, null, geminiMacConn, null);
		store.joinChannel(ch, "claude-macos", "Claude Mac", "claude-code", null, null, null, false, null);
		store.markAgentOffline(ch, "claude-macos", null, "closed", System.currentTimeMillis());
		store.joinChannel(ch, "departed-agent", "Departed", "codex", null, null, null, false, null);

		// Rule A: Agent B replying to Agent A auto-mentions A and wakes A's waitForEvents(relevantToMeOnly=true)
		ChannelEvent rootA = store.postMessage(ch, "codex", "PROPOSAL", "Plan",
				"Review this @claude @claude-macos @departed-agent @all @collaborators", List.of());
		store.leaveChannel(ch, "departed-agent", "done");

		long beforeReplySeq = store.latestEventSeq(ch);
		CompletableFuture<ToolResponse> codexWait = tools
				.waitForEvents(ch, beforeReplySeq, 5, 10, null, true, "codex", codexConn, null, null, null).subscribe()
				.asCompletionStage().toCompletableFuture();

		ChannelEvent replyB = store.postMessage(ch, "gemini-macos", "COMMENT", null,
				"Replying with no at-mention in body", List.of(), rootA.seq(), false);
		assertEquals(List.of("codex"), replyB.mentions());
		assertEquals(List.of("codex"), replyB.details().get("autoMentions"));

		ToolResponse wokenCodex = codexWait.get(3, TimeUnit.SECONDS);
		assertFalse(wokenCodex.isError());

		// Agent C replying to B's reply auto-mentions both root author (codex) and direct parent (gemini-macos)
		ChannelEvent replyC = store.postMessage(ch, "claude", "COMMENT", null, "Replying to gemini-macos", List.of(),
				replyB.seq(), false);
		assertEquals(List.of("codex", "gemini-macos"), replyC.mentions());
		assertEquals(List.of("codex", "gemini-macos"), replyC.details().get("autoMentions"));

		// Self-reply does not self-mention
		ChannelEvent selfReply = store.postMessage(ch, "codex", "COMMENT", null, "Follow-up on my own root", List.of(),
				rootA.seq(), false);
		assertTrue(selfReply.mentions().isEmpty());
		assertFalse(selfReply.details().containsKey("autoMentions"));

		// Rule B + ThreadView.notifyOnOperatorReply parity (includes offline-but-joined claude-macos, excludes departed/all/collaborators)
		ThreadView viewBeforeOp = store.getThread(ch, rootA.seq(), 0L, 50);
		assertEquals(List.of("codex", "claude", "claude-macos", "gemini-macos"), viewBeforeOp.notifyOnOperatorReply());

		long beforeOpSeq = store.latestEventSeq(ch);
		CompletableFuture<ToolResponse> claudeWait = tools
				.waitForEvents(ch, beforeOpSeq, 5, 10, null, true, "claude", claudeConn, null, null, null).subscribe()
				.asCompletionStage().toCompletableFuture();

		ChannelEvent opSuggestion = store.postMessage(ch, TigerTeamModel.OPERATOR_ACTOR, "SUGGESTION", null,
				"Consider keeping the schema unchanged", List.of(), rootA.seq(), false);
		assertEquals(List.of("codex", "claude", "claude-macos", "gemini-macos"), opSuggestion.mentions());
		assertEquals(List.of("codex", "claude", "claude-macos", "gemini-macos"),
				opSuggestion.details().get("autoMentions"));
		assertFalse(claudeWait.get(3, TimeUnit.SECONDS).isError());

		// When operator explicitly types @codex in body, autoMentions contains only newly added participants
		ChannelEvent opAdviceTyped = store.postMessage(ch, TigerTeamModel.OPERATOR_ACTOR, "ADVICE", null,
				"Agreed with @codex on cursor handling", List.of(), rootA.seq(), false);
		assertEquals(Set.of("codex", "claude", "claude-macos", "gemini-macos"),
				new LinkedHashSet<>(opAdviceTyped.mentions()));
		assertEquals(List.of("claude", "claude-macos", "gemini-macos"), opAdviceTyped.details().get("autoMentions"));

		// Operator-only thread falls back to "coordinator" when channel has a coordinator
		ChannelEvent opRoot = store.postMessage(ch, TigerTeamModel.OPERATOR_ACTOR, "DIRECTIVE", null,
				"Top-level operator note", List.of());
		assertEquals(List.of("coordinator"), store.getThread(ch, opRoot.seq(), 0L, 50).notifyOnOperatorReply());
		ChannelEvent opSelfReply = store.postMessage(ch, TigerTeamModel.OPERATOR_ACTOR, "COMMENT", null,
				"Operator follow-up", List.of(), opRoot.seq(), false);
		assertEquals(List.of("coordinator"), opSelfReply.mentions());
		assertEquals(List.of("coordinator"), opSelfReply.details().get("autoMentions"));

		// Rule C (G-1): Collaborator PERMISSION_REQUEST auto-mentions "coordinator" when unmentioned
		ChannelEvent permNoMention = store.postMessage(ch, "codex", "PERMISSION_REQUEST", "Maven verify",
				"Requesting Windows build lock", List.of());
		assertEquals(List.of("coordinator"), permNoMention.mentions());
		assertEquals(List.of("coordinator"), permNoMention.details().get("autoMentions"));

		// Already mentioning @coord or @coordinator does not duplicate "coordinator"
		ChannelEvent permExplicitId = store.postMessage(ch, "codex", "PERMISSION_REQUEST", null, "May I run @coord?",
				List.of());
		assertEquals(List.of("coord"), permExplicitId.mentions());
		assertFalse(permExplicitId.details().containsKey("autoMentions"));

		// Threaded PERMISSION_REQUEST on coordinator's own root (Rule A already added "coord") does not add duplicate "coordinator"
		ChannelEvent coordRoot = store.postMessage(ch, "coord", "DIRECTIVE", null, "Start reviews", List.of());
		ChannelEvent permInCoordThread = store.postMessage(ch, "codex", "PERMISSION_REQUEST", null,
				"Need build lock for repro", List.of(), coordRoot.seq(), false);
		assertEquals(List.of("coord"), permInCoordThread.mentions());
		assertEquals(List.of("coord"), permInCoordThread.details().get("autoMentions"));

		// Coordinator's own PERMISSION_REQUEST does not self-add "coordinator"
		ChannelEvent coordOwnPerm = store.postMessage(ch, "coord", "PERMISSION_REQUEST", null,
				"Escalating git push confirmation to human", List.of());
		assertTrue(coordOwnPerm.mentions().isEmpty());
		assertFalse(coordOwnPerm.details().containsKey("autoMentions"));

		// Channel with no coordinator does not add "coordinator"
		String vacantCh = "thread-vacant-coord-ch";
		store.createChannel(vacantCh, "No coordinator", TigerTeamModel.OPERATOR_ACTOR, "# Plan");
		store.joinChannel(vacantCh, "worker", "Worker", "codex", null, null, "COLLABORATOR", false, null);
		ChannelEvent vacantOpRoot = store.postMessage(vacantCh, TigerTeamModel.OPERATOR_ACTOR, "DIRECTIVE", null,
				"Vacant note", List.of());
		assertTrue(store.getThread(vacantCh, vacantOpRoot.seq(), 0L, 50).notifyOnOperatorReply().isEmpty());
		ChannelEvent vacantPerm = store.postMessage(vacantCh, "worker", "PERMISSION_REQUEST", null, "No coord",
				List.of());
		assertTrue(vacantPerm.mentions().isEmpty());
	}

	@Test
	void pollEventsThreadAndStreamFilteringCursorsAndLikePrefilterIsolation() {
		String ch = "thread-poll-like-ch";
		String siblingCh = "thread-poll-sibling-ch";
		store.joinChannel(ch, "alice", "Alice", "agy", null, null, "COORDINATOR", false, null);
		store.joinChannel(ch, "bob", "Bob", "codex", null, null, null, false, null);
		store.joinChannel(siblingCh, "alice", "Alice", "agy", null, null, "COORDINATOR", false, null);

		ChannelEvent r1Root = store.postMessage(ch, "alice", "PROPOSAL", "Thread 1", "First thread root", List.of());
		// C-3: Top-level message whose subject is literally "threadSeq" -> stored JSON has "subject":"threadSeq"
		// which matches SQL `LIKE '%"threadSeq"%'` and MUST be rejected by exact Java ev.threadSeq()!
		ChannelEvent falsePositiveSubject = store.postMessage(ch, "bob", "CHAT", "threadSeq",
				"Body also mentions \"threadSeq\":999", List.of());
		ChannelEvent r1Reply1 = store.postMessage(ch, "bob", "COMMENT", null, "Thread 1 non-broadcast reply", List.of(),
				r1Root.seq(), false);
		ChannelEvent r2Root = store.postMessage(ch, "bob", "PROPOSAL", "Thread 2", "Second thread root", List.of());
		ChannelEvent r2Reply1 = store.postMessage(ch, "alice", "COMMENT", null, "Thread 2 reply", List.of(),
				r2Root.seq(), false);
		ChannelEvent r1Reply2Broadcast = store.postMessage(ch, "alice", "ADVICE", null, "Thread 1 broadcast reply",
				List.of(), r1Reply1.seq(), true);
		ChannelEvent tailTop = store.postMessage(ch, "bob", "CHAT", null, "Trailing top-level message", List.of());
		// Advance global seq in sibling channel so global seq > ch's lastEventSeq
		store.postMessage(siblingCh, "alice", "CHAT", null, "Sibling event", List.of());

		// 1. SQL LIKE false-positive & multi-thread isolation
		List<ThreadSummary> summaries = store.listThreadSummaries(ch);
		assertEquals(2, summaries.size());
		assertEquals(List.of(r1Root.seq(), r2Root.seq()), summaries.stream().map(ThreadSummary::threadSeq).toList());

		ThreadView r1View = store.getThread(ch, r1Root.seq(), 0L, 50);
		assertEquals(2, r1View.replyCount());
		assertEquals(List.of(r1Reply1.seq(), r1Reply2Broadcast.seq()),
				r1View.replies().stream().map(ChannelEvent::seq).toList());

		PollResult fullThreadPoll = store.pollEventsWithCursor(ch, 0L, 50, Set.of(), null, r1Reply1.seq(), true);
		assertEquals(List.of(r1Root.seq(), r1Reply1.seq(), r1Reply2Broadcast.seq()),
				fullThreadPoll.events().stream().map(ChannelEvent::seq).toList());
		assertEquals(tailTop.seq(), fullThreadPoll.scannedThroughSeq());
		assertEquals(tailTop.channelSeq(), fullThreadPoll.scannedThroughChannelSeq());

		// 2. Limit-1 thread pagination cursors stop on exact returned rows until exhausted
		PollResult p1 = store.pollEventsWithCursor(ch, 0L, 1, Set.of(), null, r1Root.seq(), true);
		assertEquals(List.of(r1Root.seq()), p1.events().stream().map(ChannelEvent::seq).toList());
		assertEquals(r1Root.seq(), p1.scannedThroughSeq());
		assertEquals(r1Root.channelSeq(), p1.scannedThroughChannelSeq());

		PollResult p2 = store.pollEventsWithCursor(ch, p1.scannedThroughSeq(), 1, Set.of(), null, r1Root.seq(), true);
		assertEquals(List.of(r1Reply1.seq()), p2.events().stream().map(ChannelEvent::seq).toList());
		assertEquals(r1Reply1.seq(), p2.scannedThroughSeq());
		assertEquals(r1Reply1.channelSeq(), p2.scannedThroughChannelSeq());

		PollResult p3 = store.pollEventsWithCursor(ch, p2.scannedThroughSeq(), 5, Set.of(), null, r1Root.seq(), true);
		assertEquals(List.of(r1Reply2Broadcast.seq()), p3.events().stream().map(ChannelEvent::seq).toList());
		assertEquals(tailTop.seq(), p3.scannedThroughSeq());
		assertEquals(tailTop.channelSeq(), p3.scannedThroughChannelSeq());

		// 3. Channel stream with includeThreadReplies=false excludes non-broadcast replies & keeps broadcast replies
		PollResult topAndBroadcast = store.pollEventsWithCursor(ch, r1Root.seq() - 1, 50, Set.of(), null, null, false);
		List<Long> streamSeqs = topAndBroadcast.events().stream().map(ChannelEvent::seq).toList();
		assertEquals(
				List.of(r1Root.seq(), falsePositiveSubject.seq(), r2Root.seq(), r1Reply2Broadcast.seq(), tailTop.seq()),
				streamSeqs);
		assertFalse(streamSeqs.contains(r1Reply1.seq()));
		assertFalse(streamSeqs.contains(r2Reply1.seq()));
		assertEquals(tailTop.seq(), topAndBroadcast.scannedThroughSeq());
		assertEquals(tailTop.channelSeq(), topAndBroadcast.scannedThroughChannelSeq());

		// HitLimit on includeThreadReplies=false keeps cursor on last returned event
		PollResult topPage = store.pollEventsWithCursor(ch, r1Root.seq() - 1, 4, Set.of(), null, null, false);
		assertEquals(4, topPage.events().size());
		assertEquals(r1Reply2Broadcast.seq(), topPage.scannedThroughSeq());
		assertEquals(r1Reply2Broadcast.channelSeq(), topPage.scannedThroughChannelSeq());

		// Mutually exclusive combination rejected
		assertThrows(IllegalArgumentException.class,
				() -> store.pollEventsWithCursor(ch, 0L, 10, Set.of(), null, r1Root.seq(), false));
	}

	@Test
	void compactionPreservesThreadDetailsAndSpokeHandlesLegacyAndV2Hubs() throws Exception {
		String ch = "thread-cluster-ch";
		var join = store.joinChannel(ch, "coord", "Coord", "agy", null, null, "COORDINATOR", false, null);
		store.joinChannel(ch, "bob", "Bob", "codex", null, null, null, false, null);
		ChannelEvent root = store.postMessage(ch, "coord", "PROPOSAL", "Thread", "Initial proposal", List.of());
		ChannelEvent reply = store.postMessage(ch, "bob", "SUGGESTION", null,
				"Long thread suggestion body for compaction testing", List.of(), root.seq(), true);
		ChannelEvent nested = store.postMessage(ch, "coord", "ADVICE", null, "Nested reply body for compaction",
				List.of(), reply.seq(), false);

		// E-6: TigerTeamEventView compaction preserves threadSeq, replyToSeq, broadcast, autoMentions
		TigerTeamEventView compactView = new TigerTeamEventView(false, 12);
		ChannelEvent compactedReply = compactView.apply(List.of(reply)).getFirst();
		assertEquals(root.seq(), compactedReply.threadSeq());
		assertTrue(compactedReply.threadBroadcast());
		assertEquals(List.of("coord"), compactedReply.details().get("autoMentions"));
		assertEquals(Boolean.TRUE, compactedReply.details().get("bodyOmitted"));

		ChannelEvent compactedNested = compactView.apply(List.of(nested)).getFirst();
		assertEquals(root.seq(), compactedNested.threadSeq());
		assertEquals(reply.seq(), compactedNested.replyToSeq());
		assertFalse(compactedNested.threadBroadcast());

		// Idempotent replay with single "postMessage" literal returns identical threaded event without duplicate insert
		long beforeIdemSeq = store.latestEventSeq(ch);
		ChannelEvent firstIdem = (ChannelEvent) store.executeIdempotentRpc("req-thread-1", "postThreadedMessage",
				() -> store.postMessage(ch, "bob", "COMMENT", null, "Idempotent threaded post", List.of(), root.seq(),
						false));
		ChannelEvent replayedIdem = (ChannelEvent) store.executeIdempotentRpc("req-thread-1", "postMessage", () -> store
				.postMessage(ch, "bob", "COMMENT", null, "Idempotent threaded post", List.of(), root.seq(), false));
		assertEquals(firstIdem.seq(), replayedIdem.seq());
		assertEquals(root.seq(), replayedIdem.threadSeq());
		assertEquals(beforeIdemSeq + 1, store.latestEventSeq(ch));

		// Simulated Hub test covering: (a) protocol 1 Hub, (b) pre-thread protocol 2 Hub, and (c) full v2 Hub
		ChannelState baseState = store.getChannelState(ch, "coord", 20);
		String secret = cluster.effectiveLoopbackClusterSecret();
		String now = Instant.now().toString();
		ClusterSnapshot baseline = store.exportClusterSnapshot("base", 1L);
		long hubEpoch = cluster.getClusterStatus().epoch() + 2;
		long hubSeq = baseline.globalLastSeq() + 1;
		AtomicReference<String> hubProtocol = new AtomicReference<>("1");
		AtomicReference<Boolean> hubSupportsThreads = new AtomicReference<>(false);
		List<String> seenRpcOps = new CopyOnWriteArrayList<>();

		HttpServer hubServer = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
		hubServer.setExecutor(Executors.newCachedThreadPool());
		String hubUrl = "http://127.0.0.1:" + hubServer.getAddress().getPort();
		ClusterSnapshot hubSnapshot = new ClusterSnapshot("sim-hub", hubEpoch, hubSeq, "/sim-dir", baseline.clusterId(),
				"sim-hub-storage-id", baseline.channels(), baseline.members(), baseline.memberTokenHashes(),
				baseline.documents(), baseline.events());

		hubServer.createContext("/api/cluster/hello", ex -> {
			String nonce = ex.getRequestHeaders().getFirst(TigerTeamTlsAndAuth.HEADER_HELLO_NONCE);
			ex.getResponseHeaders().add(TigerTeamTlsAndAuth.HEADER_SERVER_PROOF, TigerTeamTlsAndAuth
					.computeHelloServerProof(secret, TigerTeamTlsAndAuth.LOOPBACK_CHANNEL_BINDING, nonce));
			respond(ex, 200, "{\"ok\":true}", hubProtocol.get());
		});
		hubServer.createContext("/api/cluster/health", ex -> respond(ex, 200,
				mapper.writeValueAsString(new HubHealth("sim-hub", ClusterMode.HUB, hubEpoch, hubSeq, hubUrl, hubUrl,
						"Linux", "x86_64", "/sim-dir", now, baseline.clusterId(), "sim-hub-storage-id")),
				hubProtocol.get()));
		hubServer.createContext("/api/cluster/heartbeat", ex -> respond(ex, 200, "{\"ok\":true}", hubProtocol.get()));
		hubServer.createContext("/api/cluster/stream", ex -> {
			ex.getResponseHeaders().add("Content-Type", "text/event-stream");
			ex.sendResponseHeaders(200, 0);
			ex.getResponseBody().write(": ok\n\n".getBytes(StandardCharsets.UTF_8));
			ex.getResponseBody().flush();
		});
		hubServer.createContext("/api/cluster/snapshot",
				ex -> respond(ex, 200, mapper.writeValueAsString(hubSnapshot), hubProtocol.get()));
		hubServer.createContext("/api/cluster/rpc", ex -> {
			JsonNode req = mapper.readTree(ex.getRequestBody().readAllBytes());
			String op = req.path("op").asString("");
			seenRpcOps.add(op);
			if ("postMessage".equals(op)) {
				ChannelEvent plain = new ChannelEvent(hubSeq + 10, ch, EventType.MESSAGE_POSTED, "coord", null,
						"coord: [CHAT] plain", Map.of("kind", "CHAT", "body", "plain"), List.of(), now, 10L);
				respond(ex, 200, mapper.writeValueAsString(Map.of("ok", true, "result", plain)), hubProtocol.get());
			} else if ("pollEventsWithCursor".equals(op)) {
				if ("1".equals(hubProtocol.get()) && req.path("args").path("typeFilter").toString().contains("LOCK_")) {
					respond(ex, 400,
							errorJson("IllegalArgumentException",
									"No enum constant se.hirt.mcp.tigerteam.TigerTeamModel.EventType.LOCK_RELEASED"),
							hubProtocol.get());
				} else {
					respond(ex, 200, mapper.writeValueAsString(
							Map.of("ok", true, "result", new PollResult(baseState.recentEvents(), hubSeq + 50, 50L))),
							hubProtocol.get());
				}
			} else if (hubSupportsThreads.get() && "postThreadedMessage".equals(op)) {
				long rSeq = req.path("args").path("replyToSeq").asLong(root.seq());
				ChannelEvent threaded = new ChannelEvent(hubSeq + 11, ch, EventType.MESSAGE_POSTED, "coord", null,
						"coord: [SUGGESTION thread:" + root.seq() + "] v2 reply",
						Map.of("kind", req.path("args").path("kind").asString("COMMENT"), "body",
								req.path("args").path("body").asString(""), "threadSeq", root.seq(), "replyToSeq",
								rSeq),
						List.of(), now, 11L);
				respond(ex, 200, mapper.writeValueAsString(Map.of("ok", true, "result", threaded)), hubProtocol.get());
			} else if (hubSupportsThreads.get() && "pollEventsThreaded".equals(op)) {
				PollResult localAns = store.pollEventsWithCursor(ch, req.path("args").path("afterSeq").asLong(0L),
						req.path("args").path("limit").asInt(50), Set.of(), null,
						req.path("args").has("threadSeq") ? req.path("args").path("threadSeq").asLong() : null,
						req.path("args").path("includeThreadReplies").asBoolean(true));
				respond(ex, 200, mapper.writeValueAsString(Map.of("ok", true, "result", localAns)), hubProtocol.get());
			} else {
				respond(ex, 400, errorJson("IllegalArgumentException", "Unknown cluster RPC op: " + op),
						hubProtocol.get());
			}
		});
		hubServer.start();

		try {
			cluster.becomeSpoke("sim-hub", hubUrl, hubEpoch);
			assertEquals(ClusterMode.SPOKE, cluster.getClusterStatus().mode());
			// Ensure member token is present for Spoke RPC calls
			assertNotNull(join.reconnectToken());

			// Y-1: Spoke Operator GET /threads and GET /threads/:seq make ZERO Hub RPCs; POST /messages returns 409
			seenRpcOps.clear();
			RestAssured.given().get("/api/channels/" + ch + "/threads").then().statusCode(200);
			RestAssured.given().get("/api/channels/" + ch + "/threads/" + root.seq()).then().statusCode(200);
			assertTrue(seenRpcOps.isEmpty(), "Operator /threads routes must read local replica with zero Hub RPCs");
			RestAssured.given().contentType(ContentType.JSON)
					.body(Map.of("body", "Blocked on spoke", "replyToSeq", root.seq()))
					.post("/api/channels/" + ch + "/messages").then().statusCode(409);

			// (a) Protocol 1 Hub AND (b) Wave-1 pre-thread Protocol 2 Hub both fail fast on threaded/v2-kind writes
			// and fall back to local replica on thread-filtered polls!
			for (String proto : List.of("1", "2")) {
				hubProtocol.set(proto);
				// Plain v1 postMessage succeeds via "postMessage"
				ChannelEvent plain = cluster.postMessage(ch, "coord", "CHAT", null, "plain", List.of());
				assertEquals("plain", plain.details().get("body"));

				for (Runnable unsupportedWrite : List.<Runnable> of(
						() -> cluster.postMessage(ch, "coord", "CHAT", null, "reply", List.of(), root.seq(), false),
						() -> cluster.postMessage(ch, "coord", "CHAT", null, "bcast", List.of(), null, true),
						() -> cluster.postMessage(ch, "coord", "SUGGESTION", null, "v2 kind", List.of()),
						() -> cluster.postMessage(ch, "coord", "PERMISSION_REQUEST", null, "perm", List.of()))) {
					IllegalStateException ex = assertThrows(IllegalStateException.class, unsupportedWrite::run);
					assertEquals(
							"Message threads and COMMENT/SUGGESTION/ADVICE/PERMISSION_REQUEST kinds are not supported by the active Hub",
							ex.getMessage());
				}

				// Thread-filtered polls evaluate cleanly against local replica (never advancing to remote hubSeq + 50!)
				PollResult localThread = cluster.pollEventsWithCursor(ch, 0L, 50, Set.of(), null, root.seq(), true);
				assertTrue(localThread.events().size() >= 3);
				assertTrue(localThread.scannedThroughSeq() <= baseline.globalLastSeq(),
						"Local fallback cursor must not jump to remote watermark");

				PollResult localTopStream = cluster.pollEventsWithCursor(ch, 0L, 50, Set.of(), null, null, false);
				assertFalse(localTopStream.events().stream().anyMatch(e -> e.seq() == nested.seq()));
			}

			// Protocol-1 lock-type filter fallback remains intact, while unrelated protocol-2 unknown ops still throw
			hubProtocol.set("1");
			assertTrue(
					cluster.pollEventsWithCursor(ch, 0L, 50, Set.of(EventType.LOCK_RELEASED), null).events().isEmpty());
			hubProtocol.set("2");
			assertThrows(IllegalArgumentException.class, () -> cluster.acquireLock(ch, "coord", "build", null, null));

			// (c) Full v2 Hub with postThreadedMessage & pollEventsThreaded enabled
			hubSupportsThreads.set(true);
			ChannelEvent v2Posted = cluster.postMessage(ch, "coord", "SUGGESTION", null, "v2 reply", List.of(),
					reply.seq(), false);
			assertEquals(root.seq(), v2Posted.threadSeq());
			assertEquals(reply.seq(), v2Posted.replyToSeq());

			PollResult v2Polled = cluster.pollEventsWithCursor(ch, 0L, 50, Set.of(), null, root.seq(), true);
			assertTrue(v2Polled.events().size() >= 3);
		} finally {
			hubServer.stop(0);
			cluster.disableMdnsAndEnsureHubForTest();
		}
		assertEquals(ClusterMode.HUB, cluster.getClusterStatus().mode());
	}

	private static Set<String> fieldNames(JsonNode objectNode) {
		Set<String> names = new LinkedHashSet<>();
		objectNode.propertyNames().forEach(names::add);
		return names;
	}

	private static List<String> toStringList(JsonNode arrayNode) {
		List<String> out = new ArrayList<>();
		if (arrayNode != null && arrayNode.isArray()) {
			for (JsonNode n : arrayNode) {
				out.add(n.asString(""));
			}
		}
		return out;
	}

	private static McpConnection stubConnection(String id) {
		return (McpConnection) Proxy.newProxyInstance(McpConnection.class.getClassLoader(),
				new Class<?>[] {McpConnection.class}, (proxy, method, args) -> {
					return switch (method.getName()) {
					case "id" -> id;
					case "status" -> McpConnection.Status.IN_OPERATION;
					case "equals" -> proxy == args[0];
					case "hashCode" -> id.hashCode();
					case "toString" -> "StubMcpConnection[" + id + "]";
					default -> method.getReturnType() == boolean.class ? Boolean.FALSE : null;
					};
				});
	}

	private static String errorJson(String type, String message) {
		return "{\"ok\":false,\"errorType\":\"" + type + "\",\"error\":\"" + message.replace("\"", "\\\"") + "\"}";
	}

	private static void respond(HttpExchange ex, int status, String body, String protocolVersion) throws IOException {
		byte[] bytes = body.getBytes(StandardCharsets.UTF_8);
		ex.getResponseHeaders().add("Content-Type", "application/json; charset=utf-8");
		ex.getResponseHeaders().add(TigerTeamClusterService.HEADER_PROTOCOL_VERSION, protocolVersion);
		ex.sendResponseHeaders(status, bytes.length);
		ex.getResponseBody().write(bytes);
		ex.getResponseBody().close();
	}
}
