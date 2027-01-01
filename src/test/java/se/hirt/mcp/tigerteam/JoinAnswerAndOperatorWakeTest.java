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

import io.quarkiverse.mcp.server.Content;
import io.quarkiverse.mcp.server.McpConnection;
import io.quarkiverse.mcp.server.ResourceLink;
import io.quarkiverse.mcp.server.TextContent;
import io.quarkiverse.mcp.server.ToolResponse;
import io.quarkus.test.junit.QuarkusTest;
import jakarta.inject.Inject;
import org.junit.jupiter.api.Test;
import se.hirt.mcp.tigerteam.TigerTeamModel.ChannelEvent;
import se.hirt.mcp.tigerteam.TigerTeamModel.ChannelState;
import se.hirt.mcp.tigerteam.TigerTeamModel.EventType;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.ObjectMapper;

import java.lang.reflect.Proxy;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Set;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * TT-12a-2: a join answer that stays small in a channel with many documents, and a coordinator that
 * hears the operator's messages that name nobody.
 */
@QuarkusTest
class JoinAnswerAndOperatorWakeTest {

	@Inject
	TigerTeamTools tools;

	@Inject
	TigerTeamStore store;

	@Inject
	ObjectMapper mapper;

	@Test
	void joinListsOnlyPlanAndOwnStatusUnlessAskedForAll() throws Exception {
		String ch = "join-answer-docs";
		McpConnection coord = stubConnection("join-docs-coord");
		join(ch, "coord", "COORDINATOR", true, coord, null);
		for (int i = 0; i < 30; i++) {
			assertFalse(tools
					.writeDocument(ch, "notes/n" + i + ".md", "note " + i, null, 0L, null, null, null, "coord", coord)
					.isError());
		}

		ToolResponse small = join(ch, "alice", null, true, stubConnection("join-docs-alice"), null);
		JsonNode answer = json(small);
		List<String> names = new ArrayList<>();
		answer.path("state").path("documents").forEach(d -> names.add(d.path("name").asString()));
		assertEquals(Set.of("PLAN.md", "status/alice.md"), Set.copyOf(names));
		assertEquals(names.size(), links(small).size(), "one resource link for each listed document");
		assertTrue(answer.path("state").path("channel").path("documentCount").asInt() >= 32,
				"the count still names every document");

		// The small fields come before the state, so a client that cuts the answer short keeps them.
		String text = ((TextContent) small.firstContent()).text();
		int state = text.indexOf("\"state\"");
		for (String key : List.of("\"reconnectToken\"", "\"watchCommand\"", "\"codexWatchCommand\"",
				"\"codexQueueWatchCommand\"", "\"workerLoopHint\"")) {
			int at = text.indexOf(key);
			assertTrue(at >= 0 && at < state, key + " before state");
		}

		// The loop hint carries the worker contract, with its monitoring exception and permission limit, once.
		String hint = answer.path("workerLoopHint").asString();
		assertEquals(1, count(hint, "only to monitor"), hint);
		assertTrue(hint.contains("never widens those permissions"), hint);
		assertEquals(1, count(hint, "Call claimTask"), hint);

		ToolResponse full = join(ch, "bob", null, true, stubConnection("join-docs-bob"), true);
		assertTrue(json(full).path("state").path("documents").size() >= 32);
		assertEquals(json(full).path("state").path("documents").size(), links(full).size());
	}

	@Test
	void workerLoopHintStatesTheTaskRulesOnce() {
		String withInstructions = TigerTeamClusterService
				.workerLoopHint("Loop on waitForEvents. Call claimTask on joining, waking and finishing.", 120);
		assertEquals(1, count(withInstructions, "claimTask"));
		assertTrue(withInstructions.endsWith("Maximum wait: 120 seconds."));
		String bare = TigerTeamClusterService.workerLoopHint("", 60);
		assertEquals(TigerTeamTasks.HINT + " Maximum wait: 60 seconds.", bare);
	}

	@Test
	void coordinatorHearsUnaddressedTopLevelOperatorMessages() {
		ChannelEvent hi = message("operator", List.of(), Map.of("kind", "CHAT", "body", "Hi!"), null);
		assertTrue(TigerTeamStore.matchesAgentAttention(hi, "gemini", true));
		assertFalse(TigerTeamStore.matchesAgentAttention(hi, "claude", false), "collaborators are not woken");

		ChannelEvent reply = message("operator", List.of(), Map.of("kind", "CHAT", "threadSeq", 7L), null);
		assertFalse(TigerTeamStore.matchesAgentAttention(reply, "gemini", true), "thread replies have own rules");
		ChannelEvent addressed = message("operator", List.of("claude"), Map.of("kind", "CHAT"), null);
		assertFalse(TigerTeamStore.matchesAgentAttention(addressed, "gemini", true), "a named agent answers");
		assertTrue(TigerTeamStore.matchesAgentAttention(addressed, "claude", false));
		ChannelEvent server = message("operator", List.of(), Map.of("kind", "CHAT"), true);
		assertFalse(TigerTeamStore.matchesAgentAttention(server, "gemini", true), "housekeeping wakes nobody");
		ChannelEvent task = message("operator", List.of(), Map.of("kind", "TASK"), null);
		assertFalse(TigerTeamStore.matchesAgentAttention(task, "gemini", true));
		ChannelEvent agent = message("codex", List.of(), Map.of("kind", "CHAT"), null);
		assertFalse(TigerTeamStore.matchesAgentAttention(agent, "gemini", true));
	}

	@Test
	void relevantPollWakesTheCoordinatorForAQuickHi() {
		String ch = "operator-quick-hi";
		join(ch, "coord", "COORDINATOR", false, stubConnection("hi-coord"), null);
		join(ch, "alice", null, false, stubConnection("hi-alice"), null);
		long after = store.latestEventSeq(ch);
		ChannelEvent hi = store.postMessage(ch, TigerTeamModel.OPERATOR_ACTOR, "CHAT", null, "Hi!", List.of());
		assertEquals(List.of(hi.seq()),
				store.pollEvents(ch, after, 50, Set.of(), "coord").stream().map(ChannelEvent::seq).toList());
		assertTrue(store.pollEvents(ch, after, 50, Set.of(), "alice").isEmpty());
	}

	@Test
	void watcherWithoutRelevantPollFollowsTheSameRule() {
		JsonNode hi = mapper.readTree("""
				{"type":"MESSAGE_POSTED","actorId":"operator","mentions":[],"details":{"kind":"CHAT"}}""");
		assertTrue(TigerTeamWatch.legacyRelevant(hi, "MESSAGE_POSTED", "gemini", "gemini"));
		assertFalse(TigerTeamWatch.legacyRelevant(hi, "MESSAGE_POSTED", "claude", "gemini"));
		JsonNode own = mapper.readTree("""
				{"type":"MESSAGE_POSTED","actorId":"operator","mentions":["operator"],"details":{"kind":"CHAT"}}""");
		assertTrue(TigerTeamWatch.legacyRelevant(own, "MESSAGE_POSTED", "gemini", "gemini"));
		assertFalse(TigerTeamWatch.legacyRelevant(own, "MESSAGE_POSTED", "claude", "gemini"));
		JsonNode reply = mapper.readTree("""
				{"type":"MESSAGE_POSTED","actorId":"operator","mentions":[],"details":{"threadSeq":4}}""");
		assertFalse(TigerTeamWatch.legacyRelevant(reply, "MESSAGE_POSTED", "gemini", "gemini"));
		JsonNode server = mapper.readTree("""
				{"type":"MESSAGE_POSTED","actorId":"operator","mentions":[],"housekeeping":true,"details":{}}""");
		assertFalse(TigerTeamWatch.legacyRelevant(server, "MESSAGE_POSTED", "gemini", "gemini"));
		JsonNode carried = mapper.readTree("""
				{"type":"MESSAGE_POSTED","actorId":"operator","mentions":[],"details":{"carriedOver":{}}}""");
		assertFalse(TigerTeamWatch.legacyRelevant(carried, "MESSAGE_POSTED", "gemini", "gemini"));
	}

	@Test
	void shorterEventPreviewsKeepTheApprovals() {
		ChannelEvent ev = message("codex", List.of(), Map.of("kind", "CHAT", "body", "a long body"), null);
		ChannelState state = new ChannelState(null, null, List.of(), List.of(), List.of(ev), List.of(), true, Map.of(),
				List.of(), true);
		ChannelState shown = new TigerTeamEventView(false, null).apply(state, 20);
		assertTrue(shown.approvalsAvailable());
		assertTrue(shown.locksAvailable());
	}

	private ToolResponse join(
		String ch, String agent, String role, boolean statusDoc, McpConnection connection, Boolean allDocs) {
		ToolResponse response = tools.joinChannel(ch, agent, agent, "claude-code", null, null, null, null, role,
				statusDoc, null, null, null, null, null, 0, allDocs, connection, null);
		assertFalse(response.isError());
		return response;
	}

	private JsonNode json(ToolResponse response) {
		return mapper.readTree(((TextContent) response.firstContent()).text());
	}

	private static List<? extends Content> links(ToolResponse response) {
		return response.content().stream().filter(c -> c instanceof ResourceLink).toList();
	}

	private static int count(String text, String part) {
		int n = 0;
		for (int i = text.indexOf(part); i >= 0; i = text.indexOf(part, i + 1))
			n++;
		return n;
	}

	private static ChannelEvent message(
		String actor, List<String> mentions, Map<String, Object> details, Boolean housekeeping) {
		return new ChannelEvent(1L, "c", EventType.MESSAGE_POSTED, actor, null, "s", details, mentions,
				"2026-12-31T00:00:00Z", 1L, housekeeping);
	}

	private static McpConnection stubConnection(String id) {
		return (McpConnection) Proxy.newProxyInstance(McpConnection.class.getClassLoader(),
				new Class<?>[] {McpConnection.class}, (proxy, method, args) -> switch (method.getName()) {
				case "id" -> id;
				case "status" -> McpConnection.Status.IN_OPERATION;
				case "isTransient" -> false;
				case "equals" -> proxy == args[0];
				case "hashCode" -> System.identityHashCode(proxy);
				case "toString" -> "StubMcpConnection[" + id + "]";
				default -> null;
				});
	}
}
