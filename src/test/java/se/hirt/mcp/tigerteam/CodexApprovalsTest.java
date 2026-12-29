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

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import se.hirt.mcp.tigerteam.CodexApprovals.Decision;
import se.hirt.mcp.tigerteam.CodexApprovals.Request;
import se.hirt.mcp.tigerteam.CodexApprovals.Verdict;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.node.ObjectNode;

import java.time.Duration;
import java.util.List;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;

import static org.junit.jupiter.api.Assertions.*;
import static se.hirt.mcp.tigerteam.WatchMcpClient.JSON;

class CodexApprovalsTest {
	private static final String COMMAND = "item/commandExecution/requestApproval",
			FILE = "item/fileChange/requestApproval";

	private record Asked(Request request, CompletableFuture<Decision> decision) {
	}

	private final BlockingQueue<Asked> asked = new LinkedBlockingQueue<>();
	private final List<String> retired = new CopyOnWriteArrayList<>();
	private final BlockingQueue<JsonNode> sent = new LinkedBlockingQueue<>();
	private final CodexApprovals.Callback broker = new CodexApprovals.Callback() {
		@Override
		public CompletionStage<Decision> decide(Request request) {
			CompletableFuture<Decision> decision = new CompletableFuture<>();
			asked.add(new Asked(request, decision));
			return decision;
		}

		@Override
		public void retired(String localId) {
			retired.add(localId);
		}
	};
	private CodexApprovals approvals = approvals(broker, Duration.ofSeconds(30));

	private CodexApprovals approvals(CodexApprovals.Callback callback, Duration lifetime) {
		CodexApprovals a = new CodexApprovals(callback, lifetime, (id, field, content) -> {
			ObjectNode message = JSON.createObjectNode();
			message.set("id", id);
			message.set(field, content);
			sent.add(message);
		});
		a.bind("thr");
		return a;
	}

	@AfterEach
	void close() {
		approvals.close();
	}

	private void codex(String json) {
		approvals.onMessage(JSON.readTree(json.replace('\'', '"')));
	}

	private void commandStarts() {
		codex("{'method':'item/started','params':{'threadId':'thr','turnId':'t','item':{'type':'commandExecution','id':'i','command':'rm x','cwd':'/w'}}}");
	}

	private void fileChangeStarts() {
		codex("{'method':'item/started','params':{'threadId':'thr','turnId':'t','item':{'type':'fileChange','id':'i','changes':[{'path':'/w/a','kind':{'type':'update','move_path':'/w/b'},'diff':'@@ full'}]}}}");
	}

	private void ask(String id, String method, String more) {
		codex("{'id':" + id + ",'method':'" + method
				+ "','params':{'threadId':'thr','turnId':'t','itemId':'i','startedAtMs':1" + more + "}}");
	}

	private Asked next() throws InterruptedException {
		Asked a = asked.poll(5, TimeUnit.SECONDS);
		assertNotNull(a);
		return a;
	}

	private JsonNode answer() throws InterruptedException {
		JsonNode a = sent.poll(5, TimeUnit.SECONDS);
		assertNotNull(a);
		return a;
	}

	private void assertDeclinedLocally() throws InterruptedException {
		assertEquals("decline", answer().path("result").path("decision").asString());
		assertTrue(asked.isEmpty());
	}

	@Test
	void anAllowedCommandIsAcceptedOnceWithItsOwnId() throws InterruptedException {
		commandStarts();
		ask("'seven'", COMMAND,
				",'kind':'command','command':'rm x','cwd':'/w','reason':'why','approvalId':null,'environmentId':'local','proposedExecpolicyAmendment':['rm'],'availableDecisions':['accept',{'acceptWithExecpolicyAmendment':{}},'cancel']");
		Asked a = next();
		assertEquals(new CodexApprovals.Command("rm x", "/w"), a.request().action());
		assertTrue(sent.isEmpty());
		a.decision().complete(new Decision(Verdict.ALLOW_ONCE, null));
		JsonNode reply = answer();
		assertEquals("seven", reply.path("id").asString());
		assertEquals("{\"decision\":\"accept\"}", reply.path("result").toString());
		assertEquals(List.of(a.request().localId()), retired);
		// Codex confirms afterwards. That causes no second answer.
		codex("{'method':'serverRequest/resolved','params':{'threadId':'thr','requestId':'seven'}}");
		assertNull(sent.poll(50, TimeUnit.MILLISECONDS));
	}

	@Test
	void aFileChangeIsPassedOnCompletely() throws InterruptedException {
		fileChangeStarts();
		ask("0", FILE, ",'reason':null,'grantRoot':null");
		Asked a = next();
		assertEquals(
				new CodexApprovals.FileChange(List.of(new CodexApprovals.Change("/w/a", "update", "/w/b", "@@ full"))),
				a.request().action());
		a.decision().complete(new Decision(Verdict.DENY, "no"));
		assertEquals("decline", answer().path("result").path("decision").asString());
	}

	@Test
	void aChangedActionIsNotCoveredByTheDecision() throws InterruptedException {
		fileChangeStarts();
		ask("0", FILE, "");
		Asked a = next();
		codex("{'method':'item/fileChange/patchUpdated','params':{'threadId':'thr','turnId':'t','itemId':'i','changes':[{'path':'/w/a','kind':{'type':'delete'},'diff':'x'}]}}");
		a.decision().complete(new Decision(Verdict.ALLOW_ONCE, null));
		assertEquals("decline", answer().path("result").path("decision").asString());
	}

	@ParameterizedTest
	@ValueSource(strings = {"{'method':'serverRequest/resolved','params':{'threadId':'thr','requestId':0}}",
			"{'method':'turn/completed','params':{'threadId':'thr','turn':{'id':'t'}}}",
			"{'method':'item/completed','params':{'threadId':'thr','turnId':'t','item':{'id':'i'}}}"})
	void aLateDecisionIsNotSent(String end) throws InterruptedException {
		commandStarts();
		ask("0", COMMAND, ",'command':'rm x','cwd':'/w'");
		Asked a = next();
		codex(end);
		a.decision().complete(new Decision(Verdict.ALLOW_ONCE, null));
		assertNull(sent.poll(50, TimeUnit.MILLISECONDS));
		assertEquals(List.of(a.request().localId()), retired);
	}

	@ParameterizedTest
	@ValueSource(strings = {"{'method':'turn/completed','params':{'threadId':'thr','turn':{'id':'t'}}}",
			"{'method':'item/completed','params':{'threadId':'thr','turnId':'t','item':{'id':'i'}}}"})
	void aDecisionWhileTheItemEndsIsNotSent(String end) throws InterruptedException {
		// The broker decides on every request as soon as it hears that the first one is over.
		List<Asked> open = new CopyOnWriteArrayList<>();
		approvals.close();
		approvals = approvals(new CodexApprovals.Callback() {
			@Override
			public CompletionStage<Decision> decide(Request request) {
				return broker.decide(request);
			}

			@Override
			public void retired(String localId) {
				retired.add(localId);
				open.forEach(a -> a.decision().complete(new Decision(Verdict.DENY, null)));
			}
		}, Duration.ofSeconds(30));
		commandStarts();
		ask("0", COMMAND, ",'command':'rm x','cwd':'/w'");
		ask("1", COMMAND, ",'command':'rm x','cwd':'/w'");
		open.add(next());
		open.add(next());
		codex(end);
		assertNull(sent.poll(100, TimeUnit.MILLISECONDS));
		assertEquals(2, retired.size());
	}

	@Test
	void eventsOfOtherThreadsAndTurnsChangeNothing() throws InterruptedException {
		commandStarts();
		ask("0", COMMAND, ",'command':'rm x','cwd':'/w'");
		Asked a = next();
		codex("{'method':'turn/completed','params':{'threadId':'other','turn':{'id':'t'}}}");
		codex("{'method':'serverRequest/resolved','params':{'threadId':'other','requestId':0}}");
		codex("{'method':'turn/completed','params':{'threadId':'thr','turn':{'id':'t2'}}}");
		a.decision().complete(new Decision(Verdict.ALLOW_ONCE, null));
		assertEquals("accept", answer().path("result").path("decision").asString());
	}

	@Test
	void noDecisionAnErrorOrExpiryDeclines() throws InterruptedException {
		commandStarts();
		ask("0", COMMAND, ",'command':'rm x','cwd':'/w'");
		next().decision().complete(new Decision(Verdict.NO_DECISION, null));
		assertEquals("decline", answer().path("result").path("decision").asString());
		ask("1", COMMAND, ",'command':'rm x','cwd':'/w'");
		next().decision().completeExceptionally(new IllegalStateException());
		assertEquals("decline", answer().path("result").path("decision").asString());
		approvals.close();
		approvals = approvals(broker, Duration.ofMillis(50));
		commandStarts();
		ask("2", COMMAND, ",'command':'rm x','cwd':'/w'");
		Asked late = next();
		assertEquals("decline", answer().path("result").path("decision").asString());
		late.decision().complete(new Decision(Verdict.ALLOW_ONCE, null));
		assertNull(sent.poll(50, TimeUnit.MILLISECONDS));
		approvals.close();
		approvals = approvals(null, Duration.ofSeconds(30));
		commandStarts();
		ask("3", COMMAND, ",'command':'rm x','cwd':'/w'");
		assertDeclinedLocally();
	}

	@ParameterizedTest
	@ValueSource(strings = {",'command':'rm y','cwd':'/w'", ",'command':'rm x','cwd':'/other'", ",'cwd':'/w'",
			",'command':'rm x'", ",'command':'rm x','cwd':'/w','kind':'writeStdin'",
			",'command':'rm x','cwd':'/w','environmentId':'remote'", ",'command':'rm x','cwd':'/w','approvalId':'part'",
			",'command':'rm x','cwd':'/w','networkApprovalContext':{'host':'h'}",
			",'command':'rm x','cwd':'/w','someNewScope':true",
			",'command':'rm x','cwd':'/w','availableDecisions':['acceptForSession','cancel']"})
	void anIncompleteOrWiderCommandIsNeverAsked(String more) throws InterruptedException {
		commandStarts();
		ask("0", COMMAND, more);
		assertDeclinedLocally();
	}

	@Test
	void anUnknownItemWiderGrantOrOversizedChangeIsNeverAsked() throws InterruptedException {
		ask("0", COMMAND, ",'command':'rm x','cwd':'/w'");
		assertDeclinedLocally();
		fileChangeStarts();
		ask("1", FILE, ",'grantRoot':'/w'");
		assertDeclinedLocally();
		ask("2", COMMAND, ",'command':'rm x','cwd':'/w'");
		assertDeclinedLocally();
		// Same turn and item numbers, but another thread.
		codex("{'id':4,'method':'" + FILE
				+ "','params':{'threadId':'other','turnId':'t','itemId':'i','startedAtMs':1}}");
		assertDeclinedLocally();
		codex("{'method':'item/started','params':{'threadId':'thr','turnId':'t','item':{'type':'fileChange','id':'i','changes':[{'path':'/w/a','kind':{'type':'add'},'diff':'"
				+ "x".repeat(CodexApprovals.MAX_ACTION_BYTES) + "'}]}}}");
		ask("3", FILE, "");
		assertDeclinedLocally();
	}

	@Test
	void otherRequestsGetAnError() throws InterruptedException {
		for (String method : List.of("item/permissions/requestApproval", "item/tool/requestUserInput",
				"mcpServer/elicitation/request", "execCommandApproval", "something/new")) {
			ask("9", method, "");
			JsonNode reply = answer();
			assertEquals(-32601, reply.path("error").path("code").asInt());
			assertFalse(reply.has("result"));
		}
		assertTrue(asked.isEmpty());
	}

	@Test
	void aReusedIdOrTheEndOfTheChildRetiresTheRequest() throws InterruptedException {
		commandStarts();
		ask("0", COMMAND, ",'command':'rm x','cwd':'/w'");
		Asked first = next();
		ask("0", COMMAND, ",'command':'rm x','cwd':'/w'");
		assertEquals("decline", answer().path("result").path("decision").asString());
		first.decision().complete(new Decision(Verdict.ALLOW_ONCE, null));
		assertNull(sent.poll(50, TimeUnit.MILLISECONDS));
		ask("1", COMMAND, ",'command':'rm x','cwd':'/w'");
		Asked second = next();
		approvals.close();
		second.decision().complete(new Decision(Verdict.ALLOW_ONCE, null));
		assertNull(sent.poll(50, TimeUnit.MILLISECONDS));
		assertEquals(List.of(first.request().localId(), second.request().localId()), retired);
	}
}
