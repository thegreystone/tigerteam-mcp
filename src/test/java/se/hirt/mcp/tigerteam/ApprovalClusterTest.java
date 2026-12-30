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
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;

import io.quarkiverse.mcp.server.McpConnection;
import se.hirt.mcp.tigerteam.TigerTeamModel.ApprovalDecision;
import se.hirt.mcp.tigerteam.TigerTeamModel.ApprovalRecord;

import static org.junit.jupiter.api.Assertions.*;

/** Requests at one node, decisions at another, and what is left after the Hub changes. */
class ApprovalClusterTest extends ClusterTestNodes {
	private static final String INPUT = "{\"command\":\"ls\"}";

	@AfterEach
	void noOperatorToken() {
		operatorToken = Optional.empty();
	}

	private void bind(Node node) {
		var connection = (McpConnection) Proxy.newProxyInstance(McpConnection.class.getClassLoader(),
				new Class<?>[] {McpConnection.class}, (proxy, method, args) -> switch (method.getName()) {
				case "id", "toString" -> "session-" + node.id;
				case "status" -> McpConnection.Status.IN_OPERATION;
				case "isTransient" -> false;
				case "hashCode" -> node.id;
				case "equals" -> proxy == args[0];
				default -> null;
				});
		node.events.bindSession(connection, null, CH, "writer", token);
	}

	private Node[] pair() throws Exception {
		var nodes = cluster(2);
		nodes[0].start();
		nodes[0].serve();
		nodes[1].start();
		joined(nodes[0], nodes[1]);
		bind(nodes[1]);
		return nodes;
	}

	private static ApprovalDecision decide(Node node, int seconds) {
		return node.cluster.decideAction(CH, "writer", "claude-code", "Bash", "/work", INPUT, "", seconds);
	}

	private static Map<String, Object> allow(ApprovalRecord r) {
		Map<String, Object> args = new LinkedHashMap<>();
		args.put("action", "resolve");
		args.put("channel", CH);
		args.put("approvalId", r.approvalId());
		args.put("decision", "ALLOW");
		args.put("expectedFingerprint", r.fingerprint());
		return args;
	}

	/**
	 * The coordinator may allow everything, as decided by an operator who sees this node's policy.
	 */
	private static Map<String, Object> anyCall(Node seen) {
		Map<String, Object> args = new LinkedHashMap<>();
		args.put("action", "policy");
		args.put("channel", CH);
		args.put("mode", "COORDINATOR_ANY");
		args.put("revision", seen.store.approvals().policy(CH).revision());
		return args;
	}

	private static ApprovalRecord pending(Node hub) throws Exception {
		await("no request arrived", 10, () -> !hub.store.approvals().list(CH, "PENDING", null).approvals().isEmpty());
		return hub.store.approvals().list(CH, "PENDING", null).approvals().getFirst();
	}

	@Test
	void aCallAtOneNodeRunsOnceAfterTheOperatorAllowsItAtTheHub() throws Exception {
		var nodes = pair();
		var answer = CompletableFuture.supplyAsync(() -> decide(nodes[1], 20));
		var request = pending(nodes[0]);
		assertFalse(answer.isDone());
		nodes[0].cluster.operatorApproval(allow(request), "console-loopback");
		assertEquals(new ApprovalDecision("ALLOW", request.approvalId(), ""), answer.get(20, TimeUnit.SECONDS));
		assertFalse(nodes[0].store.approvals().get(CH, request.approvalId()).consumedAt().isEmpty());
		// The next identical call needs a decision of its own.
		var next = decide(nodes[1], 0);
		assertEquals("PENDING", next.result());
		assertNotEquals(request.approvalId(), next.approvalId());
		assertTrue(next.reason().contains("Do not attempt the action another way"), next.reason());
		// The same call after a timeout finds the decision.
		nodes[0].cluster.operatorApproval(allow(pending(nodes[0])), "console-loopback");
		assertEquals(new ApprovalDecision("ALLOW", next.approvalId(), ""), decide(nodes[1], 0));
	}

	@Test
	void twoIdenticalCallsNeverShareOneGrant() throws Exception {
		var nodes = pair();
		var one = CompletableFuture.supplyAsync(() -> decide(nodes[1], 6));
		var two = CompletableFuture.supplyAsync(() -> decide(nodes[1], 6));
		var request = pending(nodes[0]);
		Thread.sleep(300);
		nodes[0].cluster.operatorApproval(allow(request), "console-loopback");
		var results = List.of(one.get(20, TimeUnit.SECONDS), two.get(20, TimeUnit.SECONDS));
		assertEquals(1, results.stream().filter(r -> r.result().equals("ALLOW")).count(), results.toString());
		var other = results.stream().filter(r -> !r.result().equals("ALLOW")).findFirst().orElseThrow();
		assertEquals("PENDING", other.result());
		assertNotEquals(request.approvalId(), other.approvalId());
	}

	@Test
	void aRefusalReachesTheCaller() throws Exception {
		var nodes = pair();
		var request = decide(nodes[1], 0);
		var args = allow(nodes[0].store.approvals().get(CH, request.approvalId()));
		args.put("decision", "DENY");
		args.put("reason", "too risky");
		nodes[0].cluster.operatorApproval(args, "console-loopback");
		var denied = decide(nodes[1], 0);
		assertEquals("DENY", denied.result());
		assertTrue(denied.reason().contains("too risky"), denied.reason());
	}

	@Test
	void onlyALiveSessionWithItsTokenCanAsk() throws Exception {
		var nodes = pair();
		assertEquals("UNAVAILABLE", decide(nodes[0], 0).result());
		// A token that is still known from an earlier session is not enough.
		nodes[0].events.rememberAgentToken(CH, "writer", token, 1);
		assertEquals("UNAVAILABLE", decide(nodes[0], 0).result());
		String real = token;
		token = "0".repeat(48);
		bind(nodes[1]);
		token = real;
		assertThrows(SecurityException.class, () -> nodes[1].cluster.requestApproval(CH, "writer", "May I?", "", null));
		assertEquals("UNAVAILABLE", decide(nodes[1], 0).result());
		assertTrue(nodes[0].store.approvals().list(CH, null, null).approvals().isEmpty());
	}

	@Test
	void anUnreachableHubNeverMeansYes() throws Exception {
		var nodes = pair();
		var request = decide(nodes[1], 0);
		nodes[0].cluster.operatorApproval(allow(nodes[0].store.approvals().get(CH, request.approvalId())),
				"console-loopback");
		cut.add("1>0/api/cluster/rpc");
		assertNotEquals("ALLOW", decide(nodes[1], 0).result());
	}

	@Test
	void theNextHubKeepsRequestsButHonoursNoGrant() throws Exception {
		var nodes = pair();
		var granted = decide(nodes[1], 0);
		nodes[0].cluster.operatorApproval(anyCall(nodes[0]), "console-loopback");
		var open = nodes[1].cluster.requestApproval(CH, "writer", "May I?", "", null);
		nodes[0].cluster.operatorApproval(allow(nodes[0].store.approvals().get(CH, granted.approvalId())),
				"console-loopback");
		await("the replica has not caught up", 10,
				() -> nodes[1].store.approvals().list(CH, "ALLOWED", null).approvals().size() == 1);
		assertEquals("COORDINATOR_ANY", nodes[1].store.approvals().policy(CH).effectiveMode());
		nodes[0].halt();
		nodes[1].serve();
		await("node 1 does not serve", 20, nodes[1]::hub);
		assertEquals("EXPIRED", nodes[1].store.approvals().get(CH, granted.approvalId()).state());
		assertEquals("PENDING", nodes[1].store.approvals().get(CH, open.approvalId()).state());
		assertTrue(nodes[1].store.approvals().policy(CH).suspended());
		var again = decide(nodes[1], 0);
		assertEquals("PENDING", again.result());
		assertNotEquals(granted.approvalId(), again.approvalId());
	}

	@Test
	void aNextHubWhoseClockIsBehindKeepsNoRequestForLonger() throws Exception {
		var nodes = pair();
		var open = nodes[1].cluster.requestApproval(CH, "writer", "May I?", "", null);
		await("the replica has not caught up", 10,
				() -> !nodes[1].store.approvals().list(CH, "PENDING", null).approvals().isEmpty());
		nodes[1].store.approvals().clock = () -> System.currentTimeMillis() - 3_600_000;
		nodes[0].halt();
		nodes[1].serve();
		await("the request still ends by the clock of the old Hub", 20,
				() -> java.time.Instant.parse(nodes[1].store.approvals().get(CH, open.approvalId()).expiresAt())
						.toEpochMilli() < System.currentTimeMillis() - 2_000_000);
	}

	@Test
	void theHubChecksTheOperatorTokenItself() throws Exception {
		operatorToken = Optional.of("operator-secret");
		var nodes = pair();
		var request = nodes[0].store.approvals().get(CH, decide(nodes[1], 0).approvalId());
		for (String wrong : new String[] {"", null, "operator-secre", "other"})
			assertThrows(SecurityException.class,
					() -> nodes[1].cluster.forwardOperatorApproval(allow(request), wrong));
		assertEquals("PENDING", nodes[0].store.approvals().get(CH, request.approvalId()).state());
		var done = nodes[1].cluster.forwardOperatorApproval(allow(request), "operator-secret");
		assertEquals("ALLOWED", done.get("state"));
		assertEquals("console-token", done.get("resolvedVia"));
		assertFalse(done.toString().contains("operator-secret"));
		assertFalse(nodes[0].has("operator-secret"));
	}

	@Test
	void aHubWithoutATokenAcceptsNoForwardedDecision() throws Exception {
		var nodes = pair();
		var request = nodes[0].store.approvals().get(CH, decide(nodes[1], 0).approvalId());
		for (String token : new String[] {"", null, "x"})
			assertThrows(SecurityException.class,
					() -> nodes[1].cluster.forwardOperatorApproval(allow(request), token));
	}

	@Test
	void theCoordinatorAnswersAQuestionFromAnotherNode() throws Exception {
		var nodes = pair();
		var other = nodes[0].store.joinChannel(CH, "helper", "Helper", "agy", null, null, null, false, null);
		nodes[0].events.rememberAgentToken(CH, "helper", other.reconnectToken(), 1);
		var question = nodes[0].cluster.requestApproval(CH, "helper", "May I?", "", null);
		var waiting = CompletableFuture.supplyAsync(() -> {
			try {
				return nodes[0].cluster.awaitDecision(CH, question, System.nanoTime() + TimeUnit.SECONDS.toNanos(15));
			} catch (InterruptedException e) {
				throw new IllegalStateException(e);
			}
		});
		var done = nodes[1].cluster.resolveApproval(CH, question.approvalId(), "writer", "ALLOW", "yes", null);
		assertEquals("ALLOWED", done.state());
		assertEquals(done, waiting.get(15, TimeUnit.SECONDS));
		assertEquals(List.of(done), nodes[1].cluster.listApprovals(CH, "ALLOWED", null).approvals());
		assertEquals(done, nodes[1].cluster.getApproval(CH, question.approvalId()));
	}

	@Test
	void aLostReplyChangesNothingAtTheSameHub() throws Exception {
		operatorToken = Optional.of("operator-secret");
		var nodes = pair();
		var request = nodes[0].store.approvals().get(CH, decide(nodes[1], 0).approvalId());
		var lost = new java.util.concurrent.atomic.AtomicInteger();
		nodes[0].loseReply.set(lost::incrementAndGet);
		assertEquals("ALLOWED",
				nodes[1].cluster.forwardOperatorApproval(allow(request), "operator-secret").get("state"));
		// Lost after the use: the same invocation gets the same answer.
		String path = "1>0/api/cluster/rpc";
		var calls = new java.util.concurrent.atomic.AtomicInteger();
		sending = to -> {
			if (to.equals(path) && calls.incrementAndGet() == 2)
				nodes[0].loseReply.set(lost::incrementAndGet);
		};
		assertEquals(new ApprovalDecision("ALLOW", request.approvalId(), ""), decide(nodes[1], 0));
		assertEquals(2, lost.get());
		// A repeated policy change does not undo what came in between.
		nodes[0].loseReply.set(() -> {
			lost.incrementAndGet();
			nodes[0].store.approvals().setPolicy(CH, "OPERATOR_ONLY", List.of(), null, "console-token");
		});
		await("the replica has not caught up", 10, () -> nodes[1].follows(nodes[0]));
		assertEquals("OPERATOR_ONLY",
				nodes[1].cluster.forwardOperatorApproval(anyCall(nodes[1]), "operator-secret").get("mode"));
		assertEquals(3, lost.get());
		assertEquals("OPERATOR_ONLY", nodes[0].store.approvals().policy(CH).mode());
	}

	/** Three nodes. The Hub carries out one more operation, but nobody hears of it, and it dies. */
	private void lostWithTheHub(java.util.function.BiFunction<Node, ApprovalRecord, Map<String, Object>> operation)
			throws Exception {
		operatorToken = Optional.of("operator-secret");
		var nodes = cluster(3);
		nodes[0].start();
		nodes[0].serve();
		nodes[1].start();
		nodes[2].start();
		joined(nodes[0], nodes[1], nodes[2]);
		bind(nodes[1]);
		var request = nodes[0].store.approvals().get(CH, decide(nodes[1], 0).approvalId());
		await("the replicas have not caught up", 10, () -> nodes[1].follows(nodes[0]) && nodes[2].follows(nodes[0])
				&& nodes[1].store.approvals().list(CH, "PENDING", null).approvals().equals(List.of(request)));
		cut.addAll(List.of("1>0/api/cluster/snapshot", "2>0/api/cluster/snapshot"));
		var args = operation.apply(nodes[1], request);
		var before = nodes[0].store.globalLastEventSeq();
		nodes[0].loseReply.set(() -> {
			nodes[0].router = null;
			cut.addAll(List.of("1>0", "2>0", "0>1", "0>2"));
		});
		var refused = assertThrows(IllegalStateException.class,
				() -> nodes[1].cluster.forwardOperatorApproval(args, "operator-secret"));
		assertTrue(nodes[0].store.globalLastEventSeq() > before, "the old Hub has carried it out");
		await("no new Hub", 25, () -> nodes[1].hub() || nodes[2].hub());
		var next = nodes[1].hub() ? nodes[1] : nodes[2];
		assertTrue(refused.getMessage().contains("Hub has changed"), refused.getMessage());
		assertEquals("PENDING", next.store.approvals().get(CH, request.approvalId()).state());
		assertEquals("OPERATOR_ONLY", next.store.approvals().policy(CH).effectiveMode());
	}

	@Test
	void anAllowThatIsRepeatedAtTheNextHubDoesNotCount() throws Exception {
		lostWithTheHub((node, request) -> allow(request));
	}

	@Test
	void aPolicyThatIsRepeatedAtTheNextHubDoesNotCount() throws Exception {
		lostWithTheHub((node, request) -> anyCall(node));
	}

	/**
	 * Three nodes. Another Hub is elected while node 1 still follows the old one, which then takes
	 * no decision: it is closed, or it answers that it is no Hub. Node 1 or 2 is the next Hub.
	 */
	private void neverArrived(
		boolean closed, int winner, java.util.function.BiFunction<Node, ApprovalRecord, Object> decide)
			throws Exception {
		operatorToken = Optional.of("operator-secret");
		var nodes = cluster(3);
		nodes[0].start();
		nodes[0].serve();
		nodes[1].start();
		nodes[2].start();
		joined(nodes[0], nodes[1], nodes[2]);
		bind(nodes[1]);
		var request = nodes[0].store.approvals().get(CH, decide(nodes[1], 0).approvalId());
		await("the replicas have not caught up", 10, () -> nodes[1].follows(nodes[0]) && nodes[2].follows(nodes[0])
				&& nodes[1].store.approvals().list(CH, "PENDING", null).approvals().equals(List.of(request)));
		long epoch = nodes[0].epoch();
		int loser = 3 - winner;
		// Without the pre-vote the winner does not wait for the loser either.
		for (String ballot : List.of("prevote", "vote"))
			cut.add(loser + ">" + winner + "/api/cluster/" + ballot);
		var reached = new java.util.concurrent.atomic.AtomicInteger();
		// The decision is on its way to the old Hub when that one ends.
		var first = new java.util.concurrent.atomic.AtomicBoolean(true);
		sending = to -> {
			if (!to.equals("1>0/api/cluster/rpc") || !first.getAndSet(false))
				return;
			try {
				if (closed)
					nodes[0].server.close().toCompletionStage().toCompletableFuture().get(5, TimeUnit.SECONDS);
				else {
					var refusing = io.vertx.ext.web.Router.router(vertx);
					refusing.post("/api/cluster/rpc").handler(ctx -> {
						reached.incrementAndGet();
						ctx.response().setStatusCode(409).putHeader("Content-Type", "application/json")
								.end("{\"ok\":false,\"errorType\":\"NotHubException\",\"error\":\"no Hub\"}");
					});
					refusing.route().handler(ctx -> ctx.response().setStatusCode(503).end("{}"));
					nodes[0].router = refusing;
				}
				await(() -> "no new Hub: " + state(), 25, () -> nodes[winner].hub());
			} catch (Exception e) {
				throw new IllegalStateException(e);
			}
		};
		decide.apply(nodes[1], request);
		assertFalse(first.get(), "the decision was meant for the old Hub");
		assertEquals(closed ? 0 : 1, reached.get());
		assertEquals("PENDING", nodes[0].store.approvals().get(CH, request.approvalId()).state());
		var done = nodes[winner].store.approvals().get(CH, request.approvalId());
		assertEquals("ALLOWED", done.state());
		assertTrue(done.grantEpoch() > epoch);
	}

	private static Object operatorAllows(Node node, ApprovalRecord request) {
		return node.cluster.forwardOperatorApproval(allow(request), "operator-secret");
	}

	@Test
	void anAllowThatFoundTheOldHubClosedCountsAtTheNext() throws Exception {
		neverArrived(true, 2, ApprovalClusterTest::operatorAllows);
	}

	@Test
	void anAllowThatFoundTheOldHubClosedCountsHereIfThisIsTheNext() throws Exception {
		neverArrived(true, 1, ApprovalClusterTest::operatorAllows);
	}

	@Test
	void anAllowThatFoundNoHubCountsAtTheNext() throws Exception {
		neverArrived(false, 2, ApprovalClusterTest::operatorAllows);
	}

	@Test
	void anAllowThatFoundNoHubCountsHereIfThisIsTheNext() throws Exception {
		neverArrived(false, 1, ApprovalClusterTest::operatorAllows);
	}

	/** Runs the action in front of the call that would use the grant. */
	private void beforeTheUse(Runnable action) {
		var calls = new java.util.concurrent.atomic.AtomicInteger();
		sending = to -> {
			if (to.equals("1>0/api/cluster/rpc") && calls.incrementAndGet() == 2)
				action.run();
		};
	}

	@Test
	void aWaitingCallNeverUsesTheGrantOfALaterSession() throws Exception {
		var nodes = pair();
		var hub = nodes[0].store;
		var old = decide(nodes[1], 0);
		nodes[0].cluster.operatorApproval(allow(hub.approvals().get(CH, old.approvalId())), "console-loopback");
		var later = new java.util.concurrent.atomic.AtomicReference<ApprovalRecord>();
		beforeTheUse(() -> {
			hub.resetMemberSessionToken(CH, "writer", "operator", "a new process");
			token = hub.joinChannel(CH, "writer", "Writer", "agy", null, null, null, false, null).reconnectToken();
			bind(nodes[1]);
			var asked = hub.approvals().matchOrCreate(CH, "writer", token,
					ApprovalAction.of("claude-code", "Bash", "/work", INPUT).json(), "");
			nodes[0].cluster.operatorApproval(allow(asked), "console-loopback");
			later.set(asked);
		});
		assertEquals("UNAVAILABLE", decide(nodes[1], 0).result());
		assertEquals("CANCELLED", hub.approvals().get(CH, old.approvalId()).state());
		assertEquals("", hub.approvals().get(CH, later.get().approvalId()).consumedAt());
		assertEquals(2, hub.approvals().list(CH, null, null).approvals().size(), "the old call asked for nothing new");
		// The new session uses its own.
		assertEquals(new ApprovalDecision("ALLOW", later.get().approvalId(), ""), decide(nodes[1], 0));
	}

	@Test
	void aGrantThatEndsBeforeTheUseIsARefusal() throws Exception {
		var nodes = pair();
		var hub = nodes[0].store;
		var request = decide(nodes[1], 0);
		nodes[0].cluster.operatorApproval(allow(hub.approvals().get(CH, request.approvalId())), "console-loopback");
		beforeTheUse(() -> hub.approvals().resolve(CH, request.approvalId(), "writer", token, "CANCEL", "not now", null,
				null));
		var cancelled = decide(nodes[1], 0);
		assertEquals("DENY", cancelled.result());
		assertEquals(request.approvalId(), cancelled.approvalId());
		assertTrue(cancelled.reason().contains("CANCELLED: not now"), cancelled.reason());
		assertEquals(1, hub.approvals().list(CH, null, null).approvals().size());
		// The same by time.
		sending = to -> {
		};
		var next = decide(nodes[1], 0);
		nodes[0].cluster.operatorApproval(allow(hub.approvals().get(CH, next.approvalId())), "console-loopback");
		beforeTheUse(() -> hub.approvals().clock = () -> System.currentTimeMillis() + 601_000);
		var expired = decide(nodes[1], 0);
		assertEquals("DENY", expired.result());
		assertTrue(expired.reason().contains("EXPIRED: it was not used in time"), expired.reason());
		assertEquals(2, hub.approvals().list(CH, null, null).approvals().size());
	}

	@Test
	void aCopyFromBeforeTheHubChangeShowsNoRightsOfTheCoordinator() throws Exception {
		var nodes = cluster(3);
		nodes[0].start();
		nodes[0].serve();
		nodes[1].start();
		nodes[2].start();
		joined(nodes[0], nodes[1], nodes[2]);
		nodes[0].cluster.operatorApproval(anyCall(nodes[0]), "console-loopback");
		await("the replicas have not caught up", 10,
				() -> nodes[1].cluster.approvalPolicy(CH).effectiveMode().equals("COORDINATOR_ANY")
						&& nodes[2].cluster.approvalPolicy(CH).effectiveMode().equals("COORDINATOR_ANY"));
		cut.addAll(List.of("1>2/api/cluster/snapshot", "2>1/api/cluster/snapshot"));
		nodes[0].halt();
		await("no new Hub", 25, () -> nodes[1].hub() || nodes[2].hub());
		var next = nodes[1].hub() ? nodes[1] : nodes[2];
		var behind = nodes[1].hub() ? nodes[2] : nodes[1];
		await("the other node does not follow", 25,
				() -> next.cluster.nodeId().equals(behind.cluster.getLocalClusterStatus().activeHubNodeId()));
		assertFalse(behind.store.approvals().policy(CH).suspended(), "its copy is old");
		var shown = behind.cluster.approvalPolicy(CH);
		assertTrue(shown.suspended());
		assertEquals("OPERATOR_ONLY", shown.effectiveMode());
	}

	/** An identical call uses the grant first. Before this one asks again, its session ends. */
	private void endsAfterALostRace(boolean atTheHub) throws Exception {
		var nodes = pair();
		var hub = nodes[0].store;
		var request = hub.approvals().get(CH, decide(nodes[1], 0).approvalId());
		nodes[0].cluster.operatorApproval(allow(request), "console-loopback");
		String first = token;
		Runnable replaced = () -> {
			if (atTheHub) {
				hub.resetMemberSessionToken(CH, "writer", "operator", "a new process");
				token = hub.joinChannel(CH, "writer", "Writer", "agy", null, null, null, false, null).reconnectToken();
			} else
				token = "0".repeat(48);
			bind(nodes[1]);
		};
		var calls = new java.util.concurrent.atomic.AtomicInteger();
		sending = to -> {
			if (!to.equals("1>0/api/cluster/rpc"))
				return;
			int call = calls.incrementAndGet();
			if (call == 2)
				hub.approvals().consume(CH, request.approvalId(), "writer", first, request.fingerprint(), "faster");
			if (call == (atTheHub ? 3 : 2))
				replaced.run();
		};
		assertEquals("UNAVAILABLE", decide(nodes[1], 0).result());
		assertEquals(atTheHub ? 3 : 2, calls.get());
		assertEquals(1, hub.approvals().list(CH, null, null).approvals().size());
	}

	@Test
	void aSessionReplacedAtTheHubAfterALostRaceAsksForNothing() throws Exception {
		endsAfterALostRace(true);
	}

	@Test
	void aSessionReplacedHereAfterALostRaceAsksForNothing() throws Exception {
		endsAfterALostRace(false);
	}
}
