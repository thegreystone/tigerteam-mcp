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
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.atomic.AtomicLong;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import se.hirt.mcp.tigerteam.TigerTeamModel.ApprovalRecord;
import se.hirt.mcp.tigerteam.TigerTeamModel.ChannelEvent;
import tools.jackson.databind.ObjectMapper;

import static org.junit.jupiter.api.Assertions.*;

/** The rules for requests, decisions and grants, on one store with a clock of its own. */
class ApprovalStoreTest {
	private static final String CH = "team";
	private static final String LS = action("ls");
	private final ObjectMapper mapper = new ObjectMapper();
	private final List<TigerTeamStore> stores = new ArrayList<>();
	private final AtomicLong now = new AtomicLong(1_800_000_000_000L);
	private boolean tokenRequired;
	private TigerTeamStore store;
	private ApprovalStore approvals;
	private String workerToken;
	private final Map<String, String> tokens = new java.util.HashMap<>();
	@TempDir
	Path root;

	@BeforeEach
	void start() {
		store = open("hub");
		approvals = store.approvals();
		store.recordLocalHubLeadership(store.allocateNextHubEpoch(5));
		store.createChannel(CH, "", "operator", "plan");
		join("boss", null, "COORDINATOR");
		workerToken = join("worker", null, null);
	}

	@AfterEach
	void close() {
		stores.forEach(TigerTeamStore::close);
	}

	private TigerTeamStore open(String name) {
		var s = new TigerTeamStore();
		s.mapper = mapper;
		s.config = (TigerTeamConfig) Proxy.newProxyInstance(TigerTeamConfig.class.getClassLoader(),
				new Class<?>[] {TigerTeamConfig.class}, (proxy, method, args) -> switch (method.getName()) {
				case "dataDir" -> root.resolve(name).toAbsolutePath().toString();
				case "leaseTimeoutSeconds" -> 10;
				case "lockOfflineGraceSeconds" -> 30;
				case "approvalPendingSeconds" -> 1800;
				case "approvalGrantSeconds", "approvalDenyCooldownSeconds" -> 600;
				case "approvalCoordinatorTimeoutSeconds" -> 300;
				case "approvalMaxOpen" -> 8;
				case "approvalRetentionSeconds" -> 604800;
				case "approvalAllowRequiresOperatorToken" -> tokenRequired;
				default -> {
					Class<?> type = method.getReturnType();
					yield type == boolean.class ? Boolean.FALSE
							: type == int.class ? Integer.valueOf(0) : type == Optional.class ? Optional.empty() : null;
				}
				});
		s.init();
		s.approvals().clock = now::get;
		stores.add(s);
		return s;
	}

	private String join(String agent, String token, String role) {
		String held = store.joinChannel(CH, agent, agent, "claude-code", null, null, null, null, null, null, role,
				false, null, "", true, token).reconnectToken();
		tokens.put(agent, held);
		return held;
	}

	private static String action(String command) {
		return ApprovalAction.of("claude-code", "Bash", "/work", "{\"command\":\"" + command + "\"}").json();
	}

	private ApprovalRecord request(String action) {
		return matchOrCreate("worker", action, "to look around");
	}

	private ApprovalRecord allow(ApprovalRecord r) {
		return operatorResolve(r.approvalId(), "ALLOW", "", r.fingerprint(), false, "console-loopback");
	}

	private ApprovalRecord use(ApprovalRecord r, String invocation) {
		return consume(r.approvalId(), "worker", r.fingerprint(), invocation);
	}

	private long epoch() {
		try (var conn = store.openConnection()) {
			return ApprovalStore.epoch(conn);
		} catch (java.sql.SQLException e) {
			throw new IllegalStateException(e);
		}
	}

	private ApprovalRecord ask(String agent, String question, String reason, Integer ttl) {
		return approvals.ask(CH, agent, tokens.get(agent), question, reason, ttl);
	}

	private ApprovalRecord matchOrCreate(String agent, String action, String reason) {
		return approvals.matchOrCreate(CH, agent, tokens.get(agent), action, reason);
	}

	private ApprovalRecord consume(String id, String agent, String fingerprint, String invocation) {
		return approvals.consume(CH, id, agent, tokens.get(agent), fingerprint, invocation);
	}

	private ApprovalRecord resolve(String id, String actor, String decision, String reason, String fingerprint) {
		return approvals.resolve(CH, id, actor, tokens.get(actor), decision, reason, fingerprint, epoch());
	}

	private ApprovalRecord operatorResolve(
		String id, String decision, String reason, String fingerprint, boolean add, String via) {
		return approvals.operatorResolve(CH, id, decision, reason, fingerprint, add, via, epoch());
	}

	private TigerTeamModel.ApprovalPolicy setPolicy(String mode, List<String> remove) {
		return approvals.setPolicy(CH, mode, remove, approvals.policy(CH).revision(), "console-loopback");
	}

	private ApprovalRecord current(ApprovalRecord r) {
		return approvals.get(CH, r.approvalId());
	}

	private void sweep() {
		store.expireStaleLeases(now.get(), System.nanoTime(), "hub");
	}

	private List<ChannelEvent> events() {
		return store.pollEvents(CH, 0, 500, null, null).stream()
				.filter(e -> e.details() != null && e.details().containsKey("approval")).toList();
	}

	private static void refused(
		Class<? extends Exception> type, String text, org.junit.jupiter.api.function.Executable call) {
		var e = assertThrows(type, call);
		assertTrue(e.getMessage().contains(text), e.getMessage());
	}

	@Test
	void anActionIsBoundInFull() {
		String a = ApprovalAction.of("claude-code", "Bash", "/w", "{\"b\":[1,{\"y\":1,\"x\":2}],\"command\":\"ls\"}")
				.json();
		assertEquals("{\"cwd\":\"/w\",\"harness\":\"claude-code\",\"input\":{\"b\":[1,{\"x\":2,\"y\":1}],"
				+ "\"command\":\"ls\"},\"tool\":\"Bash\"}", a);
		var base = ApprovalAction.of("agy", "run", "/w", "{\"n\":1.0}");
		for (String other : List.of("{\"n\":1.00000000000000000001}", "{\"n\":1}", "{\"n\":\"1.0\"}",
				"{\"n\":1.0,\"extra\":null}", "{\"n\":1.0,\"description\":\"x\"}"))
			assertNotEquals(base.fingerprint(), ApprovalAction.of("agy", "run", "/w", other).fingerprint(), other);
		assertNotEquals(base.fingerprint(), ApprovalAction.of("agy", "run", "/x", "{\"n\":1.0}").fingerprint());
		// Only the free text next to a command in Claude Code may differ.
		assertEquals(ApprovalAction.of("claude-code", "Bash", "/w", "{\"command\":\"ls\",\"description\":\"a\"}"),
				ApprovalAction.of("claude-code", "Bash", "/w", "{\"description\":\"b\",\"command\":\"ls\"}"));
		assertNotEquals(ApprovalAction.of("claude-code", "Task", "/w", "{\"description\":\"a\"}").fingerprint(),
				ApprovalAction.of("claude-code", "Task", "/w", "{\"description\":\"b\"}").fingerprint());
	}

	@Test
	void anActionThatNobodyCouldSeeInFullIsRefused() {
		refused(IllegalArgumentException.class, "Duplicate",
				() -> ApprovalAction.of("agy", "run", "/w", "{\"command\":\"ls\",\"command\":\"rm\"}"));
		refused(IllegalArgumentException.class, "larger than 64 KiB",
				() -> ApprovalAction.of("agy", "run", "/w", "{\"command\":\"" + "ä".repeat(33000) + "\"}"));
		for (String bad : new String[] {null, "", "[]", "{} {}", "{\"harness\":\"a\",\"tool\":\"b\",\"cwd\":\"c\"}"})
			assertThrows(IllegalArgumentException.class, () -> ApprovalAction.read(bad), String.valueOf(bad));
		assertThrows(IllegalArgumentException.class, () -> ApprovalAction.of("agy", "run", "", "{}"));
	}

	@Test
	void aGrantWorksOnceForOneInvocation() {
		var r = request(LS);
		assertEquals("PENDING", r.state());
		assertEquals("OPERATOR", r.tier());
		assertEquals(r, request(LS));
		assertThrows(SecurityException.class, () -> use(r, "one"));
		var granted = allow(r);
		assertEquals("ALLOWED", granted.state());
		assertEquals("console-loopback", granted.resolvedVia());
		assertEquals(granted, request(LS));
		var used = use(r, "one");
		assertFalse(used.consumedAt().isEmpty());
		// The reply was lost, and the same invocation asks again.
		assertEquals(used, use(r, "one"));
		refused(SecurityException.class, "used", () -> use(r, "two"));
		assertNotEquals(r.approvalId(), request(LS).approvalId());
	}

	@Test
	void aGrantIsOnlyForItsSessionActionAndRequester() {
		var r = request(LS);
		allow(r);
		assertThrows(SecurityException.class,
				() -> consume(r.approvalId(), "worker", request(action("rm")).fingerprint(), "x"));
		assertThrows(SecurityException.class, () -> consume(r.approvalId(), "boss", r.fingerprint(), "x"));
		assertThrows(IllegalArgumentException.class, () -> consume("ap_other", "worker", r.fingerprint(), "x"));
		assertEquals("ALLOWED", current(r).state());
		assertNotEquals(r.approvalId(), matchOrCreate("boss", LS, "").approvalId());
	}

	private void sql(String statement) throws Exception {
		synchronized (store.writeLock) {
			try (var tx = store.beginWrite(); var st = tx.connection.createStatement()) {
				st.execute(statement);
				tx.finish();
			}
		}
	}

	/**
	 * Each check has to hold by itself, also if the rows changed without the usual cancellation.
	 */
	@Test
	void theSessionAndTheRequesterAreCheckedSeparately() throws Exception {
		var r = request(LS);
		allow(r);
		String worker = "(SELECT session_token_hash FROM channel_members WHERE agent_id='worker')";
		sql("UPDATE channel_members SET session_token_hash=" + worker + " WHERE agent_id='boss'");
		// Each caller proves its current session, so only the grant itself can refuse.
		tokens.put("boss", workerToken);
		assertThrows(SecurityException.class, () -> consume(r.approvalId(), "boss", r.fingerprint(), "x"));
		tokens.put("worker", "another");
		sql("UPDATE channel_members SET session_token_hash='"
				+ TigerTeamTlsAndAuth.sha256Hex("another".getBytes(java.nio.charset.StandardCharsets.UTF_8))
				+ "' WHERE agent_id='worker'");
		assertThrows(SecurityException.class, () -> use(r, "x"));
		assertEquals("", current(r).consumedAt());
	}

	@Test
	void aDeltaThatMissesARequestIsRefused() throws Exception {
		var r = request(LS);
		synchronized (store.writeLock) {
			try (var tx = store.beginWrite()) {
				assertTrue(ApprovalStore.install(tx.connection,
						new ApprovalStore.Copy(List.of(), Map.of(), List.of(), List.of(r.approvalId()))));
				assertFalse(ApprovalStore.install(tx.connection,
						new ApprovalStore.Copy(List.of(), Map.of(), List.of(), List.of(r.approvalId(), "ap_missing"))));
			}
		}
	}

	@Test
	void aNewHubHonoursNoEarlierGrant() {
		var r = request(LS);
		allow(r);
		var used = request(action("pwd"));
		allow(used);
		use(used, "one");
		store.recordLocalHubLeadership(store.allocateNextHubEpoch(9));
		// Even before the promotion has finished.
		assertThrows(IllegalArgumentException.class, () -> use(r, "x"));
		assertThrows(SecurityException.class, () -> use(used, "one"));
		approvals.promoted();
		assertEquals("EXPIRED", current(r).state());
		assertEquals("PENDING", request(LS).state());
	}

	@Test
	void aCopiedRequestWaitsAtMostOneLifetime() {
		var r = request(LS);
		now.addAndGet(-3_600_000);
		approvals.promoted();
		assertEquals(now.get() + 1_800_000, java.time.Instant.parse(current(r).expiresAt()).toEpochMilli());
	}

	@Test
	void nobodyDecidesTheirOwnRequest() {
		var r = request(LS);
		for (String decision : List.of("ALLOW", "DENY", "ESCALATE"))
			refused(SecurityException.class, "own request",
					() -> resolve(r.approvalId(), "worker", decision, "", r.fingerprint()));
		setPolicy("COORDINATOR_ANY", List.of());
		var own = matchOrCreate("boss", LS, "");
		assertEquals("OPERATOR", own.tier());
		refused(SecurityException.class, "own request",
				() -> resolve(own.approvalId(), "boss", "ALLOW", "", own.fingerprint()));
		join("other", null, null);
		for (String decision : List.of("ALLOW", "DENY", "ESCALATE", "CANCEL"))
			assertThrows(SecurityException.class,
					() -> resolve(r.approvalId(), "other", decision, "", r.fingerprint()));
		assertThrows(SecurityException.class, () -> resolve(r.approvalId(), "stranger", "DENY", "", null));
		assertEquals("CANCELLED", resolve(r.approvalId(), "worker", "CANCEL", "", null).state());
	}

	@Test
	void theCoordinatorAllowsOnlyWhatThePolicyPermits() {
		var r = request(LS);
		refused(SecurityException.class, "operator",
				() -> resolve(r.approvalId(), "boss", "ALLOW", "", r.fingerprint()));
		setPolicy("EXACT_LIST", List.of());
		assertThrows(SecurityException.class, () -> resolve(r.approvalId(), "boss", "ALLOW", "", r.fingerprint()));
		operatorResolve(r.approvalId(), "ALLOW", "", r.fingerprint(), true, "console-loopback");
		use(r, "one");
		var again = request(LS);
		assertEquals("COORDINATOR", again.tier());
		refused(IllegalArgumentException.class, "expectedFingerprint",
				() -> resolve(again.approvalId(), "boss", "ALLOW", "", null));
		assertEquals("ALLOWED", resolve(again.approvalId(), "boss", "ALLOW", "", again.fingerprint()).state());
		use(again, "two");
		var other = request(action("pwd"));
		assertEquals("OPERATOR", other.tier());
		assertThrows(SecurityException.class,
				() -> resolve(other.approvalId(), "boss", "ALLOW", "", other.fingerprint()));
		setPolicy("COORDINATOR_ANY", List.of(r.fingerprint()));
		assertTrue(approvals.policy(CH).exact().isEmpty());
		assertEquals("ALLOWED", resolve(other.approvalId(), "boss", "ALLOW", "", other.fingerprint()).state());
	}

	@Test
	void theCoordinatorsRightsWaitForTheOperatorAfterAHubChange() {
		setPolicy("COORDINATOR_ANY", List.of());
		store.recordLocalHubLeadership(store.allocateNextHubEpoch(9));
		var policy = approvals.policy(CH);
		assertTrue(policy.suspended());
		assertEquals("OPERATOR_ONLY", policy.effectiveMode());
		var r = request(LS);
		assertThrows(SecurityException.class, () -> resolve(r.approvalId(), "boss", "ALLOW", "", r.fingerprint()));
		assertFalse(setPolicy(policy.mode(), List.of()).suspended());
		assertEquals("ALLOWED", resolve(r.approvalId(), "boss", "ALLOW", "", r.fingerprint()).state());
	}

	@Test
	void theOperatorNamesTheActionAndCanBeAskedForTheToken() {
		var r = request(LS);
		refused(IllegalArgumentException.class, "expectedFingerprint",
				() -> operatorResolve(r.approvalId(), "ALLOW", "", "wrong", false, "console-loopback"));
		tokenRequired = true;
		refused(SecurityException.class, "operator token", () -> allow(r));
		assertEquals("ALLOWED",
				operatorResolve(r.approvalId(), "ALLOW", "", r.fingerprint(), false, "console-token").state());
		refused(IllegalArgumentException.class, "already ALLOWED",
				() -> operatorResolve(r.approvalId(), "DENY", "", null, false, "console-token"));
	}

	@Test
	void aRefusalIsRememberedForAWhile() {
		var r = request(LS);
		resolve(r.approvalId(), "boss", "DENY", "too risky", null);
		assertEquals(r.approvalId(), request(LS).approvalId());
		assertEquals("too risky", request(LS).resolutionReason());
		now.addAndGet(601_000);
		assertNotEquals(r.approvalId(), request(LS).approvalId());
	}

	@Test
	void timeEndsRequestsAndGrantsEvenBeforeTheSweep() {
		var r = request(LS);
		allow(r);
		now.addAndGet(600_000);
		assertThrows(IllegalArgumentException.class, () -> use(r, "late"));
		var next = request(LS);
		assertNotEquals(r.approvalId(), next.approvalId());
		assertEquals("EXPIRED", current(r).state());
		now.addAndGet(1_800_000);
		refused(IllegalArgumentException.class, "EXPIRED", () -> allow(next));
		sweep();
		assertEquals("EXPIRED", current(next).state());
		assertEquals("system", current(next).resolvedVia());
	}

	@Test
	void aSlowCoordinatorLosesTheRequestToTheOperator() {
		var q = ask("worker", "May I rebase?", "", null);
		assertEquals("COORDINATOR", q.tier());
		now.addAndGet(299_000);
		sweep();
		assertEquals("COORDINATOR", current(q).tier());
		now.addAndGet(1_000);
		sweep();
		assertEquals("OPERATOR", current(q).tier());
		assertEquals("PENDING", current(q).state());
		refused(IllegalArgumentException.class, "already waits",
				() -> resolve(q.approvalId(), "boss", "ESCALATE", "", null));
	}

	@Test
	void anAnswerToAQuestionNeverExpiresAndGrantsNothing() {
		var q = ask("worker", "May I rebase?", "", null);
		assertEquals("ALLOWED", resolve(q.approvalId(), "boss", "ALLOW", "yes", null).state());
		now.addAndGet(3_600_000);
		sweep();
		assertEquals("ALLOWED", current(q).state());
		assertThrows(SecurityException.class, () -> use(q, "x"));
		// An answer is final. It is no unused grant that the requester could give back.
		refused(IllegalArgumentException.class, "already ALLOWED",
				() -> resolve(q.approvalId(), "worker", "CANCEL", "", null));
	}

	@Test
	void theEndOfASessionEndsItsRequests() {
		// A new join under the same name.
		var r = request(LS);
		allow(r);
		store.resetMemberSessionToken(CH, "worker", "operator", "lost");
		assertEquals("CANCELLED", current(r).state());
		assertThrows(SecurityException.class, () -> request(LS));
		workerToken = join("worker", null, null);
		assertThrows(SecurityException.class, () -> use(r, "x"));
		var q = ask("worker", "May I?", "", null);
		store.leaveChannel(CH, "worker", "done");
		assertEquals("CANCELLED", current(q).state());
		assertEquals("system", current(q).resolvedVia());
	}

	@Test
	void anOfflineAgentKeepsItsRequestForTheGracePeriod() {
		var r = request(LS);
		allow(r);
		store.markAgentOffline(CH, "worker", "", "gone", now.get());
		sweep();
		now.addAndGet(29_000);
		sweep();
		assertEquals("ALLOWED", current(r).state());
		join("worker", workerToken, null);
		sweep();
		now.addAndGet(29_000);
		sweep();
		assertEquals("ALLOWED", current(r).state());
		store.markAgentOffline(CH, "worker", "", "gone", now.get());
		sweep();
		now.addAndGet(30_000);
		sweep();
		assertEquals("CANCELLED", current(r).state());
	}

	@Test
	void openRequestsAreLimited() {
		for (int i = 0; i < 8; i++)
			request(action("echo " + i));
		refused(IllegalArgumentException.class, "8 open requests", () -> request(LS));
		assertEquals("PENDING", request(action("echo 3")).state());
		assertEquals("PENDING", matchOrCreate("boss", LS, "").state());
	}

	@Test
	void closedRequestsAreRemovedLater() {
		var r = request(LS);
		resolve(r.approvalId(), "worker", "CANCEL", "", null);
		var open = ask("worker", "May I?", "", 86400);
		now.addAndGet(604_801_000);
		sweep();
		assertThrows(IllegalArgumentException.class, () -> current(r));
		assertEquals("EXPIRED", current(open).state());
		assertFalse(events().isEmpty());
	}

	@Test
	void eventsTellTheRightPeopleAndShowWhatIsMissing() {
		var r = request(action("echo ``` " + "x".repeat(5000)));
		var asked = events().getLast();
		assertEquals("PERMISSION_REQUEST", asked.details().get("kind"));
		assertEquals(r.requestSeq(), asked.seq());
		assertEquals(List.of(), asked.mentions());
		String body = asked.details().get("body").toString();
		assertTrue(body.contains("\n````text\n"), body);
		assertTrue(body.contains("more characters are not shown"), body);
		assertEquals(r.fingerprint(), ((Map<?, ?>) asked.details().get("approval")).get("fingerprint"));
		resolve(r.approvalId(), "boss", "DENY", "no", null);
		var denied = events().getLast();
		assertEquals("DECISION", denied.details().get("kind"));
		assertEquals(List.of("worker"), denied.mentions());
		assertEquals(r.requestSeq(), denied.threadSeq());
		assertEquals(true, denied.details().get("broadcast"));
		var q = ask("worker", "May I?", "", null);
		assertEquals(List.of("coordinator"), events().getLast().mentions());
		// The server's own notices are not advice from the operator.
		now.addAndGet(1_800_000);
		sweep();
		assertEquals("EXPIRED", current(q).state());
		var thread = store.getThread(CH, q.requestSeq(), 0, 50);
		assertEquals(1, thread.replyCount());
		assertFalse(thread.hasOperatorAdvice());
		assertEquals(List.of("worker"), thread.participants());
		assertTrue(store.listThreadSummaries(CH).stream().noneMatch(t -> t.hasOperatorAdvice()));
	}

	@Test
	void aMessageIsNeverADecision() {
		var r = request(LS);
		store.postMessage(CH, "operator", "DECISION", "Approved", "Approved: " + r.approvalId(), List.of(),
				r.requestSeq(), true);
		assertEquals("PENDING", current(r).state());
		assertFalse(store.pollEvents(CH, r.requestSeq(), 10, null, null).getLast().details().containsKey("approval"));
	}

	@Test
	void aRepeatedCallHasNoSecondEffect() throws Exception {
		var q = (ApprovalRecord) store.executeIdempotentRpc("r1", "requestApproval",
				() -> ask("worker", "May I?", "", null));
		assertEquals(q, store.executeIdempotentRpc("r1", "requestApproval", () -> ask("worker", "May I?", "", null)));
		assertEquals(1, approvals.list(CH, null, null).approvals().size());
		int before = events().size();
		for (int i = 0; i < 2; i++)
			assertEquals("DENIED", ((ApprovalRecord) store.executeIdempotentRpc("r2", "resolveApproval",
					() -> resolve(q.approvalId(), "boss", "DENY", "", null))).state());
		assertEquals(before + 1, events().size());
		assertThrows(IllegalArgumentException.class, () -> store.executeIdempotentRpc("r2", "resolveApproval",
				() -> resolve(q.approvalId(), "boss", "ALLOW", "", null)));
	}

	@Test
	void copiesFollowTheHub() throws Exception {
		var copy = open("copy");
		store.upsertClusterVoter(store.storageInstanceId(), "hub", "http://127.0.0.1:1");
		var kept = request(LS);
		var changed = request(action("pwd"));
		setPolicy("EXACT_LIST", List.of());
		copy.importClusterSnapshotWithOutcome(store.exportClusterSnapshot("hub", 5));
		assertEquals(approvals.list(CH, null, null).approvals(), copy.approvals().list(CH, null, null).approvals());
		assertEquals("EXACT_LIST", copy.approvals().policy(CH).effectiveMode());
		// The hash of the session arrives too, so the copy can serve the same agent. It is never shown.
		try (var a = store.openConnection(); var b = copy.openConnection()) {
			var sessions = ApprovalStore.export(a, null).sessions();
			assertEquals(sessions, ApprovalStore.export(b, null).sessions());
			assertFalse(sessions.get(kept.approvalId()).isEmpty());
			assertFalse(mapper.writeValueAsString(kept).contains(sessions.get(kept.approvalId())));
		}
		var sent = ReplicaDelta.Request.from(copy.replicaHead(), true);
		operatorResolve(changed.approvalId(), "ALLOW", "", changed.fingerprint(), true, "console-loopback");
		var delta = (TigerTeamModel.ClusterDelta) store.exportDelta("hub", 5, sent);
		assertEquals(List.of(changed.approvalId()),
				delta.approvals().stream().map(ApprovalRecord::approvalId).toList());
		assertEquals(2, delta.approvalIds().size());
		assertEquals(ReplicaDelta.Outcome.APPLIED, copy.importDelta(delta, sent));
		assertEquals(approvals.list(CH, null, null).approvals(), copy.approvals().list(CH, null, null).approvals());
		assertEquals(approvals.policy(CH), copy.approvals().policy(CH));
		// A Hub from before approvals sends none.
		synchronized (copy.writeLock) {
			try (var tx = copy.beginWrite()) {
				assertTrue(ApprovalStore.install(tx.connection, new ApprovalStore.Copy(null, null, null, null)));
				tx.finish();
			}
		}
		assertTrue(copy.approvals().list(CH, null, null).approvals().isEmpty());
	}

	@Test
	void aCopyFollowsAlsoWithoutANewEvent() throws Exception {
		var copy = open("copy");
		store.upsertClusterVoter(store.storageInstanceId(), "hub", "http://127.0.0.1:1");
		setPolicy("COORDINATOR_ANY", List.of());
		copy.importClusterSnapshotWithOutcome(store.exportClusterSnapshot("hub", 5));
		assertEquals("COORDINATOR_ANY", copy.approvals().policy(CH).mode());
		synchronized (store.writeLock) {
			try (var tx = store.beginWrite(); var st = tx.connection.createStatement()) {
				st.execute("UPDATE approval_policy SET mode='OPERATOR_ONLY'");
				tx.commitHubChange();
			}
		}
		var next = store.exportClusterSnapshot("hub", 5);
		assertEquals(copy.globalLastEventSeq(), next.globalLastSeq());
		copy.importClusterSnapshotWithOutcome(next);
		assertEquals("OPERATOR_ONLY", copy.approvals().policy(CH).mode());
	}

	@Test
	void anAllowCountsOnlyAtTheHubItWasSentTo() {
		setPolicy("COORDINATOR_ANY", List.of());
		var r = request(LS);
		long sent = epoch();
		String boss = tokens.get("boss");
		store.recordLocalHubLeadership(store.allocateNextHubEpoch(sent + 1));
		approvals.promoted();
		assertNotEquals(sent, epoch());
		for (Long old : new Long[] {sent, null}) {
			assertThrows(IllegalStateException.class, () -> approvals.operatorResolve(CH, r.approvalId(), "ALLOW", "",
					r.fingerprint(), true, "console-token", old));
			assertThrows(IllegalStateException.class,
					() -> approvals.resolve(CH, r.approvalId(), "boss", boss, "ALLOW", "", r.fingerprint(), old));
		}
		assertEquals("PENDING", current(r).state());
		assertTrue(approvals.policy(CH).exact().isEmpty());
		// A refusal that arrives again harms nobody.
		assertEquals("DENIED",
				approvals.operatorResolve(CH, r.approvalId(), "DENY", "", null, false, "console-token", sent).state());
	}

	@Test
	void anOldPolicyChangeBringsNothingBack() throws Exception {
		String first = approvals.policy(CH).revision();
		java.util.concurrent.Callable<Object> widen = () -> approvals.setPolicy(CH, "COORDINATOR_ANY", List.of(), first,
				"console-token");
		var any = (TigerTeamModel.ApprovalPolicy) store.executeIdempotentRpc("p1", "operatorApprovalAction", widen);
		assertEquals("COORDINATOR_ANY", any.effectiveMode());
		int events = events().size();
		assertEquals(any, store.executeIdempotentRpc("p1", "operatorApprovalAction", widen));
		assertEquals(events, events().size());
		// Taking rights away works from any page.
		assertEquals("OPERATOR_ONLY",
				approvals.setPolicy(CH, "OPERATOR_ONLY", List.of(), null, "console-token").mode());
		var repeated = (TigerTeamModel.ApprovalPolicy) store.executeIdempotentRpc("p1", "operatorApprovalAction",
				widen);
		assertEquals("OPERATOR_ONLY", repeated.mode());
		for (String old : new String[] {first, any.revision(), "", null})
			assertThrows(IllegalStateException.class,
					() -> approvals.setPolicy(CH, "COORDINATOR_ANY", List.of(), old, "console-token"));
		assertEquals("OPERATOR_ONLY", approvals.policy(CH).mode());
		assertThrows(IllegalArgumentException.class, () -> store.executeIdempotentRpc("p1", "operatorApprovalAction",
				() -> approvals.setPolicy(CH, "EXACT_LIST", List.of(), first, "console-token")));
		// The list is part of what the operator sees, and so is the Hub.
		String seen = approvals.policy(CH).revision();
		var r = request(LS);
		operatorResolve(r.approvalId(), "ALLOW", "", r.fingerprint(), true, "console-token");
		assertThrows(IllegalStateException.class,
				() -> approvals.setPolicy(CH, "EXACT_LIST", List.of(), seen, "console-token"));
		String shown = setPolicy("EXACT_LIST", List.of()).revision();
		store.recordLocalHubLeadership(store.allocateNextHubEpoch(epoch() + 1));
		approvals.promoted();
		assertThrows(IllegalStateException.class,
				() -> approvals.setPolicy(CH, "EXACT_LIST", List.of(), shown, "console-token"));
		assertTrue(approvals.policy(CH).suspended());
		assertFalse(setPolicy("EXACT_LIST", List.of()).suspended());
	}

	@Test
	void theTokenIsCheckedInTheTransactionOfTheChange() {
		var r = allow(request(LS));
		for (String wrong : new String[] {null, "", tokens.get("boss")}) {
			assertThrows(SecurityException.class, () -> approvals.ask(CH, "worker", wrong, "May I?", "", null));
			assertThrows(SecurityException.class, () -> approvals.matchOrCreate(CH, "worker", wrong, LS, ""));
			assertThrows(SecurityException.class,
					() -> approvals.consume(CH, r.approvalId(), "worker", wrong, r.fingerprint(), "x"));
			assertThrows(SecurityException.class,
					() -> approvals.resolve(CH, r.approvalId(), "worker", wrong, "CANCEL", "", null, epoch()));
		}
		assertEquals("ALLOWED", current(r).state());
		assertTrue(current(r).consumedAt().isEmpty());
		use(r, "one");
		assertThrows(ApprovalStore.GrantUsedException.class, () -> use(r, "two"));
	}

	@Test
	void aUseCountsOnlyIfItIsRecorded() throws Exception {
		var r = allow(request(LS));
		var used = consume(" " + r.approvalId() + "\n", "worker", r.fingerprint(), "\tone ");
		assertEquals("one", used.consumedBy());
		assertFalse(used.consumedAt().isEmpty());
		assertEquals("one", lastAudit().get("consumedBy"));
		int events = events().size();
		assertEquals(used, use(r, "one"));
		assertEquals(used, consume(r.approvalId() + " ", "worker", r.fingerprint(), " one"));
		assertThrows(ApprovalStore.GrantUsedException.class, () -> use(r, "two"));
		assertThrows(IllegalArgumentException.class, () -> use(r, " "));
		assertEquals(events, events().size());
		// Whatever keeps the row from changing, there is neither success nor an event.
		var next = allow(request(LS));
		int before = events().size();
		sql("CREATE TRIGGER lost BEFORE UPDATE OF consumed_ms ON approval_requests BEGIN SELECT RAISE(IGNORE); END");
		assertThrows(IllegalStateException.class, () -> use(next, "three"));
		assertEquals(before, events().size());
		assertEquals("", current(next).consumedAt());
	}

	private Map<?, ?> lastAudit() {
		return (Map<?, ?>) events().getLast().details().get("approval");
	}

	@Test
	void theEventsKeepWhoAllowedAndWhoUsedIt() {
		var r = request(LS);
		operatorResolve(r.approvalId(), "ALLOW", "", r.fingerprint(), true, "console-token");
		var decided = lastAudit();
		assertEquals("operator", decided.get("resolvedBy"));
		assertEquals("console-token", decided.get("resolvedVia"));
		assertEquals(epoch(), ((Number) decided.get("grantEpoch")).longValue());
		assertEquals(current(r).grantExpiresAt(), decided.get("grantExpiresAt"));
		assertEquals(true, decided.get("addedToCoordinatorList"));
		String allowedAt = current(r).resolvedAt();
		now.addAndGet(601_000);
		sweep();
		assertEquals("EXPIRED", current(r).state());
		var ended = lastAudit();
		assertEquals("system", ended.get("resolvedVia"));
		assertEquals(List.of("operator", "console-token", allowedAt),
				List.of(ended.get("allowedBy"), ended.get("allowedVia"), ended.get("allowedAt")));
		var next = allow(request(LS));
		use(next, "call-7");
		var used = lastAudit();
		assertEquals("call-7", used.get("consumedBy"));
		assertEquals("console-loopback", used.get("resolvedVia"));
		assertEquals(current(next).consumedAt(), used.get("consumedAt"));
		assertEquals(epoch(), ((Number) used.get("grantEpoch")).longValue());
		// The record goes after a week. The event stays.
		now.addAndGet(604_801_000);
		sweep();
		assertThrows(IllegalArgumentException.class, () -> current(next));
		assertTrue(events().stream().anyMatch(e -> e.details().get("approval") instanceof Map<?, ?> a
				&& next.approvalId().equals(a.get("approvalId")) && "call-7".equals(a.get("consumedBy"))));
		setPolicy("COORDINATOR_ANY", List.of());
		assertEquals("console-loopback",
				((Map<?, ?>) store.pollEvents(CH, 0, 500, null, null).getLast().details().get("approvalPolicy"))
						.get("resolvedVia"));
	}

	@Test
	void theListNamesEveryOpenRequest() {
		for (int agent = 0; agent < 26; agent++) {
			join("a" + agent, null, null);
			for (int i = 0; i < 8; i++)
				ask("a" + agent, "Question " + i, "", null);
		}
		var listing = approvals.list(CH, "PENDING", null);
		assertEquals(200, listing.approvals().size());
		assertEquals(208, listing.open().size());
		assertEquals("a0", listing.open().getFirst().requesterId());
	}

	/**
	 * The full constructors from before approvals, and from before carried items. Code that was
	 * compiled with them still works.
	 */
	@Test
	void theFormerWireConstructorsStillWork() throws Exception {
		store.upsertClusterVoter(store.storageInstanceId(), "hub", "http://127.0.0.1:1");
		var copy = open("copy");
		copy.importClusterSnapshotWithOutcome(store.exportClusterSnapshot("hub", 5));
		var sent = ReplicaDelta.Request.from(copy.replicaHead(), true);
		request(LS);
		for (String last : List.of("quietProgress", "approvalPolicies"))
			formerConstructor(store.exportClusterSnapshot("hub", 5), last);
		for (String last : List.of("quietProgress", "approvalIds"))
			formerConstructor(store.exportDelta("hub", 5, sent), last);
	}

	private static void formerConstructor(Object now, String last) throws Exception {
		var parts = now.getClass().getRecordComponents();
		int before = 1 + Arrays.stream(parts).map(p -> p.getName()).toList().indexOf(last);
		assertTrue(before > 0 && before < parts.length);
		var types = new Class<?>[before];
		var values = new Object[before];
		for (int i = 0; i < before; i++) {
			types[i] = parts[i].getType();
			values[i] = parts[i].getAccessor().invoke(now);
		}
		Object former = now.getClass().getConstructor(types).newInstance(values);
		for (int i = 0; i < parts.length; i++)
			assertEquals(i < before ? values[i] : null, parts[i].getAccessor().invoke(former), parts[i].getName());
	}

	@Test
	void theChannelStateShowsWhoWaits() {
		var r = request(LS);
		var state = store.getChannelState(CH, "boss", 0);
		assertTrue(state.approvalsAvailable());
		assertEquals(List.of(r.approvalId()), state.openApprovals().stream().map(o -> o.approvalId()).toList());
		allow(r);
		assertTrue(store.getChannelState(CH, "boss", 0).openApprovals().isEmpty());
	}
}
