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

import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;

import io.vertx.core.http.HttpServerResponse;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import se.hirt.mcp.tigerteam.TigerTeamModel.BallotRequest;
import se.hirt.mcp.tigerteam.TigerTeamModel.BallotWork;
import se.hirt.mcp.tigerteam.TigerTeamModel.ClusterVoter;
import se.hirt.mcp.tigerteam.TigerTeamModel.MergeBallot;
import se.hirt.mcp.tigerteam.TigerTeamModel.MergePermission;
import se.hirt.mcp.tigerteam.TigerTeamModel.VoteRequest;
import se.hirt.mcp.tigerteam.TigerTeamModel.VoteResponse;

import static org.junit.jupiter.api.Assertions.*;

/** Votes of a Spoke that its Hub cannot call. Tests 13 to 24 of TT-13. */
class ReverseVotesTest extends ClusterTestNodes {
	private static final String BALLOT = "1>0" + ReverseVotes.PATH;

	/** Thrown before a request leaves, as if it got lost. */
	private static final class Lost extends RuntimeException {
		private static final long serialVersionUID = 1L;
	}

	/** What the Hub asks node 1 at the moment, or null. */
	private BallotWork question() {
		var hub = nodes.get(0).cluster;
		return hub == null ? null
				: hub.reverseVotes().workFor(nodes.get(1).store.storageInstanceId()).stream().findFirst().orElse(null);
	}

	private String phase() {
		var question = question();
		return question == null ? "" : question.phase();
	}

	/**
	 * Whether node 1 has its answer to this question ready, so that its next request is the reply.
	 * An answer to the previous one may still be on its way.
	 */
	private boolean answering() {
		var question = question();
		return question != null && nodes.get(1).cluster.reverseVotes().answering.contains(question.challenge());
	}

	/** A Hub with a majority that cannot call node 1, and a lone Hub as the last node. */
	private Node[] behindAFirewall(int size) throws Exception {
		var n = cluster(size);
		Node lone = n[size - 1];
		separate(List.of(n).subList(0, size - 1), List.of(lone));
		cut.add("0>1");
		n[0].start();
		n[0].serve();
		for (int i = 1; i < size - 1; i++)
			n[i].start();
		n[0].post("one");
		joined(n[0], List.of(n).subList(1, size - 1).toArray(Node[]::new));
		await("majority", 8, () -> n[0].store.hasLiveVoterMajority(System.currentTimeMillis()));
		lone.start();
		lone.serve();
		return n;
	}

	/** Only the way from the Hub to node 1 stays closed. */
	private void meet() {
		cut.clear();
		cut.add("0>1");
	}

	private static long highest(Node ... n) {
		long highest = 0;
		for (Node node : n)
			highest = Math.max(highest, node.store.currentPersistedEpoch());
		return highest;
	}

	private void endsWithoutAChange(Node[] n, long epoch, String reason) throws Exception {
		await(() -> "the round did not end: " + state(), 20, () -> n[0].cluster.mergeNotice().contains(reason));
		assertTrue(n[0].hub() && n[n.length - 1].hub(), state());
		assertEquals(epoch, n[0].epoch());
	}

	private static void sleep(long millis) {
		try {
			Thread.sleep(millis);
		} catch (InterruptedException e) {
			Thread.currentThread().interrupt();
		}
	}

	// ── A round that succeeds ──────────────────────────────────────────────

	/**
	 * Test 13. Every other request that could tell of the new epoch is late, so only the wake can.
	 */
	@Test
	void aVoterThatCannotBeCalledVotesOverItsStreamAndFollows() throws Exception {
		var n = behindAFirewall(3);
		long before = highest(n);
		var elections = new AtomicInteger();
		var late = new AtomicBoolean();
		sending = request -> {
			if (request.startsWith("1>") && (request.contains("/vote") || request.contains("/prevote")))
				elections.incrementAndGet();
			if (request.equals(BALLOT) && phase().equals(ReverseVotes.CONFIRM))
				late.set(true);
			if (late.get() && request.startsWith("1>0/") && !request.equals(BALLOT) && !StackWalker.getInstance()
					.walk(calls -> calls.anyMatch(call -> call.getMethodName().equals("handleLeaderAnnouncement"))))
				sleep(3000);
		};
		meet();
		await(() -> "no new epoch: " + state(), 20, () -> n[0].epoch() > before);
		await(() -> "not told: " + state(), 2, () -> n[1].epoch() == n[0].epoch());
		late.set(false);
		assertEquals(before + 1, n[0].epoch(), "one round was enough");
		joined(n[0], n[1], n[2]);
		assertEquals(before + 1, n[0].epoch());
		assertEquals(0, elections.get());
	}

	/** A call that a firewall drops would cost up to 1.4 of the 5 seconds of the round. */
	@Test
	void aVoteOverTheStreamIsNotConfirmedDirectlyToo() throws Exception {
		var n = behindAFirewall(3);
		long before = highest(n);
		var confirmed = new AtomicInteger();
		var direct = new AtomicInteger();
		sending = request -> {
			if (request.equals(BALLOT) && phase().equals(ReverseVotes.CONFIRM)) {
				confirmed.incrementAndGet();
				// Long enough for a direct call to start.
				sleep(100);
			}
		};
		failing = request -> {
			if (request.startsWith("0>1/") && phase().equals(ReverseVotes.CONFIRM))
				direct.incrementAndGet();
		};
		meet();
		joined(n[0], n[1], n[2]);
		assertEquals(before + 1, n[0].epoch());
		assertTrue(confirmed.get() > 0);
		assertEquals(0, direct.get());
	}

	/** Test 13, if the wake after the round gets lost. */
	@Test
	void withoutTheWakeTheVoterFollowsAsBefore() throws Exception {
		var n = behindAFirewall(3);
		long before = highest(n);
		sending = request -> {
			// The confirmation is the last request that gets through.
			if (request.equals(BALLOT) && phase().equals(ReverseVotes.CONFIRM) && answering())
				cut.add(BALLOT);
		};
		meet();
		joined(n[0], n[1], n[2]);
		assertTrue(cut.contains(BALLOT));
		assertEquals(before + 1, n[0].epoch());
	}

	/** Test 24. */
	@Test
	void aLosingSideWithAHigherEpochStillNeedsARound() throws Exception {
		var n = behindAFirewall(3);
		n[2].store.allocateNextHubEpoch(60);
		n[2].serve();
		meet();
		joined(n[0], n[1], n[2]);
		assertTrue(n[0].epoch() > 60, state());
	}

	// ── Lost requests ──────────────────────────────────────────────────────

	/** Test 14. */
	@ParameterizedTest
	@ValueSource(strings = {"question", "vote", "confirmation"})
	void aLostRequestCostsTheVoteButNotTheNextRound(String what) throws Exception {
		var n = behindAFirewall(3);
		long epoch = n[0].epoch(), before = highest(n);
		var broken = new AtomicBoolean(true);
		sending = request -> {
			if (broken.get() && request.equals(BALLOT) && switch (what) {
			case "question" -> phase().equals(ReverseVotes.VOTE) && !answering();
			case "vote" -> phase().equals(ReverseVotes.VOTE) && answering();
			default -> phase().equals(ReverseVotes.CONFIRM);
			})
				throw new Lost();
		};
		meet();
		endsWithoutAChange(n, epoch, what.equals("confirmation") ? "did not confirm its vote" : "did not answer");
		assertEquals(!what.equals("question"), n[1].store.currentPersistedEpoch() > before, "the vote was saved");
		broken.set(false);
		joined(n[0], n[1], n[2]);
	}

	/** Test 15. */
	@Test
	void onlyTheFirstFittingAnswerInTimeCounts() {
		var votes = new ReverseVotes();
		var round = new MergePermission("r", "winner", 9);
		var ballot = new VoteRequest("c", "hub", "winner", "http://127.0.0.1:1", 9, 1, 1, false, 7,
				new MergeBallot(round, null));
		long later = System.nanoTime() + TimeUnit.SECONDS.toNanos(30);
		try (var asked = votes.ask(ReverseVotes.VOTE, null, round, ballot, Set.of("a", "b"), later)) {
			var work = votes.workFor("a").getFirst();
			assertEquals(32, work.challenge().length());
			assertNotEquals(work.challenge(), votes.workFor("b").getFirst().challenge());
			assertTrue(votes.workFor("c").isEmpty());
			var yes = new VoteResponse(true, 9, "a", "hub", "");
			var good = reply("a", ReverseVotes.VOTE, null, round, work.challenge(), yes);
			var other = new MergePermission("r2", "winner", 9);
			for (var bad : List.of(reply("b", ReverseVotes.VOTE, null, round, work.challenge(), yes),
					reply("a", ReverseVotes.CONFIRM, null, round, work.challenge(), yes),
					reply("a", ReverseVotes.VOTE, null, other, work.challenge(), yes),
					reply("a", ReverseVotes.VOTE, "look", round, work.challenge(), yes),
					reply("a", ReverseVotes.VOTE, null, round, "0".repeat(32), yes),
					reply("a", ReverseVotes.VOTE, null, round, null, yes),
					reply("a", ReverseVotes.VOTE, null, round, work.challenge(), null), reply("a", ReverseVotes.VOTE,
							null, round, work.challenge(), new VoteResponse(true, 9, "b", "hub", ""))))
				assertFalse(votes.accept(bad, "c"), bad.toString());
			assertTrue(votes.accept(good, "c"));
			assertFalse(votes.accept(good, "c"), "a repeated answer");
			assertEquals(Set.of("a"), asked.await(System.nanoTime()).keySet());
			assertTrue(votes.workFor("a").isEmpty());
		}
		assertTrue(votes.workFor("b").isEmpty(), "the round is over");

		var late = votes.ask(ReverseVotes.VOTE, null, round, ballot, Set.of("a"),
				System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(50));
		String challenge = votes.workFor("a").getFirst().challenge();
		sleep(80);
		assertTrue(votes.workFor("a").isEmpty());
		assertFalse(votes.accept(
				reply("a", ReverseVotes.VOTE, null, round, challenge, new VoteResponse(true, 9, "a", "hub", "")), "c"));
		assertTrue(late.await(System.nanoTime()).isEmpty());

		// The ID of a look is not valid for a vote.
		votes.ask(ReverseVotes.HEALTH, "look", null, null, Set.of("a"), later);
		challenge = votes.workFor("a").getFirst().challenge();
		assertFalse(votes.accept(
				reply("a", ReverseVotes.VOTE, "look", null, challenge, new VoteResponse(true, 9, "a", "hub", "")),
				"c"));
	}

	private static BallotRequest reply(
		String store, String phase, String look, MergePermission round, String challenge, VoteResponse vote) {
		return new BallotRequest(ReverseVotes.REPLY, store, "node", phase, look, round, challenge, null, vote);
	}

	// ── Who is asked how ───────────────────────────────────────────────────

	/** Test 16. */
	@Test
	void twoProcessesOfOneStoreHaveOneVote() throws Exception {
		var n = behindAFirewall(3);
		var sibling = new Node(3, 1);
		nodes.add(sibling);
		cut.add("0>3");
		separate(List.of(sibling), List.of(n[2]));
		sibling.start();
		joined(n[0], n[1], sibling);
		long before = highest(n);
		var asking = new AtomicInteger();
		sending = request -> {
			if (request.equals("3>0" + ReverseVotes.PATH))
				asking.incrementAndGet();
		};
		meet();
		cut.add("0>3");
		joined(n[0], n[1], sibling, n[2]);
		assertEquals(before + 1, n[0].epoch());
		assertTrue(asking.get() > 0, "both were woken");
	}

	/** Test 16. The other process of the store votes between the checks of this one. */
	@Test
	void theVoteOfASiblingDoesNotLookLikeALaterEpoch() throws Exception {
		var n = cluster(2);
		n[0].start();
		n[0].serve();
		n[1].start();
		joined(n[0], n[1]);
		long target = highest(n) + 1;
		var round = new MergePermission("r", n[0].store.storageInstanceId(), target);
		var ballot = new VoteRequest(n[0].store.clusterId(), n[0].cluster.nodeId(), n[0].store.storageInstanceId(),
				n[0].url, target, n[0].store.verifiedLogEpoch(), n[0].store.globalLastEventSeq(), false,
				ClusterMerge.SUPPORT, new MergeBallot(round, null));
		n[1].readingEpoch.set(() -> assertTrue(n[1].store.tryCastPersistedVote(target, n[0].cluster.nodeId(), null)));
		var reply = n[0].cluster.votes(
				List.of(new ClusterVoter(n[1].store.storageInstanceId(), "one", n[1].url, null, ClusterMerge.SUPPORT)),
				ballot, 3000).getFirst();
		assertTrue(reply.granted(), reply.toString());
		assertEquals(target, reply.term());
		assertNull(n[1].readingEpoch.get());
	}

	/** Test 16. */
	@Test
	void aStoreThatAnswersBothWaysIsAskedDirectly() throws Exception {
		var n = behindAFirewall(3);
		cut.remove("0>1");
		var direct = new AtomicInteger();
		var phases = java.util.concurrent.ConcurrentHashMap.<String> newKeySet();
		sending = request -> {
			if (request.equals("0>1/api/cluster/vote"))
				direct.incrementAndGet();
			if (request.equals(BALLOT))
				phases.add(phase());
		};
		cut.clear();
		joined(n[0], n[1], n[2]);
		assertEquals(1, direct.get());
		assertFalse(phases.contains(ReverseVotes.VOTE) || phases.contains(ReverseVotes.CONFIRM), phases.toString());
	}

	/** Test 21. */
	@ParameterizedTest
	@ValueSource(ints = {6, 7})
	void withoutTheCapabilityNobodyIsAskedThisWay(int support) throws Exception {
		var n = cluster(3);
		separate(List.of(n[0], n[1]), List.of(n[2]));
		cut.add("0>1");
		n[1].support = support;
		n[1].reverseVotes = support < ClusterMerge.SINGLE_PORT;
		n[0].start();
		n[0].serve();
		n[1].start();
		n[0].post("one");
		joined(n[0], n[1]);
		await("majority", 8, () -> n[0].store.hasLiveVoterMajority(System.currentTimeMillis()));
		n[2].start();
		n[2].serve();
		var asked = new AtomicInteger();
		sending = request -> {
			if (request.equals(BALLOT))
				asked.incrementAndGet();
		};
		long epoch = n[0].epoch();
		meet();
		endsWithoutAChange(n, epoch, "does not answer Hub");
		assertEquals(Set.of(), n[0].cluster.reverseVotes().stores());
		assertEquals(0, asked.get());
	}

	/** Test 21. */
	@Test
	void onlyAStreamWithTheCapabilityIsWoken() {
		var votes = new ReverseVotes();
		var woken = new AtomicInteger();
		for (String capabilities : java.util.Arrays.asList(null, "", "other", "reverse-vote-v10",
				"other,reverse-vote-v1")) {
			var stream = (HttpServerResponse) java.lang.reflect.Proxy.newProxyInstance(getClass().getClassLoader(),
					new Class<?>[] {HttpServerResponse.class}, (proxy, method, args) -> switch (method.getName()) {
					case "hashCode" -> System.identityHashCode(proxy);
					case "equals" -> proxy == args[0];
					case "closed" -> false;
					case "write" -> {
						assertEquals(": ballot\n\n", args[0]);
						woken.incrementAndGet();
						yield null;
					}
					default -> throw new AssertionError(method);
					});
			votes.opened(stream, "a", capabilities);
		}
		votes.wake(Set.of("a"));
		assertEquals(1, woken.get());
	}

	/** Test 21. A stream with the capability alone is not enough. */
	@Test
	void aVoterOfAnOlderVersionIsNotAsked() throws Exception {
		var n = behindAFirewall(3);
		assertEquals(Set.of(n[1].store.storageInstanceId()), n[0].cluster.reverseVoters("").keySet());
		assertEquals(Map.of(), n[0].cluster.reverseVoters(n[1].store.storageInstanceId()));
		n[1].cluster.setReconcileSupportForTest(6);
		await(() -> "still asked", 8, () -> n[0].cluster.reverseVoters("").isEmpty());
		assertEquals(1, n[0].cluster.reverseVotes().stores().size());
	}

	/** Test 22. */
	@Test
	void aRoundWithoutAMajorityDoesNotUseTheStream() throws Exception {
		var n = cluster(5);
		separate(List.of(n[0], n[1]), List.of(n[2]));
		cut.add("0>1");
		n[0].start();
		n[0].serve();
		n[1].start();
		n[0].post("one");
		n[0].post("two");
		joined(n[0], n[1]);
		n[2].start();
		n[2].serve();
		var asked = new AtomicInteger();
		sending = request -> {
			if (request.equals(BALLOT))
				asked.incrementAndGet();
		};
		long epoch = n[0].epoch();
		meet();
		endsWithoutAChange(new Node[] {n[0], n[1], n[2]}, epoch, "did not answer");
		assertEquals(1, n[0].cluster.reverseVotes().stores().size());
		assertEquals(0, asked.get());
	}

	// ── Higher epochs and dropped votes ────────────────────────────────────

	/** Test 17, and test 23 for a connection that is open in one direction only. */
	@ParameterizedTest
	@ValueSource(strings = {ReverseVotes.HEALTH, ReverseVotes.VOTE, ReverseVotes.CONFIRM})
	void aHigherEpochOfTheVoterRaisesTheNextTarget(String when) throws Exception {
		var n = behindAFirewall(3);
		long epoch = n[0].epoch(), later = highest(n) + 50;
		var once = new AtomicBoolean();
		var firstTarget = new AtomicLong();
		sending = request -> {
			var question = question();
			if (question != null && question.round() != null)
				firstTarget.compareAndSet(0, question.round().targetEpoch());
			if (request.equals(BALLOT) && phase().equals(when) && !answering() && once.compareAndSet(false, true))
				assertTrue(n[1].store.tryCastPersistedVote(later, "somebody", null));
		};
		meet();
		if (!when.equals(ReverseVotes.HEALTH))
			endsWithoutAChange(n, epoch, "a later round has begun");
		joined(n[0], n[1], n[2]);
		assertTrue(once.get());
		assertEquals(later + 1, n[0].epoch());
		if (when.equals(ReverseVotes.HEALTH))
			assertEquals(later + 1, firstTarget.get(), "the first round already knew it");
	}

	/** Test 17. It answers directly, gets a higher epoch and then answers over its stream. */
	@Test
	void aHigherEpochInTheAnswerThatIsNotUsedCountsToo() throws Exception {
		var n = behindAFirewall(3);
		long later = highest(n) + 50;
		var answered = new CountDownLatch(1);
		n[1].router.get("/api/cluster/health").order(-1).handler(ctx -> {
			if (phase().equals(ReverseVotes.HEALTH))
				ctx.addEndHandler(done -> answered.countDown());
			ctx.next();
		});
		var once = new AtomicBoolean();
		var inTime = new AtomicBoolean();
		var direct = new AtomicInteger();
		var phases = java.util.concurrent.ConcurrentHashMap.<String> newKeySet();
		sending = request -> {
			if (request.equals("0>1/api/cluster/vote"))
				direct.incrementAndGet();
			if (!request.equals(BALLOT))
				return;
			phases.add(phase());
			if (phase().equals(ReverseVotes.HEALTH) && !answering() && once.compareAndSet(false, true)) {
				try {
					inTime.set(answered.await(1, TimeUnit.SECONDS));
				} catch (InterruptedException e) {
					Thread.currentThread().interrupt();
				}
				assertTrue(n[1].store.tryCastPersistedVote(later, "somebody", null));
			}
		};
		cut.clear();
		joined(n[0], n[1], n[2]);
		assertTrue(inTime.get(), "the direct answer came first");
		assertEquals(later + 1, n[0].epoch());
		assertEquals(1, direct.get(), "the first round already knew it");
		assertFalse(phases.contains(ReverseVotes.VOTE) || phases.contains(ReverseVotes.CONFIRM), phases.toString());
	}

	/** Test 18. The others are a majority without that vote. */
	@Test
	void aDroppedVoteDoesNotEndARoundWithEnoughOthers() throws Exception {
		var n = behindAFirewall(5);
		long before = highest(n);
		var lost = new AtomicInteger();
		sending = request -> {
			if (request.equals(BALLOT) && phase().equals(ReverseVotes.CONFIRM)) {
				lost.incrementAndGet();
				throw new Lost();
			}
		};
		meet();
		joined(n[0], n[1], n[2], n[3], n[4]);
		assertTrue(lost.get() > 0);
		assertEquals(before + 1, n[0].epoch());
	}

	/** Test 18. While a store is being added, both sets of voters need their majority. */
	@Test
	void aDroppedVoteIsMissingInBothSetsOfVoters() throws Exception {
		var n = cluster(4);
		separate(List.of(n[0], n[1], n[2]), List.of(n[3]));
		cut.add("0>1");
		// Nodes 0 and 1 are the voters, node 2 is being added, and node 3 is no voter here.
		try (var c = n[0].store.openConnection(); var st = c.createStatement()) {
			st.execute("DELETE FROM cluster_voters WHERE storage_instance_id='" + n[3].store.storageInstanceId() + "'");
			st.execute("UPDATE cluster_voters SET pending_change='ADD' WHERE storage_instance_id='"
					+ n[2].store.storageInstanceId() + "'");
			st.execute("CREATE TRIGGER stays_pending BEFORE UPDATE OF pending_change ON cluster_voters"
					+ " BEGIN SELECT RAISE(IGNORE); END");
		}
		n[0].start();
		n[0].serve();
		n[1].start();
		n[2].start();
		n[0].post("one");
		joined(n[0], n[1], n[2]);
		await("majority", 8, () -> n[0].store.hasLiveVoterMajority(System.currentTimeMillis()));
		n[3].start();
		n[3].serve();
		long epoch = n[0].epoch();
		sending = request -> {
			if (request.equals(BALLOT) && phase().equals(ReverseVotes.CONFIRM))
				throw new Lost();
		};
		meet();
		endsWithoutAChange(n, epoch, "did not confirm its vote");
		sending = request -> {
		};
		joined(n[0], n[1], n[2], n[3]);
	}

	// ── Time ───────────────────────────────────────────────────────────────

	/** Test 19. One after the other, these two votes would take too long. */
	@Test
	void bothKindsOfVotesAreCollectedAtTheSameTime() throws Exception {
		var n = cluster(5);
		// Node 3 is off, so the votes of nodes 1 and 2 are both needed.
		separate(List.of(n[0], n[1], n[2]), List.of(n[4]));
		cut.add("0>1");
		n[0].start();
		n[0].serve();
		n[1].start();
		n[2].start();
		n[0].post("one");
		joined(n[0], n[1], n[2]);
		await("majority", 8, () -> n[0].store.hasLiveVoterMajority(System.currentTimeMillis()));
		n[4].start();
		n[4].serve();
		long before = highest(n);
		var slow = new AtomicInteger();
		sending = request -> {
			if (request.equals("0>2/api/cluster/vote")
					|| request.equals(BALLOT) && phase().equals(ReverseVotes.VOTE) && !answering()) {
				slow.incrementAndGet();
				sleep(1800);
			}
		};
		meet();
		joined(n[0], n[1], n[2], n[4]);
		assertEquals(2, slow.get());
		assertEquals(before + 1, n[0].epoch());
	}

	/** Test 19. */
	@Test
	void aVoteAfterItsLimitDoesNotCount() throws Exception {
		var n = behindAFirewall(3);
		long epoch = n[0].epoch();
		var slow = new AtomicBoolean(true);
		sending = request -> {
			if (request.equals(BALLOT) && phase().equals(ReverseVotes.VOTE) && answering() && slow.get())
				sleep(3300);
		};
		meet();
		endsWithoutAChange(n, epoch, "took too long");
		slow.set(false);
		joined(n[0], n[1], n[2]);
	}

	/** Test 20. */
	@Test
	void aHeartbeatWithTheOldEpochIsHarmless() throws Exception {
		var n = behindAFirewall(3);
		long before = highest(n), old = n[0].epoch();
		var voted = new AtomicLong();
		var once = new AtomicBoolean();
		var problem = new java.util.concurrent.atomic.AtomicReference<String>();
		var delayed = new java.util.concurrent.atomic.AtomicReference<TigerTeamModel.NodeHeartbeatRequest>();
		var elections = new AtomicInteger();
		sending = request -> {
			if (request.startsWith("1>") && (request.contains("/vote") || request.contains("/prevote")))
				elections.incrementAndGet();
			if (request.equals(BALLOT) && phase().equals(ReverseVotes.CONFIRM) && once.compareAndSet(false, true)) {
				// The vote is saved, and the round has not ended.
				voted.set(n[1].store.readPersistedReplicaState().votedForEpoch());
				n[1].cluster.sendOrRecordHeartbeat();
				var beat = n[0].beats.get(n[1].store.storageInstanceId());
				delayed.set(beat);
				if (beat == null || beat.epoch() != old || !n[0].hub() || n[0].epoch() != old
						|| n[1].store.readPersistedReplicaState().votedForEpoch() != voted.get())
					problem.set(beat + state());
			}
		};
		meet();
		await(() -> "no new epoch: " + state(), 20, () -> n[0].epoch() > before);
		// Another one that was on its way for a long time.
		n[1].cluster.sendClusterRequest(n[0].url, "POST", "/api/cluster/heartbeat",
				mapper.writeValueAsBytes(delayed.get()), java.time.Duration.ofSeconds(2),
				java.net.http.HttpResponse.BodyHandlers.ofString(), n[0].cluster.nodeId(), old,
				Map.of("Content-Type", "application/json"));
		joined(n[0], n[1], n[2]);
		assertNull(problem.get());
		assertEquals(before + 1, voted.get());
		assertEquals(before + 1, n[0].epoch());
		assertEquals(0, elections.get());
	}
}
