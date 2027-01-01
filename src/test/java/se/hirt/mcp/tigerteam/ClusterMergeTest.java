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

import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

import org.junit.jupiter.api.Test;

import se.hirt.mcp.tigerteam.TigerTeamModel.ClusterMode;
import se.hirt.mcp.tigerteam.TigerTeamModel.ChannelEvent;
import se.hirt.mcp.tigerteam.TigerTeamMdnsService.DiscoveredPeer;
import se.hirt.mcp.tigerteam.TigerTeamModel.EventType;
import se.hirt.mcp.tigerteam.TigerTeamModel.HistorySide;
import se.hirt.mcp.tigerteam.TigerTeamModel.HubHealth;
import se.hirt.mcp.tigerteam.TigerTeamModel.MergeBallot;
import se.hirt.mcp.tigerteam.TigerTeamModel.MergePermission;
import se.hirt.mcp.tigerteam.TigerTeamModel.ReconcileReply;
import se.hirt.mcp.tigerteam.TigerTeamModel.ReconcileRequest;
import se.hirt.mcp.tigerteam.TigerTeamModel.SplitReport;
import se.hirt.mcp.tigerteam.TigerTeamModel.VoteRequest;

import static org.junit.jupiter.api.Assertions.*;

class ClusterMergeTest extends ClusterTestNodes {
	// ── Who continues ──────────────────────────────────────────────────────

	@Test
	void aMajorityHubYieldsToTheLongerHistoryAndItsSpokesAgreeAtOnce() throws Exception {
		var n = cluster(4);
		Node lone = n[0], hub = n[1];
		separate(List.of(lone), List.of(n[1], n[2], n[3]));
		lone.start();
		lone.serve();
		lone.post("only here");
		hub.start();
		hub.serve();
		n[2].start();
		n[3].start();
		joined(hub, n[2], n[3]);
		await("majority", 8, () -> hub.store.hasLiveVoterMajority(System.currentTimeMillis()));
		long highest = Math.max(lone.epoch(), hub.epoch());

		cut.clear();
		joined(lone, hub, n[2], n[3]);
		assertEquals(highest + 1, lone.epoch(), "one round was enough");
		assertTrue(n[3].has("only here"));
		assertEquals(0, hub.copies() + n[2].copies() + n[3].copies());
	}

	@Test
	void aLoneHubWithChangesOfItsOwnYieldsToTheMajorityAndSavesThem() throws Exception {
		var n = cluster(3);
		Node lone = n[0], hub = n[1];
		separate(List.of(lone), List.of(n[1], n[2]));
		hub.start();
		hub.serve();
		n[2].start();
		joined(hub, n[2]);
		hub.post("from the majority");
		lone.start();
		// The lone one has the higher epoch, which decided until now.
		lone.store.allocateNextHubEpoch(40);
		lone.serve();
		for (int i = 0; i < 5; i++)
			lone.post("lost " + i);
		assertTrue(lone.epoch() > hub.epoch());
		await("majority", 8, () -> hub.store.hasLiveVoterMajority(System.currentTimeMillis()));

		cut.clear();
		joined(hub, lone, n[2]);
		assertTrue(lone.has("from the majority"));
		assertFalse(lone.has("lost 4"));
		assertEquals(1, lone.copies());
		assertEquals(0, hub.copies());
	}

	@Test
	void aSpokeStaysWithItsHubUntilTheRoundIsDecided() throws Exception {
		var n = cluster(3);
		Node hub = n[0], spoke = n[1], other = n[2];
		separate(List.of(hub, spoke), List.of(other));
		hub.start();
		hub.serve();
		spoke.start();
		joined(hub, spoke);
		hub.post("majority work");
		other.start();
		other.store.allocateNextHubEpoch(60);
		other.serve();
		// Only the Spoke sees the other Hub, which announces itself with a higher epoch.
		cut.remove("1>2");
		cut.remove("2>1");
		other.cluster.announce(other.store.listClusterVoters(), other.epoch());
		var health = other.cluster.currentHealth();
		assertEquals(ClusterMode.HUB, health.mode());
		Thread.sleep(4000);
		assertTrue(spoke.follows(hub), state());
		assertTrue(hub.hub() && other.hub());

		// The Hub then learns the address from its Spoke.
		cut.clear();
		joined(hub, spoke, other);
	}

	@Test
	void channelsLearnOnceWhatWasNotTakenOver() throws Exception {
		var n = cluster(3);
		Node lone = n[0], hub = n[1];
		separate(List.of(lone), List.of(n[1], n[2]));
		hub.start();
		hub.serve();
		n[2].start();
		joined(hub, n[2]);
		hub.post("from the majority");
		lone.start();
		lone.serve();
		lone.post("lost 1");
		lone.post("lost 2");
		String machine = WorkingAlone.host(lone.cluster.nodeId());
		await("majority", 8, () -> hub.store.hasLiveVoterMajority(System.currentTimeMillis()));
		cut.clear();
		await(() -> "not told: " + state(), 25, () -> !splits(hub).isEmpty());
		joined(hub, lone, n[2]);
		// Asking again, after a lost answer or a restart, adds nothing.
		var report = new SplitReport(lone.cluster.nodeId(),
				lone.cluster.getLocalClusterStatus().historyCopies().getFirst().file(), "2026-12-28T10:00:00Z",
				Map.of(CH, 2), java.util.Set.of());
		hub.store.tellChannels(report);
		await("still waiting", 8, () -> lone.store.waitingSplitReports(lone.cluster.nodeId()).isEmpty());
		joined(hub, lone, n[2]);
		for (Node node : n) {
			var told = splits(node);
			assertEquals(1, told.size(), "node " + node.id);
			var details = told.getFirst().details();
			assertEquals("system", told.getFirst().actorId());
			assertEquals(EventType.MESSAGE_POSTED, told.getFirst().type());
			assertEquals(2, ((Number) details.get("changes")).intValue());
			assertTrue(details.get("body").toString().startsWith("2 changes made on " + machine), details.toString());
			assertFalse(details.containsKey("atLeast"), details.toString());
			assertEquals(report.file(), details.get("file"));
		}
		var copies = lone.cluster.getLocalClusterStatus().historyCopies();
		assertEquals(1, copies.size());
		assertTrue(java.nio.file.Files.size(java.nio.file.Path.of(copies.getFirst().file())) > 0);
		assertTrue(hub.cluster.getLocalClusterStatus().historyCopies().isEmpty());
	}

	private static List<ChannelEvent> splits(Node node) {
		return node.store.pollEventsWithCursor(CH, 0, 500, java.util.Set.of(), null).events().stream()
				.filter(e -> "HISTORY_SPLIT".equals(e.details().get("kind"))).toList();
	}

	@Test
	void aNewSpokePrefersTheHubWithAMajority() throws Exception {
		var n = cluster(5);
		Node lone = n[0], hub = n[1], late = n[4];
		separate(List.of(lone), List.of(n[1], n[2], n[3]));
		hub.start();
		hub.serve();
		n[2].start();
		n[3].start();
		joined(hub, n[2], n[3]);
		lone.start();
		lone.store.allocateNextHubEpoch(40);
		lone.serve();
		lone.post("longer");
		lone.post("and higher");
		await("majority", 8, () -> hub.store.hasLiveVoterMajority(System.currentTimeMillis()));
		late.start();
		await(() -> "attached to the wrong Hub: " + state(), 10, () -> late.follows(hub));
	}

	@Test
	void aSpokeFollowsItsHubToAnotherAddress() throws Exception {
		var n = cluster(2);
		Node hub = n[0], spoke = n[1];
		hub.start();
		hub.serve();
		spoke.start();
		joined(hub, spoke);
		long epoch = hub.epoch();
		var second = vertx.createHttpServer().requestHandler(request -> hub.router.handle(request));
		second.listen(0, "127.0.0.1").toCompletionStage().toCompletableFuture().get(5, TimeUnit.SECONDS);
		String url = "http://127.0.0.1:" + second.actualPort();
		cut.add("1>0");
		hub.cluster.setTestBoundHttpPortOverride(second.actualPort());
		hub.cluster.networkChanged();
		assertEquals(url, hub.cluster.getLocalClusterStatus().activeHubUrl());
		assertEquals(url, hub.cluster.currentHealth().activeHubUrl());
		spoke.cluster.onMdnsPeerEvent(new DiscoveredPeer(hub.cluster.nodeId(), "HUB", epoch, 2, "", 1, url, "", "", 120,
				false, java.time.Instant.now()));
		await(() -> "not at the new address: " + spoke.cluster.getLocalClusterStatus().activeHubUrl(), 15, () -> {
			// Adverts repeat.
			spoke.cluster.onMdnsPeerEvent(new DiscoveredPeer(hub.cluster.nodeId(), "HUB", epoch, 2, "", 1, url, "", "",
					120, false, java.time.Instant.now()));
			return url.equals(spoke.cluster.getLocalClusterStatus().activeHubUrl());
		});
		hub.post("at the new address");
		await("no sync", 10, () -> spoke.has("at the new address"));
		assertEquals(epoch, spoke.epoch());
	}

	@Test
	void threeLoneHubsBecomeOne() throws Exception {
		var n = cluster(5);
		for (int i = 0; i < 3; i++)
			for (int k = 0; k < i; k++)
				separate(List.of(n[i]), List.of(n[k]));
		for (int i = 0; i < 3; i++) {
			n[i].start();
			n[i].serve();
			for (int k = 0; k <= i; k++)
				n[i].post("hub " + i + " says " + k);
		}
		cut.clear();
		// The two last voters are off, so nobody has a majority. The one with most changes wins, and the work that
		// a Hub has taken over from another one counts too.
		await(() -> "not one Hub: " + state(), 30,
				() -> List.of(n[0], n[1], n[2]).stream().filter(Node::hub).count() == 1);
		var hub = List.of(n[0], n[1], n[2]).stream().filter(Node::hub).findFirst().orElseThrow();
		var others = List.of(n[0], n[1], n[2]).stream().filter(node -> node != hub).toArray(Node[]::new);
		joined(hub, others);
		// Whatever the order was, everything arrives once.
		await(() -> "not carried over: " + texts(hub), 30, () -> texts(hub).size() >= 6);
		joined(hub, others);
		for (Node node : List.of(n[0], n[1], n[2]))
			assertEquals(List.of("hub 0 says 0", "hub 1 says 0", "hub 1 says 1", "hub 2 says 0", "hub 2 says 1",
					"hub 2 says 2"), texts(node));
		assertEquals(0, hub.copies());
	}

	/** All messages without the first line of those that were carried over. */
	private static List<String> texts(Node node) {
		return node.store.pollEventsWithCursor(CH, 0, 500, java.util.Set.of(), null).events().stream()
				.filter(e -> "operator".equals(e.actorId()) && e.details().get("body") != null)
				.map(e -> e.details().get("body").toString().replaceFirst("(?s)^> \\*Carried.*?\\*\n\n", "")).sorted()
				.toList();
	}

	@Test
	void aFormerHubBringsItsLastMessage() throws Exception {
		var n = cluster(3);
		Node old = n[0], hub = n[1];
		old.start();
		old.serve();
		old.post("everybody has this");
		separate(List.of(old), List.of(hub, n[2]));
		old.post("nobody else has this");
		old.halt();
		hub.start();
		hub.serve();
		n[2].start();
		joined(hub, n[2]);
		hub.post("the next Hub");
		cut.clear();
		old.open();
		old.start();
		await(() -> "not carried over: " + state(), 25, () -> n[2].tookOver("nobody else has this"));
		joined(hub, old, n[2]);
		assertTrue(old.has("the next Hub"));
		await("no summary", 10, () -> old.has("Work from "));
		await("not done", 10, () -> CarryOver.DONE
				.equals(old.cluster.getLocalClusterStatus().historyCopies().getFirst().carryOver()));
		assertEquals(1, texts(old).stream().filter("nobody else has this"::equals).count());
	}

	@Test
	void anotherHubTakesOverInTheMiddle() throws Exception {
		var n = cluster(3);
		Node lone = n[0], hub = n[1], next = n[2];
		separate(List.of(lone), List.of(hub, next));
		hub.start();
		hub.serve();
		next.start();
		joined(hub, next);
		hub.post("majority");
		lone.start();
		lone.serve();
		for (int i = 0; i < 450; i++)
			lone.post("message " + (1000 + i));
		await("majority", 8, () -> hub.store.hasLiveVoterMajority(System.currentTimeMillis()));
		var calls = new java.util.concurrent.atomic.AtomicInteger();
		sending = request -> {
			// The Hub has a part of the messages that nobody else has yet.
			if (request.equals("0>1" + CarryOver.PATH) && calls.incrementAndGet() == 3) {
				cut.add("0>1");
				cut.add("2>1");
				cut.add("1>0");
				cut.add("1>2");
			}
		};
		cut.clear();
		await("not started", 30, () -> calls.get() >= 3);
		await(() -> "no other Hub: " + state(), 40, () -> next.hub() || lone.hub());
		Node leader = next.hub() ? next : lone;
		await(() -> "not all: " + texts(leader).size() + state(), 40, () -> texts(leader).size() >= 451);
		cut.clear();
		// Either of the two Hubs can win. The other one then brings what the winner does not have.
		await(() -> "not one history: " + state(), 60,
				() -> List.of(n).stream().filter(Node::hub).count() == 1 && texts(lone).equals(texts(hub))
						&& texts(next).equals(texts(hub))
						&& List.of(n).stream().flatMap(node -> node.store.historyCopies().stream())
								.allMatch(copy -> CarryOver.DONE.equals(copy.carryOver())));
		var expected = java.util.stream.IntStream.range(0, 450).mapToObj(i -> "message " + (1000 + i)).toList();
		assertEquals(expected, texts(hub).stream().filter(t -> t.startsWith("message")).toList());
		assertEquals(1, texts(hub).stream().filter("majority"::equals).count());
	}

	@Test
	void anOlderHubLeavesTheWorkInTheCopy() throws Exception {
		var n = cluster(3);
		Node lone = n[0], hub = n[1];
		separate(List.of(lone), List.of(hub, n[2]));
		hub.support = ClusterVoters.CONFIRMS;
		hub.start();
		hub.serve();
		n[2].start();
		joined(hub, n[2]);
		hub.post("majority");
		lone.start();
		lone.serve();
		lone.post("from the other side");
		lone.store.taskHub().promote(lone.epoch(), Map.of(), 1);
		lone.store.taskHub().operator("createTask", CH, Map.of("name", "Theirs", "description", "Split"));
		await("majority", 8, () -> hub.store.hasLiveVoterMajority(System.currentTimeMillis()));
		cut.clear();
		joined(hub, lone, n[2]);
		await("no copy", 10, () -> lone.copies() == 1);
		Thread.sleep(3000);
		assertEquals(CarryOver.WAITING, lone.cluster.getLocalClusterStatus().historyCopies().getFirst().carryOver());
		assertFalse(hub.tookOver("from the other side"));
		// The same Hub after an update to the first version that took messages over, but no tasks.
		hub.cluster.setReconcileSupportForTest(CarryOver.CARRIES);
		await("not carried over", 15, () -> lone.tookOver("from the other side"));
		await("the tasks do not wait", 15, () -> CarryOver.TASKS_WAITING
				.equals(lone.cluster.getLocalClusterStatus().historyCopies().getFirst().carryOver()));
		assertTrue(hub.store.pollEventsWithCursor(CH, 0, 500, java.util.Set.of(), null).events().stream()
				.anyMatch(e -> String.valueOf(e.details().get("body")).contains("Not carried over: 1 changed task")));
		// And to this one.
		hub.cluster.setReconcileSupportForTest(ClusterMerge.SUPPORT);
		await("tasks not carried over", 75,
				() -> lone.store.taskHub().operator("listTasks", CH, Map.of()).toString().contains("name=Theirs"));
	}

	@Test
	void twoHubsWithoutAMajorityBecomeOne() throws Exception {
		var n = cluster(5);
		separate(List.of(n[0]), List.of(n[1], n[2]));
		n[0].start();
		n[0].serve();
		n[1].start();
		n[1].serve();
		n[0].post("one");
		n[1].post("two");
		n[1].post("three");
		assertFalse(n[1].store.hasLiveVoterMajority(System.currentTimeMillis()));
		cut.clear();
		// Another machine starts just then, and two stay off.
		n[2].start();
		await(() -> "not one Hub: " + state(), 25, () -> n[0].hub() != n[1].hub());
		var hub = n[0].hub() ? n[0] : n[1];
		var other = n[0].hub() ? n[1] : n[0];
		joined(hub, other, n[2]);
		assertEquals(1, other.copies());
		assertEquals(0, hub.copies() + n[2].copies());
		assertTrue(hub.has(hub == n[1] ? "three" : "one"));
	}

	@Test
	void nothingIsReplacedUntilTheCopyWorks() throws Exception {
		var n = cluster(3);
		Node lone = n[0], hub = n[1];
		separate(List.of(lone), List.of(n[1], n[2]));
		hub.start();
		hub.serve();
		n[2].start();
		joined(hub, n[2]);
		hub.post("from the majority");
		lone.start();
		lone.serve();
		lone.post("only here");
		var folder = lone.dir.resolve("isolated-backups");
		java.nio.file.Files.writeString(folder, "This file is in the way");
		await("majority", 8, () -> hub.store.hasLiveVoterMajority(System.currentTimeMillis()));
		cut.clear();
		await(() -> "no error: " + state(), 25, () -> !lone.hub() && lone.store.backupError() != null);
		Thread.sleep(2500);
		assertTrue(lone.has("only here") && !lone.has("from the majority"), "its own rows stay");
		java.nio.file.Files.delete(folder);
		joined(hub, lone, n[2]);
		assertEquals(1, lone.copies());
		assertTrue(lone.has("from the majority") && !lone.has("only here"));
		assertNull(lone.store.backupError());
	}

	@Test
	void groupsThatForgotEachOtherJoinToo() throws Exception {
		var n = cluster(2);
		for (Node node : n)
			try (var c = node.store.openConnection(); var st = c.createStatement()) {
				st.executeUpdate("DELETE FROM cluster_voters WHERE storage_instance_id<>'"
						+ node.store.storageInstanceId() + "'");
			}
		for (Node node : n) {
			node.start();
			node.serve();
		}
		n[1].post("one");
		assertTrue(n[0].store.hasLiveVoterMajority(System.currentTimeMillis()));
		assertTrue(n[1].store.hasLiveVoterMajority(System.currentTimeMillis()));
		// Neither knows the other one as a voter. An advert would bring the address.
		n[0].cluster.heardOfHub(n[1].url);
		joined(n[1], n[0]);
		assertEquals(0, n[0].copies());
	}

	// ── A store that comes back ────────────────────────────────────────────

	@Test
	void aReturningStoreWithAHigherEpochAndNothingNewFollows() throws Exception {
		var n = cluster(2);
		n[0].store.allocateNextHubEpoch(50);
		n[1].start();
		n[1].serve();
		n[1].post("meanwhile");
		n[0].start();
		joined(n[1], n[0]);
		assertEquals(51, n[1].epoch());
		assertTrue(n[0].has("meanwhile"));
		assertEquals(0, n[0].copies());
	}

	@Test
	void aReturningStoreWithTheOnlyChangesContinuesAsHub() throws Exception {
		var n = cluster(2);
		n[0].store.recordLocalHubLeadership(n[0].store.allocateNextHubEpoch(50));
		n[0].store.postMessage(CH, "operator", "CHAT", null, "never replicated", List.of());
		n[1].start();
		n[1].serve();
		n[0].start();
		joined(n[0], n[1]);
		assertEquals(51, n[0].epoch());
		assertTrue(n[1].has("never replicated"));
		assertEquals(0, n[0].copies() + n[1].copies());
	}

	@Test
	void aReturningStoreThatOnlySawAHigherEpochFollows() throws Exception {
		var n = cluster(2);
		n[0].store.recordPendingSpokeTransition(50, "gone", true);
		n[1].start();
		n[1].serve();
		n[1].post("meanwhile");
		n[0].start();
		joined(n[1], n[0]);
		assertTrue(n[1].epoch() > 50);
		assertTrue(n[0].has("meanwhile"));
	}

	@Test
	void anEqualEpochWithAnotherHubsRowsIsNoReasonToFollow() throws Exception {
		var n = cluster(2);
		n[0].store.recordLocalHubLeadership(n[0].store.allocateNextHubEpoch(8));
		n[0].store.postMessage(CH, "operator", "CHAT", null, "never replicated", List.of());
		n[1].store.allocateNextHubEpoch(7);
		n[1].start();
		n[1].serve();
		assertEquals(8, n[1].epoch());
		n[0].start();
		joined(n[0], n[1]);
		assertTrue(n[1].has("never replicated"));
		assertEquals(0, n[1].copies());
	}

	// ── Rounds that fail ───────────────────────────────────────────────────

	@Test
	void aRoundWithoutAllVotesChangesNothing() throws Exception {
		var n = cluster(5);
		Node winner = n[0], loser = n[1], spoke = n[2];
		separate(List.of(winner), List.of(loser, spoke));
		winner.start();
		winner.serve();
		for (int i = 0; i < 4; i++)
			winner.post("work " + i);
		loser.start();
		loser.serve();
		spoke.start();
		joined(loser, spoke);
		String key = "k";
		loser.store.joinChannel(CH, "holder", "Holder", "agy", null, null, "COLLABORATOR", false, null);
		assertTrue(loser.store.acquireLock(CH, "holder", key, 60, "work").acquired());
		long winnerEpoch = winner.epoch(), loserEpoch = loser.epoch();
		long before = loser.store.currentPersistedEpoch();

		cut.clear();
		// The Spoke answers, but the request for its vote gets lost.
		cut.add("0>2/api/cluster/vote");
		await("the loser voted", 15, () -> loser.store.currentPersistedEpoch() > before);
		await("the round failed", 15, () -> winner.cluster.mergeNotice().contains("did not answer"));
		assertTrue(winner.hub() && loser.hub());
		assertEquals(winnerEpoch, winner.epoch());
		assertEquals(loserEpoch, loser.epoch());
		assertTrue(spoke.follows(loser));
		assertEquals(1, loser.store.listLocks(CH, null, null).size());
		loser.post("still a Hub");
		for (int i = 0; i < 5; i++)
			winner.post("more");

		cut.clear();
		joined(winner, loser, spoke);
		assertEquals(1, loser.copies());
	}

	// ── Rounds that cannot succeed ─────────────────────────────────────────

	/**
	 * A Hub with a majority that cannot call its Spoke, and a lone Hub. The Spoke still sends
	 * heartbeats, as behind a firewall.
	 */
	private Node[] hubThatCannotCallItsSpoke(Integer supportOfTheOther) throws Exception {
		var n = cluster(3);
		separate(List.of(n[0], n[1]), List.of(n[2]));
		n[0].start();
		n[0].serve();
		// It does not answer over its stream either.
		n[1].reverseVotes = false;
		n[1].start();
		n[0].post("one");
		joined(n[0], n[1]);
		await("majority", 8, () -> n[0].store.hasLiveVoterMajority(System.currentTimeMillis()));
		n[2].support = supportOfTheOther;
		n[2].start();
		return n;
	}

	private static String unreachable(Node from, Node to) {
		return to.cluster.nodeId() + " does not answer Hub " + from.cluster.nodeId() + " at " + to.url
				+ ". Check its firewall and address.";
	}

	/**
	 * Whether this node held back changes for a round, seen when it asked the other Hub for proof.
	 */
	private AtomicInteger consents(Node node, Node other) {
		var held = new AtomicInteger();
		sending = request -> {
			if (request.equals(node.id + ">" + other.id + "/api/cluster/health") && node.cluster.merge().holding())
				held.incrementAndGet();
		};
		return held;
	}

	/** Test 25 of TT-13. The losing Hub is a voter too, but it does not count. */
	@Test
	void withoutEnoughVotersInReachNoRoundBegins() throws Exception {
		var n = hubThatCannotCallItsSpoke(ClusterMerge.SUPPORT);
		n[2].serve();
		long hub = n[0].store.currentPersistedEpoch(), spoke = n[1].store.currentPersistedEpoch(),
				lone = n[2].store.currentPersistedEpoch();
		var held = consents(n[2], n[0]);
		cut.clear();
		cut.add("0>1");
		String why = unreachable(n[0], n[1]);
		await(() -> "both sides say why: " + state(), 20,
				() -> n[0].cluster.mergeNotice().equals("Not joined with Hub " + n[2].cluster.nodeId() + " yet: " + why)
						&& n[2].cluster.mergeNotice()
								.equals("Not joined with Hub " + n[0].cluster.nodeId() + " yet: " + why));
		// Some more attempts of both sides.
		Thread.sleep(5000);
		assertTrue(n[0].hub() && n[2].hub(), state());
		assertEquals(hub, n[0].store.currentPersistedEpoch(), "no epoch was reserved");
		assertEquals(spoke, n[1].store.currentPersistedEpoch());
		assertEquals(lone, n[2].store.currentPersistedEpoch());
		assertEquals(0, held.get(), "the other side never held changes back");
		n[2].post("accepted");

		cut.clear();
		joined(n[0], n[1], n[2]);
		assertEquals("", n[0].cluster.mergeNotice());
	}

	/** Test 25 of TT-13, for a Hub that knows no rounds. */
	@Test
	void withoutEnoughVotersInReachAHubDoesNotGoAboveAnOlderOne() throws Exception {
		var n = hubThatCannotCallItsSpoke(null);
		n[2].store.allocateNextHubEpoch(40);
		n[2].serve();
		assertTrue(n[2].epoch() > n[0].epoch());
		long hub = n[0].store.currentPersistedEpoch();
		cut.clear();
		cut.add("0>1");
		// The Spoke would follow the higher epoch by itself.
		separate(List.of(n[1]), List.of(n[2]));
		await(() -> "it says why: " + state(), 20, () -> n[0].cluster.mergeNotice().contains(unreachable(n[0], n[1])));
		assertTrue(n[0].hub() && n[2].hub(), state());
		assertEquals(hub, n[0].store.currentPersistedEpoch(), "no epoch was reserved");

		cut.clear();
		joined(n[0], n[1], n[2]);
	}

	/** Test 26 of TT-13. */
	@Test
	void duringAChangeOfTheVotersBothMajoritiesMustBeInReach() throws Exception {
		var n = cluster(4);
		separate(List.of(n[0], n[1], n[2]), List.of(n[3]));
		// Nodes 0 and 1 are the voters, node 2 is being added, and node 3 is no voter here.
		sql(n[0], "DELETE FROM cluster_voters WHERE storage_instance_id='" + n[3].store.storageInstanceId() + "'",
				"UPDATE cluster_voters SET pending_change='ADD' WHERE storage_instance_id='"
						+ n[2].store.storageInstanceId() + "'",
				"CREATE TRIGGER stays_pending BEFORE UPDATE OF pending_change ON cluster_voters"
						+ " BEGIN SELECT RAISE(IGNORE); END");
		n[0].start();
		n[0].serve();
		n[1].reverseVotes = false;
		n[1].start();
		n[2].start();
		n[0].post("one");
		joined(n[0], n[1], n[2]);
		await("majority", 8, () -> n[0].store.hasLiveVoterMajority(System.currentTimeMillis()));
		n[3].start();
		n[3].serve();
		assertTrue(n[0].store.listClusterVoters().stream().anyMatch(v -> ClusterVoters.ADD.equals(v.change())));
		long epoch = n[0].store.currentPersistedEpoch();
		var held = consents(n[3], n[0]);
		cut.clear();
		// Nodes 0 and 2 are two of three voters after the change, but one of two before it.
		cut.add("0>1");
		await(() -> "it says why: " + state(), 20, () -> n[0].cluster.mergeNotice().contains(unreachable(n[0], n[1])));
		Thread.sleep(3000);
		assertEquals(epoch, n[0].store.currentPersistedEpoch(), "no epoch was reserved");
		assertEquals(0, held.get());
		assertTrue(n[0].hub() && n[3].hub(), state());

		sql(n[0], "DROP TRIGGER stays_pending");
		cut.clear();
		joined(n[0], n[1], n[2], n[3]);
	}

	/** Test 27 of TT-13. */
	@Test
	void ifTheVotersChangeAfterTheCheckNoEpochBegins() throws Exception {
		var n = hubThatCannotCallItsSpoke(ClusterMerge.SUPPORT);
		n[2].serve();
		long epoch = n[0].epoch();
		var changed = new java.util.concurrent.atomic.AtomicBoolean();
		sending = request -> {
			// The other side is just agreeing. So the check is over, and the vote has not begun.
			if (request.equals("2>0/api/cluster/health") && n[2].cluster.merge().holding()
					&& changed.compareAndSet(false, true))
				sql(n[0], "UPDATE cluster_meta SET voter_generation=voter_generation+1");
		};
		cut.clear();
		endsWithoutAChange(n[0], n[2], epoch, ClusterMerge.OTHER_VOTERS);
		assertTrue(changed.get());
		joined(n[0], n[1], n[2]);
	}

	/** It answers, so the notice must not blame its firewall. */
	@Test
	void aMissingVoterThatIsAHubItselfIsNamedAsOne() throws Exception {
		var n = cluster(5);
		separate(List.of(n[0], n[1], n[2]), List.of(n[3], n[4]));
		separate(List.of(n[3]), List.of(n[4]));
		n[0].start();
		n[0].serve();
		n[1].reverseVotes = false;
		n[1].start();
		n[2].start();
		n[0].post("one");
		joined(n[0], n[1], n[2]);
		await("majority", 8, () -> n[0].store.hasLiveVoterMajority(System.currentTimeMillis()));
		for (int i = 3; i < 5; i++) {
			n[i].start();
			n[i].serve();
		}
		long epoch = n[0].store.currentPersistedEpoch();
		cut.clear();
		cut.add("0>1");
		separate(List.of(n[3]), List.of(n[4]));
		await(() -> "it names both: " + state(), 20, () -> {
			String notice = n[0].cluster.mergeNotice();
			return notice.contains(unreachable(n[0], n[1])) && notice.contains(" is a Hub itself and cannot vote.");
		});
		assertEquals(epoch, n[0].store.currentPersistedEpoch());
		cut.clear();
		joined(n[0], n[1], n[2], n[3], n[4]);
	}

	/** A Hub with a Spoke and most changes, and a lone Hub. Two voters are off. */
	private Node[] winnerWithSpokeAndLoneHub() throws Exception {
		var n = cluster(5);
		separate(List.of(n[0], n[1]), List.of(n[2]));
		n[0].start();
		n[0].serve();
		n[1].start();
		n[0].post("one");
		n[0].post("two");
		joined(n[0], n[1]);
		n[2].start();
		n[2].serve();
		return n;
	}

	@Test
	void aRoundThatLastsTooLongDoesNotStart() throws Exception {
		var n = winnerWithSpokeAndLoneHub();
		long epoch = n[0].epoch();
		sending = request -> {
			// As if the machine of the winner slept in the middle of the vote.
			if (request.equals("0>1/api/cluster/vote"))
				java.util.concurrent.locks.LockSupport.parkNanos(TimeUnit.MILLISECONDS.toNanos(5200));
		};
		cut.clear();
		await(() -> "the round did not end: " + state(), 20,
				() -> n[0].cluster.mergeNotice().contains("took too long"));
		assertTrue(n[0].hub() && n[2].hub());
		assertEquals(epoch, n[0].epoch());
		sending = request -> {
		};
		joined(n[0], n[1], n[2]);
	}

	@Test
	void aLaterRoundStopsAnEarlierOne() throws Exception {
		var n = winnerWithSpokeAndLoneHub();
		long epoch = n[0].epoch(), before = n[1].store.currentPersistedEpoch();
		var once = new java.util.concurrent.atomic.AtomicBoolean();
		sending = request -> {
			// The Spoke has just voted in this round. Now it also votes in a later one.
			if (request.equals("0>1/api/cluster/health") && n[1].store.currentPersistedEpoch() > before
					&& once.compareAndSet(false, true))
				n[1].store.tryCastPersistedVote(before + 50, "somebody", null);
		};
		cut.clear();
		// The other side does not see that, so the winner has to.
		cut.add("2>1/api/cluster/health");
		await(() -> "the round did not end: " + state(), 20,
				() -> n[0].cluster.mergeNotice().contains("a later round has begun"));
		assertTrue(n[0].hub() && n[2].hub());
		assertEquals(epoch, n[0].epoch());
		joined(n[0], n[1], n[2]);
		assertTrue(n[0].epoch() > before + 50);
	}

	private static long soon() {
		return System.nanoTime() + TimeUnit.SECONDS.toNanos(5);
	}

	private static void sleep(long millis) {
		try {
			Thread.sleep(millis);
		} catch (InterruptedException e) {
			Thread.currentThread().interrupt();
		}
	}

	/** Runs once, before the first request of this kind that gets through. */
	private void before(String kind, Runnable action) {
		var once = new java.util.concurrent.atomic.AtomicBoolean();
		sending = request -> {
			if (request.equals(kind) && once.compareAndSet(false, true))
				action.run();
		};
	}

	/** The round ends for this reason, and both sides serve on as before. */
	private void endsWithoutAChange(Node leader, Node other, long epoch, String reason) throws Exception {
		await(() -> "the round did not end: " + state(), 20, () -> leader.cluster.mergeNotice().contains(reason));
		assertTrue(leader.hub() && other.hub(), state());
		assertEquals(epoch, leader.epoch());
	}

	@Test
	void aFailedReservationDoesNotBlockASpoke() throws Exception {
		var n = cluster(2);
		n[0].start();
		n[0].serve();
		n[1].start();
		joined(n[0], n[1]);
		assertFalse(n[1].cluster.reserveEpoch(n[1].store.currentPersistedEpoch()));
		assertFalse(TigerTeamClusterService.localHubActive(n[1].dir));
		n[0].post("still arrives");
		await("the import is blocked", 8, () -> n[1].has("still arrives"));
		// Its own vote cannot be saved, but the lock is already taken.
		try (var c = n[1].store.openConnection(); var st = c.createStatement()) {
			st.executeUpdate("CREATE TRIGGER no_vote BEFORE UPDATE OF voted_for_epoch ON cluster_meta "
					+ "BEGIN SELECT RAISE(ABORT,'no vote'); END");
			assertFalse(n[1].cluster.reserveEpoch(n[1].store.currentPersistedEpoch() + 1));
			st.executeUpdate("DROP TRIGGER no_vote");
		}
		assertFalse(TigerTeamClusterService.localHubActive(n[1].dir));
		// Between a reservation and the end of its round, the Spoke needs the lock.
		assertTrue(n[1].cluster.reserveEpoch(n[1].store.currentPersistedEpoch() + 1));
		assertTrue(TigerTeamClusterService.localHubActive(n[1].dir));
		n[1].cluster.reservationFailed();
		assertFalse(TigerTeamClusterService.localHubActive(n[1].dir));
		// A Hub keeps its own lock.
		assertFalse(n[0].cluster.reserveEpoch(1));
		n[0].cluster.reservationFailed();
		assertTrue(TigerTeamClusterService.localHubActive(n[0].dir));
	}

	@Test
	void aRefusalWithAHigherEpochEndsTheRoundOfAMajority() throws Exception {
		var n = cluster(5);
		separate(List.of(n[0], n[1], n[2], n[3]), List.of(n[4]));
		n[0].start();
		n[0].serve();
		for (int i = 1; i < 4; i++)
			n[i].start();
		n[0].post("one");
		joined(n[0], n[1], n[2], n[3]);
		await("majority", 8, () -> n[0].store.hasLiveVoterMajority(System.currentTimeMillis()));
		n[4].start();
		n[4].serve();
		long epoch = n[0].epoch(), later = Math.max(epoch, n[4].epoch()) + 50;
		// Three of five stores still agree, but the fourth has just voted in a later round.
		before("0>3/api/cluster/vote", () -> n[3].store.tryCastPersistedVote(later, "somebody", null));
		cut.clear();
		endsWithoutAChange(n[0], n[4], epoch, "a later round has begun");
		joined(n[0], n[1], n[2], n[3], n[4]);
		assertTrue(n[0].epoch() > later);
	}

	@Test
	void aHigherEpochOfTheOtherSideEndsTheRound() throws Exception {
		var n = winnerWithSpokeAndLoneHub();
		// Only the requests of the test get through.
		cut.remove("2>0");
		cut.add("2>0/api/cluster/health");
		long epoch = n[0].epoch();
		var mine = n[2].cluster.historyForTest(n[0].cluster.historyForTest(null));
		var plan = ask(n[2], n[0], ClusterMerge.YIELD, mine, null);
		assertTrue(plan.ok(), plan.reason());
		// A store that only the other side can reach has voted for a later epoch.
		long later = plan.round().targetEpoch() + 7;
		var higher = new HistorySide(mine.storageId(), mine.nodeId(), mine.url(), mine.mode(), mine.epoch(), later,
				mine.terms(), mine.seq(), mine.progress(), mine.taskRevision(), mine.canLead(), mine.majority(),
				mine.liveVoters(), List.of(), mine.changes());
		assertTrue(ask(n[2], n[0], ClusterMerge.GRANT, higher, plan.round()).ok());
		endsWithoutAChange(n[0], n[2], epoch, "a later round has begun");
		// The next round goes above it, even if the other side does not name it again.
		plan = ask(n[2], n[0], ClusterMerge.YIELD, mine, null);
		assertTrue(plan.ok(), plan.reason());
		assertEquals(later + 1, plan.round().targetEpoch());
	}

	private static ReconcileReply ask(Node from, Node to, String step, HistorySide side, MergePermission round) {
		return from.cluster.reconcile(to.url,
				new ReconcileRequest(from.store.clusterId(), step, side, round, true, null), 4000);
	}

	@Test
	void aStoreThatAppearsDuringTheVoteStartsTheRoundAgain() throws Exception {
		var n = winnerWithSpokeAndLoneHub();
		var links = List.copyOf(cut);
		separate(List.of(n[3]), List.of(n[0], n[1], n[2]));
		n[3].start();
		long epoch = n[0].epoch();
		// Only the winner reaches it.
		before("0>1/api/cluster/vote", () -> cut.removeAll(List.of("0>3", "3>0")));
		cut.removeAll(links);
		endsWithoutAChange(n[0], n[2], epoch, "has just appeared");
		cut.clear();
		joined(n[0], n[1], n[2], n[3]);
	}

	@Test
	void aStoreThatOnlyTheOtherSideReachesStartsTheRoundAgain() throws Exception {
		appearsAtTheOtherSide();
	}

	/** The losing side begins, but the winner can call it too. */
	@Test
	void aStoreAtTheOtherSideAlsoCountsIfThatSideBegins() throws Exception {
		appearsAtTheOtherSide("0>2" + ClusterMerge.PATH);
	}

	/** At first, only the losing side can call. The way back opens during the vote. */
	@Test
	void aStoreAtTheOtherSideCountsAsSoonAsThatSideCanBeAsked() throws Exception {
		appearsAtTheOtherSide("0>2");
	}

	/** The way back opens during the vote. By then, the losing side has voted for a later epoch. */
	@Test
	void aHigherEpochAtTheOtherSideEndsTheRoundDuringTheVote() throws Exception {
		var n = winnerWithSpokeAndLoneHub();
		long epoch = n[0].epoch();
		before("0>1/api/cluster/vote", () -> {
			assertTrue(n[2].store.tryCastPersistedVote(500, "somebody", null));
			cut.remove("0>2");
		});
		cut.removeIf(link -> !link.equals("0>2"));
		endsWithoutAChange(n[0], n[2], epoch, "a later round has begun");
		joined(n[0], n[1], n[2]);
		assertTrue(n[0].epoch() > 500, state());
	}

	/** During the vote, the losing side reaches node 3. The winner does not. */
	private void appearsAtTheOtherSide(String ... cutUntilThen) throws Exception {
		var n = winnerWithSpokeAndLoneHub();
		var links = List.copyOf(cut);
		separate(List.of(n[3]), List.of(n[0], n[1], n[2]));
		n[3].start();
		long epoch = n[0].epoch();
		before("0>1/api/cluster/vote", () -> {
			cut.removeAll(List.of("2>3", "3>2"));
			cut.removeAll(List.of(cutUntilThen));
		});
		cut.removeAll(links);
		cut.addAll(List.of(cutUntilThen));
		endsWithoutAChange(n[0], n[2], epoch, "has just appeared");
		cut.clear();
		joined(n[0], n[1], n[2], n[3]);
	}

	@Test
	void withoutAConfirmationOfTheOtherSideTheRoundEnds() throws Exception {
		var n = winnerWithSpokeAndLoneHub();
		long epoch = n[0].epoch();
		before("0>1/api/cluster/vote", () -> cut.add("0>2" + ClusterMerge.PATH));
		cut.clear();
		endsWithoutAChange(n[0], n[2], epoch, "did not confirm its consent");
		cut.clear();
		joined(n[0], n[1], n[2]);
	}

	/** The losing side began, and at that time the winner could call it too. */
	@Test
	void aLosingSideThatDisappearsEndsTheRound() throws Exception {
		var n = winnerWithSpokeAndLoneHub();
		long epoch = n[0].epoch();
		before("0>1/api/cluster/vote", () -> cut.add("0>2"));
		cut.clear();
		cut.add("0>2" + ClusterMerge.PATH);
		endsWithoutAChange(n[0], n[2], epoch, "does not answer any more");
		cut.clear();
		joined(n[0], n[1], n[2]);
	}

	@Test
	void aVoterThatDisappearsEndsTheRound() throws Exception {
		var n = winnerWithSpokeAndLoneHub();
		long epoch = n[0].epoch();
		before("0>1/api/cluster/vote", () -> cut.add("0>1/api/cluster/health"));
		cut.clear();
		endsWithoutAChange(n[0], n[2], epoch, "does not answer any more");
		cut.clear();
		joined(n[0], n[1], n[2]);
	}

	@Test
	void theTimeForTheRoundBeginsBeforeTheConsent() throws Exception {
		var n = winnerWithSpokeAndLoneHub();
		long epoch = n[0].epoch();
		// Only the losing side can begin. Its consent arrives late, and then the vote takes a while.
		cut.clear();
		cut.add("0>2");
		sending = request -> {
			if (request.equals("2>0" + ClusterMerge.PATH)
					&& n[2].cluster.currentHealth().reconcile().permission() != null)
				sleep(3500);
			if (request.equals("0>1/api/cluster/vote"))
				sleep(2000);
		};
		endsWithoutAChange(n[0], n[2], epoch, "took too long");
		sending = request -> {
		};
		joined(n[0], n[1], n[2]);
	}

	@Test
	void aBusyDatabaseDoesNotStartTheRoundLate() throws Exception {
		var n = winnerWithSpokeAndLoneHub();
		long epoch = n[0].epoch(), before = n[1].store.currentPersistedEpoch();
		var once = new java.util.concurrent.atomic.AtomicBoolean();
		sending = request -> {
			// Neither the vote nor the wait after it takes five seconds, but both together do.
			if (request.equals("0>1/api/cluster/vote"))
				sleep(2000);
			// The votes are there. Before the last step, somebody else writes for a long time.
			if (request.equals("0>1/api/cluster/health") && n[1].store.currentPersistedEpoch() > before
					&& once.compareAndSet(false, true)) {
				var held = new java.util.concurrent.CountDownLatch(1);
				Thread.ofPlatform().start(() -> {
					synchronized (n[0].store.writeLock) {
						held.countDown();
						sleep(4000);
					}
				});
				try {
					held.await(5, TimeUnit.SECONDS);
				} catch (InterruptedException e) {
					Thread.currentThread().interrupt();
				}
			}
		};
		cut.clear();
		endsWithoutAChange(n[0], n[2], epoch, "took too long");
		joined(n[0], n[1], n[2]);
	}

	@Test
	void aNewerRoundReplacesOneWhoseProofIsOnTheWay() throws Exception {
		consentsToALaterRound(true, (loser, consent) -> before("1>0/api/cluster/health", consent));
	}

	/**
	 * If the winner has a majority, the loser stores no vote. Only its consent names the later
	 * round.
	 */
	@Test
	void aNewerRoundWithoutAVoteReplacesTheEarlierOneToo() throws Exception {
		consentsToALaterRound(false, (loser, consent) -> before("1>0/api/cluster/health", consent));
	}

	@Test
	void aNewerRoundReplacesOneWhoseProofIsBeingChecked() throws Exception {
		consentsToALaterRound(false, (loser, consent) -> loser.inside("followRound", consent));
	}

	/** Nodes 0 and 2 are Hubs that do not know each other. Both want to join with node 1. */
	private Node[] loserBetweenTwoWinners() throws Exception {
		var n = cluster(3);
		separate(List.of(n[0]), List.of(n[1], n[2]));
		separate(List.of(n[1]), List.of(n[2]));
		for (Node node : n) {
			node.start();
			node.serve();
		}
		n[0].post("first");
		n[2].post("second");
		onlyRequestsOfTheTest(0, 2);
		return n;
	}

	private void consentsToALaterRound(boolean vote, java.util.function.BiConsumer<Node, Runnable> duringTheProof)
			throws Exception {
		var n = loserBetweenTwoWinners();
		var loser = n[1].cluster.historyForTest(null);
		HistorySide first = n[0].cluster.historyForTest(loser), second = n[2].cluster.historyForTest(loser);
		var r1 = new MergePermission("r1", first.storageId(), 90);
		var r2 = new MergePermission("r2", second.storageId(), 120);
		assertTrue(prepare(n[0], n[1], first, r1).ok());
		// The proof of the first round is there. While it is fetched, the loser agrees to a later round.
		var consent = new java.util.concurrent.atomic.AtomicReference<ReconcileReply>();
		commit(n[0], r1, () -> duringTheProof.accept(n[1], () -> consent.set(prepare(n[2], n[1], second, r2, vote))));
		await(() -> "no second consent: " + state(), 5, () -> consent.get() != null);
		assertTrue(consent.get().ok(), consent.get().reason());
		assertEquals(vote ? 120 : 90, n[1].store.currentPersistedEpoch());
		Thread.sleep(700);
		assertTrue(n[1].hub(), "the first round does not count any more");
		commit(n[2], r2, () -> {
		});
		await(() -> "did not follow the second round: " + state(), 5, () -> !n[1].hub());
		assertEquals(n[2].cluster.nodeId(), n[1].cluster.getLocalClusterStatus().activeHubNodeId());
	}

	/**
	 * The loser has checked everything and is about to follow. Then a later round comes too late.
	 */
	@Test
	void aLoserThatFollowsAgreesToNoOtherRound() throws Exception {
		var n = loserBetweenTwoWinners();
		var loser = n[1].cluster.historyForTest(null);
		var second = n[2].cluster.historyForTest(loser);
		var r1 = new MergePermission("r1", n[0].store.storageInstanceId(), 90);
		var r2 = new MergePermission("r2", second.storageId(), 120);
		assertTrue(prepare(n[0], n[1], n[0].cluster.historyForTest(loser), r1).ok());
		var consent = new java.util.concurrent.atomic.AtomicReference<ReconcileReply>();
		var hub = new java.util.concurrent.atomic.AtomicBoolean();
		commit(n[0], r1, () -> n[1].inside("transitionToSpokeLocked", () -> {
			hub.set(n[1].hub());
			consent.set(prepare(n[2], n[1], second, r2, false));
		}));
		await(() -> "did not follow the first round: " + state(), 5, () -> !n[1].hub());
		assertEquals(n[0].cluster.nodeId(), n[1].cluster.getLocalClusterStatus().activeHubNodeId());
		assertTrue(hub.get(), "the request came before the change");
		assertFalse(consent.get().ok());
		assertEquals("BUSY", consent.get().reason());
		assertTrue(prepare(n[2], n[1], second, r2, false).reason().contains("is not a Hub"));
	}

	/**
	 * The loser asks the winner for its health before it agrees. A lot can happen during that time.
	 */
	private ReconcileReply whileTheWinnerIsChecked(Node[] n, Runnable action) {
		var loser = n[1].cluster;
		var once = new java.util.concurrent.atomic.AtomicBoolean();
		sending = request -> {
			if (request.equals("1>0/api/cluster/health") && loser.merge().holding() && once.compareAndSet(false, true))
				action.run();
		};
		var side = n[0].cluster.historyForTest(loser.historyForTest(null));
		var reply = prepare(n[0], n[1], side, new MergePermission("r1", side.storageId(), 90), false);
		assertTrue(once.get());
		return reply;
	}

	@Test
	void aStoreThatFollowedAHubInTheMeantimeDoesNotAgree() throws Exception {
		var n = loserBetweenTwoWinners();
		var reply = whileTheWinnerIsChecked(n, () -> n[1].cluster.followOlder(n[2].url, n[2].cluster.currentHealth()));
		assertFalse(reply.ok());
		assertTrue(reply.reason().contains("has just changed its Hub"), reply.reason());
	}

	@Test
	void aStoreThatVotedInTheMeantimeDoesNotAgree() throws Exception {
		var n = loserBetweenTwoWinners();
		var reply = whileTheWinnerIsChecked(n,
				() -> assertTrue(n[1].store.tryCastPersistedVote(200, "somebody", null)));
		assertFalse(reply.ok());
		assertEquals("LOWER_TERM", reply.reason());
		assertTrue(n[1].hub());
	}

	@Test
	void aStoreThatCannotReadItsDatabaseDoesNotAgree() throws Exception {
		var n = loserBetweenTwoWinners();
		try {
			// The winner has answered. Only the last check does not work.
			var reply = whileTheWinnerIsChecked(n, () -> n[1].inside("check", () -> hideMetadata(n[1])));
			assertFalse(reply.ok());
			assertTrue(reply.reason().contains("cannot be read"), reply.reason());
		} finally {
			restoreMetadata(n[1]);
		}
	}

	@Test
	void aStoreThatAgreedToALaterRoundInTheMeantimeDoesNotAgree() throws Exception {
		var n = loserBetweenTwoWinners();
		var second = n[2].cluster.historyForTest(n[1].cluster.historyForTest(null));
		var r2 = new MergePermission("r2", second.storageId(), 120);
		var reply = whileTheWinnerIsChecked(n, () -> assertTrue(prepare(n[2], n[1], second, r2, false).ok()));
		assertFalse(reply.ok());
		assertEquals("BUSY", reply.reason());
		assertEquals(r2, n[1].cluster.currentHealth().reconcile().permission());
	}

	@Test
	void onlyTheCurrentConsentIsConfirmed() throws Exception {
		var n = loserBetweenTwoWinners();
		var side = n[0].cluster.historyForTest(n[1].cluster.historyForTest(null));
		var round = new MergePermission("r1", side.storageId(), 90);
		assertEquals("NO_ROUND", ask(n[0], n[1], ClusterMerge.LOOK, side, round).reason());
		assertTrue(prepare(n[0], n[1], side, round).ok());
		assertTrue(ask(n[0], n[1], ClusterMerge.LOOK, side, round).ok());
		assertEquals("NO_ROUND",
				ask(n[0], n[1], ClusterMerge.LOOK, side, new MergePermission("r1", side.storageId(), 91)).reason());
	}

	@Test
	void aStoreThatCannotReadItsDatabaseDoesNotFollow() throws Exception {
		var n = loserBetweenTwoWinners();
		var side = n[0].cluster.historyForTest(n[1].cluster.historyForTest(null));
		var round = new MergePermission("r1", side.storageId(), 90);
		assertTrue(prepare(n[0], n[1], side, round).ok());
		commit(n[0], round, () -> n[1].inside("followRound", () -> hideMetadata(n[1])));
		try {
			await(() -> "no reason: " + state(), 5, () -> n[1].cluster.mergeNotice().contains("cannot be read"));
			assertTrue(n[1].hub(), state());
		} finally {
			restoreMetadata(n[1]);
		}
		cut.removeAll(List.of("0>1/api/cluster/health", "1>0" + ClusterMerge.PATH));
		joined(n[0], n[1]);
	}

	private static void hideMetadata(Node node) {
		sql(node, "CREATE TABLE kept AS SELECT * FROM cluster_meta", "DELETE FROM cluster_meta");
	}

	private static void restoreMetadata(Node node) {
		sql(node, "INSERT INTO cluster_meta SELECT * FROM kept", "DROP TABLE kept");
	}

	private static void sql(Node node, String ... statements) {
		try (var c = node.store.openConnection(); var st = c.createStatement()) {
			for (String statement : statements)
				st.execute(statement);
		} catch (java.sql.SQLException e) {
			throw new IllegalStateException(e);
		}
	}

	@Test
	void aVoteForALaterEpochStopsTheFollower() throws Exception {
		var n = cluster(2);
		separate(List.of(n[0]), List.of(n[1]));
		for (Node node : n) {
			node.start();
			node.serve();
		}
		n[0].post("first");
		onlyRequestsOfTheTest(0);
		var round = new MergePermission("r1", n[0].store.storageInstanceId(), 90);
		assertTrue(prepare(n[0], n[1], n[0].cluster.historyForTest(n[1].cluster.historyForTest(null)), round).ok());
		// An ordinary ballot of somebody else, while the proof is fetched.
		commit(n[0], round, () -> before("1>0/api/cluster/health",
				() -> assertTrue(n[1].store.tryCastPersistedVote(120, "somebody", null))));
		await(() -> "no reason: " + state(), 5, () -> n[1].cluster.mergeNotice().contains("a later round has begun"));
		assertTrue(n[1].hub(), state());
		n[1].write("changes are accepted again");
		cut.clear();
		joined(n[0], n[1]);
		assertTrue(n[0].epoch() > 120, state());
	}

	/** Starts the epoch of a round without asking anybody. */
	private static void commit(Node node, MergePermission round, Runnable first) throws Exception {
		var committed = ClusterMerge.class.getDeclaredField("committed");
		committed.setAccessible(true);
		assertTrue(node.store.tryCastPersistedVote(round.targetEpoch(), node.cluster.nodeId(), null));
		first.run();
		committed.set(node.cluster.merge(), round);
		assertNull(node.cluster.commitRound(round.targetEpoch(), node.store.voterGeneration(), soon(),
				java.util.Set.of(node.store.storageInstanceId()), Map.of(), 1, () -> {
				}));
	}

	@Test
	void quietProgressIsNamedInItsChannel() throws Exception {
		quietProgress(false);
	}

	/** One counter covers all channels. So the numbers are only lower limits here. */
	@Test
	void quietProgressBesidesOtherChangedTasksIsAnEstimate() throws Exception {
		quietProgress(true);
	}

	@SuppressWarnings("unchecked")
	private void quietProgress(boolean alsoElsewhere) throws Exception {
		limits = new WorkingAlone.Limits(1500, 1000, 9000, 9000);
		var n = cluster(3);
		Node lone = n[0], hub = n[1];
		hub.start();
		hub.serve();
		lone.start();
		n[2].start();
		joined(hub, lone, n[2]);
		hub.cluster.createChannel("other", "", "operator", "plan");
		hub.task("createTask", Map.of("name", "Shared", "description", "Begun before the split"));
		await("tasks not ready", 8, () -> hub.store.taskHub().established());
		hub.store.taskHub().operator("createTask", "other", Map.of("name", "Old", "description", "Before the split"));
		var claim = hub.task("claimTask", Map.of());
		assertEquals(true, claim.get("claimed"), claim.toString());
		report(hub, claim, 1);
		joined(hub, lone, n[2]);

		separate(List.of(lone), List.of(hub, n[2]));
		lone.halt();
		lone.open();
		lone.start();
		// It starts a Hub when somebody uses it.
		lone.task("listTasks", Map.of());
		await(() -> "does not work alone: " + state(), 15, () -> lone.hub() && lone.store.taskHub().established());
		long events = lone.store.globalLastEventSeq();
		report(lone, claim, 2);
		assertEquals(events, lone.store.globalLastEventSeq(), "a report without an event");
		if (alsoElsewhere)
			lone.store.taskHub().operator("createTask", "other", Map.of("name", "New", "description", "Split"));
		hub.cluster.postMessage("other", "operator", "CHAT", null, "unrelated", List.of(), null, null);
		await("majority", 8, () -> hub.store.hasLiveVoterMajority(System.currentTimeMillis()));
		cut.clear();
		joined(hub, lone, n[2]);
		assertEquals(1, lone.copies());
		await(() -> "not told: " + state(), 10, () -> !splits(hub).isEmpty());
		assertEquals(1, splits(hub).size());
		var elsewhere = hub.store.pollEventsWithCursor("other", 0, 100, java.util.Set.of(), null).events().stream()
				.filter(e -> SavedHistories.KIND.equals(e.details().get("kind"))).toList();
		// A task from before the split does not count.
		assertEquals(alsoElsewhere ? 1 : 0, elsewhere.size());
		for (var told : java.util.stream.Stream.concat(splits(hub).stream(), elsewhere.stream()).toList()) {
			var details = told.details();
			assertEquals(1, ((Number) details.get("changes")).intValue());
			assertEquals(alsoElsewhere ? true : null, details.get("atLeast"));
			assertTrue(details.get("body").toString()
					.startsWith(alsoElsewhere ? "At least 1 change made" : "1 change made"), details.toString());
		}
		// The same claim goes on with what was reported there.
		await(() -> "tasks not carried over: " + state(), 20, () -> CarryOver.DONE
				.equals(lone.cluster.getLocalClusterStatus().historyCopies().getFirst().carryOver()));
		joined(hub, lone, n[2]);
		for (Node node : n) {
			var shared = node.store.taskHub().operator("getTask", CH,
					Map.of("taskId", ((Map<String, Object>) claim.get("task")).get("taskId")));
			assertTrue(shared.toString().contains("step 2"), shared.toString());
			assertEquals("IN_PROGRESS", ((Map<String, Object>) shared.get("task")).get("status"));
			assertEquals(alsoElsewhere,
					node.store.taskHub().operator("listTasks", "other", Map.of()).toString().contains("name=New"));
		}
		// The agent is still connected to the same machine, which now asks the Hub.
		report(lone, claim, 3);
	}

	@SuppressWarnings("unchecked")
	private static void report(Node node, Map<String, Object> claim, long number) {
		var task = (Map<String, Object>) claim.get("task");
		var held = (Map<String, Object>) task.get("claim");
		var history = node.task("listTasks", Map.of()).get("taskHistoryId");
		var answer = node.task("reportTask", Map.of("taskHistoryId", history, "taskId", task.get("taskId"), "claimId",
				held.get("claimId"), "reportNumber", number, "outcome", "IN_PROGRESS", "summary", "step " + number));
		assertEquals(true, answer.get("accepted"), answer.toString());
	}

	@Test
	void tasksOfTheWinnersOwnSpokeStillCount() throws Exception {
		var n = winnerWithSpokeAndLoneHub();
		long epoch = n[0].epoch();
		before("0>1/api/cluster/vote", () -> {
			// This Spoke belongs to the side that continues. No copy keeps its tasks.
			// Its heartbeats carry the count that it read before. Such a one must not arrive after the vote.
			cut.add("1>0/api/cluster/heartbeat");
			try (var c = n[1].store.openConnection(); var st = c.createStatement()) {
				st.executeUpdate("UPDATE cluster_meta SET task_revision=task_revision+100 WHERE id=1");
			} catch (java.sql.SQLException e) {
				throw new IllegalStateException(e);
			}
		});
		cut.clear();
		// Until this Spoke has the Hub's data, its tasks are newer.
		cut.add("1>0/api/cluster/snapshot");
		await(() -> "not joined: " + state(), 20, () -> n[0].epoch() > epoch && n[2].follows(n[0]));
		assertFalse(n[0].store.taskHub().established());
		var status = n[0].task("listTasks", Map.of());
		assertEquals(java.util.Set.of(n[1].store.storageInstanceId()), ((Map<?, ?>) status.get("conflicts")).keySet(),
				status.toString());
		// As after any other vote, the operator decides which tasks to keep.
		assertEquals(true, status.get("readOnly"));
	}

	@Test
	void failedRoundsAreRepeatedLessAndLess() throws Exception {
		var n = cluster(2);
		separate(List.of(n[0]), List.of(n[1]));
		for (Node node : n) {
			node.start();
			node.serve();
		}
		n[1].post("longer, but behind a firewall");
		var asked = new AtomicInteger();
		sending = request -> {
			if (request.equals("1>0" + ClusterMerge.PATH))
				asked.incrementAndGet();
		};
		cut.remove("1>0");
		await(() -> "no round: " + state(), 15, () -> asked.get() > 0);
		for (int i = 0; i < 30; i++) {
			// Every advert leads to another look at that Hub.
			n[1].cluster.onMdnsPeerEvent(new DiscoveredPeer(n[0].cluster.nodeId(), "HUB", n[0].epoch(), 1, "", 1,
					n[0].url, "", "", 120, false, java.time.Instant.now()));
			Thread.sleep(300);
		}
		// Two requests for each attempt, and pauses of 2, 4 and 8 seconds.
		assertTrue(asked.get() >= 4 && asked.get() <= 8, "requests: " + asked.get());
	}

	@Test
	void aStoreWithoutACompleteCopyNeverWins() throws Exception {
		var n = cluster(2);
		separate(List.of(n[0]), List.of(n[1]));
		n[0].start();
		n[0].serve();
		n[0].post("one");
		n[0].post("two");
		n[0].halt();
		n[0].open();
		n[0].start();
		n[1].start();
		n[1].serve();
		// Both have changes, and node 0 has more of them. It does not serve any more.
		n[1].post("other");
		assertFalse(n[0].hub());
		var a = n[0].cluster.historyForTest(n[1].cluster.historyForTest(null));
		var b = n[1].cluster.historyForTest(n[0].cluster.historyForTest(null));
		assertTrue(a.canLead() && ClusterMerge.continues(a, b) && !ClusterMerge.continues(b, a));
		// It had begun to follow a later Hub, but never got its data.
		try (var c = n[0].store.openConnection(); var st = c.createStatement()) {
			st.executeUpdate("UPDATE cluster_meta SET pending_sync_epoch=voted_for_epoch+local_hub_epoch+1 WHERE id=1");
		}
		a = n[0].cluster.historyForTest(n[1].cluster.historyForTest(null));
		assertFalse(a.canLead());
		assertFalse(ClusterMerge.continues(a, b));
		assertTrue(ClusterMerge.continues(b, a));
	}

	/**
	 * Only the requests of the test get through to node 1. It can check the health of the others.
	 */
	private void onlyRequestsOfTheTest(int ... others) {
		for (int other : others) {
			cut.remove("1>" + other);
			cut.remove(other + ">1");
			cut.add(other + ">1/api/cluster/health");
			cut.add("1>" + other + ClusterMerge.PATH);
		}
	}

	@Test
	void theLoserChecksARoundBeforeItAgrees() throws Exception {
		var n = cluster(3);
		separate(List.of(n[0]), List.of(n[1], n[2]));
		separate(List.of(n[1]), List.of(n[2]));
		for (Node node : n) {
			node.start();
			node.serve();
		}
		n[1].post("one");
		for (int i = 0; i < 3; i++)
			n[2].post("more " + i);
		onlyRequestsOfTheTest(0, 2);
		var mine = n[2].cluster.historyForTest(n[1].cluster.historyForTest(null));
		long seen = n[1].store.currentPersistedEpoch();
		assertEquals("LOWER_TERM",
				prepare(n[2], n[1], mine, new MergePermission("r1", mine.storageId(), seen)).reason());
		// The comparison above is out of date now.
		for (int i = 0; i < 5; i++)
			n[1].post("newer " + i);
		assertEquals("HISTORY_CHANGED",
				prepare(n[2], n[1], mine, new MergePermission("r2", mine.storageId(), 90)).reason());

		// It leads a round itself.
		var least = n[0].cluster.historyForTest(n[1].cluster.historyForTest(null));
		var led = n[0].cluster.reconcile(n[1].url,
				new ReconcileRequest(n[0].store.clusterId(), ClusterMerge.YIELD, least, null, false, null), 4000);
		assertTrue(led.ok(), led.reason());
		for (int i = 0; i < 9; i++)
			n[2].post("most " + i);
		mine = n[2].cluster.historyForTest(n[1].cluster.historyForTest(null));
		assertEquals("BUSY", prepare(n[2], n[1], mine, new MergePermission("r3", mine.storageId(), 90)).reason());

		assertNull(n[1].cluster.currentHealth().reconcile().permission());
		assertEquals(seen, n[1].store.currentPersistedEpoch());
		assertTrue(n[1].hub());
	}

	@Test
	void anEpochOfTheWinnerWithoutTheRoundProvesNothing() throws Exception {
		var n = cluster(2);
		separate(List.of(n[0]), List.of(n[1]));
		for (Node node : n) {
			node.start();
			node.serve();
		}
		n[0].post("winner");
		var mine = n[0].cluster.historyForTest(n[1].cluster.historyForTest(null));
		onlyRequestsOfTheTest(0);
		var consent = prepare(n[0], n[1], mine, new MergePermission("r1", mine.storageId(), 90));
		assertTrue(consent.ok(), consent.reason());
		// The winner starts the same epoch, but in another round.
		assertTrue(n[0].store.tryCastPersistedVote(90, n[0].cluster.nodeId(), null));
		assertNull(n[0].cluster.commitRound(90, n[0].store.voterGeneration(), soon(),
				java.util.Set.of(mine.storageId()), Map.of(), 1, () -> {
				}));
		assertEquals(90, n[0].epoch());
		await(() -> "still waiting: " + state(), 10,
				() -> n[1].cluster.mergeNotice().contains("did not start the epoch"));
		assertTrue(n[1].hub());
	}

	@Test
	void aHubThatVotedAndRestartedStillJoins() throws Exception {
		var n = cluster(2);
		separate(List.of(n[0]), List.of(n[1]));
		for (Node node : n) {
			node.start();
			node.serve();
		}
		n[0].post("winner");
		cut.remove("0>1");
		cut.remove("1>0");
		// The winner cannot finish: nobody confirms the last check of the epochs.
		cut.add("1>0/api/cluster/health");
		await("the loser refuses without proof of the address", 15,
				() -> !n[0].cluster.mergeNotice().isEmpty() || !n[1].cluster.mergeNotice().isEmpty());
		assertTrue(n[0].hub() && n[1].hub());
		assertTrue(n[1].store.tryCastPersistedVote(n[1].store.currentPersistedEpoch() + 1, "someone", null));
		n[1].halt();
		n[1].open();
		n[1].start();
		cut.clear();
		joined(n[0], n[1]);
	}

	@Test
	void oneWayLinksDecideWhoCanBeFollowed() throws Exception {
		var n = cluster(2);
		separate(List.of(n[0]), List.of(n[1]));
		for (Node node : n) {
			node.start();
			node.serve();
		}
		// Node 1 blocks requests from outside. It is behind, so it can follow node 0.
		n[0].post("longer");
		cut.remove("1>0");
		joined(n[0], n[1]);
	}

	@Test
	void aWinnerThatCannotBeReachedStaysAloneAndSaysWhy() throws Exception {
		var n = cluster(2);
		separate(List.of(n[0]), List.of(n[1]));
		for (Node node : n) {
			node.start();
			node.serve();
		}
		n[1].post("longer, but behind a firewall");
		cut.remove("1>0");
		await("reason", 15, () -> n[1].cluster.mergeNotice().contains("firewall"));
		assertTrue(n[0].hub() && n[1].hub());
		n[1].post("work continues");
		cut.clear();
		joined(n[1], n[0]);
	}

	// ── Late changes ───────────────────────────────────────────────────────

	@Test
	void aChangeDuringTheVoteWaitsAndReachesTheNewHub() throws Exception {
		var n = cluster(5);
		Node winner = n[0], loser = n[1], third = n[2];
		separate(List.of(winner), List.of(loser, third));
		winner.start();
		winner.serve();
		winner.post("winner");
		winner.post("winner again");
		loser.start();
		loser.serve();
		third.start();
		joined(loser, third);
		winner.post("winner once more");
		var asked = new CompletableFuture<Void>();
		var delayed = new AtomicInteger();
		winner.cluster.setLinkForTest(url -> {
			if (url.endsWith("/api/cluster/vote") && delayed.incrementAndGet() == 1) {
				asked.complete(null);
				try {
					Thread.sleep(1200);
				} catch (InterruptedException e) {
					Thread.currentThread().interrupt();
				}
			}
			return winner.linked(url);
		});
		cut.clear();
		asked.get(15, TimeUnit.SECONDS);
		var here = CompletableFuture.runAsync(() -> loser.write("written during the vote"));
		var there = CompletableFuture.runAsync(() -> third.write("sent through a Spoke"));
		Thread.sleep(300);
		assertFalse(here.isDone());
		assertTrue(loser.store.getChannelState(CH, "operator", 5).recentEvents().size() > 0, "reads continue");
		here.get(15, TimeUnit.SECONDS);
		there.get(15, TimeUnit.SECONDS);
		joined(winner, loser, third);
		assertTrue(winner.has("written during the vote"));
		assertTrue(winner.has("sent through a Spoke"));
		assertEquals(0, loser.copies());
	}

	@Test
	void theLoserAcceptsChangesAgainIfNothingHappens() throws Exception {
		var n = cluster(2);
		separate(List.of(n[0]), List.of(n[1]));
		for (Node node : n) {
			node.start();
			node.serve();
		}
		n[0].post("winner");
		var mine = n[0].cluster.historyForTest(n[1].cluster.historyForTest(null));
		var round = new MergePermission("r1", mine.storageId(), 90);
		cut.remove("1>0");
		cut.remove("0>1");
		cut.add("0>1/api/cluster/health");
		cut.add("1>0" + ClusterMerge.PATH);
		var reply = prepare(n[0], n[1], mine, round);
		assertTrue(reply.ok(), reply.reason());
		assertEquals(round, n[1].cluster.currentHealth().reconcile().permission());
		assertEquals(90, n[1].store.currentPersistedEpoch());
		long start = System.nanoTime();
		n[1].post("held for a moment");
		long waited = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - start);
		assertTrue(waited > 3000 && waited < 6000, "waited " + waited);
		assertNull(n[1].cluster.currentHealth().reconcile().permission());
		assertTrue(n[1].hub());
		assertTrue(n[1].has("held for a moment"));
	}

	// ── What a voter checks ────────────────────────────────────────────────

	@Test
	void aVoterChecksTheRoundAndItsStoredVotes() throws Exception {
		var n = cluster(3);
		Node winner = n[0], loser = n[1], voter = n[2];
		separate(List.of(winner), List.of(loser, voter));
		winner.start();
		winner.serve();
		winner.post("winner");
		loser.start();
		loser.serve();
		voter.start();
		joined(loser, voter);
		var mine = winner.cluster.historyForTest(loser.cluster.historyForTest(null));
		var all = n[0].store.listClusterVoters().stream().map(v -> v.storageInstanceId()).toList();
		cut.remove("0>2");
		cut.remove("2>0");
		cut.add("0>2" + ClusterMerge.PATH);
		cut.add("0>2/api/cluster/health");
		var round = new MergePermission("r1", mine.storageId(), 90);
		assertEquals("NO_PERMISSION", vote(winner, voter, round, all));

		cut.remove("0>1");
		cut.remove("1>0");
		cut.add("0>1/api/cluster/health");
		cut.add("1>0" + ClusterMerge.PATH);
		var consent = prepare(winner, loser, mine, round);
		assertTrue(consent.ok(), consent.reason());
		assertEquals("NO_PERMISSION", vote(winner, voter, new MergePermission("other", mine.storageId(), 90), all));
		assertEquals("NO_PERMISSION", vote(winner, voter, new MergePermission("r1", mine.storageId(), 91), all));
		assertEquals("NOT_A_VOTER", vote(winner, voter, round, List.of(mine.storageId())));
		assertEquals("OTHER_HUB",
				vote(winner, voter, round, List.of(mine.storageId(), voter.store.storageInstanceId())));
		long serving = voter.epoch();
		assertNull(vote(winner, voter, round, all));
		assertEquals(serving, voter.epoch());
		assertTrue(voter.follows(loser), "a vote does not change the Hub");
		assertEquals(90, voter.store.currentPersistedEpoch());
		// Later rounds must go above this vote.
		assertTrue(voter.store.tryCastPersistedVote(95, "someone", null));
		assertEquals("LOWER_TERM", vote(winner, voter, round, all));
		Thread.sleep(5200);
		assertEquals("NO_PERMISSION", vote(winner, voter, round, all));
	}

	private static ReconcileReply prepare(Node winner, Node loser, HistorySide mine, MergePermission round) {
		return prepare(winner, loser, mine, round, true);
	}

	private static ReconcileReply prepare(
		Node winner, Node loser, HistorySide mine, MergePermission round, boolean vote) {
		return winner.cluster.reconcile(loser.url,
				new ReconcileRequest(winner.store.clusterId(), ClusterMerge.PREPARE, mine, round, vote, null), 4000);
	}

	private static String vote(Node candidate, Node voter, MergePermission round, List<String> electorate) {
		var replies = candidate.cluster.votes(List.of(candidate.store.listClusterVoters().stream()
				.filter(v -> v.storageInstanceId().equals(voter.store.storageInstanceId())).findFirst().orElseThrow()),
				new VoteRequest(candidate.store.clusterId(), candidate.cluster.nodeId(),
						candidate.store.storageInstanceId(), candidate.url, round.targetEpoch(), 5, 0, false,
						ClusterMerge.SUPPORT, new MergeBallot(round, electorate)),
				3000);
		assertEquals(1, replies.size());
		return replies.getFirst().granted() ? null : replies.getFirst().denyReason();
	}

	@Test
	void aLockOnTheLosingSideIsHeldUnderTheWinner() throws Exception {
		var n = cluster(2);
		n[0].store.joinChannel(CH, "holder", "Holder", "agy", null, null, "COLLABORATOR", false, null);
		assertTrue(n[0].store.acquireLock(CH, "holder", "k", 2, "work").acquired());
		n[1].store.importClusterSnapshotWithOutcome(n[0].store.exportClusterSnapshot("earlier-0", 5));
		// The other store comes back with a change of its own and takes over from the running Hub.
		n[1].store.recordLocalHubLeadership(n[1].store.allocateNextHubEpoch(50));
		n[1].store.postMessage(CH, "operator", "CHAT", null, "newer", List.of());
		n[0].start();
		n[0].serve();
		n[1].start();
		joined(n[1], n[0]);
		assertEquals(1, n[1].store.listLocks(CH, null, null).size());
	}

	@Test
	void healthAnswersNameTheRoundOnlyInItsEpoch() throws Exception {
		var n = cluster(2);
		separate(List.of(n[0]), List.of(n[1]));
		for (Node node : n) {
			node.start();
			node.serve();
		}
		n[0].post("winner");
		HubHealth before = n[0].cluster.currentHealth();
		assertNull(before.reconcile().roundId());
		cut.clear();
		joined(n[0], n[1]);
		HubHealth after = n[0].cluster.currentHealth();
		assertNotNull(after.reconcile().roundId());
		assertNotEquals(before.reconcile().termId(), after.reconcile().termId());
		assertEquals(after.epoch(), after.reconcile().floor());
		assertNull(n[1].cluster.currentHealth().reconcile().termId());
		assertEquals(new HashSet<>(List.of(ClusterMerge.SUPPORT)),
				new HashSet<>(n[0].store.listClusterVoters().stream().map(v -> v.reconcile()).toList()));
	}
}
