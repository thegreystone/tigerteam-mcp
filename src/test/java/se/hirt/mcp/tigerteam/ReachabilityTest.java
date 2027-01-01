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

import java.util.ArrayList;
import java.util.List;
import java.util.Set;
import java.util.concurrent.CompletableFuture;

import org.junit.jupiter.api.Test;
import se.hirt.mcp.tigerteam.TigerTeamModel.HubHealth;
import se.hirt.mcp.tigerteam.TigerTeamModel.VoterInfo;

import static org.junit.jupiter.api.Assertions.*;

/**
 * Which voters a Hub can connect to, and what the status says about it. Tests 28 and 29 of TT-13.
 */
class ReachabilityTest extends ClusterTestNodes {
	private static final String HUB = "hub-00000000", ONE = "one-00000000", TWO = "two-00000000";

	private static VoterInfo voter(String node, String url, boolean online) {
		return new VoterInfo(node, node, url, online, null, null, node.equals(HUB), false);
	}

	private static HubHealth health(String storageId) {
		return new HubHealth(storageId, TigerTeamModel.ClusterMode.SPOKE, 1, 0, "", "", "", "", "", "", "c", storageId);
	}

	/** A Hub whose checks are answered by hand. */
	private static final class Fake implements Reachability.Node {
		private boolean serving = true, other = true;
		private long epoch = 1;
		private List<VoterInfo> voters = List.of(voter(HUB, "http://hub", true), voter(ONE, "http://one", true));
		private final List<String> asked = new ArrayList<>();
		private final List<CompletableFuture<HubHealth>> calls = new ArrayList<>();
		private final Reachability reachability = new Reachability(this);

		private Fake() {
			reachability.setIntervalForTest(0);
		}

		@Override
		public boolean serving() {
			return serving;
		}

		@Override
		public long epoch() {
			return epoch;
		}

		@Override
		public List<VoterInfo> voters() {
			return voters;
		}

		@Override
		public CompletableFuture<HubHealth> healthAsync(String url, long millis) {
			asked.add(url);
			calls.add(new CompletableFuture<>());
			return calls.getLast();
		}

		@Override
		public boolean otherMachine(String url) {
			return other;
		}

		@Override
		public Set<String> reverseVoters() {
			return Set.of();
		}

		private void check(HubHealth answer) {
			int before = calls.size();
			reachability.tick();
			assertEquals(before + 1, calls.size());
			calls.getLast().complete(answer);
		}

		private void heartbeat() {
			reachability.heard(ONE);
		}

		private void block() {
			check(null);
			heartbeat();
			check(null);
			assertEquals(Reachability.BLOCKED, state());
		}

		private String state() {
			return view(ONE).inboundFromHub();
		}

		private VoterInfo view(String node) {
			return reachability.view(voters).stream().filter(v -> v.nodeId().equals(node)).findFirst().orElseThrow();
		}
	}

	// ── Test 28 ────────────────────────────────────────────────────────────

	@Test
	void twoFailuresInARowBlockAndOneSuccessOpens() {
		var hub = new Fake();
		assertEquals(Reachability.UNKNOWN, hub.state());
		hub.check(health(ONE));
		assertEquals(Reachability.OPEN, hub.state());
		hub.reachability.tick();
		hub.heartbeat();
		hub.calls.getLast().complete(null);
		assertEquals(Reachability.UNKNOWN, hub.state(), "one failure says little");
		hub.heartbeat();
		hub.check(null);
		assertEquals(Reachability.BLOCKED, hub.state());
		hub.check(health(ONE));
		assertEquals(Reachability.OPEN, hub.state());
		hub.check(health("another store"));
		hub.heartbeat();
		hub.check(health("another store"));
		assertEquals(Reachability.BLOCKED, hub.state(), "another store answers at its address");
	}

	@Test
	void withoutHeartbeatsSinceTheFirstFailureNothingIsBlocked() {
		var hub = new Fake();
		hub.heartbeat();
		hub.check(null);
		hub.check(null);
		hub.check(null);
		assertEquals(Reachability.UNKNOWN, hub.state());
		hub.heartbeat();
		hub.check(null);
		assertEquals(Reachability.BLOCKED, hub.state());
	}

	@Test
	void aHeartbeatDuringTheFirstFailingCheckIsNotEnough() {
		var hub = new Fake();
		hub.reachability.tick();
		hub.heartbeat();
		hub.calls.getLast().complete(null);
		assertEquals(Reachability.UNKNOWN, hub.state());
		hub.check(null);
		assertEquals(Reachability.UNKNOWN, hub.state(), "nothing arrived after the first failure");
		hub.heartbeat();
		hub.check(null);
		assertEquals(Reachability.BLOCKED, hub.state());
	}

	@Test
	void anotherAddressEpochOrLeaseStartsAgain() {
		for (int change = 0; change < 4; change++) {
			var hub = new Fake();
			hub.block();
			var before = hub.voters;
			hub.reachability.tick();
			var late = hub.calls.getLast();
			switch (change) {
			case 0 -> hub.voters = List.of(before.getFirst(), voter(ONE, "http://new", true));
			case 1 -> hub.epoch++;
			case 2 -> hub.voters = List.of(before.getFirst(), voter(ONE, "http://one", false));
			default -> {
				hub.serving = false;
				hub.reachability.tick();
				hub.serving = true;
			}
			}
			assertEquals(Reachability.UNKNOWN, hub.state(), "change " + change);
			// It is back at once, and then the old check ends.
			if (change == 2)
				hub.voters = before;
			hub.reachability.tick();
			late.complete(health(ONE));
			assertEquals(Reachability.UNKNOWN, hub.state(), "late answer after change " + change);
			assertEquals(change == 0 ? "http://new" : "http://one", hub.asked.getLast());
			assertNotSame(late, hub.calls.getLast());
			hub.calls.getLast().complete(health(ONE));
			assertEquals(Reachability.OPEN, hub.state());
		}
	}

	@Test
	void aVoterIsCheckedOncePerIntervalAndNotTwiceAtTheSameTime() {
		var hub = new Fake();
		hub.reachability.tick();
		hub.reachability.tick();
		assertEquals(1, hub.calls.size(), "the first check still runs");
		hub.calls.getLast().complete(health(ONE));
		hub.reachability.setIntervalForTest(60000);
		hub.check(health(ONE));
		hub.reachability.tick();
		assertEquals(2, hub.calls.size());
		// A new address does not wait.
		hub.voters = List.of(hub.voters.getFirst(), voter(ONE, "http://new", true));
		hub.reachability.tick();
		assertEquals("http://new", hub.asked.getLast());
	}

	@Test
	void theHubIsOpenWhileAnotherMachineFollowsIt() {
		var hub = new Fake();
		assertEquals(Reachability.OPEN, hub.view(HUB).inboundFromHub());
		assertNull(hub.view(HUB).reverseVote());
		hub.other = false;
		assertEquals(Reachability.UNKNOWN, hub.view(HUB).inboundFromHub());
		hub.other = true;
		hub.voters = List.of(hub.voters.getFirst(), voter(ONE, "http://one", false));
		assertEquals(Reachability.UNKNOWN, hub.view(HUB).inboundFromHub());
	}

	// ── Test 29 ────────────────────────────────────────────────────────────

	private static VoterInfo state(String node, String inbound, Boolean reverse) {
		return voter(node, "https://192.168.1.1:18089", true).reachable(inbound, reverse);
	}

	@Test
	void theNoticesNameBothMachines() {
		var hub = state(HUB, Reachability.OPEN, null);
		String start = "Hub hub cannot connect to one at https://192.168.1.1:18089, although one sends heartbeats."
				+ " Check the firewall and the address of one. ";
		assertEquals(List.of(start + "It can still vote when two Hubs join, but it may not be able to become Hub."),
				Reachability.notices(List.of(hub, state(ONE, Reachability.BLOCKED, true))));
		assertEquals(List.of(start + "At the moment it cannot vote when two Hubs join."),
				Reachability.notices(List.of(hub, state(ONE, Reachability.BLOCKED, false))));
		assertEquals(List.of(), Reachability.notices(List.of(hub, state(ONE, Reachability.OPEN, false))));
		assertEquals(List.of(), Reachability.notices(null));
		// From an older Hub, without the new fields.
		assertEquals(List.of(),
				Reachability.notices(List.of(voter(HUB, "u", true), voter(ONE, "u", true), voter(TWO, "u", true))));
	}

	@Test
	void theWarningNeedsThreeVotersAndNoUnknownOne() {
		var hub = state(HUB, Reachability.OPEN, null);
		var blocked = state(ONE, Reachability.BLOCKED, true);
		String warning = "Hub hub cannot connect to any other voter. If it stops, the others may not be able to elect a"
				+ " new Hub.";
		assertTrue(
				Reachability.notices(List.of(hub, blocked, state(TWO, Reachability.BLOCKED, false))).contains(warning));
		for (String other : List.of(Reachability.OPEN, Reachability.UNKNOWN))
			assertEquals(1, Reachability.notices(List.of(hub, blocked, state(TWO, other, false))).size(), other);
		assertFalse(Reachability.notices(List.of(hub, blocked)).contains(warning));
		assertFalse(Reachability.notices(
				List.of(state(HUB, Reachability.UNKNOWN, null), blocked, state(TWO, Reachability.BLOCKED, true)))
				.contains(warning));
	}

	private static String notice(Node node) {
		String notice = node.cluster.getClusterStatus().notice();
		return notice == null ? "" : notice;
	}

	/** Real nodes. The Hub and a Spoke say the same. */
	@Test
	void theStatusFollowsTheConnectionsAndTheStream() throws Exception {
		var n = cluster(3);
		cut.add("0>1");
		cut.add("0>2");
		n[0].start();
		n[0].serve();
		n[1].start();
		n[2].start();
		n[0].cluster.setOtherMachineForTest(url -> true);
		n[0].cluster.reachability().setIntervalForTest(200);
		n[0].post("one");
		joined(n[0], n[1], n[2]);
		String votes = "It can still vote when two Hubs join", silent = "At the moment it cannot vote",
				warning = "cannot connect to any other voter";
		for (Node node : List.of(n[0], n[1]))
			await(() -> node.id + " has no warning: " + notice(node), 20, () -> notice(node).contains(warning)
					&& notice(node).contains(votes) && !notice(node).contains(silent));

		// The streams close, and that of node 1 comes back without the capability.
		n[1].cluster.setReverseVotesForTest(false);
		n[0].closeStreams();
		await(() -> "node 1 still votes: " + notice(n[0]), 15,
				() -> notice(n[0]).contains(silent) && notice(n[0]).contains(votes));
		n[1].cluster.setReverseVotesForTest(true);
		n[0].closeStreams();
		await(() -> "node 1 does not vote: " + notice(n[0]), 15,
				() -> !notice(n[0]).contains(silent) && notice(n[0]).contains(votes));

		cut.clear();
		for (Node node : List.of(n[0], n[1]))
			await(() -> node.id + " still warns: " + notice(node), 20,
					() -> !notice(node).contains("cannot connect to"));
		await(() -> "not open: " + n[2].cluster.getClusterStatus().voters(), 10, () -> n[2].cluster.getClusterStatus()
				.voters().stream().allMatch(v -> Reachability.OPEN.equals(v.inboundFromHub())));
	}
}
