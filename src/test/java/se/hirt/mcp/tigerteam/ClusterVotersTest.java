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

import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.stream.Collectors;

import org.junit.jupiter.api.Test;

import se.hirt.mcp.tigerteam.TigerTeamModel.ClusterDelta;
import se.hirt.mcp.tigerteam.TigerTeamModel.ClusterMode;
import se.hirt.mcp.tigerteam.TigerTeamModel.ClusterVoter;
import se.hirt.mcp.tigerteam.TigerTeamModel.NodeHeartbeatRequest;

import static org.junit.jupiter.api.Assertions.*;

class ClusterVotersTest extends ClusterTestNodes {
	private static final long MINUTE = 60_000, DAY = ClusterVoters.DAY_MS;
	private static final String NEW = "new-store";

	/** The two clocks of a Hub. They differ after sleep and when somebody sets the time. */
	private static final class Clock {
		long ms = System.currentTimeMillis(), nanos = System.nanoTime();

		void pass(long millis) {
			ms += millis;
			nanos += Duration.ofMillis(millis).toNanos();
		}
	}

	private final Clock clock = new Clock();

	private static ClusterVoter voter(String id, String change) {
		return new ClusterVoter(id, id, "http://" + id, null, ClusterVoters.CONFIRMS, change, null);
	}

	private static void sql(Node node, String statement) {
		try (var c = node.store.openConnection(); var st = c.createStatement()) {
			st.executeUpdate(statement);
		} catch (java.sql.SQLException e) {
			throw new AssertionError(e);
		}
	}

	private static String id(Node node) {
		return node.store.storageInstanceId();
	}

	/** The change of a voter, "" for a complete one, or null if it is none. */
	private static String change(Node hub, String storage) {
		return hub.store.listClusterVoters().stream().filter(v -> v.storageInstanceId().equals(storage))
				.map(v -> Objects.toString(v.change(), "")).findFirst().orElse(null);
	}

	private static Set<String> voters(Node node) {
		return node.store.listClusterVoters().stream().map(ClusterVoter::storageInstanceId).collect(Collectors.toSet());
	}

	private static NodeHeartbeatRequest beat(Node hub, String storage, Long version, Integer support) {
		var head = hub.store.replicaHead();
		return beat(storage, head.localHub(), 2, head.clusterId(), support, version);
	}

	private static NodeHeartbeatRequest beat(
		String storage, long epoch, int protocol, String cluster, Integer support, Long version) {
		return new NodeHeartbeatRequest("node-" + storage, ClusterMode.SPOKE, epoch, "http://10.0.0.9:1", "", "",
				List.of(), List.of(), storage, "http://10.0.0.9:1", "", protocol, cluster, null, support, version);
	}

	private void hears(Node hub, NodeHeartbeatRequest beat) {
		hub.store.recordNodeHeartbeat(beat, clock.ms, 4000);
	}

	/** A heartbeat of a store that has everything. */
	private void hears(Node hub, String storage) {
		hears(hub, beat(hub, storage, hub.store.stateVersion(), ClusterVoters.CONFIRMS));
	}

	private void sweep(Node hub) {
		hub.store.expireStaleLeases(clock.ms, clock.nanos, "hub");
	}

	private void lead(Node hub) {
		hub.store.startHubGracePeriod(clock.ms);
	}

	/** The Hub runs this long. The given stores stay in contact and have everything. */
	private void run(Node hub, long minutes, String ... present) {
		for (long i = 0; i < minutes; i++) {
			clock.pass(MINUTE - 10_000);
			for (String storage : present)
				hears(hub, storage);
			sweep(hub);
			clock.pass(10_000);
		}
	}

	private void lastHeard(Node hub, Node of, long ms) {
		sql(hub, "UPDATE cluster_voters SET last_contact_ms=" + ms + " WHERE storage_instance_id='" + id(of) + "'");
	}

	private static void setTtl(Node node, int days) {
		var original = node.config;
		node.store.config = (TigerTeamConfig) java.lang.reflect.Proxy.newProxyInstance(
				TigerTeamConfig.class.getClassLoader(), new Class<?>[] {TigerTeamConfig.class},
				(p, m, args) -> m.getName().equals("voterTtlDays") ? days : m.invoke(original, args));
	}

	// ── The rules ──────────────────────────────────────────────────────────

	@Test
	void aPendingChangeNeedsBothMajorities() {
		var adding = ClusterVoters.Sets
				.of(List.of(voter("a", null), voter("b", null), voter("c", null), voter("d", ClusterVoters.ADD)));
		assertEquals(Set.of("a", "b", "c"), adding.before());
		assertEquals(Set.of("a", "b", "c", "d"), adding.after());
		assertFalse(adding.majority(Set.of("a", "b")), "two of four afterwards");
		assertFalse(adding.majority(Set.of("a", "d", "x")), "one of three before");
		assertTrue(adding.majority(Set.of("a", "b", "d")));

		var removing = ClusterVoters.Sets
				.of(List.of(voter("a", null), voter("b", null), voter("c", null), voter("d", ClusterVoters.REMOVE)));
		assertFalse(removing.majority(Set.of("a", "b")), "two of four before");
		assertFalse(removing.majority(Set.of("a", "d")));
		assertTrue(removing.majority(Set.of("a", "b", "c")));
		assertEquals(3, removing.quorum());

		var settled = ClusterVoters.Sets.of(List.of(voter("a", null), voter("b", null)));
		assertFalse(settled.majority(Set.of("a")));
		assertTrue(settled.majority(Set.of("a", "b")));
		assertTrue(ClusterVoters.Sets.of(List.of()).majority(Set.of()));
	}

	@Test
	void sleepAndClockChangesStartTheUptimeAgain() {
		var uptime = new ClusterVoters.Uptime(60_000);
		long n = 5, w = 1_000_000;
		long second = 1_000_000_000L;
		assertEquals(0, uptime.millis(n, w), "not a Hub");
		uptime.start(n, w);
		assertEquals(50_000, uptime.millis(n += 50 * second, w += 50_000));
		assertEquals(100_000, uptime.millis(n += 50 * second, w += 50_000));
		assertEquals(0, uptime.millis(n += 70 * second, w += 70_000), "both clocks run on during sleep");
		assertEquals(50_000, uptime.millis(n += 50 * second, w += 50_000));
		assertEquals(0, uptime.millis(n += second, w += 35 * DAY), "only the wall clock runs on");
		assertEquals(50_000, uptime.millis(n += 50 * second, w += 50_000));
		assertEquals(0, uptime.millis(n += second, w -= 3_600_000), "somebody sets the time back");
		assertEquals(3_000, uptime.millis(n += 3 * second, w += 3_000));
		uptime.stop();
		assertEquals(0, uptime.millis(n + second, w + 1000));
	}

	// ── New machines ───────────────────────────────────────────────────────

	@Test
	void aStoreVotesOnlyAfterItsImport() throws Exception {
		var hub = cluster(1)[0];
		lead(hub);
		var head = hub.store.replicaHead();
		for (int i = 0; i < 3; i++)
			hears(hub, beat(hub, NEW, null, ClusterVoters.CONFIRMS));
		assertNull(change(hub, NEW), "no complete import");
		assertTrue(hub.store.listNodes(clock.ms).stream().anyMatch(n -> n.nodeId().equals("node-" + NEW) && n.online()),
				"it is a Spoke from the start");
		hears(hub, beat(NEW, head.localHub(), 2, "", ClusterVoters.CONFIRMS, head.version()));
		assertNull(change(hub, NEW), "no cluster ID");
		hears(hub, beat(NEW, head.localHub() - 1, 2, head.clusterId(), ClusterVoters.CONFIRMS, head.version()));
		assertNull(change(hub, NEW), "the rows of an earlier Hub");

		long before = hub.store.stateVersion();
		hears(hub, NEW);
		assertEquals(ClusterVoters.ADD, change(hub, NEW));
		assertTrue(hub.store.stateVersion() > before, "the others have to load it");
		hears(hub, beat(hub, NEW, before, ClusterVoters.CONFIRMS));
		assertEquals(ClusterVoters.ADD, change(hub, NEW), "it does not have the change yet");
		hears(hub, beat(NEW, head.localHub() - 1, 2, head.clusterId(), ClusterVoters.CONFIRMS, Long.MAX_VALUE));
		assertEquals(ClusterVoters.ADD, change(hub, NEW), "another Hub counts its own versions");
		hears(hub, NEW);
		assertEquals("", change(hub, NEW));
	}

	@Test
	void olderVersionsJoinAsTheyAlwaysDid() throws Exception {
		var hub = cluster(1)[0];
		lead(hub);
		var head = hub.store.replicaHead();
		hears(hub, beat("rounds", head.localHub(), 2, "", 1, null));
		assertNull(change(hub, "rounds"), "it names the cluster only after its import");
		hears(hub, beat("rounds", head.localHub(), 2, head.clusterId(), 1, null));
		assertEquals("", change(hub, "rounds"));
		hears(hub, beat("first", head.localHub(), 1, "", null, null));
		assertEquals("", change(hub, "first"));
		// They confirm nothing, so a new store cannot wait for them either.
		hears(hub, NEW);
		assertEquals("", change(hub, NEW));
	}

	@Test
	void onlyOneMachineJoinsAtATime() throws Exception {
		var n = cluster(3);
		lead(n[0]);
		hears(n[0], beat(n[0], id(n[1]), null, ClusterVoters.CONFIRMS));
		hears(n[0], NEW);
		hears(n[0], "second");
		assertEquals(ClusterVoters.ADD, change(n[0], NEW));
		assertNull(change(n[0], "second"));
		hears(n[0], NEW);
		assertEquals(ClusterVoters.ADD, change(n[0], NEW), "two of four are no majority");
		hears(n[0], id(n[1]));
		assertEquals("", change(n[0], NEW));
		hears(n[0], "second");
		assertEquals(ClusterVoters.ADD, change(n[0], "second"));
	}

	@Test
	void aNewMachineThatLeavesAgainBlocksNobody() throws Exception {
		var hub = cluster(1)[0];
		lead(hub);
		hears(hub, NEW);
		clock.pass(5_000);
		sweep(hub);
		assertEquals(ClusterVoters.ADD, change(hub, NEW));
		clock.pass(4_000);
		sweep(hub);
		assertNull(change(hub, NEW));
		assertTrue(hub.store.hasLiveVoterMajority(clock.ms));
	}

	@Test
	void aPendingMachineCountsInBothMajorities() throws Exception {
		var n = cluster(2);
		lead(n[0]);
		hears(n[0], id(n[1]));
		hears(n[0], NEW);
		assertTrue(n[0].store.hasLiveVoterMajority(clock.ms));
		clock.pass(3_000);
		hears(n[0], beat(n[0], NEW, null, ClusterVoters.CONFIRMS));
		clock.pass(2_000);
		assertEquals(ClusterVoters.ADD, change(n[0], NEW));
		assertFalse(n[0].store.hasLiveVoterMajority(clock.ms), "two of three, but only one of the two before");
	}

	// ── Machines that are gone ─────────────────────────────────────────────

	@Test
	void aMachineLosesItsVoteAfterThirtyDays() throws Exception {
		var n = cluster(3);
		lead(n[0]);
		String gone = id(n[2]);
		// This Hub did not hear it itself. So it may have made contact until one hour after the stored time.
		lastHeard(n[0], n[2], clock.ms - 30 * DAY + 30 * MINUTE);
		run(n[0], 89, id(n[1]));
		assertEquals("", change(n[0], gone), "the last minute is missing");
		clock.pass(50_000);
		sweep(n[0]);
		assertEquals("", change(n[0], gone), "ten seconds are missing");
		clock.pass(20_000);
		// Node 1 is live, but its last complete copy is older than the change.
		hears(n[0], beat(n[0], id(n[1]), null, ClusterVoters.CONFIRMS));
		sweep(n[0]);
		assertEquals(ClusterVoters.REMOVE, change(n[0], gone), "node 1 does not have it yet");
		assertEquals(Set.of(id(n[0]), id(n[1]), gone), voters(n[0]));
		hears(n[0], id(n[1]));
		assertEquals(Set.of(id(n[0]), id(n[1])), voters(n[0]));
	}

	/** Two heartbeats of a store. The database keeps the time of the first one only. */
	private long heardTwiceInOneHour(Node hub, String gone) throws Exception {
		hears(hub, gone);
		long stored = clock.ms;
		clock.pass(59 * MINUTE);
		hears(hub, gone);
		assertEquals(stored, hub.store.listClusterVoters().stream().filter(v -> v.storageInstanceId().equals(gone))
				.findFirst().orElseThrow().lastContactMs(), "one write in an hour");
		return clock.ms;
	}

	@Test
	void theThirtyDaysBeginWithTheLastHeartbeatAndNotWithTheStoredTime() throws Exception {
		var n = cluster(3);
		lead(n[0]);
		String gone = id(n[2]);
		long last = heardTwiceInOneHour(n[0], gone);
		// The machine of the Hub sleeps too. That starts its hour again.
		clock.pass(30 * DAY - 90 * MINUTE);
		sweep(n[0]);
		run(n[0], 89, id(n[1]));
		clock.pass(50_000);
		hears(n[0], id(n[1]));
		sweep(n[0]);
		assertEquals(last + 30 * DAY - 10_000, clock.ms);
		assertEquals("", change(n[0], gone), "ten seconds are missing");
		clock.pass(10_000);
		// It is live, but confirms nothing.
		hears(n[0], beat(n[0], id(n[1]), null, ClusterVoters.CONFIRMS));
		sweep(n[0]);
		assertEquals(ClusterVoters.REMOVE, change(n[0], gone));
	}

	@Test
	void theNextHubKnowsTheLastHeartbeatOnlyToTheHour() throws Exception {
		var n = cluster(3);
		lead(n[0]);
		String gone = id(n[2]);
		long last = heardTwiceInOneHour(n[0], gone);
		n[1].store.importClusterSnapshotWithOutcome(
				n[0].store.exportClusterSnapshot("hub", n[0].store.replicaHead().localHub()));
		n[1].store.recordLocalHubLeadership(n[1].store.allocateNextHubEpoch(50));
		lead(n[1]);
		clock.pass(30 * DAY - 90 * MINUTE);
		sweep(n[1]);
		run(n[1], 90, id(n[0]));
		assertEquals(last + 30 * DAY, clock.ms);
		assertEquals("", change(n[1], gone), "it may have made contact one minute later");
		clock.pass(50_000);
		hears(n[1], id(n[0]));
		sweep(n[1]);
		assertEquals("", change(n[1], gone), "ten seconds are missing");
		clock.pass(10_000);
		hears(n[1], beat(n[1], id(n[0]), null, ClusterVoters.CONFIRMS));
		sweep(n[1]);
		assertEquals(ClusterVoters.REMOVE, change(n[1], gone));
	}

	@Test
	void aHubThatServesAgainDoesNotUseItsEarlierTimes() throws Exception {
		var n = cluster(3);
		lead(n[0]);
		hears(n[0], id(n[2]));
		clock.pass(120 * MINUTE);
		// Another Hub heard the store in the meantime.
		lastHeard(n[0], n[2], clock.ms);
		lead(n[0]);
		clock.pass(30 * DAY - 90 * MINUTE);
		sweep(n[0]);
		run(n[0], 100, id(n[1]));
		assertEquals("", change(n[0], id(n[2])), "the other Hub may have heard it again within the hour");
	}

	@Test
	void theHubMustHaveRunForOneHour() throws Exception {
		var n = cluster(3);
		lead(n[0]);
		lastHeard(n[0], n[2], clock.ms - 40 * DAY);
		run(n[0], 60, id(n[1]));
		assertEquals("", change(n[0], id(n[2])));
		// Another network. The machine may be back in a moment.
		n[0].store.networkChanged();
		clock.nanos = Math.max(clock.nanos, System.nanoTime());
		run(n[0], 3, id(n[1]));
		assertEquals("", change(n[0], id(n[2])));
	}

	@Test
	void aLaptopThatSleptForWeeksForgetsNobodyWhenItWakesUp() throws Exception {
		var n = cluster(3);
		lead(n[0]);
		run(n[0], 70, id(n[1]), id(n[2]));
		clock.ms += 35 * DAY;
		clock.nanos += 1_000_000;
		sweep(n[0]);
		assertEquals(3, voters(n[0]).size());
		run(n[0], 58);
		assertEquals(3, voters(n[0]).size());
		// One of them answers within the hour.
		hears(n[0], id(n[1]));
		run(n[0], 10);
		assertEquals(Set.of(id(n[0]), id(n[1])), voters(n[0]));
	}

	@Test
	void aWrongClockRetiresNobody() throws Exception {
		var n = cluster(3);
		lead(n[0]);
		run(n[0], 70, id(n[1]));
		lastHeard(n[0], n[2], clock.ms + 400 * DAY);
		run(n[0], 1, id(n[1]));
		var contact = n[0].store.listClusterVoters().stream().filter(v -> v.storageInstanceId().equals(id(n[2])))
				.findFirst().orElseThrow().lastContactMs();
		assertTrue(contact <= clock.ms, "a time in the future would keep it for ever");
		// The time moves on by 31 days, and nobody slept.
		clock.ms += 31 * DAY;
		run(n[0], 59, id(n[1]));
		assertEquals(3, voters(n[0]).size());
		clock.ms -= 31 * DAY;
		run(n[0], 70, id(n[1]));
		assertEquals(3, voters(n[0]).size());
	}

	@Test
	void theThirtyDaysBeginWithTheUpdate() throws Exception {
		var n = cluster(2);
		lead(n[0]);
		assertNull(n[0].store.listClusterVoters().getFirst().lastContactMs());
		run(n[0], 70);
		assertEquals(2, voters(n[0]).size());
		assertTrue(n[0].store.listClusterVoters().stream().allMatch(v -> v.lastContactMs() != null));
	}

	@Test
	void zeroDaysKeepEveryMachine() throws Exception {
		var n = cluster(2);
		setTtl(n[0], 0);
		lead(n[0]);
		lastHeard(n[0], n[1], clock.ms - 4000 * DAY);
		run(n[0], 70);
		assertEquals(2, voters(n[0]).size());
		setTtl(n[0], 4000);
		run(n[0], 1);
		assertEquals(1, voters(n[0]).size());
	}

	@Test
	void nobodyIsRetiredWhileAnOlderVersionTakesPart() throws Exception {
		var n = cluster(4);
		lead(n[0]);
		sql(n[0], "UPDATE cluster_voters SET reconcile=1 WHERE node_id='earlier-2'");
		lastHeard(n[0], n[3], clock.ms - 40 * DAY);
		run(n[0], 70, id(n[1]));
		assertEquals(4, voters(n[0]).size());
		sql(n[0], "UPDATE cluster_voters SET reconcile=2 WHERE node_id='earlier-2'");
		run(n[0], 2, id(n[1]), id(n[2]));
		assertEquals(Set.of(id(n[0]), id(n[1]), id(n[2])), voters(n[0]));
	}

	@Test
	void aMachineThatComesBackKeepsItsVote() throws Exception {
		var n = cluster(3);
		lead(n[0]);
		hears(n[0], beat(n[0], id(n[1]), null, ClusterVoters.CONFIRMS));
		assertTrue(n[0].store.forgetVoter(id(n[2]), clock.ms));
		assertEquals(ClusterVoters.REMOVE, change(n[0], id(n[2])));
		hears(n[0], beat(n[0], id(n[2]), null, ClusterVoters.CONFIRMS));
		assertEquals("", change(n[0], id(n[2])));
		hears(n[0], id(n[1]));
		assertEquals(3, voters(n[0]).size());
	}

	@Test
	void contactIsStoredOncePerHour() throws Exception {
		var n = cluster(2);
		lead(n[0]);
		run(n[0], 1, id(n[1]));
		long version = n[0].store.stateVersion();
		run(n[0], 50, id(n[1]));
		assertEquals(version, n[0].store.stateVersion(), "every new version makes the others load rows");
		run(n[0], 20, id(n[1]));
		assertTrue(n[0].store.stateVersion() > version);
	}

	// ── Forget this machine ────────────────────────────────────────────────

	@Test
	void theLastOfTwoForgetsTheOther() throws Exception {
		var n = cluster(2);
		lead(n[0]);
		assertFalse(n[0].store.hasLiveVoterMajority(clock.ms));
		assertFalse(n[0].store.forgetVoter(id(n[1]), clock.ms), "there is nobody to ask");
		assertEquals(Set.of(id(n[0])), voters(n[0]));
		assertTrue(n[0].store.hasLiveVoterMajority(clock.ms));
	}

	@Test
	void onlyAnOfflineMachineCanBeForgotten() throws Exception {
		var n = cluster(3);
		lead(n[0]);
		hears(n[0], beat(n[0], id(n[1]), null, ClusterVoters.CONFIRMS));
		assertThrows(IllegalArgumentException.class, () -> n[0].store.forgetVoter("nobody", clock.ms));
		var own = assertThrows(IllegalStateException.class, () -> n[0].store.forgetVoter(id(n[0]), clock.ms));
		assertTrue(own.getMessage().contains("online"), own.getMessage());
		assertThrows(IllegalStateException.class, () -> n[0].store.forgetVoter(id(n[1]), clock.ms));
		assertTrue(n[0].store.forgetVoter(id(n[2]), clock.ms));
		assertTrue(n[0].store.forgetVoter(id(n[2]), clock.ms), "twice is no error");
		clock.pass(5_000);
		var busy = assertThrows(IllegalStateException.class, () -> {
			hears(n[0], beat(n[0], id(n[1]), null, ClusterVoters.CONFIRMS));
			sql(n[0], "INSERT INTO cluster_voters(storage_instance_id,node_id,cluster_url,updated_at,reconcile)"
					+ " VALUES('x','x','http://x','',2)");
			n[0].store.forgetVoter("x", clock.ms);
		});
		assertTrue(busy.getMessage().contains("earlier-2"), busy.getMessage());
	}

	@Test
	void anOlderVersionMattersOnlyIfItIsLive() throws Exception {
		var n = cluster(3);
		lead(n[0]);
		sql(n[0], "UPDATE cluster_voters SET reconcile=1 WHERE node_id<>'earlier-0'");
		hears(n[0], beat(n[0], id(n[1]), null, 1));
		var older = assertThrows(IllegalStateException.class, () -> n[0].store.forgetVoter(id(n[2]), clock.ms));
		assertTrue(older.getMessage().contains("Update node-" + id(n[1])), older.getMessage());
		assertEquals(3, voters(n[0]).size());
		clock.pass(5_000);
		assertFalse(n[0].store.forgetVoter(id(n[2]), clock.ms));
		assertEquals(Set.of(id(n[0]), id(n[1])), voters(n[0]));
	}

	/** It would bring the machine back as soon as it is Hub. */
	@Test
	void anOlderVersionThatComesBackStopsAPendingRemoval() throws Exception {
		var n = cluster(4);
		lead(n[0]);
		hears(n[0], beat(n[0], id(n[1]), null, ClusterVoters.CONFIRMS));
		assertTrue(n[0].store.forgetVoter(id(n[2]), clock.ms));
		assertEquals(ClusterVoters.REMOVE, change(n[0], id(n[2])));
		hears(n[0], beat(n[0], id(n[3]), null, 1));
		assertEquals("", change(n[0], id(n[2])));
		hears(n[0], id(n[1]));
		assertEquals(4, voters(n[0]).size());
	}

	// ── Copies ─────────────────────────────────────────────────────────────

	@Test
	void copiesHaveThePendingChangeAndTheLastContact() throws Exception {
		var n = cluster(3);
		lead(n[0]);
		hears(n[0], beat(n[0], id(n[1]), null, ClusterVoters.CONFIRMS));
		long epoch = n[0].store.replicaHead().localHub();
		n[1].store.importClusterSnapshotWithOutcome(n[0].store.exportClusterSnapshot("hub", epoch));
		long generation = n[1].store.voterGeneration();
		n[0].store.forgetVoter(id(n[2]), clock.ms);
		var request = ReplicaDelta.Request.from(n[1].store.replicaHead(), true);
		n[1].store.importDelta((ClusterDelta) n[0].store.exportDelta("hub", epoch, request), request);
		assertEquals(n[0].store.listClusterVoters(), n[1].store.listClusterVoters());
		assertEquals(ClusterVoters.REMOVE, change(n[1], id(n[2])));
		assertTrue(n[1].store.voterGeneration() > generation, "a running vote ends");
		n[2].store.importClusterSnapshotWithOutcome(n[0].store.exportClusterSnapshot("hub", epoch));
		assertEquals(n[0].store.listClusterVoters(), n[2].store.listClusterVoters());
		assertTrue(n[2].store.listClusterVoters().stream().anyMatch(v -> v.lastContactMs() != null));
	}

	@Test
	void aHubThatSteppedDownChangesNoVoters() throws Exception {
		var n = cluster(2);
		lead(n[1]);
		var before = n[1].store.listClusterVoters();
		var head = n[0].store.replicaHead();
		hears(n[1], beat(NEW, 0, 2, head.clusterId(), 1, null));
		hears(n[1], beat(id(n[0]), 0, 2, head.clusterId(), ClusterVoters.CONFIRMS, 1L));
		sweep(n[1]);
		assertEquals(before.stream().map(ClusterVoter::storageInstanceId).toList(),
				n[1].store.listClusterVoters().stream().map(ClusterVoter::storageInstanceId).toList());
		assertTrue(n[1].store.listClusterVoters().stream().allMatch(v -> v.lastContactMs() == null));
		assertThrows(IllegalStateException.class, () -> n[1].store.forgetVoter(id(n[0]), clock.ms + 60_000));
		assertEquals(2, voters(n[1]).size());
	}

	@Test
	void anExistingDatabaseGetsTheNewColumns() throws Exception {
		var n = cluster(2);
		for (String trigger : List.of("voter_generation_CHANGE", "stale_cluster_voters_UPDATE_OF_pending_change",
				"stale_cluster_voters_UPDATE_OF_last_contact_ms"))
			sql(n[0], "DROP TRIGGER " + trigger);
		for (String column : List.of("pending_change", "last_contact_ms"))
			sql(n[0], "ALTER TABLE cluster_voters DROP COLUMN " + column);
		n[0].store.close();
		n[0].open();
		assertEquals(2, voters(n[0]).size());
		lead(n[0]);
		n[0].store.forgetVoter(id(n[1]), clock.ms);
		assertEquals(1, voters(n[0]).size());
		// Each of them is found missing, also alone.
		sql(n[0], "DROP TRIGGER voter_generation_CHANGE");
		n[0].store.close();
		n[0].open();
		long generation = n[0].store.voterGeneration();
		sql(n[0], "UPDATE cluster_voters SET pending_change='ADD'");
		assertEquals(generation + 1, n[0].store.voterGeneration());
	}

	// ── Real nodes ─────────────────────────────────────────────────────────

	private Node newNode(int number) throws Exception {
		var node = new Node(number);
		nodes.add(node);
		return node;
	}

	private void attach(Node node, Node hub) {
		node.cluster.becomeSpoke(hub.cluster.nodeId(), hub.url, hub.epoch(), id(hub));
	}

	@Test
	void aNewMachineWorksAtOnceAndGetsItsVote() throws Exception {
		var n = cluster(2);
		n[0].start();
		n[0].serve();
		n[1].start();
		joined(n[0], n[1]);
		var added = newNode(2);
		// It hears of the change only if it can report that it has it.
		cut.add("2>0/api/cluster/heartbeat");
		added.start();
		attach(added, n[0]);
		joined(n[0], added);
		assertNull(change(n[0], id(added)));
		cut.clear();
		await("vote", 15, () -> "".equals(change(n[0], id(added))));
		joined(n[0], n[1], added);
		await("copies", 10, () -> "".equals(change(n[1], id(added))) && "".equals(change(added, id(added))));
		var list = n[1].cluster.getClusterStatus().voters();
		assertEquals(3, list.size());
		assertTrue(list.stream().allMatch(v -> v.online() && v.change() == null && !v.older()), list.toString());
		assertEquals(List.of(id(n[0])),
				list.stream().filter(TigerTeamModel.VoterInfo::hub).map(v -> v.storageInstanceId()).toList());
	}

	private static TigerTeamModel.JoinResult join(Node node, String agent, String token) {
		node.cluster.watchProgram = List.of("/opt/tt");
		return node.cluster.joinChannel(CH, agent, "", "codex", "", "", "", "", "/work", "", "COLLABORATOR", false,
				null, node.cluster.nodeId(), true, token, "", "");
	}

	/** Its first ID is temporary. A listener that pins it would stop when the snapshot arrives. */
	@Test
	void aNewSpokeOffersNoWatcherBeforeItHasTheClusterId() throws Exception {
		var hub = cluster(1)[0];
		hub.start();
		hub.serve();
		var added = newNode(1);
		String temporary = added.store.clusterId();
		assertNotEquals(hub.store.clusterId(), temporary);
		cut.add("1>0/api/cluster/snapshot");
		added.start();
		attach(added, hub);
		var early = join(added, "early", null);
		assertNull(added.cluster.adoptedClusterId());
		assertFalse(early.reconnectToken().isEmpty());
		assertEquals("", early.watchCommand());
		assertEquals("", early.codexWatchCommand());
		cut.clear();
		joined(hub, added);
		var late = join(added, "late", null);
		assertEquals(hub.store.clusterId(), added.cluster.adoptedClusterId());
		for (String command : List.of(late.watchCommand(), late.codexWatchCommand(), late.codexQueueWatchCommand())) {
			assertTrue(command.contains(" --cluster-id " + hub.store.clusterId() + " "), command);
			assertTrue(command.contains(" --endpoint " + added.url + "/mcp "), command);
			assertTrue(command.contains(" --storage-id " + id(added) + " "), command);
		}
	}

	/** The join is already saved then, and only its answer has the token. */
	@Test
	void aJoinSucceedsWithoutTheDataForAWatcher() throws Exception {
		var hub = cluster(1)[0];
		hub.start();
		hub.serve();
		sql(hub, "ALTER TABLE history_resets RENAME TO away");
		var first = join(hub, "reader", null);
		assertFalse(first.reconnectToken().isEmpty());
		assertEquals("", first.watchCommand());
		assertEquals("", first.codexWatchCommand());
		sql(hub, "ALTER TABLE away RENAME TO history_resets");
		var again = join(hub, "reader", first.reconnectToken());
		assertEquals(first.reconnectToken(), again.reconnectToken());
		assertEquals(first.member().agentGuid(), again.member().agentGuid());
		assertFalse(again.watchCommand().isEmpty());
	}

	@Test
	void aStoreThatNeverFinishesItsImportNeverCounts() throws Exception {
		var hub = cluster(1)[0];
		hub.start();
		hub.serve();
		var added = newNode(1);
		cut.add("1>0/api/cluster/snapshot");
		added.start();
		attach(added, hub);
		await("Spoke", 10, () -> hub.store.listNodes(System.currentTimeMillis()).stream()
				.anyMatch(x -> x.nodeId().equals(added.cluster.nodeId()) && x.online()));
		Thread.sleep(3000);
		assertNull(change(hub, id(added)));
		assertTrue(hub.store.hasLiveVoterMajority(System.currentTimeMillis()));
	}

	/** Two of the voters under one Hub, and one with a Hub of its own. */
	private Node[] majorityAndLoneHub(int voters) throws Exception {
		var n = cluster(voters);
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

	private static List<String> terms(Node node) throws Exception {
		try (var c = node.store.openConnection();
				var st = c.createStatement();
				var rs = st.executeQuery("SELECT term_id FROM cluster_terms ORDER BY 1")) {
			var out = new java.util.ArrayList<String>();
			while (rs.next())
				out.add(rs.getString(1));
			return out;
		}
	}

	/**
	 * The votes were counted for voters that are not the present ones. So the round must not end
	 * with an epoch.
	 */
	private void changesDuringTheRound(Node[] n, Runnable change, boolean beforeTheWrite, Runnable afterwards)
			throws Exception {
		var once = new java.util.concurrent.atomic.AtomicBoolean();
		long epoch = n[0].epoch(), served = n[0].store.replicaHead().localHub();
		var terms = terms(n[0]);
		if (beforeTheWrite)
			n[0].inside("commitRound", () -> {
				change.run();
				once.set(true);
			});
		else
			sending = request -> {
				if (request.equals("0>1/api/cluster/vote") && once.compareAndSet(false, true))
					change.run();
			};
		cut.clear();
		await(() -> "the round did not end: " + state(), 20,
				() -> n[0].cluster.mergeNotice().contains(ClusterMerge.OTHER_VOTERS));
		// The next round starts after two seconds.
		assertTrue(once.get());
		assertTrue(n[0].hub() && n[2].hub(), state());
		assertEquals(epoch, n[0].epoch());
		assertEquals(served, n[0].store.replicaHead().localHub());
		assertEquals(terms, terms(n[0]));
		afterwards.run();
		joined(n[0], n[1], n[2]);
		assertTrue(n[0].epoch() > epoch);
	}

	private void aStoreIsAdmittedDuringTheRound(boolean beforeTheWrite) throws Exception {
		var n = majorityAndLoneHub(3);
		await("majority", 8, () -> n[0].store.hasLiveVoterMajority(System.currentTimeMillis()));
		changesDuringTheRound(n, () -> {
			n[0].store.recordNodeHeartbeat(beat(n[0], NEW, n[0].store.stateVersion(), ClusterVoters.CONFIRMS),
					System.currentTimeMillis(), 4000);
			assertEquals(ClusterVoters.ADD, change(n[0], NEW));
			assertFalse(ClusterVoters.Sets.of(n[0].store.listClusterVoters()).majority(Set.of(id(n[0]), id(n[1]))),
					"two of three, but only two of four afterwards");
		}, beforeTheWrite, () -> sql(n[0], "DELETE FROM cluster_voters WHERE storage_instance_id='" + NEW + "'"));
	}

	@Test
	void aStoreAdmittedDuringTheVoteStartsTheRoundAgain() throws Exception {
		aStoreIsAdmittedDuringTheRound(false);
	}

	@Test
	void aStoreAdmittedAfterTheLastCheckStartsTheRoundAgain() throws Exception {
		aStoreIsAdmittedDuringTheRound(true);
	}

	@Test
	void withoutAMajorityAChangeOfTheVotersStartsTheRoundAgainToo() throws Exception {
		var n = majorityAndLoneHub(5);
		assertFalse(n[0].store.hasLiveVoterMajority(System.currentTimeMillis()));
		changesDuringTheRound(n, () -> n[0].store.forgetVoter(id(n[3]), System.currentTimeMillis()), true, () -> {
		});
		await("removal", 15, () -> voters(n[0]).size() == 4 && voters(n[2]).size() == 4);
	}

	/** Another process wrote to the copy. Until the repair, nobody knows which version it is. */
	@Test
	void aCopyThatWasChangedConfirmsNothing() throws Exception {
		var n = cluster(3);
		n[0].start();
		n[0].serve();
		n[1].start();
		joined(n[0], n[1]);
		await("a version", 10,
				() -> n[0].beats.containsKey(id(n[1])) && n[0].beats.get(id(n[1])).stateVersion() != null);
		cut.add("1>0/api/cluster/delta");
		cut.add("1>0/api/cluster/snapshot");
		sql(n[1], "UPDATE cluster_meta SET replica_stale=1");
		await("no version", 10, () -> n[0].beats.get(id(n[1])).stateVersion() == null);
		assertTrue(n[0].store.forgetVoter(id(n[2]), System.currentTimeMillis()));
		Thread.sleep(1500);
		assertEquals(ClusterVoters.REMOVE, change(n[0], id(n[2])));
		cut.clear();
		await("removal", 25, () -> voters(n[0]).size() == 2 && voters(n[1]).size() == 2);
	}

	@Test
	void aForgottenMachineThatReturnsIsAVoterAgain() throws Exception {
		var n = cluster(3);
		n[0].start();
		n[0].serve();
		n[1].start();
		joined(n[0], n[1]);
		await("lease", 8, () -> n[0].store.hasLiveVoterMajority(System.currentTimeMillis()));
		n[0].store.forgetVoter(id(n[2]), System.currentTimeMillis());
		await("removal", 15, () -> voters(n[0]).size() == 2 && voters(n[1]).size() == 2);
		n[0].post("meanwhile");
		n[2].start();
		joined(n[0], n[1], n[2]);
		assertTrue(n[2].has("meanwhile"));
		await("vote", 15, () -> "".equals(change(n[0], id(n[2]))) && "".equals(change(n[2], id(n[2]))));
		assertEquals(0, n[2].copies());
	}

	@Test
	void aForgottenMachineWithItsOwnChangesReturnsToo() throws Exception {
		var n = cluster(3);
		n[2].store.recordLocalHubLeadership(n[2].store.allocateNextHubEpoch(50));
		n[2].store.createChannel("train", "", "operator", "plan");
		sql(n[0], "DELETE FROM cluster_voters WHERE storage_instance_id='" + id(n[2]) + "'");
		sql(n[1], "DELETE FROM cluster_voters WHERE storage_instance_id='" + id(n[2]) + "'");
		n[0].start();
		n[0].serve();
		n[1].start();
		joined(n[0], n[1]);
		n[0].post("at home");
		n[2].start();
		n[2].serve();
		n[0].cluster.heardOfHub(n[2].url);
		await(() -> "one Hub" + state(), 40, () -> n[0].hub() ? n[1].follows(n[0]) && n[2].follows(n[0])
				: n[2].hub() && n[0].follows(n[2]) && n[1].follows(n[2]));
		var hub = n[0].hub() ? n[0] : n[2];
		await(() -> "votes " + hub.store.listClusterVoters(), 20, () -> voters(hub).size() == 3
				&& hub.store.listClusterVoters().stream().allMatch(v -> v.change() == null));
		assertEquals(1, (hub == n[0] ? n[2] : n[0]).copies(), "the other history was saved");
	}

	@Test
	void bothSidesThatForgotEachOtherVoteTogetherAgain() throws Exception {
		var n = cluster(2);
		for (Node node : n) {
			lead(node);
			if (node == n[1])
				node.store.recordLocalHubLeadership(node.store.allocateNextHubEpoch(7));
			assertFalse(node.store.forgetVoter(id(n[1 - node.id]), clock.ms));
			node.start();
			node.serve();
		}
		assertEquals(1, voters(n[1]).size());
		n[1].post("one");
		n[0].cluster.heardOfHub(n[1].url);
		joined(n[1], n[0]);
		await("votes", 20, () -> "".equals(change(n[1], id(n[0]))) && "".equals(change(n[0], id(n[0]))));
	}

	@Test
	void theNextHubCompletesAPendingRemoval() throws Exception {
		var n = cluster(5);
		for (Node node : n)
			sql(node, "UPDATE cluster_voters SET pending_change='REMOVE' WHERE node_id='earlier-4'");
		// The Hub of this change is gone. Three of five and three of four are left.
		for (Node node : List.of(n[1], n[2], n[3]))
			node.start();
		await(() -> "no Hub" + state(), 40, () -> n[1].hub() || n[2].hub() || n[3].hub());
		var hub = List.of(n[1], n[2], n[3]).stream().filter(Node::hub).findFirst().orElseThrow();
		await("removal", 20, () -> voters(hub).size() == 4);
		assertNull(change(hub, id(n[4])));
	}

	@Test
	void noHubWithoutTheMajorityBeforeTheChange() throws Exception {
		var n = cluster(4);
		for (Node node : n)
			sql(node, "UPDATE cluster_voters SET pending_change='REMOVE' WHERE node_id='earlier-3'");
		n[1].start();
		n[2].start();
		Thread.sleep(9000);
		assertFalse(n[1].hub() || n[2].hub(), "two of three afterwards, but only two of four before");
		// Everybody has the change completed, so two of three are enough.
		for (Node node : List.of(n[1], n[2])) {
			node.halt();
			node.open();
			sql(node, "DELETE FROM cluster_voters WHERE node_id='earlier-3'");
			node.start();
		}
		await(() -> "no Hub" + state(), 40, () -> n[1].hub() || n[2].hub());
	}

	/**
	 * The Hub waited for the tasks of a machine. Nobody reports anything more once that one is no
	 * voter.
	 */
	@Test
	void tasksDoNotWaitForAForgottenMachine() throws Exception {
		var n = cluster(2);
		lead(n[0]);
		var tasks = n[0].store.taskHub();
		tasks.promote(n[0].store.replicaHead().localHub(), Map.of());
		assertFalse(tasks.established());
		assertFalse(n[0].store.forgetVoter(id(n[1]), clock.ms));
		assertTrue(tasks.established());
	}

	@Test
	void tasksDoNotWaitForARetiredMachine() throws Exception {
		var n = cluster(2);
		lead(n[0]);
		var tasks = n[0].store.taskHub();
		tasks.promote(n[0].store.replicaHead().localHub(), Map.of());
		lastHeard(n[0], n[1], clock.ms - 31 * DAY);
		run(n[0], 59);
		assertFalse(tasks.established());
		run(n[0], 3);
		assertEquals(Set.of(id(n[0])), voters(n[0]));
		assertTrue(tasks.established());
	}

	@Test
	void tasksNeedReportsFromBothMajorities() throws Exception {
		var n = cluster(2);
		lead(n[0]);
		sql(n[0],
				"INSERT INTO cluster_voters(storage_instance_id,node_id,cluster_url,updated_at,reconcile,pending_change)"
						+ " VALUES('" + NEW + "','x','http://x','',2,'ADD')");
		n[0].store.taskHub().promote(n[0].store.replicaHead().localHub(), Map.of());
		n[0].store.taskHub().reported(NEW, n[0].store.taskHub().stamp());
		assertFalse(n[0].store.taskHub().established(), "two of three, but only one of the two before");
		n[0].store.taskHub().reported(id(n[1]), n[0].store.taskHub().stamp());
		assertTrue(n[0].store.taskHub().established());
	}
}
