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

import java.nio.file.Path;
import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;

import org.junit.jupiter.api.Test;

import se.hirt.mcp.tigerteam.TigerTeamMdnsService.DiscoveredPeer;

import static org.junit.jupiter.api.Assertions.*;

class WorkingAloneTest extends ClusterTestNodes {
	private static long millis(Runnable call) {
		long start = System.nanoTime();
		call.run();
		return TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - start);
	}

	private static DiscoveredPeer advert(Node from, boolean goodbye) {
		return new DiscoveredPeer(from.cluster.nodeId(), "HUB", from.epoch(), 1, "", 1, from.url, "", "", 120, goodbye,
				Instant.now());
	}

	@Test
	void theLastMachineContinuesAfterItsHubStopped() throws Exception {
		limits = new WorkingAlone.Limits(2000, 1000, 9000, 9000);
		var n = cluster(2);
		n[0].start();
		n[0].serve();
		n[1].start();
		joined(n[0], n[1]);
		n[1].write("before");
		n[1].task("createTask", Map.of("name", "Report", "description", "Write the report"));
		joined(n[0], n[1]);
		String hub = n[0].cluster.nodeId();
		n[0].halt();
		n[1].write("alone");
		assertTrue(n[1].hub());
		assertTrue(n[1].has("before") && n[1].has("alone"));
		assertTrue(n[1].store.taskHub().established());
		// A task from before can be claimed and finished.
		var claim = n[1].task("claimTask", Map.of());
		assertEquals(true, claim.get("claimed"), claim.toString());
		var done = n[1].task("reportTask", Map.of("taskId", claim.get("taskId"), "taskHistoryId",
				claim.get("taskHistoryId"), "claimId", claim.get("claimId"), "outcome", "DONE", "summary", "ready"));
		assertEquals(true, done.get("accepted"), done.toString());
		var status = n[1].cluster.getLocalClusterStatus();
		assertFalse(status.hasMajority());
		assertEquals("Working alone. Changes will sync when " + WorkingAlone.host(hub) + " is back.", status.notice());

		n[0].open();
		n[0].start();
		joined(n[1], n[0]);
		assertTrue(n[0].has("alone"));
		assertEquals(0, n[0].copies());
		assertTrue(String.valueOf(n[0].task("listTasks", Map.of())).contains("DONE"));
		assertNull(n[1].cluster.getLocalClusterStatus().notice());
	}

	@Test
	void oneOfThreeStartsAlone() throws Exception {
		limits = new WorkingAlone.Limits(1500, 1000, 9000, 9000);
		var n = cluster(3);
		n[1].start();
		long waited = millis(() -> n[1].write("on a train"));
		assertTrue(waited > 1000, "waited " + waited);
		assertTrue(n[1].hub());
	}

	/** A waiting call must not write before the new Hub has begun its term. */
	@Test
	void aWaitingCallContinuesOnlyAfterTheHubHasStarted() throws Exception {
		limits = new WorkingAlone.Limits(1500, 1000, 9000, 9000);
		var n = cluster(2);
		n[1].start();
		var tooEarly = new CompletableFuture<Boolean>();
		var call = new java.util.concurrent.atomic.AtomicReference<CompletableFuture<Void>>();
		n[1].inside("recordLocalHubLeadership", () -> {
			try {
				call.get().get(1500, TimeUnit.MILLISECONDS);
				tooEarly.complete(true);
			} catch (java.util.concurrent.TimeoutException stillWaiting) {
				tooEarly.complete(false);
			} catch (Exception failed) {
				tooEarly.completeExceptionally(failed);
			}
		});
		call.set(CompletableFuture.runAsync(() -> n[1].write("waited")));
		assertFalse(tooEarly.get(20, TimeUnit.SECONDS), "written before the term of this Hub");
		call.get().get(20, TimeUnit.SECONDS);
		assertTrue(n[1].hub() && n[1].has("waited"));
	}

	@Test
	void twoOfFourElectOne() throws Exception {
		limits = new WorkingAlone.Limits(1500, 1000, 9000, 9000);
		var n = cluster(4);
		n[1].start();
		n[2].start();
		var first = CompletableFuture.runAsync(() -> n[1].write("from one"));
		var second = CompletableFuture.runAsync(() -> n[2].write("from two"));
		first.get(20, TimeUnit.SECONDS);
		second.get(20, TimeUnit.SECONDS);
		assertTrue(n[1].hub() != n[2].hub(), state());
		Node hub = n[1].hub() ? n[1] : n[2];
		joined(hub, hub == n[1] ? n[2] : n[1]);
		assertTrue(hub.has("from one") && hub.has("from two"));
		assertTrue(hub.store.taskHub().established());
	}

	@Test
	void anOlderVersionPreventsIt() throws Exception {
		limits = new WorkingAlone.Limits(1000, 1000, 9000, 9000);
		var n = cluster(3);
		try (var c = n[1].store.openConnection(); var st = c.createStatement()) {
			st.executeUpdate("UPDATE cluster_voters SET reconcile=NULL WHERE node_id='earlier-2'");
		}
		n[1].start();
		Thread.sleep(2500);
		long start = System.nanoTime();
		var error = assertThrows(IllegalStateException.class, () -> n[1].write("no"));
		assertTrue(TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - start) < 5000, "no reason to wait");
		assertTrue(error.getMessage().contains("Update earlier-2."), error.getMessage());
		assertFalse(n[1].hub());
	}

	@Test
	void anIncompleteCopyPreventsIt() throws Exception {
		limits = new WorkingAlone.Limits(1000, 1000, 9000, 9000);
		var n = cluster(2);
		// It had begun to follow a later Hub, but never got its data.
		try (var c = n[1].store.openConnection(); var st = c.createStatement()) {
			st.executeUpdate("UPDATE cluster_meta SET pending_sync_epoch=6 WHERE id=1");
		}
		n[1].start();
		Thread.sleep(2500);
		var error = assertThrows(IllegalStateException.class, () -> n[1].write("no"));
		assertTrue(error.getMessage().contains("no complete copy"), error.getMessage());
		assertFalse(n[1].hub());
	}

	@Test
	void anIdleMachineWaitsForWorkAndThenStartsAtOnce() throws Exception {
		limits = new WorkingAlone.Limits(4000, 1000, 9000, 9000);
		var n = cluster(2);
		n[1].start();
		Thread.sleep(6500);
		assertFalse(n[1].hub());
		long waited = millis(() -> n[1].write("first use"));
		assertTrue(waited < 3500, "waited " + waited);
		assertTrue(n[1].hub());
	}

	@Test
	void aLiveHubBehindAFirewallPreventsIt() throws Exception {
		limits = new WorkingAlone.Limits(6000, 1000, 9000, 9000);
		var n = cluster(3);
		cut.add("1>0");
		cut.add("1>2");
		n[0].start();
		n[0].serve();
		n[2].start();
		joined(n[0], n[2]);
		await("majority", 8, () -> n[0].store.hasLiveVoterMajority(System.currentTimeMillis()));
		n[1].start();
		n[1].cluster.alone().demand();
		Thread.sleep(9000);
		assertFalse(n[1].hub());
		String notice = n[1].cluster.getLocalClusterStatus().notice();
		assertTrue(notice.contains(n[0].url) && notice.contains("firewall"), notice);
		// It is a matter of the network only.
		cut.clear();
		joined(n[0], n[1], n[2]);
	}

	@Test
	void anAdvertDelaysOnceAndOnlyIfItIsNew() throws Exception {
		limits = new WorkingAlone.Limits(4500, 1000, 8000, 20000);
		var n = cluster(3);
		cut.add("1>0");
		cut.add("0>1");
		n[0].start();
		n[0].serve();
		try (var c = n[1].store.openConnection(); var st = c.createStatement()) {
			st.executeUpdate("UPDATE cluster_voters SET node_id='" + n[0].cluster.nodeId()
					+ "' WHERE storage_instance_id='" + n[0].store.storageInstanceId() + "'");
		}
		n[1].start();
		n[1].cluster.onMdnsPeerEvent(advert(n[0], false));
		long cached = millis(() -> n[1].write("a"));
		assertTrue(cached > 3500 && cached < 7800, "waited " + cached);

		n[2].start();
		cut.add("2>1");
		cut.add("1>2");
		cut.add("2>0");
		cut.add("0>2");
		try (var c = n[2].store.openConnection(); var st = c.createStatement()) {
			st.executeUpdate("UPDATE cluster_voters SET node_id='" + n[0].cluster.nodeId()
					+ "' WHERE storage_instance_id='" + n[0].store.storageInstanceId() + "'");
		}
		n[2].cluster.alone().restart();
		var stop = new AtomicBoolean();
		var adverts = CompletableFuture.runAsync(() -> {
			while (!stop.get()) {
				n[2].cluster.onMdnsPeerEvent(advert(n[0], false));
				try {
					Thread.sleep(300);
				} catch (InterruptedException e) {
					return;
				}
			}
		});
		long fresh = millis(() -> n[2].write("b"));
		stop.set(true);
		adverts.get(5, TimeUnit.SECONDS);
		assertTrue(fresh > 7000 && fresh < 12000, "waited " + fresh);
	}

	@Test
	void aGoodbyeShortensTheSearch() throws Exception {
		limits = new WorkingAlone.Limits(20000, 1000, 20000, 9000);
		var n = cluster(2);
		n[0].start();
		n[0].serve();
		n[1].start();
		joined(n[0], n[1]);
		// Its health check tells how many stores the Hub sees.
		Thread.sleep(2500);
		var goodbye = advert(n[0], true);
		n[0].halt();
		n[1].cluster.onMdnsPeerEvent(goodbye);
		long waited = millis(() -> n[1].write("quick"));
		assertTrue(waited < 6000, "waited " + waited);
		assertTrue(n[1].hub());
	}

	@Test
	void aGoodbyeIsNoReasonToHurryIfTheHubKnewOthers() throws Exception {
		limits = new WorkingAlone.Limits(6000, 1000, 6000, 12000);
		var n = cluster(3);
		n[0].start();
		n[0].serve();
		n[1].start();
		n[2].start();
		joined(n[0], n[1], n[2]);
		Thread.sleep(2500);
		var goodbye = advert(n[0], true);
		separate(List.of(n[1]), List.of(n[2]));
		n[0].halt();
		n[1].cluster.onMdnsPeerEvent(goodbye);
		// The Hub was last heard up to two seconds before its end.
		long waited = millis(() -> n[1].write("slow"));
		assertTrue(waited > 3500, "waited " + waited);
		assertTrue(n[1].hub());
	}

	@Test
	@SuppressWarnings("unchecked")
	void anotherVoteOnlyDelaysTheStart() throws Exception {
		limits = new WorkingAlone.Limits(4000, 1000, 9000, 9000);
		var n = cluster(2);
		n[1].start();
		Thread.sleep(4500);
		var alone = n[1].cluster.alone();
		var ticking = (AtomicBoolean) field(WorkingAlone.class, "busy").get(alone);
		var search = (AtomicReference<CompletableFuture<Void>>) field(TigerTeamClusterService.class, "discoveryRunning")
				.get(n[1].cluster);
		var vote = (AtomicReference<CompletableFuture<Void>>) field(TigerTeamClusterService.class, "campaignRunning")
				.get(n[1].cluster);
		var others = (Set<Path>) field(TigerTeamClusterService.class, "JVM_CAMPAIGNS").get(null);
		var attempt = WorkingAlone.class.getDeclaredMethod("attempt");
		attempt.setAccessible(true);
		// Only this test makes attempts now, and no ordinary vote starts.
		await(() -> "still ticking", 10, () -> ticking.compareAndSet(false, true));
		var none = new CompletableFuture<Void>();
		await(() -> "still searching", 10, () -> search.compareAndSet(null, none));
		await(() -> "still voting", 10, () -> vote.get() == null);
		alone.demand();

		// A sibling process has the turn. This attempt does not count, so the next one need not wait.
		var lock = n[1].store.dataDirPath().resolve("election.lock").toAbsolutePath().normalize();
		assertTrue(others.add(lock));
		attempt.invoke(alone);
		assertFalse(n[1].hub());
		others.remove(lock);

		// An ordinary vote of this process is running. The attempt starts as soon as that one ends.
		var running = new CompletableFuture<Void>();
		assertTrue(vote.compareAndSet(null, running));
		CompletableFuture.delayedExecutor(300, TimeUnit.MILLISECONDS).execute(() -> {
			vote.set(null);
			running.complete(null);
		});
		attempt.invoke(alone);
		assertTrue(n[1].hub(), alone.notice());
		search.set(null);
		none.complete(null);
		ticking.set(false);
	}

	private static java.lang.reflect.Field field(Class<?> type, String name) throws Exception {
		var field = type.getDeclaredField(name);
		field.setAccessible(true);
		return field;
	}

	@Test
	void theSearchBeginsAgainAfterSleep() throws Exception {
		limits = new WorkingAlone.Limits(4000, 1000, 4000, 12000);
		var n = cluster(2);
		n[1].start();
		Thread.sleep(3500);
		// The clock is a minute ahead of the last look at it.
		var last = WorkingAlone.class.getDeclaredField("lastTickMs");
		last.setAccessible(true);
		last.setLong(n[1].cluster.alone(), System.currentTimeMillis() - 60000);
		long waited = millis(() -> n[1].write("after sleep"));
		assertTrue(waited > 3000, "waited " + waited);
		assertTrue(n[1].hub());
	}

	@Test
	void aHubThatReturnsInTimeIsFollowed() throws Exception {
		limits = new WorkingAlone.Limits(6000, 1000, 9000, 15000);
		var n = cluster(2);
		n[0].start();
		n[0].serve();
		n[1].start();
		joined(n[0], n[1]);
		cut.add("1>0");
		var call = CompletableFuture.runAsync(() -> n[1].write("patient"));
		Thread.sleep(3500);
		assertFalse(call.isDone());
		cut.clear();
		call.get(10, TimeUnit.SECONDS);
		assertTrue(n[0].hub() && !n[1].hub());
		assertTrue(n[0].has("patient"));
	}

	@Test
	void aMachineThatAppearsDuringTheVoteTakesPart() throws Exception {
		limits = new WorkingAlone.Limits(1500, 1000, 9000, 15000);
		var n = cluster(5);
		for (int other : new int[] {1, 2})
			separate(List.of(n[3]), List.of(n[other]));
		n[3].store.recordLocalHubLeadership(n[3].store.allocateNextHubEpoch(6));
		n[3].store.postMessage(CH, "writer", "CHAT", null, "only here", List.of());
		n[2].start();
		n[3].start();
		var voted = new AtomicBoolean();
		sending = request -> {
			if (request.endsWith("/api/cluster/vote") && voted.compareAndSet(false, true))
				cut.clear();
		};
		n[1].start();
		n[1].write("one of us");
		assertTrue(voted.get());
		// Its newer change continues, so nothing has to be saved in a copy.
		joined(n[3], n[1], n[2]);
		assertTrue(n[1].has("only here") && n[1].has("one of us"));
		assertEquals(0, n[1].copies() + n[2].copies() + n[3].copies());
	}

	@Test
	void aMachineBehindAFirewallLetsTheOtherOneServe() throws Exception {
		limits = new WorkingAlone.Limits(1500, 1000, 9000, 20000);
		var n = cluster(3);
		n[1].store.recordLocalHubLeadership(n[1].store.allocateNextHubEpoch(6));
		n[1].store.postMessage(CH, "writer", "CHAT", null, "newer", List.of());
		// Nobody can reach node 0. It is the one that needs a Hub.
		cut.add("1>0");
		n[0].start();
		n[1].start();
		n[0].write("please");
		assertTrue(n[1].hub() && !n[0].hub());
		assertTrue(n[1].has("please") && n[1].has("newer"));
	}

	@Test
	void equalMachinesWithOneFirewallWorkToo() throws Exception {
		limits = new WorkingAlone.Limits(1500, 1000, 9000, 20000);
		var n = cluster(3);
		cut.add("1>0");
		n[0].start();
		n[1].start();
		n[1].write("please");
		assertTrue(n[1].hub() && !n[0].hub());
		joined(n[1], n[0]);
	}

	@Test
	void nobodyServesIfOnlyTheHiddenMachineHasNewerChanges() throws Exception {
		limits = new WorkingAlone.Limits(1500, 1000, 9000, 6000);
		var n = cluster(3);
		n[0].store.recordLocalHubLeadership(n[0].store.allocateNextHubEpoch(6));
		n[0].store.postMessage(CH, "writer", "CHAT", null, "newer", List.of());
		cut.add("1>0");
		n[0].start();
		n[1].start();
		n[0].cluster.alone().demand();
		n[1].cluster.alone().demand();
		Thread.sleep(5000);
		await("no reason shown", 10, () -> n[0].cluster.getLocalClusterStatus().notice() != null
				&& n[1].cluster.getLocalClusterStatus().notice() != null);
		assertFalse(n[0].hub() || n[1].hub(), state());
		String hidden = n[0].cluster.getLocalClusterStatus().notice();
		String other = n[1].cluster.getLocalClusterStatus().notice();
		assertTrue(hidden.contains("cannot reach this machine") && hidden.contains("firewall"), hidden);
		assertTrue(other.contains(n[0].url) && other.contains("firewall"), other);
		cut.clear();
		n[1].write("after the fix");
		assertTrue(n[0].hub());
	}

	@Test
	void twoMachinesThatWorkedAloneJoinLater() throws Exception {
		limits = new WorkingAlone.Limits(1500, 1000, 9000, 9000);
		var n = cluster(3);
		separate(List.of(n[0]), List.of(n[1]));
		n[0].start();
		n[1].start();
		n[0].write("desk");
		n[0].task("createTask", Map.of("name", "Desk 1", "description", "Only on the desk machine"));
		n[0].task("createTask", Map.of("name", "Desk 2", "description", "Only on the desk machine"));
		for (int i = 1; i <= 9; i++)
			n[1].write("laptop " + i);
		n[1].task("createTask", Map.of("name", "Laptop", "description", "Only on the laptop"));
		assertTrue(n[0].hub() && n[1].hub());
		cut.clear();
		joined(n[1], n[0]);
		assertEquals(1, n[0].copies());
		// The other store had more task changes. The Hub accepts new ones when that store has taken its history over.
		await(() -> "tasks not ready: " + n[1].task("listTasks", Map.of()), 10,
				() -> n[1].store.taskHub().established());
		for (Node node : n) {
			if (node.cluster == null)
				continue;
			String tasks = node.task("listTasks", Map.of()).toString();
			assertTrue(tasks.contains("Laptop") && !tasks.contains("Desk"), tasks);
		}
		assertEquals(true, n[0].task("claimTask", Map.of()).get("claimed"));
	}
}
