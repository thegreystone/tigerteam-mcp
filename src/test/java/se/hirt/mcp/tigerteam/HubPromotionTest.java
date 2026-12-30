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

import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Proxy;
import java.sql.SQLException;
import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;
import java.util.stream.Collectors;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.function.Executable;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import se.hirt.mcp.tigerteam.TigerTeamModel.ChannelLock;
import se.hirt.mcp.tigerteam.TigerTeamModel.TaskStamp;

import static org.junit.jupiter.api.Assertions.*;

/** A node serves as Hub only if its database has recorded that, and only one per directory. */
class HubPromotionTest extends ClusterTestNodes {
	private static final String NO_TERM = "BEFORE INSERT ON cluster_terms";

	private static void fail(Node node, String event) throws SQLException {
		sql(node, "CREATE TRIGGER no_hub " + event + " BEGIN SELECT RAISE(ABORT,'disk full'); END");
	}

	private static void repair(Node node) throws SQLException {
		sql(node, "DROP TRIGGER no_hub");
	}

	private static void sql(Node node, String sql) throws SQLException {
		try (var c = node.store.openConnection(); var st = c.createStatement()) {
			st.executeUpdate(sql);
		}
	}

	private static boolean locked(Node node) {
		return TigerTeamClusterService.localHubActive(node.dir);
	}

	private static void assertRecorded(Node node) {
		var head = node.store.replicaHead();
		assertTrue(node.hub());
		assertEquals(node.epoch(), head.localHub());
		assertTrue(head.from(node.store.storageInstanceId(), node.epoch()), head.source());
		assertNotNull(head.term());
	}

	private static void withoutCluster(Node node) {
		var config = node.config;
		node.config = (TigerTeamConfig) Proxy.newProxyInstance(TigerTeamConfig.class.getClassLoader(),
				new Class<?>[] {TigerTeamConfig.class}, (proxy, method, args) -> {
					if (method.getName().equals("clusterEnabled"))
						return false;
					try {
						return method.invoke(config, args);
					} catch (InvocationTargetException e) {
						throw e.getCause();
					}
				});
	}

	@Test
	void aSingleServerDoesNotStartWithoutItsTerm() throws Exception {
		var node = cluster(1)[0];
		var before = node.store.readPersistedReplicaState();
		fail(node, NO_TERM);
		for (Executable attempt : List.<Executable> of(node::start, () -> node.post("too early"))) {
			var refused = assertThrows(IllegalStateException.class, attempt);
			assertTrue(refused.getMessage().contains("disk full"), refused.getMessage());
			assertFalse(node.hub());
			assertFalse(locked(node));
		}
		assertEquals(before, node.store.readPersistedReplicaState());
		assertFalse(node.has("too early"));
		repair(node);
		node.post("recorded");
		assertRecorded(node);
		assertTrue(locked(node));
	}

	@Test
	void anElectedNodeDoesNotServeWithoutItsTerm() throws Exception {
		var n = cluster(2);
		for (Node node : n)
			fail(node, NO_TERM);
		for (Node node : n)
			node.start();
		// Votes are saved, so an election has got as far as the promotion.
		await(() -> "no election: " + state(), 20, () -> n[0].store.readPersistedReplicaState().votedForEpoch() > 6
				|| n[1].store.readPersistedReplicaState().votedForEpoch() > 6);
		assertFalse(n[0].hub() || n[1].hub(), state());
		for (Node node : n) {
			assertEquals(5, node.store.replicaHead().imported(), state());
			await("the lock is not released", 5, () -> !locked(node));
		}
		for (Node node : n)
			repair(node);
		await(() -> "no Hub: " + state(), 25, () -> n[0].hub() || n[1].hub());
		assertRecorded(n[0].hub() ? n[0] : n[1]);
	}

	@Test
	void aSiblingDoesNotTakeOverWithoutItsTerm() throws Exception {
		var first = cluster(1)[0];
		first.start();
		var sibling = new Node(1, 0);
		nodes.add(sibling);
		sibling.start();
		assertTrue(first.hub() && !sibling.hub(), state());
		long epoch = first.epoch();
		fail(sibling, NO_TERM);
		first.halt();
		for (int i = 0; i < 2; i++) {
			sibling.cluster.attachToHubOrElectNow(50);
			assertFalse(sibling.hub(), state());
			assertFalse(locked(sibling));
		}
		assertEquals(epoch, sibling.store.replicaHead().localHub());
		repair(sibling);
		await(() -> "no Hub: " + state(), 15, () -> {
			sibling.cluster.attachToHubOrElectNow(50);
			return sibling.hub();
		});
		assertRecorded(sibling);
		first.open();
	}

	/** The round has begun its term, but the promotion after it cannot be saved. */
	@Test
	void aRoundWithoutAPromotionHasNoHub() throws Exception {
		var n = cluster(2);
		n[0].start();
		n[1].start();
		await(() -> "not joined: " + state(), 25, () -> n[0].follows(n[1]) || n[1].follows(n[0]));
		var spoke = n[0].hub() ? n[1] : n[0];
		separate(List.of(n[0]), List.of(n[1]));
		long target = spoke.store.currentPersistedEpoch() + 5;
		assertTrue(spoke.cluster.reserveEpoch(target));
		fail(spoke, "BEFORE UPDATE OF local_hub_epoch ON cluster_meta WHEN NEW.local_hub_epoch=OLD.local_hub_epoch");
		var committed = new AtomicReference<>(false);
		String problem = commit(spoke, target, committed);
		assertTrue(problem != null && problem.contains("disk full"), problem);
		assertFalse(committed.get());
		assertFalse(spoke.hub());
		spoke.cluster.reservationFailed();
		assertFalse(locked(spoke));
		repair(spoke);
	}

	private static final String NO_LOCKS = "BEFORE UPDATE ON channel_locks";

	private static ChannelLock lock(Node node) {
		return node.store.listLocks(CH, null, null).getFirst();
	}

	/** A Spoke whose Hub is gone, with a copy of a lock that has less than its full lease left. */
	private Node successorWithALock() throws Exception {
		limits = new WorkingAlone.Limits(1500, 1000, 9000, 4000);
		var n = cluster(2);
		n[0].store.acquireLock(CH, "writer", "build", 600, "", System.currentTimeMillis() - 300000);
		n[1].store.importClusterSnapshotWithOutcome(n[0].store.exportClusterSnapshot("earlier-0", 5));
		assertTrue(leaseLeft(n[1]) < 400, lock(n[1]).expiresAt());
		return n[1];
	}

	private static long leaseLeft(Node node) {
		return Duration.between(Instant.now(), Instant.parse(lock(node).expiresAt())).toSeconds();
	}

	/** Each of these fails after the term is saved, and before the node may serve. */
	@ParameterizedTest
	@ValueSource(strings = {NO_LOCKS, "BEFORE UPDATE OF node_id ON cluster_voters",
			"BEFORE UPDATE OF replica_tasks_state ON cluster_meta WHEN NEW.replica_tasks_state='ESTABLISHED'"})
	void anElectedNodeFinishesItsTakeoverBeforeItServes(String failure) throws Exception {
		var node = successorWithALock();
		long voted = node.store.readPersistedReplicaState().votedForEpoch();
		fail(node, failure);
		node.start();
		assertThrows(RuntimeException.class, () -> node.write("too early"));
		await(() -> "no election: " + state(), 20,
				() -> node.store.readPersistedReplicaState().localHubEpoch() > voted);
		for (int i = 0; i < 20; i++) {
			assertFalse(node.hub(), state());
			Thread.sleep(50);
		}
		assertFalse(node.has("too early"));
		assertFalse(node.store.taskHub().established());
		await("the lock is not released", 5, () -> !locked(node));
		repair(node);
		await(() -> "no Hub: " + state(), 30, () -> {
			try {
				node.write("recorded");
			} catch (RuntimeException notYet) {
				return false;
			}
			return node.hub();
		});
		assertRecorded(node);
		assertTrue(leaseLeft(node) > 500, lock(node).expiresAt());
		assertTrue(node.store.taskHub().established(), node.store.taskHub().issue());
	}

	/** The votes for the round are valid, but the winner cannot take over the locks. */
	@Test
	void aSpokeThatWinsARoundFinishesItsTakeoverBeforeItServes() throws Exception {
		var node = successorWithALock();
		limits = new WorkingAlone.Limits(60000, 60000, 60000, 1000);
		node.start();
		long target = node.store.currentPersistedEpoch() + 5;
		fail(node, NO_LOCKS);
		var committed = new AtomicReference<>(false);
		assertTrue(node.cluster.reserveEpoch(target));
		String problem = commit(node, target, committed);
		assertTrue(problem != null && problem.contains("disk full"), problem);
		assertFalse(committed.get() || node.hub());
		node.cluster.reservationFailed();
		assertFalse(locked(node));
		repair(node);
		assertTrue(node.cluster.reserveEpoch(target + 1));
		assertNull(commit(node, target + 1, committed));
		assertTrue(committed.get());
		assertRecorded(node);
		assertTrue(leaseLeft(node) > 500, lock(node).expiresAt());
		assertFalse(node.store.replicaHead().isolated(), "a majority voted for it");
	}

	/** Reports that arrive later must not let a Spoke establish the tasks. */
	@Test
	void aFailedTakeoverLeavesNoTaskHub() throws Exception {
		var node = successorWithALock();
		limits = new WorkingAlone.Limits(60000, 60000, 60000, 1000);
		node.start();
		long target = node.store.currentPersistedEpoch() + 5;
		fail(node, "BEFORE UPDATE OF replica_tasks_state ON cluster_meta WHEN NEW.replica_tasks_state='ESTABLISHED'");
		assertTrue(node.cluster.reserveEpoch(target));
		String problem = commit(node, target, new AtomicReference<>(false));
		assertTrue(problem != null && problem.contains("disk full"), problem);
		node.cluster.reservationFailed();
		repair(node);
		node.store.taskHub().votersChanged();
		assertFalse(node.store.taskHub().established());
	}

	/** It serves before and after the round, so the round counts and the rest is done later. */
	@ParameterizedTest
	@ValueSource(booleans = {false, true})
	void aHubThatWinsARoundFinishesItsTakeoverLater(boolean otherTasks) throws Exception {
		var node = cluster(1)[0];
		node.start();
		node.store.upsertClusterVoter("other", "away", "http://127.0.0.1:1", ClusterMerge.SUPPORT);
		node.task("createTask", Map.of("name", "Before", "description", "In the epoch before"));
		assertEquals("ESTABLISHED", tasks(node));
		node.store.acquireLock(CH, "writer", "build", 600, "", System.currentTimeMillis() - 300000);
		sql(node, "UPDATE channel_locks SET replica_copy=1");
		long target = node.epoch() + 5;
		var before = node.store.taskHub().stamp();
		fail(node, NO_LOCKS);
		var committed = new AtomicReference<>(false);
		assertTrue(node.cluster.reserveEpoch(target));
		var reports = otherTasks ? Map.of("other", new TaskStamp(target, 99L, "different"))
				: Map.<String, TaskStamp> of();
		assertNull(commit(node, target, committed, reports));
		assertTrue(committed.get());
		assertEquals(target, node.epoch());
		assertRecorded(node);
		// Several heartbeats try again meanwhile.
		for (int i = 0; i < 5; i++) {
			node.post("still serving " + i);
			assertTrue(assertThrows(IllegalStateException.class, () -> choose(node, before)).getMessage()
					.contains("has not saved its takeover"));
			assertRefused(node);
			assertEquals("PENDING", tasks(node));
			Thread.sleep(500);
		}
		assertEquals(before, node.store.taskHub().stamp());
		assertTrue(leaseLeft(node) < 400, lock(node).expiresAt());
		repair(node);
		await(() -> "not finished: " + lock(node).expiresAt(), 15, () -> leaseLeft(node) > 500);
		if (otherTasks) {
			Thread.sleep(1500);
			assertRefused(node);
			assertEquals("PENDING", tasks(node));
			assertEquals(before, node.store.taskHub().stamp());
			assertEquals(true, choose(node, before).get("accepted"));
		} else
			await(() -> node.store.taskHub().issue(), 5, () -> node.store.taskHub().established());
		assertEquals("ESTABLISHED", tasks(node));
		assertEquals(target, node.store.taskHub().stamp().taskEpoch());
		assertEquals(target, node.store.replicaHead().epoch());
		var after = node.task("createTask", Map.of("name", "After", "description", "In the new epoch"));
		assertNotEquals(true, after.get("conflict"), after.toString());
		assertTrue(node.has("still serving 0"));
	}

	/** What has to happen with a saved epoch can use the database too. */
	@Test
	void aSavedEpochLetsItsFollowUpWrite() throws Exception {
		var node = cluster(1)[0];
		node.start();
		long target = node.epoch() + 5;
		assertTrue(node.cluster.reserveEpoch(target));
		var wrote = new AtomicReference<>(false);
		node.store.raiseHubEpoch(target, node.cluster.nodeId(), node.store.electorate().generation(),
				System.nanoTime() + TimeUnit.SECONDS.toNanos(20), () -> {
					assertTrue(Thread.holdsLock(node.store.writeLock));
					assertEquals(target, node.store.readPersistedReplicaState().localHubEpoch());
					try (var tx = node.store.beginWrite()) {
						tx.finish();
						wrote.set(true);
					} catch (java.sql.SQLException e) {
						throw new IllegalStateException(e);
					}
				});
		assertTrue(wrote.get());
	}

	private static Map<String, Object> choose(Node node, TaskStamp ours) {
		return node.task("updateTask",
				Map.of("requestId", java.util.UUID.randomUUID().toString(), "action", "USE_HUB_TASKS", "taskHistoryId",
						node.store.replicaHead().taskHistory(), "expectedRevision", ours.taskRevision()));
	}

	private static String tasks(Node node) {
		return node.store.exportClusterSnapshot(node.cluster.nodeId(), node.epoch()).tasksState();
	}

	private static void assertRefused(Node node) {
		var result = node.task("createTask", Map.of("name", "Too early", "description", "Not assessed yet"));
		assertEquals(true, result.get("conflict"), result.toString());
		assertTrue(result.toString().contains("read-only"), result.toString());
	}

	private String commit(Node node, long target, AtomicReference<Boolean> committed) {
		return commit(node, target, committed, Map.of());
	}

	private String commit(Node node, long target, AtomicReference<Boolean> committed, Map<String, TaskStamp> reports) {
		var voters = nodes.stream().map(n -> n.store.storageInstanceId()).collect(Collectors.toSet());
		return node.cluster.commitRound(target, node.store.electorate().generation(),
				System.nanoTime() + TimeUnit.SECONDS.toNanos(20), voters, reports, 1, () -> committed.set(true));
	}

	@Test
	void withoutAClusterOnlyOneServerUsesADirectory() throws Exception {
		var first = cluster(1)[0];
		var second = new Node(1, 0);
		nodes.add(second);
		withoutCluster(first);
		withoutCluster(second);
		first.start();
		first.post("from the first");
		assertRecorded(first);
		var before = first.store.readPersistedReplicaState();
		var refused = assertThrows(IllegalStateException.class, second::start);
		assertTrue(refused.getMessage().contains(first.dir.toString()), refused.getMessage());
		assertFalse(second.hub());
		assertEquals(before.localHubEpoch(), first.store.readPersistedReplicaState().localHubEpoch());
		first.post("still serving");
		first.halt();
		second.post("now alone");
		assertRecorded(second);
		first.open();
	}

	/** A restart can be faster than the end of the process before it. */
	@Test
	void withoutAClusterARestartWaitsForTheOldProcess() throws Exception {
		var old = cluster(1)[0];
		var next = new Node(1, 0);
		nodes.add(next);
		withoutCluster(old);
		withoutCluster(next);
		old.start();
		var waiting = CompletableFuture.runAsync(next::start);
		Thread.sleep(1000);
		assertFalse(waiting.isDone());
		old.halt();
		waiting.get(10, TimeUnit.SECONDS);
		assertRecorded(next);
		old.open();
	}

	@Test
	void theClusterIdDoesNotWaitForAnElection() throws Exception {
		var node = cluster(1)[0];
		node.start();
		var id = new CompletableFuture<String>();
		node.inside("networkChanged", () -> {
			try {
				id.complete(CompletableFuture.supplyAsync(node.cluster::adoptedClusterId).get(3, TimeUnit.SECONDS));
			} catch (Exception e) {
				id.completeExceptionally(e);
			}
		});
		node.cluster.networkChanged();
		assertEquals(node.store.clusterId(), id.get(5, TimeUnit.SECONDS));
	}

	@Test
	void theStoreDescribesNoAgentByItsOwnMachine() throws Exception {
		var store = cluster(1)[0].store;
		var member = store.joinChannel(CH, "remote", null, null, null, null, null, null, null, null, null, false, null,
				"elsewhere", true).member();
		assertEquals("", member.os() + member.arch() + member.model() + member.effort() + member.agentVersion());
		assertEquals("unknown", member.harness());
	}
}
