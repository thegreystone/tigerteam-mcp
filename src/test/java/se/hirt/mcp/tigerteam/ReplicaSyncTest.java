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

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.sqlite.SQLiteCommitListener;
import org.sqlite.SQLiteConfig.TransactionMode;
import org.sqlite.SQLiteConnection;
import java.nio.file.Path;
import java.nio.file.Files;
import java.io.IOException;
import java.io.ByteArrayInputStream;
import java.util.concurrent.Callable;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Semaphore;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.List;
import static org.junit.jupiter.api.Assertions.*;

class ReplicaSyncTest {
	static TigerTeamStore open(Path dir) {
		return open(dir, new TigerTeamStore());
	}

	private static TigerTeamStore open(Path dir, TigerTeamStore store) {
		store.mapper = new tools.jackson.databind.ObjectMapper();
		store.config = (TigerTeamConfig) java.lang.reflect.Proxy.newProxyInstance(
				TigerTeamConfig.class.getClassLoader(), new Class<?>[] {TigerTeamConfig.class},
				(proxy, method, args) -> switch (method.getName()) {
				case "dataDir" -> dir.toAbsolutePath().toString();
				case "mirrorMarkdown" -> true;
				case "leaseTimeoutSeconds" -> 10;
				case "reservedMemberTtlSeconds", "lockMaxTtlSeconds" -> 3600;
				case "lockDefaultTtlSeconds", "lockOfflineGraceSeconds" -> 60;
				default -> throw new UnsupportedOperationException(method.getName());
				});
		store.init();
		return store;
	}

	@Test
	void writerReusesOneConnectionAndCountsOnlyThisTransaction(
		@TempDir
		Path dir) throws Exception {
		java.sql.Connection first;
		try (var store = open(dir)) {
			synchronized (store.writeLock) {
				try (var tx = store.beginWrite()) {
					first = tx.connection;
					try (var st = first.createStatement()) {
						try (var rs = st.executeQuery("PRAGMA wal_autocheckpoint")) {
							assertTrue(rs.next());
							assertEquals(0, rs.getInt(1));
						}
						try (var rs = st.executeQuery("PRAGMA journal_size_limit")) {
							assertTrue(rs.next());
							assertEquals(64L * 1024 * 1024, rs.getLong(1));
						}
						st.executeUpdate("UPDATE cluster_meta SET voted_for_epoch=1 WHERE id=1");
					}
					tx.commitHubChange();
				}
				long version = store.stateVersion();
				assertTrue(version > 0);
				try (var tx = store.beginWrite()) {
					assertSame(first, tx.connection);
					tx.commitHubChange();
				}
				assertEquals(version, store.stateVersion());
				try (var tx = store.beginWrite()) {
					TigerTeamStore.bumpState(tx.connection);
				}
				assertEquals(version, store.stateVersion());
				assertTrue(first.getAutoCommit());
// An unexpected engine rollback leaves the JDBC flag out of sync.
				assertThrows(java.sql.SQLException.class, () -> {
					try (var tx = store.beginWrite(); var st = tx.connection.createStatement()) {
						st.execute("ROLLBACK");
					}
				});
				assertTrue(first.isClosed());
				try (var tx = store.beginWrite()) {
					assertNotSame(first, tx.connection);
					tx.finish();
					first = tx.connection;
				}
			}
		}
		assertTrue(first.isClosed());
	}

	@Test
	void finishedWriteCannotFailOnASecondWriterReservation(
		@TempDir
		Path dir) throws Exception {
		try (var store = open(dir); var rival = store.openWriteConnection(); var other = rival.createStatement()) {
			other.execute("PRAGMA busy_timeout=75");
			long start = store.stateVersion();
			int successful = 0;
			for (int i = 0; i < 50; i++) {
				synchronized (store.writeLock) {
					try (var tx = store.beginWrite()) {
						TigerTeamStore.bumpState(tx.connection);
						tx.finish();
						successful++;
// While this scope is still open, a competing process must acquire IMMEDIATE.
						rival.setAutoCommit(false);
						rival.setAutoCommit(true);
						assertTrue(tx.connection.getAutoCommit());
					}
				}
			}
			assertEquals(start + successful, store.stateVersion());
		}
	}

	@Test
	void storedReplaySucceedsWhenAnotherWriterTakesTheLockAtRollback(
		@TempDir
		Path dir) throws Exception {
		try (var store = open(dir); var rival = store.openWriteConnection()) {
			store.createChannel("replay", "", "operator", "# Plan");
			Callable<Object> post = () -> store.postMessage("replay", "operator", "CHAT", null, "Once", List.of());
			var original = store.executeIdempotentRpc("stored", "postMessage", post);
			long version = store.stateVersion();
			SQLiteConnection writer;
			synchronized (store.writeLock) {
				try (var tx = store.beginWrite(); var st = tx.connection.createStatement()) {
					writer = (SQLiteConnection) tx.connection;
					st.execute("PRAGMA busy_timeout=50");
					tx.finish();
				}
			}
			// Take the reservation between SQLite's ROLLBACK and sqlite-jdbc's next BEGIN.
			writer.addCommitListener(new SQLiteCommitListener() {
				public void onCommit() {
				}

				public void onRollback() {
					assertDoesNotThrow(() -> rival.setAutoCommit(false));
				}
			});
			for (int i = 0; i < 10; i++) {
				assertEquals(original, store.executeIdempotentRpc("stored", "postMessage", post));
				assertFalse(rival.getAutoCommit());
				assertTrue(writer.getAutoCommit());
				assertEquals(TransactionMode.IMMEDIATE, writer.getConnectionConfig().getTransactionMode());
				rival.setAutoCommit(true);
			}
			assertEquals(version, store.stateVersion());
		}
	}

	@Test
	void onlyTheLocalWriterCheckpointsSharedWalChanges(
		@TempDir
		Path dir) throws Exception {
		// Run the keeper synchronously so the timer cannot consume the work under test.
		Thread test = Thread.currentThread();
		try (var store = open(dir, new TigerTeamStore() {
			@Override
			boolean checkpoint() {
				return Thread.currentThread() == test && super.checkpoint();
			}
		}); var sibling = open(dir)) {
			store.createChannel("wal", "", "operator", "plan");
			assertTrue(store.checkpoint());
			assertFalse(store.checkpoint());
			sibling.postMessage("wal", "operator", "CHAT", null, "other process", List.of());
			assertFalse(store.checkpoint());
			synchronized (store.writeLock) {
				try (var tx = store.beginWrite()) {
					tx.finish();
				}
				try (var tx = store.beginWrite()) {
					TigerTeamStore.bumpState(tx.connection);
					// Deliberately roll back.
				}
			}
			assertFalse(store.checkpoint());
			store.recordLocalHubLeadership(5);
			assertTrue(store.checkpoint());
			try (var reader = sibling.openConnection(); var st = reader.createStatement()) {
				reader.setAutoCommit(false);
				try (var rs = st.executeQuery("SELECT COUNT(*) FROM channel_events")) {
					assertTrue(rs.next());
					store.postMessage("wal", "operator", "CHAT", null, "pending checkpoint", List.of());
					assertFalse(store.checkpointIfNeeded(1));
				}
				reader.rollback();
			}
			// Use a small size limit to exercise deferred truncation without allocating 64 MiB.
			Thread.sleep(550);
			assertTrue(store.checkpointIfNeeded(1));
			assertEquals(0, Files.size(dir.resolve("tigerteam.db-wal")));
			assertFalse(store.checkpoint());
		}
	}

	@Test
	void repeatedSnapshotImportsReuseWalSpace(
		@TempDir
		Path dir) throws Exception {
		var completed = new Semaphore(0);
		var replicaDir = dir.resolve("replica");
		try (var hub = open(dir.resolve("hub")); var replica = open(replicaDir, new TigerTeamStore() {
			@Override
			boolean checkpoint() {
				boolean completedHere = super.checkpoint();
				if (completedHere && !Thread.holdsLock(writeLock))
					completed.release();
				return completedHere;
			}
		})) {
			hub.createChannel("wal", "", "operator", "x".repeat(512 * 1024));
			long peak = 0;
			for (int i = 0; i < 12; i++) {
				hub.postMessage("wal", "operator", "CHAT", null, "Update " + i, List.of());
				var snapshot = hub.exportClusterSnapshot("hub", 5);
				completed.drainPermits();
				assertTrue(replica.importClusterSnapshot(snapshot));
				peak = Math.max(peak, Files.size(replicaDir.resolve("tigerteam.db-wal")));
				// Allow the worker to catch up between imports without requiring a particular disk speed.
				completed.tryAcquire(5, TimeUnit.SECONDS);
			}
			long db = Files.size(replicaDir.resolve("tigerteam.db"));
			assertTrue(peak > 0 && peak < 5 * db, "peak WAL " + peak + ", database " + db);
		}
	}

	@Test
	void aFailedBeginDoesNotCommitOrPoisonTheNextWrite(
		@TempDir
		Path dir) throws Exception {
		try (var store = open(dir); var rival = store.openWriteConnection()) {
			long before = store.stateVersion();
			synchronized (store.writeLock) {
				try (var tx = store.beginWrite(); var st = tx.connection.createStatement()) {
					st.execute("PRAGMA busy_timeout=40");
					tx.finish();
				}
				rival.setAutoCommit(false);
				try {
					assertThrows(java.sql.SQLException.class, () -> {
						try (var tx = store.beginWrite()) {
							TigerTeamStore.bumpState(tx.connection);
							tx.finish();
						}
					});
				} finally {
					rival.setAutoCommit(true);
				}
				try (var tx = store.beginWrite()) {
					TigerTeamStore.bumpState(tx.connection);
					tx.finish();
				}
			}
			assertEquals(before + 1, store.stateVersion());
		}
	}

	@Test
	void checkpointDoesNotQueueBehindTheStoreMonitor(
		@TempDir
		Path dir) throws Exception {
		try (var store = open(dir); var worker = java.util.concurrent.Executors.newSingleThreadExecutor()) {
			synchronized (store.writeLock) {
				try (var tx = store.beginWrite()) {
					TigerTeamStore.bumpState(tx.connection);
					tx.finish();
				}
				worker.submit(store::checkpoint).get(3, TimeUnit.SECONDS);
			}
		}
	}

	@Test
	void upgradePreReplicationSchemaTwo(
		@TempDir
		Path dir) throws Exception {
		// Reproduce the v2 layout at 7f502a9, before these five columns and nine triggers. TT-12b adds two voter triggers.
		String storageId;
		try (var store = open(dir); var db = store.openConnection(); var st = db.createStatement()) {
			storageId = store.storageInstanceId();
			try (var rows = st.executeQuery("PRAGMA user_version")) {
				assertTrue(rows.next());
				assertEquals(TigerTeamModel.SQLITE_SCHEMA_VERSION, rows.getInt(1));
			}
			var triggers = new java.util.ArrayList<String>();
			try (var rows = st
					.executeQuery("SELECT name FROM sqlite_master WHERE type='trigger' AND name GLOB 'stale_*'")) {
				while (rows.next())
					triggers.add(rows.getString(1));
			}
			// TT-12c adds three for paired_operator_keys, TT-12d three for operator_names.
			assertEquals(38, triggers.size());
			for (var trigger : triggers)
				st.execute("DROP TRIGGER " + trigger);
			for (var column : List.of("state_version", "replica_tasks_state", "replica_tasks_epoch",
					"replica_task_error", "replica_stale"))
				st.execute("ALTER TABLE cluster_meta DROP COLUMN " + column);
		}
		try (var store = open(dir); var db = store.openConnection(); var st = db.createStatement()) {
			assertEquals(storageId, store.storageInstanceId());
			assertNotNull(store.replicaHead());
			st.execute("DROP TRIGGER stale_channel_locks_UPDATE");
		}
		try (var store = open(dir); var db = store.openWriteConnection(); var st = db.createStatement()) {
			try (var rows = st
					.executeQuery("SELECT count(*) FROM sqlite_master WHERE type='trigger' AND name GLOB 'stale_*'")) {
				assertTrue(rows.next());
				assertEquals(38, rows.getInt(1));
			}
			db.setAutoCommit(false);
			// A fully migrated sibling must start while another connection holds the writer.
			try (var sibling = open(dir)) {
				assertEquals(storageId, sibling.storageInstanceId());
			}
		}
	}

	@Test
	void databaseErrorsAreRetryable() {
		var busy = new java.sql.SQLException("busy");
		assertEquals(503, TigerTeamClusterService.errorStatus(busy));
		assertEquals(503, TigerTeamClusterService.errorStatus(new IllegalStateException("failed", busy)));
		assertEquals(409, TigerTeamClusterService.errorStatus(new IllegalStateException("leader changed")));
	}

	@Test
	void maintenanceCannotPostponePeriodicSync() throws Exception {
		var periodic = new CountDownLatch(2);
		var maintenance = new CountDownLatch(1);
		try (var queue = new ReplicaSync(new Driver() {
			public boolean inspect(ReplicaSync.Leader leader) {
				return periodic.getCount() == 1;
			}

			public ReplicaSync.Result synchronize(ReplicaSync.Demand demand) {
				if (demand.maintenance())
					maintenance.countDown();
				else
					periodic.countDown();
				return new ReplicaSync.Result(1, 1, false, !demand.maintenance());
			}
		}, 1300)) {
			var leader = new ReplicaSync.Leader("hub", "test", 1);
			queue.reset(leader);
			queue.request(leader, null, -1, true);
			assertTrue(maintenance.await(5, TimeUnit.SECONDS));
			assertTrue(periodic.await(5, TimeUnit.SECONDS));
		}
	}

	@Test
	void streamVersionsAcceptNumbersAndLegacyText() {
		var mapper = new tools.jackson.databind.ObjectMapper();
		assertEquals(4294967296L, TigerTeamClusterService.streamVersion(mapper.readTree("4294967296")));
		assertEquals(7L, TigerTeamClusterService.streamVersion(mapper.readTree("\"7\"")));
		assertNull(TigerTeamClusterService.streamVersion(mapper.readTree("-1")));
		assertNull(TigerTeamClusterService.streamVersion(mapper.readTree("\"unknown\"")));
		assertNull(TigerTeamClusterService.streamVersion(mapper.readTree("{}").path("stateVersion")));
	}

	@Test
	void boundedPlainAndGzip() throws Exception {
		byte[] bytes = "abcdefghij".repeat(10000).getBytes(java.nio.charset.StandardCharsets.UTF_8);
		for (boolean compressed : List.of(false, true)) {
			byte[] wire = compressed ? SnapshotPublisher.compress(bytes) : bytes;
			var counter = new SnapshotPublisher.WireInput(new ByteArrayInputStream(wire));
			try (var input = SnapshotPublisher.decoded(counter, compressed, bytes.length)) {
				assertArrayEquals(bytes, input.readAllBytes());
				assertEquals(wire.length, counter.bytes());
			}
			try (var input = SnapshotPublisher.decoded(new ByteArrayInputStream(wire), compressed, bytes.length - 1)) {
				assertThrows(IOException.class, input::readAllBytes);
			}
		}
	}

	@Test
	void fileLockAndIndependentRetryTimes(
		@TempDir
		Path dir) throws Exception {
		assertEquals(Boolean.TRUE, ReplicaSync.withLock(dir, path -> {
			assertNull(ReplicaSync.withLock(dir, x -> true));
			assertEquals("replica-sync.retry", path.getFileName().toString());
			new ReplicaSync.Attempts(40000, 50000).save(path);
			return true;
		}));
		assertEquals(Boolean.TRUE, ReplicaSync.withLock(dir, path -> {
			var times = ReplicaSync.Attempts.read(path);
			assertFalse(times.canBackup(69999));
			assertTrue(times.canBackup(70000));
			assertTrue(times.canBackup(39000));
			assertFalse(times.canRepair(51999));
			assertTrue(times.canRepair(52000));
			return true;
		}));
		assertEquals(0, Files.size(dir.resolve("replica-sync.lock")));
	}

	@Test
	void skipExactlyOneSweepAfterPause() {
		long second = TimeUnit.SECONDS.toNanos(1);
		assertFalse(TigerTeamClusterService.skipAfterStall(0, 5 * second, 1));
		assertFalse(TigerTeamClusterService.skipAfterStall(second, 3 * second, 1));
		assertTrue(TigerTeamClusterService.skipAfterStall(second, 4 * second, 1));
		assertFalse(TigerTeamClusterService.skipAfterStall(4 * second, 5 * second, 1));
	}

	private static abstract class Driver implements ReplicaSync.Driver {
		public boolean inspect(ReplicaSync.Leader leader) {
			return false;
		}
	}

	@Test
	void inFlightRequestsAndTermChanges() throws Exception {
		var entered = new CountDownLatch(1);
		var release = new CountDownLatch(1);
		var again = new CountDownLatch(1);
		var moved = new CountDownLatch(1);
		var latest = new AtomicReference<ReplicaSync.Demand>();
		var first = new ReplicaSync.Leader("hub", "test", 1);
		var next = new ReplicaSync.Leader("hub", "test", 2);
		try (var queue = new ReplicaSync(new Driver() {
			public ReplicaSync.Result synchronize(ReplicaSync.Demand demand) throws Exception {
				latest.set(demand);
				if (demand.leader() == next)
					moved.countDown();
				else if (entered.getCount() != 0) {
					entered.countDown();
					release.await(3, TimeUnit.SECONDS);
				} else
					again.countDown();
				return new ReplicaSync.Result(100, 100, false);
			}
		})) {
			queue.reset(first);
			queue.request(first, null, -1, true);
			assertTrue(entered.await(2, TimeUnit.SECONDS));
			queue.request(first, 80L, 1, true);
			queue.request(first, null, -1, true);
			release.countDown();
			assertTrue(again.await(2, TimeUnit.SECONDS));
			assertEquals(1, latest.get().unknown());
			queue.reset(next);
			queue.request(first, 200L, 7, true);
			queue.request(next, null, -1, true);
			assertTrue(moved.await(2, TimeUnit.SECONDS));
			assertEquals(-1, latest.get().version());
		}
	}

	@Test
	void workerSurvivesErrorsAndReportsThem() throws Exception {
		var calls = new AtomicInteger();
		var retried = new CountDownLatch(1);
		var leader = new ReplicaSync.Leader("hub", "test", 1);
		try (var queue = new ReplicaSync(new Driver() {
			public ReplicaSync.Result synchronize(ReplicaSync.Demand d) {
				if (calls.getAndIncrement() == 0)
					throw new AssertionError("simulated worker failure");
				retried.countDown();
				return new ReplicaSync.Result(1, 1, false);
			}
		})) {
			queue.reset(leader);
			assertThrows(IllegalStateException.class, () -> queue.await(false, true));
			assertEquals("AssertionError", queue.lastError);
			assertFalse(queue.lastErrorAt.isBlank());
			assertTrue(retried.await(4, TimeUnit.SECONDS));
		}
	}

	@Test
	void newTermCancelsDownloadAndLeavesQueueUsable() throws Exception {
		var started = new CountDownLatch(1);
		var cancelled = new CountDownLatch(1);
		var moved = new CountDownLatch(1);
		var ref = new AtomicReference<ReplicaSync>();
		var old = new ReplicaSync.Leader("old", "test", 1);
		var next = new ReplicaSync.Leader("next", "test", 2);
		try (var queue = new ReplicaSync(new Driver() {
			public ReplicaSync.Result synchronize(ReplicaSync.Demand d) throws Exception {
				if (d.leader() == old)
					return ref.get().download(old, () -> {
						started.countDown();
						try {
							Thread.sleep(30000);
							throw new AssertionError("Download was never cancelled");
						} finally {
							cancelled.countDown();
						}
					});
				moved.countDown();
				return new ReplicaSync.Result(1, 1, false);
			}
		})) {
			ref.set(queue);
			queue.reset(old);
			queue.request(old, null, -1, true);
			assertTrue(started.await(2, TimeUnit.SECONDS));
			queue.reset(next);
			queue.request(next, null, -1, true);
			assertTrue(cancelled.await(2, TimeUnit.SECONDS));
			assertTrue(moved.await(2, TimeUnit.SECONDS));
			assertEquals("", queue.lastError);
		}
	}

	@Test
	void burstHasATrailingSyncAndUrgentInterruptsOfflineDelay() throws Exception {
		var calls = new AtomicInteger();
		var first = new CountDownLatch(1);
		var last = new CountDownLatch(1);
		var leader = new ReplicaSync.Leader("hub", "test", 1);
		try (var queue = new ReplicaSync(new Driver() {
			public ReplicaSync.Result synchronize(ReplicaSync.Demand d) {
				calls.incrementAndGet();
				first.countDown();
				if (d.version() == 100)
					last.countDown();
				return new ReplicaSync.Result(d.version(), d.seq(), false);
			}
		})) {
			queue.reset(leader);
			queue.request(leader, 0L, 0, false);
			queue.request(leader, 0L, -1, true);
			assertFalse(first.await(80, TimeUnit.MILLISECONDS));
			queue.request(leader, 1L, 1, true);
			assertTrue(first.await(1, TimeUnit.SECONDS));
			long start = System.nanoTime();
			for (long i = 2; i <= 100; i++) {
				TimeUnit.NANOSECONDS
						.sleep(Math.max(0, TimeUnit.MILLISECONDS.toNanos(10 * (i - 1)) - (System.nanoTime() - start)));
				queue.request(leader, i, i, true);
			}
			assertTrue(last.await(2, TimeUnit.SECONDS));
			assertTrue(calls.get() <= 6, "sync count " + calls);
		}
	}
}
