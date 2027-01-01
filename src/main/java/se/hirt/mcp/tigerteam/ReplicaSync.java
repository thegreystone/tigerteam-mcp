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

import java.io.IOException;
import java.nio.channels.FileChannel;
import java.nio.channels.OverlappingFileLockException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Set;
import java.util.concurrent.Callable;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.FutureTask;
import java.util.concurrent.TimeUnit;

import org.jboss.logging.Logger;

/** A single consumer. The monitor protects demand only, never I/O or the election lock. */
final class ReplicaSync implements AutoCloseable {
	private static final Logger LOG = Logger.getLogger(ReplicaSync.class);

	record Leader(String node, String url, long epoch) {
	}

	record Demand(Leader leader, long version, long seq, long unknown, boolean maintenance) {
	}

	record Result(long version, long seq, boolean legacy, boolean synced) {
		Result(long version, long seq, boolean legacy) {
			this(version, seq, legacy, true);
		}
	}

	interface Driver {
		Result synchronize(Demand demand) throws Exception;

		boolean inspect(Leader leader);
	}

	private final Driver driver;
	private final long periodicMs;
	private final Thread worker;
	private volatile Leader leader;
	private FutureTask<?> download;
	private long nextWarning;
	volatile String lastError = "", lastErrorAt = "";
	private final List<CompletableFuture<Void>> waiting = new ArrayList<>();
	private boolean closed, running, maintenance, legacy;
	private long version = -1, seq = -1, unknown, lastStart, lastSuccess, nextCheck, due, backoffUntil, delay;

	private static long now() {
		return TimeUnit.NANOSECONDS.toMillis(System.nanoTime());
	}

	ReplicaSync(Driver driver) {
		this(driver, 60000);
	}

	ReplicaSync(Driver driver, long periodicMs) {
		this.periodicMs = periodicMs;
		this.driver = driver;
		worker = new Thread(this::loop, "tigerteam-replica-sync");
		worker.setDaemon(true);
	}

	synchronized void reset(Leader next) {
		leader = next;
		if (download != null)
			download.cancel(true);
		waiting.forEach(f -> f.cancel(false));
		waiting.clear();
		version = seq = -1;
		unknown = lastSuccess = lastStart = nextCheck = due = backoffUntil = delay = 0;
		legacy = maintenance = running = false;
		if (next != null && !closed && worker.getState() == Thread.State.NEW)
			worker.start();
		notifyAll();
	}

	Leader leader() {
		return leader;
	}

	/** Whether this process copies rows from a Hub right now. */
	synchronized boolean importing() {
		return running || download != null;
	}

	// Only the HTTP exchange and decoding are cancellable. The queue worker owns
	// installation and checks the term again before touching the database.
	<T> T download(Leader expected, Callable<T> request) throws Exception {
		var task = new FutureTask<>(request);
		synchronized (this) {
			if (closed || expected != leader)
				throw new IOException("Leader changed before download");
			download = task;
		}
		try {
			Thread.startVirtualThread(task);
			return task.get();
		} catch (ExecutionException e) {
			if (e.getCause() instanceof Exception cause)
				throw cause;
			throw (Error) e.getCause();
		} finally {
			synchronized (this) {
				download = null;
			}
		}
	}

	private void failed(Leader expected, Throwable error) {
		if (expected != leader || leader == null)
			return;
		lastError = error.getClass().getSimpleName();
		lastErrorAt = Instant.now().toString();
		long time = now();
		if (nextWarning == 0 || time >= nextWarning) {
			nextWarning = time + 60000;
			LOG.warn("Replica synchronization failed, retrying", error);
		}
	}

	private boolean pending() {
		return version >= 0 || seq >= 0 || unknown != 0 || maintenance;
	}

	synchronized void request(Leader expected, Long target, long eventSeq, boolean urgent) {
		if (closed || expected == null || expected != leader)
			return;
		long at = now() + (urgent ? 0 : 2000);
		boolean newer = (target == null && eventSeq < 0) || (target != null && target > version) || eventSeq > seq;
		if (!pending() || (newer && at < due))
			due = at;
		if (target != null && target >= 0)
			version = Math.max(version, target);
		else if (eventSeq < 0)
			unknown++;
		if (eventSeq >= 0)
			seq = Math.max(seq, eventSeq);
		notifyAll();
	}

	void await(boolean connected, boolean strict) {
		await(connected, strict, null, 40);
	}

	void beforeWait(boolean connected, int seconds) {
		await(connected, false, null, Math.max(1, Math.min(4, seconds)));
	}

	void awaitRegistration(Leader expected) {
		await(false, false, expected, 40);
	}

	private void await(boolean connected, boolean strict, Leader registration, int timeout) {
		var done = new CompletableFuture<Void>();
		synchronized (this) {
			if (closed || leader == null || Thread.currentThread() == worker)
				return;
			if (registration != null) {
				if (leader != registration)
					return;
				// A first heartbeat may have just changed the quorum. Skip only the spacing
				// after the initial snapshot, retaining the single worker and failure backoff.
				lastStart = 0;
			}
			if (connected && !pending() && !running && lastSuccess != 0 && now() - lastSuccess < 5000)
				return;
			waiting.add(done);
			request(leader, null, -1, true);
		}
		try {
			done.get(timeout, TimeUnit.SECONDS);
		} catch (InterruptedException interrupted) {
			Thread.currentThread().interrupt();
		} catch (java.util.concurrent.CancellationException ignored) {
			// A new leader owns its own initial sync.
		} catch (Exception e) {
			if (strict) {
				if (e.getCause() instanceof IllegalStateException failure)
					throw failure;
				throw new IllegalStateException("Initial snapshot sync failed", e);
			}
		} finally {
			synchronized (this) {
				waiting.remove(done);
			}
		}
	}

	private void loop() {
		try {
			while (true) {
				Demand demand;
				List<CompletableFuture<Void>> waiters;
				synchronized (this) {
					if (closed)
						return;
					if (leader == null) {
						wait();
						continue;
					}
					long time = now();
					if (!pending() && time >= nextCheck) {
						nextCheck = time + 500;
						demand = new Demand(leader, -1, -1, 0, false);
						waiters = null;
					} else {
						long start = Math.max(due, backoffUntil);
						if (lastStart != 0)
							start = Math.max(start, lastStart + (legacy ? 2000 : 250));
						if (!pending() || time < start) {
							wait(Math.max(1, pending() ? start - time : nextCheck - time));
							continue;
						}
						lastStart = time;
						running = true;
						demand = new Demand(leader, version, seq, unknown, maintenance);
						maintenance = false;
						waiters = List.copyOf(waiting);
						waiting.clear();
					}
				}
				if (waiters == null) {
					try {
						boolean repair = driver.inspect(demand.leader());
						synchronized (this) {
							if (demand.leader() == leader && !pending()) {
								if (lastSuccess != 0 && now() - lastSuccess >= periodicMs)
									request(leader, null, -1, true);
								else if (repair) {
									maintenance = true;
									due = now();
								}
							}
						}
					} catch (Throwable e) {
						failed(demand.leader(), e);
					}
					continue;
				}
				Result result = null;
				Throwable failure = null;
				try {
					result = driver.synchronize(demand);
				} catch (Throwable e) {
					failure = e;
					failed(demand.leader(), e);
				}
				synchronized (this) {
					if (leader != demand.leader()) {
						waiters.forEach(f -> f.cancel(false));
						continue;
					}
					running = false;
					if (result != null) {
						if (result.synced()) {
							legacy = result.legacy();
							lastSuccess = now();
						}
						unknown -= demand.unknown();
						if (version <= result.version())
							version = -1;
						if (seq <= result.seq())
							seq = -1;
					}
					if (result == null || demand.version() > result.version() || demand.seq() > result.seq()) {
						maintenance |= demand.maintenance();
						delay = Math.min(15000, Math.max(1000, delay * 2));
						backoffUntil = now() + delay;
					} else
						delay = backoffUntil = 0;
				}
				for (var f : waiters) {
					if (failure == null)
						f.complete(null);
					else
						f.completeExceptionally(failure);
				}
			}
		} catch (InterruptedException stopped) {
			Thread.currentThread().interrupt();
		}
	}

	@Override
	public synchronized void close() {
		closed = true;
		reset(null);
		worker.interrupt();
	}

	// On POSIX, closing a second descriptor for a locked inode can release the first lock.
	private static final Set<Path> OWNED = ConcurrentHashMap.newKeySet();

	interface Work<T> {
		T run(Path retry) throws Exception;
	}

	static <T> T withLock(Path directory, Work<T> work) throws Exception {
		return withLock(directory, "replica-sync", work);
	}

	/** Null without a call if another process, or another thread, holds this lock of the store. */
	static <T> T withLock(Path directory, String name, Work<T> work) throws Exception {
		Path lock = directory.toRealPath().resolve(name + ".lock");
		if (!OWNED.add(lock))
			return null;
		try (var file = FileChannel.open(lock, StandardOpenOption.CREATE, StandardOpenOption.WRITE);
				var held = file.tryLock()) {
			return held == null ? null : work.run(directory.resolve(name + ".retry"));
		} catch (OverlappingFileLockException busy) {
			return null;
		} finally {
			OWNED.remove(lock);
		}
	}

	// Only the lock owner reads or writes the sidecar. A missing, corrupt or future time is due.
	record Attempts(long backup, long repair) {
		static Attempts read(Path path) throws IOException {
			if (!Files.exists(path))
				return new Attempts(0, 0);
			try {
				var lines = Files.readAllLines(path);
				return new Attempts(Long.parseLong(lines.get(0)), lines.size() > 1 ? Long.parseLong(lines.get(1)) : 0);
			} catch (NumberFormatException | IndexOutOfBoundsException invalid) {
				return new Attempts(0, 0);
			}
		}

		boolean canBackup(long now) {
			return now < backup || now - backup >= 30000;
		}

		boolean canRepair(long now) {
			return now < repair || now - repair >= 2000;
		}

		void save(Path path) throws IOException {
			Files.writeString(path, backup + "\n" + repair + "\n");
		}
	}
}
