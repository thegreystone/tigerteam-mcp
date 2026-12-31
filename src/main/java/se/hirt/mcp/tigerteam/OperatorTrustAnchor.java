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
import java.nio.channels.FileLock;
import java.nio.charset.StandardCharsets;
import java.nio.file.AtomicMoveNotSupportedException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.nio.file.StandardOpenOption;
import java.nio.file.attribute.PosixFilePermission;
import java.nio.file.attribute.PosixFilePermissions;
import java.security.SecureRandom;
import java.time.Instant;
import java.util.ArrayList;
import java.util.HexFormat;
import java.util.List;
import java.util.Objects;
import java.util.Set;
import java.util.concurrent.locks.ReentrantLock;

import org.jboss.logging.Logger;

import tools.jackson.databind.JsonNode;
import tools.jackson.databind.ObjectMapper;
import tools.jackson.databind.node.ArrayNode;
import tools.jackson.databind.node.ObjectNode;

import se.hirt.mcp.tigerteam.OperatorKeys.PairedOperatorKey;

/**
 * The operator root that this data directory trusts (TT-12c §2.1.2), in
 * {@code <dataDir>/trusted-operator-root.json}. It is never replicated: a Hub that sends other keys
 * cannot change which root this machine trusts. {@link #reconcile} derives the file from committed
 * key rows, and runs after every change of those rows and at every start.
 */
final class OperatorTrustAnchor {
	static final String FILE_NAME = "trusted-operator-root.json";
	static final String LOCAL_ENROLL = "local_enroll";
	static final String FIRST_IMPORT = "first_import";
	static final String SIGNED_RESET = "signed_reset";
	static final String OS_RECOVERY = "os_recovery";
	private static final int MAX_STEPS = 16;
	private static final Logger LOG = Logger.getLogger(OperatorTrustAnchor.class);
	private static final ObjectMapper JSON = new ObjectMapper();
	/** One lock per JVM: a file lock does not exclude other threads of the same process. */
	private static final ReentrantLock JVM_LOCK = new ReentrantLock();

	private OperatorTrustAnchor() {
	}

	record Root(String rootKeyId, long rootGeneration, String trustedAt, String source) {
	}

	record Pending(String rootKeyId, long rootGeneration, String previousRootKeyId, String source) {
	}

	record Ended(String rootKeyId, long rootGeneration, long endedMs, String endReason) {
	}

	/** The content of the file. An absent file reads as {@link #EMPTY}. */
	record State(String clusterId, Root current, Pending pending, List<Ended> previous) {
		static final State EMPTY = new State("", null, null, List.of());

		State {
			previous = List.copyOf(previous);
		}

		/**
		 * S-2: decided by content, so an empty file that was left behind counts as never trusted.
		 */
		boolean neverTrustedRoot() {
			return current == null && pending == null && previous.isEmpty();
		}

		/** Locked conditions 1 and 2 of §2.1.1. The third, active key rows, is in the database. */
		boolean locksWrites() {
			return current != null || pending != null && SIGNED_RESET.equals(pending.source());
		}

		State withCurrent(Root r) {
			return new State(clusterId, r, pending, previous);
		}

		State withPending(Pending p) {
			return new State(clusterId, current, p, previous);
		}

		State ended(Ended e) {
			List<Ended> list = new ArrayList<>(previous);
			list.add(e);
			return new State(clusterId, current, pending, list);
		}
	}

	/** What {@link #reconcile} found besides the new state. */
	record Outcome(State state, boolean changed, boolean keyConflict) {
	}

	/**
	 * Holds the cross-process lock, so a sibling that starts in between cannot clear a pending
	 * enrollment.
	 */
	static final class Held implements AutoCloseable {
		private final FileChannel channel;
		private final FileLock lock;

		private Held(FileChannel channel, FileLock lock) {
			this.channel = channel;
			this.lock = lock;
		}

		@Override
		public void close() {
			try {
				if (lock != null && lock.isValid())
					lock.release();
				channel.close();
			} catch (IOException e) {
				LOG.debug("Could not release the trust file lock", e);
			} finally {
				JVM_LOCK.unlock();
			}
		}
	}

	/**
	 * Takes the lock of {@code <dataDir>/trusted-operator-root.json.lock}. Re-entrant in one
	 * thread.
	 */
	static Held lock(Path dataDir) {
		JVM_LOCK.lock();
		try {
			Files.createDirectories(dataDir);
			FileChannel channel = FileChannel.open(dataDir.resolve(FILE_NAME + ".lock"), StandardOpenOption.CREATE,
					StandardOpenOption.WRITE);
			try {
				// A re-entrant call in the same thread must not lock the file twice: that throws.
				FileLock lock = JVM_LOCK.getHoldCount() > 1 ? null
						: TigerTeamTlsAndAuth.acquireCrossProcessLockWithRetry(channel);
				return new Held(channel, lock);
			} catch (IOException | RuntimeException e) {
				channel.close();
				throw e;
			}
		} catch (IOException e) {
			JVM_LOCK.unlock();
			throw new IllegalStateException("Cannot lock " + dataDir.resolve(FILE_NAME), e);
		} catch (RuntimeException e) {
			JVM_LOCK.unlock();
			throw e;
		}
	}

	static State read(Path dataDir) {
		Path file = dataDir.resolve(FILE_NAME);
		if (!Files.exists(file))
			return State.EMPTY;
		try {
			return parse(Files.readString(file, StandardCharsets.UTF_8));
		} catch (IOException | RuntimeException e) {
			// A damaged anchor must not unlock anything. Writes stay refused until the user repairs it.
			throw new IllegalStateException(file + " cannot be read (" + e.getMessage() + "). TigerTeam does not "
					+ "replace it, because that could trust another operator key. Restore it, or run "
					+ "--trust-operator-root=<key id> on purpose.", e);
		}
	}

	static State parse(String text) {
		JsonNode n = JSON.readTree(text);
		if (n == null || !n.isObject() || n.path("v").asInt(0) != 1)
			throw new IllegalStateException("unknown format");
		Root current = null;
		JsonNode c = n.get("current");
		if (c != null && !c.isNull())
			current = new Root(keyId(c), c.path("rootGeneration").asLong(0), c.path("trustedAt").asString(""),
					c.path("source").asString(""));
		Pending pending = null;
		JsonNode p = n.get("pending");
		if (p != null && !p.isNull())
			pending = new Pending(keyId(p), p.path("rootGeneration").asLong(0),
					p.path("previousRootKeyId").asString(""), p.path("source").asString(""));
		List<Ended> previous = new ArrayList<>();
		for (JsonNode e : n.path("previous"))
			previous.add(new Ended(keyId(e), e.path("rootGeneration").asLong(0), e.path("endedMs").asLong(0),
					e.path("endReason").asString("")));
		return new State(n.path("clusterId").asString(""), current, pending, previous);
	}

	private static String keyId(JsonNode n) {
		String id = n.path("rootKeyId").asString("");
		if (!OperatorProofs.isKeyId(id))
			throw new IllegalStateException("rootKeyId is not a key ID");
		return id;
	}

	static String format(State s) {
		ObjectNode n = JSON.createObjectNode();
		n.put("v", 1);
		n.put("clusterId", s.clusterId());
		if (s.current() == null)
			n.putNull("current");
		else {
			ObjectNode c = n.putObject("current");
			c.put("rootKeyId", s.current().rootKeyId());
			c.put("rootGeneration", s.current().rootGeneration());
			c.put("trustedAt", s.current().trustedAt());
			c.put("source", s.current().source());
		}
		if (s.pending() == null)
			n.putNull("pending");
		else {
			ObjectNode p = n.putObject("pending");
			p.put("rootKeyId", s.pending().rootKeyId());
			p.put("rootGeneration", s.pending().rootGeneration());
			if (SIGNED_RESET.equals(s.pending().source()))
				p.put("previousRootKeyId", s.pending().previousRootKeyId());
			p.put("source", s.pending().source());
		}
		ArrayNode prev = n.putArray("previous");
		for (Ended e : s.previous()) {
			ObjectNode o = prev.addObject();
			o.put("rootKeyId", e.rootKeyId());
			o.put("rootGeneration", e.rootGeneration());
			o.put("endedMs", e.endedMs());
			o.put("endReason", e.endReason());
		}
		return JSON.writerWithDefaultPrettyPrinter().writeValueAsString(n) + "\n";
	}

	/** Atomically replaces the file. The caller holds {@link #lock}. */
	static void write(Path dataDir, State s) {
		if (!JVM_LOCK.isHeldByCurrentThread())
			throw new IllegalStateException("The trust file is written only under its lock");
		Path file = dataDir.resolve(FILE_NAME);
		byte[] suffix = new byte[6];
		new SecureRandom().nextBytes(suffix);
		Path tmp = dataDir.resolve(".tmp-trusted-operator-root-" + HexFormat.of().formatHex(suffix) + ".json");
		try {
			try {
				if (dataDir.getFileSystem().supportedFileAttributeViews().contains("posix"))
					Files.createFile(tmp, PosixFilePermissions
							.asFileAttribute(Set.of(PosixFilePermission.OWNER_READ, PosixFilePermission.OWNER_WRITE)));
				else
					Files.createFile(tmp);
				if (!TigerTeamTlsAndAuth.restrictToOwnerOnly(tmp))
					LOG.warnf("Cannot limit %s to its owner on this file system. Protect the data directory instead.",
							file);
				Files.writeString(tmp, format(s), StandardCharsets.UTF_8, StandardOpenOption.TRUNCATE_EXISTING,
						StandardOpenOption.WRITE, StandardOpenOption.SYNC);
				try {
					Files.move(tmp, file, StandardCopyOption.ATOMIC_MOVE, StandardCopyOption.REPLACE_EXISTING);
				} catch (AtomicMoveNotSupportedException e) {
					Files.move(tmp, file, StandardCopyOption.REPLACE_EXISTING);
				}
			} finally {
				Files.deleteIfExists(tmp);
			}
		} catch (IOException e) {
			throw new IllegalStateException("Cannot write " + file, e);
		}
		TigerTeamTlsAndAuth.restrictToOwnerOnly(file);
	}

	/**
	 * Brings the trust file in line with the committed key rows (§2.1.2 steps 1–4), until nothing
	 * changes. Runs under the lock; the caller writes the result and raises the local schema when a
	 * root is trusted (steps 5 and 6, see {@link #reconcileFile}).
	 */
	static Outcome reconcile(State start, List<PairedOperatorKey> rows, String clusterId, long nowMs) {
		OperatorKeyChain.Lookup keys = OperatorKeyChain.lookup(rows);
		State s = start;
		if (s.clusterId().isEmpty())
			s = new State(clusterId, s.current(), s.pending(), s.previous());
		boolean conflict = false;
		for (int step = 0; step < MAX_STEPS; step++) {
			State before = s;
			// 1. A local enrollment either reached the database or did not happen.
			if (s.pending() != null && LOCAL_ENROLL.equals(s.pending().source())) {
				PairedOperatorKey row = keys.find(s.pending().rootKeyId());
				if (row != null && row.isRoot() && row.rootGeneration() == s.pending().rootGeneration()
						&& OperatorKeyChain.isValidRoot(row, clusterId))
					s = s.withCurrent(new Root(row.keyId(), row.rootGeneration(),
							Instant.ofEpochMilli(nowMs).toString(), LOCAL_ENROLL)).withPending(null);
				else
					s = s.withPending(null);
			}
			// 2. A valid signed reset of the current root ends it and announces its successor.
			if (s.current() != null && s.pending() == null) {
				PairedOperatorKey cur = keys.find(s.current().rootKeyId());
				OperatorKeyChain.Reset reset = cur == null ? null : OperatorKeyChain.validReset(cur, keys, clusterId);
				if (reset != null) {
					// V-2: the generation comes from the verified row, never from this file.
					String outgoingId = s.current().rootKeyId();
					long outgoingGen = cur.rootGeneration();
					s = s.ended(new Ended(outgoingId, outgoingGen, reset.ts(), SIGNED_RESET)).withCurrent(null)
							.withPending(new Pending(reset.nextRootKeyId(), outgoingGen + 1, outgoingId, SIGNED_RESET));
				}
			}
			// 3. The announced successor is trusted only if it names the outgoing root and the next generation.
			if (s.pending() != null && SIGNED_RESET.equals(s.pending().source())) {
				Pending p = s.pending();
				Ended last = lastSignedReset(s);
				boolean prevMatches = last != null && last.rootKeyId().equals(p.previousRootKeyId());
				PairedOperatorKey next = keys.find(p.rootKeyId());
				if (prevMatches && OperatorKeyChain.isValidResetSuccessor(next, p.rootKeyId(), p.previousRootKeyId(),
						p.rootGeneration(), clusterId))
					s = s.withCurrent(new Root(next.keyId(), next.rootGeneration(),
							Instant.ofEpochMilli(nowMs).toString(), SIGNED_RESET)).withPending(null);
				else if (s.equals(before))
					break;
			}
			// 4. A machine that never trusted a root takes the cluster's root, but only if there is exactly one.
			if (s.neverTrustedRoot()) {
				List<PairedOperatorKey> roots = new ArrayList<>();
				for (PairedOperatorKey k : rows)
					if (k.active() && k.isRoot() && OperatorKeyChain.isValidRoot(k, clusterId))
						roots.add(k);
				if (roots.size() == 1) {
					PairedOperatorKey r = roots.get(0);
					s = s.withCurrent(new Root(r.keyId(), r.rootGeneration(), Instant.ofEpochMilli(nowMs).toString(),
							FIRST_IMPORT));
				} else if (roots.size() > 1)
					conflict = true;
			}
			if (s.equals(before))
				break;
		}
		// Filling in the cluster ID alone is no change: a machine without a root keeps no file.
		boolean changed = !Objects.equals(s.current(), start.current()) || !Objects.equals(s.pending(), start.pending())
				|| !s.previous().equals(start.previous());
		return new Outcome(s, changed, conflict);
	}

	private static Ended lastSignedReset(State s) {
		for (int i = s.previous().size() - 1; i >= 0; i--)
			if (SIGNED_RESET.equals(s.previous().get(i).endReason()))
				return s.previous().get(i);
		return null;
	}

	/**
	 * Reads the rows a reconciliation needs, and raises the local schema when a root is trusted.
	 */
	interface Store {
		List<PairedOperatorKey> operatorKeys();

		/** R-5: a 0.7.0 binary must no longer open this data directory. */
		void requireReaderSchema3();
	}

	/**
	 * Steps 1–6 of §2.1.2: locks, reads the file, reconciles it with the committed rows, raises the
	 * local schema if a root is trusted and writes the file if it changed.
	 */
	static Outcome reconcileFile(Path dataDir, Store store, String clusterId, long nowMs) {
		try (Held held = lock(dataDir)) {
			State start = read(dataDir);
			if (!start.clusterId().isEmpty() && !Objects.equals(start.clusterId(), clusterId))
				throw new IllegalStateException(dataDir.resolve(FILE_NAME) + " belongs to cluster " + start.clusterId()
						+ ", but this data directory is in cluster " + clusterId);
			Outcome out = reconcile(start, store.operatorKeys(), clusterId, nowMs);
			if (out.state().current() != null)
				store.requireReaderSchema3();
			if (out.changed())
				write(dataDir, out.state());
			return out;
		}
	}
}
