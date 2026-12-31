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

import java.sql.Connection;
import java.sql.SQLException;
import java.time.Duration;
import java.time.Instant;
import java.util.Collection;
import java.util.Comparator;
import java.util.HashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.TimeUnit;

import org.jboss.logging.Logger;
import se.hirt.mcp.tigerteam.TigerTeamModel.ClusterVoter;
import se.hirt.mcp.tigerteam.TigerTeamModel.NodeHeartbeatRequest;
import se.hirt.mcp.tigerteam.TigerTeamModel.VoterInfo;

/**
 * Decides which stores elect the Hub. A store becomes a voter when it has a complete copy. It stops
 * being one after a long silence, or when the operator forgets it.
 * <p>
 * The Hub makes one change at a time. It writes the change as pending and completes it when enough
 * stores have it. Until then, an election needs a majority of the voters before the change and of
 * those after it. A Hub can also take a pending change back, because nobody relies on it yet.
 * <p>
 * The methods that change something need the write lock of the store.
 */
final class ClusterVoters {
	private static final Logger LOG = Logger.getLogger(ClusterVoters.class);

	static final String ADD = "ADD", REMOVE = "REMOVE";
	/** From this level on, a heartbeat says which version of the rows its store holds. */
	static final int CONFIRMS = 2;
	static final long HOUR_MS = Duration.ofHours(1).toMillis(), DAY_MS = Duration.ofDays(1).toMillis();

	/** The voters before and after the pending change. Without one, both are the same. */
	record Sets(Set<String> before, Set<String> after) {
		static Sets of(List<ClusterVoter> voters) {
			Set<String> before = new LinkedHashSet<>(), after = new LinkedHashSet<>();
			for (var v : voters) {
				if (!ADD.equals(v.change()))
					before.add(v.storageInstanceId());
				if (!REMOVE.equals(v.change()))
					after.add(v.storageInstanceId());
			}
			return new Sets(before, after);
		}

		boolean majority(Collection<String> stores) {
			return majority(before, stores) && majority(after, stores);
		}

		private static boolean majority(Set<String> voters, Collection<String> stores) {
			return voters.isEmpty() || voters.stream().filter(stores::contains).count() > voters.size() / 2;
		}

		/** The number of stores that a person should expect to be needed. */
		int quorum() {
			return Math.max(before.size(), after.size()) / 2 + 1;
		}
	}

	/** How long this process has been Hub without sleep, a clock jump or another network. */
	static final class Uptime {
		private final long gapMs;
		private boolean running;
		private long since, last, lastMs;

		Uptime(long gapMs) {
			this.gapMs = gapMs;
		}

		void start(long nanos, long wallMs) {
			running = true;
			since = last = nanos;
			lastMs = wallMs;
		}

		void stop() {
			running = false;
		}

		/** Must be called regularly. A long time between two calls means that the machine slept. */
		long millis(long nanos, long wallMs) {
			if (!running)
				return 0;
			// Some systems stop the first clock during sleep.
			long passed = TimeUnit.NANOSECONDS.toMillis(nanos - last), shown = wallMs - lastMs;
			if (passed > gapMs || Math.abs(shown - passed) > gapMs)
				since = nanos;
			last = nanos;
			lastMs = wallMs;
			return TimeUnit.NANOSECONDS.toMillis(nanos - since);
		}
	}

	/** The rows of this Hub that another store reported. Each epoch counts its own versions. */
	private record Held(long epoch, long version) {
	}

	/**
	 * The pending change.
	 *
	 * @param version
	 *            a store with this version of the rows also has the change
	 */
	private record Open(String storage, String change, long epoch, long version, long sinceMs) {
	}

	private final TigerTeamStore store;
	private final long leaseMs;
	private final Uptime uptime;
	private final Map<String, Held> held = new HashMap<>();
	/** When this Hub heard from each voter. The database knows it only to the hour. */
	private final Map<String, Long> seen = new HashMap<>();
	private Open open;

	ClusterVoters(TigerTeamStore store, long leaseMs) {
		this.store = store;
		this.leaseMs = leaseMs;
		uptime = new Uptime(Math.max(60000, 3 * leaseMs));
	}

	// ── The Hub's own state ────────────────────────────────────────────────

	void promoted(long nowMs) {
		held.clear();
		seen.clear();
		open = null;
		uptime.start(System.nanoTime(), nowMs);
	}

	void stopped() {
		uptime.stop();
	}

	/** Machines that were out of reach until now may be back in a moment. */
	void networkChanged() {
		if (uptime.running)
			uptime.start(System.nanoTime(), System.currentTimeMillis());
	}

	/** The list for people, with the time of the last contact. */
	List<VoterInfo> list(Connection c, long nowMs) throws SQLException {
		var live = store.liveVoterIds(c, nowMs);
		return TigerTeamStore.readVoters(c).stream().map(v -> {
			boolean own = v.storageInstanceId().equals(store.storageInstanceId());
			return new VoterInfo(v.storageInstanceId(), v.nodeId(), v.clusterUrl(),
					live.contains(v.storageInstanceId()),
					v.lastContactMs() == null ? null : Instant.ofEpochMilli(v.lastContactMs()).toString(), v.change(),
					own, !own && !confirms(v), machineKeySha256(v.machinePublicKey()), v.operatorAddresses());
		}).toList();
	}

	private static String machineKeySha256(String machinePublicKey) {
		if (machinePublicKey == null || machinePublicKey.isEmpty())
			return null;
		try {
			return TigerTeamTlsAndAuth.sha256Hex(java.util.Base64.getUrlDecoder().decode(machinePublicKey));
		} catch (IllegalArgumentException damaged) {
			return null;
		}
	}

	static boolean confirms(ClusterVoter v) {
		return v.reconcile() != null && v.reconcile() >= CONFIRMS;
	}

	private static long[] position(Connection c) throws SQLException {
		try (var st = c.createStatement();
				var rs = st.executeQuery("SELECT local_hub_epoch,state_version FROM cluster_meta WHERE id=1")) {
			if (!rs.next())
				throw new SQLException("Missing cluster metadata");
			return new long[] {rs.getLong(1), rs.getLong(2)};
		}
	}

	// ── Heartbeats ─────────────────────────────────────────────────────────

	/**
	 * Whether a store that is no voter yet has shown that its import is complete. The caller has
	 * checked the cluster ID.
	 */
	static boolean complete(Connection c, NodeHeartbeatRequest req) throws SQLException {
		if (req.reconcile() != null && req.reconcile() >= CONFIRMS)
			return !req.clusterId().isEmpty() && req.stateVersion() != null && req.epoch() == position(c)[0];
		// Later versions name the cluster only after their import. The first one cannot tell and joins as it always did.
		return req.protocolVersion() < 2 || !req.clusterId().isEmpty();
	}

	/**
	 * Notes a heartbeat. It may complete the pending change.
	 *
	 * @return whether a row changed that the other stores need
	 */
	boolean heard(Connection c, NodeHeartbeatRequest req, String storage, long nowMs) throws SQLException {
		if (req.stateVersion() != null && !req.clusterId().isEmpty())
			held.put(storage, new Held(req.epoch(), req.stateVersion()));
		seen.put(storage, nowMs);
		boolean changed = false;
		// An hour is exact enough. Every update makes all replicas load the voters again.
		try (var ps = c.prepareStatement("""
				UPDATE cluster_voters SET last_contact_ms=? WHERE storage_instance_id=?
				AND (last_contact_ms IS NULL OR last_contact_ms<=? OR last_contact_ms>?)
				""")) {
			ps.setLong(1, nowMs);
			ps.setString(2, storage);
			ps.setLong(3, nowMs - HOUR_MS);
			ps.setLong(4, nowMs + HOUR_MS);
			changed = ps.executeUpdate() > 0;
		}
		return settle(c, nowMs) || changed;
	}

	/** Makes a store a voter, unless another change is pending. Its next heartbeat tries again. */
	boolean admit(Connection c, String storage, String node, String url, Integer reconcile, long nowMs)
			throws SQLException {
		if (TigerTeamStore.readVoters(c).stream().anyMatch(v -> v.change() != null))
			return false;
		try (var ps = c.prepareStatement(
				"""
						INSERT INTO cluster_voters(storage_instance_id,node_id,cluster_url,updated_at,reconcile,pending_change,last_contact_ms)
						VALUES(?,?,?,?,?,?,?)
						""")) {
			ps.setString(1, storage);
			ps.setString(2, node);
			ps.setString(3, url);
			ps.setString(4, Instant.ofEpochMilli(nowMs).toString());
			ps.setObject(5, reconcile);
			ps.setString(6, ADD);
			ps.setLong(7, nowMs);
			ps.executeUpdate();
		}
		opened(c, storage, ADD, nowMs);
		return true;
	}

	private void opened(Connection c, String storage, String change, long nowMs) throws SQLException {
		// The caller ends this transaction with the next version. A report of the version before confirms nothing.
		long[] at = position(c);
		open = new Open(storage, change, at[0], at[1] + 1, nowMs);
	}

	// ── The pending change ─────────────────────────────────────────────────

	/** Completes the pending change or takes it back, if it is time for that. */
	private boolean settle(Connection c, long nowMs) throws SQLException {
		var voters = TigerTeamStore.readVoters(c);
		var v = voters.stream().filter(x -> x.change() != null).findFirst().orElse(null);
		if (v == null) {
			open = null;
			return false;
		}
		String id = v.storageInstanceId(), name = WorkingAlone.host(v.nodeId());
		boolean adding = ADD.equals(v.change());
		long[] at = position(c);
		// The Hub before this one may have written it. Whoever has the present rows then has it too.
		if (open == null || !open.storage().equals(id) || !open.change().equals(v.change()) || open.epoch() != at[0])
			open = new Open(id, v.change(), at[0], at[1], nowMs);
		var live = store.liveVoterIds(c, nowMs);
		// Older versions confirm nothing. With them, a store joins at once, as it always did.
		boolean older = voters.stream().anyMatch(x -> live.contains(x.storageInstanceId()) && !confirms(x)
				&& !x.storageInstanceId().equals(store.storageInstanceId()));
		if (adding && !live.contains(id)) {
			if (Math.abs(nowMs - open.sinceMs()) < 2 * leaseMs)
				return false;
			LOG.infof("%s left before it became a voter", name);
			delete(c, id);
		} else if (!adding && (older || live.contains(id))) {
			LOG.infof("%s stays a voter, %s", name,
					live.contains(id) ? "because it is back" : "because a machine with an older version came back");
			keep(c, id);
		} else if (adding && older || confirmed(voters, live)) {
			if (adding)
				keep(c, id);
			else
				remove(c, v);
			LOG.infof(adding ? "%s is a voter now" : "%s is no voter any more", name);
		} else
			return false;
		open = null;
		return true;
	}

	/**
	 * Without a majority, the stores in contact with this Hub have to be enough. Otherwise the last
	 * machine of a pair could never let go of the other one.
	 */
	private boolean confirmed(List<ClusterVoter> voters, Set<String> live) {
		Set<String> have = new LinkedHashSet<>(Set.of(store.storageInstanceId()));
		held.forEach((id, rows) -> {
			if (rows.epoch() == open.epoch() && rows.version() >= open.version())
				have.add(id);
		});
		return Sets.of(voters).majority(have) || have.containsAll(live);
	}

	private static void delete(Connection c, String storage) throws SQLException {
		try (var ps = c.prepareStatement("DELETE FROM cluster_voters WHERE storage_instance_id=?")) {
			ps.setString(1, storage);
			ps.executeUpdate();
		}
	}

	private static void keep(Connection c, String storage) throws SQLException {
		try (var ps = c.prepareStatement("UPDATE cluster_voters SET pending_change=NULL WHERE storage_instance_id=?")) {
			ps.setString(1, storage);
			ps.executeUpdate();
		}
	}

	private void remove(Connection c, ClusterVoter v) throws SQLException {
		delete(c, v.storageInstanceId());
		held.remove(v.storageInstanceId());
		seen.remove(v.storageInstanceId());
		// Otherwise the list of nodes would show it for ever.
		try (var ps = c
				.prepareStatement("DELETE FROM cluster_nodes WHERE online=0 AND (lease_storage_id=? OR node_id=?)")) {
			ps.setString(1, v.storageInstanceId());
			ps.setString(2, v.nodeId());
			ps.executeUpdate();
		}
	}

	private void beginRemoval(Connection c, ClusterVoter v, long nowMs) throws SQLException {
		try (var ps = c.prepareStatement("UPDATE cluster_voters SET pending_change=? WHERE storage_instance_id=?")) {
			ps.setString(1, REMOVE);
			ps.setString(2, v.storageInstanceId());
			ps.executeUpdate();
		}
		opened(c, v.storageInstanceId(), REMOVE, nowMs);
	}

	// ── Machines that are gone ─────────────────────────────────────────────

	/**
	 * The Hub calls this regularly.
	 *
	 * @param ttlMs
	 *            how long a voter may be silent, or zero for ever
	 * @return whether a row changed that the other stores need
	 */
	boolean sweep(Connection c, long nowMs, long nanos, long ttlMs) throws SQLException {
		boolean changed = settle(c, nowMs);
		long running = uptime.millis(nanos, nowMs);
		if (!uptime.running)
			return changed;
		// An older version kept no times. A time in the future comes from a clock that was wrong.
		try (var ps = c.prepareStatement(
				"UPDATE cluster_voters SET last_contact_ms=? WHERE last_contact_ms IS NULL OR last_contact_ms>?")) {
			ps.setLong(1, nowMs);
			ps.setLong(2, nowMs + HOUR_MS);
			changed |= ps.executeUpdate() > 0;
		}
		seen.replaceAll((id, ms) -> Math.min(ms, nowMs));
		if (changed || ttlMs <= 0 || running < HOUR_MS)
			return changed;
		var voters = TigerTeamStore.readVoters(c);
		// An older Hub would bring the voter back, and an older voter would still count it.
		if (voters.stream().anyMatch(
				v -> v.change() != null || !confirms(v) && !v.storageInstanceId().equals(store.storageInstanceId())))
			return false;
		var live = store.liveVoterIds(c, nowMs);
		var gone = voters.stream().filter(v -> !live.contains(v.storageInstanceId()) && silentSince(v) <= nowMs - ttlMs)
				.min(Comparator.comparingLong(this::silentSince)).orElse(null);
		if (gone == null)
			return false;
		LOG.infof("%s has been away since %s and stops being a voter", WorkingAlone.host(gone.nodeId()),
				Instant.ofEpochMilli(gone.lastContactMs()));
		beginRemoval(c, gone, nowMs);
		settle(c, nowMs);
		return true;
	}

	/** Never too early. The stored time does not show the contacts of the hour after it. */
	private long silentSince(ClusterVoter v) {
		Long exact = seen.get(v.storageInstanceId());
		return exact == null ? v.lastContactMs() + HOUR_MS : Math.max(exact, v.lastContactMs());
	}

	/**
	 * The operator says that a machine does not come back.
	 *
	 * @return whether other machines have to confirm this first
	 */
	boolean forget(Connection c, String storage, long nowMs) throws SQLException {
		settle(c, nowMs);
		var voters = TigerTeamStore.readVoters(c);
		var v = voters.stream().filter(x -> x.storageInstanceId().equals(storage)).findFirst()
				.orElseThrow(() -> new IllegalArgumentException("No machine of this cluster has the ID " + storage));
		String name = WorkingAlone.host(v.nodeId());
		var live = store.liveVoterIds(c, nowMs);
		if (live.contains(storage))
			throw new IllegalStateException(name + " is online. Only an offline machine can be forgotten.");
		var older = voters.stream().filter(x -> live.contains(x.storageInstanceId()) && !confirms(x)
				&& !x.storageInstanceId().equals(store.storageInstanceId())).toList();
		if (!older.isEmpty())
			throw new IllegalStateException("Update " + WorkingAlone.names(older) + " first. An older version would "
					+ "still count " + name + ".");
		if (REMOVE.equals(v.change()))
			return true;
		// A store that left before it became a voter does not need a removal.
		if (ADD.equals(v.change())) {
			delete(c, storage);
			open = null;
			return false;
		}
		voters.stream().filter(x -> x.change() != null).findFirst().ifPresent(x -> {
			throw new IllegalStateException("The voters are changing because of " + WorkingAlone.host(x.nodeId())
					+ ". Try again in a few seconds.");
		});
		LOG.infof("The operator says that %s does not come back", name);
		beginRemoval(c, v, nowMs);
		return !settle(c, nowMs);
	}
}
