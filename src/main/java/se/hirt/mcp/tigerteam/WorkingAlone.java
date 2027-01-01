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
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.BooleanSupplier;

import se.hirt.mcp.tigerteam.TigerTeamModel.ClusterMode;
import se.hirt.mcp.tigerteam.TigerTeamModel.ClusterVoter;
import se.hirt.mcp.tigerteam.TigerTeamModel.HistorySide;
import se.hirt.mcp.tigerteam.TigerTeamModel.HubHealth;

/**
 * Decides when a store may serve without a majority, so that a laptop stays usable away from the
 * other machines. The price is a second history, which {@link ClusterMerge} brings together later.
 * So it happens only when somebody needs a Hub, and only after a search for one.
 */
final class WorkingAlone {
	/** How long a refusal to serve lasts after the last signed request of a store. */
	private static final long CONTACT_NANOS = TimeUnit.SECONDS.toNanos(90);
	private static final long DEMAND_NANOS = TimeUnit.SECONDS.toNanos(60);
	private static final long SLEEP_NANOS = TimeUnit.SECONDS.toNanos(10);
	private static final long RETRY_NANOS = TimeUnit.SECONDS.toNanos(2);
	/** The Hub is asked every two seconds. An advert in this time may be from before its loss. */
	private static final long LOSS_MS = 3000;

	/**
	 * Waiting times in milliseconds. No search time means that a store never serves alone.
	 *
	 * @param search
	 *            the normal time without an answer from a Hub
	 * @param goodbye
	 *            if the Hub said goodbye and knew of no other store
	 * @param advert
	 *            if an unsigned advert says that another store is there
	 * @param call
	 *            how long a call waits for a Hub
	 */
	record Limits(long search, long goodbye, long advert, long call) {
		static Limits of(TigerTeamConfig config) {
			return new Limits(1000L * config.aloneWaitSeconds(), 1000L * config.aloneGoodbyeWaitSeconds(),
					1000L * config.aloneAdvertWaitSeconds(), 1000L * config.aloneCallWaitSeconds());
		}
	}

	/** A store whose signed request arrived here, but that does not answer at its address. */
	private record Contact(String node, String url, HistorySide side, long atNanos) {
	}

	/**
	 * A call waits three seconds even then, because a Hub or a repaired network may still show up.
	 */
	private static final int BARRIER_CHECKS = 60;

	private final TigerTeamClusterService node;
	private final TigerTeamStore store;
	private volatile Limits limits;
	private final Map<String, Contact> contacts = new ConcurrentHashMap<>();
	private final AtomicInteger waitingCalls = new AtomicInteger();
	private final AtomicBoolean busy = new AtomicBoolean();
	private volatile long since, sinceMs, lastTick, lastTickMs, lastAttempt;
	private volatile Long demandAt;
	private volatile String goodbyeFrom = "", notice = "", problem = "";
	private volatile int lastLive = Integer.MAX_VALUE;

	WorkingAlone(TigerTeamClusterService node, TigerTeamStore store, Limits limits) {
		this.node = node;
		this.store = store;
		this.limits = limits;
		lastTick = System.nanoTime();
		lastTickMs = System.currentTimeMillis();
		lastAttempt = lastTick - RETRY_NANOS;
		restart();
	}

	void setLimits(Limits limits) {
		this.limits = limits;
	}

	// ── What happened ──────────────────────────────────────────────────────

	/** Another interface or a wake-up can bring a Hub back into reach. */
	void restart() {
		sinceMs = System.currentTimeMillis();
		since = System.nanoTime();
	}

	void hubAnswered(HubHealth hub) {
		restart();
		notice = "";
		if (hub != null && hub.reconcile() != null && hub.reconcile().live() != null)
			lastLive = hub.reconcile().live();
	}

	void goodbye(String hub) {
		goodbyeFrom = hub;
	}

	/** Somebody here needs a Hub, or a machine that must not serve itself asks for one. */
	void demand() {
		demandAt = System.nanoTime();
	}

	/**
	 * @param side
	 *            its history, counted against this one, or null
	 */
	void unreachable(String storage, String name, String url, HistorySide side) {
		if (contacts.size() > 256)
			contacts.values().removeIf(c -> !live(c));
		contacts.compute(storage, (id, old) -> new Contact(name, url,
				side != null || old == null || !live(old) ? side : old.side(), System.nanoTime()));
	}

	void reached(String storage) {
		contacts.remove(storage);
	}

	/** What the last attempt found. */
	void report(String text) {
		problem = text;
	}

	private static boolean live(Contact c) {
		return System.nanoTime() - c.atNanos() < CONTACT_NANOS;
	}

	// ── The decision ───────────────────────────────────────────────────────

	void tick() {
		long now = System.nanoTime(), wall = System.currentTimeMillis();
		// Some systems stop the first clock during sleep.
		boolean slept = Math.max(now - lastTick, TimeUnit.MILLISECONDS.toNanos(wall - lastTickMs)) > SLEEP_NANOS;
		lastTick = now;
		lastTickMs = wall;
		if (slept)
			restart();
		if (node.serving() || limits.search() <= 0) {
			notice = "";
			return;
		}
		// An attempt can take longer than the time to the next tick.
		if (!busy.compareAndSet(false, true))
			return;
		try {
			notice = attempt();
		} finally {
			busy.set(false);
		}
	}

	private String attempt() {
		// Its result can change everything below.
		node.awaitRunningVote();
		long waited = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - since);
		if (waited < Math.min(LOSS_MS, Math.min(limits.goodbye(), limits.search())))
			return "";
		if (node.withoutLanPort())
			// Only the process that has the port can become Hub. It waits and searches itself.
			return needed() ? node.askPortHolder() : "";
		String barrier = barrier();
		if (barrier != null)
			return barrier;
		long left = limit() - waited;
		if (left > 0)
			return "Looking for other machines. This one can work alone in " + (left + 999) / 1000 + " s.";
		if (!needed())
			return "No Hub is running. This machine starts one when somebody uses it.";
		if (System.nanoTime() - lastAttempt < RETRY_NANOS)
			return notice;
		long start = System.nanoTime();
		problem = "";
		// Without a turn, the next tick tries again.
		if (node.serveAlone())
			lastAttempt = start;
		return node.serving() ? "" : problem.isEmpty() ? notice : problem;
	}

	private long limit() {
		if (node.silentStoreHeardSince(sinceMs + LOSS_MS))
			return Math.max(limits.search(), limits.advert());
		// The Hub counts itself and this store.
		return !goodbyeFrom.isEmpty() && goodbyeFrom.equals(node.leaderNode()) && lastLive <= 2
				? Math.min(limits.search(), limits.goodbye()) : limits.search();
	}

	boolean needed() {
		Long asked = demandAt;
		return waitingCalls.get() > 0 || asked != null && System.nanoTime() - asked < DEMAND_NANOS
				|| node.hasLocalSessions();
	}

	/** What prevents this store from serving alone, however long it waits, or null. */
	String barrier() {
		var voters = store.listClusterVoters();
		String own = store.storageInstanceId();
		if (node.reconcileSupport() == null || voters.stream().noneMatch(v -> own.equals(v.storageInstanceId())))
			return "This store has no vote in its cluster yet.";
		if (!store.readPersistedReplicaState().hasDurableVerifiedState())
			return "This store has no complete copy of the channels yet.";
		// An older version follows the higher epoch and replaces a longer history without a copy.
		var older = voters.stream().filter(v -> !own.equals(v.storageInstanceId()) && v.reconcile() == null).toList();
		if (!older.isEmpty())
			return "To work alone, this machine needs the new version on all others. Update " + names(older) + ".";
		for (var entry : contacts.entrySet()) {
			Contact c = entry.getValue();
			if (!live(c)) {
				contacts.remove(entry.getKey(), c);
				continue;
			}
			String where = host(c.node()) + " (" + c.url() + ")";
			if (c.side() != null && c.side().mode() == ClusterMode.HUB && Boolean.TRUE.equals(c.side().majority()))
				return "The Hub " + where + " is running, but this machine cannot reach it. Check its firewall.";
			if (c.side() == null || !comesFirst(c.side()))
				return where + " has changes that may be missing here, but this machine cannot reach it. "
						+ "Check its firewall.";
		}
		return null;
	}

	/**
	 * Only one of two such stores can say yes. If nothing is missing here, both histories are kept.
	 */
	private boolean comesFirst(HistorySide other) {
		return Long.valueOf(0).equals(other.changes())
				|| other.changes() != null && ClusterMerge.continues(node.historyAgainst(other), other);
	}

	// ── Calls and wording ──────────────────────────────────────────────────

	/** A waiting call also tells that a Hub is needed. Only for threads that may block. */
	boolean awaitHub(BooleanSupplier found) throws InterruptedException {
		if (limits.search() <= 0 || limits.call() <= 0)
			return false;
		waitingCalls.incrementAndGet();
		try {
			long start = System.nanoTime();
			for (int i = 0; !node.stopping(); i++) {
				if (found.getAsBoolean())
					return true;
				if (TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - start) >= limits.call()
						|| i % 20 == 0 && i >= BARRIER_CHECKS && !node.withoutLanPort() && barrier() != null)
					return false;
				Thread.sleep(50);
			}
			return false;
		} finally {
			waitingCalls.decrementAndGet();
		}
	}

	String notice() {
		return notice;
	}

	/** This is normal life for a laptop, not an error. */
	static String without(List<ClusterVoter> away, boolean alone) {
		return (alone ? "Working alone" : "Working without a majority") + ". Changes will sync when " + names(away)
				+ (away.size() == 1 ? " is back." : " are back.");
	}

	static String names(List<ClusterVoter> voters) {
		var names = voters.stream().map(v -> host(v.nodeId())).distinct().toList();
		int last = names.size() - 1;
		return last < 1 ? String.join("", names)
				: String.join(", ", names.subList(0, last)) + " and " + names.get(last);
	}

	/** Node names end with a random part that says nothing to people. */
	static String host(String node) {
		return node.replaceFirst("-[0-9a-f]{8}$", "");
	}
}
