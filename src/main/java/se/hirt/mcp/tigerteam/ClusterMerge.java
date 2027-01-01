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
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ThreadLocalRandom;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;

import org.jboss.logging.Logger;
import se.hirt.mcp.tigerteam.TigerTeamModel.ClusterMode;
import se.hirt.mcp.tigerteam.TigerTeamModel.ClusterVoter;
import se.hirt.mcp.tigerteam.TigerTeamModel.HistorySide;
import se.hirt.mcp.tigerteam.TigerTeamModel.HubHealth;
import se.hirt.mcp.tigerteam.TigerTeamModel.MergeBallot;
import se.hirt.mcp.tigerteam.TigerTeamModel.MergePermission;
import se.hirt.mcp.tigerteam.TigerTeamModel.ReconcileReply;
import se.hirt.mcp.tigerteam.TigerTeamModel.ReconcileRequest;
import se.hirt.mcp.tigerteam.TigerTeamModel.TaskStamp;
import se.hirt.mcp.tigerteam.TigerTeamModel.VoteRequest;
import se.hirt.mcp.tigerteam.TigerTeamModel.VoteResponse;

/**
 * Brings two histories of one cluster under one Hub. The two sides are Hubs that meet, or a Hub and
 * a store that comes back with an epoch too high to import from it.
 * <p>
 * The side whose history continues leads one round: it collects votes for an epoch above everything
 * that either side has seen, and starts that epoch without a break in service. The other side
 * agrees, holds changes back for a moment, and gives up its role only after the first one's health
 * answer proves the new epoch. If anything fails before that, both continue as before and try
 * again.
 */
final class ClusterMerge {
	private static final Logger LOG = Logger.getLogger(ClusterMerge.class);

	/**
	 * What a store supports. 1: these rounds. 2: it also understands a pending change of the voters
	 * and reports the version of the rows it holds, see {@link ClusterVoters}. 3: as Hub, it also
	 * takes over the messages and documents of a history that gave way, see {@link CarryOver}. 4:
	 * and its tasks, see {@link CarriedTasks}. 5: it reports its machine key and operator addresses
	 * in heartbeats, see {@link MachineIdentityKey}. 6: it replicates the operator's paired keys
	 * and checks signed operator requests, see {@link OperatorKeys}. Any value is enough for a
	 * round.
	 */
	static final int SUPPORT = ClusterMerge.PAIRED_OPERATOR_KEYS;
	/** See {@link #SUPPORT}. */
	static final int OPERATOR_KEYS = 5;
	/** See {@link #SUPPORT}. */
	static final int PAIRED_OPERATOR_KEYS = 6;
	static final String PATH = "/api/cluster/reconcile";
	static final String EXCHANGE = "EXCHANGE", PREPARE = "PREPARE", YIELD = "YIELD", GRANT = "GRANT", HINT = "HINT";
	/**
	 * The winner asks once more before it starts the epoch: does the consent still count, and who
	 * is in reach?
	 */
	static final String LOOK = "LOOK";
	/** What a store holds, for one that cannot reach it. With NEEDED, it also asks for a Hub. */
	static final String CONTACT = "CONTACT", NEEDED = "NEEDED";
	/** A Spoke saved changes of its own and asks its Hub to tell the channels. */
	static final String SAVED = "SAVED";
	/** A voter that follows a Hub outside the round. It belongs to neither side. */
	static final String OTHER_HUB = "OTHER_HUB";
	private static final String NO_ROUND = "NO_ROUND";
	static final String BUSY = "BUSY", LATER = "a later round has begun",
			UNREADABLE = "the database cannot be read at the moment", TOO_LONG = "the vote took too long",
			OTHER_VOTERS = "the voters changed during the vote";
	private static final long ROUND_NANOS = TimeUnit.SECONDS.toNanos(5);
	private static final long PROOF_NANOS = TimeUnit.MILLISECONDS.toNanos(6500);
	private static final long FIRST_PAUSE_MS = 2000, LONGEST_PAUSE_MS = 60000;
	/** An advert is not signed. So it can only raise the epoch a little, and not often. */
	private static final long ADVERT_STEP = 100, ADVERT_PAUSE_NANOS = TimeUnit.MINUTES.toNanos(10);

	private final TigerTeamClusterService node;
	private final TigerTeamStore store;
	private final AtomicBoolean meeting = new AtomicBoolean();
	private final Map<String, Pause> pauses = new ConcurrentHashMap<>();
	private volatile Leading leading;
	private volatile Following following;
	private volatile MergePermission committed;
	private volatile String notice = "";
	private final Map<String, String> savedOlder = new ConcurrentHashMap<>();
	// The highest epoch that ended a round here. The next round goes above it, even if only the other side
	// can reach the store that named it.
	private volatile long laterEpoch;
	private Long lastAdvertStep;

	/** A store that answers now and does not serve as Hub itself. */
	record Near(ClusterVoter voter, HubHealth health) {
	}

	private record Pause(long untilNanos, long nextMs) {
	}

	/** The round that this store leads. */
	private static final class Leading {
		private final MergePermission round;
		private final HistorySide mine, other;
		/** Where the other side answers. Null if only the other side can call. */
		private final String otherUrl;
		private final List<Near> near;
		// An older version cannot agree, so its vote does not count.
		private final boolean older;
		private final long since = System.nanoTime();
		// The leader may take longer than the others wait. Its own checks end the round then.
		private volatile boolean voting;

		private Leading(MergePermission round, HistorySide mine, HistorySide other, String otherUrl, List<Near> near,
				boolean older) {
			this.older = older;
			this.otherUrl = otherUrl;
			this.round = round;
			this.mine = mine;
			this.other = other;
			this.near = near;
		}

		private boolean live() {
			return voting || System.nanoTime() - since < ROUND_NANOS;
		}
	}

	/** The round after which this store follows the other side. */
	private static final class Following {
		private final MergePermission round;
		private final long since = System.nanoTime();
		private volatile boolean permitted;
		/**
		 * This store is becoming a Spoke of the winner. No other round can replace this one any
		 * more.
		 */
		private boolean taken;
		/** The Hub of this store when the round began. That is this node itself if it serves. */
		private final String leader;

		private Following(MergePermission round, String leader) {
			this.round = round;
			this.leader = leader;
		}

		private long left() {
			return ROUND_NANOS - (System.nanoTime() - since);
		}
	}

	ClusterMerge(TigerTeamClusterService node, TigerTeamStore store) {
		this.node = node;
		this.store = store;
	}

	// ── What others see ────────────────────────────────────────────────────

	/** The round that the leader may finish now, for the health answer. */
	MergePermission permission() {
		var f = following;
		return f != null && f.permitted && f.left() > 0 ? f.round : null;
	}

	/** The round that started {@code epoch}, or null. */
	String startedBy(long epoch) {
		var round = committed;
		return round != null && round.targetEpoch() == epoch ? round.roundId() : null;
	}

	/** Why two histories are still apart, or an empty string. */
	String notice() {
		return notice;
	}

	void settled() {
		notice = "";
		pauses.clear();
	}

	// ── Changes wait while a round is being decided ────────────────────────

	boolean holding() {
		var f = following;
		return f != null && f.left() > 0;
	}

	/**
	 * A change made in these seconds could otherwise reach only the side that is about to give way.
	 */
	void awaitOutcome() {
		if (!holding())
			return;
		synchronized (this) {
			var f = following;
			try {
				while (f != null && f == following && f.left() > 0)
					TimeUnit.NANOSECONDS.timedWait(this, f.left());
			} catch (InterruptedException e) {
				Thread.currentThread().interrupt();
			}
		}
	}

	/** A round with a higher epoch replaces an earlier one, also while its proof is on the way. */
	private synchronized boolean current(Following f) {
		return following == f;
	}

	/**
	 * The last check before this store follows. A later consent either came first, and then this
	 * round does not count any more, or it is refused.
	 */
	private synchronized boolean take(Following f) {
		if (following != f)
			return false;
		f.taken = true;
		return true;
	}

	private synchronized void release(Following f) {
		if (following == f)
			following = null;
		notifyAll();
	}

	// ── Comparison ─────────────────────────────────────────────────────────

	static ClusterHistory.Tail tail(HistorySide side) {
		return new ClusterHistory.Tail(side.terms(), side.seq(), side.progress(), side.taskRevision());
	}

	/** Both stores get the same answer, because both use only these two summaries. */
	static boolean continues(HistorySide a, HistorySide b) {
		return a.canLead().equals(b.canLead()) ? ClusterHistory.compare(compared(a), compared(b)) > 0 : a.canLead();
	}

	/**
	 * Whether a voter must refuse a candidate to keep its own changes. A tie is no reason.
	 * Otherwise two equal stores could refuse each other for ever.
	 */
	static boolean mustNotYield(HistorySide mine, HistorySide candidate) {
		if (mine.changes() == 0 || candidate.changes() == 0)
			return mine.changes() > 0;
		return mine.changes() > candidate.changes()
				|| mine.changes().equals(candidate.changes()) && mine.epoch() > candidate.epoch();
	}

	private static ClusterHistory.Side compared(HistorySide s) {
		return new ClusterHistory.Side(s.storageId(), s.epoch(), s.majority(), s.liveVoters(), s.changes());
	}

	/**
	 * @param other
	 *            the history to count changes against, or null
	 */
	HistorySide side(HistorySide other, List<Near> near) {
		boolean serving = node.serving();
		var local = store.localHistory(other == null ? null : tail(other), serving);
		long floor = local.floor();
		for (var store : near)
			floor = Math.max(floor, floor(store.health()));
		return new HistorySide(store.storageInstanceId(), node.nodeId(), node.advertisedClusterUrl(),
				serving ? ClusterMode.HUB : ClusterMode.SPOKE, local.epoch(), floor, local.tail().terms(),
				local.tail().seq(), local.tail().progress(), local.tail().taskRevision(), local.canLead(),
				local.majority(), local.live(), near.stream().map(Near::voter).toList(), local.changes());
	}

	private static long floor(HubHealth health) {
		return health.reconcile() == null ? health.epoch() : Math.max(health.epoch(), health.reconcile().floor());
	}

	// ── Meeting another history ────────────────────────────────────────────

	/** Whether this Hub is joined by a round and not by the rule for older versions. */
	boolean handles(HubHealth hub) {
		return node.reconcileSupport() != null && hub.reconcile() != null && hub.storageInstanceId() != null
				&& !hub.storageInstanceId().isBlank() && !hub.storageInstanceId().equals(store.storageInstanceId());
	}

	boolean running() {
		var l = leading;
		return meeting.get() || following != null || l != null && l.live();
	}

	/**
	 * Compares histories with a Hub that this process cannot simply follow, and joins the two.
	 */
	void meet(String url, HubHealth hub) {
		String id = hub.storageInstanceId();
		var pause = pauses.get(id);
		if (pause != null && System.nanoTime() - pause.untilNanos() < 0 || running()
				|| !meeting.compareAndSet(false, true))
			return;
		try {
			String problem = attempt(url, id);
			if (problem != null && !problem.equals(BUSY))
				failed(id, hub.nodeId(), problem);
		} finally {
			meeting.set(false);
		}
	}

	private void failed(String id, String name, String problem) {
		var pause = pauses.get(id);
		long next = pause == null ? FIRST_PAUSE_MS : pause.nextMs();
		// Nobody refused, and the voters rarely change. So the pauses do not grow.
		boolean again = OTHER_VOTERS.equals(problem);
		long wait = again ? FIRST_PAUSE_MS : next;
		pauses.put(id,
				new Pause(
						System.nanoTime()
								+ TimeUnit.MILLISECONDS.toNanos(wait + ThreadLocalRandom.current().nextLong(wait / 4)),
						again ? next : Math.min(LONGEST_PAUSE_MS, 2 * wait)));
		notice = "Not joined with Hub " + name + " yet: " + problem;
		LOG.info(notice);
	}

	private String attempt(String url, String id) {
		var first = node.reconcile(url, request(EXCHANGE, side(null, List.of()), null, false), 2000);
		if (!first.ok() || first.side() == null)
			return first.reason();
		var peer = first.side();
		// It may have found a Hub while we asked.
		if (peer.mode() != ClusterMode.HUB || !id.equals(peer.storageId()))
			return null;
		var near = node.near(id);
		var mine = side(peer, near);
		return continues(mine, peer) ? lead(url, mine, peer, near) : follow(url, mine, peer, near);
	}

	/** Lets a store that cannot reach this one know what it would miss without it. */
	void introduce(String url, String step) {
		if (node.reconcileSupport() == null)
			return;
		var peer = node.reconcile(url, request(EXCHANGE, side(null, List.of()), null, false), 1500);
		if (peer.ok() && peer.side() != null)
			node.reconcile(url, request(step, side(peer.side(), List.of()), null, false), 1500);
	}

	private ReconcileRequest request(String step, HistorySide side, MergePermission round, boolean vote) {
		return new ReconcileRequest(store.clusterId(), step, side, round, vote, null);
	}

	private String lead(String url, HistorySide mine, HistorySide peer, List<Near> near) {
		var round = reserve(mine, peer, url, near, false);
		if (round == null)
			return BUSY;
		round.voting = true;
		try {
			var consent = node.reconcile(url, request(PREPARE, mine, round.round, !mine.majority()), 4000);
			if (!consent.ok())
				return consent.reason();
			return vote(round, consent.side() == null ? peer : consent.side());
		} finally {
			finish(round);
		}
	}

	private String follow(String url, HistorySide mine, HistorySide peer, List<Near> near) {
		String leader = mine.mode() == ClusterMode.HUB ? node.nodeId() : node.leaderNode();
		var plan = node.reconcile(url, request(YIELD, mine, null, false), 4000);
		if (!plan.ok() || plan.round() == null || plan.side() == null)
			return plan.ok() ? "it answered without a round" : plan.reason();
		var accepted = new Following(plan.round(), leader);
		String problem = accept(accepted, plan.side(), List.of(url, plan.side().url()), !plan.side().majority());
		if (problem != null)
			return problem;
		var start = node.reconcile(url, request(GRANT, side(peer, near), plan.round(), !plan.side().majority()), 4000);
		if (NO_ROUND.equals(start.reason()))
			release(accepted);
		// Without an answer the round may still have started. The health answers of the other side tell.
		return start.ok() ? null : start.reason();
	}

	private synchronized Leading reserve(
		HistorySide mine, HistorySide peer, String url, List<Near> near, boolean older) {
		var current = leading;
		if (current != null && current.live() || following != null)
			return null;
		long target = Math.addExact(Math.max(laterEpoch, Math.max(mine.floor(), peer.floor())), 1);
		return leading = new Leading(
				new MergePermission(UUID.randomUUID().toString(), store.storageInstanceId(), target), mine, peer, url,
				near, older);
	}

	private synchronized void finish(Leading round) {
		if (leading == round)
			leading = null;
	}

	// ── The winner's vote ──────────────────────────────────────────────────

	private String later(long epoch) {
		laterEpoch = Math.max(laterEpoch, epoch);
		return LATER;
	}

	private String vote(Leading lead, HistorySide other) {
		var round = lead.round;
		var mine = lead.mine;
		String own = mine.storageId();
		boolean alone = !mine.majority();
		Map<String, ClusterVoter> asked = new LinkedHashMap<>();
		var electorate = store.electorate();
		var known = electorate.voters();
		var voters = ClusterVoters.Sets.of(known);
		Set<String> members = new LinkedHashSet<>();
		for (var v : known)
			members.add(v.storageInstanceId());
		for (var n : lead.near) {
			if (votes(lead, members, n))
				asked.put(n.voter().storageInstanceId(), n.voter());
		}
		if (alone) {
			for (var v : other.reachable()) {
				if (votes(v))
					asked.putIfAbsent(v.storageInstanceId(), v);
			}
		}
		asked.remove(own);
		asked.remove(other.storageId());
		List<String> participants = null;
		if (alone) {
			participants = new ArrayList<>(asked.keySet());
			participants.add(own);
			if (!lead.older)
				participants.add(other.storageId());
		}

		if (other.floor() > round.targetEpoch())
			return later(other.floor());
		if (!node.reserveEpoch(round.targetEpoch()))
			return "this store has a vote for another epoch";
		boolean done = false;
		try {
			var ballot = new VoteRequest(store.clusterId(), node.nodeId(), own, mine.url(), round.targetEpoch(),
					store.verifiedLogEpoch(), store.globalLastEventSeq(), false, node.reconcileSupport(),
					new MergeBallot(round, participants));
			Set<String> granted = new LinkedHashSet<>(List.of(own));
			// Its vote came with its consent.
			if (alone && !lead.older)
				granted.add(other.storageId());
			// A null report: the tasks there give way with the rest of a replaced history, and its copy keeps
			// them. That holds for the other side and the Spokes that follow it. Tasks of any other store count.
			Map<String, TaskStamp> tasks = new HashMap<>();
			tasks.put(other.storageId(), null);
			Map<String, String> refused = new LinkedHashMap<>();
			for (var v : asked.values())
				refused.put(v.storageInstanceId(), v.nodeId() + " did not answer");
			for (VoteResponse reply : node.votes(List.copyOf(asked.values()), ballot)) {
				String id = reply.voterStorageId();
				// Also from a refusal. A majority without that store must not start a lower epoch.
				if (reply.term() > round.targetEpoch())
					return later(reply.term());
				if (reply.granted() && reply.term() == round.targetEpoch()) {
					granted.add(id);
					refused.remove(id);
					boolean replaced = asked.get(id).reconcile() != null
							&& other.nodeId().equals(reply.activeHubNodeId());
					tasks.put(id, replaced ? null : reply.taskState());
				} else if (alone && (OTHER_HUB.equals(reply.denyReason())
						|| lead.older && "LIVE_HUB".equals(reply.denyReason())))
					refused.remove(id);
				else
					refused.put(id, asked.get(id).nodeId() + " refused (" + reply.denyReason() + ")");
			}
			if (System.nanoTime() - lead.since > ROUND_NANOS)
				return TOO_LONG;
			if (alone ? !refused.isEmpty() : members.isEmpty() || !voters.majority(granted))
				return "not enough votes, " + String.join(", ", refused.values());

			List<HubHealth> healths = new ArrayList<>();
			String changed = lookAgain(lead, other, asked, granted, members, healths);
			if (changed != null)
				return changed;
			for (HubHealth health : healths) {
				// Another round may have started since. It has the higher epoch, so this one ends.
				if (floor(health) > round.targetEpoch())
					return later(floor(health));
				if (health.taskState() != null)
					tasks.computeIfPresent(health.storageInstanceId(), (id, before) -> health.taskState());
			}
			// The other side holds changes back since its consent, and that came after this round began.
			String problem = node.commitRound(round.targetEpoch(), electorate.generation(), lead.since + ROUND_NANOS,
					granted, tasks, alone ? granted.size() : 0, () -> committed = round);
			if (problem != null)
				return problem;
			done = true;
			LOG.infof(
					lead.older ? "Went above the older Hub %s with epoch %d."
							: "Joined with %s in epoch %d. The history of this store continues.",
					other.nodeId(), round.targetEpoch());
			List<ClusterVoter> told = new ArrayList<>(asked.values());
			if (lead.otherUrl != null || !lead.older)
				told.add(new ClusterVoter(other.storageId(), other.nodeId(),
						lead.otherUrl == null ? other.url() : lead.otherUrl, null, lead.older ? null : SUPPORT));
			node.announce(told, round.targetEpoch());
			settled();
			return null;
		} finally {
			if (!done)
				node.reservationFailed();
		}
	}

	/** Whether this side needs the vote of a store that it can reach. */
	private static boolean votes(Leading lead, Set<String> members, Near store) {
		// Older stores cannot check a round. They follow the higher epoch by themselves.
		return lead.mine.majority() ? members.contains(store.voter().storageInstanceId())
				: lead.older || store.voter().reconcile() != null;
	}

	/** Whether the winner needs the vote of a store that the other side can reach. */
	private static boolean votes(ClusterVoter v) {
		return v != null && v.reconcile() != null && v.storageInstanceId() != null && v.clusterUrl() != null;
	}

	/**
	 * Asks all participants once more before the new epoch starts. Without a majority, the round
	 * needs every store in reach of either side. If one of them went away or another one came, it
	 * has to begin again.
	 *
	 * @return the reason to end the round, or null
	 */
	private String lookAgain(
		Leading lead, HistorySide other, Map<String, ClusterVoter> asked, Set<String> granted, Set<String> members,
		List<HubHealth> healths) {
		boolean alone = !lead.mine.majority();
		// Both sides look at the same time, because the round has to end soon.
		var theirs = alone && !lead.older ? node.later(() -> askOther(lead, other, asked.keySet())) : null;
		Map<String, String> urls = new LinkedHashMap<>(), names = new LinkedHashMap<>();
		for (var v : asked.values()) {
			if (granted.contains(v.storageInstanceId())) {
				urls.put(v.storageInstanceId(), v.clusterUrl());
				names.put(v.storageInstanceId(), v.nodeId());
			}
		}
		if (lead.otherUrl != null) {
			urls.put(other.storageId(), lead.otherUrl);
			names.put(other.storageId(), other.nodeId());
		}
		// One lost answer must not cost the round.
		for (int i = 0; i < 2 && !urls.isEmpty(); i++) {
			for (HubHealth health : node.healths(List.copyOf(urls.values()))) {
				if (urls.remove(health.storageInstanceId()) != null)
					healths.add(health);
			}
		}
		if (!alone)
			return null;
		if (!urls.isEmpty())
			return names.get(urls.keySet().iterator().next()) + " does not answer any more";
		for (var store : node.near(other.storageId())) {
			if (votes(lead, members, store) && !asked.containsKey(store.voter().storageInstanceId()))
				return store.voter().nodeId() + " has just appeared";
			healths.add(store.health());
		}
		return theirs == null ? null : theirs.join();
	}

	/**
	 * Without a majority, a store that only the other side can reach counts too. The list that came
	 * with the consent is some seconds old by now.
	 */
	private String askOther(Leading lead, HistorySide other, Set<String> asked) {
		String url = lead.otherUrl;
		if (url == null) {
			// Only the other side could call when the round began. If that is still so, its list has to do.
			if (!serves(node.health(other.url(), 500), other))
				return null;
			url = other.url();
		}
		ReconcileReply now = null;
		// One lost answer must not cost the round.
		for (int i = 0; i < 2 && (now == null || !now.ok()); i++)
			now = node.reconcile(url, request(LOOK, lead.mine, lead.round, false), 1500);
		if (!now.ok() || now.side() == null)
			return other.nodeId() + " did not confirm its consent (" + now.reason() + ")";
		if (now.side().floor() > lead.round.targetEpoch())
			return later(now.side().floor());
		for (var v : now.side().reachable()) {
			if (votes(v) && !asked.contains(v.storageInstanceId()) && !v.storageInstanceId().equals(other.storageId())
					&& !v.storageInstanceId().equals(store.storageInstanceId()))
				return v.nodeId() + " has just appeared";
		}
		return null;
	}

	// ── Hubs of older versions ─────────────────────────────────────────────

	/**
	 * An older Hub knows no rounds. It follows any higher epoch, and the oldest version does so
	 * without a copy. So this Hub saves the other one's data, and only then goes above its epoch.
	 */
	void meetOlder(String url, HubHealth hub) {
		String id = hub.storageInstanceId() == null || hub.storageInstanceId().isBlank() ? hub.nodeId()
				: hub.storageInstanceId();
		var pause = pauses.get(id);
		if (!node.serving() || pause != null && System.nanoTime() - pause.untilNanos() < 0 || running()
				|| !meeting.compareAndSet(false, true))
			return;
		try {
			String problem = attemptOlder(url, id, hub);
			if (problem != null && !problem.equals(BUSY))
				failed(id, hub.nodeId(), problem);
		} finally {
			meeting.set(false);
		}
	}

	private String attemptOlder(String url, String id, HubHealth hub) {
		boolean above = node.outranked(hub.epoch(), hub.globalLastSeq(), hub.nodeId());
		if (above && olderContinues(hub, node.majorityOf(url))) {
			node.followOlder(url, hub);
			return null;
		}
		String state = hub.epoch() + ":" + hub.globalLastSeq() + ":" + hub.taskState();
		if (!state.equals(savedOlder.get(id))) {
			String problem = node.savePeer(url, hub);
			if (problem != null)
				return problem;
			savedOlder.put(id, state);
		}
		var other = older(id, hub.nodeId(), url, hub.epoch(), hub.globalLastSeq());
		if (above)
			return goAbove(url, other);
		// It follows by itself as soon as it knows this Hub.
		node.announce(List.of(new ClusterVoter(id, hub.nodeId(), url, null, null)), node.epoch());
		return null;
	}

	/** It does not tell its terms. So the majority decides, then the length, then the epoch. */
	private boolean olderContinues(HubHealth hub, Boolean majority) {
		var mine = store.localHistory(null, true);
		boolean theirs = Boolean.TRUE.equals(majority);
		if (theirs != mine.majority())
			return theirs;
		if (hub.globalLastSeq() != mine.tail().seq())
			return hub.globalLastSeq() > mine.tail().seq();
		return hub.epoch() > mine.epoch();
	}

	private static HistorySide older(String id, String name, String url, long epoch, long seq) {
		return new HistorySide(id, name, url, ClusterMode.HUB, epoch, epoch, null, seq, null, null, false, null, null,
				null, null);
	}

	private String goAbove(String url, HistorySide other) {
		var near = node.near(other.storageId());
		var round = reserve(side(null, near), other, url, near, true);
		if (round == null)
			return BUSY;
		round.voting = true;
		try {
			return vote(round, other);
		} finally {
			finish(round);
		}
	}

	/**
	 * A Hub of the first version is heard but cannot be reached. It would stay beside this one,
	 * because its epoch is higher. Its data cannot be saved from here.
	 */
	void heardOldest(String id, String name, String url, long epoch) {
		if (!node.serving() || !store.hasLiveVoterMajority(System.currentTimeMillis()))
			return;
		long own = node.epoch();
		synchronized (this) {
			long now = System.nanoTime();
			if (epoch < own || epoch + 1 - own > ADVERT_STEP
					|| lastAdvertStep != null && now - lastAdvertStep < ADVERT_PAUSE_NANOS || running())
				return;
			lastAdvertStep = now;
		}
		LOG.warnf(
				"Hub %s runs version 0.1.0 with epoch %d and cannot be reached at %s. This Hub has epoch %d and goes above it, so that %s follows. Changes made only there will be lost. Update that machine.",
				name, epoch, url, own, name);
		String problem = goAbove(null, older(id, name, url, epoch, 0));
		if (problem != null)
			LOG.infof("Did not go above the epoch of %s: %s", name, problem);
	}

	// ── The loser's consent ────────────────────────────────────────────────

	/**
	 * Returns the reason for a refusal, or null. After a consent, a new thread waits for the proof.
	 */
	private String accept(Following f, HistorySide winner, List<String> urls, boolean vote) {
		var round = f.round;
		if (!winner.storageId().equals(round.winnerStorageId()) || winner.changes() == null)
			return "BAD_ROUND";
		synchronized (this) {
			var other = following;
			var lead = leading;
			if (other != null && (other.taken || other.left() > 0 && other.round.targetEpoch() >= round.targetEpoch())
					|| lead != null && lead.live())
				return BUSY;
			// From here on, no new change can start. The comparison below therefore stays valid.
			following = f;
		}
		String problem = "INTERNAL_ERROR";
		try {
			problem = check(f, winner, urls, vote);
		} finally {
			if (problem != null)
				release(f);
		}
		return problem;
	}

	private String check(Following f, HistorySide winner, List<String> urls, boolean vote) {
		var round = f.round;
		var mine = side(winner, List.of());
		if (!continues(winner, mine))
			return "HISTORY_CHANGED";
		String url = null;
		for (String candidate : new LinkedHashSet<>(urls)) {
			if (serves(node.health(candidate, 700), winner)) {
				url = candidate;
				break;
			}
		}
		if (url == null)
			return mine.nodeId() + " cannot reach " + winner.url() + ". Check the firewall of " + winner.nodeId();
		// That took time. Meanwhile, this store can have changed its Hub, voted or agreed to a later round.
		if (!Objects.equals(f.leader, node.leaderNode()))
			return node.nodeId() + " has just changed its Hub";
		var state = store.readPersistedReplicaState();
		if (!state.readSucceeded())
			return UNREADABLE;
		if (round.targetEpoch() <= state.floor())
			return "LOWER_TERM";
		if (vote && !store.tryCastPersistedVote(round.targetEpoch(), winner.nodeId(), null))
			return "VOTE_NOT_STORED";
		synchronized (this) {
			if (following != f)
				return BUSY;
			f.permitted = true;
		}
		String proven = url;
		node.background(() -> awaitProof(f, winner, proven));
		return null;
	}

	private boolean serves(HubHealth health, HistorySide winner) {
		return health != null && store.clusterId().equals(health.clusterId())
				&& winner.storageId().equals(health.storageInstanceId()) && winner.nodeId().equals(health.nodeId());
	}

	private void awaitProof(Following f, HistorySide winner, String url) {
		try {
			while (following == f && System.nanoTime() - f.since < PROOF_NANOS && !node.stopping()) {
				HubHealth health = node.health(url, 700);
				if (serves(health, winner) && health.mode() == ClusterMode.HUB
						&& health.epoch() == f.round.targetEpoch() && health.reconcile() != null
						&& f.round.roundId().equals(health.reconcile().roundId())
						&& health.reconcile().termId() != null) {
					String problem = node.followRound(health, url, () -> take(f), () -> release(f));
					if (problem == null) {
						LOG.infof("Joined with %s in epoch %d. Its history continues.", health.nodeId(),
								health.epoch());
						settled();
					} else if (current(f) && !node.stopping())
						failed(winner.storageId(), winner.nodeId(), problem);
					return;
				}
				Thread.sleep(75);
			}
			if (following == f && !node.stopping())
				failed(winner.storageId(), winner.nodeId(), "it did not start the epoch that it had asked for");
		} catch (InterruptedException e) {
			Thread.currentThread().interrupt();
		} finally {
			release(f);
		}
	}

	// ── Requests from others ───────────────────────────────────────────────

	ReconcileReply handle(ReconcileRequest req) {
		if (node.reconcileSupport() == null)
			return refuse("UNSUPPORTED");
		if (req == null || req.step() == null || !store.clusterId().equals(req.clusterId()))
			return refuse("OTHER_CLUSTER");
		if (req.step().equals(HINT)) {
			node.heardOfHub(req.hubUrl());
			return new ReconcileReply(true, null, null, null);
		}
		if (req.step().equals(SAVED)) {
			var report = req.report();
			if (!node.serving())
				return refuse(node.nodeId() + " is not a Hub");
			if (report == null || report.node() == null || report.file() == null || report.changes() == null
					|| report.node().length() > 200 || report.file().length() > 2000)
				return refuse("BAD_REQUEST");
			store.tellChannels(report);
			return new ReconcileReply(true, null, null, null);
		}
		var peer = req.side();
		if (peer == null || peer.storageId() == null || peer.nodeId() == null || peer.url() == null
				|| peer.storageId().equals(store.storageInstanceId()))
			return refuse("BAD_REQUEST");
		if (req.step().equals(EXCHANGE))
			return new ReconcileReply(true, null, side(peer, List.of()), null);
		if (req.step().equals(CONTACT) || req.step().equals(NEEDED)) {
			node.contacted(peer, req.step().equals(NEEDED));
			return new ReconcileReply(true, null, null, null);
		}
		// A store that comes back also agrees to a round, but does not serve.
		if (req.step().equals(LOOK))
			return looked(req);
		if (!node.serving())
			return refuse(node.nodeId() + " is not a Hub");
		if (peer.changes() == null)
			return refuse("BAD_REQUEST");
		return switch (req.step()) {
		case PREPARE -> prepared(req);
		case YIELD -> yielded(peer);
		case GRANT -> granted(req);
		default -> refuse("UNKNOWN_STEP");
		};
	}

	private ReconcileReply refuse(String reason) {
		return new ReconcileReply(false, reason, null, null);
	}

	private ReconcileReply prepared(ReconcileRequest req) {
		if (req.round() == null)
			return refuse("BAD_REQUEST");
		var near = Boolean.TRUE.equals(req.vote()) ? node.near(req.side().storageId()) : List.<Near> of();
		String problem = accept(new Following(req.round(), node.nodeId()), req.side(), List.of(req.side().url()),
				Boolean.TRUE.equals(req.vote()));
		return problem != null ? refuse(problem) : new ReconcileReply(true, null, side(req.side(), near), req.round());
	}

	private ReconcileReply looked(ReconcileRequest req) {
		var mine = side(req.side(), node.near(req.side().storageId()));
		// Only now, because the other stores took their time to answer.
		var round = permission();
		return round != null && round.equals(req.round()) ? new ReconcileReply(true, null, mine, round)
				: refuse(NO_ROUND);
	}

	private ReconcileReply yielded(HistorySide peer) {
		var back = node.healthAsync(peer.url(), 700);
		var near = node.near(peer.storageId());
		var mine = side(peer, near);
		if (!continues(mine, peer))
			return refuse("HISTORY_CHANGED");
		var round = reserve(mine, peer, serves(back.join(), peer) ? peer.url() : null, near, false);
		return round == null ? refuse(BUSY) : new ReconcileReply(true, null, mine, round.round);
	}

	private ReconcileReply granted(ReconcileRequest req) {
		Leading round;
		synchronized (this) {
			round = leading;
			if (round == null || round.voting || !round.live() || !round.round.equals(req.round())
					|| !round.other.storageId().equals(req.side().storageId()))
				return refuse(NO_ROUND);
			round.voting = true;
		}
		node.background(() -> {
			try {
				String problem = vote(round, req.side());
				// The other side asked for this round. It also does so again.
				if (problem != null)
					notice = "Not joined with Hub " + req.side().nodeId() + " yet: " + problem;
			} finally {
				finish(round);
			}
		});
		return new ReconcileReply(true, null, null, req.round());
	}

	// ── A voter's answer ───────────────────────────────────────────────────

	/**
	 * Checks a vote for a round. It replaces the comparison of the logs and the check for a live
	 * Hub, because both sides already agreed. The caller has checked the address of the candidate.
	 *
	 * @return the reason for a refusal, or null
	 */
	String objection(VoteRequest req, String leaderNode, String leaderUrl) {
		var round = req.merge().round();
		var electorate = req.merge().electorate();
		if (node.reconcileSupport() == null || round == null || round.roundId() == null
				|| !req.candidateStorageId().equals(round.winnerStorageId())
				|| round.targetEpoch() != req.candidateEpoch()
				|| electorate != null && !electorate.contains(store.storageInstanceId()))
			return "NOT_A_VOTER";
		if (node.serving())
			return OTHER_HUB;
		if (req.candidateNodeId().equals(leaderNode) || leaderUrl == null || leaderUrl.isBlank())
			return null;
		String reason = null;
		// One lost answer must not cost the round.
		for (int i = 0; i < 2; i++) {
			HubHealth hub = node.health(leaderUrl, 600);
			if (hub == null)
				continue;
			if (hub.mode() != ClusterMode.HUB || !store.clusterId().equals(hub.clusterId())
					|| req.candidateStorageId().equals(hub.storageInstanceId()))
				return null;
			if (electorate != null && !electorate.contains(hub.storageInstanceId()))
				return OTHER_HUB;
			if (hub.reconcile() != null && round.equals(hub.reconcile().permission()))
				return null;
			reason = "NO_PERMISSION";
		}
		return reason;
	}
}
