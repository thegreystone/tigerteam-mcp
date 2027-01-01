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
import java.util.Collection;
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
	 * and checks signed operator requests, see {@link OperatorKeys}. 7: all processes of the store
	 * share one LAN port, see {@link LanPort}, and a voter that its Hub cannot call votes over its
	 * stream, see {@link ReverseVotes}. Any value is enough for a round.
	 */
	static final int SUPPORT = ClusterMerge.SINGLE_PORT;
	/** See {@link #SUPPORT}. */
	static final int OPERATOR_KEYS = 5;
	/** See {@link #SUPPORT}. */
	static final int PAIRED_OPERATOR_KEYS = 6;
	/** See {@link #SUPPORT}. */
	static final int SINGLE_PORT = 7;
	static final String PATH = "/api/cluster/reconcile";
	static final String EXCHANGE = "EXCHANGE", PREPARE = "PREPARE", YIELD = "YIELD", GRANT = "GRANT", HINT = "HINT";
	/**
	 * The winner asks once more before it starts the epoch: does the consent still count, and who
	 * is in reach?
	 */
	static final String LOOK = "LOOK";
	/** What a store holds, for one that cannot reach it. With NEEDED, it also asks for a Hub. */
	static final String CONTACT = "CONTACT", NEEDED = "NEEDED";
	/**
	 * A process without a LAN listener asks the one on its machine that has the port for a Hub,
	 * because only that one can become Hub. The only step that a store accepts from itself.
	 */
	static final String LOCAL_NEEDED = "LOCAL_NEEDED";
	/** A Spoke saved changes of its own and asks its Hub to tell the channels. */
	static final String SAVED = "SAVED";
	/** A voter that follows a Hub outside the round. It belongs to neither side. */
	static final String OTHER_HUB = "OTHER_HUB";
	private static final String NO_ROUND = "NO_ROUND";
	static final String BUSY = "BUSY", LATER = "a later round has begun",
			UNREADABLE = "the database cannot be read at the moment", TOO_LONG = "the vote took too long",
			OTHER_VOTERS = "the voters changed during the vote";
	private static final long ROUND_NANOS = TimeUnit.SECONDS.toNanos(5);
	/**
	 * One budget for the whole round: how many milliseconds before its end each step has to be
	 * over, so that the later ones still have time. No step starts with less than
	 * {@link #LEAST_MS}.
	 */
	private static final long PREPARE_ENDS_MS = 2400, VOTES_END_MS = 1900, LOOK_ENDS_MS = 500, LEAST_MS = 300;
	/** For one try to reach a store that has to confirm something. */
	private static final long TRY_MS = 700;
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

	/**
	 * The stores that answer now.
	 *
	 * @param reverse
	 *            the voters that this Hub cannot call, but that answer over their stream. They are
	 *            kept apart, because the other side could not call them either
	 * @param floor
	 *            the highest epoch in any answer, also in one over a stream that is not used
	 */
	private record Look(List<Near> near, Map<String, Near> reverse, long floor) {
		private Look(List<Near> near, Map<String, Near> reverse) {
			this(near, reverse, Math.max(highest(near), highest(reverse.values())));
		}

		private static long highest(Collection<Near> stores) {
			return stores.stream().mapToLong(store -> ClusterMerge.floor(store.health())).max().orElse(0);
		}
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
		private final Map<String, Near> reverse;
		/**
		 * The voters when the round began. Every check and the start of the epoch use this copy.
		 */
		private final TigerTeamStore.Electorate electorate;
		// An older version cannot agree, so its vote does not count.
		private final boolean older;
		private final long since = System.nanoTime();
		// The leader may take longer than the others wait. Its own checks end the round then.
		private volatile boolean voting;

		private Leading(MergePermission round, HistorySide mine, HistorySide other, String otherUrl, Look look,
				TigerTeamStore.Electorate electorate, boolean older) {
			this.electorate = electorate;
			this.older = older;
			this.otherUrl = otherUrl;
			this.round = round;
			this.mine = mine;
			this.other = other;
			this.near = look.near();
			this.reverse = mine.majority() ? look.reverse() : Map.of();
		}

		/** Milliseconds for a step that has to be over so long before the end of the round. */
		private long left(long before, long most) {
			return Math.min(most, TimeUnit.NANOSECONDS.toMillis(since + ROUND_NANOS - System.nanoTime()) - before);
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
		return side(other, new Look(near, Map.of()));
	}

	private HistorySide side(HistorySide other, Look look) {
		var near = look.near();
		boolean serving = node.serving();
		var local = store.localHistory(other == null ? null : tail(other), serving);
		long floor = Math.max(local.floor(), look.floor());
		return new HistorySide(store.storageInstanceId(), node.nodeId(), node.advertisedClusterUrl(),
				serving ? ClusterMode.HUB : ClusterMode.SPOKE, local.epoch(), floor, local.tail().terms(),
				local.tail().seq(), local.tail().progress(), local.tail().taskRevision(), local.canLead(),
				local.majority(), local.live(), near.stream().map(Near::voter).toList(), local.changes());
	}

	private static long floor(HubHealth health) {
		return health.reconcile() == null ? health.epoch() : Math.max(health.epoch(), health.reconcile().floor());
	}

	/**
	 * Asks every store directly, and at the same time those voters over their stream that can
	 * answer there. Who answers both ways is asked directly in the whole round.
	 */
	private Look look(String except) {
		var voters = node.reverseVoters(except);
		if (voters.isEmpty())
			return new Look(node.near(except), Map.of());
		long until = System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(TRY_MS);
		try (var asked = node.reverseVotes().ask(ReverseVotes.HEALTH, UUID.randomUUID().toString(), null, null,
				voters.keySet(), until)) {
			var near = node.near(except);
			Map<String, Near> reverse = new LinkedHashMap<>();
			asked.await(until).forEach((id, reply) -> {
				var health = reply.health();
				reverse.put(id, new Near(new ClusterVoter(id, health.nodeId(), voters.get(id).clusterUrl(), null,
						health.reconcile() == null ? null : health.reconcile().version()), health));
			});
			// A store that answers both ways may have a higher epoch in the later answer.
			long floor = new Look(near, reverse).floor();
			for (var store : near)
				reverse.remove(store.voter().storageInstanceId());
			return new Look(near, reverse, floor);
		}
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
		var look = look(id);
		var mine = side(peer, look);
		return continues(mine, peer) ? lead(url, mine, peer, look) : follow(url, mine, peer, look.near());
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

	private String lead(String url, HistorySide mine, HistorySide peer, Look look) {
		var electorate = store.electorate();
		// Before the other side holds changes back for nothing.
		String hopeless = hopeless(mine, peer, look, electorate);
		if (hopeless != null)
			return hopeless;
		var round = reserve(mine, peer, url, look, electorate, false);
		if (round == null)
			return BUSY;
		round.voting = true;
		try {
			var consent = node.reconcileWithin(url, request(PREPARE, mine, round.round, !mine.majority()),
					round.left(PREPARE_ENDS_MS, 4000));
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
		var grant = request(GRANT, side(peer, near), plan.round(), !plan.side().majority());
		long left = Math.min(4000, TimeUnit.NANOSECONDS.toMillis(accepted.left()));
		if (left < LEAST_MS) {
			release(accepted);
			return TOO_LONG;
		}
		var start = node.reconcileWithin(url, grant, left);
		if (NO_ROUND.equals(start.reason()))
			release(accepted);
		// Without an answer the round may still have started. The health answers of the other side tell.
		return start.ok() ? null : start.reason();
	}

	private synchronized Leading reserve(
		HistorySide mine, HistorySide peer, String url, Look look, TigerTeamStore.Electorate electorate,
		boolean older) {
		var current = leading;
		if (current != null && current.live() || following != null)
			return null;
		long target = Math.addExact(Math.max(laterEpoch, Math.max(mine.floor(), peer.floor())), 1);
		return leading = new Leading(
				new MergePermission(UUID.randomUUID().toString(), store.storageInstanceId(), target), mine, peer, url,
				look, electorate, older);
	}

	private synchronized void finish(Leading round) {
		if (leading == round)
			leading = null;
	}

	// ── The winner's vote ──────────────────────────────────────────────────

	/**
	 * Whether a side with a majority cannot get enough votes, by the same rule that counts them
	 * later. Its majority comes from heartbeats, but it has to reach the voters itself. The side
	 * that gives way does not count, even if it is a voter.
	 *
	 * @return which voters are missing, or null if the round can begin
	 */
	private String hopeless(HistorySide mine, HistorySide other, Look look, TigerTeamStore.Electorate electorate) {
		if (!mine.majority())
			return null;
		Set<String> possible = new LinkedHashSet<>(List.of(mine.storageId()));
		for (var n : look.near())
			possible.add(n.voter().storageInstanceId());
		possible.addAll(look.reverse().keySet());
		possible.remove(other.storageId());
		var known = electorate.voters();
		if (known.isEmpty())
			return "Hub " + mine.nodeId() + " does not know the voters";
		if (ClusterVoters.Sets.of(known).majority(possible))
			return null;
		var missing = known.stream().filter(
				v -> !possible.contains(v.storageInstanceId()) && !v.storageInstanceId().equals(other.storageId()))
				.toList();
		if (missing.isEmpty())
			return "Hub " + mine.nodeId() + " has no majority without the vote of " + other.nodeId();
		// A voter that is a Hub itself does answer, but it has no vote to give.
		Set<String> hubs = new LinkedHashSet<>();
		for (HubHealth health : node.healths(
				missing.stream().map(ClusterVoter::clusterUrl).filter(url -> url != null && !url.isBlank()).toList()))
			if (health.mode() == ClusterMode.HUB)
				hubs.add(health.storageInstanceId());
		List<String> silent = new ArrayList<>(), serving = new ArrayList<>();
		for (var v : missing) {
			if (hubs.contains(v.storageInstanceId()))
				serving.add(v.nodeId() + " is a Hub itself and cannot vote.");
			else
				silent.add(v.nodeId() + " does not answer Hub " + mine.nodeId()
						+ (v.clusterUrl() == null || v.clusterUrl().isBlank() ? "" : " at " + v.clusterUrl())
						+ ". Check its firewall and address.");
		}
		silent.addAll(serving);
		return String.join(" ", silent);
	}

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
		var known = lead.electorate.voters();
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
		// Over their stream. Empty without a majority, see Leading.
		Map<String, ClusterVoter> reverse = new LinkedHashMap<>();
		lead.reverse.forEach((id, n) -> {
			if (members.contains(id) && !asked.containsKey(id) && !id.equals(own) && !id.equals(other.storageId()))
				reverse.put(id, n.voter());
		});
		List<String> participants = null;
		if (alone) {
			participants = new ArrayList<>(asked.keySet());
			participants.add(own);
			if (!lead.older)
				participants.add(other.storageId());
		}

		if (other.floor() > round.targetEpoch())
			return later(other.floor());
		String hopeless = hopeless(mine, other, new Look(lead.near, lead.reverse), lead.electorate);
		if (hopeless != null)
			return hopeless;
		if (lead.left(VOTES_END_MS, 3000) < LEAST_MS)
			return TOO_LONG;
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
			for (var v : reverse.values())
				refused.put(v.storageInstanceId(), v.nodeId() + " did not answer");
			long millis = lead.left(VOTES_END_MS, 3000);
			if (millis < LEAST_MS)
				return TOO_LONG;
			long until = System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(millis);
			List<VoteResponse> replies;
			try (var open = node.reverseVotes().ask(ReverseVotes.VOTE, null, round, ballot, reverse.keySet(), until)) {
				replies = new ArrayList<>(node.votes(List.copyOf(asked.values()), ballot, millis));
				open.await(until).values().forEach(reply -> replies.add(reply.vote()));
			}
			boolean late = System.nanoTime() - until >= 0;
			for (VoteResponse reply : replies) {
				String id = reply.voterStorageId();
				var voter = asked.containsKey(id) ? asked.get(id) : reverse.get(id);
				if (voter == null)
					continue;
				// Also from a refusal. A majority without that store must not start a lower epoch.
				if (reply.term() > round.targetEpoch())
					return later(reply.term());
				if (reply.granted() && reply.term() == round.targetEpoch()) {
					granted.add(id);
					refused.remove(id);
					boolean replaced = voter.reconcile() != null && other.nodeId().equals(reply.activeHubNodeId());
					tasks.put(id, replaced ? null : reply.taskState());
				} else if (alone && (OTHER_HUB.equals(reply.denyReason())
						|| lead.older && "LIVE_HUB".equals(reply.denyReason())))
					refused.remove(id);
				else
					refused.put(id, voter.nodeId() + " refused (" + reply.denyReason() + ")");
			}
			if (System.nanoTime() - lead.since > ROUND_NANOS)
				return TOO_LONG;
			if (alone ? !refused.isEmpty() : members.isEmpty() || !voters.majority(granted))
				return (late ? TOO_LONG : "not enough votes") + ", " + String.join(", ", refused.values());

			List<HubHealth> healths = new ArrayList<>();
			Map<String, String> unconfirmed = new LinkedHashMap<>();
			reverse.forEach((id, voter) -> {
				if (granted.contains(id))
					unconfirmed.put(id, voter.nodeId() + " did not confirm its vote");
			});
			String changed = lookAgain(lead, other, asked, granted, members, healths, unconfirmed);
			if (changed != null)
				return changed;
			for (HubHealth health : healths) {
				// Another round may have started since. It has the higher epoch, so this one ends.
				if (floor(health) > round.targetEpoch())
					return later(floor(health));
				if (health.taskState() != null)
					tasks.computeIfPresent(health.storageInstanceId(), (id, before) -> health.taskState());
			}
			// Such a vote does not count, but what else is known from its store does.
			if (granted.removeAll(unconfirmed.keySet()) && !voters.majority(granted)) {
				refused.putAll(unconfirmed);
				return "not enough votes, " + String.join(", ", refused.values());
			}
			// The other side holds changes back since its consent, and that came after this round began.
			String problem = node.commitRound(round.targetEpoch(), lead.electorate.generation(),
					lead.since + ROUND_NANOS, granted, tasks, alone ? granted.size() : 0, () -> committed = round);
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
			// They get the same announcement with their next request.
			if (!reverse.isEmpty())
				node.reverseVotes().wake(reverse.keySet());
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
	 * @param unconfirmed
	 *            the votes that came over a stream. Those that still count are removed
	 * @return the reason to end the round, or null
	 */
	private String lookAgain(
		Leading lead, HistorySide other, Map<String, ClusterVoter> asked, Set<String> granted, Set<String> members,
		List<HubHealth> healths, Map<String, String> unconfirmed) {
		if (lead.left(LOOK_ENDS_MS, TRY_MS) < LEAST_MS)
			return TOO_LONG;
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
		long until = System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(lead.left(LOOK_ENDS_MS, 2 * TRY_MS));
		try (var open = node.reverseVotes().ask(ReverseVotes.CONFIRM, null, lead.round, null, unconfirmed.keySet(),
				until)) {
			// One lost answer must not cost the round.
			for (int i = 0; i < 2 && !(urls.isEmpty() && open.answered()); i++) {
				long millis = lead.left(LOOK_ENDS_MS, TRY_MS),
						tryEnds = System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(millis);
				if (millis < LEAST_MS)
					break;
				if (i > 0)
					open.wakeAgain();
				for (HubHealth health : node.healths(List.copyOf(urls.values()), millis)) {
					if (urls.remove(health.storageInstanceId()) != null)
						healths.add(health);
				}
				open.await(tryEnds);
			}
			open.await(System.nanoTime()).forEach((id, reply) -> {
				healths.add(reply.health());
				// Its vote is saved, so it has at least this epoch.
				if (floor(reply.health()) >= lead.round.targetEpoch())
					unconfirmed.remove(id);
			});
		}
		if (!alone)
			return null;
		if (!urls.isEmpty())
			return names.get(urls.keySet().iterator().next()) + " does not answer any more";
		if (lead.left(LOOK_ENDS_MS, TRY_MS) < LEAST_MS)
			return TOO_LONG;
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
		for (int i = 0; i < 2 && (now == null || !now.ok()); i++) {
			long millis = lead.left(LOOK_ENDS_MS, 1500);
			if (millis < LEAST_MS)
				break;
			now = node.reconcileWithin(url, request(LOOK, lead.mine, lead.round, false), millis);
		}
		if (now == null)
			return TOO_LONG;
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
		var look = look(other.storageId());
		var electorate = store.electorate();
		var round = reserve(side(null, look), other, url, look, electorate, true);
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
		return handle(req, false);
	}

	/**
	 * @param thisMachine
	 *            whether the request came over the LAN listener from a loopback address
	 */
	ReconcileReply handle(ReconcileRequest req, boolean thisMachine) {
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
		if (req.step().equals(LOCAL_NEEDED))
			return thisMachine && peer != null && store.storageInstanceId().equals(peer.storageId()) ? node.neededHere()
					: refuse("BAD_REQUEST");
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
		var look = look(peer.storageId());
		var mine = side(peer, look);
		if (!continues(mine, peer))
			return refuse("HISTORY_CHANGED");
		var electorate = store.electorate();
		String hopeless = hopeless(mine, peer, look, electorate);
		if (hopeless != null) {
			// The other side shows the reason from this answer. This side began nothing, so it notes it here.
			notice = "Not joined with Hub " + peer.nodeId() + " yet: " + hopeless;
			return refuse(hopeless);
		}
		var round = reserve(mine, peer, serves(back.join(), peer) ? peer.url() : null, look, electorate, false);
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
