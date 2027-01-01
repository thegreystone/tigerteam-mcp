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
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.TimeUnit;

import se.hirt.mcp.tigerteam.TigerTeamModel.HubHealth;
import se.hirt.mcp.tigerteam.TigerTeamModel.VoterInfo;

/**
 * Which voters this Hub can connect to. A machine cannot find out by itself whether others reach
 * it, so the Hub tries. This is the view of one Hub in one epoch. It stays in memory.
 */
final class Reachability {
	/** The last check succeeded. */
	static final String OPEN = "OPEN";
	/** Two checks in a row failed, and a heartbeat arrived after the first failure. */
	static final String BLOCKED = "BLOCKED";
	/** Not checked yet, not clear yet, or the voter is offline. */
	static final String UNKNOWN = "UNKNOWN";
	private static final long CHECK_MS = 2000;

	interface Node {
		boolean serving();

		long epoch();

		List<VoterInfo> voters();

		CompletableFuture<HubHealth> healthAsync(String url, long millis);

		/** Whether this address belongs to another machine than the Hub. */
		boolean otherMachine(String url);

		/** The voters that can answer over their stream at the moment. */
		Set<String> reverseVoters();
	}

	/** The checks of one voter at one address in one epoch of this Hub. */
	private static final class Checks {
		private final long epoch;
		private final String url;
		private boolean running;
		private int failed;
		/** The heartbeats that had arrived when the first of these failures was known. */
		private long heardBefore;
		/** Null before the first check, which does not wait. */
		private Long nextNanos;
		private String state = UNKNOWN;

		private Checks(long epoch, String url) {
			this.epoch = epoch;
			this.url = url;
		}

		private boolean fits(long epoch, VoterInfo v) {
			return this.epoch == epoch && url.equals(v.clusterUrl());
		}
	}

	private final Node node;
	private final Map<String, Checks> checks = new ConcurrentHashMap<>();
	/** How many heartbeats of each store have arrived. */
	private final Map<String, Long> heard = new ConcurrentHashMap<>();
	private volatile long everyNanos = TimeUnit.SECONDS.toNanos(60);

	Reachability(Node node) {
		this.node = node;
	}

	void setIntervalForTest(long millis) {
		everyNanos = TimeUnit.MILLISECONDS.toNanos(millis);
	}

	/** A heartbeat of this store has arrived. */
	void heard(String storageId) {
		if (storageId != null)
			heard.merge(storageId, 1L, Long::sum);
	}

	/** Starts the checks that are due. It does not wait for them. */
	void tick() {
		if (!node.serving()) {
			checks.clear();
			heard.clear();
			return;
		}
		long epoch = node.epoch(), now = System.nanoTime();
		var voters = node.voters();
		checks.keySet().retainAll(voters.stream().map(VoterInfo::storageInstanceId).toList());
		for (var v : voters) {
			var check = current(epoch, v);
			if (check == null)
				continue;
			synchronized (check) {
				if (check.running || check.nextNanos != null && now - check.nextNanos < 0)
					continue;
				check.running = true;
				check.nextNanos = now + everyNanos;
			}
			node.healthAsync(check.url, CHECK_MS).whenComplete((health, error) -> done(v.storageInstanceId(), check,
					health != null && v.storageInstanceId().equals(health.storageInstanceId())));
		}
	}

	/**
	 * Null if there is nothing to check. Whatever belongs to another epoch or address is forgotten.
	 */
	private Checks current(long epoch, VoterInfo v) {
		if (v.hub() || !v.online() || v.clusterUrl() == null || v.clusterUrl().isBlank()) {
			checks.remove(v.storageInstanceId());
			return null;
		}
		return checks.compute(v.storageInstanceId(),
				(id, old) -> old != null && old.fits(epoch, v) ? old : new Checks(epoch, v.clusterUrl()));
	}

	private void done(String storageId, Checks check, boolean reached) {
		synchronized (check) {
			check.running = false;
			// A late answer changes only this object, and nobody reads it any more once it was replaced.
			if (reached) {
				check.failed = 0;
				check.state = OPEN;
				return;
			}
			long now = heard.getOrDefault(storageId, 0L);
			// A heartbeat during the first check says nothing about the time after it.
			if (check.failed++ == 0)
				check.heardBefore = now;
			check.state = check.failed > 1 && now > check.heardBefore ? BLOCKED : UNKNOWN;
		}
	}

	/** The same voters with what this Hub knows about the way to them. */
	List<VoterInfo> view(List<VoterInfo> voters) {
		if (!node.serving())
			return voters;
		long epoch = node.epoch();
		var reverse = node.reverseVoters();
		// The heartbeats of another machine show that the way to this one is open.
		boolean followed = voters.stream().anyMatch(v -> !v.hub() && v.online() && node.otherMachine(v.clusterUrl()));
		return voters.stream().map(v -> {
			if (v.hub())
				return v.reachable(followed ? OPEN : UNKNOWN, null);
			var check = current(epoch, v);
			String state = UNKNOWN;
			if (check != null)
				synchronized (check) {
					state = check.state;
				}
			return v.reachable(state, reverse.contains(v.storageInstanceId()));
		}).toList();
	}

	/**
	 * What people should know about the voters of a Hub. It needs only the list, so a Spoke can say
	 * the same about its Hub.
	 */
	static List<String> notices(List<VoterInfo> voters) {
		List<String> texts = new ArrayList<>();
		var hub = voters == null ? null : voters.stream().filter(VoterInfo::hub).findFirst().orElse(null);
		if (hub == null)
			return texts;
		String name = "Hub " + WorkingAlone.host(hub.nodeId());
		int open = 0, unknown = 0;
		for (var v : voters) {
			if (OPEN.equals(v.inboundFromHub()))
				open++;
			else if (!BLOCKED.equals(v.inboundFromHub()))
				unknown++;
			else {
				String voter = WorkingAlone.host(v.nodeId());
				texts.add(name + " cannot connect to " + voter + " at " + v.clusterUrl() + ", although " + voter
						+ " sends heartbeats. Check the firewall and the address of " + voter + ". "
						+ (Boolean.TRUE.equals(v.reverseVote())
								? "It can still vote when two Hubs join, but it may not be able to become Hub."
								: "At the moment it cannot vote when two Hubs join."));
			}
		}
		// The Hub itself is open or unknown, so here all others are blocked.
		if (voters.size() > 2 && open < 2 && unknown == 0)
			texts.add(name + " cannot connect to any other voter. If it stops, the others may not be able to elect a"
					+ " new Hub.");
		return texts;
	}
}
