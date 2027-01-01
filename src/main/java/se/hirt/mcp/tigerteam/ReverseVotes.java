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
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;

import io.vertx.core.http.HttpServerResponse;
import org.jboss.logging.Logger;
import se.hirt.mcp.tigerteam.TigerTeamModel.BallotReply;
import se.hirt.mcp.tigerteam.TigerTeamModel.BallotRequest;
import se.hirt.mcp.tigerteam.TigerTeamModel.BallotWork;
import se.hirt.mcp.tigerteam.TigerTeamModel.ClusterMode;
import se.hirt.mcp.tigerteam.TigerTeamModel.HubHealth;
import se.hirt.mcp.tigerteam.TigerTeamModel.MergePermission;
import se.hirt.mcp.tigerteam.TigerTeamModel.VoteRequest;
import se.hirt.mcp.tigerteam.TigerTeamModel.VoteResponse;

/**
 * Votes of stores that the Hub cannot call, for example behind a firewall. The Hub wakes the Spoke
 * over its open event stream, and the Spoke gets the question and sends the answer with requests of
 * its own.
 * <p>
 * Every question has a random challenge. It counts for one phase of one round and one store, until
 * its first valid answer or the end of its time. The Hub keeps it in memory only.
 */
final class ReverseVotes {
	private static final Logger LOG = Logger.getLogger(ReverseVotes.class);
	static final String PATH = "/api/cluster/ballot";
	/** Part of the signed query of the stream. */
	static final String CAPABILITY = "reverse-vote-v1";
	/** A comment line in the stream. Older readers ignore it. */
	static final String WAKE = ": ballot";
	static final String FETCH = "FETCH", REPLY = "REPLY";
	/** The phases: who can be asked, the vote itself, and whether it still counts. */
	static final String HEALTH = "HEALTH", VOTE = "VOTE", CONFIRM = "CONFIRM";

	/** What a Spoke needs from its node. */
	interface Voter {
		String nodeId();

		HubHealth health();

		VoteResponse vote(VoteRequest ballot);

		/** Null if the Hub did not answer. */
		BallotReply call(String hubUrl, BallotRequest request);

		void announced(TigerTeamModel.LeaderAnnouncement announcement);

		void background(Runnable task);
	}

	private record Open(BallotWork work, long until, CompletableFuture<BallotRequest> reply) {
		private boolean live() {
			return System.nanoTime() - until < 0;
		}
	}

	private final Map<HttpServerResponse, String> streams = new ConcurrentHashMap<>();
	private final Map<String, Open> open = new ConcurrentHashMap<>();
	/** The questions that this process is answering right now. */
	final Set<String> answering = ConcurrentHashMap.newKeySet();

	// ── The Hub ────────────────────────────────────────────────────────────

	void opened(HttpServerResponse stream, String storageId, String capabilities) {
		if (storageId != null && !storageId.isBlank() && capabilities != null
				&& List.of(capabilities.split(",")).contains(CAPABILITY))
			streams.put(stream, storageId);
	}

	void closed(HttpServerResponse stream) {
		streams.remove(stream);
	}

	/** The stores with an open stream that can answer this way. */
	Set<String> stores() {
		// A Hub that steps down ends its streams, but their connections can stay open for a while.
		streams.keySet().removeIf(stream -> stream.ended() || stream.closed());
		return Set.copyOf(streams.values());
	}

	void wake(Collection<String> stores) {
		streams.forEach((stream, id) -> {
			if (!stores.contains(id))
				return;
			try {
				if (!stream.closed())
					stream.write(WAKE + "\n\n");
			} catch (RuntimeException closing) {
				LOG.debugf("Could not wake %s: %s", id, closing.toString());
			}
		});
	}

	/** Questions to some stores that are open until {@link #close}, or until their time is over. */
	final class Asked implements AutoCloseable {
		private final Map<String, Open> questions = new LinkedHashMap<>();

		/** Wakes the stores that have not answered yet. */
		void wakeAgain() {
			List<String> silent = new ArrayList<>();
			questions.forEach((id, question) -> {
				if (!question.reply.isDone())
					silent.add(id);
			});
			if (!silent.isEmpty())
				wake(silent);
		}

		boolean answered() {
			return questions.values().stream().allMatch(question -> question.reply.isDone());
		}

		/**
		 * Waits until all have answered, or until this {@link System#nanoTime()}.
		 *
		 * @return all answers until now by storage ID
		 */
		Map<String, BallotRequest> await(long until) {
			var all = CompletableFuture
					.allOf(questions.values().stream().map(Open::reply).toArray(CompletableFuture[]::new));
			try {
				all.get(Math.max(0, until - System.nanoTime()), TimeUnit.NANOSECONDS);
			} catch (InterruptedException e) {
				Thread.currentThread().interrupt();
			} catch (TimeoutException | ExecutionException e) {
				LOG.debug("Not every store has answered over its stream");
			}
			Map<String, BallotRequest> replies = new LinkedHashMap<>();
			questions.forEach((id, question) -> {
				var reply = question.reply.getNow(null);
				if (reply != null)
					replies.put(id, reply);
			});
			return replies;
		}

		@Override
		public void close() {
			questions.values().forEach(question -> open.remove(question.work.challenge(), question));
		}
	}

	/**
	 * @param lookId
	 *            for {@link #HEALTH}, before the round has its epoch. It is not valid for a vote.
	 * @param round
	 *            for the other two phases
	 * @param until
	 *            the {@link System#nanoTime()} after which no answer counts
	 */
	Asked ask(
		String phase, String lookId, MergePermission round, VoteRequest ballot, Collection<String> stores, long until) {
		var asked = new Asked();
		for (String id : stores) {
			var work = new BallotWork(phase, lookId, round, id, TigerTeamTlsAndAuth.randomHex(16), ballot);
			var question = new Open(work, until, new CompletableFuture<>());
			asked.questions.put(id, question);
			open.put(work.challenge(), question);
		}
		asked.wakeAgain();
		return asked;
	}

	/** The open questions to this store. */
	List<BallotWork> workFor(String storageId) {
		return open.values().stream().filter(o -> o.live() && o.work.storageId().equals(storageId)).map(Open::work)
				.toList();
	}

	/** Whether this answer counts. The first valid one closes the question. */
	boolean accept(BallotRequest reply, String clusterId) {
		var question = reply.challenge() == null ? null : open.get(reply.challenge());
		if (question == null)
			return false;
		if (!question.live()) {
			open.remove(reply.challenge(), question);
			return false;
		}
		var work = question.work;
		if (!work.storageId().equals(reply.storageId()) || !work.phase().equals(reply.phase())
				|| !Objects.equals(work.lookId(), reply.lookId()) || !Objects.equals(work.round(), reply.round())
				|| !(work.phase().equals(VOTE) ? votes(work, reply.vote()) : tells(work, reply.health(), clusterId))
				|| !open.remove(reply.challenge(), question))
			return false;
		return question.reply.complete(reply);
	}

	private static boolean votes(BallotWork work, VoteResponse vote) {
		return vote != null && work.storageId().equals(vote.voterStorageId());
	}

	private static boolean tells(BallotWork work, HubHealth health, String clusterId) {
		return health != null && work.storageId().equals(health.storageInstanceId())
				&& clusterId.equals(health.clusterId()) && health.mode() == ClusterMode.SPOKE;
	}

	// ── The Spoke ──────────────────────────────────────────────────────────

	/** Called by the reader of the stream, which must not wait. */
	void woken(Voter voter, String hubUrl, String storageId) {
		voter.background(() -> {
			var reply = voter.call(hubUrl,
					new BallotRequest(FETCH, storageId, voter.nodeId(), null, null, null, null, null, null));
			if (reply == null)
				return;
			if (reply.work() != null)
				for (var work : reply.work())
					voter.background(() -> answer(voter, hubUrl, storageId, work));
			if (reply.announcement() != null)
				voter.announced(reply.announcement());
		});
	}

	private void answer(Voter voter, String hubUrl, String storageId, BallotWork work) {
		if (!storageId.equals(work.storageId()) || work.phase() == null || work.challenge() == null
				|| !answering.add(work.challenge()))
			return;
		try {
			HubHealth health = null;
			VoteResponse vote = null;
			switch (work.phase()) {
			case HEALTH, CONFIRM -> health = voter.health();
			case VOTE -> {
				var ballot = work.ballot();
				if (work.round() == null || ballot == null || ballot.merge() == null
						|| !work.round().equals(ballot.merge().round()))
					return;
				vote = voter.vote(ballot);
			}
			default -> {
				return;
			}
			}
			voter.call(hubUrl, new BallotRequest(REPLY, storageId, voter.nodeId(), work.phase(), work.lookId(),
					work.round(), work.challenge(), health, vote));
		} finally {
			answering.remove(work.challenge());
		}
	}
}
