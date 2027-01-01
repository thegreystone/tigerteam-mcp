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

import java.nio.charset.StandardCharsets;
import java.sql.Connection;
import java.sql.SQLException;
import java.sql.Statement;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

import se.hirt.mcp.tigerteam.TigerTeamModel.TaskStamp;
import se.hirt.mcp.tigerteam.TigerTeamStore.OperatorRefusal;
import se.hirt.mcp.tigerteam.TigerTeamStore.StoreMutation;
import se.hirt.mcp.tigerteam.TigerTeamTaskReplication.State;
import static se.hirt.mcp.tigerteam.TigerTeamTasks.obj;
import static se.hirt.mcp.tigerteam.TigerTeamTasks.str;

/** Lifecycle of the writable task history. Establishment is local to a single Hub term. */
final class TigerTeamTaskHub {
	private final TigerTeamStore store;
	private final Map<String, TaskStamp> reports = new HashMap<>();
	private volatile boolean established;
	private volatile String replicaState = "PENDING";
	private volatile boolean legacyHub;

	void adopt(TigerTeamStore.ReplicaHead head) {
		legacyHub = "UNSUPPORTED".equals(head.tasks());
		issue = head.incomplete() ? "Task backup failed. Local tasks preserved." : head.error();
		replicaState = "ESTABLISHED".equals(head.tasks()) && issue.isEmpty() ? "ESTABLISHED" : "PENDING";
	}

	void imported(TigerTeamModel.ClusterSnapshot snapshot) {
		legacyHub = "UNSUPPORTED".equals(snapshot.tasksState());
		replicaState = "ESTABLISHED".equals(snapshot.tasksState()) && snapshot.tasks() != null && issue.isEmpty()
				? "ESTABLISHED" : "PENDING";
	}

	private volatile long epoch, promoted;
	private volatile String issue = "";
	private volatile Runnable signal = () -> {
	};
	private int reported, quorum, participants;
	// The Hub has not finished its takeover yet. Reports are only collected.
	private boolean waiting;
	private boolean enough;
	private Map<String, Object> conflicts = Map.of();

	TigerTeamTaskHub(TigerTeamStore store) {
		this.store = store;
	}

	long promoted() {
		return promoted;
	}

	void changed() {
		signal.run();
	}

	void onSync(Runnable callback) {
		signal = callback;
	}

	boolean established() {
		return established && epoch > 0;
	}

	String stateName() {
		return established() ? "ESTABLISHED" : "PENDING";
	}

	String issue() {
		return issue;
	}

	TaskStamp stamp() {
		try (var c = store.openConnection()) {
			return TigerTeamTaskReplication.stamp(c);
		} catch (SQLException e) {
			throw new IllegalStateException("Cannot read task history", e);
		}
	}

	void stop() {
		synchronized (store.writeLock) {
			epoch = 0;
			replicaState = "PENDING";
			legacyHub = false;
			established = false;
			reports.clear();
			conflicts = Map.of();
			reported = 0;
			quorum = 0;
			store.carried().forgetParts(Long.MAX_VALUE);
		}
	}

	void promote(long newEpoch, Map<String, TaskStamp> votes) {
		promote(newEpoch, votes, 0);
	}

	/**
	 * @param participants
	 *            all stores that could be reached, with this one, if the Hub starts without a
	 *            majority, otherwise 0
	 */
	void promote(long newEpoch, Map<String, TaskStamp> votes, int participants) {
		List<StoreMutation> ready;
		synchronized (store.writeLock) {
			begin(newEpoch, votes, participants);
			waiting = false;
			store.publishTaskState(newEpoch, issue);
			ready = consider(true);
		}
		publish(ready);
	}

	/**
	 * Ends the tasks of the epoch before. They are read-only until {@link #finish} has assessed the
	 * reports.
	 */
	void begin(long newEpoch, Map<String, TaskStamp> votes, int participants) {
		synchronized (store.writeLock) {
			stop();
			epoch = newEpoch;
			waiting = true;
			this.participants = participants;
			issue = "";
			promoted = System.currentTimeMillis();
			reports.putAll(votes);
		}
	}

	void reported(String storage, TaskStamp state) {
		if (established || epoch == 0 || storage == null || storage.isBlank())
			return;
		List<StoreMutation> ready;
		synchronized (store.writeLock) {
			if (established || epoch == 0)
				return;
			reports.put(storage, state);
			if (waiting)
				return;
			ready = consider(false);
		}
		publish(ready);
	}

	/**
	 * Without this, the Hub would wait for ever for the tasks of a machine that is no voter any
	 * more.
	 */
	void votersChanged() {
		assessAgain(false);
	}

	/** Goes on after {@link #begin} with all reports so far. Fails if the database refuses that. */
	void finish() {
		assessAgain(true);
	}

	private void assessAgain(boolean starting) {
		if (established || epoch == 0)
			return;
		List<StoreMutation> ready;
		synchronized (store.writeLock) {
			if (established || epoch == 0)
				return;
			if (waiting && !starting)
				return;
			ready = consider(starting);
			waiting = false;
		}
		publish(ready);
	}

	private void assess(Connection c) throws SQLException {
		var voters = TigerTeamStore.readVoters(c);
		var sets = ClusterVoters.Sets.of(voters);
		java.util.Set<String> heard = new java.util.HashSet<>(java.util.Set.of(store.storageInstanceId()));
		quorum = sets.quorum();
		if (participants > 0)
			quorum = Math.min(quorum, participants);
		reported = 0;
		var ours = TigerTeamTaskReplication.stamp(c);
		Map<String, Object> ahead = new LinkedHashMap<>();
		for (var v : voters) {
			String id = v.storageInstanceId();
			if (id.equals(store.storageInstanceId())) {
				reported++;
				continue;
			}
			if (!reports.containsKey(id))
				continue;
			reported++;
			heard.add(id);
			var theirs = reports.get(id);
			if (TigerTeamTaskReplication.conflict(theirs, ours))
				ahead.put(id, obj("node", v.nodeId(), "local", ours, "reported", theirs));
		}
		enough = sets.majority(heard) || participants > 0 && reported >= participants;
		conflicts = ahead;
	}

	/**
	 * @param starting
	 *            whether a database that refuses the change stops the promotion. Tasks that cannot
	 *            be used and missing reports never do. They only keep the tasks read-only.
	 */
	private List<StoreMutation> consider(boolean starting) {
		List<StoreMutation> events = new ArrayList<>();
		try (var tx = store.beginWrite()) {
			var c = tx.connection;
			assess(c);
			if (!enough || !conflicts.isEmpty()) {
				return null;
			}
			establish(c, events);
			tx.commitHubChange();
			established = true;
			issue = "";
		} catch (Exception failure) {
			issue = "Cannot establish task history. " + failure.getMessage();
			if (starting && failure instanceof SQLException)
				throw new IllegalStateException(issue, failure);
			store.publishTaskState(epoch, issue);
			return null;
		}
		return events;
	}

	private void publish(List<StoreMutation> events) {
		if (events == null)
			return;
		store.fireMutations(events);
		signal.run();
	}

	private void establish(Connection c, List<StoreMutation> events) throws SQLException {
		sweep(c, System.currentTimeMillis(), events, true);
		TigerTeamTaskReplication.advance(c, store.mapper, epoch, true);
		try (var p = c.prepareStatement(
				"UPDATE cluster_meta SET replica_tasks_epoch=?,replica_tasks_state='ESTABLISHED',replica_task_error='' WHERE id=1")) {
			p.setLong(1, epoch);
			p.executeUpdate();
		}
	}

	private Map<String, Object> status(State state) {
		Map<String, Object> status = new LinkedHashMap<>(state.fields());
		status.putAll(obj("tasksState", epoch == 0 ? replicaState : stateName(), "legacyHub", epoch == 0 && legacyHub,
				"readOnly", !established(), "reported", reported, "quorum", quorum, "conflicts", conflicts, "taskError",
				issue));
		return status;
	}

	Map<String, Object> summary(Connection c, String channel, String actor) throws SQLException {
		var out = status(TigerTeamTaskReplication.state(c, store.mapper));
		if (actor != null && !actor.isBlank()) {
			var engine = new TigerTeamTasks(store, c, channel, actor, System.currentTimeMillis(), new ArrayList<>());
			out.putAll(engine.summary());
		}
		return out;
	}

	void reconcile(Connection c, String channel, List<StoreMutation> events) throws SQLException {
		if (!established())
			return;
		save(c, tasks(c, channel, events));
	}

	/** The tasks of a channel for a change by the server, inside its transaction. */
	TigerTeamTasks tasks(Connection c, String channel, List<StoreMutation> events) throws SQLException {
		return new TigerTeamTasks(store, c, channel, "system", System.currentTimeMillis(), events);
	}

	void save(Connection c, TigerTeamTasks tasks) throws SQLException {
		tasks.reconcile();
		if (tasks.flush())
			TigerTeamTaskReplication.advance(c, store.mapper, epoch, false);
	}

	boolean sweep(Connection c, long now, List<StoreMutation> events, boolean establishing) throws SQLException {
		if (!establishing && !established())
			return false;
		boolean changed = false;
		List<String> names = new ArrayList<>();
		try (Statement s = c.createStatement()) {
			for (String table : List.of("channel_tasks", "channel_task_requests", "channel_task_counters"))
				changed |= s.executeUpdate(
						"DELETE FROM " + table + " WHERE channel NOT IN (SELECT name FROM channels)") != 0;
			try (var p = c
					.prepareStatement("DELETE FROM channel_task_requests WHERE json_extract(payload,'$.time')<=?")) {
				p.setLong(1, now - 900000L);
				changed |= p.executeUpdate() != 0;
			}
			try (var r = s.executeQuery("SELECT DISTINCT channel FROM channel_tasks")) {
				while (r.next())
					names.add(r.getString(1));
			}
		}
		for (String channel : names) {
			var engine = new TigerTeamTasks(store, c, channel, "system", now, events);
			engine.reconcile();
			changed |= engine.flush();
		}
		if (changed && !establishing)
			TigerTeamTaskReplication.advance(c, store.mapper, epoch, false);
		return changed;
	}

	Map<String, Object> invoke(String op, String rawChannel, String rawActor, String token, Map<String, Object> args) {
		return execute(op, rawChannel, TigerTeamStore.validateAgentId(rawActor, false), token, args, null);
	}

	// Only for the authenticated local operator adapter. Cluster RPC cannot select this path.
	Map<String, Object> operator(String op, String channel, Map<String, Object> args) {
		return operator(op, channel, args, null);
	}

	Map<String, Object> operator(String op, String channel, Map<String, Object> args, String authMethod) {
		if (authMethod != null && !java.util.Set.of("token", "loopback-no-token").contains(authMethod))
			throw new IllegalArgumentException("Invalid operator authentication method");
		var request = new LinkedHashMap<>(args);
		if (!isRead(op))
			request.putIfAbsent("requestId", java.util.UUID.randomUUID().toString());
		if (authMethod == null)
			return execute(op, channel, TigerTeamModel.OPERATOR_ACTOR, null, request, null);
		try {
			return OperatorAuth.with(authMethod.equals("token") ? OperatorAuth.TOKEN : OperatorAuth.LOOPBACK,
					() -> execute(op, channel, TigerTeamModel.OPERATOR_ACTOR, null, request, authMethod));
		} catch (RuntimeException e) {
			throw e;
		} catch (Exception e) {
			throw new IllegalStateException(e.getMessage(), e);
		}
	}

	private static boolean isRead(String op) {
		return op.equals("getTask") || op.equals("listTasks") || op.equals("previewTask");
	}

// An authenticated task call also proves support after a legacy Hub omitted the capability.
	private boolean recordSupport(Connection c, String channel, String actor) throws SQLException {
		try (var p = c.prepareStatement(
				"UPDATE channel_members SET supports_tasks=1 WHERE channel=? AND agent_id=? AND supports_tasks=0")) {
			p.setString(1, channel);
			p.setString(2, actor);
			return p.executeUpdate() != 0;
		}
	}

	private Map<String, Object> execute(
		String op, String rawChannel, String actor, String token, Map<String, Object> a, String authMethod) {
		String channel = TigerTeamStore.normalizeChannelName(rawChannel);
		List<StoreMutation> events = new ArrayList<>();
		Map<String, Object> result;
		boolean mutated = false;
		synchronized (store.writeLock) {
			boolean operator = actor.equals(TigerTeamModel.OPERATOR_ACTOR);
			boolean read = isRead(op);
			if (epoch == 0 && !(operator && read))
				throw new IllegalStateException("Task changes and agent calls require the active Hub");
			try (var tx = store.beginWrite()) {
				var c = tx.connection;
				store.requireChannelSummary(c, channel);
				if (!actor.equals(TigerTeamModel.OPERATOR_ACTOR)) {
					String expected = TigerTeamStore.findMemberSessionTokenHash(c, channel, actor);
					if (expected == null || expected.isBlank() || token == null || token.isBlank()
							|| !TigerTeamTlsAndAuth.constantTimeEquals(expected,
									TigerTeamTlsAndAuth.sha256Hex(token.trim().getBytes(StandardCharsets.UTF_8))))
						throw new SecurityException("Join or reconnect to the channel first");
				}
				boolean refreshed = !operator && recordSupport(c, channel, actor);
				var engine = new TigerTeamTasks(store, c, channel, actor, System.currentTimeMillis(), events);
				engine.setOperatorAuth(authMethod);
				if (op.equals("taskReportSequence")) {
					long counter = engine.lastReport(str(a, "taskId"), str(a, "claimId"));
					if (refreshed)
						TigerTeamStore.bumpState(c);
					tx.finish();
					return obj("last", counter);
				}
				engine.checkRole(op);

				if (!read) {
					var prior = engine.replay(op, a);
					if (prior != null) {
						if (refreshed)
							TigerTeamStore.bumpState(c);
						prior.put("currentState", status(TigerTeamTaskReplication.state(c, store.mapper)));
						tx.finish();
						return prior;
					}
				}
				State before = TigerTeamTaskReplication.state(c, store.mapper);
				boolean resolve = op.equals("updateTask") && "USE_HUB_TASKS".equals(str(a, "action"));
				if (resolve) {
					if (waiting)
						throw new IllegalStateException(
								"This Hub has not saved its takeover yet, so its tasks cannot be chosen. Try again later.");
					assess(c);
					if (established || !enough || conflicts.isEmpty() || !a.containsKey("taskHistoryId")
							|| !before.history().equals(str(a, "taskHistoryId"))
							|| TigerTeamTasks.number(a, "expectedRevision") != before.stamp().taskRevision())
						throw new IllegalArgumentException(
								"Confirm the pending Hub's current task history and revision after a majority reports");
					establish(c, events);
					engine = new TigerTeamTasks(store, c, channel, actor, System.currentTimeMillis(), events);
					engine.setOperatorAuth(authMethod);
					engine.event("USE_HUB_TASKS", "", "Coordinator or operator chose this Hub's tasks",
							List.of("coordinator"));
					result = obj("accepted", true, "taskHistoryId",
							TigerTeamTaskReplication.state(c, store.mapper).history());
				} else
					result = engine.execute(op, a, before, established());
				if (epoch != 0 && !store.hasLiveVoterMajority(c, System.currentTimeMillis()))
					result.put("majorityWarning", "No majority. A competing Hub may have another task history.");
// The digest includes replay records. Attach volatile cluster metadata only after saving the operation result.
				if (!read && !Boolean.TRUE.equals(result.get("conflict")) && (resolve || engine.flush()
						|| Boolean.TRUE.equals(result.get("claimed")) || op.equals("reorderTasks"))) {
					engine.remember(op, a, result);
					TigerTeamTaskReplication.advance(c, store.mapper, epoch, false);
					mutated = true;
				}
				var current = TigerTeamTaskReplication.state(c, store.mapper);
				result.putAll(status(current));
				if (operator && authMethod != null && !op.equals("previewTask"))
					engine.board(result, str(a, "selected"));

				if (mutated) {
					tx.commitHubChange();
					if (resolve) {
						established = true;
						issue = "";
						conflicts = Map.of();
						result.putAll(status(current));
					}
				} else {
					if (refreshed && (read || !result.containsKey("conflict"))) {
						TigerTeamStore.bumpState(c);
						tx.finish();
					}
					events.clear();
				}
			} catch (SQLException e) {
				throw new IllegalStateException("Task operation failed", e);
			}
		}
		store.fireMutations(events);
		if (events.isEmpty() && mutated)
			signal.run();
		return result;
	}

	/** What a signed task change did: the answer, and what to do once it is saved. */
	record Signed(Map<String, Object> result, Runnable afterCommit) {
	}

	/**
	 * A signed change of the operator (§2.4.2), inside the dispatcher's write transaction. A
	 * conflict is a refusal that carries the board, so the transaction rolls back and saves
	 * nothing.
	 */
	Signed signedInTx(Connection c, List<StoreMutation> events, String op, String channel, Map<String, Object> a)
			throws OperatorRefusal, SQLException {
		if (epoch == 0)
			throw new OperatorRefusal(409, "not_hub", "Task changes require the active Hub");
		String actor = TigerTeamModel.OPERATOR_ACTOR;
		long now = System.currentTimeMillis();
		store.requireChannelSummary(c, channel);
		var engine = new TigerTeamTasks(store, c, channel, actor, now, events);
		engine.checkRole(op);
		var prior = engine.replay(op, a);
		if (prior != null) {
			prior.putAll(status(TigerTeamTaskReplication.state(c, store.mapper)));
			engine.board(prior, str(a, "selected"));
			return new Signed(prior, () -> {
			});
		}
		State before = TigerTeamTaskReplication.state(c, store.mapper);
		boolean resolve = op.equals("updateTask") && "USE_HUB_TASKS".equals(str(a, "action"));
		Map<String, Object> result;
		if (resolve) {
			if (waiting)
				throw new OperatorRefusal(409, "task_conflict",
						"This Hub has not saved its takeover yet, so its tasks cannot be chosen. Try again later.");
			assess(c);
			// As in execute: there must be a conflict to decide (claude-windows #5618).
			if (established || !enough || conflicts.isEmpty() || !before.history().equals(str(a, "taskHistoryId"))
					|| TigerTeamTasks.number(a, "expectedRevision") != before.stamp().taskRevision()) {
				var board = obj("conflict", true, "reason",
						"Confirm the pending Hub's current task history and revision after a majority reports");
				board.putAll(status(before));
				engine.board(board, str(a, "selected"));
				throw new OperatorRefusal(409, "task_conflict", str(board, "reason"), board);
			}
			establish(c, events);
			engine = new TigerTeamTasks(store, c, channel, actor, now, events);
			engine.event("USE_HUB_TASKS", "", "The operator chose this Hub's tasks", List.of("coordinator"));
			result = obj("accepted", true, "taskHistoryId", TigerTeamTaskReplication.state(c, store.mapper).history());
		} else
			result = engine.execute(op, a, before, established());
		if (!store.hasLiveVoterMajority(c, now))
			result.put("majorityWarning", "No majority. A competing Hub may have another task history.");
		boolean conflict = Boolean.TRUE.equals(result.get("conflict"));
		boolean mutated = !conflict && (resolve || engine.flush() || Boolean.TRUE.equals(result.get("claimed"))
				|| op.equals("reorderTasks"));
		if (mutated) {
			engine.remember(op, a, result);
			TigerTeamTaskReplication.advance(c, store.mapper, epoch, false);
		}
		var current = TigerTeamTaskReplication.state(c, store.mapper);
		result.putAll(status(current));
		engine.board(result, str(a, "selected"));
		if (conflict)
			throw new OperatorRefusal(409, "task_conflict", str(result, "reason"), result);
		boolean quiet = mutated && events.isEmpty();
		return new Signed(result, () -> {
			if (resolve) {
				established = true;
				issue = "";
				conflicts = Map.of();
				result.putAll(status(current));
			}
			if (quiet)
				signal.run();
		});
	}

	/** A copy of a signed change that was done: the engine's own answer, or the board as it is. */
	Map<String, Object> signedReplayInTx(Connection c, String op, String channel, Map<String, Object> a)
			throws SQLException {
		var engine = new TigerTeamTasks(store, c, channel, TigerTeamModel.OPERATOR_ACTOR, System.currentTimeMillis(),
				new ArrayList<>());
		var prior = engine.replay(op, a);
		Map<String, Object> out = prior != null ? prior : obj("replayed", true);
		out.putAll(status(TigerTeamTaskReplication.state(c, store.mapper)));
		engine.board(out, str(a, "selected"));
		return out;
	}
}
