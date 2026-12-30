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
import java.time.Instant;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.function.Function;
import java.util.regex.Pattern;

import org.jboss.logging.Logger;

import se.hirt.mcp.tigerteam.TigerTeamModel.CarriedItem;
import se.hirt.mcp.tigerteam.TigerTeamModel.CarryRequest;
import se.hirt.mcp.tigerteam.TigerTeamModel.CarryTask;
import se.hirt.mcp.tigerteam.TigerTeamModel.CarryTasks;
import se.hirt.mcp.tigerteam.TigerTeamModel.ClusterTerm;
import se.hirt.mcp.tigerteam.TigerTeamModel.EventType;
import se.hirt.mcp.tigerteam.TigerTeamModel.TaskChange;
import se.hirt.mcp.tigerteam.TigerTeamStore.StoreMutation;
import se.hirt.mcp.tigerteam.TigerTeamTasks.Task;
import tools.jackson.core.type.TypeReference;
import tools.jackson.databind.JsonNode;

import static se.hirt.mcp.tigerteam.CarriedItems.BESIDE;
import static se.hirt.mcp.tigerteam.CarriedItems.CARRIED;
import static se.hirt.mcp.tigerteam.CarriedItems.DUPLICATE;
import static se.hirt.mcp.tigerteam.CarriedItems.NOT_CARRIED;
import static se.hirt.mcp.tigerteam.CarriedItems.count;
import static se.hirt.mcp.tigerteam.TigerTeamTasks.obj;
import static se.hirt.mcp.tigerteam.TigerTeamTasks.require;
import static se.hirt.mcp.tigerteam.TigerTeamTasks.str;

/**
 * The part of {@link CarriedItems} for the tasks of one channel. They depend on each other, so
 * nobody may see only some of them. The other store sends them in parts, and the Hub decides about
 * all in one transaction, against the state at that moment.
 */
final class CarriedTasks {
	/** Local. It holds parts for a moment, and no answer shows them. */
	static final String STAGING = "carry_over_staging";
	/**
	 * The {@code details.kind} of the report, and the {@code details.action} of the task notice.
	 */
	static final String REPORT = "CARRY_OVER_TASKS", ACTION = "CARRIED_OVER";
	/** Starts the key of a task that a version without terms wrote last. */
	static final String UNKNOWN_KEY = "T::";
	static final long MAX_BYTES = 64L * 1024 * 1024;
	private static final int MAX_PARTS = 1000, MAX_KEYS = 20_000, OPEN = 200, CLOSED = 200;
	private static final int LISTED = 20;
	/** Results that say that the work of another history is here. */
	static final String TAKEN = "(item_key LIKE 'T:%' OR item_key LIKE 'Q:%') AND outcome IN ('" + CARRIED + "','"
			+ DUPLICATE + "')";
	static final String BOTH = "changed on both sides", UNKNOWN = "nobody knows when they changed last",
			GONE = "no longer here", CIRCLE = "they would need each other", MANY_OPEN = "already 200 open tasks",
			MANY_CLOSED = "already 200 closed tasks", LARGE = "too large", REFUSED = "refused",
			ORDER = "the tasks here changed too";
	private static final Set<String> STATES = Set.of("PROPOSED", "READY", "BLOCKED", "IN_PROGRESS", "DONE", "FAILED",
			"CANCELLED");
	/** Term, task revision, and the task ID or the queue with its channel. */
	private static final Pattern KEY = Pattern.compile("[TQ]:([^:]+):(\\d{1,18}):(.*)", Pattern.DOTALL);
	private static final Logger LOG = Logger.getLogger(CarriedTasks.class);

	private final TigerTeamStore store;
	private final Connection c;
	private final CarriedItems.Batch batch;
	private final CarryRequest req;
	private final CarryTasks sent;
	private final String channel;
	private final List<StoreMutation> emitted;
	private TigerTeamTasks engine;
	/** Whether a task or a queue of this channel changed here since the split. */
	private boolean busy;
	private boolean large;
	private TaskChange change;
	/** The task notice, or 0 if nothing here changed. */
	private long notice;
	/** Results of earlier copies whose work is here, by the task or queue. */
	private final Map<String, List<CarriedItem>> taken = new HashMap<>();

	CarriedTasks(TigerTeamStore store, CarriedItems.Batch batch, CarryRequest req, List<StoreMutation> emitted) {
		this.store = store;
		this.batch = batch;
		this.req = req;
		this.emitted = emitted;
		c = batch.c;
		sent = req.tasks();
		channel = TigerTeamStore.normalizeChannelName(sent.channel());
	}

	static void init(Connection c) throws SQLException {
		try (Statement st = c.createStatement()) {
			st.execute("""
					CREATE TABLE IF NOT EXISTS carry_over_staging (
						carry_id TEXT NOT NULL,
						channel TEXT NOT NULL,
						sha256 TEXT NOT NULL,
						content TEXT NOT NULL,
						bytes INTEGER NOT NULL,
						asked_ms INTEGER NOT NULL,
						PRIMARY KEY (carry_id, channel, sha256)
					)
					""");
		}
	}

	/** Forgets parts that nobody asked about after that time. Returns whether there are others. */
	static boolean forget(TigerTeamStore store, long before) throws SQLException {
		long oldest;
		try (var c = store.openConnection()) {
			oldest = CarriedItems.number(c, "SELECT COALESCE(MIN(asked_ms),0) FROM carry_over_staging");
		}
		if (oldest > 0 && oldest <= before)
			store.updateLocal("DELETE FROM carry_over_staging WHERE asked_ms<=?", before);
		return oldest > 0 && before != Long.MAX_VALUE;
	}

	static String reportKey(String carryId, String channel) {
		return "R:" + carryId + ":" + channel;
	}

	static boolean complete(CarryTasks t) {
		return t.channel() != null && t.taskRevision() != null && t.keys() != null && t.keys().size() <= MAX_KEYS
				&& (t.earlier() == null || t.earlier().size() <= MAX_KEYS) && t.bytes() != null && t.parts() != null
				&& t.parts().size() <= MAX_PARTS && t.parts().stream().allMatch(Objects::nonNull)
				&& (t.part() == null) == (t.content() == null) && (t.part() == null || t.part() >= 0
						&& t.part() < t.parts().size() && t.parts().get(t.part()).equals(hash(t.content())));
	}

	static String hash(String content) {
		return TigerTeamTlsAndAuth.sha256Hex(content.getBytes(StandardCharsets.UTF_8));
	}

	// ── Parts ──────────────────────────────────────────────────────────────

	/**
	 * The parts that are still needed. The one in this request is kept if there are others. The
	 * last one is used directly.
	 */
	List<Integer> missing() throws SQLException {
		large = sent.bytes() > MAX_BYTES;
		if (large)
			return List.of();
		String own = sent.part() == null ? null : sent.parts().get(sent.part());
		long now = System.currentTimeMillis(), size = 0;
		Set<String> here = new HashSet<>();
		try (var p = c.prepareStatement("SELECT sha256,bytes FROM carry_over_staging WHERE carry_id=? AND channel=?")) {
			p.setString(1, req.carryId());
			p.setString(2, channel);
			try (var rs = p.executeQuery()) {
				while (rs.next()) {
					here.add(rs.getString(1));
					size += rs.getLong(2);
				}
			}
		}
		byte[] content = own == null || here.contains(own) ? null : sent.content().getBytes(StandardCharsets.UTF_8);
		large = content != null && size + content.length > MAX_BYTES;
		List<Integer> missing = new ArrayList<>();
		for (int i = 0; i < sent.parts().size() && !large; i++)
			if (!here.contains(sent.parts().get(i)) && !sent.parts().get(i).equals(own))
				missing.add(i);
		if (missing.isEmpty())
			return missing;
		if (content != null)
			try (var p = c.prepareStatement("INSERT INTO carry_over_staging VALUES(?,?,?,?,?,?)")) {
				p.setString(1, req.carryId());
				p.setString(2, channel);
				p.setString(3, own);
				p.setString(4, sent.content());
				p.setLong(5, content.length);
				p.setLong(6, now);
				p.executeUpdate();
			}
		try (var p = c.prepareStatement("UPDATE carry_over_staging SET asked_ms=? WHERE carry_id=? AND channel=?")) {
			p.setLong(1, now);
			p.setString(2, req.carryId());
			p.setString(3, channel);
			p.executeUpdate();
		}
		return missing;
	}

	private List<CarryTask> items() throws SQLException {
		List<CarryTask> items = new ArrayList<>();
		for (int i = 0; i < sent.parts().size(); i++) {
			String content = Objects.equals(sent.part(), i) ? sent.content() : null;
			if (content == null)
				try (var p = c.prepareStatement(
						"SELECT content FROM carry_over_staging WHERE carry_id=? AND channel=? AND sha256=?")) {
					p.setString(1, req.carryId());
					p.setString(2, channel);
					p.setString(3, sent.parts().get(i));
					try (var rs = p.executeQuery()) {
						content = rs.next() ? rs.getString(1) : "[]";
					}
				}
			items.addAll(store.mapper.readValue(content, new TypeReference<List<CarryTask>>() {
			}));
		}
		return items;
	}

	// ── Decision ───────────────────────────────────────────────────────────

	/** What happens to one task or queue. {@code outcome} is null while it may still come along. */
	private static final class Decision {
		final String key;
		final CarryTask item;
		/** The task here before this change, or null. */
		Task here;
		long numberThere;
		String outcome, reason = "", worker = "";
		/** Why somebody has to approve it first. */
		final List<String> why = new ArrayList<>();
		/** Whether the other side changed it for sure. */
		boolean known = true;

		Decision(String key, CarryTask item) {
			this.key = key;
			this.item = item;
		}

		Task task() {
			return item.task();
		}

		void out(String reason) {
			outcome = NOT_CARRIED;
			this.reason = reason;
		}
	}

	/** Results for all keys of the request and for the report. */
	List<CarriedItem> apply() throws SQLException {
		Map<String, CarriedItem> results = new LinkedHashMap<>();
		var keys = new ArrayList<>(sent.keys());
		if (sent.earlier() != null)
			keys.addAll(sent.earlier());
		for (String key : keys) {
			var row = CarriedItems.find(c, key);
			if (row != null)
				results.put(key, row);
		}
		List<Decision> fresh = List.of();
		if (!results.keySet().containsAll(sent.keys()))
			fresh = large ? without(results.keySet(), LARGE) : decide(results.keySet());
		long anchor = notice > 0 ? notice : CarriedItems.lastSeq(c);
		for (var d : fresh) {
			var t = d.item == null ? null : d.task();
			var target = t != null ? obj("taskId", t.taskId, "number", t.number) : d.outcome.equals(CARRIED)
					? obj("termId", change.termId(), "taskRevision", change.taskRevision()) : null;
			results.put(d.key,
					batch.save(d.key, "", d.outcome, target == null ? "" : store.toJson(target), d.reason, anchor));
		}
		// The other side had taken these over, so their work is in its own tasks.
		for (String key : keys)
			if (!results.containsKey(key))
				results.put(key, batch.save(key, "", NOT_CARRIED, "", "decided on " + batch.machine, anchor));
		String report = reportKey(req.carryId(), channel);
		results.put(report, report(report, fresh));
		try (var p = c.prepareStatement("DELETE FROM carry_over_staging WHERE carry_id=? AND channel=?")) {
			p.setString(1, req.carryId());
			p.setString(2, channel);
			p.executeUpdate();
		}
		return List.copyOf(results.values());
	}

	private List<Decision> without(Set<String> decided, String reason) {
		List<Decision> all = new ArrayList<>();
		for (String key : sent.keys())
			if (!decided.contains(key)) {
				var d = new Decision(key, null);
				d.known = !key.startsWith(UNKNOWN_KEY);
				d.out(reason);
				all.add(d);
			}
		return all;
	}

	/** Tasks that cannot be stored must not stop everything after them. */
	private List<Decision> decide(Set<String> decided) throws SQLException {
		int before = emitted.size();
		try (Statement st = c.createStatement()) {
			st.execute("SAVEPOINT carried_tasks");
			try {
				var all = all(decided);
				st.execute("RELEASE carried_tasks");
				return all;
			} catch (RuntimeException | SQLException refused) {
				if (refused instanceof SQLException sql
						&& (sql.getErrorCode() & 0xff) != CarriedItems.SQLITE_CONSTRAINT)
					throw sql;
				st.execute("ROLLBACK TO carried_tasks");
				st.execute("RELEASE carried_tasks");
				emitted.subList(before, emitted.size()).clear();
				notice = 0;
				LOG.warnf(refused, "Did not carry over the tasks of #%s from %s", channel, batch.machine);
				return without(decided, REFUSED);
			}
		}
	}

	private List<Decision> all(Set<String> decided) throws SQLException {
		engine = store.taskHub().tasks(c, channel, emitted);
		change = ClusterHistory.change(c);
		for (var row : CarriedItems.rows(c, TAKEN))
			taken.computeIfAbsent(subject(row.key()), k -> new ArrayList<>()).add(row);
		for (Task t : engine.tasks.values())
			busy = busy || changed(t) || reordered(t);
		List<Decision> all = new ArrayList<>(), tasks = new ArrayList<>(), queues = new ArrayList<>();
		var open = new HashSet<>(sent.keys());
		open.removeAll(decided);
		for (var item : items()) {
			if (!open.remove(item.key()))
				continue;
			var d = new Decision(item.key(), item);
			all.add(d);
			if (item.queue() != null)
				queues.add(d);
			else {
				judge(d);
				if (d.outcome == null)
					tasks.add(d);
			}
		}
		require(open.isEmpty(), "Parts without some of the tasks");
		tasks.sort(Comparator.comparingLong(d -> d.numberThere));
		tasks.forEach(d -> engine.replace(d.task().taskId, d.task()));
		for (Decision out = tooMuch(tasks); out != null; out = tooMuch(tasks))
			leave(out, tasks);
		limitClosed(tasks);
		renumber(tasks);
		Set<String> left = new HashSet<>();
		for (var d : all)
			if (NOT_CARRIED.equals(d.outcome) && d.item.queue() == null && d.task() != null)
				left.add(d.task().taskId);
		List<Task> last = new ArrayList<>();
		tasks.sort(Comparator.comparing(Decision::task, TigerTeamTasks.ORDER));
		for (var d : tasks)
			settle(d, left, last);
		for (var d : queues)
			order(d);
		for (Task t : last)
			engine.place(t, t.assignee, false);
		for (var d : tasks) {
			var t = d.task();
			if (!t.closed() && !t.held() && !t.status.equals("PROPOSED"))
				engine.ready(t);
			d.outcome = CARRIED;
		}
		if (all.stream().anyMatch(d -> d.outcome.equals(CARRIED))) {
			engine.event(ACTION, "", "Tasks from " + batch.machine + " were carried over", List.of());
			notice = emitted.getLast().event().seq();
			store.taskHub().save(c, engine);
		}
		return all;
	}

	/**
	 * Whether this history changed the task after the split, on its own. It did not if the task
	 * came from another store with the same history as the sender. All tasks of one copy get the
	 * same mark here, so only the key of the task itself proves that.
	 */
	private boolean changed(Task t) {
		return ClusterHistory.later(t.lastChange, batch.own, batch.split)
				&& !(marks(t.carriedOver, t.lastChange) && there(str(t.carriedOver, "key")));
	}

	/** The same for the order of its queue. */
	private boolean reordered(Task t) throws SQLException {
		if (!ClusterHistory.later(t.queueChange, batch.own, batch.split))
			return false;
		String key = orderKey(store, c, taken.get("Q:" + channel + "/" + t.assignee), t.queueChange);
		return key == null || !there(key);
	}

	private boolean there(String key) {
		var made = change(key);
		return made != null && batch.there.has(made);
	}

	/** Whether this was the change that brought the work here. */
	static boolean marks(Map<String, Object> from, TaskChange change) {
		return from != null && change != null && change.termId().equals(from.get("termId"))
				&& change.taskRevision() == TigerTeamTasks.number(from, "taskRevision");
	}

	/** The first key of an order that came from another history with this change, or null. */
	static String orderKey(TigerTeamStore store, Connection c, List<CarriedItem> rows, TaskChange change)
			throws SQLException {
		if (rows != null)
			for (var row : rows)
				if (row.outcome().equals(CARRIED) && !row.target().isEmpty()
						&& marks(store.fromJson(row.target()), change) && CarriedItems.valid(c, row))
					return row.key();
		return null;
	}

	/**
	 * Whether another copy brought a later version already. Its history has this version too, and
	 * it only sent the last one.
	 */
	private boolean older(String key) throws SQLException {
		var made = change(key);
		if (made == null)
			return false;
		for (var row : taken.getOrDefault(subject(key), List.of())) {
			var report = CarriedItems.valid(c, row) ? CarriedItems.find(c, reportKey(row.carryId(), channel)) : null;
			if (report == null || report.target().isEmpty())
				continue;
			var from = store.fromJson(report.target());
			var terms = store.mapper.convertValue(from.get("terms"), new TypeReference<List<ClusterTerm>>() {
			});
			if (new ClusterHistory.Tail(terms, 0, 0, TigerTeamTasks.number(from, "taskRevision")).has(made))
				return true;
		}
		return false;
	}

	/** The history of this copy from the split on. */
	private String source() {
		var terms = batch.there.terms();
		int from = 0;
		while (!terms.get(from).termId().equals(batch.split.termId()))
			from++;
		return store
				.toJson(obj("terms", terms.subList(from, terms.size()), "taskRevision", batch.there.taskRevision()));
	}

	/** The change that a key names, or null. */
	private static TaskChange change(String key) {
		var parts = KEY.matcher(key);
		return parts.matches() ? new TaskChange(parts.group(1), Long.parseLong(parts.group(2))) : null;
	}

	/** The task or queue that a key names, without the change. */
	static String subject(String key) {
		var parts = KEY.matcher(key);
		return parts.matches() ? key.substring(0, 2) + parts.group(3) : key;
	}

	private void judge(Decision d) throws SQLException {
		Task t = d.task();
		try {
			check(t);
			convert(d.item);
		} catch (RuntimeException e) {
			LOG.warnf("Did not carry over %s from %s: %s", d.key, batch.machine, e.getMessage());
			d.out(REFUSED);
			return;
		}
		d.here = engine.tasks.get(t.taskId);
		d.numberThere = t.number;
		d.known = t.lastChange != null;
		var made = change(d.key);
		boolean existed = Boolean.TRUE.equals(d.item.existed());
		if (made != null && batch.own.has(made) || older(d.key) || d.here != null
				&& (same(d.here, t) || d.here.carriedOver != null && d.key.equals(d.here.carriedOver.get("key")))
				|| d.here == null && !d.known && existed && t.closed())
			d.outcome = DUPLICATE;
		else if (!d.known || d.here != null && d.here.lastChange == null)
			d.out(UNKNOWN);
		else if (d.here == null && existed)
			d.out(GONE);
		else if (d.here != null && changed(d.here))
			d.out(BOTH);
	}

	/** Names, sizes and formats as in normal calls. */
	private void check(Task t) {
		require(TigerTeamTasks.uuid(t.taskId).equals(t.taskId) && t.number > 0 && STATES.contains(t.status),
				"Invalid task");
		require(t.name != null && !t.name.isBlank() && t.name.codePointCount(0, t.name.length()) <= 120
				&& t.description != null && t.description.codePointCount(0, t.description.length()) <= 4000
				&& t.createdBy != null && t.createdAt != null, "Invalid text");
		require(Set.of("WORK", "REVIEW").contains(t.kind) && t.kind.equals("REVIEW") != t.subject.isEmpty(),
				"Invalid subject");
		if (!t.assignee.isEmpty() && !t.assignee.equals(TigerTeamTasks.ROLE))
			require(TigerTeamStore.validateAgentId(t.assignee, false).equals(t.assignee), "Invalid assignee");
		require(t.dependsOn.size() <= 20 && t.history.size() <= 20 && t.progress.size() <= 20, "Too many entries");
		t.requirements = engine.requirements(t.requirements);
		for (String id : t.references())
			require(TigerTeamTasks.uuid(id).equals(id) && !id.equals(t.taskId), "Invalid reference");
		require(t.held() || !t.status.equals("IN_PROGRESS"), "Invalid claim");
		if (t.held()) {
			require(!str(t.claim, "claimId").isEmpty(), "Invalid claim");
			TigerTeamStore.validateAgentId(t.holder(), false);
			Instant.parse(str(t.claim, "lastProgressAt"));
		}
	}

	/** Whether the two differ only in what the server manages. */
	private boolean same(Task a, Task b) {
		return content(a).equals(content(b));
	}

	private JsonNode content(Task task) {
		Task t = store.mapper.readValue(store.mapper.writeValueAsBytes(task), Task.class);
		TigerTeamTasks.resetAssignment(t);
		t.number = t.revision = t.position = 0;
		t.updatedAt = null;
		t.sourceEventSeq = null;
		t.lastChange = t.queueChange = null;
		t.carriedOver = null;
		if (!t.closed() && !t.held() && !t.status.equals("PROPOSED")) {
			t.status = "READY";
			t.blockedBy = t.reason = "";
		}
		return store.mapper.readTree(store.mapper.writeValueAsBytes(t));
	}

	private void leave(Decision d, List<Decision> tasks) {
		engine.replace(d.task().taskId, d.here);
		tasks.remove(d);
	}

	/** The next task that has to stay out, or null. */
	private Decision tooMuch(List<Decision> tasks) {
		var circle = engine.cycle();
		for (var d : tasks.reversed())
			if (circle.contains(d.task().taskId)) {
				d.out(CIRCLE);
				return d;
			}
		if (engine.tasks.values().stream().filter(t -> !t.closed()).count() <= OPEN)
			return null;
		Decision opened = null;
		for (var d : tasks)
			if (!d.task().closed() && (d.here == null || d.here.closed() && (opened == null || opened.here != null)))
				opened = d;
		if (opened != null)
			opened.out(MANY_OPEN);
		return opened;
	}

	/**
	 * The oldest closed tasks make room for new ones. Old work must not do that to the work here.
	 */
	private void limitClosed(List<Decision> tasks) {
		Set<String> needed = new HashSet<>();
		for (Task t : engine.tasks.values())
			if (!t.closed())
				needed.addAll(t.references());
		var extra = tasks.stream().filter(d -> d.here == null && d.task().closed() && !needed.contains(d.task().taskId))
				.sorted(Comparator.comparingLong(d -> d.task().closedAt)).toList();
		long closed = engine.tasks.values().stream().filter(Task::closed).count();
		for (var d : extra)
			if (closed > CLOSED) {
				d.out(MANY_CLOSED);
				leave(d, tasks);
				closed--;
			}
	}

	/** A number that was in use here keeps its meaning. */
	private void renumber(List<Decision> tasks) {
		long used = engine.counter;
		for (var d : tasks)
			if (d.here != null)
				d.task().number = d.here.number;
			else
				engine.count(d.numberThere);
		for (var d : tasks)
			if (d.here == null && d.numberThere <= used) {
				engine.count(engine.counter + 1);
				d.task().number = engine.counter;
			}
	}

	/** {@code last} collects the tasks that go to the end of their queue. */
	private void settle(Decision d, Set<String> left, List<Task> last) {
		Task t = d.task(), here = d.here;
		boolean end = busy && (here == null || !here.assignee.equals(t.assignee));
		if (busy && !end)
			t.position = here.position;
		t.revision = Math.max(t.revision, here == null ? 0 : here.revision);
		TigerTeamTasks.resetAssignment(t);
		if (t.held() && here != null && here.held() && str(here.claim, "claimId").equals(str(t.claim, "claimId"))) {
			// The same claim continues, but one agent works on one task at a time.
			for (Task other : engine.tasks.values())
				if (other != t && t.status.equals("IN_PROGRESS") && other.status.equals("IN_PROGRESS")
						&& other.holder().equals(t.holder())) {
					t.status = "BLOCKED";
					t.blockedBy = "AGENT";
					t.reason = other.label() + " is in progress";
				}
		} else if (!t.closed()) {
			String session = d.item.guid();
			if (t.held()) {
				d.worker = t.holder();
				session = str(t.claim, "agentGuid");
				if (!t.assignee.equals(TigerTeamTasks.ROLE))
					t.assignee = d.worker;
				TigerTeamTasks.archive(t, obj("claim", t.claim, "time", batch.now, "reason",
						d.worker + " worked on it on " + batch.machine + ". That claim does not count here."));
				t.claim = obj();
				t.status = "READY";
				t.blockedBy = "";
				end = true;
			}
			approval(d, session, left);
		}
		if (end && !t.closed())
			last.add(t);
		t.queueChange = here == null || !here.assignee.equals(t.assignee) ? null : here.queueChange;
		// On a detour, this names the machine where somebody worked on it.
		var first = t.carriedOver != null && d.key.equals(t.carriedOver.get("key")) ? t.carriedOver
				: obj("machine", batch.machine, "number", d.numberThere);
		t.carriedOver = obj("key", d.key, "machine", CarriedItems.plain(str(first, "machine")), "number",
				TigerTeamTasks.number(first, "number"), "termId", change.termId(), "taskRevision",
				change.taskRevision());
		engine.changed(t);
	}

	/** Open work must not start by itself if something about it is uncertain here. */
	private void approval(Decision d, String session, Set<String> left) {
		Task t = d.task();
		if (t.status.equals("PROPOSED")) {
			d.why.add("a proposal there");
			return;
		}
		if (d.here == null && busy)
			d.why.add("the tasks here changed too");
		if (!t.assignee.isEmpty() && !t.assignee.equals(TigerTeamTasks.ROLE)) {
			var member = engine.members.get(t.assignee);
			if (member == null || session == null || session.isEmpty() || !session.equals(member.agentGuid()))
				d.why.add(t.assignee + " is not known to be the same agent here");
		}
		if (!engine.tasks.keySet().containsAll(t.references()))
			d.why.add("a prerequisite is missing");
		else if (t.references().stream().anyMatch(left::contains))
			d.why.add("a prerequisite was not carried over");
		if (t.subject.containsKey("unavailable"))
			d.why.add("its document is not available here");
		if (d.why.isEmpty())
			return;
		t.status = "PROPOSED";
		t.blockedBy = "";
		t.reason = "Carried over from " + batch.machine + ": " + String.join(", ", d.why);
	}

	private void order(Decision d) throws SQLException {
		var made = change(d.key);
		var here = engine.queue(d.item.queue()).stream().map(t -> t.taskId).toList();
		var wanted = d.item.order() == null ? List.<String> of()
				: d.item.order().stream().filter(here::contains).distinct().toList();
		if (made != null && batch.own.has(made) || older(d.key)
				|| here.stream().filter(wanted::contains).toList().equals(wanted))
			d.outcome = DUPLICATE;
		else if (busy)
			d.out(ORDER);
		else {
			engine.order(d.item.queue(), wanted);
			d.outcome = CARRIED;
		}
	}

	// ── References ─────────────────────────────────────────────────────────

	/** Changes the references of a task to what they are here. */
	private void convert(CarryTask item) throws SQLException {
		Task t = item.task();
		if (t.sourceEventSeq != null && t.sourceEventSeq > batch.split.seq()) {
			var event = batch.place(channel, item.source());
			t.sourceEventSeq = event == null ? null : Long.valueOf(event.seq());
		}
		t.subject = references(t.subject);
		t.claim = references(t.claim);
		t.result = references(t.result);
		t.history = new ArrayList<>(t.history);
		for (int i = 0; i < t.history.size(); i++)
			t.history.set(i, references(t.history.get(i)));
		if (item.reviewed() != null && t.subject.get("document") instanceof String name
				&& !t.subject.containsKey("sha256")) {
			// The task fixes no version. It was about the document of that side.
			var found = find(name, 0, item.reviewed());
			if (found == null)
				t.subject.put("unavailable", true);
			else
				t.subject.put("document", found.get("document"));
		}
	}

	private Map<String, Object> references(Map<String, Object> map) throws SQLException {
		Map<String, Object> out = new LinkedHashMap<>();
		for (var entry : map.entrySet())
			out.put(entry.getKey(), entry.getValue() instanceof Map<?, ?> inner
					? references(store.mapper.convertValue(inner, TigerTeamTasks.MAP)) : entry.getValue());
		if (out.get("document") instanceof String name && out.get("sha256") instanceof String sha) {
			var found = find(name, TigerTeamTasks.number(out, "version"), sha);
			out.remove("unavailable");
			if (found == null)
				out.put("unavailable", true);
			else
				out.putAll(found);
		}
		return out;
	}

	/** Where a document has this content here. An approval must never count for another one. */
	private Map<String, Object> find(String name, long version, String sha) throws SQLException {
		if (version > 0 && number("version=? AND sha256=?", name, version, sha) > 0)
			return obj("document", name, "version", version);
		for (var row : CarriedItems.rows(c, "channel=? AND item_key LIKE 'D:%' AND outcome IN ('" + CARRIED + "','"
				+ BESIDE + "') AND target<>'' ORDER BY anchor_seq DESC", channel)) {
			var target = store.fromJson(row.target());
			if (!name.equals(target.get("of")) || !sha.equals(target.get("sha256")))
				continue;
			long carried = TigerTeamTasks.number(target, "version");
			if (CarriedItems.valid(c, row) && number("version=? AND sha256=?", str(target, "name"), carried, sha) > 0)
				return obj("document", target.get("name"), "version", carried);
		}
		long other = number("sha256=?", name, sha);
		return other == 0 ? null : obj("document", name, "version", other);
	}

	/** The last version of a document that meets the condition, or 0. */
	private long number(String condition, String name, Object ... values) throws SQLException {
		var all = new ArrayList<Object>(List.of(channel, name));
		all.addAll(List.of(values));
		return CarriedItems.number(c,
				"SELECT COALESCE(MAX(version),0) FROM document_revisions WHERE channel=? AND doc_name=? AND "
						+ condition,
				all.toArray());
	}

	// ── Report ─────────────────────────────────────────────────────────────

	/** Answers the summary, in the same transaction as the tasks. */
	private CarriedItem report(String key, List<Decision> fresh) throws SQLException {
		var known = CarriedItems.find(c, key);
		if (known != null)
			return known;
		long told = batch.told(channel, REPORT);
		if (told > 0)
			return batch.save(key, "", CARRIED, source(), "", told);
		var shown = fresh.stream().filter(d -> d.known || d.item != null && d.outcome.equals(NOT_CARRIED))
				.sorted(Comparator.comparingLong(d -> d.here != null ? d.here.number
						: d.item != null && d.task() != null ? d.task().number : Long.MAX_VALUE))
				.toList();
		if (shown.isEmpty())
			return batch.save(key, "", DUPLICATE, source(), "", CarriedItems.lastSeq(c));
		boolean asks = shown.stream().anyMatch(d -> !d.why.isEmpty() || d.reason.equals(BOTH));
		String title = (shown.stream().anyMatch(d -> d.outcome.equals(CARRIED)) ? "Tasks from %s were carried over"
				: shown.stream().anyMatch(d -> d.outcome.equals(NOT_CARRIED))
						? "Changed tasks from %s were not carried over"
						: "The changed tasks from %s were already here");
		Map<String, Object> details = new LinkedHashMap<>();
		details.put("kind", REPORT);
		details.put("subject", title.formatted(batch.machine));
		details.put("body", text(title.formatted("`" + batch.machine + "`"), shown));
		details.put("machine", batch.machine);
		if (sent.file() != null)
			details.put("file", sent.file());
		details.put("carryId", req.carryId());
		var summary = store.findEventBySeqInTx(c, batch.told(channel, CarriedItems.SUMMARY));
		if (summary != null) {
			details.put("threadSeq", summary.threadSeq() > 0 ? summary.threadSeq() : summary.seq());
			if (summary.threadSeq() > 0)
				details.put("replyToSeq", summary.seq());
			if (asks)
				details.put("broadcast", true);
		}
		var event = store.insertEvent(c, channel, EventType.MESSAGE_POSTED, CarriedItems.SYSTEM, null,
				String.valueOf(details.get("subject")), details, asks ? List.of("coordinator") : List.of(), batch.now,
				true);
		store.touchChannel(c, channel, batch.now);
		emitted.add(new StoreMutation(event, false, null));
		return batch.save(key, "", CARRIED, source(), "", event.seq());
	}

	private String text(String title, List<Decision> shown) {
		List<String> lines = new ArrayList<>();
		var carried = shown.stream().filter(d -> d.outcome.equals(CARRIED)).toList();
		var tasks = carried.stream().filter(d -> d.item.queue() == null).toList();
		Function<Decision, String> label = d -> d.task().label();
		var direct = tasks.stream().filter(d -> d.why.isEmpty()).toList();
		add(lines, direct.stream().filter(d -> d.here == null).toList(), n -> count(n, "new task"), label);
		add(lines, direct.stream().filter(d -> d.here != null).toList(), n -> count(n, "task") + " updated", label);
		add(lines, tasks.stream().filter(d -> !d.why.isEmpty()).toList(),
				n -> "**" + count(n, "task") + (n == 1 ? " waits" : " wait") + " for approval**",
				d -> d.task().label() + " (" + String.join(", ", d.why) + ")");
		add(lines, shown.stream().filter(d -> d.reason.equals(BOTH)).toList(),
				n -> "**" + count(n, "task") + " changed on both sides** and "
						+ (n == 1 ? "stays as it is" : "stay as they are") + " here",
				d -> d.here.label() + " (here " + state(d.here) + ", there " + state(d.task()) + ")");
		add(lines, tasks.stream().filter(d -> d.numberThere != d.task().number).toList(),
				n -> n == 1 ? "New number" : "New numbers", d -> "T-" + d.numberThere + " is now " + d.task().label());
		add(lines, tasks.stream().filter(d -> !d.worker.isEmpty()).toList(), n -> "To be claimed again",
				d -> d.task().label() + " (" + d.worker + ")");
		add(lines, carried.stream().filter(d -> d.item.queue() != null).toList(),
				n -> "The order of " + count(n, "queue") + " as on " + batch.machine, CarriedTasks::queue);
		add(lines, shown.stream().filter(d -> d.reason.equals(ORDER)).toList(),
				n -> "The order of " + count(n, "queue") + " stays as it is here, because " + ORDER,
				CarriedTasks::queue);
		Map<String, Integer> missing = new LinkedHashMap<>();
		for (var d : shown)
			if (d.outcome.equals(NOT_CARRIED) && !Set.of(BOTH, ORDER).contains(d.reason))
				missing.merge((d.key.startsWith("Q:") ? "queue" : "task") + "/" + d.reason, 1, Integer::sum);
		if (!missing.isEmpty())
			lines.add("Not carried over: " + String.join("; ", missing.entrySet().stream().map(e -> {
				var parts = e.getKey().split("/", 2);
				return (parts[0].equals("queue") ? "the order of " : "") + count(e.getValue(), parts[0]) + " ("
						+ parts[1] + ")";
			}).toList()));
		int same = (int) shown.stream().filter(d -> d.outcome.equals(DUPLICATE)).count();
		if (same > 0)
			lines.add(count(same, "change") + (same == 1 ? " was" : " were") + " already here");
		if (sent.file() != null)
			lines.add("Copy: `" + sent.file().replace('`', '\'') + "` on `"
					+ CarriedItems.plain(WorkingAlone.host(req.node())) + "`");
		return "**" + title + "**\n\n- " + String.join("\n- ", lines);
	}

	private static void add(
		List<String> lines, List<Decision> some, Function<Integer, String> what, Function<Decision, String> name) {
		if (some.isEmpty())
			return;
		boolean all = some.size() <= 50;
		lines.add(what.apply(some.size()) + ": "
				+ String.join(", ", some.stream().limit(all ? some.size() : LISTED).map(name).toList())
				+ (all ? "" : " and " + (some.size() - LISTED) + " more"));
	}

	private static String queue(Decision d) {
		return d.item.queue().isEmpty() ? "backlog" : d.item.queue();
	}

	private static String state(Task t) {
		return t.status + (!t.holder().isEmpty() ? " by " + t.holder()
				: !t.assignee.isEmpty() && !t.closed() ? " for " + t.assignee : "");
	}
}
