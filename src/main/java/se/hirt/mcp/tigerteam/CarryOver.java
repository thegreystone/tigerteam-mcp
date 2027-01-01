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

import java.nio.file.Files;
import java.nio.file.Path;
import java.sql.Connection;
import java.sql.SQLException;
import java.sql.Statement;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Properties;
import java.util.Set;
import java.util.TreeMap;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;

import org.jboss.logging.Logger;
import org.sqlite.JDBC;

import se.hirt.mcp.tigerteam.TigerTeamModel.CarriedItem;
import se.hirt.mcp.tigerteam.TigerTeamModel.CarryDocument;
import se.hirt.mcp.tigerteam.TigerTeamModel.CarryItem;
import se.hirt.mcp.tigerteam.TigerTeamModel.CarryMessage;
import se.hirt.mcp.tigerteam.TigerTeamModel.CarryRef;
import se.hirt.mcp.tigerteam.TigerTeamModel.CarryReply;
import se.hirt.mcp.tigerteam.TigerTeamModel.CarryRequest;
import se.hirt.mcp.tigerteam.TigerTeamModel.CarrySummary;
import se.hirt.mcp.tigerteam.TigerTeamModel.CarryTask;
import se.hirt.mcp.tigerteam.TigerTeamModel.CarryTasks;
import se.hirt.mcp.tigerteam.TigerTeamModel.ChannelEvent;
import se.hirt.mcp.tigerteam.TigerTeamModel.EventType;
import se.hirt.mcp.tigerteam.TigerTeamModel.TaskChange;
import tools.jackson.databind.ObjectMapper;

/**
 * Brings the work of a saved history into the one that continues. The store that saved the copy
 * reads it and sends the changes since the split to its Hub, which decides about each of them, see
 * {@link CarriedItems}.
 * <p>
 * The import that makes the copy also creates the job. It ends when this store itself has a result
 * for every item, because a Hub can disappear before anybody else has its last answers. Every
 * attempt starts with the first item. Those with a result cost only their key.
 */
final class CarryOver {
	static final String TABLE = "carry_over_jobs", PATH = "/api/cluster/carry-over";
	/** A Hub with this level of support takes items over, see {@link ClusterMerge#SUPPORT}. */
	static final int CARRIES = 3, CARRIES_TASKS = 4;
	/** With {@code TASKS_WAITING}, only tasks are left. The Hub cannot change its own yet. */
	static final String WAITING = "WAITING", RUNNING = "RUNNING", TASKS_WAITING = "TASKS_WAITING", DONE = "DONE",
			FAILED = "FAILED";
	static final int MAX_BATCH_BYTES = 4 * 1024 * 1024;
	/** Leaves room for the rest of the request, because a call is limited to 16 MB. */
	static final int MAX_ITEM_BYTES = 15 * 1024 * 1024;
	private static final long GIVE_UP_MS = Duration.ofDays(30).toMillis();
	private static final int SQLITE_CORRUPT = 11, SQLITE_NOTADB = 26;
	/** Messages of the server. Their content is covered by other means. */
	private static final Set<String> NOTICES = Set.of("TASK", TigerTeamModel.LOCK_EVENT_KIND, SavedHistories.KIND,
			CarriedItems.SUMMARY, CarriedTasks.REPORT);
	private static final Logger LOG = Logger.getLogger(CarryOver.class);

	/** The Hub that takes over items now. */
	interface Hub {
		CarryReply send(CarryRequest request) throws Exception;

		default boolean takesTasks() {
			return true;
		}
	}

	/** What {@link CarryOver} needs from the cluster service. */
	interface Node {
		String nodeId();

		/** Null while there is no Hub, or while this store does not follow it yet. */
		Hub carryTarget();

		/** The summary answers the notice about the split, so that has to come first. */
		void reportSavedHistories();

		boolean stopping();
	}

	/**
	 * @param tasks
	 *            how many changed tasks in the copy have not been carried over
	 */
	record Job(String id, String file, ClusterHistory.Split split, long sinceMs, String state, String reason,
			int tasks) {
		boolean open() {
			return state.equals(WAITING) || state.equals(RUNNING) || onlyTasks();
		}

		/** The first version with these jobs left the tasks in the copy and only counted them. */
		boolean onlyTasks() {
			return state.equals(TASKS_WAITING) || state.equals(DONE) && tasks > 0;
		}
	}

	private final Node node;
	private final TigerTeamStore store;
	private final ObjectMapper mapper;
	private final AtomicBoolean active = new AtomicBoolean();
	private long pauseMs = 100, delayMs, next = System.nanoTime();
	/** Copies that the Hub does not take yet, by job. The others go on without them. */
	private final Map<String, Pause> pauses = new ConcurrentHashMap<>();
	private int batchItems = CarriedItems.MAX_ITEMS;

	CarryOver(Node node, TigerTeamStore store, ObjectMapper mapper) {
		this.node = node;
		this.store = store;
		this.mapper = mapper;
	}

	void setPauseForTest(long millis) {
		pauseMs = millis;
	}

	void setBatchForTest(int items) {
		batchItems = items;
	}

	// ── Jobs ───────────────────────────────────────────────────────────────

	/** This table is local. Snapshots neither send nor replace it. */
	static void init(Connection c) throws SQLException {
		try (Statement st = c.createStatement()) {
			st.execute("""
					CREATE TABLE IF NOT EXISTS carry_over_jobs (
						carry_id TEXT PRIMARY KEY,
						file TEXT NOT NULL UNIQUE,
						split_term TEXT NOT NULL,
						split_seq INTEGER NOT NULL,
						split_progress INTEGER NOT NULL,
						split_task_revision INTEGER NOT NULL,
						since_ms INTEGER NOT NULL,
						state TEXT NOT NULL,
						reason TEXT NOT NULL DEFAULT '',
						tasks INTEGER NOT NULL DEFAULT 0
					)
					""");
		}
	}

	/** Belongs to the transaction of the import, so that a crash after it loses nothing. */
	static void add(Connection c, Path file, ClusterHistory.Split split) throws SQLException {
		try (var p = c.prepareStatement(
				"INSERT INTO carry_over_jobs(carry_id,file,split_term,split_seq,split_progress,split_task_revision,"
						+ "since_ms,state) VALUES(?,?,?,?,?,?,?,?)")) {
			p.setString(1, UUID.randomUUID().toString());
			p.setString(2, file.toString());
			p.setString(3, split.termId());
			p.setLong(4, split.seq());
			p.setLong(5, split.progress());
			p.setLong(6, split.taskRevision());
			p.setLong(7, System.currentTimeMillis());
			p.setString(8, WAITING);
			p.executeUpdate();
		}
	}

	/** By file, the oldest first. */
	static Map<String, Job> jobs(Connection c) throws SQLException {
		Map<String, Job> jobs = new LinkedHashMap<>();
		try (Statement st = c.createStatement();
				var rs = st.executeQuery("SELECT carry_id,file,split_term,split_seq,split_progress,split_task_revision,"
						+ "since_ms,state,reason,tasks FROM carry_over_jobs ORDER BY rowid")) {
			while (rs.next())
				jobs.put(rs.getString(2),
						new Job(rs.getString(1), rs.getString(2),
								new ClusterHistory.Split(rs.getString(3), rs.getLong(4), rs.getLong(5), rs.getLong(6)),
								rs.getLong(7), rs.getString(8), rs.getString(9), rs.getInt(10)));
		}
		return jobs;
	}

	private void state(Job job, String state, String reason, int tasks) {
		store.updateLocal(
				"UPDATE carry_over_jobs SET state=?,reason=?,tasks=? WHERE carry_id=? "
						+ "AND (state<>? OR reason<>? OR tasks<>?)",
				state, reason, tasks, job.id(), state, reason, tasks);
	}

	/** Starts a failed job again. False if there is none for this copy. */
	boolean retry(String file) {
		boolean found = store.updateLocal(
				"UPDATE carry_over_jobs SET state=?,reason='',since_ms=? WHERE file=? AND state=?", WAITING,
				System.currentTimeMillis(), file, FAILED) > 0;
		pauses.clear();
		synchronized (this) {
			delayMs = 0;
			next = System.nanoTime();
		}
		return found;
	}

	private List<Job> open() {
		try (var c = store.openConnection()) {
			return jobs(c).values().stream().filter(Job::open).toList();
		} catch (SQLException e) {
			throw new IllegalStateException("Cannot read the carry-over jobs", e);
		}
	}

	// ── Work ───────────────────────────────────────────────────────────────

	/** Works on all open jobs. Call it regularly. */
	void tick() {
		if (!active.compareAndSet(false, true))
			return;
		try {
			synchronized (this) {
				if (System.nanoTime() - next < 0)
					return;
			}
			if (!open().isEmpty())
				ReplicaSync.withLock(store.dataDirPath(), "carry-over", ignored -> {
					work();
					return true;
				});
			again(0);
		} catch (InterruptedException e) {
			Thread.currentThread().interrupt();
		} catch (Exception e) {
			LOG.infof("Carrying over saved changes has to wait: %s", e.getMessage() == null ? e : e.getMessage());
			LOG.debug("Carry-over", e);
			again(Math.min(60_000, Math.max(1000, 2 * delayMs)));
		} finally {
			active.set(false);
		}
	}

	private synchronized void again(long millis) {
		delayMs = millis;
		next = System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(millis);
	}

	private void work() throws Exception {
		// Another process may have finished some of them before this one got the lock.
		for (Job job : open()) {
			if (System.currentTimeMillis() - job.sinceMs() > GIVE_UP_MS) {
				fail(job, "No Hub took the changes over for 30 days");
				continue;
			}
			if (!Files.isRegularFile(Path.of(job.file()))) {
				fail(job, "The copy is missing");
				continue;
			}
			var pause = pauses.get(job.id());
			if (pause != null && System.nanoTime() - pause.next() < 0)
				continue;
			var hub = node.carryTarget();
			if (hub == null || node.stopping())
				return;
			if (job.onlyTasks() && !hub.takesTasks()) {
				later(job);
				continue;
			}
			node.reportSavedHistories();
			if (store.waitingSplitReports(node.nodeId()).stream().anyMatch(r -> r.file().equals(job.file())))
				continue;
			try (var copy = new Copy(job)) {
				if (!job.onlyTasks())
					state(job, RUNNING, "", job.tasks());
				String state = new Transfer(job, copy, hub).run();
				state(job, state, "",
						state.equals(DONE) ? 0 : copy.tasks.values().stream().mapToInt(t -> t.changed).sum());
				if (state.equals(TASKS_WAITING))
					later(job);
				else
					pauses.remove(job.id());
			} catch (Refused e) {
				LOG.infof("The changes in %s have to wait: %s", job.file(), e.getMessage());
				later(job);
			} catch (SQLException e) {
				int code = e.getErrorCode() & 0xff;
				if (code != SQLITE_CORRUPT && code != SQLITE_NOTADB)
					throw e;
				fail(job, "The copy is damaged");
			}
		}
	}

	private void later(Job job) {
		pauses.compute(job.id(), (id, last) -> {
			long millis = last == null ? 1000 : Math.min(60_000, 2 * last.millis());
			return new Pause(millis, System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(millis));
		});
	}

	private void fail(Job job, String reason) {
		LOG.warnf("Cannot carry over the changes in %s: %s", job.file(), reason);
		state(job, FAILED, reason, job.tasks());
	}

	private record Pause(long millis, long next) {
	}

	/** The Hub answered, but does not take this copy now. */
	private static final class Refused extends Exception {
		private static final long serialVersionUID = 1L;

		Refused(String reason) {
			super(reason);
		}
	}

	/** One attempt for one copy. */
	private final class Transfer {
		private final Job job;
		private final Copy copy;
		private final Hub hub;
		private final Set<String> known = new HashSet<>();

		Transfer(Job job, Copy copy, Hub hub) {
			this.job = job;
			this.copy = copy;
			this.hub = hub;
		}

		private List<CarriedItem> send(
			Map<String, String> channels, List<String> ask, List<CarryItem> items, CarrySummary summary)
				throws Exception {
			return checked(call(channels, ask, items, summary, null)).results();
		}

		private CarryReply call(
			Map<String, String> channels, List<String> ask, List<CarryItem> items, CarrySummary summary,
			CarryTasks tasks) throws Exception {
			if (node.stopping())
				throw new InterruptedException();
			return hub.send(request(channels, ask, items, summary, tasks));
		}

		private CarryRequest request(
			Map<String, String> channels, List<String> ask, List<CarryItem> items, CarrySummary summary,
			CarryTasks tasks) {
			return new CarryRequest(store.clusterId(), store.storageInstanceId(), job.id(), node.nodeId(), copy.machine,
					copy.tail.terms(), copy.tail.seq(), channels, ask, items, summary, tasks);
		}

		private static CarryReply checked(CarryReply reply) throws Refused {
			if (reply == null || !reply.ok() || reply.results() == null)
				throw new Refused(reply == null || reply.reason() == null ? "no answer" : switch (reply.reason()) {
				case CarriedItems.BUSY -> "the Hub takes over the changes of another copy now";
				case CarriedItems.UNKNOWN_HISTORY -> "the Hub does not know the history of this copy";
				case CarriedItems.UNKNOWN_STORE -> "the Hub does not know this machine yet";
				default -> reply.reason();
				});
			return reply;
		}

		/** The state of the job after this attempt. */
		String run() throws Exception {
			boolean tasks = hub.takesTasks();
			var keys = new ArrayList<String>();
			for (var work : copy.channels.values()) {
				work.items.forEach(item -> keys.add(item.key()));
				keys.add(CarriedItems.summaryKey(job.id(), work.channel));
			}
			if (tasks)
				for (var work : copy.tasks.values())
					keys.addAll(work.keys(job.id()));
			for (int i = 0; i < keys.size(); i += CarriedItems.MAX_ASKED)
				for (var row : send(null, keys.subList(i, Math.min(keys.size(), i + CarriedItems.MAX_ASKED)), null,
						null))
					known.add(row.key());
			// The Hub ignores those that it has. They are few, and events can refer to every one of them.
			if (!copy.operatorNames.isEmpty())
				checked(hub.send(new CarryRequest(store.clusterId(), store.storageInstanceId(), job.id(), node.nodeId(),
						copy.machine, copy.tail.terms(), copy.tail.seq(), null, null, null, null, null,
						copy.operatorNames)));
			for (var work : copy.channels.values()) {
				var channels = Map.of(work.channel, copy.description(work.channel));
				List<CarryItem> batch = new ArrayList<>();
				long bytes = 0;
				for (var entry : work.items) {
					if (known.contains(entry.key()))
						continue;
					var item = copy.read(work.channel, entry);
					int size = mapper.writeValueAsBytes(item).length;
					if (size > MAX_ITEM_BYTES) {
						item = new CarryItem(item.at(), item.channel(), item.machine(), null, null, null, "too large");
						size = 1000;
					}
					if (!batch.isEmpty() && (batch.size() == batchItems || bytes + size > MAX_BATCH_BYTES)) {
						deliver(channels, batch);
						bytes = 0;
					}
					batch.add(item);
					bytes += size;
				}
				if (!batch.isEmpty())
					deliver(channels, batch);
				if (!known.contains(CarriedItems.summaryKey(job.id(), work.channel)))
					send(channels, null, null, copy.summary(work, job.file(), tasks ? known : null));
			}
			for (var work : copy.tasks.values())
				if (tasks && !known.containsAll(work.keys(job.id())) && !tasks(work)) {
					copy.tasks.values().forEach(w -> keys.removeAll(w.keys(job.id())));
					tasks = false;
				}
			// The Hub may start with the next copy.
			send(null, List.of(), null, null);
			return !arrived(keys) ? RUNNING : tasks || copy.tasks.isEmpty() ? DONE : TASKS_WAITING;
		}

		/** Sends the tasks of one channel. False if the Hub cannot change tasks yet. */
		private boolean tasks(TaskWork work) throws Exception {
			var items = work.items.stream().filter(i -> !known.contains(i.key())).toList();
			var channels = Map.of(work.channel, copy.description(work.channel));
			var keys = items.stream().map(TaskEntry::key).toList();
			List<String> parts = new ArrayList<>();
			List<StringBuilder> texts = new ArrayList<>();
			// What each call needs besides the tasks: the keys, a hash for each part, and a few numbers.
			long rest = 100 + 70L * items.size()
					+ mapper.writeValueAsBytes(
							request(channels, null, null, null, new CarryTasks(work.channel, copy.tail.taskRevision(),
									keys, List.copyOf(work.earlier), List.of(), 0L, null, null, job.file()))).length;
			long bytes = 0, room = 0;
			int count = 0;
			for (var item : items) {
				String text = mapper.writeValueAsString(copy.read(work.channel, item));
				// It goes as text inside JSON, so this is what it needs there.
				int size = mapper.writeValueAsBytes(text).length;
				bytes += size > MAX_ITEM_BYTES ? CarriedTasks.MAX_BYTES + 1 : size;
				if (bytes > CarriedTasks.MAX_BYTES) {
					// The Hub gives them their results without the content.
					texts.clear();
					break;
				}
				if (texts.isEmpty() || count == batchItems || room + size > MAX_BATCH_BYTES) {
					texts.add(new StringBuilder());
					count = 0;
					room = rest;
				}
				texts.getLast().append(count++ == 0 ? "[" : ",").append(text);
				room += size;
			}
			texts.forEach(text -> parts.add(text.append(']').toString()));
			var hashes = parts.stream().map(CarriedTasks::hash).toList();
			Integer part = null;
			for (int i = 0; i <= 2 * parts.size() + 1; i++) {
				var reply = call(channels, null, null, null,
						new CarryTasks(work.channel, copy.tail.taskRevision(), keys, List.copyOf(work.earlier), hashes,
								bytes, part, part == null ? null : parts.get(part), job.file()));
				if (reply != null && CarriedItems.TASKS_PENDING.equals(reply.reason()))
					return false;
				checked(reply);
				if (reply.missing() == null || reply.missing().isEmpty()) {
					var results = new HashSet<>(known);
					reply.results().forEach(row -> results.add(row.key()));
					if (!results.containsAll(work.keys(job.id())))
						throw new IllegalStateException("the Hub gave no result for some tasks");
					Thread.sleep(pauseMs);
					return true;
				}
				part = reply.missing().getFirst();
				Thread.sleep(pauseMs);
			}
			throw new IllegalStateException("the Hub lost parts of the tasks");
		}

		private void deliver(Map<String, String> channels, List<CarryItem> batch) throws Exception {
			var results = new HashSet<String>();
			for (var row : send(channels, null, List.copyOf(batch), null))
				results.add(row.key());
			for (var item : batch)
				if (!results.contains(item.at().key()))
					throw new IllegalStateException("the Hub gave no result for " + item.at().key());
			batch.clear();
			// Others want to write too.
			Thread.sleep(pauseMs);
		}

		private boolean arrived(List<String> keys) throws InterruptedException {
			for (int i = 0; i < 25; i++) {
				if (store.carried().known(keys).size() == new HashSet<>(keys).size())
					return true;
				if (node.stopping())
					return false;
				Thread.sleep(200);
			}
			return false;
		}
	}

	// ── The copy ───────────────────────────────────────────────────────────

	/** An item of the copy without its content. */
	private record Entry(String key, long seq, DocumentChange document, String sameAs) {
	}

	/** What happened to one document since the split. */
	private static final class DocumentChange {
		final String name;
		String key, baseSha;
		Long baseVersion;
		long contentSeq, accessSeq;
		boolean existed, recreated, deleted;
		int versions;
		ChannelEvent last;

		DocumentChange(String name) {
			this.name = name;
		}
	}

	/** A task or a queue of the copy. {@code queue} is null for a task. */
	private record TaskEntry(String key, TigerTeamTasks.Task task, String queue, List<String> order) {
	}

	/** The changed tasks of one channel. */
	private static final class TaskWork {
		final String channel;
		final List<TaskEntry> items = new ArrayList<>();
		/** Keys that this history took over from others. */
		final Set<String> earlier = new LinkedHashSet<>();
		/** How many of the tasks and queues changed for sure. */
		int changed, queues;

		TaskWork(String channel) {
			this.channel = channel;
		}

		List<String> keys(String carryId) {
			List<String> keys = new ArrayList<>(earlier);
			items.forEach(item -> keys.add(item.key()));
			keys.add(CarriedTasks.reportKey(carryId, channel));
			return keys;
		}
	}

	private static final class Work {
		final String channel;
		final List<Entry> items = new ArrayList<>();
		final Map<String, DocumentChange> documents = new LinkedHashMap<>();
		String from, to;

		Work(String channel) {
			this.channel = channel;
		}

		void at(String time) {
			if (from == null || time.compareTo(from) < 0)
				from = time;
			if (to == null || time.compareTo(to) > 0)
				to = time;
		}
	}

	/** The changes since the split. The file is never written. */
	private final class Copy implements AutoCloseable {
		private final Connection c;
		final ClusterHistory.Tail tail;
		final Map<String, Work> channels = new LinkedHashMap<>();
		final Map<String, TaskWork> tasks = new LinkedHashMap<>();
		/** All of them, because old events refer to old names. */
		final List<OperatorNamesStore.ReplicatedOperatorName> operatorNames = new ArrayList<>();
		private final ClusterHistory.Split split;
		/** The machine whose Hub wrote the history. */
		final String machine;
		private final long after;
		private final CarriedItems.Sessions sessions;
		private final Map<Long, String> requests = new HashMap<>();
		private final Map<String, String> machines = new HashMap<>();
		private final Map<String, Integer> locks = new HashMap<>();
		/** By channel, the tasks that were there before the split. */
		private final Map<String, Set<String>> before = new HashMap<>();

		Copy(Job job) throws SQLException {
			split = job.split();
			after = split.seq();
			c = JDBC.createConnection("jdbc:sqlite:" + Path.of(job.file()).toUri() + "?mode=ro&immutable=1",
					new Properties());
			try {
				tail = ClusterHistory.tail(c);
				if (!tail.known())
					throw new SQLException("The copy has no terms", "", SQLITE_CORRUPT);
				sessions = new CarriedItems.Sessions(c);
				query("SELECT storage_instance_id,node_id FROM cluster_voters",
						rs -> machines.put(rs.getString(1), WorkingAlone.host(rs.getString(2))));
				machine = machine(tail.terms().getLast().hubStorageInstanceId());
				query("SELECT result_version,request_id FROM processed_requests WHERE op='postMessage'",
						rs -> requests.put(rs.getLong(1), rs.getString(2)));
				query("SELECT channel,COUNT(*) FROM channel_locks WHERE acquired_seq>" + after + " GROUP BY channel",
						rs -> locks.put(rs.getString(1), rs.getInt(2)));
				// An older version made the copy if it has no such table.
				if (exists(OperatorNamesStore.TABLE))
					operatorNames.addAll(OperatorNamesStore.exportRows(c));
				readTasks();
				readChanges();
			} catch (SQLException | RuntimeException e) {
				c.close();
				throw e;
			}
		}

		@Override
		public void close() throws SQLException {
			c.close();
		}

		private interface Row {
			void read(java.sql.ResultSet rs) throws SQLException;
		}

		private void query(String sql, Row row, Object ... values) throws SQLException {
			try (var p = c.prepareStatement(sql)) {
				for (int i = 0; i < values.length; i++)
					p.setObject(i + 1, values[i]);
				try (var rs = p.executeQuery()) {
					while (rs.next())
						row.read(rs);
				}
			}
		}

		private boolean exists(String table) throws SQLException {
			var found = new boolean[1];
			query("SELECT 1 FROM sqlite_master WHERE type='table' AND name=?", rs -> found[0] = true, table);
			return found[0];
		}

		private String machine(String storageId) {
			var known = machines.get(storageId);
			return known != null && !known.isBlank() ? known : WorkingAlone.host(node.nodeId());
		}

		private TigerTeamModel.ClusterTerm term(long seq) {
			var terms = tail.terms();
			for (int i = terms.size() - 1; i > 0; i--)
				if (terms.get(i).startAfterSeq() < seq)
					return terms.get(i);
			return terms.getFirst();
		}

		private String key(ChannelEvent event) {
			String first = CarriedItems.originKey(event);
			return first != null ? first : "M:" + term(event.seq()).termId() + ":" + event.seq();
		}

		private void readChanges() throws SQLException {
			Map<String, List<Entry>> messages = new HashMap<>();
			Set<String> seen = new HashSet<>();
			query("SELECT * FROM channel_events WHERE seq>? ORDER BY seq", rs -> {
				var e = store.readEvent(rs);
				if (ClusterHistory.housekeeping(e))
					return;
				var work = channels.computeIfAbsent(e.channel(), Work::new);
				switch (e.type()) {
				case MESSAGE_POSTED -> {
					if (!isMessage(e))
						return;
					String key = key(e);
					if (seen.add(key))
						messages.computeIfAbsent(e.channel(), n -> new ArrayList<>())
								.add(new Entry(key, e.seq(), null, null));
				}
				case DOCUMENT_CREATED, DOCUMENT_UPDATED, DOCUMENT_DELETED, PERMISSIONS_UPDATED ->
					changed(work.documents.computeIfAbsent(e.targetId(), DocumentChange::new), e);
				default -> {
					return;
				}
				}
				work.at(e.createdAt());
			}, after);
			for (var work : tasks.values())
				if (work.changed + work.queues > 0)
					channels.computeIfAbsent(work.channel, Work::new);
			tasks.values().forEach(work -> work.items.forEach(item -> seen.add(item.key())));
			for (var work : channels.values()) {
				for (var d : work.documents.values()) {
					base(work.channel, d);
					// Something that was only there for a while has nothing to carry over.
					if (d.deleted && !d.existed)
						continue;
					long seq = d.last == null ? d.accessSeq : d.contentSeq;
					String first = d.last == null ? null : CarriedItems.originKey(d.last);
					d.key = first != null ? first
							: "D:" + term(seq).termId() + ":" + seq + ":" + work.channel + "/" + d.name;
					if (seen.add(d.key))
						work.items.add(new Entry(d.key, seq, d, null));
				}
				work.items.addAll(messages.getOrDefault(work.channel, List.of()));
			}
			for (var row : CarriedItems.export(c, null)) {
				if (row.anchorSeq() <= after || row.key().startsWith("S:") || row.key().startsWith("R:")
						|| !CarriedItems.valid(c, row) || !seen.add(row.key()))
					continue;
				// This history took the item over from another one. Its key must not come back later.
				var event = store.findEventBySeqInTx(c, row.anchorSeq());
				if (row.key().startsWith("T:") || row.key().startsWith("Q:")) {
					tasks.computeIfAbsent(event.channel(), TaskWork::new).earlier.add(row.key());
					continue;
				}
				var work = channels.computeIfAbsent(event.channel(), Work::new);
				var document = work.documents.get(Objects.requireNonNullElse(event.targetId(), ""));
				String holder = row.outcome().equals(CarriedItems.NOT_CARRIED) ? null
						: event.type() == EventType.MESSAGE_POSTED ? key(event)
								: document == null ? null : document.key;
				work.items.add(new Entry(row.key(), row.anchorSeq(), null, holder == null ? "" : holder));
			}
		}

		private void readTasks() throws SQLException {
			Map<String, List<TigerTeamTasks.Task>> all = new LinkedHashMap<>();
			query("SELECT channel,payload FROM channel_tasks WHERE channel IN (SELECT name FROM channels) "
					+ "ORDER BY channel,item_key", rs -> {
						var t = mapper.readValue(rs.getString(2), TigerTeamTasks.Task.class);
						all.computeIfAbsent(rs.getString(1), n -> new ArrayList<>()).add(t);
						String key;
						if (t.lastChange == null)
							key = CarriedTasks.UNKNOWN_KEY + CarriedTasks.hash(rs.getString(2)) + ":" + t.taskId;
						else if (ClusterHistory.later(t.lastChange, tail, split))
							key = key(t);
						else
							return;
						var work = tasks.computeIfAbsent(rs.getString(1), TaskWork::new);
						work.items.add(new TaskEntry(key, t, null, null));
						if (t.lastChange != null)
							work.changed++;
					});
			// Orders that this history took over from others. They keep their keys.
			Map<String, List<CarriedItem>> orders = new HashMap<>();
			for (var row : CarriedItems.export(c, null))
				if (row.key().startsWith("Q:"))
					orders.computeIfAbsent(CarriedTasks.subject(row.key()), n -> new ArrayList<>()).add(row);
			for (var channel : all.entrySet()) {
				Map<String, List<TigerTeamTasks.Task>> queues = new TreeMap<>();
				channel.getValue().stream().filter(t -> !t.closed() && !t.status.equals("PROPOSED"))
						.sorted(TigerTeamTasks.ORDER)
						.forEach(t -> queues.computeIfAbsent(t.assignee, n -> new ArrayList<>()).add(t));
				for (var one : queues.entrySet()) {
					String queue = one.getKey(), of = channel.getKey() + "/" + queue;
					var list = one.getValue();
					var last = list.stream().map(t -> t.queueChange)
							.filter(change -> ClusterHistory.later(change, tail, split))
							.max(Comparator.comparingInt((TaskChange change) -> position(change.termId()))
									.thenComparingLong(TaskChange::taskRevision));
					if (last.isEmpty())
						continue;
					String first = CarriedTasks.orderKey(store, c, orders.get("Q:" + of), last.get());
					var work = tasks.computeIfAbsent(channel.getKey(), TaskWork::new);
					work.items.add(new TaskEntry(
							first != null ? first
									: "Q:" + last.get().termId() + ":" + last.get().taskRevision() + ":" + of,
							null, queue, list.stream().map(t -> t.taskId).toList()));
					work.queues++;
				}
			}
		}

		private int position(String termId) {
			for (int i = 0; i < tail.terms().size(); i++)
				if (tail.terms().get(i).termId().equals(termId))
					return i;
			return -1;
		}

		/** A task that nobody changed since it was carried over keeps its key. */
		private static String key(TigerTeamTasks.Task t) {
			var from = t.carriedOver;
			return CarriedTasks.marks(from, t.lastChange) ? String.valueOf(from.get("key"))
					: "T:" + t.lastChange.termId() + ":" + t.lastChange.taskRevision() + ":" + t.taskId;
		}

		private static boolean isMessage(ChannelEvent e) {
			return !"system".equals(e.actorId()) && !ApprovalStore.bySystem(e)
					&& !NOTICES.contains(String.valueOf(e.details().get("kind")));
		}

		private static void changed(DocumentChange d, ChannelEvent e) {
			if (e.type() == EventType.PERMISSIONS_UPDATED) {
				d.accessSeq = e.seq();
				return;
			}
			d.last = e;
			d.contentSeq = e.seq();
			d.deleted = e.type() == EventType.DOCUMENT_DELETED;
			d.recreated |= e.type() != EventType.DOCUMENT_UPDATED;
			if (!d.deleted)
				d.versions++;
		}

		/** The document at the split. The two histories are equal up to there. */
		private void base(String channel, DocumentChange d) throws SQLException {
			query("""
					SELECT * FROM channel_events WHERE channel=? AND target_id=? AND seq<=?
					AND event_type IN ('DOCUMENT_CREATED','DOCUMENT_UPDATED','DOCUMENT_DELETED') ORDER BY seq DESC LIMIT 1
					""",
					rs -> {
						var e = store.readEvent(rs);
						d.existed = e.type() != EventType.DOCUMENT_DELETED;
						if (d.existed && !d.recreated && e.details().get("version") instanceof Number version
								&& e.details().get("sha256") instanceof String sha) {
							d.baseVersion = version.longValue();
							d.baseSha = sha;
						}
					}, channel, d.name, after);
		}

		String description(String channel) throws SQLException {
			var text = new String[] {""};
			query("SELECT description FROM channels WHERE name=?",
					rs -> text[0] = Objects.requireNonNullElse(rs.getString(1), ""), channel);
			return text[0];
		}

		/** {@code known} has the keys with a result, or is null if the Hub does not take tasks. */
		CarrySummary summary(Work work, String file, Set<String> known) {
			long items = work.items.stream().filter(i -> i.sameAs() == null).count();
			var t = tasks.get(work.channel);
			var follow = t == null ? List.<TaskEntry> of() : t.items.stream().filter(
					i -> !i.key().startsWith(CarriedTasks.UNKNOWN_KEY) && (known == null || !known.contains(i.key())))
					.toList();
			int queues = (int) follow.stream().filter(i -> i.queue() != null).count();
			return new CarrySummary(work.channel, work.from, work.to, (int) items, locks.getOrDefault(work.channel, 0),
					follow.size() - queues, file, known == null ? null : queues);
		}

		CarryTask read(String channel, TaskEntry entry) throws SQLException {
			var t = entry.task();
			if (t == null)
				return new CarryTask(entry.key(), null, null, null, null, null, entry.queue(), entry.order());
			if (before.get(channel) == null) {
				var ids = new HashSet<String>();
				query("SELECT DISTINCT target_id FROM channel_events WHERE channel=? AND seq<=? "
						+ "AND event_type='MESSAGE_POSTED' AND target_id IS NOT NULL", rs -> ids.add(rs.getString(1)),
						channel, after);
				before.put(channel, ids);
			}
			String reviewed = null;
			if (t.subject.get("document") instanceof String name && !t.subject.containsKey("sha256")) {
				var doc = store.findRawDoc(c, channel, name);
				reviewed = doc == null ? null : doc.sha256();
			}
			return new CarryTask(entry.key(), t, before.get(channel).contains(t.taskId), ref(t.sourceEventSeq),
					sessions.members(channel).get(t.assignee), reviewed, null, null);
		}

		CarryItem read(String channel, Entry entry) throws SQLException {
			var at = new CarryRef(entry.seq(), entry.key());
			String from = machine(term(entry.seq()).hubStorageInstanceId());
			if (entry.sameAs() != null)
				return new CarryItem(at, channel, from, null, null, entry.sameAs(), null);
			return entry.document() == null
					? new CarryItem(at, channel, from, message(channel, entry), null, null, null)
					: new CarryItem(at, channel, from, null, document(channel, entry.document()), null, null);
		}

		private CarryRef ref(Object number) throws SQLException {
			if (!(number instanceof Number n) || n.longValue() <= 0)
				return null;
			var event = store.findEventBySeqInTx(c, n.longValue());
			return event == null ? null : new CarryRef(event.seq(), key(event));
		}

		private CarryMessage message(String channel, Entry entry) throws SQLException {
			var e = store.findEventBySeqInTx(c, entry.seq());
			var d = e.details();
			return new CarryMessage(e.actorId(), sessions.of(channel, e.actorId()).at(e.seq()),
					String.valueOf(d.get("kind")), d.get("subject") instanceof String s ? s : null,
					d.get("body") instanceof String s ? s : null, e.mentions(), e.createdAt(), ref(d.get("threadSeq")),
					ref(d.get("replyToSeq")), e.threadBroadcast() ? true : null, requests.get(e.seq()), earlier(e));
		}

		private static Map<String, Object> earlier(ChannelEvent e) {
			if (CarriedItems.originKey(e) == null)
				return null;
			Map<String, Object> origin = new LinkedHashMap<>();
			((Map<?, ?>) e.details().get(CarriedItems.ORIGIN)).forEach((k, v) -> origin.put(String.valueOf(k), v));
			return origin;
		}

		private CarryDocument document(String channel, DocumentChange d) throws SQLException {
			var doc = store.findRawDoc(c, channel, d.name);
			if (doc == null)
				return new CarryDocument(d.name, CarriedItems.DELETED, null, null, null, d.versions, null, null, null,
						null, d.last.createdAt(), null, null, null, null, null, null);
			var access = sessions.access(store, doc);
			boolean content = d.last != null;
			return new CarryDocument(d.name,
					!content ? CarriedItems.ACCESS : d.existed ? CarriedItems.CONTENT : CarriedItems.NEW,
					content ? doc.content() : null, doc.mimeType(), doc.sha256(), d.versions, d.baseVersion, d.baseSha,
					doc.updatedBy(), content && d.last.details().get("summary") instanceof String s ? s : null,
					content ? d.last.createdAt() : doc.updatedAt(), doc.createdBy(), doc.coordinatorAccess(),
					doc.collaboratorAccess(), access.exceptions(), access.guids(), content ? earlier(d.last) : null);
		}
	}
}
