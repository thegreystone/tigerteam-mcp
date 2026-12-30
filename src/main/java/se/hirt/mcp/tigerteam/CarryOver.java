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
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Properties;
import java.util.Set;
import java.util.UUID;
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
import se.hirt.mcp.tigerteam.TigerTeamModel.ChannelEvent;
import se.hirt.mcp.tigerteam.TigerTeamModel.EventType;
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
	static final int CARRIES = 3;
	static final String WAITING = "WAITING", RUNNING = "RUNNING", DONE = "DONE", FAILED = "FAILED";
	static final int MAX_BATCH_BYTES = 4 * 1024 * 1024;
	/** Leaves room for the rest of the request, because a call is limited to 16 MB. */
	static final int MAX_ITEM_BYTES = 15 * 1024 * 1024;
	private static final long GIVE_UP_MS = Duration.ofDays(30).toMillis();
	private static final int SQLITE_CORRUPT = 11, SQLITE_NOTADB = 26;
	/** Messages of the server. Their content is covered by other means. */
	private static final Set<String> NOTICES = Set.of("TASK", TigerTeamModel.LOCK_EVENT_KIND, SavedHistories.KIND,
			CarriedItems.SUMMARY);
	private static final Logger LOG = Logger.getLogger(CarryOver.class);

	/** The Hub that takes over items now. */
	interface Hub {
		CarryReply send(CarryRequest request) throws Exception;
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
			return state.equals(WAITING) || state.equals(RUNNING);
		}
	}

	private final Node node;
	private final TigerTeamStore store;
	private final ObjectMapper mapper;
	private final AtomicBoolean active = new AtomicBoolean();
	private long pauseMs = 100, delayMs, next = System.nanoTime();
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
			var hub = node.carryTarget();
			if (hub == null || node.stopping())
				return;
			node.reportSavedHistories();
			if (store.waitingSplitReports(node.nodeId()).stream().anyMatch(r -> r.file().equals(job.file())))
				return;
			try (var copy = new Copy(job)) {
				state(job, RUNNING, "", job.tasks());
				if (new Transfer(job, copy, hub).run())
					state(job, DONE, "", copy.tasks.values().stream().mapToInt(Integer::intValue).sum());
			} catch (SQLException e) {
				int code = e.getErrorCode() & 0xff;
				if (code != SQLITE_CORRUPT && code != SQLITE_NOTADB)
					throw e;
				fail(job, "The copy is damaged");
			}
		}
	}

	private void fail(Job job, String reason) {
		LOG.warnf("Cannot carry over the changes in %s: %s", job.file(), reason);
		state(job, FAILED, reason, job.tasks());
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
			if (node.stopping())
				throw new InterruptedException();
			var reply = hub.send(new CarryRequest(store.clusterId(), store.storageInstanceId(), job.id(), node.nodeId(),
					copy.machine, copy.tail.terms(), copy.tail.seq(), channels, ask, items, summary));
			if (reply == null || !reply.ok())
				throw new IllegalStateException(
						reply == null || reply.reason() == null ? "no answer" : switch (reply.reason()) {
						case CarriedItems.BUSY -> "the Hub takes over the changes of another copy now";
						case CarriedItems.UNKNOWN_HISTORY -> "the Hub does not know the history of this copy";
						case CarriedItems.UNKNOWN_STORE -> "the Hub does not know this machine yet";
						default -> reply.reason();
						});
			return reply.results() == null ? List.of() : reply.results();
		}

		/** True if this store has the results of all items. */
		boolean run() throws Exception {
			var keys = new ArrayList<String>();
			for (var work : copy.channels.values()) {
				work.items.forEach(item -> keys.add(item.key()));
				keys.add(CarriedItems.summaryKey(job.id(), work.channel));
			}
			for (int i = 0; i < keys.size(); i += CarriedItems.MAX_ASKED)
				for (var row : send(null, keys.subList(i, Math.min(keys.size(), i + CarriedItems.MAX_ASKED)), null,
						null))
					known.add(row.key());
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
					send(channels, null, null, copy.summary(work, job.file()));
			}
			// The Hub may start with the next copy.
			send(null, List.of(), null, null);
			return arrived(keys);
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
		final Map<String, Integer> tasks;
		/** The machine whose Hub wrote the history. */
		final String machine;
		private final long after;
		private final CarriedItems.Sessions sessions;
		private final Map<Long, String> requests = new HashMap<>();
		private final Map<String, String> machines = new HashMap<>();
		private final Map<String, Integer> locks = new HashMap<>();

		Copy(Job job) throws SQLException {
			after = job.split().seq();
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
				tasks = TigerTeamStore.changedTasks(c, tail, job.split());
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
			tasks.keySet().forEach(channel -> channels.computeIfAbsent(channel, Work::new));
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
				if (row.anchorSeq() <= after || row.key().startsWith("S:") || !CarriedItems.valid(c, row)
						|| !seen.add(row.key()))
					continue;
				// This history took the item over from another one. Its key must not come back later.
				var event = store.findEventBySeqInTx(c, row.anchorSeq());
				var work = channels.computeIfAbsent(event.channel(), Work::new);
				var document = work.documents.get(Objects.requireNonNullElse(event.targetId(), ""));
				String holder = row.outcome().equals(CarriedItems.NOT_CARRIED) ? null
						: event.type() == EventType.MESSAGE_POSTED ? key(event)
								: document == null ? null : document.key;
				work.items.add(new Entry(row.key(), row.anchorSeq(), null, holder == null ? "" : holder));
			}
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

		CarrySummary summary(Work work, String file) {
			long items = work.items.stream().filter(i -> i.sameAs() == null).count();
			return new CarrySummary(work.channel, work.from, work.to, (int) items, locks.getOrDefault(work.channel, 0),
					tasks.getOrDefault(work.channel, 0), file);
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
