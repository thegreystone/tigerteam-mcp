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

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.sql.Connection;
import tools.jackson.core.type.TypeReference;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.util.ArrayList;
import java.util.Properties;
import java.util.HexFormat;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.UUID;

import tools.jackson.databind.ObjectMapper;
import se.hirt.mcp.tigerteam.TigerTeamModel.ClusterSnapshot;
import se.hirt.mcp.tigerteam.TigerTeamModel.TaskAncestor;
import se.hirt.mcp.tigerteam.TigerTeamModel.TaskRow;
import se.hirt.mcp.tigerteam.TigerTeamModel.TaskStamp;

/** Task state has its own history because an event tail cannot order quiet progress or a fork. */
final class TigerTeamTaskReplication {
	static final String TASKS = "channel_tasks", COUNTERS = "channel_task_counters", REQUESTS = "channel_task_requests";
	private static final List<String> TABLES = List.of(TASKS, COUNTERS, REQUESTS);

	private TigerTeamTaskReplication() {
	}

	static void init(Connection c) throws SQLException {
		// An old Hub replaces every channel row. A cascade would silently discard newer tasks.
		try (Statement s = c.createStatement()) {
			for (String table : TABLES)
				s.executeUpdate("CREATE TABLE IF NOT EXISTS " + table
						+ " (channel TEXT NOT NULL, item_key TEXT NOT NULL, payload TEXT NOT NULL, PRIMARY KEY(channel,item_key)) WITHOUT ROWID");
			s.executeUpdate("CREATE UNIQUE INDEX IF NOT EXISTS task_request_id ON channel_task_requests(item_key)");
		}
	}

	record State(TaskStamp stamp, String history, List<TaskAncestor> ancestors) {
		Map<String, Object> fields() {
			return Map.of("taskEpoch", stamp.taskEpoch(), "taskRevision", stamp.taskRevision(), "taskDigest",
					stamp.taskDigest(), "taskHistoryId", history, "taskAncestors", ancestors);
		}
	}

	record Snapshot(State state, List<TaskRow> tasks, List<TaskRow> counters, List<TaskRow> requests) {
	}

	static State state(Connection c, ObjectMapper mapper) throws SQLException {
		try (Statement s = c.createStatement();
				ResultSet r = s.executeQuery(
						"SELECT task_epoch,task_revision,task_digest,task_history_id,task_ancestors FROM cluster_meta WHERE id=1")) {
			if (!r.next())
				throw new SQLException("Missing cluster metadata");
			return new State(new TaskStamp(r.getLong(1), r.getLong(2), r.getString(3)), r.getString(4),
					mapper.readValue(r.getString(5), new TypeReference<List<TaskAncestor>>() {
					}));
		}
	}

	static TaskStamp stamp(Connection c) throws SQLException {
		try (Statement s = c.createStatement();
				ResultSet r = s
						.executeQuery("SELECT task_epoch,task_revision,task_digest FROM cluster_meta WHERE id=1")) {
			if (!r.next())
				throw new SQLException("Missing task state");
			return new TaskStamp(r.getLong(1), r.getLong(2), r.getString(3));
		}
	}

	static void saveState(Connection c, ObjectMapper mapper, State state) throws SQLException {
		try (PreparedStatement p = c.prepareStatement(
				"UPDATE cluster_meta SET task_epoch=?,task_revision=?,task_digest=?,task_history_id=?,task_ancestors=? WHERE id=1")) {
			p.setLong(1, state.stamp().taskEpoch());
			p.setLong(2, state.stamp().taskRevision());
			p.setString(3, state.stamp().taskDigest());
			p.setString(4, state.history());
			p.setString(5, mapper.writeValueAsString(state.ancestors()));
			if (p.executeUpdate() != 1)
				throw new SQLException("Missing cluster metadata");
		}
	}

	static State advance(Connection c, ObjectMapper mapper, long epoch, boolean establish) throws SQLException {
		State previous = state(c, mapper);
		List<TaskAncestor> ancestors = new ArrayList<>(previous.ancestors());
		if (establish && !previous.history().isEmpty()) {
			ancestors.addFirst(new TaskAncestor(previous.history(), previous.stamp().taskRevision(),
					previous.stamp().taskDigest()));
			if (ancestors.size() > 20)
				ancestors.removeLast();
		}
		State next = new State(new TaskStamp(epoch, Math.addExact(previous.stamp().taskRevision(), 1L), digest(c)),
				establish ? UUID.randomUUID().toString() : previous.history(), ancestors);
		saveState(c, mapper, next);
		return next;
	}

	static int compare(TaskStamp a, TaskStamp b) {
		int epoch = Long.compare(a.taskEpoch(), b.taskEpoch());
		return epoch != 0 ? epoch : Long.compare(a.taskRevision(), b.taskRevision());
	}

	static boolean conflict(TaskStamp peer, TaskStamp ours) {
		return peer != null && (compare(peer, ours) > 0
				|| compare(peer, ours) == 0 && !Objects.equals(peer.taskDigest(), ours.taskDigest()));
	}

	static List<TaskRow> rows(Connection c, String table, String channel) throws SQLException {
		List<TaskRow> rows = new ArrayList<>();
		try (PreparedStatement p = c.prepareStatement("SELECT channel,item_key,payload FROM " + table
				+ (channel == null ? "" : " WHERE channel=?") + " ORDER BY channel,item_key")) {
			if (channel != null)
				p.setString(1, channel);
			try (ResultSet r = p.executeQuery()) {
				while (r.next())
					rows.add(new TaskRow(r.getString(1), r.getString(2), r.getString(3)));
			}
		}
		return rows;
	}

	static void put(Connection c, String table, TaskRow row) throws SQLException {
		try (PreparedStatement p = c
				.prepareStatement("INSERT OR REPLACE INTO " + table + "(channel,item_key,payload) VALUES(?,?,?)")) {
			p.setString(1, row.channel());
			p.setString(2, row.key());
			p.setString(3, row.payload());
			p.executeUpdate();
		}
	}

	static Snapshot export(Connection c, ObjectMapper mapper) throws SQLException {
		return new Snapshot(state(c, mapper), rows(c, TASKS, null), rows(c, COUNTERS, null), rows(c, REQUESTS, null));
	}

	static MessageDigest sha() {
		try {
			return MessageDigest.getInstance("SHA-256");
		} catch (NoSuchAlgorithmException impossible) {
			throw new AssertionError(impossible);
		}
	}

	private static void feed(MessageDigest d, byte[] part) {
		int size = part.length;
		for (int shift = 24; shift >= 0; shift -= 8)
			d.update((byte) (size >>> shift));
		d.update(part);
	}

	// Digest the exact replicated UTF-8, in primary-key order. No JSON key-order dependence on import.
	static String digest(Connection c) throws SQLException {
		MessageDigest d = sha();
		for (String table : TABLES) {
			feed(d, table.getBytes(StandardCharsets.UTF_8));
			try (Statement s = c.createStatement();
					ResultSet r = s.executeQuery(
							"SELECT channel,item_key,payload FROM " + table + " ORDER BY channel,item_key")) {
				while (r.next())
					for (int i = 1; i <= 3; i++)
						feed(d, r.getBytes(i));
			}
		}
		return HexFormat.of().formatHex(d.digest());
	}

	enum Import {
		KEEP, REPLACE, BACKUP
	}

	static Import decide(ClusterSnapshot s, State local, boolean empty) {
		if (!"ESTABLISHED".equals(s.tasksState()) || s.tasks() == null || s.taskRequests() == null
				|| s.taskCounters() == null || s.taskHistoryId() == null || s.taskHistoryId().isBlank()
				|| s.taskDigest() == null || s.taskRevision() == null || s.taskEpoch() == null)
			return Import.KEEP;
		if (empty)
			return Import.REPLACE;
		long revision = local.stamp().taskRevision();
		if (local.history().equals(s.taskHistoryId())) {
			if (revision > s.taskRevision())
				return Import.KEEP;
			if (revision < s.taskRevision() || local.stamp().taskDigest().equals(s.taskDigest()))
				return Import.REPLACE;
			return Import.BACKUP;
		}
		for (var ancestor : s.taskAncestors()) {
			if (local.history().equals(ancestor.taskHistoryId()) && ancestor.taskRevision() != null
					&& (revision < ancestor.taskRevision() || revision == ancestor.taskRevision()
							&& local.stamp().taskDigest().equals(ancestor.taskDigest())))
				return Import.REPLACE;
		}
		return Import.BACKUP;
	}

	static boolean empty(Connection c) throws SQLException {
		try (Statement s = c.createStatement();
				ResultSet r = s.executeQuery(
						"SELECT NOT EXISTS(SELECT 1 FROM channel_tasks) AND NOT EXISTS(SELECT 1 FROM channel_task_counters) AND NOT EXISTS(SELECT 1 FROM channel_task_requests)")) {
			return r.next() && r.getBoolean(1);
		}
	}

	static boolean replace(Connection c, ObjectMapper mapper, ClusterSnapshot s, State local) throws SQLException {
		var incoming = new State(new TaskStamp(s.taskEpoch(), s.taskRevision(), s.taskDigest()), s.taskHistoryId(),
				s.taskAncestors());
		if (local.equals(incoming))
			return false;
		for (var entry : Map.of(TASKS, s.tasks(), COUNTERS, s.taskCounters(), REQUESTS, s.taskRequests()).entrySet()) {
			try (Statement st = c.createStatement()) {
				st.executeUpdate("DELETE FROM " + entry.getKey());
			}
			for (var row : entry.getValue())
				put(c, entry.getKey(), row);
		}
		if (!digest(c).equals(s.taskDigest()))
			throw new SQLException("Task snapshot digest mismatch");
		saveState(c, mapper, incoming);
		return true;
	}

	// Called in autocommit mode, followed by a fresh in-transaction state check by the importer.
	static boolean backup(Connection c, Path root, State local, ObjectMapper mapper) throws IOException, SQLException {
		Path dir = root.resolve("task-backups");
		Files.createDirectories(dir);
		TigerTeamStore.restrictDirectoryToOwnerOnly(dir);
		String name = UUID.fromString(local.history()) + "-" + local.stamp().taskRevision() + "-"
				+ local.stamp().taskDigest();
		if (!name.matches("[0-9a-f-]+"))
			throw new SQLException("Invalid task backup identity");
		Path complete = dir.resolve(name + ".db");
		if (Files.isRegularFile(complete)) {
			try {
				if (verify(complete, local, mapper))
					return true;
			} catch (SQLException | tools.jackson.core.JacksonException damaged) {
				// An unreadable cached copy is not proof of safety. Verify the replacement strictly below.
			}
		}
		Path tmp = dir.resolve("copy-" + UUID.randomUUID() + ".tmp");
		try {
			try (PreparedStatement p = c.prepareStatement("VACUUM INTO ?")) {
				p.setString(1, tmp.toString());
				p.execute();
			}
			TigerTeamStore.restrictFileToOwnerOnly(tmp);
			if (!verify(tmp, local, mapper))
				return false;
			try {
				Files.move(tmp, complete, java.nio.file.StandardCopyOption.ATOMIC_MOVE,
						java.nio.file.StandardCopyOption.REPLACE_EXISTING);
			} catch (java.nio.file.AtomicMoveNotSupportedException
					| java.nio.file.FileAlreadyExistsException unsupported) {
				Files.move(tmp, complete, java.nio.file.StandardCopyOption.REPLACE_EXISTING);
			}
			org.jboss.logging.Logger.getLogger(TigerTeamTaskReplication.class).infof("Saved task history backup at %s",
					complete.toAbsolutePath());
			return true;
		} finally {
			Files.deleteIfExists(tmp);
		}
	}

	private static boolean verify(Path copy, State local, ObjectMapper mapper) throws SQLException {
		try (Connection read = org.sqlite.JDBC.createConnection("jdbc:sqlite:" + copy.toUri() + "?mode=ro&immutable=1",
				new Properties())) {
			if (!state(read, mapper).equals(local))
				return false;
			if (!digest(read).equals(local.stamp().taskDigest()))
				throw new SQLException("Task backup integrity check failed");
			return true;
		}
	}
}
