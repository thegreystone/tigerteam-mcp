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

import java.sql.Connection;
import java.sql.SQLException;
import java.sql.Statement;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;

import se.hirt.mcp.tigerteam.TigerTeamModel.ChannelEvent;
import se.hirt.mcp.tigerteam.TigerTeamModel.ClusterSnapshot;
import se.hirt.mcp.tigerteam.TigerTeamModel.ClusterTerm;
import se.hirt.mcp.tigerteam.TigerTeamModel.TaskChange;

/**
 * Tells where the histories of two stores separate and whether one holds anything the other lacks.
 * Epoch and sequence cannot do that: two lone Hubs can reach the same values with other contents.
 * <p>
 * Every promotion starts a term with a random ID. Only one Hub writes in a term, so equal positions
 * in a common term mean equal contents. A term list is only usable if its last term wrote the local
 * rows. A version without terms may have served or imported in between, and its part would
 * otherwise be credited to the term before it.
 */
final class ClusterHistory {
	static final String TABLE = "cluster_terms", COPIES = "history_copies", SOURCE_TRIGGER = "replica_source_unknown";
	static final int MAX_TERMS = 500;
	private static final Set<String> OWN_LOCK_RELEASES = Set.of("released", "forced");

	private ClusterHistory() {
	}

	/** The terms and current end of one history. Without terms it cannot be compared. */
	record Tail(List<ClusterTerm> terms, long seq, long progress, long taskRevision) {
		boolean known() {
			return !terms.isEmpty();
		}

		String termId() {
			return known() ? terms.getLast().termId() : null;
		}

		/** Whether an event of this term is also in this history, under the same number. */
		boolean has(String termId, long seq) {
			var end = end(termId);
			return end != null && seq <= end.seq();
		}

		/** Whether a task change of this term is also in this history. */
		boolean has(TaskChange change) {
			var end = end(change.termId());
			return end != null && change.taskRevision() <= end.taskRevision();
		}

		private Split end(String termId) {
			for (int i = 0; i < terms.size(); i++)
				if (terms.get(i).termId().equals(termId))
					return end(i);
			return null;
		}

		private Split end(int term) {
			if (term + 1 == terms.size())
				return new Split(terms.get(term).termId(), seq, progress, taskRevision);
			var next = terms.get(term + 1);
			return new Split(terms.get(term).termId(), next.startAfterSeq(), next.startAfterProgressSeq(),
					next.startAfterTaskRevision());
		}
	}

	/** The last position both histories share. {@code termId} is null without a common term. */
	record Split(String termId, long seq, long progress, long taskRevision) {
	}

	/** {@code changes} counts agent events and quiet progress after the split. */
	record Side(String storageId, long epoch, boolean majority, int liveVoters, long changes) {
	}

	static Split split(Tail a, Tail b) {
		Map<String, Integer> other = new HashMap<>();
		for (int i = 0; i < b.terms().size(); i++)
			other.put(b.terms().get(i).termId(), i);
		for (int i = a.terms().size() - 1; i >= 0; i--) {
			Integer match = other.get(a.terms().get(i).termId());
			if (match != null) {
				Split x = a.end(i), y = b.end(match);
				return new Split(x.termId(), Math.min(x.seq(), y.seq()), Math.min(x.progress(), y.progress()),
						Math.min(x.taskRevision(), y.taskRevision()));
			}
		}
		return new Split(null, 0, 0, 0);
	}

	/**
	 * Positive if the history of {@code a} continues, negative for {@code b}. Both stores calculate
	 * this from the same two summaries and must agree, so no local knowledge may enter here.
	 */
	static int compare(Side a, Side b) {
		// A side without changes of its own is contained in the other one. Following it loses nothing.
		if ((a.changes() == 0) != (b.changes() == 0))
			return a.changes() == 0 ? -1 : 1;
		if (a.majority() != b.majority())
			return a.majority() ? 1 : -1;
		if (a.majority() && a.liveVoters() != b.liveVoters())
			return Integer.compare(a.liveVoters(), b.liveVoters());
		if (a.changes() != b.changes())
			return Long.compare(a.changes(), b.changes());
		if (a.epoch() != b.epoch())
			return Long.compare(a.epoch(), b.epoch());
		return b.storageId().compareTo(a.storageId());
	}

	/**
	 * True for an event that the server created by itself. Losing it loses nobody's work. Writers
	 * without the field are judged by type, where that is certain.
	 */
	static boolean housekeeping(ChannelEvent event) {
		if (event.housekeeping() != null)
			return event.housekeeping();
		Map<String, Object> details = event.details() == null ? Map.of() : event.details();
		return switch (event.type()) {
		case MEMBER_OFFLINE, NODE_OFFLINE -> true;
		case MEMBER_LEFT -> Boolean.TRUE.equals(details.get("autoPruned"));
		case LOCK_RELEASED -> details.get("reason") instanceof String reason && !OWN_LOCK_RELEASES.contains(reason);
		default -> false;
		};
	}

	static void init(Connection c) throws SQLException {
		c.setAutoCommit(false);
		try (Statement st = c.createStatement()) {
			// Take the writer lock before the first read.
			st.executeUpdate("UPDATE cluster_meta SET replica_stale=replica_stale WHERE id=1");
			TigerTeamStore.ensureColumn(c, "channel_events", "housekeeping", "INTEGER");
			TigerTeamStore.ensureColumn(c, "cluster_meta", "quiet_progress", "INTEGER NOT NULL DEFAULT 0");
			TigerTeamStore.ensureColumn(c, "cluster_meta", "replica_source", "TEXT NOT NULL DEFAULT ''");
			boolean exists;
			try (var rs = st.executeQuery("SELECT 1 FROM sqlite_master WHERE type='table' AND name='" + TABLE + "'")) {
				exists = rs.next();
			}
			if (!exists) {
				st.execute("""
						CREATE TABLE cluster_terms (
							position INTEGER PRIMARY KEY,
							term_id TEXT NOT NULL UNIQUE,
							epoch INTEGER NOT NULL,
							hub_storage_id TEXT NOT NULL,
							start_after_seq INTEGER NOT NULL,
							start_after_progress INTEGER NOT NULL,
							start_after_task_revision INTEGER NOT NULL
						)
						""");
				// The version that wrote this copy ignored the Hub's terms and marks. Fetch them.
				st.executeUpdate("UPDATE cluster_meta SET replica_stale=1 WHERE id=1");
			}
			st.execute("CREATE TABLE IF NOT EXISTS history_copies (history TEXT PRIMARY KEY, file TEXT NOT NULL)");
			HistoryResets.init(c);
			SavedHistories.init(c);
			// Every import that replaces rows writes this position, and nothing else does. An older version
			// sharing this file does not name the Hub afterwards.
			st.execute(
					"""
							CREATE TRIGGER IF NOT EXISTS replica_source_unknown AFTER UPDATE OF last_imported_seq ON cluster_meta
							WHEN NEW.replica_source<>''
							BEGIN UPDATE cluster_meta SET replica_source='' WHERE id=1; END
							""");
			c.setAutoCommit(true);
		} catch (SQLException e) {
			if (!c.getAutoCommit())
				c.rollback();
			throw e;
		}
	}

	private static List<ClusterTerm> rows(Connection c) throws SQLException {
		List<ClusterTerm> terms = new ArrayList<>();
		try (Statement st = c.createStatement(); var rs = st.executeQuery("""
				SELECT term_id,epoch,hub_storage_id,start_after_seq,start_after_progress,start_after_task_revision
				FROM cluster_terms ORDER BY position
				""")) {
			while (rs.next())
				terms.add(new ClusterTerm(rs.getString(1), rs.getLong(2), rs.getString(3), rs.getLong(4), rs.getLong(5),
						rs.getLong(6)));
		}
		return terms;
	}

	/** Only terms that end with the one that wrote the rows describe them. */
	private static List<ClusterTerm> reaching(List<ClusterTerm> terms, String source) {
		return terms.isEmpty()
				|| !source(terms.getLast().hubStorageInstanceId(), terms.getLast().epoch()).equals(source) ? List.of()
						: terms;
	}

	static Tail tail(Connection c) throws SQLException {
		try (Statement st = c.createStatement();
				var rs = st.executeQuery(
						"""
								SELECT last_imported_epoch,(SELECT COALESCE(MAX(seq),0) FROM channel_events),quiet_progress,task_revision,replica_source
								FROM cluster_meta WHERE id=1
								""")) {
			if (!rs.next())
				throw new SQLException("Missing cluster metadata");
			var terms = reaching(rows(c), rs.getString(5));
			boolean current = !terms.isEmpty() && terms.getLast().epoch() == rs.getLong(1);
			return new Tail(current ? terms : List.of(), rs.getLong(2), rs.getLong(3), rs.getLong(4));
		}
	}

	static Tail tail(ClusterSnapshot s) {
		return new Tail(usable(s.terms(), source(s.hubStorageInstanceId(), s.hubEpoch()), s.quietProgress()),
				s.globalLastSeq(), s.quietProgress() == null ? 0 : s.quietProgress(),
				s.taskRevision() == null ? 0 : s.taskRevision());
	}

	/** The terms a Hub sends, or null if they do not describe its rows. */
	static List<ClusterTerm> export(Connection c, long hubEpoch) throws SQLException {
		var terms = tail(c).terms();
		return terms.isEmpty() || terms.getLast().epoch() != hubEpoch ? null : terms;
	}

	private static List<ClusterTerm> usable(List<ClusterTerm> terms, String source, Long progress) {
		if (terms == null || progress == null || terms.size() > MAX_TERMS)
			return List.of();
		var ids = new HashSet<String>();
		for (var term : terms)
			if (term == null || term.termId().isBlank() || !ids.add(term.termId()))
				return List.of();
		return reaching(terms, source);
	}

	/**
	 * Adds the term of a promotion. Call it in the transaction that records {@code epoch}, before
	 * the epoch changes. A second call for the same term does nothing.
	 */
	static void begin(Connection c, long epoch, String storageId) throws SQLException {
		try (Statement st = c.createStatement()) {
			long imported, position = 0, lastEpoch = -1;
			boolean stale, own = false;
			try (var rs = st.executeQuery("SELECT last_imported_epoch,replica_stale FROM cluster_meta WHERE id=1")) {
				if (!rs.next())
					throw new SQLException("Missing cluster metadata");
				imported = rs.getLong(1);
				stale = rs.getBoolean(2);
			}
			if (epoch < imported)
				return;
			try (var rs = st.executeQuery(
					"SELECT position,epoch,hub_storage_id FROM cluster_terms ORDER BY position DESC LIMIT 1")) {
				if (rs.next()) {
					position = rs.getLong(1);
					lastEpoch = rs.getLong(2);
					own = storageId.equals(rs.getString(3));
				}
			}
			if (own && lastEpoch == epoch)
				return;
			if (position > 0 && !tail(c).known())
				st.executeUpdate("DELETE FROM cluster_terms");
			try (var p = c.prepareStatement(
					"""
							INSERT INTO cluster_terms(position,term_id,epoch,hub_storage_id,start_after_seq,start_after_progress,
								start_after_task_revision)
							SELECT ?,?,?,?,(SELECT COALESCE(MAX(seq),0) FROM channel_events),quiet_progress,task_revision
							FROM cluster_meta WHERE id=1
							""")) {
				p.setLong(1, position + 1);
				p.setString(2, UUID.randomUUID().toString());
				p.setLong(3, epoch);
				p.setString(4, storageId);
				p.executeUpdate();
			}
			st.executeUpdate("DELETE FROM cluster_terms WHERE position<=" + (position + 1 - MAX_TERMS));
			wroteRows(c, storageId, epoch);
			// A promotion says nothing about the quality of the copy it starts from.
			st.executeUpdate("UPDATE cluster_meta SET replica_stale=" + (stale ? 1 : 0) + " WHERE id=1");
		}
	}

	/**
	 * Takes over the terms of the rows just installed. Pass {@code follows=false} if some local
	 * rows stayed that may not belong to them. The store then has no terms, and the rules for older
	 * versions protect those rows at the next import.
	 */
	static void install(Connection c, ClusterSnapshot s, boolean follows) throws SQLException {
		progress(c, s.quietProgress());
		var terms = follows ? tail(s).terms() : List.<ClusterTerm> of();
		if (terms.equals(rows(c)))
			return;
		try (Statement st = c.createStatement();
				var p = c.prepareStatement("INSERT INTO cluster_terms VALUES(?,?,?,?,?,?,?)")) {
			st.executeUpdate("DELETE FROM cluster_terms");
			for (int i = 0; i < terms.size(); i++) {
				var term = terms.get(i);
				p.setLong(1, i + 1);
				p.setString(2, term.termId());
				p.setLong(3, term.epoch());
				p.setString(4, term.hubStorageInstanceId());
				p.setLong(5, term.startAfterSeq());
				p.setLong(6, term.startAfterProgressSeq());
				p.setLong(7, term.startAfterTaskRevision());
				p.addBatch();
			}
			p.executeBatch();
		}
	}

	/**
	 * Names the Hub whose rows a store holds. A store starts one term per epoch, so the pair
	 * identifies the rows, even those of a Hub that sends no terms.
	 */
	static String source(String storageId, long epoch) {
		return epoch + ":" + (storageId == null ? "" : storageId.trim());
	}

	/** In an import, call this last. Writing its position clears the name, see {@link #init}. */
	static void wroteRows(Connection c, String storageId, long epoch) throws SQLException {
		try (var p = c.prepareStatement("UPDATE cluster_meta SET replica_source=? WHERE id=1")) {
			p.setString(1, source(storageId, epoch));
			p.executeUpdate();
		}
	}

	/** The name that {@link #wroteRows} stored, or an empty string if it is unknown. */
	static String writer(Connection c) throws SQLException {
		try (var st = c.createStatement();
				var rs = st.executeQuery("SELECT replica_source FROM cluster_meta WHERE id=1")) {
			return rs.next() ? rs.getString(1) : "";
		}
	}

	static boolean hasTerms(Connection c) throws SQLException {
		try (var st = c.createStatement(); var rs = st.executeQuery("SELECT 1 FROM cluster_terms LIMIT 1")) {
			return rs.next();
		}
	}

	/**
	 * Names the rows of a Hub exactly. Only the Hub of the last term adds to them, so the same name
	 * means the same rows, unless this store has isolated writes of its own.
	 */
	static String name(Connection c, Tail tail) throws SQLException {
		try (var st = c.createStatement(); var rs = st.executeQuery("SELECT COUNT(*) FROM channel_events")) {
			rs.next();
			return tail.termId() + ":" + tail.seq() + ":" + rs.getLong(1) + ":" + tail.progress() + ":"
					+ tail.taskRevision();
		}
	}

	static boolean copied(Connection c, String history) throws SQLException {
		try (var p = c.prepareStatement("SELECT file FROM history_copies WHERE history=?")) {
			p.setString(1, history);
			try (var rs = p.executeQuery()) {
				return rs.next() && java.nio.file.Files.isRegularFile(java.nio.file.Path.of(rs.getString(1)));
			}
		}
	}

	static void copied(Connection c, String history, java.nio.file.Path file) throws SQLException {
		try (var p = c.prepareStatement("INSERT OR REPLACE INTO history_copies(history,file) VALUES(?,?)")) {
			p.setString(1, history);
			p.setString(2, file.toString());
			p.executeUpdate();
		}
	}

	/** Older Hubs do not send the counter. The local value stays, and their rows have no terms. */
	static void progress(Connection c, Long value) throws SQLException {
		if (value == null)
			return;
		try (var p = c.prepareStatement("UPDATE cluster_meta SET quiet_progress=? WHERE id=1 AND quiet_progress<>?")) {
			p.setLong(1, value);
			p.setLong(2, value);
			p.executeUpdate();
		}
	}

	/** An accepted progress report leaves no event, so it needs a position of its own. */
	static void quietReport(Connection c) throws SQLException {
		try (Statement st = c.createStatement()) {
			st.executeUpdate("UPDATE cluster_meta SET quiet_progress=quiet_progress+1 WHERE id=1");
		}
	}

	/** Whether this history made the change after the split. */
	static boolean later(TaskChange change, Tail own, Split split) {
		if (change == null)
			return false;
		boolean after = false;
		for (var term : own.terms()) {
			boolean last = term.termId().equals(split.termId());
			if (term.termId().equals(change.termId()))
				return after || last && change.taskRevision() > split.taskRevision();
			after |= last;
		}
		return false;
	}

	/** The mark for a task change that the running transaction commits, or null without a term. */
	static TaskChange change(Connection c) throws SQLException {
		var tail = tail(c);
		return tail.known() ? new TaskChange(tail.termId(), Math.addExact(tail.taskRevision(), 1L)) : null;
	}
}
