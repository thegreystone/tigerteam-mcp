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
import java.util.List;

/**
 * Remembers every import that replaced events which a local reader may already have seen. After it,
 * an old cursor points into another history, and the reader would miss the new events below it.
 * <p>
 * The table is local. Snapshots neither send nor replace it. All processes on the database read it.
 */
final class HistoryResets {
	static final String TABLE = "history_resets";
	/** A reader goes back this many events of its channel at most. */
	static final int MAX_EVENTS = 500;
	private static final int MAX_ROWS = 100;

	private HistoryResets() {
	}

	/**
	 * @param id
	 *            counts up by one with every reset
	 * @param afterSeq
	 *            the last event that both histories share
	 * @param previousTail
	 *            the last event of the replaced history, always above {@code afterSeq}
	 */
	record Reset(long id, long afterSeq, long previousTail) {
	}

	static void init(Connection c) throws SQLException {
		try (Statement st = c.createStatement()) {
			st.execute(
					"CREATE TABLE IF NOT EXISTS history_resets (id INTEGER PRIMARY KEY, after_seq INTEGER NOT NULL, previous_tail INTEGER NOT NULL)");
		}
	}

	static void add(Connection c, long afterSeq, long previousTail) throws SQLException {
		try (var p = c.prepareStatement(
				"INSERT INTO history_resets(id,after_seq,previous_tail) SELECT COALESCE(MAX(id),0)+1,?,? FROM history_resets")) {
			p.setLong(1, afterSeq);
			p.setLong(2, previousTail);
			p.executeUpdate();
		}
		try (Statement st = c.createStatement()) {
			// The oldest row that stays also answers for the removed ones.
			st.executeUpdate("UPDATE history_resets SET after_seq=(SELECT MIN(after_seq) FROM history_resets WHERE id<="
					+ "(SELECT MAX(id)-" + (MAX_ROWS - 1) + " FROM history_resets)) WHERE id=(SELECT MAX(id)-"
					+ (MAX_ROWS - 1) + " FROM history_resets)");
			st.executeUpdate(
					"DELETE FROM history_resets WHERE id<=(SELECT MAX(id)-" + MAX_ROWS + " FROM history_resets)");
		}
	}

	static List<Reset> read(Connection c) throws SQLException {
		List<Reset> resets = new ArrayList<>();
		try (Statement st = c.createStatement();
				var rs = st.executeQuery("SELECT id,after_seq,previous_tail FROM history_resets ORDER BY id")) {
			while (rs.next())
				resets.add(new Reset(rs.getLong(1), rs.getLong(2), rs.getLong(3)));
		}
		return resets;
	}

	static long counter(List<Reset> resets) {
		return resets.isEmpty() ? 0 : resets.getLast().id();
	}

	/**
	 * Where a reader has to continue, or its own cursor if that is still good.
	 *
	 * @param seen
	 *            the counter at the reader's last answer. Null for a new reader. Its cursor can
	 *            only be from a replaced history if that history reached so far.
	 */
	static long start(List<Reset> resets, Long seen, long cursor) {
		long start = cursor;
		for (Reset reset : resets)
			if (seen == null ? cursor <= reset.previousTail() : reset.id() > seen)
				start = Math.min(start, reset.afterSeq());
		return start;
	}
}
