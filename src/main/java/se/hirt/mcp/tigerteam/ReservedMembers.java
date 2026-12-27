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

import se.hirt.mcp.tigerteam.TigerTeamModel.ReplicatedReservedMember;

import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;

/**
 * Rows of {@code channel_reserved_members}: the names of removed members, each kept for the holder
 * of its reconnect token. Callers own the transaction, the events and every access decision.
 */
final class ReservedMembers {
	static final String TABLE = "channel_reserved_members";

	private ReservedMembers() {
	}

	/**
	 * There is no foreign key to {@code channels}. An older process sharing the file replaces that
	 * table in a full import without knowing this one, and a cascade would drop the rows.
	 */
	static void init(Connection conn) throws SQLException {
		conn.setAutoCommit(false);
		try (Statement st = conn.createStatement()) {
			// Take the writer lock before the first read.
			st.executeUpdate("UPDATE cluster_meta SET replica_stale=replica_stale WHERE id=1");
			boolean exists;
			try (ResultSet rs = st
					.executeQuery("SELECT 1 FROM sqlite_master WHERE type='table' AND name='" + TABLE + "'")) {
				exists = rs.next();
			}
			if (!exists) {
				st.execute("""
						CREATE TABLE channel_reserved_members (
							channel TEXT NOT NULL,
							agent_id TEXT NOT NULL,
							display_name TEXT NOT NULL,
							session_token_hash TEXT NOT NULL,
							removed_at TEXT NOT NULL,
							removed_by TEXT NOT NULL,
							reason TEXT NOT NULL,
							PRIMARY KEY (channel, agent_id)
						)
						""");
				// The version that wrote this copy ignored the Hub's reservations. Fetch them.
				st.executeUpdate("UPDATE cluster_meta SET replica_stale=1 WHERE id=1");
			}
			conn.setAutoCommit(true);
		} catch (SQLException e) {
			if (!conn.getAutoCommit())
				conn.rollback();
			throw e;
		}
	}

	static ReplicatedReservedMember find(Connection conn, String channel, String agentId) throws SQLException {
		try (PreparedStatement ps = conn
				.prepareStatement("SELECT * FROM channel_reserved_members WHERE channel = ? AND agent_id = ?")) {
			ps.setString(1, channel);
			ps.setString(2, agentId);
			try (ResultSet rs = ps.executeQuery()) {
				return rs.next() ? read(rs) : null;
			}
		}
	}

	static List<ReplicatedReservedMember> list(Connection conn) throws SQLException {
		List<ReplicatedReservedMember> out = new ArrayList<>();
		try (Statement st = conn.createStatement();
				ResultSet rs = st
						.executeQuery("SELECT * FROM channel_reserved_members ORDER BY channel ASC, agent_id ASC")) {
			while (rs.next()) {
				out.add(read(rs));
			}
		}
		return out;
	}

	static void put(Connection conn, ReplicatedReservedMember row) throws SQLException {
		try (PreparedStatement ps = conn.prepareStatement("""
				INSERT OR REPLACE INTO channel_reserved_members (
					channel, agent_id, display_name, session_token_hash, removed_at, removed_by, reason
				) VALUES (?, ?, ?, ?, ?, ?, ?)
				""")) {
			ps.setString(1, row.channel());
			ps.setString(2, row.agentId());
			ps.setString(3, row.displayName());
			ps.setString(4, row.sessionTokenHash());
			ps.setString(5, row.removedAt());
			ps.setString(6, row.removedBy());
			ps.setString(7, row.reason());
			ps.executeUpdate();
		}
	}

	static boolean delete(Connection conn, String channel, String agentId) throws SQLException {
		try (PreparedStatement ps = conn
				.prepareStatement("DELETE FROM channel_reserved_members WHERE channel = ? AND agent_id = ?")) {
			ps.setString(1, channel);
			ps.setString(2, agentId);
			return ps.executeUpdate() > 0;
		}
	}

	/**
	 * Mirrors the Hub's rows. A Hub that predates reservations sends {@code null}: it lets anyone
	 * take the names, so none may stay reserved here.
	 */
	static void replace(Connection conn, List<ReplicatedReservedMember> incoming) throws SQLException {
		List<ReplicatedReservedMember> next = new ArrayList<>();
		for (ReplicatedReservedMember row : incoming == null ? List.<ReplicatedReservedMember> of() : incoming) {
			if (!row.sessionTokenHash().isEmpty()) {
				next.add(new ReplicatedReservedMember(TigerTeamStore.normalizeChannelName(row.channel()),
						TigerTeamStore.validateAgentId(row.agentId(), false), row.displayName(), row.sessionTokenHash(),
						row.removedAt(), row.removedBy(), row.reason()));
			}
		}
		if (new HashSet<>(next).equals(new HashSet<>(list(conn)))) {
			return;
		}
		try (Statement st = conn.createStatement()) {
			st.executeUpdate("DELETE FROM channel_reserved_members");
		}
		for (ReplicatedReservedMember row : next) {
			put(conn, row);
		}
	}

	private static ReplicatedReservedMember read(ResultSet rs) throws SQLException {
		return new ReplicatedReservedMember(rs.getString("channel"), rs.getString("agent_id"),
				rs.getString("display_name"), rs.getString("session_token_hash"), rs.getString("removed_at"),
				rs.getString("removed_by"), rs.getString("reason"));
	}
}
