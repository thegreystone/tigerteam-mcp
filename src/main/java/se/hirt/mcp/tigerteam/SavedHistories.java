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
import java.nio.file.Files;
import java.nio.file.Path;
import java.sql.Connection;
import java.sql.SQLException;
import java.sql.Statement;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;

import se.hirt.mcp.tigerteam.TigerTeamModel.HistoryCopy;
import se.hirt.mcp.tigerteam.TigerTeamModel.SplitReport;

/**
 * Copies of histories that did not continue after a split. Nothing deletes them automatically. Each
 * affected channel gets one message about them from the Hub.
 */
final class SavedHistories {
	static final String FOLDER = "isolated-backups", TABLE = "split_reports";
	/** Marks the message in {@code details.kind}. Older versions show it as a normal message. */
	static final String KIND = "HISTORY_SPLIT";
	private static final int LISTED = 100;

	/** The number of changes per channel, and the channels where it is only a lower limit. */
	record Changes(Map<String, Integer> numbers, Set<String> atLeast) {
	}

	private SavedHistories() {
	}

	/** This table is local. Snapshots neither send nor replace it. */
	static void init(Connection c) throws SQLException {
		try (Statement st = c.createStatement()) {
			st.execute("CREATE TABLE IF NOT EXISTS " + TABLE + " (file TEXT NOT NULL, channel TEXT NOT NULL, "
					+ "changes INTEGER NOT NULL, at_least INTEGER NOT NULL, saved_at TEXT NOT NULL, "
					+ "PRIMARY KEY (file, channel))");
		}
	}

	/**
	 * Remembers what the Hub still has to tell its channels. It belongs to the import's
	 * transaction.
	 */
	static void add(Connection c, Path file, Changes changes) throws SQLException {
		try (var p = c.prepareStatement("INSERT OR REPLACE INTO " + TABLE + " VALUES(?,?,?,?,?)")) {
			for (var channel : changes.numbers().entrySet()) {
				p.setString(1, file.toString());
				p.setString(2, channel.getKey());
				p.setInt(3, channel.getValue());
				p.setBoolean(4, changes.atLeast().contains(channel.getKey()));
				p.setString(5, Instant.now().toString());
				p.addBatch();
			}
			p.executeBatch();
		}
	}

	static List<SplitReport> waiting(Connection c, String node) throws SQLException {
		Map<String, SplitReport> reports = new LinkedHashMap<>();
		try (Statement st = c.createStatement();
				var rs = st.executeQuery("SELECT file,channel,changes,at_least,saved_at,file IN (SELECT file FROM "
						+ CarryOver.TABLE + ") FROM " + TABLE + " ORDER BY saved_at,file")) {
			while (rs.next()) {
				String file = rs.getString(1), channel = rs.getString(2), at = rs.getString(5);
				Boolean carryOver = rs.getBoolean(6) ? true : null;
				var report = reports.computeIfAbsent(file,
						f -> new SplitReport(node, f, at, new LinkedHashMap<>(), new LinkedHashSet<>(), carryOver));
				report.changes().put(channel, rs.getInt(3));
				if (rs.getBoolean(4))
					report.atLeast().add(channel);
			}
		}
		return List.copyOf(reports.values());
	}

	static void told(Connection c, String file) throws SQLException {
		try (var p = c.prepareStatement("DELETE FROM " + TABLE + " WHERE file=?")) {
			p.setString(1, file);
			p.executeUpdate();
		}
	}

	static Map<String, Object> details(SplitReport report, String channel) {
		String machine = WorkingAlone.host(report.node());
		int changes = report.changes().get(channel);
		boolean atLeast = report.atLeast() != null && report.atLeast().contains(channel);
		boolean carryOver = Boolean.TRUE.equals(report.carryOver());
		Map<String, Object> details = new LinkedHashMap<>();
		details.put("kind", KIND);
		details.put("subject",
				"Changes from " + machine + (carryOver ? " are being carried over" : " were not taken over"));
		details.put("body",
				(atLeast ? "At least " : "") + (changes == 1 ? "1 change" : changes + " changes") + " made on "
						+ machine + " while it worked apart from the other machines " + (changes == 1 ? "is" : "are")
						+ " not in this channel. " + (carryOver
								? "Messages, documents and tasks follow now, with a summary as a reply to this. " : "")
						+ "A complete copy is on that machine: " + report.file());
		details.put("machine", machine);
		details.put("changes", changes);
		if (atLeast)
			details.put("atLeast", true);
		details.put("file", report.file());
		details.put("savedAt", report.savedAt());
		return details;
	}

	/** The newest copies first. {@code jobs} has the progress of those that are carried over. */
	static List<HistoryCopy> list(Path dataDir, Map<String, CarryOver.Job> jobs) {
		Path folder = dataDir.resolve(FOLDER);
		if (!Files.isDirectory(folder))
			return List.of();
		List<HistoryCopy> copies = new ArrayList<>();
		try (var files = Files.newDirectoryStream(folder, "*.{db,json}")) {
			for (Path file : files) {
				try {
					var job = jobs.get(file.toString());
					copies.add(new HistoryCopy(file.toString(), Files.size(file),
							Files.getLastModifiedTime(file).toInstant().toString(), job == null ? null : job.state(),
							job == null || job.reason().isEmpty() ? null : job.reason()));
				} catch (IOException gone) {
					// Somebody removes old copies right now.
				}
			}
		} catch (IOException e) {
			return List.of();
		}
		copies.sort(Comparator.comparing((HistoryCopy copy) -> Instant.parse(copy.savedAt())).reversed());
		return List.copyOf(copies.subList(0, Math.min(LISTED, copies.size())));
	}

	static Path peerFile(Path dataDir, String node) throws IOException {
		Path folder = dataDir.resolve(FOLDER);
		Files.createDirectories(folder);
		TigerTeamStore.restrictDirectoryToOwnerOnly(folder);
		String name = node.replaceAll("[^A-Za-z0-9._-]", "_");
		return folder.resolve("peer-" + name.substring(0, Math.min(80, name.length())) + "-"
				+ System.currentTimeMillis() + ".snapshot.json");
	}
}
