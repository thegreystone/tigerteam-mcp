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

import java.net.URLEncoder;
import java.nio.charset.StandardCharsets;
import java.sql.Connection;
import java.sql.SQLException;
import java.util.HexFormat;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.function.Function;

import se.hirt.mcp.tigerteam.TigerTeamModel.ChannelEvent;
import se.hirt.mcp.tigerteam.TigerTeamModel.DeletedDocument;

/** The wire range, document slice rules and consistency checks shared by the two ends. */
final class ReplicaDelta {
	static final int MAX_EVENTS = 2000;
	static final int MAX_BYTES = 8 * 1024 * 1024;
	static final String PATH = "/api/cluster/delta";

	private ReplicaDelta() {
	}

	enum Outcome {
		APPLIED, ALREADY_CURRENT, RETRY, RETRY_TASKS, FULL, GAP, DIGEST_MISMATCH, LOCAL_HUB
	}

	/**
	 * @param operatorDigest
	 *            the replica's {@code operatorDigest} (TT-12c §2.1.5), or null from a store older
	 *            than TT-12c. The Hub sends its key rows only when it differs.
	 * @param namesDigest
	 *            the same for the names of the operator (TT-12d §2.3)
	 */
	record Request(long version, long seq, long epoch, String history, Long revision, String digest, String term,
			String operatorDigest, String namesDigest) {
		Request(long version, long seq, long epoch, String history, Long revision, String digest) {
			this(version, seq, epoch, history, revision, digest, null);
		}

		Request(long version, long seq, long epoch, String history, Long revision, String digest, String term) {
			this(version, seq, epoch, history, revision, digest, term, null, null);
		}

		Request withOperatorDigest(String operatorDigest) {
			return new Request(version, seq, epoch, history, revision, digest, term, operatorDigest, namesDigest);
		}

		Request withNamesDigest(String namesDigest) {
			return new Request(version, seq, epoch, history, revision, digest, term, operatorDigest, namesDigest);
		}

		Request {
			if (version < 0 || seq < 0 || epoch <= 0 || revision != null && revision < 0)
				throw new IllegalArgumentException("Invalid delta position");
			if (revision != null && (history == null || digest == null)
					|| revision == null && (history != null || digest != null))
				throw new IllegalArgumentException("Incomplete task stamp");
		}

		static Request parse(Function<String, String> query) {
			var r = query.apply("taskRevision");
			return new Request(Long.parseLong(query.apply("sinceVersion")), Long.parseLong(query.apply("sinceSeq")),
					Long.parseLong(query.apply("sinceEpoch")), query.apply("taskHistory"),
					r == null ? null : Long.valueOf(r), query.apply("taskDigest"), query.apply("term"),
					query.apply("operatorDigest"), query.apply("namesDigest"));
		}

		static Request from(TigerTeamStore.ReplicaHead h, boolean stamp) {
			return new Request(h.version(), h.seq(), h.epoch(), stamp ? h.taskHistory() : null,
					stamp ? h.taskStamp().taskRevision() : null, stamp ? h.taskStamp().taskDigest() : null, h.term());
		}

		String path() {
			String path = PATH + "?sinceVersion=" + version + "&sinceSeq=" + seq + "&sinceEpoch=" + epoch;
			if (term != null)
				path += "&term=" + URLEncoder.encode(term, StandardCharsets.UTF_8);
			if (operatorDigest != null)
				path += "&operatorDigest=" + URLEncoder.encode(operatorDigest, StandardCharsets.UTF_8);
			if (namesDigest != null)
				path += "&namesDigest=" + URLEncoder.encode(namesDigest, StandardCharsets.UTF_8);
			return revision == null ? path : path + "&taskHistory=" + URLEncoder.encode(history, StandardCharsets.UTF_8)
					+ "&taskRevision=" + revision + "&taskDigest=" + URLEncoder.encode(digest, StandardCharsets.UTF_8);
		}

		/**
		 * Two Hubs can reach the same epoch. A delta on top of the other one's rows would mix them.
		 */
		boolean otherTerm(TigerTeamStore.ReplicaHead head) {
			return term != null && head.term() != null && !term.equals(head.term());
		}

		/**
		 * Whether the Hub's "unchanged" still applies to the local rows. Another process may have
		 * replaced them with those of a different Hub while the answer was on its way.
		 */
		boolean confirms(TigerTeamStore.ReplicaHead head, String storageId) {
			return head.fresh(epoch) && head.from(storageId, epoch) && head.version() >= version
					&& Objects.equals(term, head.term());
		}

		boolean matches(TigerTeamStore.ReplicaHead head) {
			return revision != null && Objects.equals(history, head.taskHistory())
					&& revision.equals(head.taskStamp().taskRevision()) && digest.equals(head.taskStamp().taskDigest());
		}
	}

	/**
	 * The database was in use. That says nothing about the delta, so the same one can be tried
	 * again.
	 */
	static boolean busy(Throwable failure) {
		for (Throwable t = failure; t != null; t = t.getCause())
			if (t instanceof SQLException sql) {
				// The low byte is the primary code of an extended one such as SQLITE_BUSY_SNAPSHOT.
				int code = sql.getErrorCode() & 0xff;
				if (code == org.sqlite.SQLiteErrorCode.SQLITE_BUSY.code
						|| code == org.sqlite.SQLiteErrorCode.SQLITE_LOCKED.code)
					return true;
			}
		return false;
	}

	// A zero floor replaces the whole history (including delete/recreate).
	// A permission-only event replaces the overrides without sending any revisions.
	static Map<DeletedDocument, Long> changes(List<ChannelEvent> events) {
		Map<DeletedDocument, Long> floors = new LinkedHashMap<>();
		for (var e : events) {
			long floor;
			switch (e.type()) {
			case DOCUMENT_CREATED, DOCUMENT_DELETED -> floor = 0;
			case DOCUMENT_UPDATED -> floor = e.details() != null && e.details().get("version") instanceof Number n
					? Math.max(0, n.longValue()) : 0;
			case PERMISSIONS_UPDATED -> floor = Long.MAX_VALUE;
			default -> {
				continue;
			}
			}
			floors.merge(new DeletedDocument(e.channel(), e.targetId()), floor, Math::min);
		}
		return floors;
	}

	// Read only metadata. In particular the digest never brings old revision bodies into Java.
	private static final List<String> DIGEST_QUERIES = List.of("SELECT name FROM channels ORDER BY name",
			"SELECT channel,name,version,sha256,coordinator_access,collaborator_access,created_by FROM channel_documents ORDER BY channel,name",
			"SELECT channel,doc_name,version,sha256 FROM document_revisions ORDER BY channel,doc_name,version",
			"SELECT channel,doc_name,agent_id,access_level FROM document_agent_permissions ORDER BY channel,doc_name,agent_id",
			"SELECT channel,count(*),max(seq),max(channel_seq) FROM channel_events GROUP BY channel ORDER BY channel");

	static String digest(Connection c) throws SQLException {
		var d = TigerTeamTaskReplication.sha();
		try (var st = c.createStatement()) {
			for (int index = 0; index < DIGEST_QUERIES.size(); index++) {
				d.update((byte) index);
				try (var rows = st.executeQuery(DIGEST_QUERIES.get(index))) {
					int columns = rows.getMetaData().getColumnCount();
					while (rows.next()) {
						d.update((byte) 1);
						for (int i = 1; i <= columns; i++) {
							String s = rows.getString(i);
							if (s == null)
								d.update((byte) 0xff);
							else
								TigerTeamTaskReplication.feed(d, s.getBytes(StandardCharsets.UTF_8));
						}
					}
					d.update((byte) 0);
				}
			}
		}
		return HexFormat.of().formatHex(d.digest());
	}

	// Called only after upserting channels. A sequence gap must never be covered up
	// by renumbering (the full-snapshot path can number legacy events from scratch).
	static boolean contiguous(Connection c, List<ChannelEvent> events, long since, long tail) throws SQLException {
		Map<String, Long> next = new LinkedHashMap<>();
		try (var p = c.prepareStatement("SELECT COALESCE(MAX(channel_seq),0) FROM channel_events WHERE channel=?")) {
			for (var e : events) {
				if (e.seq() <= since || e.channelSeq() == null)
					return false;
				if (!next.containsKey(e.channel())) {
					p.setString(1, e.channel());
					try (var r = p.executeQuery()) {
						if (!r.next())
							return false;
						next.put(e.channel(), r.getLong(1));
					}
				}
				if (!e.channelSeq().equals(next.merge(e.channel(), 1L, Long::sum)))
					return false;
				since = e.seq();
			}
		}
		return since == tail;
	}

	static void clearDocuments(Connection c, Map<DeletedDocument, Long> changes) throws SQLException {
		try (var doc = c.prepareStatement("DELETE FROM channel_documents WHERE channel=? AND name=?");
				var acl = c.prepareStatement("DELETE FROM document_agent_permissions WHERE channel=? AND doc_name=?")) {
			for (var change : changes.entrySet()) {
				var p = change.getValue() == 0 ? doc : acl;
				p.setString(1, change.getKey().channel());
				p.setString(2, change.getKey().name());
				p.executeUpdate();
			}
		}
	}

	/**
	 * Confined to the replica worker. An unsupported endpoint or two inconsistent answers disable
	 * deltas for this Hub term. Transport failures are counted separately.
	 */
	static final class Fallback {
		private String node;
		private long epoch, lastFull;
		private int mismatches, transportFailures;
		private String reason;

		void select(ReplicaSync.Leader leader) {
			if (leader.epoch() != epoch || !leader.node().equals(node)) {
				node = leader.node();
				epoch = leader.epoch();
				mismatches = 0;
				transportFailures = 0;
				reason = null;
				lastFull = 0;
			}
		}

		void missing() {
			reason = "Hub does not support delta";
		}

		void mismatch() {
			if (++mismatches >= 2)
				reason = "two inconsistent deltas";
		}

		boolean failedTransport() {
			return ++transportFailures >= 2;
		}

		void succeeded() {
			transportFailures = 0;
		}

		String disabled() {
			return reason;
		}

		void beforeFull() throws InterruptedException {
			if (reason != null && lastFull != 0) {
				long left = java.util.concurrent.TimeUnit.SECONDS.toNanos(2) - (System.nanoTime() - lastFull);
				if (left > 0)
					java.util.concurrent.TimeUnit.NANOSECONDS.sleep(left);
			}
			lastFull = System.nanoTime();
		}
	}
}
