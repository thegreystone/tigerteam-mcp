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
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.time.Instant;
import java.time.ZoneOffset;
import java.time.format.DateTimeFormatter;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashMap;
import java.util.HexFormat;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.regex.Pattern;

import org.jboss.logging.Logger;

import se.hirt.mcp.tigerteam.TigerTeamModel.AccessLevel;
import se.hirt.mcp.tigerteam.TigerTeamModel.CarriedItem;
import se.hirt.mcp.tigerteam.TigerTeamModel.CarryDocument;
import se.hirt.mcp.tigerteam.TigerTeamModel.CarryItem;
import se.hirt.mcp.tigerteam.TigerTeamModel.CarryMessage;
import se.hirt.mcp.tigerteam.TigerTeamModel.CarryRef;
import se.hirt.mcp.tigerteam.TigerTeamModel.CarryReply;
import se.hirt.mcp.tigerteam.TigerTeamModel.CarryRequest;
import se.hirt.mcp.tigerteam.TigerTeamModel.ChannelEvent;
import se.hirt.mcp.tigerteam.TigerTeamModel.ChannelRole;
import se.hirt.mcp.tigerteam.TigerTeamModel.EventType;
import se.hirt.mcp.tigerteam.TigerTeamModel.MessageKind;
import se.hirt.mcp.tigerteam.TigerTeamStore.RawDocRow;
import se.hirt.mcp.tigerteam.TigerTeamStore.StoreMutation;

/**
 * The Hub's part of {@link CarryOver}: decides about each item of a history that gave way, in one
 * transaction with the change and its result. Nothing here overwrites work of the present history.
 * <p>
 * A result counts only while its anchor event is in the log. A Hub of an older version drops the
 * results and continues with other events, and the same number then belongs to something else.
 */
final class CarriedItems {
	static final String TABLE = "carried_items";
	static final String CARRIED = "CARRIED", DUPLICATE = "DUPLICATE", BESIDE = "BESIDE", NOT_CARRIED = "NOT_CARRIED";
	/** Values of {@code details.kind}. Older versions show them as normal messages. */
	static final String MESSAGE = "CARRIED_OVER", SUMMARY = "CARRY_OVER_SUMMARY";
	/** The part of an event's details that tells where it comes from. */
	static final String ORIGIN = "carriedOver";
	static final String CONTENT = "CONTENT", NEW = "NEW", DELETED = "DELETED", ACCESS = "ACCESS";
	/**
	 * Why something is beside the document here or was not carried over, beside {@link #ACCESS}.
	 */
	private static final String STATUS = "STATUS";
	static final String BUSY = "BUSY", UNKNOWN_HISTORY = "UNKNOWN_HISTORY", UNKNOWN_STORE = "UNKNOWN_STORE",
			TASKS_PENDING = "TASKS_PENDING";
	static final int MAX_ITEMS = 200, MAX_ASKED = 2000;
	private static final int MAX_NAME_BYTES = 240, LISTED = 20;
	static final String SYSTEM = "system";
	private static final Set<String> GROUPS = Set.of("all", "coordinator", "collaborators");
	private static final String CONTENT_EVENTS = "'DOCUMENT_CREATED','DOCUMENT_UPDATED','DOCUMENT_DELETED'";
	static final int SQLITE_CONSTRAINT = 19;
	private static final DateTimeFormatter TIME = DateTimeFormatter.ofPattern("d MMM HH:mm 'UTC'", Locale.ENGLISH)
			.withZone(ZoneOffset.UTC), DAY = DateTimeFormatter.ofPattern("yyyyMMdd").withZone(ZoneOffset.UTC);
	private static final Logger LOG = Logger.getLogger(CarriedItems.class);

	private final TigerTeamStore store;
	// One history after the other, because several machines can hold copies of the same one.
	private String active;
	private long activeNanos;
	/** Whether this process may have left parts of tasks in the database. */
	private volatile boolean parts;

	CarriedItems(TigerTeamStore store) {
		this.store = store;
	}

	static void init(Connection c) throws SQLException {
		try (Statement st = c.createStatement()) {
			st.execute("""
					CREATE TABLE IF NOT EXISTS carried_items (
						item_key TEXT NOT NULL,
						channel TEXT NOT NULL,
						carry_id TEXT NOT NULL,
						outcome TEXT NOT NULL,
						target TEXT NOT NULL,
						reason TEXT NOT NULL,
						anchor_seq INTEGER NOT NULL,
						anchor_hash TEXT NOT NULL,
						added_version INTEGER NOT NULL,
						PRIMARY KEY (item_key, anchor_seq, anchor_hash)
					)
					""");
		}
	}

	// ── Replication ────────────────────────────────────────────────────────

	/** All results, or those added after a version of this Hub. */
	static List<CarriedItem> export(Connection c, Long since) throws SQLException {
		return rows(c, "added_version>? ORDER BY item_key,anchor_seq", since == null ? -1L : since);
	}

	/**
	 * Adds the Hub's results. Those that only this store has stay, because their anchors tell
	 * whether they count. An older Hub sends none, and that must not make an item appear twice.
	 */
	static void install(Connection c, List<CarriedItem> rows) throws SQLException {
		if (rows != null)
			for (var row : rows)
				insert(c, row, 0);
	}

	private static void insert(Connection c, CarriedItem row, long version) throws SQLException {
		try (var p = c.prepareStatement("INSERT OR IGNORE INTO carried_items VALUES(?,?,?,?,?,?,?,?,?)")) {
			p.setString(1, row.key());
			p.setString(2, row.channel());
			p.setString(3, row.carryId());
			p.setString(4, row.outcome());
			p.setString(5, row.target());
			p.setString(6, row.reason());
			p.setLong(7, row.anchorSeq());
			p.setString(8, row.anchorHash());
			p.setLong(9, version);
			p.executeUpdate();
		}
	}

	static List<CarriedItem> rows(Connection c, String where, Object ... values) throws SQLException {
		List<CarriedItem> rows = new ArrayList<>();
		try (var p = c.prepareStatement(
				"SELECT item_key,channel,carry_id,outcome,target,reason,anchor_seq,anchor_hash FROM carried_items WHERE "
						+ where)) {
			for (int i = 0; i < values.length; i++)
				p.setObject(i + 1, values[i]);
			try (var rs = p.executeQuery()) {
				while (rs.next())
					rows.add(new CarriedItem(rs.getString(1), rs.getString(2), rs.getString(3), rs.getString(4),
							rs.getString(5), rs.getString(6), rs.getLong(7), rs.getString(8)));
			}
		}
		return rows;
	}

	// ── Results ────────────────────────────────────────────────────────────

	/** The fields of an event that every version keeps as they are. */
	static String hash(long seq, String channel, String type, String actor, String createdAt, String summary) {
		var d = TigerTeamTaskReplication.sha();
		for (String part : Arrays.asList(Long.toString(seq), channel, type, actor, createdAt, summary))
			TigerTeamTaskReplication.feed(d, (part == null ? "" : part).getBytes(StandardCharsets.UTF_8));
		return HexFormat.of().formatHex(d.digest());
	}

	/** Null if there is no such event. */
	static String hash(Connection c, long seq) throws SQLException {
		try (var p = c.prepareStatement(
				"SELECT channel,event_type,actor_id,created_at,summary FROM channel_events WHERE seq=?")) {
			p.setLong(1, seq);
			try (var rs = p.executeQuery()) {
				return rs.next()
						? hash(seq, rs.getString(1), rs.getString(2), rs.getString(3), rs.getString(4), rs.getString(5))
						: null;
			}
		}
	}

	static boolean valid(Connection c, CarriedItem row) throws SQLException {
		// In an empty log, nothing could be the anchor.
		return row.anchorSeq() == 0 ? lastSeq(c) == 0 : row.anchorHash().equals(hash(c, row.anchorSeq()));
	}

	static CarriedItem find(Connection c, String key) throws SQLException {
		for (var row : rows(c, "item_key=? ORDER BY anchor_seq DESC", key))
			if (valid(c, row))
				return row;
		return null;
	}

	/** The results that count here, for those of the keys that have one. */
	Map<String, CarriedItem> known(List<String> keys) {
		Map<String, CarriedItem> found = new LinkedHashMap<>();
		try (var c = store.openConnection()) {
			c.setAutoCommit(false);
			for (String key : keys) {
				var row = find(c, key);
				if (row != null)
					found.put(key, row);
			}
			c.rollback();
			return found;
		} catch (SQLException e) {
			throw new IllegalStateException("Cannot read the carried items", e);
		}
	}

	/** Whether the server wrote this event for something that another history had. */
	static boolean carried(ChannelEvent event) {
		return event.details() != null && event.details().get(ORIGIN) instanceof Map<?, ?>;
	}

	static String originKey(ChannelEvent event) {
		return event.details() != null && event.details().get(ORIGIN) instanceof Map<?, ?> origin
				&& origin.get("key") instanceof String key && !key.isBlank() ? key : null;
	}

	static long lastSeq(Connection c) throws SQLException {
		return number(c, "SELECT COALESCE(MAX(seq),0) FROM channel_events");
	}

	static long number(Connection c, String sql, Object ... values) throws SQLException {
		try (var p = c.prepareStatement(sql)) {
			for (int i = 0; i < values.length; i++)
				p.setObject(i + 1, values[i]);
			try (var rs = p.executeQuery()) {
				return rs.next() ? rs.getLong(1) : 0;
			}
		}
	}

	// ── Who somebody was ───────────────────────────────────────────────────

	/**
	 * The present session behind a name, and the event since which it has had the name for sure.
	 */
	record Identity(String guid, long since) {
		String at(long seq) {
			return guid.isEmpty() || seq < since ? null : guid;
		}
	}

	/**
	 * A name can change hands. Every end of a session is an event, and a join names its session. So
	 * the log proves how far back the present member had the name.
	 */
	static Identity identity(Connection c, String channel, String agent) throws SQLException {
		String guid = "";
		try (var p = c
				.prepareStatement("SELECT session_token_hash FROM channel_members WHERE channel=? AND agent_id=?")) {
			p.setString(1, channel);
			p.setString(2, agent);
			try (var rs = p.executeQuery()) {
				if (rs.next())
					guid = TigerTeamTlsAndAuth.agentGuidForTokenHash(rs.getString(1));
			}
		}
		guid = guid == null ? "" : guid;
		return new Identity(guid, number(c, """
				SELECT COALESCE(MAX(seq),0) FROM channel_events WHERE channel=? AND target_id=? AND (
					event_type='MEMBER_LEFT'
					OR event_type='MEMBER_JOINED' AND COALESCE(json_extract(details_json,'$.agentGuid'),'')<>?
					OR event_type='MEMBER_STATUS_UPDATED' AND (json_type(details_json,'$.sessionTokenReset')='true'
						OR json_type(details_json,'$.reservationReleased')='true'
						OR json_type(details_json,'$.reservationExpired')='true'))
				""", channel, agent, guid));
	}

	/** The sessions in one history, each read only once. */
	static final class Sessions {
		private final Connection c;
		private final Map<List<String>, Identity> read = new HashMap<>();

		Sessions(Connection c) {
			this.c = c;
		}

		Identity of(String channel, String agent) throws SQLException {
			var key = List.of(channel, agent);
			var identity = read.get(key);
			if (identity == null)
				read.put(key, identity = identity(c, channel, agent));
			return identity;
		}

		Map<String, String> members(String channel) throws SQLException {
			Map<String, String> guids = new HashMap<>();
			for (String agent : TigerTeamStore.listChannelMemberIds(c, channel)) {
				String guid = of(channel, agent).guid();
				if (!guid.isEmpty())
					guids.put(agent, guid);
			}
			return guids;
		}

		/** An exception belongs to the session that had the name when it was made. */
		Access access(TigerTeamStore store, RawDocRow doc) throws SQLException {
			var exceptions = store.loadAgentOverrides(c, doc.channel(), doc.name());
			long set = number(c, """
					SELECT COALESCE(MAX(seq),0) FROM channel_events WHERE channel=? AND target_id=?
					AND event_type IN ('DOCUMENT_CREATED','PERMISSIONS_UPDATED')
					""", doc.channel(), doc.name());
			var guids = members(doc.channel());
			for (String agent : exceptions.keySet())
				if (of(doc.channel(), agent).at(set) == null)
					guids.remove(agent);
			return new Access(TigerTeamModel.PLAN_DOC.equals(doc.name()), doc.coordinatorAccess(),
					doc.collaboratorAccess(), exceptions, guids);
		}
	}

	/** Who may do what with a document on one side. {@code guids} has only proven sessions. */
	record Access(boolean plan, AccessLevel coordinator, AccessLevel collaborator, Map<String, AccessLevel> exceptions,
			Map<String, String> guids) {
		private AccessLevel role(ChannelRole role) {
			return role != ChannelRole.COORDINATOR ? collaborator : plan ? AccessLevel.READ_WRITE : coordinator;
		}

		private AccessLevel of(String agent, ChannelRole role) {
			if (plan && role == ChannelRole.COORDINATOR)
				return AccessLevel.READ_WRITE;
			var own = exceptions.get(agent);
			return own != null ? own : role(role);
		}

		/** The least that this agent may do, because it can change its role. */
		private AccessLevel least(String agent) {
			var own = exceptions.get(agent);
			return own != null ? own : lower(coordinator, collaborator);
		}

		boolean everyone() {
			return coordinator.canRead() && collaborator.canRead()
					&& exceptions.values().stream().allMatch(AccessLevel::canRead);
		}

		private boolean same(Access other, String agent) {
			String guid = guids.get(agent);
			return guid != null && guid.equals(other.guids.get(agent));
		}

		/** Whether nobody can read a text of {@code there} here who could not read it there. */
		boolean within(Access there) {
			for (var role : ChannelRole.values())
				if (role(role).canRead() && !there.role(role).canRead())
					return false;
			var agents = new LinkedHashSet<>(exceptions.keySet());
			agents.addAll(there.exceptions.keySet());
			for (String agent : agents) {
				// Somebody who is not here now can join again. The roles then decide.
				boolean absent = !guids.containsKey(agent) && !exceptions.containsKey(agent);
				for (var role : ChannelRole.values())
					if (of(agent, role).canRead()
							&& !((absent || same(there, agent)) && there.of(agent, role).canRead()))
						return false;
			}
			return true;
		}

		/**
		 * For a text beside this document: nobody may do more than on either side. An exception
		 * stays only for a session that both sides prove. Even one that gives no more than the role
		 * would outlast a later change of the role.
		 */
		Access lower(Access there) {
			Map<String, AccessLevel> least = new LinkedHashMap<>();
			var agents = new LinkedHashSet<>(exceptions.keySet());
			agents.addAll(there.exceptions.keySet());
			for (String agent : agents)
				least.put(agent, same(there, agent) ? lower(least(agent), there.least(agent)) : AccessLevel.NONE);
			return new Access(false, lower(coordinator, there.coordinator), lower(collaborator, there.collaborator),
					least, Map.of());
		}

		/** For a document that is only there: exceptions belong to sessions that are also here. */
		Access alone(Map<String, String> here) {
			Map<String, AccessLevel> own = new LinkedHashMap<>();
			exceptions.forEach((agent, level) -> own.put(agent,
					guids.get(agent) != null && guids.get(agent).equals(here.get(agent)) ? level : AccessLevel.NONE));
			return new Access(plan, coordinator, collaborator, own, Map.of());
		}

		static AccessLevel lower(AccessLevel a, AccessLevel b) {
			return a.compareTo(b) <= 0 ? a : b;
		}
	}

	// ── Requests ───────────────────────────────────────────────────────────

	/** Decides about one batch of another store, or of this one if it is the Hub itself. */
	CarryReply handle(CarryRequest req) {
		if (req == null || req.carryId() == null || req.carryId().isBlank() || req.carryId().length() > 100
				|| req.node() == null || req.machine() == null || req.terms() == null || req.seq() == null
				|| req.ask() != null && req.ask().size() > MAX_ASKED
				|| req.items() != null && req.items().size() > MAX_ITEMS)
			return refuse("BAD_REQUEST");
		if (!store.clusterId().equals(req.clusterId()))
			return refuse("OTHER_CLUSTER");
		if (!mayStart(req.carryId()))
			return refuse(BUSY);
		if (req.ask() != null) {
			if (req.ask().isEmpty())
				finished();
			return new CarryReply(true, null, List.copyOf(known(req.ask()).values()));
		}
		if (req.tasks() != null)
			return tasks(req);
		List<StoreMutation> emitted = new ArrayList<>();
		List<CarriedItem> results = new ArrayList<>();
		synchronized (store.writeLock) {
			try (var tx = store.beginWrite()) {
				var batch = new Batch(tx.connection, req, emitted);
				if (batch.refusal() != null) {
					finished();
					return refuse(batch.refusal());
				}
				batch.createChannels();
				store.mergeOperatorNames(tx.connection, req.operatorNames(), null);
				if (req.items() != null)
					for (var item : req.items())
						results.add(batch.decide(item));
				if (req.summary() != null)
					results.add(batch.summarize());
				batch.finish();
				tx.commitHubChange();
			} catch (SQLException e) {
				throw new IllegalStateException("Cannot carry over changes from " + req.machine(), e);
			}
		}
		store.fireMutations(emitted);
		return new CarryReply(true, null, results);
	}

	/** Keeps one part of a channel's tasks. With the last one, all are applied together. */
	private CarryReply tasks(CarryRequest req) {
		if (!CarriedTasks.complete(req.tasks()))
			return refuse("BAD_REQUEST");
		List<StoreMutation> emitted = new ArrayList<>();
		List<CarriedItem> results;
		synchronized (store.writeLock) {
			if (!store.taskHub().established())
				return refuse(TASKS_PENDING);
			try (var tx = store.beginWrite()) {
				var batch = new Batch(tx.connection, req, emitted);
				if (batch.refusal() != null) {
					finished();
					return refuse(batch.refusal());
				}
				var tasks = new CarriedTasks(store, batch, req, emitted);
				var missing = tasks.missing();
				if (!missing.isEmpty()) {
					parts = true;
					tx.finish();
					return new CarryReply(true, null, List.of(), missing);
				}
				batch.createChannels();
				results = tasks.apply();
				tx.commitHubChange();
			} catch (SQLException e) {
				throw new IllegalStateException("Cannot carry over tasks from " + req.machine(), e);
			}
		}
		store.fireMutations(emitted);
		return new CarryReply(true, null, results, List.of());
	}

	/** Forgets parts that nobody has asked about since then. The other store sends them again. */
	void forgetParts(long before) {
		if (!parts)
			return;
		synchronized (store.writeLock) {
			try {
				parts = CarriedTasks.forget(store, before);
			} catch (SQLException | IllegalStateException e) {
				LOG.warn("Cannot delete the parts of tasks from another machine yet", e);
			}
		}
	}

	/** Those that a process left which stopped in between. */
	void forgetEarlierParts() {
		parts = true;
		forgetParts(Long.MAX_VALUE);
	}

	private static CarryReply refuse(String reason) {
		return new CarryReply(false, reason, List.of());
	}

	private synchronized boolean mayStart(String carryId) {
		long now = System.nanoTime();
		if (active != null && !active.equals(carryId) && now - activeNanos < 5_000_000_000L)
			return false;
		active = carryId;
		activeNanos = now;
		return true;
	}

	private synchronized void finished() {
		active = null;
	}

	static String time(String instant) {
		return TIME.format(Instant.parse(instant));
	}

	/** A name for texts and files. */
	static String plain(String machine) {
		String name = machine.replaceAll("[^A-Za-z0-9.-]", "-");
		return name.isBlank() ? "another-machine" : name.substring(0, Math.min(60, name.length()));
	}

	/** {@code foo.md} becomes {@code foo.from-macmini-20261224.md}. The folders stay. */
	static String nameBeside(String name, String machine, String changedAt, int number) {
		int slash = name.lastIndexOf('/') + 1, dot = name.lastIndexOf('.');
		if (dot <= slash)
			dot = name.length();
		String end = ".from-" + plain(machine) + "-" + DAY.format(Instant.parse(changedAt))
				+ (number > 1 ? "-" + number : "") + name.substring(dot);
		String start = name.substring(slash, dot);
		int room = Math.max(1, MAX_NAME_BYTES - end.getBytes(StandardCharsets.UTF_8).length);
		while (start.getBytes(StandardCharsets.UTF_8).length > room)
			start = start.substring(0, start.offsetByCodePoints(start.length(), -1));
		return name.substring(0, slash) + start + end;
	}

	static final Pattern FIRST_KEY = Pattern.compile("[MD]:([^:]+):(\\d{1,18})(?::.*)?", Pattern.DOTALL);

	private record Text(String kind, String subject, String body, long thread, long replyTo) {
	}

	/** One transaction of the Hub. */
	final class Batch {
		final Connection c;
		private final CarryRequest req;
		private final List<StoreMutation> emitted;
		final String now = Instant.now().toString();
		final ClusterHistory.Tail own, there;
		final ClusterHistory.Split split;
		private final long version;
		final String machine;
		private final Set<String> documents = new LinkedHashSet<>();
		private final Map<String, Map<String, Long>> carriedKeys = new HashMap<>();
		private final Map<List<String>, Map<Text, Long>> texts = new HashMap<>();
		private final Sessions sessions;

		Batch(Connection c, CarryRequest req, List<StoreMutation> emitted) throws SQLException {
			this.c = c;
			this.req = req;
			this.emitted = emitted;
			sessions = new Sessions(c);
			own = ClusterHistory.tail(c);
			there = new ClusterHistory.Tail(req.terms(), req.seq(), 0,
					req.tasks() == null ? 0 : req.tasks().taskRevision());
			var found = own.known() && there.known() ? ClusterHistory.split(own, there) : null;
			split = found == null || found.termId() == null ? null : found;
			version = number(c, "SELECT state_version+1 FROM cluster_meta WHERE id=1");
			machine = plain(req.machine());
		}

		/** Why nothing of this request can be decided, or null. */
		String refusal() throws SQLException {
			return !fromThisCluster() ? UNKNOWN_STORE : split == null ? UNKNOWN_HISTORY : null;
		}

		private boolean fromThisCluster() throws SQLException {
			return store.storageInstanceId().equals(req.storageId())
					|| number(c, "SELECT COUNT(*) FROM cluster_voters WHERE storage_instance_id=?", req.storageId()) > 0
					|| number(c, "SELECT COUNT(*) FROM cluster_nodes WHERE lease_storage_id=?", req.storageId()) > 0;
		}

		/**
		 * Nobody belongs to a channel that existed only there. The first coordinator to join gets
		 * it.
		 */
		void createChannels() throws SQLException {
			if (req.channels() == null)
				return;
			for (var entry : req.channels().entrySet()) {
				String channel = TigerTeamStore.normalizeChannelName(entry.getKey());
				if (channelExists(channel))
					continue;
				String text = entry.getValue() == null ? "" : entry.getValue();
				try (var p = c.prepareStatement(
						"INSERT INTO channels(name,description,coordinator_id,created_at,updated_at) VALUES(?,?,NULL,?,?)")) {
					p.setString(1, channel);
					p.setString(2, text);
					p.setString(3, now);
					p.setString(4, now);
					p.executeUpdate();
				}
				emitted.add(new StoreMutation(store.insertEvent(c, channel, EventType.CHANNEL_CREATED, SYSTEM, channel,
						"Created channel #" + channel + ", carried over from " + machine, Map.of("description", text),
						List.of(), now), true, null));
			}
		}

		private boolean channelExists(String channel) throws SQLException {
			return number(c, "SELECT COUNT(*) FROM channels WHERE name=?", channel) > 0;
		}

		void finish() throws SQLException {
			for (String channel : documents)
				store.taskHub().reconcile(c, channel, emitted);
		}

		/** An item that cannot be stored must not stop the others. */
		CarriedItem decide(CarryItem item) throws SQLException {
			if (item.at() == null || item.at().key() == null || item.at().seq() == null || item.channel() == null)
				throw new IllegalArgumentException("An item without a position");
			var known = known(item);
			if (known != null)
				return known;
			int sent = emitted.size(), mirrored = store.mirrorChanges();
			try (Statement st = c.createStatement()) {
				st.execute("SAVEPOINT carried_item");
				try {
					var result = fresh(item);
					st.execute("RELEASE carried_item");
					return result;
				} catch (IllegalArgumentException | IllegalStateException | SecurityException | SQLException refused) {
					if (refused instanceof SQLException sql && (sql.getErrorCode() & 0xff) != SQLITE_CONSTRAINT)
						throw sql;
					st.execute("ROLLBACK TO carried_item");
					st.execute("RELEASE carried_item");
					emitted.subList(sent, emitted.size()).clear();
					store.forgetMirrorChanges(mirrored);
					LOG.warnf("Did not carry over %s from %s: %s", item.at().key(), machine, refused.getMessage());
					return notCarried(item, "refused: " + refused.getMessage());
				}
			}
		}

		private CarriedItem known(CarryItem item) throws SQLException {
			var row = find(c, item.at().key());
			if (row != null)
				return row;
			// An older Hub keeps the events and loses the results.
			Long seq = carriedKeys(item.channel()).get(item.at().key());
			if (seq != null) {
				var event = store.findEventBySeqInTx(c, seq);
				if (event.type() == EventType.MESSAGE_POSTED)
					return save(item, CARRIED, Map.of(), "", seq);
				var d = item.document();
				String of = d == null ? "" : d.name();
				return save(item, event.targetId().equals(of) ? CARRIED : BESIDE,
						target(event, item, d == null || !there(d, of).everyone()), "", seq);
			}
			seq = original(item.at().key());
			return seq == null ? null : save(item, DUPLICATE, Map.of(), "", seq);
		}

		/**
		 * The number of the event that a key names, if it is in this history itself. Both histories
		 * may have gone the same way up to there. Or the other side has the item from a third
		 * history, which this one continues. Then it has another number there.
		 */
		private Long original(String key) {
			var parts = FIRST_KEY.matcher(key);
			return parts.matches() && own.has(parts.group(1), Long.parseLong(parts.group(2)))
					? Long.valueOf(parts.group(2)) : null;
		}

		/**
		 * Whether everyone may read this document now, and the one it stands beside. Nobody can
		 * tell that for a document that was here after {@code since} and is gone.
		 */
		private boolean open(String channel, String name, String of, long since) throws SQLException {
			var doc = store.findRawDoc(c, channel, name);
			var other = name.equals(of) ? null : store.findRawDoc(c, channel, of);
			boolean open = doc != null ? sessions.access(store, doc).everyone() : number(c,
					"SELECT COUNT(*) FROM channel_events WHERE channel=? AND target_id=? AND seq>? AND event_type='DOCUMENT_DELETED'",
					channel, name, since) == 0;
			return open && (other == null || sessions.access(store, other).everyone());
		}

		private Map<String, Long> carriedKeys(String channel) throws SQLException {
			var keys = carriedKeys.get(channel);
			if (keys == null) {
				keys = new HashMap<>();
				try (var p = c.prepareStatement("SELECT seq,json_extract(details_json,'$.carriedOver.key') "
						+ "FROM channel_events WHERE channel=? AND details_json LIKE '%\"carriedOver\"%' ORDER BY seq")) {
					p.setString(1, channel);
					try (var rs = p.executeQuery()) {
						while (rs.next())
							if (rs.getString(2) != null)
								keys.putIfAbsent(rs.getString(2), rs.getLong(1));
					}
				}
				carriedKeys.put(channel, keys);
			}
			return keys;
		}

		private CarriedItem fresh(CarryItem item) throws SQLException {
			if (item.problem() != null)
				return notCarried(item, item.problem());
			if (item.message() != null)
				return message(item, item.message());
			if (item.document() != null)
				return document(item, item.document());
			var holder = item.sameAs() == null ? null : find(c, item.sameAs());
			return holder == null ? notCarried(item, "not taken over by " + machine)
					: save(item, DUPLICATE, holder.target(), "", holder.anchorSeq());
		}

		private CarriedItem save(CarryItem item, String outcome, Map<String, Object> target, String reason, long anchor)
				throws SQLException {
			return save(item, outcome, target.isEmpty() ? "" : store.toJson(target), reason, anchor);
		}

		private CarriedItem save(CarryItem item, String outcome, String target, String reason, long anchor)
				throws SQLException {
			// Results that this history had only taken over do not belong into the summary.
			boolean counts = item.message() != null || item.document() != null || item.problem() != null;
			return save(item.at().key(), counts ? item.channel() : "", outcome, target, reason, anchor);
		}

		CarriedItem save(String key, String channel, String outcome, String target, String reason, long anchor)
				throws SQLException {
			String hash = hash(c, anchor);
			var row = new CarriedItem(key, channel, req.carryId(), outcome, target, reason, hash == null ? 0 : anchor,
					hash == null ? "" : hash);
			insert(c, row, version);
			return row;
		}

		private CarriedItem notCarried(CarryItem item, String reason) throws SQLException {
			return notCarried(item, Map.of(), reason);
		}

		private CarriedItem notCarried(CarryItem item, Map<String, Object> target, String reason) throws SQLException {
			return save(item, NOT_CARRIED, target, reason, lastSeq(c));
		}

		// ── Messages ───────────────────────────────────────────────────────

		private CarriedItem message(CarryItem item, CarryMessage m) throws SQLException {
			String channel = item.channel(), author = TigerTeamStore.validateAgentId(m.author(), true);
			boolean again = m.earlier() != null;
			if (!again && Arrays.stream(MessageKind.values()).noneMatch(k -> k.name().equals(m.kind())))
				return notCarried(item, "a message of an unknown kind");
			if (m.body() == null || m.body().isBlank())
				return notCarried(item, "a message without text");
			var root = place(channel, m.root());
			var parent = m.parent() == null ? root : place(channel, m.parent());
			// Without its place, an answer could look like another message with the same text.
			boolean placed = (m.root() == null || root != null) && (m.parent() == null || parent != null);
			// The answer in the thread is here under another number, or belongs to another thread by now.
			if (parent != null && parent.threadSeq() > 0)
				root = store.findEventBySeqInTx(c, parent.threadSeq());
			else if (parent != null)
				root = parent;
			long thread = root == null ? 0 : root.seq(),
					replyTo = parent == null || parent.seq() == thread ? 0 : parent.seq();
			if (!again) {
				Long same = duplicate(channel, author, m, placed, thread, replyTo);
				if (same != null)
					return save(item, DUPLICATE, Map.of(), "", same);
			}
			String from = plain(item.machine() == null ? machine : item.machine());
			Map<String, Object> origin = again ? new LinkedHashMap<>(m.earlier()) : new LinkedHashMap<>();
			String subject = m.subject(), body = m.body();
			if (!again) {
				origin.put("key", item.at().key());
				origin.put("machine", from);
				origin.put("number", item.at().seq());
				origin.put("at", m.createdAt());
				origin.put("kind", m.kind());
				origin.put("mentions", m.mentions() == null ? List.of() : m.mentions());
				if (m.guid() != null)
					origin.put("agentGuid", m.guid());
				subject = "[from " + from + ", " + time(m.createdAt()) + ", #" + item.at().seq() + "]"
						+ (subject == null || subject.isBlank() ? "" : " " + subject);
				String lost = m.root() != null && root == null
						? " It answered #" + (m.parent() == null ? m.root() : m.parent()).seq() + ", which is not here."
						: "";
				body = "> *Carried over from " + from + " · " + time(m.createdAt()) + " · was "
						+ ("AEIOU".indexOf(m.kind().charAt(0)) >= 0 ? "an " : "a ") + m.kind()
						+ " · Old message: check the current state before acting on it. Numbers like #12 or T-3 refer to "
						+ from + "'s history." + lost + "*\n\n" + body;
			}
			Map<String, Object> details = new LinkedHashMap<>();
			details.put("kind", MESSAGE);
			details.put("subject", subject);
			details.put("body", body);
			if (thread > 0) {
				details.put("threadSeq", thread);
				if (replyTo > 0)
					details.put("replyToSeq", replyTo);
				if (Boolean.TRUE.equals(m.broadcast()))
					details.put("broadcast", true);
			}
			details.put(ORIGIN, origin);
			var event = store.insertEvent(c, channel, EventType.MESSAGE_POSTED, author, null,
					author + ": [" + MESSAGE + "] " + subject, details, List.of(), now);
			store.touchChannel(c, channel, now);
			emitted.add(new StoreMutation(event, false, null));
			return save(item, CARRIED, Map.of(), "", event.seq());
		}

		/** The message that an item of the other history is here, or null. */
		ChannelEvent place(String channel, CarryRef ref) throws SQLException {
			if (ref == null)
				return null;
			Long seq = ref.seq() <= split.seq() ? ref.seq() : null;
			if (seq == null) {
				var row = find(c, ref.key());
				seq = row != null && !row.outcome().equals(NOT_CARRIED) ? Long.valueOf(row.anchorSeq())
						: carriedKeys(channel).get(ref.key());
				// A store sends only its own work. So nobody may have asked about this message yet.
				if (seq == null)
					seq = original(ref.key());
			}
			var event = seq == null ? null : store.findEventBySeqInTx(c, seq);
			return event != null && event.type() == EventType.MESSAGE_POSTED && channel.equals(event.channel()) ? event
					: null;
		}

		/** A client without an answer may have sent its message again to this history. */
		private Long duplicate(String channel, String author, CarryMessage m, boolean placed, long thread, long replyTo)
				throws SQLException {
			if (m.requestId() != null) {
				long seq = number(c,
						"SELECT result_version FROM processed_requests WHERE request_id=? AND op='postMessage' AND channel=?",
						m.requestId(), channel);
				if (seq > split.seq() && store.findEventBySeqInTx(c, seq) != null)
					return seq;
			}
			if (m.guid() == null || !placed)
				return null;
			var key = List.of(channel, author);
			var own = texts.get(key);
			if (own == null) {
				own = new HashMap<>();
				var identity = sessions.of(channel, author);
				try (PreparedStatement p = c.prepareStatement("SELECT * FROM channel_events WHERE channel=? "
						+ "AND actor_id=? AND seq>? AND event_type='MESSAGE_POSTED' ORDER BY seq DESC")) {
					p.setString(1, channel);
					p.setString(2, author);
					p.setLong(3, split.seq());
					try (ResultSet rs = p.executeQuery()) {
						while (rs.next()) {
							var e = store.readEvent(rs);
							if (m.guid().equals(identity.at(e.seq())))
								own.put(text(e), e.seq());
						}
					}
				}
				texts.put(key, own);
			}
			return own.get(new Text(m.kind(), Objects.requireNonNullElse(m.subject(), ""), m.body(), thread, replyTo));
		}

		private static Text text(ChannelEvent e) {
			return new Text(String.valueOf(e.details().get("kind")),
					e.details().get("subject") instanceof String s ? s : "", String.valueOf(e.details().get("body")),
					e.threadSeq(), e.details().get("replyToSeq") instanceof Number n ? n.longValue() : 0);
		}

		// ── Documents ──────────────────────────────────────────────────────

		private Map<String, Object> target(ChannelEvent event, CarryItem item, boolean hidden) {
			Map<String, Object> target = new LinkedHashMap<>();
			target.put("name", event.targetId());
			target.put("version", event.details().get("version"));
			target.put("sha256", event.details().get("sha256"));
			if (item.document() != null) {
				target.put("of", item.document().name());
				target.put("versions", item.document().versions());
			}
			if (event.type() == EventType.DOCUMENT_CREATED)
				target.put("new", true);
			if (hidden)
				target.put("hidden", true);
			return target;
		}

		private CarriedItem document(CarryItem item, CarryDocument d) throws SQLException {
			String channel = item.channel(), name = TigerTeamStore.normalizeDocName(d.name());
			String from = plain(item.machine() == null ? machine : item.machine());
			var doc = store.findRawDoc(c, channel, name);
			var there = there(d, name);
			var here = doc == null ? null : sessions.access(store, doc);
			Map<String, Object> named = new LinkedHashMap<>(Map.of("name", name, "of", name));
			// A deleted document has no permissions there any more.
			boolean hidden = !there.everyone() && !DELETED.equals(d.change()) || here != null && !here.everyone();
			if (hidden)
				named.put("hidden", true);
			if (DELETED.equals(d.change()))
				return doc == null ? save(item, DUPLICATE, named, "", lastSeq(c)) : notCarried(item, named, DELETED);
			if (ACCESS.equals(d.change()))
				return notCarried(item, named, ACCESS);
			if (d.content() == null || d.sha256() == null || d.changedAt() == null
					|| !d.sha256().equals(TigerTeamTlsAndAuth.sha256Hex(d.content().getBytes(StandardCharsets.UTF_8))))
				return notCarried(item, named, "its content was damaged");
			if (doc != null && doc.sha256().equals(d.sha256()))
				return save(item, DUPLICATE, named, "", lastChange(channel, name));
			String author = SYSTEM.equals(d.author()) ? SYSTEM : TigerTeamStore.validateAgentId(d.author(), true);
			boolean changed = doc == null || d.baseVersion() == null || d.baseVersion() != doc.version()
					|| !doc.sha256().equals(d.baseSha256())
					|| number(c,
							"SELECT COUNT(*) FROM channel_events WHERE channel=? AND target_id=? AND seq>? "
									+ "AND event_type IN ('PERMISSIONS_UPDATED'," + CONTENT_EVENTS + ")",
							channel, name, split.seq()) > 0;
			Map<String, Object> origin = new LinkedHashMap<>();
			if (d.earlier() != null)
				origin.putAll(d.earlier());
			else {
				origin.put("key", item.at().key());
				origin.put("machine", from);
				origin.put("number", item.at().seq());
				origin.put("at", d.changedAt());
				origin.put("document", name);
			}
			documents.add(channel);
			if (doc == null && NEW.equals(d.change())) {
				var members = sessions.members(channel);
				var access = there.alone(members);
				var event = write(item, name, d, access, author, "Carried over from " + from + ": " + note(d), origin);
				// Only the same session keeps the rights of the creator.
				String creator = d.creator();
				boolean same = creator != null
						&& (TigerTeamModel.OPERATOR_ACTOR.equals(creator) || there.guids().get(creator) != null
								&& there.guids().get(creator).equals(members.get(creator)));
				createdBy(channel, name, same ? creator : SYSTEM);
				return save(item, CARRIED, target(event, item, !access.everyone()), "", event.seq());
			}
			boolean status = name.startsWith("status/");
			if (changed && status)
				return notCarried(item, named, STATUS);
			if (!changed && here.within(there)) {
				var event = write(item, name, d, null, author, "Carried over from " + from + ": " + note(d), origin);
				return save(item, CARRIED, target(event, item, hidden), "", event.seq());
			}
			var access = here == null ? there.alone(sessions.members(channel)) : here.lower(there);
			String beside;
			int number = 1;
			do
				beside = nameBeside(name, from, d.changedAt(), number++);
			while (store.findRawDoc(c, channel, beside) != null);
			var event = write(item, TigerTeamStore.normalizeDocName(beside), d, access, SYSTEM,
					"The version of " + name + " that " + author + " wrote on " + from, origin);
			return save(item, BESIDE, target(event, item, hidden || !access.everyone()), changed ? "" : ACCESS,
					event.seq());
		}

		private static Access there(CarryDocument d, String name) {
			return new Access(TigerTeamModel.PLAN_DOC.equals(name), level(d.coordinatorAccess()),
					level(d.collaboratorAccess()), d.exceptions() == null ? Map.of() : d.exceptions(),
					d.guids() == null ? Map.of() : d.guids());
		}

		private static AccessLevel level(AccessLevel sent) {
			return sent == null ? AccessLevel.NONE : sent;
		}

		private static String note(CarryDocument d) {
			return d.summary() == null || d.summary().isBlank() ? "the version of " + d.author() : d.summary();
		}

		private ChannelEvent write(
			CarryItem item, String name, CarryDocument d, Access access, String author, String summary,
			Map<String, Object> origin) throws SQLException {
			store.upsertDocumentInternal(c, item.channel(), name,
					d.mimeType() == null || d.mimeType().isBlank() ? "text/plain" : d.mimeType(), d.content(), null,
					access == null ? null : access.coordinator(), access == null ? null : access.collaborator(),
					access == null ? null : access.exceptions(), author, summary, now, emitted, Map.of(ORIGIN, origin));
			store.touchChannel(c, item.channel(), now);
			return emitted.getLast().event();
		}

		private void createdBy(String channel, String name, String creator) throws SQLException {
			try (var p = c.prepareStatement("UPDATE channel_documents SET created_by=? WHERE channel=? AND name=?")) {
				p.setString(1, creator);
				p.setString(2, channel);
				p.setString(3, name);
				p.executeUpdate();
			}
		}

		private long lastChange(String channel, String name) throws SQLException {
			long seq = number(c, "SELECT COALESCE(MAX(seq),0) FROM channel_events WHERE channel=? AND target_id=? "
					+ "AND event_type IN (" + CONTENT_EVENTS + ")", channel, name);
			return seq > 0 ? seq : lastSeq(c);
		}

		// ── Summary ────────────────────────────────────────────────────────

		/** The number of the message of this kind about this copy, or 0. */
		long told(String channel, String kind) throws SQLException {
			return number(c, """
					SELECT COALESCE(MIN(seq),0) FROM channel_events WHERE channel=? AND actor_id='system'
					AND event_type='MESSAGE_POSTED' AND json_extract(details_json,'$.kind')=?
					AND json_extract(details_json,'$.carryId')=?
					""", channel, kind, req.carryId());
		}

		CarriedItem summarize() throws SQLException {
			var s = req.summary();
			String channel = TigerTeamStore.normalizeChannelName(s.channel()), key = summaryKey(req.carryId(), channel);
			var known = find(c, key);
			if (known != null)
				return known;
			if (!channelExists(channel))
				return save(key, "", NOT_CARRIED, "", "no such channel", lastSeq(c));
			// An older Hub keeps this message too and loses its result.
			long told = told(channel, SUMMARY);
			if (told > 0)
				return save(key, "", CARRIED, "", "", told);
			List<CarriedItem> items = new ArrayList<>();
			for (var row : rows(c, "carry_id=? AND channel=? ORDER BY anchor_seq,item_key", req.carryId(), channel))
				if (valid(c, row))
					items.add(row);
			var report = new Report(channel, items, s);
			String text = report.text();
			var mentions = report.mentions;
			Map<String, Object> details = new LinkedHashMap<>();
			details.put("kind", SUMMARY);
			details.put("subject", report.title(machine));
			details.put("body", text);
			details.put("machine", machine);
			details.put("file", s.file());
			details.put("carryId", req.carryId());
			long notice = number(c, """
					SELECT COALESCE(MAX(seq),0) FROM channel_events WHERE channel=? AND actor_id='system'
					AND event_type='MESSAGE_POSTED' AND json_extract(details_json,'$.kind')=?
					AND json_extract(details_json,'$.file')=?
					""", channel, SavedHistories.KIND, s.file());
			if (notice > 0) {
				details.put("threadSeq", notice);
				// Whoever does not follow the notice must see it too.
				details.put("broadcast", true);
			}
			var event = store.insertEvent(c, channel, EventType.MESSAGE_POSTED, SYSTEM, null,
					String.valueOf(details.get("subject")), details, List.copyOf(mentions), now, true);
			store.touchChannel(c, channel, now);
			emitted.add(new StoreMutation(event, false, null));
			return save(key, "", CARRIED, "", "", event.seq());
		}

		/** The text for one channel, from the stored results. So a retry finds the same. */
		private final class Report {
			private final List<CarriedItem> items;
			private final TigerTeamModel.CarrySummary extra;
			private final Map<String, Map<String, Object>> targets = new HashMap<>();
			private final List<String> lines = new ArrayList<>();
			final Set<String> mentions = new LinkedHashSet<>();

			Report(String channel, List<CarriedItem> items, TigerTeamModel.CarrySummary extra) throws SQLException {
				this.items = items;
				this.extra = extra;
				for (var item : items) {
					if (item.target().isEmpty())
						continue;
					var target = new LinkedHashMap<>(store.fromJson(item.target()));
					// Somebody may have changed the permissions since the item came.
					if (target.get("name") instanceof String name && !open(channel, name,
							target.get("of") instanceof String of ? of : name, item.anchorSeq()))
						target.put("hidden", true);
					targets.put(item.key(), target);
				}
			}

			private List<CarriedItem> of(String prefix, String outcome) {
				return items.stream().filter(i -> i.key().startsWith(prefix) && i.outcome().equals(outcome)).toList();
			}

			/** The changed tasks and queues that come after this summary. */
			private String follow() {
				if (extra.queues() == null)
					return "";
				int tasks = extra.tasks() == null ? 0 : extra.tasks();
				return (tasks > 0 ? count(tasks, "changed task") : "")
						+ (tasks > 0 && extra.queues() > 0 ? " and " : "")
						+ (extra.queues() > 0 ? "the order of " + count(extra.queues(), "queue") : "");
			}

			/** Whether there is something that a person may want to look at. */
			private boolean work() {
				return extra.tasks() != null && extra.tasks() > 0 || !follow().isEmpty()
						|| items.stream().anyMatch(i -> !i.outcome().equals(DUPLICATE));
			}

			String title(String from) {
				if (items.stream().anyMatch(i -> i.outcome().equals(CARRIED) || i.outcome().equals(BESIDE)))
					return "Work from " + from + " was carried over";
				if (!follow().isEmpty())
					return "Tasks from " + from + " are being carried over";
				if (work())
					return "Changes from " + from + " were not carried over";
				return extra.items() != null && extra.items() > 0 ? "Everything from " + from + " was already here"
						: "Nothing from " + from + " had to be carried over";
			}

			String text() throws SQLException {
				var messages = of("M:", CARRIED);
				int here = of("M:", DUPLICATE).size();
				if (!messages.isEmpty() || here > 0) {
					String line = "";
					if (!messages.isEmpty()) {
						long first = messages.getFirst().anchorSeq(), last = messages.getLast().anchorSeq();
						line = count(messages.size(), "message") + ": #" + first + (last > first ? " to #" + last : "")
								+ (here > 0 ? ". " : "");
					}
					lines.add(line + (here == 0 ? ""
							: count(here, "message") + (here == 1 ? " was" : " were") + " already here"));
				}
				List<Map<String, Object>> updated = new ArrayList<>(), created = new ArrayList<>();
				for (var item : of("D:", CARRIED)) {
					var target = target(item);
					(Boolean.TRUE.equals(target.get("new")) ? created : updated).add(target);
				}
				documents(updated, "document", "updated");
				documents(created, "new document", "");
				int same = of("D:", DUPLICATE).size();
				if (same > 0)
					lines.add(count(same, "document") + (same == 1 ? " was" : " were") + " already the same here");
				beside("", "changed on both sides");
				beside(ACCESS, "not replaced, because more people can read the one here");
				int before = extra.items() == null ? 0 : extra.items() - items.size();
				if (before > 0 && work())
					lines.add(count(before, "change") + (before == 1 ? " was" : " were") + " carried over earlier");
				missing();
				if (!follow().isEmpty())
					lines.add("Still to come, in a reply: " + follow());
				if (work()) {
					mentions.add("coordinator");
					named(messages);
				}
				var text = new StringBuilder("**" + title("`" + machine + "`") + "**");
				if (extra.from() != null && extra.to() != null) {
					String first = time(extra.from()), last = time(extra.to());
					text.append(first.equals(last) ? " (written " : " (written from ").append(first)
							.append(first.equals(last) ? "" : " to " + last).append(")");
				}
				if (!messages.isEmpty())
					text.append(". These are old messages and changes. Check the current state before acting on them.");
				text.append("\n");
				for (String line : lines)
					text.append("\n- ").append(line.strip());
				if (extra.file() != null)
					text.append("\n- Copy: `").append(extra.file().replace('`', '\'')).append("` on `")
							.append(plain(WorkingAlone.host(req.node()))).append("`");
				return text.toString();
			}

			private void documents(List<Map<String, Object>> targets, String what, String verb) {
				if (targets.isEmpty())
					return;
				lines.add(count(targets.size(), what) + (verb.isEmpty() ? "" : " " + verb) + names(targets,
						t -> "`" + t.get("name") + "`" + (t.get("versions") instanceof Number n && n.intValue() > 1
								? " (the last of " + n + " versions)" : "")));
			}

			private void beside(String reason, String why) {
				var targets = of("D:", BESIDE).stream().filter(i -> i.reason().equals(reason)).map(this::target)
						.toList();
				if (!targets.isEmpty())
					lines.add("**" + count(targets.size(), "document") + " " + why + "**" + names(targets,
							t -> "`" + t.get("of") + "`, the other version is `" + t.get("name") + "`"));
			}

			private void missing() {
				List<String> parts = new ArrayList<>();
				Map<String, List<Map<String, Object>>> documents = new LinkedHashMap<>();
				for (var item : of("D:", NOT_CARRIED))
					documents.computeIfAbsent(item.reason(), r -> new ArrayList<>()).add(target(item));
				documents.forEach((reason, targets) -> parts.add(switch (reason) {
				case DELETED -> count(targets.size(), "deleted document");
				case ACCESS -> count(targets.size(), "document") + " with changed permissions";
				case STATUS -> count(targets.size(), "status document") + " changed on both sides";
				default -> count(targets.size(), "document") + " (" + brief(reason) + ")";
				} + names(targets, t -> "`" + t.get("name") + "`")));
				Map<String, Integer> messages = new LinkedHashMap<>();
				for (var item : of("M:", NOT_CARRIED))
					messages.merge(brief(item.reason()), 1, Integer::sum);
				messages.forEach((reason, n) -> parts.add(count(n, "message") + " (" + reason + ")"));
				if (extra.locks() != null && extra.locks() > 0)
					parts.add(count(extra.locks(), "lock"));
				if (extra.queues() == null && extra.tasks() != null && extra.tasks() > 0)
					parts.add(count(extra.tasks(), "changed task"));
				if (!parts.isEmpty())
					lines.add("Not carried over: " + String.join("; ", parts));
			}

			/** An error text could contain a name that not everyone may read. */
			private static String brief(String reason) {
				return reason.replaceFirst(":.*", "");
			}

			private Map<String, Object> target(CarriedItem item) {
				return targets.getOrDefault(item.key(), Map.of());
			}

			/** Names only what everyone may read now and could read on the other side. */
			private String names(
				List<Map<String, Object>> targets, java.util.function.Function<Map<String, Object>, String> name) {
				var open = targets.stream().filter(t -> !Boolean.TRUE.equals(t.get("hidden")) && t.get("name") != null)
						.map(name).toList();
				if (open.isEmpty())
					return "";
				boolean all = open.size() <= 50;
				return ": " + String.join(", ", all ? open : open.subList(0, LISTED))
						+ (all ? "" : " and " + (open.size() - LISTED) + " more");
			}

			/** The people that an old message was for. Groups are not called again. */
			private void named(List<CarriedItem> messages) throws SQLException {
				Map<String, Set<String>> members = new HashMap<>();
				for (var item : messages) {
					var event = store.findEventBySeqInTx(c, item.anchorSeq());
					if (event == null || !(event.details().get(ORIGIN) instanceof Map<?, ?> origin)
							|| !(origin.get("mentions") instanceof List<?> old))
						continue;
					var present = members.get(event.channel());
					if (present == null)
						members.put(event.channel(), present = TigerTeamStore.listChannelMemberIds(c, event.channel()));
					for (Object name : old)
						if (!GROUPS.contains(String.valueOf(name).toLowerCase(Locale.ROOT)))
							present.stream().filter(m -> m.equalsIgnoreCase(String.valueOf(name))).findFirst()
									.ifPresent(mentions::add);
				}
			}
		}
	}

	static String summaryKey(String carryId, String channel) {
		return "S:" + carryId + ":" + channel;
	}

	static String count(int n, String what) {
		return n + " " + what + (n == 1 ? "" : "s");
	}
}
