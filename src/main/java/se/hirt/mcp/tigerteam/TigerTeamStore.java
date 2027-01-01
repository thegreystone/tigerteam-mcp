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

import tools.jackson.core.type.TypeReference;
import tools.jackson.databind.ObjectMapper;
import jakarta.annotation.PostConstruct;
import jakarta.annotation.PreDestroy;
import jakarta.enterprise.context.ApplicationScoped;
import jakarta.inject.Inject;
import org.jboss.logging.Logger;
import org.sqlite.JDBC;
import org.sqlite.SQLiteConfig.TransactionMode;
import org.sqlite.SQLiteConnection;
import se.hirt.mcp.tigerteam.TigerTeamModel.AccessLevel;
import se.hirt.mcp.tigerteam.TigerTeamModel.AgentInfo;
import se.hirt.mcp.tigerteam.TigerTeamModel.AgentPresence;
import se.hirt.mcp.tigerteam.TigerTeamModel.ChannelAgentRef;
import se.hirt.mcp.tigerteam.TigerTeamModel.ChannelEvent;
import se.hirt.mcp.tigerteam.TigerTeamModel.ChannelLock;
import se.hirt.mcp.tigerteam.TigerTeamModel.ChannelMember;
import se.hirt.mcp.tigerteam.TigerTeamModel.ChannelRole;
import se.hirt.mcp.tigerteam.TigerTeamModel.ChannelState;
import se.hirt.mcp.tigerteam.TigerTeamModel.ChannelSummary;
import se.hirt.mcp.tigerteam.TigerTeamModel.ClusterMode;
import se.hirt.mcp.tigerteam.TigerTeamModel.ClusterSnapshot;
import se.hirt.mcp.tigerteam.TigerTeamModel.ClusterDelta;
import se.hirt.mcp.tigerteam.TigerTeamModel.DeletedDocument;
import se.hirt.mcp.tigerteam.ReplicaDelta.Outcome;
import se.hirt.mcp.tigerteam.TigerTeamModel.ClusterVoter;
import se.hirt.mcp.tigerteam.TigerTeamModel.DocumentAcl;
import se.hirt.mcp.tigerteam.TigerTeamModel.DocumentRevision;
import se.hirt.mcp.tigerteam.TigerTeamModel.DocumentSnapshot;
import se.hirt.mcp.tigerteam.TigerTeamModel.DocumentSummary;
import se.hirt.mcp.tigerteam.TigerTeamModel.EventType;
import se.hirt.mcp.tigerteam.TigerTeamModel.JoinResult;
import se.hirt.mcp.tigerteam.TigerTeamModel.LockListing;
import se.hirt.mcp.tigerteam.TigerTeamModel.LockResult;
import se.hirt.mcp.tigerteam.TigerTeamModel.MessageKind;
import se.hirt.mcp.tigerteam.TigerTeamModel.NodeHeartbeatRequest;
import se.hirt.mcp.tigerteam.TigerTeamModel.NodeLeaseInfo;
import se.hirt.mcp.tigerteam.TigerTeamModel.PollResult;
import se.hirt.mcp.tigerteam.TigerTeamModel.ProcessedRequestRecord;
import se.hirt.mcp.tigerteam.TigerTeamModel.ReplicatedChannelDump;
import se.hirt.mcp.tigerteam.TigerTeamModel.ReplicatedDocumentDump;
import se.hirt.mcp.tigerteam.TigerTeamModel.ReplicatedReservedMember;
import se.hirt.mcp.tigerteam.TigerTeamModel.ReplicatedRevisionDump;
import se.hirt.mcp.tigerteam.TigerTeamModel.ReservedMember;
import se.hirt.mcp.tigerteam.TigerTeamModel.ThreadSummary;
import se.hirt.mcp.tigerteam.TigerTeamModel.ThreadView;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.AtomicMoveNotSupportedException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.nio.file.attribute.PosixFilePermission;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.time.Instant;
import java.time.format.DateTimeFormatter;
import java.time.format.DateTimeFormatterBuilder;
import java.time.format.DateTimeParseException;
import java.util.function.BiFunction;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Collection;
import java.util.Collections;
import java.util.Deque;
import java.util.HashMap;
import java.util.HexFormat;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Objects;
import java.util.Properties;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.function.Consumer;
import java.util.function.Predicate;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

/**
 * Durable SQLite WAL store backing channels, coordinator/collaborator roles, document ACLs and
 * revisions, mirrored Markdown files, and the monotonic per-channel event stream.
 */
@ApplicationScoped
public class TigerTeamStore implements AutoCloseable {

	private static final Logger LOG = Logger.getLogger(TigerTeamStore.class);

	private static final Pattern CHANNEL_NAME_PATTERN = Pattern.compile("^[a-z0-9][a-z0-9._-]{0,63}$");
	private static final Pattern AGENT_ID_PATTERN = Pattern.compile("^[a-zA-Z0-9][a-zA-Z0-9._-]{0,63}$");
	private static final Pattern MENTION_PATTERN = Pattern
			.compile("(?<![a-zA-Z0-9._@-])@([a-zA-Z0-9][a-zA-Z0-9._-]{0,63})");
	private static final Set<String> RESERVED_AGENT_IDS = Set.of("operator", "system", "all", "coordinator",
			"collaborators");
	private static final Set<String> RESERVED_MENTION_TARGETS = Set.of("all", "coordinator", "collaborators");

	private static final TypeReference<Map<String, Object>> MAP_TYPE = new TypeReference<>() {
	};
	private static final TypeReference<List<String>> LIST_STRING_TYPE = new TypeReference<>() {
	};

	@Inject
	TigerTeamConfig config;

	@Inject
	ObjectMapper mapper;

	@org.eclipse.microprofile.config.inject.ConfigProperty(name = "quarkus.application.version", defaultValue = "")
	String applicationVersion;

	final Object writeLock = new Object();
	private final TigerTeamTaskHub taskHub = new TigerTeamTaskHub(this);
	private final ApprovalStore approvals = new ApprovalStore(this);
	// Needs the configuration, which is set after construction.
	private volatile ClusterVoters clusterVoters;

	private ClusterVoters voters() {
		var current = clusterVoters;
		if (current != null)
			return current;
		synchronized (writeLock) {
			if (clusterVoters == null)
				clusterVoters = new ClusterVoters(this, defaultLeaseDurationMs());
			return clusterVoters;
		}
	}

	ApprovalStore approvals() {
		return approvals;
	}

	private final CarriedItems carried = new CarriedItems(this);

	CarriedItems carried() {
		return carried;
	}

	TigerTeamTaskHub taskHub() {
		return taskHub;
	}

	long taskPromotionTime() {
		return taskHub.promoted();
	}

	record TaskDoc(String document, long version, String sha256, boolean visible) {
	}

	TaskDoc taskDoc(Connection c, String channel, String name, String actor, ChannelMember viewer) throws SQLException {
		RawDocRow doc = findRawDoc(c, channel, name);
		if (doc == null)
			return null;
		boolean visible = computeEffectiveAccess(doc, loadAgentOverrides(c, channel, name), actor, viewer).canRead();
		return new TaskDoc(name, doc.version(), doc.sha256(), visible);
	}

	private volatile long hubSinceMs = Long.MAX_VALUE;
	private volatile long lastSweepMs = Long.MAX_VALUE;
	private volatile String backupError;

	private record LeaseWindow(String receiver, Map<String, Long> credits) {
	}

	private volatile LeaseWindow leases;

	// Fixed precision UTC strings sort chronologically, including on exact second boundaries.
	private static final DateTimeFormatter ACTIVITY_TIME = new DateTimeFormatterBuilder().appendInstant(3)
			.toFormatter();

	static String activityTimestamp(long timeMs) {
		return timeMs > 0 ? ACTIVITY_TIME.format(Instant.ofEpochMilli(timeMs)) : "";
	}

	private static String boundedActivity(String timestamp, long nowMs) {
		if (timestamp == null || timestamp.isEmpty()) {
			return "";
		}
		try {
			return activityTimestamp(Math.min(nowMs, Instant.parse(timestamp).toEpochMilli()));
		} catch (DateTimeParseException | ArithmeticException ignored) {
			return "";
		}
	}

	private volatile String localActivityNode;
	private volatile BiFunction<String, String, ChannelAgentRef> localActivity;

	void setLocalActivitySource(String nodeId, BiFunction<String, String, ChannelAgentRef> source) {
		localActivity = source;
		localActivityNode = nodeId;
	}

	private final List<Consumer<StoreMutation>> listeners = new CopyOnWriteArrayList<>();

	private Path dataDirPath;
	private String jdbcUrl;
	private volatile String storageInstanceId;
	private volatile int localProtocolVersion = TigerTeamModel.CLUSTER_PROTOCOL_VERSION;
	private volatile int localMinProtocolVersion = TigerTeamModel.MIN_SUPPORTED_CLUSTER_PROTOCOL;
	private volatile int localSchemaVersion = TigerTeamModel.SQLITE_SCHEMA_VERSION;
	private volatile int localMinSupportedSchemaVersion = TigerTeamModel.MIN_SUPPORTED_SQLITE_SCHEMA_VERSION;
	private volatile int localMinReaderSchemaVersion = TigerTeamModel.MIN_READER_SQLITE_SCHEMA_VERSION;

	public record StoreMutation(ChannelEvent event, boolean resourceListChanged, String updatedDocumentName) {
	}

	private static final Set<PosixFilePermission> GROUP_OR_OTHER_PERMS = Set.of(PosixFilePermission.GROUP_READ,
			PosixFilePermission.GROUP_WRITE, PosixFilePermission.GROUP_EXECUTE, PosixFilePermission.OTHERS_READ,
			PosixFilePermission.OTHERS_WRITE, PosixFilePermission.OTHERS_EXECUTE);

// All application writes are serialized by writeLock. SQLite's keeper has its own
// thread after initialization so a checkpoint never holds that monitor.
	private volatile Connection keeperConnection;
	private Connection writerConnection;
	private ScheduledExecutorService checkpoints;
	private final Object checkpointLock = new Object();
	private volatile long lastWriteNanos;
	// Only this process's writer advances the generation, under writeLock.
	private volatile long committedWrites;
	private long checkpointedWrites;
	private volatile boolean writing;
	private static final long WAL_LIMIT = 64L * 1024 * 1024;

	private Connection writer() throws SQLException {
		if (!Thread.holdsLock(writeLock))
			throw new IllegalStateException("SQLite writer needs the store write lock");
		if (keeperConnection == null)
			throw new SQLException("Store is closed");
		if (writerConnection == null) {
			var c = openWriteConnection();
			try (var st = c.createStatement()) {
				st.execute("PRAGMA wal_autocheckpoint=0");
				st.execute("PRAGMA journal_size_limit=" + WAL_LIMIT);
			} catch (SQLException failure) {
				c.close();
				throw failure;
			}
			writerConnection = c;
		}
		if (writing)
			throw new IllegalStateException("Nested SQLite writer");
		lastWriteNanos = System.nanoTime();
		return writerConnection;
	}

	private void discardWriter() {
		var failed = writerConnection;
		writerConnection = null;
		if (failed != null) {
			try {
				failed.close();
			} catch (SQLException error) {
				LOG.warn("Could not close SQLite writer", error);
			}
		}
	}

	private static long totalChanges(Connection c) throws SQLException {
		try (var st = c.createStatement(); var rs = st.executeQuery("SELECT total_changes()")) {
			if (!rs.next())
				throw new SQLException("Missing SQLite change counter");
			return rs.getLong(1);
		}
	}

	WriteTransaction beginWrite() throws SQLException {
		return new WriteTransaction(writer());
	}

	private void executeAutoCommit(PreparedStatement update) throws SQLException {
		if (update.executeUpdate() > 0)
			committedWrites++;
	}

	private static void rollbackWriter(Connection connection) throws SQLException {
		if (connection.getAutoCommit())
			return;
		// sqlite-jdbc starts another transaction inside rollback(). A deferred BEGIN
		// leaves the writer lock free while we switch back to auto-commit.
		var config = ((SQLiteConnection) connection).getConnectionConfig();
		config.setTransactionMode(TransactionMode.DEFERRED);
		try {
			connection.rollback();
			connection.setAutoCommit(true);
		} finally {
			config.setTransactionMode(TransactionMode.IMMEDIATE);
		}
	}

	/**
	 * Changes of the Markdown mirrors that belong to the current transaction. Only a commit makes
	 * them.
	 */
	private final List<Runnable> mirrorChanges = new ArrayList<>();

	int mirrorChanges() {
		return mirrorChanges.size();
	}

	/** After going back to a savepoint: forgets the changes made since then. */
	void forgetMirrorChanges(int before) {
		mirrorChanges.subList(before, mirrorChanges.size()).clear();
	}

	private void changeMirrors() {
		for (var change : mirrorChanges)
			try {
				change.run();
			} catch (RuntimeException e) {
				LOG.warn("The change was saved, but document mirroring failed", e);
			}
	}

	final class WriteTransaction implements AutoCloseable {
		final Connection connection;
		private final long baseline;
		private boolean finished;

		private WriteTransaction(Connection c) throws SQLException {
			connection = c;
			writing = true;
			try {
				c.setAutoCommit(false);
				baseline = totalChanges(c);
			} catch (SQLException | RuntimeException failure) {
				discardWriter();
				writing = false;
				throw failure;
			}
		}

// sqlite-jdbc commit() immediately begins another IMMEDIATE transaction.
// A failure to reacquire that lock would report a saved operation as failed.
		void finish() throws SQLException {
			finish(totalChanges(connection) > baseline);
		}

		private void finish(boolean changed) throws SQLException {
			connection.setAutoCommit(true);
			finished = true;
			if (changed)
				committedWrites++;
			changeMirrors();
		}

		boolean changed() throws SQLException {
			return totalChanges(connection) > baseline;
		}

		void commitHubChange() throws SQLException {
			boolean changed = changed();
			if (changed) {
				bumpState(connection);
				String source = ClusterHistory.writer(connection);
				// This change passed its Hub check, then the Hub stepped down and another Hub's rows arrived. Its
				// term must not get a change that it never saw.
				if (promoted && foreign(source))
					throw new IllegalStateException(
							"This process no longer serves as Hub, so the change was not saved. Try again.");
				if (source.isEmpty() && ClusterHistory.hasTerms(connection)
						|| !hasLiveVoterMajority(connection, System.currentTimeMillis())) {
					try (var st = connection.createStatement()) {
						st.executeUpdate("UPDATE cluster_meta SET isolated_writes=1 WHERE id=1 AND isolated_writes=0");
					}
				}
			}
			finish(changed);
		}

		@Override
		public void close() throws SQLException {
			try {
				if (!finished) {
// The JDBC flag can already be true when COMMIT itself failed.
// Never reuse a connection in an uncertain state.
					if (!connection.getAutoCommit()) {
						rollbackWriter(connection);
						if (!connection.getAutoCommit())
							discardWriter();
					} else
						discardWriter();
				}
			} catch (SQLException | RuntimeException failure) {
				discardWriter();
				throw failure;
			} finally {
				mirrorChanges.clear();
				lastWriteNanos = System.nanoTime();
				writing = false;
			}
		}
	}

	private void startCheckpoints() throws SQLException {
		try (var st = keeperConnection.createStatement()) {
			st.execute("PRAGMA busy_timeout=0");
			st.execute("PRAGMA journal_size_limit=" + WAL_LIMIT);
		}
		checkpoints = Executors.newSingleThreadScheduledExecutor(r -> {
			var t = new Thread(r, "tigerteam-wal-checkpoint");
			t.setDaemon(true);
			return t;
		});
		checkpoints.scheduleWithFixedDelay(this::checkpoint, 2, 2, TimeUnit.SECONDS);
	}

	boolean checkpoint() {
		return checkpointIfNeeded(WAL_LIMIT);
	}

	boolean checkpointIfNeeded(long walLimit) {
		synchronized (checkpointLock) {
			var keeper = keeperConnection;
			// A shared WAL can stay allocated indefinitely. An idle sibling must not
			// keep flushing the active writer's changes every two seconds.
			long target = committedWrites;
			if (keeper == null || target == checkpointedWrites)
				return false;
			try {
				Path wal = dataDirPath.resolve("tigerteam.db-wal");
				long size = Files.exists(wal) ? Files.size(wal) : 0;
				if (size == 0) {
					checkpointedWrites = target;
					return false;
				}
				try (var st = keeper.createStatement()) {
					// Retry a busy or incomplete checkpoint even without another write.
					try (var result = st.executeQuery("PRAGMA wal_checkpoint(PASSIVE)")) {
						if (!result.next() || result.getInt(1) != 0 || result.getLong(2) != result.getLong(3))
							return false;
					}
					if (size > walLimit) {
						if (writing || System.nanoTime() - lastWriteNanos < TimeUnit.MILLISECONDS.toNanos(500))
							return false;
						try (var result = st.executeQuery("PRAGMA wal_checkpoint(TRUNCATE)")) {
							if (!result.next() || result.getInt(1) != 0)
								return false;
						}
					}
					// A concurrent commit belongs to the next round.
					checkpointedWrites = target;
					return true;
				}
			} catch (IOException | SQLException | RuntimeException e) {
				LOG.debug("Deferring SQLite checkpoint", e);
				return false;
			}
		}
	}

	@PreDestroy
	@Override
	public void close() {
		Connection keeper;
		synchronized (writeLock) {
			if (checkpoints != null) {
				checkpoints.shutdownNow();
				checkpoints = null;
			}
			discardWriter();
			keeper = keeperConnection;
			keeperConnection = null;
		}
		synchronized (checkpointLock) {
			if (keeper != null) {
				try {
					keeper.close();
				} catch (SQLException e) {
					LOG.warn("Could not close the SQLite keeper", e);
				}
			}
		}
	}

	@PostConstruct
	void init() {
		try {
			leases = new LeaseWindow(UUID.randomUUID().toString(), Map.of());
			dataDirPath = resolveDataDirPath(config.dataDir());
			boolean createdDataDir = !Files.exists(dataDirPath);
			Files.createDirectories(dataDirPath);
			if (createdDataDir || isDefaultUserDataDir(dataDirPath)) {
				restrictDirectoryToOwnerOnly(dataDirPath);
			} else {
				warnIfSharedDataDirAccessibleToOthers(dataDirPath);
			}
			Path dbPath = dataDirPath.resolve("tigerteam.db");
			jdbcUrl = "jdbc:sqlite:" + dbPath;
			initSchemaWithRetry();
			reconcileOperatorTrustAtStart();
			taskHub.adopt(replicaHead());
			carried.forgetEarlierParts();
			restrictSqliteFilesToOwnerOnly(dbPath);
			startCheckpoints();
		} catch (IOException | SQLException e) {
			close();
			throw new IllegalStateException("Failed to initialize TigerTeamStore in " + config.dataDir(), e);
		} catch (RuntimeException e) {
			close();
			throw e;
		}
	}

	static boolean isDefaultUserDataDir(Path dir) {
		return dir != null && dir.toAbsolutePath().normalize().equals(resolveDataDirPath(null));
	}

	static void restrictDirectoryToOwnerOnly(Path dir) {
		try {
			Files.setPosixFilePermissions(dir, Set.of(PosixFilePermission.OWNER_READ, PosixFilePermission.OWNER_WRITE,
					PosixFilePermission.OWNER_EXECUTE));
		} catch (UnsupportedOperationException | IOException ignored) {
		}
	}

	static void restrictFileToOwnerOnly(Path file) {
		try {
			if (Files.exists(file)) {
				Files.setPosixFilePermissions(file,
						Set.of(PosixFilePermission.OWNER_READ, PosixFilePermission.OWNER_WRITE));
			}
		} catch (UnsupportedOperationException | IOException ignored) {
		}
	}

	static void restrictSqliteFilesToOwnerOnly(Path dbPath) {
		restrictFileToOwnerOnly(dbPath);
		restrictFileToOwnerOnly(Path.of(dbPath.toString() + "-wal"));
		restrictFileToOwnerOnly(Path.of(dbPath.toString() + "-shm"));
	}

	private static void warnIfSharedDataDirAccessibleToOthers(Path dir) {
		try {
			Set<PosixFilePermission> perms = Files.getPosixFilePermissions(dir);
			if (!Collections.disjoint(perms, GROUP_OR_OTHER_PERMS)) {
				LOG.warnf(
						"Existing custom data directory %s allows group/other access; leaving directory mode unchanged and restricting TigerTeam database/subdirectories instead",
						dir);
			}
		} catch (UnsupportedOperationException | IOException ignored) {
		}
	}

	private void initSchemaWithRetry() throws SQLException {
		SQLException last = null;
		for (int attempt = 0; attempt < 10; attempt++) {
			try {
				keeperConnection = openWriteConnection();
				try (Statement st = keeperConnection.createStatement()) {
					st.execute("PRAGMA journal_mode = WAL");
				}
				initSchema(keeperConnection);
				return;
			} catch (SQLException e) {
				close();
				last = e;
				if (attempt < 9) {
					try {
						Thread.sleep(50L * (attempt + 1));
					} catch (InterruptedException ie) {
						Thread.currentThread().interrupt();
						throw e;
					}
				}
			}
		}
		throw last;
	}

	static Path resolveDataDirPath(String rawPath) {
		if (rawPath == null || rawPath.isBlank()) {
			return Path.of(System.getProperty("user.home", "."), ".tigerteam-mcp").toAbsolutePath().normalize();
		}
		String trimmed = rawPath.trim();
		String home = System.getProperty("user.home");
		if (home != null && !home.isBlank()) {
			if ("~".equals(trimmed)) {
				return Path.of(home).toAbsolutePath().normalize();
			}
			if (trimmed.startsWith("~/") || trimmed.startsWith("~\\")) {
				return Path.of(home).resolve(trimmed.substring(2)).toAbsolutePath().normalize();
			}
		}
		return Path.of(trimmed).toAbsolutePath().normalize();
	}

	public void addMutationListener(Consumer<StoreMutation> listener) {
		listeners.add(Objects.requireNonNull(listener, "listener"));
	}

	public Path dataDirPath() {
		return dataDirPath;
	}

	public String storageInstanceId() {
		return storageInstanceId;
	}

	// First enrollment is allowed even after several solo starts or an interrupted first snapshot.
	boolean acceptsCluster(String remoteId) {
		if (remoteId == null || remoteId.isBlank())
			return false;
		try (Connection conn = openConnection(); PreparedStatement ps = conn.prepareStatement("""
				SELECT cluster_id=? OR (last_imported_seq=0 AND NOT EXISTS(SELECT 1 FROM channels)
				    AND NOT EXISTS(SELECT 1 FROM channel_events)) FROM cluster_meta WHERE id=1
				""")) {
			ps.setString(1, remoteId);
			try (ResultSet rs = ps.executeQuery()) {
				return rs.next() && rs.getBoolean(1);
			}
		} catch (SQLException e) {
			throw new IllegalStateException("Cannot validate cluster membership", e);
		}
	}

	/** Inside a transaction that may just have changed it, such as a snapshot import. */
	private static String clusterIdInTx(Connection conn) throws SQLException {
		try (PreparedStatement ps = conn.prepareStatement("SELECT cluster_id FROM cluster_meta WHERE id = 1");
				ResultSet rs = ps.executeQuery()) {
			return rs.next() && rs.getString(1) != null ? rs.getString(1) : "";
		}
	}

	public String clusterId() {
		try (Connection conn = openConnection();
				PreparedStatement ps = conn.prepareStatement("SELECT cluster_id FROM cluster_meta WHERE id = 1");
				ResultSet rs = ps.executeQuery()) {
			return rs.next() ? rs.getString(1) : "";
		} catch (SQLException e) {
			return "";
		}
	}

	/**
	 * This store's {@code operatorDigest} for a delta request (§2.1.5), or null if it cannot be
	 * read. Without it, the Hub only leaves its key rows out.
	 */
	String operatorDigest() {
		try (Connection conn = openConnection()) {
			return OperatorKeys.digest(conn);
		} catch (SQLException e) {
			LOG.debug("Cannot read the operator digest: " + e.getMessage());
			return null;
		}
	}

	// ── Events for agents ──────────────────────────────────────────────────

	private final OperatorIdentity operatorIdentity = new OperatorIdentity(this::operatorSnapshot,
			new OperatorVerificationCache<>());

	/**
	 * The events as an agent of this node gets them, with what this node found out about the
	 * operator's signature (TT-12d §3.3). It needs whole events, so shorten them afterwards. Only
	 * once per event, because the result has no proof any more. Another node must get the stored
	 * event, so that it can check by itself.
	 */
	List<ChannelEvent> forAgents(List<ChannelEvent> events) {
		return operatorIdentity.projectAll(events, false);
	}

	PollResult forAgents(PollResult poll) {
		return new PollResult(forAgents(poll.events()), poll.scannedThroughSeq(), poll.scannedThroughChannelSeq());
	}

	/**
	 * The same for the console and the app (TT-12d §3.3), with the proof, because the app checks it
	 * again. Also only for the answer of this node, never for another node.
	 */
	List<ChannelEvent> forConsole(List<ChannelEvent> events) {
		return operatorIdentity.projectAll(events, true);
	}

	ChannelEvent forConsole(ChannelEvent event) {
		return operatorIdentity.project(event, true);
	}

	ChannelState forConsole(ChannelState state) {
		return withName(state, forConsole(state.recentEvents()));
	}

	ThreadView forConsole(ThreadView view) {
		var events = new ArrayList<ChannelEvent>();
		events.add(view.root());
		events.addAll(view.replies());
		events = new ArrayList<>(forConsole(events));
		return new ThreadView(view.channel(), view.threadSeq(), view.threadChannelSeq(), events.removeFirst(),
				view.replyCount(), view.participants(), view.notifyOnOperatorReply(), view.hasOperatorAdvice(),
				view.lastReplySeq(), view.lastReplyAt(), view.hasMoreReplies(), events);
	}

	/** Also the operator's name, as this node checked it and not as the Hub says it. */
	ChannelState forAgents(ChannelState state) {
		return withName(state, forAgents(state.recentEvents()));
	}

	private ChannelState withName(ChannelState state, List<ChannelEvent> events) {
		var name = operatorName();
		return new ChannelState(state.channel(), state.caller(), state.members(), state.documents(), events,
				state.locks(), state.locksAvailable(), state.taskSummary(), state.openApprovals(),
				state.approvalsAvailable(), name == null || name.operatorName().isEmpty() ? null : name.operatorName(),
				name == null || name.operatorAlias().isEmpty() ? null : name.operatorAlias());
	}

	/** What one read of the trust file and the database gives, see {@link #operatorSnapshot}. */
	private record OperatorView(OperatorIdentity.Snapshot snapshot, OperatorNamesStore.Verifier verifier) {
	}

	private record CurrentName(String stamp, OperatorNames.Entry entry) {
	}

	private volatile CurrentName currentName;

	/** The name that counts now, or null. */
	OperatorNames.Entry operatorName() {
		try (Connection conn = openConnection()) {
			conn.setAutoCommit(false);
			try {
				return operatorName(conn);
			} finally {
				conn.rollback();
			}
		} catch (SQLException e) {
			throw new IllegalStateException("Cannot read the operator's name", e);
		}
	}

	/** The same inside a transaction of the caller. */
	OperatorNames.Entry operatorName(Connection conn) throws SQLException {
		if (OperatorNamesStore.exportRows(conn).isEmpty())
			return null;
		var view = operatorView(conn);
		String stamp = view.snapshot().stamp();
		var known = currentName;
		if (known == null || !known.stamp().equals(stamp))
			currentName = known = new CurrentName(stamp,
					OperatorNamesStore.current(conn, view.snapshot().clusterId(), view.verifier()));
		return known.entry();
	}

	/** Every name with its claims and proof, so that a client can check them itself. */
	List<OperatorNamesStore.ReplicatedOperatorName> operatorNames() {
		try (Connection conn = openConnection()) {
			return OperatorNamesStore.exportRows(conn);
		} catch (SQLException e) {
			throw new IllegalStateException("Cannot read the operator's names", e);
		}
	}

	/** For a delta request, or null if it cannot be read. Without it, the Hub sends no names. */
	String operatorNamesDigest() {
		try (Connection conn = openConnection()) {
			return OperatorNamesStore.digest(OperatorNamesStore.exportRows(conn));
		} catch (SQLException e) {
			LOG.debug("Cannot read the operator's names", e);
			return null;
		}
	}

	/**
	 * Adds the names of another machine (TT-12d §2.3). Import the keys first.
	 *
	 * @param names
	 *            null from an older version
	 * @param importedCluster
	 *            the cluster of a first snapshot, which may not be written here yet
	 */
	void mergeOperatorNames(
		Connection conn, List<OperatorNamesStore.ReplicatedOperatorName> names, String importedCluster)
			throws SQLException {
		if (names == null || names.isEmpty())
			return;
		var trust = readableOperatorTrust();
		String cluster = trust != null && !trust.clusterId().isEmpty() ? trust.clusterId()
				: importedCluster != null && !importedCluster.isBlank() ? importedCluster : clusterIdInTx(conn);
		OperatorNamesStore.importRows(conn, cluster, names,
				new OperatorNameVerifier(OperatorKeyChain.lookup(OperatorKeys.all(conn)), cluster,
						trust == null ? OperatorTrustAnchor.State.EMPTY : trust));
	}

	/** Null if the file is damaged. */
	private OperatorTrustAnchor.State readableOperatorTrust() {
		try {
			return OperatorTrustAnchor.read(dataDirPath);
		} catch (IllegalStateException e) {
			LOG.debug("Cannot check signatures of the operator", e);
			return null;
		}
	}

	/**
	 * The stamp is made from the values themselves. So it fits them, whichever process changed them
	 * and in whatever order the file and the database were written. The time of the last use of a
	 * key is not in it.
	 */
	private OperatorIdentity.Snapshot operatorSnapshot() {
		try (Connection conn = openConnection()) {
			conn.setAutoCommit(false);
			try {
				return operatorView(conn).snapshot();
			} finally {
				conn.rollback();
			}
		} catch (SQLException e) {
			throw new IllegalStateException("Cannot read the operator keys", e);
		}
	}

	private OperatorView operatorView(Connection conn) throws SQLException {
		var read = readableOperatorTrust();
		// Agents can still read. Without a trusted root, no signature counts.
		var trust = read == null ? OperatorTrustAnchor.State.EMPTY : read;
		String cluster = clusterIdInTx(conn);
		var keys = OperatorKeys.all(conn);
		var names = OperatorNamesStore.exportRows(conn);
		var lookup = OperatorKeyChain.lookup(keys);
		var verifier = new OperatorNameVerifier(lookup, cluster, trust);
		String stamp = String.join(" ", OperatorKeys.digest(keys), OperatorNamesStore.digest(names), cluster,
				read == null ? "unreadable" : read.toString());
		// Many events of one answer have the same name.
		var found = new HashMap<String, OperatorIdentity.Name>();
		return new OperatorView(
				new OperatorIdentity.Snapshot(stamp, cluster, lookup, trust, id -> found.computeIfAbsent(id,
						wanted -> names.stream().filter(row -> row.nameId().equals(wanted)).findFirst()
								.map(row -> OperatorNamesStore.name(cluster, row, verifier))
								.orElse(new OperatorIdentity.Name(OperatorIdentity.NameState.UNKNOWN_KEY, "", "")))),
				verifier);
	}

	/** All operator key rows, active and revoked (TT-12c §2.1.1). */
	List<OperatorKeys.PairedOperatorKey> operatorKeys() {
		try (Connection conn = openConnection()) {
			return OperatorKeys.all(conn);
		} catch (SQLException e) {
			throw new IllegalStateException("Cannot read the operator keys", e);
		}
	}

	/**
	 * Stores key rows as they arrived and brings the trust file in line (S-1: the database commits
	 * first). Rows that exist already are kept: a row never changes after insert, except that a
	 * revocation is added once.
	 */
	OperatorTrustAnchor.Outcome storeOperatorKeys(List<OperatorKeys.PairedOperatorKey> rows) {
		synchronized (writeLock) {
			try (var tx = beginWrite()) {
				var conn = tx.connection;
				if (OperatorKeys.merge(conn, rows))
					bumpState(conn);
				tx.finish();
			} catch (SQLException e) {
				throw new IllegalStateException("Cannot store the operator keys", e);
			}
		}
		return reconcileOperatorTrust();
	}

	/**
	 * Adds the key rows of an import, a revocation only if it counts (#4669), and replaces a stored
	 * part that does not prove itself with one that does (#4662). The trust file is read, not
	 * written: that follows after the commit.
	 */
	private boolean mergeOperatorKeys(
		Connection conn, List<OperatorKeys.PairedOperatorKey> rows, String importedCluster) throws SQLException {
		if (rows == null || rows.isEmpty())
			return false;
		OperatorTrustAnchor.State trust = OperatorTrustAnchor.read(dataDirPath);
		// A snapshot names its cluster; a first one also sets it here, which may not be written yet.
		String cluster = !trust.clusterId().isEmpty() ? trust.clusterId()
				: importedCluster != null && !importedCluster.isBlank() ? importedCluster : clusterIdInTx(conn);
		return OperatorKeyPush.importRows(conn, rows, trust, cluster);
	}

	/**
	 * As Hub: takes the rows that a Spoke sent and that prove themselves (#4638, see
	 * {@link OperatorKeyPush#acceptable}), then lets the trust file follow and replicates them.
	 */
	OperatorKeyPush.Reply acceptPushedOperatorKeys(List<OperatorKeys.PairedOperatorKey> rows) {
		List<OperatorKeys.PairedOperatorKey> accepted;
		String digest;
		String cluster = clusterId();
		OperatorTrustAnchor.State trust = OperatorTrustAnchor.read(dataDirPath);
		synchronized (writeLock) {
			try (var tx = beginWrite()) {
				var conn = tx.connection;
				accepted = OperatorKeyPush.acceptable(OperatorKeys.all(conn), rows, trust, cluster,
						System.currentTimeMillis());
				if (OperatorKeyPush.storeAccepted(conn, accepted))
					bumpState(conn);
				digest = OperatorKeys.digest(conn);
				tx.finish();
			} catch (SQLException e) {
				throw new IllegalStateException("Cannot store the operator keys", e);
			}
		}
		if (!accepted.isEmpty()) {
			LOG.infof("Took %d of %d operator key rows from a Spoke", accepted.size(), rows.size());
			afterOperatorImport(accepted);
		}
		return new OperatorKeyPush.Reply(rows.size(), accepted.size(), digest,
				accepted.stream().map(OperatorKeys.PairedOperatorKey::keyId).toList());
	}

	/** A refused enrollment or reset, with the HTTP status and code for its answer. */
	static final class OperatorRefusal extends Exception {
		private static final long serialVersionUID = 1L;
		final int status;
		final String code;
		final transient Object details;
		/** For a {@code 429}: the {@code Retry-After} seconds. */
		long retryAfterSeconds;

		OperatorRefusal(int status, String code, String message) {
			this(status, code, message, null);
		}

		OperatorRefusal(int status, String code, String message, Object details) {
			super(message);
			this.status = status;
			this.code = code;
			this.details = details;
		}

		OperatorRefusal retryAfter(long seconds) {
			retryAfterSeconds = seconds;
			return this;
		}
	}

	/** Checked again inside the transaction: still Hub, same epoch, no machine below 0.8.0. */
	@FunctionalInterface
	interface OperatorRecheck {
		void check(Connection conn) throws OperatorRefusal, SQLException;
	}

	/**
	 * §2.3.2 step 4 (R-3, S-1, S-2, #4082): under the trust-file lock, the trust file names the
	 * root as pending, then one transaction checks everything again, inserts the root, raises the
	 * schema and writes an event to every channel. Then the pending root becomes the trusted one,
	 * the lock is released, and the events are told. If the transaction does not commit, the
	 * pending entry is removed again before the lock is released.
	 */
	OperatorTrustAnchor.Outcome enrollOperatorRoot(
		OperatorKeys.PairedOperatorKey root, Map<String, Object> operatorProof, OperatorRecheck recheck)
			throws OperatorRefusal {
		String cluster = clusterId();
		List<StoreMutation> emitted = new ArrayList<>();
		boolean committed = false;
		try (var held = OperatorTrustAnchor.lock(dataDirPath)) {
			OperatorTrustAnchor.State before = OperatorTrustAnchor.read(dataDirPath);
			if (before.current() != null || before.pending() != null)
				throw new OperatorRefusal(409, "already_enrolled", "This cluster already has a Creator key.");
			// 4a
			OperatorTrustAnchor.write(dataDirPath,
					new OperatorTrustAnchor.State(cluster, null, new OperatorTrustAnchor.Pending(root.keyId(),
							root.rootGeneration(), "", OperatorTrustAnchor.LOCAL_ENROLL), before.previous()));
			try {
				// 4b
				synchronized (writeLock) {
					try (var tx = beginWrite()) {
						var conn = tx.connection;
						if (OperatorKeys.anyActive(conn))
							throw new OperatorRefusal(409, "already_enrolled",
									"This cluster already has a Creator key.");
						refuseUsedIds(conn, root);
						recheck.check(conn);
						OperatorKeys.insert(conn, root);
						requireReaderSchemaInTx(conn, OPERATOR_READER_SCHEMA_VERSION);
						emitted.addAll(
								tellEveryChannel(conn, OperatorEnrollment.ENROLLED,
										"Creator key " + OperatorEnrollment.fingerprint16(root.keyId()) + " enrolled ("
												+ root.deviceName() + ")",
										OperatorEnrollment.enrolled(root), operatorProof));
						tx.commitHubChange();
						committed = true;
					}
				}
			} catch (SQLException e) {
				throw new IllegalStateException("Cannot store the Creator key", e);
			} finally {
				if (!committed)
					OperatorTrustAnchor.write(dataDirPath, before);
			}
			// 4c, on the lock this thread holds. Before the event, which every stream checks at once.
			return reconcileOperatorTrust();
		} finally {
			// The lock is released by now.
			if (committed)
				fireMutations(emitted);
		}
	}

	/**
	 * §2.3.3 (R-1, V-1): revokes the outgoing root with the signed {@code resetOperator} and
	 * inserts its successor in one transaction, or changes nothing. The trust file follows.
	 */
	OperatorTrustAnchor.Outcome resetOperatorRoot(
		String outgoingRootKeyId, long resetTs, String signerKeyId, String resetClaims, String resetProof,
		OperatorKeys.PairedOperatorKey newRoot, Map<String, Object> operatorProof, OperatorRecheck recheck)
			throws OperatorRefusal {
		String cluster = clusterId();
		List<StoreMutation> emitted = new ArrayList<>();
		synchronized (writeLock) {
			try (var tx = beginWrite()) {
				var conn = tx.connection;
				var rows = OperatorKeys.all(conn);
				var lookup = OperatorKeyChain.lookup(rows);
				var outgoing = lookup.find(outgoingRootKeyId);
				if (outgoing == null || !outgoing.isRoot() || outgoing.revokedMs() != null)
					throw new OperatorRefusal(409, "root_changed", "The Creator key to replace is no longer active.");
				refuseUsedIds(conn, newRoot);
				recheck.check(conn);
				var revoked = outgoing.revoked(resetTs, signerKeyId, resetClaims, resetProof);
				List<OperatorKeys.PairedOperatorKey> after = new ArrayList<>();
				for (var k : rows)
					after.add(k.keyId().equals(revoked.keyId()) ? revoked : k);
				after.add(newRoot);
				var reset = OperatorKeyChain.validReset(revoked, OperatorKeyChain.lookup(after), cluster);
				if (reset == null || !newRoot.keyId().equals(reset.nextRootKeyId())
						|| !OperatorKeyChain.isValidResetSuccessor(newRoot, newRoot.keyId(), outgoing.keyId(),
								outgoing.rootGeneration() + 1, cluster))
					throw new OperatorRefusal(409, "reset_mismatch",
							"The reset and the new Creator key do not match. Nothing was changed.");
				if (!OperatorKeys.revoke(conn, outgoing.keyId(), resetTs, signerKeyId, resetClaims, resetProof)
						|| !OperatorKeys.insert(conn, newRoot))
					throw new OperatorRefusal(409, "root_changed", "The Creator keys changed meanwhile. Try again.");
				emitted.addAll(tellEveryChannel(conn, OperatorEnrollment.RESET,
						"Creator key " + OperatorEnrollment.fingerprint16(outgoing.keyId()) + " replaced by "
								+ OperatorEnrollment.fingerprint16(newRoot.keyId()) + " (" + newRoot.deviceName() + ")",
						OperatorEnrollment.reset(outgoing.rootGeneration(), newRoot.keyId(), resetClaims),
						operatorProof));
				tx.commitHubChange();
			} catch (SQLException e) {
				throw new IllegalStateException("Cannot reset the Creator key", e);
			}
		}
		try {
			// Before the event: it makes a phone's stream check its key, which the reset has ended.
			return reconcileOperatorTrust();
		} finally {
			fireMutations(emitted);
		}
	}

	/** §2.4.2: the work of one signed request, inside its write transaction. */
	@FunctionalInterface
	interface SignedWork<T> {
		T run(Connection conn, List<StoreMutation> emitted) throws OperatorRefusal, SQLException;
	}

	/**
	 * §2.4.2 (T-10 #1): one {@code IMMEDIATE} transaction for a signed request. The events go out
	 * only after the commit; a refusal or failure rolls everything back and tells nobody.
	 */
	<T> T signedWrite(SignedWork<T> work) throws OperatorRefusal {
		List<StoreMutation> emitted = new ArrayList<>();
		T out;
		// The signed receipt is the only one (R-4 #5): a forwarding Spoke's transport ID writes none.
		String transport = ACTIVE_REQUEST_ID.get();
		ACTIVE_REQUEST_ID.remove();
		try {
			synchronized (writeLock) {
				try (var tx = beginWrite()) {
					out = work.run(tx.connection, emitted);
					// A copy that is answered from its receipt changed nothing: it rolls back.
					if (tx.changed())
						tx.commitHubChange();
				} catch (SQLException e) {
					throw new IllegalStateException("Cannot save the signed request", e);
				}
			}
		} finally {
			if (transport != null)
				ACTIVE_REQUEST_ID.set(transport);
		}
		fireMutations(emitted);
		return out;
	}

	ChannelEvent signedPostMessageInTx(
		Connection conn, List<StoreMutation> emitted, String channel, MessageKind kind, String subject, String body,
		List<String> mentions, Long replyToSeq, boolean broadcast) throws SQLException {
		return postMessageInTx(conn, emitted, channel, TigerTeamModel.OPERATOR_ACTOR, kind, subject, body, mentions,
				replyToSeq, broadcast, parseMarkdownMentionCandidates(body));
	}

	/** A signed {@code createChannel} never answers with a channel that was there before. */
	ChannelSummary signedCreateChannelInTx(
		Connection conn, List<StoreMutation> emitted, String channel, String description, String initialPlan)
			throws OperatorRefusal, SQLException {
		if (findChannelSummary(conn, channel) != null)
			throw new OperatorRefusal(409, "channel_exists", "Channel '" + channel + "' already exists.");
		createChannelInternal(conn, channel, description, TigerTeamModel.OPERATOR_ACTOR, initialPlan, emitted, true);
		return findChannelSummary(conn, channel);
	}

	/** What a signed force-release answers, and the seq of its release event (0 without a lock). */
	record ForcedRelease(LockResult result, long seq) {
	}

	/**
	 * Answers as {@link #forceReleaseLock}: a missing lock is a {@code 200} with nothing released.
	 */
	ForcedRelease signedForceReleaseLockInTx(
		Connection conn, List<StoreMutation> emitted, String channel, String lockKey, String reason, long nowMs)
			throws SQLException {
		requireChannelSummary(conn, channel);
		String nowIso = Instant.ofEpochMilli(nowMs).toString();
		LockRow row = findLockRow(conn, channel, lockKey);
		if (row == null)
			return new ForcedRelease(new LockResult(false, false, false, false, false, false, null, nowIso,
					"No lock '" + lockKey + "' exists, so there was nothing to release."), 0);
		ChannelEvent ev = releaseLockInTx(conn, row, "forced", TigerTeamModel.OPERATOR_ACTOR, reason, nowIso, emitted);
		return new ForcedRelease(new LockResult(false, false, false, true, false, false, row.view(nowMs), nowIso, ""),
				ev.seq());
	}

	/** The recorded answer of a signed force-release, from its release event. */
	LockResult forcedReleaseReplayInTx(Connection conn, long seq, long nowMs) throws SQLException {
		String nowIso = Instant.ofEpochMilli(nowMs).toString();
		return new LockResult(false, false, false, seq > 0, true, false,
				seq > 0 ? lockFromEvent(findEventBySeqInTx(conn, seq)) : null, nowIso, LOCK_REPLAY_HINT);
	}

	/** What setCoordinator answers: the channel as its new coordinator sees it. */
	ChannelState channelStateInTx(Connection conn, String channel, String viewerId) throws SQLException {
		return buildChannelState(conn, channel, viewerId, 20);
	}

	ChannelMember memberInTx(Connection conn, String channel, String agentId) throws SQLException {
		return findMember(conn, channel, agentId);
	}

	ChannelSummary channelSummaryInTx(Connection conn, String channel) throws SQLException {
		return findChannelSummary(conn, channel);
	}

	/** Whether {@code docName} was deleted after the event {@code seq} (T-139). */
	boolean documentDeletedAfterInTx(Connection conn, String channel, String docName, long seq) throws SQLException {
		try (PreparedStatement ps = conn.prepareStatement("""
				SELECT 1 FROM channel_events
				WHERE channel = ? AND target_id = ? AND event_type = 'DOCUMENT_DELETED' AND seq > ?
				LIMIT 1
				""")) {
			ps.setString(1, channel);
			ps.setString(2, docName);
			ps.setLong(3, seq);
			try (ResultSet rs = ps.executeQuery()) {
				return rs.next();
			}
		}
	}

	DocumentSummary documentAtVersionInTx(Connection conn, String channel, String docName, long version)
			throws SQLException {
		return reconstructDocumentSummaryAtVersionInTx(conn, channel, docName, version, TigerTeamModel.OPERATOR_ACTOR);
	}

	static final String DEVICE_REVOKED = "OPERATOR_DEVICE_REVOKED";
	static final String DEVICE_PAIRED = "OPERATOR_DEVICE_PAIRED";
	static final String NAME_UPDATED = "OPERATOR_NAME_UPDATED";

	/**
	 * TT-12d §2.2: stores the name that {@code setOperatorName} signs, and tells every channel. The
	 * caller has checked the request.
	 */
	OperatorNames.Entry setOperatorNameInTx(
		Connection conn, List<StoreMutation> emitted, String claimsB64u, String proofJson,
		Map<String, Object> operatorProof, long now) throws SQLException {
		var view = operatorView(conn);
		var entry = OperatorNamesStore.appendOnHub(conn, view.snapshot().clusterId(), claimsB64u, proofJson,
				view.verifier(), config.reservedMemberTtlSeconds(), now / 1000);
		Map<String, Object> operator = new LinkedHashMap<>();
		operator.put("gen", entry.gen());
		operator.put("name", entry.operatorName());
		operator.put("alias", entry.operatorAlias());
		emitted.addAll(tellEveryChannel(conn, NAME_UPDATED,
				entry.operatorName().isEmpty() ? "Operator name removed" : "Operator name: " + entry.operatorName(),
				operator, operatorProof));
		return entry;
	}

	/**
	 * §2.1.1 (C-3): revokes every active key of a device with the signed {@code revokeDevice}, at
	 * its {@code ts} as {@code OperatorKeyChain} checks it. Refused if no active {@code APPROVE}
	 * key of the current generation would remain, or if the device holds the trusted root: only a
	 * reset ends a generation.
	 *
	 * @return the revoked key IDs
	 */
	List<String> revokeDeviceInTx(
		Connection conn, List<StoreMutation> emitted, String deviceId, String reason, String signerKeyId, long ts,
		String claimsB64u, String proofJson, Map<String, Object> operatorProof) throws OperatorRefusal, SQLException {
		var rows = OperatorKeys.all(conn);
		var trust = OperatorTrustAnchor.read(dataDirPath);
		String root = trust.current() == null ? "" : trust.current().rootKeyId();
		var lookup = OperatorKeyChain.lookup(rows);
		var signer = lookup.find(signerKeyId);
		long generation = signer.rootGeneration();
		List<String> revoked = new ArrayList<>();
		boolean known = false;
		long approveLeft = 0;
		for (var k : rows) {
			boolean ofDevice = k.deviceId().equals(deviceId);
			known |= ofDevice;
			if (!k.active() || k.rootGeneration() != generation)
				continue;
			if (ofDevice) {
				if (k.keyId().equals(root))
					throw new OperatorRefusal(409, "root_device",
							"This device holds the Creator key. Replace the Creator key with a reset instead.");
				revoked.add(k.keyId());
			} else if (OperatorKeys.LEVEL_APPROVE.equals(k.level()))
				approveLeft++;
		}
		if (!known)
			throw new OperatorRefusal(404, "unknown_device", "No device '" + deviceId + "' is paired.");
		if (revoked.isEmpty())
			throw new OperatorRefusal(409, "already_revoked", "Device '" + deviceId + "' has no active keys.");
		if (approveLeft == 0)
			throw new OperatorRefusal(409, "last_approve_key",
					"This would leave no key that can approve. Pair another device first.");
		for (String keyId : revoked)
			if (!OperatorKeys.revoke(conn, keyId, ts, signerKeyId, claimsB64u, proofJson))
				throw new OperatorRefusal(409, "keys_changed", "The operator keys changed meanwhile. Try again.");
		Map<String, Object> operator = new LinkedHashMap<>();
		operator.put("deviceId", deviceId);
		operator.put("reason", reason);
		operator.put("keyIds", List.copyOf(revoked));
		String name = rows.stream().filter(k -> k.deviceId().equals(deviceId)).findFirst().orElseThrow().deviceName();
		emitted.addAll(
				tellEveryChannel(conn, DEVICE_REVOKED, "Operator device revoked: " + name, operator, operatorProof));
		return revoked;
	}

	/**
	 * §2.3.4: stores the keys that {@code pairDevice} co-signs, as children of the signing key, and
	 * tells every channel. The caller has checked the signature and what waits for it.
	 *
	 * @return the IDs of the new keys
	 */
	List<String> pairDeviceInTx(
		Connection conn, List<StoreMutation> emitted, OperatorKeys.PairedOperatorKey signer, String deviceId,
		String deviceName, List<OperatorPasskeyPairingService.Key> keys, long ts, String claimsB64u, String proofJson,
		Map<String, Object> operatorProof) throws OperatorRefusal, SQLException {
		if (!OperatorKeys.LEVEL_APPROVE.equals(signer.level()))
			throw new OperatorRefusal(403, "insufficient_level", "Only a key that can approve pairs a device.");
		List<String> keyIds = new ArrayList<>();
		List<Map<String, Object>> listed = new ArrayList<>();
		List<OperatorKeys.PairedOperatorKey> rows = new ArrayList<>();
		// All checked before the first is stored: a phone's two keys share one new device (TT-12e).
		for (var k : keys) {
			var row = new OperatorKeys.PairedOperatorKey(k.keyId(), deviceId, deviceName, k.keyType(), k.level(),
					k.publicKeySpki(), k.credentialId(), k.rpId(), signer.rootGeneration(), false, signer.keyId(),
					claimsB64u, proofJson, ts, 0, null, "", "", "");
			if (keyIds.contains(k.keyId()))
				throw new OperatorRefusal(409, "duplicate_id", "The request lists a key twice.");
			refuseUsedIds(conn, row);
			// What the key chain will accept later, checked now (§2.1.4).
			if (!OperatorKeyChain.isValidChild(row, signer, clusterId()))
				throw new OperatorRefusal(422, "not_as_signed", "The keys would not be stored as they were signed.");
			rows.add(row);
			keyIds.add(k.keyId());
			listed.add(Map.of("keyId", k.keyId(), "level", k.level()));
		}
		for (var row : rows)
			if (!OperatorKeys.insert(conn, row))
				throw new OperatorRefusal(409, "duplicate_id", "This passkey or device is already known.");
		Map<String, Object> operator = new LinkedHashMap<>();
		operator.put("deviceId", deviceId);
		operator.put("deviceName", deviceName);
		operator.put("keys", listed);
		emitted.addAll(tellEveryChannel(conn, DEVICE_PAIRED, "Operator device paired: " + deviceName, operator,
				operatorProof));
		return keyIds;
	}

	/** R-8: a device ID or key ID is never used twice. */
	private static void refuseUsedIds(Connection conn, OperatorKeys.PairedOperatorKey k)
			throws OperatorRefusal, SQLException {
		for (var row : OperatorKeys.all(conn))
			if (row.keyId().equals(k.keyId()) || row.deviceId().equals(k.deviceId()))
				throw new OperatorRefusal(409, "duplicate_id", "This passkey or device is already known.");
	}

	/**
	 * One {@code OPERATOR} message in every channel, signed by the operator (§2.2.2).
	 * {@code operator} has the fields that {@code OperatorEventMatcher} compares with the signed
	 * claims, and {@code operatorProof} the request itself.
	 */
	private List<StoreMutation> tellEveryChannel(
		Connection conn, String eventType, String text, Map<String, Object> operator, Map<String, Object> operatorProof)
			throws SQLException {
		List<String> channels = new ArrayList<>();
		try (var st = conn.createStatement(); var rs = st.executeQuery("SELECT name FROM channels ORDER BY name")) {
			while (rs.next())
				channels.add(rs.getString(1));
		}
		String now = Instant.now().toString();
		List<StoreMutation> out = new ArrayList<>();
		for (String channel : channels)
			out.add(new StoreMutation(
					insertEvent(conn, channel, EventType.MESSAGE_POSTED, TigerTeamModel.OPERATOR_ACTOR, null, text,
							operatorDetails(eventType, text, operator, operatorProof), List.of(), now),
					false, null));
		return out;
	}

	/** {@code operatorProof} is null for an event that nobody signed. */
	private static Map<String, Object> operatorDetails(
		String eventType, String text, Map<String, Object> operator, Map<String, Object> operatorProof) {
		Map<String, Object> details = new LinkedHashMap<>();
		details.put("kind", "OPERATOR");
		details.put("eventType", eventType);
		details.put("subject", text);
		details.put("body", text);
		details.put("operator", operator);
		if (operatorProof != null)
			details.put("operatorProof", operatorProof);
		return details;
	}

	/**
	 * §2.3.3 (#4969): one unsigned {@code OPERATOR_RESET} in every channel for each
	 * {@code --reset-operator} on this machine. Only such a reset both ends the root by
	 * {@code os_recovery} in the trust file and revokes the root as {@code os-recovery} at that
	 * same time; {@code --trust-operator-root} revokes nothing, so it is never announced. A channel
	 * that already has the message for that root and time gets no second one, also after a restart
	 * or a failover. Only the Hub calls this.
	 */
	void announceOsRecoveries() {
		OperatorTrustAnchor.State trust;
		try {
			trust = OperatorTrustAnchor.read(dataDirPath);
		} catch (RuntimeException e) {
			return;
		}
		List<OperatorTrustAnchor.Ended> ends = trust.previous().stream()
				.filter(e -> OperatorTrustAnchor.OS_RECOVERY.equals(e.endReason())).toList();
		if (ends.isEmpty())
			return;
		// The console reads the status often: a write transaction only when a channel lacks the message.
		try (Connection conn = openConnection()) {
			boolean missing = false;
			for (var e : ends)
				missing |= isAnnouncedReset(conn, e) && !channelsWithoutReset(conn, e).isEmpty();
			if (!missing)
				return;
		} catch (SQLException e) {
			LOG.error("Cannot read the operator reset messages: " + e.getMessage());
			return;
		}
		List<StoreMutation> emitted = new ArrayList<>();
		synchronized (writeLock) {
			try (var tx = beginWrite()) {
				var conn = tx.connection;
				for (var e : ends) {
					if (!isAnnouncedReset(conn, e))
						continue;
					String text = "Creator key " + OperatorEnrollment.fingerprint16(e.rootKeyId())
							+ " was reset on the Hub with --reset-operator. Every operator key is revoked.";
					Map<String, Object> operator = new LinkedHashMap<>();
					operator.put("generation", e.rootGeneration());
					operator.put("nextRootKeyId", "");
					operator.put("reason", "os-recovery");
					operator.put("endedRootKeyId", e.rootKeyId());
					operator.put("endedMs", e.endedMs());
					operator.put("fingerprint16", OperatorEnrollment.fingerprint16(e.rootKeyId()));
					for (String channel : channelsWithoutReset(conn, e))
						emitted.add(new StoreMutation(
								insertEvent(conn, channel, EventType.MESSAGE_POSTED, TigerTeamModel.OPERATOR_ACTOR,
										null, text, operatorDetails(OperatorEnrollment.RESET, text, operator, null),
										List.of(), Instant.now().toString()),
								false, null));
				}
				tx.commitHubChange();
			} catch (SQLException e) {
				LOG.error("Cannot tell the channels about the operator reset: " + e.getMessage());
				return;
			}
		}
		fireMutations(emitted);
	}

	/** Whether {@code e} is a {@code --reset-operator}: the root was revoked by it at that time. */
	private static boolean isAnnouncedReset(Connection conn, OperatorTrustAnchor.Ended e) throws SQLException {
		var root = OperatorKeys.find(conn, e.rootKeyId());
		return root != null && OperatorKeys.OS_RECOVERY.equals(root.revokedByKeyId()) && root.revokedMs() != null
				&& root.revokedMs() == e.endedMs();
	}

	private static List<String> channelsWithoutReset(Connection conn, OperatorTrustAnchor.Ended e) throws SQLException {
		List<String> out = new ArrayList<>();
		try (PreparedStatement ps = conn.prepareStatement("""
				SELECT name FROM channels c WHERE NOT EXISTS (
					SELECT 1 FROM channel_events WHERE channel=c.name AND actor_id=? AND event_type='MESSAGE_POSTED'
					AND json_extract(details_json,'$.eventType')=?
					AND json_extract(details_json,'$.operator.endedRootKeyId')=?
					AND json_extract(details_json,'$.operator.endedMs')=?)
				ORDER BY name
				""")) {
			ps.setString(1, TigerTeamModel.OPERATOR_ACTOR);
			ps.setString(2, OperatorEnrollment.RESET);
			ps.setString(3, e.rootKeyId());
			ps.setLong(4, e.endedMs());
			try (ResultSet rs = ps.executeQuery()) {
				while (rs.next())
					out.add(rs.getString(1));
			}
		}
		return out;
	}

	/** §2.1.2: runs after every change of the key rows and at every start. */
	OperatorTrustAnchor.Outcome reconcileOperatorTrust() {
		return OperatorTrustAnchor.reconcileFile(dataDirPath, new OperatorTrustAnchor.Store() {
			@Override
			public List<OperatorKeys.PairedOperatorKey> operatorKeys() {
				return TigerTeamStore.this.operatorKeys();
			}

			@Override
			public void requireReaderSchema3() {
				TigerTeamStore.this.requireReaderSchema(OPERATOR_READER_SCHEMA_VERSION);
			}
		}, clusterId(), System.currentTimeMillis());
	}

	private void reconcileOperatorTrustAtStart() {
		try {
			var out = reconcileOperatorTrust();
			if (out.keyConflict())
				LOG.warn("More than one operator root is active in this cluster. This machine trusts none of them, "
						+ "and operator writes stay locked until one root is chosen.");
		} catch (RuntimeException e) {
			// Never fatal: an unreadable anchor counts as locked (see operatorLocked).
			LOG.error("Cannot reconcile the trusted operator root: " + e.getMessage());
		}
	}

	/** The epoch that a grant of an approval gets on this Hub. */
	long approvalEpoch() {
		try (Connection conn = openConnection()) {
			return ApprovalStore.epoch(conn);
		} catch (SQLException e) {
			throw new IllegalStateException("Cannot read the Hub epoch", e);
		}
	}

	/** {@link #operatorLocked()} as the given write transaction sees it. */
	boolean operatorLockedInTx(Connection conn) {
		try {
			return OperatorTrustAnchor.read(dataDirPath).locksWrites() || OperatorKeys.anyActive(conn);
		} catch (RuntimeException | SQLException e) {
			return true;
		}
	}

	/**
	 * Locked (§2.1.1): the trust file names a root or a signed reset, or an active key row exists.
	 * A trust file that cannot be read counts as locked.
	 */
	boolean operatorLocked() {
		try {
			if (OperatorTrustAnchor.read(dataDirPath).locksWrites())
				return true;
		} catch (RuntimeException e) {
			return true;
		}
		try (Connection conn = openConnection()) {
			return OperatorKeys.anyActive(conn);
		} catch (SQLException e) {
			return true;
		}
	}

	/**
	 * The schema that a data directory with a trusted operator root needs from its readers (R-5).
	 */
	static final int OPERATOR_READER_SCHEMA_VERSION = 3;

	/** Raises the version that a binary needs to open this database. It never goes down. */
	void requireReaderSchema(int version) {
		synchronized (writeLock) {
			try (var tx = beginWrite()) {
				requireReaderSchemaInTx(tx.connection, version);
				tx.finish();
			} catch (SQLException e) {
				throw new IllegalStateException("Cannot raise the schema version", e);
			}
		}
	}

	static void requireReaderSchemaInTx(Connection conn, int version) throws SQLException {
		try (PreparedStatement ps = conn.prepareStatement(
				"""
						UPDATE cluster_meta
						SET schema_version = MAX(schema_version, ?), min_reader_schema_version = MAX(min_reader_schema_version, ?)
						WHERE id = 1 AND (schema_version < ? OR min_reader_schema_version < ?)
						""")) {
			for (int i = 1; i <= 4; i++)
				ps.setInt(i, version);
			ps.executeUpdate();
		}
		try (Statement st = conn.createStatement(); ResultSet rs = st.executeQuery("PRAGMA user_version")) {
			if (rs.next() && rs.getInt(1) < version)
				st.execute("PRAGMA user_version = " + version);
		}
	}

	public record PersistedReplicaState(long localHubEpoch, long lastImportedEpoch, long lastImportedSeq,
			long verifiedLogEpoch, long votedForEpoch, String votedForNodeId, long pendingSyncEpoch, long globalLastSeq,
			boolean hasChannelsOrVoters, boolean readSucceeded) {
		public PersistedReplicaState {
			votedForNodeId = votedForNodeId != null ? votedForNodeId.trim() : "";
		}

		public static PersistedReplicaState unavailable() {
			return new PersistedReplicaState(0L, 0L, 0L, 0L, 0L, "", 0L, 0L, false, false);
		}

		/**
		 * The highest epoch that this store has seen or voted for. Zero if it could not be read.
		 */
		public long floor() {
			return Math.max(Math.max(localHubEpoch, lastImportedEpoch),
					Math.max(Math.max(verifiedLogEpoch, votedForEpoch), pendingSyncEpoch));
		}

		public long authoritativeLogEpoch() {
			return verifiedLogEpoch;
		}

		public boolean hasDurableVerifiedState() {
			if (!readSucceeded || pendingSyncEpoch > 0L || verifiedLogEpoch <= 0L) {
				return false;
			}
			if (localHubEpoch > 0L && localHubEpoch >= lastImportedEpoch) {
				return true;
			}
			return lastImportedEpoch > 0L && globalLastSeq == lastImportedSeq;
		}

		public boolean isFreshUninitializedStore() {
			return hasNoReplicationHistory() && globalLastSeq == 0L && !hasChannelsOrVoters;
		}

		boolean hasNoReplicationHistory() {
			return readSucceeded && localHubEpoch == 0L && lastImportedEpoch == 0L && verifiedLogEpoch == 0L
					&& votedForEpoch == 0L && pendingSyncEpoch == 0L;
		}
	}

	public PersistedReplicaState readPersistedReplicaState() {
		try (Connection conn = openConnection()) {
			return readPersistedReplicaState(conn);
		} catch (SQLException e) {
			LOG.warn("Failed to read persisted replica state; failing closed", e);
			return PersistedReplicaState.unavailable();
		}
	}

	private static PersistedReplicaState readPersistedReplicaState(Connection conn) throws SQLException {
		try (PreparedStatement ps = conn.prepareStatement(
				"""
						SELECT local_hub_epoch, last_imported_epoch, last_imported_seq, verified_log_epoch,
						       voted_for_epoch, voted_for_node_id, pending_sync_epoch,
						       (SELECT COALESCE(MAX(seq), 0) FROM channel_events),
						       (SELECT CASE WHEN EXISTS(SELECT 1 FROM channels) OR EXISTS(SELECT 1 FROM cluster_voters) THEN 1 ELSE 0 END)
						FROM cluster_meta WHERE id = 1
						""");
				ResultSet rs = ps.executeQuery()) {
			if (rs.next()) {
				return new PersistedReplicaState(Math.max(0L, rs.getLong(1)), Math.max(0L, rs.getLong(2)),
						Math.max(0L, rs.getLong(3)), Math.max(0L, rs.getLong(4)), Math.max(0L, rs.getLong(5)),
						rs.getString(6), Math.max(0L, rs.getLong(7)), Math.max(0L, rs.getLong(8)), rs.getInt(9) != 0,
						true);
			}
		}
		return PersistedReplicaState.unavailable();
	}

	public long currentPersistedEpoch() {
		try (Connection conn = openConnection();
				PreparedStatement ps = conn.prepareStatement(
						"SELECT MAX(last_imported_epoch, local_hub_epoch, verified_log_epoch, pending_sync_epoch, voted_for_epoch) FROM cluster_meta WHERE id = 1");
				ResultSet rs = ps.executeQuery()) {
			return rs.next() ? Math.max(0L, rs.getLong(1)) : 0L;
		} catch (SQLException e) {
			return 0L;
		}
	}

	/**
	 * Highest leader epoch actually observed or committed by this store (excluding solo/peer
	 * {@code voted_for_epoch} ballots that never attached to an elected Hub). Used to fence out
	 * stale same-cluster leaders and stale snapshots across restarts even when an earlier
	 * attachment to a higher-epoch leader was interrupted before snapshot import completed.
	 */
	public long lastObservedLeaderEpoch() {
		try (Connection conn = openConnection();
				PreparedStatement ps = conn.prepareStatement(
						"SELECT MAX(last_imported_epoch, local_hub_epoch, verified_log_epoch, pending_sync_epoch) FROM cluster_meta WHERE id = 1");
				ResultSet rs = ps.executeQuery()) {
			return rs.next() ? Math.max(0L, rs.getLong(1)) : 0L;
		} catch (SQLException e) {
			return 0L;
		}
	}

	/**
	 * Highest epoch whose log state is durably verified in this SQLite store (advanced only upon
	 * local Hub promotion, sequence-verified snapshot import, or one-time migration of a pre-TT-5c
	 * database). Used as Raft candidate and voter {@code lastLogEpoch}.
	 */
	public long verifiedLogEpoch() {
		try (Connection conn = openConnection();
				PreparedStatement ps = conn
						.prepareStatement("SELECT verified_log_epoch FROM cluster_meta WHERE id = 1");
				ResultSet rs = ps.executeQuery()) {
			return rs.next() ? Math.max(0L, rs.getLong(1)) : 0L;
		} catch (SQLException e) {
			return 0L;
		}
	}

	public long lastAuthoritativeEpoch() {
		return verifiedLogEpoch();
	}

	/**
	 * Atomically allocates and persists the next monotonically increasing Hub epoch in
	 * {@code cluster_meta}, ensuring epochs never restart at {@code 1} across restarts.
	 *
	 * @throws IllegalStateException
	 *             if it could not be saved. Then there is no such epoch.
	 */
	public long allocateNextHubEpoch(long floorEpoch) {
		synchronized (writeLock) {
			try {
				var conn = writer();
				try (var tx = new WriteTransaction(conn)) {
					long persistedMax = 0L;
					try (PreparedStatement ps = conn.prepareStatement(
							"SELECT MAX(last_imported_epoch, local_hub_epoch, verified_log_epoch, pending_sync_epoch, voted_for_epoch) FROM cluster_meta WHERE id = 1");
							ResultSet rs = ps.executeQuery()) {
						if (rs.next()) {
							persistedMax = Math.max(0L, rs.getLong(1));
						}
					}
					long next = Math.max(Math.max(1L, floorEpoch), persistedMax + 1L);
					ClusterHistory.begin(conn, next, storageInstanceId);
					try (PreparedStatement upd = conn.prepareStatement(
							"""
									UPDATE cluster_meta
									SET local_hub_epoch = ?,
									    verified_log_epoch = CASE WHEN verified_log_epoch < ? THEN ? ELSE verified_log_epoch END,
									    last_imported_epoch = CASE WHEN last_imported_epoch < ? THEN ? ELSE last_imported_epoch END,
									    pending_sync_epoch = 0
									WHERE id = 1
									""")) {
						upd.setLong(1, next);
						upd.setLong(2, next);
						upd.setLong(3, next);
						upd.setLong(4, next);
						upd.setLong(5, next);
						upd.executeUpdate();
					}
					tx.finish();
					return next;
				}
			} catch (SQLException e) {
				throw new IllegalStateException("Cannot save a new Hub epoch: " + e.getMessage(), e);
			}
		}
	}

	public enum SnapshotImportOutcome {
		APPLIED,
		ALREADY_CURRENT,
		SHARED_STORAGE,
		REJECTED_STALE,
		/** A Hub serves from this data directory. Nothing was changed. */
		LOCAL_HUB
	}

	private static final ThreadLocal<String> ACTIVE_REQUEST_ID = new ThreadLocal<>();

	/**
	 * Saves that this store is the Hub of {@code hubEpoch}. Nobody may serve as Hub before this has
	 * returned, because changes would then get into the term of another Hub.
	 *
	 * @throws IllegalStateException
	 *             if it could not be saved. Then nothing has changed.
	 */
	public void recordLocalHubLeadership(long hubEpoch) {
		synchronized (writeLock) {
			try (var tx = beginWrite()) {
				// An elected Hub has no term yet. Otherwise the allocation added it.
				ClusterHistory.begin(tx.connection, hubEpoch, storageInstanceId);
				try (PreparedStatement ps = tx.connection.prepareStatement("""
						UPDATE cluster_meta
						SET local_hub_epoch = CASE WHEN local_hub_epoch < ? THEN ? ELSE local_hub_epoch END,
						    verified_log_epoch = CASE WHEN verified_log_epoch < ? THEN ? ELSE verified_log_epoch END,
						    last_imported_epoch = CASE WHEN last_imported_epoch < ? THEN ? ELSE last_imported_epoch END,
						    pending_sync_epoch = 0
						WHERE id = 1
						""")) {
					ps.setLong(1, hubEpoch);
					ps.setLong(2, hubEpoch);
					ps.setLong(3, hubEpoch);
					ps.setLong(4, hubEpoch);
					ps.setLong(5, hubEpoch);
					ps.setLong(6, hubEpoch);
					ps.executeUpdate();
				}
				var head = replicaHead(tx.connection);
				var terms = ClusterHistory.tail(tx.connection).terms();
				if (head.localHub() != hubEpoch || !head.from(storageInstanceId, hubEpoch) || terms.isEmpty()
						|| terms.getLast().epoch() != hubEpoch)
					throw new IllegalStateException("The database belongs to another epoch than " + hubEpoch);
				tx.finish();
				promoted = true;
			} catch (SQLException e) {
				throw new IllegalStateException("Cannot save epoch " + hubEpoch + ": " + e.getMessage(), e);
			}
		}
	}

	public void recordPendingSpokeTransition(long observedLeaderEpoch, String leaderNodeId, boolean markSyncPending) {
		if (observedLeaderEpoch <= 0L) {
			return;
		}
		String normLeader = leaderNodeId != null ? leaderNodeId.trim() : "";
		synchronized (writeLock) {
			try (PreparedStatement ps = writer().prepareStatement("""
					UPDATE cluster_meta
					SET voted_for_node_id = CASE WHEN voted_for_epoch < ? THEN ? ELSE voted_for_node_id END,
					    voted_for_epoch = CASE WHEN voted_for_epoch < ? THEN ? ELSE voted_for_epoch END,
					    pending_sync_epoch = CASE
					        WHEN ? <> 0 AND verified_log_epoch < ? THEN MAX(pending_sync_epoch, ?)
					        ELSE pending_sync_epoch
					    END
					WHERE id = 1
					""")) {
				ps.setLong(1, observedLeaderEpoch);
				ps.setString(2, normLeader);
				ps.setLong(3, observedLeaderEpoch);
				ps.setLong(4, observedLeaderEpoch);
				ps.setInt(5, markSyncPending ? 1 : 0);
				ps.setLong(6, observedLeaderEpoch);
				ps.setLong(7, observedLeaderEpoch);
				executeAutoCommit(ps);
			} catch (SQLException e) {
				LOG.debug("Could not record pending spoke transition metadata", e);
			}
		}
	}

	public void recordObservedClusterTerm(long observedTerm, String leaderNodeId) {
		recordPendingSpokeTransition(observedTerm, leaderNodeId, false);
	}

	public void recordVerifiedReplicaSync(long verifiedHubEpoch, long verifiedSeq) {
		if (verifiedHubEpoch <= 0L) {
			return;
		}
		synchronized (writeLock) {
			try (PreparedStatement ps = writer().prepareStatement("""
					UPDATE cluster_meta
					SET verified_log_epoch = CASE WHEN verified_log_epoch < ? THEN ? ELSE verified_log_epoch END,
					    last_imported_epoch = CASE WHEN last_imported_epoch < ? THEN ? ELSE last_imported_epoch END,
					    last_imported_seq = ?,
					    voted_for_epoch = CASE WHEN voted_for_epoch < ? THEN ? ELSE voted_for_epoch END,
					    pending_sync_epoch = 0
					WHERE id = 1
					""")) {
				ps.setLong(1, verifiedHubEpoch);
				ps.setLong(2, verifiedHubEpoch);
				ps.setLong(3, verifiedHubEpoch);
				ps.setLong(4, verifiedHubEpoch);
				ps.setLong(5, Math.max(0L, verifiedSeq));
				ps.setLong(6, verifiedHubEpoch);
				ps.setLong(7, verifiedHubEpoch);
				executeAutoCommit(ps);
			} catch (SQLException e) {
				LOG.debug("Could not update verified replica sync metadata", e);
			}
		}
	}

	/**
	 * Safely clears any spurious {@code pending_sync_epoch <= verifiedHubEpoch} on a database
	 * shared directly with a co-located Hub (for example if {@code hub.json} was missing during an
	 * earlier attachment) without altering Hub sequence metadata or clearing a newer pending epoch.
	 */
	public void clearSharedStoragePendingSyncAtOrBelow(long verifiedHubEpoch) {
		if (verifiedHubEpoch <= 0L) {
			return;
		}
		synchronized (writeLock) {
			try (PreparedStatement ps = writer().prepareStatement("""
					UPDATE cluster_meta
					SET pending_sync_epoch = 0
					WHERE id = 1 AND pending_sync_epoch > 0 AND pending_sync_epoch <= ?
					""")) {
				ps.setLong(1, verifiedHubEpoch);
				executeAutoCommit(ps);
			} catch (SQLException e) {
				LOG.debug("Could not reconcile shared-storage pending sync metadata", e);
			}
		}
	}

	/**
	 * Durable Raft-style single-vote-per-term persistence in {@code cluster_meta}. Guarantees this
	 * SQLite store votes for at most one candidate in any {@code candidateEpoch}, even across
	 * process restarts.
	 */
	public boolean tryCastPersistedVote(long candidateEpoch, String candidateNodeId) {
		return tryCastPersistedVote(candidateEpoch, candidateNodeId, null);
	}

	// Only self-votes carry a campaign snapshot. Check it in the vote transaction so another
	// process sharing the database cannot change the log or voter set between check and write.
	record CampaignGuard(TigerTeamModel.VoteRequest proposal, long generation, List<ClusterVoter> voters,
			java.util.function.BooleanSupplier mayVote) {
		boolean matches(Connection conn, long currentTerm) throws SQLException {
			if (currentTerm >= proposal.candidateEpoch())
				return false;
			try (PreparedStatement ps = conn
					.prepareStatement("SELECT cluster_id, voter_generation FROM cluster_meta WHERE id=1");
					ResultSet rs = ps.executeQuery()) {
				if (!rs.next() || !proposal.clusterId().equals(rs.getString(1)) || generation != rs.getLong(2))
					return false;
			}
			var state = readPersistedReplicaState(conn);
			return state.hasDurableVerifiedState() && state.verifiedLogEpoch() == proposal.lastLogEpoch()
					&& state.globalLastSeq() == proposal.lastLogSeq() && voters.equals(readVoters(conn));
		}
	}

	boolean tryCastPersistedVote(long candidateEpoch, String candidateNodeId, CampaignGuard guard) {
		if (candidateEpoch <= 0 || candidateNodeId == null || candidateNodeId.isBlank()) {
			return false;
		}
		String normCandidate = candidateNodeId.trim();
		synchronized (writeLock) {
			try {
				var conn = writer();
				try (var tx = new WriteTransaction(conn)) {
					long localEpoch = 0L;
					long lastImpEpoch = 0L;
					long verifiedEpoch = 0L;
					long votedEpoch = 0L;
					String votedFor = "";
					long pendingSyncEpoch = 0L;
					try (PreparedStatement ps = conn.prepareStatement(
							"""
									SELECT local_hub_epoch, last_imported_epoch, verified_log_epoch, voted_for_epoch, voted_for_node_id, pending_sync_epoch
									FROM cluster_meta WHERE id = 1
									""");
							ResultSet rs = ps.executeQuery()) {
						if (rs.next()) {
							localEpoch = rs.getLong(1);
							lastImpEpoch = rs.getLong(2);
							verifiedEpoch = rs.getLong(3);
							votedEpoch = rs.getLong(4);
							String v = rs.getString(5);
							votedFor = v != null ? v : "";
							pendingSyncEpoch = rs.getLong(6);
						}
					}
					long currentTerm = Math.max(Math.max(Math.max(localEpoch, lastImpEpoch), verifiedEpoch),
							Math.max(votedEpoch, pendingSyncEpoch));
					if (candidateEpoch < currentTerm) {
						return false;
					}
					if (votedEpoch == candidateEpoch && !votedFor.isEmpty() && !votedFor.equals(normCandidate)) {
						return false;
					}
					try (PreparedStatement upd = conn.prepareStatement("""
							UPDATE cluster_meta
							SET voted_for_epoch = ?,
							    voted_for_node_id = ?
							WHERE id = 1
							""")) {
						upd.setLong(1, candidateEpoch);
						upd.setString(2, normCandidate);
						if (guard != null && (!guard.matches(conn, currentTerm) || !guard.mayVote().getAsBoolean())) {
							return false;
						}
						upd.executeUpdate();
					}
					tx.finish();
					return true;
				}
			} catch (SQLException e) {
				LOG.debug("Failed to persist cluster vote", e);
				return false;
			}
		}
	}

	public void upsertClusterVoter(String voterStorageId, String voterNodeId, String clusterUrl) {
		upsertClusterVoter(voterStorageId, voterNodeId, clusterUrl, null);
	}

	void upsertClusterVoter(String voterStorageId, String voterNodeId, String clusterUrl, Integer reconcile) {
		if (voterStorageId == null || voterStorageId.isBlank() || voterNodeId == null || voterNodeId.isBlank()
				|| clusterUrl == null || clusterUrl.isBlank()) {
			return;
		}
		try {
			saveClusterVoter(voterStorageId, voterNodeId, clusterUrl, reconcile);
		} catch (IllegalStateException e) {
			LOG.debug("Failed to upsert cluster voter", e);
		}
	}

	/** Like {@link #upsertClusterVoter}, for a caller that cannot go on without it. */
	void saveClusterVoter(String voterStorageId, String voterNodeId, String clusterUrl, Integer reconcile) {
		if (clusterUrl == null || clusterUrl.isBlank())
			return;
		String nowIso = Instant.now().toString();
		synchronized (writeLock) {
			try (var tx = beginWrite()) {
				var conn = tx.connection;
				if (upsertClusterVoterInTx(conn, voterStorageId.trim(), voterNodeId.trim(), clusterUrl.trim(), nowIso,
						reconcile))
					bumpState(conn);
				tx.finish();
			} catch (SQLException e) {
				throw new IllegalStateException("Cannot save the voter " + voterNodeId + ": " + e.getMessage(), e);
			}
		}
	}

	// A lease is evidence only on the Hub that received it. Imported node rows and
	// heartbeats from a previous leadership interval cannot supply a majority.
	/** Voters whose lease is valid now, with this store. */
	int liveVoters(long nowMs) {
		try (Connection conn = openConnection()) {
			return voterPresence(conn, nowMs).live();
		} catch (SQLException e) {
			throw new IllegalStateException("Cannot read the voter leases", e);
		}
	}

	boolean hasLiveVoterMajority(long nowMs) {
		try (Connection conn = openConnection()) {
			return hasLiveVoterMajority(conn, nowMs);
		} catch (SQLException e) {
			throw new IllegalStateException("Cannot read live voter leases", e);
		}
	}

	boolean hasLiveVoterMajority(Connection conn, long nowMs) throws SQLException {
		return voterPresence(conn, nowMs).majority();
	}

	private record VoterPresence(boolean majority, int live) {
	}

	private VoterPresence voterPresence(Connection conn, long nowMs) throws SQLException {
		var live = liveVoterIds(conn, nowMs);
		return new VoterPresence(ClusterVoters.Sets.of(readVoters(conn)).majority(live), live.size());
	}

	List<TigerTeamModel.VoterInfo> voterList(long nowMs) {
		try (Connection conn = openConnection()) {
			return voters().list(conn, nowMs);
		} catch (SQLException e) {
			throw new IllegalStateException("Cannot read the voters", e);
		}
	}

	/** A Hub that has just stepped down may already hold the voters of the next one. */
	private boolean ownsVoters(Connection conn) throws SQLException {
		return !foreign(ClusterHistory.writer(conn));
	}

	/**
	 * The operator says that this machine does not come back.
	 *
	 * @return whether other machines have to confirm this first
	 */
	boolean forgetVoter(String voterStorageId, long nowMs) {
		boolean pending;
		synchronized (writeLock) {
			try (var tx = beginWrite()) {
				pending = forgetVoterInTx(tx.connection, voterStorageId, nowMs);
				tx.commitHubChange();
			} catch (SQLException e) {
				throw new IllegalStateException("Failed to forget the machine", e);
			}
		}
		taskHub.votersChanged();
		return pending;
	}

	void networkChanged() {
		synchronized (writeLock) {
			voters().networkChanged();
		}
	}

	Set<String> liveVoterIds(Connection conn, long nowMs) throws SQLException {
		LeaseWindow window = leases;
		Set<String> live = new LinkedHashSet<>();
		try (PreparedStatement ps = conn.prepareStatement("""
				SELECT v.storage_instance_id, EXISTS (
				    SELECT 1 FROM cluster_nodes n WHERE n.lease_storage_id=v.storage_instance_id
				      AND n.lease_receiver=? AND n.online=1 AND n.lease_expires_ms>?
				) FROM cluster_voters v
				""")) {
			ps.setString(1, window.receiver());
			ps.setLong(2, nowMs);
			try (ResultSet rs = ps.executeQuery()) {
				while (rs.next()) {
					String id = rs.getString(1);
					if (storageInstanceId.equals(id) || rs.getBoolean(2)
							|| window.credits().getOrDefault(id, 0L) > nowMs)
						live.add(id);
				}
			}
		}
		return live;
	}

	/**
	 * This store's history as another one needs it for a comparison.
	 *
	 * @param epoch
	 *            the epoch of the rows
	 * @param changes
	 *            changes that the other history does not have, or null without another one
	 */
	record LocalHistory(ClusterHistory.Tail tail, long epoch, long floor, boolean canLead, boolean majority, int live,
			Long changes) {
	}

	LocalHistory localHistory(ClusterHistory.Tail other, boolean serving) {
		try (Connection conn = openConnection()) {
			conn.setAutoCommit(false);
			try {
				var state = readPersistedReplicaState(conn);
				if (!state.readSucceeded())
					throw new SQLException("Missing cluster metadata");
				var tail = ClusterHistory.tail(conn);
				var presence = voterPresence(conn, System.currentTimeMillis());
				var voters = readVoters(conn);
				boolean member = voters.isEmpty()
						|| voters.stream().anyMatch(v -> storageInstanceId.equals(v.storageInstanceId()));
				Long changes = other == null ? null : changesAfter(conn, ClusterHistory.split(tail, other), tail);
				return new LocalHistory(tail, state.lastImportedEpoch(), replicaHead(conn).floor(),
						serving || member && state.hasDurableVerifiedState(), serving && presence.majority(),
						serving ? presence.live() : 1, changes);
			} finally {
				rollbackWriter(conn);
			}
		} catch (SQLException e) {
			throw new IllegalStateException("Cannot read the local history", e);
		}
	}

	private SavedHistories.Changes changedChannels(
		Connection conn, ClusterHistory.Tail local, ClusterHistory.Split split) throws SQLException {
		Map<String, Integer> changes = new LinkedHashMap<>();
		try (PreparedStatement ps = conn.prepareStatement(
				"""
						SELECT seq, channel, event_type, actor_id, target_id, summary, details_json, mentions_json, created_at, channel_seq, housekeeping
						FROM channel_events WHERE seq > ? AND housekeeping IS NOT 1
						""")) {
			ps.setLong(1, split.seq());
			try (ResultSet rs = ps.executeQuery()) {
				while (rs.next()) {
					ChannelEvent event = readEvent(rs);
					if (!ClusterHistory.housekeeping(event))
						changes.merge(event.channel(), 1, Integer::sum);
				}
			}
		}
		Set<String> atLeast = Set.of();
		long quiet = local.progress() - split.progress();
		if (quiet > 0) {
			var channels = changedTasks(conn, local, split).keySet();
			// One counter covers the quiet reports of all channels. So their number is only known for one channel.
			if (channels.size() == 1)
				changes.merge(channels.iterator().next(), (int) Math.min(quiet, Integer.MAX_VALUE), Integer::sum);
			else {
				channels.forEach(channel -> changes.putIfAbsent(channel, 1));
				atLeast = channels;
			}
		}
		return new SavedHistories.Changes(changes, atLeast);
	}

	/**
	 * How many tasks per channel have changed. A quiet progress report leaves no event, only its
	 * task shows the channel.
	 */
	static Map<String, Integer> changedTasks(Connection conn, ClusterHistory.Tail local, ClusterHistory.Split split)
			throws SQLException {
		var channels = new LinkedHashMap<String, Integer>();
		try (Statement st = conn.createStatement(); ResultSet rs = st.executeQuery("""
				SELECT channel, json_extract(payload,'$.lastChange.termId'),
					json_extract(payload,'$.lastChange.taskRevision') FROM channel_tasks ORDER BY channel
				""")) {
			while (rs.next()) {
				String term = rs.getString(2);
				if (term != null
						&& ClusterHistory.later(new TigerTeamModel.TaskChange(term, rs.getLong(3)), local, split))
					channels.merge(rs.getString(1), 1, Integer::sum);
			}
		}
		return channels;
	}

	List<TigerTeamModel.SplitReport> waitingSplitReports(String node) {
		try (Connection conn = openConnection()) {
			return SavedHistories.waiting(conn, node);
		} catch (SQLException e) {
			throw new IllegalStateException("Cannot read the list of saved histories", e);
		}
	}

	void splitReportTold(String file) {
		synchronized (writeLock) {
			try (var tx = beginWrite()) {
				SavedHistories.told(tx.connection, file);
				tx.finish();
			} catch (SQLException e) {
				throw new IllegalStateException("Cannot update the list of saved histories", e);
			}
		}
	}

	/**
	 * As Hub, tells each channel which changes of another machine it does not have. The same report
	 * again has no effect. It never counts as a change, because the server writes it.
	 */
	void tellChannels(TigerTeamModel.SplitReport report) {
		List<StoreMutation> emitted = new ArrayList<>();
		String now = Instant.now().toString();
		synchronized (writeLock) {
			try (var tx = beginWrite()) {
				Connection conn = tx.connection;
				for (var entry : report.changes().entrySet()) {
					String channel = normalizeChannelName(entry.getKey());
					if (entry.getValue() == null || entry.getValue() <= 0
							|| !splitUnknown(conn, channel, report.file()))
						continue;
					var details = SavedHistories.details(report, entry.getKey());
					emitted.add(new StoreMutation(
							insertEvent(conn, channel, EventType.MESSAGE_POSTED, "system", null,
									String.valueOf(details.get("subject")), details, List.of(), now, true),
							false, null));
				}
				tx.commitHubChange();
			} catch (SQLException e) {
				throw new IllegalStateException("Cannot tell the channels about a split", e);
			}
		}
		fireMutations(emitted);
	}

	/** Whether the channel exists and has no message about this copy. */
	private boolean splitUnknown(Connection conn, String channel, String file) throws SQLException {
		try (PreparedStatement ps = conn.prepareStatement("""
				SELECT 1 FROM channels WHERE name=? AND NOT EXISTS (
					SELECT 1 FROM channel_events WHERE channel=? AND actor_id='system' AND event_type='MESSAGE_POSTED'
					AND json_extract(details_json,'$.kind')=? AND json_extract(details_json,'$.file')=?)
				""")) {
			ps.setString(1, channel);
			ps.setString(2, channel);
			ps.setString(3, SavedHistories.KIND);
			ps.setString(4, file);
			try (ResultSet rs = ps.executeQuery()) {
				return rs.next();
			}
		}
	}

	/** Changes a table that belongs to this store alone and is not replicated. */
	int updateLocal(String sql, Object ... values) {
		synchronized (writeLock) {
			try (var tx = beginWrite(); var p = tx.connection.prepareStatement(sql)) {
				for (int i = 0; i < values.length; i++)
					p.setObject(i + 1, values[i]);
				int changed = p.executeUpdate();
				tx.finish();
				return changed;
			} catch (SQLException e) {
				throw new IllegalStateException("Cannot update the local state", e);
			}
		}
	}

	List<TigerTeamModel.HistoryCopy> historyCopies() {
		try (Connection conn = openConnection()) {
			return SavedHistories.list(dataDirPath, CarryOver.jobs(conn));
		} catch (SQLException e) {
			throw new IllegalStateException("Cannot read the state of the saved histories", e);
		}
	}

	/** Voters without a valid lease. */
	List<ClusterVoter> absentVoters(long nowMs) {
		try (Connection conn = openConnection()) {
			var live = liveVoterIds(conn, nowMs);
			return readVoters(conn).stream().filter(v -> !live.contains(v.storageInstanceId())).toList();
		} catch (SQLException e) {
			throw new IllegalStateException("Cannot read the voter leases", e);
		}
	}

	/** Counts agent events and accepted progress after the split. */
	private long changesAfter(Connection conn, ClusterHistory.Split split, ClusterHistory.Tail local)
			throws SQLException {
		long changes = Math.max(0, local.progress() - split.progress());
		try (PreparedStatement ps = conn
				.prepareStatement("SELECT COUNT(*) FROM channel_events WHERE seq > ? AND housekeeping = 0")) {
			ps.setLong(1, split.seq());
			try (ResultSet rs = ps.executeQuery()) {
				rs.next();
				changes += rs.getLong(1);
			}
		}
		// Rows from a version without the mark.
		try (PreparedStatement ps = conn.prepareStatement(
				"""
						SELECT seq, channel, event_type, actor_id, target_id, summary, details_json, mentions_json, created_at, channel_seq, housekeeping
						FROM channel_events WHERE seq > ? AND housekeeping IS NULL
						""")) {
			ps.setLong(1, split.seq());
			try (ResultSet rs = ps.executeQuery()) {
				while (rs.next()) {
					if (!ClusterHistory.housekeeping(readEvent(rs)))
						changes++;
				}
			}
		}
		return changes;
	}

	/**
	 * Starts a new term of this store. Its own vote must already hold the epoch, and any vote for a
	 * later one stops it.
	 *
	 * @param voterGeneration
	 *            the {@link Electorate#generation()} of the voters that the votes were counted for.
	 *            A Hub can admit a store or let go of one while it asks for votes.
	 * @param deadline
	 *            the last {@link System#nanoTime()} at which it may start, checked by the only
	 *            writer
	 * @param saved
	 *            runs once the term is saved, before anybody else can write in it
	 */
	void raiseHubEpoch(long target, String hubNodeId, long voterGeneration, long deadline, Runnable saved) {
		synchronized (writeLock) {
			try (var tx = beginWrite()) {
				var conn = tx.connection;
				var state = readPersistedReplicaState(conn);
				if (replicaHead(conn).floor() != target || state.votedForEpoch() != target
						|| !hubNodeId.equals(state.votedForNodeId()))
					throw new IllegalStateException("Epoch " + target + " is no longer reserved for " + hubNodeId);
				if (voterGeneration(conn) != voterGeneration)
					throw new IllegalStateException(ClusterMerge.OTHER_VOTERS);
				if (System.nanoTime() - deadline > 0)
					throw new IllegalStateException(ClusterMerge.TOO_LONG);
				ClusterHistory.begin(conn, target, storageInstanceId);
				try (PreparedStatement ps = conn.prepareStatement("""
						UPDATE cluster_meta SET local_hub_epoch=?, verified_log_epoch=?, last_imported_epoch=?,
						pending_sync_epoch=0, state_version=state_version+1 WHERE id=1
						""")) {
					for (int i = 1; i <= 3; i++)
						ps.setLong(i, target);
					ps.executeUpdate();
				}
				// The tasks were established for the epoch before.
				try (PreparedStatement ps = conn.prepareStatement(
						"""
								UPDATE cluster_meta SET replica_tasks_epoch=?, replica_tasks_state='PENDING', replica_task_error=''
								WHERE id=1 AND replica_tasks_state<>'INCOMPLETE'
								""")) {
					ps.setLong(1, target);
					ps.executeUpdate();
				}
				tx.finish();
			} catch (SQLException e) {
				throw new IllegalStateException("Cannot start epoch " + target, e);
			}
			// After the transaction is closed, so that this can write as well.
			saved.run();
		}
	}

	record ReplicaHead(long epoch, long version, String tasks, String error, boolean marked, long localHub,
			long verified, long imported, long pending, long seq, long tail, boolean isolated, String clusterId,
			String taskHistory, TigerTeamModel.TaskStamp taskStamp, String term, long quietProgress, String source,
			long voted) {
		/** No Hub can start an epoch at or below this one with the consent of this store. */
		long floor() {
			return Math.max(Math.max(Math.max(localHub, verified), Math.max(imported, pending)), voted);
		}

		boolean incomplete() {
			return "INCOMPLETE".equals(tasks);
		}

		boolean stale() {
			return marked || seq != tail;
		}

		boolean proven(long leader) {
			return leader > 0 && verified == leader && imported == leader && pending == 0 && seq == tail;
		}

		boolean fresh(long leader) {
			return proven(leader) && epoch == leader && !marked && !isolated;
		}

		/**
		 * Two Hubs can have the same epoch and position. Only this tells whose rows these are.
		 */
		boolean from(String storageId, long leader) {
			return source.equals(ClusterHistory.source(storageId, leader));
		}

		boolean older(ClusterSnapshot s) {
			return s.hubEpoch() < epoch
					|| s.hubEpoch() == epoch && !otherHub(s) && s.stateVersion() != null && s.stateVersion() < version;
		}

		/**
		 * Every Hub counts its own versions and events. In the same epoch, a smaller number from a
		 * different Hub does not make its rows older.
		 */
		boolean otherHub(ClusterSnapshot s) {
			return source.startsWith(s.hubEpoch() + ":") && !from(s.hubStorageInstanceId(), s.hubEpoch());
		}
	}

	ReplicaHead replicaHead() {
		try (var c = openConnection()) {
			return replicaHead(c);
		} catch (SQLException e) {
			throw new IllegalStateException("Cannot read replica state", e);
		}
	}

	private static ReplicaHead replicaHead(Connection c) throws SQLException {
		try (var s = c.createStatement();
				var r = s.executeQuery(
						"""
								SELECT replica_tasks_epoch,state_version,replica_tasks_state,replica_task_error,replica_stale,
								local_hub_epoch,verified_log_epoch,last_imported_epoch,pending_sync_epoch,last_imported_seq,
								(SELECT COALESCE(MAX(seq),0) FROM channel_events),isolated_writes,cluster_id,task_history_id,task_epoch,task_revision,task_digest,
								(SELECT CASE WHEN epoch=last_imported_epoch AND replica_source=epoch||':'||hub_storage_id THEN term_id END FROM cluster_terms ORDER BY position DESC LIMIT 1),quiet_progress,replica_source,voted_for_epoch
								FROM cluster_meta WHERE id=1
								""")) {
			if (!r.next())
				throw new SQLException("Missing cluster metadata");
			return new ReplicaHead(r.getLong(1), r.getLong(2), r.getString(3), r.getString(4), r.getBoolean(5),
					r.getLong(6), r.getLong(7), r.getLong(8), r.getLong(9), r.getLong(10), r.getLong(11),
					r.getBoolean(12), r.getString(13), r.getString(14),
					new TigerTeamModel.TaskStamp(r.getLong(15), r.getLong(16), r.getString(17)), r.getString(18),
					r.getLong(19), r.getString(20), r.getLong(21));
		}
	}

	long stateVersion() {
		return replicaHead().version();
	}

	static void bumpState(Connection c) throws SQLException {
		try (var s = c.createStatement()) {
			s.executeUpdate("UPDATE cluster_meta SET state_version=state_version+1 WHERE id=1");
		}
	}

	void publishTaskState(long epoch, String error) {
		try (var p = writer().prepareStatement(
				"""
						UPDATE cluster_meta SET replica_tasks_epoch=?,replica_tasks_state='PENDING',replica_task_error=?,state_version=state_version+1
						WHERE id=1 AND (replica_tasks_epoch<>? OR replica_tasks_state<>'PENDING' OR replica_task_error<>?)
						""")) {
			p.setLong(1, epoch);
			p.setString(2, error);
			p.setLong(3, epoch);
			p.setString(4, error);
			executeAutoCommit(p);
		} catch (SQLException e) {
			throw new IllegalStateException("Cannot publish task state", e);
		}
	}

	private static ReplicaHead finishImport(Connection c, ClusterSnapshot snapshot, boolean incomplete, boolean proven)
			throws SQLException {
		try (var p = c.prepareStatement(
				"""
						UPDATE cluster_meta SET replica_tasks_epoch=?,state_version=?,replica_tasks_state=?,replica_task_error=?,
						voted_for_epoch=MAX(voted_for_epoch,?),replica_stale=? WHERE id=1
						""")) {
			p.setLong(1, snapshot.hubEpoch());
			p.setLong(2, snapshot.stateVersion() == null ? 0L : snapshot.stateVersion());
			p.setString(3, incomplete ? "INCOMPLETE" : snapshot.tasksState());
			p.setString(4, snapshot.taskError() == null ? "" : snapshot.taskError());
			p.setLong(5, snapshot.hubEpoch());
			p.setInt(6, proven ? 0 : 1);
			p.executeUpdate();
		}
		ClusterHistory.wroteRows(c, snapshot.hubStorageInstanceId(), snapshot.hubEpoch());
		return replicaHead(c);
	}

	boolean retryTaskBackup() {
		try (var c = openConnection()) {
			return TigerTeamTaskReplication.backup(c, dataDirPath, TigerTeamTaskReplication.state(c, mapper), mapper);
		} catch (Exception e) {
			LOG.debug("Cannot retry local task backup", e);
			return false;
		}
	}

	String backupError() {
		return backupError != null ? backupError : taskHub.issue().isBlank() ? null : taskHub.issue();
	}

	private static long dataVersion(Connection conn) throws SQLException {
		try (Statement st = conn.createStatement(); ResultSet rs = st.executeQuery("PRAGMA data_version")) {
			if (!rs.next())
				throw new SQLException("Missing SQLite data version");
			return rs.getLong(1);
		}
	}

	private record ImportHead(boolean adopting, String incomingClusterId, long lastImportedEpoch, long lastImportedSeq,
			long verifiedLogEpoch, long pendingSyncEpoch, long localMaxEventSeq, long localChannelCount) {
	}

	// Return null for a stale snapshot. Run this same check before copying and
	// under the SQLite writer lock whenever a backup was necessary.
	private static ImportHead readImportHead(Connection conn, ClusterSnapshot snapshot) throws SQLException {
		String localClusterId = "";
		long lastImportedEpoch = 0L;
		long lastImportedSeq = 0L;
		long localHubEpoch = 0L;
		long verifiedLogEpoch = 0L;
		long pendingSyncEpoch = 0L;
		try (PreparedStatement ps = conn.prepareStatement(
				"""
						SELECT cluster_id, last_imported_epoch, last_imported_seq, local_hub_epoch, verified_log_epoch, pending_sync_epoch
						FROM cluster_meta WHERE id = 1
						""");
				ResultSet rs = ps.executeQuery()) {
			if (rs.next()) {
				localClusterId = rs.getString(1);
				lastImportedEpoch = rs.getLong(2);
				lastImportedSeq = rs.getLong(3);
				localHubEpoch = rs.getLong(4);
				verifiedLogEpoch = rs.getLong(5);
				pendingSyncEpoch = rs.getLong(6);
			}
		}

		long localChannelCount = 0L;
		long localEventCount = 0L;
		long localMaxEventSeq = 0L;
		try (PreparedStatement ps = conn.prepareStatement(
				"SELECT (SELECT COUNT(*) FROM channels), (SELECT COUNT(*) FROM channel_events), (SELECT COALESCE(MAX(seq), 0) FROM channel_events)");
				ResultSet rs = ps.executeQuery()) {
			if (rs.next()) {
				localChannelCount = rs.getLong(1);
				localEventCount = rs.getLong(2);
				localMaxEventSeq = rs.getLong(3);
			}
		}

		String incomingClusterId = snapshot.clusterId() != null ? snapshot.clusterId().trim() : "";
		if (!incomingClusterId.isEmpty() && (localChannelCount > 0 || localEventCount > 0 || lastImportedSeq > 0)
				&& !incomingClusterId.equals(localClusterId)) {

			throw new IllegalStateException("Refusing to overwrite non-empty local database (clusterId="
					+ localClusterId + ") with snapshot from unrelated cluster (clusterId=" + incomingClusterId + ")");
		}

		boolean adoptingExistingClusterIntoEmptyStore = !incomingClusterId.isEmpty()
				&& !incomingClusterId.equals(localClusterId) && localChannelCount == 0 && localEventCount == 0
				&& lastImportedSeq == 0L;

		long minAcceptableEpoch = adoptingExistingClusterIntoEmptyStore ? 1L
				: Math.max(Math.max(lastImportedEpoch, localHubEpoch), Math.max(verifiedLogEpoch, pendingSyncEpoch));
		var head = replicaHead(conn);
		if (!adoptingExistingClusterIntoEmptyStore && head.older(snapshot))
			return null;
		if (snapshot.hubEpoch() < minAcceptableEpoch
				|| (!adoptingExistingClusterIntoEmptyStore && snapshot.hubEpoch() == lastImportedEpoch
						&& !head.otherHub(snapshot) && snapshot.globalLastSeq() < lastImportedSeq)) {

			return null;
		}
		return new ImportHead(adoptingExistingClusterIntoEmptyStore, incomingClusterId, lastImportedEpoch,
				lastImportedSeq, verifiedLogEpoch, pendingSyncEpoch, localMaxEventSeq, localChannelCount);
	}

	/**
	 * Whether the incoming rows really reach as far as their terms say. A gap would lose events.
	 */
	private static boolean complete(Connection conn, ClusterHistory.Split split, ClusterSnapshot incoming)
			throws SQLException {
		long theirs = incoming.events() == null ? 0
				: incoming.events().stream().filter(e -> e != null && e.seq() <= split.seq()).count();
		try (PreparedStatement ps = conn.prepareStatement("SELECT COUNT(*) FROM channel_events WHERE seq <= ?")) {
			ps.setLong(1, split.seq());
			try (ResultSet rs = ps.executeQuery()) {
				return rs.next() && rs.getLong(1) <= theirs;
			}
		}
	}

	// The last event that local readers received from each Hub. A replica can be behind them.
	private final Map<String, Long> deliveredTails = new java.util.concurrent.ConcurrentHashMap<>();

	/**
	 * Call this when a local reader received an answer that a remote Hub gave from its own rows.
	 */
	void delivered(String hubStorageId, long hubEpoch, long throughSeq) {
		if (hubStorageId != null && !hubStorageId.isBlank())
			deliveredTails.merge(ClusterHistory.source(hubStorageId, hubEpoch), throughSeq, Math::max);
	}

	/**
	 * Records a reset if local readers may have seen events that the incoming history does not
	 * have.
	 */
	private void recordReset(
		Connection conn, ClusterHistory.Tail local, ClusterSnapshot incoming, List<ChannelEvent> ordered,
		boolean isolated) throws SQLException {
		var other = ClusterHistory.tail(incoming);
		String source = ClusterHistory.source(incoming.hubStorageInstanceId(), incoming.hubEpoch());
		long tail = local.seq();
		for (var entry : deliveredTails.entrySet())
			if (!entry.getKey().equals(source))
				tail = Math.max(tail, entry.getValue());
		long shared = isolated ? 0
				: ClusterHistory.split(new ClusterHistory.Tail(local.terms(), tail, 0, 0), other).seq();
		if (shared == 0)
			shared = commonEvents(conn, ordered);
		if (tail > shared)
			HistoryResets.add(conn, shared, tail);
	}

	/**
	 * Without a common term only the rows can tell how far two histories are equal. The content
	 * belongs to it: two Hubs can give the same number to different messages in one millisecond.
	 */
	private long commonEvents(Connection conn, List<ChannelEvent> ordered) throws SQLException {
		long shared = 0;
		int next = 0;
		try (Statement st = conn.createStatement();
				ResultSet rs = st.executeQuery("SELECT * FROM channel_events ORDER BY seq")) {
			while (rs.next() && next < ordered.size()) {
				var event = ordered.get(next++);
				var own = readEvent(rs);
				if (event.seq() != own.seq() || !event.channel().equals(own.channel()) || event.type() != own.type()
						|| !Objects.equals(event.actorId(), own.actorId())
						|| !Objects.equals(event.createdAt(), own.createdAt())
						|| !Objects.equals(event.summary(), own.summary())
						|| !Objects.equals(event.details(), own.details()))
					break;
				shared = event.seq();
			}
		}
		return shared;
	}

	List<HistoryResets.Reset> historyResets() {
		try (Connection conn = openConnection()) {
			return HistoryResets.read(conn);
		} catch (SQLException e) {
			throw new IllegalStateException("Cannot read history resets", e);
		}
	}

	/**
	 * Moves {@code start} forward if more than {@link HistoryResets#MAX_EVENTS} events lie before
	 * the cursor.
	 */
	/** The number inside each channel of its last event up to {@code seq}. */
	Map<String, Long> channelSeqsAt(long seq) {
		try (Connection conn = openConnection();
				PreparedStatement ps = conn.prepareStatement(
						"SELECT channel, MAX(channel_seq) FROM channel_events WHERE seq<=? GROUP BY channel")) {
			ps.setLong(1, seq);
			Map<String, Long> out = new LinkedHashMap<>();
			try (ResultSet rs = ps.executeQuery()) {
				while (rs.next())
					out.put(rs.getString(1), rs.getLong(2));
			}
			return out;
		} catch (SQLException e) {
			throw new IllegalStateException("Cannot read the shared events", e);
		}
	}

	long limitReset(String channel, long start, long cursor) {
		try (Connection conn = openConnection();
				PreparedStatement ps = conn.prepareStatement(
						"SELECT seq FROM channel_events WHERE channel=? AND seq>? AND seq<=? ORDER BY seq DESC LIMIT 1 OFFSET "
								+ HistoryResets.MAX_EVENTS)) {
			ps.setString(1, channel);
			ps.setLong(2, start);
			ps.setLong(3, cursor);
			try (ResultSet rs = ps.executeQuery()) {
				return rs.next() ? rs.getLong(1) : start;
			}
		} catch (SQLException e) {
			throw new IllegalStateException("Cannot read history resets", e);
		}
	}

	private volatile java.util.function.BooleanSupplier localHubActive = this::hubServesFromHere;
	// Set for good once this process was Hub. Only then can one of its changes arrive too late.
	private volatile boolean promoted;

	boolean hubServesFromHere() {
		return TigerTeamClusterService.localHubActive(dataDirPath);
	}

	void setLocalHubCheckForTest(java.util.function.BooleanSupplier check) {
		localHubActive = check;
	}

	private boolean foreign(String source) {
		return !source.isEmpty() && !source.endsWith(":" + storageInstanceId);
	}

	/** A Hub in this state refuses every change. */
	boolean holdsForeignRows(ReplicaHead head) {
		return foreign(head.source());
	}

	private class ImportBackup implements AutoCloseable {
		private Path copy;
		private boolean committed;
		// The incoming history or an earlier copy has everything of ours. Nothing needs a copy, not even the tasks.
		private boolean contained;
		private boolean isolatedRows;

		boolean prepareIfNeeded(Connection conn, ClusterSnapshot incoming) throws SQLException {
			var local = ClusterHistory.tail(conn);
			var other = ClusterHistory.tail(incoming);
			boolean isolated;
			try (Statement st = conn.createStatement();
					ResultSet rs = st.executeQuery("SELECT isolated_writes FROM cluster_meta WHERE id=1")) {
				if (!rs.next())
					throw new SQLException("Missing cluster metadata");
				isolated = rs.getInt(1) != 0;
			}
			isolatedRows |= isolated;
			// While two Hubs share an epoch, processes on this file may replace the same rows again and again.
			String history = local.known() && !isolated ? ClusterHistory.name(conn, local) : null;
			if (local.known() && other.known()) {
				var split = ClusterHistory.split(local, other);
				contained = changesAfter(conn, split, local) == 0 && complete(conn, split, incoming)
						|| history != null && ClusterHistory.copied(conn, history);
				if (contained) {
					try (Statement st = conn.createStatement()) {
						st.executeUpdate("UPDATE cluster_meta SET isolated_writes=0 WHERE id=1 AND isolated_writes<>0");
					}
					backupError = null;
					return false;
				}
			} else if (!isolated) {
				backupError = null;
				return false;
			}
			rollbackWriter(conn);
			try (var observer = openConnection()) {
				long version = dataVersion(observer);
				Path copies = dataDirPath.resolve(SavedHistories.FOLDER);
				Files.createDirectories(copies);
				restrictDirectoryToOwnerOnly(copies);
				copy = copies.resolve("tigerteam-" + System.currentTimeMillis() + "-" + UUID.randomUUID() + ".db");
				try (PreparedStatement vacuum = conn.prepareStatement("VACUUM INTO ?")) {
					vacuum.setString(1, copy.toString());
					vacuum.execute();
					restrictFileToOwnerOnly(copy);
				}
				conn.setAutoCommit(false);
				try (Statement st = conn.createStatement()) {
					// Acquire SQLite's writer lock before checking for a concurrent commit.
					st.executeUpdate("UPDATE cluster_meta SET isolated_writes=0 WHERE id=1");
				}
				if (version != dataVersion(observer)) {
					throw new SQLException("Database changed while backing up local writes");
				}
				if (history != null)
					ClusterHistory.copied(conn, history, copy);
				if (local.known() && other.known()) {
					var split = ClusterHistory.split(local, other);
					SavedHistories.add(conn, copy, changedChannels(conn, local, split));
					// Without a common term, nobody can tell what is new in it.
					if (split.termId() != null)
						CarryOver.add(conn, copy, split);
				}
				backupError = null;
				return true;
			} catch (Exception e) {
				backupError = "Snapshot import blocked. Could not back up local writes in isolated-backups. "
						+ e.getMessage();
				throw new SQLException(backupError, e);
			}
		}

		void committed() {
			committed = true;
			if (copy != null)
				LOG.warnf("The Hub does not have all local changes. Saved a copy in %s", copy);
		}

		@Override
		public void close() {
			if (!committed && copy != null) {
				try {
					Files.deleteIfExists(copy);
				} catch (IOException e) {
					LOG.warnf(e, "Could not discard uncommitted snapshot backup %s", copy);
				}
			}
		}
	}

	long voterGeneration() {
		try (Connection conn = openConnection()) {
			return voterGeneration(conn);
		} catch (SQLException e) {
			throw new IllegalStateException("Cannot read membership generation", e);
		}
	}

	private static long voterGeneration(Connection conn) throws SQLException {
		try (Statement st = conn.createStatement();
				ResultSet rs = st.executeQuery("SELECT voter_generation FROM cluster_meta WHERE id=1")) {
			if (!rs.next())
				throw new SQLException("Missing membership generation");
			return rs.getLong(1);
		}
	}

	static boolean loopbackUrl(String url) {
		try {
			return TigerTeamTlsAndAuth.isLoopbackHost(java.net.URI.create(url).getHost());
		} catch (IllegalArgumentException e) {
			return true;
		}
	}

	// This path can refresh a known endpoint after reverse verification. Only
	// heartbeats and snapshots may add a voter on behalf of another store.
	void refreshKnownVoter(String storage, String node, String url) {
		if (storageInstanceId.equals(storage))
			return;
		synchronized (writeLock) {
			try (PreparedStatement ps = writer().prepareStatement("""
					  UPDATE cluster_voters SET node_id=?,cluster_url=?,updated_at=?
					  WHERE storage_instance_id=? AND cluster_url=? AND (node_id<>? OR cluster_url<>?)
					""")) {
				String current = readVoterUrl(ps.getConnection(), storage, node, System.currentTimeMillis());
				if (current == null || current.isBlank() || (loopbackUrl(url) && !loopbackUrl(current)))
					return;
				ps.setString(1, node);
				ps.setString(2, url);
				ps.setString(3, Instant.now().toString());
				ps.setString(4, storage);
				ps.setString(5, current);
				ps.setString(6, node);
				ps.setString(7, url);
				executeAutoCommit(ps);
			} catch (SQLException e) {
				LOG.warn("Could not refresh known voter URL", e);
			}
		}
	}

	// An empty result string means another node still holds this lease.
	private String readVoterUrl(Connection conn, String storage, String sender, long nowMs) throws SQLException {
		try (PreparedStatement ps = conn.prepareStatement("""
				SELECT v.cluster_url,v.node_id,n.online,n.lease_expires_ms
				FROM cluster_voters v LEFT JOIN cluster_nodes n ON n.node_id=v.node_id AND n.lease_receiver=?
				WHERE v.storage_instance_id=?
				""")) {
			ps.setString(1, leases.receiver());
			ps.setString(2, storage);
			try (ResultSet rs = ps.executeQuery()) {
				if (!rs.next())
					return null;
				if (sender != null && !sender.equals(rs.getString(2)) && rs.getBoolean(3) && rs.getLong(4) > nowMs)
					return "";
				return rs.getString(1);
			}
		}
	}

	/** What a voter row knows about its machine, kept across a copy from a Hub before 0.8.0. */
	record VoterIdentity(String machinePublicKey, List<String> operatorAddresses) {
	}

	/** The machine fields of every voter row, read before an import deletes the rows. */
	static Map<String, VoterIdentity> readVoterIdentities(Connection conn) throws SQLException {
		Map<String, VoterIdentity> out = new HashMap<>();
		try (PreparedStatement ps = conn.prepareStatement(
				"SELECT storage_instance_id, machine_public_key, operator_addresses FROM cluster_voters");
				ResultSet rs = ps.executeQuery()) {
			while (rs.next()) {
				String key = rs.getString(2) == null ? "" : rs.getString(2);
				List<String> addresses = OperatorAddresses.parse(rs.getString(3));
				if (!key.isEmpty() || !addresses.isEmpty())
					out.put(rs.getString(1), new VoterIdentity(key, addresses));
			}
		}
		return out;
	}

	private static void installVoter(Connection conn, ClusterVoter v, String updatedAt, VoterIdentity kept)
			throws SQLException {
		upsertClusterVoterInTx(conn, v.storageInstanceId(), v.nodeId(), v.clusterUrl(), updatedAt, v.reconcile());
		// A Hub before 0.8.0 sends neither field. What this replica knew stays until a Hub that knows the fields sends
		// others. An empty address list from such a Hub is a real value, an empty key is not: only removing the voter
		// forgets a key, and the row was just deleted, so the key must come from what the replica knew.
		String key = v.machinePublicKey() != null && !v.machinePublicKey().isBlank() ? v.machinePublicKey()
				: kept == null ? v.machinePublicKey() : kept.machinePublicKey();
		List<String> addresses = v.operatorAddresses() != null ? v.operatorAddresses()
				: kept == null ? null : kept.operatorAddresses();
		if (key != null || addresses != null)
			writeVoterIdentity(conn, v.storageInstanceId(), key, addresses, true);
		if (v.change() == null && v.lastContactMs() == null)
			return;
		try (PreparedStatement ps = conn.prepareStatement(
				"UPDATE cluster_voters SET pending_change=?,last_contact_ms=? WHERE storage_instance_id=?")) {
			ps.setString(1, v.change());
			ps.setObject(2, v.lastContactMs());
			ps.setString(3, v.storageInstanceId());
			ps.executeUpdate();
		}
	}

	private static boolean upsertClusterVoterInTx(
		Connection conn, String voterStorageId, String voterNodeId, String clusterUrl, String updatedAt,
		Integer reconcile) throws SQLException {
		if (voterStorageId == null || voterStorageId.isBlank() || voterNodeId == null || voterNodeId.isBlank()
				|| clusterUrl == null || clusterUrl.isBlank()) {
			return false;
		}
		try (PreparedStatement ps = conn.prepareStatement("""
				INSERT INTO cluster_voters (storage_instance_id, node_id, cluster_url, updated_at, reconcile)
				VALUES (?, ?, ?, ?, ?)
				ON CONFLICT(storage_instance_id) DO UPDATE SET
					node_id = excluded.node_id,
					cluster_url = excluded.cluster_url,
					updated_at = excluded.updated_at,
					reconcile = excluded.reconcile
					WHERE node_id<>excluded.node_id OR cluster_url<>excluded.cluster_url
					   OR reconcile IS NOT excluded.reconcile
				""")) {
			ps.setString(1, voterStorageId);
			ps.setString(2, voterNodeId);
			ps.setString(3, clusterUrl);
			ps.setString(4, updatedAt);
			ps.setObject(5, reconcile);
			return ps.executeUpdate() > 0;
		}
	}

	// Refresh alongside heartbeats. Session hints expire independently of replicated presence.
	private long lastLocalHintMs;

	private record SessionKey(String channel, String agent) {
	}

	private Set<SessionKey> lastHintSessions = Set.of();

	long sessionHintTtlMs() {
		return Math.max(30000L, defaultLeaseDurationMs() * 2);
	}

	void recordLocalSessions(String node, List<ChannelAgentRef> sessions, long nowMs) {
		Set<SessionKey> membership = new java.util.HashSet<>();
		for (var ref : sessions)
			membership.add(new SessionKey(ref.channel(), ref.agentId()));
		synchronized (writeLock) {
			long cadence = membership.isEmpty() ? 3600000L : sessionHintTtlMs() / 2;
			// Ignore late asynchronous snapshots unless the wall clock itself moved backwards.
			if (lastLocalHintMs != 0L && (nowMs < lastLocalHintMs ? System.currentTimeMillis() >= lastLocalHintMs
					: nowMs - lastLocalHintMs < cadence && lastHintSessions.equals(membership)))
				return;
			try (var tx = beginWrite()) {
				var conn = tx.connection;
				try (PreparedStatement note = conn.prepareStatement("""
						INSERT INTO local_node_history(node_id, seen_ms) VALUES(?,?)
						ON CONFLICT(node_id) DO UPDATE SET seen_ms=excluded.seen_ms
						""");
						PreparedStatement prune = conn.prepareStatement(
								"""
										DELETE FROM local_node_history WHERE seen_ms < ? OR node_id IN (
											SELECT node_id FROM local_node_history ORDER BY seen_ms DESC, node_id LIMIT -1 OFFSET 200)
										""");
						PreparedStatement remove = conn.prepareStatement(
								"DELETE FROM local_campaign_sessions WHERE node_id=? OR expires_ms<=?");
						PreparedStatement add = conn.prepareStatement("""
								INSERT OR REPLACE INTO local_campaign_sessions(node_id,channel,agent_id,expires_ms)
								VALUES(?,?,?,?)
								""")) {
					note.setString(1, node);
					note.setLong(2, nowMs);
					note.executeUpdate();
					remove.setString(1, node);
					remove.setLong(2, nowMs);
					remove.executeUpdate();
					for (var ref : sessions) {
						add.setString(1, node);
						add.setString(2, ref.channel());
						add.setString(3, ref.agentId());
						add.setLong(4, nowMs + sessionHintTtlMs());
						add.addBatch();
					}
					if (!sessions.isEmpty())
						add.executeBatch();
					prune.setLong(1, nowMs - java.time.Duration.ofDays(30).toMillis());
					prune.executeUpdate();
					tx.finish();
					lastHintSessions = membership;
					lastLocalHintMs = nowMs;
				}
			} catch (SQLException e) {
				LOG.debug("Could not update local election preference", e);
			}
		}
	}

	record ElectionPreference(int total, int local, boolean live) {
	}

	ElectionPreference electionPreference(boolean coldBoot, long nowMs) {
		try (Connection conn = openConnection(); PreparedStatement ps = conn.prepareStatement("""
				WITH live AS (SELECT * FROM local_campaign_sessions WHERE expires_ms > ?)
				SELECT COUNT(*), COALESCE(SUM(CASE WHEN
					CASE WHEN ? AND NOT EXISTS (SELECT 1 FROM live)
					THEN h.seen_ms >= ? AND julianday(m.last_seen_at) >= julianday(?, 'unixepoch')
					ELSE EXISTS (SELECT 1 FROM live l WHERE l.node_id=m.owner_node_id
						AND l.channel=m.channel AND l.agent_id=m.agent_id)
					END THEN 1 ELSE 0 END), 0), EXISTS (SELECT 1 FROM live)
				FROM channels c LEFT JOIN channel_members m ON m.channel=c.name AND m.agent_id=c.coordinator_id
				LEFT JOIN local_node_history h ON h.node_id=m.owner_node_id
				WHERE c.coordinator_id IS NOT NULL AND c.coordinator_id <> ''
				""")) {
			ps.setLong(1, nowMs);
			ps.setBoolean(2, coldBoot);
			ps.setLong(3, nowMs - java.time.Duration.ofDays(30).toMillis());
			ps.setDouble(4, (nowMs - java.time.Duration.ofDays(7).toMillis()) / 1000.0);
			try (ResultSet rs = ps.executeQuery()) {
				if (rs.next())
					return new ElectionPreference(rs.getInt(1), rs.getInt(2), rs.getBoolean(3));
			}
		} catch (SQLException e) {
			LOG.debug("Could not read local election preference", e);
		}
		return new ElectionPreference(0, 0, false);
	}

	/** The voters, and a number that changes with every change of the set. */
	record Electorate(List<ClusterVoter> voters, long generation) {
	}

	Electorate electorate() {
		try (Connection conn = openConnection()) {
			// In this order. A change in between then looks like a later one, and the round starts again.
			long generation = voterGeneration(conn);
			return new Electorate(readVoters(conn), generation);
		} catch (SQLException e) {
			throw new IllegalStateException("Cannot read the voters", e);
		}
	}

	/**
	 * Notes a store's machine key and operator addresses on its voter row, if it has one. A known
	 * key is replaced only when {@code mayRotate}: a sibling on this machine must not be able to
	 * swap the key that phones trust for another machine.
	 *
	 * @return whether the row changed
	 */
	private static boolean writeVoterIdentity(
		Connection conn, String storage, String machinePublicKey, List<String> addresses, boolean mayRotate)
			throws SQLException {
		String known;
		try (PreparedStatement ps = conn
				.prepareStatement("SELECT machine_public_key FROM cluster_voters WHERE storage_instance_id=?")) {
			ps.setString(1, storage);
			try (ResultSet rs = ps.executeQuery()) {
				if (!rs.next())
					return false;
				known = rs.getString(1) == null ? "" : rs.getString(1);
			}
		}
		// An empty key means the sender does not know it. Only removing the voter forgets a key.
		String key = machinePublicKey == null || machinePublicKey.isBlank() ? known : machinePublicKey.trim();
		if (!known.isEmpty() && !key.equals(known)) {
			if (!mayRotate) {
				LOG.warnf("Ignoring a new machine key for %s that did not come over the cluster's TLS listener",
						storage);
				key = known;
			} else {
				LOG.warnf("The machine key of %s changed. Phones that pinned the old key must pair again.", storage);
			}
		}
		String text = addresses == null ? null : OperatorAddresses.format(addresses);
		try (PreparedStatement ps = conn.prepareStatement("""
				UPDATE cluster_voters SET machine_public_key=?, operator_addresses=COALESCE(?, operator_addresses)
				WHERE storage_instance_id=?
				  AND (machine_public_key<>? OR operator_addresses<>COALESCE(?, operator_addresses))
				""")) {
			ps.setString(1, key);
			ps.setString(2, text);
			ps.setString(3, storage);
			ps.setString(4, key);
			ps.setString(5, text);
			return ps.executeUpdate() > 0;
		}
	}

	/** The number of a process that has just bound the LAN port of this machine. */
	long claimLanPort() {
		synchronized (writeLock) {
			try (var tx = beginWrite(); Statement st = tx.connection.createStatement()) {
				st.executeUpdate("UPDATE cluster_meta SET lan_owner_generation=lan_owner_generation+1 WHERE id=1");
				long claim;
				try (ResultSet rs = st.executeQuery("SELECT lan_owner_generation FROM cluster_meta WHERE id=1")) {
					if (!rs.next())
						throw new SQLException("No cluster_meta row");
					claim = rs.getLong(1);
				}
				tx.finish();
				return claim;
			} catch (SQLException e) {
				throw new IllegalStateException("Cannot number the owner of the LAN port", e);
			}
		}
	}

	/** The process that has the LAN port of a store's machine. */
	private record LanOwner(long claim, String node, long expiresMs) {
	}

	/** Kept by the Hub only, under the writer lock. */
	private final Map<String, LanOwner> lanOwners = new HashMap<>();

	/**
	 * Whether a heartbeat may set the addresses of its store. While the lease of a claim is live,
	 * only its owner or a higher claim may: a sibling on a random port and a late heartbeat of the
	 * previous owner change nothing. After that, everyone may, which covers a restored database
	 * with a lower number.
	 */
	private boolean mayReportAddresses(String storage, String node, Long claim, long nowMs, long leaseEndMs) {
		LanOwner owner = lanOwners.get(storage);
		if (owner != null && owner.expiresMs() <= nowMs) {
			lanOwners.remove(storage);
			owner = null;
		}
		if (owner != null
				&& (claim == null || claim < owner.claim() || claim == owner.claim() && !node.equals(owner.node())))
			return false;
		if (claim != null) {
			lanOwners.put(storage, new LanOwner(claim, node, leaseEndMs));
			var phone = operatorEndpointOwners.get(storage);
			if (phone != null && !phone.node().equals(node))
				// The previous owner no longer has the port, even if its lease is live.
				operatorEndpointOwners.remove(storage);
		}
		return true;
	}

	/** The process of a store whose operator addresses the Hub takes, until its lease ends. */
	private record EndpointOwner(String node, long expiresMs) {
	}

	/** Kept by the Hub only, under the writer lock. */
	private final Map<String, EndpointOwner> operatorEndpointOwners = new HashMap<>();

	/**
	 * Whether a process may report the operator addresses of its store. Several processes can share
	 * a store, and only one of them holds the phone port: the others report an empty list, which
	 * must not erase the addresses of the one that has them. A process that reports addresses owns
	 * them until its lease ends; then another process may report, also an empty list. A Hub that
	 * starts knows no owner, so an empty list waits one lease for the owner to report again.
	 */
	private boolean mayReportOperatorAddresses(
		String storage, String node, List<String> addresses, long nowMs, long leaseEndMs) {
		EndpointOwner owner = operatorEndpointOwners.get(storage);
		boolean live = owner != null && owner.expiresMs() > nowMs;
		if (!addresses.isEmpty()) {
			if (live && !owner.node().isEmpty() && !owner.node().equals(node))
				return false;
			operatorEndpointOwners.put(storage, new EndpointOwner(node, leaseEndMs));
			return true;
		}
		if (owner == null) {
			// "" owns nothing: it only holds back empty lists for one lease.
			operatorEndpointOwners.put(storage, new EndpointOwner("", leaseEndMs));
			return false;
		}
		if (live && !owner.node().equals(node))
			return false;
		// The owner gave the port up, or its lease ended: the list is empty now, until someone has the port.
		operatorEndpointOwners.put(storage, new EndpointOwner("", nowMs));
		return true;
	}

	/** The machine key the cluster knows for a store, or an empty string. */
	String machinePublicKey(String storage) {
		try (Connection conn = openConnection();
				PreparedStatement ps = conn.prepareStatement(
						"SELECT machine_public_key FROM cluster_voters WHERE storage_instance_id=?")) {
			ps.setString(1, storage);
			try (ResultSet rs = ps.executeQuery()) {
				return rs.next() && rs.getString(1) != null ? rs.getString(1) : "";
			}
		} catch (SQLException e) {
			throw new IllegalStateException("Cannot read the machine key of " + storage, e);
		}
	}

	public List<ClusterVoter> listClusterVoters() {
		try (Connection conn = openConnection()) {
			return readVoters(conn);
		} catch (SQLException e) {
			throw new IllegalStateException("Failed to list cluster voters", e);
		}
	}

	static List<ClusterVoter> readVoters(Connection conn) throws SQLException {
		List<ClusterVoter> out = new ArrayList<>();
		try (PreparedStatement ps = conn.prepareStatement(
				"""
						SELECT storage_instance_id, node_id, cluster_url, updated_at, reconcile, pending_change, last_contact_ms,
						       machine_public_key, operator_addresses
						FROM cluster_voters
						ORDER BY storage_instance_id ASC
						""");
				ResultSet rs = ps.executeQuery()) {
			while (rs.next()) {
				int reconcile = rs.getInt(5);
				// Ask before the next column is read. An older version has no value here.
				boolean older = rs.wasNull();
				long contact = rs.getLong(7);
				boolean unknown = rs.wasNull();
				out.add(new ClusterVoter(rs.getString(1), rs.getString(2), rs.getString(3), rs.getString(4),
						older ? null : reconcile, rs.getString(6), unknown ? null : contact,
						rs.getString(8) == null ? "" : rs.getString(8), OperatorAddresses.parse(rs.getString(9))));
			}
			return out;
		}
	}

	private record VoterEndpoint(String storage, String node, String url, Integer reconcile, String change) {
	}

	private static Set<VoterEndpoint> voterEndpoints(List<ClusterVoter> voters) {
		Set<VoterEndpoint> endpoints = new java.util.HashSet<>();
		if (voters != null) {
			for (ClusterVoter v : voters) {
				if (v != null)
					endpoints.add(new VoterEndpoint(v.storageInstanceId(), v.nodeId(), v.clusterUrl(), v.reconcile(),
							v.change()));
			}
		}
		return endpoints;
	}

	/**
	 * Verifies that an incoming cluster RPC claiming to act on behalf of (or read private documents
	 * as) {@code rawAgentId} in {@code rawChannel} presents the member's {@code reconnectToken}
	 * whenever that member has a registered {@code session_token_hash}. Prevents one cluster node
	 * from impersonating agents hosted on another node.
	 */
	public void verifyRpcAgentAuthority(
		String rawChannel, String rawAgentId, String providedAgentToken, boolean allowUnjoined) {
		if (rawAgentId == null || rawAgentId.isBlank()) {
			if (allowUnjoined) {
				return;
			}
			throw new SecurityException("Cluster RPC requires an agent identity");
		}
		String agentId = validateAgentId(rawAgentId, false);
		if (rawChannel == null || rawChannel.isBlank()) {
			return;
		}
		String channel = normalizeChannelName(rawChannel);
		try (Connection conn = openConnection()) {
			ChannelMember existing = findMember(conn, channel, agentId);
			if (existing == null) {
				if (allowUnjoined) {
					return;
				}
				throw new SecurityException("Agent '" + agentId + "' is not a member of channel '" + channel + "'");
			}
			requireAgentTokenInTx(conn, channel, agentId, providedAgentToken);
		} catch (SQLException e) {
			throw new IllegalStateException("Failed to verify RPC agent authority", e);
		}
	}

	/** Refuses a caller that does not hold the token of the agent's current session. */
	static void requireAgentTokenInTx(Connection conn, String channel, String agentId, String token)
			throws SQLException {
		String expectedHash = findMemberSessionTokenHash(conn, channel, agentId);
		if (expectedHash == null || expectedHash.isEmpty())
			return;
		if (token == null || token.isBlank())
			throw new SecurityException("Cluster RPC rejected: missing session reconnectToken proof for agent '"
					+ agentId + "' in #" + channel);
		String actualHash = sha256Hex(token.trim().getBytes(StandardCharsets.UTF_8));
		if (!TigerTeamTlsAndAuth.constantTimeEquals(expectedHash, actualHash))
			throw new SecurityException("Cluster RPC rejected: invalid session reconnectToken proof for agent '"
					+ agentId + "' in #" + channel);
	}

	public Object executeIdempotentRpc(String requestId, String op, java.util.concurrent.Callable<Object> mutation)
			throws Exception {
		if (requestId == null || requestId.isBlank()) {
			return mutation.call();
		}
		String normId = requestId.trim();
		String prev = ACTIVE_REQUEST_ID.get();
		ACTIVE_REQUEST_ID.set(normId);
		try {
			return mutation.call();
		} finally {
			if (prev == null) {
				ACTIVE_REQUEST_ID.remove();
			} else {
				ACTIVE_REQUEST_ID.set(prev);
			}
		}
	}

	static String activeRequestId() {
		String id = ACTIVE_REQUEST_ID.get();
		return (id != null && !id.isBlank()) ? id : null;
	}

	static ProcessedRequestRecord findProcessedRequestInTx(Connection conn, String requestId, String expectedOp)
			throws SQLException {
		if (requestId == null || requestId.isBlank()) {
			return null;
		}
		try (PreparedStatement ps = conn.prepareStatement("""
				SELECT request_id, op, channel, target_id, result_version, created_ms, claims_sha256
				FROM processed_requests
				WHERE request_id = ?
				""")) {
			ps.setString(1, requestId);
			try (ResultSet rs = ps.executeQuery()) {
				if (rs.next()) {
					String existingOp = rs.getString("op");
					if (!Objects.equals(existingOp, expectedOp)) {
						throw new IllegalArgumentException("Request ID '" + requestId
								+ "' already used for different operation '" + existingOp + "'");
					}
					return new ProcessedRequestRecord(rs.getString("request_id"), existingOp, rs.getString("channel"),
							rs.getString("target_id"), rs.getLong("result_version"), rs.getLong("created_ms"),
							rs.getString("claims_sha256"));
				}
			}
		}
		return null;
	}

	static void recordProcessedRequestInTx(
		Connection conn, String op, String channel, String targetId, long resultVersion, long nowMs)
			throws SQLException {
		String requestId = activeRequestId();
		if (requestId == null) {
			return;
		}
		long cutoffMs = nowMs - 900_000L;
		try (PreparedStatement del = conn.prepareStatement("DELETE FROM processed_requests WHERE created_ms < ?")) {
			del.setLong(1, cutoffMs);
			del.executeUpdate();
		}
		try (PreparedStatement ins = conn.prepareStatement("""
				INSERT OR REPLACE INTO processed_requests (
					request_id, op, channel, target_id, result_version, response_json, created_ms
				) VALUES (?, ?, ?, ?, ?, '', ?)
				""")) {
			ins.setString(1, requestId);
			ins.setString(2, op);
			ins.setString(3, channel != null ? channel : "");
			ins.setString(4, targetId != null ? targetId : "");
			ins.setLong(5, resultVersion);
			ins.setLong(6, nowMs);
			ins.executeUpdate();
		}
	}

	/** How far {@code claims.ts} may be from the Hub's clock (TT-12c §2.1.3). */
	static final long SIGNED_REQUEST_SKEW_MS = 300_000L;
	/** How long a receipt is kept: longer than any accepted skew, so a replay always finds it. */
	static final long RECEIPT_RETENTION_MS = 900_000L;

	/** Another request with the same {@code requestId}: a different action or other claims. */
	static final class ReceiptConflict extends Exception {
		private static final long serialVersionUID = 1L;

		ReceiptConflict(String message) {
			super(message);
		}
	}

	/**
	 * The receipt of a signed request, for a replay. Call it only after the claims, key chain,
	 * level and proof were verified (auth before replay), so an unverified request never learns
	 * whether a request ID was used.
	 *
	 * @return null if the request ID is new
	 * @throws ReceiptConflict
	 *             if the ID was used for another action or other claims (409)
	 */
	static ProcessedRequestRecord findSignedReceiptInTx(
		Connection conn, String requestId, String op, String claimsSha256) throws SQLException, ReceiptConflict {
		ProcessedRequestRecord r;
		try {
			r = findProcessedRequestInTx(conn, requestId, op);
		} catch (IllegalArgumentException otherOp) {
			throw new ReceiptConflict(otherOp.getMessage());
		}
		if (r != null && !r.claimsSha256().equals(claimsSha256))
			throw new ReceiptConflict("Request ID '" + requestId + "' was already used with other claims");
		return r;
	}

	/**
	 * A compact receipt: the action, its target and the hash of the claims, never a response body,
	 * so nothing secret is stored (for {@code pairStart} neither). The whole answer is rebuilt from
	 * the tables on replay.
	 */
	static void recordSignedReceiptInTx(
		Connection conn, String requestId, String op, String claimsSha256, String channel, String targetId,
		long resultVersion, long nowMs) throws SQLException {
		if (requestId == null || requestId.isBlank() || claimsSha256 == null || !claimsSha256.matches("[0-9a-f]{64}"))
			throw new IllegalArgumentException("A signed receipt needs a request ID and the SHA-256 of its claims");
		try (PreparedStatement del = conn.prepareStatement("DELETE FROM processed_requests WHERE created_ms < ?")) {
			del.setLong(1, nowMs - RECEIPT_RETENTION_MS);
			del.executeUpdate();
		}
		try (PreparedStatement ins = conn.prepareStatement("""
				INSERT INTO processed_requests (
					request_id, op, channel, target_id, result_version, response_json, created_ms, claims_sha256
				) VALUES (?, ?, ?, ?, ?, '', ?, ?)
				""")) {
			ins.setString(1, requestId);
			ins.setString(2, op);
			ins.setString(3, channel != null ? channel : "");
			ins.setString(4, targetId != null ? targetId : "");
			ins.setLong(5, resultVersion);
			ins.setLong(6, nowMs);
			ins.setString(7, claimsSha256);
			ins.executeUpdate();
		}
	}

	ChannelEvent findEventBySeqInTx(Connection conn, long seq) throws SQLException {
		try (PreparedStatement ps = conn.prepareStatement(
				"""
						SELECT seq, channel, event_type, actor_id, target_id, summary, details_json, mentions_json, created_at, channel_seq, housekeeping
						FROM channel_events
						WHERE seq = ?
						""")) {
			ps.setLong(1, seq);
			try (ResultSet rs = ps.executeQuery()) {
				if (rs.next()) {
					return readEvent(rs);
				}
			}
		}
		return null;
	}

	private DocumentSummary reconstructDocumentSummaryAtVersionInTx(
		Connection conn, String channel, String docName, long targetVersion, String actorId) throws SQLException {
		RawDocRow current = findRawDoc(conn, channel, docName);
		if (current == null) {
			throw new IllegalStateException("Document '" + docName + "' not found during idempotent replay");
		}
		Map<String, AccessLevel> overrides = loadAgentOverrides(conn, channel, docName);
		ChannelMember actorMember = TigerTeamModel.OPERATOR_ACTOR.equals(actorId) ? null
				: findMember(conn, channel, actorId);
		AccessLevel callerAccess = computeEffectiveAccess(current, overrides, actorId, actorMember);
		if (current.version == targetVersion || targetVersion <= 0) {
			return toDocumentSummary(current, overrides, callerAccess);
		}
		try (PreparedStatement ps = conn.prepareStatement("""
				SELECT version, size_bytes, sha256, updated_by, updated_at
				FROM document_revisions
				WHERE channel = ? AND doc_name = ? AND version = ?
				""")) {
			ps.setString(1, channel);
			ps.setString(2, docName);
			ps.setLong(3, targetVersion);
			try (ResultSet rs = ps.executeQuery()) {
				if (rs.next()) {
					return new DocumentSummary(channel, docName, current.mimeType, rs.getLong("version"),
							rs.getInt("size_bytes"), rs.getString("sha256"), current.createdBy,
							rs.getString("updated_by"), rs.getString("updated_at"), callerAccess,
							new DocumentAcl(current.coordinatorAccess, current.collaboratorAccess, overrides));
				}
			}
		}
		return toDocumentSummary(current, overrides, callerAccess);
	}

	Connection openConnection() throws SQLException {
		return openConnection(new Properties());
	}

	Connection openWriteConnection() throws SQLException {
		// Take the writer reservation before the first read. Upgrading a deferred
		// snapshot after another process commits cannot use SQLite's busy timeout.
		var properties = new Properties();
		properties.setProperty("transaction_mode", "IMMEDIATE");
		return openConnection(properties);
	}

	private Connection openConnection(Properties properties) throws SQLException {
		Connection conn = JDBC.createConnection(jdbcUrl, properties);
		try (Statement st = conn.createStatement()) {
			st.execute("PRAGMA busy_timeout = 8000");
			st.execute("PRAGMA synchronous = NORMAL");
			st.execute("PRAGMA foreign_keys = ON");
		} catch (SQLException failure) {
			conn.close();
			throw failure;
		}
		return conn;
	}

	void setProtocolVersionForTest(int protocolVersion, int minProtocolVersion) {
		this.localProtocolVersion = TigerTeamModel.normalizeProtocolVersion(protocolVersion);
		this.localMinProtocolVersion = TigerTeamModel.normalizeProtocolVersion(minProtocolVersion);
	}

	private String defaultServerVersion() {
		return PlatformInfo.normalizeVersion(applicationVersion);
	}

	void setSchemaVersionBoundsForTest(int schemaVersion, int minSupportedSchema, int minReaderSchema) {
		this.localSchemaVersion = Math.max(1, schemaVersion);
		this.localMinSupportedSchemaVersion = Math.max(1, minSupportedSchema);
		this.localMinReaderSchemaVersion = Math.max(1, minReaderSchema);
	}

	private void verifyExistingDatabaseSchemaCompatibility(Connection conn) throws SQLException {
		int existingUserVersion = 0;
		try (Statement st = conn.createStatement(); ResultSet rs = st.executeQuery("PRAGMA user_version")) {
			if (rs.next()) {
				existingUserVersion = rs.getInt(1);
			}
		}
		boolean hasClusterMeta = false;
		try (PreparedStatement ps = conn
				.prepareStatement("SELECT 1 FROM sqlite_master WHERE type = 'table' AND name = 'cluster_meta'");
				ResultSet rs = ps.executeQuery()) {
			hasClusterMeta = rs.next();
		}
		if (!hasClusterMeta) {
			if (existingUserVersion > localSchemaVersion) {
				throw new IllegalStateException("SQLite database in " + dataDirPath
						+ " requires newer TigerTeam schema v" + existingUserVersion + " (this binary supports schema v"
						+ localSchemaVersion + "); upgrade tigerteam-mcp-server");
			}
			return;
		}
		Set<String> cols = new LinkedHashSet<>();
		try (Statement st = conn.createStatement(); ResultSet rs = st.executeQuery("PRAGMA table_info(cluster_meta)")) {
			while (rs.next()) {
				cols.add(rs.getString("name").toLowerCase(Locale.ROOT));
			}
		}
		int dbSchemaVersion = existingUserVersion > 0 ? existingUserVersion : 1;
		int dbMinReaderVersion = cols.contains("min_reader_schema_version") ? 1 : dbSchemaVersion;
		if (cols.contains("schema_version") || cols.contains("min_reader_schema_version")) {
			String sql = "SELECT " + (cols.contains("schema_version") ? "schema_version" : "1") + ", "
					+ (cols.contains("min_reader_schema_version") ? "min_reader_schema_version" : "1")
					+ " FROM cluster_meta WHERE id = 1";
			try (Statement st = conn.createStatement(); ResultSet rs = st.executeQuery(sql)) {
				if (rs.next()) {
					int sv = rs.getInt(1);
					int mrv = rs.getInt(2);
					if (sv > 0) {
						dbSchemaVersion = Math.max(dbSchemaVersion, sv);
					}
					if (cols.contains("min_reader_schema_version") && mrv > 0) {
						dbMinReaderVersion = mrv;
					} else {
						dbMinReaderVersion = dbSchemaVersion;
					}
				}
			}
		}
		if (dbMinReaderVersion > localSchemaVersion) {
			throw new IllegalStateException("SQLite database in " + dataDirPath + " requires TigerTeam schema v"
					+ dbMinReaderVersion + "+ (written by schema v" + dbSchemaVersion + "; this binary supports v"
					+ localSchemaVersion + "); upgrade tigerteam-mcp-server");
		}
		if (dbSchemaVersion < localMinSupportedSchemaVersion) {
			throw new IllegalStateException("SQLite database in " + dataDirPath + " uses retired TigerTeam schema v"
					+ dbSchemaVersion + " (minimum supported schema is v" + localMinSupportedSchemaVersion + ")");
		}
	}

	private static final List<String> EVERY_CHANGE = List.of("INSERT", "UPDATE", "DELETE");
	private static final Map<String, List<String>> STALE_OPERATIONS = Map.ofEntries(
			Map.entry("channels", List.of("INSERT", "DELETE")), Map.entry("channel_locks", EVERY_CHANGE),
			Map.entry("processed_requests", EVERY_CHANGE), Map.entry(ReservedMembers.TABLE, EVERY_CHANGE),
			Map.entry(ClusterHistory.TABLE, EVERY_CHANGE),
			Map.entry("cluster_meta", List.of("UPDATE OF task_digest", "UPDATE OF quiet_progress")),
			Map.entry("cluster_voters",
					List.of("UPDATE OF pending_change", "UPDATE OF last_contact_ms", "UPDATE OF machine_public_key",
							"UPDATE OF operator_addresses")),
			Map.entry(ApprovalStore.REQUESTS, EVERY_CHANGE), Map.entry(ApprovalStore.POLICY, EVERY_CHANGE),
			Map.entry(ApprovalStore.EXACT, EVERY_CHANGE), Map.entry(CarriedItems.TABLE, EVERY_CHANGE),
			Map.entry(OperatorKeys.TABLE, EVERY_CHANGE), Map.entry(OperatorNamesStore.TABLE, EVERY_CHANGE));

	private static String staleTrigger(String table, String operation) {
		return "stale_" + table + "_" + operation.replace(' ', '_');
	}

	private boolean schemaReady(Statement st) throws SQLException {
		try (var rs = st.executeQuery("PRAGMA user_version")) {
			if (!rs.next() || rs.getInt(1) != localSchemaVersion)
				return false;
		}
		// Version 2 predates these additive columns and triggers. A version check
		// alone also cannot identify a partially completed migration.
		var objects = new LinkedHashSet<String>();
		try (var rs = st.executeQuery("SELECT name FROM sqlite_master WHERE type IN ('table','index','trigger')")) {
			while (rs.next())
				objects.add(rs.getString(1));
		}
		if (!objects.containsAll(List.of("cluster_meta", "channels", "channel_members", "channel_events",
				"channel_documents", "document_agent_permissions", "document_revisions", "channel_locks",
				"processed_requests", "local_node_history", "local_campaign_sessions", "cluster_voters",
				"cluster_nodes", "channel_tasks", "channel_task_counters", "channel_task_requests", "task_request_id",
				"idx_channel_events_channel_cseq", "idx_channel_events_channel_seq", "idx_member_offline_event",
				"voter_generation_INSERT", "voter_generation_DELETE", "voter_generation_CHANGE", ReservedMembers.TABLE,
				ClusterHistory.TABLE, ClusterHistory.COPIES, ClusterHistory.SOURCE_TRIGGER, HistoryResets.TABLE,
				SavedHistories.TABLE, ApprovalStore.REQUESTS, ApprovalStore.POLICY, ApprovalStore.EXACT,
				CarriedItems.TABLE, CarryOver.TABLE, CarriedTasks.STAGING, OperatorKeys.TABLE, OperatorNamesStore.TABLE,
				"idx_paired_operator_keys_device", "idx_paired_operator_keys_gen")))
			return false;
		if (!hasColumn(st.getConnection(), "channel_members", "last_tool_call_at")
				|| !hasColumn(st.getConnection(), "channel_members", "waiting_until_ms")
				|| !hasColumn(st.getConnection(), "channel_events", "channel_seq")
				|| !hasColumn(st.getConnection(), "channel_events", "housekeeping")
				|| !hasColumn(st.getConnection(), "cluster_voters", "reconcile")
				|| !hasColumn(st.getConnection(), "cluster_voters", "pending_change")
				|| !hasColumn(st.getConnection(), "cluster_voters", "last_contact_ms")
				|| !hasColumn(st.getConnection(), "cluster_voters", "machine_public_key")
				|| !hasColumn(st.getConnection(), "cluster_voters", "operator_addresses"))
			return false;
		for (var entry : STALE_OPERATIONS.entrySet())
			for (String op : entry.getValue())
				if (!objects.contains(staleTrigger(entry.getKey(), op)))
					return false;
		var columns = new LinkedHashSet<String>();
		try (var rs = st.executeQuery("PRAGMA table_info(cluster_meta)")) {
			while (rs.next())
				columns.add(rs.getString("name"));
		}
		if (!columns.containsAll(List.of("state_version", "replica_tasks_state", "replica_tasks_epoch",
				"replica_task_error", "replica_stale", "quiet_progress", "replica_source", "schema_version",
				"min_reader_schema_version", "lan_owner_generation")))
			return false;
		try (var rs = st.executeQuery(
				"SELECT storage_instance_id, schema_version, min_reader_schema_version FROM cluster_meta WHERE id=1")) {
			if (!rs.next() || rs.getInt(2) < localSchemaVersion || rs.getInt(3) < localMinReaderSchemaVersion)
				return false;
			storageInstanceId = rs.getString(1);
		}
		// Protocol 1 writers can leave unnumbered events even on a current schema.
		try (var rs = st.executeQuery("SELECT 1 FROM channel_events WHERE channel_seq <= 0 LIMIT 1")) {
			return !rs.next();
		}
	}

	private void initSchema(Connection conn) throws SQLException {
		synchronized (writeLock) {
			try (Statement st = conn.createStatement()) {
				verifyExistingDatabaseSchemaCompatibility(conn);
				if (schemaReady(st))
					return;
				st.execute("""
						CREATE TABLE IF NOT EXISTS channels (
							name TEXT PRIMARY KEY,
							description TEXT NOT NULL,
							coordinator_id TEXT,
							created_at TEXT NOT NULL,
							updated_at TEXT NOT NULL
						)
						""");
				st.execute("""
						CREATE TABLE IF NOT EXISTS channel_members (
							channel TEXT NOT NULL,
							agent_id TEXT NOT NULL,
							display_name TEXT NOT NULL,
							role TEXT NOT NULL,
							presence TEXT NOT NULL DEFAULT 'ONLINE',
							owner_node_id TEXT NOT NULL DEFAULT '',
							persistent_session INTEGER NOT NULL DEFAULT 0,
							lease_expires_ms INTEGER NOT NULL DEFAULT 0,
							harness TEXT NOT NULL,
							model TEXT NOT NULL DEFAULT '',
							effort TEXT NOT NULL DEFAULT '',
							os TEXT NOT NULL DEFAULT '',
							arch TEXT NOT NULL DEFAULT '',
							worktree TEXT NOT NULL,
							branch TEXT NOT NULL,
							status TEXT NOT NULL,
							active_milestone TEXT NOT NULL,
							files_touched TEXT NOT NULL,
							joined_at TEXT NOT NULL,
							last_seen_at TEXT NOT NULL,
							agent_version TEXT NOT NULL DEFAULT '',
							mcp_protocol_version TEXT NOT NULL DEFAULT '',
							server_version TEXT NOT NULL DEFAULT '',
							protocol_version INTEGER NOT NULL DEFAULT 1,
							PRIMARY KEY (channel, agent_id),
							FOREIGN KEY (channel) REFERENCES channels(name) ON DELETE CASCADE
						)
						""");
				ensureColumn(conn, "channel_members", "presence", "TEXT NOT NULL DEFAULT 'ONLINE'");
				ensureColumn(conn, "channel_members", "owner_node_id", "TEXT NOT NULL DEFAULT ''");
				ensureColumn(conn, "channel_members", "persistent_session", "INTEGER NOT NULL DEFAULT 0");
				ensureColumn(conn, "channel_members", "lease_expires_ms", "INTEGER NOT NULL DEFAULT 0");
				ensureColumn(conn, "channel_members", "model", "TEXT NOT NULL DEFAULT ''");
				ensureColumn(conn, "channel_members", "effort", "TEXT NOT NULL DEFAULT ''");
				ensureColumn(conn, "channel_members", "os", "TEXT NOT NULL DEFAULT ''");
				ensureColumn(conn, "channel_members", "arch", "TEXT NOT NULL DEFAULT ''");
				ensureColumn(conn, "channel_members", "session_token_hash", "TEXT NOT NULL DEFAULT ''");
				ensureColumn(conn, "channel_members", "supports_tasks", "INTEGER NOT NULL DEFAULT 0");
				ensureColumn(conn, "channel_members", "agent_version", "TEXT NOT NULL DEFAULT ''");
				ensureColumn(conn, "channel_members", "mcp_protocol_version", "TEXT NOT NULL DEFAULT ''");
				ensureColumn(conn, "channel_members", "server_version", "TEXT NOT NULL DEFAULT ''");
				ensureColumn(conn, "channel_members", "protocol_version", "INTEGER NOT NULL DEFAULT 1");
				ensureColumn(conn, "channel_members", "last_tool_call_at", "TEXT NOT NULL DEFAULT ''");
				ensureColumn(conn, "channel_members", "waiting_until_ms", "INTEGER NOT NULL DEFAULT 0");

				st.execute("""
						CREATE TABLE IF NOT EXISTS cluster_meta (
							id INTEGER PRIMARY KEY CHECK (id = 1),
							cluster_id TEXT NOT NULL,
							storage_instance_id TEXT NOT NULL,
							last_imported_epoch INTEGER NOT NULL DEFAULT 0,
							last_imported_seq INTEGER NOT NULL DEFAULT 0,
							local_hub_epoch INTEGER NOT NULL DEFAULT 0,
							verified_log_epoch INTEGER NOT NULL DEFAULT 0,
							voted_for_epoch INTEGER NOT NULL DEFAULT 0,
							voted_for_node_id TEXT NOT NULL DEFAULT '',
							pending_sync_epoch INTEGER NOT NULL DEFAULT 0,
							schema_version INTEGER NOT NULL DEFAULT 1,
							min_reader_schema_version INTEGER NOT NULL DEFAULT 1
						)
						""");
				migrateClusterMetaColumnsAtomically(conn);
				try (PreparedStatement metaIns = conn.prepareStatement("""
						INSERT OR IGNORE INTO cluster_meta (
							id, cluster_id, storage_instance_id, last_imported_epoch, last_imported_seq,
							schema_version, min_reader_schema_version
						)
						VALUES (1, ?, ?, 0, 0, ?, ?)
						""")) {
					metaIns.setString(1, UUID.randomUUID().toString());
					metaIns.setString(2, UUID.randomUUID().toString());
					metaIns.setInt(3, localSchemaVersion);
					metaIns.setInt(4, localMinReaderSchemaVersion);
					metaIns.executeUpdate();
				}
				try (PreparedStatement schemaUpd = conn.prepareStatement(
						"""
								UPDATE cluster_meta
								SET schema_version = CASE WHEN schema_version < ? THEN ? ELSE schema_version END,
								    min_reader_schema_version = CASE WHEN min_reader_schema_version < ? THEN ? ELSE min_reader_schema_version END
								WHERE id = 1 AND (schema_version < ? OR min_reader_schema_version < ?)
								""")) {
					schemaUpd.setInt(1, localSchemaVersion);
					schemaUpd.setInt(2, localSchemaVersion);
					schemaUpd.setInt(3, localMinReaderSchemaVersion);
					schemaUpd.setInt(4, localMinReaderSchemaVersion);
					schemaUpd.setInt(5, localSchemaVersion);
					schemaUpd.setInt(6, localMinReaderSchemaVersion);
					schemaUpd.executeUpdate();
				}
				int currentUserVer = 0;
				try (ResultSet uvRs = st.executeQuery("PRAGMA user_version")) {
					if (uvRs.next()) {
						currentUserVer = uvRs.getInt(1);
					}
				}
				if (currentUserVer < localSchemaVersion) {
					st.execute("PRAGMA user_version = " + localSchemaVersion);
				}
				try (ResultSet metaRs = st.executeQuery("SELECT storage_instance_id FROM cluster_meta WHERE id = 1")) {
					if (metaRs.next()) {
						this.storageInstanceId = metaRs.getString(1);
					}
				}

				st.execute("""
						CREATE TABLE IF NOT EXISTS processed_requests (
							request_id TEXT PRIMARY KEY,
							op TEXT NOT NULL,
							channel TEXT NOT NULL DEFAULT '',
							target_id TEXT NOT NULL DEFAULT '',
							result_version INTEGER NOT NULL DEFAULT 0,
							response_json TEXT NOT NULL DEFAULT '',
							created_ms INTEGER NOT NULL
						)
						""");
				ensureColumn(conn, "processed_requests", "channel", "TEXT NOT NULL DEFAULT ''");
				ensureColumn(conn, "processed_requests", "target_id", "TEXT NOT NULL DEFAULT ''");
				ensureColumn(conn, "processed_requests", "result_version", "INTEGER NOT NULL DEFAULT 0");
				ensureColumn(conn, "processed_requests", "claims_sha256", "TEXT NOT NULL DEFAULT ''");

				// Local hints only. Never export, import or use them for membership or voting.
				st.execute("""
						CREATE TABLE IF NOT EXISTS local_node_history (
							node_id TEXT PRIMARY KEY, seen_ms INTEGER NOT NULL
						)
						""");
				st.execute(
						"""
								CREATE TABLE IF NOT EXISTS local_campaign_sessions (
									node_id TEXT NOT NULL, channel TEXT NOT NULL, agent_id TEXT NOT NULL, expires_ms INTEGER NOT NULL,
									PRIMARY KEY (node_id, channel, agent_id),
									FOREIGN KEY (node_id) REFERENCES local_node_history(node_id) ON DELETE CASCADE
								)
								""");
				st.execute("""
						CREATE TABLE IF NOT EXISTS cluster_voters (
							storage_instance_id TEXT PRIMARY KEY,
							node_id TEXT NOT NULL,
							cluster_url TEXT NOT NULL,
							updated_at TEXT NOT NULL
						)
						""");
				ensureColumn(conn, "cluster_voters", "reconcile", "INTEGER");
				ensureColumn(conn, "cluster_voters", "pending_change", "TEXT");
				ensureColumn(conn, "cluster_voters", "last_contact_ms", "INTEGER");
				ensureColumn(conn, "cluster_voters", "machine_public_key", "TEXT NOT NULL DEFAULT ''");
				ensureColumn(conn, "cluster_voters", "operator_addresses", "TEXT NOT NULL DEFAULT ''");
				st.execute(
						"CREATE TRIGGER IF NOT EXISTS voter_generation_CHANGE AFTER UPDATE OF pending_change ON cluster_voters"
								+ " WHEN OLD.pending_change IS NOT NEW.pending_change"
								+ " BEGIN UPDATE cluster_meta SET voter_generation=voter_generation+1 WHERE id=1; END");
				for (String op : List.of("INSERT", "DELETE")) {
					st.execute("CREATE TRIGGER IF NOT EXISTS voter_generation_" + op + " AFTER " + op
							+ " ON cluster_voters BEGIN UPDATE cluster_meta SET voter_generation=voter_generation+1 WHERE id=1; END");
				}

				st.execute("""
						CREATE TABLE IF NOT EXISTS cluster_nodes (
							node_id TEXT PRIMARY KEY,
							mode TEXT NOT NULL,
							base_url TEXT NOT NULL,
							os TEXT NOT NULL DEFAULT '',
							arch TEXT NOT NULL DEFAULT '',
							active_agent_count INTEGER NOT NULL,
							last_heartbeat_at TEXT NOT NULL,
							lease_expires_ms INTEGER NOT NULL,
							online INTEGER NOT NULL,
							server_version TEXT NOT NULL DEFAULT '',
							protocol_version INTEGER NOT NULL DEFAULT 1
						)
						""");
				ensureColumn(conn, "cluster_nodes", "os", "TEXT NOT NULL DEFAULT ''");
				ensureColumn(conn, "cluster_nodes", "arch", "TEXT NOT NULL DEFAULT ''");
				ensureColumn(conn, "cluster_nodes", "server_version", "TEXT NOT NULL DEFAULT ''");
				ensureColumn(conn, "cluster_nodes", "protocol_version", "INTEGER NOT NULL DEFAULT 1");
				ensureColumn(conn, "cluster_nodes", "lease_receiver", "TEXT NOT NULL DEFAULT ''");
				ensureColumn(conn, "cluster_nodes", "lease_storage_id", "TEXT NOT NULL DEFAULT ''");
				st.execute("""
						CREATE TABLE IF NOT EXISTS channel_documents (
							channel TEXT NOT NULL,
							name TEXT NOT NULL,
							mime_type TEXT NOT NULL,
							content TEXT NOT NULL,
							version INTEGER NOT NULL,
							size_bytes INTEGER NOT NULL,
							sha256 TEXT NOT NULL,
							coordinator_access TEXT NOT NULL,
							collaborator_access TEXT NOT NULL,
							created_by TEXT NOT NULL,
							updated_by TEXT NOT NULL,
							created_at TEXT NOT NULL,
							updated_at TEXT NOT NULL,
							PRIMARY KEY (channel, name),
							FOREIGN KEY (channel) REFERENCES channels(name) ON DELETE CASCADE
						)
						""");
				st.execute(
						"""
								CREATE TABLE IF NOT EXISTS document_agent_permissions (
									channel TEXT NOT NULL,
									doc_name TEXT NOT NULL,
									agent_id TEXT NOT NULL,
									access_level TEXT NOT NULL,
									PRIMARY KEY (channel, doc_name, agent_id),
									FOREIGN KEY (channel, doc_name) REFERENCES channel_documents(channel, name) ON DELETE CASCADE
								)
								""");
				st.execute(
						"""
								CREATE TABLE IF NOT EXISTS document_revisions (
									channel TEXT NOT NULL,
									doc_name TEXT NOT NULL,
									version INTEGER NOT NULL,
									content TEXT NOT NULL,
									size_bytes INTEGER NOT NULL,
									sha256 TEXT NOT NULL,
									updated_by TEXT NOT NULL,
									summary TEXT NOT NULL,
									updated_at TEXT NOT NULL,
									PRIMARY KEY (channel, doc_name, version),
									FOREIGN KEY (channel, doc_name) REFERENCES channel_documents(channel, name) ON DELETE CASCADE
								)
								""");
				st.execute("""
						CREATE TABLE IF NOT EXISTS channel_events (
							seq INTEGER PRIMARY KEY AUTOINCREMENT,
							channel_seq INTEGER NOT NULL DEFAULT 0,
							channel TEXT NOT NULL,
							event_type TEXT NOT NULL,
							actor_id TEXT NOT NULL,
							target_id TEXT,
							summary TEXT NOT NULL,
							details_json TEXT NOT NULL,
							mentions_json TEXT NOT NULL,
							created_at TEXT NOT NULL,
							FOREIGN KEY (channel) REFERENCES channels(name) ON DELETE CASCADE
						)
						""");
				st.execute("""
						CREATE INDEX IF NOT EXISTS idx_channel_events_channel_seq
						ON channel_events(channel, seq)
						""");
				st.execute("""
						CREATE INDEX IF NOT EXISTS idx_member_offline_event
						ON channel_events(channel, target_id, seq DESC) WHERE event_type = 'MEMBER_OFFLINE'
						""");
				// No foreign key to channel_members: a protocol 1 Hub deletes members without knowing this table.
				// replica_copy marks rows that arrived in a snapshot, so a promotion re-bases only those leases.
				st.execute("""
						CREATE TABLE IF NOT EXISTS channel_locks (
							channel TEXT NOT NULL,
							lock_key TEXT NOT NULL,
							owner_agent_id TEXT NOT NULL,
							owner_node_id TEXT NOT NULL DEFAULT '',
							purpose TEXT NOT NULL DEFAULT '',
							acquired_seq INTEGER NOT NULL,
							acquired_at TEXT NOT NULL,
							renewed_at TEXT NOT NULL,
							ttl_seconds INTEGER NOT NULL,
							expires_ms INTEGER NOT NULL,
							waiters_json TEXT NOT NULL DEFAULT '[]',
							replica_copy INTEGER NOT NULL DEFAULT 0,
							PRIMARY KEY (channel, lock_key),
							FOREIGN KEY (channel) REFERENCES channels(name) ON DELETE CASCADE
						)
						""");
				ReservedMembers.init(conn);
				ClusterHistory.init(conn);
				ApprovalStore.init(conn);
				CarriedItems.init(conn);
				CarryOver.init(conn);
				CarriedTasks.init(conn);
				OperatorKeys.init(conn);
				OperatorNamesStore.createSchema(conn);
				// Persistent guards also run for older binaries sharing this file.
				for (var entry : STALE_OPERATIONS.entrySet()) {
					String table = entry.getKey();
					for (String op : entry.getValue()) {
						st.execute("CREATE TRIGGER IF NOT EXISTS " + staleTrigger(table, op) + " AFTER " + op + " ON "
								+ table
								+ " WHEN (SELECT replica_stale FROM cluster_meta WHERE id=1)=0 BEGIN UPDATE cluster_meta SET replica_stale=1 WHERE id=1; END");
					}
				}
				migrateChannelSequences(conn);
			}
		}
	}

	// Protocol 1 can still write the same file. Its inserts omit channel_seq, so multiple zeroes
	// must be legal until the next startup or append. Keep the index non-unique.
	private static void migrateChannelSequences(Connection conn) throws SQLException {
		conn.setAutoCommit(false);
		try (Statement st = conn.createStatement()) {
			ensureColumn(conn, "channel_events", "channel_seq", "INTEGER NOT NULL DEFAULT 0");
			st.execute(
					"CREATE INDEX IF NOT EXISTS idx_channel_events_channel_cseq ON channel_events(channel, channel_seq)");
			List<String> channels = new ArrayList<>();
			try (ResultSet rs = st.executeQuery("SELECT DISTINCT channel FROM channel_events WHERE channel_seq <= 0")) {
				while (rs.next()) {
					channels.add(rs.getString(1));
				}
			}
			for (String channel : channels) {
				backfillChannelSeqInTx(conn, channel);
			}
			conn.setAutoCommit(true);
		} catch (SQLException e) {
			if (!conn.getAutoCommit())
				conn.rollback();
			throw e;
		}
	}

	// Usually only the tail is missing. An older writer may also have replaced an entire
	// snapshot. If any hole precedes an assigned ordinal, repair in global sequence order.
	private static void backfillChannelSeqInTx(Connection conn, String channel) throws SQLException {
		long lastAssigned;
		long ordinal;
		try (PreparedStatement ps = conn.prepareStatement("""
				SELECT COALESCE(MAX(seq), 0), COALESCE(MAX(channel_seq), 0)
				FROM channel_events WHERE channel = ? AND channel_seq > 0
				""")) {
			ps.setString(1, channel);
			try (ResultSet rs = ps.executeQuery()) {
				rs.next();
				lastAssigned = rs.getLong(1);
				ordinal = rs.getLong(2);
			}
		}
		boolean repair;
		try (PreparedStatement ps = conn.prepareStatement("""
				SELECT 1 FROM channel_events WHERE channel = ? AND channel_seq <= 0 AND seq < ? LIMIT 1
				""")) {
			ps.setString(1, channel);
			ps.setLong(2, lastAssigned);
			try (ResultSet rs = ps.executeQuery()) {
				repair = rs.next();
			}
		}
		if (repair) {
			ordinal = 0;
		}
		try (PreparedStatement read = conn.prepareStatement(
				"SELECT seq, channel_seq FROM channel_events WHERE channel = ? AND seq > ? ORDER BY seq");
				PreparedStatement write = conn
						.prepareStatement("UPDATE channel_events SET channel_seq = ? WHERE seq = ?")) {
			read.setString(1, channel);
			read.setLong(2, repair ? 0L : lastAssigned);
			try (ResultSet rs = read.executeQuery()) {
				while (rs.next()) {
					if (++ordinal != rs.getLong(2)) {
						write.setLong(1, ordinal);
						write.setLong(2, rs.getLong(1));
						write.addBatch();
					}
				}
			}
			write.executeBatch();
		}
	}

	private static long nextChannelSeqInTx(Connection conn, String channel) throws SQLException {
		boolean needsRepair;
		try (PreparedStatement ps = conn
				.prepareStatement("SELECT 1 FROM channel_events WHERE channel = ? AND channel_seq <= 0 LIMIT 1")) {
			ps.setString(1, channel);
			try (ResultSet rs = ps.executeQuery()) {
				needsRepair = rs.next();
			}
		}
		if (needsRepair) {
			backfillChannelSeqInTx(conn, channel);
		}
		try (PreparedStatement ps = conn
				.prepareStatement("SELECT COALESCE(MAX(channel_seq), 0) + 1 FROM channel_events WHERE channel = ?")) {
			ps.setString(1, channel);
			try (ResultSet rs = ps.executeQuery()) {
				rs.next();
				return rs.getLong(1);
			}
		}
	}

	private static void migrateClusterMetaColumnsAtomically(Connection conn) throws SQLException {
		conn.setAutoCommit(false);
		try {
			boolean hadVerifiedLogEpoch = hasColumn(conn, "cluster_meta", "verified_log_epoch");
			ensureColumn(conn, "cluster_meta", "local_hub_epoch", "INTEGER NOT NULL DEFAULT 0");
			ensureColumn(conn, "cluster_meta", "verified_log_epoch", "INTEGER NOT NULL DEFAULT 0");
			ensureColumn(conn, "cluster_meta", "voted_for_epoch", "INTEGER NOT NULL DEFAULT 0");
			ensureColumn(conn, "cluster_meta", "voted_for_node_id", "TEXT NOT NULL DEFAULT ''");
			ensureColumn(conn, "cluster_meta", "pending_sync_epoch", "INTEGER NOT NULL DEFAULT 0");
			ensureColumn(conn, "cluster_meta", "isolated_writes", "INTEGER NOT NULL DEFAULT 0");
			ensureColumn(conn, "cluster_meta", "voter_generation", "INTEGER NOT NULL DEFAULT 0");
			// Belongs to this machine. Never export or import it.
			ensureColumn(conn, "cluster_meta", "lan_owner_generation", "INTEGER NOT NULL DEFAULT 0");
			ensureColumn(conn, "cluster_meta", "state_version", "INTEGER NOT NULL DEFAULT 0");
			ensureColumn(conn, "cluster_meta", "replica_tasks_state", "TEXT NOT NULL DEFAULT 'PENDING'");
			ensureColumn(conn, "cluster_meta", "replica_tasks_epoch", "INTEGER NOT NULL DEFAULT 0");
			ensureColumn(conn, "cluster_meta", "replica_task_error", "TEXT NOT NULL DEFAULT ''");
			ensureColumn(conn, "cluster_meta", "replica_stale", "INTEGER NOT NULL DEFAULT 1");
			ensureColumn(conn, "cluster_meta", "task_epoch", "INTEGER NOT NULL DEFAULT 0");
			ensureColumn(conn, "cluster_meta", "task_revision", "INTEGER NOT NULL DEFAULT 0");
			ensureColumn(conn, "cluster_meta", "task_digest", "TEXT NOT NULL DEFAULT ''");
			ensureColumn(conn, "cluster_meta", "task_history_id", "TEXT NOT NULL DEFAULT ''");
			ensureColumn(conn, "cluster_meta", "task_ancestors", "TEXT NOT NULL DEFAULT '[]'");
			TigerTeamTaskReplication.init(conn);
			ensureColumn(conn, "cluster_meta", "schema_version", "INTEGER NOT NULL DEFAULT 1");
			ensureColumn(conn, "cluster_meta", "min_reader_schema_version", "INTEGER NOT NULL DEFAULT 1");
			if (!hadVerifiedLogEpoch) {
				// Pre-TT-5c databases stored verified Hub/Spoke log epochs in local_hub_epoch and
				// last_imported_epoch before verified_log_epoch existed. Seed inside the exact same
				// DDL transaction as ALTER TABLE ADD COLUMN so a crash can never leave an unseeded column.
				try (Statement st = conn.createStatement()) {
					st.execute("""
							UPDATE cluster_meta
							SET verified_log_epoch = MAX(last_imported_epoch, local_hub_epoch)
							WHERE id = 1
							""");
				}
			}
			conn.setAutoCommit(true);
		} catch (SQLException | RuntimeException e) {
			if (!conn.getAutoCommit())
				conn.rollback();
			throw e;
		}
	}

	private static boolean hasColumn(Connection conn, String table, String column) throws SQLException {
		String target = column.toLowerCase(Locale.ROOT);
		try (Statement st = conn.createStatement();
				ResultSet rs = st.executeQuery("PRAGMA table_info(" + table + ")")) {
			while (rs.next()) {
				if (target.equals(rs.getString("name").toLowerCase(Locale.ROOT))) {
					return true;
				}
			}
		}
		return false;
	}

	static void ensureColumn(Connection conn, String table, String column, String columnDef) throws SQLException {
		if (!hasColumn(conn, table, column)) {
			try (Statement st = conn.createStatement()) {
				st.execute("ALTER TABLE " + table + " ADD COLUMN " + column + " " + columnDef);
			}
		}
	}

	public long defaultLeaseDurationMs() {
		return Math.max(1000L, config.leaseTimeoutSeconds() * 1000L);
	}

	// ── Validation helpers ─────────────────────────────────────────────────

	public static String normalizeChannelName(String raw) {
		if (raw == null || raw.isBlank()) {
			throw new IllegalArgumentException("Channel name is required");
		}
		String norm = raw.trim().toLowerCase(Locale.ROOT);
		if (!CHANNEL_NAME_PATTERN.matcher(norm).matches()) {
			throw new IllegalArgumentException("Invalid channel name '" + raw
					+ "' (use lowercase letters, digits, '.', '_', '-', up to 64 chars)");
		}
		return norm;
	}

	public static String validateAgentId(String raw, boolean allowOperator) {
		if (raw == null || raw.isBlank()) {
			throw new IllegalArgumentException("Agent ID is required");
		}
		String trimmed = raw.trim();
		if (allowOperator && TigerTeamModel.OPERATOR_ACTOR.equalsIgnoreCase(trimmed)) {
			return TigerTeamModel.OPERATOR_ACTOR;
		}
		if (!AGENT_ID_PATTERN.matcher(trimmed).matches()) {
			throw new IllegalArgumentException(
					"Invalid agentId '" + raw + "' (use letters, digits, '.', '_', '-', up to 64 chars)");
		}
		if (RESERVED_AGENT_IDS.contains(trimmed.toLowerCase(Locale.ROOT))) {
			throw new IllegalArgumentException("Agent ID '" + trimmed + "' is reserved for role/broadcast addressing");
		}
		return trimmed;
	}

	public static String normalizeDocName(String raw) {
		if (raw == null || raw.isBlank()) {
			throw new IllegalArgumentException("Document name is required");
		}
		String s = raw.trim().replace('\\', '/');
		if (s.startsWith("/") || s.endsWith("/") || s.indexOf('\0') >= 0 || s.contains("//")) {
			throw new IllegalArgumentException("Invalid document name '" + raw + "'");
		}
		String[] segments = s.split("/");
		if (segments.length > 5) {
			throw new IllegalArgumentException("Document path depth cannot exceed 5 segments: " + raw);
		}
		for (String seg : segments) {
			if (seg.isEmpty() || ".".equals(seg) || "..".equals(seg)) {
				throw new IllegalArgumentException("Invalid path segment in document name '" + raw + "'");
			}
			for (int i = 0; i < seg.length(); i++) {
				char c = seg.charAt(i);
				if (c < 0x20 || "<>:\"|?*".indexOf(c) >= 0) {
					throw new IllegalArgumentException("Illegal character in document name '" + raw + "'");
				}
			}
		}
		if (TigerTeamModel.PLAN_DOC.equalsIgnoreCase(s)) {
			return TigerTeamModel.PLAN_DOC;
		}
		return s;
	}

	private static String defaultMimeTypeFor(String docName) {
		String lower = docName.toLowerCase(Locale.ROOT);
		if (lower.endsWith(".md") || lower.endsWith(".markdown")) {
			return "text/markdown";
		}
		if (lower.endsWith(".json")) {
			return "application/json";
		}
		return "text/plain";
	}

	// ── Channel & Membership Operations ────────────────────────────────────

	public List<ChannelSummary> listChannels() {
		try (Connection conn = openConnection();
				PreparedStatement ps = conn.prepareStatement(
						"""
								SELECT c.name, c.description, c.coordinator_id, c.created_at, c.updated_at,
								       (SELECT COUNT(*) FROM channel_members m WHERE m.channel = c.name) AS member_count,
								       (SELECT COUNT(*) FROM channel_documents d WHERE d.channel = c.name) AS doc_count,
								       COALESCE((SELECT MAX(e.seq) FROM channel_events e WHERE e.channel = c.name), 0) AS last_seq,
								       COALESCE((SELECT e.channel_seq FROM channel_events e WHERE e.channel = c.name ORDER BY e.seq DESC LIMIT 1), 0) AS last_channel_seq
								FROM channels c
								ORDER BY c.updated_at DESC, c.name ASC
								""");
				ResultSet rs = ps.executeQuery()) {
			List<ChannelSummary> out = new ArrayList<>();
			while (rs.next()) {
				out.add(readChannelSummary(rs));
			}
			return out;
		} catch (SQLException e) {
			throw new IllegalStateException("Failed to list channels", e);
		}
	}

	public ChannelSummary createChannel(
		String rawChannel, String description, String rawCreatorId, String initialPlanContent) {
		String channel = normalizeChannelName(rawChannel);
		String creator = (rawCreatorId == null || rawCreatorId.isBlank()) ? TigerTeamModel.OPERATOR_ACTOR
				: validateAgentId(rawCreatorId, true);
		List<StoreMutation> emitted = new ArrayList<>();
		ChannelSummary result;

		synchronized (writeLock) {
			try {
				var conn = writer();
				try (var tx = new WriteTransaction(conn)) {
					ProcessedRequestRecord dup = findProcessedRequestInTx(conn, activeRequestId(), "createChannel");
					if (dup != null) {
						ChannelSummary prev = findChannelSummary(conn, channel);
						if (prev != null) {
							return prev;
						}
					}
					ChannelSummary existing = findChannelSummary(conn, channel);
					if (existing != null) {
						recordProcessedRequestInTx(conn, "createChannel", channel, channel, 0L,
								System.currentTimeMillis());
						tx.commitHubChange();
						return existing;
					}
					createChannelInternal(conn, channel, description, creator, initialPlanContent, emitted);
					result = findChannelSummary(conn, channel);
					recordProcessedRequestInTx(conn, "createChannel", channel, channel, 1L, System.currentTimeMillis());
					tx.commitHubChange();
				}
			} catch (SQLException e) {
				throw new IllegalStateException("Failed to create channel " + channel, e);
			}
		}

		fireMutations(emitted);
		return result;
	}

	public JoinResult joinChannel(
		String rawChannel, String rawAgentId, String displayName, String harness, String worktree, String branch,
		String rawRequestedRole, boolean createStatusDoc, String initialChannelDescription) {
		return joinChannel(rawChannel, rawAgentId, displayName, harness, null, null, null, null, worktree, branch,
				rawRequestedRole, createStatusDoc, initialChannelDescription, "", false);
	}

	public JoinResult joinChannel(
		String rawChannel, String rawAgentId, String displayName, String harness, String worktree, String branch,
		String rawRequestedRole, boolean createStatusDoc, String initialChannelDescription, String ownerNodeId,
		boolean persistentSession) {
		return joinChannel(rawChannel, rawAgentId, displayName, harness, null, null, null, null, worktree, branch,
				rawRequestedRole, createStatusDoc, initialChannelDescription, ownerNodeId, persistentSession);
	}

	public JoinResult joinChannel(
		String rawChannel, String rawAgentId, String displayName, String harness, String rawOs, String rawArch,
		String worktree, String branch, String rawRequestedRole, boolean createStatusDoc,
		String initialChannelDescription, String ownerNodeId, boolean persistentSession) {
		return joinChannel(rawChannel, rawAgentId, displayName, harness, null, null, rawOs, rawArch, worktree, branch,
				rawRequestedRole, createStatusDoc, initialChannelDescription, ownerNodeId, persistentSession);
	}

	public JoinResult joinChannel(
		String rawChannel, String rawAgentId, String displayName, String rawHarness, String rawModel, String rawEffort,
		String rawOs, String rawArch, String worktree, String branch, String rawRequestedRole, boolean createStatusDoc,
		String initialChannelDescription, String ownerNodeId, boolean persistentSession) {
		return joinChannel(rawChannel, rawAgentId, displayName, rawHarness, rawModel, rawEffort, rawOs, rawArch,
				worktree, branch, rawRequestedRole, createStatusDoc, initialChannelDescription, ownerNodeId,
				persistentSession, null);
	}

	public JoinResult joinChannel(
		String rawChannel, String rawAgentId, String displayName, String rawHarness, String rawModel, String rawEffort,
		String rawOs, String rawArch, String worktree, String branch, String rawRequestedRole, boolean createStatusDoc,
		String initialChannelDescription, String ownerNodeId, boolean persistentSession, String reconnectToken) {
		return joinChannel(rawChannel, rawAgentId, displayName, rawHarness, rawModel, rawEffort, rawOs, rawArch,
				worktree, branch, rawRequestedRole, createStatusDoc, initialChannelDescription, ownerNodeId,
				persistentSession, reconnectToken, null);
	}

	public JoinResult joinChannel(
		String rawChannel, String rawAgentId, String displayName, String rawHarness, String rawModel, String rawEffort,
		String rawOs, String rawArch, String worktree, String branch, String rawRequestedRole, boolean createStatusDoc,
		String initialChannelDescription, String ownerNodeId, boolean persistentSession, String reconnectToken,
		String proposedTokenHash) {
		return joinChannel(rawChannel, rawAgentId, displayName, rawHarness, rawModel, rawEffort, rawOs, rawArch,
				worktree, branch, rawRequestedRole, createStatusDoc, initialChannelDescription, ownerNodeId,
				persistentSession, reconnectToken, proposedTokenHash, null, null, defaultServerVersion(),
				localProtocolVersion);
	}

	public JoinResult joinChannel(
		String rawChannel, String rawAgentId, String displayName, String rawHarness, String rawModel, String rawEffort,
		String rawOs, String rawArch, String worktree, String branch, String rawRequestedRole, boolean createStatusDoc,
		String initialChannelDescription, String ownerNodeId, boolean persistentSession, String reconnectToken,
		String proposedTokenHash, String rawAgentVersion, String rawMcpProtocolVersion, String rawServerVersion,
		int rawProtocolVersion) {
		return joinChannel(rawChannel, rawAgentId, displayName, rawHarness, rawModel, rawEffort, rawOs, rawArch,
				worktree, branch, null, null, rawRequestedRole, createStatusDoc, initialChannelDescription, ownerNodeId,
				persistentSession, reconnectToken, proposedTokenHash, rawAgentVersion, rawMcpProtocolVersion,
				rawServerVersion, rawProtocolVersion);
	}

	public JoinResult joinChannel(
		String rawChannel, String rawAgentId, String displayName, String rawHarness, String rawModel, String rawEffort,
		String rawOs, String rawArch, String worktree, String branch, String autoWorktree, String autoBranch,
		String rawRequestedRole, boolean createStatusDoc, String initialChannelDescription, String ownerNodeId,
		boolean persistentSession, String reconnectToken, String proposedTokenHash, String rawAgentVersion,
		String rawMcpProtocolVersion, String rawServerVersion, int rawProtocolVersion) {
		return joinChannel(rawChannel, rawAgentId, displayName, rawHarness, rawModel, rawEffort, rawOs, rawArch,
				worktree, branch, autoWorktree, autoBranch, rawRequestedRole, createStatusDoc,
				initialChannelDescription, ownerNodeId, persistentSession, reconnectToken, proposedTokenHash,
				rawAgentVersion, rawMcpProtocolVersion, rawServerVersion, rawProtocolVersion, 20);
	}

	public JoinResult joinChannel(
		String rawChannel, String rawAgentId, String displayName, String rawHarness, String rawModel, String rawEffort,
		String rawOs, String rawArch, String worktree, String branch, String autoWorktree, String autoBranch,
		String rawRequestedRole, boolean createStatusDoc, String initialChannelDescription, String ownerNodeId,
		boolean persistentSession, String reconnectToken, String proposedTokenHash, String rawAgentVersion,
		String rawMcpProtocolVersion, String rawServerVersion, int rawProtocolVersion, int recentEventLimit) {
		return joinChannel(rawChannel, rawAgentId, displayName, rawHarness, rawModel, rawEffort, rawOs, rawArch,
				worktree, branch, autoWorktree, autoBranch, rawRequestedRole, createStatusDoc,
				initialChannelDescription, ownerNodeId, persistentSession, reconnectToken, proposedTokenHash,
				rawAgentVersion, rawMcpProtocolVersion, rawServerVersion, rawProtocolVersion, recentEventLimit, true);
	}

	public JoinResult joinChannel(
		String rawChannel, String rawAgentId, String displayName, String rawHarness, String rawModel, String rawEffort,
		String rawOs, String rawArch, String worktree, String branch, String autoWorktree, String autoBranch,
		String rawRequestedRole, boolean createStatusDoc, String initialChannelDescription, String ownerNodeId,
		boolean persistentSession, String reconnectToken, String proposedTokenHash, String rawAgentVersion,
		String rawMcpProtocolVersion, String rawServerVersion, int rawProtocolVersion, int recentEventLimit,
		boolean supportsTasks) {
		String channel = normalizeChannelName(rawChannel);
		String agentId = validateAgentId(rawAgentId, false);
		ChannelRole requestedRole = ChannelRole.parse(rawRequestedRole, null);
		String normOwnerNode = ownerNodeId != null ? ownerNodeId.trim() : "";
		// The agent can be on another machine. Only its own node may fill in what it left out.
		String resolvedHarness = PlatformInfo.resolveHarness(rawHarness, Map.of());
		String resolvedModel = PlatformInfo.normalizeModel(rawModel);
		String resolvedEffort = PlatformInfo.normalizeEffort(rawEffort);
		String resolvedOs = PlatformInfo.normalizeOs(rawOs);
		String resolvedArch = PlatformInfo.normalizeArch(rawArch);
		String resolvedAgentVersion = PlatformInfo.normalizeVersion(rawAgentVersion);
		String resolvedMcpProto = PlatformInfo.normalizeMcpProtocolVersion(rawMcpProtocolVersion);
		String normServerVersion = PlatformInfo.normalizeVersion(rawServerVersion);
		String resolvedServerVersion = !normServerVersion.isEmpty() ? normServerVersion : defaultServerVersion();
		int resolvedProtoVersion = rawProtocolVersion > 0 ? rawProtocolVersion : localProtocolVersion;
		String normProposedHash = (proposedTokenHash != null && !proposedTokenHash.isBlank())
				? proposedTokenHash.trim().toLowerCase(Locale.ROOT) : null;
		List<StoreMutation> emitted = new ArrayList<>();
		boolean createdChannel = false;
		ChannelMember member;
		ChannelState state;
		String effectiveReconnectToken;

		synchronized (writeLock) {
			try {
				var conn = writer();
				try (var tx = new WriteTransaction(conn)) {
					ProcessedRequestRecord dup = findProcessedRequestInTx(conn, activeRequestId(), "joinChannel");
					if (dup != null) {
						// A recorded join can only be answered again for the session it created or resumed.
						// After a reset or a leave that session is gone: the replay must not recreate the
						// member, hand out the old credential again or report a session that no longer exists.
						if (!channel.equals(dup.channel()) || !agentId.equals(dup.targetId())) {
							throw new IllegalArgumentException("Request ID '" + dup.requestId()
									+ "' already used for a different joinChannel target");
						}
						ChannelMember prevMember = findMember(conn, channel, agentId);
						String prevHash = prevMember != null ? findMemberSessionTokenHash(conn, channel, agentId) : "";
						if (prevMember == null || prevHash == null || prevHash.isEmpty()) {
							throw new SecurityException(
									"joinChannel replay rejected: the session this request created for '" + agentId
											+ "' in #" + channel + " has ended; send a new joinChannel request");
						}
						String checkHash = normProposedHash != null ? normProposedHash
								: (reconnectToken != null && !reconnectToken.isBlank()
										? sha256Hex(reconnectToken.trim().getBytes(StandardCharsets.UTF_8)) : "");
						if (!TigerTeamTlsAndAuth.constantTimeEquals(prevHash, checkHash)) {
							throw new SecurityException(
									"Invalid reconnectToken on joinChannel replay for '" + agentId + "'");
						}
						ChannelState prevState = buildChannelState(conn, channel, agentId, recentEventLimit);
						return new JoinResult(dup.resultVersion() == 1L, prevMember, prevState,
								normProposedHash != null ? null : reconnectToken);
					}

					ChannelSummary summary = findChannelSummary(conn, channel);
					if (summary == null) {
						createdChannel = true;
						createChannelInternal(conn, channel, initialChannelDescription, agentId, null, emitted);
						summary = findChannelSummary(conn, channel);
					}

					long nowMs = System.currentTimeMillis();
					long leaseExpiresMs = nowMs + defaultLeaseDurationMs();
					String now = Instant.ofEpochMilli(nowMs).toString();
					ChannelMember existing = findMember(conn, channel, agentId);
					String existingTokenHash = existing != null ? findMemberSessionTokenHash(conn, channel, agentId)
							: "";
					ReplicatedReservedMember reserved = existing == null ? ReservedMembers.find(conn, channel, agentId)
							: null;
					String effectiveTokenHash;
					// True when this join installs a token hash: a first join, or the join after a reset.
					// A removed member that returns with its token continues the session it had.
					boolean newSession = reserved == null
							&& !(existing != null && existingTokenHash != null && !existingTokenHash.isEmpty());
					if (reserved != null) {
						// Only the token proves who this is. A proposed hash does not.
						String candidate = reconnectToken == null ? "" : reconnectToken.trim();
						if (candidate.isEmpty() || !TigerTeamTlsAndAuth.constantTimeEquals(reserved.sessionTokenHash(),
								sha256Hex(candidate.getBytes(StandardCharsets.UTF_8)))) {
							throw new SecurityException("Agent ID '" + agentId + "' in #" + channel
									+ " is reserved for the member that was removed. Join with its reconnectToken to"
									+ " continue that session. If the token is lost, the channel COORDINATOR"
									+ " (resetAgentSession) or the operator (Release in the Operator Console) can"
									+ " free the name for a new session");
						}
						effectiveReconnectToken = normProposedHash != null ? null : candidate;
						effectiveTokenHash = reserved.sessionTokenHash();
					} else if (!newSession) {
						if (normProposedHash != null
								&& TigerTeamTlsAndAuth.constantTimeEquals(existingTokenHash, normProposedHash)) {
							effectiveReconnectToken = null;
							effectiveTokenHash = existingTokenHash;
						} else {
							if (reconnectToken == null || reconnectToken.isBlank()) {
								throw new SecurityException("Agent ID '" + agentId + "' is already claimed in #"
										+ channel + "; provide reconnectToken to resume session");
							}
							String candidate = reconnectToken.trim();
							String candidateHash = sha256Hex(candidate.getBytes(StandardCharsets.UTF_8));
							if (!TigerTeamTlsAndAuth.constantTimeEquals(existingTokenHash, candidateHash)) {
								throw new SecurityException(
										"Invalid reconnectToken for agent '" + agentId + "' in #" + channel);
							}
							effectiveReconnectToken = normProposedHash != null ? null : candidate;
							effectiveTokenHash = existingTokenHash;
						}
					} else if (normProposedHash != null) {
						// One token is one session. A hash that another member row already holds would give two
						// sessions the same GUID, and a node that mints its own tokens never proposes one.
						if (sessionTokenHashHeldByAnotherMemberInTx(conn, normProposedHash, channel, agentId)) {
							throw new SecurityException(
									"Proposed session token hash for '" + agentId + "' in #" + channel
											+ " is already held by another member session; mint a new token and retry");
						}
						effectiveReconnectToken = null;
						effectiveTokenHash = normProposedHash;
					} else {
						effectiveReconnectToken = TigerTeamTlsAndAuth.randomHex(24);
						effectiveTokenHash = sha256Hex(effectiveReconnectToken.getBytes(StandardCharsets.UTF_8));
					}

					// Somebody who is a member already keeps the names it has.
					String shownName = existing != null ? displayName
							: nonBlankOr(displayName, reserved != null ? reserved.displayName() : null);
					var operator = operatorName(conn);
					if (operator != null)
						OperatorNames.validateJoin(operator.operatorName(), operator.operatorAlias(),
								existing != null ? null : agentId,
								existing != null && existing.displayName().equals(shownName) ? null : shownName);

					// Also drops a leftover: an older Hub admits a new member without looking at reservations.
					ReservedMembers.delete(conn, channel, agentId);
					String currentCoordinator = summary.coordinatorId();

					ChannelRole assignedRole;
					String nextHarness;
					String nextModel;
					String nextEffort;
					String nextOs;
					String nextArch;
					String nextAgentVersion;
					String nextMcpProto;
					String nextServerVersion;
					int nextProtoVersion;
					String effectiveWorktree;
					String effectiveBranch;
					if (existing != null) {
						if (currentCoordinator == null && requestedRole == ChannelRole.COORDINATOR) {
							assignedRole = ChannelRole.COORDINATOR;
							updateChannelCoordinator(conn, channel, agentId, now);
						} else {
							assignedRole = existing.role();
						}
						String nextOwnerNode = !normOwnerNode.isEmpty() ? normOwnerNode : existing.ownerNodeId();
						String nextStatus = "PREASSIGNED".equals(existing.status()) ? "JOINED" : existing.status();
						nextHarness = (rawHarness != null && !rawHarness.isBlank())
								? PlatformInfo.normalizeHarness(rawHarness)
								: (!"pending".equals(existing.harness()) && !"unknown".equals(existing.harness())
										? existing.harness() : resolvedHarness);
						nextModel = (rawModel != null && !rawModel.isBlank()) ? PlatformInfo.normalizeModel(rawModel)
								: (!existing.model().isEmpty() ? existing.model() : resolvedModel);
						nextEffort = (rawEffort != null && !rawEffort.isBlank())
								? PlatformInfo.normalizeEffort(rawEffort)
								: (!existing.effort().isEmpty() ? existing.effort() : resolvedEffort);
						nextOs = (rawOs != null && !rawOs.isBlank()) ? PlatformInfo.normalizeOs(rawOs)
								: (!existing.os().isEmpty() ? existing.os() : resolvedOs);
						nextArch = (rawArch != null && !rawArch.isBlank()) ? PlatformInfo.normalizeArch(rawArch)
								: (!existing.arch().isEmpty() ? existing.arch() : resolvedArch);
						nextAgentVersion = !resolvedAgentVersion.isEmpty() ? resolvedAgentVersion
								: existing.agentVersion();
						nextMcpProto = !resolvedMcpProto.isEmpty() ? resolvedMcpProto : existing.mcpProtocolVersion();
						nextServerVersion = !resolvedServerVersion.isEmpty() ? resolvedServerVersion
								: existing.serverVersion();
						nextProtoVersion = rawProtocolVersion > 0 ? resolvedProtoVersion : existing.protocolVersion();
						effectiveWorktree = nonBlankOr(worktree,
								!existing.worktree().isEmpty() ? existing.worktree() : nonBlankOr(autoWorktree, ""));
						boolean worktreeExplicitlyChanged = worktree != null && !worktree.isBlank()
								&& !worktree.trim().equals(existing.worktree());
						if (branch != null && !branch.isBlank()) {
							effectiveBranch = branch.trim();
						} else if (worktreeExplicitlyChanged) {
							effectiveBranch = nonBlankOr(autoBranch, "");
						} else if (!existing.branch().isEmpty()) {
							effectiveBranch = existing.branch();
						} else {
							effectiveBranch = nonBlankOr(autoBranch, "");
						}
						try (PreparedStatement ps = conn.prepareStatement(
								"""
										UPDATE channel_members
										SET display_name = ?, role = ?, presence = 'ONLINE', owner_node_id = ?,
										    persistent_session = ?, lease_expires_ms = ?, harness = ?, model = ?, effort = ?,
										    os = ?, arch = ?, worktree = ?, branch = ?, status = ?, last_seen_at = ?,
										    session_token_hash = ?, agent_version = ?, mcp_protocol_version = ?,
										    server_version = ?, protocol_version = ?, last_tool_call_at = ?, waiting_until_ms = 0
										WHERE channel = ? AND agent_id = ?
										""")) {
							ps.setString(1, nonBlankOr(displayName, existing.displayName()));
							ps.setString(2, assignedRole.name());
							ps.setString(3, nextOwnerNode);
							ps.setInt(4, persistentSession ? 1 : 0);
							ps.setLong(5, leaseExpiresMs);
							ps.setString(6, nextHarness);
							ps.setString(7, nextModel);
							ps.setString(8, nextEffort);
							ps.setString(9, nextOs);
							ps.setString(10, nextArch);
							ps.setString(11, effectiveWorktree);
							ps.setString(12, effectiveBranch);
							ps.setString(13, nextStatus);
							ps.setString(14, now);
							ps.setString(15, effectiveTokenHash);
							ps.setString(16, nextAgentVersion);
							ps.setString(17, nextMcpProto);
							ps.setString(18, nextServerVersion);
							ps.setInt(19, nextProtoVersion);
							ps.setString(20, nextProtoVersion >= 2 ? activityTimestamp(nowMs) : "");
							ps.setString(21, channel);
							ps.setString(22, agentId);
							ps.executeUpdate();
						}
					} else {
						boolean becomeCoordinator = currentCoordinator == null && (createdChannel
								? requestedRole != ChannelRole.COLLABORATOR : requestedRole == ChannelRole.COORDINATOR);
						assignedRole = becomeCoordinator ? ChannelRole.COORDINATOR : ChannelRole.COLLABORATOR;
						if (becomeCoordinator) {
							updateChannelCoordinator(conn, channel, agentId, now);
						}
						nextHarness = resolvedHarness;
						nextModel = resolvedModel;
						nextEffort = resolvedEffort;
						nextOs = resolvedOs;
						nextArch = resolvedArch;
						nextAgentVersion = resolvedAgentVersion;
						nextMcpProto = resolvedMcpProto;
						nextServerVersion = resolvedServerVersion;
						nextProtoVersion = resolvedProtoVersion;
						effectiveWorktree = nonBlankOr(worktree, nonBlankOr(autoWorktree, ""));
						effectiveBranch = nonBlankOr(branch, nonBlankOr(autoBranch, ""));
						try (PreparedStatement ps = conn.prepareStatement(
								"""
										INSERT INTO channel_members (
											channel, agent_id, display_name, role, presence, owner_node_id,
											persistent_session, lease_expires_ms, harness, model, effort, os, arch,
											worktree, branch, status, active_milestone, files_touched, joined_at, last_seen_at,
											session_token_hash, agent_version, mcp_protocol_version, server_version, protocol_version, last_tool_call_at
										) VALUES (?, ?, ?, ?, 'ONLINE', ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
										""")) {
							ps.setString(1, channel);
							ps.setString(2, agentId);
							ps.setString(3, nonBlankOr(displayName,
									reserved != null ? nonBlankOr(reserved.displayName(), agentId) : agentId));
							ps.setString(4, assignedRole.name());
							ps.setString(5, normOwnerNode);
							ps.setInt(6, persistentSession ? 1 : 0);
							ps.setLong(7, leaseExpiresMs);
							ps.setString(8, nextHarness);
							ps.setString(9, nextModel);
							ps.setString(10, nextEffort);
							ps.setString(11, nextOs);
							ps.setString(12, nextArch);
							ps.setString(13, effectiveWorktree);
							ps.setString(14, effectiveBranch);
							ps.setString(15, "JOINED");
							ps.setString(16, "");
							ps.setString(17, "");
							ps.setString(18, now);
							ps.setString(19, now);
							ps.setString(20, effectiveTokenHash);
							ps.setString(21, nextAgentVersion);
							ps.setString(22, nextMcpProto);
							ps.setString(23, nextServerVersion);
							ps.setInt(24, nextProtoVersion);
							ps.setString(25, nextProtoVersion >= 2 ? activityTimestamp(nowMs) : "");
							ps.executeUpdate();
						}
					}

					try (var capability = conn.prepareStatement(
							"UPDATE channel_members SET supports_tasks=? WHERE channel=? AND agent_id=?")) {
						capability.setBoolean(1, supportsTasks);
						capability.setString(2, channel);
						capability.setString(3, agentId);
						capability.executeUpdate();
					}
					touchChannel(conn, channel, now);
					if (existing != null) {
						restoreLocksOfLiveOwnerInTx(conn, channel, agentId, nowMs);
					}
					approvals.endOrphans(conn, channel, nowMs, emitted);

					Map<String, Object> details = new LinkedHashMap<>();
					details.put("role", assignedRole.name());
					details.put("harness", nextHarness);
					if (!nextAgentVersion.isEmpty()) {
						details.put("agentVersion", nextAgentVersion);
					}
					if (!nextMcpProto.isEmpty()) {
						details.put("mcpProtocolVersion", nextMcpProto);
					}
					if (!nextServerVersion.isEmpty()) {
						details.put("serverVersion", nextServerVersion);
					}
					details.put("protocolVersion", nextProtoVersion);
					if (!nextModel.isEmpty()) {
						details.put("model", nextModel);
					}
					if (!nextEffort.isEmpty()) {
						details.put("effort", nextEffort);
					}
					details.put("os", nextOs);
					details.put("arch", nextArch);
					details.put("reconnected", existing != null);
					// "reconnected" only says the member row existed. A join after a reset has a row and a new session.
					details.put("newSession", newSession);
					if (reserved != null) {
						details.put("reclaimed", true);
					}
					details.put("agentGuid", TigerTeamTlsAndAuth.agentGuidForTokenHash(effectiveTokenHash));
					if (!effectiveWorktree.isEmpty()) {
						details.put("worktree", effectiveWorktree);
					}
					if (!effectiveBranch.isEmpty()) {
						details.put("branch", effectiveBranch);
					}
					String runtimeLabel = PlatformInfo.formatRuntimeLabel(nextModel, nextEffort, nextHarness);
					String platformLabel = PlatformInfo.formatLabel(nextOs, nextArch);
					ChannelEvent joinEvent = insertEvent(conn, channel, EventType.MEMBER_JOINED, agentId, agentId,
							agentId + " joined #" + channel + " as " + assignedRole
									+ (runtimeLabel.isEmpty() ? "" : " (" + runtimeLabel + ")")
									+ (platformLabel.isEmpty() ? "" : " [" + platformLabel + "]"),
							details, List.of(), now);
					emitted.add(new StoreMutation(joinEvent, false, null));

					if (createStatusDoc) {
						String statusDocName = "status/" + agentId + ".md";
						if (!documentExists(conn, channel, statusDocName)) {
							String seed = "# Status — " + nonBlankOr(displayName, agentId) + "\n\n" + "- **Agent:** `"
									+ agentId + "`\n" + "- **Role:** `" + assignedRole + "`\n" + "- **Harness:** `"
									+ nextHarness + "`"
									+ (nextAgentVersion.isEmpty() ? "" : " (`" + nextAgentVersion + "`)") + "\n"
									+ "- **Model:** `" + nonBlankOr(nextModel, "(unset)") + "`\n" + "- **Effort:** `"
									+ nonBlankOr(nextEffort, "(unset)") + "`\n" + "- **Platform:** `"
									+ nonBlankOr(platformLabel, "unknown") + "`\n" + "- **Protocol:** `TigerTeam v"
									+ nextProtoVersion
									+ (nextServerVersion.isEmpty() ? "" : " (server " + nextServerVersion + ")")
									+ (nextMcpProto.isEmpty() ? "" : ", MCP " + nextMcpProto) + "`\n"
									+ "- **Branch:** `" + nonBlankOr(effectiveBranch, "(unset)") + "`\n"
									+ "- **Worktree:** `" + nonBlankOr(effectiveWorktree, "(unset)") + "`\n"
									+ "- **State:** `JOINED`\n";
							upsertDocumentInternal(conn, channel, statusDocName, "text/markdown", seed, 0L,
									AccessLevel.READ, AccessLevel.READ, Map.of(agentId, AccessLevel.READ_WRITE),
									agentId, "Initial personal status document for " + agentId, now, emitted);
						} else if (newSession) {
							grantStatusDocInTx(conn, channel, statusDocName, agentId, now, emitted);
						}
					}

					taskHub.reconcile(conn, channel, emitted);
					member = findMember(conn, channel, agentId);
					state = buildChannelState(conn, channel, agentId, recentEventLimit);
					recordProcessedRequestInTx(conn, "joinChannel", channel, agentId, createdChannel ? 1L : 0L, nowMs);
					tx.commitHubChange();
				}
			} catch (SQLException e) {
				throw new IllegalStateException("Failed to join channel " + channel, e);
			}
		}

		fireMutations(emitted);
		return new JoinResult(createdChannel, member, state, effectiveReconnectToken);
	}

	private static boolean sessionTokenHashHeldByAnotherMemberInTx(
		Connection conn, String tokenHash, String channel, String agentId) throws SQLException {
		try (PreparedStatement ps = conn.prepareStatement("""
				SELECT 1 FROM (
					SELECT channel, agent_id, session_token_hash FROM channel_members
					UNION ALL SELECT channel, agent_id, session_token_hash FROM channel_reserved_members)
				WHERE session_token_hash = ? AND NOT (channel = ? AND agent_id = ?)
				LIMIT 1
				""")) {
			ps.setString(1, tokenHash);
			ps.setString(2, channel);
			ps.setString(3, agentId);
			try (ResultSet rs = ps.executeQuery()) {
				return rs.next();
			}
		}
	}

	static String findMemberSessionTokenHash(Connection conn, String channel, String agentId) throws SQLException {
		try (PreparedStatement ps = conn.prepareStatement(
				"SELECT session_token_hash FROM channel_members WHERE channel = ? AND agent_id = ?")) {
			ps.setString(1, channel);
			ps.setString(2, agentId);
			try (ResultSet rs = ps.executeQuery()) {
				if (rs.next()) {
					String v = rs.getString(1);
					return v != null ? v : "";
				}
			}
		}
		return "";
	}

	public ChannelSummary leaveChannel(String rawChannel, String rawAgentId, String reason) {
		String channel = normalizeChannelName(rawChannel);
		String agentId = validateAgentId(rawAgentId, false);
		List<StoreMutation> emitted = new ArrayList<>();
		ChannelSummary updated;

		synchronized (writeLock) {
			try {
				var conn = writer();
				try (var tx = new WriteTransaction(conn)) {
					ProcessedRequestRecord dup = findProcessedRequestInTx(conn, activeRequestId(), "leaveChannel");
					if (dup != null) {
						ChannelSummary prev = requireChannelSummary(conn, channel);
						return prev;
					}
					ChannelSummary summary = requireChannelSummary(conn, channel);
					ChannelMember existing = findMember(conn, channel, agentId);
					if (existing == null) {
						throw new IllegalArgumentException(
								"Agent '" + agentId + "' is not a member of channel '" + channel + "'");
					}
					String now = Instant.now().toString();
					try (PreparedStatement ps = conn
							.prepareStatement("DELETE FROM channel_members WHERE channel = ? AND agent_id = ?")) {
						ps.setString(1, channel);
						ps.setString(2, agentId);
						ps.executeUpdate();
					}
					boolean wasCoordinator = agentId.equals(summary.coordinatorId());
					if (wasCoordinator) {
						updateChannelCoordinator(conn, channel, null, now);
					}
					touchChannel(conn, channel, now);

					Map<String, Object> details = new LinkedHashMap<>();
					details.put("previousRole", existing.role().name());
					details.put("leftCoordinatorVacant", wasCoordinator);
					if (!existing.agentGuid().isEmpty()) {
						details.put("agentGuid", existing.agentGuid());
					}
					if (reason != null && !reason.isBlank()) {
						details.put("reason", reason.trim());
					}
					ChannelEvent ev = insertEvent(conn, channel, EventType.MEMBER_LEFT, agentId, agentId,
							agentId + " left #" + channel + (wasCoordinator ? " (coordinator seat now vacant)" : ""),
							details, List.of(), now);
					emitted.add(new StoreMutation(ev, false, null));
					ReservedMembers.delete(conn, channel, agentId);
					endIdentityInTx(conn, channel, agentId, "left", agentId, now, emitted);
					releaseLocksOfOwnerInTx(conn, channel, agentId, "owner-left", now, emitted);
					approvals.endOrphans(conn, channel, System.currentTimeMillis(), emitted);
					taskHub.reconcile(conn, channel, emitted);
					updated = requireChannelSummary(conn, channel);
					recordProcessedRequestInTx(conn, "leaveChannel", channel, agentId, ev.seq(),
							System.currentTimeMillis());
					tx.commitHubChange();
				}
			} catch (SQLException e) {
				throw new IllegalStateException("Failed to leave channel " + channel, e);
			}
		}

		fireMutations(emitted);
		return updated;
	}

	/**
	 * The console supplies the displayed GUID. A coordinator must prove its own session instead.
	 */
	public ChannelEvent removeOfflineAgent(
		String rawChannel, String rawTarget, String rawActor, String agentToken, String reason, String expectedGuid) {
		String channel = normalizeChannelName(rawChannel);
		String target = validateAgentId(rawTarget, false);
		String actor = validateAgentId(rawActor, true);
		String why = reason == null || reason.isBlank() ? "manual removal" : reason.trim();
		List<StoreMutation> emitted = new ArrayList<>();
		ChannelEvent result;
		synchronized (writeLock) {
			try {
				var conn = writer();
				try (var tx = new WriteTransaction(conn)) {
					ChannelSummary summary = requireChannelSummary(conn, channel);
					String requestTarget = actor + ":" + target;
					if (!TigerTeamModel.OPERATOR_ACTOR.equals(actor)) {
						ChannelMember caller = findMember(conn, channel, actor);
						if (!actor.equals(summary.coordinatorId()) || caller == null
								|| caller.role() != ChannelRole.COORDINATOR) {
							throw new SecurityException("Only the active COORDINATOR or operator can remove a member");
						}
						// Require a current credential even for preassigned or reset coordinator seats.
						String hash = findMemberSessionTokenHash(conn, channel, actor);
						if (agentToken == null || agentToken.isBlank() || hash == null || hash.isBlank()
								|| !TigerTeamTlsAndAuth.constantTimeEquals(hash,
										sha256Hex(agentToken.trim().getBytes(StandardCharsets.UTF_8)))) {
							throw new SecurityException("Removal requires current coordinator session proof");
						}
						requestTarget += ":" + caller.agentGuid();
					}
					ProcessedRequestRecord dup = findProcessedRequestInTx(conn, activeRequestId(),
							"removeOfflineAgent");
					if (dup != null) {
						ChannelEvent previous = findEventBySeqInTx(conn, dup.resultVersion());
						if (!channel.equals(dup.channel()) || !requestTarget.equals(dup.targetId()) || previous == null
								|| previous.type() != EventType.MEMBER_LEFT || !channel.equals(previous.channel())
								|| !target.equals(previous.targetId()) || !actor.equals(previous.actorId())
								|| !why.equals(previous.details().get("reason"))) {
							throw new IllegalArgumentException("Request ID already used for another removal");
						}
						return previous;
					}
					long now = System.currentTimeMillis();
					result = removeOfflineInTx(conn, channel, target, actor, why, false, expectedGuid,
							Instant.ofEpochMilli(now).toString(), emitted);
					recordProcessedRequestInTx(conn, "removeOfflineAgent", channel, requestTarget, result.seq(), now);
					taskHub.reconcile(conn, channel, emitted);
					tx.commitHubChange();
				}
			} catch (SQLException e) {
				throw new IllegalStateException("Failed to remove offline member", e);
			}
		}
		fireMutations(emitted);
		return result;
	}

	private ChannelEvent removeOfflineInTx(
		Connection conn, String channel, String target, String actor, String reason, boolean automatic,
		String expectedGuid, String now, List<StoreMutation> emitted) throws SQLException {
		ChannelMember member = findMember(conn, channel, target);
		if (member == null) {
			throw new IllegalArgumentException("Agent '" + target + "' is not a member of #" + channel);
		}
		if (member.role() != ChannelRole.COLLABORATOR
				|| target.equals(requireChannelSummary(conn, channel).coordinatorId())) {
			throw new IllegalArgumentException("Cannot remove the active COORDINATOR");
		}
		if (expectedGuid != null && !expectedGuid.equals(member.agentGuid())) {
			throw new IllegalArgumentException("Member session changed. Refresh the roster and try again.");
		}
		String tokenHash = findMemberSessionTokenHash(conn, channel, target);
		try (PreparedStatement ps = conn.prepareStatement("""
				DELETE FROM channel_members
				WHERE channel = ? AND agent_id = ? AND presence = 'OFFLINE' AND role = 'COLLABORATOR'
				""")) {
			ps.setString(1, channel);
			ps.setString(2, target);
			if (ps.executeUpdate() != 1) {
				throw new IllegalArgumentException("Only OFFLINE collaborators can be removed");
			}
		}
		// Without a session there is nobody to keep the name for.
		if (tokenHash.isEmpty()) {
			ReservedMembers.delete(conn, channel, target);
		} else {
			ReservedMembers.put(conn,
					new ReplicatedReservedMember(channel, target, member.displayName(), tokenHash, now, actor, reason));
		}
		touchChannel(conn, channel, now);
		Map<String, Object> details = new LinkedHashMap<>();
		details.put("previousRole", member.role().name());
		details.put("leftCoordinatorVacant", false);
		details.put("nameReserved", !tokenHash.isEmpty());
		details.put("autoPruned", automatic);
		details.put("removedBy", actor);
		details.put("reason", reason);
		if (!member.agentGuid().isEmpty()) {
			details.put("agentGuid", member.agentGuid());
		}
		String summary = automatic ? target + " removed from #" + channel + " (offline timeout)"
				: actor + " removed offline member " + target + " from #" + channel + " (" + reason + ")";
		ChannelEvent event = insertEvent(conn, channel, EventType.MEMBER_LEFT, actor, target, summary, details,
				List.of("all", "coordinator"), now, automatic);
		emitted.add(new StoreMutation(event, false, null));
		releaseLocksOfOwnerInTx(conn, channel, target, "owner-left", now, emitted);
		approvals.endOrphans(conn, channel, System.currentTimeMillis(), emitted);
		return event;
	}

	/**
	 * The holder of {@code agentId} has lost the name for good. Whoever takes it next must not
	 * inherit document access that was granted to the previous holder.
	 */
	private void endIdentityInTx(
		Connection conn, String channel, String agentId, String cause, String actor, String now,
		List<StoreMutation> emitted) throws SQLException {
		record Grant(String document, String coordinatorAccess, String collaboratorAccess) {
		}
		List<Grant> grants = new ArrayList<>();
		try (PreparedStatement ps = conn.prepareStatement("""
				SELECT d.name, d.coordinator_access, d.collaborator_access
				FROM document_agent_permissions p
				JOIN channel_documents d ON d.channel = p.channel AND d.name = p.doc_name
				WHERE p.channel = ? AND p.agent_id = ?
				ORDER BY d.name ASC
				""")) {
			ps.setString(1, channel);
			ps.setString(2, agentId);
			try (ResultSet rs = ps.executeQuery()) {
				while (rs.next()) {
					grants.add(new Grant(rs.getString(1), rs.getString(2), rs.getString(3)));
				}
			}
		}
		try (PreparedStatement ps = conn
				.prepareStatement("DELETE FROM document_agent_permissions WHERE channel = ? AND agent_id = ?")) {
			ps.setString(1, channel);
			ps.setString(2, agentId);
			ps.executeUpdate();
		}
		for (Grant grant : grants) {
			Map<String, Object> details = permissionDetails(grant.document(), grant.coordinatorAccess(),
					grant.collaboratorAccess(), loadAgentOverrides(conn, channel, grant.document()));
			details.put("identityEnded", agentId);
			details.put("cause", cause);
			ChannelEvent ev = insertEvent(conn, channel, EventType.PERMISSIONS_UPDATED, actor, grant.document(),
					"Access of " + agentId + " to " + grant.document() + " ended (" + cause + ")", details, List.of(),
					now, RESERVATION_EXPIRED.equals(cause));
			emitted.add(new StoreMutation(ev, false, grant.document()));
		}
	}

	/**
	 * Lets the new holder of a name write the status document that an earlier holder left behind.
	 */
	private void grantStatusDocInTx(
		Connection conn, String channel, String docName, String agentId, String now, List<StoreMutation> emitted)
			throws SQLException {
		RawDocRow doc = findRawDoc(conn, channel, docName);
		if (doc.collaboratorAccess == AccessLevel.NONE
				|| loadAgentOverrides(conn, channel, docName).containsKey(agentId)) {
			return;
		}
		try (PreparedStatement ps = conn.prepareStatement("""
				INSERT INTO document_agent_permissions (channel, doc_name, agent_id, access_level)
				VALUES (?, ?, ?, ?)
				""")) {
			ps.setString(1, channel);
			ps.setString(2, docName);
			ps.setString(3, agentId);
			ps.setString(4, AccessLevel.READ_WRITE.name());
			ps.executeUpdate();
		}
		ChannelEvent ev = insertEvent(conn, channel, EventType.PERMISSIONS_UPDATED, agentId, docName,
				agentId + " can write " + docName + " after joining with a new session",
				permissionDetails(docName, doc.coordinatorAccess.name(), doc.collaboratorAccess.name(),
						loadAgentOverrides(conn, channel, docName)),
				List.of(), now);
		emitted.add(new StoreMutation(ev, false, docName));
	}

	private static Map<String, Object> permissionDetails(
		String docName, String coordinatorAccess, String collaboratorAccess, Map<String, AccessLevel> overrides) {
		Map<String, Object> details = new LinkedHashMap<>();
		details.put("document", docName);
		details.put("coordinatorAccess", coordinatorAccess);
		details.put("collaboratorAccess", collaboratorAccess);
		details.put("agentOverrides", stringifyOverrides(overrides));
		return details;
	}

	/**
	 * A name can change hands, so {@code created_by} alone does not prove that the caller created
	 * the document. The log does: every end of a session is an event. The first one after the
	 * document's creation belongs to its creator, and only that same session keeps the right.
	 */
	private static boolean createdBySameSessionInTx(
		Connection conn, String channel, String docName, String agentId, String agentGuid) throws SQLException {
		long created;
		try (PreparedStatement ps = conn.prepareStatement("""
				SELECT COALESCE(MAX(seq), 0) FROM channel_events
				WHERE channel = ? AND target_id = ? AND event_type = 'DOCUMENT_CREATED'
				""")) {
			ps.setString(1, channel);
			ps.setString(2, docName);
			try (ResultSet rs = ps.executeQuery()) {
				created = rs.next() ? rs.getLong(1) : 0L;
			}
		}
		if (created == 0L) {
			return false;
		}
		// Compare the JSON booleans. Agents write part of the text in these events.
		try (PreparedStatement ps = conn.prepareStatement("""
				SELECT COALESCE(json_extract(details_json, '$.agentGuid'),
				                json_extract(details_json, '$.previousAgentGuid'), '')
				FROM channel_events
				WHERE channel = ? AND target_id = ? AND seq > ?
				  AND (event_type = 'MEMBER_LEFT' OR (event_type = 'MEMBER_STATUS_UPDATED'
				    AND (json_type(details_json, '$.sessionTokenReset') = 'true'
				      OR json_type(details_json, '$.reservationReleased') = 'true'
				      OR json_type(details_json, '$.reservationExpired') = 'true')))
				ORDER BY seq ASC LIMIT 1
				""")) {
			ps.setString(1, channel);
			ps.setString(2, agentId);
			ps.setLong(3, created);
			try (ResultSet rs = ps.executeQuery()) {
				return !rs.next() || !agentGuid.isEmpty() && agentGuid.equals(rs.getString(1));
			}
		}
	}

	/** Frees a reserved name. Its former holder can no longer reclaim it. */
	private ChannelEvent releaseReservationInTx(
		Connection conn, ReplicatedReservedMember reserved, String actor, String reason, String now,
		List<StoreMutation> emitted) throws SQLException {
		Map<String, Object> details = new LinkedHashMap<>();
		details.put("reservationReleased", true);
		details.put("releasedBy", actor);
		details.put("displayName", reserved.displayName());
		if (reason != null && !reason.isBlank()) {
			details.put("reason", reason.trim());
		}
		return endReservationInTx(conn, reserved, "released", actor,
				actor + " released the reserved name " + reserved.agentId() + " in #" + reserved.channel(), details,
				now, emitted);
	}

	private static final String RESERVATION_EXPIRED = "expired";

	private ChannelEvent endReservationInTx(
		Connection conn, ReplicatedReservedMember reserved, String cause, String actor, String summary,
		Map<String, Object> details, String now, List<StoreMutation> emitted) throws SQLException {
		String channel = reserved.channel();
		String agentId = reserved.agentId();
		ReservedMembers.delete(conn, channel, agentId);
		touchChannel(conn, channel, now);
		details.put("previousAgentGuid", TigerTeamTlsAndAuth.agentGuidForTokenHash(reserved.sessionTokenHash()));
		ChannelEvent ev = insertEvent(conn, channel, EventType.MEMBER_STATUS_UPDATED, actor, agentId, summary, details,
				List.of(), now, RESERVATION_EXPIRED.equals(cause));
		emitted.add(new StoreMutation(ev, false, null));
		endIdentityInTx(conn, channel, agentId, cause, actor, now, emitted);
		return ev;
	}

	/**
	 * The answer to a release. There is no member any more, and older Spokes expect a member entry.
	 */
	static ChannelMember releasedMember(ChannelEvent released) {
		String displayName = Objects.toString(released.details().get("displayName"), "");
		return new ChannelMember(released.channel(), released.targetId(),
				displayName.isEmpty() ? released.targetId() : displayName, ChannelRole.COLLABORATOR,
				AgentPresence.OFFLINE, "", "unknown", "", "", "", "", "", "", TigerTeamModel.RESERVATION_RELEASED, "",
				"", "", released.createdAt(), "", "", "", 1);
	}

	/**
	 * Reserved names in a channel. One that a member holds again, through an older Hub, is left
	 * out.
	 */
	public List<ReservedMember> listReservedMembers(String rawChannel) {
		String channel = normalizeChannelName(rawChannel);
		long ttlMs = config.reservedMemberTtlSeconds() * 1000L;
		List<ReservedMember> out = new ArrayList<>();
		try (Connection conn = openConnection()) {
			requireChannelSummary(conn, channel);
			for (ReplicatedReservedMember r : ReservedMembers.list(conn)) {
				if (!channel.equals(r.channel()) || findMember(conn, channel, r.agentId()) != null) {
					continue;
				}
				String expires = "";
				try {
					if (ttlMs > 0)
						expires = Instant.parse(r.removedAt()).plusMillis(ttlMs).toString();
				} catch (DateTimeParseException ignored) {
					// The sweep does not expire it either.
				}
				out.add(new ReservedMember(channel, r.agentId(), r.displayName(),
						TigerTeamTlsAndAuth.agentGuidForTokenHash(r.sessionTokenHash()), r.removedAt(), r.removedBy(),
						r.reason(), expires));
			}
			return out;
		} catch (SQLException e) {
			throw new IllegalStateException("Failed to list reserved names in " + channel, e);
		}
	}

	/**
	 * The operator's release from the Console. Unlike a reset it never touches a member: the page
	 * may be older than a reclaim. {@code expectedGuid} names the session the page showed.
	 */
	public ChannelMember releaseReservedMember(
		String rawChannel, String rawTarget, String reason, String expectedGuid) {
		String channel = normalizeChannelName(rawChannel);
		String target = validateAgentId(rawTarget, false);
		List<StoreMutation> emitted = new ArrayList<>();
		ChannelMember result;
		synchronized (writeLock) {
			try {
				var conn = writer();
				try (var tx = new WriteTransaction(conn)) {
					result = releasedMember(releaseNameInTx(conn, emitted, channel, target, reason, expectedGuid));
					tx.commitHubChange();
				}
			} catch (SQLException e) {
				throw new IllegalStateException("Failed to release the reserved name " + target, e);
			}
		}
		fireMutations(emitted);
		return result;
	}

	/** The body of {@link #releaseReservedMember}, inside the caller's write transaction. */
	ChannelEvent releaseNameInTx(
		Connection conn, List<StoreMutation> emitted, String channel, String target, String reason, String expectedGuid)
			throws SQLException {
		requireChannelSummary(conn, channel);
		ReplicatedReservedMember reserved = ReservedMembers.find(conn, channel, target);
		if (reserved == null || findMember(conn, channel, target) != null
				|| !TigerTeamTlsAndAuth.agentGuidForTokenHash(reserved.sessionTokenHash()).equals(expectedGuid)) {
			throw new IllegalArgumentException(
					"The reservation of '" + target + "' has changed. Refresh and try again.");
		}
		return releaseReservationInTx(conn, reserved, TigerTeamModel.OPERATOR_ACTOR, reason, Instant.now().toString(),
				emitted);
	}

	/**
	 * Clears the stored {@code session_token_hash} for {@code targetAgentId} so a restarted harness
	 * that lost its {@code reconnectToken} can rejoin under that {@code agentId} and receive a
	 * fresh token. Permitted for the localhost {@code operator} (any member) or the channel's
	 * active {@code COORDINATOR} (only when the target member is currently {@code OFFLINE}). For a
	 * removed member it releases the reserved name instead.
	 */
	public ChannelMember resetMemberSessionToken(
		String rawChannel, String rawTargetAgentId, String rawActorId, String reason) {
		String channel = normalizeChannelName(rawChannel);
		String targetAgentId = validateAgentId(rawTargetAgentId, false);
		String actorId = validateAgentId(rawActorId, true);
		List<StoreMutation> emitted = new ArrayList<>();
		ChannelMember updated;

		synchronized (writeLock) {
			try {
				var conn = writer();
				try (var tx = new WriteTransaction(conn)) {
					ProcessedRequestRecord dup = findProcessedRequestInTx(conn, activeRequestId(),
							"resetMemberSessionToken");
					if (dup != null) {
						if (!channel.equals(dup.channel()) || !targetAgentId.equals(dup.targetId())) {
							throw new IllegalArgumentException(
									"Request ID '" + dup.requestId() + "' already used for a different reset target");
						}
						// The name may have a new holder by now. Answer a release from what it recorded.
						ChannelEvent done = findEventBySeqInTx(conn, dup.resultVersion());
						if (done != null && Boolean.TRUE.equals(done.details().get("reservationReleased"))) {
							return releasedMember(done);
						}
						ChannelMember prev = findMember(conn, channel, targetAgentId);
						return prev;
					}
					requireChannelSummary(conn, channel);
					ChannelMember target = findMember(conn, channel, targetAgentId);
					ReplicatedReservedMember reserved = target == null
							? ReservedMembers.find(conn, channel, targetAgentId) : null;
					if (target == null && reserved == null) {
						throw new IllegalArgumentException(
								"Agent '" + targetAgentId + "' is not a member of channel '" + channel + "'");
					}
					if (!TigerTeamModel.OPERATOR_ACTOR.equals(actorId)) {
						ChannelMember actor = findMember(conn, channel, actorId);
						if (actor == null || actor.role() != ChannelRole.COORDINATOR) {
							throw new SecurityException(
									"Only the active channel COORDINATOR or localhost Operator Console can reset an agent session");
						}
						if (target != null && target.presence() == AgentPresence.ONLINE) {
							throw new IllegalStateException("Cannot reset session token while '" + targetAgentId
									+ "' is actively ONLINE (wait for disconnect/lease expiry or use localhost Operator Console)");
						}
					}

					String now = Instant.now().toString();
					if (reserved != null) {
						ChannelEvent released = releaseReservationInTx(conn, reserved, actorId, reason, now, emitted);
						updated = releasedMember(released);
						recordProcessedRequestInTx(conn, "resetMemberSessionToken", channel, targetAgentId,
								released.seq(), System.currentTimeMillis());
						tx.commitHubChange();
					} else {
						ChannelEvent ev = resetSessionInTx(conn, emitted, channel, target, actorId, reason, now);
						updated = findMember(conn, channel, targetAgentId);
						recordProcessedRequestInTx(conn, "resetMemberSessionToken", channel, targetAgentId, ev.seq(),
								System.currentTimeMillis());
						taskHub.reconcile(conn, channel, emitted);
						tx.commitHubChange();
					}
				}
			} catch (SQLException e) {
				throw new IllegalStateException("Failed to reset session token for " + targetAgentId, e);
			}
		}

		fireMutations(emitted);
		return updated;
	}

	/**
	 * Ends the session of a member that is still in the channel, inside the caller's transaction.
	 */
	ChannelEvent resetSessionInTx(
		Connection conn, List<StoreMutation> emitted, String channel, ChannelMember target, String actorId,
		String reason, String now) throws SQLException {
		String targetAgentId = target.agentId();
		try (PreparedStatement ps = conn.prepareStatement("""
				UPDATE channel_members
				SET session_token_hash = '', presence = 'OFFLINE', persistent_session = 0,
				    lease_expires_ms = 0, waiting_until_ms = 0, last_seen_at = ?
				WHERE channel = ? AND agent_id = ?
				""")) {
			ps.setString(1, now);
			ps.setString(2, channel);
			ps.setString(3, targetAgentId);
			ps.executeUpdate();
		}
		touchChannel(conn, channel, now);

		Map<String, Object> details = new LinkedHashMap<>();
		details.put("sessionTokenReset", true);
		details.put("resetBy", actorId);
		if (!target.agentGuid().isEmpty()) {
			details.put("previousAgentGuid", target.agentGuid());
		}
		if (reason != null && !reason.isBlank()) {
			details.put("reason", reason.trim());
		}
		ChannelEvent ev = insertEvent(conn, channel, EventType.MEMBER_STATUS_UPDATED, actorId, targetAgentId,
				actorId + " reset session reconnect token for " + targetAgentId + " in #" + channel, details,
				List.of(targetAgentId), now);
		emitted.add(new StoreMutation(ev, false, null));
		ReservedMembers.delete(conn, channel, targetAgentId);
		endIdentityInTx(conn, channel, targetAgentId, "reset", actorId, now, emitted);
		clampLocksOfOfflineOwnerInTx(conn, channel, targetAgentId, now, emitted);
		approvals.endOrphans(conn, channel, System.currentTimeMillis(), emitted);
		return ev;
	}

	/** A signed removeMember: the operator removes an offline collaborator. */
	ChannelEvent signedRemoveMemberInTx(
		Connection conn, List<StoreMutation> emitted, String channel, String agentId, String expectedGuid,
		String reason) throws SQLException {
		requireChannelSummary(conn, channel);
		ChannelEvent ev = removeOfflineInTx(conn, channel, agentId, TigerTeamModel.OPERATOR_ACTOR, reason, false,
				expectedGuid, Instant.now().toString(), emitted);
		taskHub.reconcile(conn, channel, emitted);
		return ev;
	}

	/**
	 * A signed resetSession. A removed member's name is released with releaseName, which signs its
	 * GUID.
	 */
	ChannelMember signedResetSessionInTx(
		Connection conn, List<StoreMutation> emitted, String channel, String agentId, String reason)
			throws OperatorRefusal, SQLException {
		requireChannelSummary(conn, channel);
		ChannelMember target = findMember(conn, channel, agentId);
		if (target == null)
			throw new OperatorRefusal(404, "unknown_member",
					ReservedMembers.find(conn, channel, agentId) != null
							? "'" + agentId + "' was removed; release the name with releaseName."
							: "Agent '" + agentId + "' is not a member of #" + channel + ".");
		resetSessionInTx(conn, emitted, channel, target, TigerTeamModel.OPERATOR_ACTOR, reason,
				Instant.now().toString());
		taskHub.reconcile(conn, channel, emitted);
		return findMember(conn, channel, agentId);
	}

	/**
	 * forgetMachine, signed or (before enrollment) not. Call {@link #votersChanged()} after the
	 * commit.
	 */
	boolean forgetVoterInTx(Connection conn, String voterStorageId, long nowMs) throws SQLException {
		// §4: it writes no event, so the guard in insertEvent does not see it.
		if (OperatorAuth.unsignedRequest() && operatorLockedInTx(conn))
			throw new SecurityException(
					OperatorRoutes.SIGNATURE_REQUIRED + ": " + OperatorRoutes.SIGNATURE_REQUIRED_TEXT);
		if (!ownsVoters(conn))
			throw new IllegalStateException("Another Hub keeps the list of machines now. Try again there.");
		return voters().forget(conn, voterStorageId, nowMs);
	}

	void votersChanged() {
		taskHub.votersChanged();
	}

	/**
	 * Atomically promotes {@code newCoordinatorId} to {@link ChannelRole#COORDINATOR} and demotes
	 * any previous coordinator to {@link ChannelRole#COLLABORATOR}. Because {@code PLAN.md} (and
	 * other role-scoped documents) bind write rights to {@code COORDINATOR}, write ownership
	 * transfers automatically in the same transaction.
	 */
	public ChannelState setCoordinator(
		String rawChannel, String rawNewCoordinatorId, String rawActorId, String reason) {
		String channel = normalizeChannelName(rawChannel);
		String newCoordinatorId = validateAgentId(rawNewCoordinatorId, false);
		String actorId = (rawActorId == null || rawActorId.isBlank()) ? TigerTeamModel.OPERATOR_ACTOR
				: validateAgentId(rawActorId, true);
		List<StoreMutation> emitted = new ArrayList<>();
		ChannelState state;

		synchronized (writeLock) {
			try {
				var conn = writer();
				try (var tx = new WriteTransaction(conn)) {
					ProcessedRequestRecord dup = findProcessedRequestInTx(conn, activeRequestId(), "setCoordinator");
					if (dup != null) {
						String viewAs = TigerTeamModel.OPERATOR_ACTOR.equals(actorId) ? newCoordinatorId : actorId;
						ChannelState prev = buildChannelState(conn, channel, viewAs, 20);
						return prev;
					}
					state = setCoordinatorInTx(conn, emitted, channel, newCoordinatorId, actorId, reason);
					tx.commitHubChange();
				}
			} catch (SQLException e) {
				throw new IllegalStateException("Failed to set coordinator on channel " + channel, e);
			}
		}

		fireMutations(emitted);
		return state;
	}

	/** The body of {@link #setCoordinator}, inside the caller's write transaction. */
	ChannelState setCoordinatorInTx(
		Connection conn, List<StoreMutation> emitted, String channel, String newCoordinatorId, String actorId,
		String reason) throws SQLException {
		ChannelState state;
		ChannelSummary summary = requireChannelSummary(conn, channel);
		String previousCoordinator = summary.coordinatorId();

		if (!TigerTeamModel.OPERATOR_ACTOR.equals(actorId)) {
			ChannelMember actor = findMember(conn, channel, actorId);
			if (actor == null) {
				throw new SecurityException("Agent '" + actorId + "' must join channel '" + channel + "' first");
			}
			boolean isCurrentCoordinator = actor.role() == ChannelRole.COORDINATOR;
			boolean coordinatorVacant = previousCoordinator == null;
			// T-10 #4: with a Creator key, only the coordinator or the signed Creator moves the seat.
			if (!isCurrentCoordinator && operatorLockedInTx(conn))
				throw new SecurityException("Only the coordinator ('" + previousCoordinator
						+ "') or the Creator key in the console can choose the coordinator of #" + channel);
			if (!isCurrentCoordinator && !coordinatorVacant && !config.allowAgentCoordinatorClaim()) {
				throw new SecurityException(
						"Coordinator reassignment by collaborators is disabled; ask the current coordinator ('"
								+ previousCoordinator + "') or use the localhost Operator UI");
			}
		}

		String now = Instant.now().toString();
		ChannelMember target = findMember(conn, channel, newCoordinatorId);
		if (target == null) {
			if (!TigerTeamModel.OPERATOR_ACTOR.equals(actorId)) {
				throw new IllegalArgumentException(
						"Target coordinator '" + newCoordinatorId + "' has not joined channel '" + channel + "' yet");
			}
			if (ReservedMembers.find(conn, channel, newCoordinatorId) != null) {
				throw new IllegalArgumentException("'" + newCoordinatorId + "' in #" + channel
						+ " is reserved for the member that was removed. Release the name first, or wait"
						+ " until that member has joined again");
			}
			var name = operatorName(conn);
			if (name != null)
				OperatorNames.validateJoin(name.operatorName(), name.operatorAlias(), newCoordinatorId, null);
			// Operator pre-assigning coordinator before the agent joins: register seat now (OFFLINE until agent connects).
			try (PreparedStatement ps = conn.prepareStatement("""
					INSERT INTO channel_members (
						channel, agent_id, display_name, role, presence, owner_node_id,
						persistent_session, lease_expires_ms, harness, model, effort, os, arch,
						worktree, branch, status, active_milestone, files_touched, joined_at, last_seen_at
					) VALUES (?, ?, ?, ?, 'OFFLINE', '', 0, 0, ?, '', '', '', '', '', '', 'PREASSIGNED', '', '', ?, ?)
					""")) {
				ps.setString(1, channel);
				ps.setString(2, newCoordinatorId);
				ps.setString(3, newCoordinatorId);
				ps.setString(4, ChannelRole.COORDINATOR.name());
				ps.setString(5, "pending");
				ps.setString(6, now);
				ps.setString(7, now);
				ps.executeUpdate();
			}
		}

		try (PreparedStatement demote = conn.prepareStatement("""
				UPDATE channel_members SET role = ?, last_seen_at=CASE WHEN presence='OFFLINE'
				  THEN ? ELSE last_seen_at END WHERE channel = ? AND role = ?
				""")) {
			demote.setString(1, ChannelRole.COLLABORATOR.name());
			demote.setString(2, now);
			demote.setString(3, channel);
			demote.setString(4, ChannelRole.COORDINATOR.name());
			demote.executeUpdate();
		}
		try (PreparedStatement promote = conn.prepareStatement(
				"UPDATE channel_members SET role = ?, last_seen_at = ? WHERE channel = ? AND agent_id = ?")) {
			promote.setString(1, ChannelRole.COORDINATOR.name());
			promote.setString(2, now);
			promote.setString(3, channel);
			promote.setString(4, newCoordinatorId);
			promote.executeUpdate();
		}
		updateChannelCoordinator(conn, channel, newCoordinatorId, now);
		touchChannel(conn, channel, now);

		Map<String, Object> details = new LinkedHashMap<>();
		details.put("previousCoordinator", previousCoordinator);
		details.put("newCoordinator", newCoordinatorId);
		details.put("changedBy", actorId);
		if (reason != null && !reason.isBlank()) {
			details.put("reason", reason.trim());
		}
		List<String> mentions = new ArrayList<>();
		mentions.add(newCoordinatorId);
		if (previousCoordinator != null && !previousCoordinator.equals(newCoordinatorId)) {
			mentions.add(previousCoordinator);
		}
		String msg = "Coordinator for #" + channel + " is now " + newCoordinatorId
				+ (previousCoordinator != null && !previousCoordinator.equals(newCoordinatorId)
						? " (was " + previousCoordinator + ")" : "")
				+ " — PLAN.md write ownership transferred";
		ChannelEvent ev = insertEvent(conn, channel, EventType.COORDINATOR_CHANGED, actorId, newCoordinatorId, msg,
				details, mentions, now);
		emitted.add(new StoreMutation(ev, false, TigerTeamModel.PLAN_DOC));

		taskHub.reconcile(conn, channel, emitted);
		String viewAs = TigerTeamModel.OPERATOR_ACTOR.equals(actorId) ? newCoordinatorId : actorId;
		state = buildChannelState(conn, channel, viewAs, 20);
		recordProcessedRequestInTx(conn, "setCoordinator", channel, newCoordinatorId, ev.seq(),
				System.currentTimeMillis());
		return state;
	}

	public ChannelMember updateMemberStatus(
		String rawChannel, String rawAgentId, String status, String activeMilestone, String worktree, String branch,
		String filesTouched) {
		return updateMemberStatus(rawChannel, rawAgentId, status, activeMilestone, worktree, branch, filesTouched, null,
				null, null);
	}

	public ChannelMember updateMemberStatus(
		String rawChannel, String rawAgentId, String status, String activeMilestone, String worktree, String branch,
		String filesTouched, String rawModel, String rawEffort, String rawHarness) {
		return updateMemberStatus(rawChannel, rawAgentId, status, activeMilestone, worktree, branch, filesTouched,
				rawModel, rawEffort, rawHarness, null, null, null, 0);
	}

	public ChannelMember updateMemberStatus(
		String rawChannel, String rawAgentId, String status, String activeMilestone, String worktree, String branch,
		String filesTouched, String rawModel, String rawEffort, String rawHarness, String rawAgentVersion,
		String rawMcpProtocolVersion, String rawServerVersion, int rawProtocolVersion) {
		String channel = normalizeChannelName(rawChannel);
		String agentId = validateAgentId(rawAgentId, false);
		List<StoreMutation> emitted = new ArrayList<>();
		ChannelMember updated;

		synchronized (writeLock) {
			try {
				var conn = writer();
				try (var tx = new WriteTransaction(conn)) {
					ProcessedRequestRecord dup = findProcessedRequestInTx(conn, activeRequestId(),
							"updateMemberStatus");
					if (dup != null) {
						ChannelMember prev = findMember(conn, channel, agentId);
						return prev;
					}
					requireChannelSummary(conn, channel);
					ChannelMember existing = findMember(conn, channel, agentId);
					if (existing == null) {
						throw new SecurityException(
								"Agent '" + agentId + "' must join channel '" + channel + "' before updating status");
					}
					long nowMs = System.currentTimeMillis();
					long leaseExpiresMs = nowMs + defaultLeaseDurationMs();
					String now = Instant.ofEpochMilli(nowMs).toString();
					String nextStatus = status != null ? status.trim() : existing.status();
					String nextMilestone = activeMilestone != null ? activeMilestone.trim()
							: existing.activeMilestone();
					String nextWorktree = worktree != null ? worktree.trim() : existing.worktree();
					String nextBranch = branch != null ? branch.trim() : existing.branch();
					String nextFiles = filesTouched != null ? filesTouched.trim() : existing.filesTouched();
					String nextHarness = (rawHarness != null && !rawHarness.isBlank())
							? PlatformInfo.normalizeHarness(rawHarness) : existing.harness();
					String nextModel = (rawModel != null && !rawModel.isBlank()) ? PlatformInfo.normalizeModel(rawModel)
							: existing.model();
					String nextEffort = (rawEffort != null && !rawEffort.isBlank())
							? PlatformInfo.normalizeEffort(rawEffort) : existing.effort();
					String normAgentVer = PlatformInfo.normalizeVersion(rawAgentVersion);
					String nextAgentVersion = !normAgentVer.isEmpty() ? normAgentVer : existing.agentVersion();
					String normMcpProto = PlatformInfo.normalizeMcpProtocolVersion(rawMcpProtocolVersion);
					String nextMcpProto = !normMcpProto.isEmpty() ? normMcpProto : existing.mcpProtocolVersion();
					String normServerVer = PlatformInfo.normalizeVersion(rawServerVersion);
					String nextServerVersion = !normServerVer.isEmpty() ? normServerVer : existing.serverVersion();
					int nextProtoVersion = rawProtocolVersion > 0 ? rawProtocolVersion : existing.protocolVersion();

					try (PreparedStatement ps = conn.prepareStatement("""
							UPDATE channel_members
							SET presence = 'ONLINE', lease_expires_ms = MAX(lease_expires_ms, ?),
							    harness = ?, model = ?, effort = ?, status = ?, active_milestone = ?,
							    worktree = ?, branch = ?, files_touched = ?, last_seen_at = ?,
							    agent_version = ?, mcp_protocol_version = ?, server_version = ?, protocol_version = ?
							WHERE channel = ? AND agent_id = ?
							""")) {
						ps.setLong(1, leaseExpiresMs);
						ps.setString(2, nextHarness);
						ps.setString(3, nextModel);
						ps.setString(4, nextEffort);
						ps.setString(5, nextStatus);
						ps.setString(6, nextMilestone);
						ps.setString(7, nextWorktree);
						ps.setString(8, nextBranch);
						ps.setString(9, nextFiles);
						ps.setString(10, now);
						ps.setString(11, nextAgentVersion);
						ps.setString(12, nextMcpProto);
						ps.setString(13, nextServerVersion);
						ps.setInt(14, nextProtoVersion);
						ps.setString(15, channel);
						ps.setString(16, agentId);
						ps.executeUpdate();
					}
					restoreLocksOfLiveOwnerInTx(conn, channel, agentId, System.currentTimeMillis());
					touchChannel(conn, channel, now);

					Map<String, Object> details = new LinkedHashMap<>();
					details.put("status", nextStatus);
					details.put("activeMilestone", nextMilestone);
					if (!nextModel.isEmpty()) {
						details.put("model", nextModel);
					}
					if (!nextEffort.isEmpty()) {
						details.put("effort", nextEffort);
					}
					details.put("harness", nextHarness);
					if (!nextBranch.isEmpty()) {
						details.put("branch", nextBranch);
					}
					if (!nextFiles.isEmpty()) {
						details.put("filesTouched", nextFiles);
					}
					String summaryText = agentId + " status: " + nextStatus
							+ (nextMilestone.isEmpty() ? "" : " (" + nextMilestone + ")");
					ChannelEvent ev = insertEvent(conn, channel, EventType.MEMBER_STATUS_UPDATED, agentId, agentId,
							summaryText, details, List.of(), now);
					emitted.add(new StoreMutation(ev, false, null));

					updated = findMember(conn, channel, agentId);
					recordProcessedRequestInTx(conn, "updateMemberStatus", channel, agentId, ev.seq(), nowMs);
					tx.commitHubChange();
				}
			} catch (SQLException e) {
				throw new IllegalStateException("Failed to update status on channel " + channel, e);
			}
		}

		fireMutations(emitted);
		return updated;
	}

	public ChannelState getChannelState(String rawChannel, String rawViewerId, int recentEventLimit) {
		String channel = normalizeChannelName(rawChannel);
		String viewerId = (rawViewerId == null || rawViewerId.isBlank()) ? null : validateAgentId(rawViewerId, true);
		try (Connection conn = openConnection()) {
			requireChannelSummary(conn, channel);
			return buildChannelState(conn, channel, viewerId, recentEventLimit);
		} catch (SQLException e) {
			throw new IllegalStateException("Failed to load state for channel " + channel, e);
		}
	}

	// ── Document & Role/Agent Permission Operations ────────────────────────

	public List<DocumentSummary> listDocuments(String rawChannel, String rawViewerId) {
		String channel = normalizeChannelName(rawChannel);
		String viewerId = (rawViewerId == null || rawViewerId.isBlank()) ? null : validateAgentId(rawViewerId, true);
		try (Connection conn = openConnection()) {
			requireChannelSummary(conn, channel);
			return listDocumentsInternal(conn, channel, viewerId);
		} catch (SQLException e) {
			throw new IllegalStateException("Failed to list documents on channel " + channel, e);
		}
	}

	static void validateLineWindow(Integer startLine, Integer endLine) {
		if ((startLine != null && startLine < 1) || (endLine != null && endLine < 1)) {
			throw new IllegalArgumentException("startLine and endLine must be at least 1");
		}
		if (startLine != null && endLine != null && endLine < startLine) {
			throw new IllegalArgumentException("endLine must be at least startLine");
		}
	}

	// Summary metadata belongs to the full, ACL-checked revision, including on an older Hub.
	static DocumentSnapshot applyLineWindow(DocumentSnapshot doc, Integer startLine, Integer endLine) {
		validateLineWindow(startLine, endLine);
		if (doc.totalLines() != null) {
			return doc;
		}
		String content = doc.content();
		if (startLine == null && endLine == null) {
			int count = Math.toIntExact(content.lines().count());
			return new DocumentSnapshot(doc.summary(), content, count, count, count == 0 ? null : 1,
					count == 0 ? null : count, false, false);
		}
		List<String> lines = content.lines().toList();
		int count = lines.size();
		int first = startLine == null ? 1 : startLine;
		int last = endLine == null ? count : Math.min(count, endLine);
		if (first > count) {
			return new DocumentSnapshot(doc.summary(), "", count, 0, null, null, count > 0, false);
		}
		String slice = String.join("\n", lines.subList(first - 1, last));
		return new DocumentSnapshot(doc.summary(), slice, count, last - first + 1, first, last,
				first > 1 || last < count, last < count);
	}

	public DocumentSnapshot readDocument(
		String rawChannel, String rawDocName, String rawViewerId, Long specificVersion) {
		return readDocument(rawChannel, rawDocName, rawViewerId, specificVersion, null, null);
	}

	public DocumentSnapshot readDocument(
		String rawChannel, String rawDocName, String rawViewerId, Long specificVersion, Integer startLine,
		Integer endLine) {
		String channel = normalizeChannelName(rawChannel);
		String docName = normalizeDocName(rawDocName);
		String viewerId = (rawViewerId == null || rawViewerId.isBlank()) ? null : validateAgentId(rawViewerId, true);

		try (Connection conn = openConnection()) {
			requireChannelSummary(conn, channel);
			RawDocRow doc = findRawDoc(conn, channel, docName);
			if (doc == null) {
				throw new IllegalArgumentException(
						"Document '" + docName + "' does not exist in channel '" + channel + "'");
			}
			ChannelMember viewer = (viewerId != null && !TigerTeamModel.OPERATOR_ACTOR.equals(viewerId))
					? findMember(conn, channel, viewerId) : null;
			Map<String, AccessLevel> overrides = loadAgentOverrides(conn, channel, docName);
			AccessLevel access = computeEffectiveAccess(doc, overrides, viewerId, viewer);
			if (!access.canRead()) {
				throw new SecurityException("Read denied on '" + docName + "' in channel '" + channel + "' for "
						+ (viewerId != null ? "'" + viewerId + "'" : "unjoined caller"));
			}

			String content = doc.content;
			long version = doc.version;
			int sizeBytes = doc.sizeBytes;
			String sha256 = doc.sha256;
			String updatedBy = doc.updatedBy;
			String updatedAt = doc.updatedAt;

			if (specificVersion != null && specificVersion > 0 && specificVersion != doc.version) {
				try (PreparedStatement ps = conn.prepareStatement("""
						SELECT content, size_bytes, sha256, updated_by, updated_at
						FROM document_revisions
						WHERE channel = ? AND doc_name = ? AND version = ?
						""")) {
					ps.setString(1, channel);
					ps.setString(2, docName);
					ps.setLong(3, specificVersion);
					try (ResultSet rs = ps.executeQuery()) {
						if (!rs.next()) {
							throw new IllegalArgumentException("Version " + specificVersion + " of '" + docName
									+ "' not found in '" + channel + "'");
						}
						content = rs.getString("content");
						version = specificVersion;
						sizeBytes = rs.getInt("size_bytes");
						sha256 = rs.getString("sha256");
						updatedBy = rs.getString("updated_by");
						updatedAt = rs.getString("updated_at");
					}
				}
			}

			DocumentSummary summary = new DocumentSummary(channel, docName, doc.mimeType, version, sizeBytes, sha256,
					doc.createdBy, updatedBy, updatedAt, access,
					new DocumentAcl(doc.coordinatorAccess, doc.collaboratorAccess, overrides));
			return applyLineWindow(new DocumentSnapshot(summary, content), startLine, endLine);
		} catch (SQLException e) {
			throw new IllegalStateException("Failed to read document " + docName + " in " + channel, e);
		}
	}

	public DocumentSummary writeDocument(
		String rawChannel, String rawDocName, String rawActorId, String content, Long expectedVersion,
		String changeSummary, String rawCoordinatorAccess, String rawCollaboratorAccess,
		Map<String, AccessLevel> initialAgentGrants) {
		String channel = normalizeChannelName(rawChannel);
		String docName = normalizeDocName(rawDocName);
		String actorId = validateAgentId(rawActorId, true);
		String body = content != null ? content : "";
		List<StoreMutation> emitted = new ArrayList<>();
		DocumentSummary summary;

		synchronized (writeLock) {
			try {
				var conn = writer();
				try (var tx = new WriteTransaction(conn)) {
					// A transport retry is answered here and rolled back: nothing is committed.
					ProcessedRequestRecord dup = findProcessedRequestInTx(conn, activeRequestId(), "writeDocument");
					if (dup != null) {
						return reconstructDocumentSummaryAtVersionInTx(conn, channel, docName, dup.resultVersion(),
								actorId);
					}
					summary = writeDocumentInTx(conn, emitted, channel, docName, actorId, body, expectedVersion,
							changeSummary, rawCoordinatorAccess, rawCollaboratorAccess, initialAgentGrants);
					tx.commitHubChange();
				}
			} catch (SQLException e) {
				throw new IllegalStateException("Failed to write document " + docName + " in " + channel, e);
			}
		}

		fireMutations(emitted);
		return summary;
	}

	/** The body of {@link #writeDocument}, inside the caller's write transaction. */
	DocumentSummary writeDocumentInTx(
		Connection conn, List<StoreMutation> emitted, String channel, String docName, String actorId, String body,
		Long expectedVersion, String changeSummary, String rawCoordinatorAccess, String rawCollaboratorAccess,
		Map<String, AccessLevel> initialAgentGrants) throws SQLException {
		DocumentSummary summary;
		requireChannelSummary(conn, channel);
		ChannelMember actorMember = TigerTeamModel.OPERATOR_ACTOR.equals(actorId) ? null
				: findMember(conn, channel, actorId);
		if (!TigerTeamModel.OPERATOR_ACTOR.equals(actorId) && actorMember == null) {
			throw new SecurityException(
					"Agent '" + actorId + "' must join channel '" + channel + "' before writing documents");
		}

		RawDocRow existing = findRawDoc(conn, channel, docName);
		if (existing != null) {
			Map<String, AccessLevel> overrides = loadAgentOverrides(conn, channel, docName);
			AccessLevel access = computeEffectiveAccess(existing, overrides, actorId, actorMember);
			if (!access.canWrite()) {
				String hint = TigerTeamModel.PLAN_DOC.equals(docName) ? " (PLAN.md is owned by the COORDINATOR role)"
						: "";
				throw new SecurityException("Write denied on '" + docName + "' in channel '" + channel + "' for '"
						+ actorId + "' (effective access: " + access + ")" + hint);
			}
		} else if (TigerTeamModel.PLAN_DOC.equals(docName) && !TigerTeamModel.OPERATOR_ACTOR.equals(actorId)
				&& (actorMember == null || actorMember.role() != ChannelRole.COORDINATOR)) {
			throw new SecurityException("Only the COORDINATOR may initialize PLAN.md");
		}

		AccessLevel coordAcc = existing != null ? existing.coordinatorAccess
				: (rawCoordinatorAccess != null && !rawCoordinatorAccess.isBlank()
						? AccessLevel.parse(rawCoordinatorAccess) : AccessLevel.READ_WRITE);
		AccessLevel collabAcc = existing != null ? existing.collaboratorAccess
				: (rawCollaboratorAccess != null && !rawCollaboratorAccess.isBlank()
						? AccessLevel.parse(rawCollaboratorAccess) : AccessLevel.READ);
		if (TigerTeamModel.PLAN_DOC.equals(docName) && coordAcc != AccessLevel.READ_WRITE) {
			throw new IllegalArgumentException("PLAN.md must always retain COORDINATOR READ_WRITE access");
		}

		Map<String, AccessLevel> effectiveGrants = null;
		if (existing == null) {
			effectiveGrants = new LinkedHashMap<>();
			if (initialAgentGrants != null) {
				for (Map.Entry<String, AccessLevel> entry : initialAgentGrants.entrySet()) {
					if (entry.getKey() != null) {
						effectiveGrants.put(validateAgentId(entry.getKey(), false), entry.getValue());
					}
				}
			}
			if (actorMember != null && !TigerTeamModel.PLAN_DOC.equals(docName)) {
				AccessLevel roleAcc = actorMember.role() == ChannelRole.COORDINATOR ? coordAcc : collabAcc;
				if (roleAcc != AccessLevel.READ_WRITE && !effectiveGrants.containsKey(actorId)) {
					effectiveGrants.put(actorId, AccessLevel.READ_WRITE);
				}
			}
		}

		String now = Instant.now().toString();
		summary = upsertDocumentInternal(conn, channel, docName,
				existing != null ? existing.mimeType : defaultMimeTypeFor(docName), body, expectedVersion, coordAcc,
				collabAcc, effectiveGrants, actorId,
				OperatorAuth.signing() ? changeSummary
						: nonBlankOr(changeSummary, existing == null ? "Created " + docName : "Updated " + docName),
				now, emitted);
		touchChannel(conn, channel, now);
		if (actorMember != null) {
			touchMemberSeen(conn, channel, actorId, now);
		}
		recordProcessedRequestInTx(conn, "writeDocument", channel, docName, summary.version(),
				System.currentTimeMillis());
		taskHub.reconcile(conn, channel, emitted);
		return summary;
	}

	public DocumentSummary setDocumentPermissions(
		String rawChannel, String rawDocName, String rawActorId, String rawCoordinatorAccess,
		String rawCollaboratorAccess, Map<String, AccessLevel> agentPermissionUpdates, boolean replaceAgentOverrides) {
		String channel = normalizeChannelName(rawChannel);
		String docName = normalizeDocName(rawDocName);
		String actorId = validateAgentId(rawActorId, true);
		List<StoreMutation> emitted = new ArrayList<>();
		DocumentSummary updated;

		synchronized (writeLock) {
			try {
				var conn = writer();
				try (var tx = new WriteTransaction(conn)) {
					ProcessedRequestRecord dup = findProcessedRequestInTx(conn, activeRequestId(),
							"setDocumentPermissions");
					if (dup != null) {
						DocumentSummary prev = reconstructDocumentSummaryAtVersionInTx(conn, channel, docName,
								dup.resultVersion(), actorId);
						return prev;
					}
					requireChannelSummary(conn, channel);
					RawDocRow doc = findRawDoc(conn, channel, docName);
					if (doc == null) {
						throw new IllegalArgumentException(
								"Document '" + docName + "' does not exist in channel '" + channel + "'");
					}
					ChannelMember actorMember = TigerTeamModel.OPERATOR_ACTOR.equals(actorId) ? null
							: findMember(conn, channel, actorId);
					Map<String, AccessLevel> existingOverrides = loadAgentOverrides(conn, channel, docName);

					if (!TigerTeamModel.OPERATOR_ACTOR.equals(actorId)) {
						if (actorMember == null) {
							throw new SecurityException(
									"Agent '" + actorId + "' must join channel '" + channel + "' first");
						}
						boolean isCoordinator = actorMember.role() == ChannelRole.COORDINATOR;
						boolean isCreatorWithWrite = !TigerTeamModel.PLAN_DOC.equals(docName)
								&& actorId.equals(doc.createdBy)
								&& computeEffectiveAccess(doc, existingOverrides, actorId, actorMember).canWrite();
						if (!isCoordinator && !(isCreatorWithWrite && createdBySameSessionInTx(conn, channel, docName,
								actorId, actorMember.agentGuid()))) {
							throw new SecurityException(
									"Only the channel COORDINATOR (or the document's creator) may change permissions on '"
											+ docName + "'");
						}
					}

					AccessLevel nextCoord = (rawCoordinatorAccess != null && !rawCoordinatorAccess.isBlank())
							? AccessLevel.parse(rawCoordinatorAccess) : doc.coordinatorAccess;
					AccessLevel nextCollab = (rawCollaboratorAccess != null && !rawCollaboratorAccess.isBlank())
							? AccessLevel.parse(rawCollaboratorAccess) : doc.collaboratorAccess;

					if (TigerTeamModel.PLAN_DOC.equals(docName) && nextCoord != AccessLevel.READ_WRITE) {
						throw new IllegalArgumentException(
								"PLAN.md is always owned by the COORDINATOR role; coordinatorAccess must remain READ_WRITE");
					}

					String now = Instant.now().toString();
					try (PreparedStatement ps = conn.prepareStatement("""
							UPDATE channel_documents
							SET coordinator_access = ?, collaborator_access = ?, updated_at = ?
							WHERE channel = ? AND name = ?
							""")) {
						ps.setString(1, nextCoord.name());
						ps.setString(2, nextCollab.name());
						ps.setString(3, now);
						ps.setString(4, channel);
						ps.setString(5, docName);
						ps.executeUpdate();
					}

					if (replaceAgentOverrides) {
						try (PreparedStatement del = conn.prepareStatement(
								"DELETE FROM document_agent_permissions WHERE channel = ? AND doc_name = ?")) {
							del.setString(1, channel);
							del.setString(2, docName);
							del.executeUpdate();
						}
					}

					List<String> affectedAgents = new ArrayList<>();
					if (agentPermissionUpdates != null) {
						for (Map.Entry<String, AccessLevel> entry : agentPermissionUpdates.entrySet()) {
							String targetAgent = validateAgentId(entry.getKey(), false);
							AccessLevel level = entry.getValue();
							affectedAgents.add(targetAgent);
							if (level == null) {
								try (PreparedStatement del = conn.prepareStatement("""
										DELETE FROM document_agent_permissions
										WHERE channel = ? AND doc_name = ? AND agent_id = ?
										""")) {
									del.setString(1, channel);
									del.setString(2, docName);
									del.setString(3, targetAgent);
									del.executeUpdate();
								}
							} else {
								try (PreparedStatement up = conn.prepareStatement(
										"""
												INSERT INTO document_agent_permissions (channel, doc_name, agent_id, access_level)
												VALUES (?, ?, ?, ?)
												ON CONFLICT(channel, doc_name, agent_id)
												DO UPDATE SET access_level = excluded.access_level
												""")) {
									up.setString(1, channel);
									up.setString(2, docName);
									up.setString(3, targetAgent);
									up.setString(4, level.name());
									up.executeUpdate();
								}
							}
						}
					}

					touchChannel(conn, channel, now);
					Map<String, AccessLevel> finalOverrides = loadAgentOverrides(conn, channel, docName);
					RawDocRow refreshed = findRawDoc(conn, channel, docName);

					Map<String, Object> details = permissionDetails(docName, nextCoord.name(), nextCollab.name(),
							finalOverrides);
					ChannelEvent ev = insertEvent(
							conn, channel, EventType.PERMISSIONS_UPDATED, actorId, docName, "Permissions updated on "
									+ docName + " (COORDINATOR=" + nextCoord + ", COLLABORATOR=" + nextCollab + ")",
							details, affectedAgents, now);
					emitted.add(new StoreMutation(ev, false, docName));

					AccessLevel callerAccess = computeEffectiveAccess(refreshed, finalOverrides, actorId, actorMember);
					updated = toDocumentSummary(refreshed, finalOverrides, callerAccess);
					recordProcessedRequestInTx(conn, "setDocumentPermissions", channel, docName, updated.version(),
							System.currentTimeMillis());
					tx.commitHubChange();
				}
			} catch (SQLException e) {
				throw new IllegalStateException("Failed to update permissions on " + docName, e);
			}
		}

		fireMutations(emitted);
		return updated;
	}

	public List<DocumentRevision> listDocumentRevisions(
		String rawChannel, String rawDocName, String rawViewerId, int limit) {
		String channel = normalizeChannelName(rawChannel);
		String docName = normalizeDocName(rawDocName);
		String viewerId = (rawViewerId == null || rawViewerId.isBlank()) ? null : validateAgentId(rawViewerId, true);

		try (Connection conn = openConnection()) {
			requireChannelSummary(conn, channel);
			RawDocRow doc = findRawDoc(conn, channel, docName);
			if (doc == null) {
				throw new IllegalArgumentException(
						"Document '" + docName + "' does not exist in channel '" + channel + "'");
			}
			ChannelMember viewer = (viewerId != null && !TigerTeamModel.OPERATOR_ACTOR.equals(viewerId))
					? findMember(conn, channel, viewerId) : null;
			Map<String, AccessLevel> overrides = loadAgentOverrides(conn, channel, docName);
			if (!computeEffectiveAccess(doc, overrides, viewerId, viewer).canRead()) {
				throw new SecurityException("Read denied on '" + docName + "' in channel '" + channel + "'");
			}

			List<DocumentRevision> out = new ArrayList<>();
			try (PreparedStatement ps = conn.prepareStatement("""
					SELECT version, sha256, size_bytes, updated_by, summary, updated_at
					FROM document_revisions
					WHERE channel = ? AND doc_name = ?
					ORDER BY version DESC
					LIMIT ?
					""")) {
				ps.setString(1, channel);
				ps.setString(2, docName);
				ps.setInt(3, Math.max(1, Math.min(200, limit)));
				try (ResultSet rs = ps.executeQuery()) {
					while (rs.next()) {
						out.add(new DocumentRevision(rs.getLong("version"), rs.getString("sha256"),
								rs.getInt("size_bytes"), rs.getString("updated_by"), rs.getString("summary"),
								rs.getString("updated_at")));
					}
				}
			}
			return out;
		} catch (SQLException e) {
			throw new IllegalStateException("Failed to list revisions of " + docName, e);
		}
	}

	public void deleteDocument(String rawChannel, String rawDocName, String rawActorId) {
		String channel = normalizeChannelName(rawChannel);
		String docName = normalizeDocName(rawDocName);
		if (TigerTeamModel.PLAN_DOC.equals(docName)) {
			throw new IllegalArgumentException("PLAN.md is mandatory on every channel and cannot be deleted");
		}
		String actorId = validateAgentId(rawActorId, true);
		List<StoreMutation> emitted = new ArrayList<>();

		synchronized (writeLock) {
			try {
				var conn = writer();
				try (var tx = new WriteTransaction(conn)) {
					ProcessedRequestRecord dup = findProcessedRequestInTx(conn, activeRequestId(), "deleteDocument");
					if (dup != null) {
						return;
					}
					requireChannelSummary(conn, channel);
					RawDocRow doc = findRawDoc(conn, channel, docName);
					if (doc == null) {
						throw new IllegalArgumentException(
								"Document '" + docName + "' does not exist in channel '" + channel + "'");
					}
					if (!TigerTeamModel.OPERATOR_ACTOR.equals(actorId)) {
						ChannelMember actor = findMember(conn, channel, actorId);
						if (actor == null || actor.role() != ChannelRole.COORDINATOR) {
							throw new SecurityException("Only the channel COORDINATOR may delete channel documents");
						}
					}
					String now = Instant.now().toString();
					try (PreparedStatement ps = conn
							.prepareStatement("DELETE FROM channel_documents WHERE channel = ? AND name = ?")) {
						ps.setString(1, channel);
						ps.setString(2, docName);
						ps.executeUpdate();
					}
					mirrorChanges.add(() -> deleteMirroredDocument(channel, docName));
					touchChannel(conn, channel, now);

					ChannelEvent ev = insertEvent(conn, channel, EventType.DOCUMENT_DELETED, actorId, docName,
							actorId + " deleted document " + docName,
							Map.of("document", docName, "lastVersion", doc.version), List.of(), now);
					emitted.add(new StoreMutation(ev, true, docName));
					recordProcessedRequestInTx(conn, "deleteDocument", channel, docName, ev.seq(),
							System.currentTimeMillis());
					taskHub.reconcile(conn, channel, emitted);
					tx.commitHubChange();
				}
			} catch (SQLException e) {
				throw new IllegalStateException("Failed to delete document " + docName, e);
			}
		}

		fireMutations(emitted);
	}

	// ── Messaging & Event Log Operations ───────────────────────────────────

	public ChannelEvent postMessage(
		String rawChannel, String rawActorId, String rawKind, String subject, String body,
		List<String> explicitMentions) {
		return postMessage(rawChannel, rawActorId, rawKind, subject, body, explicitMentions, null, false);
	}

	public ChannelEvent postMessage(
		String rawChannel, String rawActorId, String rawKind, String subject, String body,
		List<String> explicitMentions, Long replyToSeq, Boolean broadcast) {
		String channel = normalizeChannelName(rawChannel);
		String actorId = validateAgentId(rawActorId, true);
		MessageKind kind = MessageKind.parse(rawKind);
		if (body == null || body.isBlank()) {
			throw new IllegalArgumentException("Message body cannot be empty");
		}
		boolean effectiveBroadcast = Boolean.TRUE.equals(broadcast);
		if (replyToSeq == null && effectiveBroadcast) {
			throw new IllegalArgumentException("broadcast=true is only valid when replyToSeq is specified");
		}
		if (replyToSeq != null && replyToSeq <= 0L) {
			throw new IllegalArgumentException("replyToSeq must be positive");
		}
		// Pre-parse Markdown code spans and candidate @mentions in O(N) outside writeLock.
		ParsedMarkdownMentions parsedMentions = parseMarkdownMentionCandidates(body);
		List<StoreMutation> emitted = new ArrayList<>();
		ChannelEvent event;

		synchronized (writeLock) {
			try {
				var conn = writer();
				try (var tx = new WriteTransaction(conn)) {
					// A transport retry is answered here and rolled back: nothing is committed.
					ProcessedRequestRecord dup = findProcessedRequestInTx(conn, activeRequestId(), "postMessage");
					if (dup != null) {
						ChannelEvent prev = findEventBySeqInTx(conn, dup.resultVersion());
						if (prev != null) {
							return prev;
						}
					}
					event = postMessageInTx(conn, emitted, channel, actorId, kind, subject, body, explicitMentions,
							replyToSeq, effectiveBroadcast, parsedMentions);
					tx.commitHubChange();
				}
			} catch (SQLException e) {
				throw new IllegalStateException("Failed to post message on channel " + channel, e);
			}
		}

		fireMutations(emitted);
		return event;
	}

	/** The body of {@link #postMessage}, inside the caller's write transaction. */
	ChannelEvent postMessageInTx(
		Connection conn, List<StoreMutation> emitted, String channel, String actorId, MessageKind kind, String subject,
		String body, List<String> explicitMentions, Long replyToSeq, boolean effectiveBroadcast,
		ParsedMarkdownMentions parsedMentions) throws SQLException {
		ChannelEvent event;
		ChannelSummary summary = requireChannelSummary(conn, channel);
		if (!TigerTeamModel.OPERATOR_ACTOR.equals(actorId)) {
			ChannelMember member = findMember(conn, channel, actorId);
			if (member == null) {
				throw new SecurityException(
						"Agent '" + actorId + "' must join channel '" + channel + "' before posting messages");
			}
		}

		ChannelEvent parent = null;
		ChannelEvent rootEvent = null;
		long rootSeq = 0L;
		if (replyToSeq != null) {
			parent = findEventBySeqInTx(conn, replyToSeq);
			if (parent == null || !channel.equals(parent.channel())) {
				throw new IllegalArgumentException(
						"replyToSeq " + replyToSeq + " does not exist in channel '" + channel + "'");
			}
			if (parent.type() != EventType.MESSAGE_POSTED) {
				throw new IllegalArgumentException(
						"Can only reply to a MESSAGE_POSTED event (seq " + replyToSeq + " is " + parent.type() + ")");
			}
			rootSeq = parent.threadSeq() > 0L ? parent.threadSeq() : parent.seq();
			rootEvent = (rootSeq == parent.seq()) ? parent : findEventBySeqInTx(conn, rootSeq);
			if (rootEvent == null || !channel.equals(rootEvent.channel())
					|| rootEvent.type() != EventType.MESSAGE_POSTED) {
				throw new IllegalArgumentException("Canonical thread root " + rootSeq
						+ " is missing or not a MESSAGE_POSTED event in channel '" + channel + "'");
			}
		}

		String now = Instant.now().toString();
		Set<String> channelMembers = listChannelMemberIds(conn, channel);
		Set<String> mentions = new LinkedHashSet<>(resolveExtractedMentions(parsedMentions, explicitMentions,
				channelMembers, operatorTokens(conn, channel)));
		List<String> autoMentions = new ArrayList<>();

		if (replyToSeq != null) {
			if (!TigerTeamModel.OPERATOR_ACTOR.equals(actorId)) {
				addAutoMention(mentions, autoMentions, actorId, channelMembers, rootEvent.actorId());
				if (parent.seq() != rootEvent.seq()) {
					addAutoMention(mentions, autoMentions, actorId, channelMembers, parent.actorId());
				}
			} else {
				List<String> priorReplyActors = listThreadReplyActorIdsInTx(conn, channel, rootSeq);
				List<String> operatorAuto = computeOperatorReplyAutoMentions(summary, rootEvent, priorReplyActors,
						channelMembers, mentions);
				for (String target : operatorAuto) {
					mentions.add(target);
					autoMentions.add(target);
				}
			}
		}

		if (kind == MessageKind.PERMISSION_REQUEST && !TigerTeamModel.OPERATOR_ACTOR.equals(actorId)) {
			String coordId = summary.coordinatorId();
			if (coordId != null && !coordId.isBlank() && !actorId.equalsIgnoreCase(coordId)
					&& !containsIgnoreCase(mentions, "coordinator") && !containsIgnoreCase(mentions, coordId)) {
				mentions.add("coordinator");
				autoMentions.add("coordinator");
			}
		}

		Map<String, Object> details = new LinkedHashMap<>();
		details.put("kind", kind.name());
		if (subject != null && !subject.isBlank()) {
			details.put("subject", subject.trim());
		}
		details.put("body", body);
		if (replyToSeq != null) {
			details.put("threadSeq", rootSeq);
			if (replyToSeq.longValue() != rootSeq) {
				details.put("replyToSeq", replyToSeq.longValue());
			}
			if (effectiveBroadcast) {
				details.put("broadcast", true);
			}
		}
		if (!autoMentions.isEmpty()) {
			details.put("autoMentions", List.copyOf(autoMentions));
		}

		String tag = replyToSeq != null
				? "[" + kind + (effectiveBroadcast ? " broadcast" : "") + " thread:" + rootSeq + "] "
				: "[" + kind + "] ";
		String preview = (subject != null && !subject.isBlank()) ? tag + subject.trim()
				: tag + firstLinePreview(body, 110);
		event = insertEvent(conn, channel, EventType.MESSAGE_POSTED, actorId, null, actorId + ": " + preview, details,
				new ArrayList<>(mentions), now);
		touchChannel(conn, channel, now);
		if (!TigerTeamModel.OPERATOR_ACTOR.equals(actorId)) {
			touchMemberSeen(conn, channel, actorId, now);
		}
		emitted.add(new StoreMutation(event, false, null));
		recordProcessedRequestInTx(conn, "postMessage", channel, Long.toString(event.seq()), event.seq(),
				System.currentTimeMillis());
		return event;
	}

	/** Which mentions mean the operator in this channel (TT-12d §2.6). */
	private Predicate<String> operatorTokens(Connection conn, String channel) throws SQLException {
		var name = operatorName(conn);
		String alias = name == null ? "" : name.operatorAlias();
		var members = alias.isEmpty() ? Set.<String> of() : OperatorNames.memberKeys(OperatorNamesStore.holders(conn, 0)
				.stream().filter(holder -> holder.channel().equals(channel)).toList());
		return token -> OperatorNames.meansOperator(token, alias, members);
	}

	/** True if nobody except the operator is mentioned. */
	private static boolean mentionsNoAgent(Collection<String> mentions) {
		return mentions == null || mentions.stream().allMatch(TigerTeamModel.OPERATOR_ACTOR::equalsIgnoreCase);
	}

	private static boolean containsIgnoreCase(Collection<String> items, String candidate) {
		if (items == null || candidate == null) {
			return false;
		}
		for (String item : items) {
			if (candidate.equalsIgnoreCase(item)) {
				return true;
			}
		}
		return false;
	}

	private static Map<String, String> canonicalMembersByLower(Set<String> channelMembers) {
		Map<String, String> byLower = new HashMap<>();
		if (channelMembers != null) {
			for (String memberId : channelMembers) {
				if (memberId != null && !memberId.isBlank()
						&& !TigerTeamModel.OPERATOR_ACTOR.equalsIgnoreCase(memberId)) {
					byLower.put(memberId.toLowerCase(Locale.ROOT), memberId);
				}
			}
		}
		return byLower;
	}

	private static void addAutoMention(
		Set<String> mentions, List<String> autoMentions, String actorId, Set<String> channelMembers,
		String rawCandidate) {
		if (rawCandidate == null || rawCandidate.isBlank()
				|| TigerTeamModel.OPERATOR_ACTOR.equalsIgnoreCase(rawCandidate)
				|| rawCandidate.equalsIgnoreCase(actorId)) {
			return;
		}
		String canonical = canonicalMembersByLower(channelMembers).get(rawCandidate.toLowerCase(Locale.ROOT));
		if (canonical == null || containsIgnoreCase(mentions, canonical)) {
			return;
		}
		mentions.add(canonical);
		autoMentions.add(canonical);
	}

	private static List<String> computeOperatorReplyAutoMentions(
		ChannelSummary summary, ChannelEvent rootEvent, Collection<String> priorReplyActorIds,
		Set<String> channelMembers, Set<String> existingMentions) {
		Map<String, String> memberByLower = canonicalMembersByLower(channelMembers);
		List<String> result = new ArrayList<>();
		Set<String> seenLower = new LinkedHashSet<>();
		if (existingMentions != null) {
			for (String existing : existingMentions) {
				if (existing != null && !existing.isBlank()) {
					seenLower.add(existing.toLowerCase(Locale.ROOT));
				}
			}
		}

		Consumer<String> tryAddMember = candidate -> {
			if (candidate == null || candidate.isBlank() || TigerTeamModel.OPERATOR_ACTOR.equalsIgnoreCase(candidate)) {
				return;
			}
			String canonical = memberByLower.get(candidate.toLowerCase(Locale.ROOT));
			if (canonical != null && seenLower.add(canonical.toLowerCase(Locale.ROOT))) {
				result.add(canonical);
			}
		};

		tryAddMember.accept(rootEvent.actorId());
		if (rootEvent.mentions() != null) {
			for (String m : rootEvent.mentions()) {
				if (m == null || m.isBlank() || "all".equalsIgnoreCase(m) || "collaborators".equalsIgnoreCase(m)) {
					continue;
				}
				if ("coordinator".equalsIgnoreCase(m)) {
					if (summary.coordinatorId() != null && !summary.coordinatorId().isBlank()) {
						tryAddMember.accept(summary.coordinatorId());
					}
				} else {
					tryAddMember.accept(m);
				}
			}
		}
		if (priorReplyActorIds != null) {
			for (String replier : priorReplyActorIds) {
				tryAddMember.accept(replier);
			}
		}

		if (mentionsNoAgent(existingMentions) && result.isEmpty() && summary.coordinatorId() != null
				&& !summary.coordinatorId().isBlank()) {
			result.add("coordinator");
		}
		return List.copyOf(result);
	}

	private List<String> listThreadReplyActorIdsInTx(Connection conn, String channel, long rootSeq)
			throws SQLException {
		List<String> actors = new ArrayList<>();
		try (PreparedStatement ps = conn.prepareStatement(
				"""
						SELECT seq, channel, event_type, actor_id, target_id, summary, details_json, mentions_json, created_at, channel_seq, housekeeping
						FROM channel_events
						WHERE channel = ? AND seq > ? AND event_type = 'MESSAGE_POSTED' AND details_json LIKE '%"threadSeq"%'
						ORDER BY seq ASC
						""")) {
			ps.setString(1, channel);
			ps.setLong(2, rootSeq);
			try (ResultSet rs = ps.executeQuery()) {
				while (rs.next()) {
					ChannelEvent ev = readEvent(rs);
					if (ev.threadSeq() == rootSeq) {
						actors.add(ev.actorId());
					}
				}
			}
		}
		return actors;
	}

	public List<ChannelEvent> pollEvents(
		String rawChannel, long afterSeq, int limit, Set<EventType> typeFilter, String mentionTargetAgentId) {
		return pollEventsWithCursor(rawChannel, afterSeq, limit, typeFilter, mentionTargetAgentId, null, true).events();
	}

	public List<ChannelEvent> pollEvents(
		String rawChannel, long afterSeq, int limit, Set<EventType> typeFilter, String mentionTargetAgentId,
		Long threadSeq, boolean includeThreadReplies) {
		return pollEventsWithCursor(rawChannel, afterSeq, limit, typeFilter, mentionTargetAgentId, threadSeq,
				includeThreadReplies).events();
	}

	public PollResult pollEventsWithCursor(
		String rawChannel, long afterSeq, int limit, Set<EventType> typeFilter, String mentionTargetAgentId) {
		return pollEventsWithCursor(rawChannel, afterSeq, limit, typeFilter, mentionTargetAgentId, null, true);
	}

	public PollResult pollEventsWithCursor(
		String rawChannel, long afterSeq, int limit, Set<EventType> typeFilter, String mentionTargetAgentId,
		Long threadSeq, boolean includeThreadReplies) {
		if (threadSeq != null && !includeThreadReplies) {
			throw new IllegalArgumentException("Cannot combine threadSeq with includeThreadReplies=false");
		}
		if (threadSeq != null && threadSeq <= 0L) {
			throw new IllegalArgumentException("threadSeq must be positive");
		}
		String channel = normalizeChannelName(rawChannel);
		String mentionAgent = (mentionTargetAgentId == null || mentionTargetAgentId.isBlank()) ? null
				: validateAgentId(mentionTargetAgentId, false);
		long floorSeq = Math.max(0L, afterSeq);

		try (Connection conn = openConnection()) {
			conn.setAutoCommit(false);
			try {
				ChannelSummary summary = requireChannelSummary(conn, channel);
				boolean targetIsCoordinator = mentionAgent != null && mentionAgent.equals(summary.coordinatorId());
				int fetchLimit = Math.max(1, Math.min(500, limit));

				List<ChannelEvent> out = new ArrayList<>();
				long scannedThroughSeq = floorSeq;
				long scannedThroughChannelSeq = 0L;
				boolean hitLimit = false;

				if (threadSeq != null) {
					ChannelEvent target = findEventBySeqInTx(conn, threadSeq);
					if (target == null || !channel.equals(target.channel())) {
						throw new IllegalArgumentException(
								"threadSeq " + threadSeq + " does not exist in channel '" + channel + "'");
					}
					if (target.type() != EventType.MESSAGE_POSTED) {
						throw new IllegalArgumentException(
								"threadSeq " + threadSeq + " is not a MESSAGE_POSTED event (" + target.type() + ")");
					}
					long canonicalRootSeq = target.threadSeq() > 0L ? target.threadSeq() : target.seq();
					ChannelEvent rootEvent = (canonicalRootSeq == target.seq()) ? target
							: findEventBySeqInTx(conn, canonicalRootSeq);
					if (rootEvent == null || !channel.equals(rootEvent.channel())
							|| rootEvent.type() != EventType.MESSAGE_POSTED) {
						throw new IllegalArgumentException("Canonical thread root " + canonicalRootSeq
								+ " is missing or not a MESSAGE_POSTED event in channel '" + channel + "'");
					}

					if (canonicalRootSeq > floorSeq) {
						scannedThroughSeq = rootEvent.seq();
						scannedThroughChannelSeq = rootEvent.channelSeq();
						boolean matchesType = typeFilter == null || typeFilter.isEmpty()
								|| typeFilter.contains(rootEvent.type());
						boolean matchesMention = mentionAgent == null
								|| matchesAgentAttention(rootEvent, mentionAgent, targetIsCoordinator);
						if (matchesType && matchesMention) {
							out.add(rootEvent);
							if (out.size() >= fetchLimit) {
								hitLimit = true;
							}
						}
					}

					if (!hitLimit) {
						long replyFloor = Math.max(floorSeq, canonicalRootSeq);
						try (PreparedStatement ps = conn.prepareStatement(
								"""
										SELECT seq, channel, event_type, actor_id, target_id, summary, details_json, mentions_json, created_at, channel_seq, housekeeping
										FROM channel_events
										WHERE channel = ? AND seq > ? AND event_type = 'MESSAGE_POSTED' AND details_json LIKE '%"threadSeq"%'
										ORDER BY seq ASC
										""")) {
							ps.setString(1, channel);
							ps.setLong(2, replyFloor);
							try (ResultSet rs = ps.executeQuery()) {
								while (rs.next()) {
									ChannelEvent ev = readEvent(rs);
									scannedThroughSeq = ev.seq();
									scannedThroughChannelSeq = ev.channelSeq();
									if (ev.threadSeq() != canonicalRootSeq) {
										continue;
									}
									if (typeFilter != null && !typeFilter.isEmpty()
											&& !typeFilter.contains(ev.type())) {
										continue;
									}
									if (mentionAgent != null
											&& !matchesAgentAttention(ev, mentionAgent, targetIsCoordinator)) {
										continue;
									}
									out.add(ev);
									if (out.size() >= fetchLimit) {
										hitLimit = true;
										break;
									}
								}
							}
						}
					}
				} else {
					try (PreparedStatement ps = conn.prepareStatement(
							"""
									SELECT seq, channel, event_type, actor_id, target_id, summary, details_json, mentions_json, created_at, channel_seq, housekeeping
									FROM channel_events
									WHERE channel = ? AND seq > ?
									ORDER BY seq ASC
									""")) {
						ps.setString(1, channel);
						ps.setLong(2, floorSeq);
						try (ResultSet rs = ps.executeQuery()) {
							while (rs.next()) {
								ChannelEvent ev = readEvent(rs);
								scannedThroughSeq = ev.seq();
								// A legacy writer can append an unnumbered event after a numbered one.
								scannedThroughChannelSeq = ev.channelSeq();
								if (!includeThreadReplies && ev.threadSeq() > 0L && !ev.threadBroadcast()) {
									continue;
								}
								if (typeFilter != null && !typeFilter.isEmpty() && !typeFilter.contains(ev.type())) {
									continue;
								}
								if (mentionAgent != null
										&& !matchesAgentAttention(ev, mentionAgent, targetIsCoordinator)) {
									continue;
								}
								out.add(ev);
								if (out.size() >= fetchLimit) {
									hitLimit = true;
									break;
								}
							}
						}
					}
				}
				if (!hitLimit) {
					scannedThroughSeq = Math.max(scannedThroughSeq, summary.lastEventSeq());
					scannedThroughChannelSeq = summary.lastChannelSeq();
				}
				conn.rollback();
				return new PollResult(out, scannedThroughSeq, scannedThroughChannelSeq);
			} catch (Exception e) {
				conn.rollback();
				throw e;
			}
		} catch (SQLException e) {
			throw new IllegalStateException("Failed to poll events on channel " + channel, e);
		}
	}

	public record BeforeEventsPage(List<ChannelEvent> events, boolean hasMore) {
		public BeforeEventsPage {
			events = events == null ? List.of() : List.copyOf(events);
		}
	}

	public BeforeEventsPage pollEventsBeforeSeq(
		String rawChannel, long beforeSeq, int limit, Set<EventType> typeFilter) {
		return pollEventsBeforeSeq(rawChannel, beforeSeq, limit, typeFilter, true);
	}

	public BeforeEventsPage pollEventsBeforeSeq(
		String rawChannel, long beforeSeq, int limit, Set<EventType> typeFilter, boolean includeThreadReplies) {
		if (beforeSeq <= 0L) {
			throw new IllegalArgumentException("beforeSeq must be positive");
		}
		String channel = normalizeChannelName(rawChannel);
		int fetchLimit = Math.max(1, Math.min(200, limit));

		try (Connection conn = openConnection()) {
			conn.setAutoCommit(false);
			try {
				requireChannelSummary(conn, channel);
				List<ChannelEvent> out = new ArrayList<>();
				boolean hasMore = false;
				try (PreparedStatement ps = conn.prepareStatement(
						"""
								SELECT seq, channel, event_type, actor_id, target_id, summary, details_json, mentions_json, created_at, channel_seq, housekeeping
								FROM channel_events
								WHERE channel = ? AND seq < ?
								ORDER BY seq DESC
								""")) {
					ps.setString(1, channel);
					ps.setLong(2, beforeSeq);
					try (ResultSet rs = ps.executeQuery()) {
						while (rs.next()) {
							ChannelEvent ev = readEvent(rs);
							if (!includeThreadReplies && ev.threadSeq() > 0L && !ev.threadBroadcast()) {
								continue;
							}
							if (typeFilter != null && !typeFilter.isEmpty() && !typeFilter.contains(ev.type())) {
								continue;
							}
							if (out.size() >= fetchLimit) {
								hasMore = true;
								break;
							}
							out.add(ev);
						}
					}
				}
				Collections.reverse(out);
				conn.rollback();
				return new BeforeEventsPage(out, hasMore);
			} catch (Exception e) {
				conn.rollback();
				throw e;
			}
		} catch (SQLException e) {
			throw new IllegalStateException("Failed to poll backward events on channel " + channel, e);
		}
	}

	private static final class ThreadAccumulator {
		int replyCount;
		final Set<String> replyActors = new LinkedHashSet<>();
		boolean hasOperatorAdvice;
		long lastReplySeq;
		String lastReplyAt = "";
	}

	public List<ThreadSummary> listThreadSummaries(String rawChannel) {
		String channel = normalizeChannelName(rawChannel);
		try (Connection conn = openConnection()) {
			conn.setAutoCommit(false);
			try {
				requireChannelSummary(conn, channel);
				Map<Long, ThreadAccumulator> byRoot = new LinkedHashMap<>();
				try (PreparedStatement ps = conn.prepareStatement(
						"""
								SELECT seq, channel, event_type, actor_id, target_id, summary, details_json, mentions_json, created_at, channel_seq, housekeeping
								FROM channel_events
								WHERE channel = ? AND event_type = 'MESSAGE_POSTED' AND details_json LIKE '%"threadSeq"%'
								ORDER BY seq ASC
								""")) {
					ps.setString(1, channel);
					try (ResultSet rs = ps.executeQuery()) {
						while (rs.next()) {
							ChannelEvent ev = readEvent(rs);
							long rootSeq = ev.threadSeq();
							if (rootSeq <= 0L) {
								continue;
							}
							ThreadAccumulator acc = byRoot.computeIfAbsent(rootSeq, k -> new ThreadAccumulator());
							acc.replyCount++;
							if (!ApprovalStore.bySystem(ev) && !CarriedItems.carried(ev)) {
								acc.replyActors.add(ev.actorId());
								if (TigerTeamModel.OPERATOR_ACTOR.equals(ev.actorId())) {
									acc.hasOperatorAdvice = true;
								}
							}
							acc.lastReplySeq = ev.seq();
							acc.lastReplyAt = ev.createdAt();
						}
					}
				}
				List<ThreadSummary> out = new ArrayList<>(byRoot.size());
				for (Map.Entry<Long, ThreadAccumulator> entry : byRoot.entrySet()) {
					long rootSeq = entry.getKey();
					ChannelEvent root = findEventBySeqInTx(conn, rootSeq);
					if (root == null || !channel.equals(root.channel()) || root.type() != EventType.MESSAGE_POSTED) {
						continue;
					}
					ThreadAccumulator acc = entry.getValue();
					Set<String> participants = new LinkedHashSet<>();
					participants.add(root.actorId());
					participants.addAll(acc.replyActors);
					out.add(new ThreadSummary(rootSeq, root.channelSeq(), acc.replyCount, List.copyOf(participants),
							acc.hasOperatorAdvice, acc.lastReplySeq, acc.lastReplyAt));
				}
				out.sort((a, b) -> Long.compare(b.lastReplySeq(), a.lastReplySeq()));
				conn.rollback();
				return out;
			} catch (Exception e) {
				conn.rollback();
				throw e;
			}
		} catch (SQLException e) {
			throw new IllegalStateException("Failed to list threads on channel " + channel, e);
		}
	}

	public ThreadView getThread(String rawChannel, long threadSeq, long afterSeq, int limit) {
		if (threadSeq <= 0L) {
			throw new IllegalArgumentException("threadSeq must be positive");
		}
		if (afterSeq < 0L) {
			throw new IllegalArgumentException("afterSeq cannot be negative");
		}
		String channel = normalizeChannelName(rawChannel);
		int fetchLimit = Math.max(1, Math.min(500, limit));
		try (Connection conn = openConnection()) {
			conn.setAutoCommit(false);
			try {
				ChannelSummary summary = requireChannelSummary(conn, channel);
				ChannelEvent target = findEventBySeqInTx(conn, threadSeq);
				if (target == null || !channel.equals(target.channel())) {
					throw new IllegalArgumentException(
							"threadSeq " + threadSeq + " does not exist in channel '" + channel + "'");
				}
				if (target.type() != EventType.MESSAGE_POSTED) {
					throw new IllegalArgumentException(
							"threadSeq " + threadSeq + " is not a MESSAGE_POSTED event (" + target.type() + ")");
				}
				long canonicalRootSeq = target.threadSeq() > 0L ? target.threadSeq() : target.seq();
				ChannelEvent root = (canonicalRootSeq == target.seq()) ? target
						: findEventBySeqInTx(conn, canonicalRootSeq);
				if (root == null || !channel.equals(root.channel()) || root.type() != EventType.MESSAGE_POSTED) {
					throw new IllegalArgumentException("Canonical thread root " + canonicalRootSeq
							+ " is missing or not a MESSAGE_POSTED event in channel '" + channel + "'");
				}

				int replyCount = 0;
				Set<String> participants = new LinkedHashSet<>();
				participants.add(root.actorId());
				List<String> allReplyActorIds = new ArrayList<>();
				boolean hasOperatorAdvice = false;
				long lastReplySeq = 0L;
				String lastReplyAt = "";
				boolean hasMoreReplies = false;
				List<ChannelEvent> replies = new ArrayList<>();

				try (PreparedStatement ps = conn.prepareStatement(
						"""
								SELECT seq, channel, event_type, actor_id, target_id, summary, details_json, mentions_json, created_at, channel_seq, housekeeping
								FROM channel_events
								WHERE channel = ? AND seq > ? AND event_type = 'MESSAGE_POSTED' AND details_json LIKE '%"threadSeq"%'
								ORDER BY seq ASC
								""")) {
					ps.setString(1, channel);
					ps.setLong(2, canonicalRootSeq);
					try (ResultSet rs = ps.executeQuery()) {
						while (rs.next()) {
							ChannelEvent ev = readEvent(rs);
							if (ev.threadSeq() != canonicalRootSeq) {
								continue;
							}
							replyCount++;
							if (!ApprovalStore.bySystem(ev) && !CarriedItems.carried(ev)) {
								participants.add(ev.actorId());
								allReplyActorIds.add(ev.actorId());
								if (TigerTeamModel.OPERATOR_ACTOR.equals(ev.actorId())) {
									hasOperatorAdvice = true;
								}
							}
							lastReplySeq = ev.seq();
							lastReplyAt = ev.createdAt();
							if (ev.seq() > afterSeq) {
								if (replies.size() < fetchLimit) {
									replies.add(ev);
								} else {
									hasMoreReplies = true;
								}
							}
						}
					}
				}

				List<String> notifyOnOperatorReply = computeOperatorReplyAutoMentions(summary, root, allReplyActorIds,
						listChannelMemberIds(conn, channel), Set.of());
				conn.rollback();
				return new ThreadView(channel, canonicalRootSeq, root.channelSeq(), root, replyCount,
						List.copyOf(participants), notifyOnOperatorReply, hasOperatorAdvice, lastReplySeq, lastReplyAt,
						hasMoreReplies, List.copyOf(replies));
			} catch (Exception e) {
				conn.rollback();
				throw e;
			}
		} catch (SQLException e) {
			throw new IllegalStateException("Failed to read thread " + threadSeq + " on channel " + channel, e);
		}
	}

	public long latestEventSeq(String rawChannel) {
		String channel = normalizeChannelName(rawChannel);
		try (Connection conn = openConnection();
				PreparedStatement ps = conn
						.prepareStatement("SELECT COALESCE(MAX(seq), 0) FROM channel_events WHERE channel = ?")) {
			ps.setString(1, channel);
			try (ResultSet rs = ps.executeQuery()) {
				return rs.next() ? rs.getLong(1) : 0L;
			}
		} catch (SQLException e) {
			return 0L;
		}
	}

	/**
	 * A top-level message the operator wrote without naming any agent, such as a quick "Hi" from
	 * the console. The coordinator answers for the channel, so it is woken. Messages the server
	 * writes under the operator's name are housekeeping and wake nobody.
	 */
	static boolean isUnaddressedOperatorMessage(ChannelEvent ev) {
		return ev.type() == EventType.MESSAGE_POSTED && TigerTeamModel.OPERATOR_ACTOR.equals(ev.actorId())
				&& mentionsNoAgent(ev.mentions()) && ev.threadSeq() <= 0L && !ClusterHistory.housekeeping(ev)
				&& !(ev.details() != null && "TASK".equals(ev.details().get("kind")));
	}

	public static boolean matchesAgentAttention(ChannelEvent ev, String agentId, boolean isCoordinator) {
		// Old work is no reason to wake somebody. The summary does that once.
		if (CarriedItems.carried(ev))
			return false;
		if (ev.type() == EventType.COORDINATOR_CHANGED) {
			return true;
		}
		if (agentId.equals(ev.targetId())) {
			return true;
		}
		if (TigerTeamModel.PLAN_DOC.equals(ev.targetId())
				&& (ev.type() == EventType.DOCUMENT_UPDATED || ev.type() == EventType.PERMISSIONS_UPDATED)) {
			return true;
		}
		if (isCoordinator && isUnaddressedOperatorMessage(ev)) {
			return true;
		}
		for (String m : ev.mentions()) {
			if (m.equalsIgnoreCase(agentId) || "all".equalsIgnoreCase(m)
					|| (isCoordinator && "coordinator".equalsIgnoreCase(m))
					|| (!isCoordinator && "collaborators".equalsIgnoreCase(m))) {
				return true;
			}
		}
		return false;
	}

	// ── Advisory locks ─────────────────────────────────────────────────────

	private static final Pattern LOCK_KEY_PATTERN = Pattern.compile("^[a-z0-9][a-z0-9._:/+#=-]{0,127}$");
	static final int MAX_LOCKS_PER_CHANNEL = 256;
	static final int MAX_LOCK_PURPOSE_CHARS = 500;
	static final int MAX_LOCK_WAITERS = 32;
	static final String LOCK_REPLAY_HINT = "This is the recorded outcome of an earlier identical request. Call listLocks for the current state.";
	private static final String LOCK_COLUMNS = "channel, lock_key, owner_agent_id, owner_node_id, purpose, acquired_seq, acquired_at, renewed_at, ttl_seconds, expires_ms, waiters_json";

	private record LockRow(String channel, String lockKey, String ownerAgentId, String ownerNodeId, String purpose,
			long acquiredSeq, String acquiredAt, String renewedAt, long ttlSeconds, long expiresMs,
			List<String> waiters) {

		ChannelLock view(long nowMs) {
			return new ChannelLock(channel, lockKey, ownerAgentId, ownerNodeId, purpose, acquiredSeq, acquiredAt,
					renewedAt, ttlSeconds, Instant.ofEpochMilli(expiresMs).toString(),
					Math.max(0L, (expiresMs - nowMs + 999L) / 1000L), waiters);
		}

		LockRow with(
			String nextPurpose, String nextRenewedAt, long nextTtlSeconds, long nextExpiresMs,
			List<String> nextWaiters) {
			return new LockRow(channel, lockKey, ownerAgentId, ownerNodeId, nextPurpose, acquiredSeq, acquiredAt,
					nextRenewedAt, nextTtlSeconds, nextExpiresMs, nextWaiters);
		}
	}

	public static String normalizeLockKey(String raw) {
		if (raw == null || raw.isBlank()) {
			throw new IllegalArgumentException("Lock key is required");
		}
		String norm = raw.trim().toLowerCase(Locale.ROOT);
		if (!LOCK_KEY_PATTERN.matcher(norm).matches()) {
			throw new IllegalArgumentException("Invalid lock key '" + raw
					+ "' (start with a letter or digit, then letters, digits or . _ : / + # = -, up to 128 chars)");
		}
		return norm;
	}

	private long lockTtlSeconds(Integer requested, long fallback) {
		long max = Math.max(10L, config.lockMaxTtlSeconds());
		long ttl = requested != null && requested > 0 ? requested : fallback;
		return Math.max(10L, Math.min(max, ttl));
	}

	/**
	 * Takes the advisory lock {@code lockKey} for {@code agentId}. A lock held by another agent is
	 * an ordinary outcome, not an error: the result names the holder and the caller is added to the
	 * holder's waiter list, so the release event mentions it. A lock the caller already holds is
	 * renewed without an event.
	 */
	public LockResult acquireLock(
		String rawChannel, String rawAgentId, String rawLockKey, Integer ttlSeconds, String purpose) {
		return acquireLock(rawChannel, rawAgentId, rawLockKey, ttlSeconds, purpose, System.currentTimeMillis());
	}

	LockResult acquireLock(
		String rawChannel, String rawAgentId, String rawLockKey, Integer ttlSeconds, String purpose, long nowMs) {
		String channel = normalizeChannelName(rawChannel);
		String agentId = validateAgentId(rawAgentId, false);
		String lockKey = normalizeLockKey(rawLockKey);
		String cleanPurpose = purpose == null ? "" : purpose.trim();
		if (cleanPurpose.length() > MAX_LOCK_PURPOSE_CHARS) {
			throw new IllegalArgumentException("Lock purpose is limited to " + MAX_LOCK_PURPOSE_CHARS + " characters");
		}
		String nowIso = Instant.ofEpochMilli(nowMs).toString();
		List<StoreMutation> emitted = new ArrayList<>();
		LockResult result;

		synchronized (writeLock) {
			try {
				var conn = writer();
				try (var tx = new WriteTransaction(conn)) {
					LockResult replay = replayLockRequestInTx(conn, "acquireLock", channel, lockKey, agentId, nowMs);
					if (replay != null) {
						return replay;
					}
					requireChannelSummary(conn, channel);
					ChannelMember member = requireLockActor(conn, channel, agentId);
					LockRow row = findLockRow(conn, channel, lockKey);
					if (row != null && !row.ownerAgentId().equals(agentId)
							&& (row.expiresMs() <= nowMs || findMember(conn, channel, row.ownerAgentId()) == null)) {
						// Lapsed or orphaned, but not swept yet. Release it for its real reason, then take it.
						releaseLockInTx(conn, row, systemReleaseReason(conn, row), TigerTeamModel.OPERATOR_ACTOR, null,
								nowIso, emitted);
						row = null;
					}
					if (row == null) {
						if (countLocksInTx(conn, channel) >= MAX_LOCKS_PER_CHANNEL) {
							throw new IllegalStateException("Channel '" + channel + "' already has "
									+ MAX_LOCKS_PER_CHANNEL + " advisory locks; release some first");
						}
						LockRow taken = insertLockInTx(conn, channel, lockKey, member, cleanPurpose,
								lockTtlSeconds(ttlSeconds, config.lockDefaultTtlSeconds()), nowMs, nowIso, emitted);
						recordLockRequestInTx(conn, "acquireLock", channel, agentId, lockKey, taken.acquiredSeq(),
								nowMs);
						result = new LockResult(true, false, false, false, false, true, taken.view(nowMs), nowIso, "");
					} else if (row.ownerAgentId().equals(agentId)) {
						// Already the caller's: a renewal. No event, so nobody is woken.
						LockRow renewed = renewLockInTx(conn, row, lockTtlSeconds(ttlSeconds, row.ttlSeconds()),
								cleanPurpose, nowMs, nowIso);
						recordLockRequestInTx(conn, "acquireLock", channel, agentId, lockKey, -row.acquiredSeq(),
								nowMs);
						result = new LockResult(true, true, true, false, false, true, renewed.view(nowMs), nowIso, "");
					} else {
						LockRow taken = addLockWaiterInTx(conn, row, agentId);
						recordLockRequestInTx(conn, "acquireLock", channel, agentId, lockKey, 0L, nowMs);
						result = new LockResult(false, false, false, false, false, false, taken.view(nowMs), nowIso,
								contentionHint(taken, agentId));
					}
					touchMemberSeen(conn, channel, agentId, nowIso);
					tx.commitHubChange();
				}
			} catch (SQLException e) {
				throw new IllegalStateException("Failed to acquire lock '" + lockKey + "' in channel " + channel, e);
			}
		}

		fireMutations(emitted);
		return result;
	}

	/**
	 * Extends the caller's lock from now. Works on a lapsed lock that has not been swept yet, so
	 * the sweep interval never costs an owner its lock. Emits no event.
	 */
	public LockResult renewLock(String rawChannel, String rawAgentId, String rawLockKey, Integer ttlSeconds) {
		return renewLock(rawChannel, rawAgentId, rawLockKey, ttlSeconds, System.currentTimeMillis());
	}

	LockResult renewLock(String rawChannel, String rawAgentId, String rawLockKey, Integer ttlSeconds, long nowMs) {
		String channel = normalizeChannelName(rawChannel);
		String agentId = validateAgentId(rawAgentId, false);
		String lockKey = normalizeLockKey(rawLockKey);
		String nowIso = Instant.ofEpochMilli(nowMs).toString();
		LockResult result;

		synchronized (writeLock) {
			try {
				var conn = writer();
				try (var tx = new WriteTransaction(conn)) {
					LockResult replay = replayLockRequestInTx(conn, "renewLock", channel, lockKey, agentId, nowMs);
					if (replay != null) {
						return replay;
					}
					requireChannelSummary(conn, channel);
					requireLockActor(conn, channel, agentId);
					LockRow row = findLockRow(conn, channel, lockKey);
					if (row == null) {
						recordLockRequestInTx(conn, "renewLock", channel, agentId, lockKey, 0L, nowMs);
						result = new LockResult(false, false, false, false, false, false, null, nowIso,
								"No lock '" + lockKey + "' exists. Call acquireLock to take it.");
					} else {
						requireLockOwner(row, agentId, "renew");
						LockRow renewed = renewLockInTx(conn, row, lockTtlSeconds(ttlSeconds, row.ttlSeconds()), "",
								nowMs, nowIso);
						recordLockRequestInTx(conn, "renewLock", channel, agentId, lockKey, -row.acquiredSeq(), nowMs);
						result = new LockResult(false, false, true, false, false, true, renewed.view(nowMs), nowIso,
								"");
					}
					touchMemberSeen(conn, channel, agentId, nowIso);
					tx.commitHubChange();
				}
			} catch (SQLException e) {
				throw new IllegalStateException("Failed to renew lock '" + lockKey + "' in channel " + channel, e);
			}
		}
		return result;
	}

	/**
	 * Releases the caller's lock. A lock that does not exist is reported, not treated as an error.
	 */
	public LockResult releaseLock(String rawChannel, String rawAgentId, String rawLockKey) {
		return releaseLock(rawChannel, rawAgentId, rawLockKey, System.currentTimeMillis());
	}

	LockResult releaseLock(String rawChannel, String rawAgentId, String rawLockKey, long nowMs) {
		String channel = normalizeChannelName(rawChannel);
		String agentId = validateAgentId(rawAgentId, false);
		String lockKey = normalizeLockKey(rawLockKey);
		String nowIso = Instant.ofEpochMilli(nowMs).toString();
		List<StoreMutation> emitted = new ArrayList<>();
		LockResult result;

		synchronized (writeLock) {
			try {
				var conn = writer();
				try (var tx = new WriteTransaction(conn)) {
					LockResult replay = replayLockRequestInTx(conn, "releaseLock", channel, lockKey, agentId, nowMs);
					if (replay != null) {
						return replay;
					}
					requireChannelSummary(conn, channel);
					requireLockActor(conn, channel, agentId);
					LockRow row = findLockRow(conn, channel, lockKey);
					if (row == null) {
						recordLockRequestInTx(conn, "releaseLock", channel, agentId, lockKey, 0L, nowMs);
						result = new LockResult(false, false, false, false, false, false, null, nowIso,
								"No lock '" + lockKey + "' exists, so there was nothing to release.");
					} else {
						requireLockOwner(row, agentId, "release");
						ChannelEvent ev = releaseLockInTx(conn, row, "released", agentId, null, nowIso, emitted);
						recordLockRequestInTx(conn, "releaseLock", channel, agentId, lockKey, ev.seq(), nowMs);
						result = new LockResult(false, false, false, true, false, false, row.view(nowMs), nowIso, "");
					}
					touchMemberSeen(conn, channel, agentId, nowIso);
					tx.commitHubChange();
				}
			} catch (SQLException e) {
				throw new IllegalStateException("Failed to release lock '" + lockKey + "' in channel " + channel, e);
			}
		}

		fireMutations(emitted);
		return result;
	}

	/**
	 * Releases a lock whoever holds it. Only the channel {@code COORDINATOR} or the localhost
	 * operator may do this, and a reason is required because the holder is not asked.
	 */
	public LockResult forceReleaseLock(String rawChannel, String rawLockKey, String rawActorId, String reason) {
		return forceReleaseLock(rawChannel, rawLockKey, rawActorId, reason, System.currentTimeMillis());
	}

	LockResult forceReleaseLock(String rawChannel, String rawLockKey, String rawActorId, String reason, long nowMs) {
		String channel = normalizeChannelName(rawChannel);
		String actorId = validateAgentId(rawActorId, true);
		String lockKey = normalizeLockKey(rawLockKey);
		if (reason == null || reason.isBlank()) {
			throw new IllegalArgumentException("forceReleaseLock requires a reason");
		}
		String cleanReason = reason.trim();
		if (cleanReason.length() > MAX_LOCK_PURPOSE_CHARS) {
			throw new IllegalArgumentException("Reason is limited to " + MAX_LOCK_PURPOSE_CHARS + " characters");
		}
		String nowIso = Instant.ofEpochMilli(nowMs).toString();
		List<StoreMutation> emitted = new ArrayList<>();
		LockResult result;

		synchronized (writeLock) {
			try {
				var conn = writer();
				try (var tx = new WriteTransaction(conn)) {
					LockResult replay = replayLockRequestInTx(conn, "forceReleaseLock", channel, lockKey, actorId,
							nowMs);
					if (replay != null) {
						return replay;
					}
					requireChannelSummary(conn, channel);
					if (!TigerTeamModel.OPERATOR_ACTOR.equals(actorId)) {
						ChannelMember actor = findMember(conn, channel, actorId);
						if (actor == null || actor.role() != ChannelRole.COORDINATOR) {
							throw new SecurityException(
									"Only the active channel COORDINATOR or localhost Operator Console can force-release a lock");
						}
					}
					LockRow row = findLockRow(conn, channel, lockKey);
					if (row == null) {
						recordLockRequestInTx(conn, "forceReleaseLock", channel, actorId, lockKey, 0L, nowMs);
						result = new LockResult(false, false, false, false, false, false, null, nowIso,
								"No lock '" + lockKey + "' exists, so there was nothing to release.");
					} else {
						ChannelEvent ev = releaseLockInTx(conn, row, "forced", actorId, cleanReason, nowIso, emitted);
						recordLockRequestInTx(conn, "forceReleaseLock", channel, actorId, lockKey, ev.seq(), nowMs);
						result = new LockResult(false, false, false, true, false, false, row.view(nowMs), nowIso, "");
					}
					tx.commitHubChange();
				}
			} catch (SQLException e) {
				throw new IllegalStateException("Failed to force-release lock '" + lockKey + "' in channel " + channel,
						e);
			}
		}

		fireMutations(emitted);
		return result;
	}

	/**
	 * Unexpired locks of a channel, optionally narrowed to one owner or a key prefix. Read-only.
	 */
	public List<ChannelLock> listLocks(String rawChannel, String rawOwnerAgentId, String rawKeyPrefix) {
		return listLocks(rawChannel, rawOwnerAgentId, rawKeyPrefix, System.currentTimeMillis());
	}

	List<ChannelLock> listLocks(String rawChannel, String rawOwnerAgentId, String rawKeyPrefix, long nowMs) {
		String channel = normalizeChannelName(rawChannel);
		String owner = (rawOwnerAgentId == null || rawOwnerAgentId.isBlank()) ? null
				: validateAgentId(rawOwnerAgentId, false);
		String prefix = (rawKeyPrefix == null || rawKeyPrefix.isBlank()) ? null
				: rawKeyPrefix.trim().toLowerCase(Locale.ROOT);
		try (Connection conn = openConnection()) {
			requireChannelSummary(conn, channel);
			return listActiveLocksInTx(conn, channel, owner, prefix, nowMs);
		} catch (SQLException e) {
			throw new IllegalStateException("Failed to list locks in channel " + channel, e);
		}
	}

	/**
	 * The answer to {@code listLocks}, built where the locks are: {@code serverTime} is the instant
	 * {@code remainingSeconds} was computed at.
	 */
	public LockListing lockListing(String rawChannel, String rawOwnerAgentId, String rawKeyPrefix) {
		long nowMs = System.currentTimeMillis();
		return new LockListing(listLocks(rawChannel, rawOwnerAgentId, rawKeyPrefix, nowMs), true,
				Instant.ofEpochMilli(nowMs).toString(), "");
	}

	/**
	 * Gives locks that arrived in a snapshot a full lease from now. A standby never sees renewals,
	 * which emit no event, and its clock may differ from the old Hub's, so the copied expiry cannot
	 * be trusted. Locks of an {@code OFFLINE} owner keep their expiry. Rows this storage wrote
	 * itself are left alone, so a restart or a same-machine takeover extends nothing. Call once on
	 * promotion to Hub.
	 */
	public int rebaseReplicatedLockLeases(long nowMs) {
		String nowIso = Instant.ofEpochMilli(nowMs).toString();
		synchronized (writeLock) {
			try {
				var conn = writer();
				try (var tx = new WriteTransaction(conn)) {
					int rebased;
					try (PreparedStatement ps = conn.prepareStatement("""
							UPDATE channel_locks
							SET expires_ms = ? + ttl_seconds * 1000, renewed_at = ?
							WHERE replica_copy = 1 AND NOT EXISTS (
								SELECT 1 FROM channel_members m
								WHERE m.channel = channel_locks.channel AND m.agent_id = channel_locks.owner_agent_id
								  AND m.presence = 'OFFLINE')
							""")) {
						ps.setLong(1, nowMs);
						ps.setString(2, nowIso);
						rebased = ps.executeUpdate();
					}
					try (Statement st = conn.createStatement()) {
						if (st.executeUpdate("UPDATE channel_locks SET replica_copy = 0 WHERE replica_copy = 1") > 0)
							bumpState(conn);
					}
					tx.finish();
					return rebased;
				}
			} catch (SQLException e) {
				throw new IllegalStateException("Failed to re-base replicated lock leases: " + e.getMessage(), e);
			}
		}
	}

	private ChannelMember requireLockActor(Connection conn, String channel, String agentId) throws SQLException {
		ChannelMember member = findMember(conn, channel, agentId);
		if (member == null) {
			throw new SecurityException(
					"Agent '" + agentId + "' must join channel '" + channel + "' before using advisory locks");
		}
		return member;
	}

	private static void requireLockOwner(LockRow row, String agentId, String verb) {
		if (!row.ownerAgentId().equals(agentId)) {
			throw new SecurityException("Cannot " + verb + " lock '" + row.lockKey() + "' in #" + row.channel()
					+ ": it is held by '" + row.ownerAgentId() + "', not by '" + agentId + "'");
		}
	}

	private static String contentionHint(LockRow held, String agentId) {
		String listed = held.waiters().contains(agentId) ? ""
				: " The waiter list is full, so that event will not mention you.";
		return "Held by '" + held.ownerAgentId() + "'. Wait for the LOCK_RELEASED event for '" + held.lockKey()
				+ "', and call acquireLock again whenever your wait times out." + listed;
	}

	/**
	 * Returns the recorded outcome of the active request id if this lock call already ran, without
	 * touching the lock. The pointer is all that is replicated, so it carries the whole outcome: a
	 * positive value is the sequence number of the acquisition or release event, a negative one is
	 * a renewal of that generation, and zero means the call changed nothing. The result's
	 * {@code held} is read from the lock as it is now, so a replay never claims a lock that has
	 * since changed hands.
	 */
	private LockResult replayLockRequestInTx(
		Connection conn, String op, String channel, String lockKey, String callerId, long nowMs) throws SQLException {
		ProcessedRequestRecord dup = findProcessedRequestInTx(conn, activeRequestId(), op);
		if (dup == null) {
			return null;
		}
		if (!channel.equals(dup.channel()) || !lockRequestTarget(callerId, lockKey).equals(dup.targetId())) {
			// The pointer describes another caller's call or another lock. Answering from it would report that
			// outcome as this one's.
			throw new IllegalArgumentException(
					"Request ID '" + dup.requestId() + "' already used for another lock call ('" + dup.targetId()
							+ "' in channel '" + dup.channel() + "')");
		}
		String nowIso = Instant.ofEpochMilli(nowMs).toString();
		long pointer = dup.resultVersion();
		LockRow current = findLockRow(conn, channel, lockKey);
		boolean heldNow = current != null && current.ownerAgentId().equals(callerId) && current.expiresMs() > nowMs;
		boolean acquire = "acquireLock".equals(op);
		if (pointer > 0) {
			if (acquire) {
				ChannelLock lock = (current != null && current.acquiredSeq() == pointer) ? current.view(nowMs)
						: lockFromEvent(findEventBySeqInTx(conn, pointer));
				return new LockResult(true, false, false, false, true, heldNow, lock, nowIso, LOCK_REPLAY_HINT);
			}
			return new LockResult(false, false, false, true, true, heldNow,
					lockFromEvent(findEventBySeqInTx(conn, pointer)), nowIso, LOCK_REPLAY_HINT);
		}
		if (pointer < 0) {
			ChannelLock lock = (current != null && current.acquiredSeq() == -pointer) ? current.view(nowMs) : null;
			return new LockResult(acquire, acquire, true, false, true, heldNow, lock, nowIso, LOCK_REPLAY_HINT);
		}
		return new LockResult(false, false, false, false, true, heldNow, current != null ? current.view(nowMs) : null,
				nowIso, LOCK_REPLAY_HINT);
	}

	/**
	 * What a lock call stores as the target of its replay record: the caller and the lock. Neither
	 * can contain the separator.
	 */
	private static String lockRequestTarget(String callerId, String lockKey) {
		return callerId + '|' + lockKey;
	}

	private static void recordLockRequestInTx(
		Connection conn, String op, String channel, String callerId, String lockKey, long pointer, long nowMs)
			throws SQLException {
		recordProcessedRequestInTx(conn, op, channel, lockRequestTarget(callerId, lockKey), pointer, nowMs);
	}

	/** The lock as a lock event describes it. Historical: it reports no remaining time. */
	private static ChannelLock lockFromEvent(ChannelEvent ev) {
		if (ev == null || !ev.type().isLockEvent()) {
			return null;
		}
		Map<String, Object> d = ev.details();
		long generation = ev.type() == EventType.LOCK_ACQUIRED ? ev.seq() : longOf(d.get("acquiredSeq"));
		List<String> waiters = new ArrayList<>();
		if (d.get("waiters") instanceof List<?> raw) {
			for (Object w : raw) {
				waiters.add(String.valueOf(w));
			}
		}
		return new ChannelLock(ev.channel(), textOf(d.get("lockKey")), textOf(d.get("ownerAgentId")),
				textOf(d.get("ownerNodeId")), textOf(d.get("purpose")), generation, textOf(d.get("acquiredAt")),
				textOf(d.get("renewedAt")), longOf(d.get("ttlSeconds")), textOf(d.get("expiresAt")), 0L, waiters);
	}

	private static long longOf(Object value) {
		return value instanceof Number n ? n.longValue() : 0L;
	}

	private static String textOf(Object value) {
		return value == null ? "" : value.toString();
	}

	private static Map<String, Object> lockEventDetails(EventType type, String subject, String body, LockRow row) {
		Map<String, Object> details = new LinkedHashMap<>();
		// kind, eventType, subject and body make the row a readable message for a protocol 1 node.
		details.put("kind", TigerTeamModel.LOCK_EVENT_KIND);
		details.put(TigerTeamModel.LOCK_EVENT_TYPE_KEY, type.name());
		details.put("subject", subject);
		details.put("body", body);
		details.put("lockKey", row.lockKey());
		details.put("ownerAgentId", row.ownerAgentId());
		details.put("ownerNodeId", row.ownerNodeId());
		details.put("purpose", row.purpose());
		if (row.acquiredSeq() > 0) {
			details.put("acquiredSeq", row.acquiredSeq());
		}
		details.put("acquiredAt", row.acquiredAt());
		details.put("renewedAt", row.renewedAt());
		details.put("ttlSeconds", row.ttlSeconds());
		details.put("expiresAt", Instant.ofEpochMilli(row.expiresMs()).toString());
		details.put("waiters", row.waiters());
		return details;
	}

	private LockRow insertLockInTx(
		Connection conn, String channel, String lockKey, ChannelMember owner, String purpose, long ttlSeconds,
		long nowMs, String nowIso, List<StoreMutation> emitted) throws SQLException {
		LockRow draft = new LockRow(channel, lockKey, owner.agentId(), owner.ownerNodeId(), purpose, 0L, nowIso, nowIso,
				ttlSeconds, nowMs + ttlSeconds * 1000L, List.of());
		String text = owner.agentId() + " acquired lock '" + lockKey + "' in #" + channel + " for " + ttlSeconds + " s"
				+ (purpose.isEmpty() ? "" : ": " + purpose);
		ChannelEvent ev = insertEvent(conn, channel, EventType.LOCK_ACQUIRED, owner.agentId(), lockKey, text,
				lockEventDetails(EventType.LOCK_ACQUIRED, "Lock acquired: " + lockKey, text, draft),
				List.of("coordinator"), nowIso);
		try (PreparedStatement ps = conn.prepareStatement("""
				INSERT INTO channel_locks (
					channel, lock_key, owner_agent_id, owner_node_id, purpose, acquired_seq, acquired_at, renewed_at,
					ttl_seconds, expires_ms, waiters_json, replica_copy
				) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, '[]', 0)
				""")) {
			ps.setString(1, channel);
			ps.setString(2, lockKey);
			ps.setString(3, draft.ownerAgentId());
			ps.setString(4, draft.ownerNodeId());
			ps.setString(5, purpose);
			ps.setLong(6, ev.seq());
			ps.setString(7, nowIso);
			ps.setString(8, nowIso);
			ps.setLong(9, ttlSeconds);
			ps.setLong(10, draft.expiresMs());
			ps.executeUpdate();
		}
		touchChannel(conn, channel, nowIso);
		emitted.add(new StoreMutation(ev, false, null));
		return new LockRow(channel, lockKey, draft.ownerAgentId(), draft.ownerNodeId(), purpose, ev.seq(), nowIso,
				nowIso, ttlSeconds, draft.expiresMs(), List.of());
	}

	private LockRow renewLockInTx(
		Connection conn, LockRow row, long ttlSeconds, String newPurpose, long nowMs, String nowIso)
			throws SQLException {
		String purpose = (newPurpose == null || newPurpose.isEmpty()) ? row.purpose() : newPurpose;
		long expiresMs = nowMs + ttlSeconds * 1000L;
		try (PreparedStatement ps = conn.prepareStatement("""
				UPDATE channel_locks
				SET renewed_at = ?, ttl_seconds = ?, expires_ms = ?, purpose = ?, replica_copy = 0
				WHERE channel = ? AND lock_key = ? AND acquired_seq = ?
				""")) {
			ps.setString(1, nowIso);
			ps.setLong(2, ttlSeconds);
			ps.setLong(3, expiresMs);
			ps.setString(4, purpose);
			ps.setString(5, row.channel());
			ps.setString(6, row.lockKey());
			ps.setLong(7, row.acquiredSeq());
			ps.executeUpdate();
		}
		return row.with(purpose, nowIso, ttlSeconds, expiresMs, row.waiters());
	}

	private LockRow addLockWaiterInTx(Connection conn, LockRow row, String agentId) throws SQLException {
		if (row.waiters().contains(agentId) || row.waiters().size() >= MAX_LOCK_WAITERS) {
			return row;
		}
		List<String> next = new ArrayList<>(row.waiters());
		next.add(agentId);
		try (PreparedStatement ps = conn.prepareStatement(
				"UPDATE channel_locks SET waiters_json = ? WHERE channel = ? AND lock_key = ? AND acquired_seq = ?")) {
			ps.setString(1, toJson(next));
			ps.setString(2, row.channel());
			ps.setString(3, row.lockKey());
			ps.setLong(4, row.acquiredSeq());
			ps.executeUpdate();
		}
		return row.with(row.purpose(), row.renewedAt(), row.ttlSeconds(), row.expiresMs(), List.copyOf(next));
	}

	/**
	 * Deletes the lock and emits {@code LOCK_RELEASED} in the caller's transaction. {@code reason}
	 * is {@code released}, {@code forced}, {@code expired}, {@code owner-left} or
	 * {@code owner-offline}. System releases use the operator as actor so the previous owner is
	 * notified too.
	 */
	private ChannelEvent releaseLockInTx(
		Connection conn, LockRow row, String reason, String actorId, String forceReason, String nowIso,
		List<StoreMutation> emitted) throws SQLException {
		try (PreparedStatement ps = conn.prepareStatement(
				"DELETE FROM channel_locks WHERE channel = ? AND lock_key = ? AND acquired_seq = ?")) {
			ps.setString(1, row.channel());
			ps.setString(2, row.lockKey());
			ps.setLong(3, row.acquiredSeq());
			ps.executeUpdate();
		}
		boolean voluntary = "released".equals(reason);
		boolean forced = "forced".equals(reason);
		Set<String> mentions = new LinkedHashSet<>();
		if (!voluntary) {
			mentions.add(row.ownerAgentId());
		}
		mentions.addAll(row.waiters());
		if (!forced) {
			mentions.add("coordinator");
		}
		String text = "Lock '" + row.lockKey() + "' in #" + row.channel() + " released (" + reason
				+ (voluntary ? " by " : ", was held by ") + row.ownerAgentId()
				+ (forced ? ", forced by " + actorId + ": " + forceReason : "") + ")"
				+ (row.waiters().isEmpty() ? "" : " — waiting: " + String.join(", ", row.waiters()));
		Map<String, Object> details = lockEventDetails(EventType.LOCK_RELEASED, "Lock released: " + row.lockKey(), text,
				row);
		details.put("reason", reason);
		details.put("releasedBy", actorId);
		details.put("forced", forced);
		if (forceReason != null) {
			details.put("forceReason", forceReason);
		}
		ChannelEvent ev = insertEvent(conn, row.channel(), EventType.LOCK_RELEASED, actorId, row.lockKey(), text,
				details, new ArrayList<>(mentions), nowIso, !voluntary && !forced);
		touchChannel(conn, row.channel(), nowIso);
		emitted.add(new StoreMutation(ev, false, null));
		return ev;
	}

	private String systemReleaseReason(Connection conn, LockRow row) throws SQLException {
		ChannelMember owner = findMember(conn, row.channel(), row.ownerAgentId());
		if (owner == null) {
			return "owner-left";
		}
		return owner.presence() == AgentPresence.OFFLINE ? "owner-offline" : "expired";
	}

	/**
	 * Releases lapsed locks and locks whose owner is no longer a member. Hub only, every heartbeat.
	 */
	private int sweepLocksInTx(Connection conn, long nowMs, String nowIso, List<StoreMutation> emitted)
			throws SQLException {
		// A lock without its channel has nobody to tell. The cascade removes such rows; this covers a database
		// last written by a binary that did not enforce it, so one stray row cannot fail every sweep.
		try (Statement st = conn.createStatement()) {
			st.executeUpdate("DELETE FROM channel_locks WHERE NOT EXISTS ("
					+ "SELECT 1 FROM channels c WHERE c.name = channel_locks.channel)");
		}
		List<LockRow> due = new ArrayList<>();
		String sql = "SELECT " + LOCK_COLUMNS + " FROM channel_locks WHERE expires_ms <= ? OR NOT EXISTS ("
				+ "SELECT 1 FROM channel_members m WHERE m.channel = channel_locks.channel"
				+ " AND m.agent_id = channel_locks.owner_agent_id) ORDER BY channel ASC, lock_key ASC";
		try (PreparedStatement ps = conn.prepareStatement(sql)) {
			ps.setLong(1, nowMs);
			try (ResultSet rs = ps.executeQuery()) {
				while (rs.next()) {
					due.add(readLockRow(rs));
				}
			}
		}
		for (LockRow row : due) {
			releaseLockInTx(conn, row, systemReleaseReason(conn, row), TigerTeamModel.OPERATOR_ACTOR, null, nowIso,
					emitted);
		}
		return due.size();
	}

	private List<LockRow> listLockRowsOfOwnerInTx(Connection conn, String channel, String agentId) throws SQLException {
		List<LockRow> out = new ArrayList<>();
		try (PreparedStatement ps = conn.prepareStatement("SELECT " + LOCK_COLUMNS
				+ " FROM channel_locks WHERE channel = ? AND owner_agent_id = ? ORDER BY lock_key ASC")) {
			ps.setString(1, channel);
			ps.setString(2, agentId);
			try (ResultSet rs = ps.executeQuery()) {
				while (rs.next()) {
					out.add(readLockRow(rs));
				}
			}
		}
		return out;
	}

	private void releaseLocksOfOwnerInTx(
		Connection conn, String channel, String agentId, String reason, String nowIso, List<StoreMutation> emitted)
			throws SQLException {
		for (LockRow row : listLockRowsOfOwnerInTx(conn, channel, agentId)) {
			releaseLockInTx(conn, row, reason, TigerTeamModel.OPERATOR_ACTOR, null, nowIso, emitted);
		}
	}

	/**
	 * The owner just went {@code OFFLINE}: shorten its leases to the grace period. The normal sweep
	 * then releases them unless the owner rejoins first. Never extends a lease.
	 */
	private void clampLocksOfOfflineOwnerInTx(
		Connection conn, String channel, String agentId, String nowIso, List<StoreMutation> emitted)
			throws SQLException {
		long graceSeconds = Math.max(0, config.lockOfflineGraceSeconds());
		if (graceSeconds == 0) {
			releaseLocksOfOwnerInTx(conn, channel, agentId, "owner-offline", nowIso, emitted);
			return;
		}
		try (PreparedStatement ps = conn.prepareStatement("""
				UPDATE channel_locks
				SET expires_ms = MIN(expires_ms, ?)
				WHERE channel = ? AND owner_agent_id = ?
				""")) {
			ps.setLong(1, Instant.parse(nowIso).toEpochMilli() + graceSeconds * 1000L);
			ps.setString(2, channel);
			ps.setString(3, agentId);
			ps.executeUpdate();
		}
	}

	/**
	 * The owner is demonstrably alive again (it rejoined, its node reported it, or it made a call):
	 * undo the offline clamp on locks that are still running, and follow the owner to its current
	 * node. A lock gets back the end its last acquire or renewal gave it and nothing more; a lapsed
	 * lock is left to the sweep.
	 */
	private boolean restoreLocksOfLiveOwnerInTx(Connection conn, String channel, String agentId, long nowMs)
			throws SQLException {
		boolean altered = false;
		List<LockRow> rows = listLockRowsOfOwnerInTx(conn, channel, agentId);
		if (rows.isEmpty()) {
			return false;
		}
		ChannelMember owner = findMember(conn, channel, agentId);
		if (owner == null || owner.presence() == AgentPresence.OFFLINE) {
			return false;
		}
		for (LockRow row : rows) {
			if (row.expiresMs() <= nowMs) {
				continue;
			}
			long leaseEndMs;
			try {
				leaseEndMs = Instant.parse(row.renewedAt()).toEpochMilli() + row.ttlSeconds() * 1000L;
			} catch (DateTimeParseException e) {
				leaseEndMs = row.expiresMs();
			}
			if (leaseEndMs > row.expiresMs() || !owner.ownerNodeId().equals(row.ownerNodeId())) {
				try (PreparedStatement ps = conn.prepareStatement("""
						UPDATE channel_locks SET expires_ms = ?, owner_node_id = ?
						WHERE channel = ? AND lock_key = ? AND acquired_seq = ?
						""")) {
					ps.setLong(1, Math.max(leaseEndMs, row.expiresMs()));
					ps.setString(2, owner.ownerNodeId());
					ps.setString(3, row.channel());
					ps.setString(4, row.lockKey());
					ps.setLong(5, row.acquiredSeq());
					altered |= ps.executeUpdate() > 0;
				}
			}
		}
		return altered;
	}

	private static boolean hasLocksInTx(Connection conn) throws SQLException {
		try (Statement st = conn.createStatement();
				ResultSet rs = st.executeQuery("SELECT 1 FROM channel_locks LIMIT 1")) {
			return rs.next();
		}
	}

	private LockRow findLockRow(Connection conn, String channel, String lockKey) throws SQLException {
		try (PreparedStatement ps = conn.prepareStatement(
				"SELECT " + LOCK_COLUMNS + " FROM channel_locks WHERE channel = ? AND lock_key = ?")) {
			ps.setString(1, channel);
			ps.setString(2, lockKey);
			try (ResultSet rs = ps.executeQuery()) {
				return rs.next() ? readLockRow(rs) : null;
			}
		}
	}

	private static int countLocksInTx(Connection conn, String channel) throws SQLException {
		try (PreparedStatement ps = conn.prepareStatement("SELECT COUNT(*) FROM channel_locks WHERE channel = ?")) {
			ps.setString(1, channel);
			try (ResultSet rs = ps.executeQuery()) {
				return rs.next() ? rs.getInt(1) : 0;
			}
		}
	}

	List<ChannelLock> listActiveLocksInTx(
		Connection conn, String channel, String ownerAgentId, String keyPrefix, long nowMs) throws SQLException {
		List<ChannelLock> out = new ArrayList<>();
		try (PreparedStatement ps = conn.prepareStatement("SELECT " + LOCK_COLUMNS
				+ " FROM channel_locks WHERE channel = ? AND expires_ms > ? ORDER BY lock_key ASC")) {
			ps.setString(1, channel);
			ps.setLong(2, nowMs);
			try (ResultSet rs = ps.executeQuery()) {
				while (rs.next()) {
					LockRow row = readLockRow(rs);
					if ((ownerAgentId == null || ownerAgentId.equals(row.ownerAgentId()))
							&& (keyPrefix == null || row.lockKey().startsWith(keyPrefix))) {
						out.add(row.view(nowMs));
					}
				}
			}
		}
		return out;
	}

	private List<ChannelLock> exportLocksInTx(Connection conn, long nowMs) throws SQLException {
		List<ChannelLock> out = new ArrayList<>();
		try (PreparedStatement ps = conn
				.prepareStatement("SELECT " + LOCK_COLUMNS + " FROM channel_locks ORDER BY channel ASC, lock_key ASC");
				ResultSet rs = ps.executeQuery()) {
			while (rs.next()) {
				out.add(readLockRow(rs).view(nowMs));
			}
		}
		return out;
	}

	/**
	 * Replaces all local locks with the Hub's. A protocol 1 snapshot has none, which clears them.
	 */
	private void importLocksInTx(Connection conn, ClusterSnapshot snapshot) throws SQLException {
		try (Statement st = conn.createStatement()) {
			st.execute("DELETE FROM channel_locks");
		}
		Set<String> channels = new LinkedHashSet<>();
		for (ReplicatedChannelDump ch : snapshot.channels()) {
			channels.add(normalizeChannelName(ch.name()));
		}
		for (ChannelLock lock : snapshot.locks()) {
			if (lock == null || lock.channel() == null || lock.lockKey() == null || lock.ownerAgentId() == null) {
				continue;
			}
			String channel = normalizeChannelName(lock.channel());
			if (!channels.contains(channel)) {
				continue;
			}
			if (lock.expiresAt() == null) {
				continue;
			}
			long expiresMs;
			try {
				expiresMs = Instant.parse(lock.expiresAt()).toEpochMilli();
			} catch (DateTimeParseException e) {
				continue;
			}
			try (PreparedStatement ps = conn.prepareStatement(
					"""
							INSERT OR REPLACE INTO channel_locks (
								channel, lock_key, owner_agent_id, owner_node_id, purpose, acquired_seq, acquired_at, renewed_at,
								ttl_seconds, expires_ms, waiters_json, replica_copy
							) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, 1)
							""")) {
				ps.setString(1, channel);
				ps.setString(2, normalizeLockKey(lock.lockKey()));
				ps.setString(3, validateAgentId(lock.ownerAgentId(), false));
				ps.setString(4, lock.ownerNodeId());
				ps.setString(5, lock.purpose());
				ps.setLong(6, lock.acquiredSeq());
				ps.setString(7, nonBlankOr(lock.acquiredAt(), ""));
				ps.setString(8, nonBlankOr(lock.renewedAt(), nonBlankOr(lock.acquiredAt(), "")));
				// No configuration can ask for more than an int of seconds. The bound keeps a corrupt value from
				// overflowing when the lease is re-based, and never changes a value a Hub really granted.
				ps.setLong(9, Math.max(1L, Math.min(lock.ttlSeconds(), Integer.MAX_VALUE)));
				ps.setLong(10, expiresMs);
				ps.setString(11, toJson(lock.waiters()));
				ps.executeUpdate();
			}
		}
	}

	/** Writes the snapshot's replay records. The caller has emptied the table. */
	private static void insertProcessedRequestsInTx(Connection conn, ClusterSnapshot snapshot) throws SQLException {
		if (snapshot.processedRequests() == null) {
			return;
		}
		for (ProcessedRequestRecord pr : snapshot.processedRequests()) {
			if (pr == null || pr.requestId() == null || pr.requestId().isBlank()) {
				continue;
			}
			try (PreparedStatement ps = conn.prepareStatement("""
					INSERT OR REPLACE INTO processed_requests (
						request_id, op, channel, target_id, result_version, response_json, created_ms, claims_sha256
					) VALUES (?, ?, ?, ?, ?, '', ?, ?)
					""")) {
				ps.setString(1, pr.requestId());
				ps.setString(2, pr.op() != null ? pr.op() : "");
				ps.setString(3, pr.channel() != null ? pr.channel() : "");
				ps.setString(4, pr.targetId() != null ? pr.targetId() : "");
				ps.setLong(5, pr.resultVersion());
				ps.setLong(6, pr.createdAtMs());
				ps.setString(7, pr.claimsSha256());
				ps.executeUpdate();
			}
		}
	}

	private static List<ProcessedRequestRecord> readProcessedRequestsInTx(Connection conn) throws SQLException {
		List<ProcessedRequestRecord> out = new ArrayList<>();
		try (PreparedStatement ps = conn.prepareStatement(
				"SELECT request_id, op, channel, target_id, result_version, created_ms, claims_sha256 FROM processed_requests");
				ResultSet rs = ps.executeQuery()) {
			while (rs.next()) {
				out.add(new ProcessedRequestRecord(rs.getString(1), rs.getString(2), rs.getString(3), rs.getString(4),
						rs.getLong(5), rs.getLong(6), rs.getString(7)));
			}
		}
		return out;
	}

	/**
	 * Replay records as sorted text, with the defaults {@link #insertProcessedRequestsInTx}
	 * applies, so a stored set and the snapshot it came from compare equal.
	 */
	private static List<String> processedRequestSignatures(List<ProcessedRequestRecord> records) {
		List<String> out = new ArrayList<>();
		if (records != null) {
			for (ProcessedRequestRecord pr : records) {
				if (pr != null && pr.requestId() != null && !pr.requestId().isBlank()) {
					out.add(pr.requestId() + '|' + Objects.toString(pr.op(), "") + '|'
							+ Objects.toString(pr.channel(), "") + '|' + Objects.toString(pr.targetId(), "") + '|'
							+ pr.resultVersion() + '|' + pr.createdAtMs());
				}
			}
		}
		Collections.sort(out);
		return out;
	}

	private static List<String> lockSignatures(List<ChannelLock> locks) {
		List<String> out = new ArrayList<>();
		for (ChannelLock lock : locks) {
			if (lock != null) {
				out.add(lock.channel() + '|' + lock.lockKey() + '|' + lock.ownerAgentId() + '|' + lock.ownerNodeId()
						+ '|' + lock.acquiredSeq() + '|' + lock.renewedAt() + '|' + lock.ttlSeconds() + '|'
						+ lock.expiresAt() + '|' + lock.waiters() + '|' + lock.purpose());
			}
		}
		Collections.sort(out);
		return out;
	}

	private LockRow readLockRow(ResultSet rs) throws SQLException {
		List<String> waiters;
		try {
			waiters = mapper.readValue(rs.getString("waiters_json"), LIST_STRING_TYPE);
		} catch (Exception e) {
			waiters = List.of();
		}
		return new LockRow(rs.getString("channel"), rs.getString("lock_key"), rs.getString("owner_agent_id"),
				rs.getString("owner_node_id"), rs.getString("purpose"), rs.getLong("acquired_seq"),
				rs.getString("acquired_at"), rs.getString("renewed_at"), rs.getLong("ttl_seconds"),
				rs.getLong("expires_ms"), waiters != null ? List.copyOf(waiters) : List.of());
	}

	// ── Internal transactional helpers ─────────────────────────────────────

	private void createChannelInternal(
		Connection conn, String channel, String description, String creator, String initialPlanContent,
		List<StoreMutation> emitted) throws SQLException {
		createChannelInternal(conn, channel, description, creator, initialPlanContent, emitted, false);
	}

	/** {@code verbatimPlan}: a signed plan is stored as it is, without trimming. */
	private void createChannelInternal(
		Connection conn, String channel, String description, String creator, String initialPlanContent,
		List<StoreMutation> emitted, boolean verbatimPlan) throws SQLException {
		String now = Instant.now().toString();
		String desc = verbatimPlan ? description
				: nonBlankOr(description, "Multi-agent collaboration channel #" + channel);
		try (PreparedStatement ps = conn.prepareStatement("""
				INSERT INTO channels (name, description, coordinator_id, created_at, updated_at)
				VALUES (?, ?, NULL, ?, ?)
				""")) {
			ps.setString(1, channel);
			ps.setString(2, desc);
			ps.setString(3, now);
			ps.setString(4, now);
			ps.executeUpdate();
		}

		ChannelEvent createdEv = insertEvent(conn, channel, EventType.CHANNEL_CREATED, creator, channel,
				"Created channel #" + channel, Map.of("description", desc), List.of(), now);
		emitted.add(new StoreMutation(createdEv, true, null));

		String seedPlan = verbatimPlan ? initialPlanContent : nonBlankOr(initialPlanContent, "# " + channel
				+ " — Master Coordination Plan\n\n" + "- **Channel:** `" + channel + "`\n"
				+ "- **Owner Role:** `COORDINATOR` (write authority moves automatically when the coordinator changes)\n\n"
				+ "## Goals & Milestones\n\n" + "_Owned and maintained by the active channel coordinator._\n");
		upsertDocumentInternal(conn, channel, TigerTeamModel.PLAN_DOC, "text/markdown", seedPlan, 0L,
				AccessLevel.READ_WRITE, AccessLevel.READ, Map.of(), creator,
				"Seeded mandatory PLAN.md (role-owned by COORDINATOR)", now, emitted);
	}

	private DocumentSummary upsertDocumentInternal(
		Connection conn, String channel, String docName, String mimeType, String content, Long expectedVersion,
		AccessLevel coordAcc, AccessLevel collabAcc, Map<String, AccessLevel> initialAgentGrants, String actorId,
		String changeSummary, String now, List<StoreMutation> emitted) throws SQLException {
		return upsertDocumentInternal(conn, channel, docName, mimeType, content, expectedVersion, coordAcc, collabAcc,
				initialAgentGrants, actorId, changeSummary, now, emitted, Map.of());
	}

	/** {@code more} is added to the details of the event. */
	DocumentSummary upsertDocumentInternal(
		Connection conn, String channel, String docName, String mimeType, String content, Long expectedVersion,
		AccessLevel coordAcc, AccessLevel collabAcc, Map<String, AccessLevel> initialAgentGrants, String actorId,
		String changeSummary, String now, List<StoreMutation> emitted, Map<String, Object> more) throws SQLException {
		RawDocRow existing = findRawDoc(conn, channel, docName);
		if (expectedVersion != null && expectedVersion >= 0) {
			long actual = existing == null ? 0L : existing.version;
			if (actual != expectedVersion) {
				throw new IllegalStateException("Version conflict on '" + docName + "' in channel '" + channel
						+ "': expected version " + expectedVersion + " but current version is " + actual
						+ " (re-read the document before retrying)");
			}
		}

		byte[] utf8 = content.getBytes(StandardCharsets.UTF_8);
		String sha = sha256Hex(utf8);
		long nextVersion = existing == null ? 1L : (existing.version + 1L);
		boolean isNew = existing == null;

		if (isNew) {
			try (PreparedStatement ps = conn.prepareStatement("""
					INSERT INTO channel_documents (
						channel, name, mime_type, content, version, size_bytes, sha256,
						coordinator_access, collaborator_access, created_by, updated_by, created_at, updated_at
					) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
					""")) {
				ps.setString(1, channel);
				ps.setString(2, docName);
				ps.setString(3, mimeType);
				ps.setString(4, content);
				ps.setLong(5, nextVersion);
				ps.setInt(6, utf8.length);
				ps.setString(7, sha);
				ps.setString(8, coordAcc.name());
				ps.setString(9, collabAcc.name());
				ps.setString(10, actorId);
				ps.setString(11, actorId);
				ps.setString(12, now);
				ps.setString(13, now);
				ps.executeUpdate();
			}
			if (initialAgentGrants != null) {
				for (Map.Entry<String, AccessLevel> e : initialAgentGrants.entrySet()) {
					if (e.getValue() != null) {
						try (PreparedStatement ps = conn.prepareStatement("""
								INSERT INTO document_agent_permissions (channel, doc_name, agent_id, access_level)
								VALUES (?, ?, ?, ?)
								""")) {
							ps.setString(1, channel);
							ps.setString(2, docName);
							ps.setString(3, validateAgentId(e.getKey(), false));
							ps.setString(4, e.getValue().name());
							ps.executeUpdate();
						}
					}
				}
			}
		} else {
			try (PreparedStatement ps = conn.prepareStatement("""
					UPDATE channel_documents
					SET content = ?, version = ?, size_bytes = ?, sha256 = ?, updated_by = ?, updated_at = ?
					WHERE channel = ? AND name = ?
					""")) {
				ps.setString(1, content);
				ps.setLong(2, nextVersion);
				ps.setInt(3, utf8.length);
				ps.setString(4, sha);
				ps.setString(5, actorId);
				ps.setString(6, now);
				ps.setString(7, channel);
				ps.setString(8, docName);
				ps.executeUpdate();
			}
		}

		try (PreparedStatement rev = conn.prepareStatement("""
				INSERT INTO document_revisions (
					channel, doc_name, version, content, size_bytes, sha256, updated_by, summary, updated_at
				) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)
				""")) {
			rev.setString(1, channel);
			rev.setString(2, docName);
			rev.setLong(3, nextVersion);
			rev.setString(4, content);
			rev.setInt(5, utf8.length);
			rev.setString(6, sha);
			rev.setString(7, actorId);
			rev.setString(8, changeSummary);
			rev.setString(9, now);
			rev.executeUpdate();
		}

		mirrorChanges.add(() -> mirrorDocumentToDisk(channel, docName, utf8));

		Map<String, Object> details = new LinkedHashMap<>();
		details.put("document", docName);
		details.put("version", nextVersion);
		details.put("sizeBytes", utf8.length);
		details.put("sha256", sha);
		details.put("summary", changeSummary);
		details.putAll(more);
		ChannelEvent ev = insertEvent(conn, channel, isNew ? EventType.DOCUMENT_CREATED : EventType.DOCUMENT_UPDATED,
				actorId, docName,
				actorId + (isNew ? " created " : " updated ") + docName + " (v" + nextVersion + "): " + changeSummary,
				details, List.of(), now);
		emitted.add(new StoreMutation(ev, isNew, docName));

		RawDocRow saved = findRawDoc(conn, channel, docName);
		Map<String, AccessLevel> overrides = loadAgentOverrides(conn, channel, docName);
		ChannelMember actorMember = TigerTeamModel.OPERATOR_ACTOR.equals(actorId) ? null
				: findMember(conn, channel, actorId);
		AccessLevel callerAcc = computeEffectiveAccess(saved, overrides, actorId, actorMember);
		return toDocumentSummary(saved, overrides, callerAcc);
	}

	private AccessLevel computeEffectiveAccess(
		RawDocRow doc, Map<String, AccessLevel> overrides, String viewerId, ChannelMember viewerMember) {
		if (TigerTeamModel.OPERATOR_ACTOR.equals(viewerId)) {
			return AccessLevel.READ_WRITE;
		}
		if (viewerMember == null) {
			// Unjoined viewer (e.g. anonymous MCP resource read): permit read only on universally readable docs.
			return (doc.coordinatorAccess.canRead() && doc.collaboratorAccess.canRead()) ? AccessLevel.READ
					: AccessLevel.NONE;
		}
		if (TigerTeamModel.PLAN_DOC.equals(doc.name) && viewerMember.role() == ChannelRole.COORDINATOR) {
			return AccessLevel.READ_WRITE;
		}
		AccessLevel explicit = overrides.get(viewerMember.agentId());
		if (explicit != null) {
			return explicit;
		}
		return viewerMember.role() == ChannelRole.COORDINATOR ? doc.coordinatorAccess : doc.collaboratorAccess;
	}

	private ChannelState buildChannelState(Connection conn, String channel, String viewerId, int recentEvents)
			throws SQLException {
		ChannelSummary summary = requireChannelSummary(conn, channel);
		List<ChannelMember> members = listMembersInternal(conn, channel);
		ChannelMember caller = null;
		if (viewerId != null && !TigerTeamModel.OPERATOR_ACTOR.equals(viewerId)) {
			for (ChannelMember m : members) {
				if (m.agentId().equals(viewerId)) {
					caller = m;
					break;
				}
			}
		}
		List<DocumentSummary> docs = listDocumentsInternal(conn, channel, viewerId);

		List<ChannelEvent> events = new ArrayList<>();
		if (recentEvents > 0) {
			try (PreparedStatement ps = conn.prepareStatement(
					"""
							SELECT seq, channel, event_type, actor_id, target_id, summary, details_json, mentions_json, created_at, channel_seq, housekeeping
							FROM channel_events
							WHERE channel = ?
							ORDER BY seq DESC
							LIMIT ?
							""")) {
				ps.setString(1, channel);
				ps.setInt(2, Math.min(200, recentEvents));
				try (ResultSet rs = ps.executeQuery()) {
					while (rs.next()) {
						events.add(readEvent(rs));
					}
				}
			}
			Collections.reverse(events);
		}
		return new ChannelState(summary, caller, members, docs, events,
				listActiveLocksInTx(conn, channel, null, null, System.currentTimeMillis()), true,
				taskHub.summary(conn, channel, viewerId), approvals.open(conn, channel), true);
	}

	List<ChannelMember> listMembersInternal(Connection conn, String channel) throws SQLException {
		List<ChannelMember> out = new ArrayList<>();
		try (PreparedStatement ps = conn.prepareStatement(
				"""
						SELECT channel, agent_id, display_name, role, presence, owner_node_id, harness, model, effort, os, arch,
						       worktree, branch, status, active_milestone, files_touched, joined_at, last_seen_at,
						       agent_version, mcp_protocol_version, server_version, protocol_version, last_tool_call_at, waiting_until_ms,
						       session_token_hash, supports_tasks
						FROM channel_members
						WHERE channel = ?
						ORDER BY CASE WHEN role = 'COORDINATOR' THEN 0 ELSE 1 END, joined_at ASC, agent_id ASC
						""")) {
			ps.setString(1, channel);
			try (ResultSet rs = ps.executeQuery()) {
				while (rs.next()) {
					out.add(readMember(rs));
				}
			}
		}
		return out;
	}

	private List<DocumentSummary> listDocumentsInternal(Connection conn, String channel, String viewerId)
			throws SQLException {
		ChannelMember viewer = (viewerId != null && !TigerTeamModel.OPERATOR_ACTOR.equals(viewerId))
				? findMember(conn, channel, viewerId) : null;
		List<RawDocRow> rows = new ArrayList<>();
		try (PreparedStatement ps = conn.prepareStatement("""
				SELECT channel, name, mime_type, content, version, size_bytes, sha256,
				       coordinator_access, collaborator_access, created_by, updated_by, updated_at
				FROM channel_documents
				WHERE channel = ?
				ORDER BY CASE WHEN name = 'PLAN.md' THEN 0 ELSE 1 END, name ASC
				""")) {
			ps.setString(1, channel);
			try (ResultSet rs = ps.executeQuery()) {
				while (rs.next()) {
					rows.add(readRawDoc(rs));
				}
			}
		}
		List<DocumentSummary> out = new ArrayList<>(rows.size());
		for (RawDocRow row : rows) {
			Map<String, AccessLevel> overrides = loadAgentOverrides(conn, channel, row.name);
			AccessLevel access = computeEffectiveAccess(row, overrides, viewerId, viewer);
			if (access.canRead() || TigerTeamModel.OPERATOR_ACTOR.equals(viewerId)
					|| (viewer != null && viewer.role() == ChannelRole.COORDINATOR)) {
				out.add(toDocumentSummary(row, overrides, access));
			}
		}
		return out;
	}

	ChannelSummary requireChannelSummary(Connection conn, String channel) throws SQLException {
		ChannelSummary s = findChannelSummary(conn, channel);
		if (s == null) {
			throw new IllegalArgumentException("Channel '" + channel + "' does not exist");
		}
		return s;
	}

	private ChannelSummary findChannelSummary(Connection conn, String channel) throws SQLException {
		try (PreparedStatement ps = conn.prepareStatement(
				"""
						SELECT c.name, c.description, c.coordinator_id, c.created_at, c.updated_at,
						       (SELECT COUNT(*) FROM channel_members m WHERE m.channel = c.name) AS member_count,
						       (SELECT COUNT(*) FROM channel_documents d WHERE d.channel = c.name) AS doc_count,
						       COALESCE((SELECT MAX(e.seq) FROM channel_events e WHERE e.channel = c.name), 0) AS last_seq,
						       COALESCE((SELECT e.channel_seq FROM channel_events e WHERE e.channel = c.name ORDER BY e.seq DESC LIMIT 1), 0) AS last_channel_seq
						FROM channels c
						WHERE c.name = ?
						""")) {
			ps.setString(1, channel);
			try (ResultSet rs = ps.executeQuery()) {
				return rs.next() ? readChannelSummary(rs) : null;
			}
		}
	}

	ChannelMember findMember(Connection conn, String channel, String agentId) throws SQLException {
		try (PreparedStatement ps = conn.prepareStatement(
				"""
						SELECT channel, agent_id, display_name, role, presence, owner_node_id, harness, model, effort, os, arch,
						       worktree, branch, status, active_milestone, files_touched, joined_at, last_seen_at,
						       agent_version, mcp_protocol_version, server_version, protocol_version, last_tool_call_at, waiting_until_ms,
						       session_token_hash, supports_tasks
						FROM channel_members
						WHERE channel = ? AND agent_id = ?
						""")) {
			ps.setString(1, channel);
			ps.setString(2, agentId);
			try (ResultSet rs = ps.executeQuery()) {
				return rs.next() ? readMember(rs) : null;
			}
		}
	}

	private boolean documentExists(Connection conn, String channel, String docName) throws SQLException {
		try (PreparedStatement ps = conn
				.prepareStatement("SELECT 1 FROM channel_documents WHERE channel = ? AND name = ?")) {
			ps.setString(1, channel);
			ps.setString(2, docName);
			try (ResultSet rs = ps.executeQuery()) {
				return rs.next();
			}
		}
	}

	RawDocRow findRawDoc(Connection conn, String channel, String docName) throws SQLException {
		try (PreparedStatement ps = conn.prepareStatement("""
				SELECT channel, name, mime_type, content, version, size_bytes, sha256,
				       coordinator_access, collaborator_access, created_by, updated_by, updated_at
				FROM channel_documents
				WHERE channel = ? AND name = ?
				""")) {
			ps.setString(1, channel);
			ps.setString(2, docName);
			try (ResultSet rs = ps.executeQuery()) {
				return rs.next() ? readRawDoc(rs) : null;
			}
		}
	}

	Map<String, AccessLevel> loadAgentOverrides(Connection conn, String channel, String docName) throws SQLException {
		Map<String, AccessLevel> out = new LinkedHashMap<>();
		try (PreparedStatement ps = conn.prepareStatement("""
				SELECT agent_id, access_level
				FROM document_agent_permissions
				WHERE channel = ? AND doc_name = ?
				ORDER BY agent_id ASC
				""")) {
			ps.setString(1, channel);
			ps.setString(2, docName);
			try (ResultSet rs = ps.executeQuery()) {
				while (rs.next()) {
					out.put(rs.getString("agent_id"), AccessLevel.valueOf(rs.getString("access_level")));
				}
			}
		}
		return Collections.unmodifiableMap(out);
	}

	private void updateChannelCoordinator(Connection conn, String channel, String coordinatorId, String now)
			throws SQLException {
		try (PreparedStatement ps = conn
				.prepareStatement("UPDATE channels SET coordinator_id = ?, updated_at = ? WHERE name = ?")) {
			ps.setString(1, coordinatorId);
			ps.setString(2, now);
			ps.setString(3, channel);
			ps.executeUpdate();
		}
	}

	void touchChannel(Connection conn, String channel, String now) throws SQLException {
		try (PreparedStatement ps = conn.prepareStatement("UPDATE channels SET updated_at = ? WHERE name = ?")) {
			ps.setString(1, now);
			ps.setString(2, channel);
			ps.executeUpdate();
		}
	}

	private void touchMemberSeen(Connection conn, String channel, String agentId, String now) throws SQLException {
		long leaseExpiresMs = System.currentTimeMillis() + defaultLeaseDurationMs();
		try (PreparedStatement ps = conn.prepareStatement("""
				UPDATE channel_members
				SET presence = 'ONLINE', lease_expires_ms = MAX(lease_expires_ms, ?), last_seen_at = ?
				WHERE channel = ? AND agent_id = ?
				""")) {
			ps.setLong(1, leaseExpiresMs);
			ps.setString(2, now);
			ps.setString(3, channel);
			ps.setString(4, agentId);
			ps.executeUpdate();
		}
		long seenMs;
		try {
			seenMs = Instant.parse(now).toEpochMilli();
		} catch (DateTimeParseException e) {
			seenMs = System.currentTimeMillis();
		}
		restoreLocksOfLiveOwnerInTx(conn, channel, agentId, seenMs);
	}

	ChannelEvent insertEvent(
		Connection conn, String channel, EventType type, String actorId, String targetId, String summary,
		Map<String, Object> details, List<String> mentions, String now) throws SQLException {
		return insertEvent(conn, channel, type, actorId, targetId, summary, details, mentions, now, false);
	}

	/**
	 * {@code housekeeping} marks an event the server creates by itself. A stall notice and a real
	 * task change look alike, so only the caller can tell. Such events never count as lost work.
	 */
	ChannelEvent insertEvent(
		Connection conn, String channel, EventType type, String actorId, String targetId, String summary,
		Map<String, Object> details, List<String> mentions, String now, boolean housekeeping) throws SQLException {
		Map<String, Object> stored = details != null ? new LinkedHashMap<>(details) : new LinkedHashMap<>();
		// The server also uses the operator's name for what it does by itself.
		if (TigerTeamModel.OPERATOR_ACTOR.equals(actorId) && !housekeeping) {
			OperatorAuth.mark(stored);
			// §4: whatever path an unsigned operator write took, it is refused once a Creator key exists.
			if (OperatorAuth.unsigned(stored) && operatorLockedInTx(conn))
				throw new SecurityException(
						OperatorRoutes.SIGNATURE_REQUIRED + ": " + OperatorRoutes.SIGNATURE_REQUIRED_TEXT);
		}
		String detailsJson = toJson(stored);
		String mentionsJson = toJson(mentions != null ? mentions : List.of());
		long seq;
		long channelSeq = nextChannelSeqInTx(conn, channel);
		try (PreparedStatement ps = conn.prepareStatement(
				"""
						INSERT INTO channel_events (
							channel, event_type, actor_id, target_id, summary, details_json, mentions_json, created_at, channel_seq, housekeeping
						) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
						""",
				Statement.RETURN_GENERATED_KEYS)) {
			ps.setString(1, channel);
			ps.setString(2, type.storageName());
			ps.setString(3, actorId);
			ps.setString(4, targetId);
			ps.setString(5, summary);
			ps.setString(6, detailsJson);
			ps.setString(7, mentionsJson);
			ps.setString(8, now);
			ps.setLong(9, channelSeq);
			ps.setObject(10, housekeeping ? 1 : null);
			ps.executeUpdate();
			try (ResultSet keys = ps.getGeneratedKeys()) {
				seq = keys.next() ? keys.getLong(1) : 0L;
			}
		}
		return new ChannelEvent(seq, channel, type, actorId, targetId, summary, Collections.unmodifiableMap(stored),
				mentions != null ? List.copyOf(mentions) : List.of(), now, channelSeq,
				housekeeping ? Boolean.TRUE : null);
	}

	private record MirrorKey(String channel, String name) {
	}

	private record MirrorStamp(String sha, long size, java.nio.file.attribute.FileTime modified, Object fileKey) {
	}

	private final Map<MirrorKey, MirrorStamp> checkedMirrors = new HashMap<>();

	private Map<MirrorKey, String> mirrorHashes(Connection conn) throws SQLException {
		Map<MirrorKey, String> result = new HashMap<>();
		if (config.mirrorMarkdown()) {
			try (var s = conn.createStatement();
					var rows = s.executeQuery("SELECT channel,name,sha256 FROM channel_documents")) {
				while (rows.next())
					result.put(new MirrorKey(rows.getString(1), rows.getString(2)), rows.getString(3));
			}
		}
		return result;
	}

	// Check the actual file on first use and after replacement. A previous process may
	// have stopped between committing the rows and updating the Markdown mirrors.
	private boolean mirrorMatches(MirrorKey key, String sha, int size) {
		Path file = dataDirPath.resolve("channels").resolve(key.channel()).resolve("docs").resolve(key.name());
		try {
			var attr = Files.readAttributes(file, java.nio.file.attribute.BasicFileAttributes.class,
					java.nio.file.LinkOption.NOFOLLOW_LINKS);
			if (!attr.isRegularFile() || attr.size() != size)
				return false;
			var stamp = new MirrorStamp(sha, attr.size(), attr.lastModifiedTime(), attr.fileKey());
			if (stamp.equals(checkedMirrors.get(key)))
				return true;
			if (!sha.equals(sha256Hex(Files.readAllBytes(file))))
				return false;
			checkedMirrors.put(key, stamp);
			return true;
		} catch (IOException e) {
			return false;
		}
	}

	private void updateMirrors(Map<MirrorKey, String> previous, ClusterSnapshot snapshot, boolean replaced) {
		if (!config.mirrorMarkdown())
			return;
		try {
			for (var doc : snapshot.documents()) {
				var key = new MirrorKey(normalizeChannelName(doc.channel()), normalizeDocName(doc.name()));
				boolean unchanged = doc.sha256().equals(previous.remove(key));
				if ((!replaced && !unchanged) || (unchanged && mirrorMatches(key, doc.sha256(), doc.sizeBytes())))
					continue;
				checkedMirrors.remove(key);
				mirrorDocumentToDisk(key.channel(), key.name(), doc.content().getBytes(StandardCharsets.UTF_8));
			}
			if (!replaced)
				return;
			for (var key : previous.keySet()) {
				checkedMirrors.remove(key);
				deleteMirroredDocument(key.channel(), key.name());
			}
		} catch (RuntimeException e) {
			LOG.warn("Replica committed but document mirroring failed", e);
		}
	}

	private void mirrorDocumentToDisk(String channel, String docName, byte[] utf8) {
		if (!config.mirrorMarkdown()) {
			return;
		}
		String safeChannel = normalizeChannelName(channel);
		String safeDoc = normalizeDocName(docName);
		try {
			Path channelsRoot = dataDirPath.resolve("channels").normalize();
			Path docsRoot = channelsRoot.resolve(safeChannel).resolve("docs").normalize();
			if (!docsRoot.startsWith(channelsRoot)) {
				throw new SecurityException("Refusing path escape in mirrored channel: " + channel);
			}
			Path dst = docsRoot.resolve(safeDoc).normalize();
			if (!dst.startsWith(docsRoot)) {
				throw new SecurityException("Refusing path escape in mirrored document: " + docName);
			}
			Files.createDirectories(dst.getParent());
			restrictDirectoryToOwnerOnly(channelsRoot);
			Path tmp = dst.getParent().resolve(".tmp-" + dst.getFileName() + "-" + Thread.currentThread().threadId());
			Files.write(tmp, utf8);
			restrictFileToOwnerOnly(tmp);
			try {
				Files.move(tmp, dst, StandardCopyOption.REPLACE_EXISTING, StandardCopyOption.ATOMIC_MOVE);
			} catch (AtomicMoveNotSupportedException e) {
				Files.move(tmp, dst, StandardCopyOption.REPLACE_EXISTING);
			}
		} catch (IOException e) {
			LOG.debugf(e, "Could not mirror %s/%s to disk", safeChannel, safeDoc);
		}
	}

	private void deleteMirroredDocument(String channel, String docName) {
		if (!config.mirrorMarkdown()) {
			return;
		}
		String safeChannel = normalizeChannelName(channel);
		String safeDoc = normalizeDocName(docName);
		try {
			Path channelsRoot = dataDirPath.resolve("channels").normalize();
			Path docsRoot = channelsRoot.resolve(safeChannel).resolve("docs").normalize();
			Path dst = docsRoot.resolve(safeDoc).normalize();
			if (docsRoot.startsWith(channelsRoot) && dst.startsWith(docsRoot)) {
				Files.deleteIfExists(dst);
			}
		} catch (IOException e) {
			LOG.debugf(e, "Could not remove mirrored document %s/%s", safeChannel, safeDoc);
		}
	}

	void fireMutations(List<StoreMutation> emitted) {
		for (StoreMutation m : emitted) {
			for (Consumer<StoreMutation> listener : listeners) {
				try {
					listener.accept(m);
				} catch (Exception e) {
					LOG.warn("TigerTeam mutation listener failed", e);
				}
			}
		}
	}

	private static ChannelSummary readChannelSummary(ResultSet rs) throws SQLException {
		return new ChannelSummary(rs.getString("name"), rs.getString("description"), rs.getString("coordinator_id"),
				rs.getInt("member_count"), rs.getInt("doc_count"), rs.getLong("last_seq"), rs.getString("created_at"),
				rs.getString("updated_at"), rs.getLong("last_channel_seq"));
	}

	private ChannelMember readMember(ResultSet rs) throws SQLException {
		String rawPresence = rs.getString("presence");
		AgentPresence presence;
		try {
			presence = rawPresence != null ? AgentPresence.valueOf(rawPresence) : AgentPresence.ONLINE;
		} catch (IllegalArgumentException e) {
			presence = AgentPresence.ONLINE;
		}
		String ownerNode = rs.getString("owner_node_id");
		String model = rs.getString("model");
		String effort = rs.getString("effort");
		String os = rs.getString("os");
		String arch = rs.getString("arch");
		String agentVersion = rs.getString("agent_version");
		String mcpProto = rs.getString("mcp_protocol_version");
		String serverVersion = rs.getString("server_version");
		int protoVersion = rs.getInt("protocol_version");
		String channel = rs.getString("channel");
		String agentId = rs.getString("agent_id");
		String lastCall = rs.getString("last_tool_call_at");
		boolean waiting = rs.getLong("waiting_until_ms") > System.currentTimeMillis();
		if (ownerNode != null && ownerNode.equals(localActivityNode)) {
			ChannelAgentRef sample = localActivity.apply(channel, agentId);
			waiting = sample != null && sample.waitingForEvents();
			if (sample != null && sample.lastToolCallAt().compareTo(lastCall) > 0) {
				lastCall = sample.lastToolCallAt();
			}
		}
		return new ChannelMember(channel, agentId, rs.getString("display_name"),
				ChannelRole.valueOf(rs.getString("role")), presence, ownerNode != null ? ownerNode : "",
				rs.getString("harness"), model != null ? model : "", effort != null ? effort : "", os != null ? os : "",
				arch != null ? arch : "", rs.getString("worktree"), rs.getString("branch"), rs.getString("status"),
				rs.getString("active_milestone"), rs.getString("files_touched"), rs.getString("joined_at"),
				rs.getString("last_seen_at"), agentVersion != null ? agentVersion : "",
				mcpProto != null ? mcpProto : "", serverVersion != null ? serverVersion : "", protoVersion,
				protoVersion >= 2 && presence == AgentPresence.ONLINE && waiting, protoVersion >= 2 ? lastCall : "",
				// Derived on every read and never stored, so a snapshot from an older Hub cannot erase it.
				// Only the GUID leaves the store. The hash itself stays here.
				TigerTeamTlsAndAuth.agentGuidForTokenHash(rs.getString("session_token_hash")),
				rs.getBoolean("supports_tasks"));
	}

	private static RawDocRow readRawDoc(ResultSet rs) throws SQLException {
		return new RawDocRow(rs.getString("channel"), rs.getString("name"), rs.getString("mime_type"),
				rs.getString("content"), rs.getLong("version"), rs.getInt("size_bytes"), rs.getString("sha256"),
				AccessLevel.valueOf(rs.getString("coordinator_access")),
				AccessLevel.valueOf(rs.getString("collaborator_access")), rs.getString("created_by"),
				rs.getString("updated_by"), rs.getString("updated_at"));
	}

	private static DocumentSummary toDocumentSummary(
		RawDocRow row, Map<String, AccessLevel> overrides, AccessLevel callerAccess) {
		return new DocumentSummary(row.channel, row.name, row.mimeType, row.version, row.sizeBytes, row.sha256,
				row.createdBy, row.updatedBy, row.updatedAt, callerAccess,
				new DocumentAcl(row.coordinatorAccess, row.collaboratorAccess, overrides));
	}

	ChannelEvent readEvent(ResultSet rs) throws SQLException {
		Map<String, Object> details;
		List<String> mentions;
		try {
			details = mapper.readValue(rs.getString("details_json"), MAP_TYPE);
		} catch (Exception e) {
			details = Map.of();
		}
		try {
			mentions = mapper.readValue(rs.getString("mentions_json"), LIST_STRING_TYPE);
		} catch (Exception e) {
			mentions = List.of();
		}
		return new ChannelEvent(rs.getLong("seq"), rs.getString("channel"),
				EventType.valueOf(rs.getString("event_type")), rs.getString("actor_id"), rs.getString("target_id"),
				rs.getString("summary"), details, mentions, rs.getString("created_at"), rs.getLong("channel_seq"),
				rs.getInt("housekeeping") != 0 ? Boolean.TRUE : null);
	}

	Map<String, Object> fromJson(String json) {
		try {
			return mapper.readValue(json, MAP_TYPE);
		} catch (RuntimeException e) {
			throw new IllegalStateException("Unreadable JSON in the database", e);
		}
	}

	String toJson(Object value) {
		try {
			return mapper.writeValueAsString(value);
		} catch (Exception e) {
			return "{}";
		}
	}

	static Set<String> listChannelMemberIds(Connection conn, String channel) throws SQLException {
		Set<String> ids = new LinkedHashSet<>();
		try (PreparedStatement ps = conn.prepareStatement("SELECT agent_id FROM channel_members WHERE channel = ?")) {
			ps.setString(1, channel);
			try (ResultSet rs = ps.executeQuery()) {
				while (rs.next()) {
					String id = rs.getString(1);
					if (id != null && !id.isBlank()) {
						ids.add(id);
					}
				}
			}
		}
		return ids;
	}

	private record ProseMentionCandidate(String rawToken, boolean precededBySlash, boolean followedByOpenParen,
			int atPos, int rawEnd) {
	}

	record ParsedMarkdownMentions(List<ProseMentionCandidate> proseCandidates, List<String> inlineCodeSingleMentions) {
	}

	static Set<String> extractMentions(String body, List<String> explicit) {
		return extractMentions(body, explicit, Set.of());
	}

	static Set<String> extractMentions(String body, List<String> explicit, Set<String> knownChannelMembers) {
		return resolveExtractedMentions(parseMarkdownMentionCandidates(body), explicit, knownChannelMembers,
				token -> OperatorNames.meansOperator(token, "", Set.of()));
	}

	static ParsedMarkdownMentions parseMarkdownMentionCandidates(String body) {
		if (body == null || body.isBlank()) {
			return new ParsedMarkdownMentions(List.of(), List.of());
		}
		String withoutFences = stripFencedCodeBlocks(body);
		List<String> inlineCodeMentions = new ArrayList<>();
		String stripped = stripInlineCodeSpansLinear(withoutFences, inlineCodeMentions);
		List<ProseMentionCandidate> prose = new ArrayList<>();
		Matcher matcher = MENTION_PATTERN.matcher(stripped);
		while (matcher.find()) {
			int atPos = matcher.start();
			int rawEnd = matcher.end();
			boolean precededBySlash = atPos > 0 && stripped.charAt(atPos - 1) == '/';
			boolean followedByOpenParen = rawEnd < stripped.length() && stripped.charAt(rawEnd) == '(';
			prose.add(new ProseMentionCandidate(matcher.group(1), precededBySlash, followedByOpenParen, atPos, rawEnd));
		}
		return new ParsedMarkdownMentions(prose, inlineCodeMentions);
	}

	private static Set<String> resolveExtractedMentions(
		ParsedMarkdownMentions parsed, List<String> explicit, Set<String> knownChannelMembers,
		Predicate<String> meansOperator) {
		Map<String, String> canonicalByLower = new HashMap<>();
		for (String reserved : RESERVED_MENTION_TARGETS) {
			canonicalByLower.put(reserved, reserved);
		}
		if (knownChannelMembers != null) {
			for (String memberId : knownChannelMembers) {
				if (memberId != null && !memberId.isBlank()
						&& !TigerTeamModel.OPERATOR_ACTOR.equalsIgnoreCase(memberId)) {
					canonicalByLower.put(memberId.toLowerCase(Locale.ROOT), memberId);
				}
			}
		}

		Set<String> out = new LinkedHashSet<>();
		if (explicit != null) {
			for (String m : explicit) {
				if (m != null && !m.isBlank()) {
					String cleaned = m.trim().startsWith("@") ? m.trim().substring(1) : m.trim();
					if (meansOperator.test(cleaned)) {
						out.add(TigerTeamModel.OPERATOR_ACTOR);
					} else if (AGENT_ID_PATTERN.matcher(cleaned).matches()) {
						String canonical = canonicalByLower.get(cleaned.toLowerCase(Locale.ROOT));
						out.add(canonical != null ? canonical : cleaned);
					}
				}
			}
		}

		int lastAcceptedMentionEnd = -1;
		for (ProseMentionCandidate c : parsed.proseCandidates()) {
			if (c.followedByOpenParen()) {
				continue;
			}
			if (c.precededBySlash() && c.atPos() - 1 != lastAcceptedMentionEnd) {
				continue;
			}
			String raw = c.rawToken();
			String exactKnown = meansOperator.test(raw) ? TigerTeamModel.OPERATOR_ACTOR
					: canonicalByLower.get(raw.toLowerCase(Locale.ROOT));
			if (exactKnown != null) {
				out.add(exactKnown);
				lastAcceptedMentionEnd = c.rawEnd();
				continue;
			}
			String trimmed = raw;
			while (trimmed.endsWith(".")) {
				trimmed = trimmed.substring(0, trimmed.length() - 1);
			}
			if (trimmed.isEmpty() || !AGENT_ID_PATTERN.matcher(trimmed).matches()) {
				continue;
			}
			String canonical = meansOperator.test(trimmed) ? TigerTeamModel.OPERATOR_ACTOR
					: canonicalByLower.get(trimmed.toLowerCase(Locale.ROOT));
			String accepted = null;
			if (canonical != null) {
				accepted = canonical;
			} else if (trimmed.equals(trimmed.toLowerCase(Locale.ROOT))) {
				accepted = trimmed;
			}
			if (accepted != null) {
				out.add(accepted);
				if (trimmed.length() == raw.length()) {
					lastAcceptedMentionEnd = c.atPos() + 1 + trimmed.length();
				}
			}
		}

		// P2-1 Option (a): accept standalone `@<target>` inline code spans ONLY when they name a member or reserved target.
		for (String inlineToken : parsed.inlineCodeSingleMentions()) {
			String canonical = meansOperator.test(inlineToken) ? TigerTeamModel.OPERATOR_ACTOR
					: canonicalByLower.get(inlineToken.toLowerCase(Locale.ROOT));
			if (canonical != null) {
				out.add(canonical);
			}
		}
		return out;
	}

	static String stripMarkdownCode(String markdown) {
		if (markdown == null || markdown.isEmpty()) {
			return "";
		}
		String withoutFences = stripFencedCodeBlocks(markdown);
		return stripInlineCodeSpansLinear(withoutFences, null);
	}

	private static String stripFencedCodeBlocks(String markdown) {
		StringBuilder out = new StringBuilder(markdown.length());
		boolean inFence = false;
		char activeFenceChar = 0;
		int activeFenceLen = 0;
		int len = markdown.length();
		int lineStart = 0;
		while (lineStart < len) {
			int nl = markdown.indexOf('\n', lineStart);
			int lineEnd = (nl >= 0) ? nl : len;
			int contentEnd = (lineEnd > lineStart && markdown.charAt(lineEnd - 1) == '\r') ? lineEnd - 1 : lineEnd;

			int p = lineStart;
			int spaces = 0;
			while (p < contentEnd && markdown.charAt(p) == ' ' && spaces < 4) {
				spaces++;
				p++;
			}

			if (!inFence) {
				if (spaces <= 3 && p < contentEnd) {
					char c = markdown.charAt(p);
					if (c == '`' || c == '~') {
						int q = p;
						while (q < contentEnd && markdown.charAt(q) == c) {
							q++;
						}
						int runLen = q - p;
						if (runLen >= 3) {
							boolean backtickInInfo = false;
							if (c == '`') {
								for (int k = q; k < contentEnd; k++) {
									if (markdown.charAt(k) == '`') {
										backtickInInfo = true;
										break;
									}
								}
							}
							if (!backtickInInfo) {
								inFence = true;
								activeFenceChar = c;
								activeFenceLen = runLen;
								out.append('\n');
								lineStart = (nl >= 0) ? nl + 1 : len;
								continue;
							}
						}
					}
				}
				out.append(markdown, lineStart, contentEnd).append('\n');
			} else {
				boolean closesFence = false;
				if (spaces <= 3 && p < contentEnd && markdown.charAt(p) == activeFenceChar) {
					int q = p;
					while (q < contentEnd && markdown.charAt(q) == activeFenceChar) {
						q++;
					}
					if (q - p >= activeFenceLen) {
						boolean onlyWhitespaceAfter = true;
						for (int k = q; k < contentEnd; k++) {
							char after = markdown.charAt(k);
							if (after != ' ' && after != '\t') {
								onlyWhitespaceAfter = false;
								break;
							}
						}
						closesFence = onlyWhitespaceAfter;
					}
				}
				if (closesFence) {
					inFence = false;
					activeFenceChar = 0;
					activeFenceLen = 0;
				}
				out.append('\n');
			}
			lineStart = (nl >= 0) ? nl + 1 : len;
		}
		return out.toString();
	}

	private static String stripInlineCodeSpansLinear(String text, List<String> standaloneInlineMentionsOut) {
		int len = text.length();
		if (len == 0 || text.indexOf('`') < 0) {
			return text;
		}
		StringBuilder out = new StringBuilder(len);
		int segStart = 0;
		int i = 0;
		while (i < len) {
			if (text.charAt(i) == '\n') {
				int boundaryEnd = inlineCodeBlockBoundaryAfterNewline(text, i);
				if (boundaryEnd > 0) {
					processInlineSegmentLinear(text, segStart, i, out, standaloneInlineMentionsOut);
					out.append(text, i, boundaryEnd);
					segStart = boundaryEnd;
					i = boundaryEnd;
					continue;
				}
			}
			i++;
		}
		if (segStart < len) {
			processInlineSegmentLinear(text, segStart, len, out, standaloneInlineMentionsOut);
		}
		return out.toString();
	}

	private static int inlineCodeBlockBoundaryAfterNewline(String text, int nlPos) {
		int len = text.length();
		int p = nlPos + 1;
		while (p < len && (text.charAt(p) == ' ' || text.charAt(p) == '\t' || text.charAt(p) == '\r')) {
			p++;
		}
		// Blank line ends the paragraph.
		if (p < len && text.charAt(p) == '\n') {
			return p + 1;
		}
		// CommonMark list-item start (`- `, `* `, `+ `, or `1. ` / `1) ` with 0..3 leading spaces) also prevents spans crossing list items.
		int lineStart = nlPos + 1;
		int spaces = 0;
		int q = lineStart;
		while (q < len && text.charAt(q) == ' ' && spaces < 4) {
			spaces++;
			q++;
		}
		if (spaces <= 3 && q < len) {
			char c = text.charAt(q);
			if ((c == '-' || c == '*' || c == '+') && q + 1 < len
					&& (text.charAt(q + 1) == ' ' || text.charAt(q + 1) == '\t')) {
				return lineStart;
			}
			int d = q;
			while (d < len && d - q < 9 && text.charAt(d) >= '0' && text.charAt(d) <= '9') {
				d++;
			}
			if (d > q && d + 1 < len && (text.charAt(d) == '.' || text.charAt(d) == ')')
					&& (text.charAt(d + 1) == ' ' || text.charAt(d + 1) == '\t')) {
				return lineStart;
			}
		}
		return -1;
	}

	private static void processInlineSegmentLinear(
		String text, int segStart, int segEnd, StringBuilder out, List<String> standaloneInlineMentionsOut) {
		int firstTick = text.indexOf('`', segStart);
		if (firstTick < 0 || firstTick >= segEnd) {
			out.append(text, segStart, segEnd);
			return;
		}

		int[] runStarts = new int[16];
		int[] runLens = new int[16];
		int runCount = 0;
		int pos = segStart;
		while (pos < segEnd) {
			if (text.charAt(pos) != '`') {
				pos++;
				continue;
			}
			int end = pos;
			while (end < segEnd && text.charAt(end) == '`') {
				end++;
			}
			if (runCount == runStarts.length) {
				int newCap = runStarts.length * 2;
				int[] nextStarts = new int[newCap];
				int[] nextLens = new int[newCap];
				System.arraycopy(runStarts, 0, nextStarts, 0, runCount);
				System.arraycopy(runLens, 0, nextLens, 0, runCount);
				runStarts = nextStarts;
				runLens = nextLens;
			}
			runStarts[runCount] = pos;
			runLens[runCount] = end - pos;
			runCount++;
			pos = end;
		}

		if (runCount < 2) {
			out.append(text, segStart, segEnd);
			return;
		}

		Map<Integer, Deque<Integer>> indicesByLen = new HashMap<>();
		for (int r = 0; r < runCount; r++) {
			indicesByLen.computeIfAbsent(runLens[r], k -> new ArrayDeque<>()).addLast(r);
		}

		int textCursor = segStart;
		int r = 0;
		while (r < runCount) {
			int openStart = runStarts[r];
			int tickLen = runLens[r];
			out.append(text, textCursor, openStart);

			Deque<Integer> queue = indicesByLen.get(tickLen);
			while (queue != null && !queue.isEmpty() && queue.peekFirst() <= r) {
				queue.pollFirst();
			}
			if (queue != null && !queue.isEmpty()) {
				int closeRun = queue.pollFirst();
				int openEnd = openStart + tickLen;
				int closeStart = runStarts[closeRun];
				if (standaloneInlineMentionsOut != null && closeStart - openEnd <= 80) {
					extractStandaloneInlineMentionCandidate(text, openEnd, closeStart, standaloneInlineMentionsOut);
				}
				out.append(' ');
				textCursor = closeStart + tickLen;
				r = closeRun + 1;
			} else {
				int openEnd = openStart + tickLen;
				out.append(text, openStart, openEnd);
				textCursor = openEnd;
				r++;
			}
		}
		if (textCursor < segEnd) {
			out.append(text, textCursor, segEnd);
		}
	}

	private static void extractStandaloneInlineMentionCandidate(
		String text, int start, int end, List<String> standaloneInlineMentionsOut) {
		int a = start;
		int b = end;
		while (a < b && Character.isWhitespace(text.charAt(a))) {
			a++;
		}
		while (b > a && Character.isWhitespace(text.charAt(b - 1))) {
			b--;
		}
		if (b - a < 2 || b - a > 65 || text.charAt(a) != '@') {
			return;
		}
		String innerToken = text.substring(a + 1, b);
		if (AGENT_ID_PATTERN.matcher(innerToken).matches()) {
			standaloneInlineMentionsOut.add(innerToken);
		}
	}

	private static Map<String, String> stringifyOverrides(Map<String, AccessLevel> overrides) {
		Map<String, String> out = new LinkedHashMap<>();
		for (Map.Entry<String, AccessLevel> e : overrides.entrySet()) {
			out.put(e.getKey(), e.getValue().name());
		}
		return out;
	}

	private static String sha256Hex(byte[] bytes) {
		try {
			MessageDigest md = MessageDigest.getInstance("SHA-256");
			return HexFormat.of().formatHex(md.digest(bytes));
		} catch (NoSuchAlgorithmException e) {
			throw new IllegalStateException(e);
		}
	}

	private static String nonBlankOr(String candidate, String fallback) {
		return (candidate != null && !candidate.isBlank()) ? candidate.trim() : fallback;
	}

	private static String firstLinePreview(String text, int maxLen) {
		String line = text.strip().lines().findFirst().orElse("");
		return line.length() <= maxLen ? line : line.substring(0, maxLen - 1) + "…";
	}

	// ── Agent Liveness, Node Lease Heartbeats & Hot-Standby Replication ───

	public void markAgentOffline(
		String rawChannel, String rawAgentId, String expectedOwnerNodeId, String reason, long nowMs) {
		markAgentOffline(rawChannel, rawAgentId, expectedOwnerNodeId, reason, nowMs, "");
	}

	void markAgentOffline(
		String rawChannel, String rawAgentId, String expectedOwnerNodeId, String reason, long nowMs, String lastCall) {
		String channel = normalizeChannelName(rawChannel);
		String agentId = validateAgentId(rawAgentId, false);
		String nowIso = Instant.ofEpochMilli(nowMs).toString();
		List<StoreMutation> emitted = new ArrayList<>();

		synchronized (writeLock) {
			try {
				var conn = writer();
				try (var tx = new WriteTransaction(conn)) {
					markMemberOfflineInternal(conn, channel, agentId, expectedOwnerNodeId,
							nonBlankOr(reason, "MCP session closed"), nowIso, emitted,
							boundedActivity(lastCall, nowMs));
					taskHub.reconcile(conn, channel, emitted);
					tx.commitHubChange();
				}
			} catch (SQLException e) {
				throw new IllegalStateException("Failed to mark agent " + agentId + " offline", e);
			}
		}

		fireMutations(emitted);
	}

	public void recordNodeHeartbeat(NodeHeartbeatRequest req, long nowMs, long leaseDurationMs) {
		recordNodeHeartbeat(req, nowMs, leaseDurationMs, false);
	}

	/**
	 * @param keyRotationAllowed
	 *            whether the heartbeat came over the cluster's own TLS listener, which needs
	 *            {@code TIGERTEAM_AUTH_TOKEN}. Only then may it replace a machine key that is known
	 *            already.
	 */
	void recordNodeHeartbeat(NodeHeartbeatRequest req, long nowMs, long leaseDurationMs, boolean keyRotationAllowed) {
		if (req == null || req.nodeId() == null || req.nodeId().isBlank()) {
			return;
		}
		String nodeId = req.nodeId().trim();
		ClusterMode mode = req.mode() != null ? req.mode() : ClusterMode.SPOKE;
		String baseUrl = req.baseUrl() != null ? req.baseUrl().trim() : "";
		String nodeOs = PlatformInfo.normalizeOs(req.os());
		String nodeArch = PlatformInfo.normalizeArch(req.arch());
		String nodeServerVersion = PlatformInfo.normalizeVersion(req.serverVersion());
		int nodeProtoVersion = TigerTeamModel.normalizeProtocolVersion(req.protocolVersion());
		List<ChannelAgentRef> active = req.activeAgents() != null ? req.activeAgents() : List.of();
		List<ChannelAgentRef> disconnected = req.disconnectedAgents() != null ? req.disconnectedAgents() : List.of();
		long expiresAt = nowMs + Math.max(500L, leaseDurationMs);
		String nowIso = Instant.ofEpochMilli(nowMs).toString();
		List<StoreMutation> emitted = new ArrayList<>();
		boolean voterChanges = false;

		synchronized (writeLock) {
			try {
				var conn = writer();
				try (var tx = new WriteTransaction(conn)) {
					if (req.clusterId() != null && !req.clusterId().isBlank()) {
						try (Statement st = conn.createStatement();
								ResultSet rs = st.executeQuery("SELECT cluster_id FROM cluster_meta WHERE id=1")) {
							if (!rs.next() || !req.clusterId().equals(rs.getString(1)))
								throw new IllegalArgumentException("Foreign heartbeat clusterId");
						}
					}
					boolean changed = false;
					String voterStorageId = req.storageInstanceId() != null ? req.storageInstanceId().trim() : "";
					String voterUrl = (req.clusterUrl() != null && !req.clusterUrl().isBlank())
							? req.clusterUrl().trim() : baseUrl;
					if (!voterStorageId.isEmpty() && !voterUrl.isEmpty()) {
						boolean own = storageInstanceId.equals(voterStorageId);
						boolean addressed = mayReportAddresses(voterStorageId, nodeId, req.lanOwner(), nowMs,
								expiresAt);
						if (own ? mode == ClusterMode.HUB && nodeId.equals(localActivityNode) : addressed) {
							// A process without the port can have registered first. It must not hold back the one with it.
							String current = readVoterUrl(conn, voterStorageId,
									own || req.lanOwner() != null ? null : nodeId, nowMs);
							if (current == null && !own) {
								// It works as a Spoke at once. It gets a vote when it has a complete copy.
								changed = ownsVoters(conn) && ClusterVoters.complete(conn, req) && voters().admit(conn,
										voterStorageId, nodeId, voterUrl, req.reconcile(), nowMs);
							} else if (current == null
									|| (!current.isEmpty() && (!loopbackUrl(voterUrl) || loopbackUrl(current)))) {
								changed = upsertClusterVoterInTx(conn, voterStorageId, nodeId, voterUrl, nowIso,
										req.reconcile());
							}
						}
						// Only this process speaks for the key of its own store. The phone port can be held by any process
						// of a store, so its addresses come from whichever process holds it.
						boolean local = own && mode == ClusterMode.HUB && nodeId.equals(localActivityNode);
						String key = !own || local ? req.machinePublicKey() : null;
						List<String> addresses = addressed && req.operatorAddresses() != null
								&& mayReportOperatorAddresses(voterStorageId, nodeId, req.operatorAddresses(), nowMs,
										expiresAt) ? req.operatorAddresses() : null;
						if (key != null || addresses != null)
							changed |= writeVoterIdentity(conn, voterStorageId, key, addresses,
									keyRotationAllowed || local);
					}

					try (PreparedStatement ps = conn.prepareStatement(
							"""
									INSERT INTO cluster_nodes (
										node_id, mode, base_url, os, arch, active_agent_count, last_heartbeat_at, lease_expires_ms, online,
									   server_version, protocol_version, lease_receiver, lease_storage_id
									) VALUES (?, ?, ?, ?, ?, ?, ?, ?, 1, ?, ?, ?, ?)
									ON CONFLICT(node_id) DO UPDATE SET
										mode = excluded.mode,
										base_url = excluded.base_url,
										os = CASE WHEN excluded.os <> '' THEN excluded.os ELSE cluster_nodes.os END,
										arch = CASE WHEN excluded.arch <> '' THEN excluded.arch ELSE cluster_nodes.arch END,
										active_agent_count = excluded.active_agent_count,
										last_heartbeat_at = excluded.last_heartbeat_at,
										lease_expires_ms = excluded.lease_expires_ms,
										online = 1,
										server_version = CASE WHEN excluded.server_version <> '' THEN excluded.server_version ELSE cluster_nodes.server_version END,
										protocol_version = excluded.protocol_version,
									                              lease_receiver=excluded.lease_receiver,
									                              lease_storage_id=excluded.lease_storage_id
									                              WHERE mode<>excluded.mode OR base_url<>excluded.base_url OR online<>1
									                              OR active_agent_count<>excluded.active_agent_count OR protocol_version<>excluded.protocol_version
									                              OR (excluded.os<>'' AND os<>excluded.os) OR (excluded.arch<>'' AND arch<>excluded.arch)
									                              OR (excluded.server_version<>'' AND server_version<>excluded.server_version)
									""")) {
						ps.setString(1, nodeId);
						ps.setString(2, mode.name());
						ps.setString(3, baseUrl);
						ps.setString(4, nodeOs);
						ps.setString(5, nodeArch);
						ps.setInt(6, active.size());
						ps.setString(7, nowIso);
						ps.setLong(8, expiresAt);
						ps.setString(9, nodeServerVersion);
						ps.setInt(10, nodeProtoVersion);
						ps.setString(11, leases.receiver());
						ps.setString(12, voterStorageId);
						if (ps.executeUpdate() > 0)
							changed = true;
						else
							try (var timing = conn.prepareStatement(
									"""
											UPDATE cluster_nodes SET last_heartbeat_at=?,lease_expires_ms=?,lease_receiver=?,lease_storage_id=? WHERE node_id=?
											""")) {
								timing.setString(1, nowIso);
								timing.setLong(2, expiresAt);
								timing.setString(3, leases.receiver());
								timing.setString(4, voterStorageId);
								timing.setString(5, nodeId);
								timing.executeUpdate();
							}
					}
					if (!voterStorageId.isEmpty() && ownsVoters(conn))
						voterChanges = voters().heard(conn, req, voterStorageId, nowMs);
					changed |= voterChanges;

					for (ChannelAgentRef disc : disconnected) {
						if (disc != null && disc.channel() != null && disc.agentId() != null) {
							changed |= markMemberOfflineInternal(conn, normalizeChannelName(disc.channel()),
									validateAgentId(disc.agentId(), false), nodeId, "MCP session closed", nowIso,
									emitted, boundedActivity(disc.lastToolCallAt(), nowMs));
						}
					}

					if (!active.isEmpty()) {
						try (PreparedStatement ps = conn.prepareStatement("""
								UPDATE channel_members
								SET presence = 'ONLINE',
								    owner_node_id = ?,
								    persistent_session = ?,
								    lease_expires_ms = ?,
								    last_seen_at = ?,
								    server_version = CASE WHEN ? <> '' THEN ? ELSE server_version END,
								    protocol_version = ?,
								    last_tool_call_at = MAX(last_tool_call_at, ?),
								    waiting_until_ms = ?, supports_tasks = ?
								WHERE channel = ? AND agent_id = ? AND (owner_node_id = ? OR owner_node_id = '')
								""")) {
							for (ChannelAgentRef ref : active) {
								if (ref == null || ref.channel() == null || ref.agentId() == null) {
									continue;
								}
								ps.setString(1, nodeId);
								ps.setInt(2, ref.persistentSession() ? 1 : 0);
								ps.setLong(3, expiresAt);
								ps.setString(4, nowIso);
								ps.setString(5, nodeServerVersion);
								ps.setString(6, nodeServerVersion);
								ps.setInt(7, nodeProtoVersion);
								ps.setString(8,
										nodeProtoVersion >= 2 ? boundedActivity(ref.lastToolCallAt(), nowMs) : "");
								ps.setLong(9, nodeProtoVersion >= 2 && ref.waitingForEvents() ? expiresAt : 0L);
								ps.setBoolean(10, req.taskState() != null);
								ps.setString(11, normalizeChannelName(ref.channel()));
								ps.setString(12, validateAgentId(ref.agentId(), false));
								ps.setString(13, nodeId);
								var previous = changed ? null : findMember(conn, normalizeChannelName(ref.channel()),
										validateAgentId(ref.agentId(), false));
								if (ps.executeUpdate() > 0 && previous != null) {
									changed = previous.presence() != AgentPresence.ONLINE
											|| !nodeId.equals(previous.ownerNodeId())
											|| !nodeServerVersion.isEmpty()
													&& !nodeServerVersion.equals(previous.serverVersion())
											|| nodeProtoVersion != previous.protocolVersion()
											// A live wait is Hub-local and never restored by an import.
											|| (req.taskState() != null) != previous.supportsTasks();
								}
							}
						}
						// A member this node reports live keeps its locks, even if a late heartbeat had it OFFLINE.
						if (hasLocksInTx(conn)) {
							for (ChannelAgentRef ref : active) {
								if (ref != null && ref.channel() != null && ref.agentId() != null) {
									changed |= restoreLocksOfLiveOwnerInTx(conn, normalizeChannelName(ref.channel()),
											validateAgentId(ref.agentId(), false), nowMs);
								}
							}
						}
					}

					if (changed)
						bumpState(conn);
					tx.finish();
				}
			} catch (SQLException e) {
				throw new IllegalStateException("Failed to record heartbeat for node " + nodeId, e);
			}
		}

		fireMutations(emitted);
		if (mode == ClusterMode.SPOKE)
			taskHub.reported(req.storageInstanceId(), req.taskState());
		if (voterChanges)
			taskHub.votersChanged();
	}

	public void markNodeOffline(String rawDeadNodeId, String reason, long nowMs) {
		if (rawDeadNodeId == null || rawDeadNodeId.isBlank()) {
			return;
		}
		String deadNodeId = rawDeadNodeId.trim();
		String why = nonBlankOr(reason, "MCP instance disconnected");
		String nowIso = Instant.ofEpochMilli(nowMs).toString();
		List<StoreMutation> emitted = new ArrayList<>();

		synchronized (writeLock) {
			try {
				var conn = writer();
				try (var tx = new WriteTransaction(conn)) {
					if (markNodeAndHostedAgentsOfflineInternal(conn, deadNodeId, why, nowIso, emitted) > 0)
						bumpState(conn);
					tx.finish();
				}
			} catch (SQLException e) {
				throw new IllegalStateException("Failed to mark node " + deadNodeId + " offline", e);
			}
		}

		fireMutations(emitted);
	}

	/** Reset the grace clock on every promotion, including a promotion of a long-running Spoke. */
	void startHubGracePeriod(long nowMs) {
		startHubGracePeriod(nowMs, Set.of());
	}

	void startHubGracePeriod(long nowMs, Set<String> grantedStores) {
		synchronized (writeLock) {
			// A successful ballot is direct contact with these stores. Do not
			// invent node rows while waiting for the first post-election heartbeat.
			Map<String, Long> credits = new HashMap<>();
			for (String id : grantedStores)
				credits.put(id, nowMs + defaultLeaseDurationMs());
			leases = new LeaseWindow(UUID.randomUUID().toString(), Map.copyOf(credits));
			hubSinceMs = nowMs;
			lastSweepMs = nowMs;
			voters().promoted(nowMs);
		}
	}

	void stopHubPruning() {
		synchronized (writeLock) {
			hubSinceMs = Long.MAX_VALUE;
			lastSweepMs = Long.MAX_VALUE;
			voters().stopped();
		}
	}

	private int pruneOfflineMembersInTx(Connection conn, long nowMs, String nowIso, List<StoreMutation> emitted)
			throws SQLException {
		if (nowMs >= lastSweepMs && nowMs - lastSweepMs > Math.max(60000L, 3 * defaultLeaseDurationMs())) {
			hubSinceMs = nowMs;
		}
		if (nowMs >= lastSweepMs)
			lastSweepMs = nowMs;
		long since = hubSinceMs;
		long ttl = config.offlineMemberTtlSeconds() * 1000L;
		long reservedTtl = config.reservedMemberTtlSeconds() * 1000L;
		if (ttl <= 0 && reservedTtl <= 0 || nowMs < since
				|| nowMs - since < Math.max(0, config.offlineMemberStartupGraceSeconds()) * 1000L
				|| !hasLiveVoterMajority(conn, nowMs)) {
			return 0;
		}
		int changes = reservedTtl > 0 ? expireReservationsInTx(conn, nowMs - reservedTtl, nowIso, emitted) : 0;
		if (ttl <= 0) {
			return changes;
		}
		// last_seen_at is the last contact, possibly long before lease expiry. The transition event
		// travels with existing snapshots. A later reset or a preassigned seat has its own last_seen_at.
		record Candidate(String channel, String agent) {
		}
		List<Candidate> expired = new ArrayList<>();
		try (PreparedStatement ps = conn.prepareStatement("""
				SELECT m.channel, m.agent_id, m.last_seen_at,
				       (SELECT e.created_at FROM channel_events e
				        WHERE e.channel = m.channel AND e.target_id = m.agent_id AND e.event_type = 'MEMBER_OFFLINE'
				        ORDER BY e.seq DESC LIMIT 1) AS offline_at
				FROM channel_members m JOIN channels c ON c.name = m.channel
				WHERE m.presence = 'OFFLINE' AND m.role = 'COLLABORATOR'
				  AND (c.coordinator_id IS NULL OR c.coordinator_id <> m.agent_id)
				ORDER BY m.channel, m.agent_id
				"""); ResultSet rs = ps.executeQuery()) {
			while (rs.next()) {
				String seen = rs.getString("last_seen_at");
				String offline = rs.getString("offline_at");
				if (seen == null || seen.isBlank()) {
					continue;
				}
				try {
					long start = Instant.parse(seen).toEpochMilli();
					if (offline != null) {
						start = Math.max(start, Instant.parse(offline).toEpochMilli());
					}
					if (start <= nowMs - ttl) {
						expired.add(new Candidate(rs.getString("channel"), rs.getString("agent_id")));
					}
				} catch (DateTimeParseException | ArithmeticException invalidTimestamp) {
					// Never infer that a member expired from malformed legacy data.
				}
			}
		}
		for (Candidate candidate : expired) {
			removeOfflineInTx(conn, candidate.channel(), candidate.agent(), TigerTeamModel.OPERATOR_ACTOR,
					"offline timeout", true, null, nowIso, emitted);
		}
		return changes + expired.size();
	}

	private int expireReservationsInTx(Connection conn, long removedBefore, String nowIso, List<StoreMutation> emitted)
			throws SQLException {
		int changes = 0;
		for (ReplicatedReservedMember reserved : ReservedMembers.list(conn)) {
			try {
				if (Instant.parse(reserved.removedAt()).toEpochMilli() > removedBefore) {
					continue;
				}
			} catch (DateTimeParseException | ArithmeticException invalidTimestamp) {
				continue;
			}
			changes++;
			if (findMember(conn, reserved.channel(), reserved.agentId()) != null) {
				// An older Hub admitted a new member under this name. Its access is not ours to end.
				ReservedMembers.delete(conn, reserved.channel(), reserved.agentId());
				continue;
			}
			Map<String, Object> details = new LinkedHashMap<>();
			details.put("reservationExpired", true);
			endReservationInTx(conn, reserved, RESERVATION_EXPIRED, TigerTeamModel.OPERATOR_ACTOR, "The reserved name "
					+ reserved.agentId() + " in #" + reserved.channel() + " is free again (reservation expired)",
					details, nowIso, emitted);
		}
		return changes;
	}

	public int expireStaleLeases(long nowMs, String localHubNodeId) {
		return expireStaleLeases(nowMs, System.nanoTime(), localHubNodeId);
	}

	int expireStaleLeases(long nowMs, long nanos, String localHubNodeId) {
		String nowIso = Instant.ofEpochMilli(nowMs).toString();
		String hubNode = localHubNodeId != null ? localHubNodeId.trim() : "";
		List<StoreMutation> emitted = new ArrayList<>();
		int transitions = 0;
		boolean voterChanges;

		synchronized (writeLock) {
			try {
				var conn = writer();
				try (var tx = new WriteTransaction(conn)) {
					// 1. Reap remote MCP instances whose heartbeat lease has expired.
					List<String> expiredNodes = new ArrayList<>();
					try (PreparedStatement ps = conn.prepareStatement("""
							SELECT node_id
							FROM cluster_nodes
							WHERE online = 1 AND lease_expires_ms > 0 AND lease_expires_ms <= ? AND node_id <> ?
							""")) {
						ps.setLong(1, nowMs);
						ps.setString(2, hubNode);
						try (ResultSet rs = ps.executeQuery()) {
							while (rs.next()) {
								expiredNodes.add(rs.getString("node_id"));
							}
						}
					}
					for (String deadNodeId : expiredNodes) {
						transitions += markNodeAndHostedAgentsOfflineInternal(conn, deadNodeId,
								"heartbeat lease expired", nowIso, emitted);
					}

					// 2. Check individual member leases that have expired:
					// - Persistent sessions whose lease stopped renewing -> OFFLINE (with MEMBER_OFFLINE event)
					// - Stateless/transient HTTP callers idle past lease window -> IDLE (silent presence shift)
					record ExpiredMemberRow(String channel, String agentId, String ownerNodeId, boolean persistent) {
					}
					List<ExpiredMemberRow> expiredMembers = new ArrayList<>();
					try (PreparedStatement ps = conn.prepareStatement("""
							SELECT channel, agent_id, owner_node_id, persistent_session
							FROM channel_members
							WHERE presence = 'ONLINE' AND lease_expires_ms > 0 AND lease_expires_ms <= ?
							""")) {
						ps.setLong(1, nowMs);
						try (ResultSet rs = ps.executeQuery()) {
							while (rs.next()) {
								expiredMembers
										.add(new ExpiredMemberRow(rs.getString("channel"), rs.getString("agent_id"),
												rs.getString("owner_node_id"), rs.getInt("persistent_session") != 0));
							}
						}
					}

					for (ExpiredMemberRow row : expiredMembers) {
						if (row.persistent()) {
							if (markMemberOfflineInternal(conn, row.channel(), row.agentId(), row.ownerNodeId(),
									"session lease expired", nowIso, emitted)) {
								transitions++;
							}
						} else {
							try (PreparedStatement ps = conn.prepareStatement("""
									UPDATE channel_members
									SET presence = 'IDLE', waiting_until_ms = 0
									WHERE channel = ? AND agent_id = ? AND presence = 'ONLINE'
									""")) {
								ps.setString(1, row.channel());
								ps.setString(2, row.agentId());
								transitions += ps.executeUpdate();
							}
						}
					}

					transitions += pruneOfflineMembersInTx(conn, nowMs, nowIso, emitted);
					// Advisory locks: lapsed leases and locks whose owner is no longer a member.
					transitions += sweepLocksInTx(conn, nowMs, nowIso, emitted);
					transitions += approvals.sweep(conn, nowMs, emitted);

					voterChanges = ownsVoters(conn) && voters().sweep(conn, nowMs, nanos,
							ClusterVoters.DAY_MS * Math.max(0, config.voterTtlDays()));
					boolean taskChanges = taskHub.sweep(conn, nowMs, emitted, false);
					if (transitions > 0 || voterChanges || taskChanges)
						bumpState(conn);
					tx.finish();
					if (taskChanges)
						taskHub.changed();
				}
			} catch (SQLException e) {
				throw new IllegalStateException("Failed to expire stale leases", e);
			}
		}

		fireMutations(emitted);
		if (voterChanges)
			taskHub.votersChanged();
		return transitions;
	}

	public List<NodeLeaseInfo> listNodes(long nowMs) {
		List<NodeLeaseInfo> out = new ArrayList<>();
		try (Connection conn = openConnection();
				PreparedStatement ps = conn.prepareStatement(
						"""
								SELECT node_id, mode, base_url, os, arch, active_agent_count, last_heartbeat_at, lease_expires_ms, online,
								       server_version, protocol_version
								FROM cluster_nodes
								ORDER BY online DESC, CASE WHEN mode = 'HUB' THEN 0 ELSE 1 END, node_id ASC
								""");
				ResultSet rs = ps.executeQuery()) {
			while (rs.next()) {
				long expMs = rs.getLong("lease_expires_ms");
				boolean online = rs.getInt("online") != 0 && expMs > nowMs;
				ClusterMode mode;
				try {
					mode = ClusterMode.valueOf(rs.getString("mode"));
				} catch (Exception e) {
					mode = ClusterMode.SPOKE;
				}
				String os = rs.getString("os");
				String arch = rs.getString("arch");
				String serverVersion = rs.getString("server_version");
				int protoVersion = rs.getInt("protocol_version");
				out.add(new NodeLeaseInfo(rs.getString("node_id"), mode, rs.getString("base_url"), os != null ? os : "",
						arch != null ? arch : "", rs.getInt("active_agent_count"), rs.getString("last_heartbeat_at"),
						expMs > 0 ? Instant.ofEpochMilli(expMs).toString() : "", online,
						serverVersion != null ? serverVersion : "", protoVersion));
			}
			return out;
		} catch (SQLException e) {
			throw new IllegalStateException("Failed to list cluster nodes", e);
		}
	}

	private int markNodeAndHostedAgentsOfflineInternal(
		Connection conn, String deadNodeId, String reason, String nowIso, List<StoreMutation> emitted)
			throws SQLException {
		int changes = 0;
		try (PreparedStatement ps = conn.prepareStatement("""
				UPDATE cluster_nodes
				SET online = 0, active_agent_count = 0
				WHERE node_id = ? AND online = 1
				""")) {
			ps.setString(1, deadNodeId);
			changes += ps.executeUpdate();
		}

		record HostedRef(String channel, String agentId) {
		}
		List<HostedRef> hosted = new ArrayList<>();
		Set<String> affectedChannels = new LinkedHashSet<>();
		try (PreparedStatement ps = conn.prepareStatement("""
				SELECT channel, agent_id
				FROM channel_members
				WHERE owner_node_id = ? AND presence <> 'OFFLINE'
				ORDER BY channel ASC, agent_id ASC
				""")) {
			ps.setString(1, deadNodeId);
			try (ResultSet rs = ps.executeQuery()) {
				while (rs.next()) {
					String ch = rs.getString("channel");
					hosted.add(new HostedRef(ch, rs.getString("agent_id")));
					affectedChannels.add(ch);
				}
			}
		}

		for (String ch : affectedChannels) {
			List<String> channelAgents = hosted.stream().filter(h -> h.channel().equals(ch)).map(HostedRef::agentId)
					.toList();
			Map<String, Object> details = new LinkedHashMap<>();
			details.put("nodeId", deadNodeId);
			details.put("reason", reason);
			details.put("affectedAgents", channelAgents);
			ChannelEvent nodeEv = insertEvent(conn, ch, EventType.NODE_OFFLINE, TigerTeamModel.OPERATOR_ACTOR,
					deadNodeId,
					"MCP instance " + deadNodeId + " went OFFLINE (" + reason + ") — affected agents: " + channelAgents,
					details, List.of("coordinator"), nowIso, true);
			emitted.add(new StoreMutation(nodeEv, false, null));
			touchChannel(conn, ch, nowIso);
		}

		for (HostedRef ref : hosted) {
			if (markMemberOfflineInternal(conn, ref.channel(), ref.agentId(), deadNodeId, reason, nowIso, emitted)) {
				changes++;
			}
		}
		return changes;
	}

	private boolean markMemberOfflineInternal(
		Connection conn, String channel, String agentId, String expectedOwnerNodeId, String reason, String nowIso,
		List<StoreMutation> emitted) throws SQLException {
		return markMemberOfflineInternal(conn, channel, agentId, expectedOwnerNodeId, reason, nowIso, emitted, "");
	}

	private boolean markMemberOfflineInternal(
		Connection conn, String channel, String agentId, String expectedOwnerNodeId, String reason, String nowIso,
		List<StoreMutation> emitted, String finalCall) throws SQLException {
		ChannelMember existing = findMember(conn, channel, agentId);
		if (existing == null || existing.presence() == AgentPresence.OFFLINE) {
			return false;
		}
		if (expectedOwnerNodeId != null && !expectedOwnerNodeId.isBlank() && !existing.ownerNodeId().isBlank()
				&& !expectedOwnerNodeId.trim().equals(existing.ownerNodeId())) {
			// Agent already reconnected on a newer node; ignore stale disconnect from previous node.
			return false;
		}

		try (PreparedStatement ps = conn.prepareStatement("""
				UPDATE channel_members
				SET presence = 'OFFLINE', lease_expires_ms = 0, waiting_until_ms = 0,
				    last_tool_call_at = MAX(last_tool_call_at, ?)
				WHERE channel = ? AND agent_id = ?
				""")) {
			ps.setString(1, existing.protocolVersion() >= 2 ? finalCall : "");
			ps.setString(2, channel);
			ps.setString(3, agentId);
			ps.executeUpdate();
		}
		touchChannel(conn, channel, nowIso);

		boolean wasCoordinator = existing.role() == ChannelRole.COORDINATOR;
		Map<String, Object> details = new LinkedHashMap<>();
		details.put("role", existing.role().name());
		details.put("wasCoordinator", wasCoordinator);
		details.put("ownerNodeId", existing.ownerNodeId());
		details.put("reason", reason);

		List<String> mentions = wasCoordinator ? List.of("all") : List.of("coordinator");
		String summaryText = agentId + " is now OFFLINE in #" + channel + " (" + reason + ")"
				+ (wasCoordinator ? " — active COORDINATOR disconnected" : "");
		ChannelEvent ev = insertEvent(conn, channel, EventType.MEMBER_OFFLINE, agentId, agentId, summaryText, details,
				mentions, nowIso, true);
		emitted.add(new StoreMutation(ev, false, null));
		clampLocksOfOfflineOwnerInTx(conn, channel, agentId, nowIso, emitted);
		return true;
	}

	public List<AgentInfo> listAgents(
		String rawOptionalChannel, String rawOptionalRole, Set<String> connectedChannelAgentKeys) {
		return listAgents(rawOptionalChannel, rawOptionalRole, null, null, null, null, connectedChannelAgentKeys);
	}

	public List<AgentInfo> listAgents(
		String rawOptionalChannel, String rawOptionalRole, String rawOptionalOs, String rawOptionalArch,
		Set<String> connectedChannelAgentKeys) {
		return listAgents(rawOptionalChannel, rawOptionalRole, rawOptionalOs, rawOptionalArch, null, null,
				connectedChannelAgentKeys);
	}

	public List<AgentInfo> listAgents(
		String rawOptionalChannel, String rawOptionalRole, String rawOptionalOs, String rawOptionalArch,
		String rawOptionalHarness, String rawOptionalModel, Set<String> connectedChannelAgentKeys) {
		String channelFilter = (rawOptionalChannel == null || rawOptionalChannel.isBlank()) ? null
				: normalizeChannelName(rawOptionalChannel);
		ChannelRole roleFilter = ChannelRole.parse(rawOptionalRole, null);
		Set<String> connected = connectedChannelAgentKeys != null ? connectedChannelAgentKeys : Set.of();

		StringBuilder sql = new StringBuilder(
				"""
						SELECT channel, agent_id, display_name, role, presence, owner_node_id, harness, model, effort, os, arch,
						       worktree, branch, status, active_milestone, files_touched, joined_at, last_seen_at,
						       agent_version, mcp_protocol_version, server_version, protocol_version, last_tool_call_at, waiting_until_ms,
						       session_token_hash, supports_tasks
						FROM channel_members
						WHERE 1 = 1
						""");
		List<String> params = new ArrayList<>();
		if (channelFilter != null) {
			sql.append(" AND channel = ?");
			params.add(channelFilter);
		}
		if (roleFilter != null) {
			sql.append(" AND role = ?");
			params.add(roleFilter.name());
		}
		sql.append(
				" ORDER BY channel ASC, CASE WHEN role = 'COORDINATOR' THEN 0 ELSE 1 END, joined_at ASC, agent_id ASC");

		List<AgentInfo> out = new ArrayList<>();
		try (Connection conn = openConnection(); PreparedStatement ps = conn.prepareStatement(sql.toString())) {
			for (int i = 0; i < params.size(); i++) {
				ps.setString(i + 1, params.get(i));
			}
			try (ResultSet rs = ps.executeQuery()) {
				while (rs.next()) {
					ChannelMember m = readMember(rs);
					if (!PlatformInfo.matchesFilter(m.os(), rawOptionalOs, true)
							|| !PlatformInfo.matchesFilter(m.arch(), rawOptionalArch, false)
							|| !PlatformInfo.matchesHarnessFilter(m.harness(), rawOptionalHarness)
							|| !PlatformInfo.matchesModelFilter(m.model(), rawOptionalModel)) {
						continue;
					}
					AgentPresence presence = connected.contains(m.channel() + "::" + m.agentId()) ? AgentPresence.ONLINE
							: m.presence();
					out.add(new AgentInfo(m.channel(), m.agentId(), m.displayName(), m.role(), presence,
							m.ownerNodeId(), m.harness(), m.model(), m.effort(), m.os(), m.arch(), m.worktree(),
							m.branch(), m.status(), m.activeMilestone(), m.filesTouched(), m.joinedAt(), m.lastSeenAt(),
							m.agentVersion(), m.mcpProtocolVersion(), m.serverVersion(), m.protocolVersion(),
							m.waitingForEvents(), m.lastToolCallAt(), m.agentGuid(), m.supportsTasks()));
				}
			}
			return out;
		} catch (SQLException e) {
			throw new IllegalStateException("Failed to list agents", e);
		}
	}

	public long globalLastEventSeq() {
		try (Connection conn = openConnection();
				PreparedStatement ps = conn.prepareStatement("SELECT COALESCE(MAX(seq), 0) FROM channel_events");
				ResultSet rs = ps.executeQuery()) {
			return rs.next() ? rs.getLong(1) : 0L;
		} catch (SQLException e) {
			return 0L;
		}
	}

	public ClusterSnapshot exportClusterSnapshot(String hubNodeId, long hubEpoch) {
		return (ClusterSnapshot) exportRows(hubNodeId, hubEpoch, null);
	}

	Object exportDelta(String hubNodeId, long hubEpoch, ReplicaDelta.Request request) {
		return exportRows(hubNodeId, hubEpoch, java.util.Objects.requireNonNull(request));
	}

	private Object exportRows(String hubNodeId, long hubEpoch, ReplicaDelta.Request request) {
		try (Connection conn = openConnection()) {
			conn.setAutoCommit(false);
			try {
				var replica = replicaHead(conn);
				long maxSeq = replica.tail();
				String exportedClusterId = replica.clusterId();
				String exportedStorageId = storageInstanceId;
				String taskStatus = "ESTABLISHED".equals(replica.tasks()) ? "ESTABLISHED" : "PENDING";
				long contentBytes = 0;
				if (request != null) {
					if (request.epoch() != hubEpoch)
						return Map.of("full", true, "reason", "different epoch");
					if (request.otherTerm(replica))
						return Map.of("full", true, "reason", "different term");
					if (request.version() > replica.version() || request.seq() > maxSeq)
						return Map.of("full", true, "reason", "position ahead");
					if (request.seq() != maxSeq) {
						try (var q = conn.prepareStatement(
								"""
										SELECT COUNT(*),SUM(bytes) FROM (
										  SELECT length(CAST(details_json AS BLOB))+length(CAST(mentions_json AS BLOB))+length(CAST(summary AS BLOB)) AS bytes
										  FROM channel_events WHERE seq>? ORDER BY seq LIMIT ?
										)
										""")) {
							q.setLong(1, request.seq());
							q.setInt(2, ReplicaDelta.MAX_EVENTS + 1);
							try (var r = q.executeQuery()) {
								if (r.next()) {
									if (r.getInt(1) > ReplicaDelta.MAX_EVENTS)
										return Map.of("full", true, "reason", "event limit");
									contentBytes = r.getLong(2);
									if (contentBytes > ReplicaDelta.MAX_BYTES)
										return Map.of("full", true, "reason", "content limit");
								}
							}
						}
					}
					if (request.version() == replica.version()) {
						// An equal version must have the same event position.
						if (request.seq() != maxSeq)
							return Map.of("full", true, "reason", "inconsistent position");
						return Map.of("unchanged", true, "hubNodeId", hubNodeId, "hubEpoch", hubEpoch, "stateVersion",
								replica.version(), "tasksState", taskStatus, "taskError",
								nonBlankOr(replica.error(), ""));
					}
				}
				List<ChannelEvent> events = new ArrayList<>();
				try (var ps = conn.prepareStatement(
						"""
								SELECT seq, channel, event_type, actor_id, target_id, summary, details_json, mentions_json, created_at, channel_seq, housekeeping
								FROM channel_events WHERE seq>? ORDER BY seq ASC
								""")) {
					ps.setLong(1, request == null ? 0 : request.seq());
					try (var rs = ps.executeQuery()) {
						while (rs.next())
							events.add(readEvent(rs));
					}
				}
				var changed = request == null ? null : ReplicaDelta.changes(events);

				List<ReplicatedChannelDump> channels = new ArrayList<>();
				try (PreparedStatement ps = conn.prepareStatement(
						"SELECT name, description, coordinator_id, created_at, updated_at FROM channels ORDER BY name ASC");
						ResultSet rs = ps.executeQuery()) {
					while (rs.next()) {
						channels.add(new ReplicatedChannelDump(rs.getString("name"), rs.getString("description"),
								rs.getString("coordinator_id"), rs.getString("created_at"),
								rs.getString("updated_at")));
					}
				}

				List<ChannelMember> members = new ArrayList<>();
				Map<String, String> memberTokenHashes = new LinkedHashMap<>();
				try (PreparedStatement ps = conn.prepareStatement(
						"""
								SELECT channel, agent_id, display_name, role, presence, owner_node_id, harness, model, effort, os, arch,
								       worktree, branch, status, active_milestone, files_touched, joined_at, last_seen_at, session_token_hash, supports_tasks,
								       agent_version, mcp_protocol_version, server_version, protocol_version, last_tool_call_at, waiting_until_ms
								FROM channel_members
								ORDER BY channel ASC, agent_id ASC
								""");
						ResultSet rs = ps.executeQuery()) {
					while (rs.next()) {
						ChannelMember member = readMember(rs);
						members.add(member);
						String tokHash = rs.getString("session_token_hash");
						if (tokHash != null && !tokHash.isEmpty()) {
							memberTokenHashes.put(member.channel() + "::" + member.agentId(), tokHash);
						}
					}
				}

				List<ReplicatedDocumentDump> documents = new ArrayList<>();
				String filter = request == null ? ""
						: """
								WHERE (channel,name) IN (SELECT channel,target_id FROM channel_events
								WHERE seq>? AND event_type IN ('DOCUMENT_CREATED','DOCUMENT_UPDATED','DOCUMENT_DELETED','PERMISSIONS_UPDATED'))
								""";
				try (PreparedStatement ps = conn.prepareStatement("""
						SELECT channel, name, mime_type, content, version, size_bytes, sha256,
						coordinator_access, collaborator_access, created_by, updated_by, created_at, updated_at
						FROM channel_documents
						""" + filter + " ORDER BY channel,name")) {
					if (request != null)
						ps.setLong(1, request.seq());
					try (ResultSet rs = ps.executeQuery()) {
						while (rs.next()) {
							String ch = rs.getString("channel");
							String docName = rs.getString("name");
							long floor = 0;
							if (changed != null) {
								floor = changed.remove(new DeletedDocument(ch, docName));
								contentBytes += rs.getLong("size_bytes");
								if (contentBytes > ReplicaDelta.MAX_BYTES)
									return Map.of("full", true, "reason", "content limit");
							}
							Map<String, AccessLevel> overrides = loadAgentOverrides(conn, ch, docName);
							List<ReplicatedRevisionDump> revs = new ArrayList<>();
							try (PreparedStatement rps = conn.prepareStatement("""
									SELECT version, content, size_bytes, sha256, updated_by, summary, updated_at
									FROM document_revisions
									WHERE channel = ? AND doc_name = ? AND version >= ?
									ORDER BY version ASC
									""")) {
								rps.setString(1, ch);
								rps.setString(2, docName);
								rps.setLong(3, floor);
								try (ResultSet rrs = rps.executeQuery()) {
									while (rrs.next()) {
										boolean duplicate = request != null
												&& rs.getString("sha256").equals(rrs.getString("sha256"));
										if (request != null && !duplicate
												&& (contentBytes += rrs.getLong("size_bytes")) > ReplicaDelta.MAX_BYTES)
											return Map.of("full", true, "reason", "content limit");
										revs.add(new ReplicatedRevisionDump(rrs.getLong("version"),
												duplicate ? null : rrs.getString("content"), rrs.getInt("size_bytes"),
												rrs.getString("sha256"), rrs.getString("updated_by"),
												rrs.getString("summary"), rrs.getString("updated_at")));
									}
								}
							}
							documents.add(new ReplicatedDocumentDump(ch, docName, rs.getString("mime_type"),
									rs.getString("content"), rs.getLong("version"), rs.getInt("size_bytes"),
									rs.getString("sha256"), AccessLevel.valueOf(rs.getString("coordinator_access")),
									AccessLevel.valueOf(rs.getString("collaborator_access")),
									rs.getString("created_by"), rs.getString("updated_by"), rs.getString("created_at"),
									rs.getString("updated_at"), overrides, revs));
						}
					}

				}

				List<ClusterVoter> voters = readVoters(conn);

				List<ProcessedRequestRecord> processedReqs = new ArrayList<>();
				try (PreparedStatement ps = conn.prepareStatement("""
						SELECT request_id, op, channel, target_id, result_version, created_ms, claims_sha256
						FROM processed_requests
						ORDER BY created_ms DESC
						LIMIT 4096
						"""); ResultSet rs = ps.executeQuery()) {
					while (rs.next()) {
						processedReqs.add(new ProcessedRequestRecord(rs.getString(1), rs.getString(2), rs.getString(3),
								rs.getString(4), rs.getLong(5), rs.getLong(6), rs.getString(7)));
					}
				}

				List<ChannelLock> locks = exportLocksInTx(conn, System.currentTimeMillis());
				List<ReplicatedReservedMember> reserved = ReservedMembers.list(conn);
				var approvalRows = ApprovalStore.export(conn, request == null ? null : request.version());
				var carriedRows = CarriedItems.export(conn, request == null ? null : request.version());
				// TT-12c §2.1.5: all key rows in a snapshot. A delta always names the digest, and brings
				// the rows only to a replica that reported another one. A replica older than TT-12c gets none.
				String operatorDigest = OperatorKeys.digest(conn);
				var operatorRows = request == null
						|| request.operatorDigest() != null && !request.operatorDigest().equals(operatorDigest)
								? OperatorKeys.all(conn) : null;
				// The names in the same way, but without a digest in the answer.
				var operatorNames = OperatorNamesStore.exportRows(conn);
				if (request != null && (request.namesDigest() == null
						|| request.namesDigest().equals(OperatorNamesStore.digest(operatorNames))))
					operatorNames = null;
				// Terms change only with the epoch. A replica that names ours has them all.
				var terms = request != null && request.term() != null ? null : ClusterHistory.export(conn, hubEpoch);

				boolean omitTasks = request != null && request.matches(replica);
				var taskData = omitTasks ? null : TigerTeamTaskReplication.export(conn, mapper);
				var taskState = omitTasks ? TigerTeamTaskReplication.state(conn, mapper) : taskData.state();
				if (request != null) {
					return new ClusterDelta(hubNodeId, hubEpoch, maxSeq, exportedClusterId, exportedStorageId, channels,
							members, memberTokenHashes, documents, events, voters, processedReqs, localProtocolVersion,
							localMinProtocolVersion, locks, omitTasks ? null : taskData.tasks(),
							omitTasks ? null : taskData.counters(), omitTasks ? null : taskData.requests(), taskStatus,
							taskState.stamp().taskEpoch(), taskState.stamp().taskRevision(),
							taskState.stamp().taskDigest(), taskState.history(),
							omitTasks ? null : taskState.ancestors(), replica.version(), replica.error(), reserved,
							request.version(), request.seq(), omitTasks, List.copyOf(changed.keySet()),
							ReplicaDelta.digest(conn), terms, replica.quietProgress(), approvalRows.records(),
							approvalRows.sessions(), approvalRows.policies(), approvalRows.ids(), carriedRows,
							operatorRows, operatorDigest, operatorNames);
				}
				return new ClusterSnapshot(hubNodeId, hubEpoch, maxSeq, dataDirPath.toString(), exportedClusterId,
						exportedStorageId, channels, members, memberTokenHashes, documents, events, voters,
						processedReqs, localProtocolVersion, localMinProtocolVersion, locks, taskData.tasks(),
						taskData.counters(), taskData.requests(), taskStatus, taskState.stamp().taskEpoch(),
						taskState.stamp().taskRevision(), taskState.stamp().taskDigest(), taskState.history(),
						taskState.ancestors(), replica.version(), replica.error(), reserved, terms,
						replica.quietProgress(), approvalRows.records(), approvalRows.sessions(),
						approvalRows.policies(), carriedRows, operatorRows, operatorNames);
			} finally {
				conn.rollback();
			}
		} catch (SQLException e) {
			throw new IllegalStateException("Failed to export cluster snapshot", e);
		}
	}

	public boolean importClusterSnapshot(ClusterSnapshot snapshot) {
		return importClusterSnapshotWithOutcome(snapshot) == SnapshotImportOutcome.APPLIED;
	}

	/**
	 * Replaces this node's hot-standby SQLite state with {@code snapshot} from the active Hub.
	 * Returns a distinct {@link SnapshotImportOutcome} so callers distinguish shared-storage and
	 * already-current replicas from rejected stale leaders.
	 */
	public SnapshotImportOutcome importClusterSnapshotWithOutcome(ClusterSnapshot snapshot) {
		var outcome = importSnapshotRows(snapshot);
		if (outcome == SnapshotImportOutcome.APPLIED || outcome == SnapshotImportOutcome.ALREADY_CURRENT)
			afterOperatorImport(snapshot.operatorKeys());
		return outcome;
	}

	/**
	 * S-1: the rows are committed first, then the trust file follows them. A failure here leaves
	 * the import in place, and the next start or import tries again.
	 */
	private void afterOperatorImport(List<OperatorKeys.PairedOperatorKey> rows) {
		if (rows == null || rows.isEmpty())
			return;
		try {
			var out = reconcileOperatorTrust();
			if (out.keyConflict())
				LOG.warn("More than one operator root is active in this cluster. This machine trusts none of them, "
						+ "and operator writes stay locked until one root is chosen.");
		} catch (RuntimeException e) {
			LOG.error("Cannot reconcile the trusted operator root after an import: " + e.getMessage());
		}
	}

	private SnapshotImportOutcome importSnapshotRows(ClusterSnapshot snapshot) {
		if (snapshot == null) {
			return SnapshotImportOutcome.REJECTED_STALE;
		}
		if (!TigerTeamModel.isClusterProtocolCompatible(localProtocolVersion, localMinProtocolVersion,
				snapshot.protocolVersion(), snapshot.minProtocolVersion())) {
			throw new IllegalStateException("Incompatible cluster snapshot protocol "
					+ TigerTeamModel.formatProtocolRange(snapshot.protocolVersion(), snapshot.minProtocolVersion())
					+ " from Hub " + snapshot.hubNodeId() + " (local supports "
					+ TigerTeamModel.formatProtocolRange(localProtocolVersion, localMinProtocolVersion)
					+ "); upgrade tigerteam-mcp-server");
		}
		long maxIncomingEventSeq = 0L;
		if (snapshot.events() != null) {
			for (ChannelEvent ev : snapshot.events()) {
				if (ev != null && ev.seq() > maxIncomingEventSeq) {
					maxIncomingEventSeq = ev.seq();
				}
			}
		}
		if (maxIncomingEventSeq > snapshot.globalLastSeq()) {
			LOG.warnf("Rejecting over-long snapshot from %s, event tail %d exceeds declared %d", snapshot.hubNodeId(),
					maxIncomingEventSeq, snapshot.globalLastSeq());
			throw new IllegalArgumentException(
					"Malformed cluster snapshot from " + snapshot.hubNodeId() + ": event tail seq="
							+ maxIncomingEventSeq + " exceeds declared globalLastSeq=" + snapshot.globalLastSeq());
		}
		// A Hub with terms reads its rows in one transaction, so this answer is damaged. Its terms would
		// claim that it holds events which are missing. Older Hubs keep the retry below.
		if (maxIncomingEventSeq < snapshot.globalLastSeq() && ClusterHistory.tail(snapshot).known()) {
			LOG.warnf("Rejecting short snapshot from %s, event tail %d is below declared %d", snapshot.hubNodeId(),
					maxIncomingEventSeq, snapshot.globalLastSeq());
			throw new IllegalArgumentException(
					"Malformed cluster snapshot from " + snapshot.hubNodeId() + ": event tail seq="
							+ maxIncomingEventSeq + " is below declared globalLastSeq=" + snapshot.globalLastSeq());
		}
		if (snapshot.hubStorageInstanceId() != null && !snapshot.hubStorageInstanceId().isBlank()
				&& snapshot.hubStorageInstanceId().equals(this.storageInstanceId)) {
			if (maxIncomingEventSeq == snapshot.globalLastSeq() && snapshot.hubEpoch() > 0L) {
				clearSharedStoragePendingSyncAtOrBelow(snapshot.hubEpoch());
				taskHub.imported(snapshot);
			}
			return SnapshotImportOutcome.SHARED_STORAGE;
		}

		synchronized (writeLock) {
			try (ImportBackup backup = new ImportBackup()) {
				var conn = writer();
				try (var tx = new WriteTransaction(conn)) {
					// Serialize the version test with every installer, including the unlocked timeout path.
					try (var writer = conn.createStatement()) {
						writer.executeUpdate("UPDATE cluster_meta SET state_version=state_version WHERE id=1");
					}
					if (localHubActive.getAsBoolean())
						return SnapshotImportOutcome.LOCAL_HUB;
					ImportHead head = readImportHead(conn, snapshot);
					if (head == null) {
						return SnapshotImportOutcome.REJECTED_STALE;
					}
					boolean backedUp = false;
					boolean tasksChanged = false;
					boolean incomplete = false;
					// False if local tasks stay that may belong to another history than the new rows.
					boolean tasksFollow = false;
					for (int attempt = 0;; attempt++) {
						if (attempt >= 6)
							throw new SQLException("Task history changed repeatedly during backup");
						backedUp = backup.prepareIfNeeded(conn, snapshot);
						if (backedUp) {
							head = readImportHead(conn, snapshot);
							if (head == null) {
								return SnapshotImportOutcome.REJECTED_STALE;
							}
						}
						var previous = replicaHead(conn);
						var local = TigerTeamTaskReplication.state(conn, mapper);
						var action = TigerTeamTaskReplication.decide(snapshot, local,
								TigerTeamTaskReplication.empty(conn));
						if (action == TigerTeamTaskReplication.Import.KEEP) {
							incomplete = previous.incomplete() && !"ESTABLISHED".equals(snapshot.tasksState());
							tasksFollow = backedUp || backup.contained || keptTasksFollow(conn, local, snapshot);
							break;
						}
						if (action == TigerTeamTaskReplication.Import.BACKUP && !backedUp && !backup.contained) {
							rollbackWriter(conn);
							boolean copied = false;
							String error = "";
							try {
								copied = TigerTeamTaskReplication.backup(conn, dataDirPath, local, mapper);
							} catch (IOException | SQLException | RuntimeException ex) {
								error = "Task backup failed. Local tasks preserved. " + ex.getMessage();
							} finally {
								conn.setAutoCommit(false);
							}
							// Lock the writer and re-read both timelines, including TT-8a's independent marker.
							try (Statement check = conn.createStatement()) {
								check.executeUpdate("UPDATE cluster_meta SET task_revision=task_revision WHERE id=1");
								try (ResultSet marker = check
										.executeQuery("SELECT isolated_writes FROM cluster_meta WHERE id=1")) {
									if (marker.next() && marker.getInt(1) != 0)
										continue;
								}
							}
							head = readImportHead(conn, snapshot);
							if (head == null) {
								return SnapshotImportOutcome.REJECTED_STALE;
							}
							if (!local.equals(TigerTeamTaskReplication.state(conn, mapper)))
								continue;
							if (!error.isEmpty()) {
								incomplete = true;
								break;
							}
							if (!copied)
								continue;
						}
						tasksChanged = TigerTeamTaskReplication.replace(conn, mapper, snapshot, local);
						incomplete = false;
						tasksFollow = true;
						break;
					}
					// A copy releases the writer lock for a while. Somebody may have been promoted meanwhile.
					if (localHubActive.getAsBoolean())
						return SnapshotImportOutcome.LOCAL_HUB;
					boolean adoptingExistingClusterIntoEmptyStore = head.adopting();
					String incomingClusterId = head.incomingClusterId();
					long pendingSyncEpoch = head.pendingSyncEpoch();
					long verifiedLogEpoch = head.verifiedLogEpoch();
					long lastImportedEpoch = head.lastImportedEpoch();
					long lastImportedSeq = head.lastImportedSeq();
					long localChannelCount = head.localChannelCount();
					long localMaxEventSeq = head.localMaxEventSeq();
					int incomingVoterCount = snapshot.voters() != null ? snapshot.voters().size() : 0;
					int incomingReqCount = snapshot.processedRequests() != null ? snapshot.processedRequests().size()
							: 0;
					long localVoterCount = 0L;
					long localReqCount = 0L;
					try (PreparedStatement ps = conn.prepareStatement(
							"SELECT (SELECT COUNT(*) FROM cluster_voters), (SELECT COUNT(*) FROM processed_requests)");
							ResultSet rs = ps.executeQuery()) {
						if (rs.next()) {
							localVoterCount = rs.getLong(1);
							localReqCount = rs.getLong(2);
						}
					}
					var before = replicaHead(conn);
					String incomingTerm = ClusterHistory.tail(snapshot).termId();
					// Rows of unknown origin must be replaced before they may carry the Hub's terms.
					boolean sameRows = before.from(snapshot.hubStorageInstanceId(), snapshot.hubEpoch())
							&& (before.term() == null || incomingTerm == null || incomingTerm.equals(before.term()));
					var local = ClusterHistory.tail(conn);
					ClusterHistory.install(conn, snapshot, tasksFollow);
					if (!before.stale() && sameRows && !before.incomplete() && !incomplete
							&& before.epoch() == snapshot.hubEpoch()
							&& (snapshot.stateVersion() == null || snapshot.stateVersion() == before.version())
							&& !backedUp && !adoptingExistingClusterIntoEmptyStore && pendingSyncEpoch == 0L
							&& verifiedLogEpoch >= snapshot.hubEpoch() && lastImportedEpoch > 0
							&& snapshot.hubEpoch() == lastImportedEpoch && snapshot.globalLastSeq() == lastImportedSeq
							&& localMaxEventSeq == snapshot.globalLastSeq()
							&& localChannelCount == snapshot.channels().size() && localVoterCount == incomingVoterCount
							&& localReqCount == incomingReqCount
							// A voter may move without causing a channel event. Ignore timestamp-only churn.
							&& voterEndpoints(readVoters(conn)).equals(voterEndpoints(snapshot.voters()))) {
						// Equal counts are not equal contents. A lock call can complete without an event (a renewal, a
						// refused acquire, a release that found nothing), and the Hub drops old replay records as it
						// adds new ones. So both the locks and the replay records can differ at an equal sequence.
						boolean locksCurrent = lockSignatures(exportLocksInTx(conn, 0L))
								.equals(lockSignatures(snapshot.locks()));
						boolean requestsCurrent = processedRequestSignatures(readProcessedRequestsInTx(conn))
								.equals(processedRequestSignatures(snapshot.processedRequests()));
						if (!locksCurrent || !requestsCurrent || tasksChanged) {
							if (tasksChanged && snapshot.members() != null) {
								try (var p = conn.prepareStatement(
										"UPDATE channel_members SET active_milestone=?, files_touched=?, last_seen_at=?, status=?,supports_tasks=? WHERE channel=? AND agent_id=?")) {
									for (var m : snapshot.members()) {
										p.setString(1, m.activeMilestone());
										p.setString(2, m.filesTouched());
										p.setString(3, m.lastSeenAt());
										p.setString(4, m.status());
										p.setBoolean(5, m.supportsTasks());
										p.setString(6, m.channel());
										p.setString(7, m.agentId());
										p.addBatch();
									}
									p.executeBatch();
								}
							}
							if (!locksCurrent) {
								importLocksInTx(conn, snapshot);
							}
							if (!requestsCurrent) {
								try (Statement st = conn.createStatement()) {
									st.execute("DELETE FROM processed_requests");
								}
								insertProcessedRequestsInTx(conn, snapshot);
							}
						}
						ReservedMembers.replace(conn, snapshot.reservedMembers());
						ApprovalStore.install(conn, snapshot.approvalRows());
						CarriedItems.install(conn, snapshot.carriedItems());
						mergeOperatorKeys(conn, snapshot.operatorKeys(), snapshot.clusterId());
						mergeOperatorNames(conn, snapshot.operatorNames(), snapshot.clusterId());
						var mirrors = mirrorHashes(conn);
						var installed = finishImport(conn, snapshot, incomplete, true);
						tx.finish();
						taskHub.adopt(installed);
						updateMirrors(mirrors, snapshot, false);
						return SnapshotImportOutcome.ALREADY_CURRENT;
					}

					List<ChannelEvent> ordered = new ArrayList<>(snapshot.events());
					ordered.sort(java.util.Comparator.comparingLong(ChannelEvent::seq));
					if (!adoptingExistingClusterIntoEmptyStore)
						recordReset(conn, local, snapshot, ordered, backup.isolatedRows);
					var previousMirrors = mirrorHashes(conn);
					Map<String, VoterIdentity> keptIdentities = Map.of();
					try (Statement st = conn.createStatement()) {
						st.execute("DELETE FROM channel_locks");
						st.execute("DELETE FROM channel_events");
						st.execute("DELETE FROM document_revisions");
						st.execute("DELETE FROM document_agent_permissions");
						st.execute("DELETE FROM channel_documents");
						st.execute("DELETE FROM channel_members");
						st.execute("DELETE FROM channels");
						st.execute("DELETE FROM processed_requests");
						if (adoptingExistingClusterIntoEmptyStore
								|| (snapshot.voters() != null && !snapshot.voters().isEmpty())) {
							// Only a copy of the same cluster may keep them: an adopted cluster brings its own.
							if (!adoptingExistingClusterIntoEmptyStore)
								keptIdentities = readVoterIdentities(conn);
							st.execute("DELETE FROM cluster_voters");
						}
						if (adoptingExistingClusterIntoEmptyStore) {
							st.execute("DELETE FROM cluster_nodes");
						}
					}

					installChannels(conn, snapshot);
					installMembers(conn, snapshot, false);
					installDocuments(conn, snapshot);
					installEvents(conn, ordered, false);
					installSmallTables(conn, snapshot, keptIdentities);
					ApprovalStore.install(conn, snapshot.approvalRows());
					CarriedItems.install(conn, snapshot.carriedItems());
					// Never deleted with the other tables: a snapshot only adds keys and revocations.
					mergeOperatorKeys(conn, snapshot.operatorKeys(), snapshot.clusterId());
					mergeOperatorNames(conn, snapshot.operatorNames(), snapshot.clusterId());

					long importedMaxSeq = ordered.isEmpty() ? 0L : ordered.get(ordered.size() - 1).seq();
					boolean seqVerified = (importedMaxSeq == snapshot.globalLastSeq());
					if (adoptingExistingClusterIntoEmptyStore) {
						try (PreparedStatement metaUpd = conn.prepareStatement("""
								UPDATE cluster_meta
								SET cluster_id = ?,
								    last_imported_epoch = ?,
								    last_imported_seq = ?,
								    local_hub_epoch = 0,
								    verified_log_epoch = ?,
								    voted_for_epoch = CASE WHEN voted_for_epoch < ? THEN ? ELSE voted_for_epoch END,
								    voted_for_node_id = '',
								    pending_sync_epoch = ?
								WHERE id = 1
								""")) {
							metaUpd.setString(1, incomingClusterId);
							metaUpd.setLong(2, snapshot.hubEpoch());
							metaUpd.setLong(3, importedMaxSeq);
							metaUpd.setLong(4, seqVerified ? snapshot.hubEpoch() : 0L);
							metaUpd.setLong(5, snapshot.hubEpoch());
							metaUpd.setLong(6, snapshot.hubEpoch());
							metaUpd.setLong(7, seqVerified ? 0L : Math.max(pendingSyncEpoch, snapshot.hubEpoch()));
							metaUpd.executeUpdate();
						}
					} else {
						try (PreparedStatement metaUpd = conn.prepareStatement("""
								UPDATE cluster_meta
								SET cluster_id = CASE WHEN ? <> '' THEN ? ELSE cluster_id END,
								    last_imported_epoch = ?,
								    last_imported_seq = ?,
								    verified_log_epoch = CASE
								        WHEN ? <> 0 AND verified_log_epoch < ? THEN ?
								        ELSE verified_log_epoch
								    END,
								    voted_for_epoch = CASE WHEN voted_for_epoch < ? THEN ? ELSE voted_for_epoch END,
								    pending_sync_epoch = CASE
								        WHEN ? <> 0 THEN 0
								        ELSE MAX(pending_sync_epoch, ?)
								    END
								WHERE id = 1
								""")) {
							metaUpd.setString(1, incomingClusterId);
							metaUpd.setString(2, incomingClusterId);
							metaUpd.setLong(3, snapshot.hubEpoch());
							metaUpd.setLong(4, importedMaxSeq);
							metaUpd.setInt(5, seqVerified ? 1 : 0);
							metaUpd.setLong(6, snapshot.hubEpoch());
							metaUpd.setLong(7, snapshot.hubEpoch());
							metaUpd.setLong(8, snapshot.hubEpoch());
							metaUpd.setLong(9, snapshot.hubEpoch());
							metaUpd.setInt(10, seqVerified ? 1 : 0);
							metaUpd.setLong(11, snapshot.hubEpoch());
							metaUpd.executeUpdate();
						}
					}

					var installed = finishImport(conn, snapshot, incomplete, seqVerified);
					tx.finish();
					deliveredTails.clear();
					// Let the keeper copy WAL frames while we update the Markdown mirrors.
					if (checkpoints != null)
						checkpoints.execute(this::checkpoint);
					backup.committed();
					taskHub.adopt(installed);
					updateMirrors(previousMirrors, snapshot, true);
					return SnapshotImportOutcome.APPLIED;
				}
			} catch (SQLException e) {
				throw new IllegalStateException("Failed to import cluster snapshot", e);
			}
		}
	}

	Outcome importDelta(ClusterDelta delta, ReplicaDelta.Request sent) throws SQLException {
		var outcome = importDeltaRows(delta, sent);
		if (outcome == Outcome.APPLIED)
			afterOperatorImport(delta.operatorKeys());
		return outcome;
	}

	private Outcome importDeltaRows(ClusterDelta delta, ReplicaDelta.Request sent) throws SQLException {
		if (delta.hubEpoch() != sent.epoch() || delta.sinceSeq() != sent.seq() || delta.sinceVersion() != sent.version()
				|| delta.stateVersion() <= sent.version() || delta.globalLastSeq() < sent.seq()
				|| storageInstanceId.equals(delta.hubStorageInstanceId()) || delta.events() == null
				|| delta.events().size() > ReplicaDelta.MAX_EVENTS || delta.channels() == null
				|| delta.members() == null || delta.documents() == null || delta.deletedDocuments() == null
				|| delta.locks() == null || delta.voters() == null || delta.voters().isEmpty()
				|| delta.processedRequests() == null
				|| !TigerTeamModel.isClusterProtocolCompatible(localProtocolVersion, localMinProtocolVersion,
						delta.protocolVersion(), delta.minProtocolVersion()))
			return Outcome.FULL;
		var rows = delta.rows();
		synchronized (writeLock) {
			try (var tx = beginWrite()) {
				var conn = tx.connection;
				if (localHubActive.getAsBoolean())
					return Outcome.LOCAL_HUB;
				var head = replicaHead(conn);
				if (!head.fresh(delta.hubEpoch()) || head.localHub() > delta.hubEpoch()
						|| !head.clusterId().equals(delta.clusterId())
						|| !head.from(delta.hubStorageInstanceId(), delta.hubEpoch()))
					return Outcome.FULL;
				// Another process may have replaced the rows since the request was sent.
				if (!java.util.Objects.equals(head.term(), sent.term()))
					return Outcome.RETRY;
				if (head.version() >= delta.stateVersion())
					return Outcome.ALREADY_CURRENT;
				if (head.version() != sent.version() || head.seq() != sent.seq())
					return Outcome.RETRY;
				if (delta.tasksUnchanged()
						&& (!sent.matches(head) || !java.util.Objects.equals(sent.history(), delta.taskHistoryId())
								|| !java.util.Objects.equals(sent.revision(), delta.taskRevision())
								|| !java.util.Objects.equals(sent.digest(), delta.taskDigest())))
					return Outcome.RETRY_TASKS;
				var local = TigerTeamTaskReplication.state(conn, mapper);
				var action = TigerTeamTaskReplication.decide(rows, local, TigerTeamTaskReplication.empty(conn));
				boolean backup = action == TigerTeamTaskReplication.Import.BACKUP;
				if (backup && !head.incomplete())
					return Outcome.FULL;
				boolean incomplete = head.incomplete() && (backup
						|| action == TigerTeamTaskReplication.Import.KEEP && !"ESTABLISHED".equals(delta.tasksState()));

				installChannels(conn, rows);
				if (!ReplicaDelta.contiguous(conn, delta.events(), sent.seq(), delta.globalLastSeq()))
					return Outcome.GAP;
				installEvents(conn, delta.events(), true);
				installMembers(conn, rows, true);
				var changes = ReplicaDelta.changes(delta.events());
				Map<MirrorKey, String> mirrors = new HashMap<>();
				var removed = new LinkedHashSet<>(changes.keySet());
				for (var doc : delta.documents()) {
					if (!removed.remove(new DeletedDocument(doc.channel(), doc.name())))
						return Outcome.FULL;
					var previous = findRawDoc(conn, doc.channel(), doc.name());
					if (previous != null)
						mirrors.put(new MirrorKey(doc.channel(), doc.name()), previous.sha256());
				}
				if (!removed.equals(new LinkedHashSet<>(delta.deletedDocuments())))
					return Outcome.FULL;
				for (var key : removed) {
					if (changes.get(key) != 0L)
						return Outcome.FULL;
					mirrors.put(new MirrorKey(normalizeChannelName(key.channel()), normalizeDocName(key.name())), "");
				}
				ReplicaDelta.clearDocuments(conn, changes);
				installDocuments(conn, rows);
				// The delta comes from the same cluster, checked above.
				var keptIdentities = readVoterIdentities(conn);
				try (var st = conn.createStatement()) {
					st.executeUpdate("DELETE FROM processed_requests");
					st.executeUpdate("DELETE FROM cluster_voters");
				}
				installSmallTables(conn, rows, keptIdentities);
				if (!ApprovalStore.install(conn, delta.approvalRows()))
					return Outcome.FULL;
				CarriedItems.install(conn, delta.carriedItems());
				mergeOperatorKeys(conn, delta.operatorKeys(), null);
				mergeOperatorNames(conn, delta.operatorNames(), null);
				operatorDigestMatches(conn, delta);
				boolean replace = action == TigerTeamTaskReplication.Import.REPLACE;
				boolean tasksFollow = replace || keptTasksFollow(conn, local, rows);
				if (replace)
					TigerTeamTaskReplication.replace(conn, mapper, rows, local);
				// The Hub leaves the terms out if this replica already named the current one.
				if (delta.terms() != null)
					ClusterHistory.install(conn, rows, tasksFollow);
				else
					ClusterHistory.progress(conn, delta.quietProgress());

				String digest = ReplicaDelta.digest(conn);
				if (!digest.equals(delta.replicaDigest())) {
					LOG.warnf("Replica digest mismatch at epoch %d version %d: local %s, Hub %s", delta.hubEpoch(),
							delta.stateVersion(), digest, delta.replicaDigest());
					return Outcome.DIGEST_MISMATCH;
				}
				try (var p = conn.prepareStatement("UPDATE cluster_meta SET last_imported_seq=? WHERE id=1")) {
					p.setLong(1, delta.globalLastSeq());
					p.executeUpdate();
				}
				var installed = finishImport(conn, rows, incomplete, true);
				if (!installed.fresh(delta.hubEpoch()))
					return Outcome.FULL;
				tx.finish();
				taskHub.adopt(installed);
				updateMirrors(mirrors, rows, true);
				return Outcome.APPLIED;
			}
		}
	}

	/**
	 * A replica that keeps a revocation its Hub has not, or a row the Hub lost, cannot match. A
	 * snapshot would not change that, because import never takes rows away. So it only warns, once
	 * for each pair of digests.
	 */
	private void operatorDigestMatches(Connection conn, ClusterDelta delta) throws SQLException {
		if (delta.operatorDigest() == null)
			return;
		String local = OperatorKeys.digest(conn);
		if (local.equals(delta.operatorDigest()))
			return;
		String pair = local + "/" + delta.operatorDigest();
		if (!pair.equals(lastOperatorDigestWarning)) {
			lastOperatorDigestWarning = pair;
			LOG.warnf(
					"The operator keys of this machine differ from those of the Hub at epoch %d (local %s, Hub %s). "
							+ "This machine keeps every key and revocation it has seen.",
					delta.hubEpoch(), local, delta.operatorDigest());
		}
	}

	private volatile String lastOperatorDigestWarning;

	private static boolean keptTasksFollow(
		Connection conn, TigerTeamTaskReplication.State local, ClusterSnapshot snapshot) throws SQLException {
		return TigerTeamTaskReplication.empty(conn) || local.history().equals(snapshot.taskHistoryId())
				&& local.stamp().taskRevision().equals(snapshot.taskRevision())
				&& local.stamp().taskDigest().equals(snapshot.taskDigest());
	}

	private static void installChannels(Connection conn, ClusterSnapshot snapshot) throws SQLException {
		for (ReplicatedChannelDump ch : snapshot.channels()) {
			String safeCh = normalizeChannelName(ch.name());
			String safeCoord = (ch.coordinatorId() != null && !ch.coordinatorId().isBlank())
					? validateAgentId(ch.coordinatorId(), false) : null;
			try (PreparedStatement ps = conn.prepareStatement(
					"""
								INSERT INTO channels (name, description, coordinator_id, created_at, updated_at)
								VALUES (?, ?, ?, ?, ?)
							ON CONFLICT(name) DO UPDATE SET description=excluded.description, coordinator_id=excluded.coordinator_id,
							created_at=excluded.created_at, updated_at=excluded.updated_at
								""")) {
				ps.setString(1, safeCh);
				ps.setString(2, ch.description());
				ps.setString(3, safeCoord);
				ps.setString(4, ch.createdAt());
				ps.setString(5, ch.updatedAt());
				ps.executeUpdate();
			}
		}
	}

	private void installMembers(Connection conn, ClusterSnapshot snapshot, boolean delta) throws SQLException {
		if (delta) {
			Set<SessionKey> retain = new LinkedHashSet<>();
			for (var m : snapshot.members())
				retain.add(new SessionKey(m.channel(), m.agentId()));
			List<SessionKey> remove = new ArrayList<>();
			try (var st = conn.createStatement();
					var rs = st.executeQuery("SELECT channel,agent_id FROM channel_members")) {
				while (rs.next()) {
					var key = new SessionKey(rs.getString(1), rs.getString(2));
					if (!retain.contains(key))
						remove.add(key);
				}
			}
			try (var ps = conn.prepareStatement("DELETE FROM channel_members WHERE channel=? AND agent_id=?")) {
				for (var key : remove) {
					ps.setString(1, key.channel());
					ps.setString(2, key.agent());
					ps.executeUpdate();
				}
			}
		}
		long importNowMs = System.currentTimeMillis();
		long importedLeaseExpiresMs = importNowMs + defaultLeaseDurationMs();
		String importNowIso = Instant.ofEpochMilli(importNowMs).toString();
		Map<String, Integer> onlineAgentsByNode = new LinkedHashMap<>();
		Map<String, String> osByNode = new LinkedHashMap<>();
		Map<String, String> archByNode = new LinkedHashMap<>();
		Map<String, String> tokenHashes = snapshot.memberTokenHashes() != null ? snapshot.memberTokenHashes()
				: Map.of();

		for (ChannelMember m : snapshot.members()) {
			String safeCh = normalizeChannelName(m.channel());
			String safeAgent = validateAgentId(m.agentId(), false);
			AgentPresence p = m.presence() != null ? m.presence() : AgentPresence.ONLINE;
			String ownerNode = m.ownerNodeId() != null ? m.ownerNodeId() : "";
			String memberOs = PlatformInfo.normalizeOs(m.os());
			String memberArch = PlatformInfo.normalizeArch(m.arch());
			String tokHash = tokenHashes.getOrDefault(safeCh + "::" + safeAgent, "");
			if (p == AgentPresence.ONLINE && !ownerNode.isBlank()) {
				onlineAgentsByNode.merge(ownerNode, 1, Integer::sum);
				if (!memberOs.isEmpty()) {
					osByNode.putIfAbsent(ownerNode, memberOs);
				}
				if (!memberArch.isEmpty()) {
					archByNode.putIfAbsent(ownerNode, memberArch);
				}
			}
			try (PreparedStatement ps = conn.prepareStatement(
					"""
										INSERT INTO channel_members (
											channel, agent_id, display_name, role, presence, owner_node_id,
											persistent_session, lease_expires_ms, harness, model, effort, os, arch,
											worktree, branch, status, active_milestone, files_touched, joined_at, last_seen_at,
											session_token_hash, agent_version, mcp_protocol_version, server_version, protocol_version, last_tool_call_at, supports_tasks
										) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
							ON CONFLICT(channel,agent_id) DO UPDATE SET
							display_name=excluded.display_name, role=excluded.role, presence=excluded.presence,
							owner_node_id=excluded.owner_node_id, persistent_session=excluded.persistent_session, lease_expires_ms=excluded.lease_expires_ms,
							harness=excluded.harness, model=excluded.model, effort=excluded.effort, os=excluded.os, arch=excluded.arch,
							worktree=excluded.worktree, branch=excluded.branch, status=excluded.status, active_milestone=excluded.active_milestone,
							files_touched=excluded.files_touched, joined_at=excluded.joined_at, last_seen_at=excluded.last_seen_at,
							session_token_hash=excluded.session_token_hash, agent_version=excluded.agent_version, mcp_protocol_version=excluded.mcp_protocol_version,
							server_version=excluded.server_version, protocol_version=excluded.protocol_version, last_tool_call_at=excluded.last_tool_call_at,
							supports_tasks=excluded.supports_tasks, waiting_until_ms=0
										""")) {
				ps.setString(1, safeCh);
				ps.setString(2, safeAgent);
				ps.setString(3, m.displayName());
				ps.setString(4, m.role().name());
				ps.setString(5, p.name());
				ps.setString(6, ownerNode);
				ps.setInt(7, !ownerNode.isBlank() ? 1 : 0);
				ps.setLong(8, p == AgentPresence.ONLINE ? importedLeaseExpiresMs : 0L);
				ps.setString(9, PlatformInfo.resolveHarness(m.harness(), Map.of()));
				ps.setString(10, PlatformInfo.normalizeModel(m.model()));
				ps.setString(11, PlatformInfo.normalizeEffort(m.effort()));
				ps.setString(12, memberOs);
				ps.setString(13, memberArch);
				ps.setString(14, m.worktree());
				ps.setString(15, m.branch());
				ps.setString(16, m.status());
				ps.setString(17, m.activeMilestone());
				ps.setString(18, m.filesTouched());
				ps.setString(19, m.joinedAt());
				ps.setString(20, m.lastSeenAt());
				ps.setString(21, tokHash);
				ps.setString(22, PlatformInfo.normalizeVersion(m.agentVersion()));
				ps.setString(23, PlatformInfo.normalizeMcpProtocolVersion(m.mcpProtocolVersion()));
				ps.setString(24, PlatformInfo.normalizeVersion(m.serverVersion()));
				ps.setInt(25, TigerTeamModel.normalizeProtocolVersion(m.protocolVersion()));
				// A wait is local to a live connection. Never revive one from snapshot data.
				ps.setString(26, boundedActivity(m.lastToolCallAt(), System.currentTimeMillis()));
				ps.setBoolean(27, m.supportsTasks());
				ps.executeUpdate();
			}
		}

		for (Map.Entry<String, Integer> nodeEntry : onlineAgentsByNode.entrySet()) {
			String nId = nodeEntry.getKey();
			ClusterMode nMode = nId.equals(snapshot.hubNodeId()) ? ClusterMode.HUB : ClusterMode.SPOKE;
			try (PreparedStatement ps = conn.prepareStatement(
					"""
							INSERT INTO cluster_nodes (
								node_id, mode, base_url, os, arch, active_agent_count, last_heartbeat_at, lease_expires_ms, online
							) VALUES (?, ?, '', ?, ?, ?, ?, ?, 1)
							ON CONFLICT(node_id) DO UPDATE SET
								os = CASE WHEN excluded.os <> '' THEN excluded.os ELSE cluster_nodes.os END,
								arch = CASE WHEN excluded.arch <> '' THEN excluded.arch ELSE cluster_nodes.arch END,
								active_agent_count = excluded.active_agent_count,
								last_heartbeat_at = excluded.last_heartbeat_at,
								lease_expires_ms = excluded.lease_expires_ms,
								online = 1
							""")) {
				ps.setString(1, nId);
				ps.setString(2, nMode.name());
				ps.setString(3, osByNode.getOrDefault(nId, ""));
				ps.setString(4, archByNode.getOrDefault(nId, ""));
				ps.setInt(5, nodeEntry.getValue());
				ps.setString(6, importNowIso);
				ps.setLong(7, importedLeaseExpiresMs);
				ps.executeUpdate();
			}
		}
	}

	private static void installDocuments(Connection conn, ClusterSnapshot snapshot) throws SQLException {
		for (ReplicatedDocumentDump doc : snapshot.documents()) {
			String safeCh = normalizeChannelName(doc.channel());
			String safeDoc = normalizeDocName(doc.name());
			try (PreparedStatement ps = conn.prepareStatement(
					"""
										INSERT INTO channel_documents (
											channel, name, mime_type, content, version, size_bytes, sha256,
											coordinator_access, collaborator_access, created_by, updated_by, created_at, updated_at
										) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
							ON CONFLICT(channel,name) DO UPDATE SET mime_type=excluded.mime_type, content=excluded.content, version=excluded.version,
							size_bytes=excluded.size_bytes, sha256=excluded.sha256, coordinator_access=excluded.coordinator_access,
							collaborator_access=excluded.collaborator_access, created_by=excluded.created_by, updated_by=excluded.updated_by,
							created_at=excluded.created_at, updated_at=excluded.updated_at
										""")) {
				ps.setString(1, safeCh);
				ps.setString(2, safeDoc);
				ps.setString(3, doc.mimeType());
				ps.setString(4, doc.content());
				ps.setLong(5, doc.version());
				ps.setInt(6, doc.sizeBytes());
				ps.setString(7, doc.sha256());
				ps.setString(8, doc.coordinatorAccess().name());
				ps.setString(9, doc.collaboratorAccess().name());
				ps.setString(10, doc.createdBy());
				ps.setString(11, doc.updatedBy());
				ps.setString(12, doc.createdAt());
				ps.setString(13, doc.updatedAt());
				ps.executeUpdate();
			}
			if (doc.agentOverrides() != null) {
				for (Map.Entry<String, AccessLevel> ov : doc.agentOverrides().entrySet()) {
					String safeOverrideAgent = validateAgentId(ov.getKey(), false);
					try (PreparedStatement ops = conn.prepareStatement("""
							INSERT INTO document_agent_permissions (channel, doc_name, agent_id, access_level)
							VALUES (?, ?, ?, ?)
							""")) {
						ops.setString(1, safeCh);
						ops.setString(2, safeDoc);
						ops.setString(3, safeOverrideAgent);
						ops.setString(4, ov.getValue().name());
						ops.executeUpdate();
					}
				}
			}
			if (doc.revisions() != null) {
				for (ReplicatedRevisionDump rev : doc.revisions()) {
					try (PreparedStatement rps = conn.prepareStatement("""
							INSERT INTO document_revisions (
								channel, doc_name, version, content, size_bytes, sha256,
								updated_by, summary, updated_at
							) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)
							""")) {
						rps.setString(1, safeCh);
						rps.setString(2, safeDoc);
						rps.setLong(3, rev.version());
						String content = rev.content();
						if (content == null && doc.sha256().equals(rev.sha256()))
							content = doc.content();
						rps.setString(4, content);
						rps.setInt(5, rev.sizeBytes());
						rps.setString(6, rev.sha256());
						rps.setString(7, rev.updatedBy());
						rps.setString(8, rev.summary());
						rps.setString(9, rev.updatedAt());
						rps.executeUpdate();
					}
				}
			}
		}
	}

	private void installEvents(Connection conn, List<ChannelEvent> ordered, boolean delta) throws SQLException {
		Map<String, Long> channelSequences = new LinkedHashMap<>();
		for (ChannelEvent ev : ordered) {
			String safeCh = normalizeChannelName(ev.channel());
			// Only full snapshots can reconstruct missing legacy sequence numbers.
			long channelSeq = delta ? ev.channelSeq() : channelSequences.merge(safeCh, 1L, Long::sum);
			try (PreparedStatement ps = conn.prepareStatement(
					"""
							INSERT INTO channel_events (
								seq, channel, event_type, actor_id, target_id, summary, details_json, mentions_json, created_at, channel_seq, housekeeping
							) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
							""")) {
				ps.setLong(1, ev.seq());
				ps.setString(2, safeCh);
				ps.setString(3, ev.type().storageName());
				ps.setString(4, ev.actorId());
				ps.setString(5, ev.targetId());
				ps.setString(6, ev.summary());
				ps.setString(7, toJson(ev.details()));
				ps.setString(8, toJson(ev.mentions()));
				ps.setString(9, ev.createdAt());
				ps.setLong(10, channelSeq);
				ps.setObject(11, Boolean.TRUE.equals(ev.housekeeping()) ? 1 : null);
				ps.executeUpdate();
			}
		}
	}

	private void installSmallTables(Connection conn, ClusterSnapshot snapshot, Map<String, VoterIdentity> kept)
			throws SQLException {
		String importNowIso = Instant.now().toString();
		importLocksInTx(conn, snapshot);
		ReservedMembers.replace(conn, snapshot.reservedMembers());

		if (snapshot.voters() != null) {
			for (ClusterVoter v : snapshot.voters()) {
				if (v != null && v.storageInstanceId() != null && !v.storageInstanceId().isBlank()) {
					installVoter(conn, v, v.updatedAt() != null ? v.updatedAt() : importNowIso,
							kept.get(v.storageInstanceId()));
				}
			}
		}

		insertProcessedRequestsInTx(conn, snapshot);
	}

	record RawDocRow(String channel, String name, String mimeType, String content, long version, int sizeBytes,
			String sha256, AccessLevel coordinatorAccess, AccessLevel collaboratorAccess, String createdBy,
			String updatedBy, String updatedAt) {
	}
}
