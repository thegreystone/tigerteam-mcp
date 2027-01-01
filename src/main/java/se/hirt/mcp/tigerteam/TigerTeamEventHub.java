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

import tools.jackson.databind.ObjectMapper;
import io.quarkiverse.mcp.server.Cancellation;
import io.quarkiverse.mcp.server.McpConnection;
import io.quarkiverse.mcp.server.McpLog;
import io.quarkiverse.mcp.server.McpMethod;
import io.quarkiverse.mcp.server.Progress;
import io.quarkiverse.mcp.server.ResourceManager;
import io.quarkiverse.mcp.server.ResourceManager.ResourceInfo;
import io.quarkiverse.mcp.server.ResourceResponse;
import io.quarkiverse.mcp.server.TextResourceContents;
import io.quarkiverse.mcp.server.runtime.Messages;
import io.quarkiverse.mcp.server.runtime.Sender;
import io.quarkus.runtime.Startup;
import io.smallrye.mutiny.Uni;
import io.smallrye.mutiny.subscription.UniEmitter;
import io.vertx.core.json.JsonObject;
import jakarta.annotation.PostConstruct;
import jakarta.annotation.PreDestroy;
import jakarta.enterprise.context.ApplicationScoped;
import jakarta.inject.Inject;
import org.jboss.logging.Logger;
import se.hirt.mcp.tigerteam.TigerTeamModel.ChannelAgentRef;
import se.hirt.mcp.tigerteam.TigerTeamModel.ChannelEvent;
import se.hirt.mcp.tigerteam.TigerTeamModel.ChannelState;
import se.hirt.mcp.tigerteam.TigerTeamModel.ChannelSummary;
import se.hirt.mcp.tigerteam.TigerTeamModel.DocumentSnapshot;
import se.hirt.mcp.tigerteam.TigerTeamModel.DocumentSummary;
import se.hirt.mcp.tigerteam.TigerTeamModel.EventType;
import se.hirt.mcp.tigerteam.TigerTeamModel.JoinResult;
import se.hirt.mcp.tigerteam.TigerTeamModel.PollResult;
import se.hirt.mcp.tigerteam.TigerTeamStore.StoreMutation;

import java.util.ArrayList;
import java.util.Collections;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.Consumer;
import java.util.function.LongConsumer;

/**
 * Coordinates real-time MCP events across connected harnesses and browser operators:
 * <ul>
 * <li>Dynamic MCP {@link ResourceManager} registration with {@code notifications/resources/updated}
 * and {@code notifications/resources/list_changed} push events.</li>
 * <li>Session-bound {@link McpLog} {@code notifications/message} push notifications over Streamable
 * HTTP / SSE.</li>
 * <li>Non-blocking Mutiny {@link Uni} waiters for {@code waitForEvents} with MCP
 * {@link Cancellation}, {@link Progress} heartbeats, and cross-process SQLite WAL change
 * detection.</li>
 * </ul>
 */
@Startup
@ApplicationScoped
public class TigerTeamEventHub {

	private static final Logger LOG = Logger.getLogger(TigerTeamEventHub.class);

	@Inject
	TigerTeamStore store;

	@Inject
	TigerTeamConfig config;

	@Inject
	ResourceManager resourceManager;

	@Inject
	ObjectMapper mapper;

	private final Map<String, BoundSession> sessionsByKey = new ConcurrentHashMap<>();
	private final Map<String, KnownToken> knownAgentTokens = new ConcurrentHashMap<>();
	private final Map<String, ResourceInfo> registeredResources = new ConcurrentHashMap<>();
	private final Map<String, CopyOnWriteArrayList<EventWaiter>> waitersByChannel = new ConcurrentHashMap<>();
	private final CopyOnWriteArrayList<Consumer<ChannelEvent>> sseSubscribers = new CopyOnWriteArrayList<>();
	private final CopyOnWriteArrayList<LongConsumer> resetSubscribers = new CopyOnWriteArrayList<>();
	private final CopyOnWriteArrayList<Consumer<ChannelAgentRef>> disconnectListeners = new CopyOnWriteArrayList<>();
	private final Map<String, Long> lastObservedSeqByChannel = new ConcurrentHashMap<>();
	private static final int MAX_READERS = 2000;
	private final Map<String, Reader> readers = Collections.synchronizedMap(new LinkedHashMap<>(16, 0.75f, true) {
		@Override
		protected boolean removeEldestEntry(Map.Entry<String, Reader> eldest) {
			return size() > MAX_READERS;
		}
	});
	private volatile long appliedResets;

	private ScheduledExecutorService scheduler;

	@PostConstruct
	void init() {
		scheduler = Executors.newSingleThreadScheduledExecutor(r -> {
			Thread t = new Thread(r, "tigerteam-mcp-event-hub");
			t.setDaemon(true);
			return t;
		});

		store.addMutationListener(this::onStoreMutation);
		initializeCursorsAndResourcesFromStore();

		// Cross-process WAL tailer (wakes waiters if a separate STDIO process writes directly to tigerteam.db).
		scheduler.scheduleWithFixedDelay(this::pollCrossProcessChangesIfNeeded, 500, 500, TimeUnit.MILLISECONDS);
		// Fast local MCP session close detector (marks disconnected stdio / SSE agents OFFLINE within <= 1s).
		scheduler.scheduleWithFixedDelay(this::reapClosedSessions, 1000, 1000, TimeUnit.MILLISECONDS);
	}

	@PreDestroy
	void shutdown() {
		if (scheduler != null) {
			scheduler.shutdownNow();
		}
	}

	public void addDisconnectListener(Consumer<ChannelAgentRef> listener) {
		disconnectListeners.add(Objects.requireNonNull(listener, "listener"));
	}

	private volatile Runnable beforeSession = () -> {
	};

	/** The action runs before an agent gets a session, on the thread of the call. */
	void beforeSession(Runnable action) {
		beforeSession = action;
	}

	public void bindSession(McpConnection connection, McpLog log, String channel, String agentId) {
		bindSession(connection, log, channel, agentId, null);
	}

	public void bindSession(
		McpConnection connection, McpLog log, String channel, String agentId, String reconnectToken) {
		bindSession(connection, log, channel, agentId, reconnectToken, 0L);
	}

	/**
	 * @param joinedAtSeq
	 *            the last event that the join answer includes, see {@link #joinedAtSeq}
	 */
	void bindSession(
		McpConnection connection, McpLog log, String channel, String agentId, String reconnectToken, long joinedAtSeq) {
		String normChannel = TigerTeamStore.normalizeChannelName(channel);
		String validAgent = TigerTeamStore.validateAgentId(agentId, false);
		// A reset from before this join must not lower its position later.
		if (joinedAtSeq > 0)
			applyHistoryResets();
		rememberAgentToken(normChannel, validAgent, reconnectToken, joinedAtSeq);
		if (connection == null || connection.id() == null) {
			return;
		}
		beforeSession.run();
		String key = sessionKey(connection.id(), normChannel);
		boolean persistent = !connection.isTransient();
		sessionsByKey.compute(key, (k, prev) -> {
			String effectiveToken = (reconnectToken != null && !reconnectToken.isBlank()) ? reconnectToken.trim()
					: (prev != null && validAgent.equals(prev.agentId()) ? prev.reconnectToken() : null);
			McpLog effectiveLog = log != null ? log : (prev != null ? prev.log() : null);
			Activity activity = prev != null && validAgent.equals(prev.agentId()) ? prev.activity() : new Activity();
			// Tool activity refreshes the binding without a join.
			long seq = prev != null && validAgent.equals(prev.agentId())
					&& Objects.equals(effectiveToken, prev.reconnectToken()) ? Math.max(joinedAtSeq, prev.joinedAtSeq())
							: joinedAtSeq;
			return new BoundSession(connection, effectiveLog, normChannel, validAgent, persistent, effectiveToken,
					activity, seq);
		});
	}

	/**
	 * The Hub builds a join answer in the transaction of the join. Every departure up to this event
	 * is older than the membership that the answer describes.
	 */
	static long joinedAtSeq(JoinResult joined) {
		return joined.state() == null || joined.state().channel() == null ? 0L
				: joined.state().channel().lastEventSeq();
	}

	void rememberAgentToken(String rawChannel, String rawAgentId, String reconnectToken, long joinedAtSeq) {
		if (rawChannel == null || rawChannel.isBlank() || rawAgentId == null || rawAgentId.isBlank()
				|| reconnectToken == null || reconnectToken.isBlank()) {
			return;
		}
		String normChannel = TigerTeamStore.normalizeChannelName(rawChannel);
		String validAgent = TigerTeamStore.validateAgentId(rawAgentId, false);
		knownAgentTokens.merge(normChannel + "::" + validAgent, new KnownToken(reconnectToken.trim(), joinedAtSeq),
				(old, next) -> old.token().equals(next.token()) && old.joinedAtSeq() > next.joinedAtSeq() ? old : next);
	}

	public String knownReconnectToken(String rawChannel, String rawAgentId) {
		if (rawChannel == null || rawChannel.isBlank() || rawAgentId == null || rawAgentId.isBlank()) {
			return null;
		}
		try {
			String normChannel = TigerTeamStore.normalizeChannelName(rawChannel);
			String validAgent = TigerTeamStore.validateAgentId(rawAgentId, false);
			KnownToken direct = knownAgentTokens.get(normChannel + "::" + validAgent);
			if (direct != null) {
				return direct.token();
			}
			for (BoundSession s : sessionsByKey.values()) {
				if (normChannel.equals(s.channel()) && validAgent.equals(s.agentId()) && s.reconnectToken() != null) {
					return s.reconnectToken();
				}
			}
		} catch (Exception ignored) {
		}
		return null;
	}

	int maxWaitSeconds() {
		return config.maxWaitSeconds();
	}

	/** Whether this process holds a live MCP session of the agent. */
	boolean hasBoundSession(String rawChannel, String rawAgentId) {
		return hasActiveSessionFor(TigerTeamStore.normalizeChannelName(rawChannel),
				TigerTeamStore.validateAgentId(rawAgentId, false));
	}

	/**
	 * The token of the newest live session of the agent in this process, or null. Unlike
	 * {@link #knownReconnectToken} it does not change for a caller that keeps it.
	 */
	String liveSessionToken(String rawChannel, String rawAgentId) {
		String channel = TigerTeamStore.normalizeChannelName(rawChannel);
		String agent = TigerTeamStore.validateAgentId(rawAgentId, false);
		return sessionsByKey.values().stream()
				.filter(s -> channel.equals(s.channel()) && agent.equals(s.agentId()) && s.reconnectToken() != null
						&& s.connection().status() != McpConnection.Status.CLOSED)
				.max(java.util.Comparator.comparingLong(BoundSession::joinedAtSeq)).map(BoundSession::reconnectToken)
				.orElse(null);
	}

	public String boundReconnectToken(McpConnection connection, String rawChannel, String rawAgentId) {
		if (connection == null || connection.id() == null || rawChannel == null || rawChannel.isBlank()
				|| rawAgentId == null || rawAgentId.isBlank()) {
			return null;
		}
		String normChannel = TigerTeamStore.normalizeChannelName(rawChannel);
		String validAgent = TigerTeamStore.validateAgentId(rawAgentId, false);
		BoundSession bound = sessionsByKey.get(sessionKey(connection.id(), normChannel));
		if (bound != null && validAgent.equals(bound.agentId())) {
			return bound.reconnectToken();
		}
		return null;
	}

	/**
	 * A removal can arrive twice, or after a new session has claimed the same name. Drop only
	 * bindings of the departed session. A removed member that returns keeps its GUID, so the event
	 * must also be newer than the join. No comparison here authorizes a tool call.
	 */
	void unbindDepartedSession(ChannelEvent event) {
		if (event.targetId() == null || event.details() == null) {
			return;
		}
		String guid;
		if (event.type() == EventType.MEMBER_LEFT) {
			guid = Objects.toString(event.details().get("agentGuid"), "");
		} else if (event.type() == EventType.MEMBER_STATUS_UPDATED
				&& Boolean.TRUE.equals(event.details().get("sessionTokenReset"))) {
			// Removal of a reset member has no GUID. Its previous session ended at the reset.
			guid = Objects.toString(event.details().get("previousAgentGuid"), "");
		} else {
			return;
		}
		unbindSessions(event.channel(), event.targetId(), Set.of(guid), event.seq());
	}

	/**
	 * The sessions of a name that this process holds now, by GUID. Empty text stands for one
	 * without a token.
	 */
	Set<String> sessionGuids(String channel, String agentId) {
		if (channel == null || channel.isBlank() || agentId == null || agentId.isBlank()) {
			return Set.of();
		}
		String normChannel = TigerTeamStore.normalizeChannelName(channel);
		String name = agentId.trim();
		Set<String> guids = new HashSet<>();
		KnownToken known = knownAgentTokens.get(normChannel + "::" + name);
		if (known != null) {
			guids.add(TigerTeamTlsAndAuth.agentGuidForToken(known.token()));
		}
		for (BoundSession session : sessionsByKey.values()) {
			if (normChannel.equals(session.channel()) && name.equals(session.agentId())) {
				guids.add(TigerTeamTlsAndAuth.agentGuidForToken(session.reconnectToken()));
			}
		}
		return guids;
	}

	/**
	 * Drops exactly these sessions of a name, after a call that ended them for good. It can be
	 * answered late, when a new holder of the name is already bound here.
	 */
	void unbindSessions(String channel, String agentId, Set<String> guids) {
		unbindSessions(channel, agentId, guids, Long.MAX_VALUE);
	}

	private void unbindSessions(String channel, String agentId, Set<String> guids, long endedAtSeq) {
		if (guids.isEmpty()) {
			return;
		}
		String normChannel = TigerTeamStore.normalizeChannelName(channel);
		String name = agentId.trim();
		knownAgentTokens.computeIfPresent(normChannel + "::" + name, (k, known) -> known.joinedAtSeq() < endedAtSeq
				&& guids.contains(TigerTeamTlsAndAuth.agentGuidForToken(known.token())) ? null : known);
		sessionsByKey.forEach((sessionKey, session) -> {
			if (normChannel.equals(session.channel()) && name.equals(session.agentId())
					&& session.joinedAtSeq() < endedAtSeq
					&& guids.contains(TigerTeamTlsAndAuth.agentGuidForToken(session.reconnectToken()))) {
				sessionsByKey.remove(sessionKey, session);
			}
		});
	}

	/**
	 * Resolves and verifies an authenticated channel actor for mutating or targeted operations.
	 * Never permits the internal {@code operator} actor, never crosses channel boundaries, and
	 * enforces per-channel session binding on live {@link McpConnection}s.
	 */
	public String requireSessionActor(String explicitAgentId, McpConnection connection, String rawChannel) {
		String normChannel = TigerTeamStore.normalizeChannelName(rawChannel);
		String validatedExplicit = (explicitAgentId != null && !explicitAgentId.isBlank())
				? TigerTeamStore.validateAgentId(explicitAgentId, false) : null;

		if (connection != null && connection.id() != null) {
			BoundSession bound = sessionsByKey.get(sessionKey(connection.id(), normChannel));
			if (bound == null || bound.connection().status() == McpConnection.Status.CLOSED) {
				throw new SecurityException("MCP session has not joined #" + normChannel
						+ "; call joinChannel first (providing reconnectToken if resuming an existing agentId)");
			}
			if (validatedExplicit != null && !validatedExplicit.equals(bound.agentId())) {
				throw new SecurityException("MCP session on #" + normChannel + " is bound to '" + bound.agentId()
						+ "' and cannot act as '" + validatedExplicit + "'");
			}
			return bound.agentId();
		}
		return validatedExplicit;
	}

	/**
	 * Resolves an optional viewer identity for read operations. Rejects {@code operator} and
	 * prevents an MCP connection from claiming an unbound or mismatched {@code agentId}.
	 */
	public String resolveViewerId(String explicitAgentId, McpConnection connection, String rawChannel) {
		String normChannel = (rawChannel != null && !rawChannel.isBlank())
				? TigerTeamStore.normalizeChannelName(rawChannel) : null;
		String validatedExplicit = (explicitAgentId != null && !explicitAgentId.isBlank())
				? TigerTeamStore.validateAgentId(explicitAgentId, false) : null;

		if (connection != null && connection.id() != null) {
			BoundSession bound = normChannel != null ? sessionsByKey.get(sessionKey(connection.id(), normChannel))
					: null;
			if (bound != null && bound.connection().status() != McpConnection.Status.CLOSED) {
				if (validatedExplicit != null && !validatedExplicit.equals(bound.agentId())) {
					throw new SecurityException("MCP session on #" + normChannel + " is bound to '" + bound.agentId()
							+ "' and cannot view as '" + validatedExplicit + "'");
				}
				return bound.agentId();
			}
			if (validatedExplicit != null) {
				throw new SecurityException("MCP session has not joined #" + normChannel + " as '" + validatedExplicit
						+ "'; call joinChannel first");
			}
			return null;
		}
		return validatedExplicit;
	}

	/** How many event streams are subscribed now. */
	int sseSubscriberCount() {
		return sseSubscribers.size();
	}

	public Runnable subscribeSse(Consumer<ChannelEvent> subscriber) {
		sseSubscribers.add(subscriber);
		return () -> sseSubscribers.remove(subscriber);
	}

	/** The number of history replacements handled so far. */
	long appliedResets() {
		return appliedResets;
	}

	Runnable subscribeResets(LongConsumer subscriber) {
		resetSubscribers.add(subscriber);
		return () -> resetSubscribers.remove(subscriber);
	}

	public Set<String> activeChannelAgentKeys() {
		reapClosedSessions();
		Set<String> active = ConcurrentHashMap.newKeySet();
		for (BoundSession s : sessionsByKey.values()) {
			if (s.connection().status() != McpConnection.Status.CLOSED) {
				active.add(s.channel() + "::" + s.agentId());
			}
		}
		return active;
	}

	Activity recordToolCall(McpConnection connection, String channel, String agentId) {
		if (connection == null || connection.id() == null || agentId == null) {
			return null;
		}
		BoundSession session = sessionsByKey
				.get(sessionKey(connection.id(), TigerTeamStore.normalizeChannelName(channel)));
		if (session == null || !session.agentId().equals(agentId)
				|| connection.status() == McpConnection.Status.CLOSED) {
			return null;
		}
		session.activity().lastCall.accumulateAndGet(System.currentTimeMillis(), Math::max);
		return session.activity();
	}

	void recordGlobalToolCall(McpConnection connection, String channel) {
		if (connection == null || connection.id() == null || connection.status() == McpConnection.Status.CLOSED) {
			return;
		}
		String filter = channel == null || channel.isBlank() ? null : TigerTeamStore.normalizeChannelName(channel);
		long now = System.currentTimeMillis();
		for (BoundSession session : sessionsByKey.values()) {
			if (connection.id().equals(session.connection().id())
					&& (filter == null || filter.equals(session.channel()))) {
				session.activity().lastCall.accumulateAndGet(now, Math::max);
			}
		}
	}

	private static ChannelAgentRef sample(BoundSession session, ChannelAgentRef previous) {
		boolean waiting = session.activity().waits.get() > 0 || (previous != null && previous.waitingForEvents());
		boolean persistent = session.persistent() || (previous != null && previous.persistentSession());
		String last = TigerTeamStore.activityTimestamp(session.activity().lastCall.get());
		if (previous != null && previous.lastToolCallAt().compareTo(last) > 0) {
			last = previous.lastToolCallAt();
		}
		return new ChannelAgentRef(session.channel(), session.agentId(), persistent, waiting, last);
	}

	// Called while materializing a local member. Never reap sessions or call back into the store here.
	ChannelAgentRef localActivity(String channel, String agentId) {
		ChannelAgentRef result = null;
		for (BoundSession session : sessionsByKey.values()) {
			if (session.channel().equals(channel) && session.agentId().equals(agentId)
					&& session.connection().status() != McpConnection.Status.CLOSED) {
				result = sample(session, result);
			}
		}
		return result;
	}

	public List<ChannelAgentRef> activeLocalSessions() {
		reapClosedSessions();
		Map<String, ChannelAgentRef> activeByAgent = new LinkedHashMap<>();
		for (BoundSession s : sessionsByKey.values()) {
			if (s.connection().status() != McpConnection.Status.CLOSED) {
				String key = s.channel() + "::" + s.agentId();
				activeByAgent.put(key, sample(s, activeByAgent.get(key)));
			}
		}
		return List.copyOf(activeByAgent.values());
	}

	public void reapClosedSessions() {
		List<ChannelAgentRef> disconnected = null;
		for (Map.Entry<String, BoundSession> entry : sessionsByKey.entrySet()) {
			BoundSession s = entry.getValue();
			if (s.connection().status() == McpConnection.Status.CLOSED) {
				if (sessionsByKey.remove(entry.getKey(), s) && s.persistent()
						&& !hasActiveSessionFor(s.channel(), s.agentId())) {
					if (disconnected == null) {
						disconnected = new ArrayList<>();
					}
					disconnected.add(new ChannelAgentRef(s.channel(), s.agentId(), true, false,
							TigerTeamStore.activityTimestamp(s.activity().lastCall.get())));
				}
			}
		}
		if (disconnected != null) {
			for (ChannelAgentRef ref : disconnected) {
				for (Consumer<ChannelAgentRef> listener : disconnectListeners) {
					try {
						listener.accept(ref);
					} catch (Exception e) {
						LOG.debug("Disconnect listener failed", e);
					}
				}
			}
		}
	}

	private boolean hasActiveSessionFor(String channel, String agentId) {
		for (BoundSession other : sessionsByKey.values()) {
			if (channel.equals(other.channel()) && agentId.equals(other.agentId())
					&& other.connection().status() != McpConnection.Status.CLOSED) {
				return true;
			}
		}
		return false;
	}

	public void onReplicatedSnapshotApplied() {
		registerResourcesFromStore();
		deliverUnseenStoreEvents(true);
	}

	public Uni<PollResult> waitForEvents(
		String rawChannel, long afterSeq, int limit, int timeoutSeconds, Set<EventType> typeFilter,
		String mentionTargetAgentId, Cancellation cancellation, Progress progress) {
		return waitForEvents(rawChannel, afterSeq, limit, timeoutSeconds, typeFilter, mentionTargetAgentId,
				cancellation, progress, null);
	}

	Uni<PollResult> waitForEvents(
		String rawChannel, long afterSeq, int limit, int timeoutSeconds, Set<EventType> typeFilter,
		String mentionTargetAgentId, Cancellation cancellation, Progress progress, Activity activity) {
		return waitForEvents(cursor(null, rawChannel, null, true, null, afterSeq), limit, timeoutSeconds, typeFilter,
				mentionTargetAgentId, cancellation, progress, activity).map(EventPage::poll);
	}

	/**
	 * The place where a reader continues. In each channel, a session's polling is one reader and
	 * its waiting calls are another, because both can have cursors of their own. A watcher sends
	 * its own counter. Each reader gets every reset exactly once.
	 * <p>
	 * Nobody else's calls count as proof that a reader knows a reset, not even if the numbers are
	 * the same. An event that comes twice is visible, a missing one is not.
	 *
	 * @param seen
	 *            the last reset that this reader knows. Null if its cursor may be from before any.
	 * @param counter
	 *            the last reset at the time of the check
	 * @param rewound
	 *            true if {@code start} is lower than the reader's own cursor
	 * @param truncated
	 *            true if the reader also misses events before {@code start}
	 */
	record ReadCursor(String channel, String reader, Long seen, long counter, long start, boolean rewound,
			boolean truncated) {
	}

	record EventPage(PollResult poll, ReadCursor cursor) {
	}

	private record Reader(Long seen, long lastSeq, long counter) {
	}

	ReadCursor cursor(
		McpConnection connection, String rawChannel, String viewer, boolean waiting, Long known, long afterSeq) {
		String channel = TigerTeamStore.normalizeChannelName(rawChannel);
		String reader = known != null || connection == null ? null : reader(connection, channel, viewer);
		if (reader != null)
			reader = (waiting ? "wait::" : "poll::") + reader;
		var resets = store.historyResets();
		long counter = HistoryResets.counter(resets);
		Reader last = reader == null ? null : readers.get(reader);
		Long seen = known != null ? known : last == null ? null : last.seen();
		// It continues exactly where its last answer from the current history ended.
		if (last != null && last.counter() == counter && last.lastSeq() == afterSeq)
			seen = counter;
		var cursor = rewind(channel, reader, resets, seen, afterSeq);
		if (cursor != null)
			return cursor;
		if (seen == null && resets.stream().allMatch(reset -> afterSeq > reset.previousTail()))
			seen = counter;
		return new ReadCursor(channel, reader, seen, counter, afterSeq, false, false);
	}

	/** Null if nothing identifies the reader. Then only its own counter can tell what it knows. */
	private static String reader(McpConnection connection, String channel, String viewer) {
		if (connection.id() != null && !connection.isTransient())
			return sessionKey(connection.id(), channel);
		// A client without a session gets a new connection for every call. Its agent has one name.
		return viewer == null || viewer.isBlank() ? null : sessionKey("transient", channel) + "::" + viewer.trim();
	}

	private ReadCursor rewind(
		String channel, String reader, List<HistoryResets.Reset> resets, Long seen, long afterSeq) {
		long shared = HistoryResets.start(resets, seen, afterSeq);
		if (shared >= afterSeq)
			return null;
		long start = store.limitReset(channel, shared, afterSeq);
		long counter = HistoryResets.counter(resets);
		return new ReadCursor(channel, reader, counter, counter, start, true, start > shared);
	}

	long historyResets() {
		return HistoryResets.counter(store.historyResets());
	}

	void answered(ReadCursor cursor, PollResult poll) {
		if (cursor.reader() != null)
			readers.put(cursor.reader(), new Reader(cursor.seen(), poll.scannedThroughSeq(), cursor.counter()));
	}

	/** The next answer for a waiting call, or null if it has to wait on. */
	private EventPage next(EventWaiter waiter) {
		// Read the resets first. A replacement in between is then found at the next answer.
		var resets = store.historyResets();
		var cursor = rewind(waiter.channel, waiter.cursor.reader(), resets, waiter.cursor.counter(), waiter.afterSeq);
		PollResult poll = store.pollEventsWithCursor(waiter.channel, cursor == null ? waiter.afterSeq : cursor.start(),
				waiter.limit, waiter.typeFilter, waiter.mentionTargetAgentId);
		return cursor != null ? new EventPage(poll, cursor)
				: poll.events().isEmpty() ? null : new EventPage(poll, waiter.cursor);
	}

	Uni<EventPage> waitForEvents(
		ReadCursor cursor, int limit, int timeoutSeconds, Set<EventType> typeFilter, String mentionTargetAgentId,
		Cancellation cancellation, Progress progress, Activity activity) {
		String channel = cursor.channel();
		long afterSeq = cursor.start();
		EventPage immediate = new EventPage(
				store.pollEventsWithCursor(channel, afterSeq, limit, typeFilter, mentionTargetAgentId), cursor);
		if (!immediate.poll().events().isEmpty() || cursor.rewound()) {
			return Uni.createFrom().item(immediate);
		}

		int clampedTimeout = Math.max(1, Math.min(config.maxWaitSeconds(), timeoutSeconds));
		if (cancellation != null && cancellation.check().isRequested()) {
			return Uni.createFrom().item(immediate);
		}

		return Uni.createFrom().emitter(emitter -> {
			EventWaiter waiter = new EventWaiter(cursor, limit, typeFilter, mentionTargetAgentId, cancellation,
					emitter);
			CopyOnWriteArrayList<EventWaiter> channelWaiters = waitersByChannel.computeIfAbsent(channel,
					k -> new CopyOnWriteArrayList<>());
			if (activity != null) {
				activity.waits.incrementAndGet();
			}
			channelWaiters.add(waiter);
			emitter.onTermination(() -> {
				waiter.completed.set(true);
				waiter.cancelFutures();
				channelWaiters.remove(waiter);
				if (activity != null) {
					activity.waits.decrementAndGet();
				}
			});

			// Re-check immediately after registration so no event between the initial check and add() is missed.
			EventPage postReg = next(waiter);
			if (postReg != null && waiter.tryComplete(postReg)) {
				channelWaiters.remove(waiter);
				return;
			}

			ScheduledFuture<?> heartbeatTask = scheduleProgressAndCancellationCheck(waiter, channelWaiters, progress,
					clampedTimeout);
			ScheduledFuture<?> timeoutTask = scheduler.schedule(() -> {
				if (!waiter.isDone()) {
					EventPage finalPoll = safeFinalPoll(waiter);
					if (waiter.tryComplete(finalPoll)) {
						channelWaiters.remove(waiter);
					}
				}
			}, clampedTimeout, TimeUnit.SECONDS);

			waiter.attachFutures(heartbeatTask, timeoutTask);

		});
	}

	private EventPage safeFinalPoll(EventWaiter waiter) {
		try {
			EventPage page = next(waiter);
			if (page != null)
				return page;
			// Nothing matched. Move the cursor past the events that the filters left out.
			return new EventPage(store.pollEventsWithCursor(waiter.channel, waiter.afterSeq, waiter.limit,
					waiter.typeFilter, waiter.mentionTargetAgentId), waiter.cursor);
		} catch (Exception e) {
			return new EventPage(new PollResult(List.of(), Math.max(0L, waiter.afterSeq)), waiter.cursor);
		}
	}

	private ScheduledFuture<?> scheduleProgressAndCancellationCheck(
		EventWaiter waiter, CopyOnWriteArrayList<EventWaiter> channelWaiters, Progress progress, int totalSeconds) {
		final long startedNanos = System.nanoTime();
		return scheduler.scheduleWithFixedDelay(() -> {
			if (waiter.isDone()) {
				return;
			}
			if (waiter.cancellation != null && waiter.cancellation.check().isRequested()) {
				if (waiter.tryComplete(safeFinalPoll(waiter))) {
					channelWaiters.remove(waiter);
				}
				return;
			}
			if (progress != null && progress.token().isPresent()) {
				long elapsedSec = TimeUnit.NANOSECONDS.toSeconds(System.nanoTime() - startedNanos);
				try {
					progress.notificationBuilder().setProgress(Math.min(elapsedSec, totalSeconds))
							.setTotal(totalSeconds)
							.setMessage("Waiting for events on #" + waiter.channel + " after seq " + waiter.afterSeq)
							.build().sendAndForget();
				} catch (Exception ignored) {
				}
			}
		}, 1, 2, TimeUnit.SECONDS);
	}

	private void onStoreMutation(StoreMutation mutation) {
		ChannelEvent ev = mutation.event();
		unbindDepartedSession(ev);
		String channel = ev.channel();
		lastObservedSeqByChannel.merge(channel, ev.seq(), Math::max);

		syncChannelResources(channel, mutation.updatedDocumentName(), ev.type() == EventType.DOCUMENT_DELETED);
		if (mutation.resourceListChanged()) {
			try {
				resourceManager.notifyListChanged(c -> true);
			} catch (Exception e) {
				LOG.debug("notifyListChanged failed", e);
			}
		}

		notifyResourceUpdates(channel, mutation.updatedDocumentName());
		pushMcpLogNotification(ev);
		wakeChannelWaiters(channel);
		broadcastSse(ev);
	}

	private void initializeCursorsAndResourcesFromStore() {
		try {
			appliedResets = HistoryResets.counter(store.historyResets());
			for (ChannelSummary ch : store.listChannels()) {
				lastObservedSeqByChannel.put(ch.name(), ch.lastEventSeq());
				if (resourceManager == null) {
					continue;
				}
				ensureChannelCoreResources(ch.name());
				for (DocumentSummary doc : store.listDocuments(ch.name(), TigerTeamModel.OPERATOR_ACTOR)) {
					ensureDocumentResource(ch.name(), doc.name(), doc.mimeType());
				}
			}
		} catch (Exception e) {
			LOG.warn("Could not pre-register existing channel resources", e);
		}
	}

	private void registerResourcesFromStore() {
		if (resourceManager == null) {
			return;
		}
		try {
			for (ChannelSummary ch : store.listChannels()) {
				ensureChannelCoreResources(ch.name());
				for (DocumentSummary doc : store.listDocuments(ch.name(), TigerTeamModel.OPERATOR_ACTOR)) {
					ensureDocumentResource(ch.name(), doc.name(), doc.mimeType());
				}
			}
		} catch (Exception e) {
			LOG.warn("Could not sync channel resources", e);
		}
	}

	private void syncChannelResources(String channel, String docName, boolean deleted) {
		if (resourceManager == null) {
			return;
		}
		try {
			ensureChannelCoreResources(channel);
			if (docName == null) {
				return;
			}
			String uri = docUri(channel, docName);
			if (deleted) {
				registeredResources.remove(uri);
				try {
					resourceManager.removeResource(uri);
				} catch (Exception ignored) {
				}
			} else {
				ensureDocumentResource(channel, docName, docName.endsWith(".md") ? "text/markdown" : "text/plain");
			}
		} catch (Exception e) {
			LOG.warnf(e, "Resource sync failed for #%s / %s", channel, docName);
		}
	}

	private void ensureChannelCoreResources(String channel) {
		String stateUri = stateUri(channel);
		registeredResources.computeIfAbsent(stateUri, uri -> {
			try {
				return resourceManager.newResource(uri).setUri(uri).setTitle("#" + channel + " Channel State")
						.setDescription(
								"Live membership, coordinator role, documents, and recent events for #" + channel)
						.setMimeType("application/json").setHandler(args -> {
							String viewer = resolveViewerId(null, args.connection(), channel);
							ChannelState state = store.forAgents(store.getChannelState(channel, viewer, 30));
							return new ResourceResponse(TextResourceContents.create(uri, toPrettyJson(state)));
						}).register();
			} catch (Exception e) {
				ResourceInfo existing = resourceManager.getResource(uri);
				if (existing != null) {
					return existing;
				}
				throw e;
			}
		});

		String eventsUri = eventsUri(channel);
		registeredResources.computeIfAbsent(eventsUri, uri -> {
			try {
				return resourceManager.newResource(uri).setUri(uri).setTitle("#" + channel + " Event Stream")
						.setDescription("Recent collaboration events for #" + channel).setMimeType("application/json")
						.setHandler(args -> {
							List<ChannelEvent> events = store
									.forAgents(store.pollEvents(channel, 0L, 100, Set.of(), null));
							return new ResourceResponse(TextResourceContents.create(uri, toPrettyJson(events)));
						}).register();
			} catch (Exception e) {
				ResourceInfo existing = resourceManager.getResource(uri);
				if (existing != null) {
					return existing;
				}
				throw e;
			}
		});
	}

	private void ensureDocumentResource(String channel, String docName, String mimeType) {
		String uri = docUri(channel, docName);
		registeredResources.computeIfAbsent(uri, u -> {
			try {
				return resourceManager.newResource(u).setUri(u).setTitle("#" + channel + " / " + docName)
						.setDescription("Channel document '" + docName + "' in #" + channel).setMimeType(mimeType)
						.setHandler(args -> {
							String viewer = resolveViewerId(null, args.connection(), channel);
							DocumentSnapshot snap = store.readDocument(channel, docName, viewer, null);
							return new ResourceResponse(
									new TextResourceContents(u, snap.content(), snap.summary().mimeType()));
						}).register();
			} catch (Exception e) {
				ResourceInfo existing = resourceManager.getResource(u);
				if (existing != null) {
					return existing;
				}
				throw e;
			}
		});
	}

	private void notifyResourceUpdates(String channel, String updatedDocName) {
		sendResourceUpdate(stateUri(channel));
		sendResourceUpdate(eventsUri(channel));
		if (updatedDocName != null) {
			sendResourceUpdate(docUri(channel, updatedDocName));
		}
	}

	private void sendResourceUpdate(String uri) {
		if (resourceManager == null) {
			return;
		}
		ResourceInfo info = registeredResources.get(uri);
		if (info == null) {
			info = resourceManager.getResource(uri);
		}
		if (info != null) {
			try {
				info.sendUpdateAndForget();
			} catch (Exception e) {
				LOG.debugf(e, "Failed to push resource update for %s", uri);
			}
		}
	}

	private void pushMcpLogNotification(ChannelEvent stored) {
		reapClosedSessions();
		if (sessionsByKey.isEmpty())
			return;
		ChannelEvent ev;
		try {
			// The stored summary is not signed. This makes it again from what the operator signed.
			ev = store.forAgents(List.of(stored)).getFirst();
		} catch (RuntimeException e) {
			LOG.debugf(e, "No log notification for event %d", stored.seq());
			return;
		}
		String mentionSuffix = (ev.mentions() != null && !ev.mentions().isEmpty() && !ev.summary().contains("@"))
				? " (mentions: @" + String.join(", @", ev.mentions()) + ")" : "";
		String messageText = "[tigerteam #%s seq=%d %s] %s%s".formatted(ev.channel(), ev.seq(), ev.type(), ev.summary(),
				mentionSuffix);
		for (BoundSession session : sessionsByKey.values()) {
			if (!ev.channel().equals(session.channel())) {
				continue;
			}
			if (ev.actorId().equals(session.agentId())) {
				continue;
			}
			McpConnection conn = session.connection();
			if (conn == null || conn.isTransient() || conn.status() != McpConnection.Status.IN_OPERATION) {
				continue;
			}
			McpLog.LogLevel threshold = conn.logLevel();
			if (threshold != null && !McpLog.LogLevel.INFO.isAtLeast(threshold)) {
				continue;
			}
			if (conn instanceof Sender sender) {
				try {
					JsonObject notification = Messages.newNotification(McpMethod.NOTIFICATIONS_MESSAGE.jsonRpcName(),
							Messages.newLog(McpLog.LogLevel.INFO, "tigerteam", messageText));
					sender.send(notification);
				} catch (Exception e) {
					LOG.debug("Failed to push notifications/message via McpConnection Sender", e);
				}
			}
		}
	}

	private void wakeChannelWaiters(String channel) {
		CopyOnWriteArrayList<EventWaiter> waiters = waitersByChannel.get(channel);
		if (waiters == null || waiters.isEmpty()) {
			return;
		}
		for (EventWaiter w : waiters) {
			if (w.isDone()) {
				waiters.remove(w);
				continue;
			}
			try {
				EventPage matching = next(w);
				if (matching != null && w.tryComplete(matching)) {
					waiters.remove(w);
				}
			} catch (Exception e) {
				if (w.tryFail(e)) {
					waiters.remove(w);
				}
			}
		}
	}

	private void broadcastSse(ChannelEvent ev) {
		for (Consumer<ChannelEvent> sub : sseSubscribers) {
			try {
				sub.accept(ev);
			} catch (Exception ignored) {
			}
		}
	}

	/**
	 * An import can replace events that this process has already handled. Continue at the last one
	 * that is still valid, and lower the join positions with it. Numbers above it start again.
	 */
	private synchronized void applyHistoryResets() {
		var resets = store.historyResets();
		long shared = HistoryResets.start(resets, appliedResets, Long.MAX_VALUE);
		appliedResets = HistoryResets.counter(resets);
		if (shared == Long.MAX_VALUE)
			return;
		lastObservedSeqByChannel.replaceAll(
				(channel, seq) -> seq <= shared ? seq : Math.min(seq, store.limitReset(channel, shared, seq)));
		knownAgentTokens.replaceAll(
				(key, known) -> known.joinedAtSeq() <= shared ? known : new KnownToken(known.token(), shared));
		sessionsByKey
				.replaceAll((key, session) -> session.joinedAtSeq() <= shared ? session : session.joinedAt(shared));
		LOG.infof("The Hub's history replaced local events after %d. Readers continue there.", shared);
		waitersByChannel.keySet().forEach(this::wakeChannelWaiters);
		resetSubscribers.forEach(subscriber -> subscriber.accept(appliedResets));
	}

	private synchronized void deliverUnseenStoreEvents(boolean pushMcpLogs) {
		applyHistoryResets();
		boolean listChanged = false;
		for (ChannelSummary ch : store.listChannels()) {
			long prev = lastObservedSeqByChannel.getOrDefault(ch.name(), 0L);
			long targetSeq = ch.lastEventSeq();
			if (targetSeq <= prev) {
				continue;
			}
			long cursor = prev;
			while (cursor < targetSeq) {
				List<ChannelEvent> batch = store.pollEvents(ch.name(), cursor, 200, Set.of(), null);
				if (batch.isEmpty()) {
					cursor = targetSeq;
					break;
				}
				for (ChannelEvent ev : batch) {
					// Replication and the cross-process WAL tailer bypass onStoreMutation.
					unbindDepartedSession(ev);
					if (ev.type() == EventType.CHANNEL_CREATED) {
						syncChannelResources(ch.name(), null, false);
						listChanged = true;
					} else if (ev.type() == EventType.DOCUMENT_CREATED) {
						syncChannelResources(ch.name(), ev.targetId(), false);
						listChanged = true;
					} else if (ev.type() == EventType.DOCUMENT_DELETED) {
						syncChannelResources(ch.name(), ev.targetId(), true);
						listChanged = true;
					}
					notifyResourceUpdates(ch.name(),
							(ev.type() == EventType.DOCUMENT_CREATED || ev.type() == EventType.DOCUMENT_UPDATED)
									? ev.targetId() : null);
					if (pushMcpLogs) {
						pushMcpLogNotification(ev);
					}
					broadcastSse(ev);
					cursor = Math.max(cursor, ev.seq());
				}
			}
			// Replies to a call can advance this value meanwhile, but only a reset may lower it.
			lastObservedSeqByChannel.merge(ch.name(), Math.max(cursor, targetSeq), Math::max);
			wakeChannelWaiters(ch.name());
		}
		if (listChanged) {
			try {
				resourceManager.notifyListChanged(c -> true);
			} catch (Exception e) {
				LOG.debug("notifyListChanged failed", e);
			}
		}
	}

	private void pollCrossProcessChangesIfNeeded() {
		try {
			applyHistoryResets();
		} catch (Exception e) {
			LOG.debug("Cannot check for replaced events", e);
		}
		boolean anyActiveWaiters = waitersByChannel.values().stream().anyMatch(list -> !list.isEmpty());
		if (!anyActiveWaiters && sseSubscribers.isEmpty() && sessionsByKey.isEmpty()) {
			return;
		}
		try {
			registerResourcesFromStore();
			deliverUnseenStoreEvents(true);
		} catch (Exception e) {
			LOG.debug("Cross-process WAL poll error", e);
		}
	}

	private String toPrettyJson(Object obj) {
		try {
			return mapper.writerWithDefaultPrettyPrinter().writeValueAsString(obj);
		} catch (Exception e) {
			return "{}";
		}
	}

	public static String stateUri(String channel) {
		return "tigerteam://channels/" + channel + "/state";
	}

	public static String eventsUri(String channel) {
		return "tigerteam://channels/" + channel + "/events";
	}

	public static String docUri(String channel, String docName) {
		return "tigerteam://channels/" + channel + "/docs/" + docName;
	}

	private static String sessionKey(String connectionId, String channel) {
		return connectionId + "::" + channel;
	}

	private record BoundSession(McpConnection connection, McpLog log, String channel, String agentId,
			boolean persistent, String reconnectToken, Activity activity, long joinedAtSeq) {
		BoundSession joinedAt(long seq) {
			return new BoundSession(connection, log, channel, agentId, persistent, reconnectToken, activity, seq);
		}
	}

	private record KnownToken(String token, long joinedAtSeq) {
	}

	// A refresh of the same binding retains its counters. Rebinding another identity must never inherit them.
	static final class Activity {
		final AtomicLong lastCall = new AtomicLong();
		final AtomicInteger waits = new AtomicInteger();
	}

	private static final class EventWaiter {
		final ReadCursor cursor;
		final String channel;
		final long afterSeq;
		final int limit;
		final Set<EventType> typeFilter;
		final String mentionTargetAgentId;
		final Cancellation cancellation;
		private final UniEmitter<? super EventPage> emitter;
		private final AtomicBoolean completed = new AtomicBoolean();
		private volatile ScheduledFuture<?> heartbeatFuture;
		private volatile ScheduledFuture<?> timeoutFuture;

		EventWaiter(ReadCursor cursor, int limit, Set<EventType> typeFilter, String mentionTargetAgentId,
				Cancellation cancellation, UniEmitter<? super EventPage> emitter) {
			this.cursor = cursor;
			this.channel = cursor.channel();
			this.afterSeq = cursor.start();
			this.limit = limit;
			this.typeFilter = typeFilter;
			this.mentionTargetAgentId = mentionTargetAgentId;
			this.cancellation = cancellation;
			this.emitter = emitter;
		}

		void attachFutures(ScheduledFuture<?> heartbeatFuture, ScheduledFuture<?> timeoutFuture) {
			this.heartbeatFuture = heartbeatFuture;
			this.timeoutFuture = timeoutFuture;
			if (completed.get()) {
				cancelFutures();
			}
		}

		boolean isDone() {
			return completed.get();
		}

		boolean tryComplete(EventPage result) {
			if (!completed.compareAndSet(false, true)) {
				return false;
			}
			cancelFutures();
			emitter.complete(result);
			return true;
		}

		boolean tryFail(Throwable t) {
			if (!completed.compareAndSet(false, true)) {
				return false;
			}
			cancelFutures();
			emitter.fail(t);
			return true;
		}

		void cancelFutures() {
			ScheduledFuture<?> hb = heartbeatFuture;
			if (hb != null) {
				hb.cancel(false);
			}
			ScheduledFuture<?> to = timeoutFuture;
			if (to != null) {
				to.cancel(false);
			}
		}
	}
}
