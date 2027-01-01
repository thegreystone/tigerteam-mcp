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

import tools.jackson.core.JsonGenerator;
import tools.jackson.core.type.TypeReference;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.ObjectMapper;
import tools.jackson.databind.SerializationContext;
import tools.jackson.databind.ValueSerializer;
import tools.jackson.databind.module.SimpleModule;
import io.quarkus.runtime.LaunchMode;
import io.quarkus.runtime.Quarkus;
import io.quarkus.runtime.ShutdownEvent;
import io.quarkus.runtime.StartupEvent;
import io.quarkus.runtime.annotations.RegisterForReflection;
import io.quarkus.vertx.http.HttpServer;
import io.quarkus.vertx.http.HttpServerStart;
import io.vertx.core.Context;
import io.vertx.core.Vertx;
import io.vertx.core.buffer.Buffer;
import io.vertx.core.http.HttpServerOptions;
import io.vertx.core.http.HttpServerResponse;
import io.vertx.core.net.PfxOptions;
import io.vertx.core.net.SocketAddress;
import io.vertx.ext.web.Router;
import io.vertx.ext.web.RoutingContext;
import io.vertx.ext.web.handler.BodyHandler;
import jakarta.annotation.PostConstruct;
import jakarta.enterprise.context.ApplicationScoped;
import jakarta.enterprise.event.Observes;
import jakarta.enterprise.event.ObservesAsync;
import jakarta.enterprise.inject.Instance;
import jakarta.inject.Inject;
import org.jboss.logging.Logger;
import se.hirt.mcp.tigerteam.TigerTeamStore.OperatorRefusal;
import se.hirt.mcp.tigerteam.TigerTeamMdnsService.AdvertisedHub;
import se.hirt.mcp.tigerteam.TigerTeamMdnsService.DiscoveredPeer;
import se.hirt.mcp.tigerteam.TigerTeamModel.AccessLevel;
import se.hirt.mcp.tigerteam.TigerTeamModel.AgentInfo;
import se.hirt.mcp.tigerteam.TigerTeamModel.BallotRequest;
import se.hirt.mcp.tigerteam.TigerTeamModel.ChannelAgentRef;
import se.hirt.mcp.tigerteam.TigerTeamModel.ChannelEvent;
import se.hirt.mcp.tigerteam.TigerTeamModel.ChannelMember;
import se.hirt.mcp.tigerteam.TigerTeamModel.ChannelState;
import se.hirt.mcp.tigerteam.TigerTeamModel.ChannelSummary;
import se.hirt.mcp.tigerteam.TigerTeamModel.ClusterMode;
import se.hirt.mcp.tigerteam.TigerTeamModel.ClusterSnapshot;
import se.hirt.mcp.tigerteam.TigerTeamModel.ClusterStatus;
import se.hirt.mcp.tigerteam.TigerTeamModel.ClusterVoter;
import se.hirt.mcp.tigerteam.TigerTeamModel.DocumentRevision;
import se.hirt.mcp.tigerteam.TigerTeamModel.DocumentSnapshot;
import se.hirt.mcp.tigerteam.TigerTeamModel.DocumentSummary;
import se.hirt.mcp.tigerteam.TigerTeamModel.EventType;
import se.hirt.mcp.tigerteam.TigerTeamModel.HistorySide;
import se.hirt.mcp.tigerteam.TigerTeamModel.HubHealth;
import se.hirt.mcp.tigerteam.TigerTeamModel.JoinResult;
import se.hirt.mcp.tigerteam.TigerTeamModel.LeaderAnnouncement;
import se.hirt.mcp.tigerteam.TigerTeamModel.ApprovalDecision;
import se.hirt.mcp.tigerteam.TigerTeamModel.ApprovalListing;
import se.hirt.mcp.tigerteam.TigerTeamModel.ApprovalPolicy;
import se.hirt.mcp.tigerteam.TigerTeamModel.ApprovalRecord;
import se.hirt.mcp.tigerteam.TigerTeamModel.LockListing;
import se.hirt.mcp.tigerteam.TigerTeamModel.LockResult;
import se.hirt.mcp.tigerteam.TigerTeamModel.MessageKind;
import se.hirt.mcp.tigerteam.TigerTeamModel.NodeHeartbeatRequest;
import se.hirt.mcp.tigerteam.TigerTeamModel.PollResult;
import se.hirt.mcp.tigerteam.TigerTeamModel.ReconcileReply;
import se.hirt.mcp.tigerteam.TigerTeamModel.ReconcileRequest;
import se.hirt.mcp.tigerteam.TigerTeamModel.ReconcileState;
import se.hirt.mcp.tigerteam.TigerTeamModel.VoteRequest;
import se.hirt.mcp.tigerteam.TigerTeamModel.VoteResponse;
import se.hirt.mcp.tigerteam.TigerTeamStore.SnapshotImportOutcome;
import se.hirt.mcp.tigerteam.TigerTeamTlsAndAuth.ReplayGuard;
import se.hirt.mcp.tigerteam.TigerTeamTlsAndAuth.SelfSignedTlsIdentity;
import se.hirt.mcp.tigerteam.TigerTeamTlsAndAuth.TlsPinRegistry;

import java.io.BufferedReader;
import java.io.IOException;
import java.io.InputStream;
import java.io.InputStreamReader;
import java.net.InetAddress;
import java.net.URI;
import java.net.URLEncoder;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.channels.FileChannel;
import java.nio.channels.FileLock;
import java.nio.channels.OverlappingFileLockException;
import java.nio.charset.StandardCharsets;
import java.nio.file.AtomicMoveNotSupportedException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.nio.file.StandardOpenOption;
import java.security.GeneralSecurityException;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Base64;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutorService;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.BooleanSupplier;
import java.util.function.Predicate;
import java.util.function.Supplier;
import java.util.stream.Collectors;

/**
 * Electable Hub, Spoke Proxy Router, Live HTTP/1.1 SSE Hot-Standby Replicator, Auto-TLS 1.3 LAN
 * Cluster Listener, and Failover Engine.
 */
@ApplicationScoped
public class TigerTeamClusterService {

	private static final Logger LOG = Logger.getLogger(TigerTeamClusterService.class);
	private static final Logger HEARTBEAT_LOG = Logger.getLogger("heartbeat");

	public static final String HEADER_TARGET_HUB = "X-TigerTeam-Target-Hub";
	public static final String HEADER_TARGET_EPOCH = "X-TigerTeam-Target-Epoch";
	public static final String HEADER_PROTOCOL_VERSION = "X-TigerTeam-Protocol-Version";
	public static final String HEADER_MIN_PROTOCOL_VERSION = "X-TigerTeam-Min-Protocol-Version";
	public static final int HTTP_UPGRADE_REQUIRED = 426;

	private static final Map<Path, String> JVM_HUB_LOCK_OWNERS = new ConcurrentHashMap<>();
	private static final Set<Path> JVM_CAMPAIGNS = ConcurrentHashMap.newKeySet();

	private static final Set<String> MUTATING_RPC_OPS = Set.of("createChannel", "joinChannel", "leaveChannel",
			"resetMemberSessionToken", "removeOfflineAgent", "setCoordinator", "updateMemberStatus", "writeDocument",
			"setDocumentPermissions", "deleteDocument", "postMessage", "postThreadedMessage", "acquireLock",
			"renewLock", "releaseLock", "forceReleaseLock", "requestApproval", "matchOrCreateActionApproval",
			"resolveApproval", "consumeApproval", "operatorApprovalAction", "operatorSignedAction");
	private static final Set<String> APPROVAL_OPS = Set.of("requestApproval", "matchOrCreateActionApproval",
			"resolveApproval", "consumeApproval", "operatorApprovalAction", "getApproval", "listApprovals");

	/**
	 * Start of the error a Hub gives for an operation it does not know. Part of the protocol 1
	 * wire.
	 */
	static final String UNKNOWN_RPC_OP_PREFIX = "Unknown cluster RPC op: ";

	private static final TypeReference<List<ChannelSummary>> LIST_CHANNELS_TYPE = new TypeReference<>() {
	};
	private static final TypeReference<List<AgentInfo>> LIST_AGENTS_TYPE = new TypeReference<>() {
	};
	private static final TypeReference<List<DocumentSummary>> LIST_DOCS_TYPE = new TypeReference<>() {
	};
	private static final TypeReference<List<DocumentRevision>> LIST_REVS_TYPE = new TypeReference<>() {
	};
	private static final TypeReference<PollResult> POLL_RESULT_TYPE = new TypeReference<>() {
	};
	private static final TypeReference<LockResult> LOCK_RESULT_TYPE = new TypeReference<>() {
	};
	private static final TypeReference<LockListing> LOCK_LISTING_TYPE = new TypeReference<>() {
	};
	private static final TypeReference<ApprovalRecord> APPROVAL_TYPE = new TypeReference<>() {
	};
	private static final TypeReference<ApprovalListing> APPROVAL_LISTING_TYPE = new TypeReference<>() {
	};
	private static final TypeReference<Map<String, Object>> MAP_OBJ_TYPE = new TypeReference<>() {
	};
	private static final TypeReference<Map<String, AccessLevel>> MAP_ACCESS_TYPE = new TypeReference<>() {
	};

	@RegisterForReflection
	public record HubLeaseFile(String nodeId, long epoch, String url, long pid, String startedAt, int protocolVersion,
			int minProtocolVersion) {

		public HubLeaseFile {
			protocolVersion = TigerTeamModel.normalizeProtocolVersion(protocolVersion);
			minProtocolVersion = TigerTeamModel.normalizeProtocolVersion(minProtocolVersion);
		}

		public HubLeaseFile(String nodeId, long epoch, String url, long pid, String startedAt) {
			this(nodeId, epoch, url, pid, startedAt, TigerTeamModel.CLUSTER_PROTOCOL_VERSION,
					TigerTeamModel.MIN_SUPPORTED_CLUSTER_PROTOCOL);
		}
	}

	private record RemoteRpcError(int statusCode, String errorType, String message, int hubProtocolVersion) {

		/**
		 * True only for refusals from an older Hub that predates the requested feature: an unknown
		 * operation or lock event-type filter on a protocol 1 Hub, or the two dedicated thread
		 * operations or offline removal on any Hub build lacking that operation.
		 */
		boolean isLegacyHubUnsupportedOp() {
			if (!"IllegalArgumentException".equals(errorType) || message == null) {
				return false;
			}
			if (message.startsWith(UNKNOWN_RPC_OP_PREFIX)
					&& (isTaskOperation(message.substring(UNKNOWN_RPC_OP_PREFIX.length()))
							|| APPROVAL_OPS.contains(message.substring(UNKNOWN_RPC_OP_PREFIX.length()))))
				return true;
			if ((UNKNOWN_RPC_OP_PREFIX + "postThreadedMessage").equals(message)
					|| (UNKNOWN_RPC_OP_PREFIX + "pollEventsThreaded").equals(message)
					|| (UNKNOWN_RPC_OP_PREFIX + "removeOfflineAgent").equals(message)) {
				return true;
			}
			if (hubProtocolVersion >= 2) {
				return false;
			}
			return message.startsWith(UNKNOWN_RPC_OP_PREFIX)
					|| (message.contains("No enum constant") && message.contains("EventType.LOCK_"));
		}
	}

	/**
	 * Writes an {@link EventType} under its protocol 1 name on every cluster payload. See
	 * {@link EventType#storageName()}.
	 */
	static final class WireEventTypeSerializer extends ValueSerializer<EventType> {
		@Override
		public void serialize(EventType value, JsonGenerator gen, SerializationContext ctxt) {
			gen.writeString(value.storageName());
		}
	}

	/**
	 * The mapper for everything that crosses the cluster wire: the injected mapper plus
	 * {@link WireEventTypeSerializer}. MCP tool output and the Operator Console keep the injected
	 * mapper and so the real event types.
	 */
	static ObjectMapper wireMapper(ObjectMapper injected) {
		SimpleModule module = new SimpleModule("tigerteam-cluster-wire");
		module.addSerializer(EventType.class, new WireEventTypeSerializer());
		return injected.rebuild().addModule(module).build();
	}

	@Inject
	TigerTeamConfig config;

	@Inject
	TigerTeamStore store;

	@Inject
	TigerTeamEventHub eventHub;

	@Inject
	ObjectMapper injectedMapper;

	/**
	 * Cluster wire mapper, built from {@link #injectedMapper} by {@link #wireMapper(ObjectMapper)}.
	 */
	ObjectMapper mapper;

	@PostConstruct
	void initWireMapper() {
		nodeId();
		this.mapper = wireMapper(injectedMapper);
	}

	/**
	 * The mapper this service writes cluster payloads with. A method, because tests hold a client
	 * proxy.
	 */
	ObjectMapper clusterWireMapper() {
		return mapper;
	}

	@Inject
	Vertx vertx;

	@Inject
	Instance<HttpServer> quarkusHttpServer;

	/** The console's routes for a phone on the TLS listener; the console needs this service too. */
	@Inject
	Instance<OperatorWebConsole> phoneConsole;

	@org.eclipse.microprofile.config.inject.ConfigProperty(name = "quarkus.application.version", defaultValue = "")
	String applicationVersion;

	@org.eclipse.microprofile.config.inject.ConfigProperty(name = "quarkus.mcp.server.server-info.instructions", defaultValue = "")
	String workerInstructions;

	private String workerLoopHint() {
		return workerLoopHint(workerInstructions, config.maxWaitSeconds());
	}

	/**
	 * The server instructions already tell a worker about claimTask, so the task hint is added only
	 * without them.
	 */
	static String workerLoopHint(String instructions, long maxWaitSeconds) {
		String base = instructions == null ? "" : instructions.trim();
		if (!base.contains("claimTask"))
			base = (base.isEmpty() ? "" : base + " ") + TigerTeamTasks.HINT;
		return base + " Maximum wait: " + maxWaitSeconds + " seconds.";
	}

	private volatile String nodeId;
	private final String hostLabel = resolveHostLabel();
	private final String startedAt = Instant.now().toString();
	private final Object electionLock = new Object();
	private final AtomicInteger incomingVotes = new AtomicInteger();
	private final Map<String, PreVoteOrder> grantedOrders = new java.util.HashMap<>();
	private volatile java.util.concurrent.ScheduledFuture<?> campaignRetry;
	private long retryTicket;

	record PreVoteOrder(String cluster, long term, String storage, long delayMicros, long grantedAt) {
		boolean precedes(VoteRequest proposal, long ownDelay, long now) {
			return now - grantedAt < TimeUnit.SECONDS.toNanos(5) && cluster.equals(proposal.clusterId())
					&& term == proposal.candidateEpoch() && !storage.equals(proposal.candidateStorageId())
					&& (delayMicros < ownDelay
							|| delayMicros == ownDelay && storage.compareTo(proposal.candidateStorageId()) < 0);
		}
	}

	private volatile int retryRound;
	private final Map<String, ReverseProof> reverseProofs = new ConcurrentHashMap<>();

	private record ReverseProof(String cluster, String storage, String node, String url, long atNanos,
			HistorySide history) {
		boolean matches(VoteRequest req) {
			return cluster.equals(req.clusterId()) && storage.equals(req.candidateStorageId())
					&& node.equals(req.candidateNodeId()) && url.equals(req.candidateUrl())
					&& System.nanoTime() - atNanos < TimeUnit.SECONDS.toNanos(5);
		}
	}

	private static final String VERSION_HEADER = "X-TigerTeam-State-Version", CAPABILITY = "X-TigerTeam-Delta";
	private final SnapshotPublisher snapshots = new SnapshotPublisher();
	private final Set<HttpServerResponse> versionStreams = ConcurrentHashMap.newKeySet();
	private volatile long lastQuietVersion = -1;
	private long eventSeq = -1, eventVersion;

	private synchronized void resetStreamVersions() {
		eventSeq = -1;
		lastQuietVersion = -1;
	}

	private synchronized long versionForEvent(long seq) {
		if (seq != eventSeq) {
			eventVersion = store.stateVersion();
			eventSeq = seq;
		}
		return eventVersion;
	}

	// Null for a version without it. Tests take it away to act as an older version.
	private volatile Integer reconcileSupport = ClusterMerge.SUPPORT;
	private volatile ClusterMerge merge;
	private volatile long joinOfferedNanos = System.nanoTime() - TimeUnit.MINUTES.toNanos(1);
	private final Map<String, Long> hintsSent = new ConcurrentHashMap<>();
	private volatile boolean replicaFresh, sharedStorageWithHub, streamConnected;
	private volatile String leaderStorage = "";
	// The leader whose own rows this process has held since it attached.
	private volatile ReplicaSync.Leader provenLeader;
	private volatile String leaderCluster = "";
	private volatile TigerTeamStore.ReplicaHead heartbeatHead;
	private final ReplicaDelta.Fallback deltaFallback = new ReplicaDelta.Fallback();
	private final AtomicLong deltaSyncs = new AtomicLong();
	private volatile long warnedEpoch = -1, staleCampaignAt, lastSweepNanos;
	private final AtomicLong fullSyncs = new AtomicLong(), siblingSyncs = new AtomicLong(),
			sharedSyncs = new AtomicLong(), unchangedSyncs = new AtomicLong(), received = new AtomicLong();
	private final AtomicLong longestHeartbeatMs = new AtomicLong(), heartbeatErrors = new AtomicLong();
	private volatile String fallback = "", lastSyncAt = "";
	private final ReplicaSync replicaSync = new ReplicaSync(new ReplicaSync.Driver() {
		public ReplicaSync.Result synchronize(ReplicaSync.Demand demand) throws Exception {
			deltaFallback.select(demand.leader());
			var result = synchronizeReplica(demand);
			if (result.synced()) {
				deltaFallback.succeeded();
				confirmVoterChange();
			}
			return result;
		}

		public boolean inspect(ReplicaSync.Leader leader) {
			return inspectReplica(leader);
		}
	});

	private record VersionedRpc(Object result, Long version) {
	}

	private TigerTeamModel.ReplicationMetrics replicationMetrics() {
		return new TigerTeamModel.ReplicationMetrics(store.stateVersion(), mode == ClusterMode.HUB || replicaFresh,
				fullSyncs.get(), unchangedSyncs.get(), deltaSyncs.get(), sharedSyncs.get(), siblingSyncs.get(),
				received.get(), fallback, lastSyncAt, snapshots.exports.get(), snapshots.bytesSent.get(),
				snapshots.deltaBytesSent.get(), longestHeartbeatMs.get(), heartbeatErrors.get(), replicaSync.lastError,
				replicaSync.lastErrorAt);
	}

	private final java.util.concurrent.atomic.AtomicReference<CompletableFuture<Void>> campaignRunning = new java.util.concurrent.atomic.AtomicReference<>();
	private final AtomicLong lastFailoverAttempt = new AtomicLong();
	private volatile long nextCampaignMs;
	private volatile long campaignDelayMs = 2000;
	private volatile long unreachableUntilMs;
	private final AtomicLong observedPeerTerm = new AtomicLong();
	private volatile int unreachableRounds;
	private volatile Set<String> previousReachable = Set.of();
	private final Map<String, ProbeWindow> pendingProbes = new ConcurrentHashMap<>();
	private final Set<HttpServerResponse> hubStreams = ConcurrentHashMap.newKeySet();
	private final AtomicBoolean taskSyncPending = new AtomicBoolean();
	private final Map<String, HubHealth> campaignHealth = new ConcurrentHashMap<>();
	private final Map<String, AtomicLong> reportCounters = new ConcurrentHashMap<>();
	private volatile ExecutorService probeExecutor;
	private volatile ScheduledExecutorService heartbeatScheduler;

	/** Background work can still read the database for a moment after the stop. */
	void awaitStoppedForTest() throws InterruptedException {
		for (ExecutorService executor : new ExecutorService[] {heartbeatScheduler, clusterScheduler, probeExecutor})
			if (executor != null)
				executor.awaitTermination(10, TimeUnit.SECONDS);
	}

	private synchronized ExecutorService probes() {
		if (probeExecutor == null) {
			probeExecutor = Executors
					.newThreadPerTaskExecutor(Thread.ofVirtual().name("tigerteam-probe-", 0).factory());
		}
		return probeExecutor;
	}

	private synchronized ScheduledExecutorService heartbeats() {
		if (heartbeatScheduler == null) {
			heartbeatScheduler = Executors.newSingleThreadScheduledExecutor(
					Thread.ofPlatform().name("tigerteam-heartbeat").daemon().factory());
		}
		return heartbeatScheduler;
	}

	private final AtomicBoolean shuttingDown = new AtomicBoolean();
	private final AtomicBoolean bootstrapped = new AtomicBoolean();
	private final AtomicBoolean bootstrapping = new AtomicBoolean();
	private final AtomicBoolean hintWritePending = new AtomicBoolean();
	private final java.util.concurrent.atomic.AtomicReference<CompletableFuture<Void>> discoveryRunning = new java.util.concurrent.atomic.AtomicReference<>();
	private volatile long siblingCampaignUntilMs;
	private final AtomicLong lastSseWarnMillis = new AtomicLong();
	private final ReplayGuard replayGuard = new ReplayGuard();
	private final TlsPinRegistry tlsPinRegistry = new TlsPinRegistry();
	private final Map<String, String> verifiedChannelBindingByUrl = new ConcurrentHashMap<>();
	private final ConcurrentLinkedQueue<ChannelAgentRef> pendingDisconnects = new ConcurrentLinkedQueue<>();

	private volatile HttpClient helloHttpClient;
	private volatile HttpClient pinnedClusterHttpClient;
	private ScheduledExecutorService clusterScheduler;
	private volatile TigerTeamMdnsService mdnsService;
	private volatile SelfSignedTlsIdentity tlsIdentity;
	private volatile LanListener lanTlsServer;
	static final int DEFAULT_LAN_PORT = 18089;
	/** Tests use another one, because a server on this machine can have the real one. */
	static volatile int defaultLanPort = DEFAULT_LAN_PORT;
	/** What to do about a busy port. See {@link LanPort}. */
	private final LanPort lanPort = new LanPort();
	private final java.util.concurrent.locks.ReentrantLock lanPortCheck = new java.util.concurrent.locks.ReentrantLock();
	// Another process has the port, so this one has no LAN listener and cannot become Hub.
	private volatile boolean withoutLanPort;
	// A new store could not start its first Hub at boot, because it had no port yet.
	private volatile boolean freshWithoutLanPort;
	/** The number of this process as owner of the port, or null. */
	private volatile Long lanOwner;
	// Vert.x can share a bound port between servers in one JVM. Each cluster identity must own its listener,
	// so the port is reserved once, for the anchor socket, and its other sockets do not reserve it again.
	private static final Set<Integer> BOUND_LAN_PORTS = ConcurrentHashMap.newKeySet();
	private volatile LanListener retiringLanServer;
	private volatile MachineIdentityKey machineKey;
	private final OperatorRateLimit operatorHelloLimit = new OperatorRateLimit(60, 20);

	private record LanEndpoint(int port, String url) {
	}

	private volatile String localClusterKey;
	private volatile String testAuthTokenOverride;

	private FileChannel hubLockChannel;
	private FileLock hubFileLock;
	// A round took the lock for this Spoke. Guarded by electionLock.
	private boolean lockForRound;

	private volatile int testBoundHttpPortOverride = -1;
	private volatile int localHttpPort;
	private volatile String localBaseUrl = "http://127.0.0.1:0";
	private volatile LanEndpoint lan = new LanEndpoint(0, "");
	// Start in non-authoritative SPOKE mode until election/bootstrap proves exclusive leadership.
	private volatile ClusterMode mode = ClusterMode.SPOKE;
	private volatile long epoch = 1L;
	private volatile long activeHubEpoch = 0L;

	/** The epoch of the Hub that this Spoke follows. */
	long activeHubEpoch() {
		return activeHubEpoch;
	}

	private volatile String activeHubNodeId = "";
	private volatile String activeHubUrl = "";
	private volatile boolean verifiedReplicaReady = false;
	private volatile String verifiedLeaderNodeId = "";
	private volatile long verifiedLocalSeq = 0L;
	private volatile long lastHubUnreachableAtMs = 0L;
	private volatile long lastVoteGrantedAtMs = 0L;
	private volatile String lastUnreachableHubUrl = "";
	private volatile boolean peerElectionRpcEnabled = true;
	private volatile int localProtocolVersion = TigerTeamModel.CLUSTER_PROTOCOL_VERSION;
	private volatile int localMinProtocolVersion = TigerTeamModel.MIN_SUPPORTED_CLUSTER_PROTOCOL;
	private volatile Thread spokeSseThread;

	void registerClusterRoutes(
		@Observes
		Router router) {
		mountClusterRoutes(router, false);
	}

	private void publishReplica(
		RoutingContext ctx, long snapEpoch, boolean delta,
		java.util.concurrent.CompletableFuture<SnapshotPublisher.Payload> published) {
		published.whenComplete((payload, error) -> ctx.vertx().runOnContext(ignored -> {
			if (ctx.response().closed() || !requireActiveHubForClusterEndpoint(ctx))
				return;
			if (epoch != snapEpoch) {
				writeJson(ctx, 409, Map.of("ok", false, "errorType", "NotHubException", "error", "Hub epoch changed"));
				return;
			}
			if (error != null) {
				writeError(ctx, error instanceof java.util.concurrent.CompletionException && error.getCause() != null
						? error.getCause() : error);
				return;
			}
			var response = ctx.response();
			putProtocolVersionHeaders(response);
			response.putHeader("Content-Type", "application/json; charset=utf-8").putHeader("Vary", "Accept-Encoding");
			if (payload.version() >= 0)
				response.putHeader(VERSION_HEADER, Long.toString(payload.version()));
			if (payload.gzip())
				response.putHeader("Content-Encoding", "gzip");
			(delta ? snapshots.deltaBytesSent : snapshots.bytesSent).addAndGet(payload.bytes().length);
			response.end(Buffer.buffer(payload.bytes()));
		}));
	}

	private static boolean acceptsGzip(RoutingContext ctx) {
		String encoding = ctx.request().getHeader("Accept-Encoding");
		return encoding != null
				&& java.util.Arrays.stream(encoding.split(",")).anyMatch(x -> x.trim().equalsIgnoreCase("gzip"));
	}

	/**
	 * Loads this machine's identity key. A missing file is created only while the cluster does not
	 * know a key for this data directory yet: otherwise a copy of the database could be given a new
	 * identity without anyone noticing.
	 */
	private MachineIdentityKey loadMachineKey() {
		String known;
		try {
			known = store.machinePublicKey(store.storageInstanceId());
		} catch (IllegalStateException unreadable) {
			// Without the voters it is unknown whether the cluster knows a key, so an existing file is used and
			// none is created. The node then has no key until the next heartbeat can read the voters.
			if (!Files.exists(store.dataDirPath().resolve(MachineIdentityKey.FILE_NAME))) {
				LOG.warnf("Cannot read the voters, so this node has no machine key yet: %s", unreadable.getMessage());
				return null;
			}
			known = "";
		}
		MachineIdentityKey key = MachineIdentityKey.loadOrCreate(store.dataDirPath(), known.isEmpty());
		if (!known.isEmpty() && !known.equals(key.publicKeyBase64Url()))
			LOG.warnf(
					"%s holds a different key than the cluster knows for this machine (%s...). Peers that pinned "
							+ "the old key will not trust this machine until it is paired again.",
					MachineIdentityKey.FILE_NAME, known.substring(0, Math.min(12, known.length())));
		return key;
	}

	MachineIdentityKey machineKey() {
		return machineKey;
	}

	private String machineKeyForHeartbeat() {
		MachineIdentityKey key = machineKey;
		if (key == null) {
			try {
				key = machineKey = loadMachineKey();
			} catch (IllegalStateException damaged) {
				// Startup already reported the problem. The heartbeat goes out without a key.
				return null;
			}
		}
		return key == null ? null : key.publicKeyBase64Url();
	}

	/**
	 * Where a phone can reach the operator routes of this machine: only addresses the listener
	 * really has, on the port the user expects, and never one behind a virtual adapter that the
	 * phone cannot reach. Empty while the listener runs on a fallback port.
	 */
	List<String> operatorAddresses() {
		LanListener listener = lanTlsServer;
		if (listener == null || listener.wildcard)
			return List.of();
		int port = listener.actualPort();
		if (port != config.lanPort().filter(p -> p > 0).orElse(defaultLanPort))
			return List.of();
		return OperatorAddresses.select(listener.secondaries.keySet(), port, OperatorAddresses::virtualInterface);
	}

	/** The fields that prove this machine's key holds the TLS certificate the client sees. */
	private Map<String, Object> machineHello(String clusterId, String nonce, boolean tlsServer) {
		Map<String, Object> out = new LinkedHashMap<>();
		MachineIdentityKey key = machineKey;
		out.put("clusterId", clusterId);
		if (key == null)
			return out;
		SelfSignedTlsIdentity tls = tlsServer ? tlsIdentity : null;
		if (tls != null)
			out.put("certSha256", tls.certSha256Hex());
		out.put("machinePublicKey", key.publicKeyBase64Url());
		out.put("machineKeySha256", key.sha256Hex());
		if (tls != null)
			out.put("machineProof", key.helloProof(clusterId, nonce, tls.certSha256Hex()));
		return out;
	}

	/** Addresses the user named, which may call the operator routes even when they are public. */
	private List<InetAddress> namedOperatorSources() {
		List<InetAddress> named = new ArrayList<>();
		// What the advertise host resolved to on this machine at the last bind: no DNS on the request path.
		InetAddress advertised = NetworkAddressFilter.parseLiteral(advertisedLocal);
		if (advertised != null)
			named.add(advertised);
		for (String part : config.lanBind().orElse("").split(",")) {
			InetAddress a = NetworkAddressFilter.parseLiteral(part);
			if (a != null && !a.isAnyLocalAddress())
				named.add(a);
		}
		return named;
	}

	/**
	 * {@code GET /api/operator/hello}: unauthenticated, so a phone or browser can check which
	 * machine it reached before it trusts the certificate.
	 */
	private void operatorHello(RoutingContext ctx, boolean tlsServer) {
		SocketAddress remote = ctx.request().remoteAddress();
		String peer = remote == null ? null : remote.hostAddress();
		if (tlsServer ? !NetworkAddressFilter.isAllowedOperatorSource(peer, namedOperatorSources())
				: !isDirectLoopbackRequest(ctx)) {
			writeJson(ctx, 403, Map.of("ok", false, "error", "Operator routes are not served to this address"));
			return;
		}
		if (!tlsServer) {
			// A web page on another site must not reach this through a DNS name that points to 127.0.0.1.
			// The authority is the Host header in HTTP/1.1 and :authority in HTTP/2.
			var authority = ctx.request().authority();
			if (authority == null || !TigerTeamTlsAndAuth.isLoopbackHost(authority.host())) {
				writeJson(ctx, 403, Map.of("ok", false, "error", "Non-loopback Host header rejected"));
				return;
			}
		}
		if (!operatorHelloLimit.tryAcquire(peer, System.nanoTime())) {
			ctx.response().putHeader("Retry-After", "1");
			writeJson(ctx, 429, Map.of("ok", false, "error", "Too many requests"));
			return;
		}
		String query = ctx.request().getParam("nonce");
		String header = ctx.request().getHeader(TigerTeamTlsAndAuth.HEADER_HELLO_NONCE);
		if (query != null && header != null && !query.equals(header)) {
			writeJson(ctx, 400, Map.of("ok", false, "error", "nonce and X-TigerTeam-Nonce differ"));
			return;
		}
		String nonce = query != null ? query : header;
		if (nonce == null || !MachineIdentityKey.NONCE.matcher(nonce).matches()) {
			writeJson(ctx, 400,
					Map.of("ok", false, "error", "nonce must be 16 to 128 characters of A-Z a-z 0-9 . _ -"));
			return;
		}
		ctx.vertx().executeBlocking(() -> {
			String clusterId = adoptedClusterId();
			// A blank ID is a failed read. Over TLS the reply is only worth something with its proof.
			if (clusterId == null || clusterId.isBlank() || (tlsServer && (machineKey == null || tlsIdentity == null)))
				return null;
			Map<String, Object> out = new LinkedHashMap<>();
			out.put("ok", true);
			out.put("protocolVersion", localProtocolVersion);
			out.put("serverVersion", localServerVersion());
			out.put("storageInstanceId", store.storageInstanceId());
			out.put("nodeId", nodeId);
			out.put("mode", mode.name());
			out.put("tls", tlsServer);
			out.putAll(machineHello(clusterId, nonce, tlsServer));
			// The same as GET /api/operator/status: a phone compares the Creator key with the one it paired with.
			var trust = OperatorTrustAnchor.read(store.dataDirPath());
			out.put("operatorEnrolled", store.operatorLocked());
			out.put("rootKeySha256", trust.current() == null ? "" : trust.current().rootKeyId());
			return out;
		}, false).onSuccess(out -> {
			if (out == null) {
				ctx.response().putHeader("Retry-After", "5");
				writeJson(ctx, 503,
						Map.of("ok", false, "error", "This node is not ready: no cluster or no machine key yet"));
			} else {
				writeJson(ctx, 200, out);
			}
		}).onFailure(err -> writeError(ctx, err));
	}

	private void mountClusterRoutes(Router router, boolean tlsServer) {
		BodyHandler bodyHandler = BodyHandler.create().setBodyLimit(16L * 1024L * 1024L);

		io.vertx.core.Handler<RoutingContext> hello = ctx -> {
			if (!enforceNonBrowserAndLoopbackBoundary(ctx, tlsServer, false)) {
				return;
			}
			String clientNonce = ctx.request().getHeader(TigerTeamTlsAndAuth.HEADER_HELLO_NONCE);
			Optional<String> secretOpt = serverClusterSecret(tlsServer);
			if (secretOpt.isPresent() && clientNonce != null && clientNonce.length() >= 16
					&& clientNonce.length() <= 128) {
				String binding = serverChannelBinding(tlsServer);
				String proof = TigerTeamTlsAndAuth.computeHelloServerProof(secretOpt.get(), binding, clientNonce);
				ctx.response().putHeader(TigerTeamTlsAndAuth.HEADER_SERVER_PROOF, proof);
			}
			Map<String, Object> reply = new LinkedHashMap<>(
					Map.of("ok", true, "protocol", "tigerteam-" + localProtocolVersion, "protocolVersion",
							localProtocolVersion, "minProtocolVersion", localMinProtocolVersion, "tls", tlsServer));
			if (!tlsServer || clientNonce == null || !MachineIdentityKey.NONCE.matcher(clientNonce).matches()) {
				writeJson(ctx, 200, reply);
				return;
			}
			ctx.vertx().executeBlocking(() -> {
				String clusterId = adoptedClusterId();
				// Without an ID or a key, an older peer still gets the fields it reads.
				if (clusterId != null && !clusterId.isBlank() && machineKey != null)
					reply.putAll(machineHello(clusterId, clientNonce, true));
				return reply;
			}, false).onSuccess(r -> writeJson(ctx, 200, r)).onFailure(err -> writeError(ctx, err));
		};
		router.get("/api/cluster/hello").handler(hello);
		router.get("/api/operator/hello").handler(ctx -> operatorHello(ctx, tlsServer));
		router.get("/probe/:id/api/cluster/hello").handler(hello);
		router.get("/probe/:id/api/cluster/health").handler(ctx -> {
			// The legacy client signs the API path relative to the supplied base.
			String id = ctx.pathParam("id");
			String path = "/api/cluster/health";
			if (!("/probe/" + id + path).equals(rawPathAndQuery(ctx))
					|| !authorizeClusterRequest(ctx, tlsServer, false, path)) {
				if (!ctx.response().ended())
					ctx.response().setStatusCode(400).end();
				return;
			}
			ProbeWindow window = pendingProbes.get(id);
			if (window != null && System.nanoTime() - window.deadline() < 0)
				window.seen().set(true);
			// Even late probes cannot lead to attachment, including after promotion.
			HubHealth reply = new HubHealth(nodeId, ClusterMode.SPOKE, epoch, 0L, localBaseUrl, "",
					PlatformInfo.localOs(), PlatformInfo.localArch(), "", startedAt, "", "", localProtocolVersion,
					localMinProtocolVersion);
			writeJson(ctx, 200, reply);
		});
		router.get("/api/cluster/health").handler(ctx -> {
			if (!authorizeClusterRequest(ctx, tlsServer, false)) {
				return;
			}
			ctx.vertx().executeBlocking(() -> tlsServer ? readLocalHealth() : currentHealth(), false)
					.onSuccess(h -> writeJson(ctx, 200, h)).onFailure(err -> writeError(ctx, err));
		});

		router.get("/api/cluster/status").handler(ctx -> {
			if (!authorizeClusterRequest(ctx, tlsServer, false)) {
				return;
			}
			ctx.vertx().executeBlocking(this::getLocalClusterStatus, false).onSuccess(s -> writeJson(ctx, 200, s))
					.onFailure(err -> writeError(ctx, err));
		});

		router.get(ReplicaDelta.PATH).handler(ctx -> {
			if (!authorizeClusterRequest(ctx, tlsServer, false) || !requireActiveHubForClusterEndpoint(ctx))
				return;
			long term = epoch;
			try {
				var request = ReplicaDelta.Request.parse(ctx.request()::getParam);
				publishReplica(ctx, term, true,
						snapshots.delta(acceptsGzip(ctx), mapper, () -> store.exportDelta(nodeId, term, request)));
			} catch (IllegalArgumentException badQuery) {
				writeError(ctx, badQuery);
			}
		});

		router.get("/api/cluster/snapshot").handler(ctx -> {
			if (!authorizeClusterRequest(ctx, tlsServer, false) || !requireActiveHubForClusterEndpoint(ctx))
				return;
			long term = epoch;
			boolean gzip = acceptsGzip(ctx);
			ctx.vertx().executeBlocking(store::stateVersion, false)
					.onSuccess(floor -> publishReplica(ctx, term, false,
							snapshots.request(nodeId, term, floor, gzip, mapper,
									() -> store.exportClusterSnapshot(nodeId, term))))
					.onFailure(err -> writeError(ctx, err));
		});

		router.get("/api/cluster/stream").handler(ctx -> {
			if (!authorizeClusterRequest(ctx, tlsServer, false) || !requireActiveHubForClusterEndpoint(ctx)) {
				return;
			}
			HttpServerResponse resp = ctx.response();
			resp.setChunked(true);
			resp.putHeader("Content-Type", "text/event-stream; charset=utf-8");
			resp.putHeader("Cache-Control", "no-cache");
			putProtocolVersionHeaders(resp);

			Runnable unsub = eventHub.subscribeSse(ev -> {
				if (resp.closed() || mode != ClusterMode.HUB) {
					return;
				}
				try {
					String json = mapper.writeValueAsString(ev);
					String hint = "";
					try {
						hint = ": v=" + versionForEvent(ev.seq()) + "\n";
					} catch (Exception e) {
						LOG.debug("Sending event without a version hint", e);
					}
					resp.write(hint + "id: " + ev.seq() + "\nevent: tigerteam\ndata: " + json + "\n\n");
				} catch (Exception ignored) {
				}
			});
			Runnable close = () -> {
				hubStreams.remove(resp);
				versionStreams.remove(resp);
				reverseVotes.closed(resp);
				unsub.run();
			};
			resp.closeHandler(v -> close.run());
			resp.exceptionHandler(t -> close.run());
			hubStreams.add(resp);
			if ("1".equals(ctx.request().getHeader(CAPABILITY)))
				versionStreams.add(resp);
			if (votesInReverse())
				reverseVotes.opened(resp, ctx.request().getParam("storage"), ctx.request().getParam("caps"));
			if (mode != ClusterMode.HUB) {
				close.run();
				resp.end();
				return;
			}
			resp.write(": hub=" + nodeId + " epoch=" + epoch + "\n\n");
		});

		router.post("/api/cluster/rpc").handler(bodyHandler).handler(ctx -> {
			if (!authorizeClusterRequest(ctx, tlsServer, true))
				return;
			if (bootstrapped.get()) {
				ctx.next();
				return;
			}
			// Never block the event loop or the peer discovery endpoints during cold boot.
			ctx.vertx().executeBlocking(() -> {
				awaitBootstrappedForOperation();
				return null;
			}, false).onSuccess(ignored -> ctx.next()).onFailure(err -> writeError(ctx, err));
		}).handler(ctx -> {
			if (!merge().holding() || !changesData(ctx)) {
				ctx.next();
				return;
			}
			// The votes for this round need the worker threads.
			var context = ctx.vertx().getOrCreateContext();
			Thread.startVirtualThread(() -> {
				merge().awaitOutcome();
				context.runOnContext(ignored -> ctx.next());
			});
		}).handler(ctx -> {
			if (!requireActiveHubForClusterEndpoint(ctx)) {
				return;
			}
			ctx.vertx().executeBlocking(() -> {
				Map<String, Object> req = mapper.readValue(ctx.body().asString(), MAP_OBJ_TYPE);
				Object result = dispatchLocalRpc(req);
				try {
					return new VersionedRpc(result, store.stateVersion());
				} catch (RuntimeException unavailable) {
					LOG.debug("Could not attach a state version to completed RPC", unavailable);
					return new VersionedRpc(result, null);
				}
			}).onSuccess(res -> {
				if (res.version() != null)
					ctx.response().putHeader(VERSION_HEADER, Long.toString(res.version()));
				writeJson(ctx, 200, Map.of("ok", true, "result", res.result() != null ? res.result() : Map.of()));
			}).onFailure(err -> writeError(ctx, err));
		});

		router.post("/api/cluster/heartbeat").handler(bodyHandler).handler(ctx -> {
			if (!authorizeClusterRequest(ctx, tlsServer, true) || !requireActiveHubForClusterEndpoint(ctx)) {
				return;
			}
			ctx.vertx().executeBlocking(() -> {
				NodeHeartbeatRequest hb = mapper.readValue(ctx.body().asString(), NodeHeartbeatRequest.class);
				if (nodeId.equals(hb.nodeId()) || hb.mode() == ClusterMode.HUB)
					throw new IllegalArgumentException("Expected a remote Spoke heartbeat");
				if (hb.epoch() > this.epoch) {
					throw new IllegalStateException(
							"Heartbeat epoch " + hb.epoch() + " exceeds Hub epoch " + this.epoch);
				}
				store.recordNodeHeartbeat(hb, System.currentTimeMillis(), store.defaultLeaseDurationMs(), tlsServer);
				reachability.heard(hb.storageInstanceId());
				return Map.of("ok", true, "hubNodeId", nodeId, "epoch", epoch);
			}, false).onSuccess(res -> writeJson(ctx, 200, res)).onFailure(err -> writeError(ctx, err));
		});

		router.post("/api/cluster/disconnect-node").handler(bodyHandler).handler(ctx -> {
			if (!authorizeClusterRequest(ctx, tlsServer, true) || !requireActiveHubForClusterEndpoint(ctx)) {
				return;
			}
			ctx.vertx().executeBlocking(() -> {
				Map<String, Object> body = mapper.readValue(ctx.body().asString(), MAP_OBJ_TYPE);
				String deadNodeId = str(body.get("nodeId"));
				String reason = str(body.get("reason"));
				store.markNodeOffline(deadNodeId, reason, System.currentTimeMillis());
				return Map.of("ok", true);
			}).onSuccess(res -> writeJson(ctx, 200, res)).onFailure(err -> writeError(ctx, err));
		});

		for (boolean preview : List.of(true, false)) {
			router.post(preview ? "/api/cluster/prevote" : "/api/cluster/vote").handler(bodyHandler).handler(ctx -> {
				if (!authorizeClusterRequest(ctx, tlsServer, true)) {
					return;
				}
				// Count before worker dispatch. The campaign may hold electionLock doing local I/O.
				var pending = new AtomicBoolean(!preview);
				if (!preview)
					incomingVotes.incrementAndGet();
				try {
					ctx.vertx().executeBlocking(() -> {
						try {
							VoteRequest vr = mapper.readValue(ctx.body().asString(), VoteRequest.class);
							long delay = preview ? parseDelayMicros(ctx.request().query()) : -1;
							return handleVoteRequest(vr, preview, delay);
						} finally {
							finishIncomingVote(pending);
						}
					}, false).onSuccess(res -> writeJson(ctx, 200, res)).onFailure(err -> {
						finishIncomingVote(pending);
						writeError(ctx, err);
					});
				} catch (RuntimeException | Error failure) {
					finishIncomingVote(pending);
					throw failure;
				}
			});
		}

		router.post(ClusterMerge.PATH).handler(bodyHandler).handler(ctx -> {
			if (!authorizeClusterRequest(ctx, tlsServer, true))
				return;
			ctx.vertx()
					.executeBlocking(
							() -> merge().handle(mapper.readValue(ctx.body().asString(), ReconcileRequest.class),
									tlsServer && fromThisMachine(ctx)),
							false)
					.onSuccess(res -> writeJson(ctx, 200, res)).onFailure(err -> writeError(ctx, err));
		});

		router.post(ReverseVotes.PATH).handler(bodyHandler).handler(ctx -> {
			if (!authorizeClusterRequest(ctx, tlsServer, true) || !requireActiveHubForClusterEndpoint(ctx))
				return;
			ctx.vertx()
					.executeBlocking(() -> ballot(mapper.readValue(ctx.body().asString(), BallotRequest.class)), false)
					.onSuccess(res -> writeJson(ctx, 200, res)).onFailure(err -> writeError(ctx, err));
		});

		router.post(CarryOver.PATH).handler(bodyHandler).handler(ctx -> {
			if (!authorizeClusterRequest(ctx, tlsServer, true) || !requireActiveHubForClusterEndpoint(ctx))
				return;
			ctx.vertx()
					.executeBlocking(
							() -> takeOver(mapper.readValue(ctx.body().asString(), TigerTeamModel.CarryRequest.class)),
							false)
					.onSuccess(res -> writeJson(ctx, 200, res)).onFailure(err -> writeError(ctx, err));
		});

		router.post(OperatorKeyPush.PATH).handler(bodyHandler).handler(ctx -> {
			if (!authorizeClusterRequest(ctx, tlsServer, true) || !requireActiveHubForClusterEndpoint(ctx))
				return;
			ctx.vertx()
					.executeBlocking(() -> takeOperatorKeys(
							mapper.readValue(ctx.body().asString(), OperatorKeyPush.Request.class)), false)
					.onSuccess(res -> writeJson(ctx, 200, res)).onFailure(err -> writeError(ctx, err));
		});

		router.post("/api/cluster/announce-leader").handler(bodyHandler).handler(ctx -> {
			if (!authorizeClusterRequest(ctx, tlsServer, true)) {
				return;
			}
			ctx.vertx().executeBlocking(() -> {
				LeaderAnnouncement ann = mapper.readValue(ctx.body().asString(), LeaderAnnouncement.class);
				handleLeaderAnnouncement(ann);
				return Map.of("ok", true);
			}, false).onSuccess(res -> writeJson(ctx, 200, res)).onFailure(err -> writeError(ctx, err));
		});
	}

	void onStart(
		@Observes
		StartupEvent ev) {
		nodeId();
		probes();
		heartbeats();
		this.localClusterKey = TigerTeamTlsAndAuth.loadOrCreateLocalClusterKey(store.dataDirPath());
		this.machineKey = loadMachineKey();
		this.epoch = Math.max(1L, store.currentPersistedEpoch());
		this.helloHttpClient = HttpClient.newBuilder().version(HttpClient.Version.HTTP_1_1)
				.sslContext(TigerTeamTlsAndAuth.createClusterClientSslContext()).connectTimeout(Duration.ofSeconds(3))
				.build();
		this.pinnedClusterHttpClient = HttpClient.newBuilder().version(HttpClient.Version.HTTP_1_1)
				.sslContext(TigerTeamTlsAndAuth.createPinnedClusterClientSslContext(tlsPinRegistry))
				.connectTimeout(Duration.ofSeconds(3)).build();
		clusterScheduler = Executors.newScheduledThreadPool(2, r -> {
			Thread t = new Thread(r, "tigerteam-cluster-worker");
			t.setDaemon(true);
			return t;
		});

		store.setLocalActivitySource(nodeId, eventHub::localActivity);
		store.taskHub().onSync(() -> {
			// A new Spoke already gets a full snapshot on attachment.
			if (!hubStreams.isEmpty())
				taskSyncPending.set(true);
		});
		clusterScheduler.scheduleWithFixedDelay(() -> {
			if (mode != ClusterMode.HUB || hubStreams.isEmpty())
				return;
			try {
				long version = store.stateVersion();
				boolean tasks = taskSyncPending.getAndSet(false);
				boolean changed = lastQuietVersion != version;
				lastQuietVersion = version;
				for (var response : hubStreams) {
					boolean capable = versionStreams.contains(response);
					if (!tasks && !(changed && capable))
						continue;
					try {
						if (!response.closed())
							response.write("event: sync\ndata: "
									+ (capable ? "{\"stateVersion\":" + version + "}" : "{}") + "\n\n");
					} catch (RuntimeException disconnected) {
						hubStreams.remove(response);
						versionStreams.remove(response);
					}
				}
			} catch (RuntimeException e) {
				LOG.debug("Could not signal replica version", e);
			}
		}, 1, 1, TimeUnit.SECONDS);
		eventHub.addDisconnectListener(this::onLocalSessionClosed);

		if (config.lanEnabled().orElse(false) && configuredAuthToken().isEmpty()) {
			LOG.warn("TIGERTEAM_LAN_ENABLED=true ignored because TIGERTEAM_AUTH_TOKEN is unset; "
					+ "staying in local loopback mode until TIGERTEAM_AUTH_TOKEN is configured.");
		}

		if (isLanModeEnabled()) {
			startLanTlsServer();
		} else if (operatorTlsMode() == OperatorTls.ON || operatorTlsMode() == OperatorTls.AUTO && hasPairedPhone()) {
			// auto (C-9): a phone that was paired must find its machines again after a restart.
			operatorOnly = true;
			startOperatorTlsServer();
		}

		ensureBootstrappedIfPortReady();
	}

	void onHttpServerStart(
		@ObservesAsync
		HttpServerStart start) {
		try {
			ensureBootstrappedIfPortReady();
		} catch (RuntimeException fatal) {
			LOG.error("Cluster bootstrap failed; terminating server startup", fatal);
			if (LaunchMode.current() != LaunchMode.TEST) {
				Quarkus.asyncExit(1);
				Thread exitWatchdog = new Thread(() -> {
					try {
						Thread.sleep(300);
					} catch (InterruptedException ignored) {
						Thread.currentThread().interrupt();
					}
					Quarkus.asyncExit(1);
				}, "tigerteam-fatal-exit");
				exitWatchdog.setDaemon(true);
				exitWatchdog.start();
			}
			throw fatal;
		}
	}

	private void awaitBootstrappedForOperation() {
		ensureBootstrappedIfPortReady();
		if (bootstrapped.get() || shuttingDown.get() || Context.isOnEventLoopThread()) {
			return;
		}
		long deadline = System.currentTimeMillis() + 3_000L;
		while (!bootstrapped.get() && !shuttingDown.get() && System.currentTimeMillis() < deadline) {
			ensureBootstrappedIfPortReady();
			if (bootstrapped.get()) {
				break;
			}
			try {
				Thread.sleep(15);
			} catch (InterruptedException ie) {
				Thread.currentThread().interrupt();
				break;
			}
		}
	}

	/**
	 * Every local change starts here. Check the role after this, because it can change meanwhile.
	 */
	void awaitChangesAllowed() {
		awaitBootstrappedForOperation();
		if (!Context.isOnEventLoopThread())
			merge().awaitOutcome();
	}

	private void ensureBootstrappedIfPortReady() {
		if (bootstrapped.get() || shuttingDown.get()) {
			return;
		}
		int boundPort = queryQuarkusBoundHttpPort();
		if (boundPort <= 0) {
			return;
		}
		if (!bootstrapping.compareAndSet(false, true))
			return;
		try {
			bootstrapCluster();
		} finally {
			bootstrapping.set(false);
		}
	}

	private void bootstrapCluster() {
		boolean freshAtBootStart;
		boolean needInitialSpokeSync = false;
		boolean needQuorumElection = false;
		String initialLeaderId = null;
		String initialLeaderUrl = null;
		synchronized (electionLock) {
			if (bootstrapped.get() || shuttingDown.get()) {
				return;
			}
			TigerTeamStore.PersistedReplicaState persisted = store.readPersistedReplicaState();
			freshAtBootStart = persisted.isFreshUninitializedStore();
			this.epoch = Math.max(this.epoch, Math.max(1L, store.currentPersistedEpoch()));
			// Restore failover/quorum candidacy only from durable proof of prior local Hub leadership
			// or a completed, sequence-verified snapshot sync with no interrupted spoke transition
			// pending (pending_sync_epoch == 0). Both former Hubs and former synced Spokes stay safe:
			// multi-store clusters still require a majority quorum, and handleVoteRequest enforces
			// Raft log completeness against each voter's (lastAuthoritativeEpoch, globalLastEventSeq).
			if (persisted.hasDurableVerifiedState()) {
				this.verifiedReplicaReady = true;
				replicaFresh = store.replicaHead().fresh(persisted.verifiedLogEpoch());
				this.verifiedLocalSeq = persisted.globalLastSeq();
			}
			detectLocalAddresses();
			int hbSec = Math.max(1, config.heartbeatIntervalSeconds());

			if (!config.clusterEnabled()) {
				// The process before this one can still be stopping.
				long end = System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(3500);
				while (!tryAcquireLocalHubFileLock()) {
					if (System.nanoTime() - end > 0 || shuttingDown.get())
						throw new IllegalStateException("Another tigerteam-mcp server already uses the data directory "
								+ store.dataDirPath() + ". With TIGERTEAM_CLUSTER_ENABLED=false, only one can."
								+ " Stop the other one, or set another TIGERTEAM_DATA_DIR");
				}
				// The process before this one has given the port up. Nobody else can be Hub here.
				openLanPortForOnlyProcess();
				startOwnTermLocked(this.epoch);
				bootstrapped.set(true);
				sendOrRecordHeartbeat();
				scheduleSafeFixedDelay("heartbeat", this::sendOrRecordHeartbeat, hbSec, hbSec);
				// The phone listener still waits for a busy port and follows interfaces that come and go.
				if (operatorOnly)
					scheduleSafeFixedDelay("network", () -> background(this::followNetworkChange), 5, 5);
				return;
			}

			if (isLanModeEnabled() && config.mdns().enabled()) {
				startMdnsInternal(config.mdns().group(), config.mdns().port(), true);
			}
			lastLanHost = detectPreferredLanIpv4();
		}
		prepareDiscovery(config.discoveryTimeoutMs(), false);
		synchronized (electionLock) {
			if (shuttingDown.get())
				return;
			SpokeTransition transition = discoverOrElectHubLocked(true, freshAtBootStart);
			bootstrapped.set(true);
			if (transition != null) {
				if (transition.requiresQuorumVote()) {
					needQuorumElection = true;
				} else {
					needInitialSpokeSync = true;
					initialLeaderId = transition.leaderNodeId();
					initialLeaderUrl = transition.leaderUrl();
				}
			}
		}

		if (needInitialSpokeSync) {
			completeSpokeTransitionOutsideLock(initialLeaderId, initialLeaderUrl, true);
		} else if (needQuorumElection && clusterScheduler != null && !shuttingDown.get()) {
			clusterScheduler.execute(() -> {
				try {
					attemptMultiStoreQuorumElection(true);
				} catch (Throwable t) {
					LOG.warn("Initial multi-store quorum election failed", t);
				}
			});
		}
		sendOrRecordHeartbeat(needInitialSpokeSync);

		int hbSec = Math.max(1, config.heartbeatIntervalSeconds());
		int announceSec = Math.max(3, config.mdns().announceIntervalSeconds());
		scheduleSafeFixedDelay("cluster-maintenance", this::periodicClusterMaintenance, announceSec, announceSec);
		scheduleSafeFixedDelay("heartbeat", this::sendOrRecordHeartbeat, hbSec, hbSec);
		scheduleSafeFixedDelay("spoke-health", this::checkSpokeHubHealth, 2, 2);
		alone().restart();
		scheduleSafeFixedDelay("reachability", () -> background(reachability::tick), 2, 2);
		scheduleSafeFixedDelay("alone", () -> background(alone()::tick), 1, 1);
		scheduleSafeFixedDelay("carry-over", () -> background(() -> {
			carryOver().tick();
			store.carried().forgetParts(System.currentTimeMillis() - Duration.ofHours(1).toMillis());
		}), 2, 1);
		scheduleSafeFixedDelay("network", () -> background(this::followNetworkChange), 5, 5);
	}

	private void scheduleSafeFixedDelay(String taskName, Runnable task, int initialDelaySec, int delaySec) {
		if (clusterScheduler == null || shuttingDown.get()) {
			return;
		}
		("heartbeat".equals(taskName) ? heartbeats() : clusterScheduler).scheduleWithFixedDelay(() -> {
			try {
				task.run();
			} catch (Throwable t) {
				if (!shuttingDown.get()) {
					LOG.warnf(t, "Scheduled cluster task '%s' encountered an error (continuing schedule)", taskName);
				}
			}
		}, initialDelaySec, delaySec, TimeUnit.SECONDS);
	}

	enum OperatorTls {
		AUTO, ON, OFF
	}

	OperatorTls operatorTlsMode() {
		String value = config.operatorTls() == null ? "" : config.operatorTls().trim();
		if (value.isEmpty())
			return OperatorTls.AUTO;
		for (OperatorTls m : OperatorTls.values()) {
			if (m.name().equalsIgnoreCase(value))
				return m;
		}
		throw new IllegalArgumentException("TIGERTEAM_OPERATOR_TLS must be auto, on or off, not " + value);
	}

	/**
	 * True when the TLS listener serves only the operator routes, because there is no cluster
	 * token.
	 */
	private volatile boolean operatorOnly;

	/**
	 * The listener for phones without a cluster. It never moves to another port: a phone finds the
	 * machine at the port it knows, so while another process holds it this one waits.
	 */
	private void startOperatorTlsServer() {
		synchronized (electionLock) {
			if (shuttingDown.get() || lanTlsServer != null)
				return;
			try {
				if (tlsIdentity == null)
					tlsIdentity = TigerTeamTlsAndAuth.generateSelfSignedIdentity(nodeId);
				int port = config.lanPort().orElse(DEFAULT_LAN_PORT);
				if (port < 0 || port > 65535)
					throw new IllegalArgumentException("Invalid LAN port " + port);
				lanTlsServer = bindLan(port);
				LOG.infof("Operator TLS listener active on %s, port %d", lanTlsServer.describe(),
						lanTlsServer.actualPort());
			} catch (Exception e) {
				if (!isBindConflict(e))
					throw new IllegalStateException("Failed to start the operator TLS listener", e);
				if (!operatorPortBusyLogged) {
					operatorPortBusyLogged = true;
					LOG.infof("Port %d is busy. The operator TLS listener starts when it is free.",
							config.lanPort().orElse(DEFAULT_LAN_PORT));
				}
			}
		}
	}

	private volatile boolean operatorPortBusyLogged;

	/**
	 * The address {@code TIGERTEAM_LAN_ADVERTISE_HOST} gave at the last bind or refresh: the
	 * literal itself, the address a host name resolved to on this machine, or an empty string. The
	 * bind plan, the public warning and the named operator sources all use this one value.
	 */
	private volatile String advertisedLocal = "";
	/** The public address last warned about, so a refresh warns only when it changes. */
	private volatile String publicAdvertiseWarned = "";

	/**
	 * Resolves {@code TIGERTEAM_LAN_ADVERTISE_HOST} again, and warns when it now selects a public
	 * address.
	 */
	String refreshAdvertisedAddress(List<InetAddress> local) {
		String address = advertisedAddress(local);
		advertisedLocal = address;
		InetAddress a = NetworkAddressFilter.parseLiteral(address);
		if (a == null || NetworkAddressFilter.classify(a) != NetworkAddressFilter.Kind.PUBLIC) {
			publicAdvertiseWarned = "";
		} else if (!address.equals(publicAdvertiseWarned)) {
			publicAdvertiseWarned = address;
			LOG.warnf("TIGERTEAM_LAN_ADVERTISE_HOST %s gives the public address %s. The TLS listener is bound there "
					+ "and answers anyone who can reach it.", config.lanAdvertiseHost().orElse(""), address);
		}
		return address;
	}

	/** For tests: the public address that was warned about, or an empty string. */
	String publicAdvertiseWarning() {
		return publicAdvertiseWarned;
	}

	/** For tests: the named sources the operator routes accept. */
	List<InetAddress> namedOperatorSourcesForTest() {
		return namedOperatorSources();
	}

	private void startLanTlsServer() {
		try {
			tlsIdentity = TigerTeamTlsAndAuth.generateSelfSignedIdentity(nodeId);
			var requested = config.lanPort();
			int port = requested.orElse(defaultLanPort);
			if (port < 0 || port > 65535)
				throw new IllegalArgumentException("Invalid LAN port " + port);
			if (port == 0)
				lanTlsServer = bindLan(0);
			else
				openLanPortAtStart(port, requested.isPresent());
			detectLocalAddresses();
			if (lanTlsServer == null) {
				LOG.infof("Another process has LAN port %d of this machine, so this one opens none", port);
				return;
			}
			LOG.infof("Encrypted TLS 1.3 LAN cluster listener active on %s, port %d (cert SHA-256=%s...)",
					lanTlsServer.describe(), lan.port(), tlsIdentity.certSha256Hex().substring(0, 16));
		} catch (Exception e) {
			throw new IllegalStateException("Failed to start TLS 1.3 LAN cluster listener", e);
		}
	}

	private static boolean isBindConflict(Throwable error) {
		for (Throwable t = error; t != null; t = t.getCause()) {
			if (t instanceof java.net.BindException
					|| String.valueOf(t.getMessage()).contains("Address already in use"))
				return true;
		}
		return false;
	}

	/**
	 * The TLS listener of this process. It never listens on a public address unless the user asks
	 * for that: {@code 127.0.0.1} is bound first and decides whether this process owns the port,
	 * the allowed local addresses follow on the same port, each on its own socket.
	 */
	final class LanListener {
		final io.vertx.core.http.HttpServer anchor;
		final boolean wildcard;
		final Map<InetAddress, io.vertx.core.http.HttpServer> secondaries = new ConcurrentHashMap<>();
		private final Set<InetAddress> failed = ConcurrentHashMap.newKeySet();

		LanListener(io.vertx.core.http.HttpServer anchor, boolean wildcard) {
			this.anchor = anchor;
			this.wildcard = wildcard;
		}

		int actualPort() {
			return anchor.actualPort();
		}

		/** Binds what the plan names and is not bound yet, and closes what it no longer names. */
		synchronized void follow(NetworkAddressFilter.BindPlan plan) {
			if (wildcard)
				return;
			for (var it = secondaries.entrySet().iterator(); it.hasNext();) {
				var e = it.next();
				if (!plan.secondaries().contains(e.getKey())) {
					it.remove();
					closeQuietly(e.getValue());
					LOG.infof("LAN listener on %s closed: the address is gone", e.getKey().getHostAddress());
				}
			}
			failed.retainAll(plan.secondaries());
			for (InetAddress a : plan.secondaries()) {
				if (secondaries.containsKey(a))
					continue;
				try {
					secondaries.put(a, listenLan(a.getHostAddress(), actualPort()));
					if (failed.remove(a))
						LOG.infof("LAN listener now also on %s", a.getHostAddress());
				} catch (Exception e) {
					// One address that cannot be bound, such as a tentative IPv6 address, never costs the others.
					if (failed.add(a))
						LOG.infof("LAN listener not on %s: %s", a.getHostAddress(), e.getMessage());
				}
			}
		}

		boolean serves(String host) {
			if (wildcard)
				return true;
			InetAddress a = NetworkAddressFilter.parseLiteral(host);
			if (a == null)
				return false;
			InetAddress u = NetworkAddressFilter.unwrap(a);
			return u.equals(NetworkAddressFilter.anchor()) || secondaries.containsKey(u);
		}

		/** The bound address to advertise when the preferred one is not bound. */
		Optional<String> bestAdvertisable() {
			for (var kind : List.of(NetworkAddressFilter.Kind.PRIVATE, NetworkAddressFilter.Kind.TAILSCALE,
					NetworkAddressFilter.Kind.UNIQUE_LOCAL)) {
				for (InetAddress a : secondaries.keySet()) {
					if (NetworkAddressFilter.classify(a) == kind)
						return Optional.of(NetworkAddressFilter.urlHost(a.getHostAddress()));
				}
			}
			return Optional.empty();
		}

		String describe() {
			if (wildcard)
				return "all addresses";
			List<String> names = new ArrayList<>();
			names.add(NetworkAddressFilter.anchor().getHostAddress());
			secondaries.keySet().forEach(a -> names.add(a.getHostAddress()));
			return String.join(", ", names);
		}

		void close() {
			secondaries.values().forEach(LanListener::closeQuietly);
			secondaries.clear();
			closeQuietly(anchor);
		}

		private static void closeQuietly(io.vertx.core.http.HttpServer server) {
			try {
				server.close().toCompletionStage().toCompletableFuture().get(2, TimeUnit.SECONDS);
			} catch (Exception e) {
				LOG.debug("Closing LAN listener", e);
			}
		}
	}

	private NetworkAddressFilter.BindPlan lanBindPlan() {
		// Tests bind loopback only, unless they name the addresses.
		if (testBoundHttpPortOverride > 0 && config.lanBind().map(String::isBlank).orElse(true))
			return NetworkAddressFilter.BindPlan.ANCHOR_ONLY;
		List<InetAddress> local = NetworkAddressFilter.localAddresses();
		return NetworkAddressFilter.plan(config.lanBind().orElse(""), refreshAdvertisedAddress(local), local);
	}

	private volatile String advertiseName = "";
	private volatile List<InetAddress> advertiseNameAddresses = List.of();
	private volatile long advertiseNameResolvedAt;
	private volatile java.util.function.Function<String, List<InetAddress>> hostResolver = host -> {
		try {
			return List.of(InetAddress.getAllByName(host));
		} catch (java.net.UnknownHostException | SecurityException e) {
			// Advertised as it is, with the warning from detectLocalAddresses.
			return List.of();
		}
	};

	/** For tests: answers host names without DNS, and forgets what was looked up before. */
	void resolveHostsWith(java.util.function.Function<String, List<InetAddress>> resolver) {
		hostResolver = resolver;
		advertiseName = "";
	}

	/**
	 * {@code TIGERTEAM_LAN_ADVERTISE_HOST} as an address of this machine, so the listener binds it.
	 * A host name is looked up at most once a minute; one that names no address of this machine
	 * gives an empty string.
	 */
	String advertisedAddress(List<InetAddress> local) {
		String host = config.lanAdvertiseHost().map(String::trim).orElse("");
		if (host.isEmpty() || NetworkAddressFilter.parseLiteral(host) != null)
			return host;
		long now = System.nanoTime();
		if (!host.equals(advertiseName) || now - advertiseNameResolvedAt >= TimeUnit.MINUTES.toNanos(1)) {
			advertiseNameAddresses = hostResolver.apply(host);
			advertiseName = host;
			advertiseNameResolvedAt = now;
		}
		Set<InetAddress> mine = new HashSet<>();
		local.forEach(a -> mine.add(NetworkAddressFilter.unwrap(a)));
		for (InetAddress a : advertiseNameAddresses) {
			if (mine.contains(NetworkAddressFilter.unwrap(a)))
				return NetworkAddressFilter.unwrap(a).getHostAddress();
		}
		return "";
	}

	private volatile boolean advertiseNotBoundWarned;

	/** The addresses the TLS listener binds now, for tests and logs. */
	String lanListenerDescription() {
		LanListener listener = lanTlsServer;
		return listener == null ? "" : listener.describe();
	}

	private LanListener bindLan(int port) throws Exception {
		var plan = lanBindPlan();
		if (port != 0 && !BOUND_LAN_PORTS.add(port))
			throw new java.net.BindException("LAN port busy " + port);
		io.vertx.core.http.HttpServer anchor = null;
		try {
			// On macOS a listener can share the port with another process on 0.0.0.0 or 127.0.0.1 without an error,
			// also when this one binds 0.0.0.0 itself.
			if (port != 0 && answersOnLoopback(port))
				throw new java.net.BindException("LAN port busy " + port + ": a process answers on 127.0.0.1");
			if (!plan.wildcard()) {
				anchor = listenLan(NetworkAddressFilter.anchor().getHostAddress(), port);
			} else {
				try {
					anchor = listenLan(plan.wildcardHost(), port);
				} catch (Exception e) {
					// Without IPv6 :: cannot be bound. 0.0.0.0 still serves every IPv4 address.
					if (!"::".equals(plan.wildcardHost()) || isBindConflict(e))
						throw e;
					LOG.infof("Cannot bind :: (%s), so the TLS listener binds 0.0.0.0", e.getMessage());
					anchor = listenLan("0.0.0.0", port);
				}
			}
			if (port == 0)
				BOUND_LAN_PORTS.add(anchor.actualPort());
			LanListener listener = new LanListener(anchor, plan.wildcard());
			listener.follow(plan);
			return listener;
		} catch (Exception e) {
			if (anchor != null)
				anchor.close();
			BOUND_LAN_PORTS.remove(port);
			throw e;
		}
	}

	private io.vertx.core.http.HttpServer listenLan(String host, int port) throws Exception {
		Router lanRouter = Router.router(vertx);
		if (operatorOnly)
			// Without a cluster token there is nothing else to serve, and the cluster routes must stay on loopback.
			lanRouter.get("/api/operator/hello").handler(ctx -> operatorHello(ctx, true));
		else
			mountClusterRoutes(lanRouter, true);
		// TT-12e §4.4: a phone pairs only over TLS, and needs no cluster token for it.
		mountPhonePairingRoutes(lanRouter);
		// c1d-3c-2 (#5558 item 3): the console's routes for a paired phone, each signed, last.
		if (phoneConsole != null && phoneConsole.isResolvable())
			phoneConsole.get().mountPhone(lanRouter);
		HttpServerOptions opts = new HttpServerOptions().setHost(host).setPort(port).setSsl(true)
				// Two processes must never share the port without noticing each other.
				.setReusePort(false)
				.setKeyCertOptions(new PfxOptions().setValue(Buffer.buffer(tlsIdentity.pkcs12Bytes()))
						.setPassword(tlsIdentity.pkcs12Password()))
				.setEnabledSecureTransportProtocols(Set.of("TLSv1.3"));
		io.vertx.core.http.HttpServer server = vertx.createHttpServer(opts).requestHandler(lanRouter);
		try {
			server.listen().toCompletionStage().toCompletableFuture().get(5, TimeUnit.SECONDS);
			return server;
		} catch (Exception e) {
			server.close();
			throw e;
		}
	}

	/** Whether another process already serves this port on loopback. */
	static boolean answersOnLoopback(int port) {
		try (var socket = new java.net.Socket()) {
			socket.connect(new java.net.InetSocketAddress(NetworkAddressFilter.anchor(), port), 200);
			return true;
		} catch (IOException refusedOrSilent) {
			return false;
		}
	}

	private static void closeLan(LanListener listener) {
		if (listener == null)
			return;
		int port = listener.actualPort();
		try {
			listener.close();
		} finally {
			BOUND_LAN_PORTS.remove(port);
		}
	}

	/** The port that all processes of this store share, or 0 if each one uses its own. */
	private int sharedLanPort() {
		return operatorOnly || !isLanModeEnabled() ? 0 : config.lanPort().orElse(defaultLanPort);
	}

	/**
	 * Whether another process has the LAN port, so that this one has no listener. Then it cannot
	 * become Hub, because no other machine could reach it.
	 */
	boolean withoutLanPort() {
		return withoutLanPort;
	}

	private void requireLanPort() {
		if (withoutLanPort)
			throw new IllegalStateException(
					"Another process on this machine has the LAN port, so only that one can become Hub");
	}

	private boolean hasSharedLanPort() {
		LanListener listener = lanTlsServer;
		int port = sharedLanPort();
		return listener != null && port > 0 && listener.actualPort() == port;
	}

	private Long numberLanPort() {
		try {
			return store.claimLanPort();
		} catch (IllegalStateException e) {
			// The next check tries again. Until then the Hub treats this process like one of an older version.
			LOG.warn(e.getMessage(), e);
			return null;
		}
	}

	private void openLanPortAtStart(int port, boolean fixed) throws Exception {
		for (int attempt = 1;; attempt++) {
			try {
				lanTlsServer = bindLan(port);
				lanOwner = numberLanPort();
				return;
			} catch (Exception e) {
				if (!isBindConflict(e))
					throw e;
				var holder = lanPortHolder(port);
				// It may be starting or stopping right now.
				if (holder == LanPort.Holder.SILENT && attempt < (fixed ? 3 : 2))
					continue;
				if (fixed && holder != LanPort.Holder.SIBLING)
					throw e;
				if (lanPort.heard(holder, System.nanoTime()) == LanPort.Step.RANDOM_PORT) {
					LOG.infof("LAN port %d is busy, using an ephemeral port", port);
					lanTlsServer = bindLan(0);
				} else
					withoutLanPort = true;
				return;
			}
		}
	}

	/** With {@code TIGERTEAM_CLUSTER_ENABLED=false} no other process can take over as Hub. */
	private void openLanPortForOnlyProcess() {
		if (!withoutLanPort)
			return;
		checkLanPort();
		if (!withoutLanPort)
			return;
		try {
			installLan(bindLan(0), null);
		} catch (Exception e) {
			throw new IllegalStateException("Failed to start TLS 1.3 LAN cluster listener", e);
		}
	}

	/** Asks who has the port. The answer has to be signed. */
	private LanPort.Holder lanPortHolder(int port) {
		return CompletableFuture.supplyAsync(() -> askLanPort("https://127.0.0.1:" + port), probes())
				// The signed request may need a hello first.
				.completeOnTimeout(LanPort.Holder.SILENT, 1500, TimeUnit.MILLISECONDS)
				.exceptionally(e -> LanPort.Holder.SILENT).join();
	}

	private LanPort.Holder askLanPort(String url) {
		try {
			var reply = sendClusterRequest(url, "GET", "/api/cluster/health", null, Duration.ofMillis(700),
					HttpResponse.BodyHandlers.ofString(), null, 0L, Map.of());
			if (reply.statusCode() != 200)
				return holderFor(reply.statusCode());
			HubHealth h;
			try {
				h = mapper.readValue(reply.body(), HubHealth.class);
			} catch (RuntimeException notHealth) {
				return LanPort.Holder.OTHER;
			}
			if (!store.storageInstanceId().equals(h.storageInstanceId()))
				return LanPort.Holder.OTHER;
			return knowsSinglePort(reconcileSupport) && h.reconcile() != null
					&& knowsSinglePort(h.reconcile().version()) ? LanPort.Holder.SIBLING : LanPort.Holder.OLDER_SIBLING;
		} catch (InterruptedException e) {
			Thread.currentThread().interrupt();
			return LanPort.Holder.SILENT;
		} catch (HelloRefusedException e) {
			return holderFor(e.status);
		} catch (ProtocolVersionMismatchException e) {
			return LanPort.Holder.OLDER_SIBLING;
		} catch (javax.net.ssl.SSLException e) {
			// A connection that ends during the handshake says nothing about who is there.
			return brokenConnection(e) ? LanPort.Holder.SILENT : LanPort.Holder.OTHER;
		} catch (SecurityException e) {
			// It does not know the token of this cluster.
			return LanPort.Holder.OTHER;
		} catch (IOException e) {
			return LanPort.Holder.SILENT;
		}
	}

	private static boolean knowsSinglePort(Integer support) {
		return support != null && support >= ClusterMerge.SINGLE_PORT;
	}

	private static LanPort.Holder holderFor(int status) {
		return status == HTTP_UPGRADE_REQUIRED ? LanPort.Holder.OLDER_SIBLING
				// It has a problem or too much to do.
				: status >= 500 || status == 429 ? LanPort.Holder.SILENT : LanPort.Holder.OTHER;
	}

	private static boolean brokenConnection(Throwable error) {
		for (Throwable t = error; t != null; t = t.getCause())
			if (t instanceof java.io.EOFException || t instanceof java.net.SocketException
					|| t instanceof java.nio.channels.ClosedChannelException)
				return true;
		return false;
	}

	/**
	 * Takes the LAN port of this machine if it is free, and otherwise asks who has it. Runs every
	 * five seconds, before a campaign, and when a Hub on this machine is gone. Not under
	 * {@link #electionLock}, because it waits for an answer.
	 */
	void checkLanPort() {
		int port = sharedLanPort();
		if (port == 0 || shuttingDown.get() || lanTlsServer == null && !withoutLanPort)
			return;
		// Another thread already asks.
		if (!lanPortCheck.tryLock())
			return;
		try {
			if (hasSharedLanPort()) {
				if (lanOwner == null)
					lanOwner = numberLanPort();
				return;
			}
			// Another address would cut off the Spokes of this Hub.
			if (mode == ClusterMode.HUB)
				return;
			LanListener next;
			try {
				next = bindLan(port);
			} catch (Exception e) {
				if (isBindConflict(e))
					followLanPortHolder(port);
				else
					LOG.debug("Could not take over the LAN port", e);
				return;
			}
			if (installLan(next, numberLanPort())) {
				lanPort.taken();
				LOG.infof("This process now has LAN port %d of this machine", port);
			}
		} finally {
			lanPortCheck.unlock();
		}
	}

	private void followLanPortHolder(int port) {
		switch (lanPort.heard(lanPortHolder(port), System.nanoTime())) {
		case NO_LISTENER -> {
			if (lanTlsServer != null && installLan(null, null))
				LOG.infof("Another process has LAN port %d again, so this one closes its own port", port);
		}
		case RANDOM_PORT -> {
			// A fixed port is the only one the user wants.
			if (lanTlsServer != null || config.lanPort().isPresent())
				return;
			try {
				if (installLan(bindLan(0), null))
					LOG.infof("LAN port %d is busy, using port %d", port, lan.port());
			} catch (Exception e) {
				LOG.warn("Cannot open a LAN listener", e);
			}
		}
		case WAIT -> {
		}
		}
	}

	/** Replaces the listener. The previous one still answers for two leases. */
	private boolean installLan(LanListener next, Long claim) {
		LanListener old;
		synchronized (electionLock) {
			if (shuttingDown.get() || mode == ClusterMode.HUB) {
				closeLan(next);
				return false;
			}
			old = retiringLanServer;
			retiringLanServer = lanTlsServer;
			lanTlsServer = next;
			withoutLanPort = next == null;
			lanOwner = claim;
			detectLocalAddresses();
			advertiseVoter();
			if (retiringLanServer != null) {
				LanListener retiring = retiringLanServer;
				try {
					clusterScheduler.schedule(() -> closeRetiringLan(retiring), 2 * store.defaultLeaseDurationMs(),
							TimeUnit.MILLISECONDS);
				} catch (java.util.concurrent.RejectedExecutionException stopping) {
					closeRetiringLan(retiring);
				}
			}
		}
		closeLan(old);
		return true;
	}

	private void closeRetiringLan(LanListener expected) {
		synchronized (electionLock) {
			if (retiringLanServer != expected)
				return;
			retiringLanServer = null;
		}
		closeLan(expected);
	}

	// ── Without the LAN port ───────────────────────────────────────────────

	private volatile long lanPortAskedNanos;
	private volatile String lanPortAnswer = "";

	/**
	 * Asks the process with the LAN port to look for a Hub or to become one, at most once per
	 * second.
	 *
	 * @return why there is no Hub yet, or an empty string
	 */
	String askPortHolder() {
		synchronized (lanPort) {
			long now = System.nanoTime();
			if (lanPortAskedNanos != 0 && now - lanPortAskedNanos < TimeUnit.MILLISECONDS.toNanos(900))
				return lanPortAnswer;
			lanPortAskedNanos = now;
		}
		var self = new HistorySide(store.storageInstanceId(), nodeId, localBaseUrl, mode, null, null, null, null, null,
				null, null, null, null, null, null);
		var reply = reconcile("https://127.0.0.1:" + sharedLanPort(),
				new ReconcileRequest(store.clusterId(), ClusterMerge.LOCAL_NEEDED, self, null, null, null), 1500);
		String answer = reply.reason() == null ? "" : reply.reason();
		if (reply.ok() && reply.side() != null && isRemotePeerUrl(reply.side().url())) {
			String url = stripTrailingSlash(reply.side().url());
			HubHealth h = health(url, 700);
			if (h != null && h.mode() == ClusterMode.HUB && isCompatibleCluster(h.clusterId()))
				considerHub(url, h);
		} else if (!reply.ok())
			answer = "The TigerTeam process with the LAN port of this machine starts no Hub: " + answer;
		lanPortAnswer = answer;
		return answer;
	}

	/** Another process of this store needs a Hub, but cannot become one. */
	ReconcileReply neededHere() {
		if (mode == ClusterMode.HUB)
			return hubFor(nodeId, localBaseUrl);
		if (withoutLanPort)
			return new ReconcileReply(false, "it does not have the port any more", null, null);
		String url = activeHubUrl;
		HubHealth h = isRemotePeerUrl(url) ? health(url, 700) : null;
		if (h != null && h.mode() == ClusterMode.HUB && isCompatibleCluster(h.clusterId())
				&& !isSameClusterStaleEpoch(h))
			return hubFor(h.nodeId(), url);
		// The caller does not wait for a second answer of a Hub that is gone.
		reloadReadiness(url);
		alone().demand();
		background(this::triggerFailoverElection);
		if (mode == ClusterMode.HUB)
			return hubFor(nodeId, localBaseUrl);
		boolean ready;
		synchronized (electionLock) {
			ready = canPromoteLocalStoreLocked(freshWithoutLanPort);
		}
		return ready ? new ReconcileReply(true, alone().notice(), null, null)
				: new ReconcileReply(false, "This store has no complete copy of the channels yet.", null, null);
	}

	private ReconcileReply hubFor(String node, String url) {
		return new ReconcileReply(true, null, new HistorySide(store.storageInstanceId(), node, url, ClusterMode.HUB,
				null, null, null, null, null, null, null, null, null, null, null), null);
	}

	/**
	 * Another process of this store can have completed the copy in the shared database. This gives
	 * the process with the port what a restart would give it, and nothing more. Not while it
	 * follows a live Hub or copies rows itself.
	 */
	private void reloadReadiness() {
		reloadReadiness(null);
	}

	/**
	 * @param gone
	 *            a Hub that did not answer just now, or null
	 */
	private void reloadReadiness(String gone) {
		String url;
		long term;
		synchronized (electionLock) {
			if (!mayReloadReadinessLocked())
				return;
			url = activeHubUrl;
			term = activeHubEpoch;
		}
		HubHealth h = isRemotePeerUrl(url) && !url.equals(gone) && !recentlyUnreachable(url) ? health(url, 700) : null;
		if (h != null && h.mode() == ClusterMode.HUB && isCompatibleCluster(h.clusterId())
				&& !isSameClusterStaleEpoch(h))
			return;
		synchronized (electionLock) {
			if (!mayReloadReadinessLocked() || term != activeHubEpoch || !Objects.equals(url, activeHubUrl))
				return;
			var persisted = store.readPersistedReplicaState();
			if (!persisted.hasDurableVerifiedState())
				return;
			verifiedReplicaReady = true;
			replicaFresh = store.replicaHead().fresh(persisted.verifiedLogEpoch());
			verifiedLocalSeq = persisted.globalLastSeq();
		}
	}

	private boolean mayReloadReadinessLocked() {
		return !shuttingDown.get() && mode != ClusterMode.HUB && lanTlsServer != null && !operatorOnly
				&& !canPromoteLocalStoreLocked(false) && !replicaSync.importing();
	}

	/** Follows a Hub that answers now. */
	private boolean followKnownHub() {
		prepareDiscovery(150, true);
		HubCandidate hub = findBestReachableLocalOrVoterHub(null, null);
		if (hub == null)
			return false;
		becomeSpoke(hub.health().nodeId(), hub.url(), hub.health().epoch(), hub.health().storageInstanceId());
		return true;
	}

	private void closeRetiringLan() {
		LanListener old;
		synchronized (electionLock) {
			old = retiringLanServer;
			retiringLanServer = null;
		}
		closeLan(old);
	}

	void onStop(
		@Observes
		ShutdownEvent ev) {
		store.taskHub().stop();
		shuttingDown.set(true);
		synchronized (electionLock) {
			cancelCampaignRetry();
			electionLock.notifyAll();
		}
		stopSpokeReplicationStream();
		replicaSync.close();
		snapshots.close();
		if (mode == ClusterMode.SPOKE) {
			notifyHubOfSpokeShutdown();
		} else {
			try {
				store.markNodeOffline(nodeId, "Hub MCP server shutting down", System.currentTimeMillis());
			} catch (Exception ignored) {
			}
		}
		TigerTeamMdnsService mdns = this.mdnsService;
		if (mdns != null) {
			mdns.close();
			this.mdnsService = null;
		}
		closeRetiringLan();
		closeLan(lanTlsServer);
		lanTlsServer = null;
		store.recordLocalSessions(nodeId, List.of(), System.currentTimeMillis());
		releaseHubLeaseFileIfOwned();
		releaseLocalHubFileLock();
		if (heartbeatScheduler != null)
			heartbeatScheduler.shutdownNow();
		if (probeExecutor != null)
			probeExecutor.shutdownNow();
		if (clusterScheduler != null) {
			clusterScheduler.shutdownNow();
		}
	}

	// ── Package-private hooks for multi-node mDNS + failover integration tests ──

	String effectiveLoopbackClusterSecret() {
		String configured = configuredAuthToken().orElse(null);
		if (configured != null) {
			return configured;
		}
		String key = this.localClusterKey;
		if (key == null) {
			key = TigerTeamTlsAndAuth.loadOrCreateLocalClusterKey(store.dataDirPath());
			this.localClusterKey = key;
		}
		return key;
	}

	void setTestAuthToken(String token) {
		this.testAuthTokenOverride = (token != null && !token.isBlank()) ? token.trim() : null;
		this.verifiedChannelBindingByUrl.clear();
		this.tlsPinRegistry.clear();
	}

	void enableMdnsForTest(String group, int port) throws IOException {
		ensureBootstrappedIfPortReady();
		TigerTeamMdnsService existing = this.mdnsService;
		if (existing != null) {
			existing.close();
		}
		TigerTeamMdnsService svc = new TigerTeamMdnsService(group, port, true, true);
		svc.addPeerListener(this::onMdnsPeerEvent);
		svc.start();
		this.mdnsService = svc;
		detectLocalAddresses();
		advertiseVoter();
		if (mode == ClusterMode.HUB) {
			updateMdnsAdvertisement();
		}
	}

	void attachToHubOrElectNow(int waitWindowMs) {
		ensureBootstrappedIfPortReady();
		discoverOrElectHub(waitWindowMs, false);
		if (mode == ClusterMode.SPOKE && !verifiedReplicaReady) {
			syncSnapshotFromActiveHub();
		}
	}

	void setPeerElectionRpcEnabledForTest(boolean enabled) {
		this.peerElectionRpcEnabled = enabled;
	}

	void setTestBoundHttpPortOverride(int port) {
		this.testBoundHttpPortOverride = port;
	}

	void setProtocolVersionForTest(int protocolVersion, int minProtocolVersion) {
		this.localProtocolVersion = TigerTeamModel.normalizeProtocolVersion(protocolVersion);
		this.localMinProtocolVersion = TigerTeamModel.normalizeProtocolVersion(minProtocolVersion);
		this.store.setProtocolVersionForTest(this.localProtocolVersion, this.localMinProtocolVersion);
		this.verifiedChannelBindingByUrl.clear();
		this.tlsPinRegistry.clear();
		if (mode == ClusterMode.HUB) {
			writeHubLeaseFile();
			updateMdnsAdvertisement();
		}
	}

	private boolean isLocalProtocolCompatibleWith(int peerProto, int peerMinProto) {
		return TigerTeamModel.isClusterProtocolCompatible(localProtocolVersion, localMinProtocolVersion, peerProto,
				peerMinProto);
	}

	private String formatProtocolIncompatibilityMessage(String peerLabel, int peerProto, int peerMinProto) {
		return "Incompatible cluster protocol with " + peerLabel + " (peer "
				+ TigerTeamModel.formatProtocolRange(peerProto, peerMinProto) + ", local "
				+ TigerTeamModel.formatProtocolRange(localProtocolVersion, localMinProtocolVersion)
				+ "); upgrade tigerteam-mcp-server";
	}

	private boolean isPeerElectionRpcEnabled() {
		return peerElectionRpcEnabled && config.peerElectionRpcEnabled();
	}

	void disableMdnsAndEnsureHubForTest() {
		this.testAuthTokenOverride = null;
		this.peerElectionRpcEnabled = true;
		this.localProtocolVersion = TigerTeamModel.CLUSTER_PROTOCOL_VERSION;
		this.localMinProtocolVersion = TigerTeamModel.MIN_SUPPORTED_CLUSTER_PROTOCOL;
		this.store.setProtocolVersionForTest(this.localProtocolVersion, this.localMinProtocolVersion);
		this.verifiedChannelBindingByUrl.clear();
		this.tlsPinRegistry.clear();
		TigerTeamMdnsService existing = this.mdnsService;
		this.mdnsService = null;
		if (existing != null) {
			existing.close();
		}
		synchronized (electionLock) {
			if (mode != ClusterMode.HUB) {
				this.verifiedReplicaReady = true;
				this.verifiedLocalSeq = store.globalLastEventSeq();
				tryAcquireLocalHubFileLock();
				startOwnTermLocked(epoch + 1L);
			}
		}
	}

	// ── Cluster Status & Health ────────────────────────────────────────────

	public synchronized String nodeId() {
		if (nodeId == null)
			nodeId = buildNodeId();
		return nodeId;
	}

	public ClusterMode mode() {
		awaitBootstrappedForOperation();
		return mode;
	}

	public String activeHubUrl() {
		awaitBootstrappedForOperation();
		return activeHubUrl;
	}

	public boolean isLanModeEnabled() {
		return configuredAuthToken().isPresent() && config.lanEnabled().orElse(true);
	}

	public String localLanTlsUrl() {
		awaitBootstrappedForOperation();
		return lan.url();
	}

	public HubHealth currentHealth() {
		// Local readiness checks must not observe the provisional SPOKE role before
		// the initial leader has been resolved. LAN peers can probe each other
		// during cold boot, so those callers use the local identity directly.
		awaitBootstrappedForOperation();
		return readLocalHealth();
	}

	private HubHealth readLocalHealth() {
		var role = mode;
		long term = epoch;
		// Read the event position, identity and stamps at one SQLite snapshot.
		var head = store.replicaHead();
		return new HubHealth(nodeId, role, term, head.tail(), localBaseUrl, activeHubUrl, PlatformInfo.localOs(),
				PlatformInfo.localArch(), store.dataDirPath().toString(), startedAt, head.clusterId(),
				store.storageInstanceId(), localProtocolVersion, localMinProtocolVersion, head.taskStamp(),
				head.version(), reconcileState(role, term, head));
	}

	private volatile WorkingAlone workingAlone;

	WorkingAlone alone() {
		var current = workingAlone;
		return current != null ? current : createAlone();
	}

	private synchronized WorkingAlone createAlone() {
		if (workingAlone == null)
			workingAlone = new WorkingAlone(this, store, WorkingAlone.Limits.of(config));
		return workingAlone;
	}

	ClusterMerge merge() {
		var current = merge;
		return current != null ? current : createMerge();
	}

	private synchronized ClusterMerge createMerge() {
		if (merge == null)
			merge = new ClusterMerge(this, store);
		return merge;
	}

	private volatile java.util.function.Predicate<String> linkForTest = url -> true;

	void setLinkForTest(java.util.function.Predicate<String> open) {
		linkForTest = open;
	}

	HistorySide historyForTest(HistorySide other) {
		return merge().side(other, List.of());
	}

	private volatile CarryOver carryOver;

	CarryOver carryOver() {
		var current = carryOver;
		return current != null ? current : createCarryOver();
	}

	private synchronized CarryOver createCarryOver() {
		if (carryOver == null)
			carryOver = new CarryOver(new CarryOver.Node() {
				@Override
				public String nodeId() {
					return TigerTeamClusterService.this.nodeId();
				}

				@Override
				public CarryOver.Hub carryTarget() {
					return TigerTeamClusterService.this.carryTarget();
				}

				@Override
				public void reportSavedHistories() {
					TigerTeamClusterService.this.reportSavedHistories();
				}

				@Override
				public boolean stopping() {
					return shuttingDown.get();
				}
			}, store, mapper);
		return carryOver;
	}

	/**
	 * Key rows that a Spoke has and this Hub has not (#4638). Only rows that prove themselves stay.
	 */
	private OperatorKeyPush.Reply takeOperatorKeys(OperatorKeyPush.Request request) {
		if (merge().holding())
			merge().awaitOutcome();
		if (mode != ClusterMode.HUB)
			throw new IllegalStateException(nodeId + " is not a Hub");
		if (request == null || !store.clusterId().equals(request.clusterId()))
			throw new IllegalArgumentException("The operator keys belong to another cluster");
		var rows = request.operatorKeys() == null ? List.<OperatorKeys.PairedOperatorKey> of() : request.operatorKeys();
		if (rows.size() > OperatorKeyPush.MAX_ROWS)
			throw new IllegalArgumentException("Too many operator key rows");
		return store.acceptPushedOperatorKeys(rows);
	}

	/** The pages of operator keys sent to the current Hub. */
	private final OperatorKeyPush.Pager operatorPush = new OperatorKeyPush.Pager();

	/**
	 * After an import that brought the Hub's key rows: sends the Hub one page of the rows that it
	 * lacks, once for each Hub, epoch and state of both sides (#4638). When the Hub takes rows, its
	 * next delta differs and the next page follows; a page that it refuses, such as a second root
	 * (#4082), is not sent again, and its rows wait until the Hub takes another row (T-81).
	 */
	private void offerOperatorKeys(ReplicaSync.Leader leader, List<OperatorKeys.PairedOperatorKey> hubRows) {
		if (hubRows == null || !isRemotePeerUrl(leader.url()))
			return;
		String hub = leader.node() + "@" + leader.epoch();
		List<OperatorKeys.PairedOperatorKey> page;
		try {
			page = operatorPush.next(hub, OperatorKeyPush.missingAt(store.operatorKeys(), hubRows),
					store.operatorDigest(), OperatorKeys.digest(hubRows));
		} catch (RuntimeException e) {
			LOG.debug("Cannot compare the operator keys with the Hub: " + e.getMessage());
			return;
		}
		if (page.isEmpty())
			return;
		var request = new OperatorKeyPush.Request(store.clusterId(), nodeId, List.copyOf(page));
		clusterScheduler.execute(() -> {
			try {
				var response = sendClusterRequest(leader.url(), "POST", OperatorKeyPush.PATH,
						mapper.writeValueAsBytes(request), Duration.ofSeconds(10), HttpResponse.BodyHandlers.ofString(),
						leader.node(), leader.epoch(), Map.of("Content-Type", "application/json"));
				if (response.statusCode() != 200)
					throw new IOException("HTTP " + response.statusCode());
				var reply = mapper.readValue(response.body(), OperatorKeyPush.Reply.class);
				operatorPush.answered(hub, page, reply);
				LOG.infof("The Hub %s took %d of %d operator key rows from this machine", leader.node(),
						reply.accepted(), reply.offered());
			} catch (Exception e) {
				// Try again with the next import.
				operatorPush.failed(hub);
				LOG.debugf("Cannot send operator keys to the Hub %s: %s", leader.node(), e.getMessage());
			}
		});
	}

	/** During a merge round, it waits like every other change. */
	private TigerTeamModel.CarryReply takeOver(TigerTeamModel.CarryRequest request) {
		if (merge().holding())
			merge().awaitOutcome();
		if (mode != ClusterMode.HUB)
			throw new IllegalStateException(nodeId + " is not a Hub");
		return store.carried().handle(request);
	}

	private CarryOver.Hub carryTarget() {
		if (mode == ClusterMode.HUB)
			return this::takeOver;
		String url = activeHubUrl, hub = activeHubNodeId;
		long term = activeHubEpoch;
		if (!verifiedReplicaReady || !replicaFresh || !isRemotePeerUrl(url))
			return null;
		HubHealth h = health(url, 1200);
		if (h == null || h.mode() != ClusterMode.HUB || h.reconcile() == null
				|| h.reconcile().version() < CarryOver.CARRIES)
			return null;
		boolean tasks = h.reconcile().version() >= CarryOver.CARRIES_TASKS;
		return new CarryOver.Hub() {
			@Override
			public TigerTeamModel.CarryReply send(TigerTeamModel.CarryRequest request) throws Exception {
				var response = sendClusterRequest(url, "POST", CarryOver.PATH, mapper.writeValueAsBytes(request),
						Duration.ofSeconds(30), HttpResponse.BodyHandlers.ofString(), hub, term,
						Map.of("Content-Type", "application/json"));
				if (response.statusCode() != 200)
					throw new IOException("The Hub answered with HTTP " + response.statusCode());
				return mapper.readValue(response.body(), TigerTeamModel.CarryReply.class);
			}

			@Override
			public boolean takesTasks() {
				return tasks;
			}
		};
	}

	String mergeNotice() {
		return merge().notice();
	}

	void setReconcileSupportForTest(Integer version) {
		reconcileSupport = version;
	}

	private ReconcileState reconcileState(ClusterMode role, long term, TigerTeamStore.ReplicaHead head) {
		Integer support = reconcileSupport;
		if (support == null)
			return null;
		boolean hub = role == ClusterMode.HUB;
		long now = System.currentTimeMillis();
		return new ReconcileState(support, head.floor(), hub ? head.term() : null, hub ? merge().startedBy(term) : null,
				merge().permission(), hub ? store.hasLiveVoterMajority(now) : null, hub ? store.liveVoters(now) : null);
	}

	/** A new Spoke can still be holding a temporary local ID before the first snapshot. */
	String adoptedClusterId() {
		// Without electionLock, which a search for a Hub can hold for seconds. The ID in the store changes only
		// together with its rows, so this is the answer from before or after a change that happens meanwhile.
		return mode == ClusterMode.HUB || verifiedReplicaReady
				|| store.readPersistedReplicaState().hasDurableVerifiedState() ? store.clusterId() : null;
	}

	// Only the MCP tool and the operator console may ask for another node's view.
	public ClusterStatus getClusterStatus() {
		awaitBootstrappedForOperation();
		String leader = activeHubNodeId;
		long term = activeHubEpoch;
		String target = activeHubUrl;
		if (mode == ClusterMode.SPOKE && leader != null && !leader.isBlank() && isRemotePeerUrl(target)) {
			ClusterStatus hub = CompletableFuture.supplyAsync(() -> fetchHubStatus(target), probes())
					.completeOnTimeout(null, 700, TimeUnit.MILLISECONDS).exceptionally(ex -> null).join();
			if (hub != null && hub.mode() == ClusterMode.HUB && leader.equals(hub.nodeId()) && hub.epoch() >= term
					&& hub.nodes() != null && mode == ClusterMode.SPOKE && leader.equals(activeHubNodeId)
					&& term == activeHubEpoch && target.equals(activeHubUrl)) {
				return clusterStatus(hub);
			}
		}
		return getLocalClusterStatus();
	}

	private ClusterStatus fetchHubStatus(String url) {
		try {
			var reply = sendClusterRequest(url, "GET", "/api/cluster/status", null, Duration.ofMillis(700),
					HttpResponse.BodyHandlers.ofString(), null, 0L, Map.of());
			return reply.statusCode() == 200 ? mapper.readValue(reply.body(), ClusterStatus.class) : null;
		} catch (Exception e) {
			LOG.debug("Using local cluster status", e);
			return null;
		}
	}

	// Cluster HTTP must never bootstrap, run discovery or fan out to other nodes.
	ClusterStatus getLocalClusterStatus() {
		return clusterStatus(null);
	}

	private ClusterStatus clusterStatus(ClusterStatus hub) {
		TigerTeamMdnsService mdns = this.mdnsService;
		List<DiscoveredPeer> peers = mdns != null ? new ArrayList<>(mdns.discoveredPeers()) : List.of();
		long nowMs = System.currentTimeMillis();
		var voters = hub != null ? hub.voters()
				: mode == ClusterMode.HUB ? reachability.view(store.voterList(nowMs)) : null;
		// listNodes checks lease expiry at read time. Leave the write sweep to the heartbeat.
		return new ClusterStatus(nodeId, mode, epoch, store.globalLastEventSeq(), localBaseUrl, lan.url(),
				isLanModeEnabled(), activeHubNodeId, activeHubUrl, config.heartbeatIntervalSeconds(),
				config.leaseTimeoutSeconds(), hub != null ? hub.nodes() : store.listNodes(nowMs), mdns != null, peers,
				localProtocolVersion, localMinProtocolVersion,
				mode == ClusterMode.HUB ? store.hasLiveVoterMajority(nowMs) : null, store.backupError(),
				hub != null || mode == ClusterMode.HUB ? "HUB" : "LOCAL", replicationMetrics(), notice(nowMs, voters),
				store.historyCopies(), voters);
	}

	/** What a person should know about the state of the cluster, or null. */
	private String notice(long nowMs, List<TigerTeamModel.VoterInfo> voters) {
		List<String> texts = new ArrayList<>();
		if (mode == ClusterMode.HUB) {
			if (!store.hasLiveVoterMajority(nowMs)) {
				var absent = store.absentVoters(nowMs);
				texts.add(WorkingAlone.without(absent, store.listClusterVoters().size() - absent.size() == 1));
			}
			texts.add(merge().notice());
		} else
			texts.add(alone().notice());
		texts.addAll(Reachability.notices(voters));
		int port = sharedLanPort();
		if (port > 0)
			texts.add(lanPort.notice(port, WorkingAlone.host(nodeId), lan.port()));
		String text = String.join(" ", texts.stream().filter(t -> !t.isEmpty()).toList());
		return text.isEmpty() ? null : text;
	}

	// ── Hub-Routed Operations (Transparent Local-Hub vs Spoke-to-Hub Proxy with Failover) ──

	public List<ChannelSummary> listChannels() {
		awaitBootstrappedForOperation();
		if (mode == ClusterMode.HUB) {
			return store.listChannels();
		}
		return callHubRpc("listChannels", Map.of(), LIST_CHANNELS_TYPE, id -> store.listChannels());
	}

	public List<AgentInfo> listAgents(String optionalChannel, String optionalRole) {
		return listAgents(optionalChannel, optionalRole, null, null, null, null);
	}

	public List<AgentInfo> listAgents(
		String optionalChannel, String optionalRole, String optionalOs, String optionalArch) {
		return listAgents(optionalChannel, optionalRole, optionalOs, optionalArch, null, null);
	}

	public List<AgentInfo> listAgents(
		String optionalChannel, String optionalRole, String optionalOs, String optionalArch, String optionalHarness,
		String optionalModel) {
		awaitBootstrappedForOperation();
		if (mode == ClusterMode.HUB) {
			return store.listAgents(optionalChannel, optionalRole, optionalOs, optionalArch, optionalHarness,
					optionalModel, eventHub.activeChannelAgentKeys());
		}
		Map<String, Object> args = new LinkedHashMap<>();
		if (optionalChannel != null) {
			args.put("channel", optionalChannel);
		}
		if (optionalRole != null) {
			args.put("role", optionalRole);
		}
		if (optionalOs != null) {
			args.put("os", optionalOs);
		}
		if (optionalArch != null) {
			args.put("arch", optionalArch);
		}
		if (optionalHarness != null) {
			args.put("harness", optionalHarness);
		}
		if (optionalModel != null) {
			args.put("model", optionalModel);
		}
		return callHubRpc("listAgents", args, LIST_AGENTS_TYPE, id -> store.listAgents(optionalChannel, optionalRole,
				optionalOs, optionalArch, optionalHarness, optionalModel, eventHub.activeChannelAgentKeys()));
	}

	public ChannelSummary createChannel(String channel, String description, String creatorId, String initialPlan) {
		awaitChangesAllowed();
		if (mode == ClusterMode.HUB) {
			return store.createChannel(channel, description, creatorId, initialPlan);
		}
		Map<String, Object> args = new LinkedHashMap<>();
		args.put("channel", channel);
		args.put("description", description);
		args.put("creatorId", creatorId);
		args.put("initialPlan", initialPlan);
		attachAgentToken(args, channel, creatorId);
		ChannelSummary res = callHubRpc("createChannel", args, new TypeReference<>() {
		}, reqId -> runIdempotentLocal(reqId, "createChannel", new TypeReference<>() {
		}, () -> store.createChannel(channel, description, creatorId, initialPlan)));

		return res;
	}

	public JoinResult joinChannel(
		String channel, String agentId, String displayName, String harness, String worktree, String branch,
		String requestedRole, boolean createStatusDoc, String channelDescription) {
		return joinChannel(channel, agentId, displayName, harness, null, null, null, null, worktree, branch,
				requestedRole, createStatusDoc, channelDescription, nodeId, false, null);
	}

	public JoinResult joinChannel(
		String channel, String agentId, String displayName, String harness, String model, String effort, String os,
		String arch, String worktree, String branch, String requestedRole, boolean createStatusDoc,
		String channelDescription, String ownerNodeId, boolean persistentSession) {
		return joinChannel(channel, agentId, displayName, harness, model, effort, os, arch, worktree, branch,
				requestedRole, createStatusDoc, channelDescription, ownerNodeId, persistentSession, null);
	}

	String localServerVersion() {
		return PlatformInfo.normalizeVersion(applicationVersion);
	}

	int localProtocolVersion() {
		return localProtocolVersion;
	}

	public JoinResult joinChannel(
		String channel, String agentId, String displayName, String harness, String model, String effort, String os,
		String arch, String worktree, String branch, String requestedRole, boolean createStatusDoc,
		String channelDescription, String ownerNodeId, boolean persistentSession, String reconnectToken) {
		return joinChannel(channel, agentId, displayName, harness, model, effort, os, arch, worktree, branch,
				requestedRole, createStatusDoc, channelDescription, ownerNodeId, persistentSession, reconnectToken,
				null, null);
	}

	public JoinResult joinChannel(
		String channel, String agentId, String displayName, String harness, String model, String effort, String os,
		String arch, String worktree, String branch, String requestedRole, boolean createStatusDoc,
		String channelDescription, String ownerNodeId, boolean persistentSession, String reconnectToken,
		String agentVersion, String mcpProtocolVersion) {
		return joinChannel(channel, agentId, displayName, harness, model, effort, os, arch, worktree, branch, null,
				null, requestedRole, createStatusDoc, channelDescription, ownerNodeId, persistentSession,
				reconnectToken, agentVersion, mcpProtocolVersion);
	}

	public JoinResult joinChannel(
		String channel, String agentId, String displayName, String harness, String model, String effort, String os,
		String arch, String worktree, String branch, String autoWorktree, String autoBranch, String requestedRole,
		boolean createStatusDoc, String channelDescription, String ownerNodeId, boolean persistentSession,
		String reconnectToken, String agentVersion, String mcpProtocolVersion) {
		return joinChannel(channel, agentId, displayName, harness, model, effort, os, arch, worktree, branch,
				autoWorktree, autoBranch, requestedRole, createStatusDoc, channelDescription, ownerNodeId,
				persistentSession, reconnectToken, agentVersion, mcpProtocolVersion, 20);
	}

	public JoinResult joinChannel(
		String channel, String agentId, String displayName, String harness, String model, String effort, String os,
		String arch, String worktree, String branch, String autoWorktree, String autoBranch, String requestedRole,
		boolean createStatusDoc, String channelDescription, String ownerNodeId, boolean persistentSession,
		String reconnectToken, String agentVersion, String mcpProtocolVersion, int recentEventLimit) {
		awaitChangesAllowed();
		String effectiveNodeId = (ownerNodeId != null && !ownerNodeId.isBlank()) ? ownerNodeId : nodeId;
		String resolvedHarness = PlatformInfo.resolveHarness(harness);
		String resolvedModel = PlatformInfo.resolveModel(model);
		String resolvedEffort = PlatformInfo.resolveEffort(effort);
		String resolvedOs = PlatformInfo.resolveOs(os);
		String resolvedArch = PlatformInfo.resolveArch(arch);
		String resolvedAgentVersion = PlatformInfo.resolveAgentVersion(agentVersion);
		String resolvedMcpProto = PlatformInfo.normalizeMcpProtocolVersion(mcpProtocolVersion);
		String myServerVersion = localServerVersion();
		int myProtoVersion = this.localProtocolVersion;
		if (mode == ClusterMode.HUB) {
			JoinResult localJoin = store.joinChannel(channel, agentId, displayName, resolvedHarness, resolvedModel,
					resolvedEffort, resolvedOs, resolvedArch, worktree, branch, autoWorktree, autoBranch, requestedRole,
					createStatusDoc, channelDescription, effectiveNodeId, persistentSession, reconnectToken, null,
					resolvedAgentVersion, resolvedMcpProto, myServerVersion, myProtoVersion, recentEventLimit);
			eventHub.rememberAgentToken(localJoin.member().channel(), localJoin.member().agentId(),
					localJoin.reconnectToken(), TigerTeamEventHub.joinedAtSeq(localJoin));
			return withWatchCommands(new JoinResult(localJoin.createdChannel(), localJoin.member(), localJoin.state(),
					localJoin.reconnectToken(), workerLoopHint()));
		}
		boolean hasProvidedToken = reconnectToken != null && !reconnectToken.isBlank();
		String spokeMintedToken = hasProvidedToken ? null : TigerTeamTlsAndAuth.randomHex(24);
		String proposedTokenHash = spokeMintedToken != null
				? TigerTeamTlsAndAuth.sha256Hex(spokeMintedToken.getBytes(StandardCharsets.UTF_8)) : null;

		Map<String, Object> args = new LinkedHashMap<>();
		args.put("channel", channel);
		args.put("agentId", agentId);
		args.put("supportsTasks", true);
		args.put("displayName", displayName);
		args.put("harness", resolvedHarness);
		args.put("model", resolvedModel);
		args.put("effort", resolvedEffort);
		args.put("os", resolvedOs);
		args.put("arch", resolvedArch);
		args.put("worktree", worktree);
		args.put("branch", branch);
		if (autoWorktree != null && !autoWorktree.isBlank()) {
			args.put("autoWorktree", autoWorktree);
		}
		if (autoBranch != null && !autoBranch.isBlank()) {
			args.put("autoBranch", autoBranch);
		}
		args.put("requestedRole", requestedRole);
		args.put("createStatusDoc", createStatusDoc);
		args.put("recentEventLimit", recentEventLimit);
		args.put("channelDescription", channelDescription);
		args.put("ownerNodeId", effectiveNodeId);
		args.put("persistentSession", persistentSession);
		args.put("agentVersion", resolvedAgentVersion);
		args.put("mcpProtocolVersion", resolvedMcpProto);
		args.put("serverVersion", myServerVersion);
		args.put("protocolVersion", myProtoVersion);
		if (hasProvidedToken) {
			args.put("reconnectToken", reconnectToken.trim());
		} else {
			args.put("proposedTokenHash", proposedTokenHash);
		}
		JoinResult res = callHubRpc("joinChannel", args, new TypeReference<>() {
		}, reqId -> runIdempotentLocal(reqId, "joinChannel", new TypeReference<>() {
		}, () -> store.joinChannel(channel, agentId, displayName, resolvedHarness, resolvedModel, resolvedEffort,
				resolvedOs, resolvedArch, worktree, branch, autoWorktree, autoBranch, requestedRole, createStatusDoc,
				channelDescription, effectiveNodeId, persistentSession, hasProvidedToken ? reconnectToken.trim() : null,
				proposedTokenHash, resolvedAgentVersion, resolvedMcpProto, myServerVersion, myProtoVersion,
				recentEventLimit)));
		String finalToken = (res.reconnectToken() != null && !res.reconnectToken().isBlank()) ? res.reconnectToken()
				: (hasProvidedToken ? reconnectToken.trim() : spokeMintedToken);
		JoinResult finalRes = withCallerGuidFromToken(new JoinResult(res.createdChannel(), res.member(),
				TigerTeamEventView.FULL.apply(res.state(), recentEventLimit), finalToken, workerLoopHint()));
		eventHub.rememberAgentToken(finalRes.member().channel(), finalRes.member().agentId(), finalToken,
				TigerTeamEventHub.joinedAtSeq(finalRes));

		return withWatchCommands(finalRes);
	}

	/** The program in the commands for listeners. */
	List<String> watchProgram = WatchCommands.program();

	/**
	 * The caller listens at this node, so this node adds the commands and not the Hub. The join is
	 * saved already, and only this answer has the token. So a problem here must not lose it.
	 */
	private JoinResult withWatchCommands(JoinResult joined) {
		var res = withCheckedEvents(joined);
		if (res.member() == null || res.state() == null || res.state().channel() == null)
			return res;
		var member = res.member();
		try {
			// The ID of a new Spoke is temporary until its first snapshot. It has no commands before that.
			var target = new WatchCommands.Target(localBaseUrl, adoptedClusterId(), member.channel(), member.agentId(),
					res.state().channel().lastEventSeq(), HistoryResets.counter(store.historyResets()),
					store.storageInstanceId());
			boolean windows = "Windows".equals(PlatformInfo.localOs());
			return new JoinResult(res.createdChannel(), member, res.state(), res.reconnectToken(), res.workerLoopHint(),
					WatchCommands.claude(watchProgram, target, windows),
					WatchCommands.codex(watchProgram, target, member.worktree(), windows),
					WatchCommands.codexQueue(watchProgram, target, windows));
		} catch (RuntimeException e) {
			LOG.warnf(e, "No commands for a listener in the answer to %s", member.agentId());
			return res;
		}
	}

	/** Without the events, if they cannot be checked. The answer has the only copy of the token. */
	private JoinResult withCheckedEvents(JoinResult res) {
		var state = res.state();
		if (state == null || state.recentEvents() == null)
			return res;
		try {
			state = store.forAgents(state);
		} catch (RuntimeException e) {
			LOG.warnf(e, "No recent events in the answer to %s", res.member() == null ? "" : res.member().agentId());
			state = TigerTeamEventView.withEvents(state, List.of());
		}
		return new JoinResult(res.createdChannel(), res.member(), state, res.reconnectToken(), res.workerLoopHint());
	}

	/**
	 * A Hub that predates session GUIDs answers a join without one. This node holds the reconnect
	 * token of that join, so it states the caller's own GUID in the three places the answer names
	 * the caller. Other members are left as the Hub sent them, and so is an answer that already
	 * carries a GUID: a current Hub derives it from the hash it stored, which is the authority.
	 */
	static JoinResult withCallerGuidFromToken(JoinResult res) {
		ChannelMember caller = res.member();
		if (caller == null || !caller.agentGuid().isEmpty()) {
			return res;
		}
		String guid = TigerTeamTlsAndAuth.agentGuidForToken(res.reconnectToken());
		if (guid.isEmpty()) {
			return res;
		}
		ChannelState state = res.state();
		if (state != null) {
			ChannelMember stateCaller = isCallerWithoutGuid(state.caller(), caller) ? state.caller().withAgentGuid(guid)
					: state.caller();
			List<ChannelMember> members = state.members() == null ? null : state.members().stream()
					.map(m -> isCallerWithoutGuid(m, caller) ? m.withAgentGuid(guid) : m).toList();
			state = new ChannelState(state.channel(), stateCaller, members, state.documents(), state.recentEvents(),
					state.locks(), state.locksAvailable(), state.taskSummary(), state.openApprovals(),
					state.approvalsAvailable());
		}
		return new JoinResult(res.createdChannel(), caller.withAgentGuid(guid), state, res.reconnectToken(),
				res.workerLoopHint());
	}

	private static boolean isCallerWithoutGuid(ChannelMember candidate, ChannelMember caller) {
		return candidate != null && candidate.agentGuid().isEmpty() && caller.channel().equals(candidate.channel())
				&& caller.agentId().equals(candidate.agentId());
	}

	public ChannelSummary leaveChannel(String channel, String agentId, String reason) {
		awaitChangesAllowed();
		if (mode == ClusterMode.HUB) {
			return store.leaveChannel(channel, agentId, reason);
		}
		Map<String, Object> args = new LinkedHashMap<>();
		args.put("channel", channel);
		args.put("agentId", agentId);
		args.put("reason", reason);
		attachAgentToken(args, channel, agentId);
		ChannelSummary res = callHubRpc("leaveChannel", args, new TypeReference<>() {
		}, reqId -> runIdempotentLocal(reqId, "leaveChannel", new TypeReference<>() {
		}, () -> store.leaveChannel(channel, agentId, reason)));

		return res;
	}

	public ChannelEvent removeOfflineAgent(
		String channel, String targetAgentId, String actorId, String agentToken, String reason) {
		awaitChangesAllowed();
		String actor = TigerTeamStore.validateAgentId(actorId, false);
		if (mode == ClusterMode.HUB) {
			return store.removeOfflineAgent(channel, targetAgentId, actor, agentToken, reason, null);
		}
		Map<String, Object> args = new LinkedHashMap<>();
		args.put("channel", channel);
		args.put("targetAgentId", targetAgentId);
		args.put("actorId", actor);
		args.put("agentToken", agentToken);
		args.put("reason", reason);
		ChannelEvent result;
		try {
			result = callHubRpc("removeOfflineAgent", args, new TypeReference<>() {
			}, reqId -> runIdempotentLocal(reqId, "removeOfflineAgent", new TypeReference<>() {
			}, () -> store.removeOfflineAgent(channel, targetAgentId, actor, agentToken, reason, null)));
		} catch (LegacyHubUnsupportedException e) {
			throw new IllegalStateException("The active Hub does not support removeOfflineAgent. Upgrade it first.", e);
		}

		return result;
	}

	public ChannelMember resetMemberSessionToken(String channel, String targetAgentId, String actorId, String reason) {
		awaitChangesAllowed();
		if (mode == ClusterMode.HUB) {
			return store.resetMemberSessionToken(channel, targetAgentId, actorId, reason);
		}
		Map<String, Object> args = new LinkedHashMap<>();
		args.put("channel", channel);
		args.put("targetAgentId", targetAgentId);
		args.put("actorId", actorId);
		args.put("reason", reason);
		attachAgentToken(args, channel, actorId);
		ChannelMember res = callHubRpc("resetMemberSessionToken", args, new TypeReference<>() {
		}, reqId -> runIdempotentLocal(reqId, "resetMemberSessionToken", new TypeReference<>() {
		}, () -> store.resetMemberSessionToken(channel, targetAgentId, actorId, reason)));

		return res;
	}

	public ChannelState setCoordinator(String channel, String newCoordinatorId, String actorId, String reason) {
		awaitChangesAllowed();
		if (mode == ClusterMode.HUB) {
			return store.forAgents(store.setCoordinator(channel, newCoordinatorId, actorId, reason));
		}
		Map<String, Object> args = new LinkedHashMap<>();
		args.put("channel", channel);
		args.put("newCoordinatorId", newCoordinatorId);
		args.put("actorId", actorId);
		args.put("reason", reason);
		attachAgentToken(args, channel, actorId);
		ChannelState res = callHubRpc("setCoordinator", args, new TypeReference<>() {
		}, reqId -> runIdempotentLocal(reqId, "setCoordinator", new TypeReference<>() {
		}, () -> store.setCoordinator(channel, newCoordinatorId, actorId, reason)));

		return store.forAgents(res);
	}

	public ChannelMember updateMemberStatus(
		String channel, String agentId, String status, String activeMilestone, String worktree, String branch,
		String filesTouched, String model, String effort, String harness) {
		return updateMemberStatus(channel, agentId, status, activeMilestone, worktree, branch, filesTouched, model,
				effort, harness, null, null);
	}

	public ChannelMember updateMemberStatus(
		String channel, String agentId, String status, String activeMilestone, String worktree, String branch,
		String filesTouched, String model, String effort, String harness, String agentVersion,
		String mcpProtocolVersion) {
		awaitChangesAllowed();
		String myServerVersion = localServerVersion();
		int myProtoVersion = this.localProtocolVersion;
		if (mode == ClusterMode.HUB) {
			return store.updateMemberStatus(channel, agentId, status, activeMilestone, worktree, branch, filesTouched,
					model, effort, harness, agentVersion, mcpProtocolVersion, myServerVersion, myProtoVersion);
		}
		Map<String, Object> args = new LinkedHashMap<>();
		args.put("channel", channel);
		args.put("agentId", agentId);
		args.put("status", status);
		args.put("activeMilestone", activeMilestone);
		args.put("worktree", worktree);
		args.put("branch", branch);
		args.put("filesTouched", filesTouched);
		args.put("model", model);
		args.put("effort", effort);
		args.put("harness", harness);
		args.put("agentVersion", agentVersion);
		args.put("mcpProtocolVersion", mcpProtocolVersion);
		args.put("serverVersion", myServerVersion);
		args.put("protocolVersion", myProtoVersion);
		attachAgentToken(args, channel, agentId);
		ChannelMember res = callHubRpc("updateMemberStatus", args, new TypeReference<>() {
		}, reqId -> runIdempotentLocal(reqId, "updateMemberStatus", new TypeReference<>() {
		}, () -> store.updateMemberStatus(channel, agentId, status, activeMilestone, worktree, branch, filesTouched,
				model, effort, harness, agentVersion, mcpProtocolVersion, myServerVersion, myProtoVersion)));

		return res;
	}

	public ChannelState getChannelState(String channel, String viewerId, int recentEventLimit) {
		return getChannelState(channel, viewerId, recentEventLimit, TigerTeamEventView.FULL);
	}

	ChannelState getChannelState(String channel, String viewerId, int recentEventLimit, TigerTeamEventView view) {
		awaitBootstrappedForOperation();
		if (mode == ClusterMode.HUB) {
			return view.apply(store.forAgents(store.getChannelState(channel, viewerId, recentEventLimit)),
					recentEventLimit);
		}
		Map<String, Object> args = new LinkedHashMap<>();
		args.put("channel", channel);
		args.put("viewerId", viewerId);
		args.put("recentEventLimit", recentEventLimit);
		attachAgentToken(args, channel, viewerId);
		// The Hub sends whole events, because this node checks the operator's signature and then shortens them.
		ChannelState state = callHubRpc("getChannelState", args, new TypeReference<>() {
		}, id -> store.getChannelState(channel, viewerId, recentEventLimit));
		return view.apply(store.forAgents(state), recentEventLimit);
	}

	public List<DocumentSummary> listDocuments(String channel, String viewerId) {
		awaitBootstrappedForOperation();
		if (mode == ClusterMode.HUB) {
			return store.listDocuments(channel, viewerId);
		}
		Map<String, Object> args = new LinkedHashMap<>();
		args.put("channel", channel);
		args.put("viewerId", viewerId);
		attachAgentToken(args, channel, viewerId);
		return callHubRpc("listDocuments", args, LIST_DOCS_TYPE, id -> store.listDocuments(channel, viewerId));
	}

	public DocumentSnapshot readDocument(String channel, String docName, String viewerId, Long version) {
		return readDocument(channel, docName, viewerId, version, null, null);
	}

	public DocumentSnapshot readDocument(
		String channel, String docName, String viewerId, Long version, Integer startLine, Integer endLine) {
		TigerTeamStore.validateLineWindow(startLine, endLine);
		awaitBootstrappedForOperation();
		if (mode == ClusterMode.HUB) {
			return store.readDocument(channel, docName, viewerId, version, startLine, endLine);
		}
		Map<String, Object> args = new LinkedHashMap<>();
		args.put("channel", channel);
		args.put("docName", docName);
		args.put("viewerId", viewerId);
		args.put("version", version);
		attachAgentToken(args, channel, viewerId);
		args.put("startLine", startLine);
		args.put("endLine", endLine);
		DocumentSnapshot result = callHubRpc("readDocument", args, new TypeReference<>() {
		}, id -> store.readDocument(channel, docName, viewerId, version, startLine, endLine));
		return TigerTeamStore.applyLineWindow(result, startLine, endLine);
	}

	public DocumentSummary writeDocument(
		String channel, String docName, String actorId, String content, Long expectedVersion, String changeSummary,
		String coordinatorAccess, String collaboratorAccess, Map<String, AccessLevel> initialAgentGrants) {
		awaitChangesAllowed();
		if (mode == ClusterMode.HUB) {
			return store.writeDocument(channel, docName, actorId, content, expectedVersion, changeSummary,
					coordinatorAccess, collaboratorAccess, initialAgentGrants);
		}
		Map<String, Object> args = new LinkedHashMap<>();
		args.put("channel", channel);
		args.put("docName", docName);
		args.put("actorId", actorId);
		args.put("content", content);
		args.put("expectedVersion", expectedVersion);
		args.put("changeSummary", changeSummary);
		args.put("coordinatorAccess", coordinatorAccess);
		args.put("collaboratorAccess", collaboratorAccess);
		args.put("initialAgentGrants", initialAgentGrants);
		attachAgentToken(args, channel, actorId);
		DocumentSummary res = callHubRpc("writeDocument", args, new TypeReference<>() {
		}, reqId -> runIdempotentLocal(reqId, "writeDocument", new TypeReference<>() {
		}, () -> store.writeDocument(channel, docName, actorId, content, expectedVersion, changeSummary,
				coordinatorAccess, collaboratorAccess, initialAgentGrants)));

		return res;
	}

	public DocumentSummary setDocumentPermissions(
		String channel, String docName, String actorId, String coordinatorAccess, String collaboratorAccess,
		Map<String, AccessLevel> agentUpdates, boolean replaceAgentOverrides) {
		awaitChangesAllowed();
		if (mode == ClusterMode.HUB) {
			return store.setDocumentPermissions(channel, docName, actorId, coordinatorAccess, collaboratorAccess,
					agentUpdates, replaceAgentOverrides);
		}
		Map<String, Object> args = new LinkedHashMap<>();
		args.put("channel", channel);
		args.put("docName", docName);
		args.put("actorId", actorId);
		args.put("coordinatorAccess", coordinatorAccess);
		args.put("collaboratorAccess", collaboratorAccess);
		args.put("agentUpdates", agentUpdates);
		args.put("replaceAgentOverrides", replaceAgentOverrides);
		attachAgentToken(args, channel, actorId);
		DocumentSummary res = callHubRpc("setDocumentPermissions", args, new TypeReference<>() {
		}, reqId -> runIdempotentLocal(reqId, "setDocumentPermissions", new TypeReference<>() {
		}, () -> store.setDocumentPermissions(channel, docName, actorId, coordinatorAccess, collaboratorAccess,
				agentUpdates, replaceAgentOverrides)));

		return res;
	}

	public List<DocumentRevision> listDocumentRevisions(String channel, String docName, String viewerId, int limit) {
		awaitBootstrappedForOperation();
		if (mode == ClusterMode.HUB) {
			return store.listDocumentRevisions(channel, docName, viewerId, limit);
		}
		Map<String, Object> args = new LinkedHashMap<>();
		args.put("channel", channel);
		args.put("docName", docName);
		args.put("viewerId", viewerId);
		args.put("limit", limit);
		attachAgentToken(args, channel, viewerId);
		return callHubRpc("listDocumentRevisions", args, LIST_REVS_TYPE,
				id -> store.listDocumentRevisions(channel, docName, viewerId, limit));
	}

	public void deleteDocument(String channel, String docName, String actorId) {
		awaitChangesAllowed();
		if (mode == ClusterMode.HUB) {
			store.deleteDocument(channel, docName, actorId);
			return;
		}
		Map<String, Object> args = new LinkedHashMap<>();
		args.put("channel", channel);
		args.put("docName", docName);
		args.put("actorId", actorId);
		attachAgentToken(args, channel, actorId);
		callHubRpc("deleteDocument", args, MAP_OBJ_TYPE,
				reqId -> runIdempotentLocal(reqId, "deleteDocument", MAP_OBJ_TYPE, () -> {
					store.deleteDocument(channel, docName, actorId);
					return Map.of("deleted", true);
				}));

	}

	public ChannelEvent postMessage(
		String channel, String actorId, String kind, String subject, String body, List<String> explicitMentions) {
		return postMessage(channel, actorId, kind, subject, body, explicitMentions, null, false);
	}

	public ChannelEvent postMessage(
		String channel, String actorId, String kind, String subject, String body, List<String> explicitMentions,
		Long replyToSeq, Boolean broadcast) {
		awaitChangesAllowed();
		if (mode == ClusterMode.HUB) {
			return store.postMessage(channel, actorId, kind, subject, body, explicitMentions, replyToSeq, broadcast);
		}
		boolean needsV2Op = (replyToSeq != null) || Boolean.TRUE.equals(broadcast) || MessageKind.isV2Only(kind);
		Map<String, Object> args = new LinkedHashMap<>();
		args.put("channel", channel);
		args.put("actorId", actorId);
		args.put("kind", kind);
		args.put("subject", subject);
		args.put("body", body);
		args.put("explicitMentions", explicitMentions);
		if (needsV2Op) {
			if (replyToSeq != null) {
				args.put("replyToSeq", replyToSeq);
			}
			if (Boolean.TRUE.equals(broadcast)) {
				args.put("broadcast", true);
			}
		}
		attachAgentToken(args, channel, actorId);
		ChannelEvent res;
		if (!needsV2Op) {
			res = callHubRpc("postMessage", args, new TypeReference<>() {
			}, reqId -> runIdempotentLocal(reqId, "postMessage", new TypeReference<>() {
			}, () -> store.postMessage(channel, actorId, kind, subject, body, explicitMentions)));
		} else {
			try {
				res = callHubRpc("postThreadedMessage", args, new TypeReference<>() {
				}, reqId -> runIdempotentLocal(reqId, "postMessage", new TypeReference<>() {
				}, () -> store.postMessage(channel, actorId, kind, subject, body, explicitMentions, replyToSeq,
						broadcast)));
			} catch (LegacyHubUnsupportedException e) {
				throw new IllegalStateException(
						"Message threads and COMMENT/SUGGESTION/ADVICE/PERMISSION_REQUEST kinds are not supported by the active Hub",
						e);
			}
		}

		return res;
	}

	public List<ChannelEvent> pollEvents(
		String channel, long afterSeq, int limit, Set<EventType> typeFilter, String mentionTargetAgentId) {
		return pollEventsWithCursor(channel, afterSeq, limit, typeFilter, mentionTargetAgentId, null, true).events();
	}

	public PollResult pollEventsWithCursor(
		String channel, long afterSeq, int limit, Set<EventType> typeFilter, String mentionTargetAgentId) {
		return pollEventsWithCursor(channel, afterSeq, limit, typeFilter, mentionTargetAgentId, null, true,
				TigerTeamEventView.FULL);
	}

	public PollResult pollEventsWithCursor(
		String channel, long afterSeq, int limit, Set<EventType> typeFilter, String mentionTargetAgentId,
		Long threadSeq, boolean includeThreadReplies) {
		return pollEventsWithCursor(channel, afterSeq, limit, typeFilter, mentionTargetAgentId, threadSeq,
				includeThreadReplies, TigerTeamEventView.FULL);
	}

	PollResult pollEventsWithCursor(
		String channel, long afterSeq, int limit, Set<EventType> typeFilter, String mentionTargetAgentId,
		TigerTeamEventView view) {
		return pollEventsWithCursor(channel, afterSeq, limit, typeFilter, mentionTargetAgentId, null, true, view);
	}

	PollResult pollEventsWithCursor(
		String channel, long afterSeq, int limit, Set<EventType> typeFilter, String mentionTargetAgentId,
		Long threadSeq, boolean includeThreadReplies, TigerTeamEventView view) {
		awaitBootstrappedForOperation();
		if (mode == ClusterMode.HUB) {
			return view.apply(store.forAgents(store.pollEventsWithCursor(channel, afterSeq, limit, typeFilter,
					mentionTargetAgentId, threadSeq, includeThreadReplies)));
		}
		boolean needsThreadedOp = (threadSeq != null) || !includeThreadReplies;
		Map<String, Object> args = new LinkedHashMap<>();
		args.put("channel", channel);
		args.put("afterSeq", afterSeq);
		args.put("limit", limit);
		if (typeFilter != null && !typeFilter.isEmpty()) {
			args.put("typeFilter", typeFilter.stream().map(Enum::name).toList());
		}
		args.put("mentionTargetAgentId", mentionTargetAgentId);
		if (needsThreadedOp) {
			if (threadSeq != null) {
				args.put("threadSeq", threadSeq);
			}
			args.put("includeThreadReplies", includeThreadReplies);
		}
		// A mention filter narrows a public event stream. It never needs a member credential.
		try {
			// Whole events, as in getChannelState.
			String opName = needsThreadedOp ? "pollEventsThreaded" : "pollEventsWithCursor";
			String hub = leaderStorage;
			long hubEpoch = activeHubEpoch;
			PollResult poll = callHubRpc(opName, args, POLL_RESULT_TYPE, id -> store.pollEventsWithCursor(channel,
					afterSeq, limit, typeFilter, mentionTargetAgentId, threadSeq, includeThreadReplies));
			if (poll.scannedThroughSeq() > afterSeq && hubEpoch == activeHubEpoch && Objects.equals(hub, leaderStorage))
				store.delivered(hub, hubEpoch, poll.scannedThroughSeq());
			return view.apply(store.forAgents(poll));
		} catch (LegacyHubUnsupportedException e) {
			// An older Hub without locks or threads emits neither lock events nor thread replies, so
			// the local replica gives the exact answer without advancing past unseen remote events.
			return view.apply(store.forAgents(store.pollEventsWithCursor(channel, afterSeq, limit, typeFilter,
					mentionTargetAgentId, threadSeq, includeThreadReplies)));
		}
	}

	// ── Advisory locks ─────────────────────────────────────────────────────

	public LockResult acquireLock(String channel, String agentId, String lockKey, Integer ttlSeconds, String purpose) {
		awaitChangesAllowed();
		if (mode == ClusterMode.HUB) {
			return store.acquireLock(channel, agentId, lockKey, ttlSeconds, purpose);
		}
		Map<String, Object> args = new LinkedHashMap<>();
		args.put("channel", channel);
		args.put("agentId", agentId);
		args.put("lockKey", lockKey);
		args.put("ttlSeconds", ttlSeconds);
		args.put("purpose", purpose);
		attachAgentToken(args, channel, agentId);
		return callHubLockRpc("acquireLock", args,
				() -> store.acquireLock(channel, agentId, lockKey, ttlSeconds, purpose));
	}

	public LockResult renewLock(String channel, String agentId, String lockKey, Integer ttlSeconds) {
		awaitChangesAllowed();
		if (mode == ClusterMode.HUB) {
			return store.renewLock(channel, agentId, lockKey, ttlSeconds);
		}
		Map<String, Object> args = new LinkedHashMap<>();
		args.put("channel", channel);
		args.put("agentId", agentId);
		args.put("lockKey", lockKey);
		args.put("ttlSeconds", ttlSeconds);
		attachAgentToken(args, channel, agentId);
		return callHubLockRpc("renewLock", args, () -> store.renewLock(channel, agentId, lockKey, ttlSeconds));
	}

	public LockResult releaseLock(String channel, String agentId, String lockKey) {
		awaitChangesAllowed();
		if (mode == ClusterMode.HUB) {
			return store.releaseLock(channel, agentId, lockKey);
		}
		Map<String, Object> args = new LinkedHashMap<>();
		args.put("channel", channel);
		args.put("agentId", agentId);
		args.put("lockKey", lockKey);
		attachAgentToken(args, channel, agentId);
		return callHubLockRpc("releaseLock", args, () -> store.releaseLock(channel, agentId, lockKey));
	}

	public LockResult forceReleaseLock(String channel, String lockKey, String actorId, String reason) {
		awaitChangesAllowed();
		if (mode == ClusterMode.HUB) {
			return store.forceReleaseLock(channel, lockKey, actorId, reason);
		}
		Map<String, Object> args = new LinkedHashMap<>();
		args.put("channel", channel);
		args.put("lockKey", lockKey);
		args.put("actorId", actorId);
		args.put("reason", reason);
		attachAgentToken(args, channel, actorId);
		return callHubLockRpc("forceReleaseLock", args,
				() -> store.forceReleaseLock(channel, lockKey, actorId, reason));
	}

	/**
	 * Locks of a channel as the Hub holds them, with the Hub's time: the Hub builds the whole
	 * answer. With a protocol 1 Hub there are none to report, and the result says so with
	 * {@code locksAvailable: false} rather than looking like a free channel.
	 */
	public LockListing listLocks(String channel, String ownerAgentId, String keyPrefix) {
		awaitBootstrappedForOperation();
		if (mode == ClusterMode.HUB) {
			return store.lockListing(channel, ownerAgentId, keyPrefix);
		}
		Map<String, Object> args = new LinkedHashMap<>();
		args.put("channel", channel);
		args.put("ownerAgentId", ownerAgentId);
		args.put("keyPrefix", keyPrefix);
		try {
			return callHubRpc("listLocks", args, LOCK_LISTING_TYPE,
					id -> store.lockListing(channel, ownerAgentId, keyPrefix));
		} catch (LegacyHubUnsupportedException e) {
			return new LockListing(List.of(), false, Instant.now().toString(), legacyHubLockMessage());
		}
	}

	private LockResult callHubLockRpc(
		String op, Map<String, Object> args, java.util.concurrent.Callable<Object> localAction) {
		try {
			LockResult res = callHubRpc(op, args, LOCK_RESULT_TYPE,
					reqId -> runIdempotentLocal(reqId, op, LOCK_RESULT_TYPE, localAction));

			return res;
		} catch (LegacyHubUnsupportedException e) {
			throw new IllegalStateException(legacyHubLockMessage());
		}
	}

	private String legacyHubLockMessage() {
		return "The active Hub (" + this.activeHubNodeId + ") runs cluster protocol 1, which has no advisory locks."
				+ " Upgrade that node or let a v2 node become Hub.";
	}

	// ── Approvals ──────────────────────────────────────────────────────────

	ApprovalRecord requestApproval(String channel, String agent, String question, String reason, Integer ttlSeconds) {
		var args = approvalArgs(channel, agent);
		args.put("question", question);
		args.put("reason", reason);
		args.put("ttlSeconds", ttlSeconds);
		return approvalCall("requestApproval", args,
				() -> store.approvals().ask(channel, agent, str(args.get("agentToken")), question, reason, ttlSeconds));
	}

	ApprovalRecord resolveApproval(
		String channel, String approvalId, String actor, String decision, String reason, String fingerprint) {
		var args = approvalArgs(channel, actor);
		args.put("approvalId", approvalId);
		args.put("decision", decision);
		args.put("reason", reason);
		args.put("expectedFingerprint", fingerprint);
		args.put("hubEpoch", activeHubEpoch);
		return approvalCall("resolveApproval", args, () -> store.approvals().resolve(channel, approvalId, actor,
				str(args.get("agentToken")), decision, reason, fingerprint, longObj(args.get("hubEpoch"))));
	}

	private ApprovalRecord matchOrCreateActionApproval(
		String channel, String agent, String token, String action, String reason) {
		var args = approvalArgs(channel, agent, token);
		args.put("action", action);
		args.put("reason", reason);
		return approvalCall("matchOrCreateActionApproval", args,
				() -> store.approvals().matchOrCreate(channel, agent, token, action, reason));
	}

	private ApprovalRecord consumeApproval(
		String channel, String approvalId, String agent, String token, String fingerprint, String invocationId) {
		var args = approvalArgs(channel, agent, token);
		args.put("approvalId", approvalId);
		args.put("fingerprint", fingerprint);
		args.put("invocationId", invocationId);
		return approvalCall("consumeApproval", args,
				() -> store.approvals().consume(channel, approvalId, agent, token, fingerprint, invocationId));
	}

	ApprovalRecord getApproval(String channel, String approvalId) {
		awaitBootstrappedForOperation();
		if (mode == ClusterMode.HUB)
			return store.approvals().get(channel, approvalId);
		Map<String, Object> args = new LinkedHashMap<>();
		args.put("channel", channel);
		args.put("approvalId", approvalId);
		try {
			return callHubRpc("getApproval", args, APPROVAL_TYPE, id -> store.approvals().get(channel, approvalId));
		} catch (LegacyHubUnsupportedException e) {
			throw new IllegalStateException(noApprovals());
		}
	}

	ApprovalListing listApprovals(String channel, String state, String requesterId) {
		awaitBootstrappedForOperation();
		if (mode == ClusterMode.HUB)
			return store.approvals().list(channel, state, requesterId);
		Map<String, Object> args = new LinkedHashMap<>();
		args.put("channel", channel);
		args.put("state", state);
		args.put("requesterId", requesterId);
		try {
			return callHubRpc("listApprovals", args, APPROVAL_LISTING_TYPE,
					id -> store.approvals().list(channel, state, requesterId));
		} catch (LegacyHubUnsupportedException e) {
			return new ApprovalListing(List.of(), List.of(), false, Instant.now().toString(), noApprovals());
		}
	}

	/**
	 * A decision or policy change of the operator, sent on by the console of a Spoke. The Hub
	 * checks the operator token itself. The token is not stored and not logged.
	 */
	Map<String, Object> forwardOperatorApproval(Map<String, Object> request, String operatorToken) {
		awaitChangesAllowed();
		Map<String, Object> args = new LinkedHashMap<>(request);
		args.put("operatorToken", operatorToken);
		args.put("hubEpoch", activeHubEpoch);
		try {
			return callHubRpc("operatorApprovalAction", args, MAP_OBJ_TYPE, id -> runIdempotentLocal(id,
					"operatorApprovalAction", MAP_OBJ_TYPE, () -> operatorApprovalAction(args)));
		} catch (LegacyHubUnsupportedException e) {
			throw new IllegalStateException(noApprovals());
		}
	}

	private Object operatorApprovalAction(Map<String, Object> args) {
		// §4: the RPC twin of the locked approval routes. A Spoke's console signs once locked.
		if (store.operatorLocked())
			throw new SecurityException(
					OperatorRoutes.SIGNATURE_REQUIRED + ": " + OperatorRoutes.SIGNATURE_REQUIRED_TEXT);
		String expected = config.operatorToken().map(String::trim).orElse("");
		String given = args.get("operatorToken") == null ? "" : args.get("operatorToken").toString().trim();
		if (expected.isEmpty())
			throw new SecurityException("The Hub has no TIGERTEAM_OPERATOR_TOKEN, so it accepts operator decisions"
					+ " only in its own console");
		if (!TigerTeamTlsAndAuth.constantTimeEquals(expected, given))
			throw new SecurityException("The operator token is not the one of the Hub");
		return runOperatorApproval(args, "console-token");
	}

	/** Runs at the Hub, after its own console checked the operator. */
	Object operatorApproval(Map<String, Object> request, String via) {
		Map<String, Object> args = new LinkedHashMap<>(request);
		args.put("hubEpoch", activeHubEpoch);
		return runOperatorApproval(args, via);
	}

	private Object runOperatorApproval(Map<String, Object> args, String via) {
		try {
			return OperatorAuth.with("console-token".equals(via) ? OperatorAuth.TOKEN : OperatorAuth.LOOPBACK,
					() -> applyOperatorApproval(args, via));
		} catch (RuntimeException e) {
			throw e;
		} catch (Exception e) {
			throw new IllegalStateException(e.getMessage(), e);
		}
	}

	private Object applyOperatorApproval(Map<String, Object> args, String via) {
		String channel = str(args.get("channel"));
		if ("policy".equals(args.get("action")))
			return store.approvals()
					.setPolicy(
							channel, str(args.get("mode")), args.get("remove") instanceof List<?> list
									? list.stream().map(Object::toString).toList() : List.of(),
							str(args.get("revision")), via);
		return store.approvals().operatorResolve(channel, str(args.get("approvalId")), str(args.get("decision")),
				str(args.get("reason")), str(args.get("expectedFingerprint")),
				bool(args.get("addToCoordinatorList"), false), via, longObj(args.get("hubEpoch")));
	}

	/**
	 * From the local copy. If that is older than the Hub, the coordinator's rights are suspended.
	 */
	ApprovalPolicy approvalPolicy(String channel) {
		ApprovalPolicy p = store.approvals().policy(channel);
		if (mode == ClusterMode.HUB || p.effectiveMode().equals(ApprovalStore.OPERATOR_ONLY)
				|| p.confirmedEpoch() == activeHubEpoch)
			return p;
		return new ApprovalPolicy(p.channel(), p.mode(), ApprovalStore.OPERATOR_ONLY, true, p.confirmedEpoch(),
				p.updatedAt(), p.exact(), p.revision());
	}

	/**
	 * Asks for one tool call of a harness and waits up to {@code waitSeconds}. Blocks, so never
	 * call it on an event loop. {@code input} is the complete JSON of the tool input. Only
	 * {@code ALLOW} lets the call run, and only this call.
	 */
	ApprovalDecision decideAction(
		String channel, String agent, String harness, String tool, String cwd, String input, String reason,
		int waitSeconds) {
		ApprovalAction action;
		try {
			action = ApprovalAction.of(harness, tool, cwd, input);
		} catch (IllegalArgumentException e) {
			return new ApprovalDecision("DENY", "", e.getMessage());
		}
		// One call belongs to one session. If another one takes the name over meanwhile, it gets nothing.
		String session = eventHub.liveSessionToken(channel, agent);
		if (session == null)
			return new ApprovalDecision("UNAVAILABLE", "", "This node has no live session of the agent");
		String invocation = UUID.randomUUID().toString(), id = "";
		long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(Math.max(0, waitSeconds));
		try {
			for (int attempt = 0;; attempt++) {
				var record = matchOrCreateActionApproval(channel, agent, session, action.json(), reason);
				id = record.approvalId();
				record = awaitDecision(channel, record, deadline);
				if (ApprovalStore.PENDING.equals(record.state()))
					return new ApprovalDecision("PENDING", id, "The request " + id + " is pending. It was not refused."
							+ " Do not attempt the action another way. Continue with other work. You will be mentioned"
							+ " when it is decided. Then make the identical call again.");
				if (!ApprovalStore.ALLOWED.equals(record.state()))
					return new ApprovalDecision("DENY", id, "The request " + id + " is " + record.state()
							+ (record.resolutionReason().isEmpty() ? "" : ": " + record.resolutionReason()));
				try {
					consumeApproval(channel, id, agent, session, action.fingerprint(), invocation);
					return new ApprovalDecision("ALLOW", id, "");
				} catch (ApprovalStore.GrantUsedException used) {
					// An identical call was faster. This one asks for itself.
					if (attempt > 0 || !session.equals(eventHub.liveSessionToken(channel, agent)))
						throw used;
				}
			}
		} catch (IllegalArgumentException refused) {
			return new ApprovalDecision("DENY", id, refused.getMessage());
		} catch (InterruptedException e) {
			Thread.currentThread().interrupt();
			return new ApprovalDecision("UNAVAILABLE", id, "Interrupted");
		} catch (RuntimeException e) {
			return new ApprovalDecision("UNAVAILABLE", id, "No decision is possible at the moment: " + e.getMessage());
		}
	}

	/** Waits until the request is decided. Events only give a hint. The Hub's record counts. */
	ApprovalRecord awaitDecision(String channel, ApprovalRecord record, long deadline) throws InterruptedException {
		var changed = new java.util.concurrent.Semaphore(0);
		String id = record.approvalId();
		Runnable stop = eventHub.subscribeSse(event -> {
			if (event.details() != null && event.details().get("approval") instanceof Map<?, ?> approval
					&& id.equals(approval.get("approvalId")))
				changed.release();
		});
		try {
			while (ApprovalStore.PENDING.equals(record.state())) {
				long left = deadline - System.nanoTime();
				if (left <= 0)
					break;
				if (changed.tryAcquire(Math.min(left, TimeUnit.SECONDS.toNanos(3)), TimeUnit.NANOSECONDS))
					changed.drainPermits();
				record = getApproval(channel, id);
			}
			return record;
		} finally {
			stop.run();
		}
	}

	private Map<String, Object> approvalArgs(String channel, String agent) {
		return approvalArgs(channel, agent, eventHub.knownReconnectToken(channel, agent));
	}

	private static Map<String, Object> approvalArgs(String channel, String agent, String token) {
		Map<String, Object> args = new LinkedHashMap<>();
		args.put("channel", channel);
		args.put("agentId", agent);
		if (token != null && !token.isBlank())
			args.put("agentToken", token);
		return args;
	}

	private ApprovalRecord approvalCall(
		String op, Map<String, Object> args, java.util.concurrent.Callable<Object> atHub) {
		awaitChangesAllowed();
		if (mode == ClusterMode.HUB)
			return runIdempotentLocal(UUID.randomUUID().toString(), op, APPROVAL_TYPE, atHub);
		try {
			return callHubRpc(op, args, APPROVAL_TYPE, id -> runIdempotentLocal(id, op, APPROVAL_TYPE, atHub));
		} catch (LegacyHubUnsupportedException e) {
			throw new IllegalStateException(noApprovals());
		}
	}

	private String noApprovals() {
		return "The active Hub (" + this.activeHubNodeId + ") is too old to have approvals. Upgrade it, or ask with a"
				+ " PERMISSION_REQUEST message.";
	}

	private static boolean isTaskOperation(String op) {
		return op != null && (TigerTeamTasks.TOOLS.contains(op) || op.equals("taskReportSequence"));
	}

	Map<String, Object> task(String op, String channel, String actor, String token, Map<String, Object> args) {
		awaitBootstrappedForOperation();
		if (!TigerTeamTasks.TOOLS.contains(op))
			throw new IllegalArgumentException("Unknown task operation");
		Map<String, Object> input = new LinkedHashMap<>(args);
		if (!op.equals("listTasks") && !op.equals("getTask")) {
			awaitChangesAllowed();
			input.putIfAbsent("requestId", UUID.randomUUID().toString());
		}
		if (op.equals("reportTask")) {
			String claim = TigerTeamTasks.str(input, "claimId");
			String key = channel + "/" + actor + "/" + claim;
			AtomicLong seq = reportCounters.computeIfAbsent(key, k -> {
				var result = taskRpc("taskReportSequence", channel, actor, token,
						TigerTeamTasks.obj("taskId", input.get("taskId"), "claimId", claim));
				return new AtomicLong(TigerTeamTasks.number(result, "last"));
			});
			input.put("reportNumber", seq.incrementAndGet());
		}
		return taskRpc(op, channel, actor, token, input);
	}

	private Map<String, Object> taskRpc(
		String op, String channel, String actor, String token, Map<String, Object> input) {
		if (mode == ClusterMode.HUB)
			return store.taskHub().invoke(op, channel, actor, token, input);
		try {
			return callHubRpc(op,
					TigerTeamTasks.obj("channel", channel, "agentId", actor, "agentToken", token, "taskArgs", input),
					MAP_OBJ_TYPE, ignored -> store.taskHub().invoke(op, channel, actor, token, input));
		} catch (LegacyHubUnsupportedException old) {
			throw new IllegalArgumentException(
					"Tasks are not supported by the active Hub. Upgrade it before using task tools.", old);
		}
	}

	private void attachAgentToken(Map<String, Object> args, String channel, String agentId) {
		String tok = eventHub.knownReconnectToken(channel, agentId);
		if (tok != null && !tok.isBlank()) {
			args.put("agentToken", tok);
		}
	}

	private <T> T runIdempotentLocal(
		String requestId, String op, TypeReference<T> responseType, java.util.concurrent.Callable<Object> action) {
		try {
			Object out = store.executeIdempotentRpc(requestId, op, action);
			return mapper.convertValue(out, responseType);
		} catch (RuntimeException re) {
			throw re;
		} catch (Exception e) {
			throw new IllegalStateException(e.getMessage(), e);
		}
	}

	// ── Internal Discovery, OS File-Lock Election, Replication & Failover ──

	private record SpokeTransition(String leaderNodeId, String leaderUrl, boolean changedLeader,
			boolean requiresQuorumVote) {
		SpokeTransition(String leaderNodeId, String leaderUrl, boolean changedLeader) {
			this(leaderNodeId, leaderUrl, changedLeader, false);
		}
	}

	private int queryQuarkusBoundHttpPort() {
		if (testBoundHttpPortOverride > 0) {
			return testBoundHttpPortOverride;
		}
		try {
			if (quarkusHttpServer != null && quarkusHttpServer.isResolvable()) {
				int bound = quarkusHttpServer.get().getPort();
				if (bound > 0) {
					return bound;
				}
			}
		} catch (Exception ignored) {
		}
		return -1;
	}

	private void detectLocalAddresses() {
		int boundHttp = queryQuarkusBoundHttpPort();
		if (boundHttp > 0) {
			this.localHttpPort = boundHttp;
			this.localBaseUrl = "http://127.0.0.1:" + boundHttp;
		}
		// A listener for phones only cannot serve the cluster routes, so peers keep using loopback then.
		int localLanTlsPort = lanTlsServer == null || operatorOnly ? 0 : lanTlsServer.actualPort();
		if (localLanTlsPort > 0) {
			String configuredHost = config.lanAdvertiseHost().map(String::trim).filter(s -> !s.isEmpty()).orElse(null);
			TigerTeamMdnsService mdns = this.mdnsService;
			String lanHost = configuredHost != null ? configuredHost : testBoundHttpPortOverride > 0 ? "127.0.0.1"
					: mdns != null ? mdns.preferredLanHostAddress() : detectPreferredLanIpv4();
			LanListener listener = lanTlsServer;
			if (configuredHost == null && listener != null && !listener.serves(lanHost)) {
				// mDNS may prefer an address the listener does not bind, such as a link-local one.
				lanHost = listener.bestAdvertisable().orElse("127.0.0.1");
			}
			if (configuredHost != null && listener != null && !advertiseNotBoundWarned) {
				String address = advertisedLocal;
				if (address.isEmpty() || !listener.serves(address)) {
					// It may still be right, such as a name for a port forwarded to this machine, so it is kept.
					advertiseNotBoundWarned = true;
					LOG.warnf(
							"TIGERTEAM_LAN_ADVERTISE_HOST %s is not an address the TLS listener binds (%s). Peers "
									+ "reach this machine there only if something forwards it.",
							configuredHost, listener.describe());
				}
			}
			if (configuredHost == null && TigerTeamTlsAndAuth.isLoopbackHost(lanHost)) {
				LOG.warn(
						"LAN TLS cluster listener is active, but no RFC 1918 site-local or link-local IPv4 interface was found; "
								+ "advertising 127.0.0.1 (set TIGERTEAM_LAN_ADVERTISE_HOST=<ip-or-host> for Tailscale or overlay networks)");
			}
			// An IPv6 literal, configured or found, goes into the URL in brackets and without its scope.
			lan = new LanEndpoint(localLanTlsPort,
					"https://" + NetworkAddressFilter.urlHost(lanHost) + ":" + localLanTlsPort);
		} else {
			lan = new LanEndpoint(0, "");
		}
		if (mode == ClusterMode.HUB) {
			this.activeHubUrl = !lan.url().isEmpty() ? lan.url() : localBaseUrl;
		}
	}

	private volatile String lastLanHost = "";

	/** Adverts and the Hub address must not keep naming an interface that is gone. */
	private void followNetworkChange() {
		if (shuttingDown.get())
			return;
		if (operatorOnly && lanTlsServer == null)
			startOperatorTlsServer();
		checkLanPort();
		LanListener listener = lanTlsServer;
		if (listener == null && !withoutLanPort || !(operatorOnly || isLanModeEnabled()))
			return;
		if (listener != null) {
			String boundBefore = listener.describe();
			listener.follow(lanBindPlan());
			if (operatorOnly)
				return;
			if (!boundBefore.equals(listener.describe()))
				networkChanged();
		}
		var mdns = mdnsService;
		if (mdns != null) {
			if (mdns.refreshInterfaces())
				networkChanged();
			return;
		}
		String host = detectPreferredLanIpv4();
		if (host.equals(lastLanHost))
			return;
		lastLanHost = host;
		if (config.mdns().enabled())
			startMdnsInternal(config.mdns().group(), config.mdns().port(), true);
		networkChanged();
	}

	void networkChanged() {
		synchronized (electionLock) {
			if (shuttingDown.get())
				return;
			String before = lan.url();
			detectLocalAddresses();
			if (!before.equals(lan.url()))
				LOG.infof("The network changed. This node is now at %s", lan.url());
			// Other machines may be reachable now, and what was unreachable may work again.
			advertDelays.clear();
			lastUnreachableHubUrl = "";
			alone().restart();
			store.networkChanged();
			if (mode == ClusterMode.HUB) {
				store.upsertClusterVoter(store.storageInstanceId(), nodeId, advertisedClusterUrl(), reconcileSupport);
				writeHubLeaseFile();
				updateMdnsAdvertisement();
			} else
				advertiseVoter();
		}
	}

	private void startMdnsInternal(String group, int port, boolean includeLoopback) {
		try {
			TigerTeamMdnsService svc = new TigerTeamMdnsService(group, port, includeLoopback);
			svc.addPeerListener(this::onMdnsPeerEvent);
			svc.start();
			this.mdnsService = svc;
			detectLocalAddresses();
			advertiseVoter();
			LOG.infof("mDNS discovery listening on %s:%d (%s)", group, port, TigerTeamMdnsService.SERVICE_TYPE);
		} catch (IOException e) {
			LOG.warnf("Could not start mDNS on %s:%d (%s) — continuing with local hub.json discovery", group, port,
					e.getMessage());
		}
	}

	private void discoverOrElectHub(int waitWindowMs, boolean initialBoot) {
		prepareDiscovery(waitWindowMs, false);
		reloadReadiness();
		SpokeTransition transition;
		synchronized (electionLock) {
			transition = discoverOrElectHubLocked(initialBoot, false);
		}
		if (transition != null) {
			if (transition.requiresQuorumVote()) {
				attemptMultiStoreQuorumElection(initialBoot);
			} else if (transition.changedLeader()) {
				completeSpokeTransitionOutsideLock(transition.leaderNodeId(), transition.leaderUrl(), initialBoot);
			}
		}
	}

	/**
	 * Must be called while holding {@link #electionLock}. Never calls
	 * {@link #syncSnapshotFromActiveHub()} inside {@code electionLock}. The installer needs that
	 * lock.
	 */
	private SpokeTransition discoverOrElectHubLocked(boolean initialBoot, boolean freshAtBootStart) {
		if (shuttingDown.get()) {
			return null;
		}
		// 1. Explicit TIGERTEAM_HUB_URL / --hub override
		Optional<String> configuredUrl = config.hubUrl();
		if (configuredUrl.isPresent() && !configuredUrl.get().isBlank()) {
			String candidateUrl = stripTrailingSlash(configuredUrl.get().trim());
			if (!isOwnLocalUrl(candidateUrl)) {
				if (initialBoot) {
					HubCandidate verified = verifyConfiguredHubOnBoot(candidateUrl);
					if (verified == null)
						return null;
					return transitionToSpokeLocked(verified.health().nodeId(), verified.url(),
							verified.health().epoch(), verified.health().storageInstanceId());
				}
				HubHealth health = healthAsync(candidateUrl, 700).join();
				if (health != null && health.mode() == ClusterMode.SPOKE && health.activeHubUrl() != null
						&& !health.activeHubUrl().isBlank()) {
					String redirected = stripTrailingSlash(health.activeHubUrl().trim());
					HubHealth leaderHealth = healthAsync(redirected, 700).join();
					if (leaderHealth != null && leaderHealth.mode() == ClusterMode.HUB
							&& !nodeId.equals(leaderHealth.nodeId()) && isCompatibleCluster(leaderHealth.clusterId())
							&& followable(redirected, leaderHealth)) {
						return transitionToSpokeLocked(leaderHealth.nodeId(), redirected, leaderHealth.epoch(),
								leaderHealth.storageInstanceId());
					}
				} else if (health != null && health.mode() == ClusterMode.HUB && !nodeId.equals(health.nodeId())
						&& isCompatibleCluster(health.clusterId()) && followable(candidateUrl, health)) {
					return transitionToSpokeLocked(health.nodeId(), candidateUrl, health.epoch(),
							health.storageInstanceId());
				}
			}
		}

		// 2. Local hub.json rendezvous file in shared dataDir
		HubLeaseFile lease = readHubLeaseFile();
		if (lease != null && !nodeId.equals(lease.nodeId()) && isRemotePeerUrl(lease.url())) {
			if (!isLocalProtocolCompatibleWith(lease.protocolVersion(), lease.minProtocolVersion())) {
				LOG.warn(formatProtocolIncompatibilityMessage("local hub.json " + lease.nodeId(),
						lease.protocolVersion(), lease.minProtocolVersion()));
			} else {
				HubHealth health = healthAsync(lease.url(), 700).join();
				if (health != null && health.mode() == ClusterMode.HUB && !nodeId.equals(health.nodeId())
						&& isCompatibleCluster(health.clusterId()) && !isSameClusterStaleEpoch(health)
						&& isLocalProtocolCompatibleWith(health.protocolVersion(), health.minProtocolVersion())) {
					return transitionToSpokeLocked(health.nodeId(), lease.url(), health.epoch(),
							health.storageInstanceId());
				}
			}
		}

		// 2b. Known replicated cluster_voters peer endpoints (works even when multicast/mDNS is unavailable)
		HubCandidate voterHub = findBestReachableVoterHub(initialBoot ? null : activeHubUrl,
				initialBoot ? null : activeHubNodeId);
		if (voterHub != null) {
			return transitionToSpokeLocked(voterHub.health().nodeId(), voterHub.url(), voterHub.health().epoch(),
					voterHub.health().storageInstanceId());
		}

		// 3. mDNS LAN discovery query (_tigerteam-mcp._tcp.local.)
		TigerTeamMdnsService mdns = this.mdnsService;
		if (mdns != null) {
			// The solicited reply window and voter HTTP checks ran before electionLock.
			HubCandidate best = findBestReachableMdnsHub(mdns);
			if (best != null) {
				return transitionToSpokeLocked(best.health().nodeId(), best.url(), best.health().epoch(),
						best.health().storageInstanceId());
			}
		}

		if (withoutLanPort) {
			if (initialBoot)
				freshWithoutLanPort = freshAtBootStart;
			// The campaign only looks for a Hub then, and asks the process with the port for one.
			return new SpokeTransition(null, null, false, true);
		}

		// 4. Refuse promoting an unverified standby replica (both on initial boot of an interrupted or
		// unverified replica and during runtime failover); only genuinely fresh uninitialized stores may
		// bootstrap a brand-new standalone cluster without prior verified state.
		if (!canPromoteLocalStoreLocked(freshAtBootStart || freshWithoutLanPort)) {
			LOG.warnf(
					"Hub %s (%s) is unreachable, and local store does not hold a verified replica; "
							+ "staying in SPOKE mode rather than promoting an unverified replica.",
					activeHubNodeId, activeHubUrl);
			return null;
		}

		// 4b. Multi-store / multi-host quorum requirement: never promote unilaterally across separate SQLite stores!
		final List<ClusterVoter> knownVoters;
		try {
			knownVoters = store.listClusterVoters();
		} catch (RuntimeException e) {
			LOG.warn("Refusing Hub promotion: failed to read cluster_voters from local store", e);
			return null;
		}
		Set<String> distinctVoterStores = new LinkedHashSet<>();
		for (ClusterVoter v : knownVoters) {
			if (v != null && v.storageInstanceId() != null && !v.storageInstanceId().isBlank()) {
				distinctVoterStores.add(v.storageInstanceId());
			}
		}
		if (!distinctVoterStores.isEmpty() && !distinctVoterStores.contains(store.storageInstanceId())) {
			LOG.warn("This store is not in the voter set, refusing promotion");
			return null;
		}
		if (distinctVoterStores.size() >= 2) {
			return new SpokeTransition(null, null, false, true);
		}

		// 5. Same-machine mutual exclusion via OS kernel FileLock (<dataDir>/hub.lock):
		// If another local process started at the exact same instant and won hub.lock, wait for its hub.json
		// and attach as SPOKE rather than electing two local Hubs!
		if (!tryAcquireLocalHubFileLock()) {
			long waitDeadline = System.currentTimeMillis() + 3_500L;
			while (System.currentTimeMillis() < waitDeadline && !shuttingDown.get()) {
				HubLeaseFile contenderLease = readHubLeaseFile();
				if (contenderLease != null && !nodeId.equals(contenderLease.nodeId())
						&& isRemotePeerUrl(contenderLease.url())) {
					HubHealth contenderHealth = healthAsync(contenderLease.url(), 700).join();
					if (contenderHealth != null && contenderHealth.mode() == ClusterMode.HUB
							&& !nodeId.equals(contenderHealth.nodeId())
							&& isCompatibleCluster(contenderHealth.clusterId())
							&& !isSameClusterStaleEpoch(contenderHealth)) {
						return transitionToSpokeLocked(contenderHealth.nodeId(), contenderLease.url(),
								contenderHealth.epoch(), contenderHealth.storageInstanceId());
					}
				}
				if (tryAcquireLocalHubFileLock()) {
					break;
				}
				try {
					Thread.sleep(40);
				} catch (InterruptedException ie) {
					Thread.currentThread().interrupt();
					break;
				}
			}
			if (!holdsLocalHubFileLock()) {
				HubLeaseFile finalLease = readHubLeaseFile();
				if (finalLease != null && !nodeId.equals(finalLease.nodeId()) && isRemotePeerUrl(finalLease.url())) {
					HubHealth h = healthAsync(finalLease.url(), 700).join();
					if (h != null && h.mode() == ClusterMode.HUB && isCompatibleCluster(h.clusterId())
							&& !isSameClusterStaleEpoch(h)) {
						return transitionToSpokeLocked(h.nodeId(), finalLease.url(), h.epoch(), h.storageInstanceId());
					}
				}
				throw new IllegalStateException("Another local tigerteam-mcp process holds hub.lock in "
						+ store.dataDirPath() + " without publishing a reachable hub.json");
			}
		}

		long floorEpoch = (mode == ClusterMode.SPOKE) ? (epoch + 1L) : epoch;
		if (lease != null) {
			floorEpoch = Math.max(floorEpoch, lease.epoch() + 1L);
		}
		try {
			startOwnTermLocked(floorEpoch);
		} catch (IllegalStateException e) {
			if (initialBoot)
				throw e;
			LOG.errorf("This node does not serve as Hub. %s", e.getMessage());
		}
		return null;
	}

	private HubCandidate verifyConfiguredHubOnBoot(String configuredUrl) {
		final HubHealth health;
		try {
			health = probeHubHealthStrict(configuredUrl);
		} catch (Exception e) {
			LOG.errorf("Configured TIGERTEAM_HUB_URL '%s' failed startup verification: %s", configuredUrl,
					e.getMessage());
			throw new IllegalStateException("Configured TIGERTEAM_HUB_URL '" + configuredUrl
					+ "' failed startup verification: " + e.getMessage(), e);
		}
		String targetUrl = configuredUrl;
		HubHealth targetHealth = health;
		if (health.mode() == ClusterMode.SPOKE) {
			if (health.activeHubUrl() == null || health.activeHubUrl().isBlank()) {
				LOG.errorf("Configured TIGERTEAM_HUB_URL '%s' is a SPOKE with no active HUB URL", configuredUrl);
				throw new IllegalStateException(
						"Configured TIGERTEAM_HUB_URL '" + configuredUrl + "' points to a SPOKE with no active HUB");
			}
			targetUrl = stripTrailingSlash(health.activeHubUrl().trim());
			try {
				targetHealth = probeHubHealthStrict(targetUrl);
			} catch (Exception e) {
				LOG.errorf("Redirected active Hub '%s' (from '%s') failed verification: %s", targetUrl, configuredUrl,
						e.getMessage());
				throw new IllegalStateException(
						"Redirected active Hub '" + targetUrl + "' failed verification: " + e.getMessage(), e);
			}
		}
		if (targetHealth.mode() != ClusterMode.HUB) {
			throw new IllegalStateException("Configured TIGERTEAM_HUB_URL '" + targetUrl
					+ "' is not an active HUB (mode=" + targetHealth.mode() + ")");
		}
		if (!isCompatibleCluster(targetHealth.clusterId())) {
			LOG.errorf(
					"Configured TIGERTEAM_HUB_URL '%s' has clusterId=%s incompatible with non-empty local clusterId=%s",
					targetUrl, targetHealth.clusterId(), store.clusterId());
			throw new IllegalStateException(
					"Configured TIGERTEAM_HUB_URL '" + targetUrl + "' belongs to clusterId=" + targetHealth.clusterId()
							+ ", refusing to overwrite non-empty local database (clusterId=" + store.clusterId() + ")");
		}
		if (cannotReplaceLocalRows(targetHealth)) {
			if (join(targetUrl, targetHealth))
				return null;
			throw new IllegalStateException("Configured TIGERTEAM_HUB_URL '" + targetUrl + "' reports stale epoch="
					+ targetHealth.epoch() + " below local observed leader epoch=" + store.lastObservedLeaderEpoch());
		}
		return new HubCandidate(targetUrl, targetHealth);
	}

	private boolean canPromoteLocalStoreLocked(boolean freshAtBootStart) {
		if (verifiedReplicaReady && store.globalLastEventSeq() >= verifiedLocalSeq) {
			return true;
		}
		// Local channel writes during discovery need not invalidate a fresh bootstrap.
		// Recheck all replication metadata, including pending imports and votes.
		return freshAtBootStart && store.readPersistedReplicaState().hasNoReplicationHistory();
	}

	private boolean isOwnLocalUrl(String candidateUrl) {
		return candidateUrl.equalsIgnoreCase(localBaseUrl)
				|| (!lan.url().isEmpty() && candidateUrl.equalsIgnoreCase(lan.url()));
	}

	private boolean isRemotePeerUrl(String rawUrl) {
		if (rawUrl == null || rawUrl.isBlank()) {
			return false;
		}
		return !isOwnLocalUrl(stripTrailingSlash(rawUrl.trim()));
	}

	/**
	 * Whether any process serves as Hub from this directory or is just being elected. A promotion
	 * takes this lock before its first write. A caller that holds the SQLite writer lock therefore
	 * finishes before a promotion that it does not see here yet.
	 */
	static boolean localHubActive(Path dataDir) {
		Path path = dataDir.resolve("hub.lock").toAbsolutePath().normalize();
		synchronized (JVM_HUB_LOCK_OWNERS) {
			// On POSIX, closing a second descriptor would release the lock of a Hub in this JVM.
			if (JVM_HUB_LOCK_OWNERS.putIfAbsent(path, "probe") != null)
				return true;
			try {
				if (!Files.exists(path))
					return false;
				// Shared, so that two processes asking at once do not take each other for a Hub.
				try (var file = FileChannel.open(path, StandardOpenOption.READ);
						var free = file.tryLock(0, Long.MAX_VALUE, true)) {
					return free == null;
				}
			} catch (OverlappingFileLockException | IOException unknown) {
				return true;
			} finally {
				JVM_HUB_LOCK_OWNERS.remove(path, "probe");
			}
		}
	}

	private IOException localHubOwnsRows() {
		synchronized (electionLock) {
			if (mode == ClusterMode.SPOKE)
				verifiedReplicaReady = replicaFresh = false;
		}
		return new IOException("Another process serves as Hub from this data directory, so its data was not replaced. "
				+ "Follow that Hub, or give this process a data directory of its own.");
	}

	private boolean holdsLocalHubFileLock() {
		return hubFileLock != null && hubFileLock.isValid();
	}

	boolean tryAcquireLocalHubFileLock() {
		// localHubActive holds the lock for an instant when it asks. Only a Hub holds it for longer.
		for (int attempt = 0; attempt < 5; attempt++) {
			if (tryAcquireLocalHubFileLockOnce())
				return true;
			java.util.concurrent.locks.LockSupport.parkNanos(TimeUnit.MILLISECONDS.toNanos(10));
		}
		return false;
	}

	private boolean tryAcquireLocalHubFileLockOnce() {
		if (holdsLocalHubFileLock()) {
			return true;
		}
		Path lockPath = store.dataDirPath().resolve("hub.lock").toAbsolutePath().normalize();
		String existingJvmOwner = JVM_HUB_LOCK_OWNERS.putIfAbsent(lockPath, nodeId);
		if (existingJvmOwner != null && !nodeId.equals(existingJvmOwner)) {
			return false;
		}
		try {
			Files.createDirectories(lockPath.getParent());
			FileChannel ch = FileChannel.open(lockPath, StandardOpenOption.CREATE, StandardOpenOption.WRITE);
			FileLock fl = ch.tryLock();
			if (fl == null) {
				ch.close();
				JVM_HUB_LOCK_OWNERS.remove(lockPath, nodeId);
				return false;
			}
			this.hubLockChannel = ch;
			this.hubFileLock = fl;
			return true;
		} catch (OverlappingFileLockException | IOException e) {
			JVM_HUB_LOCK_OWNERS.remove(lockPath, nodeId);
			return false;
		}
	}

	private void releaseLocalHubFileLock() {
		Path lockPath = store.dataDirPath() != null
				? store.dataDirPath().resolve("hub.lock").toAbsolutePath().normalize() : null;
		FileLock fl = this.hubFileLock;
		this.hubFileLock = null;
		if (fl != null) {
			try {
				if (fl.isValid()) {
					fl.release();
				}
			} catch (IOException ignored) {
			}
		}
		FileChannel ch = this.hubLockChannel;
		this.hubLockChannel = null;
		if (ch != null) {
			try {
				ch.close();
			} catch (IOException ignored) {
			}
		}
		if (lockPath != null) {
			JVM_HUB_LOCK_OWNERS.remove(lockPath, nodeId);
		}
	}

	private record HubCandidate(String url, HubHealth health) {
	}

	private HubCandidate findBestReachableMdnsHub(TigerTeamMdnsService mdns) {
		HubCandidate best = null;
		for (DiscoveredPeer peer : mdns.discoveredPeers()) {
			if (peer.goodbye() || nodeId.equals(peer.nodeId())) {
				continue;
			}
			if (!isLocalProtocolCompatibleWith(peer.protocolVersion(), peer.minProtocolVersion())) {
				LOG.warn(formatProtocolIncompatibilityMessage("mDNS Hub " + peer.nodeId() + " (" + peer.baseUrl() + ")",
						peer.protocolVersion(), peer.minProtocolVersion()));
				continue;
			}
			HubCandidate reachable = probePeerCandidates(mdns, peer);
			if (reachable == null) {
				continue;
			}
			HubHealth h = reachable.health();
			if (!isLocalProtocolCompatibleWith(h.protocolVersion(), h.minProtocolVersion())) {
				LOG.warn(formatProtocolIncompatibilityMessage("Hub " + h.nodeId() + " (" + reachable.url() + ")",
						h.protocolVersion(), h.minProtocolVersion()));
				continue;
			}
			if (!isCompatibleCluster(h.clusterId())) {
				LOG.warnf("Ignoring discovered Hub %s (%s) with incompatible clusterId=%s (local clusterId=%s)",
						h.nodeId(), reachable.url(), h.clusterId(), store.clusterId());
				continue;
			}
			if (!followable(reachable.url(), h)) {
				LOG.debugf("Ignoring discovered same-cluster Hub %s (%s) with stale epoch=%d (localObservedLeader=%d)",
						h.nodeId(), reachable.url(), h.epoch(), store.lastObservedLeaderEpoch());
				continue;
			}
			if (best == null || leadsBetter(h, best.health())) {
				best = reachable;
			}
		}
		return best;
	}

	private record AdvertKey(String node, String url) {
	}

	private record ProbeDelay(long after, long delay) {
	}

	private final Map<String, CompletableFuture<HubCandidate>> probingNodes = new ConcurrentHashMap<>();
	private final Map<AdvertKey, ProbeDelay> advertDelays = new ConcurrentHashMap<>();

	private HubCandidate probePeerCandidates(TigerTeamMdnsService mdns, DiscoveredPeer peer) {
		// An event listener and boot discovery may both be waiting on this advert.
		var probe = probingNodes.computeIfAbsent(peer.nodeId(),
				id -> CompletableFuture.supplyAsync(() -> probeAdvert(mdns, peer), probes()));
		try {
			return probe.join();
		} finally {
			probingNodes.remove(peer.nodeId(), probe);
		}
	}

	private HubCandidate probeAdvert(TigerTeamMdnsService mdns, DiscoveredPeer peer) {
		List<String> urls = mdns != null ? mdns.candidateUrlsFor(peer) : List.of(peer.baseUrl());
		for (String url : urls) {
			AdvertKey key = new AdvertKey(peer.nodeId(), url);
			long now = System.currentTimeMillis();
			ProbeDelay previous = advertDelays.get(key);
			if (previous != null && now < previous.after())
				continue;
			HubHealth h = healthAsync(url, 700).join();
			if (h != null && h.mode() == ClusterMode.HUB && peer.nodeId().equals(h.nodeId())
					&& !nodeId.equals(h.nodeId())) {
				advertDelays.remove(key);
				return new HubCandidate(url, h);
			}
			long delay = previous == null ? 5000 : Math.min(60000, previous.delay() * 2);
			if (advertDelays.size() > 512)
				advertDelays.entrySet().removeIf(e -> now - e.getValue().after() > 60000L);
			advertDelays.put(key, new ProbeDelay(System.currentTimeMillis() + delay, delay));
		}
		return null;
	}

	private boolean isCompatibleCluster(String remoteClusterId) {
		return store.acceptsCluster(remoteClusterId);
	}

	/**
	 * Whether this store must not import from a Hub: its epoch is lower than one seen before, or
	 * two Hubs used the same epoch and the local rows came from the other one.
	 */
	private boolean cannotReplaceLocalRows(HubHealth h) {
		if (isSameClusterStaleEpoch(h))
			return true;
		if (!merge().handles(h) || !store.clusterId().equals(h.clusterId()))
			return false;
		String source = store.replicaHead().source();
		return source.startsWith(h.epoch() + ":")
				&& !source.equals(ClusterHistory.source(h.storageInstanceId(), h.epoch()));
	}

	/** If a Hub cannot be followed because of the local history, this starts a round with it. */
	private boolean followable(String url, HubHealth h) {
		if (!cannotReplaceLocalRows(h))
			return true;
		join(url, h);
		return false;
	}

	/** Lets a round decide between this store and a Hub. False if the Hub is too old for one. */
	private boolean join(String url, HubHealth h) {
		if (!merge().handles(h) || !store.clusterId().equals(h.clusterId()))
			return false;
		joinOfferedNanos = System.nanoTime();
		if (mode == ClusterMode.SPOKE)
			alone().hubAnswered(h);
		// Without the port nobody could call this process during the round. The one that has it meets the Hub.
		background(withoutLanPort ? this::askPortHolder : () -> merge().meet(url, h));
		return true;
	}

	/**
	 * A Spoke leaves its Hub only when that one is gone, gave up its role, or agreed to this
	 * leader. A higher epoch is not enough: that Hub may have been alone. The own Hub gets its
	 * address and decides.
	 */
	private void considerHub(String url, HubHealth h) {
		String own = activeHubUrl;
		long term = activeHubEpoch;
		if (mode != ClusterMode.SPOKE || nodeId.equals(h.nodeId()))
			return;
		HubHealth current = isRemotePeerUrl(own) && !recentlyUnreachable(own) ? health(own, 700) : null;
		if (current != null && current.mode() == ClusterMode.HUB && isCompatibleCluster(current.clusterId())) {
			if (reconcileSupport != null && current.reconcile() != null) {
				if (!current.nodeId().equals(h.nodeId()))
					tellOwnHub(own, url);
				return;
			}
			if (h.epoch() <= term)
				return;
		}
		if (followable(url, h))
			becomeSpoke(h.nodeId(), url, h.epoch(), h.storageInstanceId());
	}

	private void tellOwnHub(String own, String found) {
		long now = System.nanoTime();
		hintsSent.values().removeIf(at -> now - at > TimeUnit.SECONDS.toNanos(10));
		if (hintsSent.putIfAbsent(found, now) == null)
			reconcile(own, new ReconcileRequest(store.clusterId(), ClusterMerge.HINT, null, null, false, found), 1500);
	}

	// ── For ClusterMerge ───────────────────────────────────────────────────

	Integer reconcileSupport() {
		return reconcileSupport;
	}

	boolean serving() {
		return mode == ClusterMode.HUB;
	}

	boolean stopping() {
		return shuttingDown.get();
	}

	void background(Runnable task) {
		try {
			probes().execute(() -> {
				try {
					task.run();
				} catch (RuntimeException e) {
					if (!shuttingDown.get())
						LOG.warn("A cluster task failed", e);
				}
			});
		} catch (java.util.concurrent.RejectedExecutionException stopping) {
			LOG.debug("Stopping, a cluster task was skipped");
		}
	}

	<T> CompletableFuture<T> later(Supplier<T> task) {
		return CompletableFuture.supplyAsync(task, probes());
	}

	HubHealth health(String url, long millis) {
		return healthAsync(url, millis).join();
	}

	List<HubHealth> healths(List<String> urls) {
		return healths(urls, 500);
	}

	List<HubHealth> healths(List<String> urls, long millis) {
		var calls = urls.stream().map(url -> healthAsync(url, millis)).toList();
		return calls.stream().map(CompletableFuture::join).filter(Objects::nonNull).toList();
	}

	/** The votes that arrive within this time. */
	List<VoteResponse> votes(List<ClusterVoter> peers, VoteRequest ballot, long millis) {
		var calls = peers.stream().map(peer -> later(() -> requestVote(peer, ballot, millis))
				.completeOnTimeout(null, millis, TimeUnit.MILLISECONDS).exceptionally(e -> null)).toList();
		return calls.stream().map(CompletableFuture::join).filter(Objects::nonNull).toList();
	}

	// ── The way to the voters ──────────────────────────────────────────────

	private volatile Predicate<String> otherMachineForTest;
	private final Reachability reachability = new Reachability(new Reachability.Node() {
		@Override
		public boolean serving() {
			return TigerTeamClusterService.this.serving();
		}

		@Override
		public long epoch() {
			return epoch;
		}

		@Override
		public List<TigerTeamModel.VoterInfo> voters() {
			return store.voterList(System.currentTimeMillis());
		}

		@Override
		public CompletableFuture<HubHealth> healthAsync(String url, long millis) {
			return TigerTeamClusterService.this.healthAsync(url, millis);
		}

		@Override
		public boolean otherMachine(String url) {
			var forTest = otherMachineForTest;
			if (forTest != null)
				return forTest.test(url);
			String host = hostOf(url);
			return !host.isEmpty() && !host.equals(hostOf(advertisedClusterUrl()))
					&& !TigerTeamTlsAndAuth.isLoopbackHost(host);
		}

		@Override
		public Set<String> reverseVoters() {
			return votersWithStream().keySet();
		}
	});

	Reachability reachability() {
		return reachability;
	}

	/** All test nodes have the same address. */
	void setOtherMachineForTest(Predicate<String> other) {
		otherMachineForTest = other;
	}

	private static String hostOf(String url) {
		try {
			String host = url == null ? null : URI.create(url).getHost();
			return host == null ? "" : host.toLowerCase(Locale.ROOT);
		} catch (IllegalArgumentException damaged) {
			return "";
		}
	}

	// ── Votes over the stream of the voter ─────────────────────────────────

	private final ReverseVotes reverseVotes = new ReverseVotes();
	private volatile boolean reverseVotesForTest = true;

	/**
	 * Without this, the node acts like one of the same version whose stream lacks the capability.
	 */
	void setReverseVotesForTest(boolean offered) {
		reverseVotesForTest = offered;
	}

	private boolean votesInReverse() {
		Integer support = reconcileSupport;
		return support != null && support >= ClusterMerge.SINGLE_PORT;
	}

	ReverseVotes reverseVotes() {
		return reverseVotes;
	}

	/**
	 * The voters that can answer over their stream. Only a Hub with a live majority asks this way,
	 * because the other rounds need every store in reach of both sides.
	 */
	Map<String, ClusterVoter> reverseVoters(String except) {
		if (reverseVotes.stores().isEmpty() || mode != ClusterMode.HUB
				|| !store.hasLiveVoterMajority(System.currentTimeMillis()))
			return Map.of();
		var found = votersWithStream();
		found.remove(except);
		return found;
	}

	private Map<String, ClusterVoter> votersWithStream() {
		Map<String, ClusterVoter> found = new LinkedHashMap<>();
		var open = votesInReverse() ? reverseVotes.stores() : Set.<String> of();
		for (ClusterVoter v : open.isEmpty() ? List.<ClusterVoter> of() : store.listClusterVoters()) {
			String id = v.storageInstanceId();
			if (open.contains(id) && !id.equals(store.storageInstanceId()) && v.reconcile() != null
					&& v.reconcile() >= ClusterMerge.SINGLE_PORT)
				found.put(id, v);
		}
		return found;
	}

	private TigerTeamModel.BallotReply ballot(BallotRequest request) {
		if (request == null || request.step() == null || request.storageId() == null)
			throw new IllegalArgumentException("A step and a storage ID are required");
		return switch (request.step()) {
		case ReverseVotes.FETCH -> {
			long term = epoch;
			yield new TigerTeamModel.BallotReply(true, reverseVotes.workFor(request.storageId()),
					merge().startedBy(term) == null ? null : announcement(term));
		}
		case ReverseVotes.REPLY ->
			new TigerTeamModel.BallotReply(reverseVotes.accept(request, store.clusterId()), null, null);
		default -> throw new IllegalArgumentException("Unknown step " + request.step());
		};
	}

	/** This node as a voter that its Hub cannot call. */
	private final ReverseVotes.Voter reverseVoter = new ReverseVotes.Voter() {
		@Override
		public String nodeId() {
			return TigerTeamClusterService.this.nodeId();
		}

		@Override
		public HubHealth health() {
			return readLocalHealth();
		}

		@Override
		public VoteResponse vote(VoteRequest ballot) {
			var pending = new AtomicBoolean(true);
			incomingVotes.incrementAndGet();
			try {
				return handleVoteRequest(ballot, false, -1);
			} finally {
				finishIncomingVote(pending);
			}
		}

		@Override
		public TigerTeamModel.BallotReply call(String hubUrl, BallotRequest request) {
			try {
				var response = sendClusterRequest(hubUrl, "POST", ReverseVotes.PATH, mapper.writeValueAsBytes(request),
						Duration.ofMillis(1000), HttpResponse.BodyHandlers.ofString(), null, 0L,
						Map.of("Content-Type", "application/json"));
				if (response.statusCode() == 200)
					return mapper.readValue(response.body(), TigerTeamModel.BallotReply.class);
				LOG.debugf("%s at %s got HTTP %d", request.step(), hubUrl, response.statusCode());
			} catch (InterruptedException e) {
				Thread.currentThread().interrupt();
			} catch (Exception e) {
				LOG.debugf("%s at %s failed: %s", request.step(), hubUrl, e.toString());
			}
			return null;
		}

		@Override
		public void announced(LeaderAnnouncement announcement) {
			// The Hub sends it with every answer. Only a new epoch is news.
			if (mode == ClusterMode.SPOKE && announcement.leaderEpoch() > activeHubEpoch)
				handleLeaderAnnouncement(announcement);
		}

		@Override
		public void background(Runnable task) {
			TigerTeamClusterService.this.background(task);
		}
	};

	/** The stream tells the Hub which store reads it, and that this store can vote over it. */
	private String streamPath() {
		return !votesInReverse() || !reverseVotesForTest ? "/api/cluster/stream"
				: "/api/cluster/stream?storage=" + URLEncoder.encode(store.storageInstanceId(), StandardCharsets.UTF_8)
						+ "&node=" + URLEncoder.encode(nodeId, StandardCharsets.UTF_8) + "&caps="
						+ ReverseVotes.CAPABILITY;
	}

	/**
	 * Like {@link #reconcile}, but it never waits longer, also if the connection has to be checked
	 * first.
	 */
	ReconcileReply reconcileWithin(String url, ReconcileRequest request, long millis) {
		return later(() -> reconcile(url, request, millis)).completeOnTimeout(
				new ReconcileReply(false, url + " did not answer " + request.step() + " in time", null, null), millis,
				TimeUnit.MILLISECONDS).join();
	}

	/** Never null. If the other store cannot be reached, the reason says so. */
	ReconcileReply reconcile(String url, ReconcileRequest request, long millis) {
		String problem;
		try {
			var response = sendClusterRequest(url, "POST", ClusterMerge.PATH, mapper.writeValueAsBytes(request),
					Duration.ofMillis(millis), HttpResponse.BodyHandlers.ofString(), null, 0L,
					Map.of("Content-Type", "application/json"));
			if (response.statusCode() == 200)
				return mapper.readValue(response.body(), ReconcileReply.class);
			problem = "HTTP " + response.statusCode();
		} catch (InterruptedException e) {
			Thread.currentThread().interrupt();
			problem = "interrupted";
		} catch (Exception e) {
			problem = e.toString();
		}
		LOG.debugf("%s at %s failed: %s", request.step(), url, problem);
		return new ReconcileReply(false, url + " did not answer " + request.step() + " (" + problem + ")", null, null);
	}

	/** Every other store of this cluster that answers now and is no Hub. */
	List<ClusterMerge.Near> near(String except) {
		Map<String, CompletableFuture<HubHealth>> calls = new LinkedHashMap<>();
		for (ClusterVoter v : store.listClusterVoters())
			if (!v.storageInstanceId().equals(except) && isRemotePeerUrl(v.clusterUrl()))
				calls.computeIfAbsent(stripTrailingSlash(v.clusterUrl()), url -> healthAsync(url, 700));
		var mdns = mdnsService;
		if (mdns != null)
			for (var hint : mdns.discoveredVoters())
				if (!hint.storageInstanceId().equals(except) && isRemotePeerUrl(hint.baseUrl()))
					calls.computeIfAbsent(stripTrailingSlash(hint.baseUrl()), url -> healthAsync(url, 700));
		Map<String, ClusterMerge.Near> found = new LinkedHashMap<>();
		int port = sharedLanPort();
		String preferred = ":" + (port > 0 ? port : defaultLanPort);
		calls.forEach((url, call) -> {
			HubHealth h = call.join();
			String id = h == null ? null : h.storageInstanceId();
			if (id != null && !id.isBlank() && !id.equals(except) && !id.equals(store.storageInstanceId())
					&& h.mode() != ClusterMode.HUB && store.clusterId().equals(h.clusterId()))
				// Of several addresses, the one that a firewall most likely allows.
				found.merge(id,
						new ClusterMerge.Near(new ClusterVoter(id, h.nodeId(), url, null,
								h.reconcile() == null ? null : h.reconcile().version()), h),
						(first, other) -> !first.voter().clusterUrl().endsWith(preferred) && url.endsWith(preferred)
								? other : first);
		});
		return List.copyOf(found.values());
	}

	void heardOfHub(String url) {
		if (url == null || !isRemotePeerUrl(url) || mode != ClusterMode.HUB)
			return;
		background(() -> {
			HubHealth h = health(url, 1200);
			if (h != null && h.mode() == ClusterMode.HUB && mode == ClusterMode.HUB && !nodeId.equals(h.nodeId())
					&& isCompatibleCluster(h.clusterId()) && !join(stripTrailingSlash(url), h))
				meetOlder(url, h);
		});
	}

	/** A store told what it holds, because this one may not be able to ask it. */
	void contacted(HistorySide peer, boolean needed) {
		if (mode == ClusterMode.HUB)
			return;
		if (needed)
			alone().demand();
		background(() -> {
			String url = stripTrailingSlash(peer.url());
			HubHealth h = isRemotePeerUrl(url) ? health(url, 1200) : null;
			if (h == null || !peer.storageId().equals(h.storageInstanceId())) {
				alone().unreachable(peer.storageId(), peer.nodeId(), peer.url(), peer);
				return;
			}
			alone().reached(peer.storageId());
			if (h.mode() == ClusterMode.HUB && isCompatibleCluster(h.clusterId()))
				considerHub(url, h);
		});
	}

	HistorySide historyAgainst(HistorySide other) {
		return merge().side(other, List.of());
	}

	String leaderNode() {
		return activeHubNodeId;
	}

	boolean hasLocalSessions() {
		return !eventHub.activeLocalSessions().isEmpty();
	}

	private volatile long silentAdvertMs;

	/** Whether a known store is on the network that does not answer. */
	boolean silentStoreHeardSince(long ms) {
		if (silentAdvertMs > ms)
			return true;
		var mdns = mdnsService;
		if (mdns == null)
			return false;
		var known = store.listClusterVoters().stream().map(ClusterVoter::storageInstanceId).collect(Collectors.toSet());
		return mdns.discoveredVoters().stream()
				.anyMatch(v -> known.contains(v.storageInstanceId())
						&& !previousReachable.contains(v.storageInstanceId())
						&& v.expiresAt().toEpochMilli() - 1000L * TigerTeamMdnsService.DEFAULT_TTL_SECONDS > ms);
	}

	/**
	 * Asks all stores that answer for their votes. {@link WorkingAlone} gets the reason if it
	 * fails.
	 *
	 * @return false if another vote on this machine had the turn
	 */
	boolean serveAlone() {
		return campaign(awaitingFirstLeader, true);
	}

	void awaitRunningVote() {
		var running = campaignRunning.get();
		if (running == null)
			return;
		try {
			running.get(6, TimeUnit.SECONDS);
		} catch (InterruptedException e) {
			Thread.currentThread().interrupt();
		} catch (java.util.concurrent.ExecutionException | java.util.concurrent.TimeoutException e) {
			LOG.debugf("Wait for a running vote ended: %s", e.toString());
		}
	}

	/**
	 * Gives this store's own vote to an epoch. It keeps its role and its serving epoch. Only a
	 * Spoke needs the lock for it. As long as it holds the lock, it cannot import.
	 */
	boolean reserveEpoch(long target) {
		reloadReadiness();
		synchronized (electionLock) {
			if (shuttingDown.get() || withoutLanPort || store.currentPersistedEpoch() >= target)
				return false;
			boolean held = holdsLocalHubFileLock(), reserved = false;
			if (mode == ClusterMode.HUB ? !held : !canPromoteLocalStoreLocked(false) || !tryAcquireLocalHubFileLock())
				return false;
			try {
				reserved = store.tryCastPersistedVote(target, nodeId, null);
				lockForRound = reserved && !held;
				return reserved;
			} finally {
				if (!reserved && !held)
					releaseLocalHubFileLock();
			}
		}
	}

	void reservationFailed() {
		synchronized (electionLock) {
			if (lockForRound && mode != ClusterMode.HUB)
				releaseLocalHubFileLock();
			lockForRound = false;
		}
	}

	/**
	 * Serves from now on in the epoch that the votes agreed to. Returns the reason if it cannot.
	 *
	 * @param voterGeneration
	 *            of the voters that the votes were counted for
	 * @param deadline
	 *            the {@link System#nanoTime()} until which the other side holds changes back
	 */
	String commitRound(
		long target, long voterGeneration, long deadline, Set<String> granted,
		Map<String, TigerTeamModel.TaskStamp> tasks, int participants, Runnable committed) {
		synchronized (electionLock) {
			var state = store.readPersistedReplicaState();
			if (shuttingDown.get() || !holdsLocalHubFileLock())
				return "this process does not own its data directory any more";
			if (store.currentPersistedEpoch() != target || state.votedForEpoch() != target
					|| !nodeId.equals(state.votedForNodeId()))
				return ClusterMerge.LATER;
			try {
				// A Hub goes on serving. A Spoke has no tasks of its own to end.
				store.raiseHubEpoch(target, nodeId, voterGeneration, deadline,
						mode == ClusterMode.HUB ? () -> store.taskHub().begin(target, tasks, participants) : () -> {
						});
			} catch (IllegalStateException e) {
				return e.getMessage();
			}
			if (mode != ClusterMode.HUB) {
				// It finds the term that has just begun.
				try {
					promoteSelfToHubLocked(target, granted, tasks, participants);
				} catch (IllegalStateException e) {
					LOG.errorf("This node does not serve as Hub. %s", e.getMessage());
					return e.getMessage();
				}
				lockForRound = false;
				committed.run();
				return null;
			}
			// This Hub already serves, and its new epoch is saved. Nothing after this can take the round back.
			epoch = target;
			activeHubEpoch = target;
			committed.run();
			resetStreamVersions();
			unfinishedTakeover = () -> takeOver(store.taskHub()::finish);
			finishTakeoverLocked();
			writeHubLeaseFile();
			updateMdnsAdvertisement();
			return null;
		}
	}

	private LeaderAnnouncement announcement(long term) {
		return new LeaderAnnouncement(store.clusterId(), nodeId, store.storageInstanceId(), advertisedClusterUrl(),
				term);
	}

	void announce(List<ClusterVoter> peers, long term) {
		LeaderAnnouncement announcement = announcement(term);
		for (ClusterVoter peer : peers)
			background(() -> {
				try {
					sendClusterRequest(peer.clusterUrl(), "POST", "/api/cluster/announce-leader",
							mapper.writeValueAsBytes(announcement), Duration.ofMillis(1500),
							HttpResponse.BodyHandlers.discarding(), null, 0L,
							Map.of("Content-Type", "application/json"));
				} catch (Exception e) {
					LOG.debugf("Announcement to %s failed: %s", peer.nodeId(), e.toString());
				}
			});
	}

	/** Its advert has no signature and names no cluster. So it only counts if its name is known. */
	private void heardSilentHub(DiscoveredPeer peer) {
		var voter = store.listClusterVoters().stream().filter(v -> peer.nodeId().equals(v.nodeId())).findFirst();
		if (mode == ClusterMode.SPOKE) {
			if (voter.isPresent())
				silentAdvertMs = System.currentTimeMillis();
		} else if (peer.protocolVersion() == 1 && reconcileSupport != null && (voter.isPresent() || store
				.listNodes(System.currentTimeMillis()).stream().anyMatch(n -> peer.nodeId().equals(n.nodeId()))))
			merge().heardOldest(voter.map(ClusterVoter::storageInstanceId).orElse(peer.nodeId()), peer.nodeId(),
					peer.baseUrl(), peer.epoch());
	}

	/**
	 * The other side proved the new epoch. From here on, this process sends changes there.
	 *
	 * @param take
	 *            whether the consent still counts. The proof took some time, and another round can
	 *            have begun. After a yes, no other round begins before {@code attached} has run.
	 * @return the reason if this process did not follow, or null
	 */
	String followRound(HubHealth leader, String url, BooleanSupplier take, Runnable attached) {
		SpokeTransition transition;
		synchronized (electionLock) {
			// Votes also need this lock.
			var state = store.readPersistedReplicaState();
			if (!state.readSucceeded())
				return ClusterMerge.UNREADABLE;
			if (state.floor() > leader.epoch())
				return ClusterMerge.LATER;
			// This has to be the last check.
			if (shuttingDown.get() || !take.getAsBoolean())
				return ClusterMerge.BUSY;
			transition = transitionToSpokeLocked(leader.nodeId(), url, leader.epoch(), leader.storageInstanceId());
		}
		attached.run();
		if (transition.changedLeader())
			completeSpokeTransitionOutsideLock(transition.leaderNodeId(), transition.leaderUrl(), false);
		return null;
	}

	/** Two Hubs meet, and the other one runs an older version. */
	private void meetOlder(String url, HubHealth h) {
		if (mode != ClusterMode.HUB)
			return;
		if (reconcileSupport != null)
			merge().meetOlder(url, h);
		else if (outranked(h.epoch(), h.globalLastSeq(), h.nodeId()))
			followOlder(url, h);
	}

	long epoch() {
		return epoch;
	}

	/** The rule of older versions: the higher epoch, then the longer log, then the smaller name. */
	boolean outranked(long otherEpoch, long otherSeq, String otherNode) {
		return outranks(otherEpoch, otherSeq, otherNode, epoch, store.globalLastEventSeq(), nodeId);
	}

	void followOlder(String url, HubHealth h) {
		LOG.infof("Stepping down from HUB to SPOKE: peer %s (%s) outranks us (epoch %d vs %d)", h.nodeId(), url,
				h.epoch(), this.epoch);
		becomeSpoke(h.nodeId(), url, h.epoch(), h.storageInstanceId());
	}

	/** Null if that Hub does not say. */
	Boolean majorityOf(String url) {
		ClusterStatus status = fetchHubStatus(url);
		return status == null ? null : status.hasMajority();
	}

	/** Saves everything an older Hub holds. Returns the reason if that fails. */
	String savePeer(String url, HubHealth hub) {
		Path file = null, part = null;
		try {
			file = SavedHistories.peerFile(store.dataDirPath(), hub.nodeId());
			part = file.resolveSibling(file.getFileName() + ".part");
			var answer = sendClusterRequest(url, "GET", "/api/cluster/snapshot", null, Duration.ofSeconds(30),
					HttpResponse.BodyHandlers.ofFile(part), hub.nodeId(), hub.epoch(), Map.of());
			if (answer.statusCode() != 200)
				return "cannot save its data first, HTTP " + answer.statusCode();
			TigerTeamStore.restrictFileToOwnerOnly(part);
			try (var in = Files.newInputStream(part)) {
				var snapshot = mapper.readValue(in, ClusterSnapshot.class);
				if (!hub.nodeId().equals(snapshot.hubNodeId()) || !store.clusterId().equals(snapshot.clusterId()))
					return "cannot save its data first, it sent the data of another Hub";
			}
			Files.move(part, file, StandardCopyOption.ATOMIC_MOVE);
			LOG.warnf("Saved the data of the older Hub %s in %s, because this Hub continues", hub.nodeId(), file);
			return null;
		} catch (InterruptedException e) {
			Thread.currentThread().interrupt();
			return "interrupted";
		} catch (Exception e) {
			return "cannot save its data first (" + e + ")";
		} finally {
			if (part != null)
				try {
					Files.deleteIfExists(part);
				} catch (IOException e) {
					LOG.debugf("Cannot delete %s: %s", part, e.getMessage());
				}
		}
	}

	/** Channels learn from their Hub what is missing in them after a split. */
	private void reportSavedHistories() {
		boolean hub = mode == ClusterMode.HUB;
		String url = activeHubUrl;
		if (!hub && (!verifiedReplicaReady || !replicaFresh || !isRemotePeerUrl(url)))
			return;
		for (var report : store.waitingSplitReports(nodeId)) {
			if (hub)
				store.tellChannels(report);
			else if (!reconcile(url,
					new ReconcileRequest(store.clusterId(), ClusterMerge.SAVED, null, null, null, null, report), 1500)
					.ok())
				// The Hub is too old or gone. The next one gets the report.
				return;
			store.splitReportTold(report.file());
		}
	}

	private boolean isSameClusterStaleEpoch(HubHealth h) {
		return h != null && h.clusterId() != null && !h.clusterId().isBlank() && h.clusterId().equals(store.clusterId())
				&& h.epoch() < store.lastObservedLeaderEpoch();
	}

	// The previous leader may be a co-located process reached via hub.json.
	// Its loopback address says nothing about this candidate's LAN reachability.
	String advertisedClusterUrl() {
		LanEndpoint endpoint = lan;
		return endpoint.port() > 0 ? endpoint.url() : localBaseUrl;
	}

	/** Serves as Hub in a new epoch, without a vote. If that fails, nobody owns the directory. */
	private void startOwnTermLocked(long floor) {
		try {
			// Before the epoch is used up.
			requireLanPort();
			promoteSelfToHubLocked(store.allocateNextHubEpoch(floor), Set.of(), Map.of(), 0);
		} finally {
			if (mode != ClusterMode.HUB)
				releaseLocalHubFileLock();
		}
	}

	/** If this fails, the node keeps its role. The caller then releases {@code hub.lock}. */
	private void promoteSelfToHubLocked(
		long newEpoch, Set<String> grantedStores, Map<String, TigerTeamModel.TaskStamp> taskReports, int participants) {
		if (newEpoch < this.epoch) {
			throw new IllegalStateException("Refusing to promote local node " + nodeId
					+ " with superseded candidate epoch " + newEpoch + " below current epoch " + this.epoch);
		}
		requireLanPort();
		// Waiting calls continue as soon as they see the mode. By then, everything that a Hub needs is saved.
		long seq;
		boolean stale;
		try {
			store.recordLocalHubLeadership(newEpoch);
			detectLocalAddresses();
			store.saveClusterVoter(store.storageInstanceId(), nodeId, advertisedClusterUrl(), reconcileSupport);
			// The votes are the first leases. Without them, the changes below would count as isolated.
			store.startHubGracePeriod(System.currentTimeMillis(), grantedStores);
			takeOver(() -> store.taskHub().promote(newEpoch, taskReports, participants));
			stale = staleCampaignAt != 0 && store.replicaHead().stale();
			seq = store.globalLastEventSeq();
		} catch (RuntimeException e) {
			if (mode != ClusterMode.HUB) {
				store.stopHubPruning();
				store.taskHub().stop();
			}
			throw e;
		}
		unfinishedTakeover = null;
		stopSpokeReplicationStream();
		if (stale)
			LOG.warn("Elected with a proven log but possibly stale locks, replay records or tasks");
		replicaSync.reset(null);
		replicaFresh = true;
		sharedStorageWithHub = false;
		lastSweepNanos = 0;
		resetStreamVersions();
		this.epoch = newEpoch;
		this.activeHubEpoch = this.epoch;
		this.activeHubNodeId = this.nodeId;
		this.activeHubUrl = advertisedClusterUrl();
		this.verifiedReplicaReady = true;
		this.verifiedLeaderNodeId = this.nodeId;
		this.verifiedLocalSeq = seq;
		resetCampaignDelay();
		this.mode = ClusterMode.HUB;
		awaitingFirstLeader = false;
		LOG.infof("Node %s elected as HUB (epoch=%d, seq=%d, loopback=%s, lanTls=%s)", nodeId, epoch, seq, localBaseUrl,
				lan.url().isEmpty() ? "disabled" : lan.url());
		// It serves from here on, so a failure to tell others about it must not look like a refusal.
		try {
			writeHubLeaseFile();
			updateMdnsAdvertisement();
			eventHub.onReplicatedSnapshotApplied();
		} catch (RuntimeException e) {
			LOG.warnf(e, "This Hub could not announce itself on this machine");
		}
		// Gemini #5609: a paired phone finds this machine again after a failover, not only after a restart.
		if (!isLanModeEnabled() && operatorTlsMode() == OperatorTls.AUTO && lanTlsServer == null && hasPairedPhone())
			Thread.ofVirtual().name("tigerteam-operator-tls").start(() -> {
				try {
					startOperatorListenerForPairing();
				} catch (RuntimeException e) {
					LOG.warnf(e, "The operator TLS listener did not start after the promotion");
				}
			});
	}

	/** Saves what a new Hub changes in the rows of the previous one. It can run again. */
	private void takeOver(Runnable tasks) {
		// Lock leases copied from the previous Hub get a full lease from now: this node never saw their renewals.
		int rebasedLocks = store.rebaseReplicatedLockLeases(System.currentTimeMillis());
		if (rebasedLocks > 0) {
			LOG.infof("Re-based %d replicated advisory lock lease(s) on promotion to HUB", rebasedLocks);
		}
		store.approvals().promoted();
		tasks.run();
	}

	/** What a Hub that won a round could not save yet. Guarded by {@link #electionLock}. */
	private volatile Runnable unfinishedTakeover;

	private void finishTakeoverLocked() {
		Runnable takeover = unfinishedTakeover;
		if (takeover == null || mode != ClusterMode.HUB)
			return;
		try {
			takeover.run();
			unfinishedTakeover = null;
		} catch (RuntimeException e) {
			LOG.errorf(
					"This Hub serves in epoch %d, but could not update locks, approvals or tasks. It tries again. %s",
					epoch, e.getMessage());
		}
	}

	void becomeSpoke(String leaderNodeId, String leaderUrl, long leaderEpoch) {
		becomeSpoke(leaderNodeId, leaderUrl, leaderEpoch, null);
	}

	void becomeSpoke(String leaderNodeId, String leaderUrl, long leaderEpoch, String leaderStorageInstanceId) {
		SpokeTransition transition;
		synchronized (electionLock) {
			transition = transitionToSpokeLocked(leaderNodeId, leaderUrl, leaderEpoch, leaderStorageInstanceId);
		}
		if (transition != null && transition.changedLeader()) {
			completeSpokeTransitionOutsideLock(transition.leaderNodeId(), transition.leaderUrl(), false);
		}
	}

	private SpokeTransition transitionToSpokeLocked(
		String leaderNodeId, String leaderUrl, long leaderEpoch, String leaderStorageInstanceId) {
		alone().hubAnswered(null);
		String normUrl = stripTrailingSlash(leaderUrl);
		long normalizedEpoch = Math.max(1L, leaderEpoch);
		if (mode == ClusterMode.SPOKE && Objects.equals(leaderNodeId, activeHubNodeId) && activeHubUrl != null
				&& !activeHubUrl.isBlank() && normalizedEpoch <= this.activeHubEpoch
				&& (normUrl.equals(activeHubUrl) || !activeHubUrl.equals(lastUnreachableHubUrl))) {
			// A Hub with several addresses keeps the one that works.
			return new SpokeTransition(activeHubNodeId, activeHubUrl, false);
		}
		boolean changedLeader = mode != ClusterMode.SPOKE || !Objects.equals(leaderNodeId, activeHubNodeId)
				|| !Objects.equals(normUrl, activeHubUrl) || normalizedEpoch > this.activeHubEpoch;
		String myStorageId = store.storageInstanceId();
		String trimmedLeaderStorage = leaderStorageInstanceId != null ? leaderStorageInstanceId.trim() : "";
		boolean confirmedSharedStore = !trimmedLeaderStorage.isEmpty() && trimmedLeaderStorage.equals(myStorageId);
		boolean confirmedRemoteStore = !trimmedLeaderStorage.isEmpty() && !trimmedLeaderStorage.equals(myStorageId);
		HubLeaseFile localLease = (!confirmedSharedStore && !confirmedRemoteStore) ? readHubLeaseFile() : null;
		boolean sameSharedDataDir = confirmedSharedStore
				|| (!confirmedRemoteStore && localLease != null && Objects.equals(localLease.nodeId(), leaderNodeId));

		if (changedLeader) {
			stopSpokeReplicationStream();
			resetStreamVersions();
			leaderCluster = "";
			heartbeatHead = store.replicaHead();
			replicaFresh = false;
			if (!sameSharedDataDir) {
				this.verifiedReplicaReady = false;
			}
		}
		this.activeHubEpoch = normalizedEpoch;
		this.epoch = Math.max(this.epoch, normalizedEpoch);
		this.activeHubNodeId = leaderNodeId;
		this.activeHubUrl = normUrl;
		this.mode = ClusterMode.SPOKE;
		unfinishedTakeover = null;
		awaitingFirstLeader = false;
		store.stopHubPruning();
		store.taskHub().stop();
		store.recordPendingSpokeTransition(this.activeHubEpoch, leaderNodeId, changedLeader && !sameSharedDataDir);
		leaderStorage = trimmedLeaderStorage;
		sharedStorageWithHub = confirmedSharedStore;
		replicaSync.reset(new ReplicaSync.Leader(leaderNodeId, normUrl, normalizedEpoch));

		resetCampaignDelay();
		withdrawLeadershipLocked();

		if (changedLeader) {
			LOG.infof("Node %s attached as SPOKE to HUB %s (epoch=%d, url=%s)", nodeId, leaderNodeId, leaderEpoch,
					normUrl);
		}
		return new SpokeTransition(leaderNodeId, normUrl, changedLeader);
	}

	private void completeSpokeTransitionOutsideLock(
		String leaderNodeId, String normUrl, boolean failLoudlyOnSyncError) {
		syncSnapshotFromActiveHub(failLoudlyOnSyncError);
		synchronized (electionLock) {
			if (!shuttingDown.get() && mode == ClusterMode.SPOKE && Objects.equals(leaderNodeId, activeHubNodeId)
					&& Objects.equals(normUrl, activeHubUrl)) {
				restartSpokeReplicationStream(leaderNodeId, normUrl);
			}
		}
		// Bootstrap sends its own heartbeat synchronously before returning.
		if (!failLoudlyOnSyncError && clusterScheduler != null && !shuttingDown.get()) {
			clusterScheduler.execute(() -> {
				try {
					sendOrRecordHeartbeat(true);
				} catch (Throwable ignored) {
				}
			});
		}
	}

	void onMdnsPeerEvent(DiscoveredPeer peer) {
		if (!bootstrapped.get() || shuttingDown.get() || nodeId.equals(peer.nodeId())) {
			return;
		}
		if (peer.goodbye()) {
			if (mode == ClusterMode.SPOKE && peer.nodeId().equals(activeHubNodeId)) {
				LOG.infof("Received mDNS goodbye from HUB %s — triggering immediate failover election", peer.nodeId());
				alone().goodbye(peer.nodeId());
				clusterScheduler.execute(this::triggerFailoverElection);
			}
			return;
		}
		if (!"HUB".equalsIgnoreCase(peer.role())) {
			return;
		}
		if (!isLocalProtocolCompatibleWith(peer.protocolVersion(), peer.minProtocolVersion())) {
			LOG.debug(formatProtocolIncompatibilityMessage("mDNS peer " + peer.nodeId(), peer.protocolVersion(),
					peer.minProtocolVersion()));
			return;
		}
		// The epoch in an advert does not tell whose history is better. Any other Hub counts.
		boolean relevant = reconcileSupport != null || (mode == ClusterMode.HUB
				? outranks(peer.epoch(), peer.lastSeq(), peer.nodeId(), this.epoch, store.globalLastEventSeq(),
						this.nodeId)
				: peer.epoch() > this.activeHubEpoch && peer.epoch() >= store.lastObservedLeaderEpoch());
		if (peer.nodeId().equals(activeHubNodeId))
			// The health check asks it every two seconds. If it answers, this time does not matter.
			silentAdvertMs = System.currentTimeMillis();
		else if (relevant)
			background(() -> {
				HubCandidate found = probePeerCandidates(this.mdnsService, peer);
				if (found == null)
					heardSilentHub(peer);
				if (found == null || !isCompatibleCluster(found.health().clusterId()))
					return;
				if (mode != ClusterMode.HUB)
					considerHub(found.url(), found.health());
				else if (!join(found.url(), found.health()))
					meetOlder(found.url(), found.health());
			});
	}

	/**
	 * For a node without a Hub. Several Hubs become one later, most likely the one with a majority.
	 */
	private static boolean leadsBetter(HubHealth hub, HubHealth than) {
		if (hub.reconcile() != null && than.reconcile() != null
				&& !Objects.equals(hub.reconcile().majority(), than.reconcile().majority()))
			return Boolean.TRUE.equals(hub.reconcile().majority());
		return outranks(hub.epoch(), hub.globalLastSeq(), hub.nodeId(), than.epoch(), than.globalLastSeq(),
				than.nodeId());
	}

	private static boolean outranks(
		long candidateEpoch, long candidateSeq, String candidateNodeId, long currentEpoch, long currentSeq,
		String currentNodeId) {
		if (candidateEpoch != currentEpoch) {
			return candidateEpoch > currentEpoch;
		}
		if (candidateSeq != currentSeq) {
			return candidateSeq > currentSeq;
		}
		return candidateNodeId.compareTo(currentNodeId) < 0;
	}

	private void onLocalSessionClosed(ChannelAgentRef disconnected) {
		if (shuttingDown.get() || disconnected == null) {
			return;
		}
		if (mode == ClusterMode.HUB) {
			try {
				store.markAgentOffline(disconnected.channel(), disconnected.agentId(), nodeId, "MCP session closed",
						System.currentTimeMillis(), disconnected.lastToolCallAt());
			} catch (Exception e) {
				LOG.debug("Could not mark closed local session offline", e);
			}
		} else {
			pendingDisconnects.add(disconnected);
			if (clusterScheduler != null) {
				clusterScheduler.execute(() -> {
					try {
						sendOrRecordHeartbeat();
					} catch (Throwable ignored) {
					}
				});
			}
		}
	}

	void sendOrRecordHeartbeat() {
		sendOrRecordHeartbeat(false);
	}

	private void sendOrRecordHeartbeat(boolean attaching) {
		if (shuttingDown.get() || !bootstrapped.get()) {
			return;
		}
		List<ChannelAgentRef> active = eventHub.activeLocalSessions();
		List<ChannelAgentRef> disconnected = drainPendingDisconnects();
		long nowMs = System.currentTimeMillis();
		long leaseMs = store.defaultLeaseDurationMs();
		try {
			deliverHeartbeat(active, disconnected, nowMs, leaseMs, attaching);
		} finally {
			// Snapshot imports can hold the local SQLite writer longer than a heartbeat interval.
			if (!shuttingDown.get() && hintWritePending.compareAndSet(false, true)) {
				try {
					probes().execute(() -> {
						try {
							if (!shuttingDown.get())
								store.recordLocalSessions(nodeId, active, nowMs);
						} finally {
							hintWritePending.set(false);
						}
					});
				} catch (java.util.concurrent.RejectedExecutionException stopping) {
					hintWritePending.set(false);
				}
			}
		}
	}

	/**
	 * A Hub adds a store to the voters when a process reports a complete copy, and takes the
	 * address of that process. Without the LAN port, this one has only a loopback address. A Hub
	 * before 0.8.0 would keep it as long as this process runs. The sibling with the port reports
	 * its copy too.
	 */
	private boolean leavesRegistrationToSibling() {
		if (!withoutLanPort)
			return false;
		String own = store.storageInstanceId();
		return store.listClusterVoters().stream().noneMatch(v -> own.equals(v.storageInstanceId()));
	}

	private void deliverHeartbeat(
		List<ChannelAgentRef> active, List<ChannelAgentRef> disconnected, long nowMs, long leaseMs, boolean attaching) {

		if (mode == ClusterMode.HUB) {
			if (unfinishedTakeover != null)
				synchronized (electionLock) {
					finishTakeoverLocked();
				}
			var head = store.replicaHead();
			if (store.holdsForeignRows(head)) {
				// An older version replaced the rows. The store refuses changes until this succeeds.
				synchronized (electionLock) {
					if (mode == ClusterMode.HUB && holdsLocalHubFileLock())
						try {
							store.recordLocalHubLeadership(epoch);
						} catch (IllegalStateException e) {
							LOG.errorf("This Hub refuses changes. %s", e.getMessage());
						}
				}
			}
			NodeHeartbeatRequest hb = new NodeHeartbeatRequest(nodeId, ClusterMode.HUB, epoch, localBaseUrl,
					PlatformInfo.localOs(), PlatformInfo.localArch(), active, disconnected, store.storageInstanceId(),
					advertisedClusterUrl(), localServerVersion(), localProtocolVersion, head.clusterId(),
					head.taskStamp(), reconcileSupport, null, machineKeyForHeartbeat(), operatorAddresses(), lanOwner);
			store.recordNodeHeartbeat(hb, nowMs, leaseMs);
			long started = System.nanoTime();
			if (skipAfterStall(lastSweepNanos, started, config.heartbeatIntervalSeconds())) {
				LOG.warn("Skipping one lease sweep after a Hub pause");
				lastSweepNanos = 0;
			} else {
				store.expireStaleLeases(nowMs, nodeId);
				lastSweepNanos = System.nanoTime();
			}
			return;
		}

		var registration = attaching ? replicaSync.leader() : null;
		String hubUrl = this.activeHubUrl;
		String targetLeader = this.activeHubNodeId;
		long targetEpoch = this.activeHubEpoch;
		if (hubUrl == null || hubUrl.isBlank()) {
			pendingDisconnects.addAll(disconnected);
			return;
		}
		var proof = heartbeatHead;
		var leader = replicaSync.leader();
		// While a sync waits for its next try, only replicaFresh tells that another process changed the copy.
		boolean complete = verifiedReplicaReady && replicaFresh && proof != null && leader != null
				&& leader.epoch() == targetEpoch && fresh(proof, leader);
		NodeHeartbeatRequest hb = new NodeHeartbeatRequest(nodeId, ClusterMode.SPOKE, targetEpoch, localBaseUrl,
				PlatformInfo.localOs(), PlatformInfo.localArch(), active, disconnected, store.storageInstanceId(),
				advertisedClusterUrl(), localServerVersion(), localProtocolVersion,
				verifiedReplicaReady && proof != null ? proof.clusterId() : null,
				proof == null ? null : proof.taskStamp(), reconcileSupport,
				complete && !leavesRegistrationToSibling() ? proof.version() : null, machineKeyForHeartbeat(),
				operatorAddresses(), lanOwner);
		try {
			byte[] payload = mapper.writeValueAsBytes(hb);
			long heartbeatStart = System.nanoTime();
			HttpResponse<String> resp;
			int status = 0;
			try {
				resp = sendClusterRequest(hubUrl, "POST", "/api/cluster/heartbeat", payload, Duration.ofMillis(1500),
						HttpResponse.BodyHandlers.ofString(), targetLeader, targetEpoch,
						Map.of("Content-Type", "application/json"));
				status = resp.statusCode();
			} finally {
				long elapsed = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - heartbeatStart);
				longestHeartbeatMs.accumulateAndGet(elapsed, Math::max);
				if (status != 200)
					heartbeatErrors.incrementAndGet();
				if (HEARTBEAT_LOG.isDebugEnabled())
					HEARTBEAT_LOG.debugf("Spoke heartbeat end=%d ms=%d status=%d", System.currentTimeMillis(), elapsed,
							status);
			}
			if (resp.statusCode() == 409) {
				pendingDisconnects.addAll(disconnected);
				clusterScheduler.execute(this::reconcileLeaderConflict);
			} else if (resp.statusCode() >= 400) {
				pendingDisconnects.addAll(disconnected);
			} else if (Objects.equals(hubUrl, lastUnreachableHubUrl) && Objects.equals(hubUrl, activeHubUrl)) {
				lastUnreachableHubUrl = "";
			}
			if (resp.statusCode() != 200)
				return;
		} catch (Exception e) {
			pendingDisconnects.addAll(disconnected);
			if (!shuttingDown.get())
				clusterScheduler.execute(this::checkSpokeHubHealth);
			return;
		}
		// Registration changes the voter set without emitting a channel event. Finish this
		// one sync on the attachment thread, never on the periodic heartbeat thread.
		if (registration != null && current(registration) && verifiedReplicaReady && !sharedStorageWithHub && store
				.listClusterVoters().stream().noneMatch(v -> store.storageInstanceId().equals(v.storageInstanceId()))) {
			replicaSync.awaitRegistration(registration);
		}
	}

	private List<ChannelAgentRef> drainPendingDisconnects() {
		List<ChannelAgentRef> out = new ArrayList<>();
		ChannelAgentRef ref;
		while ((ref = pendingDisconnects.poll()) != null) {
			out.add(ref);
		}
		return out;
	}

	private void notifyHubOfSpokeShutdown() {
		String hubUrl = this.activeHubUrl;
		if (pinnedClusterHttpClient == null || hubUrl == null || hubUrl.isBlank()) {
			return;
		}
		try {
			byte[] payload = mapper
					.writeValueAsBytes(Map.of("nodeId", nodeId, "reason", "Spoke MCP server shutting down"));
			sendClusterRequest(hubUrl, "POST", "/api/cluster/disconnect-node", payload, Duration.ofMillis(500),
					HttpResponse.BodyHandlers.discarding(), activeHubNodeId, activeHubEpoch,
					Map.of("Content-Type", "application/json"));
		} catch (Exception ignored) {
		}
	}

	private void checkSpokeHubHealth() {
		if (shuttingDown.get() || mode != ClusterMode.SPOKE) {
			return;
		}
		HubHealth h = (activeHubUrl == null || activeHubUrl.isBlank()) ? null
				: probeHubHealthShort(activeHubUrl, Duration.ofMillis(900));
		if (h == null || h.mode() != ClusterMode.HUB || !isCompatibleCluster(h.clusterId())
				|| isSameClusterStaleEpoch(h)) {
			if (activeHubUrl != null && !activeHubUrl.isBlank() && !namesSuccessor(h)) {
				this.lastUnreachableHubUrl = activeHubUrl;
				this.lastHubUnreachableAtMs = System.currentTimeMillis();
			}
			LOG.infof("Active HUB %s (%s) is unreachable or stale — starting failover election", activeHubNodeId,
					activeHubUrl);
			triggerFailoverElection();
			return;
		}
		alone().hubAnswered(h);
		if (!h.nodeId().equals(activeHubNodeId) || h.epoch() > this.activeHubEpoch) {
			becomeSpoke(h.nodeId(), activeHubUrl, h.epoch(), h.storageInstanceId());
		} else if (Objects.equals(activeHubUrl, lastUnreachableHubUrl)) {
			lastUnreachableHubUrl = "";
		}
	}

	private void reconcileLeaderConflict() {
		HubHealth h = (activeHubUrl == null || activeHubUrl.isBlank()) ? null
				: probeHubHealthShort(activeHubUrl, Duration.ofMillis(900));
		if (h != null && h.mode() == ClusterMode.HUB && !nodeId.equals(h.nodeId()) && isCompatibleCluster(h.clusterId())
				&& !isSameClusterStaleEpoch(h)) {
			becomeSpoke(h.nodeId(), activeHubUrl, h.epoch(), h.storageInstanceId());
		} else {
			if (activeHubUrl != null && !activeHubUrl.isBlank()) {
				this.lastUnreachableHubUrl = activeHubUrl;
				this.lastHubUnreachableAtMs = System.currentTimeMillis();
			}
			triggerFailoverElection();
		}
	}

	private boolean namesSuccessor(HubHealth formerHub) {
		return formerHub != null && formerHub.mode() == ClusterMode.SPOKE
				&& store.clusterId().equals(formerHub.clusterId()) && isRemotePeerUrl(formerHub.activeHubUrl())
				&& !formerHub.activeHubUrl().equals(formerHub.localUrl());
	}

	/** The Hub that the former one follows now, or null. */
	private HubCandidate successorOf(HubHealth formerHub) {
		if (!namesSuccessor(formerHub))
			return null;
		String url = stripTrailingSlash(formerHub.activeHubUrl());
		HubHealth h = probeHubHealthShort(url, Duration.ofMillis(700));
		return h != null && h.mode() == ClusterMode.HUB && !nodeId.equals(h.nodeId())
				&& store.clusterId().equals(h.clusterId()) && followable(url, h) ? new HubCandidate(url, h) : null;
	}

	void triggerFailoverElection() {
		triggerFailoverElection(0L);
	}

	private void triggerFailoverElection(long ticket) {
		CompletableFuture<Void> busy = new CompletableFuture<>();
		if (!discoveryRunning.compareAndSet(null, busy))
			return;
		try {
			recheckLeaderOrCampaign(ticket);
		} finally {
			busy.complete(null);
			discoveryRunning.compareAndSet(busy, null);
		}
	}

	private boolean recentlyUnreachable(String target) {
		long elapsed = System.currentTimeMillis() - lastHubUnreachableAtMs;
		return target != null && !target.isBlank() && target.equals(lastUnreachableHubUrl) && elapsed >= 0
				&& elapsed < 5000L;
	}

	private void recheckLeaderOrCampaign(long ticket) {
		String target;
		long term;
		synchronized (electionLock) {
			if (shuttingDown.get() || mode == ClusterMode.HUB || campaignRunning.get() != null)
				return;
			long now = System.currentTimeMillis();
			if (ticket != 0) {
				if (ticket != retryTicket || campaignRetry == null)
					return;
				campaignRetry = null;
				nextCampaignMs = 0;
			} else if (now - lastFailoverAttempt.get() < 2000L)
				return;
			lastFailoverAttempt.set(now);
			target = activeHubUrl;
			term = activeHubEpoch;
		}
		HubHealth current = isRemotePeerUrl(target) && !recentlyUnreachable(target)
				? probeHubHealthShort(target, Duration.ofMillis(700)) : null;
		boolean live = current != null && current.mode() == ClusterMode.HUB && isCompatibleCluster(current.clusterId())
				&& !isSameClusterStaleEpoch(current);
		HubCandidate successor = live ? null : successorOf(current);
		if (!live && successor == null) {
			if (isRemotePeerUrl(target) && !recentlyUnreachable(target) && Objects.equals(target, activeHubUrl)) {
				lastUnreachableHubUrl = target;
				lastHubUnreachableAtMs = System.currentTimeMillis();
			}
			prepareDiscovery(Math.min(150, config.discoveryTimeoutMs()), false);
			reloadReadiness();
		}
		SpokeTransition transition = null;
		synchronized (electionLock) {
			if (shuttingDown.get() || mode == ClusterMode.HUB || term != activeHubEpoch
					|| !Objects.equals(target, activeHubUrl) || campaignRunning.get() != null)
				return;
			if (live) {
				resetCampaignDelay();
				if (!current.nodeId().equals(activeHubNodeId) || current.epoch() > activeHubEpoch)
					transition = transitionToSpokeLocked(current.nodeId(), target, current.epoch(),
							current.storageInstanceId());
			} else if (successor != null) {
				transition = transitionToSpokeLocked(successor.health().nodeId(), successor.url(),
						successor.health().epoch(), successor.health().storageInstanceId());
			} else {
				transition = discoverOrElectHubLocked(false, false);
			}
		}
		if (transition != null) {
			if (transition.requiresQuorumVote()) {
				attemptMultiStoreQuorumElection(false);
			} else if (transition.changedLeader()) {
				completeSpokeTransitionOutsideLock(transition.leaderNodeId(), transition.leaderUrl(), false);
			}
		}
	}

	private HubCandidate findBestReachableLocalOrVoterHub(String skipDeadUrl, String skipDeadNodeId) {
		String normSkip = (skipDeadUrl != null && !skipDeadUrl.isBlank()) ? stripTrailingSlash(skipDeadUrl) : null;
		HubCandidate best = null;
		HubLeaseFile localOwnerLease = readHubLeaseFile();
		if (localOwnerLease != null && !nodeId.equals(localOwnerLease.nodeId())
				&& isRemotePeerUrl(localOwnerLease.url())) {
			String leaseUrl = stripTrailingSlash(localOwnerLease.url().trim());
			if (!Objects.equals(leaseUrl, normSkip)
					&& (skipDeadNodeId == null || !Objects.equals(localOwnerLease.nodeId(), skipDeadNodeId))
					&& isLocalProtocolCompatibleWith(localOwnerLease.protocolVersion(),
							localOwnerLease.minProtocolVersion())) {
				HubHealth lh = healthAsync(leaseUrl, 700).join();
				if (lh != null && lh.mode() == ClusterMode.HUB && !nodeId.equals(lh.nodeId())
						&& isCompatibleCluster(lh.clusterId()) && !isSameClusterStaleEpoch(lh)
						&& isLocalProtocolCompatibleWith(lh.protocolVersion(), lh.minProtocolVersion())) {
					best = new HubCandidate(leaseUrl, lh);
				}
			}
		}
		HubCandidate voterBest = findBestReachableVoterHub(skipDeadUrl, skipDeadNodeId);
		if (voterBest != null && (best == null || leadsBetter(voterBest.health(), best.health()))) {
			best = voterBest;
		}
		return best;
	}

	private HubCandidate findBestReachableVoterHub(String skipDeadUrl, String skipDeadNodeId) {
		if (!isPeerElectionRpcEnabled()) {
			return null;
		}
		String normSkip = (skipDeadUrl != null && !skipDeadUrl.isBlank()) ? stripTrailingSlash(skipDeadUrl) : null;
		final List<ClusterVoter> voters;
		try {
			voters = store.listClusterVoters();
		} catch (RuntimeException e) {
			LOG.warn("Could not read cluster_voters while probing reachable Hub peers", e);
			return null;
		}
		List<CompletableFuture<HubCandidate>> probes = new ArrayList<>();
		for (ClusterVoter v : voters) {
			// The lost Hub may still answer at another address.
			if (store.storageInstanceId().equals(v.storageInstanceId()) || !isRemotePeerUrl(v.clusterUrl())
					|| Objects.equals(v.nodeId(), skipDeadNodeId) && normSkip == null
					|| Objects.equals(stripTrailingSlash(v.clusterUrl()), normSkip))
				continue;
			probes.add(CompletableFuture.supplyAsync(() -> discoverVoterHub(v, normSkip), probes())
					.completeOnTimeout(null, 700, TimeUnit.MILLISECONDS).exceptionally(e -> null));
		}
		HubCandidate best = null;
		for (var probe : probes) {
			HubCandidate candidate = probe.join();
			if (candidate == null)
				continue;
			var h = candidate.health();
			if (best == null || leadsBetter(h, best.health())) {
				best = candidate;
			}
		}
		return best;
	}

	private HubCandidate discoverVoterHub(ClusterVoter voter, String skipUrl) {
		String url = stripTrailingSlash(voter.clusterUrl());
		HubHealth health = probeHubHealthShort(url, Duration.ofMillis(500));
		if (health == null || !voter.storageInstanceId().equals(health.storageInstanceId())
				|| !store.clusterId().equals(health.clusterId()))
			return null;
		campaignHealth.put(voter.storageInstanceId(), health);
		alone().reached(voter.storageInstanceId());
		if (mode == ClusterMode.HUB && health.mode() == ClusterMode.SPOKE && health.reconcile() != null
				&& !isOwnLocalUrl(String.valueOf(health.activeHubUrl())))
			// It has no Hub or follows another one, perhaps because it cannot reach this one.
			background(() -> merge().introduce(stripTrailingSlash(voter.clusterUrl()), ClusterMerge.CONTACT));
		if (!previousReachable.contains(voter.storageInstanceId())) {
			campaignDelayMs = 2000;
			nextCampaignMs = 0;
		}
		if (health.mode() == ClusterMode.SPOKE && isRemotePeerUrl(health.activeHubUrl())) {
			url = stripTrailingSlash(health.activeHubUrl());
			if (url.equals(skipUrl))
				return null;
			health = probeHubHealthShort(url, Duration.ofMillis(500));
		}
		if (health == null || health.mode() != ClusterMode.HUB || nodeId.equals(health.nodeId())
				|| !store.clusterId().equals(health.clusterId())
				|| (mode == ClusterMode.HUB ? join(url, health) : !followable(url, health)))
			return null;
		return new HubCandidate(url, health);
	}

	private record PeerProof(ClusterVoter peer, long term, boolean granted, String refusal, String legacyNode,
			HubHealth incumbent) {
		private boolean unreachable() {
			return "CANDIDATE_UNREACHABLE".equals(refusal);
		}
	}

	private record ProbeWindow(long deadline, AtomicBoolean seen) {
	}

	private boolean legacyProbe(ClusterVoter peer, VoteRequest req) {
		String id = UUID.randomUUID().toString();
		ProbeWindow window = new ProbeWindow(System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(2500),
				new AtomicBoolean());
		LeaderAnnouncement probe = new LeaderAnnouncement(req.clusterId(), nodeId, req.candidateStorageId(),
				req.candidateUrl() + "/probe/" + id, req.candidateEpoch());
		pendingProbes.put(id, window);
		try {
			sendClusterRequest(peer.clusterUrl(), "POST", "/api/cluster/announce-leader",
					mapper.writeValueAsBytes(probe), Duration.ofMillis(2500), HttpResponse.BodyHandlers.discarding(),
					null, 0L, Map.of("Content-Type", "application/json"));
		} catch (Exception e) {
			LOG.debugf("Legacy announcement probe to %s failed: %s", peer.nodeId(), e.toString());
		} finally {
			pendingProbes.remove(id, window);
		}
		return window.seen().get();
	}

	private HubHealth preVoteHealth(ClusterVoter peer, VoteRequest proposal) {
		HubHealth health = healthAsync(peer.clusterUrl(), 700).join();
		if (health == null || !proposal.clusterId().equals(health.clusterId())
				|| !peer.storageInstanceId().equals(health.storageInstanceId()) || nodeId.equals(health.nodeId()))
			return null;
		return health;
	}

	private boolean changesData(RoutingContext ctx) {
		String op = mapper.readTree(ctx.body().asString()).path("op").asString("");
		return MUTATING_RPC_OPS.contains(op) || TigerTeamTasks.TOOLS.contains(op) && !op.equals("listTasks")
				&& !op.equals("getTask") && !op.equals("previewTask");
	}

	private PeerProof preVote(ClusterVoter peer, VoteRequest proposal, long delayMicros, HubHealth health) {
		if (health == null)
			return null;
		long term = health.epoch();
		try {
			HttpResponse<String> response = sendClusterRequest(peer.clusterUrl(), "POST",
					"/api/cluster/prevote?delayMicros=" + delayMicros, mapper.writeValueAsBytes(proposal),
					Duration.ofMillis(1500), HttpResponse.BodyHandlers.ofString(), null, 0L,
					Map.of("Content-Type", "application/json"));
			if (response.statusCode() == 404) {
				boolean seen = legacyProbe(peer, proposal);
				return new PeerProof(peer, term, seen, seen ? null : "CANDIDATE_UNREACHABLE", health.nodeId(), null);
			}
			if (response.statusCode() == 200) {
				VoteResponse reply = mapper.readValue(response.body(), VoteResponse.class);
				if (peer.storageInstanceId().equals(reply.voterStorageId())) {
					if (!reply.granted())
						LOG.infof("Pre-vote on %s declined by %s at term %d (%s)", nodeId, peer.nodeId(), reply.term(),
								reply.denyReason());
					return new PeerProof(peer, Math.max(term, reply.term()),
							reply.granted() && Boolean.TRUE.equals(reply.reverseVerified()), reply.denyReason(), null,
							!reply.granted() && "LIVE_HUB".equals(reply.denyReason())
									&& health.mode() == ClusterMode.HUB
									&& health.nodeId().equals(reply.activeHubNodeId())
									&& Boolean.TRUE.equals(reply.reverseVerified()) ? health : null);
				}
			}
		} catch (Exception e) {
			LOG.debugf("Pre-vote at %s failed: %s", peer.nodeId(), e.toString());
		}
		return new PeerProof(peer, term, false, "no answer", null, null);
	}

	private VoteResponse requestVote(ClusterVoter peer, VoteRequest ballot) {
		return requestVote(peer, ballot, 1800);
	}

	private VoteResponse requestVote(ClusterVoter peer, VoteRequest ballot, long millis) {
		try {
			HttpResponse<String> response = sendClusterRequest(peer.clusterUrl(), "POST", "/api/cluster/vote",
					mapper.writeValueAsBytes(ballot), Duration.ofMillis(millis), HttpResponse.BodyHandlers.ofString(),
					null, 0L, Map.of("Content-Type", "application/json"));
			if (response.statusCode() == 200) {
				VoteResponse vote = mapper.readValue(response.body(), VoteResponse.class);
				if (peer.storageInstanceId().equals(vote.voterStorageId()))
					return vote;
			}
		} catch (Exception e) {
			LOG.debugf("Vote at %s failed: %s", peer.nodeId(), e.toString());
		}
		return null;
	}

	private <T> List<T> parallelBallot(List<ClusterVoter> peers, java.util.function.Function<ClusterVoter, T> request) {
		var calls = peers.stream().map(
				peer -> CompletableFuture.supplyAsync(() -> request.apply(peer), probes()).exceptionally(e -> null))
				.toList();
		return calls.stream().map(CompletableFuture::join).filter(Objects::nonNull).toList();
	}

	// The generation also catches a remove/re-add that leaves the same set.
	// Vote grants can refresh endpoints. Reject a change while a proof is in flight.
	private boolean sameRound(
		long generation, List<ClusterVoter> voters, VoteRequest req, long leaderEpoch, String leader) {
		if (shuttingDown.get() || mode == ClusterMode.HUB || !verifiedReplicaReady || activeHubEpoch != leaderEpoch
				|| !Objects.equals(activeHubNodeId, leader) || !req.clusterId().equals(store.clusterId())
				|| !req.candidateUrl().equals(advertisedClusterUrl()))
			return false;
		var state = store.readPersistedReplicaState();
		return state.hasDurableVerifiedState() && state.verifiedLogEpoch() == req.lastLogEpoch()
				&& state.globalLastSeq() == req.lastLogSeq() && store.listClusterVoters().equals(voters)
				&& generation == store.voterGeneration();
	}

	// Delays are preferences only. Use fractional milliseconds so adjacent coordinator
	// counts stay ordered even with many channels. Eligibility still requires the ballot.
	static double electionDelayMs(TigerTeamStore.ElectionPreference p, int index, int count) {
		double slot = (double) index / count;
		if (p.local() > 0) {
			return 300.0 * (p.total() - p.local()) / p.total() + Math.min(90.0, 300.0 / p.total()) * slot;
		}
		return (p.live() ? 400 : 500) + 90 * slot;
	}

	private volatile boolean awaitingFirstLeader = true;

	static boolean skipAfterStall(long prior, long now, int seconds) {
		return prior != 0 && now - prior > TimeUnit.SECONDS.toNanos(Math.max(1, seconds) * 2L);
	}

	// Prefer a clean copy once per loss. This delay is outside both campaign locks and the ballot clock.
	private boolean deferStaleCampaign() {
		synchronized (electionLock) {
			if (staleCampaignAt < 0)
				return false;
			long now = System.currentTimeMillis();
			if (staleCampaignAt == 0) {
				if (!store.replicaHead().stale() || store.listClusterVoters().size() < 2)
					return false;
				staleCampaignAt = now + java.util.concurrent.ThreadLocalRandom.current().nextLong(1000, 1201);
			} else if (now >= staleCampaignAt) {
				// A cancelled or late callback must not strand a live failover attempt.
				staleCampaignAt = -1;
				cancelCampaignRetry();
				return false;
			} else if (campaignRetry != null && !campaignRetry.isDone()) {
				return true;
			}
			long delay = staleCampaignAt - now;
			cancelCampaignRetry();
			long ticket = retryTicket;
			campaignRetry = clusterScheduler.schedule(() -> {
				synchronized (electionLock) {
					if (ticket != retryTicket || shuttingDown.get() || mode == ClusterMode.HUB)
						return;
					campaignRetry = null;
					staleCampaignAt = -1;
				}
				// Resume the original election path, including its discovery and proof checks.
				attemptMultiStoreQuorumElection(awaitingFirstLeader);
			}, delay, TimeUnit.MILLISECONDS);
			return true;
		}
	}

	private void attemptMultiStoreQuorumElection(boolean initialBoot) {
		campaign(initialBoot, false);
	}

	/**
	 * @param alone
	 *            whether the votes of all stores that answer are enough
	 */
	/** False if it did not get its turn. */
	private boolean campaign(boolean initialBoot, boolean alone) {
		CompletableFuture<Void> progress = new CompletableFuture<>();
		if (!campaignRunning.compareAndSet(null, progress))
			return false;
		try {
			if (shuttingDown.get() || mode == ClusterMode.HUB)
				return false;
			if (withoutLanPort)
				checkLanPort();
			if (withoutLanPort) {
				// Also without election.lock, so that the process with the port gets its turn.
				if (!followKnownHub() && alone().needed())
					askPortHolder();
				return false;
			}
			if (!isPeerElectionRpcEnabled())
				return false;
			if (!alone && deferStaleCampaign())
				return false;
			List<ChannelAgentRef> sessions = eventHub.activeLocalSessions();
			store.recordLocalSessions(nodeId, sessions, System.currentTimeMillis());
			int siblingDelay = hasSharedLanPort() ? 0 : !sessions.isEmpty() ? 30 : localHttpPort == 8089 ? 60 : 90;
			if (siblingDelay != 0)
				Thread.sleep(siblingDelay);
			Path path = store.dataDirPath().resolve("election.lock").toAbsolutePath().normalize();
			// POSIX can drop process locks on close of a second handle to the same inode.
			siblingCampaignUntilMs = 0;
			if (!JVM_CAMPAIGNS.add(path)) {
				siblingCampaignUntilMs = System.currentTimeMillis() + 2000;
				return false;
			}
			try (FileChannel file = FileChannel.open(path, StandardOpenOption.CREATE, StandardOpenOption.WRITE);
					FileLock attempt = file.tryLock()) {
				if (attempt != null) {
					runCampaign(initialBoot || awaitingFirstLeader, alone);
					return true;
				}
				siblingCampaignUntilMs = System.currentTimeMillis() + 2000;
			} catch (OverlappingFileLockException busy) {
				siblingCampaignUntilMs = System.currentTimeMillis() + 2000;
			} finally {
				JVM_CAMPAIGNS.remove(path);
			}
		} catch (InterruptedException e) {
			Thread.currentThread().interrupt();
		} catch (IOException e) {
			LOG.debug("Cannot acquire local election lock", e);
		} finally {
			// Whoever waited for this vote can start the next one.
			campaignRunning.compareAndSet(progress, null);
			progress.complete(null);
		}
		return false;
	}

	private void runCampaign(boolean coldBoot, boolean alone) throws InterruptedException {
		if (shuttingDown.get() || mode == ClusterMode.HUB)
			return;
		campaignHealth.clear();
		if (followKnownHub())
			return;
		if (merge().running() || System.nanoTime() - joinOfferedNanos < TimeUnit.SECONDS.toNanos(3)) {
			// A Hub is there, but this store has a history of its own. The round decides, not an election.
			deferCampaign(activeHubEpoch, activeHubNodeId);
			return;
		}
		if (!alone && System.currentTimeMillis() < Math.max(nextCampaignMs, unreachableUntilMs))
			return;
		checkLanPort();
		if (withoutLanPort)
			return;
		reloadReadiness();
		long generation = store.voterGeneration();
		List<ClusterVoter> voters = store.listClusterVoters();
		String own = store.storageInstanceId();
		if (voters.stream().noneMatch(v -> own.equals(v.storageInstanceId())))
			return;
		var sets = ClusterVoters.Sets.of(voters);
		final VoteRequest proposal;
		final String leader;
		final long leaderEpoch;
		synchronized (electionLock) {
			if (shuttingDown.get() || mode == ClusterMode.HUB || !canPromoteLocalStoreLocked(false)
					|| System.currentTimeMillis() - lastVoteGrantedAtMs < 1500L)
				return;
			leader = activeHubNodeId;
			leaderEpoch = activeHubEpoch;
			long term = Math.max(observedPeerTerm.get(), Math.max(epoch, store.currentPersistedEpoch()));
			proposal = new VoteRequest(store.clusterId(), nodeId, own, advertisedClusterUrl(), Math.addExact(term, 1),
					store.verifiedLogEpoch(), store.globalLastEventSeq(), false, reconcileSupport, null);
		}
		var peers = voters.stream().filter(v -> !own.equals(v.storageInstanceId()) && isRemotePeerUrl(v.clusterUrl()))
				.toList();
		int index = voters.stream().map(ClusterVoter::storageInstanceId).sorted().toList().indexOf(own);
		var preference = store.electionPreference(coldBoot, System.currentTimeMillis());
		long jitterMs = retryRound > 0 ? java.util.concurrent.ThreadLocalRandom.current().nextLong(1001L) : 0;
		long delayMicros = Math.round((electionDelayMs(preference, index, voters.size()) + jitterMs) * 1000);
		// Collect this round's authenticated peer states before advertising any pre-vote order.
		var freshHealth = new java.util.HashMap<String, HubHealth>();
		for (HubHealth h : parallelBallot(peers, v -> preVoteHealth(v, proposal)))
			freshHealth.put(h.storageInstanceId(), h);
		campaignHealth.putAll(freshHealth);
		long announcedDelay = taskBallotDelay(delayMicros, retryRound,
				hasNewerTasksAtSameTail(proposal, store.taskHub().stamp()));
		var replies = parallelBallot(peers,
				v -> preVote(v, proposal, announcedDelay, freshHealth.get(v.storageInstanceId())));
		Set<String> reachable = replies.stream().map(r -> r.peer().storageInstanceId()).collect(Collectors.toSet());
		if (!previousReachable.containsAll(reachable))
			campaignDelayMs = 2000;
		previousReachable = reachable;
		List<ClusterVoter> proven = replies.stream().filter(PeerProof::granted).map(PeerProof::peer).toList();
		for (PeerProof reply : replies)
			observedPeerTerm.accumulateAndGet(reply.term(), Math::max);
		// The former Hub may have recovered between discovery and pre-vote. Use only
		// the directly authenticated endpoint, never a leader URL supplied by a third party.
		for (PeerProof proof : replies) {
			HubHealth h = proof.incumbent();
			if (h == null || !h.nodeId().equals(leader) || h.epoch() < leaderEpoch || isSameClusterStaleEpoch(h))
				continue;
			SpokeTransition recovered;
			synchronized (electionLock) {
				if (!sameRound(generation, voters, proposal, leaderEpoch, leader))
					return;
				resetCampaignDelay();
				recovered = transitionToSpokeLocked(h.nodeId(), proof.peer().clusterUrl(), h.epoch(),
						h.storageInstanceId());
			}
			if (recovered.changedLeader())
				completeSpokeTransitionOutsideLock(recovered.leaderNodeId(), recovered.leaderUrl(), false);
			return;
		}
		if (alone && proven.size() < replies.size()) {
			alone().report(refused(replies, proposal.candidateUrl()));
			return;
		}
		Set<String> present = new LinkedHashSet<>(reachable);
		present.add(own);
		boolean withoutMajority = alone && !sets.majority(present);
		java.util.function.Predicate<Set<String>> enough = stores -> sets.majority(stores)
				|| withoutMajority && stores.containsAll(present);
		for (PeerProof reply : replies)
			if (reply.unreachable() && reply.peer().reconcile() != null)
				background(() -> merge().introduce(reply.peer().clusterUrl(), ClusterMerge.CONTACT));
		if (!enough.test(withOwn(proven))) {
			LOG.infof("Pre-vote on %s obtained %d/%d stores (quorum=%d, replies=%d, proposed epoch=%d)", nodeId,
					1 + proven.size(), voters.size(), sets.quorum(), replies.size(), proposal.candidateEpoch());
			var possible = withOwn(
					replies.stream().filter(r -> r.granted() || r.unreachable()).map(PeerProof::peer).toList());
			unreachableRounds = enough.test(possible) ? unreachableRounds + 1 : 0;
			if (unreachableRounds == 1)
				campaignDelayMs = 2000L;
			if (unreachableRounds >= 2) {
				unreachableRounds = 0;
				unreachableUntilMs = System.currentTimeMillis() + 60000L;
				LOG.warnf(
						"Voters could not reach candidate %s. Check the firewall and advertised URL. Pausing campaigns for 60 s.",
						proposal.candidateUrl());
			}
			deferCampaign(leaderEpoch, leader);
			return;
		}
		unreachableRounds = 0;
		// Stagger after proof collection so a dead store does not determine the start order.

		TimeUnit.MICROSECONDS.sleep(announcedDelay);
		final long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(1);
		// A legacy peer can campaign repeatedly between its initial health
		// check and the callback. Refresh terms after the stagger. A changed
		// identity or a lost endpoint invalidates that peer's proof.
		Map<String, String> legacy = new java.util.HashMap<>();
		for (PeerProof proof : replies)
			if (proof.granted() && proof.legacyNode() != null)
				legacy.put(proof.peer().storageInstanceId(), proof.legacyNode());
		if (!legacy.isEmpty()) {
			proven = parallelBallot(proven, peer -> {
				String expected = legacy.get(peer.storageInstanceId());
				if (expected == null)
					return peer;
				HubHealth h = healthAsync(peer.clusterUrl(), 400).join();
				if (h == null || !expected.equals(h.nodeId()) || !proposal.clusterId().equals(h.clusterId())
						|| !peer.storageInstanceId().equals(h.storageInstanceId()))
					return null;
				observedPeerTerm.accumulateAndGet(h.epoch(), Math::max);
				return peer;
			});
			if (!enough.test(withOwn(proven))) {
				deferCampaign(leaderEpoch, leader);
				return;
			}
		}
		synchronized (electionLock) {
			if (!awaitBallotTurn(proposal, leaderEpoch, leader, announcedDelay, deadline)
					|| !tryAcquireLocalHubFileLock())
				return;
		}
		try {
			final VoteRequest ballot;
			synchronized (electionLock) {
				var guard = new TigerTeamStore.CampaignGuard(proposal, generation, voters, this::maySelfVote);
				while (true) {
					if (!awaitBallotTurn(proposal, leaderEpoch, leader, announcedDelay, deadline)
							|| !holdsLocalHubFileLock())
						return;
					// The post-lock cluster, term, log, generation and voter checks share the vote
					// transaction. An incoming request can still register during slow SQLite I/O.
					long next = Math.max(proposal.candidateEpoch(), Math.addExact(observedPeerTerm.get(), 1));
					if (!maySelfVote())
						continue;
					if (store.tryCastPersistedVote(next, nodeId, guard)) {
						epoch = next;
						ballot = proposal.at(next);
						break;
					}
					if (incomingVotes.get() == 0) {
						deferCampaign(leaderEpoch, leader);
						return;
					}
				}
			}

			var responses = parallelBallot(proven, v -> requestVote(v, ballot));
			Set<String> granted = new LinkedHashSet<>();
			granted.add(own);
			for (VoteResponse vote : responses) {
				observedPeerTerm.accumulateAndGet(vote.term(), Math::max);
				if (vote.granted() && vote.term() == ballot.candidateEpoch()
						&& !Boolean.FALSE.equals(vote.reverseVerified())) {
					granted.add(vote.voterStorageId());
				}
			}
			if (withoutMajority) {
				var absent = peers.stream().filter(v -> !reachable.contains(v.storageInstanceId()))
						.map(ClusterVoter::clusterUrl).toList();
				if (healths(absent).stream().anyMatch(h -> proposal.clusterId().equals(h.clusterId()))) {
					alone().report("Another machine answered during the vote. Asking again.");
					return;
				}
				String barrier = alone().barrier();
				if (barrier != null) {
					alone().report(barrier);
					return;
				}
			}
			synchronized (electionLock) {
				var durable = store.readPersistedReplicaState();
				long term = ballot.candidateEpoch();
				if (!enough.test(granted) || observedPeerTerm.get() > term || epoch != term || activeHubEpoch >= term
						|| store.currentPersistedEpoch() != term || durable.votedForEpoch() != term
						|| !nodeId.equals(durable.votedForNodeId()) || !holdsLocalHubFileLock()
						|| !sameRound(generation, voters, ballot, leaderEpoch, leader)) {
					LOG.infof("Discarding ballot on %s at epoch %d (grants=%d, quorum=%d, highest peer term=%d)",
							nodeId, term, granted.size(), sets.quorum(), observedPeerTerm.get());
					deferCampaign(leaderEpoch, leader);
					return;
				}
				Map<String, TigerTeamModel.TaskStamp> reports = new java.util.HashMap<>();
				campaignHealth.forEach((id, h) -> reports.put(id, h.taskState()));
				for (var response : responses)
					reports.put(response.voterStorageId(), response.taskState());
				try {
					promoteSelfToHubLocked(term, granted, reports, alone ? granted.size() : 0);
				} catch (IllegalStateException e) {
					LOG.errorf("This node was elected but does not serve as Hub. %s", e.getMessage());
					deferCampaign(leaderEpoch, leader);
					return;
				}
			}
			announce(peers, ballot.candidateEpoch());
		} finally {
			synchronized (electionLock) {
				if (mode != ClusterMode.HUB)
					releaseLocalHubFileLock();
			}
		}
	}

	private Set<String> withOwn(List<ClusterVoter> peers) {
		Set<String> stores = peers.stream().map(ClusterVoter::storageInstanceId)
				.collect(Collectors.toCollection(LinkedHashSet::new));
		stores.add(store.storageInstanceId());
		return stores;
	}

	/** Says why a vote without a majority failed, and tells the others that a Hub is needed. */
	private String refused(List<PeerProof> replies, String url) {
		List<String> reasons = new ArrayList<>();
		for (PeerProof reply : replies) {
			if (reply.granted())
				continue;
			String name = WorkingAlone.host(reply.peer().nodeId());
			String refusal = String.valueOf(reply.refusal());
			if (!refusal.equals("LIVE_HUB"))
				background(() -> merge().introduce(reply.peer().clusterUrl(), ClusterMerge.NEEDED));
			reasons.add(switch (refusal) {
			case "CANDIDATE_UNREACHABLE" ->
				name + " cannot reach this machine at " + url + ". Check the firewall on this machine.";
			case "LIVE_HUB" -> name + " still follows another Hub.";
			case "OLDER_HISTORY", "OLDER_LOG" -> name + " has newer changes and has to start the Hub.";
			default -> name + " did not vote for this machine (" + refusal + ").";
			});
		}
		return String.join(" ", reasons);
	}

	static long taskBallotDelay(long delayMicros, int round, boolean newer) {
		// Rank 3 can otherwise yield to the stale candidate even while it sleeps.
		return round == 0 && newer ? Math.max(delayMicros + 500_000L, 600_000L) : delayMicros;
	}

	private boolean hasNewerTasksAtSameTail(VoteRequest proposal, TigerTeamModel.TaskStamp local) {
		return campaignHealth.values().stream()
				.anyMatch(peer -> proposal.clusterId().equals(peer.clusterId())
						&& peer.globalLastSeq() == proposal.lastLogSeq() && peer.taskState() != null
						&& TigerTeamTaskReplication.compare(peer.taskState(), local) > 0);
	}

	boolean maySelfVote() {
		return !shuttingDown.get() && incomingVotes.get() == 0
				&& System.currentTimeMillis() - lastVoteGrantedAtMs >= 1500L;
	}

	// Called with electionLock held. The deadline belongs to this campaign, never to an arriving peer.
	private boolean awaitBallotTurn(
		VoteRequest proposal, long leaderEpoch, String leader, long delayMicros, long deadline)
			throws InterruptedException {
		while (!shuttingDown.get() && mode == ClusterMode.SPOKE && verifiedReplicaReady && activeHubEpoch == leaderEpoch
				&& Objects.equals(activeHubNodeId, leader) && proposal.candidateUrl().equals(advertisedClusterUrl())
				&& epoch < proposal.candidateEpoch() && System.currentTimeMillis() - lastVoteGrantedAtMs >= 1500L) {
			long now = System.nanoTime();
			long remaining = deadline - now;
			if (incomingVotes.get() == 0 && (remaining <= 0
					|| grantedOrders.values().stream().noneMatch(order -> order.precedes(proposal, delayMicros, now))))
				return true;
			if (remaining <= 0) {
				deferCampaign(leaderEpoch, leader);
				return false;
			}
			TimeUnit.NANOSECONDS.timedWait(electionLock, remaining);
		}
		return false;
	}

	private void deferCampaign(long leaderEpoch, String leader) {
		synchronized (electionLock) {
			if (mode == ClusterMode.HUB || shuttingDown.get() || activeHubEpoch != leaderEpoch
					|| !Objects.equals(leader, activeHubNodeId))
				return;
			cancelCampaignRetry();
			retryRound++;
			long now = System.currentTimeMillis();
			nextCampaignMs = Math.max(unreachableUntilMs,
					now + campaignDelayMs + java.util.concurrent.ThreadLocalRandom.current().nextLong(1001L));
			campaignDelayMs = Math.min(30000L, 2 * campaignDelayMs);
			long ticket = retryTicket;
			try {
				campaignRetry = clusterScheduler.schedule(() -> triggerFailoverElection(ticket), nextCampaignMs - now,
						TimeUnit.MILLISECONDS);
			} catch (java.util.concurrent.RejectedExecutionException stopping) {
				if (!shuttingDown.get())
					throw stopping;
			}
		}
	}

	// Invalidate even a timer that has been dequeued and is waiting for electionLock.
	private void cancelCampaignRetry() {
		retryTicket++;
		if (campaignRetry != null)
			campaignRetry.cancel(false);
		campaignRetry = null;
	}

	private void resetCampaignDelay() {
		cancelCampaignRetry();
		staleCampaignAt = 0;
		grantedOrders.clear();
		electionLock.notifyAll();
		retryRound = 0;
		lastFailoverAttempt.set(0);
		lastUnreachableHubUrl = "";
		nextCampaignMs = 0;
		campaignDelayMs = 2000L;
		unreachableUntilMs = 0;
		unreachableRounds = 0;
	}

	static long parseDelayMicros(String query) {
		if (query == null || !query.startsWith("delayMicros="))
			return -1;
		String value = query.substring("delayMicros=".length());
		if (value.isEmpty() || value.length() > 7 || !value.chars().allMatch(c -> c >= '0' && c <= '9'))
			return -1;
		long delay = Long.parseLong(value);
		return delay <= 5000000L ? delay : -1;
	}

	private void finishIncomingVote(AtomicBoolean pending) {
		if (!pending.compareAndSet(true, false))
			return;
		incomingVotes.decrementAndGet();
		// Only a dispatch failure needs to notify from the event loop.
		if (Context.isOnEventLoopThread()) {
			Thread.startVirtualThread(this::wakeCampaign);
		} else {
			wakeCampaign();
		}
	}

	private void wakeCampaign() {
		synchronized (electionLock) {
			electionLock.notifyAll();
		}
	}

	/**
	 * Checks the address of a candidate that sends its history too, and reads that history.
	 *
	 * @return null if the candidate does not answer there or is another process
	 */
	private HistorySide candidateHistory(VoteRequest req) {
		var reply = reconcile(req.candidateUrl(), new ReconcileRequest(store.clusterId(), ClusterMerge.EXCHANGE,
				merge().side(null, List.of()), null, false, null), 800);
		var side = reply.side();
		return reply.ok() && side != null && req.candidateStorageId().equals(side.storageId())
				&& req.candidateNodeId().equals(side.nodeId()) ? side : null;
	}

	/** Why the stored epochs and votes of this store rule out a candidate, or null. */
	private static String termObjection(
		VoteRequest req, TigerTeamStore.PersistedReplicaState state, long floor, boolean above) {
		if (!state.readSucceeded())
			return "STATE_UNREADABLE";
		if (req.candidateEpoch() < floor || above && req.candidateEpoch() == floor)
			return "LOWER_TERM";
		return state.votedForEpoch() == req.candidateEpoch() && !state.votedForNodeId().isBlank()
				&& !state.votedForNodeId().equals(req.candidateNodeId()) ? "ALREADY_VOTED" : null;
	}

	/** Why the local history should not be replaced by the candidate's, or null. */
	private String historyObjection(
		VoteRequest req, TigerTeamStore.PersistedReplicaState state, HistorySide candidate) {
		if (candidate != null && candidate.changes() != null && !candidate.terms().isEmpty()) {
			var mine = merge().side(candidate, List.of());
			if (!mine.terms().isEmpty())
				return ClusterMerge.mustNotYield(mine, candidate) ? "OLDER_HISTORY" : null;
		}
		return req.lastLogEpoch() < state.verifiedLogEpoch()
				|| req.lastLogEpoch() == state.verifiedLogEpoch() && req.lastLogSeq() < state.globalLastSeq()
						? "OLDER_LOG" : null;
	}

	/** A vote for a round between two Hubs. Nobody steps down for it. */
	private VoteResponse mergeVote(VoteRequest req) {
		if (req.merge().electorate() == null && !eligibleVoters(req))
			return voteReply(false, false, "NOT_A_VOTER");
		String leader = activeHubNodeId, leaderUrl = activeHubUrl;
		var reverse = healthAsync(req.candidateUrl(), 700);
		String objection = merge().objection(req, leader, leaderUrl);
		HubHealth candidate = reverse.join();
		if (candidate == null || !req.clusterId().equals(candidate.clusterId())
				|| !req.candidateStorageId().equals(candidate.storageInstanceId())
				|| !req.candidateNodeId().equals(candidate.nodeId()))
			return voteReply(false, false, "CANDIDATE_UNREACHABLE");
		if (objection != null)
			return voteReply(false, true, objection);
		synchronized (electionLock) {
			if (shuttingDown.get() || mode == ClusterMode.HUB || !Objects.equals(leader, activeHubNodeId))
				return voteReply(false, true, ClusterMerge.OTHER_HUB);
			// One read for both. Another process of this store may vote in the same round between two reads, and its
			// vote must not look like one for a later epoch.
			var state = store.readPersistedReplicaState();
			objection = termObjection(req, state, state.floor(), state.votedForEpoch() != req.candidateEpoch());
			if (objection == null && !store.tryCastPersistedVote(req.candidateEpoch(), req.candidateNodeId()))
				objection = "VOTE_NOT_STORED";
			if (objection != null)
				return voteReply(false, true, objection);
			lastVoteGrantedAtMs = System.currentTimeMillis();
			electionLock.notifyAll();
			return voteReply(true, true, null);
		}
	}

	private VoteResponse handleVoteRequest(VoteRequest req, boolean preview, long delayMicros) {
		String leader = activeHubUrl;
		long observedLeader = activeHubEpoch;
		if (req == null || req.candidateNodeId() == null || req.candidateNodeId().isBlank()
				|| req.candidateStorageId() == null || req.candidateUrl() == null
				|| !isRemotePeerUrl(req.candidateUrl()) || !store.clusterId().equals(req.clusterId())
				|| req.merge() == null && !eligibleVoters(req) || req.merge() != null && preview) {
			return voteReply(false, false, "NOT_A_VOTER");
		}
		if (refusesOlderCandidate(req.reconcile()))
			return voteReply(false, false, OPERATOR_KEYS_NEEDED);
		if (req.merge() != null)
			return mergeVote(req);
		// No network I/O under electionLock. Verify the candidate itself, not
		// just a successful hello by some process that knows the shared key.
		// One use per granted pre-vote. Never reuse the decision itself.
		ReverseProof proof = reverseProofs.remove(req.candidateStorageId());
		boolean cached = !preview && proof != null && proof.matches(req);
		boolean histories = reconcileSupport != null && req.reconcile() != null;
		var reverse = cached || histories ? CompletableFuture.<HubHealth> completedFuture(null)
				: healthAsync(req.candidateUrl(), 400, 800);
		var exchange = cached || !histories ? CompletableFuture.completedFuture(cached ? proof.history() : null)
				: CompletableFuture.supplyAsync(() -> candidateHistory(req), probes())
						.completeOnTimeout(null, 1000, TimeUnit.MILLISECONDS).exceptionally(e -> null);
		boolean checkLeader = !req.abdicationHandoff() && mode == ClusterMode.SPOKE && isRemotePeerUrl(leader)
				&& !req.candidateNodeId().equals(activeHubNodeId) && !recentlyUnreachable(leader);
		var incumbent = checkLeader ? healthAsync(leader, 400, 800)
				: CompletableFuture.<HubHealth> completedFuture(null);
		HubHealth candidate = reverse.join();
		HistorySide history = exchange.join();
		long checkedAt = System.nanoTime();
		HubHealth live = incumbent.join();
		boolean verified = cached || history != null
				|| candidate != null && req.clusterId().equals(candidate.clusterId())
						&& req.candidateStorageId().equals(candidate.storageInstanceId())
						&& req.candidateNodeId().equals(candidate.nodeId());
		synchronized (electionLock) {
			if (checkLeader && live == null && mode == ClusterMode.SPOKE && observedLeader == activeHubEpoch
					&& Objects.equals(leader, activeHubUrl)) {
				lastUnreachableHubUrl = leader;
				lastHubUnreachableAtMs = System.currentTimeMillis();
			}
			if (!verified) {
				if (mode == ClusterMode.SPOKE)
					// Its next request tells what it holds.
					alone().unreachable(req.candidateStorageId(), req.candidateNodeId(), req.candidateUrl(), null);
				return voteReply(false, false, "CANDIDATE_UNREACHABLE");
			}
			alone().reached(req.candidateStorageId());
			if (shuttingDown.get() || !store.clusterId().equals(req.clusterId()) || !eligibleVoters(req)) {
				return voteReply(false, true, "NOT_A_VOTER");
			}
			long myTerm = Math.max(epoch, store.currentPersistedEpoch());
			// A round decides between this Hub and a candidate that knows them.
			if (!req.abdicationHandoff() && ((mode == ClusterMode.HUB
					&& (histories || store.hasLiveVoterMajority(System.currentTimeMillis())))
					|| !Objects.equals(leader, activeHubUrl) || observedLeader != activeHubEpoch
					|| (live != null && live.mode() == ClusterMode.HUB && req.clusterId().equals(live.clusterId())
							&& !isSameClusterStaleEpoch(live)))) {
				return voteReply(false, true, "LIVE_HUB");
			}
			var state = store.readPersistedReplicaState();
			String objection = termObjection(req, state, myTerm, mode == ClusterMode.HUB);
			if (objection == null)
				objection = historyObjection(req, state, history);
			if (objection != null)
				return voteReply(false, true, objection);
			if (preview) {
				long grantedAt = System.nanoTime();
				grantedOrders.values().removeIf(order -> grantedAt - order.grantedAt() >= TimeUnit.SECONDS.toNanos(5));
				if (delayMicros >= 0)
					grantedOrders.put(req.candidateStorageId(), new PreVoteOrder(req.clusterId(), req.candidateEpoch(),
							req.candidateStorageId(), delayMicros, grantedAt));
				else
					grantedOrders.remove(req.candidateStorageId());
				reverseProofs.entrySet()
						.removeIf(e -> checkedAt - e.getValue().atNanos() >= TimeUnit.SECONDS.toNanos(5));
				reverseProofs.put(req.candidateStorageId(), new ReverseProof(req.clusterId(), req.candidateStorageId(),
						req.candidateNodeId(), req.candidateUrl(), checkedAt, history));
				return voteReply(true, true, null);
			}
			if (!store.tryCastPersistedVote(req.candidateEpoch(), req.candidateNodeId())) {
				return voteReply(false, true, "VOTE_NOT_STORED");
			}
			lastVoteGrantedAtMs = System.currentTimeMillis();
			electionLock.notifyAll();
			epoch = Math.max(epoch, req.candidateEpoch());
			if (mode == ClusterMode.HUB) {
				mode = ClusterMode.SPOKE;
				activeHubNodeId = "";
				replicaFresh = false;
				replicaSync.reset(null);
				activeHubUrl = "";
				stopSpokeReplicationStream();
				store.stopHubPruning();
				store.taskHub().stop();
				withdrawLeadershipLocked();
			}
			store.refreshKnownVoter(req.candidateStorageId(), req.candidateNodeId(), req.candidateUrl());
			return voteReply(true, true, null);
		}
	}

	private boolean eligibleVoters(VoteRequest req) {
		Set<String> members = store.listClusterVoters().stream().map(ClusterVoter::storageInstanceId)
				.collect(Collectors.toSet());
		return members.contains(store.storageInstanceId()) && members.contains(req.candidateStorageId())
				&& !req.candidateStorageId().equals(store.storageInstanceId());
	}

	/** The support level of each Hub this Spoke asked, by node and epoch. */
	private final Map<String, Integer> hubSupport = new ConcurrentHashMap<>();
	private volatile String olderHubWarning;

	/**
	 * TT-12c #4638: a machine that trusts an operator root copies nothing from a Hub that cannot
	 * check signed requests. Its own keys and trust file stay as they are, and it keeps following
	 * that Hub, so a minority does not start elections against a majority.
	 */
	private void refuseOlderHubWhenLocked(ReplicaSync.Leader leader) throws IOException {
		if (!store.operatorLocked())
			return;
		String key = leader.node() + "@" + leader.epoch();
		Integer support = hubSupport.get(key);
		if (support == null) {
			HubHealth h = health(leader.url(), 1200);
			if (h == null || h.mode() != ClusterMode.HUB || !Objects.equals(h.nodeId(), leader.node()))
				throw new IOException("The Hub " + leader.node() + " did not say which version it runs");
			support = h.reconcile() == null ? 0 : h.reconcile().version();
			if (hubSupport.size() > 64)
				hubSupport.clear();
			hubSupport.put(key, support);
		}
		if (checksOperatorRequests(support))
			return;
		String message = "This machine trusts an operator root, but the Hub " + leader.node()
				+ " runs a TigerTeam that cannot check signed operator requests. Nothing is copied from it "
				+ "until it runs TigerTeam 0.8.0 or later.";
		if (!key.equals(olderHubWarning)) {
			olderHubWarning = key;
			LOG.warn(message);
		}
		throw new IOException(message);
	}

	/** The node that this machine follows, or itself as Hub; empty while unknown. */
	String activeHubNodeId() {
		return mode == ClusterMode.HUB ? nodeId : activeHubNodeId;
	}

	/** The warning for the console banner, or null while the Hub can check signed requests. */
	String olderHubWarning() {
		String key = olderHubWarning;
		if (key == null || mode != ClusterMode.SPOKE || !key.equals(activeHubNodeId + "@" + activeHubEpoch))
			return null;
		return "The Hub " + activeHubNodeId + " needs TigerTeam 0.8.0 or later before this machine copies from it.";
	}

	// ── TT-12c §2.4.2: signed operator requests ────────────────────────────

	private volatile OperatorCommandDispatcher operatorDispatcher;
	/**
	 * §2.3.4: the one passkey of a second browser that waits for the operator, in this Hub's
	 * memory.
	 */
	private final OperatorPasskeyPairingService passkeys = new OperatorPasskeyPairingService(
			java.time.InstantSource.system(), () -> mode == ClusterMode.HUB ? activeHubEpoch : -1);

	/** TT-12e: the one QR pairing of a phone, in this Hub's memory. */
	private final OperatorPairingService pairings = new OperatorPairingService(java.time.InstantSource.system(),
			new java.security.SecureRandom(), () -> mode == ClusterMode.HUB ? activeHubEpoch : -1);

	OperatorCommandDispatcher operatorDispatcher() {
		var d = operatorDispatcher;
		if (d == null)
			operatorDispatcher = d = new OperatorCommandDispatcher(store, System::currentTimeMillis, passkeys, pairings,
					new OperatorCommandDispatcher.PairingNetwork() {
						@Override
						public void prepare() {
							startOperatorListenerForPairing();
						}

						@Override
						public List<ClusterVoter> voters() {
							return pairingVoters();
						}
					});
		return d;
	}

	/** For tests, which have no listener for phones: the machines for the QR code. */
	private volatile java.util.function.Supplier<List<ClusterVoter>> pairingVotersForTests;

	void usePairingVoters(java.util.function.Supplier<List<ClusterVoter>> voters) {
		pairingVotersForTests = voters;
	}

	private volatile java.util.function.UnaryOperator<String> operatorPeerForTests;

	/**
	 * For tests: the address that the phone's routes on the TLS listener take a request to come
	 * from.
	 */
	void useOperatorPeerForTests(java.util.function.UnaryOperator<String> peer) {
		operatorPeerForTests = peer;
	}

	/**
	 * §1.1.3: whether a request from {@code peer} may reach the phone's routes on the TLS listener.
	 * The same filter as hello and the pairing routes: private and local addresses, and the ones
	 * the user named.
	 */
	boolean isAllowedOperatorPeer(String peer) {
		var forTests = operatorPeerForTests;
		return NetworkAddressFilter.isAllowedOperatorSource(forTests == null ? peer : forTests.apply(peer),
				namedOperatorSources());
	}

	/** The port of the TLS listener, or 0 without one. */
	int operatorTlsPort() {
		var listener = lanTlsServer;
		return listener == null ? 0 : listener.actualPort();
	}

	/** A phone's key that is not revoked: the phone needs the listener. */
	private boolean hasPairedPhone() {
		try {
			return store.operatorKeys().stream()
					.anyMatch(k -> k.revokedMs() == null && OperatorPairingService.PHONE_KEY_TYPE.equals(k.keyType()));
		} catch (RuntimeException e) {
			// A store that cannot be read yet: the first pairing starts the listener.
			return false;
		}
	}

	/**
	 * §1.1.3 step 5: with {@code operator-tls=auto} the listener for phones starts with the first
	 * pairing. With a cluster token it runs already, and with {@code off} there is none.
	 */
	void startOperatorListenerForPairing() {
		if (isLanModeEnabled() || operatorTlsMode() != OperatorTls.AUTO || lanTlsServer != null)
			return;
		operatorOnly = true;
		startOperatorTlsServer();
	}

	/**
	 * The machines for the QR code. This machine's own addresses are taken from its listener, which
	 * may have started just now, before a heartbeat could report them.
	 */
	List<ClusterVoter> pairingVoters() {
		var forTests = pairingVotersForTests;
		if (forTests != null)
			return forTests.get();
		var voters = store.listClusterVoters();
		String self = store.storageInstanceId();
		String key = machineKeyForHeartbeat();
		List<String> own = operatorAddresses();
		List<ClusterVoter> out = new ArrayList<>();
		boolean seen = false;
		for (ClusterVoter v : voters == null ? List.<ClusterVoter> of() : voters) {
			if (v != null && self.equals(v.storageInstanceId())) {
				seen = true;
				v = new ClusterVoter(v.storageInstanceId(), v.nodeId(), v.clusterUrl(), v.updatedAt(), v.reconcile(),
						v.change(), v.lastContactMs(), key, own);
				// The Hub is the machine that has the pairing, so it comes first.
				out.add(0, v);
				continue;
			}
			out.add(v);
		}
		if (!seen && key != null)
			out.add(0, new ClusterVoter(self, nodeId, localBaseUrl, null, null, null, null, key, own));
		return out;
	}

	// ── TT-12e §4.4: the phone's requests, on the TLS listener only ──

	private static final int MAX_PHONE_PAIRING_BODY = 8 * 1024;
	/** How the phone checks the answer of {@code pair/result}. */
	static final String PAIR_MAC_HEADER = "X-TigerTeam-Pair-Mac";
	private final OperatorRateLimiter phonePairingLimit = new OperatorRateLimiter(System::nanoTime);
	private static final Map<String, Set<String>> PHONE_FIELDS = Map.of("claim",
			Set.of("pairId", "signKey", "approveKey", "deviceName", "commit", "mac"), "reveal",
			Set.of("pairId", "phoneNonce", "signKeySignature", "approveKeySignature"), "result",
			Set.of("pairId", "mac"));

	private void mountPhonePairingRoutes(Router router) {
		for (String op : PHONE_FIELDS.keySet())
			router.post("/api/operator/pair/" + op)
					.handler(io.vertx.ext.web.handler.BodyHandler.create().setBodyLimit(MAX_PHONE_PAIRING_BODY))
					.handler(ctx -> phonePairing(ctx, op));
	}

	private void phonePairing(RoutingContext ctx, String op) {
		SocketAddress remote = ctx.request().remoteAddress();
		String peer = remote == null ? null : remote.hostAddress();
		if (!NetworkAddressFilter.isAllowedOperatorSource(peer, namedOperatorSources())) {
			writeJson(ctx, 403, Map.of("ok", false, "error", "Operator routes are not served to this address"));
			return;
		}
		long wait = phonePairingLimit.tryAcquire("result".equals(op) ? OperatorRateLimiter.Limit.PAIR_RESULT
				: OperatorRateLimiter.Limit.PAIR_CLAIM_REVEAL, peer);
		if (wait > 0) {
			ctx.response().putHeader("Retry-After", Long.toString(wait));
			writeJson(ctx, 429, Map.of("ok", false, "error", "Too many requests", "retryAfterSeconds", wait));
			return;
		}
		String body = ctx.body() == null ? null : ctx.body().asString();
		ctx.vertx().executeBlocking(() -> operatorPairPhone(op, body), false).onSuccess(answer -> {
			ctx.response().putHeader("Cache-Control", "no-store");
			if (!Boolean.TRUE.equals(answer.get("ok"))) {
				Map<String, Object> out = new LinkedHashMap<>(answer);
				out.remove("status");
				writeJson(ctx, answer.get("status") instanceof Number n ? n.intValue() : 500, out);
			} else if ("result".equals(op)) {
				// Exactly the bytes that the MAC covers.
				ctx.response().setStatusCode(200).putHeader("Content-Type", "application/json; charset=utf-8")
						.putHeader(PAIR_MAC_HEADER, str(answer.get("mac")))
						.end(Buffer.buffer(Base64.getUrlDecoder().decode(str(answer.get("body")))));
			} else {
				writeJson(ctx, 200, answer.get("result"));
			}
		}).onFailure(err -> writeError(ctx, err));
	}

	/**
	 * A phone's {@code claim}, {@code reveal} or {@code result}. Only the Hub has the pairing, so a
	 * Spoke passes it on. None changes the database, and the same request again gets the same
	 * answer, so these are not in {@link #MUTATING_RPC_OPS}.
	 */
	Map<String, Object> operatorPairPhone(String op, String bodyJson) {
		if (mode == ClusterMode.HUB)
			return pairPhoneLocally(op, bodyJson);
		if (!checksOperatorRequests(activeHubSupport()))
			return refusalAnswer(new OperatorRefusal(409, "hub_too_old", "The Hub " + activeHubNodeId
					+ " runs a TigerTeam that cannot pair a phone. Update it to 0.8.0 or later."));
		Map<String, Object> args = new LinkedHashMap<>();
		args.put("op", op);
		args.put("body", bodyJson);
		return callHubRpc("operatorPairPhone", args, MAP_OBJ_TYPE, id -> pairPhoneLocally(op, bodyJson));
	}

	private Map<String, Object> pairPhoneLocally(String op, String bodyJson) {
		try {
			if (mode != ClusterMode.HUB)
				throw new OperatorPairingService.EndedException();
			JsonNode body = phoneBody(op, bodyJson);
			String pairId = body.path("pairId").asString();
			Map<String, Object> out = new LinkedHashMap<>();
			out.put("ok", true);
			switch (op) {
			case "claim" -> {
				var claimed = pairings.claim(pairId, bytes(body, "signKey"), bytes(body, "approveKey"),
						body.path("deviceName").asString(), bytes(body, "commit"), bytes(body, "mac"));
				out.put("result", Map.of("deviceId", claimed.deviceId(), "serverNonce",
						Base64.getUrlEncoder().withoutPadding().encodeToString(claimed.serverNonce())));
			}
			case "reveal" -> {
				pairings.reveal(pairId, bytes(body, "phoneNonce"), bytes(body, "signKeySignature"),
						bytes(body, "approveKeySignature"));
				out.put("result", Map.of("ok", true));
			}
			default -> {
				var answer = pairings.poll(pairId, bytes(body, "mac"), state -> phoneResult(pairId, state));
				var b64u = Base64.getUrlEncoder().withoutPadding();
				out.put("body", b64u.encodeToString(answer.body()));
				out.put("mac", b64u.encodeToString(answer.mac()));
			}
			}
			return out;
		} catch (OperatorRefusal r) {
			return refusalAnswer(r);
		} catch (OperatorPairingService.EndedException e) {
			return refusalAnswer(new OperatorRefusal(410, "pairing_ended", e.getMessage()));
		} catch (SecurityException e) {
			return refusalAnswer(new OperatorRefusal(403, "forbidden", e.getMessage()));
		} catch (IllegalStateException e) {
			return refusalAnswer(new OperatorRefusal(409, "conflict", e.getMessage()));
		} catch (IllegalArgumentException e) {
			return refusalAnswer(new OperatorRefusal(400, "bad_request", e.getMessage()));
		}
	}

	/** Strict, with exactly the fields of the request, each a text. */
	private static JsonNode phoneBody(String op, String bodyJson) throws OperatorRefusal {
		JsonNode body;
		try {
			body = OperatorProofs.parseStrict(
					bodyJson == null ? new byte[0] : bodyJson.getBytes(java.nio.charset.StandardCharsets.UTF_8),
					MAX_PHONE_PAIRING_BODY, "body");
		} catch (OperatorProofs.ProofException e) {
			throw new OperatorRefusal(400, "bad_request", e.getMessage());
		}
		Set<String> fields = PHONE_FIELDS.get(op);
		if (fields == null || body == null || !body.isObject())
			throw new OperatorRefusal(400, "bad_request", "The body must be a JSON object.");
		var names = new java.util.HashSet<String>();
		body.propertyNames().forEach(names::add);
		if (!names.equals(fields))
			throw new OperatorRefusal(400, "bad_request", "pair/" + op + " has exactly the fields " + fields);
		for (String f : fields)
			if (!body.get(f).isString())
				throw new OperatorRefusal(400, "bad_request", f + " must be a text");
		return body;
	}

	private static byte[] bytes(JsonNode body, String field) throws OperatorRefusal {
		try {
			return OperatorProofs.b64uDecode(body.path(field).asString(), field);
		} catch (OperatorProofs.ProofException e) {
			throw new OperatorRefusal(400, "bad_request", e.getMessage());
		}
	}

	/**
	 * What the phone reads (TT-12e §4.4). After {@code PAIRED} it has the keys, from which the
	 * phone checks the chain from the root in the QR code to its own two keys.
	 */
	private byte[] phoneResult(String pairId, OperatorPairingService.State state) {
		Map<String, Object> out = new LinkedHashMap<>();
		out.put("state", state.name());
		if (state == OperatorPairingService.State.CANCELLED) {
			try {
				var reason = pairings.status(pairId).reason();
				if (reason != null)
					out.put("reason", reason.name());
			} catch (OperatorPairingService.EndedException e) {
				// Gone in the meantime: the state alone is enough.
			}
		}
		if (state == OperatorPairingService.State.PAIRED) {
			out.put("keys", OperatorRoutes.deviceRows(store.operatorKeys()));
			out.put("names", store.operatorNames());
			var voters = getClusterStatus().voters();
			out.put("machines", voters == null ? List.of() : voters);
		}
		try {
			return mapper.writeValueAsBytes(out);
		} catch (Exception e) {
			throw new IllegalStateException("The pairing result could not be written", e);
		}
	}

	/**
	 * {@code GET /api/operator/pair/:pairId} for the console, after the caller has checked the
	 * signed read. Only the Hub has the pairing.
	 */
	Map<String, Object> operatorPairStatus(String pairId) {
		if (mode == ClusterMode.HUB)
			return pairStatusLocally(pairId);
		return callHubRpc("operatorPairStatus", new LinkedHashMap<>(Map.of("pairId", pairId)), MAP_OBJ_TYPE,
				id -> pairStatusLocally(pairId));
	}

	private Map<String, Object> pairStatusLocally(String pairId) {
		try {
			if (mode != ClusterMode.HUB)
				throw new OperatorPairingService.EndedException();
			Map<String, Object> out = new LinkedHashMap<>();
			out.put("ok", true);
			out.put("result", mapper.convertValue(pairings.status(pairId), Object.class));
			return out;
		} catch (OperatorPairingService.EndedException e) {
			return refusalAnswer(new OperatorRefusal(410, "pairing_ended", e.getMessage()));
		}
	}

	/**
	 * §2.3.4 step 1: a new browser's passkey. This machine checks the possession proof, then the
	 * Hub checks it again and keeps the request in memory.
	 */
	Map<String, Object> operatorPasskeyRequest(String requestJson, OperatorProofs.Origin localOrigin) {
		if (mode == ClusterMode.HUB)
			return passkeyRequestLocally(requestJson, localOrigin);
		try {
			passkeyRequest(requestJson, localOrigin, false);
			if (!checksOperatorRequests(activeHubSupport()))
				throw new OperatorRefusal(409, "hub_too_old", "The Hub " + activeHubNodeId + " (" + activeHubUrl
						+ ") runs a TigerTeam that cannot add a " + "passkey. Update it to 0.8.0 or later.");
		} catch (OperatorRefusal r) {
			return refusalAnswer(r);
		}
		return callHubRpc("operatorPasskeyRequest", new LinkedHashMap<>(Map.of("request", requestJson)), MAP_OBJ_TYPE,
				id -> passkeyRequestLocally(requestJson, localOrigin));
	}

	private Map<String, Object> passkeyRequestLocally(String requestJson, OperatorProofs.Origin origin) {
		try {
			Map<String, Object> out = new LinkedHashMap<>();
			out.put("ok", true);
			out.put("result", mapper.convertValue(passkeyRequest(requestJson, origin, true), Object.class));
			return out;
		} catch (OperatorRefusal r) {
			return refusalAnswer(r);
		}
	}

	private static final Set<String> PASSKEY_REQUEST_FIELDS = Set.of("requestId", "deviceId", "deviceName", "key",
			"possessionProof");
	private static final Set<String> PASSKEY_KEY_FIELDS = Set.of("keyId", "keyType", "level", "publicKeySpki",
			"credentialId", "rpId");

	private static void onlyFields(JsonNode node, Set<String> known, String prefix) throws OperatorRefusal {
		for (String name : node.propertyNames())
			if (!known.contains(name))
				throw new OperatorRefusal(400, "bad_request",
						"The passkey request has an unknown field " + prefix + name + ".");
	}

	/** @return what waits for the operator, or null where only the proof was checked */
	private OperatorPasskeyPairingService.Pending passkeyRequest(
		String requestJson, OperatorProofs.Origin origin, boolean hold) throws OperatorRefusal {
		JsonNode body;
		try {
			body = OperatorProofs.STRICT.readTree(requestJson);
		} catch (RuntimeException e) {
			throw new OperatorRefusal(400, "bad_request", "The passkey request is not valid JSON.");
		}
		if (body == null || !body.isObject() || !body.path("possessionProof").isObject())
			throw new OperatorRefusal(400, "bad_request", "The passkey request needs a possessionProof.");
		// T-122: the contract refuses a field that it does not name, also inside the key.
		onlyFields(body, PASSKEY_REQUEST_FIELDS, "");
		if (body.path("key").isObject())
			onlyFields(body.get("key"), PASSKEY_KEY_FIELDS, "key.");
		OperatorPasskeyPairingService.Request request;
		try {
			var fields = ((tools.jackson.databind.node.ObjectNode) body.deepCopy());
			fields.remove("possessionProof");
			request = mapper.convertValue(fields, OperatorPasskeyPairingService.Request.class);
		} catch (RuntimeException e) {
			throw new OperatorRefusal(400, "bad_request", "The passkey request has unknown or wrong fields.");
		}
		String clusterId = store.clusterId();
		try {
			if (!hold) {
				OperatorPasskeyPairingService.verify(clusterId, request, body.get("possessionProof"), origin);
				return null;
			}
			return passkeys.request(clusterId, request, body.get("possessionProof"), origin, registeredKeys());
		} catch (OperatorProofs.ProofException e) {
			throw new OperatorRefusal(403, "bad_proof", e.getMessage());
		} catch (IllegalArgumentException e) {
			throw new OperatorRefusal(400, "bad_request", e.getMessage());
		} catch (IllegalStateException e) {
			throw new OperatorRefusal(409, "passkey_conflict", e.getMessage());
		}
	}

	private OperatorPasskeyPairingService.Registered registeredKeys() {
		var rows = store.operatorKeys();
		return new OperatorPasskeyPairingService.Registered() {
			@Override
			public boolean device(String deviceId) {
				return rows.stream().anyMatch(k -> k.deviceId().equals(deviceId));
			}

			@Override
			public boolean key(String keyId) {
				return rows.stream().anyMatch(k -> k.keyId().equals(keyId));
			}
		};
	}

	/** For the status of every console: what waits at the Hub, or null. */
	OperatorPasskeyPairingService.Pending pendingPasskey() {
		if (mode == ClusterMode.HUB)
			return passkeys.pending();
		try {
			Map<String, Object> answer = callHubRpc("operatorPasskeyPending", new LinkedHashMap<>(), MAP_OBJ_TYPE,
					id -> passkeyPendingAnswer());
			Object pending = answer == null ? null : answer.get("pending");
			return pending == null ? null : mapper.convertValue(pending, OperatorPasskeyPairingService.Pending.class);
		} catch (RuntimeException e) {
			// An older or unreachable Hub: nothing to show.
			return null;
		}
	}

	private Map<String, Object> passkeyPendingAnswer() {
		Map<String, Object> out = new LinkedHashMap<>();
		out.put("pending", passkeys.pending());
		return out;
	}

	/**
	 * A signed request from the console of this machine. The Hub runs it; a Spoke checks what it
	 * can and forwards the request as it came. The answer is {@code ok} with the result, or the
	 * refusal with its {@code status} and {@code code}, so a Spoke can answer as the Hub did.
	 */
	Map<String, Object> operatorSignedAction(String requestJson, OperatorProofs.Origin localOrigin) {
		if (mode == ClusterMode.HUB)
			return runSignedLocally(requestJson, localOrigin);
		try {
			if (requestJson.getBytes(StandardCharsets.UTF_8).length > OperatorCommandDispatcher.MAX_FORWARDED_BYTES)
				throw new OperatorRefusal(413, "too_large", "A signed request is forwarded with at most 16 KiB.");
			precheckSigned(requestJson);
			if (!checksOperatorRequests(activeHubSupport()))
				throw new OperatorRefusal(409, "hub_too_old",
						"The Hub " + activeHubNodeId + " (" + activeHubUrl + ") runs a TigerTeam that cannot check "
								+ "signed operator requests. Update it to 0.8.0 or later.");
		} catch (OperatorRefusal r) {
			return refusalAnswer(r);
		}
		// The signed requestId is the operator's; the transport has its own (R-4 #5).
		return callHubRpc("operatorSignedAction", new LinkedHashMap<>(Map.of("request", requestJson)), MAP_OBJ_TYPE,
				id -> runSignedLocally(requestJson, localOrigin));
	}

	private Map<String, Object> runSignedLocally(String requestJson, OperatorProofs.Origin origin) {
		try {
			JsonNode request;
			try {
				request = OperatorProofs.STRICT.readTree(requestJson);
			} catch (RuntimeException e) {
				throw new OperatorRefusal(400, "bad_request", "The signed request is not valid JSON.");
			}
			var done = operatorDispatcher().execute(request, origin);
			Map<String, Object> out = new LinkedHashMap<>();
			out.put("ok", true);
			out.put("action", done.action());
			out.put("replayed", done.replayed());
			out.put("result", mapper.convertValue(done.result(), Object.class));
			return out;
		} catch (OperatorRefusal r) {
			return refusalAnswer(r);
		}
	}

	private static Map<String, Object> refusalAnswer(OperatorRefusal r) {
		Map<String, Object> out = new LinkedHashMap<>();
		out.put("ok", false);
		out.put("status", r.status);
		out.put("code", r.code);
		out.put("error", r.getMessage());
		if (r.details != null) {
			out.put("details", r.details);
			// Clients read fields such as nameId at the top (stale_name).
			if (r.details instanceof Map<?, ?> m)
				m.forEach((k, v) -> out.putIfAbsent(String.valueOf(k), v));
		}
		return out;
	}

	/**
	 * §2.4.2 step 1: what a Spoke can refuse at once. A key this machine knows as revoked is
	 * refused here (403); the Hub checks everything again.
	 */
	private void precheckSigned(String requestJson) throws OperatorRefusal {
		OperatorEnrollment.Signed s;
		try {
			s = OperatorEnrollment.signed(OperatorProofs.STRICT.readTree(requestJson), "request");
		} catch (OperatorProofs.ProofException e) {
			throw new OperatorRefusal(OperatorRoutes.proofStatus(e.code), e.code, e.getMessage());
		} catch (RuntimeException e) {
			throw new OperatorRefusal(400, "bad_request", "The signed request is not valid JSON.");
		}
		JsonNode c = s.claims();
		if (!adoptedClusterId().equals(c.path("clusterId").asString(null)))
			throw new OperatorRefusal(400, "bad_request", "The request is signed for another cluster.");
		long ts;
		try {
			ts = OperatorProofs.epochMs(c.get("ts"));
		} catch (OperatorProofs.ProofException e) {
			throw new OperatorRefusal(400, e.code, e.getMessage());
		}
		if (Math.abs(System.currentTimeMillis() - ts) > OperatorProofs.MAX_CLOCK_SKEW_MS)
			throw new OperatorRefusal(400, "clock_skew", "claims.ts is more than 5 minutes from this machine's clock");
		var key = OperatorKeyChain.lookup(store.operatorKeys()).find(c.path("keyId").asString(""));
		if (key != null && key.revokedMs() != null)
			throw new OperatorRefusal(403, "revoked_key", "The key that signed this request is revoked.");
	}

	/** The support level of the Hub this Spoke follows now, or null if it does not say. */
	private Integer activeHubSupport() {
		String key = activeHubNodeId + "@" + activeHubEpoch;
		Integer support = hubSupport.get(key);
		if (support == null && activeHubUrl != null) {
			HubHealth h = health(activeHubUrl, 1200);
			if (h != null && h.mode() == ClusterMode.HUB && Objects.equals(h.nodeId(), activeHubNodeId)) {
				support = h.reconcile() == null ? 0 : h.reconcile().version();
				if (hubSupport.size() > 64)
					hubSupport.clear();
				hubSupport.put(key, support);
			}
		}
		return support;
	}

	/** A vote refused because the candidate could not check signed operator requests. */
	static final String OPERATOR_KEYS_NEEDED = "OPERATOR_KEYS_NEEDED";

	/**
	 * TT-12c #3688 #1: once this machine trusts an operator root, it never helps a store elect
	 * itself that cannot check signed requests. That Hub would take unsigned writes again.
	 */
	private boolean refusesOlderCandidate(Integer candidateSupport) {
		return !checksOperatorRequests(candidateSupport) && store.operatorLocked();
	}

	/** Whether a store with this support level checks signed operator requests (TT-12c). */
	static boolean checksOperatorRequests(Integer support) {
		return support != null && support >= ClusterMerge.PAIRED_OPERATOR_KEYS;
	}

	private VoteResponse voteReply(boolean granted, boolean reverse, String reason) {
		return new VoteResponse(granted, Math.max(epoch, store.currentPersistedEpoch()), store.storageInstanceId(),
				activeHubNodeId, activeHubUrl, reverse, reason, store.taskHub().stamp());
	}

	private void withdrawLeadershipLocked() {
		for (HttpServerResponse stream : hubStreams) {
			if (hubStreams.remove(stream))
				stream.end();
		}
		TigerTeamMdnsService mdns = mdnsService;
		if (mdns != null)
			mdns.clearAdvertisedHubAndSendGoodbye();
		releaseHubLeaseFileIfOwned();
		releaseLocalHubFileLock();
	}

	CompletableFuture<HubHealth> healthAsync(String url, long millis) {
		return healthAsync(url, millis, millis);
	}

	private CompletableFuture<HubHealth> healthAsync(String url, long millis, long budget) {
		return CompletableFuture.supplyAsync(() -> probeHubHealthShort(url, Duration.ofMillis(millis)), probes())
				.completeOnTimeout(null, budget, TimeUnit.MILLISECONDS).exceptionally(ex -> null);
	}

	/** The vote came after a check of the own Hub or with its permission. */
	private boolean votedFor(HubHealth h) {
		var state = store.readPersistedReplicaState();
		return state.votedForEpoch() == h.epoch() && h.nodeId().equals(state.votedForNodeId());
	}

	private void handleLeaderAnnouncement(LeaderAnnouncement ann) {
		if (ann == null || ann.leaderNodeId() == null || ann.leaderUrl() == null || nodeId.equals(ann.leaderNodeId())
				|| !isCompatibleCluster(ann.clusterId())) {
			return;
		}
		String leaderUrl = stripTrailingSlash(ann.leaderUrl());
		if (isOwnLocalUrl(leaderUrl)) {
			return;
		}
		HubHealth h = probeHubHealthShort(leaderUrl, Duration.ofMillis(1200));
		if (h == null || h.mode() != ClusterMode.HUB || !isCompatibleCluster(h.clusterId())
				|| !ann.leaderNodeId().equals(h.nodeId())) {
			return;
		}
		if (reconcileSupport != null && (h.reconcile() != null || mode == ClusterMode.HUB)) {
			if (mode == ClusterMode.HUB) {
				if (join(leaderUrl, h))
					return;
				if (h.reconcile() == null) {
					meetOlder(leaderUrl, h);
					return;
				}
			} else if (!h.nodeId().equals(activeHubNodeId) && !votedFor(h)) {
				considerHub(leaderUrl, h);
				return;
			}
		}
		long minObservedLeaderEpoch = (mode == ClusterMode.HUB) ? Math.max(this.epoch, store.lastObservedLeaderEpoch())
				: store.lastObservedLeaderEpoch();
		if (h.epoch() < minObservedLeaderEpoch) {
			return;
		}
		if (mode == ClusterMode.HUB && h.epoch() == this.epoch && !outranks(h.epoch(), h.globalLastSeq(), h.nodeId(),
				this.epoch, store.globalLastEventSeq(), nodeId)) {
			return;
		}
		String resolvedStorageId = (h.storageInstanceId() != null && !h.storageInstanceId().isBlank())
				? h.storageInstanceId() : ann.leaderStorageId();
		if (resolvedStorageId != null && !resolvedStorageId.isBlank()) {
			store.refreshKnownVoter(resolvedStorageId, ann.leaderNodeId(), leaderUrl);
		}
		becomeSpoke(ann.leaderNodeId(), leaderUrl, h.epoch(), resolvedStorageId);
	}

	private void periodicClusterMaintenance() {
		if (shuttingDown.get()) {
			return;
		}
		if (mode != ClusterMode.HUB)
			advertiseVoter();
		background(this::reportSavedHistories);
		if (mode == ClusterMode.HUB) {
			// 1. If explicit TIGERTEAM_HUB_URL was configured and we promoted during an outage, re-probe it!
			Optional<String> configuredUrl = config.hubUrl();
			if (configuredUrl.isPresent() && !configuredUrl.get().isBlank()) {
				String candidateUrl = stripTrailingSlash(configuredUrl.get().trim());
				if (!isOwnLocalUrl(candidateUrl)) {
					HubHealth h = healthAsync(candidateUrl, 700).join();
					if (h != null && h.mode() == ClusterMode.HUB && !nodeId.equals(h.nodeId())
							&& isCompatibleCluster(h.clusterId()) && !join(candidateUrl, h)) {
						meetOlder(candidateUrl, h);
						if (mode != ClusterMode.HUB)
							return;
					}
				}
			}

			// 2. Check shared hub.json (using full outranks tie-break so equal-epoch races also converge!)
			HubLeaseFile lease = readHubLeaseFile();
			if (lease != null && !nodeId.equals(lease.nodeId()) && isRemotePeerUrl(lease.url())
					&& isLocalProtocolCompatibleWith(lease.protocolVersion(), lease.minProtocolVersion())) {
				HubHealth h = healthAsync(lease.url(), 700).join();
				if (h != null && h.mode() == ClusterMode.HUB && !nodeId.equals(h.nodeId())
						&& isCompatibleCluster(h.clusterId())
						&& isLocalProtocolCompatibleWith(h.protocolVersion(), h.minProtocolVersion())
						&& (!holdsLocalHubFileLock() || outranks(h.epoch(), h.globalLastSeq(), h.nodeId(), this.epoch,
								store.globalLastEventSeq(), this.nodeId))) {
					LOG.infof("Stepping down from HUB to SPOKE via hub.json lease (leader=%s, epoch=%d)", h.nodeId(),
							h.epoch());
					becomeSpoke(h.nodeId(), lease.url(), h.epoch(), h.storageInstanceId());
					return;
				}
			}

			// 3. Check replicated cluster_voters peer endpoints so rejoined partitions converge to a single Hub
			HubCandidate voterHub = findBestReachableVoterHub(null, null);
			if (voterHub != null) {
				meetOlder(voterHub.url(), voterHub.health());
				if (mode != ClusterMode.HUB)
					return;
			}
			store.upsertClusterVoter(store.storageInstanceId(), nodeId, advertisedClusterUrl(), reconcileSupport);
			writeHubLeaseFile();
			updateMdnsAdvertisement();
		}
	}

	private void advertiseVoter() {
		var mdns = mdnsService;
		if (mdns != null && withoutLanPort)
			mdns.setAdvertisedVoter(null);
		else if (mdns != null && lan.port() > 0 && !shuttingDown.get()) {
			mdns.setAdvertisedVoter(new TigerTeamMdnsService.AdvertisedVoter(nodeId, store.storageInstanceId(),
					hostLabel, lan.port(), localProtocolVersion, localMinProtocolVersion));
		}
	}

	// Called before taking electionLock. A campaign only waits for missing solicited replies.
	private void prepareDiscovery(int waitMs, boolean campaign) {
		var mdns = mdnsService;
		if (mdns == null || shuttingDown.get())
			return;
		mdns.sendDiscoveryQuery();
		if (waitMs > 0) {
			var hints = mdns.discoveredVoters();
			boolean missing = !campaign || store.listClusterVoters().stream()
					.anyMatch(v -> !v.storageInstanceId().equals(store.storageInstanceId())
							&& hints.stream().noneMatch(h -> v.storageInstanceId().equals(h.storageInstanceId())));
			if (missing) {
				try {
					Thread.sleep(waitMs);
				} catch (InterruptedException e) {
					Thread.currentThread().interrupt();
					return;
				}
			}
		}
		refreshAdvertisedVoters(mdns.discoveredVoters());
	}

	private boolean changedHint(ClusterVoter voter, TigerTeamMdnsService.VoterHint h) {
		return voter != null && h.expiresAt().isAfter(Instant.now()) && isRemotePeerUrl(h.baseUrl())
				&& !nodeId.equals(h.nodeId()) && !recentlyUnreachable(h.baseUrl())
				&& !(h.nodeId().equals(voter.nodeId()) && h.baseUrl().equals(voter.clusterUrl()))
				&& isLocalProtocolCompatibleWith(h.protocolVersion(), h.minProtocolVersion());
	}

	// Check both the suggested and the configured addresses concurrently. A working
	// overlay address takes precedence over a new hint from a different interface.
	void refreshAdvertisedVoters(List<TigerTeamMdnsService.VoterHint> hints) {
		if (hints.isEmpty() || mode == ClusterMode.HUB || shuttingDown.get())
			return;
		String cluster = store.clusterId();
		long generation = store.voterGeneration();
		Map<String, ClusterVoter> known = store.listClusterVoters().stream()
				.filter(v -> !store.storageInstanceId().equals(v.storageInstanceId()))
				.collect(Collectors.toMap(ClusterVoter::storageInstanceId, v -> v));
		var order = java.util.Comparator
				.comparing((TigerTeamMdnsService.VoterHint h) -> TigerTeamStore.loopbackUrl(h.baseUrl()))
				.thenComparing(h -> !h.nodeId().equals(known.get(h.storageInstanceId()).nodeId()))
				.thenComparing(h -> !h.baseUrl().endsWith(":" + DEFAULT_LAN_PORT))
				.thenComparing(TigerTeamMdnsService.VoterHint::expiresAt, java.util.Comparator.reverseOrder());
		var candidates = hints.stream().filter(h -> changedHint(known.get(h.storageInstanceId()), h)).sorted(order)
				.limit(64).toList();
		Map<String, CompletableFuture<HubHealth>> checks = new LinkedHashMap<>();
		for (var hint : candidates) {
			checks.computeIfAbsent(hint.baseUrl(), url -> healthAsync(url, 700));
			String current = known.get(hint.storageInstanceId()).clusterUrl();
			if (isRemotePeerUrl(current) && !recentlyUnreachable(current))
				checks.computeIfAbsent(current, url -> healthAsync(url, 700));
		}
		Map<String, TigerTeamMdnsService.VoterHint> updates = new LinkedHashMap<>();
		for (var hint : candidates) {
			String id = hint.storageInstanceId();
			HubHealth response = checks.get(hint.baseUrl()).join();
			if (response == null || !cluster.equals(response.clusterId()) || !id.equals(response.storageInstanceId())
					|| !hint.nodeId().equals(response.nodeId()))
				continue;
			var existing = checks.get(known.get(id).clusterUrl());
			HubHealth current = existing == null ? null : existing.join();
			if (current != null && cluster.equals(current.clusterId()) && id.equals(current.storageInstanceId()))
				continue;
			updates.putIfAbsent(id, hint);
		}
		if (updates.isEmpty())
			return;
		synchronized (electionLock) {
			if (shuttingDown.get() || mode == ClusterMode.HUB || !cluster.equals(store.clusterId())
					|| generation != store.voterGeneration())
				return;
			for (var voter : store.listClusterVoters()) {
				var h = updates.get(voter.storageInstanceId());
				if (h != null && voter.equals(known.get(voter.storageInstanceId())) && changedHint(voter, h))
					store.refreshKnownVoter(h.storageInstanceId(), h.nodeId(), h.baseUrl());
			}
		}
	}

	private void updateMdnsAdvertisement() {
		TigerTeamMdnsService mdns = this.mdnsService;
		if (mdns == null || mode != ClusterMode.HUB) {
			return;
		}
		advertiseVoter();
		if (lan.port() > 0) {
			mdns.setAdvertisedHub(new AdvertisedHub(nodeId, hostLabel, "https", lan.port(), epoch,
					store.globalLastEventSeq(), PlatformInfo.localOs(), PlatformInfo.localArch(), true,
					localProtocolVersion, localMinProtocolVersion));
		} else if (localHttpPort > 0) {
			mdns.setAdvertisedHub(new AdvertisedHub(nodeId, hostLabel, "http", localHttpPort, epoch,
					store.globalLastEventSeq(), PlatformInfo.localOs(), PlatformInfo.localArch(),
					configuredAuthToken().isPresent(), localProtocolVersion, localMinProtocolVersion));
		}
	}

	private static Long parseVersion(String text) {
		try {
			long v = Long.parseLong(text.trim());
			return v < 0 ? null : v;
		} catch (NumberFormatException ignored) {
			return null;
		}
	}

	static Long streamVersion(JsonNode value) {
		if (!value.isNumber())
			return parseVersion(value.asString(""));
		long version = value.asLong(-1);
		return version < 0 ? null : version;
	}

	void syncBeforeWait(int timeoutSeconds) {
		replicaSync.beforeWait(streamConnected && replicaFresh, timeoutSeconds);
	}

	void syncSnapshotFromActiveHub() {
		syncSnapshotFromActiveHub(false);
	}

	private void syncSnapshotFromActiveHub(boolean strict) {
		replicaSync.await(false, strict);
	}

	private boolean current(ReplicaSync.Leader leader) {
		return leader != null && leader == replicaSync.leader() && mode == ClusterMode.SPOKE && !shuttingDown.get()
				&& leader.epoch() == activeHubEpoch && leader.node().equals(activeHubNodeId);
	}

	private boolean fresh(TigerTeamStore.ReplicaHead head, ReplicaSync.Leader leader) {
		return head.fresh(leader.epoch()) && head.from(leaderStorage, leader.epoch());
	}

	// This runs even when EventHub has no sessions or subscribers.
	private boolean inspectReplica(ReplicaSync.Leader leader) {
		if (!current(leader) || sharedStorageWithHub)
			return false;
		var head = store.replicaHead();
		synchronized (electionLock) {
			if (!current(leader))
				return false;
			heartbeatHead = head;
			if (!fresh(head, leader)) {
				if (replicaFresh && head.stale() && warnedEpoch != leader.epoch()) {
					warnedEpoch = leader.epoch();
					LOG.warn(
							"An older tigerteam process writes to this database. Restart it with the current version.");
				}
				replicaFresh = false;
				return true;
			}
			if (head.incomplete() || !replicaFresh || !store.taskHub().issue().equals(head.error())) {
				store.taskHub().adopt(head);
				return true;
			}
			return false;
		}
	}

	/**
	 * While a change of the voters is pending, an election needs more stores. So the Hub should not
	 * have to wait for the next regular heartbeat.
	 */
	private void confirmVoterChange() {
		if (sharedStorageWithHub)
			return;
		try {
			heartbeats().execute(() -> {
				if (!shuttingDown.get() && store.listClusterVoters().stream().anyMatch(v -> v.change() != null))
					sendOrRecordHeartbeat();
			});
		} catch (java.util.concurrent.RejectedExecutionException stopping) {
			LOG.debug("No voter confirmation during shutdown");
		}
	}

	private ReplicaSync.Result synchronizeReplica(ReplicaSync.Demand demand) throws Exception {
		var leader = demand.leader();
		if (!current(leader))
			throw new IOException("Hub changed");
		if (sharedStorageWithHub)
			return sharedReplica(leader);
		long target = demand.version();
		boolean legacy = target < 0;
		if (leaderStorage.isEmpty() || leaderCluster.isEmpty() || demand.unknown() > 0) {
			var health = probeHubHealthStrict(leader.url());
			if (health.mode() != ClusterMode.HUB || !leader.node().equals(health.nodeId())
					|| health.epoch() != leader.epoch()) {
				clusterScheduler.execute(this::reconcileLeaderConflict);
				throw new IOException("Hub changed during health check");
			}
			synchronized (electionLock) {
				if (!current(leader))
					throw new IOException("Hub changed");
				leaderStorage = health.storageInstanceId() == null ? "" : health.storageInstanceId();
				sharedStorageWithHub = store.storageInstanceId().equals(leaderStorage);
				leaderCluster = health.clusterId() == null ? "" : health.clusterId();
			}
			if (sharedStorageWithHub)
				return sharedReplica(leader);
			if (health.stateVersion() != null) {
				target = Math.max(target, health.stateVersion());
				legacy = false;
			}
		}
		long floor = target;
		boolean versioned = !legacy;
		long started = System.nanoTime();
		while (current(leader)) {
			var head = store.replicaHead();
			if (covered(head, demand, floor) && !demand.maintenance())
				return reuse(leader, head, !versioned, demand.unknown() > 0);
			// The import checks this again under the writer lock. This only avoids a useless download.
			if (localHubActive(store.dataDirPath()))
				throw localHubOwnsRows();
			var result = ReplicaSync.withLock(store.dataDirPath(), path -> syncLocked(demand, floor, path));
			if (result != null)
				return result;
			// Without a version fence the file lock is mandatory even after the timeout.
			if (versioned && System.nanoTime() - started >= TimeUnit.SECONDS.toNanos(35) && !head.incomplete()
					&& !head.stale())
				return fetchReplica(leader, "lock timeout", true);
			Thread.sleep(100);
		}
		throw new IOException("Hub changed while awaiting replica lock");
	}

	private ReplicaSync.Result sharedReplica(ReplicaSync.Leader leader) throws IOException {
		synchronized (electionLock) {
			if (!current(leader))
				throw new IOException("Hub changed");
			var head = store.replicaHead();
			if (head.localHub() != leader.epoch())
				throw new IOException("Shared store has a different Hub epoch");
			if (head.pending() != 0) {
				store.clearSharedStoragePendingSyncAtOrBelow(leader.epoch());
				head = store.replicaHead();
			}
			if (head.localHub() != leader.epoch() || head.pending() != 0)
				throw new IOException("Shared store changed leadership");
			acceptProof(leader, head, true);
			sharedSyncs.incrementAndGet();
			lastSyncAt = Instant.now().toString();
			eventHub.onReplicatedSnapshotApplied();
			return new ReplicaSync.Result(head.version(), head.tail(), false);
		}
	}

	private boolean covered(TigerTeamStore.ReplicaHead head, ReplicaSync.Demand demand, long target) {
		if (!fresh(head, demand.leader()) || head.tail() < demand.seq())
			return false;
		return target >= 0 ? head.version() >= target : demand.unknown() == 0 && demand.seq() >= 0;
	}

	private ReplicaSync.Result reuse(
		ReplicaSync.Leader leader, TigerTeamStore.ReplicaHead head, boolean legacy, boolean checked)
			throws IOException {
		synchronized (electionLock) {
			if (!current(leader))
				throw new IOException("Hub changed");
			acceptProof(leader, head, false);
			if (checked)
				unchangedSyncs.incrementAndGet();
			else
				siblingSyncs.incrementAndGet();
			lastSyncAt = Instant.now().toString();
		}
		eventHub.onReplicatedSnapshotApplied();
		return new ReplicaSync.Result(head.version(), head.tail(), legacy);
	}

	private void acceptProof(ReplicaSync.Leader leader, TigerTeamStore.ReplicaHead head, boolean shared) {
		heartbeatHead = head;
		verifiedReplicaReady = shared || head.proven(leader.epoch()) && head.from(leaderStorage, leader.epoch());
		if (verifiedReplicaReady) {
			verifiedLeaderNodeId = leader.node();
			verifiedLocalSeq = head.tail();
			provenLeader = leader;
		}
		replicaFresh = shared || fresh(head, leader);
		if (head.epoch() == leader.epoch())
			store.taskHub().adopt(head);
	}

	private ReplicaSync.Result syncLocked(ReplicaSync.Demand demand, long floor, Path path) throws Exception {
		var leader = demand.leader();
		if (!current(leader))
			throw new IOException("Hub changed");
		var head = store.replicaHead();
		boolean fresh = fresh(head, leader);
		if (!fresh)
			// The periodic check does not run while a sync is pending or waits for its next try.
			synchronized (electionLock) {
				if (current(leader))
					replicaFresh = false;
			}
		boolean covered = covered(head, demand, floor);
		boolean maintenanceOnly = demand.maintenance() && demand.unknown() == 0 && demand.version() < 0
				&& demand.seq() < 0;
		boolean sameEpoch = head.epoch() == leader.epoch();
		boolean repair = sameEpoch && (head.stale() || head.source().isEmpty());
		boolean otherHub = sameEpoch && !repair && !head.from(leaderStorage, leader.epoch());
		long now = System.currentTimeMillis();
		var attempts = ReplicaSync.Attempts.read(path);
		boolean retry = false;
		// Decide this once. The task backup below would otherwise use up the turn of the other Hub's rows.
		boolean backupDue = attempts.canBackup(now);
		if (head.incomplete() && backupDue) {
			attempts = new ReplicaSync.Attempts(now, attempts.repair());
			attempts.save(path);
			retry = store.retryTaskBackup();
		}
		if (!retry && maintenanceOnly && fresh && head.incomplete() && replicaFresh)
			return new ReplicaSync.Result(head.version(), head.tail(), floor < 0, false);
		if (!retry && (covered || maintenanceOnly && fresh))
			return reuse(leader, head, floor < 0 && !maintenanceOnly, false);
		if (repair) {
			if (!attempts.canRepair(now))
				throw new IOException("Waiting for stale replica repair interval");
			new ReplicaSync.Attempts(attempts.backup(), now).save(path);
		}
		if (otherHub) {
			// Another process on this file follows a different Hub of the same epoch. Without a pause, both
			// would replace the rows, and perhaps copy the database, several times per second.
			if (provenLeader == leader && !backupDue)
				throw new IOException(
						"Another process on this database follows a different Hub in epoch " + leader.epoch());
			attempts = new ReplicaSync.Attempts(now, attempts.repair());
			attempts.save(path);
		}
		var result = fetchReplica(leader,
				retry ? "task backup retry"
						: repair ? "older writer"
								: otherHub ? "other Hub"
										: floor < 0 ? "unversioned Hub" : sameEpoch ? "new version" : "new epoch",
				!retry && !repair && floor >= 0);
		if (!head.incomplete() && store.replicaHead().incomplete())
			new ReplicaSync.Attempts(System.currentTimeMillis(), repair ? now : attempts.repair()).save(path);
		return result;
	}

	private record Download<T>(T data, long bytes) {
	}

	private <T> Download<T> downloadReplica(ReplicaSync.Leader leader, String path, Class<T> type) throws Exception {
		boolean delta = type == byte[].class;
		var response = sendClusterRequest(leader.url(), "GET", path, null, Duration.ofSeconds(30),
				HttpResponse.BodyHandlers.ofInputStream(), leader.node(), leader.epoch(),
				Map.of("Accept-Encoding", "gzip", CAPABILITY, "1"));
		T answer;
		var wire = new SnapshotPublisher.WireInput(response.body());
		try (wire) {
			// An older or incompatible Hub may lack the route or reject this query shape.
			if (delta && (response.statusCode() == 404 || response.statusCode() == 400))
				return new Download<>(null, 0);
			if (response.statusCode() != 200) {
				if (response.statusCode() == 409 && current(leader))
					clusterScheduler.execute(this::reconcileLeaderConflict);
				// Do not retry a rejected request against a different endpoint.
				if (delta && response.statusCode() < 500 && response.statusCode() != 408)
					throw new IllegalStateException("Delta HTTP " + response.statusCode());
				throw new IOException((delta ? "Delta HTTP " : "Snapshot HTTP ") + response.statusCode());
			}
			boolean gzip = response.headers().firstValue("Content-Encoding").orElse("").equalsIgnoreCase("gzip");
			var timeout = clusterScheduler.schedule(() -> {
				try {
					wire.close();
				} catch (IOException ignored) {
				}
			}, 30, TimeUnit.SECONDS);
			try (var decoded = SnapshotPublisher.decoded(wire, gzip,
					delta ? ReplicaDelta.MAX_BYTES : 512L * 1024 * 1024)) {
				// Read the bounded delta body before parsing. A timeout in the middle
				// of a JSON value is a transport failure, not a malformed answer.
				answer = delta ? type.cast(decoded.readAllBytes()) : mapper.readValue(decoded, type);
			} finally {
				timeout.cancel(false);
			}
		}
		return new Download<>(answer, wire.bytes());
	}

	private void requireReplicaLeader(ReplicaSync.Leader leader, String sender, long term) throws IOException {
		if (!current(leader))
			throw new IOException("Hub changed during replication");
		if (!leader.node().equals(sender) || leader.epoch() != term) {
			verifiedReplicaReady = replicaFresh = false;
			clusterScheduler.execute(this::reconcileLeaderConflict);
			throw new IOException("Replication answer came from another leader or epoch");
		}
	}

	private ReplicaSync.Result fetchReplica(ReplicaSync.Leader leader, String reason, boolean allowDelta)
			throws Exception {
		refuseOlderHubWhenLocked(leader);
		boolean stamp = true;
		for (int attempt = 0; attempt < 3; attempt++) {
			if (!current(leader))
				throw new IOException("Hub changed before replica request");
			var head = store.replicaHead();
			if (deltaFallback.disabled() != null) {
				reason = deltaFallback.disabled();
				break;
			}
			if (!allowDelta || !fresh(head, leader) || !head.clusterId().equals(leaderCluster))
				break;
			var request = ReplicaDelta.Request.from(head, stamp).withOperatorDigest(store.operatorDigest())
					.withNamesDigest(store.operatorNamesDigest());
			Download<byte[]> download;
			try {
				download = replicaSync.download(leader, () -> downloadReplica(leader, request.path(), byte[].class));
			} catch (IOException transport) {
				if (!current(leader) || Thread.currentThread().isInterrupted() || !deltaFallback.failedTransport())
					throw transport;
				reason = "delta transport " + transport.getClass().getSimpleName();
				break;
			}
			received.addAndGet(download.bytes());
			if (download.data() == null) {
				deltaFallback.missing();
				reason = deltaFallback.disabled();
				break;
			}
			JsonNode json;
			boolean unchanged;
			TigerTeamModel.ClusterDelta delta;
			try {
				json = mapper.readTree(download.data());
				if (json == null || !json.isObject())
					throw new IllegalArgumentException("Missing delta answer");
				if (json.path("full").asBoolean(false)) {
					reason = json.path("reason").asString("Hub requested snapshot");
					break;
				}
				unchanged = json.path("unchanged").asBoolean(false);
				delta = unchanged ? null : mapper.treeToValue(json, TigerTeamModel.ClusterDelta.class);
			} catch (RuntimeException malformed) {
				reason = failedDelta(leader, malformed);
				break;
			}
			synchronized (electionLock) {
				requireReplicaLeader(leader, json.path("hubNodeId").asString(""), json.path("hubEpoch").asLong(-1));
				if (unchanged) {
					head = store.replicaHead();
					if (!request.confirms(head, leaderStorage)
							|| json.path("stateVersion").asLong(-1) != request.version()) {
						reason = "unverified unchanged";
						break;
					}
					acceptProof(leader, head, false);
					unchangedSyncs.incrementAndGet();
				} else {
					ReplicaDelta.Outcome outcome;
					try {
						outcome = store.importDelta(delta, request);
					} catch (java.sql.SQLException | RuntimeException failure) {
						reason = failedDelta(leader, failure);
						break;
					}
					if (outcome == ReplicaDelta.Outcome.RETRY_TASKS) {
						stamp = false;
						continue;
					}
					if (outcome == ReplicaDelta.Outcome.RETRY)
						continue;
					if (outcome == ReplicaDelta.Outcome.LOCAL_HUB)
						throw localHubOwnsRows();
					if (outcome != ReplicaDelta.Outcome.APPLIED && outcome != ReplicaDelta.Outcome.ALREADY_CURRENT) {
						if (outcome == ReplicaDelta.Outcome.DIGEST_MISMATCH || outcome == ReplicaDelta.Outcome.GAP)
							deltaFallback.mismatch();
						reason = "delta " + outcome;
						break;
					}
					head = store.replicaHead();
					acceptProof(leader, head, false);
					if (!replicaFresh || head.version() < delta.stateVersion() || head.tail() < delta.globalLastSeq()) {
						replicaFresh = false;
						throw new IOException("Replica changed after delta");
					}
					deltaSyncs.incrementAndGet();
					offerOperatorKeys(leader, delta.operatorKeys());
				}
				lastSyncAt = Instant.now().toString();
			}
			eventHub.onReplicatedSnapshotApplied();
			LOG.debugf("Replica %s from %s (%d wire bytes, epoch %d, version %d, seq %d)",
					unchanged ? "unchanged" : "delta", leader.node(), download.bytes(), leader.epoch(), head.version(),
					head.tail());
			return new ReplicaSync.Result(head.version(), head.tail(), false);
		}
		if (!current(leader))
			throw new IOException("Hub changed before snapshot fallback");
		if (Thread.currentThread().isInterrupted())
			throw new InterruptedException("Replica worker interrupted");
		deltaFallback.beforeFull();
		return fetchFull(leader, reason);
	}

	private String failedDelta(ReplicaSync.Leader leader, Exception failure) throws Exception {
		if (!current(leader) || Thread.currentThread().isInterrupted() || ReplicaDelta.busy(failure))
			throw failure;
		deltaFallback.mismatch();
		return "delta " + failure.getClass().getSimpleName();
	}

	private ReplicaSync.Result fetchFull(ReplicaSync.Leader leader, String reason) throws Exception {
		var download = replicaSync.download(leader,
				() -> downloadReplica(leader, "/api/cluster/snapshot", ClusterSnapshot.class));
		ClusterSnapshot snapshot = download.data();
		long bytes = download.bytes();
		received.addAndGet(bytes);
		TigerTeamStore.ReplicaHead head;
		synchronized (electionLock) {
			requireReplicaLeader(leader, snapshot.hubNodeId(), snapshot.hubEpoch());
			String previous = store.clusterId();
			var outcome = store.importClusterSnapshotWithOutcome(snapshot);
			if (outcome == SnapshotImportOutcome.LOCAL_HUB)
				throw localHubOwnsRows();
			// The answer itself names its store. The announcement of this leader may have left it out.
			leaderStorage = snapshot.hubStorageInstanceId() == null ? "" : snapshot.hubStorageInstanceId().trim();
			head = store.replicaHead();
			if (outcome == SnapshotImportOutcome.REJECTED_STALE) {
				verifiedReplicaReady = replicaFresh = false;
				clusterScheduler.execute(this::reconcileLeaderConflict);
				throw new IOException("Rejected stale snapshot");
			}
			if (outcome == SnapshotImportOutcome.APPLIED || outcome == SnapshotImportOutcome.ALREADY_CURRENT)
				offerOperatorKeys(leader, snapshot.operatorKeys());
			if (outcome == SnapshotImportOutcome.SHARED_STORAGE) {
				if (head.localHub() != leader.epoch())
					throw new IOException("Unexpected shared storage epoch");
				sharedStorageWithHub = true;
			}
			acceptProof(leader, head, sharedStorageWithHub);
			if (!previous.equals(head.clusterId()))
				epoch = Math.max(store.currentPersistedEpoch(), leader.epoch());
			if (!verifiedReplicaReady || !replicaFresh
					|| snapshot.stateVersion() != null && head.version() < snapshot.stateVersion()
					|| head.tail() < snapshot.globalLastSeq()) {
				replicaFresh = false;
				throw new IOException("Replica changed or failed verification after import");
			}
			fullSyncs.incrementAndGet();
			fallback = reason;
			lastSyncAt = Instant.now().toString();
		}
		eventHub.onReplicatedSnapshotApplied();
		LOG.infof("Full snapshot from %s (%s, %d wire bytes, epoch %d, version %d, seq %d)", leader.node(), reason,
				bytes, leader.epoch(), head.version(), head.tail());
		return new ReplicaSync.Result(head.version(), head.tail(), snapshot.stateVersion() == null);
	}

	private void restartSpokeReplicationStream(String expectedHubId, String hubUrl) {
		stopSpokeReplicationStream();
		Thread t = new Thread(() -> runSpokeSseLoop(expectedHubId, hubUrl), "tigerteam-spoke-sse-" + nodeId);
		t.setDaemon(true);
		this.spokeSseThread = t;
		t.start();
	}

	private void stopSpokeReplicationStream() {
		Thread prev = this.spokeSseThread;
		this.spokeSseThread = null;
		streamConnected = false;
		if (prev != null) {
			prev.interrupt();
		}
	}

	private void runSpokeSseLoop(String expectedHubId, String targetHubUrl) {
		while (!shuttingDown.get() && mode == ClusterMode.SPOKE && targetHubUrl.equals(activeHubUrl)
				&& Thread.currentThread() == spokeSseThread) {
			try {
				HttpResponse<InputStream> resp = sendClusterRequest(targetHubUrl, "GET", streamPath(), null, null,
						HttpResponse.BodyHandlers.ofInputStream(), expectedHubId, this.activeHubEpoch,
						Map.of("Accept", "text/event-stream", CAPABILITY, "1"));
				if (resp.statusCode() != 200) {
					resp.body().close();
					logThrottledSseWarning(
							"Replication stream to " + targetHubUrl + " returned HTTP " + resp.statusCode());
					if (resp.statusCode() == 409) {
						reconcileLeaderConflict();
						return;
					}
				} else {
					var leader = replicaSync.leader();
					if (Thread.currentThread() != spokeSseThread) {
						resp.body().close();
						return;
					}
					streamConnected = true;
					replicaSync.request(leader, null, -1, true);
					Long version = null;
					try (BufferedReader reader = new BufferedReader(
							new InputStreamReader(resp.body(), StandardCharsets.UTF_8))) {
						String line;
						while ((line = reader.readLine()) != null) {
							if (shuttingDown.get() || mode != ClusterMode.SPOKE
									|| Thread.currentThread() != spokeSseThread) {
								return;
							}
							if (line.equals(ReverseVotes.WAKE))
								reverseVotes.woken(reverseVoter, targetHubUrl, store.storageInstanceId());
							if (line.startsWith(": v="))
								version = parseVersion(line.substring(4));
							if (line.startsWith("data:")) {
								var data = mapper.readTree(line.substring(5));
								String type = data.path("type").asString("");
								if (data.has("stateVersion"))
									version = streamVersion(data.path("stateVersion"));
								replicaSync.request(leader, version, data.path("seq").asLong(-1),
										!type.equals("NODE_OFFLINE") && !type.equals("MEMBER_OFFLINE"));
								version = null;
							}
						}
					}
				}
			} catch (Exception e) {
				if (shuttingDown.get() || mode != ClusterMode.SPOKE || Thread.currentThread() != spokeSseThread) {
					return;
				}
				logThrottledSseWarning("Replication SSE stream error from " + targetHubUrl + ": " + e.getMessage());
			} finally {
				if (Thread.currentThread() == spokeSseThread)
					streamConnected = false;
			}
			if (withoutLanPort && sharedStorageWithHub)
				// That Hub had the port.
				checkLanPort();
			if (!shuttingDown.get() && mode == ClusterMode.SPOKE && targetHubUrl.equals(activeHubUrl)) {
				HubHealth h = probeHubHealthShort(targetHubUrl, Duration.ofMillis(700));
				if (h == null || h.mode() != ClusterMode.HUB || !isCompatibleCluster(h.clusterId())) {
					if (!namesSuccessor(h)) {
						this.lastUnreachableHubUrl = targetHubUrl;
						this.lastHubUnreachableAtMs = System.currentTimeMillis();
					}
					triggerFailoverElection();
					return;
				}
				try {
					Thread.sleep(250);
				} catch (InterruptedException ie) {
					Thread.currentThread().interrupt();
					return;
				}
			}
		}
	}

	private void logThrottledSseWarning(String msg) {
		long now = System.currentTimeMillis();
		long prev = lastSseWarnMillis.get();
		if (now - prev >= 5_000L && lastSseWarnMillis.compareAndSet(prev, now)) {
			LOG.warn(msg);
		} else {
			LOG.debug(msg);
		}
	}

	@FunctionalInterface
	private interface FallbackFunction<T> {
		T apply(String requestId);
	}

	// The request keeps its original id across the wait and the retry. Only
	// RPC callers wait. Election, heartbeat and snapshot workers must not.
	/** Waits until this store serves, another Hub is known, or the failed one answers again. */
	private boolean awaitAnyHub(String failedUrl) {
		if (Context.isOnEventLoopThread())
			return false;
		try {
			return alone().awaitHub(() -> mode == ClusterMode.HUB || activeHubUrl != null && !activeHubUrl.isBlank()
					&& (!activeHubUrl.equals(failedUrl) || !failedUrl.equals(lastUnreachableHubUrl)));
		} catch (InterruptedException e) {
			Thread.currentThread().interrupt();
			throw new IllegalStateException("Interrupted while waiting for a Hub", e);
		}
	}

	private String withNotice(String error) {
		String notice = alone().notice();
		return notice.isEmpty() ? error : error + ". " + notice;
	}

	private void awaitActiveCampaign(String failedUrl) {
		var running = discoveryRunning.get();
		if (running == null)
			running = campaignRunning.get();
		try {
			if (running != null)
				running.get(6, TimeUnit.SECONDS);
			if (System.currentTimeMillis() < siblingCampaignUntilMs)
				awaitSiblingLeader(failedUrl);
			// A vote for a peer can finish before its leader announcement reaches us.
			long deadline = System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(700);
			while (mode == ClusterMode.SPOKE && !shuttingDown.get() && Objects.equals(activeHubUrl, failedUrl)
					&& System.currentTimeMillis() - lastVoteGrantedAtMs < 2000 && System.nanoTime() < deadline) {
				Thread.sleep(20);
			}
		} catch (InterruptedException e) {
			Thread.currentThread().interrupt();
			throw new IllegalStateException("Interrupted waiting for Hub election", e);
		} catch (java.util.concurrent.ExecutionException | java.util.concurrent.TimeoutException e) {
			LOG.debugf("Hub election wait ended: %s", e.toString());
		}
	}

	private void awaitSiblingLeader(String failedUrl) throws InterruptedException {
		long deadline = System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(1500);
		while (!shuttingDown.get() && mode == ClusterMode.SPOKE && Objects.equals(activeHubUrl, failedUrl)
				&& System.nanoTime() < deadline) {
			HubLeaseFile lease = readHubLeaseFile();
			if (lease != null && !nodeId.equals(lease.nodeId()) && isRemotePeerUrl(lease.url())
					&& !recentlyUnreachable(lease.url())) {
				HubHealth h = healthAsync(lease.url(), 400).join();
				if (h != null && h.mode() == ClusterMode.HUB && lease.nodeId().equals(h.nodeId())
						&& store.storageInstanceId().equals(h.storageInstanceId())
						&& store.clusterId().equals(h.clusterId()) && !isSameClusterStaleEpoch(h)) {
					SpokeTransition transition;
					synchronized (electionLock) {
						if (mode != ClusterMode.SPOKE || !Objects.equals(activeHubUrl, failedUrl)
								|| activeHubEpoch > h.epoch() || shuttingDown.get())
							return;
						transition = transitionToSpokeLocked(h.nodeId(), lease.url(), h.epoch(), h.storageInstanceId());
					}
					if (transition.changedLeader())
						completeSpokeTransitionOutsideLock(transition.leaderNodeId(), transition.leaderUrl(), false);
					return;
				}
			}
			Thread.sleep(75);
		}
	}

	/**
	 * Names the Hub that a decision goes to. Only for a call that no Hub can have carried out yet.
	 * Afterwards the call keeps its epoch, so that a repetition does not count at the next Hub.
	 */
	private static void addressTo(long hubEpoch, Map<String, Object> args) {
		if (hubEpoch > 0 && args.containsKey("hubEpoch"))
			args.put("hubEpoch", hubEpoch);
	}

	/** Without a connection no byte of the request left. Any other failure can hide an answer. */
	private static boolean neverConnected(Throwable failure) {
		for (Throwable t = failure; t != null; t = t.getCause())
			if (t instanceof java.net.ConnectException || t instanceof java.net.http.HttpConnectTimeoutException)
				return true;
		return false;
	}

	private <T> T callHubRpc(
		String op, Map<String, Object> args, TypeReference<T> responseType,
		FallbackFunction<T> postFailoverLocalFallback) {
		String requestId = MUTATING_RPC_OPS.contains(op) ? UUID.randomUUID().toString() : null;
		String targetUrl = this.activeHubUrl;
		String targetLeader = this.activeHubNodeId;
		long targetEpoch = this.activeHubEpoch;
		if (targetUrl == null || targetUrl.isBlank()) {
			triggerFailoverElection();
			awaitActiveCampaign(targetUrl);
			if (mode != ClusterMode.HUB && (activeHubUrl == null || activeHubUrl.isBlank()))
				awaitAnyHub(targetUrl);
			if (mode == ClusterMode.HUB) {
				addressTo(activeHubEpoch, args);
				return postFailoverLocalFallback.apply(requestId);
			}
			targetUrl = this.activeHubUrl;
			targetLeader = this.activeHubNodeId;
			targetEpoch = this.activeHubEpoch;
			if (targetUrl == null || targetUrl.isBlank()) {
				throw new IllegalStateException(withNotice(
						"Cluster operation '" + op + "' refused (fail-closed): no reachable Hub or majority quorum"));
			}
		}
		try {
			addressTo(targetEpoch, args);
			RemoteRpcOutcome<T> outcome = executeRemoteRpcOnce(targetUrl, targetLeader, targetEpoch, requestId, op,
					args, responseType);
			if (outcome.businessError() != null) {
				if (outcome.businessError().statusCode() == 409
						&& "NotHubException".equals(outcome.businessError().errorType())) {
					reconcileLeaderConflict();
					awaitActiveCampaign(targetUrl);
					// That node refused the call before it looked at the operation.
					if (mode == ClusterMode.HUB) {
						addressTo(activeHubEpoch, args);
						return postFailoverLocalFallback.apply(requestId);
					}
					String nextUrl = this.activeHubUrl, nextLeader = this.activeHubNodeId;
					long nextEpoch = this.activeHubEpoch;
					addressTo(nextEpoch, args);
					RemoteRpcOutcome<T> redirected = executeRemoteRpcOnce(nextUrl, nextLeader, nextEpoch, requestId, op,
							args, responseType);
					if (redirected.businessError() != null) {
						rethrowRemoteBusinessError(redirected.businessError());
					}
					return redirected.value();
				}
				rethrowRemoteBusinessError(outcome.businessError());
			}
			return outcome.value();
		} catch (IOException | InterruptedException transportFailure) {
			if (transportFailure instanceof InterruptedException) {
				Thread.currentThread().interrupt();
			}
			boolean unsent = neverConnected(transportFailure);
			LOG.infof("RPC '%s' (requestId=%s) to HUB %s failed (%s) — reconciling Hub and retrying idempotently", op,
					requestId, targetUrl, transportFailure.getMessage());
			HubHealth stillAlive = probeHubHealthShort(targetUrl, Duration.ofMillis(700));
			if (stillAlive != null && !isCompatibleCluster(stillAlive.clusterId()))
				stillAlive = null;
			if (stillAlive == null || stillAlive.mode() != ClusterMode.HUB) {
				this.lastUnreachableHubUrl = targetUrl;
				this.lastHubUnreachableAtMs = System.currentTimeMillis();
				triggerFailoverElection();
				awaitActiveCampaign(targetUrl);
				// A discovery started by an mDNS goodbye can still see the dying Hub
				// answer its final health call. If that success cleared the throttle while
				// the transport failed, recheck once before abandoning the same request.
				if (mode == ClusterMode.SPOKE && Objects.equals(activeHubUrl, targetUrl)
						&& lastFailoverAttempt.get() == 0 && !shuttingDown.get()) {
					triggerFailoverElection();
					awaitActiveCampaign(targetUrl);
				}
				if (mode == ClusterMode.SPOKE && Objects.equals(activeHubUrl, targetUrl) && awaitAnyHub(targetUrl)
						&& mode == ClusterMode.SPOKE)
					stillAlive = probeHubHealthShort(activeHubUrl, Duration.ofMillis(700));
			}
			if (mode == ClusterMode.HUB) {
				if (unsent)
					addressTo(activeHubEpoch, args);
				return postFailoverLocalFallback.apply(requestId);
			}
			if (stillAlive == null && Objects.equals(this.activeHubUrl, targetUrl)) {
				throw new IllegalStateException(withNotice("Cluster operation '" + op
						+ "' refused (fail-closed): active Hub is unreachable and exclusive write quorum could not be established"),
						transportFailure);
			}
			try {
				String nextUrl = this.activeHubUrl, nextLeader = this.activeHubNodeId;
				long nextEpoch = this.activeHubEpoch;
				if (unsent)
					addressTo(nextEpoch, args);
				RemoteRpcOutcome<T> retry = executeRemoteRpcOnce(nextUrl, nextLeader, nextEpoch, requestId, op, args,
						responseType);
				if (retry.businessError() != null) {
					rethrowRemoteBusinessError(retry.businessError());
				}
				return retry.value();
			} catch (IOException | InterruptedException retryErr) {
				if (retryErr instanceof InterruptedException) {
					Thread.currentThread().interrupt();
				}
				throw new IllegalStateException("Cluster operation '" + op
						+ "' refused (fail-closed): active Hub is unreachable and exclusive write quorum could not be established",
						retryErr);
			}
		}
	}

	private record RemoteRpcOutcome<T>(T value, RemoteRpcError businessError) {
	}

	<T> RemoteRpcOutcome<T> executeRemoteRpcOnce(
		String hubBaseUrl, String expectedLeaderId, long expectedEpoch, String requestId, String op,
		Map<String, Object> args, TypeReference<T> responseType) throws IOException, InterruptedException {
		Map<String, Object> envelope = new LinkedHashMap<>();
		envelope.put("op", op);
		envelope.put("args", args);
		if (requestId != null) {
			envelope.put("requestId", requestId);
		}
		byte[] payload = mapper.writeValueAsBytes(envelope);
		HttpResponse<String> resp = sendClusterRequest(hubBaseUrl, "POST", "/api/cluster/rpc", payload,
				Duration.ofSeconds(5), HttpResponse.BodyHandlers.ofString(), expectedLeaderId, expectedEpoch,
				Map.of("Content-Type", "application/json"));
		JsonNode root = mapper.readTree(resp.body());
		if (resp.statusCode() >= 400 || !root.path("ok").asBoolean(false)) {
			String errType = root.path("errorType").asString("IllegalStateException");
			String msg = root.path("error").asString("Remote Hub error (HTTP " + resp.statusCode() + ")");
			int hubProto = parsePositiveIntHeader(resp.headers().firstValue(HEADER_PROTOCOL_VERSION).orElse(null), 1);
			return new RemoteRpcOutcome<>(null, new RemoteRpcError(resp.statusCode(), errType, msg, hubProto));
		}
		var leader = replicaSync.leader();
		if (leader != null && leader.epoch() == expectedEpoch && leader.node().equals(expectedLeaderId)) {
			Long version = parseVersion(resp.headers().firstValue(VERSION_HEADER).orElse(""));
			if (version != null || MUTATING_RPC_OPS.contains(op) || args.containsKey("taskArgs"))
				replicaSync.request(leader, version, -1, true);
		}
		T parsed = mapper.convertValue(root.get("result"), responseType);
		return new RemoteRpcOutcome<>(parsed, null);
	}

	private static void rethrowRemoteBusinessError(RemoteRpcError err) {
		if (err.isLegacyHubUnsupportedOp()) {
			throw new LegacyHubUnsupportedException(err.message());
		}
		switch (err.errorType()) {
		case "IllegalArgumentException" -> throw new IllegalArgumentException(err.message());
		case "SecurityException" -> throw new SecurityException(err.message());
		case "GrantUsedException" -> throw new ApprovalStore.GrantUsedException(err.message());
		case "ProtocolVersionMismatchException" -> throw new ProtocolVersionMismatchException(err.message());
		default -> throw new IllegalStateException(err.message());
		}
	}

	@SuppressWarnings("unchecked")
	private Object dispatchLocalRpc(Map<String, Object> req) throws Exception {
		if (mode != ClusterMode.HUB) {
			throw new NotHubException("Node " + nodeId + " is SPOKE, not active HUB");
		}
		String op = str(req.get("op"));
		String requestId = str(req.get("requestId"));
		Map<String, Object> a = req.get("args") instanceof Map<?, ?> m ? (Map<String, Object>) m : Map.of();

		if (MUTATING_RPC_OPS.contains(op)) {
			return store.executeIdempotentRpc(requestId, op, () -> executeRpcOperation(op, a));
		}
		return executeRpcOperation(op, a);
	}

	/**
	 * Strictly forbids the internal {@code operator} identity on every cluster RPC parameter and
	 * requires per-agent {@code reconnectToken} proof ({@code agentToken}) whenever acting as or
	 * viewing private documents for a claimed channel member.
	 */
	private Object executeRpcOperation(String op, Map<String, Object> a) {
		String agentToken = str(a.get("agentToken"));
		if (isTaskOperation(op)) {
			String agent = rpcRequiredNonOperatorAgent(a.get("agentId"));
			Map<String, Object> taskArgs = mapper.convertValue(a.get("taskArgs"), MAP_OBJ_TYPE);
			return store.taskHub().invoke(op, str(a.get("channel")), agent, agentToken, taskArgs);
		}
		return switch (op) {
		case "listChannels" -> store.listChannels();
		case "listAgents" -> store.listAgents(str(a.get("channel")), str(a.get("role")), str(a.get("os")),
				str(a.get("arch")), str(a.get("harness")), str(a.get("model")), eventHub.activeChannelAgentKeys());
		case "createChannel" -> {
			String ch = str(a.get("channel"));
			String creator = rpcOptionalNonOperatorAgent(a.get("creatorId"));
			if (creator != null) {
				store.verifyRpcAgentAuthority(ch, creator, agentToken, true);
			}
			yield store.createChannel(ch, str(a.get("description")), creator != null ? creator : "cluster-peer",
					str(a.get("initialPlan")));
		}
		case "joinChannel" -> store.joinChannel(str(a.get("channel")), rpcRequiredNonOperatorAgent(a.get("agentId")),
				str(a.get("displayName")), str(a.get("harness")), str(a.get("model")), str(a.get("effort")),
				str(a.get("os")), str(a.get("arch")), str(a.get("worktree")), str(a.get("branch")),
				str(a.get("autoWorktree")), str(a.get("autoBranch")), str(a.get("requestedRole")),
				bool(a.get("createStatusDoc"), true), str(a.get("channelDescription")), str(a.get("ownerNodeId")),
				bool(a.get("persistentSession"), false), str(a.get("reconnectToken")), str(a.get("proposedTokenHash")),
				str(a.get("agentVersion")), str(a.get("mcpProtocolVersion")),
				nonBlankOrEmpty(str(a.get("serverVersion"))), intVal(a.get("protocolVersion"), 1),
				intVal(a.get("recentEventLimit"), 20), bool(a.get("supportsTasks"), false));
		case "leaveChannel" -> {
			String ch = str(a.get("channel"));
			String agent = rpcRequiredNonOperatorAgent(a.get("agentId"));
			store.verifyRpcAgentAuthority(ch, agent, agentToken, false);
			yield store.leaveChannel(ch, agent, str(a.get("reason")));
		}
		case "removeOfflineAgent" -> {
			// Unlike reset, removal requires a live credential even for a seat with no token.
			// The store checks that proof and the role inside the same transaction as the delete.
			yield store.removeOfflineAgent(str(a.get("channel")), rpcRequiredNonOperatorAgent(a.get("targetAgentId")),
					rpcRequiredNonOperatorAgent(a.get("actorId")), agentToken, str(a.get("reason")), null);
		}
		case "resetMemberSessionToken" -> {
			String ch = str(a.get("channel"));
			String actor = rpcRequiredNonOperatorAgent(a.get("actorId"));
			store.verifyRpcAgentAuthority(ch, actor, agentToken, false);
			yield store.resetMemberSessionToken(ch, rpcRequiredNonOperatorAgent(a.get("targetAgentId")), actor,
					str(a.get("reason")));
		}
		case "setCoordinator" -> {
			String ch = str(a.get("channel"));
			String actor = rpcRequiredNonOperatorAgent(a.get("actorId"));
			store.verifyRpcAgentAuthority(ch, actor, agentToken, false);
			yield store.setCoordinator(ch, rpcRequiredNonOperatorAgent(a.get("newCoordinatorId")), actor,
					str(a.get("reason")));
		}
		case "updateMemberStatus" -> {
			String ch = str(a.get("channel"));
			String agent = rpcRequiredNonOperatorAgent(a.get("agentId"));
			store.verifyRpcAgentAuthority(ch, agent, agentToken, false);
			yield store.updateMemberStatus(ch, agent, str(a.get("status")), str(a.get("activeMilestone")),
					str(a.get("worktree")), str(a.get("branch")), str(a.get("filesTouched")), str(a.get("model")),
					str(a.get("effort")), str(a.get("harness")), str(a.get("agentVersion")),
					str(a.get("mcpProtocolVersion")), nonBlankOrEmpty(str(a.get("serverVersion"))),
					intVal(a.get("protocolVersion"), 1));
		}
		case "getChannelState" -> {
			String ch = str(a.get("channel"));
			String viewer = rpcOptionalNonOperatorAgent(a.get("viewerId"));
			if (viewer != null) {
				store.verifyRpcAgentAuthority(ch, viewer, agentToken, true);
			}
			int recentEventLimit = intVal(a.get("recentEventLimit"), 25);
			yield eventView(a).apply(store.getChannelState(ch, viewer, recentEventLimit), recentEventLimit);
		}
		case "listDocuments" -> {
			String ch = str(a.get("channel"));
			String viewer = rpcOptionalNonOperatorAgent(a.get("viewerId"));
			if (viewer != null) {
				store.verifyRpcAgentAuthority(ch, viewer, agentToken, true);
			}
			yield store.listDocuments(ch, viewer);
		}
		case "readDocument" -> {
			String ch = str(a.get("channel"));
			String viewer = rpcOptionalNonOperatorAgent(a.get("viewerId"));
			if (viewer != null) {
				store.verifyRpcAgentAuthority(ch, viewer, agentToken, true);
			}
			yield store.readDocument(ch, str(a.get("docName")), viewer, longObj(a.get("version")),
					intObj(a.get("startLine")), intObj(a.get("endLine")));
		}
		case "writeDocument" -> {
			String ch = str(a.get("channel"));
			String actor = rpcRequiredNonOperatorAgent(a.get("actorId"));
			store.verifyRpcAgentAuthority(ch, actor, agentToken, false);
			Map<String, AccessLevel> grants = a.get("initialAgentGrants") != null
					? mapper.convertValue(a.get("initialAgentGrants"), MAP_ACCESS_TYPE) : null;
			yield store.writeDocument(ch, str(a.get("docName")), actor, str(a.get("content")),
					longObj(a.get("expectedVersion")), str(a.get("changeSummary")), str(a.get("coordinatorAccess")),
					str(a.get("collaboratorAccess")), grants);
		}
		case "setDocumentPermissions" -> {
			String ch = str(a.get("channel"));
			String actor = rpcRequiredNonOperatorAgent(a.get("actorId"));
			store.verifyRpcAgentAuthority(ch, actor, agentToken, false);
			Map<String, AccessLevel> updates = a.get("agentUpdates") != null
					? mapper.convertValue(a.get("agentUpdates"), MAP_ACCESS_TYPE) : null;
			yield store.setDocumentPermissions(ch, str(a.get("docName")), actor, str(a.get("coordinatorAccess")),
					str(a.get("collaboratorAccess")), updates, bool(a.get("replaceAgentOverrides"), false));
		}
		case "listDocumentRevisions" -> {
			String ch = str(a.get("channel"));
			String viewer = rpcOptionalNonOperatorAgent(a.get("viewerId"));
			if (viewer != null) {
				store.verifyRpcAgentAuthority(ch, viewer, agentToken, true);
			}
			yield store.listDocumentRevisions(ch, str(a.get("docName")), viewer, intVal(a.get("limit"), 25));
		}
		case "deleteDocument" -> {
			String ch = str(a.get("channel"));
			String actor = rpcRequiredNonOperatorAgent(a.get("actorId"));
			store.verifyRpcAgentAuthority(ch, actor, agentToken, false);
			store.deleteDocument(ch, str(a.get("docName")), actor);
			yield Map.of("deleted", true);
		}
		case "postMessage" -> {
			String ch = str(a.get("channel"));
			String actor = rpcRequiredNonOperatorAgent(a.get("actorId"));
			store.verifyRpcAgentAuthority(ch, actor, agentToken, false);
			List<String> mentions = a.get("explicitMentions") instanceof List<?> list
					? list.stream().map(Object::toString).toList() : List.of();
			yield store.postMessage(ch, actor, str(a.get("kind")), str(a.get("subject")), str(a.get("body")), mentions);
		}
		case "postThreadedMessage" -> {
			String ch = str(a.get("channel"));
			String actor = rpcRequiredNonOperatorAgent(a.get("actorId"));
			store.verifyRpcAgentAuthority(ch, actor, agentToken, false);
			List<String> mentions = a.get("explicitMentions") instanceof List<?> list
					? list.stream().map(Object::toString).toList() : List.of();
			yield store.postMessage(ch, actor, str(a.get("kind")), str(a.get("subject")), str(a.get("body")), mentions,
					longObj(a.get("replyToSeq")), bool(a.get("broadcast"), false));
		}
		case "pollEvents" -> {
			Set<EventType> types = parseEventTypesList(a.get("typeFilter"));
			yield eventView(a).apply(store.pollEvents(str(a.get("channel")), longVal(a.get("afterSeq"), 0L),
					intVal(a.get("limit"), 50), types, rpcOptionalNonOperatorAgent(a.get("mentionTargetAgentId"))));
		}
		case "pollEventsWithCursor" -> {
			Set<EventType> types = parseEventTypesList(a.get("typeFilter"));
			yield eventView(a).apply(store.pollEventsWithCursor(str(a.get("channel")), longVal(a.get("afterSeq"), 0L),
					intVal(a.get("limit"), 50), types, rpcOptionalNonOperatorAgent(a.get("mentionTargetAgentId"))));
		}
		case "pollEventsThreaded" -> {
			Set<EventType> types = parseEventTypesList(a.get("typeFilter"));
			yield eventView(a).apply(store.pollEventsWithCursor(str(a.get("channel")), longVal(a.get("afterSeq"), 0L),
					intVal(a.get("limit"), 50), types, rpcOptionalNonOperatorAgent(a.get("mentionTargetAgentId")),
					longObj(a.get("threadSeq")), bool(a.get("includeThreadReplies"), true)));
		}
		case "acquireLock" -> {
			String ch = str(a.get("channel"));
			String agent = rpcRequiredNonOperatorAgent(a.get("agentId"));
			store.verifyRpcAgentAuthority(ch, agent, agentToken, false);
			yield store.acquireLock(ch, agent, str(a.get("lockKey")), intObj(a.get("ttlSeconds")),
					str(a.get("purpose")));
		}
		case "renewLock" -> {
			String ch = str(a.get("channel"));
			String agent = rpcRequiredNonOperatorAgent(a.get("agentId"));
			store.verifyRpcAgentAuthority(ch, agent, agentToken, false);
			yield store.renewLock(ch, agent, str(a.get("lockKey")), intObj(a.get("ttlSeconds")));
		}
		case "releaseLock" -> {
			String ch = str(a.get("channel"));
			String agent = rpcRequiredNonOperatorAgent(a.get("agentId"));
			store.verifyRpcAgentAuthority(ch, agent, agentToken, false);
			yield store.releaseLock(ch, agent, str(a.get("lockKey")));
		}
		case "forceReleaseLock" -> {
			String ch = str(a.get("channel"));
			String actor = rpcRequiredNonOperatorAgent(a.get("actorId"));
			store.verifyRpcAgentAuthority(ch, actor, agentToken, false);
			yield store.forceReleaseLock(ch, str(a.get("lockKey")), actor, str(a.get("reason")));
		}
		case "requestApproval", "matchOrCreateActionApproval", "consumeApproval", "resolveApproval" -> {
			String ch = str(a.get("channel"));
			// The store checks the token in the same transaction as the change.
			String agent = rpcRequiredNonOperatorAgent(a.get("agentId"));
			var approvals = store.approvals();
			String id = str(a.get("approvalId")), why = str(a.get("reason"));
			yield switch (op) {
			case "requestApproval" ->
				approvals.ask(ch, agent, agentToken, str(a.get("question")), why, intObj(a.get("ttlSeconds")));
			case "matchOrCreateActionApproval" ->
				approvals.matchOrCreate(ch, agent, agentToken, str(a.get("action")), why);
			case "consumeApproval" ->
				approvals.consume(ch, id, agent, agentToken, str(a.get("fingerprint")), str(a.get("invocationId")));
			default -> approvals.resolve(ch, id, agent, agentToken, str(a.get("decision")), why,
					str(a.get("expectedFingerprint")), longObj(a.get("hubEpoch")));
			};
		}
		case "operatorApprovalAction" -> operatorApprovalAction(a);
		case "operatorSignedAction" -> runSignedLocally(str(a.get("request")), OperatorProofs.Origin.FORWARDED);
		case "operatorPasskeyRequest" -> passkeyRequestLocally(str(a.get("request")), OperatorProofs.Origin.FORWARDED);
		case "operatorPasskeyPending" -> passkeyPendingAnswer();
		case "operatorPairPhone" -> pairPhoneLocally(str(a.get("op")), str(a.get("body")));
		case "operatorPairStatus" -> pairStatusLocally(str(a.get("pairId")));
		case "getApproval" -> store.approvals().get(str(a.get("channel")), str(a.get("approvalId")));
		case "listApprovals" -> store.approvals().list(str(a.get("channel")), str(a.get("state")),
				rpcOptionalNonOperatorAgent(a.get("requesterId")));
		case "listLocks" -> store.lockListing(str(a.get("channel")), rpcOptionalNonOperatorAgent(a.get("ownerAgentId")),
				str(a.get("keyPrefix")));
		default -> throw new IllegalArgumentException(UNKNOWN_RPC_OP_PREFIX + op);
		};
	}

	private static String rpcRequiredNonOperatorAgent(Object raw) {
		if (raw == null || raw.toString().isBlank()) {
			throw new SecurityException("Cluster RPC requires a verified non-operator agent identity");
		}
		String trimmed = raw.toString().trim();
		if (TigerTeamModel.OPERATOR_ACTOR.equalsIgnoreCase(trimmed)) {
			throw new SecurityException("Cluster RPC forbids the reserved 'operator' identity");
		}
		return TigerTeamStore.validateAgentId(trimmed, false);
	}

	private static String rpcOptionalNonOperatorAgent(Object raw) {
		if (raw == null || raw.toString().isBlank()) {
			return null;
		}
		String trimmed = raw.toString().trim();
		if (TigerTeamModel.OPERATOR_ACTOR.equalsIgnoreCase(trimmed)) {
			throw new SecurityException("Cluster RPC forbids the reserved 'operator' identity");
		}
		return TigerTeamStore.validateAgentId(trimmed, false);
	}

	private static Set<EventType> parseEventTypesList(Object raw) {
		if (raw instanceof List<?> rawTypes && !rawTypes.isEmpty()) {
			return rawTypes.stream().map(o -> EventType.parse(o.toString())).collect(Collectors.toSet());
		}
		return Set.of();
	}

	HubHealth probeHubHealth(String baseUrl) {
		return probeHubHealthShort(baseUrl, Duration.ofSeconds(3));
	}

	private HubHealth probeHubHealthShort(String baseUrl, Duration timeout) {
		if (baseUrl == null || baseUrl.isBlank()) {
			return null;
		}
		try {
			return probeHubHealthStrict(baseUrl, timeout);
		} catch (Exception e) {
			LOG.debugf("probeHubHealth(%s) failed: %s", baseUrl, e.toString());
			return null;
		}
	}

	HubHealth probeHubHealthStrict(String baseUrl) throws IOException, InterruptedException {
		return probeHubHealthStrict(baseUrl, Duration.ofSeconds(3));
	}

	private HubHealth probeHubHealthStrict(String baseUrl, Duration timeout) throws IOException, InterruptedException {
		if (baseUrl == null || baseUrl.isBlank()) {
			throw new IllegalArgumentException("Hub URL is blank");
		}
		HttpResponse<String> resp = sendClusterRequest(stripTrailingSlash(baseUrl), "GET", "/api/cluster/health", null,
				timeout, HttpResponse.BodyHandlers.ofString(), null, 0L, Map.of());
		if (resp.statusCode() == HTTP_UPGRADE_REQUIRED) {
			throw new ProtocolVersionMismatchException(
					"Hub at " + baseUrl + " rejected cluster protocol version (HTTP 426): " + resp.body());
		}
		if (resp.statusCode() != 200) {
			throw new SecurityException(
					"Hub health probe to " + baseUrl + " failed with HTTP " + resp.statusCode() + ": " + resp.body());
		}
		HubHealth health = mapper.readValue(resp.body(), HubHealth.class);
		if (!isLocalProtocolCompatibleWith(health.protocolVersion(), health.minProtocolVersion())) {
			throw new ProtocolVersionMismatchException(formatProtocolIncompatibilityMessage(baseUrl,
					health.protocolVersion(), health.minProtocolVersion()));
		}
		return health;
	}

	// ── Mutual Channel-Bound HMAC Client & Pinned TrustManager Transport ───

	<T> HttpResponse<T> sendClusterRequest(
		String rawBaseUrl, String method, String pathAndQuery, byte[] bodyBytes, Duration timeout,
		HttpResponse.BodyHandler<T> bodyHandler, String expectedHubId, long expectedEpoch,
		Map<String, String> extraHeaders) throws IOException, InterruptedException {
		String baseUrl = stripTrailingSlash(rawBaseUrl);
		if (!linkForTest.test(baseUrl + pathAndQuery))
			throw new IOException("Link cut by a test");
		URI baseUri = URI.create(baseUrl);
		boolean isHttps = "https".equalsIgnoreCase(baseUri.getScheme());

		if (!isHttps && !TigerTeamTlsAndAuth.isLoopbackHost(baseUri.getHost())) {
			throw new SecurityException(
					"Refusing unencrypted non-loopback cluster connection to " + baseUrl + " (HTTPS required)");
		}

		final String token;
		if (isHttps) {
			token = configuredAuthToken().orElseThrow(() -> new SecurityException(
					"TIGERTEAM_AUTH_TOKEN is required for HTTPS cluster connections (" + baseUrl + ")"));
		} else {
			token = effectiveLoopbackClusterSecret();
		}

		String channelBinding = verifiedChannelBindingByUrl.get(baseUrl);
		if (channelBinding == null) {
			channelBinding = verifyPeerHello(baseUrl, isHttps, token, timeout);
		}

		try {
			HttpResponse<T> resp = sendSignedOnce(baseUrl, pathAndQuery, method, bodyBytes, timeout, bodyHandler,
					expectedHubId, expectedEpoch, extraHeaders, token, channelBinding);
			if (resp.statusCode() == 401) {
				invalidatePeerPin(baseUrl, channelBinding);
				String refreshedBinding = verifyPeerHello(baseUrl, isHttps, token, timeout);
				resp = sendSignedOnce(baseUrl, pathAndQuery, method, bodyBytes, timeout, bodyHandler, expectedHubId,
						expectedEpoch, extraHeaders, token, refreshedBinding);
			}
			return resp;
		} catch (javax.net.ssl.SSLHandshakeException certPinFailure) {
			// Target Hub may have restarted with a fresh ephemeral EC P-256 cert; re-verify hello proof once.
			invalidatePeerPin(baseUrl, channelBinding);
			String refreshedBinding = verifyPeerHello(baseUrl, isHttps, token, timeout);
			return sendSignedOnce(baseUrl, pathAndQuery, method, bodyBytes, timeout, bodyHandler, expectedHubId,
					expectedEpoch, extraHeaders, token, refreshedBinding);
		}
	}

	private void invalidatePeerPin(String baseUrl, String previousBinding) {
		verifiedChannelBindingByUrl.remove(baseUrl, previousBinding);
		tlsPinRegistry.unpinUri(baseUrl, previousBinding);
	}

	private <T> HttpResponse<T> sendSignedOnce(
		String baseUrl, String pathAndQuery, String method, byte[] bodyBytes, Duration timeout,
		HttpResponse.BodyHandler<T> bodyHandler, String expectedHubId, long expectedEpoch,
		Map<String, String> extraHeaders, String token, String channelBinding)
			throws IOException, InterruptedException {
		String ts = Long.toString(Instant.now().getEpochSecond());
		String nonce = TigerTeamTlsAndAuth.randomHex(16);
		String bodySha = TigerTeamTlsAndAuth.sha256Hex(bodyBytes != null ? bodyBytes : new byte[0]);
		String sig = TigerTeamTlsAndAuth.computeRequestSignature(token, channelBinding, method, pathAndQuery, ts, nonce,
				bodySha);

		HttpRequest.Builder b = buildUnsignedRequest(baseUrl + pathAndQuery, method, bodyBytes, timeout, expectedHubId,
				expectedEpoch, extraHeaders);
		b.header(HEADER_PROTOCOL_VERSION, Integer.toString(localProtocolVersion));
		b.header(HEADER_MIN_PROTOCOL_VERSION, Integer.toString(localMinProtocolVersion));
		b.header(TigerTeamTlsAndAuth.HEADER_AUTH_TS, ts);
		b.header(TigerTeamTlsAndAuth.HEADER_AUTH_NONCE, nonce);
		b.header(TigerTeamTlsAndAuth.HEADER_AUTH_SIG, sig);

		// Uses pinnedClusterHttpClient whose X509ExtendedTrustManager enforces tlsPinRegistry during TLS handshake
		// BEFORE any HTTP headers or payload bytes leave the client!
		return pinnedClusterHttpClient.send(b.build(), bodyHandler);
	}

	private static final class HelloRefusedException extends IOException {
		private static final long serialVersionUID = 1L;
		final int status;

		HelloRefusedException(String message, int status) {
			super(message);
			this.status = status;
		}
	}

	private String verifyPeerHello(String baseUrl, boolean isHttps, String token, Duration timeout)
			throws IOException, InterruptedException {
		Duration helloTimeout = (timeout != null && timeout.compareTo(Duration.ofSeconds(3)) < 0) ? timeout
				: Duration.ofSeconds(3);
		String clientNonce = TigerTeamTlsAndAuth.randomHex(16);
		HttpRequest helloReq = HttpRequest.newBuilder(URI.create(baseUrl + "/api/cluster/hello")).timeout(helloTimeout)
				.header(TigerTeamTlsAndAuth.HEADER_HELLO_NONCE, clientNonce)
				.header(HEADER_PROTOCOL_VERSION, Integer.toString(localProtocolVersion))
				.header(HEADER_MIN_PROTOCOL_VERSION, Integer.toString(localMinProtocolVersion)).GET().build();
		HttpResponse<String> resp = helloHttpClient.send(helloReq, HttpResponse.BodyHandlers.ofString());
		if (resp.statusCode() == HTTP_UPGRADE_REQUIRED) {
			throw new ProtocolVersionMismatchException(
					"Cluster peer at " + baseUrl + " requires a different protocol version (HTTP 426)");
		}
		if (resp.statusCode() != 200) {
			throw new HelloRefusedException("Cluster hello failed on " + baseUrl + " (HTTP " + resp.statusCode() + ")",
					resp.statusCode());
		}
		final String peerBinding;
		if (isHttps) {
			try {
				peerBinding = TigerTeamTlsAndAuth.extractPeerChannelBinding(resp.sslSession().orElse(null));
			} catch (GeneralSecurityException e) {
				throw new IOException("Could not extract peer TLS certificate from " + baseUrl, e);
			}
		} else {
			peerBinding = TigerTeamTlsAndAuth.LOOPBACK_CHANNEL_BINDING;
		}
		String serverProof = resp.headers().firstValue(TigerTeamTlsAndAuth.HEADER_SERVER_PROOF).orElse("");
		String expectedProof = TigerTeamTlsAndAuth.computeHelloServerProof(token, peerBinding, clientNonce);
		if (!TigerTeamTlsAndAuth.constantTimeEquals(expectedProof, serverProof)) {
			throw new SecurityException(
					"Peer at " + baseUrl + " failed mutual cluster secret proof (credentials withheld)");
		}
		int peerProto = parsePositiveHeaderOrBodyInt(resp, HEADER_PROTOCOL_VERSION, "protocolVersion", 1);
		int peerMinProto = parsePositiveHeaderOrBodyInt(resp, HEADER_MIN_PROTOCOL_VERSION, "minProtocolVersion", 1);
		if (!isLocalProtocolCompatibleWith(peerProto, peerMinProto)) {
			throw new ProtocolVersionMismatchException(
					formatProtocolIncompatibilityMessage(baseUrl, peerProto, peerMinProto));
		}
		if (isHttps) {
			tlsPinRegistry.pinUri(baseUrl, peerBinding);
		}
		verifiedChannelBindingByUrl.put(baseUrl, peerBinding);
		return peerBinding;
	}

	private static HttpRequest.Builder buildUnsignedRequest(
		String fullUri, String method, byte[] bodyBytes, Duration timeout, String expectedHubId, long expectedEpoch,
		Map<String, String> extraHeaders) {
		HttpRequest.Builder b = HttpRequest.newBuilder(URI.create(fullUri));
		if (timeout != null) {
			b.timeout(timeout);
		}
		if (expectedHubId != null && !expectedHubId.isBlank()) {
			b.header(HEADER_TARGET_HUB, expectedHubId);
		}
		if (expectedEpoch > 0) {
			b.header(HEADER_TARGET_EPOCH, Long.toString(expectedEpoch));
		}
		if (extraHeaders != null) {
			for (Map.Entry<String, String> e : extraHeaders.entrySet()) {
				b.header(e.getKey(), e.getValue());
			}
		}
		if ("POST".equalsIgnoreCase(method)) {
			b.POST(HttpRequest.BodyPublishers.ofByteArray(bodyBytes != null ? bodyBytes : new byte[0]));
		} else {
			b.GET();
		}
		return b;
	}

	private boolean requireActiveHubForClusterEndpoint(RoutingContext ctx) {
		if (mode != ClusterMode.HUB) {
			writeJson(ctx, 409, Map.of("ok", false, "errorType", "NotHubException", "error",
					"Node " + nodeId + " is SPOKE, not HUB", "activeHubUrl", activeHubUrl));
			return false;
		}
		String targetHub = ctx.request().getHeader(HEADER_TARGET_HUB);
		if (targetHub != null && !targetHub.isBlank() && !nodeId.equals(targetHub.trim())) {
			writeJson(ctx, 409, Map.of("ok", false, "errorType", "NotHubException", "error",
					"Target Hub mismatch (expected " + targetHub + ", actual " + nodeId + ")"));
			return false;
		}
		String targetEpochHeader = ctx.request().getHeader(HEADER_TARGET_EPOCH);
		if (targetEpochHeader != null && !targetEpochHeader.isBlank()) {
			try {
				long reqEpoch = Long.parseLong(targetEpochHeader.trim());
				if (reqEpoch > this.epoch) {
					writeJson(ctx, 409, Map.of("ok", false, "errorType", "NotHubException", "error",
							"Hub epoch " + this.epoch + " is behind requester epoch " + reqEpoch));
					return false;
				}
			} catch (NumberFormatException ignored) {
			}
		}
		return true;
	}

	private boolean enforceNonBrowserAndLoopbackBoundary(RoutingContext ctx, boolean tlsServer, boolean postMethod) {
		String origin = ctx.request().getHeader("Origin");
		String secFetchSite = ctx.request().getHeader("Sec-Fetch-Site");
		if ((origin != null && !origin.isBlank()) || (secFetchSite != null && !secFetchSite.isBlank())) {
			writeJson(ctx, 403, Map.of("ok", false, "error", "Browser requests are forbidden on cluster endpoints"));
			return false;
		}
		if (!tlsServer) {
			if (!isDirectLoopbackRequest(ctx)) {
				writeJson(ctx, 403, Map.of("ok", false, "error", "Non-TLS cluster endpoint is restricted to loopback"));
				return false;
			}
			String hostHeader = ctx.request().getHeader("Host");
			if (hostHeader == null
					|| !TigerTeamTlsAndAuth.isLoopbackHost(OperatorWebConsole.extractHostPart(hostHeader))) {
				writeJson(ctx, 403,
						Map.of("ok", false, "error", "Non-loopback Host header rejected on loopback cluster endpoint"));
				return false;
			}
		}
		if (postMethod) {
			String ct = ctx.request().getHeader("Content-Type");
			if (ct == null || !ct.trim().toLowerCase(Locale.ROOT).startsWith("application/json")) {
				writeJson(ctx, 415,
						Map.of("ok", false, "error", "Cluster POST endpoints require Content-Type: application/json"));
				return false;
			}
		}
		return true;
	}

	private boolean authorizeClusterRequest(RoutingContext ctx, boolean tlsServer, boolean postMethod) {
		return authorizeClusterRequest(ctx, tlsServer, postMethod, rawPathAndQuery(ctx));
	}

	private boolean authorizeClusterRequest(
		RoutingContext ctx, boolean tlsServer, boolean postMethod, String pathAndQuery) {
		if (!enforceNonBrowserAndLoopbackBoundary(ctx, tlsServer, postMethod)) {
			return false;
		}
		Optional<String> secretOpt = serverClusterSecret(tlsServer);
		if (secretOpt.isEmpty()) {
			writeJson(ctx, 401, Map.of("ok", false, "error", "Cluster endpoint unavailable without secret"));
			return false;
		}
		String tsStr = ctx.request().getHeader(TigerTeamTlsAndAuth.HEADER_AUTH_TS);
		String nonce = ctx.request().getHeader(TigerTeamTlsAndAuth.HEADER_AUTH_NONCE);
		String actualSig = ctx.request().getHeader(TigerTeamTlsAndAuth.HEADER_AUTH_SIG);
		if (tsStr == null || nonce == null || actualSig == null) {
			writeJson(ctx, 401,
					Map.of("ok", false, "error", "Unauthorized cluster request (missing channel-bound HMAC headers)"));
			return false;
		}
		final long reqEpochSec;
		try {
			reqEpochSec = Long.parseLong(tsStr.trim());
		} catch (NumberFormatException e) {
			writeJson(ctx, 401, Map.of("ok", false, "error", "Invalid cluster auth timestamp"));
			return false;
		}

		long nowSec = Instant.now().getEpochSecond();
		if (Math.abs(nowSec - reqEpochSec) > TigerTeamTlsAndAuth.MAX_CLOCK_SKEW_SECONDS) {
			writeJson(ctx, 401, Map.of("ok", false, "error", "Cluster request timestamp outside allowed skew window"));
			return false;
		}

		byte[] rawBody = (ctx.body() != null && ctx.body().buffer() != null) ? ctx.body().buffer().getBytes()
				: new byte[0];
		String bodySha = TigerTeamTlsAndAuth.sha256Hex(rawBody);
		String channelBinding = serverChannelBinding(tlsServer);
		String expectedSig = TigerTeamTlsAndAuth.computeRequestSignature(secretOpt.get(), channelBinding,
				ctx.request().method().name(), pathAndQuery, tsStr.trim(), nonce.trim(), bodySha);
		if (!TigerTeamTlsAndAuth.constantTimeEquals(expectedSig, actualSig.trim())) {
			writeJson(ctx, 401, Map.of("ok", false, "error", "Unauthorized cluster request (invalid HMAC signature)"));
			return false;
		}
		if (!replayGuard.verifyTimestampAndRecordNonce(reqEpochSec, nonce.trim(), nowSec, () -> {
		})) {
			writeJson(ctx, 401, Map.of("ok", false, "error", "Rejected replayed or malformed cluster nonce"));
			return false;
		}
		int peerProto = parsePositiveIntHeader(ctx.request().getHeader(HEADER_PROTOCOL_VERSION), 1);
		int peerMinProto = parsePositiveIntHeader(ctx.request().getHeader(HEADER_MIN_PROTOCOL_VERSION), 1);
		if (!isLocalProtocolCompatibleWith(peerProto, peerMinProto)) {
			String msg = formatProtocolIncompatibilityMessage(
					ctx.request().remoteAddress() != null ? ctx.request().remoteAddress().toString() : "peer",
					peerProto, peerMinProto);
			writeJson(ctx, HTTP_UPGRADE_REQUIRED,
					Map.of("ok", false, "errorType", "ProtocolVersionMismatchException", "error", msg,
							"protocolVersion", localProtocolVersion, "minProtocolVersion", localMinProtocolVersion));
			return false;
		}
		return true;
	}

	private int parsePositiveHeaderOrBodyInt(
		HttpResponse<String> resp, String headerName, String jsonField, int fallback) {
		Optional<String> hdr = resp.headers().firstValue(headerName);
		if (hdr.isPresent()) {
			int parsed = parsePositiveIntHeader(hdr.get(), -1);
			if (parsed > 0) {
				return parsed;
			}
		}
		String body = resp.body();
		if (body != null && !body.isBlank()) {
			try {
				JsonNode node = mapper.readTree(body).get(jsonField);
				if (node != null && node.isNumber() && node.asInt() > 0) {
					return node.asInt();
				}
			} catch (Exception ignored) {
			}
		}
		return fallback;
	}

	private static int parsePositiveIntHeader(String raw, int fallback) {
		if (raw == null || raw.isBlank()) {
			return fallback;
		}
		try {
			int v = Integer.parseInt(raw.trim());
			return v > 0 ? v : fallback;
		} catch (NumberFormatException e) {
			return fallback;
		}
	}

	private void putProtocolVersionHeaders(HttpServerResponse resp) {
		resp.putHeader(HEADER_PROTOCOL_VERSION, Integer.toString(localProtocolVersion));
		resp.putHeader(HEADER_MIN_PROTOCOL_VERSION, Integer.toString(localMinProtocolVersion));
	}

	private Optional<String> serverClusterSecret(boolean tlsServer) {
		if (tlsServer) {
			return configuredAuthToken();
		}
		return Optional.of(effectiveLoopbackClusterSecret());
	}

	private String serverChannelBinding(boolean tlsServer) {
		if (tlsServer) {
			SelfSignedTlsIdentity id = this.tlsIdentity;
			if (id == null) {
				throw new IllegalStateException("TLS server active without TLS identity");
			}
			return id.channelBinding();
		}
		return TigerTeamTlsAndAuth.LOOPBACK_CHANNEL_BINDING;
	}

	static String rawPathAndQuery(RoutingContext ctx) {
		String path = ctx.request().path();
		String query = ctx.request().query();
		return (query != null && !query.isEmpty()) ? (path + "?" + query) : path;
	}

	private static boolean fromThisMachine(RoutingContext ctx) {
		SocketAddress remote = ctx.request().remoteAddress();
		InetAddress a = remote == null ? null : NetworkAddressFilter.parseLiteral(remote.hostAddress());
		if (a == null)
			return false;
		String host = NetworkAddressFilter.unwrap(a).getHostAddress();
		return host.equals("127.0.0.1") || host.equals("0:0:0:0:0:0:0:1");
	}

	static boolean isDirectLoopbackRequest(RoutingContext ctx) {
		SocketAddress remote = ctx.request().remoteAddress();
		return remote != null && TigerTeamTlsAndAuth.isLoopbackHost(remote.hostAddress());
	}

	private Optional<String> configuredAuthToken() {
		String testOverride = this.testAuthTokenOverride;
		if (testOverride != null && !testOverride.isBlank()) {
			return Optional.of(testOverride);
		}
		return config.authToken().map(String::trim).filter(s -> !s.isEmpty());
	}

	private Path hubLeasePath() {
		return store.dataDirPath().resolve("hub.json");
	}

	private HubLeaseFile readHubLeaseFile() {
		Path p = hubLeasePath();
		if (!Files.isRegularFile(p)) {
			return null;
		}
		try {
			return mapper.readValue(Files.readString(p, StandardCharsets.UTF_8), HubLeaseFile.class);
		} catch (Exception e) {
			return null;
		}
	}

	private void writeHubLeaseFile() {
		int boundPort = this.localHttpPort;
		if (boundPort <= 0) {
			boundPort = queryQuarkusBoundHttpPort();
			if (boundPort > 0) {
				this.localHttpPort = boundPort;
				this.localBaseUrl = "http://127.0.0.1:" + boundPort;
			}
		}
		if (boundPort <= 0) {
			return;
		}
		try {
			Path dst = hubLeasePath();
			Path tmp = dst.getParent().resolve(".tmp-hub-" + nodeId + ".json");
			HubLeaseFile lease = new HubLeaseFile(nodeId, epoch, "http://127.0.0.1:" + boundPort,
					ProcessHandle.current().pid(), startedAt, localProtocolVersion, localMinProtocolVersion);
			Files.writeString(tmp, mapper.writerWithDefaultPrettyPrinter().writeValueAsString(lease),
					StandardCharsets.UTF_8);
			try {
				Files.move(tmp, dst, StandardCopyOption.REPLACE_EXISTING, StandardCopyOption.ATOMIC_MOVE);
			} catch (AtomicMoveNotSupportedException e) {
				Files.move(tmp, dst, StandardCopyOption.REPLACE_EXISTING);
			}
		} catch (Exception e) {
			LOG.debug("Could not write hub.json lease file", e);
		}
	}

	private void releaseHubLeaseFileIfOwned() {
		try {
			HubLeaseFile existing = readHubLeaseFile();
			if (existing != null && nodeId.equals(existing.nodeId())) {
				Files.deleteIfExists(hubLeasePath());
			}
		} catch (Exception ignored) {
		}
	}

	static int errorStatus(Throwable err) {
		// Store operations wrap SQL failures. A 409 would cause a Spoke to reconcile leadership.
		for (Throwable cause = err; cause != null; cause = cause.getCause())
			if (cause instanceof java.sql.SQLException)
				return 503;
		return (err instanceof IllegalArgumentException) ? 400
				: (err instanceof SecurityException) ? 403
						: (err instanceof ProtocolVersionMismatchException) ? HTTP_UPGRADE_REQUIRED
								: (err instanceof NotHubException || err instanceof IllegalStateException) ? 409 : 500;
	}

	private void writeError(RoutingContext ctx, Throwable err) {
		writeJson(ctx, errorStatus(err), Map.of("ok", false, "errorType", err.getClass().getSimpleName(), "error",
				err.getMessage() != null ? err.getMessage() : err.toString()));
	}

	private void writeJson(RoutingContext ctx, int status, Object payload) {
		if (ctx.response().ended()) {
			return;
		}
		try {
			HttpServerResponse resp = ctx.response().setStatusCode(status).putHeader("Content-Type",
					"application/json; charset=utf-8");
			if (ctx.request().path() != null && ctx.request().path().startsWith("/api/cluster/")) {
				putProtocolVersionHeaders(resp);
			}
			resp.end(mapper.writeValueAsString(payload));
		} catch (Exception e) {
			ctx.response().setStatusCode(500).end("{\"ok\":false,\"error\":\"serialization failed\"}");
		}
	}

	static final class ProtocolVersionMismatchException extends IllegalStateException {
		ProtocolVersionMismatchException(String message) {
			super(message);
		}
	}

	private static final class NotHubException extends IllegalStateException {
		NotHubException(String message) {
			super(message);
		}
	}

	/**
	 * A protocol 1 Hub refused something only because it predates advisory locks. It is an
	 * {@link IllegalArgumentException}, as that refusal always was, so callers that do not handle
	 * it see no change.
	 */
	static final class LegacyHubUnsupportedException extends IllegalArgumentException {
		LegacyHubUnsupportedException(String message) {
			super(message);
		}
	}

	private static String detectPreferredLanIpv4() {
		return TigerTeamMdnsService.selectPreferredLanIpv4();
	}

	private static String buildNodeId() {
		String host = resolveHostLabel();
		String shortUuid = UUID.randomUUID().toString().substring(0, 8);
		return host + "-" + shortUuid;
	}

	private static String resolveHostLabel() {
		try {
			String h = InetAddress.getLocalHost().getHostName();
			if (h != null && !h.isBlank()) {
				int dot = h.indexOf('.');
				return (dot > 0 ? h.substring(0, dot) : h).toLowerCase(Locale.ROOT);
			}
		} catch (Exception ignored) {
		}
		return "host";
	}

	private static String stripTrailingSlash(String url) {
		return (url != null && url.endsWith("/")) ? url.substring(0, url.length() - 1) : url;
	}

	private static String str(Object o) {
		return o == null ? null : o.toString();
	}

	private static String nonBlankOrEmpty(String s) {
		return (s != null && !s.isBlank()) ? s.trim() : "";
	}

	private static boolean bool(Object o, boolean fallback) {
		if (o instanceof Boolean b) {
			return b;
		}
		return o != null ? Boolean.parseBoolean(o.toString()) : fallback;
	}

	private static int intVal(Object o, int fallback) {
		if (o instanceof Number n) {
			return n.intValue();
		}
		return o != null ? Integer.parseInt(o.toString()) : fallback;
	}

	private static long longVal(Object o, long fallback) {
		if (o instanceof Number n) {
			return n.longValue();
		}
		return o != null ? Long.parseLong(o.toString()) : fallback;
	}

	private static TigerTeamEventView eventView(Map<String, Object> args) {
		return new TigerTeamEventView(bool(args.get("includeMessageBodies"), true),
				intObj(args.get("maxBodyPreviewChars")));
	}

	private static Integer intObj(Object o) {
		Long value = longObj(o);
		return value == null ? null : (int) Math.max(Integer.MIN_VALUE, Math.min(Integer.MAX_VALUE, value));
	}

	private static Long longObj(Object o) {
		if (o == null) {
			return null;
		}
		if (o instanceof Number n) {
			return n.longValue();
		}
		return Long.parseLong(o.toString());
	}
}
