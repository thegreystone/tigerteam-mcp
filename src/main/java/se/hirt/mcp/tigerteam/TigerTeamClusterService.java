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
import se.hirt.mcp.tigerteam.TigerTeamMdnsService.AdvertisedHub;
import se.hirt.mcp.tigerteam.TigerTeamMdnsService.DiscoveredPeer;
import se.hirt.mcp.tigerteam.TigerTeamModel.AccessLevel;
import se.hirt.mcp.tigerteam.TigerTeamModel.AgentInfo;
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
import se.hirt.mcp.tigerteam.TigerTeamModel.HubHealth;
import se.hirt.mcp.tigerteam.TigerTeamModel.JoinResult;
import se.hirt.mcp.tigerteam.TigerTeamModel.LeaderAnnouncement;
import se.hirt.mcp.tigerteam.TigerTeamModel.LockListing;
import se.hirt.mcp.tigerteam.TigerTeamModel.LockResult;
import se.hirt.mcp.tigerteam.TigerTeamModel.MessageKind;
import se.hirt.mcp.tigerteam.TigerTeamModel.NodeHeartbeatRequest;
import se.hirt.mcp.tigerteam.TigerTeamModel.PollResult;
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
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutorService;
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
import java.util.concurrent.ThreadLocalRandom;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;
import java.util.stream.Collectors;

/**
 * Electable Hub, Spoke Proxy Router, Live HTTP/1.1 SSE Hot-Standby Replicator, Auto-TLS 1.3 LAN
 * Cluster Listener, and Failover Engine.
 */
@ApplicationScoped
public class TigerTeamClusterService {

	private static final Logger LOG = Logger.getLogger(TigerTeamClusterService.class);

	public static final String HEADER_TARGET_HUB = "X-TigerTeam-Target-Hub";
	public static final String HEADER_TARGET_EPOCH = "X-TigerTeam-Target-Epoch";
	public static final String HEADER_PROTOCOL_VERSION = "X-TigerTeam-Protocol-Version";
	public static final String HEADER_MIN_PROTOCOL_VERSION = "X-TigerTeam-Min-Protocol-Version";
	public static final int HTTP_UPGRADE_REQUIRED = 426;

	private static final Map<Path, String> JVM_HUB_LOCK_OWNERS = new ConcurrentHashMap<>();

	private static final Set<String> MUTATING_RPC_OPS = Set.of("createChannel", "joinChannel", "leaveChannel",
			"resetMemberSessionToken", "removeOfflineAgent", "setCoordinator", "updateMemberStatus", "writeDocument",
			"setDocumentPermissions", "deleteDocument", "postMessage", "postThreadedMessage", "acquireLock",
			"renewLock", "releaseLock", "forceReleaseLock");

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

	@org.eclipse.microprofile.config.inject.ConfigProperty(name = "quarkus.application.version", defaultValue = "")
	String applicationVersion;

	@org.eclipse.microprofile.config.inject.ConfigProperty(name = "quarkus.mcp.server.server-info.instructions", defaultValue = "")
	String workerInstructions;

	private String workerLoopHint() {
		String base = (workerInstructions == null || workerInstructions.isBlank()) ? ""
				: (workerInstructions.trim() + " ");
		return base + "Maximum wait: " + config.maxWaitSeconds() + " seconds.";
	}

	private volatile String nodeId;
	private final String hostLabel = resolveHostLabel();
	private final String startedAt = Instant.now().toString();
	private final Object electionLock = new Object();
	private final Object snapshotSyncLock = new Object();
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
	private volatile ExecutorService probeExecutor;
	private volatile ScheduledExecutorService heartbeatScheduler;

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
	private volatile io.vertx.core.http.HttpServer lanTlsServer;
	private volatile String localClusterKey;
	private volatile String testAuthTokenOverride;

	private FileChannel hubLockChannel;
	private FileLock hubFileLock;

	private volatile int testBoundHttpPortOverride = -1;
	private volatile int localHttpPort;
	private volatile int localLanTlsPort;
	private volatile String localBaseUrl = "http://127.0.0.1:0";
	private volatile String localLanTlsUrl = "";
	// Start in non-authoritative SPOKE mode until election/bootstrap proves exclusive leadership.
	private volatile ClusterMode mode = ClusterMode.SPOKE;
	private volatile long epoch = 1L;
	private volatile long activeHubEpoch = 0L;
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
			writeJson(ctx, 200, Map.of("ok", true, "protocol", "tigerteam-" + localProtocolVersion, "protocolVersion",
					localProtocolVersion, "minProtocolVersion", localMinProtocolVersion, "tls", tlsServer));
		};
		router.get("/api/cluster/hello").handler(hello);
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
			ctx.vertx().executeBlocking(this::currentHealth, false).onSuccess(h -> writeJson(ctx, 200, h))
					.onFailure(err -> writeError(ctx, err));
		});

		router.get("/api/cluster/status").handler(ctx -> {
			if (!authorizeClusterRequest(ctx, tlsServer, false)) {
				return;
			}
			ctx.vertx().executeBlocking(this::getClusterStatus).onSuccess(s -> writeJson(ctx, 200, s))
					.onFailure(err -> writeError(ctx, err));
		});

		router.get("/api/cluster/snapshot").handler(ctx -> {
			if (!authorizeClusterRequest(ctx, tlsServer, false) || !requireActiveHubForClusterEndpoint(ctx)) {
				return;
			}
			final long snapEpoch = this.epoch;
			ctx.vertx().executeBlocking(() -> store.exportClusterSnapshot(nodeId, snapEpoch))
					.onSuccess(snap -> writeJson(ctx, 200, snap)).onFailure(err -> writeError(ctx, err));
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
					resp.write("id: " + ev.seq() + "\nevent: tigerteam\ndata: " + json + "\n\n");
				} catch (Exception ignored) {
				}
			});
			Runnable close = () -> {
				hubStreams.remove(resp);
				unsub.run();
			};
			resp.closeHandler(v -> close.run());
			resp.exceptionHandler(t -> close.run());
			hubStreams.add(resp);
			if (mode != ClusterMode.HUB) {
				close.run();
				resp.end();
				return;
			}
			resp.write(": hub=" + nodeId + " epoch=" + epoch + "\n\n");
		});

		router.post("/api/cluster/rpc").handler(bodyHandler).handler(ctx -> {
			if (!authorizeClusterRequest(ctx, tlsServer, true) || !requireActiveHubForClusterEndpoint(ctx)) {
				return;
			}
			ctx.vertx().executeBlocking(() -> {
				Map<String, Object> req = mapper.readValue(ctx.body().asString(), MAP_OBJ_TYPE);
				return dispatchLocalRpc(req);
			}).onSuccess(res -> writeJson(ctx, 200, Map.of("ok", true, "result", res != null ? res : Map.of())))
					.onFailure(err -> writeError(ctx, err));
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
				store.recordNodeHeartbeat(hb, System.currentTimeMillis(), store.defaultLeaseDurationMs());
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
				ctx.vertx().executeBlocking(() -> {
					VoteRequest vr = mapper.readValue(ctx.body().asString(), VoteRequest.class);
					return handleVoteRequest(vr, preview);
				}, false).onSuccess(res -> writeJson(ctx, 200, res)).onFailure(err -> writeError(ctx, err));
			});
		}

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
		eventHub.addDisconnectListener(this::onLocalSessionClosed);

		if (config.lanEnabled().orElse(false) && configuredAuthToken().isEmpty()) {
			LOG.warn("TIGERTEAM_LAN_ENABLED=true ignored because TIGERTEAM_AUTH_TOKEN is unset; "
					+ "staying in local loopback mode until TIGERTEAM_AUTH_TOKEN is configured.");
		}

		if (isLanModeEnabled()) {
			startLanTlsServer();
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

	private void ensureBootstrappedIfPortReady() {
		if (bootstrapped.get() || shuttingDown.get()) {
			return;
		}
		int boundPort = queryQuarkusBoundHttpPort();
		if (boundPort <= 0) {
			return;
		}
		boolean needInitialSpokeSync = false;
		boolean needQuorumElection = false;
		String initialLeaderId = null;
		String initialLeaderUrl = null;
		synchronized (electionLock) {
			if (bootstrapped.get() || shuttingDown.get()) {
				return;
			}
			TigerTeamStore.PersistedReplicaState persisted = store.readPersistedReplicaState();
			this.epoch = Math.max(this.epoch, Math.max(1L, store.currentPersistedEpoch()));
			// Restore failover/quorum candidacy only from durable proof of prior local Hub leadership
			// or a completed, sequence-verified snapshot sync with no interrupted spoke transition
			// pending (pending_sync_epoch == 0). Both former Hubs and former synced Spokes stay safe:
			// multi-store clusters still require a majority quorum, and handleVoteRequest enforces
			// Raft log completeness against each voter's (lastAuthoritativeEpoch, globalLastEventSeq).
			if (persisted.hasDurableVerifiedState()) {
				this.verifiedReplicaReady = true;
				this.verifiedLocalSeq = persisted.globalLastSeq();
			}
			detectLocalAddresses();
			int hbSec = Math.max(1, config.heartbeatIntervalSeconds());

			if (!config.clusterEnabled()) {
				tryAcquireLocalHubFileLock();
				long next = store.allocateNextHubEpoch(this.epoch);
				promoteSelfToHubLocked(next);
				bootstrapped.set(true);
				sendOrRecordHeartbeat();
				scheduleSafeFixedDelay("heartbeat", this::sendOrRecordHeartbeat, hbSec, hbSec);
				return;
			}

			if (isLanModeEnabled() && config.mdns().enabled()) {
				startMdnsInternal(config.mdns().group(), config.mdns().port(), true);
			}

			SpokeTransition transition = discoverOrElectHubLocked(config.discoveryTimeoutMs(), true);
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
		sendOrRecordHeartbeat();

		int hbSec = Math.max(1, config.heartbeatIntervalSeconds());
		int announceSec = Math.max(3, config.mdns().announceIntervalSeconds());
		scheduleSafeFixedDelay("cluster-maintenance", this::periodicClusterMaintenance, announceSec, announceSec);
		scheduleSafeFixedDelay("heartbeat", this::sendOrRecordHeartbeat, hbSec, hbSec);
		scheduleSafeFixedDelay("spoke-health", this::checkSpokeHubHealth, 2, 2);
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

	private void startLanTlsServer() {
		try {
			this.tlsIdentity = TigerTeamTlsAndAuth.generateSelfSignedIdentity(nodeId);
			Router lanRouter = Router.router(vertx);
			mountClusterRoutes(lanRouter, true);

			HttpServerOptions opts = new HttpServerOptions().setHost("0.0.0.0").setPort(Math.max(0, config.lanPort()))
					.setSsl(true)
					.setKeyCertOptions(new PfxOptions().setValue(Buffer.buffer(tlsIdentity.pkcs12Bytes()))
							.setPassword(tlsIdentity.pkcs12Password()))
					.setEnabledSecureTransportProtocols(Set.of("TLSv1.3"));

			io.vertx.core.http.HttpServer server = vertx.createHttpServer(opts).requestHandler(lanRouter);
			server.listen().toCompletionStage().toCompletableFuture().get(5, TimeUnit.SECONDS);
			this.lanTlsServer = server;
			this.localLanTlsPort = server.actualPort();
			detectLocalAddresses();
			LOG.infof("Encrypted TLS 1.3 LAN cluster listener active on 0.0.0.0:%d (cert SHA-256=%s...)",
					localLanTlsPort, tlsIdentity.certSha256Hex().substring(0, 16));
		} catch (Exception e) {
			throw new IllegalStateException("Failed to start TLS 1.3 LAN cluster listener", e);
		}
	}

	void onStop(
		@Observes
		ShutdownEvent ev) {
		shuttingDown.set(true);
		stopSpokeReplicationStream();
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
		io.vertx.core.http.HttpServer tlsSrv = this.lanTlsServer;
		this.lanTlsServer = null;
		if (tlsSrv != null) {
			try {
				tlsSrv.close().toCompletionStage().toCompletableFuture().get(2, TimeUnit.SECONDS);
			} catch (Exception ignored) {
			}
		}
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
				long next = store.allocateNextHubEpoch(epoch + 1L);
				promoteSelfToHubLocked(next);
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
		return localLanTlsUrl;
	}

	public HubHealth currentHealth() {
		ensureBootstrappedIfPortReady();
		return new HubHealth(nodeId, mode, epoch, store.globalLastEventSeq(), localBaseUrl, activeHubUrl,
				PlatformInfo.localOs(), PlatformInfo.localArch(), store.dataDirPath().toString(), startedAt,
				store.clusterId(), store.storageInstanceId(), localProtocolVersion, localMinProtocolVersion);
	}

	/** A new Spoke can still be holding a temporary local ID before the first snapshot. */
	String adoptedClusterId() {
		synchronized (electionLock) {
			return mode == ClusterMode.HUB || verifiedReplicaReady
					|| store.readPersistedReplicaState().hasDurableVerifiedState() ? store.clusterId() : null;
		}
	}

	public ClusterStatus getClusterStatus() {
		awaitBootstrappedForOperation();
		TigerTeamMdnsService mdns = this.mdnsService;
		List<DiscoveredPeer> peers = mdns != null ? new ArrayList<>(mdns.discoveredPeers()) : List.of();
		long nowMs = System.currentTimeMillis();
		if (mode == ClusterMode.HUB) {
			store.expireStaleLeases(nowMs, nodeId);
		}
		return new ClusterStatus(nodeId, mode, epoch, store.globalLastEventSeq(), localBaseUrl, localLanTlsUrl,
				isLanModeEnabled(), activeHubNodeId, activeHubUrl, config.heartbeatIntervalSeconds(),
				config.leaseTimeoutSeconds(), store.listNodes(nowMs), mdns != null, peers, localProtocolVersion,
				localMinProtocolVersion, mode == ClusterMode.HUB ? store.hasLiveVoterMajority(nowMs) : null,
				store.backupError());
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
		awaitBootstrappedForOperation();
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
		syncSnapshotFromActiveHubAsync();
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
		awaitBootstrappedForOperation();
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
					localJoin.reconnectToken());
			return new JoinResult(localJoin.createdChannel(), localJoin.member(), localJoin.state(),
					localJoin.reconnectToken(), workerLoopHint());
		}
		boolean hasProvidedToken = reconnectToken != null && !reconnectToken.isBlank();
		String spokeMintedToken = hasProvidedToken ? null : TigerTeamTlsAndAuth.randomHex(24);
		String proposedTokenHash = spokeMintedToken != null
				? TigerTeamTlsAndAuth.sha256Hex(spokeMintedToken.getBytes(StandardCharsets.UTF_8)) : null;

		Map<String, Object> args = new LinkedHashMap<>();
		args.put("channel", channel);
		args.put("agentId", agentId);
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
		eventHub.rememberAgentToken(finalRes.member().channel(), finalRes.member().agentId(), finalToken);
		syncSnapshotFromActiveHubAsync();
		return finalRes;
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
					state.locks(), state.locksAvailable());
		}
		return new JoinResult(res.createdChannel(), caller.withAgentGuid(guid), state, res.reconnectToken(),
				res.workerLoopHint());
	}

	private static boolean isCallerWithoutGuid(ChannelMember candidate, ChannelMember caller) {
		return candidate != null && candidate.agentGuid().isEmpty() && caller.channel().equals(candidate.channel())
				&& caller.agentId().equals(candidate.agentId());
	}

	public ChannelSummary leaveChannel(String channel, String agentId, String reason) {
		awaitBootstrappedForOperation();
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
		syncSnapshotFromActiveHubAsync();
		return res;
	}

	public ChannelEvent removeOfflineAgent(
		String channel, String targetAgentId, String actorId, String agentToken, String reason) {
		awaitBootstrappedForOperation();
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
		syncSnapshotFromActiveHubAsync();
		return result;
	}

	public ChannelMember resetMemberSessionToken(String channel, String targetAgentId, String actorId, String reason) {
		awaitBootstrappedForOperation();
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
		syncSnapshotFromActiveHubAsync();
		return res;
	}

	public ChannelState setCoordinator(String channel, String newCoordinatorId, String actorId, String reason) {
		awaitBootstrappedForOperation();
		if (mode == ClusterMode.HUB) {
			return store.setCoordinator(channel, newCoordinatorId, actorId, reason);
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
		syncSnapshotFromActiveHubAsync();
		return res;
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
		awaitBootstrappedForOperation();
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
		syncSnapshotFromActiveHubAsync();
		return res;
	}

	public ChannelState getChannelState(String channel, String viewerId, int recentEventLimit) {
		return getChannelState(channel, viewerId, recentEventLimit, TigerTeamEventView.FULL);
	}

	ChannelState getChannelState(String channel, String viewerId, int recentEventLimit, TigerTeamEventView view) {
		awaitBootstrappedForOperation();
		if (mode == ClusterMode.HUB) {
			return view.apply(store.getChannelState(channel, viewerId, recentEventLimit), recentEventLimit);
		}
		Map<String, Object> args = new LinkedHashMap<>();
		args.put("channel", channel);
		args.put("viewerId", viewerId);
		args.put("recentEventLimit", recentEventLimit);
		attachAgentToken(args, channel, viewerId);
		view.addArguments(args);
		ChannelState state = callHubRpc("getChannelState", args, new TypeReference<>() {
		}, id -> store.getChannelState(channel, viewerId, recentEventLimit));
		return view.apply(state, recentEventLimit);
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
		awaitBootstrappedForOperation();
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
		syncSnapshotFromActiveHubAsync();
		return res;
	}

	public DocumentSummary setDocumentPermissions(
		String channel, String docName, String actorId, String coordinatorAccess, String collaboratorAccess,
		Map<String, AccessLevel> agentUpdates, boolean replaceAgentOverrides) {
		awaitBootstrappedForOperation();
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
		syncSnapshotFromActiveHubAsync();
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
		awaitBootstrappedForOperation();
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
		syncSnapshotFromActiveHubAsync();
	}

	public ChannelEvent postMessage(
		String channel, String actorId, String kind, String subject, String body, List<String> explicitMentions) {
		return postMessage(channel, actorId, kind, subject, body, explicitMentions, null, false);
	}

	public ChannelEvent postMessage(
		String channel, String actorId, String kind, String subject, String body, List<String> explicitMentions,
		Long replyToSeq, Boolean broadcast) {
		awaitBootstrappedForOperation();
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
		syncSnapshotFromActiveHubAsync();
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
			return view.apply(store.pollEventsWithCursor(channel, afterSeq, limit, typeFilter, mentionTargetAgentId,
					threadSeq, includeThreadReplies));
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
			view.addArguments(args);
			String opName = needsThreadedOp ? "pollEventsThreaded" : "pollEventsWithCursor";
			return view.apply(callHubRpc(opName, args, POLL_RESULT_TYPE, id -> store.pollEventsWithCursor(channel,
					afterSeq, limit, typeFilter, mentionTargetAgentId, threadSeq, includeThreadReplies)));
		} catch (LegacyHubUnsupportedException e) {
			// An older Hub without locks or threads emits neither lock events nor thread replies, so
			// the local replica gives the exact answer without advancing past unseen remote events.
			return view.apply(store.pollEventsWithCursor(channel, afterSeq, limit, typeFilter, mentionTargetAgentId,
					threadSeq, includeThreadReplies));
		}
	}

	// ── Advisory locks ─────────────────────────────────────────────────────

	public LockResult acquireLock(String channel, String agentId, String lockKey, Integer ttlSeconds, String purpose) {
		awaitBootstrappedForOperation();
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
		awaitBootstrappedForOperation();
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
		awaitBootstrappedForOperation();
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
		awaitBootstrappedForOperation();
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
			syncSnapshotFromActiveHubAsync();
			return res;
		} catch (LegacyHubUnsupportedException e) {
			throw new IllegalStateException(legacyHubLockMessage());
		}
	}

	private String legacyHubLockMessage() {
		return "The active Hub (" + this.activeHubNodeId + ") runs cluster protocol 1, which has no advisory locks."
				+ " Upgrade that node or let a v2 node become Hub.";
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
		if (localLanTlsPort > 0) {
			String configuredHost = config.lanAdvertiseHost().map(String::trim).filter(s -> !s.isEmpty()).orElse(null);
			TigerTeamMdnsService mdns = this.mdnsService;
			String lanHost = configuredHost != null ? configuredHost
					: (mdns != null ? mdns.preferredLanHostAddress() : detectPreferredLanIpv4());
			if (configuredHost == null && TigerTeamTlsAndAuth.isLoopbackHost(lanHost)) {
				LOG.warn(
						"LAN TLS cluster listener is active, but no RFC 1918 site-local or link-local IPv4 interface was found; "
								+ "advertising 127.0.0.1 (set TIGERTEAM_LAN_ADVERTISE_HOST=<ip-or-host> for Tailscale or overlay networks)");
			}
			this.localLanTlsUrl = "https://" + lanHost + ":" + localLanTlsPort;
		} else {
			this.localLanTlsUrl = "";
		}
		if (mode == ClusterMode.HUB) {
			this.activeHubUrl = !localLanTlsUrl.isEmpty() ? localLanTlsUrl : localBaseUrl;
		}
	}

	private void startMdnsInternal(String group, int port, boolean includeLoopback) {
		try {
			TigerTeamMdnsService svc = new TigerTeamMdnsService(group, port, includeLoopback);
			svc.addPeerListener(this::onMdnsPeerEvent);
			svc.start();
			this.mdnsService = svc;
			detectLocalAddresses();
			LOG.infof("mDNS discovery listening on %s:%d (%s)", group, port, TigerTeamMdnsService.SERVICE_TYPE);
		} catch (IOException e) {
			LOG.warnf("Could not start mDNS on %s:%d (%s) — continuing with local hub.json discovery", group, port,
					e.getMessage());
		}
	}

	private void discoverOrElectHub(int waitWindowMs, boolean initialBoot) {
		SpokeTransition transition;
		synchronized (electionLock) {
			transition = discoverOrElectHubLocked(waitWindowMs, initialBoot);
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
	 * {@link #syncSnapshotFromActiveHub()} inside {@code electionLock} (preventing lock-order
	 * inversion with {@link #snapshotSyncLock}).
	 */
	private SpokeTransition discoverOrElectHubLocked(int waitWindowMs, boolean initialBoot) {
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
							&& !isSameClusterStaleEpoch(leaderHealth)) {
						return transitionToSpokeLocked(leaderHealth.nodeId(), redirected, leaderHealth.epoch(),
								leaderHealth.storageInstanceId());
					}
				} else if (health != null && health.mode() == ClusterMode.HUB && !nodeId.equals(health.nodeId())
						&& isCompatibleCluster(health.clusterId()) && !isSameClusterStaleEpoch(health)) {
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
			mdns.sendDiscoveryQuery();
			if (waitWindowMs > 0) {
				try {
					Thread.sleep(waitWindowMs);
				} catch (InterruptedException ie) {
					Thread.currentThread().interrupt();
				}
			}
			HubCandidate best = findBestReachableMdnsHub(mdns);
			if (best != null) {
				return transitionToSpokeLocked(best.health().nodeId(), best.url(), best.health().epoch(),
						best.health().storageInstanceId());
			}
		}

		// 4. Refuse promoting an unverified standby replica (both on initial boot of an interrupted or
		// unverified replica and during runtime failover); only genuinely fresh uninitialized stores may
		// bootstrap a brand-new standalone cluster without prior verified state.
		if (!canPromoteLocalStoreLocked(initialBoot)) {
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
		long allocatedEpoch = store.allocateNextHubEpoch(floorEpoch);
		promoteSelfToHubLocked(allocatedEpoch);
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
		if (isSameClusterStaleEpoch(targetHealth)) {
			throw new IllegalStateException("Configured TIGERTEAM_HUB_URL '" + targetUrl + "' reports stale epoch="
					+ targetHealth.epoch() + " below local observed leader epoch=" + store.lastObservedLeaderEpoch());
		}
		return new HubCandidate(targetUrl, targetHealth);
	}

	private boolean canPromoteLocalStoreLocked(boolean allowFreshStoreBootstrap) {
		if (verifiedReplicaReady && store.globalLastEventSeq() >= verifiedLocalSeq) {
			return true;
		}
		return allowFreshStoreBootstrap && store.readPersistedReplicaState().isFreshUninitializedStore();
	}

	private boolean isOwnLocalUrl(String candidateUrl) {
		return candidateUrl.equalsIgnoreCase(localBaseUrl)
				|| (!localLanTlsUrl.isEmpty() && candidateUrl.equalsIgnoreCase(localLanTlsUrl));
	}

	private boolean isRemotePeerUrl(String rawUrl) {
		if (rawUrl == null || rawUrl.isBlank()) {
			return false;
		}
		return !isOwnLocalUrl(stripTrailingSlash(rawUrl.trim()));
	}

	private boolean holdsLocalHubFileLock() {
		return hubFileLock != null && hubFileLock.isValid();
	}

	private boolean tryAcquireLocalHubFileLock() {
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
			if (isSameClusterStaleEpoch(h)) {
				LOG.debugf("Ignoring discovered same-cluster Hub %s (%s) with stale epoch=%d (localObservedLeader=%d)",
						h.nodeId(), reachable.url(), h.epoch(), store.lastObservedLeaderEpoch());
				continue;
			}
			if (best == null || outranks(h.epoch(), h.globalLastSeq(), h.nodeId(), best.health().epoch(),
					best.health().globalLastSeq(), best.health().nodeId())) {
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

	private boolean isSameClusterStaleEpoch(HubHealth h) {
		return h != null && h.clusterId() != null && !h.clusterId().isBlank() && h.clusterId().equals(store.clusterId())
				&& h.epoch() < store.lastObservedLeaderEpoch();
	}

	private String advertisedClusterUrl() {
		if (localLanTlsPort > 0) {
			if (mode == ClusterMode.SPOKE && activeHubUrl != null && !activeHubUrl.isBlank()) {
				try {
					String hubHost = URI.create(activeHubUrl).getHost();
					if (TigerTeamTlsAndAuth.isLoopbackHost(hubHost)) {
						return "https://127.0.0.1:" + localLanTlsPort;
					}
				} catch (Exception ignored) {
				}
			}
			if (!localLanTlsUrl.isEmpty()) {
				return localLanTlsUrl;
			}
			return "https://127.0.0.1:" + localLanTlsPort;
		}
		return localBaseUrl;
	}

	private void promoteSelfToHubLocked(long newEpoch) {
		promoteSelfToHubLocked(newEpoch, Set.of());
	}

	private void promoteSelfToHubLocked(long newEpoch, Set<String> grantedStores) {
		if (newEpoch < this.epoch) {
			throw new IllegalStateException("Refusing to promote local node " + nodeId
					+ " with superseded candidate epoch " + newEpoch + " below current epoch " + this.epoch);
		}
		stopSpokeReplicationStream();
		this.epoch = newEpoch;
		this.activeHubEpoch = this.epoch;
		this.activeHubNodeId = this.nodeId;
		this.verifiedReplicaReady = true;
		this.verifiedLeaderNodeId = this.nodeId;
		this.verifiedLocalSeq = store.globalLastEventSeq();
		resetCampaignDelay();
		store.startHubGracePeriod(System.currentTimeMillis(), grantedStores);
		this.mode = ClusterMode.HUB;
		detectLocalAddresses();
		this.activeHubUrl = advertisedClusterUrl();
		store.recordLocalHubLeadership(this.epoch);
		store.upsertClusterVoter(store.storageInstanceId(), this.nodeId, advertisedClusterUrl());
		// Lock leases copied from the previous Hub get a full lease from now: this node never saw their renewals.
		int rebasedLocks = store.rebaseReplicatedLockLeases(System.currentTimeMillis());
		if (rebasedLocks > 0) {
			LOG.infof("Re-based %d replicated advisory lock lease(s) on promotion to HUB", rebasedLocks);
		}

		writeHubLeaseFile();
		updateMdnsAdvertisement();
		eventHub.onReplicatedSnapshotApplied();
		LOG.infof("Node %s elected as HUB (epoch=%d, seq=%d, loopback=%s, lanTls=%s)", nodeId, epoch,
				store.globalLastEventSeq(), localBaseUrl, localLanTlsUrl.isEmpty() ? "disabled" : localLanTlsUrl);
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
		String normUrl = stripTrailingSlash(leaderUrl);
		long normalizedEpoch = Math.max(1L, leaderEpoch);
		if (mode == ClusterMode.SPOKE && Objects.equals(leaderNodeId, activeHubNodeId) && activeHubUrl != null
				&& !activeHubUrl.isBlank() && normalizedEpoch <= this.activeHubEpoch) {
			// Already attached to this exact Hub node at an equal-or-older epoch; avoid multi-NIC URL churn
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
			if (!sameSharedDataDir) {
				this.verifiedReplicaReady = false;
			}
		}
		this.activeHubEpoch = normalizedEpoch;
		this.epoch = Math.max(this.epoch, normalizedEpoch);
		this.activeHubNodeId = leaderNodeId;
		this.activeHubUrl = normUrl;
		this.mode = ClusterMode.SPOKE;
		store.stopHubPruning();
		store.recordPendingSpokeTransition(this.activeHubEpoch, leaderNodeId, changedLeader && !sameSharedDataDir);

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
		if (clusterScheduler != null && !shuttingDown.get()) {
			clusterScheduler.execute(() -> {
				try {
					sendOrRecordHeartbeat();
				} catch (Throwable ignored) {
				}
			});
		}
	}

	private void onMdnsPeerEvent(DiscoveredPeer peer) {
		if (shuttingDown.get() || nodeId.equals(peer.nodeId())) {
			return;
		}
		if (peer.goodbye()) {
			if (mode == ClusterMode.SPOKE && peer.nodeId().equals(activeHubNodeId)) {
				LOG.infof("Received mDNS goodbye from HUB %s — triggering immediate failover election", peer.nodeId());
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
		if (mode == ClusterMode.HUB) {
			long mySeq = store.globalLastEventSeq();
			if (outranks(peer.epoch(), peer.lastSeq(), peer.nodeId(), this.epoch, mySeq, this.nodeId)) {
				probes().execute(() -> {
					TigerTeamMdnsService mdns = this.mdnsService;
					HubCandidate cand = probePeerCandidates(mdns, peer);
					if (cand != null && isCompatibleCluster(cand.health().clusterId())
							&& outranks(cand.health().epoch(), cand.health().globalLastSeq(), cand.health().nodeId(),
									this.epoch, store.globalLastEventSeq(), this.nodeId)) {
						LOG.infof("Stepping down from HUB to SPOKE: peer %s outranks us (epoch %d vs %d)",
								cand.health().nodeId(), cand.health().epoch(), this.epoch);
						becomeSpoke(cand.health().nodeId(), cand.url(), cand.health().epoch(),
								cand.health().storageInstanceId());
					}
				});
			}
		} else if (mode == ClusterMode.SPOKE && !peer.nodeId().equals(activeHubNodeId)
				&& peer.epoch() > this.activeHubEpoch && peer.epoch() >= store.lastObservedLeaderEpoch()) {
			probes().execute(() -> {
				TigerTeamMdnsService mdns = this.mdnsService;
				HubCandidate cand = probePeerCandidates(mdns, peer);
				if (cand != null && isCompatibleCluster(cand.health().clusterId())
						&& !isSameClusterStaleEpoch(cand.health())
						&& cand.health().epoch() >= Math.max(this.activeHubEpoch, store.lastObservedLeaderEpoch())) {
					becomeSpoke(cand.health().nodeId(), cand.url(), cand.health().epoch(),
							cand.health().storageInstanceId());
				}
			});
		}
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
		if (shuttingDown.get() || !bootstrapped.get()) {
			return;
		}
		List<ChannelAgentRef> active = eventHub.activeLocalSessions();
		List<ChannelAgentRef> disconnected = drainPendingDisconnects();
		long nowMs = System.currentTimeMillis();
		long leaseMs = store.defaultLeaseDurationMs();

		if (mode == ClusterMode.HUB) {
			NodeHeartbeatRequest hb = new NodeHeartbeatRequest(nodeId, ClusterMode.HUB, epoch, localBaseUrl,
					PlatformInfo.localOs(), PlatformInfo.localArch(), active, disconnected, store.storageInstanceId(),
					advertisedClusterUrl(), localServerVersion(), localProtocolVersion, store.clusterId());
			store.recordNodeHeartbeat(hb, nowMs, leaseMs);
			store.expireStaleLeases(nowMs, nodeId);
			return;
		}

		String hubUrl = this.activeHubUrl;
		String targetLeader = this.activeHubNodeId;
		long targetEpoch = this.activeHubEpoch;
		if (hubUrl == null || hubUrl.isBlank()) {
			pendingDisconnects.addAll(disconnected);
			return;
		}
		NodeHeartbeatRequest hb = new NodeHeartbeatRequest(nodeId, ClusterMode.SPOKE, targetEpoch, localBaseUrl,
				PlatformInfo.localOs(), PlatformInfo.localArch(), active, disconnected, store.storageInstanceId(),
				advertisedClusterUrl(), localServerVersion(), localProtocolVersion,
				verifiedReplicaReady ? store.clusterId() : null);
		try {
			byte[] payload = mapper.writeValueAsBytes(hb);
			HttpResponse<String> resp = sendClusterRequest(hubUrl, "POST", "/api/cluster/heartbeat", payload,
					Duration.ofMillis(1500), HttpResponse.BodyHandlers.ofString(), targetLeader, targetEpoch,
					Map.of("Content-Type", "application/json"));
			if (resp.statusCode() == 409) {
				pendingDisconnects.addAll(disconnected);
				clusterScheduler.execute(this::reconcileLeaderConflict);
			} else if (resp.statusCode() >= 400) {
				pendingDisconnects.addAll(disconnected);
			}
		} catch (Exception e) {
			pendingDisconnects.addAll(disconnected);
			if (!shuttingDown.get())
				clusterScheduler.execute(this::checkSpokeHubHealth);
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
			if (activeHubUrl != null && !activeHubUrl.isBlank()) {
				this.lastUnreachableHubUrl = activeHubUrl;
				this.lastHubUnreachableAtMs = System.currentTimeMillis();
			}
			LOG.infof("Active HUB %s (%s) is unreachable or stale — starting failover election", activeHubNodeId,
					activeHubUrl);
			triggerFailoverElection();
		} else if (!h.nodeId().equals(activeHubNodeId) || h.epoch() > this.activeHubEpoch) {
			becomeSpoke(h.nodeId(), activeHubUrl, h.epoch(), h.storageInstanceId());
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

	void triggerFailoverElection() {
		if (shuttingDown.get()) {
			return;
		}
		SpokeTransition transition = null;
		synchronized (electionLock) {
			if (mode == ClusterMode.HUB || campaignRunning.get() != null) {
				return;
			}
			// Join an in-progress local promotion before applying the request throttle.
			long now = System.currentTimeMillis();
			if (now - lastFailoverAttempt.get() < 2000L)
				return;
			lastFailoverAttempt.set(now);
			HubHealth current = (activeHubUrl == null || activeHubUrl.isBlank()
					|| (Objects.equals(activeHubUrl, lastUnreachableHubUrl)
							&& (System.currentTimeMillis() - lastHubUnreachableAtMs) < 1_500L)) ? null
									: probeHubHealthShort(activeHubUrl, Duration.ofMillis(700));
			if (current != null && current.mode() == ClusterMode.HUB && isCompatibleCluster(current.clusterId())
					&& !isSameClusterStaleEpoch(current)) {
				if (!current.nodeId().equals(activeHubNodeId) || current.epoch() > this.activeHubEpoch) {
					transition = transitionToSpokeLocked(current.nodeId(), activeHubUrl, current.epoch(),
							current.storageInstanceId());
				}
			} else {
				if (activeHubUrl != null && !activeHubUrl.isBlank()) {
					this.lastUnreachableHubUrl = activeHubUrl;
					this.lastHubUnreachableAtMs = System.currentTimeMillis();
				}
				transition = discoverOrElectHubLocked(Math.min(150, config.discoveryTimeoutMs()), false);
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
		if (voterBest != null && (best == null
				|| outranks(voterBest.health().epoch(), voterBest.health().globalLastSeq(), voterBest.health().nodeId(),
						best.health().epoch(), best.health().globalLastSeq(), best.health().nodeId()))) {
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
			if (store.storageInstanceId().equals(v.storageInstanceId()) || !isRemotePeerUrl(v.clusterUrl())
					|| Objects.equals(v.nodeId(), skipDeadNodeId)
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
			if (best == null || outranks(h.epoch(), h.globalLastSeq(), h.nodeId(), best.health().epoch(),
					best.health().globalLastSeq(), best.health().nodeId())) {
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
				|| !store.clusterId().equals(health.clusterId()) || isSameClusterStaleEpoch(health))
			return null;
		return new HubCandidate(url, health);
	}

	private record PeerProof(ClusterVoter peer, long term, boolean granted, boolean unreachable, String legacyNode) {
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

	private PeerProof preVote(ClusterVoter peer, VoteRequest proposal) {
		HubHealth health = healthAsync(peer.clusterUrl(), 700).join();
		if (health == null || !proposal.clusterId().equals(health.clusterId())
				|| !peer.storageInstanceId().equals(health.storageInstanceId()) || nodeId.equals(health.nodeId()))
			return null;
		long term = health.epoch();
		try {
			HttpResponse<String> response = sendClusterRequest(peer.clusterUrl(), "POST", "/api/cluster/prevote",
					mapper.writeValueAsBytes(proposal), Duration.ofMillis(1500), HttpResponse.BodyHandlers.ofString(),
					null, 0L, Map.of("Content-Type", "application/json"));
			if (response.statusCode() == 404) {
				boolean seen = legacyProbe(peer, proposal);
				return new PeerProof(peer, term, seen, !seen, health.nodeId());
			}
			if (response.statusCode() == 200) {
				VoteResponse reply = mapper.readValue(response.body(), VoteResponse.class);
				if (peer.storageInstanceId().equals(reply.voterStorageId())) {
					if (!reply.granted())
						LOG.infof("Pre-vote on %s declined by %s at term %d (%s)", nodeId, peer.nodeId(), reply.term(),
								reply.denyReason());
					return new PeerProof(peer, Math.max(term, reply.term()),
							reply.granted() && Boolean.TRUE.equals(reply.reverseVerified()),
							"CANDIDATE_UNREACHABLE".equals(reply.denyReason()), null);
				}
			}
		} catch (Exception e) {
			LOG.debugf("Pre-vote at %s failed: %s", peer.nodeId(), e.toString());
		}
		return new PeerProof(peer, term, false, false, null);
	}

	private VoteResponse requestVote(ClusterVoter peer, VoteRequest ballot) {
		try {
			HttpResponse<String> response = sendClusterRequest(peer.clusterUrl(), "POST", "/api/cluster/vote",
					mapper.writeValueAsBytes(ballot), Duration.ofMillis(1800), HttpResponse.BodyHandlers.ofString(),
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

	private void attemptMultiStoreQuorumElection(boolean initialBoot) {
		CompletableFuture<Void> progress = new CompletableFuture<>();
		if (!campaignRunning.compareAndSet(null, progress))
			return;
		try {
			if (shuttingDown.get() || mode == ClusterMode.HUB || !isPeerElectionRpcEnabled())
				return;
			HubCandidate hub = findBestReachableLocalOrVoterHub(null, null);
			if (hub != null) {
				becomeSpoke(hub.health().nodeId(), hub.url(), hub.health().epoch(), hub.health().storageInstanceId());
				return;
			}
			if (System.currentTimeMillis() < Math.max(nextCampaignMs, unreachableUntilMs))
				return;
			long generation = store.voterGeneration();
			List<ClusterVoter> voters = store.listClusterVoters();
			String own = store.storageInstanceId();
			if (voters.stream().noneMatch(v -> own.equals(v.storageInstanceId())))
				return;
			int quorum = voters.size() / 2 + 1;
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
				proposal = new VoteRequest(store.clusterId(), nodeId, own, advertisedClusterUrl(),
						Math.addExact(term, 1), store.verifiedLogEpoch(), store.globalLastEventSeq(), false);
			}
			var peers = voters.stream()
					.filter(v -> !own.equals(v.storageInstanceId()) && isRemotePeerUrl(v.clusterUrl())).toList();
			var replies = parallelBallot(peers, v -> preVote(v, proposal));
			Set<String> reachable = replies.stream().map(r -> r.peer().storageInstanceId()).collect(Collectors.toSet());
			if (!previousReachable.containsAll(reachable))
				campaignDelayMs = 2000;
			previousReachable = reachable;
			List<ClusterVoter> proven = replies.stream().filter(PeerProof::granted).map(PeerProof::peer).toList();
			for (PeerProof reply : replies)
				observedPeerTerm.accumulateAndGet(reply.term(), Math::max);
			if (1 + proven.size() < quorum) {
				LOG.infof("Pre-vote on %s obtained %d/%d stores (quorum=%d, replies=%d, proposed epoch=%d)", nodeId,
						1 + proven.size(), voters.size(), quorum, replies.size(), proposal.candidateEpoch());
				long lost = replies.stream().filter(PeerProof::unreachable).count();
				unreachableRounds = 1 + proven.size() + lost >= quorum ? unreachableRounds + 1 : 0;
				if (unreachableRounds == 1)
					campaignDelayMs = 2000L;
				if (unreachableRounds >= 2) {
					unreachableRounds = 0;
					unreachableUntilMs = System.currentTimeMillis() + 60000L;
					LOG.warnf(
							"Voters could not reach candidate %s. Check the firewall and advertised URL. Pausing campaigns for 60 s.",
							proposal.candidateUrl());
				}
				deferCampaign();
				return;
			}
			unreachableRounds = 0;
			// Stagger overlapping ballots after the parallel proofs complete. A
			// powered-off store must not delay a healthy candidate. Leave time
			// for the preferred peer's 400 ms reverse check before self-voting.
			long rank = proven.stream().filter(v -> v.storageInstanceId().compareTo(own) < 0).count();
			if (rank > 0) {
				try {
					Thread.sleep(Math.min(2400L, rank * 800L) + ThreadLocalRandom.current().nextLong(80L));
				} catch (InterruptedException e) {
					Thread.currentThread().interrupt();
					return;
				}
			}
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
				if (1 + proven.size() < quorum) {
					deferCampaign();
					return;
				}
			}
			synchronized (electionLock) {
				if (System.currentTimeMillis() - lastVoteGrantedAtMs < 1500L
						|| !sameRound(generation, voters, proposal, leaderEpoch, leader)
						|| !tryAcquireLocalHubFileLock())
					return;
			}
			try {
				final VoteRequest ballot;
				synchronized (electionLock) {
					if (!holdsLocalHubFileLock() || !sameRound(generation, voters, proposal, leaderEpoch, leader))
						return;
					long next = Math.addExact(
							Math.max(observedPeerTerm.get(), Math.max(epoch, store.currentPersistedEpoch())), 1);
					// A competing vote while proofs were being gathered invalidates this campaign.
					if (epoch >= proposal.candidateEpoch()
							|| store.currentPersistedEpoch() >= proposal.candidateEpoch()) {
						deferCampaign();
						return;
					}
					ballot = new VoteRequest(proposal.clusterId(), nodeId, own, proposal.candidateUrl(), next,
							proposal.lastLogEpoch(), proposal.lastLogSeq(), false);
					if (!store.tryCastPersistedVote(next, nodeId)) {
						deferCampaign();
						return;
					}
					epoch = next;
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
				synchronized (electionLock) {
					var durable = store.readPersistedReplicaState();
					long term = ballot.candidateEpoch();
					if (granted.size() < quorum || observedPeerTerm.get() > term || epoch != term
							|| activeHubEpoch >= term || store.currentPersistedEpoch() != term
							|| durable.votedForEpoch() != term || !nodeId.equals(durable.votedForNodeId())
							|| !holdsLocalHubFileLock()
							|| !sameRound(generation, voters, ballot, leaderEpoch, leader)) {
						LOG.infof("Discarding ballot on %s at epoch %d (grants=%d, quorum=%d, highest peer term=%d)",
								nodeId, term, granted.size(), quorum, observedPeerTerm.get());
						deferCampaign();
						return;
					}
					promoteSelfToHubLocked(term, granted);
				}
				LeaderAnnouncement ann = new LeaderAnnouncement(ballot.clusterId(), nodeId, own, ballot.candidateUrl(),
						ballot.candidateEpoch());
				byte[] bytes = mapper.writeValueAsBytes(ann);
				for (ClusterVoter peer : peers)
					probes().execute(() -> {
						try {
							sendClusterRequest(peer.clusterUrl(), "POST", "/api/cluster/announce-leader", bytes,
									Duration.ofMillis(1500), HttpResponse.BodyHandlers.discarding(), null, 0L,
									Map.of("Content-Type", "application/json"));
						} catch (Exception e) {
							LOG.debugf("Announcement to %s failed: %s", peer.nodeId(), e.toString());
						}
					});
			} finally {
				synchronized (electionLock) {
					if (mode != ClusterMode.HUB)
						releaseLocalHubFileLock();
				}
			}
		} finally {
			progress.complete(null);
			campaignRunning.compareAndSet(progress, null);
		}
	}

	private void deferCampaign() {
		nextCampaignMs = System.currentTimeMillis() + campaignDelayMs;
		campaignDelayMs = Math.min(30000L, 2 * campaignDelayMs);
	}

	private void resetCampaignDelay() {
		nextCampaignMs = 0;
		campaignDelayMs = 2000L;
		unreachableUntilMs = 0;
		unreachableRounds = 0;
	}

	private VoteResponse handleVoteRequest(VoteRequest req, boolean preview) {
		String leader = activeHubUrl;
		long observedLeader = activeHubEpoch;
		if (req == null || req.candidateNodeId() == null || req.candidateNodeId().isBlank()
				|| req.candidateStorageId() == null || req.candidateUrl() == null
				|| !isRemotePeerUrl(req.candidateUrl()) || !store.clusterId().equals(req.clusterId())
				|| !eligibleVoters(req)) {
			return voteReply(false, false, "NOT_A_VOTER");
		}
		// No network I/O under electionLock. Verify the candidate itself, not
		// just a successful hello by some process that knows the shared key.
		var reverse = healthAsync(req.candidateUrl(), 400, 800);
		var incumbent = !req.abdicationHandoff() && mode == ClusterMode.SPOKE && isRemotePeerUrl(leader)
				&& !req.candidateNodeId().equals(activeHubNodeId) ? healthAsync(leader, 400, 800)
						: CompletableFuture.<HubHealth> completedFuture(null);
		HubHealth candidate = reverse.join();
		HubHealth live = incumbent.join();
		boolean verified = candidate != null && req.clusterId().equals(candidate.clusterId())
				&& req.candidateStorageId().equals(candidate.storageInstanceId())
				&& req.candidateNodeId().equals(candidate.nodeId());
		synchronized (electionLock) {
			if (!verified)
				return voteReply(false, false, "CANDIDATE_UNREACHABLE");
			if (shuttingDown.get() || !store.clusterId().equals(req.clusterId()) || !eligibleVoters(req)) {
				return voteReply(false, true, "NOT_A_VOTER");
			}
			long myTerm = Math.max(epoch, store.currentPersistedEpoch());
			if (!req.abdicationHandoff()
					&& ((mode == ClusterMode.HUB && store.hasLiveVoterMajority(System.currentTimeMillis()))
							|| !Objects.equals(leader, activeHubUrl) || observedLeader != activeHubEpoch
							|| (live != null && live.mode() == ClusterMode.HUB
									&& req.clusterId().equals(live.clusterId()) && !isSameClusterStaleEpoch(live)))) {
				return voteReply(false, true, "LIVE_HUB");
			}
			var state = store.readPersistedReplicaState();
			if (!state.readSucceeded() || req.candidateEpoch() < myTerm
					|| (mode == ClusterMode.HUB && req.candidateEpoch() <= myTerm)
					|| (state.votedForEpoch() == req.candidateEpoch() && !state.votedForNodeId().isBlank()
							&& !state.votedForNodeId().equals(req.candidateNodeId()))
					|| req.lastLogEpoch() < state.verifiedLogEpoch()
					|| (req.lastLogEpoch() == state.verifiedLogEpoch() && req.lastLogSeq() < state.globalLastSeq())) {
				return voteReply(false, true, "STALE_LOG");
			}
			if (preview)
				return voteReply(true, true, null);
			if (!store.tryCastPersistedVote(req.candidateEpoch(), req.candidateNodeId())) {
				return voteReply(false, true, "STALE_LOG");
			}
			lastVoteGrantedAtMs = System.currentTimeMillis();
			epoch = Math.max(epoch, req.candidateEpoch());
			if (mode == ClusterMode.HUB) {
				mode = ClusterMode.SPOKE;
				activeHubNodeId = "";
				activeHubUrl = "";
				stopSpokeReplicationStream();
				store.stopHubPruning();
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

	private VoteResponse voteReply(boolean granted, boolean reverse, String reason) {
		return new VoteResponse(granted, Math.max(epoch, store.currentPersistedEpoch()), store.storageInstanceId(),
				activeHubNodeId, activeHubUrl, reverse, reason);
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

	private CompletableFuture<HubHealth> healthAsync(String url, long millis) {
		return healthAsync(url, millis, millis);
	}

	private CompletableFuture<HubHealth> healthAsync(String url, long millis, long budget) {
		return CompletableFuture.supplyAsync(() -> probeHubHealthShort(url, Duration.ofMillis(millis)), probes())
				.completeOnTimeout(null, budget, TimeUnit.MILLISECONDS).exceptionally(ex -> null);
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
		if (mode == ClusterMode.HUB) {
			// 1. If explicit TIGERTEAM_HUB_URL was configured and we promoted during an outage, re-probe it!
			Optional<String> configuredUrl = config.hubUrl();
			if (configuredUrl.isPresent() && !configuredUrl.get().isBlank()) {
				String candidateUrl = stripTrailingSlash(configuredUrl.get().trim());
				if (!isOwnLocalUrl(candidateUrl)) {
					HubHealth h = healthAsync(candidateUrl, 700).join();
					if (h != null && h.mode() == ClusterMode.HUB && !nodeId.equals(h.nodeId())
							&& isCompatibleCluster(h.clusterId()) && outranks(h.epoch(), h.globalLastSeq(), h.nodeId(),
									this.epoch, store.globalLastEventSeq(), this.nodeId)) {
						LOG.infof("Stepping down from HUB to SPOKE: configured Hub %s (%s) is online at epoch=%d",
								h.nodeId(), candidateUrl, h.epoch());
						becomeSpoke(h.nodeId(), candidateUrl, h.epoch(), h.storageInstanceId());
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
			if (voterHub != null && outranks(voterHub.health().epoch(), voterHub.health().globalLastSeq(),
					voterHub.health().nodeId(), this.epoch, store.globalLastEventSeq(), this.nodeId)) {
				LOG.infof("Stepping down from HUB to SPOKE: voter Hub %s (%s) outranks us (epoch=%d vs %d)",
						voterHub.health().nodeId(), voterHub.url(), voterHub.health().epoch(), this.epoch);
				becomeSpoke(voterHub.health().nodeId(), voterHub.url(), voterHub.health().epoch(),
						voterHub.health().storageInstanceId());
				return;
			}
			store.upsertClusterVoter(store.storageInstanceId(), nodeId, advertisedClusterUrl());
			writeHubLeaseFile();
			updateMdnsAdvertisement();
		}
	}

	private void updateMdnsAdvertisement() {
		TigerTeamMdnsService mdns = this.mdnsService;
		if (mdns == null || mode != ClusterMode.HUB) {
			return;
		}
		if (localLanTlsPort > 0) {
			mdns.setAdvertisedHub(new AdvertisedHub(nodeId, hostLabel, "https", localLanTlsPort, epoch,
					store.globalLastEventSeq(), PlatformInfo.localOs(), PlatformInfo.localArch(), true,
					localProtocolVersion, localMinProtocolVersion));
		} else if (localHttpPort > 0) {
			mdns.setAdvertisedHub(new AdvertisedHub(nodeId, hostLabel, "http", localHttpPort, epoch,
					store.globalLastEventSeq(), PlatformInfo.localOs(), PlatformInfo.localArch(),
					configuredAuthToken().isPresent(), localProtocolVersion, localMinProtocolVersion));
		}
	}

	private void syncSnapshotFromActiveHubAsync() {
		if (mode != ClusterMode.SPOKE || clusterScheduler == null || shuttingDown.get()) {
			return;
		}
		clusterScheduler.execute(() -> {
			try {
				syncSnapshotFromActiveHub();
			} catch (Throwable ignored) {
			}
		});
	}

	void syncSnapshotFromActiveHub() {
		syncSnapshotFromActiveHub(false);
	}

	private void syncSnapshotFromActiveHub(boolean rethrowClusterMismatch) {
		synchronized (snapshotSyncLock) {
			final String expectedUrl;
			final String expectedLeaderId;
			final long expectedEpoch;
			synchronized (electionLock) {
				if (mode != ClusterMode.SPOKE || activeHubUrl == null || shuttingDown.get()) {
					return;
				}
				expectedUrl = this.activeHubUrl;
				expectedLeaderId = this.activeHubNodeId;
				expectedEpoch = this.activeHubEpoch;
			}
			try {
				HttpResponse<String> resp = sendClusterRequest(expectedUrl, "GET", "/api/cluster/snapshot", null,
						Duration.ofSeconds(4), HttpResponse.BodyHandlers.ofString(), expectedLeaderId, expectedEpoch,
						Map.of());
				if (resp.statusCode() == 409) {
					reconcileLeaderConflict();
					return;
				}
				if (resp.statusCode() != 200) {
					return;
				}
				ClusterSnapshot snap = mapper.readValue(resp.body(), ClusterSnapshot.class);
				SnapshotImportOutcome outcome = SnapshotImportOutcome.REJECTED_STALE;
				boolean staleRejected = false;
				boolean sharedStorageWithHub = snap.hubStorageInstanceId() != null
						&& !snap.hubStorageInstanceId().isBlank()
						&& snap.hubStorageInstanceId().equals(store.storageInstanceId());
				synchronized (electionLock) {
					if (shuttingDown.get() || mode != ClusterMode.SPOKE
							|| !Objects.equals(expectedLeaderId, this.activeHubNodeId)) {
						return;
					}
					if (snap.hubNodeId() != null && !snap.hubNodeId().isBlank()
							&& !snap.hubNodeId().equals(this.activeHubNodeId)) {
						return;
					}
					if (snap.hubEpoch() < this.activeHubEpoch) {
						this.verifiedReplicaReady = false;
						staleRejected = true;
					} else {
						String clusterIdBeforeImport = store.clusterId();
						outcome = store.importClusterSnapshotWithOutcome(snap);
						if (outcome == SnapshotImportOutcome.REJECTED_STALE) {
							this.verifiedReplicaReady = false;
							staleRejected = true;
						} else {
							boolean adoptedNewClusterId = !Objects.equals(clusterIdBeforeImport, store.clusterId());
							long localSeqNow = store.globalLastEventSeq();
							if ((sharedStorageWithHub && localSeqNow >= snap.globalLastSeq())
									|| localSeqNow == snap.globalLastSeq()) {
								this.verifiedReplicaReady = true;
								this.verifiedLeaderNodeId = this.activeHubNodeId;
								this.verifiedLocalSeq = localSeqNow;
								if (!sharedStorageWithHub) {
									store.recordVerifiedReplicaSync(snap.hubEpoch(), localSeqNow);
								}
							} else {
								this.verifiedReplicaReady = false;
								if (!sharedStorageWithHub) {
									store.recordPendingSpokeTransition(Math.max(this.activeHubEpoch, snap.hubEpoch()),
											this.activeHubNodeId, true);
								}
							}
							this.activeHubEpoch = Math.max(this.activeHubEpoch, snap.hubEpoch());
							this.epoch = adoptedNewClusterId ? Math.max(store.currentPersistedEpoch(), snap.hubEpoch())
									: Math.max(this.epoch, snap.hubEpoch());
							if (!sharedStorageWithHub && this.verifiedReplicaReady) {
								store.recordObservedClusterTerm(this.activeHubEpoch, this.activeHubNodeId);
							}
						}
					}
				}
				if (staleRejected) {
					LOG.warnf(
							"Rejected stale snapshot from Hub %s (snapEpoch=%d, snapSeq=%d, localEpoch=%d) — reconciling leadership",
							expectedUrl, snap.hubEpoch(), snap.globalLastSeq(), this.epoch);
					reconcileLeaderConflict();
					return;
				}
				// Even on a same-machine Spoke sharing tigerteam.db (where importClusterSnapshot is SHARED_STORAGE),
				// notify eventHub so idle sessions receive MCP notifications, resource updates, and waiter wakeups!
				if (outcome == SnapshotImportOutcome.APPLIED || sharedStorageWithHub) {
					eventHub.onReplicatedSnapshotApplied();
				}
			} catch (IllegalStateException clusterMismatch) {
				LOG.errorf("Snapshot import rejected from %s: %s", expectedUrl, clusterMismatch.getMessage());
				if (rethrowClusterMismatch) {
					throw clusterMismatch;
				}
			} catch (Exception e) {
				LOG.debugf("Snapshot sync from %s failed: %s", expectedUrl, e.getMessage());
				if (rethrowClusterMismatch) {
					throw new IllegalStateException("Initial snapshot sync from " + expectedUrl + " failed", e);
				}
			}
		}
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
		if (prev != null) {
			prev.interrupt();
		}
	}

	private void runSpokeSseLoop(String expectedHubId, String targetHubUrl) {
		while (!shuttingDown.get() && mode == ClusterMode.SPOKE && targetHubUrl.equals(activeHubUrl)
				&& Thread.currentThread() == spokeSseThread) {
			try {
				HttpResponse<InputStream> resp = sendClusterRequest(targetHubUrl, "GET", "/api/cluster/stream", null,
						null, HttpResponse.BodyHandlers.ofInputStream(), expectedHubId, this.activeHubEpoch,
						Map.of("Accept", "text/event-stream"));
				if (resp.statusCode() != 200) {
					logThrottledSseWarning(
							"Replication stream to " + targetHubUrl + " returned HTTP " + resp.statusCode());
					if (resp.statusCode() == 409) {
						reconcileLeaderConflict();
						return;
					}
				} else {
					syncSnapshotFromActiveHub();
					try (BufferedReader reader = new BufferedReader(
							new InputStreamReader(resp.body(), StandardCharsets.UTF_8))) {
						String line;
						while ((line = reader.readLine()) != null) {
							if (shuttingDown.get() || mode != ClusterMode.SPOKE
									|| Thread.currentThread() != spokeSseThread) {
								return;
							}
							if (line.startsWith("data:")) {
								syncSnapshotFromActiveHub();
							}
						}
					}
				}
			} catch (Exception e) {
				if (shuttingDown.get() || mode != ClusterMode.SPOKE || Thread.currentThread() != spokeSseThread) {
					return;
				}
				logThrottledSseWarning("Replication SSE stream error from " + targetHubUrl + ": " + e.getMessage());
			}
			if (!shuttingDown.get() && mode == ClusterMode.SPOKE && targetHubUrl.equals(activeHubUrl)) {
				HubHealth h = probeHubHealthShort(targetHubUrl, Duration.ofMillis(700));
				if (h == null || h.mode() != ClusterMode.HUB || !isCompatibleCluster(h.clusterId())) {
					this.lastUnreachableHubUrl = targetHubUrl;
					this.lastHubUnreachableAtMs = System.currentTimeMillis();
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
	private void awaitActiveCampaign() {
		var running = campaignRunning.get();
		if (running == null)
			return;
		try {
			running.get(6, TimeUnit.SECONDS);
		} catch (InterruptedException e) {
			Thread.currentThread().interrupt();
			throw new IllegalStateException("Interrupted waiting for Hub election", e);
		} catch (java.util.concurrent.ExecutionException | java.util.concurrent.TimeoutException e) {
			LOG.debugf("Hub election wait ended: %s", e.toString());
		}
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
			awaitActiveCampaign();
			if (mode == ClusterMode.HUB) {
				return postFailoverLocalFallback.apply(requestId);
			}
			targetUrl = this.activeHubUrl;
			targetLeader = this.activeHubNodeId;
			targetEpoch = this.activeHubEpoch;
			if (targetUrl == null || targetUrl.isBlank()) {
				throw new IllegalStateException(
						"Cluster operation '" + op + "' refused (fail-closed): no reachable Hub or majority quorum");
			}
		}
		try {
			RemoteRpcOutcome<T> outcome = executeRemoteRpcOnce(targetUrl, targetLeader, targetEpoch, requestId, op,
					args, responseType);
			if (outcome.businessError() != null) {
				if (outcome.businessError().statusCode() == 409
						&& "NotHubException".equals(outcome.businessError().errorType())) {
					reconcileLeaderConflict();
					awaitActiveCampaign();
					if (mode == ClusterMode.HUB) {
						return postFailoverLocalFallback.apply(requestId);
					}
					RemoteRpcOutcome<T> redirected = executeRemoteRpcOnce(this.activeHubUrl, this.activeHubNodeId,
							this.activeHubEpoch, requestId, op, args, responseType);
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
			LOG.infof("RPC '%s' (requestId=%s) to HUB %s failed (%s) — reconciling Hub and retrying idempotently", op,
					requestId, targetUrl, transportFailure.getMessage());
			HubHealth stillAlive = probeHubHealthShort(targetUrl, Duration.ofMillis(700));
			if (stillAlive != null && !isCompatibleCluster(stillAlive.clusterId()))
				stillAlive = null;
			if (stillAlive == null || stillAlive.mode() != ClusterMode.HUB) {
				this.lastUnreachableHubUrl = targetUrl;
				this.lastHubUnreachableAtMs = System.currentTimeMillis();
				triggerFailoverElection();
				awaitActiveCampaign();
			}
			if (mode == ClusterMode.HUB) {
				return postFailoverLocalFallback.apply(requestId);
			}
			if (stillAlive == null && Objects.equals(this.activeHubUrl, targetUrl)) {
				throw new IllegalStateException("Cluster operation '" + op
						+ "' refused (fail-closed): active Hub is unreachable and exclusive write quorum could not be established",
						transportFailure);
			}
			try {
				RemoteRpcOutcome<T> retry = executeRemoteRpcOnce(this.activeHubUrl, this.activeHubNodeId,
						this.activeHubEpoch, requestId, op, args, responseType);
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
				intVal(a.get("recentEventLimit"), 20));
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
			throw new IOException("Cluster hello failed on " + baseUrl + " (HTTP " + resp.statusCode() + ")");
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

	private static String rawPathAndQuery(RoutingContext ctx) {
		String path = ctx.request().path();
		String query = ctx.request().query();
		return (query != null && !query.isEmpty()) ? (path + "?" + query) : path;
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

	private void writeError(RoutingContext ctx, Throwable err) {
		int status = (err instanceof IllegalArgumentException) ? 400
				: (err instanceof SecurityException) ? 403
						: (err instanceof ProtocolVersionMismatchException) ? HTTP_UPGRADE_REQUIRED
								: (err instanceof NotHubException || err instanceof IllegalStateException) ? 409 : 500;
		writeJson(ctx, status, Map.of("ok", false, "errorType", err.getClass().getSimpleName(), "error",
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
