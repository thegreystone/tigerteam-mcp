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

import java.lang.reflect.Proxy;
import java.nio.file.FileSystemException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.Callable;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Supplier;

import io.vertx.core.Vertx;
import io.vertx.core.http.HttpServer;
import io.vertx.core.http.HttpServerOptions;
import io.vertx.ext.web.Router;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.io.TempDir;

import tools.jackson.databind.ObjectMapper;

import static org.junit.jupiter.api.Assertions.*;

/** Real nodes that talk over HTTP. The tests cut the links between them. */
abstract class ClusterTestNodes {
	static final String CH = "team";
	final ObjectMapper mapper = new ObjectMapper();
	final Vertx vertx = Vertx.vertx();
	final List<Node> nodes = new ArrayList<>();
	/** "from>to", or "from>to/path" for one kind of request. */
	final Set<String> cut = ConcurrentHashMap.newKeySet();
	/** Runs before each request that gets through, with "from>to/path". */
	volatile java.util.function.Consumer<String> sending = request -> {
	};
	/** Runs for each request that does not get through. */
	volatile java.util.function.Consumer<String> failing = request -> {
	};
	/** The reconnect token of "writer", the coordinator. */
	String token;
	/** No node works alone unless a test asks for it. */
	WorkingAlone.Limits limits = new WorkingAlone.Limits(0, 0, 0, 0);
	@TempDir
	Path root;

	@AfterEach
	void close() throws Exception {
		for (Node node : nodes)
			node.stop();
		vertx.close().toCompletionStage().toCompletableFuture().get(5, TimeUnit.SECONDS);
		for (Node node : nodes)
			deleteDatabase(node.dir);
	}

	/**
	 * Windows does not delete a file that is open. After a node has stopped, its timers, its
	 * replica worker or a request from another node can still read for a moment.
	 */
	static void deleteDatabase(Path dir) throws Exception {
		long end = System.nanoTime() + TimeUnit.SECONDS.toNanos(10);
		while (true) {
			try {
				Files.deleteIfExists(dir.resolve("tigerteam.db"));
				return;
			} catch (FileSystemException e) {
				if (System.nanoTime() - end > 0)
					throw e;
				Thread.sleep(20);
			}
		}
	}

	final class Node {
		final int id;
		final Path dir;
		final HttpServer server;
		final String url;
		volatile Router router;
		/**
		 * Runs once instead of the answer to the next cluster operation, after it was carried out.
		 */
		final AtomicReference<Runnable> loseReply = new AtomicReference<>();
		/** Null acts like a version before this one. */
		Integer support = ClusterMerge.SUPPORT;
		/** Whether its stream offers votes, see {@link ReverseVotes}. */
		boolean reverseVotes = true;
		TigerTeamConfig config;
		TigerTeamStore store;
		TigerTeamEventHub events;
		TigerTeamClusterService cluster;
		/** Runs once when a vote for a round reads the highest epoch on its own. */
		final AtomicReference<Runnable> readingEpoch = new AtomicReference<>();
		private final Set<io.vertx.core.http.HttpServerResponse> streams = ConcurrentHashMap.newKeySet();
		private final AtomicReference<Map.Entry<String, Runnable>> inside = new AtomicReference<>();
		/** The last heartbeat of each store that arrived here. */
		final Map<String, TigerTeamModel.NodeHeartbeatRequest> beats = new java.util.concurrent.ConcurrentHashMap<>();

		Node(int id) throws Exception {
			this(id, id);
		}

		/** Nodes with the same directory are processes on one machine. */
		Node(int id, int directory) throws Exception {
			this.id = id;
			dir = root.resolve("n" + directory);
			server = vertx.createHttpServer(new HttpServerOptions().setHost("127.0.0.1").setPort(0))
					.requestHandler(request -> {
						var running = router;
						if (running != null)
							running.handle(request);
						else
							request.connection().close();
					});
			server.listen().toCompletionStage().toCompletableFuture().get(5, TimeUnit.SECONDS);
			url = "http://127.0.0.1:" + server.actualPort();
			open();
		}

		void open() {
			config = configFor(id, dir);
			store = new TigerTeamStore() {
				@Override
				public String storageInstanceId() {
					used();
					return super.storageInstanceId();
				}

				@Override
				public PersistedReplicaState readPersistedReplicaState() {
					used();
					return super.readPersistedReplicaState();
				}

				@Override
				public long currentPersistedEpoch() {
					var next = readingEpoch.get();
					if (next != null
							&& StackWalker.getInstance()
									.walk(calls -> calls.anyMatch(call -> call.getMethodName().equals("mergeVote")))
							&& readingEpoch.compareAndSet(next, null))
						next.run();
					return super.currentPersistedEpoch();
				}

				@Override
				void recordNodeHeartbeat(
					TigerTeamModel.NodeHeartbeatRequest req, long nowMs, long leaseDurationMs,
					boolean keyRotationAllowed) {
					super.recordNodeHeartbeat(req, nowMs, leaseDurationMs, keyRotationAllowed);
					if (req.storageInstanceId() != null)
						beats.put(req.storageInstanceId(), req);
				}

				@Override
				public void recordLocalHubLeadership(long hubEpoch) {
					used();
					super.recordLocalHubLeadership(hubEpoch);
				}
			};
			store.mapper = mapper;
			store.config = config;
			store.applicationVersion = "test";
			store.init();
		}

		/**
		 * Runs the action once in the middle of this method of the service, when it asks the store
		 * for something.
		 */
		void inside(String method, Runnable action) {
			inside.set(Map.entry(method, action));
		}

		private void used() {
			var next = inside.get();
			if (next != null
					&& StackWalker.getInstance()
							.walk(calls -> calls.anyMatch(call -> call.getMethodName().equals(next.getKey())))
					&& inside.compareAndSet(next, null))
				next.getValue().run();
		}

		void start() {
			events = new TigerTeamEventHub();
			events.store = store;
			events.config = config;
			events.mapper = mapper;
			events.init();
			cluster = new TigerTeamClusterService();
			cluster.config = config;
			cluster.store = store;
			cluster.eventHub = events;
			cluster.injectedMapper = mapper;
			cluster.initWireMapper();
			cluster.vertx = vertx;
			cluster.applicationVersion = "test";
			cluster.workerInstructions = "";
			cluster.setLinkForTest(this::linked);
			cluster.setReconcileSupportForTest(support);
			cluster.setReverseVotesForTest(reverseVotes);
			var fresh = Router.router(vertx);
			fresh.get("/api/cluster/stream").order(-1).handler(ctx -> {
				streams.add(ctx.response());
				ctx.next();
			});
			fresh.post("/api/cluster/rpc").order(-1).handler(ctx -> {
				ctx.addHeadersEndHandler(done -> {
					var lost = loseReply.getAndSet(null);
					if (lost != null) {
						lost.run();
						ctx.request().connection().close();
					}
				});
				ctx.next();
			});
			cluster.registerClusterRoutes(fresh);
			router = fresh;
			cluster.setTestBoundHttpPortOverride(server.actualPort());
			cluster.alone().setLimits(limits);
			cluster.onStart(null);
			cluster.onHttpServerStart(null);
		}

		/** The Spokes open new ones. */
		void closeStreams() {
			for (var stream : streams)
				if (streams.remove(stream) && !stream.closed())
					stream.end();
		}

		boolean linked(String target) {
			for (Node to : nodes) {
				if (target.startsWith(to.url + "/")) {
					String link = id + ">" + to.id, request = link + target.substring(to.url.length());
					if (cut.contains(link) || cut.contains(request.replaceFirst("\\?.*", ""))) {
						failing.accept(request);
						return false;
					}
					sending.accept(request);
					return true;
				}
			}
			return true;
		}

		void halt() throws InterruptedException {
			router = null;
			if (cluster != null)
				cluster.onStop(null);
			if (events != null)
				events.shutdown();
			if (cluster != null)
				cluster.awaitStoppedForTest();
			cluster = null;
			events = null;
			store.close();
		}

		void stop() throws Exception {
			halt();
			server.close().toCompletionStage().toCompletableFuture().get(5, TimeUnit.SECONDS);
		}

		void serve() {
			cluster.disableMdnsAndEnsureHubForTest();
			cluster.sendOrRecordHeartbeat();
		}

		/** Like a tool call of an agent. This also works through a Hub elsewhere. */
		void write(String text) {
			events.rememberAgentToken(CH, "writer", token, 1);
			cluster.postMessage(CH, "writer", "CHAT", null, text, List.of(), null, null);
		}

		java.util.Map<String, Object> task(String op, java.util.Map<String, Object> args) {
			events.rememberAgentToken(CH, "writer", token, 1);
			return cluster.task(op, CH, "writer", token, args);
		}

		void post(String text) {
			cluster.postMessage(CH, "operator", "CHAT", null, text, List.of(), null, null);
		}

		/** Whether this history has the text itself, and did not take it over from another one. */
		boolean has(String text) {
			return has(text, false);
		}

		boolean tookOver(String text) {
			return has(text, true);
		}

		private boolean has(String text, boolean carried) {
			return store.pollEventsWithCursor(CH, 0, 500, Set.of(), null).events().stream()
					.filter(e -> CarriedItems.carried(e) == carried)
					.anyMatch(e -> e.summary().contains(text) || String.valueOf(e.details()).contains(text));
		}

		boolean hub() {
			return cluster.serving();
		}

		boolean follows(Node leader) {
			return !hub() && leader.cluster.nodeId().equals(cluster.getLocalClusterStatus().activeHubNodeId())
					&& store.replicaHead().fresh(leader.epoch())
					&& store.globalLastEventSeq() == leader.store.globalLastEventSeq();
		}

		long epoch() {
			return cluster.getLocalClusterStatus().epoch();
		}

		int copies() throws Exception {
			Path folder = dir.resolve("isolated-backups");
			if (!Files.isDirectory(folder))
				return 0;
			try (var files = Files.list(folder)) {
				return (int) files.filter(p -> p.toString().endsWith(".db")).count();
			}
		}
	}

	/** The settings of one node, for tests that need others. */
	TigerTeamConfig configFor(int id, Path dir) {
		return config(dir);
	}

	/** The operator token of the nodes that open from now on. */
	static volatile Optional<String> operatorToken = Optional.empty();

	static TigerTeamConfig config(Path dir) {
		var mdns = (TigerTeamConfig.Mdns) Proxy.newProxyInstance(TigerTeamConfig.class.getClassLoader(),
				new Class<?>[] {TigerTeamConfig.Mdns.class}, (proxy, method, args) -> switch (method.getName()) {
				case "enabled" -> false;
				case "group" -> "224.0.0.251";
				case "port" -> 5353;
				default -> 3;
				});
		return (TigerTeamConfig) Proxy.newProxyInstance(TigerTeamConfig.class.getClassLoader(),
				new Class<?>[] {TigerTeamConfig.class}, (proxy, method, args) -> switch (method.getName()) {
				case "dataDir" -> dir.toAbsolutePath().toString();
				case "authToken" -> Optional.of("merge-test");
				case "lanEnabled" -> Optional.of(false);
				case "clusterEnabled", "peerElectionRpcEnabled" -> true;
				case "discoveryTimeoutMs" -> 40;
				case "heartbeatIntervalSeconds" -> 1;
				case "leaseTimeoutSeconds" -> 4;
				case "maxWaitSeconds" -> 5;
				case "offlineMemberTtlSeconds", "lockMaxTtlSeconds" -> 86400;
				case "reservedMemberTtlSeconds" -> 2592000;
				case "voterTtlDays" -> 30;
				case "offlineMemberStartupGraceSeconds" -> 900;
				case "lockDefaultTtlSeconds" -> 1800;
				case "lockOfflineGraceSeconds" -> 30;
				case "approvalPendingSeconds", "approvalGrantSeconds", "approvalCoordinatorTimeoutSeconds" -> 600;
				case "approvalDenyCooldownSeconds", "approvalRetentionSeconds" -> 600;
				case "approvalMaxOpen" -> 8;
				case "operatorToken" -> operatorToken;
				case "mdns" -> mdns;
				default -> {
					Class<?> type = method.getReturnType();
					yield type == boolean.class ? Boolean.FALSE
							: type == int.class ? Integer.valueOf(0) : type == Optional.class ? Optional.empty() : null;
				}
				});
	}

	/**
	 * Stores with one shared history from node 0 at epoch 5. Everyone is a voter. Nobody runs yet.
	 */
	Node[] cluster(int size) throws Exception {
		for (int i = 0; i < size; i++)
			nodes.add(new Node(i));
		var first = nodes.getFirst().store;
		first.recordLocalHubLeadership(first.allocateNextHubEpoch(5));
		first.createChannel(CH, "", "operator", "plan");
		token = first.joinChannel(CH, "writer", "Writer", "agy", null, null, "COORDINATOR", false, null)
				.reconnectToken();
		for (Node node : nodes)
			first.upsertClusterVoter(node.store.storageInstanceId(), "earlier-" + node.id, node.url,
					ClusterMerge.SUPPORT);
		var snapshot = first.exportClusterSnapshot("earlier-0", 5);
		for (Node node : nodes.subList(1, size))
			node.store.importClusterSnapshotWithOutcome(snapshot);
		return nodes.toArray(Node[]::new);
	}

	void separate(List<Node> one, List<Node> other) {
		for (Node a : one)
			for (Node b : other) {
				cut.add(a.id + ">" + b.id);
				cut.add(b.id + ">" + a.id);
			}
	}

	static void await(String what, long seconds, Callable<Boolean> check) throws Exception {
		await(() -> what, seconds, check);
	}

	static void await(Supplier<String> what, long seconds, Callable<Boolean> check) throws Exception {
		long end = System.nanoTime() + TimeUnit.SECONDS.toNanos(seconds);
		while (System.nanoTime() < end) {
			if (check.call())
				return;
			Thread.sleep(25);
		}
		fail(what.get());
	}

	void joined(Node leader, Node ... others) throws Exception {
		await(() -> "not joined under node " + leader.id + ": " + state(), 25, () -> {
			if (!leader.hub())
				return false;
			for (Node node : others)
				if (!node.follows(leader))
					return false;
			return true;
		});
	}

	String state() {
		var out = new StringBuilder();
		for (Node n : nodes)
			if (n.cluster != null)
				out.append("\n").append(n.id).append(' ').append(n.cluster.serving()).append(' ')
						.append(n.store.readPersistedReplicaState()).append(' ').append(n.cluster.mergeNotice());
		return out.toString();
	}
}
