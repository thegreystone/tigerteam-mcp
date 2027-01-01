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

import tools.jackson.databind.JsonNode;
import tools.jackson.databind.ObjectMapper;
import io.quarkiverse.mcp.server.McpConnection;
import io.quarkiverse.mcp.server.TextContent;
import io.quarkiverse.mcp.server.ToolCallException;
import io.quarkiverse.mcp.server.ToolResponse;
import io.quarkus.test.junit.QuarkusTest;
import io.restassured.RestAssured;
import io.restassured.response.Response;
import io.vertx.core.Vertx;
import io.vertx.core.buffer.Buffer;
import io.vertx.core.http.HttpServerOptions;
import io.vertx.core.net.PfxOptions;
import io.vertx.ext.web.Router;
import jakarta.inject.Inject;
import org.junit.jupiter.api.Test;
import org.sqlite.JDBC;
import se.hirt.mcp.tigerteam.TigerTeamMdnsService.AdvertisedHub;
import se.hirt.mcp.tigerteam.TigerTeamMdnsService.DecodedMdnsPacket;
import se.hirt.mcp.tigerteam.TigerTeamMdnsService.DiscoveredPeer;
import se.hirt.mcp.tigerteam.TigerTeamModel.AccessLevel;
import se.hirt.mcp.tigerteam.TigerTeamModel.AgentInfo;
import se.hirt.mcp.tigerteam.TigerTeamModel.AgentPresence;
import se.hirt.mcp.tigerteam.TigerTeamModel.ChannelAgentRef;
import se.hirt.mcp.tigerteam.TigerTeamModel.ChannelEvent;
import se.hirt.mcp.tigerteam.TigerTeamModel.ChannelMember;
import se.hirt.mcp.tigerteam.TigerTeamModel.ChannelRole;
import se.hirt.mcp.tigerteam.TigerTeamModel.ClusterMode;
import se.hirt.mcp.tigerteam.TigerTeamModel.ClusterSnapshot;
import se.hirt.mcp.tigerteam.TigerTeamModel.DocumentSnapshot;
import se.hirt.mcp.tigerteam.TigerTeamModel.EventType;
import se.hirt.mcp.tigerteam.TigerTeamModel.HubHealth;
import se.hirt.mcp.tigerteam.TigerTeamModel.LeaderAnnouncement;
import se.hirt.mcp.tigerteam.TigerTeamModel.NodeHeartbeatRequest;
import se.hirt.mcp.tigerteam.TigerTeamModel.NodeLeaseInfo;
import se.hirt.mcp.tigerteam.TigerTeamModel.ReplicatedChannelDump;
import se.hirt.mcp.tigerteam.TigerTeamModel.ReplicatedDocumentDump;
import se.hirt.mcp.tigerteam.TigerTeamModel.ReplicatedRevisionDump;
import se.hirt.mcp.tigerteam.TigerTeamModel.VoteRequest;
import se.hirt.mcp.tigerteam.TigerTeamModel.VoteResponse;
import se.hirt.mcp.tigerteam.TigerTeamStore.SnapshotImportOutcome;

import java.lang.reflect.Proxy;
import java.net.Inet4Address;
import java.net.InetAddress;
import java.net.InetSocketAddress;
import java.net.ServerSocket;
import java.net.URI;
import java.net.http.HttpResponse;
import java.nio.channels.FileChannel;
import java.nio.channels.FileLock;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.sql.Connection;
import java.sql.Statement;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.UUID;
import tools.jackson.databind.node.ObjectNode;
import java.util.Map;
import java.util.Optional;
import java.util.Properties;
import java.util.Set;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

@QuarkusTest
class TigerTeamMdnsAndFailoverTest {

	@Inject
	TigerTeamClusterService cluster;

	@Inject
	TigerTeamConfig config;

	@Inject
	TigerTeamStore store;

	@Inject
	TigerTeamEventHub eventHub;

	@Inject
	TigerTeamTools tools;

	@Inject
	ObjectMapper mapper;

	@Inject
	Vertx vertx;

	@Test
	void wiredInterfacesComeBeforeWirelessOnes() {
		record Nic(String name, String display) {
		}
		var nics = List.of(new Nic("wlan0", "Intel Wi-Fi 6"), new Nic("eth3", "Intel(R) Wi-Fi 6E AX211"),
				new Nic("wlp3s0", null), new Nic("eth10", "Realtek 2.5GbE"), new Nic("eth2", "Realtek 2.5GbE"));
		var order = nics.stream().map(nic -> new TigerTeamMdnsService.NicName(1, nic.name(), nic.display()))
				.sorted(TigerTeamMdnsService.NIC_ORDER).map(TigerTeamMdnsService.NicName::name).toList();
		assertEquals(List.of("eth2", "eth10", "eth3", "wlan0", "wlp3s0"), order);
		assertTrue(
				TigerTeamMdnsService.NIC_ORDER.compare(new TigerTeamMdnsService.NicName(1, "wlan0", ""),
						new TigerTeamMdnsService.NicName(2, "eth0", "")) < 0,
				"a private address counts more than the cable");
		assertFalse(TigerTeamMdnsService.isWirelessInterfaceName("en0", "Ethernet"));
	}

	@Test
	void aNodeLooksAgainWhenAnInterfaceAppears() throws Exception {
		var address = (java.net.Inet4Address) java.net.InetAddress.getByName("127.0.0.1");
		var loopback = java.net.NetworkInterface.getByInetAddress(address);
		var present = new java.util.concurrent.atomic.AtomicReference<List<TigerTeamMdnsService.NicAddress>>(List.of());
		try (var node = startLanNode(voterTestRoot().resolve("nic"), null, Optional.of(0));
				var mdns = new TigerTeamMdnsService("224.0.0.251", 25998, true, true)) {
			mdns.setInterfacesForTest(present::get);
			mdns.start();
			var service = TigerTeamClusterService.class.getDeclaredField("mdnsService");
			var unreachable = TigerTeamClusterService.class.getDeclaredField("lastUnreachableHubUrl");
			var follow = TigerTeamClusterService.class.getDeclaredMethod("followNetworkChange");
			service.setAccessible(true);
			unreachable.setAccessible(true);
			follow.setAccessible(true);
			service.set(node.nodeCluster, mdns);
			unreachable.set(node.nodeCluster, "https://192.0.2.1:1");
			follow.invoke(node.nodeCluster);
			assertEquals("https://192.0.2.1:1", unreachable.get(node.nodeCluster), "nothing changed");
			present.set(List.of(new TigerTeamMdnsService.NicAddress(loopback, address, 1)));
			follow.invoke(node.nodeCluster);
			assertEquals("", unreachable.get(node.nodeCluster));
		}
	}

	@Test
	void mdnsFollowsInterfacesThatComeAndGo() throws Exception {
		var loopback = java.net.NetworkInterface.getByInetAddress(java.net.InetAddress.getByName("127.0.0.1"));
		var nic = new TigerTeamMdnsService.NicAddress(loopback,
				(java.net.Inet4Address) java.net.InetAddress.getByName("127.0.0.1"), 1);
		var present = new java.util.concurrent.atomic.AtomicReference<>(List.of(nic));
		try (var mdns = new TigerTeamMdnsService("224.0.0.251", 25999, true, true)) {
			mdns.setInterfacesForTest(present::get);
			mdns.start();
			assertEquals(1, mdns.boundAddresses().size());
			assertFalse(mdns.refreshInterfaces(), "nothing changed");
			present.set(List.of());
			assertTrue(mdns.refreshInterfaces());
			assertTrue(mdns.boundAddresses().isEmpty());
			present.set(List.of(nic));
			assertTrue(mdns.refreshInterfaces());
			assertEquals(1, mdns.boundAddresses().size());
			present.set(List.of(new TigerTeamMdnsService.NicAddress(loopback, nic.ipv4(), 4)));
			assertFalse(mdns.refreshInterfaces(), "same address");
		}
	}

	@Test
	void voterAdvertisementsDoNotEnterTheHubCacheOrAcceptRemoteLoopback() throws Exception {
		var ip = (Inet4Address) InetAddress.getByName("192.168.1.110");
		var loopback = (Inet4Address) InetAddress.getByName("127.0.0.1");
		var voter = new TigerTeamMdnsService.AdvertisedVoter("node-b", "store-b", "test", 12345, 2, 1);
		byte[] query = TigerTeamMdnsService.encodePtrQueryPacket(TigerTeamMdnsService.VOTER_TYPE);
		var q = TigerTeamMdnsService.decodePacket(query, 0, query.length, ip);
		assertTrue(q.queriesVoters());
		assertFalse(q.queriesTigerTeamService());
		byte[] packet = TigerTeamMdnsService.encodeVoterPacket(voter, ip, 120);
		var reply = TigerTeamMdnsService.decodePacket(packet, 0, packet.length, ip);
		assertTrue(reply.discoveredPeers().isEmpty());
		var hint = reply.voters().getFirst();
		assertEquals("node-b", hint.nodeId());
		assertEquals("store-b", hint.storageInstanceId());
		assertEquals("https://192.168.1.110:12345", hint.baseUrl());
		assertEquals(2, hint.protocolVersion());
		assertEquals(1, hint.minProtocolVersion());
		byte[] leaked = TigerTeamMdnsService.encodeVoterPacket(voter, loopback, 120);
		assertTrue(TigerTeamMdnsService.decodePacket(leaked, 0, leaked.length, ip).voters().isEmpty());
	}

	@Test
	void tieBreakNeverInvertsCoordinatorCountsOrLiveSessionPriority() {
		for (int t = 1; t <= 20; t++) {
			for (int n = 1; n <= 9; n++) {
				double previous = -1;
				for (int c = t; c >= -1; c--) {
					var p = new TigerTeamStore.ElectionPreference(t, Math.max(c, 0), c >= 0);
					for (int i = 0; i < n; i++) {
						double delay = TigerTeamClusterService.electionDelayMs(p, i, n);
						assertTrue(delay > previous && delay < 590);
						if (i == 0)
							assertEquals(c > 0 ? 300.0 * (t - c) / t : (c == 0 ? 400 : 500), delay);
						previous = delay;
					}
				}
			}
		}
	}

	private static Path voterTestRoot() throws Exception {
		return Files.createTempDirectory(Files.createDirectories(Path.of("target", "test-data")), "voter-");
	}

	@Test
	void unsetPortFallsBackAndTakesOverBeforeVotingWhileExplicitBusyPortFails() throws Exception {
		Path root = voterTestRoot();
		// Another program, not a silent one: that gets time to recover, see LanPortTest.
		var busy = vertx.createHttpServer().requestHandler(request -> request.response().end("hello"));
		busy.listen(0, "127.0.0.1").toCompletionStage().toCompletableFuture().get(5, TimeUnit.SECONDS);
		int port = busy.actualPort();
		// A TigerTeam server running on this machine can hold the real default port.
		TigerTeamClusterService.defaultLanPort = port;
		try {
			assertThrows(IllegalStateException.class,
					() -> startLanNode(root.resolve("explicit"), null, Optional.of(port)));
			Path dir = root.resolve("fallback");
			try (var seed = openStoreOnly(dir)) {
				seed.nodeStore.allocateNextHubEpoch(4L);
				seed.nodeStore.upsertClusterVoter(seed.nodeStore.storageInstanceId(), "old", "https://127.0.0.1:2");
				seed.nodeStore.upsertClusterVoter("other", "away", "https://127.0.0.1:1");
			}
			try (var gate = FileChannel.open(dir.resolve("election.lock"), StandardOpenOption.CREATE,
					StandardOpenOption.WRITE);
					var held = gate.tryLock();
					var fallback = startLanNode(dir, null, Optional.empty())) {
				assertNotNull(held);
				String former = fallback.nodeCluster.localLanTlsUrl();
				assertFalse(former.endsWith(":" + port));
				busy.close().toCompletionStage().toCompletableFuture().get(5, TimeUnit.SECONDS);
				// A co-located campaign owns election.lock. No port switch or ballot is allowed yet.
				fallback.nodeCluster.triggerFailoverElection();
				assertEquals(former, fallback.nodeCluster.localLanTlsUrl());
				assertEquals(4, fallback.nodeStore.currentPersistedEpoch());
				held.release();
				awaitConditionMs(8500, () -> fallback.nodeCluster.localLanTlsUrl().endsWith(":" + port));
				try (var client = startLanNode(root.resolve("dynamic"), null, Optional.of(0))) {
					assertFalse(client.nodeCluster.localLanTlsUrl().endsWith(":" + port));
					for (String url : List.of(former, fallback.nodeCluster.localLanTlsUrl())) {
						assertEquals(fallback.nodeCluster.nodeId(),
								client.nodeCluster.probeHubHealthStrict(url).nodeId());
					}
					assertEquals(ClusterMode.SPOKE, fallback.nodeCluster.mode());
					assertEquals(4, fallback.nodeStore.currentPersistedEpoch());
					// The old and new TLS addresses share the same identity only during handover.
					awaitConditionMs(2 * fallback.nodeStore.defaultLeaseDurationMs() + 4000, () -> {
						try {
							client.nodeCluster.probeHubHealthStrict(former);
							return false;
						} catch (java.io.IOException expected) {
							return true;
						}
					});
				}
			}
			try (var preferred = startLanNode(root.resolve("preferred"), null, Optional.empty())) {
				assertTrue(preferred.nodeCluster.localLanTlsUrl().endsWith(":" + port));
			}
		} finally {
			TigerTeamClusterService.defaultLanPort = TigerTeamClusterService.DEFAULT_LAN_PORT;
			busy.close();
		}
	}

	// Unlike a closed loopback port, this models a machine that has stopped responding.
	private static final class SilentPeer implements AutoCloseable {
		final ServerSocket socket = new ServerSocket(0, 50, InetAddress.getByName("127.0.0.1"));
		final List<java.net.Socket> clients = new java.util.concurrent.CopyOnWriteArrayList<>();
		final CountDownLatch accepted = new CountDownLatch(1);
		final Thread listener;

		SilentPeer() throws java.io.IOException {
			listener = Thread.startVirtualThread(() -> {
				try {
					while (!socket.isClosed()) {
						clients.add(socket.accept());
						accepted.countDown();
					}
				} catch (java.io.IOException e) {
					if (!socket.isClosed())
						throw new java.io.UncheckedIOException(e);
				}
			});
		}

		String url() {
			return "http://127.0.0.1:" + socket.getLocalPort();
		}

		public void close() throws Exception {
			socket.close();
			listener.join(2000);
			for (var client : clients)
				client.close();
		}
	}

	@Test
	void losingTwoRunningStreamsElectsOnTheFirstBallot() throws Exception {
		Path root = voterTestRoot();
		String secret = "warm-sse-election";
		var hub = startTestClusterNode(root.resolve("hub"), null, secret, true, 0, 5L);
		boolean stopped = false;
		try (var a = startTestClusterNode(root.resolve("a"), hub.baseUrl, secret, true, 0, 0);
				var b = startTestClusterNode(root.resolve("b"), hub.baseUrl, secret, true, 0, 0)) {
			hub.nodeStore.joinChannel("warm", "coord", "Lead", "agy", null, null, "COORDINATOR", false, "seed");
			a.nodeCluster.sendOrRecordHeartbeat();
			b.nodeCluster.sendOrRecordHeartbeat();
			awaitVoters(3, hub, a, b);
			for (var peer : List.of(a, b)) {
				peer.nodeCluster.syncSnapshotFromActiveHub();
				assertTrue(peer.nodeStore.readPersistedReplicaState().hasDurableVerifiedState());
			}
			var streams = TigerTeamClusterService.class.getDeclaredField("hubStreams");
			streams.setAccessible(true);
			awaitConditionMs(5000, () -> ((Set<?>) streams.get(hub.nodeCluster)).size() == 2);
			long term = hub.nodeCluster.currentHealth().epoch();
			hub.close();
			stopped = true;
			awaitConditionMs(13500, () -> a.nodeCluster.mode() != b.nodeCluster.mode()
					&& a.nodeCluster.activeHubUrl().equals(b.nodeCluster.activeHubUrl()));
			var elected = a.nodeCluster.mode() == ClusterMode.HUB ? a : b;
			assertEquals(term + 1, elected.nodeCluster.currentHealth().epoch(), "First ballot split");
		} finally {
			if (!stopped)
				hub.close();
		}
	}

	@Test
	void grantedOrderIsBoundToTheRoundAndBreaksTiesByStorageId() {
		VoteRequest own = new VoteRequest("cluster", "local", "b", "http://127.0.0.1:1", 5, 4, 1, false);
		long start = System.nanoTime();
		var earlier = new TigerTeamClusterService.PreVoteOrder("cluster", 5, "a", 500000, start);
		assertTrue(earlier.precedes(own, 500000, start));
		assertFalse(earlier.precedes(own, 499999, start));
		assertFalse(earlier.precedes(own, 500000, start + TimeUnit.SECONDS.toNanos(5)));
		assertFalse(new TigerTeamClusterService.PreVoteOrder("cluster", 5, "c", 500000, start).precedes(own, 500000,
				start));
		assertFalse(new TigerTeamClusterService.PreVoteOrder("other", 5, "a", 0, start).precedes(own, 500000, start));
		assertFalse(new TigerTeamClusterService.PreVoteOrder("cluster", 4, "a", 0, start).precedes(own, 500000, start));
	}

	@Test
	void staleSpokesStillElectAfterLosingTheirHub() throws Exception {
		var root = voterTestRoot();
		String secret = "stale-election";
		try (var hub = startTestClusterNode(root.resolve("hub"), null, secret, true, 0, 0);
				var a = startTestClusterNode(root.resolve("a"), hub.baseUrl, secret, true, 0, 0);
				var b = startTestClusterNode(root.resolve("b"), hub.baseUrl, secret, true, 0, 0)) {
			a.nodeCluster.syncSnapshotFromActiveHub();
			b.nodeCluster.syncSnapshotFromActiveHub();
			awaitVoters(3, hub, a, b);
			// Closing the Hub breaks SSE immediately and can start a campaign on a clean
			// copy. Make both replicas stale first and exclude repairs until the Hub is down.
			var started = new java.util.concurrent.atomic.AtomicLong();
			awaitConditionMs(5000, () -> ReplicaSync.withLock(a.nodeStore.dataDirPath(),
					ignored -> ReplicaSync.withLock(b.nodeStore.dataDirPath(), other -> {
						for (var node : List.of(a, b)) {
							try (var c = node.nodeStore.openConnection(); var st = c.createStatement()) {
								st.executeUpdate("UPDATE cluster_meta SET replica_stale=1");
							}
							assertTrue(node.nodeStore.replicaHead().stale());
						}
						started.set(System.nanoTime());
						hub.close();
						return true;
					})));
			a.nodeCluster.triggerFailoverElection();
			b.nodeCluster.triggerFailoverElection();
			awaitConditionMs(16000, () -> a.nodeCluster.mode() != b.nodeCluster.mode()
					&& a.nodeCluster.activeHubUrl().equals(b.nodeCluster.activeHubUrl()));
			assertTrue(System.nanoTime() - started.get() >= TimeUnit.SECONDS.toNanos(1));
		}
	}

	@Test
	void simultaneousCampaignsConvergeWhenTheOldHubNeverReplies() throws Exception {
		for (int run = 0; run < 3; run++) {
			Path root = voterTestRoot();
			Path a = root.resolve("a"), b = root.resolve("b");
			try (var dead = new SilentPeer()) {
				try (var first = openStoreOnly(a); var second = openStoreOnly(b)) {
					var store = first.nodeStore;
					store.allocateNextHubEpoch(4);
					store.joinChannel("slow", "lead", "Lead", "agy", null, null, "COORDINATOR", false, "seed");
					store.upsertClusterVoter("absent", "dead-hub", dead.url());
					store.upsertClusterVoter(store.storageInstanceId(), "a", "http://127.0.0.1:1");
					store.upsertClusterVoter(second.nodeStore.storageInstanceId(), "b", "http://127.0.0.1:2");
					second.nodeStore.importClusterSnapshot(store.exportClusterSnapshot("dead-hub", 4));
					if (run == 2) {
						for (var node : List.of(first, second)) {
							try (var c = node.nodeStore.openConnection(); var st = c.createStatement()) {
								st.executeUpdate("UPDATE cluster_meta SET replica_stale=1");
							}
						}
					}
				}
				long coldStart = System.nanoTime();
				try (var gateA = FileChannel.open(a.resolve("election.lock"), StandardOpenOption.CREATE,
						StandardOpenOption.WRITE);
						var gateB = FileChannel.open(b.resolve("election.lock"), StandardOpenOption.CREATE,
								StandardOpenOption.WRITE);
						var holdA = gateA.lock();
						var holdB = gateB.lock();
						var first = startTestClusterNode(a, null, "slow-hub-test", true, 0, 0);
						var second = startTestClusterNode(b, null, "slow-hub-test", true, 0, 0)) {
					for (var n : List.of(first, second)) {
						for (var peer : List.of(first, second)) {
							n.nodeStore.upsertClusterVoter(peer.nodeStore.storageInstanceId(),
									peer.nodeCluster.nodeId(), peer.baseUrl);
						}
						setStatusTarget(n.nodeCluster, "dead-hub", dead.url());
					}
					int before = dead.clients.size();
					var barrier = new java.util.concurrent.CompletableFuture<Void>();
					var one = barrier.thenRunAsync(first.nodeCluster::triggerFailoverElection);
					var two = barrier.thenRunAsync(second.nodeCluster::triggerFailoverElection);
					holdA.release();
					holdB.release();
					barrier.complete(null);
					java.util.concurrent.CompletableFuture.allOf(one, two).get(10, TimeUnit.SECONDS);
					awaitConditionMs(16000, () -> first.nodeCluster.mode() != second.nodeCluster.mode()
							&& first.nodeCluster.activeHubUrl().equals(second.nodeCluster.activeHubUrl()));
					assertTrue(dead.clients.size() > before, "Former Hub was probed during failover");
					if (run == 2) {
						long millis = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - coldStart);
						assertTrue(millis >= 1000, "All-stale cold start took " + millis + " ms");
						System.out.println("All-stale cold election ms " + millis);
					}
					assertTrue(Math.max(first.nodeStore.currentPersistedEpoch(),
							second.nodeStore.currentPersistedEpoch()) <= 8, "Repeated split votes");
				}
			}
		}
	}

	@Test
	void localPreviousHubDoesNotChangeTheLanCandidateAddress() throws Exception {
		Path root = voterTestRoot();
		try (var local = startTestClusterNode(root.resolve("hub"), null, "test-campaign-address", true, 0, 0);
				var spoke = startNode(root.resolve("spoke"), local.baseUrl, "test-campaign-address", false, 0, 0, true,
						Optional.of(0), "192.0.2.45")) {
			assertEquals(ClusterMode.SPOKE, spoke.nodeCluster.mode());
			assertTrue(spoke.nodeCluster.activeHubUrl().startsWith("http://127.0.0.1:"));
			assertTrue(spoke.nodeCluster.localLanTlsUrl().startsWith("https://192.0.2.45:"));
			assertEquals(spoke.nodeCluster.localLanTlsUrl(), spoke.nodeCluster.advertisedClusterUrl());
		}
	}

	@Test
	void helloProvesTheMachineKeyOverTheTlsCertificateAndVotersCarryTheKey() throws Exception {
		Path root = voterTestRoot();
		try (var hub = startLanNode(root.resolve("hub"), null, Optional.of(0));
				var spoke = startLanNode(root.resolve("spoke"), hub.baseUrl, Optional.of(0))) {
			MachineIdentityKey key = hub.nodeCluster.machineKey();
			String clusterId = hub.nodeStore.clusterId();
			var client = java.net.http.HttpClient.newBuilder()
					.sslContext(TigerTeamTlsAndAuth.createClusterClientSslContext())
					.connectTimeout(Duration.ofSeconds(3)).build();
			String tls = hub.nodeCluster.localLanTlsUrl(), nonce = "abcdefghijklmnop-0123";

			// 1. Over TLS the proof covers the certificate this client sees.
			var reply = client.send(java.net.http.HttpRequest
					.newBuilder(URI.create(tls + "/api/operator/hello?nonce=" + nonce)).build(),
					HttpResponse.BodyHandlers.ofString());
			assertEquals(200, reply.statusCode(), reply.body());
			var json = mapper.readTree(reply.body());
			String seen = TigerTeamTlsAndAuth
					.sha256Hex(reply.sslSession().orElseThrow().getPeerCertificates()[0].getEncoded());
			assertEquals(seen, json.get("certSha256").asString());
			assertEquals(clusterId, json.get("clusterId").asString());
			assertEquals(key.sha256Hex(), json.get("machineKeySha256").asString());
			assertEquals(key.publicKeyBase64Url(), json.get("machinePublicKey").asString());
			assertTrue(json.get("tls").asBoolean());
			assertFalse(json.get("operatorEnrolled").asBoolean());
			assertTrue(MachineIdentityKey.verifyHello(
					MachineIdentityKey.publicKeyFromBase64Url(json.get("machinePublicKey").asString()), clusterId,
					nonce, seen, json.get("machineProof").asString()));

			// 2. The nonce may come as a header, but the two must agree and be well formed.
			var header = client.send(
					java.net.http.HttpRequest.newBuilder(URI.create(tls + "/api/operator/hello"))
							.header(TigerTeamTlsAndAuth.HEADER_HELLO_NONCE, nonce).build(),
					HttpResponse.BodyHandlers.ofString());
			assertEquals(200, header.statusCode());
			for (var bad : List.of(
					java.net.http.HttpRequest.newBuilder(URI.create(tls + "/api/operator/hello?nonce=" + nonce))
							.header(TigerTeamTlsAndAuth.HEADER_HELLO_NONCE, nonce + "x").build(),
					java.net.http.HttpRequest.newBuilder(URI.create(tls + "/api/operator/hello?nonce=short")).build(),
					java.net.http.HttpRequest.newBuilder(URI.create(tls + "/api/operator/hello")).build()))
				assertEquals(400, client.send(bad, HttpResponse.BodyHandlers.ofString()).statusCode());

			// 3. The cluster hello adds the same proof, and keeps what 0.7.0 reads.
			var cluster = client.send(
					java.net.http.HttpRequest.newBuilder(URI.create(tls + "/api/cluster/hello"))
							.header(TigerTeamTlsAndAuth.HEADER_HELLO_NONCE, nonce).build(),
					HttpResponse.BodyHandlers.ofString());
			var cj = mapper.readTree(cluster.body());
			assertTrue(cj.get("ok").asBoolean());
			assertTrue(cluster.headers().firstValue(TigerTeamTlsAndAuth.HEADER_SERVER_PROOF).isPresent());
			assertTrue(MachineIdentityKey.verifyHello(key.publicKey(), clusterId, nonce, seen,
					cj.get("machineProof").asString()));

			// 4. On loopback there is no certificate to prove, only the key.
			var plain = client.send(java.net.http.HttpRequest
					.newBuilder(URI.create(hub.baseUrl + "/api/operator/hello?nonce=" + nonce)).build(),
					HttpResponse.BodyHandlers.ofString());
			var pj = mapper.readTree(plain.body());
			assertEquals(200, plain.statusCode(), plain.body());
			assertFalse(pj.get("tls").asBoolean());
			assertFalse(pj.has("machineProof"));
			assertFalse(pj.has("certSha256"));
			assertEquals(key.publicKeyBase64Url(), pj.get("machinePublicKey").asString());

			// 5. The Hub notes its own key on its voter row, and a Spoke gets it with the voters.
			hub.nodeCluster.sendOrRecordHeartbeat();
			assertEquals(key.publicKeyBase64Url(), hub.nodeStore.machinePublicKey(hub.nodeStore.storageInstanceId()));
			spoke.nodeCluster.sendOrRecordHeartbeat();
			spoke.nodeCluster.syncSnapshotFromActiveHub();
			assertEquals(key.publicKeyBase64Url(), spoke.nodeStore.machinePublicKey(hub.nodeStore.storageInstanceId()));
			assertTrue(spoke.nodeStore.listClusterVoters().stream()
					.anyMatch(v -> v.storageInstanceId().equals(hub.nodeStore.storageInstanceId())
							&& key.publicKeyBase64Url().equals(v.machinePublicKey())));
		}
	}

	@Test
	void thePhoneListenerWithoutATokenNeverCarriesClusterTraffic() throws Exception {
		Path root = voterTestRoot();
		int port;
		try (var probe = new ServerSocket(0, 1, NetworkAddressFilter.anchor())) {
			port = probe.getLocalPort();
		}
		operatorTlsForTest = "on";
		try {
			var client = java.net.http.HttpClient.newBuilder()
					.sslContext(TigerTeamTlsAndAuth.createClusterClientSslContext())
					.connectTimeout(Duration.ofSeconds(3)).build();
			String tls = "https://127.0.0.1:" + port, nonce = "abcdefghijklmnop-0123";
			var first = startNode(root.resolve("one"), null, null, true, 0, 0, false, Optional.of(port), null);
			// Without a token, two processes on one machine share a data directory.
			try (var second = startNode(root.resolve("one"), null, null, true, 0, 0, false, Optional.of(port), null)) {
				// 1. The cluster keeps using loopback, and the TLS port answers only the phone route.
				assertEquals(first.baseUrl, first.nodeCluster.advertisedClusterUrl());
				assertEquals(second.baseUrl, second.nodeCluster.advertisedClusterUrl());
				var hello = client.send(java.net.http.HttpRequest
						.newBuilder(URI.create(tls + "/api/operator/hello?nonce=" + nonce)).build(),
						HttpResponse.BodyHandlers.ofString());
				assertEquals(200, hello.statusCode(), hello.body());
				assertEquals(first.nodeCluster.nodeId(), mapper.readTree(hello.body()).get("nodeId").asString());
				assertEquals(404,
						client.send(
								java.net.http.HttpRequest.newBuilder(URI.create(tls + "/api/cluster/hello"))
										.header(TigerTeamTlsAndAuth.HEADER_HELLO_NONCE, nonce).build(),
								HttpResponse.BodyHandlers.ofString()).statusCode());

				// 2. The second process waits for the port, and takes it when the first one stops.
				first.close();
				String owner = "";
				long end = System.nanoTime() + TimeUnit.SECONDS.toNanos(20);
				while (System.nanoTime() < end) {
					try {
						var r = client.send(
								java.net.http.HttpRequest
										.newBuilder(URI.create(tls + "/api/operator/hello?nonce=" + nonce)).build(),
								HttpResponse.BodyHandlers.ofString());
						if (r.statusCode() == 200) {
							owner = mapper.readTree(r.body()).get("nodeId").asString();
							if (owner.equals(second.nodeCluster.nodeId()))
								break;
						}
					} catch (java.io.IOException notYet) {
						// The port is free and nobody listens yet.
					}
					Thread.sleep(250);
				}
				assertEquals(second.nodeCluster.nodeId(), owner);
				assertEquals(second.baseUrl, second.nodeCluster.advertisedClusterUrl());
			} finally {
				first.close();
			}
		} finally {
			operatorTlsForTest = "auto";
		}
	}

	@Test
	void anAddressThatCannotBeBoundCostsNoOtherAndANameIsBoundWhereItPoints() throws Exception {
		Path root = voterTestRoot();
		// 192.0.2.1 is documentation space, never an address of this machine.
		lanBindForTest = "::1,192.0.2.1";
		try (var node = startNode(root.resolve("bind"), null, "local-voter-test", true, 0, 0, true, Optional.of(0),
				"localhost")) {
			String bound = node.nodeCluster.lanListenerDescription();
			assertTrue(bound.startsWith("127.0.0.1"), bound);
			assertFalse(bound.contains("192.0.2.1"), bound);
			boolean ipv6 = NetworkAddressFilter.localAddresses().stream()
					.anyMatch(a -> a.equals(NetworkAddressFilter.parseLiteral("::1")));
			if (ipv6)
				assertTrue(bound.contains("0:0:0:0:0:0:0:1"), bound);
			var client = java.net.http.HttpClient.newBuilder()
					.sslContext(TigerTeamTlsAndAuth.createClusterClientSslContext())
					.connectTimeout(Duration.ofSeconds(3)).build();
			int port = Integer.parseInt(node.nodeCluster.localLanTlsUrl().replaceAll(".*:", ""));
			var hello = client.send(java.net.http.HttpRequest
					.newBuilder(URI.create("https://127.0.0.1:" + port + "/api/operator/hello?nonce=abcdefghijklmnop"))
					.build(), HttpResponse.BodyHandlers.ofString());
			assertEquals(200, hello.statusCode(), hello.body());

			// A configured name is bound where it points on this machine, and nowhere else.
			var loopback = List.of(NetworkAddressFilter.anchor());
			assertEquals("127.0.0.1", node.nodeCluster.advertisedAddress(loopback));
			assertEquals("",
					node.nodeCluster.advertisedAddress(List.of(NetworkAddressFilter.parseLiteral("10.9.9.9"))));
		} finally {
			lanBindForTest = null;
		}
	}

	@Test
	void anAdvertisedHostNameDecidesBindWarningAndSourcesTogether() throws Exception {
		Path root = voterTestRoot();
		try (var node = startNode(root.resolve("named"), null, "local-voter-test", true, 0, 0, true, Optional.of(0),
				"review.invalid")) {
			var cluster = node.nodeCluster;
			InetAddress privateIp = NetworkAddressFilter.parseLiteral("192.168.77.5"),
					publicIp = NetworkAddressFilter.parseLiteral("192.0.2.44"),
					elsewhere = NetworkAddressFilter.parseLiteral("198.51.100.9");
			var answer = new java.util.concurrent.atomic.AtomicReference<List<InetAddress>>(List.of(privateIp));
			cluster.resolveHostsWith(host -> "review.invalid".equals(host) ? answer.get() : List.of());
			List<InetAddress> local = List.of(NetworkAddressFilter.anchor(), privateIp, publicIp);

			// 1. A private local address: bound, named, no warning.
			assertEquals("192.168.77.5", cluster.refreshAdvertisedAddress(local));
			assertEquals("", cluster.publicAdvertiseWarning());
			assertTrue(cluster.namedOperatorSourcesForTest().contains(privateIp));

			// 2. The name moves to a public local address: it is warned about once and named, the old one is gone.
			answer.set(List.of(publicIp));
			cluster.resolveHostsWith(host -> "review.invalid".equals(host) ? answer.get() : List.of());
			assertEquals("192.0.2.44", cluster.refreshAdvertisedAddress(local));
			assertEquals("192.0.2.44", cluster.publicAdvertiseWarning());
			assertEquals(List.of(publicIp), cluster.namedOperatorSourcesForTest());
			assertTrue(NetworkAddressFilter.plan("", "192.0.2.44", local).secondaries().contains(publicIp));

			// 3. The name resolves elsewhere: nothing of it stays, and an address of another machine is never named.
			answer.set(List.of(elsewhere));
			cluster.resolveHostsWith(host -> "review.invalid".equals(host) ? answer.get() : List.of());
			assertEquals("", cluster.refreshAdvertisedAddress(local));
			assertEquals("", cluster.publicAdvertiseWarning());
			assertEquals(List.of(), cluster.namedOperatorSourcesForTest());
		}
	}

	@Test
	void anUnbracketedIPv6AdvertiseHostGivesAValidClusterUrl() throws Exception {
		Path root = voterTestRoot();
		try (var node = startNode(root.resolve("v6"), null, "local-voter-test", true, 0, 0, true, Optional.of(0),
				"::1")) {
			String url = node.nodeCluster.localLanTlsUrl();
			assertTrue(url.startsWith("https://[0:0:0:0:0:0:0:1]:"), url);
			assertTrue(URI.create(url + "/api/cluster/hello").getPort() > 0, url);
		}
	}

	@Test
	void onlyTheProcessWithThePhonePortReportsItsAddresses() throws Exception {
		Path root = voterTestRoot();
		try (var hub = startLanNode(root.resolve("hub"), null, Optional.of(0))) {
			var store = hub.nodeStore;
			String key = MachineIdentityKey.generate().publicKeyBase64Url();
			java.util.function.BiFunction<String[], List<String>, TigerTeamModel.NodeHeartbeatRequest> beat = (
				who, addresses) -> new TigerTeamModel.NodeHeartbeatRequest(who[1], ClusterMode.SPOKE, 1L,
						"https://127.0.0.1:1", "", "", List.of(), List.of(), who[0], "https://127.0.0.1:1", "0.8.0", 2,
						"", null, ClusterMerge.SUPPORT, null, key, addresses);
			java.util.function.Function<String, List<String>> stored = storage -> store.listClusterVoters().stream()
					.filter(v -> v.storageInstanceId().equals(storage)).findFirst().orElseThrow().operatorAddresses();
			List<String> phone = List.of("192.168.1.9:18089"), other = List.of("192.168.1.9:18090");
			long now = System.currentTimeMillis(), lease = 30_000;
			for (boolean ownerFirst : List.of(true, false)) {
				String storage = ownerFirst ? "store-a" : "store-b";
				String[] owner = {storage, storage + "-owner"}, sibling = {storage, storage + "-fallback"};
				store.upsertClusterVoter(storage, owner[1], "https://127.0.0.1:1");
				// Both orders: the sibling on a fallback port reports an empty list, and never erases the owner's.
				if (ownerFirst) {
					store.recordNodeHeartbeat(beat.apply(owner, phone), now, lease, true);
					store.recordNodeHeartbeat(beat.apply(sibling, List.of()), now, lease, true);
				} else {
					store.recordNodeHeartbeat(beat.apply(sibling, List.of()), now, lease, true);
					store.recordNodeHeartbeat(beat.apply(owner, phone), now, lease, true);
					store.recordNodeHeartbeat(beat.apply(sibling, List.of()), now + 1_000, lease, true);
				}
				assertEquals(phone, stored.apply(storage), storage);
				store.recordNodeHeartbeat(beat.apply(sibling, other), now + 2_000, lease, true);
				assertEquals(phone, stored.apply(storage), "the owner keeps the addresses while its lease runs");
				// The owner stops: after its lease the sibling's empty list counts, and it can take over.
				store.recordNodeHeartbeat(beat.apply(sibling, List.of()), now + lease + 1_000, lease, true);
				assertEquals(List.of(), stored.apply(storage), "a lost owner's addresses expire");
				store.recordNodeHeartbeat(beat.apply(sibling, other), now + lease + 2_000, lease, true);
				assertEquals(other, stored.apply(storage), "another process takes the port over");
			}
		}
	}

	@Test
	void aKnownMachineKeyChangesOnlyOverTheClusterTlsListener() throws Exception {
		Path root = voterTestRoot();
		try (var hub = startLanNode(root.resolve("hub"), null, Optional.of(0))) {
			var store = hub.nodeStore;
			store.upsertClusterVoter("other", "away", "https://127.0.0.1:1");
			String a = MachineIdentityKey.generate().publicKeyBase64Url(),
					b = MachineIdentityKey.generate().publicKeyBase64Url();
			java.util.function.BiFunction<String, List<String>, TigerTeamModel.NodeHeartbeatRequest> beat = (
				key, addresses) -> new TigerTeamModel.NodeHeartbeatRequest("away", ClusterMode.SPOKE, 1L,
						"https://127.0.0.1:1", "", "", List.of(), List.of(), "other", "https://127.0.0.1:1", "0.8.0", 2,
						"", null, ClusterMerge.SUPPORT, null, key, addresses);
			long now = System.currentTimeMillis();
			store.recordNodeHeartbeat(beat.apply(a, List.of("192.168.1.9:18089")), now, 30_000, false);
			assertEquals(a, store.machinePublicKey("other"), "the first key is taken from any authenticated peer");
			store.recordNodeHeartbeat(beat.apply(b, List.of("192.168.1.9:18089", "100.100.1.9:18089")), now, 30_000,
					false);
			assertEquals(a, store.machinePublicKey("other"), "a loopback peer cannot replace it");
			assertEquals(List.of("192.168.1.9:18089", "100.100.1.9:18089"), store.listClusterVoters().stream()
					.filter(v -> v.storageInstanceId().equals("other")).findFirst().orElseThrow().operatorAddresses());
			store.recordNodeHeartbeat(beat.apply(b, null), now, 30_000, true);
			assertEquals(b, store.machinePublicKey("other"));
			// A heartbeat from before 0.8.0 changes neither.
			store.recordNodeHeartbeat(
					new TigerTeamModel.NodeHeartbeatRequest("away", ClusterMode.SPOKE, 1L, "https://127.0.0.1:1", "",
							"", List.of(), List.of(), "other", "https://127.0.0.1:1", "0.7.0", 2, "", null, 4),
					now, 30_000, true);
			assertEquals(b, store.machinePublicKey("other"));
			var info = store.voterList(now).stream().filter(v -> v.storageInstanceId().equals("other")).findFirst()
					.orElseThrow();
			assertEquals(TigerTeamTlsAndAuth.sha256Hex(java.util.Base64.getUrlDecoder().decode(b)),
					info.machineKeySha256());
		}
	}

	@Test
	void slowHintDoesNotBlockVotesOrReplaceAReachableEndpoint() throws Exception {
		Path root = voterTestRoot();
		String secret = "local-voter-test";
		try (var hub = startTestClusterNode(root.resolve("hub"), null, secret, true, 0, 0);
				var first = startTestClusterNode(root.resolve("one"), hub.baseUrl, secret, false, 0, 0);
				var second = startLanNode(root.resolve("two"), hub.baseUrl, Optional.of(0));
				var dead = new SilentPeer()) {
			second.nodeCluster.sendOrRecordHeartbeat();
			first.nodeCluster.syncSnapshotFromActiveHub();
			String storage = second.nodeStore.storageInstanceId(), node = second.nodeCluster.nodeId();
			first.nodeStore.upsertClusterVoter(storage, node, second.baseUrl);
			Instant until = Instant.now().plusSeconds(60);
			var hint = new TigerTeamMdnsService.VoterHint(node, storage, dead.url(), 2, 1, until);
			var checking = java.util.concurrent.CompletableFuture
					.runAsync(() -> first.nodeCluster.refreshAdvertisedVoters(List.of(hint)));
			assertTrue(dead.accepted.await(2, TimeUnit.SECONDS));
			VoteRequest request = new VoteRequest(first.nodeStore.clusterId(), node, storage, second.baseUrl,
					first.nodeStore.currentPersistedEpoch() + 1, first.nodeStore.verifiedLogEpoch(),
					first.nodeStore.globalLastEventSeq(), false);
			var reply = second.nodeCluster.sendClusterRequest(first.baseUrl, "POST", "/api/cluster/prevote",
					mapper.writeValueAsBytes(request), Duration.ofMillis(650), HttpResponse.BodyHandlers.ofString(),
					null, 0, Map.of("Content-Type", "application/json"));
			assertEquals(200, reply.statusCode());
			assertEquals("LIVE_HUB", mapper.readValue(reply.body(), VoteResponse.class).denyReason());
			checking.get(2, TimeUnit.SECONDS);
			first.nodeCluster.refreshAdvertisedVoters(List.of(new TigerTeamMdnsService.VoterHint(node, storage,
					second.nodeCluster.localLanTlsUrl(), 2, 1, until)));
			assertTrue(first.nodeStore.listClusterVoters().stream()
					.anyMatch(v -> storage.equals(v.storageInstanceId()) && second.baseUrl.equals(v.clusterUrl())));
		}
	}

	@Test
	void spokeHeartbeatReachesHubWhileTheLocalWriterIsHeld() throws Exception {
		Path root = voterTestRoot();
		try (var hub = startTestClusterNode(root.resolve("hub"), null, "session-test", true, 0, 0);
				var spoke = startTestClusterNode(root.resolve("spoke"), hub.baseUrl, "session-test", false, 0, 0)) {
			var lock = TigerTeamStore.class.getDeclaredField("writeLock");
			lock.setAccessible(true);
			String node = spoke.nodeCluster.nodeId();
			spoke.nodeCluster.sendOrRecordHeartbeat();
			var previous = hub.nodeStore.listNodes(System.currentTimeMillis()).stream()
					.filter(n -> node.equals(n.nodeId())).findFirst().orElseThrow().lastHeartbeatAt();
			synchronized (lock.get(spoke.nodeStore)) {
				Thread.sleep(10);
				var sent = java.util.concurrent.CompletableFuture.runAsync(spoke.nodeCluster::sendOrRecordHeartbeat);
				sent.get(2, TimeUnit.SECONDS);
				assertTrue(hub.nodeStore.listNodes(System.currentTimeMillis()).stream()
						.anyMatch(n -> node.equals(n.nodeId()) && n.online() && !previous.equals(n.lastHeartbeatAt())));
			}
		}
	}

	@Test
	void knownVotersRediscoverEachOtherAfterAllThreePortsChange() throws Exception {
		Path root = voterTestRoot();
		Path a = root.resolve("a"), b = root.resolve("b"), c = root.resolve("c");
		try (var source = openStoreOnly(a); var second = openStoreOnly(b); var third = openStoreOnly(c)) {
			source.nodeStore.allocateNextHubEpoch(4L);
			source.nodeStore.joinChannel("boot", "lead", "Lead", "agy", null, null, "COORDINATOR", false, "base");
			int port = 1;
			for (var n : List.of(source, second, third)) {
				source.nodeStore.upsertClusterVoter(n.nodeStore.storageInstanceId(), "old-" + port,
						"https://127.0.0.1:" + port++);
			}
			var snapshot = source.nodeStore.exportClusterSnapshot("old-1", 4);
			second.nodeStore.importClusterSnapshot(snapshot);
			third.nodeStore.importClusterSnapshot(snapshot);
		}
		try (var first = startLanNode(a, null, Optional.of(0));
				var second = startLanNode(b, null, Optional.of(0));
				var third = startLanNode(c, null, Optional.of(0))) {
			var before = first.nodeStore.listClusterVoters();
			Instant expires = Instant.now().plusSeconds(60);
			String url = second.nodeCluster.localLanTlsUrl();
			first.nodeCluster.refreshAdvertisedVoters(List.of(
					new TigerTeamMdnsService.VoterHint("forged", second.nodeStore.storageInstanceId(), url, 2, 1,
							expires),
					new TigerTeamMdnsService.VoterHint(second.nodeCluster.nodeId(), third.nodeStore.storageInstanceId(),
							url, 2, 1, expires),
					new TigerTeamMdnsService.VoterHint(second.nodeCluster.nodeId(), "unknown", url, 2, 1, expires)));
			assertEquals(before, first.nodeStore.listClusterVoters());
			var nodes = List.of(first, second, third);
			for (var n : nodes)
				n.nodeCluster.enableMdnsForTest("224.0.0.251", 15455);
			awaitConditionMs(18000,
					() -> nodes.stream().filter(n -> n.nodeCluster.mode() == ClusterMode.HUB).count() == 1 && nodes
							.stream().map(n -> n.nodeCluster.currentHealth().activeHubUrl()).distinct().count() == 1);
			for (var n : nodes) {
				assertEquals(3, n.nodeStore.listClusterVoters().size());
				assertFalse(n.nodeCluster.localLanTlsUrl().endsWith(":18089"), "Explicit zero stays ephemeral");
			}
		}
	}

	@Test
	void currentSpokeCanWinWhenStaleVoterReturnsAfterHubShutdown() throws Exception {
		Path root = voterTestRoot();
		Path staleDir = root.resolve("stale");
		TestClusterNode hub = startLanNode(root.resolve("hub"), null, Optional.of(0));
		String hubUrl = hub.nodeCluster.localLanTlsUrl();
		try {
			hub.nodeStore.joinChannel("resume", "lead", "Lead", "agy", null, null, "COORDINATOR", false, "original");
			try (var current = startLanNode(root.resolve("current"), hubUrl, Optional.of(0))) {
				String oldUrl;
				long staleSeq;
				try (var old = startLanNode(staleDir, hubUrl, Optional.of(0))) {
					current.nodeCluster.sendOrRecordHeartbeat();
					old.nodeCluster.sendOrRecordHeartbeat();
					old.nodeCluster.syncSnapshotFromActiveHub();
					awaitVoters(3, hub, current, old);
					oldUrl = old.nodeCluster.localLanTlsUrl();
					staleSeq = old.nodeStore.globalLastEventSeq();
				}
				long expected = hub.nodeStore.postMessage("resume", "lead", "CHAT", null, "only on current", List.of())
						.seq();
				current.nodeCluster.syncSnapshotFromActiveHub();
				assertTrue(expected > staleSeq);
				assertTrue(current.nodeStore.globalLastEventSeq() >= expected);
				assertTrue(current.nodeStore.listClusterVoters().stream().anyMatch(v -> v.clusterUrl().equals(oldUrl)));
				current.nodeCluster.enableMdnsForTest("224.0.0.251", 15457);
				hub.close();
				hub = null;
				try (var returned = startLanNode(staleDir, null, Optional.of(0))) {
					assertFalse(oldUrl.equals(returned.nodeCluster.localLanTlsUrl()));
					returned.nodeCluster.enableMdnsForTest("224.0.0.251", 15457);
					awaitMode(current.nodeCluster, ClusterMode.HUB, 18000);
					awaitConditionMs(10000,
							() -> returned.nodeStore.globalLastEventSeq() >= expected && current.nodeCluster.nodeId()
									.equals(returned.nodeCluster.getLocalClusterStatus().activeHubNodeId()));
					assertEquals(ClusterMode.SPOKE, returned.nodeCluster.mode());
				}
			}
		} finally {
			if (hub != null)
				hub.close();
		}
	}

	private static void setStatusTarget(TigerTeamClusterService service, String node, String url) throws Exception {
		var target = TigerTeamClusterService.class.getDeclaredField("activeHubUrl");
		var leader = TigerTeamClusterService.class.getDeclaredField("activeHubNodeId");
		target.setAccessible(true);
		leader.setAccessible(true);
		leader.set(service, node);
		target.set(service, url);
	}

	@Test
	void clusterHttpStatusNeverRecursesOrUsesAnObsoleteLeader() throws Exception {
		Path root = voterTestRoot();
		String secret = "status-local-only";
		try (var hub = startTestClusterNode(root.resolve("hub"), null, secret, true, 0, 0);
				var first = startTestClusterNode(root.resolve("one"), hub.baseUrl, secret, false, 0, 0);
				var second = startTestClusterNode(root.resolve("two"), hub.baseUrl, secret, false, 0, 0)) {
			// Bootstrap and replication may still be settling when the second Spoke starts.
			awaitConditionMs(3000, () -> "HUB".equals(first.nodeCluster.getClusterStatus().nodesSource()));
			assertEquals("LOCAL", first.nodeCluster.getLocalClusterStatus().nodesSource());
			setStatusTarget(first.nodeCluster, second.nodeCluster.nodeId(), second.baseUrl);
			setStatusTarget(second.nodeCluster, first.nodeCluster.nodeId(), first.baseUrl);
			for (var spoke : List.of(first, second)) {
				var local = hub.nodeCluster.sendClusterRequest(spoke.baseUrl, "GET", "/api/cluster/status", null,
						Duration.ofMillis(700), HttpResponse.BodyHandlers.ofString(), null, 0, Map.of());
				assertEquals(200, local.statusCode());
				assertEquals("LOCAL", mapper.readTree(local.body()).get("nodesSource").asString());
				assertEquals("LOCAL", spoke.nodeCluster.getClusterStatus().nodesSource());
			}
			CountDownLatch started = new CountDownLatch(1);
			var release = new java.util.concurrent.CompletableFuture<Void>();
			String valid = mapper.writeValueAsString(hub.nodeCluster.getLocalClusterStatus());
			AtomicInteger reads = new AtomicInteger();
			var delayed = vertx.createHttpServer(new HttpServerOptions().setHost("127.0.0.1").setPort(0))
					.requestHandler(req -> {
						if (req.path().equals("/api/cluster/hello")) {
							String nonce = req.getHeader(TigerTeamTlsAndAuth.HEADER_HELLO_NONCE);
							req.response()
									.putHeader(TigerTeamTlsAndAuth.HEADER_SERVER_PROOF,
											TigerTeamTlsAndAuth.computeHelloServerProof(secret,
													TigerTeamTlsAndAuth.LOOPBACK_CHANNEL_BINDING, nonce))
									.end("{}");
						} else if (req.path().equals("/api/cluster/status")) {
							reads.incrementAndGet();
							started.countDown();
							release.thenRun(() -> req.response().end(valid));
						} else
							req.response().setStatusCode(404).end();
					});
			delayed.listen().toCompletionStage().toCompletableFuture().get(3, TimeUnit.SECONDS);
			try {
				setStatusTarget(first.nodeCluster, hub.nodeCluster.nodeId(),
						"http://127.0.0.1:" + delayed.actualPort());
				var result = java.util.concurrent.CompletableFuture.supplyAsync(first.nodeCluster::getClusterStatus);
				assertTrue(started.await(2, TimeUnit.SECONDS));
				setStatusTarget(first.nodeCluster, second.nodeCluster.nodeId(), second.baseUrl);
				release.complete(null);
				assertEquals("LOCAL", result.get(1, TimeUnit.SECONDS).nodesSource());
				assertEquals(1, reads.get());
			} finally {
				release.complete(null);
				setStatusTarget(first.nodeCluster, hub.nodeCluster.nodeId(), hub.baseUrl);
				setStatusTarget(second.nodeCluster, hub.nodeCluster.nodeId(), hub.baseUrl);
				delayed.close().toCompletionStage().toCompletableFuture().get(3, TimeUnit.SECONDS);
			}
		}
	}

	@Test
	void mdnsDnsSdWireCodecRoundTripsPtrQueryAnnouncementAndGoodbyePackets() throws Exception {
		byte[] query = TigerTeamMdnsService.encodePtrQueryPacket(TigerTeamMdnsService.SERVICE_TYPE);
		Inet4Address sender = (Inet4Address) InetAddress.getByName("192.168.1.42");
		DecodedMdnsPacket decodedQuery = TigerTeamMdnsService.decodePacket(query, 0, query.length, sender);
		assertNotNull(decodedQuery);
		assertTrue(decodedQuery.queriesTigerTeamService());
		assertTrue(decodedQuery.discoveredPeers().isEmpty());

		AdvertisedHub hub = new AdvertisedHub("linux-box-a1b2", "linux-box", 8089, 4L, 29L, "Linux", "x86_64", false);
		byte[] announce = TigerTeamMdnsService.encodeAnnouncementPacket(hub, sender, 120);
		DecodedMdnsPacket decodedAnnounce = TigerTeamMdnsService.decodePacket(announce, 0, announce.length, sender);
		assertNotNull(decodedAnnounce);
		assertFalse(decodedAnnounce.queriesTigerTeamService());
		assertEquals(1, decodedAnnounce.discoveredPeers().size());
		DiscoveredPeer peer = decodedAnnounce.discoveredPeers().get(0);
		assertEquals("linux-box-a1b2", peer.nodeId());
		assertEquals("HUB", peer.role());
		assertEquals(4L, peer.epoch());
		assertEquals(29L, peer.lastSeq());
		assertEquals("192.168.1.42", peer.host());
		assertEquals(8089, peer.port());
		assertEquals("http://192.168.1.42:8089", peer.baseUrl());
		assertEquals("Linux", peer.os());
		assertEquals("x86_64", peer.arch());
		assertEquals(120, peer.ttlSeconds());
		assertEquals(TigerTeamModel.CLUSTER_PROTOCOL_VERSION, peer.protocolVersion());
		assertEquals(1, peer.minProtocolVersion());
		assertFalse(peer.goodbye());
		assertFalse(peer.isExpired(Instant.now()));
		assertTrue(peer.isExpired(Instant.now().plusSeconds(125)));

		// Explicit strict protocol range (pv=2, minpv=2) round-trips through mDNS TXT, while legacy <=0 normalizes to v1
		AdvertisedHub v2Hub = new AdvertisedHub("v2-hub-node", "linux-box", "https", 9443, 7L, 12L, "Linux", "x86_64",
				true, 2, 2);
		byte[] v2Announce = TigerTeamMdnsService.encodeAnnouncementPacket(v2Hub, sender, 120);
		DecodedMdnsPacket decodedV2 = TigerTeamMdnsService.decodePacket(v2Announce, 0, v2Announce.length, sender);
		assertNotNull(decodedV2);
		assertEquals(1, decodedV2.discoveredPeers().size());
		assertEquals(2, decodedV2.discoveredPeers().get(0).protocolVersion());
		assertEquals(2, decodedV2.discoveredPeers().get(0).minProtocolVersion());
		DiscoveredPeer legacyPeer = new DiscoveredPeer("legacy-010", "HUB", 1L, 0L, "192.168.1.10", 8089,
				"http://192.168.1.10:8089", "Linux", "x86_64", 120, false, Instant.now(), 0, 0);
		assertEquals(1, legacyPeer.protocolVersion());
		assertEquals(1, legacyPeer.minProtocolVersion());

		byte[] goodbye = TigerTeamMdnsService.encodeAnnouncementPacket(hub, sender, 0);
		DecodedMdnsPacket decodedGoodbye = TigerTeamMdnsService.decodePacket(goodbye, 0, goodbye.length, sender);
		assertNotNull(decodedGoodbye);
		assertEquals(1, decodedGoodbye.discoveredPeers().size());
		assertEquals(0, decodedGoodbye.discoveredPeers().get(0).ttlSeconds());
		assertTrue(decodedGoodbye.discoveredPeers().get(0).goodbye());
		assertTrue(decodedGoodbye.discoveredPeers().get(0).isExpired(Instant.now()));

		// Remote LAN peer leaking 127.0.0.1 in A / TXT url= must resolve to the remote UDP sender IP, never 127.0.0.1
		Inet4Address loopbackIp = (Inet4Address) InetAddress.getByName("127.0.0.1");
		Inet4Address remoteMacSender = (Inet4Address) InetAddress.getByName("198.51.100.72");
		AdvertisedHub tlsHub = new AdvertisedHub("macmini-cd6e82a6", "macmini", "https", 51377, 2L, 0L, "macOS",
				"aarch64", true);
		byte[] leakedLoopbackPkt = TigerTeamMdnsService.encodeAnnouncementPacket(tlsHub, loopbackIp, 120);
		DecodedMdnsPacket decodedRemote = TigerTeamMdnsService.decodePacket(leakedLoopbackPkt, 0,
				leakedLoopbackPkt.length, remoteMacSender);
		assertNotNull(decodedRemote);
		assertEquals(1, decodedRemote.discoveredPeers().size());
		DiscoveredPeer remotePeer = decodedRemote.discoveredPeers().get(0);
		assertEquals("198.51.100.72", remotePeer.host());
		assertEquals("https://198.51.100.72:51377", remotePeer.baseUrl());
	}

	@Test
	void listAgentsSupportsModelEffortHarnessAndPlatformOsArchFiltering() throws Exception {
		// 1. Default zero-arg os/arch auto-detects host OS & CPU arch, while reporting model="Gemini Carbon", effort="high", harness="agy"
		tools.joinChannel("agents-ch1", "coord-one", "Coordinator One", "antigravity", "Gemini Carbon", "HIGH",
				"/repo/main", "main", "COORDINATOR", true, null, null, null, null, null);
		// 2. Explicit OS/arch + model/effort/harness + agentVersion values from remote Linux & macOS machines normalize cleanly
		tools.joinChannel("agents-ch1", "worker-linux", "Linux Native Verifier", "claude-code", "Claude Opus 4.6",
				"high", "/home/marcus/diskspace", "linux-improvements", null, false, null, "Linux", "amd64", null,
				"2.1.14", null, null);
		tools.joinChannel("agents-ch2", "worker-mac", "macOS APFS Verifier", "codex", "GPT-5.3-Codex", "x-high",
				"/Users/marcus/diskspace", "feat", "COORDINATOR", false, null, "Mac OS X", "arm64", null, "0.118.0",
				null, null);

		JsonNode allAgents = mapper.readTree(tools.listAgents(null, null, null, null, null, null));
		assertTrue(allAgents.get("count").asInt() >= 3);

		JsonNode ch1All = mapper.readTree(tools.listAgents("agents-ch1", null, null, null, null, null));
		assertEquals(2, ch1All.get("count").asInt());
		assertEquals("coord-one", ch1All.get("agents").get(0).get("agentId").asString());
		assertEquals("COORDINATOR", ch1All.get("agents").get(0).get("role").asString());
		assertEquals("agy", ch1All.get("agents").get(0).get("harness").asString());
		assertEquals("Gemini Carbon", ch1All.get("agents").get(0).get("model").asString());
		assertEquals("high", ch1All.get("agents").get(0).get("effort").asString());
		assertEquals(PlatformInfo.localOs(), ch1All.get("agents").get(0).get("os").asString());
		assertEquals(PlatformInfo.localArch(), ch1All.get("agents").get(0).get("arch").asString());
		assertFalse(ch1All.get("agents").get(0).get("serverVersion").asString().isBlank());
		assertEquals(TigerTeamModel.CLUSTER_PROTOCOL_VERSION,
				ch1All.get("agents").get(0).get("protocolVersion").asInt());

		assertEquals("worker-linux", ch1All.get("agents").get(1).get("agentId").asString());
		assertEquals("COLLABORATOR", ch1All.get("agents").get(1).get("role").asString());
		assertEquals("claude-code", ch1All.get("agents").get(1).get("harness").asString());
		assertEquals("2.1.14", ch1All.get("agents").get(1).get("agentVersion").asString());
		assertEquals(TigerTeamModel.CLUSTER_PROTOCOL_VERSION,
				ch1All.get("agents").get(1).get("protocolVersion").asInt());
		assertEquals("Claude Opus 4.6", ch1All.get("agents").get(1).get("model").asString());
		assertEquals("high", ch1All.get("agents").get(1).get("effort").asString());
		assertEquals("Linux", ch1All.get("agents").get(1).get("os").asString());
		assertEquals("x86_64", ch1All.get("agents").get(1).get("arch").asString());

		// Seeded status/<agentId>.md records Model, Effort, Harness, and Platform automatically
		DocumentSnapshot coordStatus = store.readDocument("agents-ch1", "status/coord-one.md", "coord-one", null);
		assertTrue(coordStatus.content().contains("`agy`"));
		assertTrue(coordStatus.content().contains("`Gemini Carbon`"));
		assertTrue(coordStatus.content().contains("`high`"));
		assertTrue(coordStatus.content()
				.contains(PlatformInfo.formatLabel(PlatformInfo.localOs(), PlatformInfo.localArch())));

		// Mid-session model/effort/agentVersion update via updateStatus
		JsonNode upgraded = mapper.readTree(tools.updateStatus("agents-ch1", "IN_PROGRESS", "LI-3", null, null, null,
				"Gemini Neon", "xhigh", null, "1.20.0", "coord-one", null, null));
		assertEquals("Gemini Neon", upgraded.get("model").asString());
		assertEquals("xhigh", upgraded.get("effort").asString());
		assertEquals("1.20.0", upgraded.get("agentVersion").asString());
		assertEquals(TigerTeamModel.CLUSTER_PROTOCOL_VERSION, upgraded.get("protocolVersion").asInt());

		// Coordinator queries by OS/arch, by harness ('agy'), and by model substring ('Opus')
		JsonNode linuxOnly = mapper.readTree(tools.listAgents("agents-ch1", null, "linux", "x86_64", null, null));
		boolean hostIsLinuxX64 = "Linux".equals(PlatformInfo.localOs()) && "x86_64".equals(PlatformInfo.localArch());
		assertEquals(hostIsLinuxX64 ? 2 : 1, linuxOnly.get("count").asInt());
		boolean sawWorkerLinux = false;
		for (JsonNode agent : linuxOnly.get("agents")) {
			assertEquals("Linux", agent.get("os").asString());
			assertEquals("x86_64", agent.get("arch").asString());
			if ("worker-linux".equals(agent.get("agentId").asString())) {
				sawWorkerLinux = true;
			}
		}
		assertTrue(sawWorkerLinux, "Expected worker-linux in Linux/x86_64 query: " + linuxOnly);

		JsonNode agyOnly = mapper.readTree(tools.listAgents("agents-ch1", null, null, null, "antigravity", null));
		assertEquals(1, agyOnly.get("count").asInt());
		assertEquals("coord-one", agyOnly.get("agents").get(0).get("agentId").asString());

		JsonNode opusOnly = mapper.readTree(tools.listAgents("agents-ch1", null, null, null, null, "Opus"));
		assertEquals(1, opusOnly.get("count").asInt());
		assertEquals("worker-linux", opusOnly.get("agents").get(0).get("agentId").asString());

		JsonNode macOnly = mapper.readTree(tools.listAgents("agents-ch2", null, "macos", "aarch64", null, null));
		assertEquals(1, macOnly.get("count").asInt());
		assertEquals("worker-mac", macOnly.get("agents").get(0).get("agentId").asString());
		assertEquals("macOS", macOnly.get("agents").get(0).get("os").asString());
		assertEquals("aarch64", macOnly.get("agents").get(0).get("arch").asString());
		assertEquals("xhigh", macOnly.get("agents").get(0).get("effort").asString());

		JsonNode ch1Coordinators = mapper
				.readTree(tools.listAgents("agents-ch1", "COORDINATOR", null, null, null, null));
		assertEquals(1, ch1Coordinators.get("count").asInt());
		assertEquals("coord-one", ch1Coordinators.get("agents").get(0).get("agentId").asString());

		Response restResp = RestAssured.get("/api/agents?channel=agents-ch1&os=Linux&harness=claude-code");
		assertEquals(200, restResp.statusCode());
		assertEquals(1, mapper.readTree(restResp.asString()).get("count").asInt());
	}

	@Test
	void electableHubDiscoversPeerViaMdnsReplicatesHotStandbyAndFailsOverWhenHubGoesDown() throws Exception {
		int testMdnsPort = 15453;
		String now = Instant.now().toString();

		// 1. Start a simulated Primary Hub Vert.x TLS 1.3 HTTPS server (bound to all interfaces like production LAN mode) + live mDNS responder
		String primaryNodeId = "000-primary-hub";
		String mdnsTestSecret = "mdns-failover-test-secret";
		var primaryTls = TigerTeamTlsAndAuth.generateSelfSignedIdentity(primaryNodeId);

		ClusterSnapshot primarySnapshot = new ClusterSnapshot(primaryNodeId, 5L, 3L, "/remote-linux-box/.tigerteam-mcp",
				List.of(new ReplicatedChannelDump("failover-diskspace", "Cross-machine DiskSpace channel", "gemini",
						now, now)),
				List.of(new ChannelMember("failover-diskspace", "gemini", "Gemini", ChannelRole.COORDINATOR,
						AgentPresence.ONLINE, primaryNodeId, "agy", "Gemini Carbon", "high", "Windows", "x86_64",
						"/win/diskspace", "main", "IN_PROGRESS", "LI-4", "", now, now),
						new ChannelMember("failover-diskspace", "linux-verifier", "Linux Box Agent",
								ChannelRole.COLLABORATOR, AgentPresence.ONLINE, "linux-spoke-02", "claude-code",
								"Claude Opus 4.6", "high", "Linux", "x86_64", "/home/marcus/diskspace",
								"linux-improvements", "READY", "LI-2 native test", "", now, now, "2.1.14", "2025-11-25",
								"0.1.0", 1)),
				List.of(new ReplicatedDocumentDump("failover-diskspace", "PLAN.md", "text/markdown",
						"# DiskSpace Plan v2 (Replicated from Primary Hub)\n", 2L, 50, "abc123", AccessLevel.READ_WRITE,
						AccessLevel.READ, "gemini", "gemini", now, now, Map.of(),
						List.of(new ReplicatedRevisionDump(1L, "# Seed\n", 7, "s1", "gemini", "Seed", now),
								new ReplicatedRevisionDump(2L, "# DiskSpace Plan v2 (Replicated from Primary Hub)\n",
										50, "abc123", "gemini", "v2 update", now)))),
				List.of(new ChannelEvent(1L, "failover-diskspace", EventType.CHANNEL_CREATED, "gemini",
						"failover-diskspace", "Created #failover-diskspace", Map.of(), List.of(), now),
						new ChannelEvent(2L, "failover-diskspace", EventType.MEMBER_JOINED, "linux-verifier",
								"linux-verifier", "linux-verifier joined", Map.of(), List.of(), now),
						new ChannelEvent(3L, "failover-diskspace", EventType.DOCUMENT_UPDATED, "gemini", "PLAN.md",
								"Updated PLAN.md to v2", Map.of("version", 2), List.of(), now)));

		HttpServerOptions tlsOpts = new HttpServerOptions().setHost("0.0.0.0").setPort(0).setSsl(true)
				.setKeyCertOptions(new PfxOptions().setValue(Buffer.buffer(primaryTls.pkcs12Bytes()))
						.setPassword(primaryTls.pkcs12Password()))
				.setEnabledSecureTransportProtocols(Set.of("TLSv1.3"));
		io.vertx.core.http.HttpServer primaryHttp = vertx.createHttpServer(tlsOpts).requestHandler(req -> {
			try {
				switch (req.path()) {
				case "/api/cluster/hello" -> {
					String nonce = req.getHeader(TigerTeamTlsAndAuth.HEADER_HELLO_NONCE);
					String proof = TigerTeamTlsAndAuth.computeHelloServerProof(mdnsTestSecret,
							primaryTls.channelBinding(), nonce != null ? nonce : "");
					req.response().putHeader(TigerTeamTlsAndAuth.HEADER_SERVER_PROOF, proof)
							.putHeader("Content-Type", "application/json").end("{\"ok\":true}");
				}
				case "/api/cluster/health" -> {
					String primaryUrl = "https://127.0.0.1:" + req.localAddress().port();
					req.response().putHeader("Content-Type", "application/json")
							.end(mapper.writeValueAsString(new HubHealth(primaryNodeId, ClusterMode.HUB, 5L, 3L,
									primaryUrl, primaryUrl, "Linux", "x86_64", "/remote-linux-box/.tigerteam-mcp", now,
									store.clusterId(), "remote-fixture-store")));
				}
				case "/api/cluster/heartbeat" ->
					req.response().putHeader("Content-Type", "application/json").end("{\"ok\":true}");
				case "/api/cluster/snapshot" -> req.response().putHeader("Content-Type", "application/json")
						.end(mapper.writeValueAsString(primarySnapshot));
				case "/api/cluster/stream" -> req.response().setChunked(true)
						.putHeader("Content-Type", "text/event-stream").write(": connected\n\n");
				default -> req.response().setStatusCode(404).end();
				}
			} catch (Exception e) {
				req.response().setStatusCode(500).end();
			}
		});
		primaryHttp.listen().toCompletionStage().toCompletableFuture().get();
		int primaryPort = primaryHttp.actualPort();

		try (TigerTeamMdnsService primaryMdns = new TigerTeamMdnsService("224.0.0.251", testMdnsPort, true, true)) {
			primaryMdns.start();
			primaryMdns.setAdvertisedHub(new AdvertisedHub(primaryNodeId, "linux-box", "https", primaryPort, 5L, 3L,
					"Linux", "x86_64", false));

			// 2. Enable mDNS + matching cluster secret on our Quarkus node and run discovery -> it must discover primary-hub via mDNS and become SPOKE!
			cluster.setTestAuthToken(mdnsTestSecret);
			cluster.enableMdnsForTest("224.0.0.251", testMdnsPort);
			cluster.attachToHubOrElectNow(300);

			assertEquals(ClusterMode.SPOKE, cluster.mode(),
					"Node must attach as SPOKE to higher-epoch Hub discovered via mDNS");
			assertEquals(primaryNodeId, cluster.getClusterStatus().activeHubNodeId());

			// Hot-standby SQLite replica on our node must already hold the replicated PLAN.md v2 and both agents!
			DocumentSnapshot standbyPlan = store.readDocument("failover-diskspace", "PLAN.md", "gemini", null);
			assertEquals(2L, standbyPlan.summary().version());
			assertTrue(standbyPlan.content().contains("Replicated from Primary Hub"));

			// 3. Kill the Primary Hub abruptly!
			primaryMdns.close();
			primaryHttp.close().toCompletionStage().toCompletableFuture().get();

			// 4. Immediately invoke a write tool on our surviving node: it must detect the dead Hub,
			// elect itself as the new HUB (epoch >= 6), and complete the write with ZERO data loss!
			ToolResponse postFailoverWrite = tools.writeDocument("failover-diskspace", "PLAN.md",
					"# DiskSpace Plan v3 (Survived Failover!)\n", "Continued seamlessly after primary Hub went down",
					2L, null, null, null, "gemini", null);
			assertFalse(postFailoverWrite.isError());
			assertEquals(ClusterMode.HUB, cluster.mode(),
					"Surviving node must promote itself to HUB after primary Hub goes down");
			assertTrue(cluster.getClusterStatus().epoch() >= 6L);

			JsonNode savedSummary = mapper.readTree(((TextContent) postFailoverWrite.firstContent()).text());
			assertEquals(3L, savedSummary.get("version").asLong());

			// Both agents and all prior revisions/events survived intact (including replicated model/effort/harness & OS/arch)!
			JsonNode survivingAgents = mapper
					.readTree(tools.listAgents("failover-diskspace", null, null, null, null, null));
			assertEquals(2, survivingAgents.get("count").asInt());
			JsonNode survivingLinux = mapper
					.readTree(tools.listAgents("failover-diskspace", null, "Linux", "x86_64", "claude-code", "Opus"));
			assertEquals(1, survivingLinux.get("count").asInt());
			assertEquals("linux-verifier", survivingLinux.get("agents").get(0).get("agentId").asString());
			assertEquals("Claude Opus 4.6", survivingLinux.get("agents").get(0).get("model").asString());
			assertEquals("high", survivingLinux.get("agents").get(0).get("effort").asString());
			assertEquals("2.1.14", survivingLinux.get("agents").get(0).get("agentVersion").asString());
			assertEquals("2025-11-25", survivingLinux.get("agents").get(0).get("mcpProtocolVersion").asString());
			assertEquals("0.1.0", survivingLinux.get("agents").get(0).get("serverVersion").asString());
			assertEquals(1, survivingLinux.get("agents").get(0).get("protocolVersion").asInt());
			assertEquals(3, store.listDocumentRevisions("failover-diskspace", "PLAN.md", "gemini", 10).size());
		} finally {
			try {
				primaryHttp.close().toCompletionStage().toCompletableFuture().get();
			} catch (Exception ignored) {
			}
			cluster.disableMdnsAndEnsureHubForTest();
		}
	}

	@Test
	void instantSessionCloseAndSpokeShutdownImmediatelyMarkAgentsOfflineAndEmitOfflineEvents() throws Exception {
		// 1. Local persistent MCP connection joins #liveness-instant as COORDINATOR
		AtomicReference<McpConnection.Status> localConnStatus = new AtomicReference<>(
				McpConnection.Status.IN_OPERATION);
		McpConnection localConn = stubMcpConnection("conn-local-coord", false, localConnStatus);

		tools.joinChannel("liveness-instant", "gemini-coord", "Gemini Coordinator", "agy", "Gemini Carbon", "high",
				"/repo", "main", "COORDINATOR", false, null, null, null, localConn, null);

		// 2. Remote Spoke joins two agents (codex-ui and claude-linux) and sends heartbeat over HTTP
		store.joinChannel("liveness-instant", "codex-ui", "Codex UI", "codex", "Linux", "x86_64", "/wt/ui", "vc", null,
				false, null, "spoke-linux-01", true);
		store.joinChannel("liveness-instant", "claude-linux", "Claude Linux", "claude-code", "Linux", "x86_64",
				"/wt/linux", "li", null, false, null, "spoke-linux-01", true);

		NodeHeartbeatRequest spokeHb = new NodeHeartbeatRequest("spoke-linux-01", ClusterMode.SPOKE, 1L,
				"http://192.168.1.55:8089", "Linux", "x86_64",
				List.of(new ChannelAgentRef("liveness-instant", "codex-ui", true),
						new ChannelAgentRef("liveness-instant", "claude-linux", true)),
				List.of());
		Response hbResp = signedLoopbackClusterPost("/api/cluster/heartbeat", spokeHb);
		assertEquals(200, hbResp.statusCode());

		NodeLeaseInfo spokeNode = cluster.getClusterStatus().nodes().stream()
				.filter(n -> "spoke-linux-01".equals(n.nodeId())).findFirst().orElseThrow();
		assertTrue(spokeNode.online());
		assertEquals("Linux", spokeNode.os());
		assertEquals("x86_64", spokeNode.arch());
		assertEquals(2, spokeNode.activeAgentCount());

		// 3. Local coordinator's MCP connection closes -> reapClosedSessions marks gemini-coord OFFLINE immediately!
		long seqBeforeClose = store.latestEventSeq("liveness-instant");
		localConnStatus.set(McpConnection.Status.CLOSED);
		eventHub.reapClosedSessions();

		AgentInfo coordAfterClose = findAgent("liveness-instant", "gemini-coord");
		assertEquals(AgentPresence.OFFLINE, coordAfterClose.presence());

		List<ChannelEvent> closeEvents = store.pollEvents("liveness-instant", seqBeforeClose, 10,
				Set.of(EventType.MEMBER_OFFLINE), null);
		assertEquals(1, closeEvents.size());
		assertEquals("gemini-coord", closeEvents.get(0).actorId());
		assertEquals(Boolean.TRUE, closeEvents.get(0).details().get("wasCoordinator"));
		assertTrue(closeEvents.get(0).mentions().contains("all"));

		// 4. Remote Spoke shuts down cleanly and calls POST /api/cluster/disconnect-node ->
		// both hosted Spoke agents flip immediately to OFFLINE and NODE_OFFLINE + MEMBER_OFFLINE are emitted!
		long seqBeforeNodeDisconnect = store.latestEventSeq("liveness-instant");
		Response discResp = signedLoopbackClusterPost("/api/cluster/disconnect-node",
				Map.of("nodeId", "spoke-linux-01", "reason", "Spoke shutting down cleanly"));
		assertEquals(200, discResp.statusCode());

		assertEquals(AgentPresence.OFFLINE, findAgent("liveness-instant", "codex-ui").presence());
		assertEquals(AgentPresence.OFFLINE, findAgent("liveness-instant", "claude-linux").presence());
		NodeLeaseInfo spokeAfterShutdown = cluster.getClusterStatus().nodes().stream()
				.filter(n -> "spoke-linux-01".equals(n.nodeId())).findFirst().orElseThrow();
		assertFalse(spokeAfterShutdown.online());

		List<ChannelEvent> nodeOfflineEvents = store.pollEvents("liveness-instant", seqBeforeNodeDisconnect, 20, null,
				null);
		assertTrue(nodeOfflineEvents.stream().anyMatch(e -> e.type() == EventType.NODE_OFFLINE));
		assertEquals(2L, nodeOfflineEvents.stream().filter(e -> e.type() == EventType.MEMBER_OFFLINE).count());
	}

	@Test
	void hardCrashWithoutGoodbyeExpiresLeaseWhileIdleStatelessClientDegradesGentlyToIdle() {
		long t0 = System.currentTimeMillis();

		// 1. Stateless/transient HTTP agent on the Hub (persistentSession = false)
		store.joinChannel("liveness-lease", "stateless-client", "Stateless HTTP Caller", "custom-http", "", "",
				"COORDINATOR", false, null, cluster.nodeId(), false);

		// 2. Persistent agent hosted on a remote Spoke that subsequently suffers kill -9 / power loss
		store.joinChannel("liveness-lease", "crashed-worker", "Remote Worker", "claude-code", "/remote/wt", "feat",
				null, false, null, "spoke-hard-crash", true);
		store.recordNodeHeartbeat(
				new NodeHeartbeatRequest("spoke-hard-crash", ClusterMode.SPOKE, 1L, "http://192.168.1.99:8089", "Linux",
						"x86_64", List.of(new ChannelAgentRef("liveness-lease", "crashed-worker", true)), List.of()),
				t0, 2_000L);

		assertEquals(AgentPresence.ONLINE, findAgent("liveness-lease", "stateless-client").presence());
		assertEquals(AgentPresence.ONLINE, findAgent("liveness-lease", "crashed-worker").presence());

		// Before lease expiry (t0 + 1s): both remain ONLINE
		long seqBeforeExpiry = store.latestEventSeq("liveness-lease");
		store.expireStaleLeases(t0 + 1_000L, cluster.nodeId());
		assertEquals(AgentPresence.ONLINE, findAgent("liveness-lease", "crashed-worker").presence());

		// Past both the Spoke's 2s lease and the default 10s stateless lease (t0 + 15s):
		// - spoke-hard-crash and crashed-worker must transition to OFFLINE with NODE_OFFLINE + MEMBER_OFFLINE
		// - stateless-client must transition gently to IDLE without a false MEMBER_OFFLINE event!
		store.expireStaleLeases(t0 + 15_000L, cluster.nodeId());

		assertEquals(AgentPresence.OFFLINE, findAgent("liveness-lease", "crashed-worker").presence());
		assertEquals(AgentPresence.IDLE, findAgent("liveness-lease", "stateless-client").presence());

		List<ChannelEvent> expiryEvents = store.pollEvents("liveness-lease", seqBeforeExpiry, 20, null, null);
		assertTrue(expiryEvents.stream()
				.anyMatch(e -> e.type() == EventType.NODE_OFFLINE && "spoke-hard-crash".equals(e.targetId())));
		assertTrue(expiryEvents.stream()
				.anyMatch(e -> e.type() == EventType.MEMBER_OFFLINE && "crashed-worker".equals(e.actorId())));
		assertFalse(expiryEvents.stream()
				.anyMatch(e -> e.type() == EventType.MEMBER_OFFLINE && "stateless-client".equals(e.actorId())));
	}

	@Test
	void zeroConfigDefaultsAndExplicitOverridesBehaveDeterministically() throws Exception {
		// 1. Verify production-grade defaults on TigerTeamConfig out of the box
		assertTrue(config.mirrorMarkdown());
		assertTrue(config.allowAgentCoordinatorClaim());
		assertEquals(120, config.maxWaitSeconds());
		assertTrue(config.clusterEnabled());
		assertEquals(3, config.heartbeatIntervalSeconds());
		assertEquals(10, config.leaseTimeoutSeconds());
		assertEquals(86400, config.offlineMemberTtlSeconds());
		assertEquals(2592000, config.reservedMemberTtlSeconds());
		assertEquals(30, config.voterTtlDays());
		assertEquals(900, config.offlineMemberStartupGraceSeconds());
		assertEquals(5353, config.mdns().port());
		assertEquals("224.0.0.251", config.mdns().group());
		assertEquals(15, config.mdns().announceIntervalSeconds());
		assertTrue(config.hubUrl().isEmpty());
		assertTrue(config.authToken().isEmpty());

		// 2. Zero-config interactive terminal launch (hasConsole=true, 8089 free): HTTP daemon on 8089, console logs ON, STDIO OFF
		Properties pConsole = new Properties();
		TigerTeamMain.applyZeroConfigBootstrap(new String[0], true, Map.of(), pConsole, port -> true);
		assertEquals("false", pConsole.getProperty("quarkus.mcp.server.stdio.enabled"));
		assertEquals("true", pConsole.getProperty("quarkus.log.console.enabled"));
		assertEquals("8089", pConsole.getProperty("quarkus.http.port"));

		// 3. Zero-config harness-spawned launch (hasConsole=false, 8089 free): STDIO ON, console logs OFF, claims 8089 as Hub
		Properties pPipeFirst = new Properties();
		TigerTeamMain.applyZeroConfigBootstrap(new String[0], false, Map.of(), pPipeFirst, port -> true);
		assertEquals("true", pPipeFirst.getProperty("quarkus.mcp.server.stdio.enabled"));
		assertEquals("false", pPipeFirst.getProperty("quarkus.log.console.enabled"));
		assertEquals("8089", pPipeFirst.getProperty("quarkus.http.port"));

		// 4. Second zero-config instance on the SAME machine when 8089 is already bound -> auto-falls back to port 0!
		try (ServerSocket occupied = new ServerSocket()) {
			occupied.setReuseAddress(false);
			occupied.bind(new InetSocketAddress("0.0.0.0", 0));
			int busyPort = occupied.getLocalPort();
			assertFalse(TigerTeamMain.isTcpPortAvailable(busyPort));
		}
		Properties pPipeSecond = new Properties();
		TigerTeamMain.applyZeroConfigBootstrap(new String[0], false, Map.of(), pPipeSecond, port -> false);
		assertEquals("true", pPipeSecond.getProperty("quarkus.mcp.server.stdio.enabled"));
		assertEquals("0", pPipeSecond.getProperty("quarkus.http.port"));

		// 5. Explicit user overrides via environment variables or CLI arguments always win
		Properties pEnvOverride = new Properties();
		TigerTeamMain.applyZeroConfigBootstrap(new String[0], false, Map.of("TIGERTEAM_PORT", "9095",
				"TIGERTEAM_STDIO_ENABLED", "false", "TIGERTEAM_LOG_CONSOLE_ENABLED", "true"), pEnvOverride,
				port -> false);
		assertFalse(pEnvOverride.containsKey("quarkus.http.port"),
				"Env override TIGERTEAM_PORT must not be clobbered by auto-port");
		assertFalse(pEnvOverride.containsKey("quarkus.mcp.server.stdio.enabled"),
				"Env override TIGERTEAM_STDIO_ENABLED must not be clobbered");

		Properties pCliOverride = new Properties();
		TigerTeamMain.applyZeroConfigBootstrap(new String[] {"--daemon", "--port=9111", "--host=127.0.0.1",
				"--hub=http://10.0.0.5:8089", "--data-dir=/tmp/custom-tigerteam"}, false, Map.of(), pCliOverride,
				port -> false);
		assertEquals("false", pCliOverride.getProperty("quarkus.mcp.server.stdio.enabled"));
		assertEquals("true", pCliOverride.getProperty("quarkus.log.console.enabled"));
		assertEquals("9111", pCliOverride.getProperty("quarkus.http.port"));
		assertEquals("127.0.0.1", pCliOverride.getProperty("quarkus.http.host"));
		assertEquals("http://10.0.0.5:8089", pCliOverride.getProperty("tigerteam.hub-url"));
		assertEquals("/tmp/custom-tigerteam", pCliOverride.getProperty("tigerteam.data-dir"));

		// 6. Zero-config harness/model/effort auto-detection from environment + normalization
		assertEquals("agy", PlatformInfo.resolveHarness(null, Map.of("ANTIGRAVITY_CLI", "1")));
		assertEquals("claude-code", PlatformInfo.resolveHarness(null, Map.of("CLAUDECODE", "1")));
		assertEquals("codex", PlatformInfo.resolveHarness(null, Map.of("CODEX_HOME", "/home/u/.codex")));
		assertEquals("Gemini Carbon", PlatformInfo.resolveModel(null, Map.of("TIGERTEAM_MODEL", "Gemini Carbon")));
		assertEquals("high", PlatformInfo.resolveEffort(null, Map.of("TIGERTEAM_EFFORT", "HIGH")));
		assertEquals("Gemini Carbon, high, agy", PlatformInfo.formatRuntimeLabel("Gemini Carbon", "high", "agy"));
	}

	@Test
	void lanInterfaceAndAddressClassifierExcludesPublicWanPrefersSiteLocalAndHandlesLinuxLoopback() throws Exception {
		// 1. Linux loopback without IFF_MULTICAST is accepted when includeLoopback or loopbackOnly is true
		assertTrue(TigerTeamMdnsService.isEligibleInterface(true, false, true, true, false));
		assertTrue(TigerTeamMdnsService.isEligibleInterface(true, false, true, false, true));
		assertFalse(TigerTeamMdnsService.isEligibleInterface(true, false, true, false, false));
		assertFalse(TigerTeamMdnsService.isEligibleInterface(true, false, false, true, false));
		assertFalse(TigerTeamMdnsService.isEligibleInterface(false, true, true, true, true));

		// 2. Public WAN IPv4 addresses are never eligible for LAN mDNS or preferred LAN URL. Tailscale 100.64/10 is.
		assertEquals(-1, TigerTeamMdnsService.classifyLanOrLoopbackIpv4((Inet4Address) InetAddress.getByName("8.8.8.8"),
				false, false));
		assertEquals(-1, TigerTeamMdnsService
				.classifyLanOrLoopbackIpv4((Inet4Address) InetAddress.getByName("203.0.113.42"), false, false));
		assertEquals(3, TigerTeamMdnsService
				.classifyLanOrLoopbackIpv4((Inet4Address) InetAddress.getByName("100.64.0.5"), false, true));
		assertEquals(3, TigerTeamMdnsService
				.classifyLanOrLoopbackIpv4((Inet4Address) InetAddress.getByName("100.127.255.1"), false, false));
		assertEquals(-1, TigerTeamMdnsService
				.classifyLanOrLoopbackIpv4((Inet4Address) InetAddress.getByName("100.128.0.1"), false, false));

		// 3. RFC 1918 site-local ranks ahead of 169.254/16 link-local, and real NICs rank ahead of virtual NICs
		assertEquals(1, TigerTeamMdnsService
				.classifyLanOrLoopbackIpv4((Inet4Address) InetAddress.getByName("192.168.1.1"), false, false));
		assertEquals(1, TigerTeamMdnsService
				.classifyLanOrLoopbackIpv4((Inet4Address) InetAddress.getByName("10.0.0.12"), false, false));
		assertEquals(1, TigerTeamMdnsService
				.classifyLanOrLoopbackIpv4((Inet4Address) InetAddress.getByName("172.20.4.5"), false, false));
		assertEquals(2, TigerTeamMdnsService
				.classifyLanOrLoopbackIpv4((Inet4Address) InetAddress.getByName("169.254.10.20"), false, false));
		assertEquals(4, TigerTeamMdnsService
				.classifyLanOrLoopbackIpv4((Inet4Address) InetAddress.getByName("172.17.0.1"), false, true));
		assertEquals(5, TigerTeamMdnsService
				.classifyLanOrLoopbackIpv4((Inet4Address) InetAddress.getByName("169.254.10.20"), false, true));
		assertEquals(TigerTeamMdnsService.LOOPBACK_PRIORITY, TigerTeamMdnsService
				.classifyLanOrLoopbackIpv4((Inet4Address) InetAddress.getByName("127.0.0.1"), true, false));
		// Loopback interface and 127/8 address must agree; mismatches (VIP on lo or 127/8 alias on physical NIC) are rejected
		assertEquals(-1, TigerTeamMdnsService
				.classifyLanOrLoopbackIpv4((Inet4Address) InetAddress.getByName("203.0.113.42"), true, false));
		assertEquals(-1, TigerTeamMdnsService
				.classifyLanOrLoopbackIpv4((Inet4Address) InetAddress.getByName("100.64.0.5"), true, false));
		assertEquals(-1, TigerTeamMdnsService
				.classifyLanOrLoopbackIpv4((Inet4Address) InetAddress.getByName("192.168.1.1"), true, false));
		assertEquals(-1, TigerTeamMdnsService
				.classifyLanOrLoopbackIpv4((Inet4Address) InetAddress.getByName("127.0.0.1"), false, false));

		// 4. Multi-address NIC skips public WAN and prefers RFC 1918 site-local over link-local; loopback ignores non-127 aliases in any order
		var best = TigerTeamMdnsService.selectBestIpv4ForInterface(List.of(InetAddress.getByName("203.0.113.5"),
				InetAddress.getByName("169.254.1.2"), InetAddress.getByName("192.168.1.1")), false, false);
		assertNotNull(best);
		assertEquals("192.168.1.1", best.ipv4().getHostAddress());
		assertEquals(1, best.priority());
		assertNull(TigerTeamMdnsService.selectBestIpv4ForInterface(List.of(InetAddress.getByName("203.0.113.5")), false,
				false));
		assertNull(TigerTeamMdnsService.selectBestIpv4ForInterface(List.of(InetAddress.getByName("100.64.0.5")), true,
				false));
		assertNull(TigerTeamMdnsService.selectBestIpv4ForInterface(List.of(InetAddress.getByName("127.0.0.1")), false,
				false));
		var loopA = TigerTeamMdnsService.selectBestIpv4ForInterface(
				List.of(InetAddress.getByName("203.0.113.42"), InetAddress.getByName("127.0.0.1")), true, false);
		assertNotNull(loopA);
		assertEquals("127.0.0.1", loopA.ipv4().getHostAddress());
		assertEquals(TigerTeamMdnsService.LOOPBACK_PRIORITY, loopA.priority());
		var loopB = TigerTeamMdnsService.selectBestIpv4ForInterface(
				List.of(InetAddress.getByName("127.0.0.1"), InetAddress.getByName("203.0.113.42")), true, false);
		assertNotNull(loopB);
		assertEquals("127.0.0.1", loopB.ipv4().getHostAddress());
		assertEquals(TigerTeamMdnsService.LOOPBACK_PRIORITY, loopB.priority());

		// 5. Unified virtual/bridge/container/VPN NIC detection across Windows, Linux, and macOS
		for (String virt : List.of("docker0", "br-8a3f1c", "veth42ab", "virbr0", "podman0", "cni0", "flannel.1",
				"cali9f2", "lxcbr0", "lxdbr0", "tailscale0", "wg0", "vmnet8", "vboxnet0", "utun0", "bridge0",
				"bridge100", "vmenet0")) {
			assertTrue(TigerTeamMdnsService.isVirtualInterfaceName(virt, virt), "Expected virtual: " + virt);
		}
		assertTrue(TigerTeamMdnsService.isVirtualInterfaceName("eth4", "Hyper-V Virtual Ethernet Adapter"));
		assertTrue(TigerTeamMdnsService.isVirtualInterfaceName("eth5", "vEthernet (WSL)"));
		for (String real : List.of("enp2s0f0", "eth0", "eno1", "wlan0", "en0")) {
			assertFalse(TigerTeamMdnsService.isVirtualInterfaceName(real, real), "Expected physical: " + real);
		}
	}

	@Test
	void interruptedSpokeBetweenLeaderAttachAndSnapshotSyncCannotWinOnUnimportedEpochWhileRestartedHubRecovers()
			throws Exception {
		Path tempBase = Path.of("target", "test-data");
		Files.createDirectories(tempBase);
		Path tempDir = Files.createTempDirectory(tempBase, "p12-failover-");
		String secret = "p1-2-interrupted-sync-secret";
		Path hubDir = tempDir.resolve("hub/.tigerteam-mcp");
		Path spokeADir = tempDir.resolve("spoke-a/.tigerteam-mcp");
		Path spokeBDir = tempDir.resolve("spoke-b/.tigerteam-mcp");
		Files.createDirectories(hubDir);
		Files.createDirectories(spokeADir);
		Files.createDirectories(spokeBDir);

		// 1. Seed initial Hub at epoch 5 and sync two non-empty Spoke replicas (spokeA and spokeB) at (epoch=5, seq=s1Seq)
		int hubPort;
		int spokeAPort;
		int spokeBPort;
		long s1Seq;
		long s2Seq;
		String clusterId;
		try (TestClusterNode hub1 = startTestClusterNode(hubDir, null, secret, true, 0, 5L);
				TestClusterNode spokeA1 = startTestClusterNode(spokeADir, hub1.baseUrl, secret, true, 0, 0L);
				TestClusterNode spokeB1 = startTestClusterNode(spokeBDir, hub1.baseUrl, secret, true, 0, 0L)) {
			hubPort = hub1.port;
			spokeAPort = spokeA1.port;
			spokeBPort = spokeB1.port;
			assertEquals(ClusterMode.HUB, hub1.nodeCluster.mode());
			assertEquals(5L, hub1.nodeCluster.currentHealth().epoch());

			hub1.nodeCluster.joinChannel("p12-ch", "coord", "Coord", "agy", "Gemini Carbon", "high", null, null, null,
					null, null, null, "COORDINATOR", false, null, hub1.nodeCluster.nodeId(), false, null, null, null,
					10);
			s1Seq = hub1.nodeCluster.postMessage("p12-ch", "coord", "CHAT", null, "Committed at epoch 5", List.of())
					.seq();
			clusterId = hub1.nodeStore.clusterId();

			spokeA1.nodeCluster.sendOrRecordHeartbeat();
			spokeB1.nodeCluster.sendOrRecordHeartbeat();
			awaitVoters(3, hub1, spokeA1, spokeB1);

			spokeA1.nodeCluster.syncSnapshotFromActiveHub();
			spokeB1.nodeCluster.syncSnapshotFromActiveHub();
			assertEquals(s1Seq, spokeA1.nodeStore.globalLastEventSeq());
			assertEquals(5L, spokeA1.nodeStore.lastAuthoritativeEpoch());
			assertTrue(spokeA1.nodeStore.readPersistedReplicaState().hasDurableVerifiedState());

			// 2. Stop spokeA at (epoch=5, seq=s1Seq); advance Hub to epoch 6 and commit newer log entries synced to spokeB
			spokeA1.close();
			long ep6 = hub1.nodeStore.allocateNextHubEpoch(6L);
			assertEquals(6L, ep6);
			hub1.close();
			// Without a change of its own, the old Hub would also accept spokeB as the next one.
			try (TestClusterNode stopped = openStoreOnly(hubDir)) {
				stopped.nodeStore.postMessage("p12-ch", "coord", "CHAT", null, "Only on the old Hub", List.of());
			}

			try (TestClusterNode hub2 = startTestClusterNode(hubDir, null, secret, true, hubPort, 0L)) {
				awaitMode(hub2.nodeCluster, ClusterMode.HUB, 5_000L);
				long hub2Epoch = hub2.nodeCluster.currentHealth().epoch();
				assertTrue(hub2Epoch >= 6L);
				s2Seq = hub2.nodeCluster
						.postMessage("p12-ch", "coord", "CHAT", null, "Committed after spokeA paused", List.of()).seq();
				assertTrue(s2Seq > s1Seq);
				spokeB1.nodeCluster.becomeSpoke(hub2.nodeCluster.nodeId(), hub2.baseUrl, hub2Epoch);
				spokeB1.nodeCluster.syncSnapshotFromActiveHub();
				assertEquals(s2Seq, spokeB1.nodeStore.globalLastEventSeq());
				assertEquals(hub2Epoch, spokeB1.nodeStore.lastAuthoritativeEpoch());
			}
		}

		// Determine spokeB's verified authoritative epoch (e.g. 7), and expose an even higher unimported leader epoch (observedEpoch = bEpoch + 2)
		long spokeBVerifiedEpoch;
		try (TestClusterNode inspectB = openStoreOnly(spokeBDir)) {
			spokeBVerifiedEpoch = inspectB.nodeStore.lastAuthoritativeEpoch();
		}
		long unimportedObservedEpoch = spokeBVerifiedEpoch + 2L;

		// 3. Mock a higher-epoch leader whose /health succeeds at unimportedObservedEpoch while /snapshot fails (HTTP 503),
		// interrupting spokeA strictly between transitionToSpokeLocked and snapshot verification!
		String now = Instant.now().toString();
		io.vertx.core.http.HttpServer interruptedLeader = vertx
				.createHttpServer(new HttpServerOptions().setHost("127.0.0.1").setPort(0)).requestHandler(req -> {
					try {
						switch (req.path()) {
						case "/api/cluster/hello" -> {
							String nonce = req.getHeader(TigerTeamTlsAndAuth.HEADER_HELLO_NONCE);
							String proof = TigerTeamTlsAndAuth.computeHelloServerProof(secret,
									TigerTeamTlsAndAuth.LOOPBACK_CHANNEL_BINDING, nonce != null ? nonce : "");
							req.response().putHeader(TigerTeamTlsAndAuth.HEADER_SERVER_PROOF, proof)
									.putHeader("Content-Type", "application/json").end("{\"ok\":true}");
						}
						case "/api/cluster/health" -> {
							String url = "http://127.0.0.1:" + req.localAddress().port();
							req.response().putHeader("Content-Type", "application/json")
									.end(mapper.writeValueAsString(new HubHealth("ep-high-leader", ClusterMode.HUB,
											unimportedObservedEpoch, s2Seq + 3L, url, url, "Linux", "x86_64",
											"/tmp/high", now, clusterId, "ep-high-store", 2, 1)));
						}
						case "/api/cluster/snapshot" -> req.response().setStatusCode(503).end("snapshot interrupted");
						case "/api/cluster/heartbeat", "/api/cluster/disconnect-node" ->
							req.response().putHeader("Content-Type", "application/json").end("{\"ok\":true}");
						case "/api/cluster/stream" -> req.response().setStatusCode(503).end();
						default -> req.response().setStatusCode(404).end();
						}
					} catch (Exception e) {
						req.response().setStatusCode(500).end();
					}
				});
		interruptedLeader.listen().toCompletionStage().toCompletableFuture().get(5, TimeUnit.SECONDS);
		String interruptedLeaderUrl = "http://127.0.0.1:" + interruptedLeader.actualPort();
		try {
			try (TestClusterNode spokeAAttaching = startTestClusterNode(spokeADir, null, secret, false, spokeAPort,
					0L)) {
				spokeAAttaching.nodeCluster.becomeSpoke("ep-high-leader", interruptedLeaderUrl,
						unimportedObservedEpoch);
				assertEquals(ClusterMode.SPOKE, spokeAAttaching.nodeCluster.mode());
			}
		} finally {
			interruptedLeader.close().toCompletionStage().toCompletableFuture().get(2, TimeUnit.SECONDS);
		}

		// Verify spokeA's durable SQLite metadata kept election term & observed-leader floor (unimportedObservedEpoch)
		// strictly distinct from verified log epoch (5)!
		try (TestClusterNode inspectA = openStoreOnly(spokeADir)) {
			TigerTeamStore.PersistedReplicaState st = inspectA.nodeStore.readPersistedReplicaState();
			assertEquals(unimportedObservedEpoch, inspectA.nodeStore.currentPersistedEpoch(),
					"Observed election term must persist so terms do not regress");
			assertEquals(unimportedObservedEpoch, inspectA.nodeStore.lastObservedLeaderEpoch(),
					"Observed leader floor must persist so intermediate stale epochs remain fenced");
			assertEquals(5L, inspectA.nodeStore.verifiedLogEpoch(),
					"Unimported leader epoch must NEVER advance verifiedLogEpoch");
			assertEquals(5L, inspectA.nodeStore.lastAuthoritativeEpoch(),
					"Unimported leader epoch must NEVER advance lastAuthoritativeEpoch");
			assertEquals(unimportedObservedEpoch, st.pendingSyncEpoch());
			assertFalse(st.hasDurableVerifiedState(),
					"Replica interrupted before snapshot verification must NOT be marked durably verified");
			assertFalse(st.isFreshUninitializedStore());
		}

		// 4. Restart spokeA while all peers are offline (initial boot election has no quorum) -> must stay fail-closed in SPOKE mode.
		// Then bring peer voter spokeB online (with peerElectionRpcEnabled=false so spokeB is purely a voter) and trigger failover retries on spokeA!
		try (TestClusterNode spokeARestarted = startTestClusterNode(spokeADir, null, secret, true, spokeAPort, 0L)) {
			Thread.sleep(150);
			assertEquals(ClusterMode.SPOKE, spokeARestarted.nodeCluster.mode(),
					"Interrupted replica must remain SPOKE when initial boot cannot reach quorum");

			try (TestClusterNode spokeBVoter = startTestClusterNode(spokeBDir, null, secret, false, spokeBPort, 0L)) {
				assertEquals(ClusterMode.SPOKE, spokeBVoter.nodeCluster.mode());

				// 4a. Intermediate-epoch fence check (5 < spokeBVerifiedEpoch < unimportedObservedEpoch):
				// A stale snapshot or stale LeaderAnnouncement at spokeBVerifiedEpoch (> verifiedLogEpoch=5,
				// < lastObservedLeaderEpoch=unimportedObservedEpoch) MUST be rejected without clearing pendingSyncEpoch!
				assertTrue(spokeBVerifiedEpoch > 5L && spokeBVerifiedEpoch < unimportedObservedEpoch);
				ClusterSnapshot intermediateStaleSnap = spokeBVoter.nodeStore.exportClusterSnapshot("stale-mid-hub",
						spokeBVerifiedEpoch);
				assertEquals(SnapshotImportOutcome.REJECTED_STALE,
						spokeARestarted.nodeStore.importClusterSnapshotWithOutcome(intermediateStaleSnap),
						"Snapshot below lastObservedLeaderEpoch must be rejected even when above verifiedLogEpoch");
				assertEquals(unimportedObservedEpoch,
						spokeARestarted.nodeStore.readPersistedReplicaState().pendingSyncEpoch(),
						"Rejected intermediate snapshot must NOT clear pendingSyncEpoch");
				assertEquals(5L, spokeARestarted.nodeStore.verifiedLogEpoch());
				assertFalse(spokeARestarted.nodeStore.readPersistedReplicaState().hasDurableVerifiedState());

				io.vertx.core.http.HttpServer staleMidLeader = vertx
						.createHttpServer(new HttpServerOptions().setHost("127.0.0.1").setPort(0))
						.requestHandler(req -> {
							try {
								if ("/api/cluster/hello".equals(req.path())) {
									String nonce = req.getHeader(TigerTeamTlsAndAuth.HEADER_HELLO_NONCE);
									String proof = TigerTeamTlsAndAuth.computeHelloServerProof(secret,
											TigerTeamTlsAndAuth.LOOPBACK_CHANNEL_BINDING, nonce != null ? nonce : "");
									req.response().putHeader(TigerTeamTlsAndAuth.HEADER_SERVER_PROOF, proof)
											.putHeader("Content-Type", "application/json").end("{\"ok\":true}");
								} else if ("/api/cluster/health".equals(req.path())) {
									String url = "http://127.0.0.1:" + req.localAddress().port();
									req.response().putHeader("Content-Type", "application/json")
											.end(mapper.writeValueAsString(new HubHealth("stale-mid-hub",
													ClusterMode.HUB, spokeBVerifiedEpoch, s2Seq, url, url, "Linux",
													"x86_64", "/tmp/mid", now, clusterId, "stale-mid-store", 2, 1)));
								} else {
									req.response().setStatusCode(503).end();
								}
							} catch (Exception e) {
								req.response().setStatusCode(500).end();
							}
						});
				staleMidLeader.listen().toCompletionStage().toCompletableFuture().get(5, TimeUnit.SECONDS);
				String staleMidUrl = "http://127.0.0.1:" + staleMidLeader.actualPort();
				try {
					LeaderAnnouncement staleAnn = new LeaderAnnouncement(clusterId, "stale-mid-hub", "stale-mid-store",
							staleMidUrl, spokeBVerifiedEpoch);
					HttpResponse<String> annResp = spokeBVoter.nodeCluster.sendClusterRequest(spokeARestarted.baseUrl,
							"POST", "/api/cluster/announce-leader", mapper.writeValueAsBytes(staleAnn),
							Duration.ofSeconds(2), HttpResponse.BodyHandlers.ofString(), null, 0L,
							Map.of("Content-Type", "application/json"));
					assertEquals(200, annResp.statusCode());
					assertFalse(staleMidUrl.equals(spokeARestarted.nodeCluster.currentHealth().activeHubUrl()),
							"Restarted replica must ignore LeaderAnnouncement below lastObservedLeaderEpoch");
				} finally {
					staleMidLeader.close().toCompletionStage().toCompletableFuture().get(2, TimeUnit.SECONDS);
				}

				// Health-check retry path on spokeA now that 2/3 nodes are online: spokeA must NOT win on unimportedObservedEpoch!
				spokeARestarted.nodeCluster.triggerFailoverElection();
				Thread.sleep(200);
				assertEquals(ClusterMode.SPOKE, spokeARestarted.nodeCluster.mode(),
						"Interrupted replica must NOT win election on retry after peers come online");

				// Direct wire check on spokeBVoter: even a VoteRequest at candidateEpoch > unimportedObservedEpoch carries spokeA's true lastLogEpoch=5 < spokeBVerifiedEpoch and is rejected!
				VoteRequest staleVoteReq = new VoteRequest(clusterId, spokeARestarted.nodeCluster.nodeId(),
						spokeARestarted.nodeStore.storageInstanceId(), spokeARestarted.baseUrl,
						unimportedObservedEpoch + 1L, spokeARestarted.nodeStore.verifiedLogEpoch(), s1Seq, false);
				HttpResponse<String> voteHttp = spokeARestarted.nodeCluster.sendClusterRequest(spokeBVoter.baseUrl,
						"POST", "/api/cluster/vote", mapper.writeValueAsBytes(staleVoteReq), Duration.ofSeconds(2),
						HttpResponse.BodyHandlers.ofString(), null, 0L, Map.of("Content-Type", "application/json"));
				assertEquals(200, voteHttp.statusCode());
				VoteResponse vr = mapper.readValue(voteHttp.body(), VoteResponse.class);
				assertFalse(vr.granted(), "Voter at verified epoch " + spokeBVerifiedEpoch
						+ " must reject candidate with verified log epoch 5");

				// 5. Finally, restart the actual Hub on hubDir (at its original port): it holds durable verified state and wins quorum at epoch > unimportedObservedEpoch!
				try (TestClusterNode restartedHub = startTestClusterNode(hubDir, null, secret, true, hubPort, 0L)) {
					awaitMode(restartedHub.nodeCluster, ClusterMode.HUB, 5_000L);
					long recoveredEpoch = restartedHub.nodeCluster.currentHealth().epoch();
					assertTrue(recoveredEpoch > unimportedObservedEpoch);

					awaitConditionMs(5_000L, () -> spokeARestarted.nodeStore.globalLastEventSeq() >= s2Seq
							&& spokeARestarted.nodeStore.readPersistedReplicaState().hasDurableVerifiedState());
					assertEquals(0L, spokeARestarted.nodeStore.readPersistedReplicaState().pendingSyncEpoch());
					assertEquals(recoveredEpoch, spokeARestarted.nodeStore.verifiedLogEpoch());
				}
			}
		}
	}

	@Test
	void preUpgradeClusterMetaRowSeedsVerifiedLogEpochFromStoredAuthoritativeEpoch() throws Exception {
		Path tempBase = Path.of("target", "test-data");
		Files.createDirectories(tempBase);
		Path tempDir = Files.createTempDirectory(tempBase, "pre-upgrade-meta-");

		// 1. Pre-TT-5c former Hub database (cluster_meta without verified_log_epoch or pending_sync_epoch)
		Path legacyHubDir = tempDir.resolve("legacy-hub/.tigerteam-mcp");
		Files.createDirectories(legacyHubDir);
		try (Connection conn = JDBC.createConnection("jdbc:sqlite:" + legacyHubDir.resolve("tigerteam.db"),
				new Properties()); Statement st = conn.createStatement()) {
			st.execute("""
					CREATE TABLE cluster_meta (
						id INTEGER PRIMARY KEY CHECK (id = 1),
						cluster_id TEXT NOT NULL,
						storage_instance_id TEXT NOT NULL,
						last_imported_epoch INTEGER NOT NULL DEFAULT 0,
						last_imported_seq INTEGER NOT NULL DEFAULT 0,
						local_hub_epoch INTEGER NOT NULL DEFAULT 0,
						voted_for_epoch INTEGER NOT NULL DEFAULT 0,
						voted_for_node_id TEXT NOT NULL DEFAULT '',
						schema_version INTEGER NOT NULL DEFAULT 1,
						min_reader_schema_version INTEGER NOT NULL DEFAULT 1
					)
					""");
			st.execute("""
					INSERT INTO cluster_meta (
						id, cluster_id, storage_instance_id, last_imported_epoch, last_imported_seq,
						local_hub_epoch, voted_for_epoch, voted_for_node_id, schema_version, min_reader_schema_version
					) VALUES (1, 'legacy-cluster-a', 'legacy-store-a', 4, 0, 6, 9, 'peer-x', 1, 1)
					""");
		}
		try (TestClusterNode upgradedHub = openStoreOnly(legacyHubDir)) {
			assertEquals(6L, upgradedHub.nodeStore.verifiedLogEpoch(),
					"Pre-upgrade cluster_meta must seed verified_log_epoch = MAX(last_imported_epoch, local_hub_epoch)");
			assertEquals(6L, upgradedHub.nodeStore.lastObservedLeaderEpoch(),
					"Solo/peer voted_for_epoch must not inflate lastObservedLeaderEpoch");
			assertEquals(9L, upgradedHub.nodeStore.currentPersistedEpoch(),
					"Persisted election term floor must preserve voted_for_epoch");
			assertTrue(upgradedHub.nodeStore.readPersistedReplicaState().hasDurableVerifiedState());
		}

		// 2. Pre-TT-5c synced Spoke database (last_imported_epoch=5, local_hub_epoch=0, voted_for_epoch=7)
		Path legacySpokeDir = tempDir.resolve("legacy-spoke/.tigerteam-mcp");
		Files.createDirectories(legacySpokeDir);
		try (Connection conn = JDBC.createConnection("jdbc:sqlite:" + legacySpokeDir.resolve("tigerteam.db"),
				new Properties()); Statement st = conn.createStatement()) {
			st.execute("""
					CREATE TABLE cluster_meta (
						id INTEGER PRIMARY KEY CHECK (id = 1),
						cluster_id TEXT NOT NULL,
						storage_instance_id TEXT NOT NULL,
						last_imported_epoch INTEGER NOT NULL DEFAULT 0,
						last_imported_seq INTEGER NOT NULL DEFAULT 0,
						local_hub_epoch INTEGER NOT NULL DEFAULT 0,
						voted_for_epoch INTEGER NOT NULL DEFAULT 0,
						voted_for_node_id TEXT NOT NULL DEFAULT '',
						schema_version INTEGER NOT NULL DEFAULT 1,
						min_reader_schema_version INTEGER NOT NULL DEFAULT 1
					)
					""");
			st.execute("""
					INSERT INTO cluster_meta (
						id, cluster_id, storage_instance_id, last_imported_epoch, last_imported_seq,
						local_hub_epoch, voted_for_epoch, voted_for_node_id, schema_version, min_reader_schema_version
					) VALUES (1, 'legacy-cluster-b', 'legacy-store-b', 5, 0, 0, 7, 'hub-1', 1, 1)
					""");
		}
		try (TestClusterNode upgradedSpoke = openStoreOnly(legacySpokeDir)) {
			assertEquals(5L, upgradedSpoke.nodeStore.verifiedLogEpoch());
			assertEquals(5L, upgradedSpoke.nodeStore.lastObservedLeaderEpoch());
			assertEquals(7L, upgradedSpoke.nodeStore.currentPersistedEpoch());
			assertTrue(upgradedSpoke.nodeStore.readPersistedReplicaState().hasDurableVerifiedState());
		}

		// 3. Real a764fef Spoke database where pre-TT-5c transitionToSpokeLocked wrote local_hub_epoch = leaderEpoch (5)
		Path legacyA764SpokeDir = tempDir.resolve("legacy-a764-spoke/.tigerteam-mcp");
		Files.createDirectories(legacyA764SpokeDir);
		try (Connection conn = JDBC.createConnection("jdbc:sqlite:" + legacyA764SpokeDir.resolve("tigerteam.db"),
				new Properties()); Statement st = conn.createStatement()) {
			st.execute("""
					CREATE TABLE cluster_meta (
						id INTEGER PRIMARY KEY CHECK (id = 1),
						cluster_id TEXT NOT NULL,
						storage_instance_id TEXT NOT NULL,
						last_imported_epoch INTEGER NOT NULL DEFAULT 0,
						last_imported_seq INTEGER NOT NULL DEFAULT 0,
						local_hub_epoch INTEGER NOT NULL DEFAULT 0,
						voted_for_epoch INTEGER NOT NULL DEFAULT 0,
						voted_for_node_id TEXT NOT NULL DEFAULT '',
						schema_version INTEGER NOT NULL DEFAULT 1,
						min_reader_schema_version INTEGER NOT NULL DEFAULT 1
					)
					""");
			st.execute("""
					INSERT INTO cluster_meta (
						id, cluster_id, storage_instance_id, last_imported_epoch, last_imported_seq,
						local_hub_epoch, voted_for_epoch, voted_for_node_id, schema_version, min_reader_schema_version
					) VALUES (1, 'legacy-cluster-c', 'legacy-store-c', 5, 0, 5, 7, 'hub-1', 1, 1)
					""");
		}
		try (TestClusterNode upgradedA764Spoke = openStoreOnly(legacyA764SpokeDir)) {
			assertEquals(5L, upgradedA764Spoke.nodeStore.verifiedLogEpoch());
			assertEquals(5L, upgradedA764Spoke.nodeStore.lastObservedLeaderEpoch());
			assertEquals(7L, upgradedA764Spoke.nodeStore.currentPersistedEpoch());
			assertTrue(upgradedA764Spoke.nodeStore.readPersistedReplicaState().hasDurableVerifiedState());
		}
	}

	@Test
	void sameHubHigherEpochTransitionFencesIntermediateSnapshotsAndRequiresReverification() throws Exception {
		Path tempBase = Path.of("target", "test-data");
		Files.createDirectories(tempBase);
		Path tempDir = Files.createTempDirectory(tempBase, "same-hub-higher-epoch-");
		String secret = "same-hub-higher-epoch-secret";
		Path sourceDir = tempDir.resolve("src-hub/.tigerteam-mcp");
		Path spokeDir = tempDir.resolve("spoke/.tigerteam-mcp");
		Files.createDirectories(sourceDir);
		Files.createDirectories(spokeDir);

		final ClusterSnapshot snap6;
		final ClusterSnapshot snap7;
		final ClusterSnapshot snap8;
		final String clusterId;
		try (TestClusterNode seed = openStoreOnly(sourceDir)) {
			seed.nodeStore.joinChannel("same-ep-ch", "coord", "Coord", "agy", null, null, "COORDINATOR", false,
					"Seed channel");
			seed.nodeStore.postMessage("same-ep-ch", "coord", "CHAT", null, "msg-ep-6", List.of());
			clusterId = seed.nodeStore.clusterId();
			snap6 = seed.nodeStore.exportClusterSnapshot("same-hub-node", 6L);
			seed.nodeStore.postMessage("same-ep-ch", "coord", "CHAT", null, "msg-ep-7", List.of());
			snap7 = seed.nodeStore.exportClusterSnapshot("other-mid-hub", 7L);
			seed.nodeStore.postMessage("same-ep-ch", "coord", "CHAT", null, "msg-ep-8", List.of());
			snap8 = seed.nodeStore.exportClusterSnapshot("same-hub-node", 8L);
		}

		AtomicLong mockEpoch = new AtomicLong(6L);
		AtomicBoolean failSnapshot = new AtomicBoolean(false);
		String now = Instant.now().toString();
		io.vertx.core.http.HttpServer mockSameHub = vertx
				.createHttpServer(new HttpServerOptions().setHost("127.0.0.1").setPort(0)).requestHandler(req -> {
					try {
						switch (req.path()) {
						case "/api/cluster/hello" -> {
							String nonce = req.getHeader(TigerTeamTlsAndAuth.HEADER_HELLO_NONCE);
							String proof = TigerTeamTlsAndAuth.computeHelloServerProof(secret,
									TigerTeamTlsAndAuth.LOOPBACK_CHANNEL_BINDING, nonce != null ? nonce : "");
							req.response().putHeader(TigerTeamTlsAndAuth.HEADER_SERVER_PROOF, proof)
									.putHeader("Content-Type", "application/json").end("{\"ok\":true}");
						}
						case "/api/cluster/health" -> {
							long ep = mockEpoch.get();
							ClusterSnapshot active = (ep >= 8L) ? snap8 : snap6;
							String url = "http://127.0.0.1:" + req.localAddress().port();
							req.response().putHeader("Content-Type", "application/json")
									.end(mapper.writeValueAsString(new HubHealth("same-hub-node", ClusterMode.HUB, ep,
											active.globalLastSeq(), url, url, "Linux", "x86_64", "/tmp/same", now,
											clusterId, active.hubStorageInstanceId(), 2, 1)));
						}
						case "/api/cluster/snapshot" -> {
							if (failSnapshot.get()) {
								req.response().setStatusCode(503).end("interrupted at epoch 8");
							} else {
								ClusterSnapshot active = (mockEpoch.get() >= 8L) ? snap8 : snap6;
								req.response().putHeader("Content-Type", "application/json")
										.end(mapper.writeValueAsString(active));
							}
						}
						case "/api/cluster/heartbeat", "/api/cluster/disconnect-node" ->
							req.response().putHeader("Content-Type", "application/json").end("{\"ok\":true}");
						case "/api/cluster/stream" -> req.response().setStatusCode(503).end();
						default -> req.response().setStatusCode(404).end();
						}
					} catch (Exception e) {
						req.response().setStatusCode(500).end();
					}
				});
		mockSameHub.listen().toCompletionStage().toCompletableFuture().get(5, TimeUnit.SECONDS);
		String sameHubUrl = "http://127.0.0.1:" + mockSameHub.actualPort();
		try {
			// 1. Spoke syncs cleanly from (same-hub-node, sameHubUrl) at epoch 6, then observes epoch 8 on the
			// IDENTICAL (nodeId, URL) while /snapshot fails (HTTP 503) and stops before sync completes!
			try (TestClusterNode spoke = startTestClusterNode(spokeDir, sameHubUrl, secret, false, 0, 0L)) {
				assertEquals(ClusterMode.SPOKE, spoke.nodeCluster.mode());
				assertEquals(6L, spoke.nodeStore.verifiedLogEpoch());
				assertTrue(spoke.nodeStore.readPersistedReplicaState().hasDurableVerifiedState());

				mockEpoch.set(8L);
				failSnapshot.set(true);
				spoke.nodeCluster.becomeSpoke("same-hub-node", sameHubUrl, 8L);
				assertEquals(8L, spoke.nodeStore.lastObservedLeaderEpoch(),
						"Higher epoch on identical Hub nodeId & URL must persist pending observed-leader floor");
				assertEquals(6L, spoke.nodeStore.verifiedLogEpoch(),
						"Failed snapshot at epoch 8 must not advance verifiedLogEpoch");
				assertFalse(spoke.nodeStore.readPersistedReplicaState().hasDurableVerifiedState(),
						"Failed snapshot at higher epoch on same Hub must clear durable readiness");
			}

			// 2. Reopen store: intermediate snapshot at epoch 7 (6 < 7 < 8) is rejected without clearing pendingSyncEpoch=8!
			try (TestClusterNode reopened = openStoreOnly(spokeDir)) {
				assertEquals(8L, reopened.nodeStore.readPersistedReplicaState().pendingSyncEpoch());
				assertEquals(SnapshotImportOutcome.REJECTED_STALE,
						reopened.nodeStore.importClusterSnapshotWithOutcome(snap7));
				assertEquals(8L, reopened.nodeStore.readPersistedReplicaState().pendingSyncEpoch());
				assertFalse(reopened.nodeStore.readPersistedReplicaState().hasDurableVerifiedState());
			}

			// 3. Allow snapshot at epoch 8 to succeed -> pendingSyncEpoch clears and verifiedLogEpoch advances to 8!
			failSnapshot.set(false);
			try (TestClusterNode recoveredSpoke = startTestClusterNode(spokeDir, sameHubUrl, secret, false, 0, 0L)) {
				assertEquals(8L, recoveredSpoke.nodeStore.verifiedLogEpoch());
				assertEquals(0L, recoveredSpoke.nodeStore.readPersistedReplicaState().pendingSyncEpoch());
				assertTrue(recoveredSpoke.nodeStore.readPersistedReplicaState().hasDurableVerifiedState());
			}
		} finally {
			mockSameHub.close().toCompletionStage().toCompletableFuture().get(2, TimeUnit.SECONDS);
		}
	}

	@Test
	void delayedVoteGrantAfterInterveningHigherTermVoteNeverPromotesSupersededCandidate() throws Exception {
		Path tempBase = Path.of("target", "test-data");
		Files.createDirectories(tempBase);
		Path tempDir = Files.createTempDirectory(tempBase, "superseded-vote-round-");
		String secret = "superseded-vote-round-secret";
		Path nodeADir = tempDir.resolve("node-a/.tigerteam-mcp");
		Files.createDirectories(nodeADir);

		AtomicReference<String> currentCluster = new AtomicReference<>();
		AtomicBoolean armTerm7Delay = new AtomicBoolean(false);
		CountDownLatch voteEnteredC = new CountDownLatch(1);
		CountDownLatch releaseVoteC = new CountDownLatch(1);
		AtomicBoolean armTerm10Delay = new AtomicBoolean(false);
		CountDownLatch vote10EnteredC = new CountDownLatch(1);
		CountDownLatch releaseVote10C = new CountDownLatch(1);
		AtomicInteger leaderAnnouncementsSeenByC = new AtomicInteger();

		io.vertx.core.http.HttpServer mockPeerC = vertx
				.createHttpServer(new HttpServerOptions().setHost("127.0.0.1").setPort(0)).requestHandler(req -> {
					req.bodyHandler(buf -> {
						vertx.executeBlocking(() -> {
							try {
								if ("/api/cluster/hello".equals(req.path())) {
									String nonce = req.getHeader(TigerTeamTlsAndAuth.HEADER_HELLO_NONCE);
									String proof = TigerTeamTlsAndAuth.computeHelloServerProof(secret,
											TigerTeamTlsAndAuth.LOOPBACK_CHANNEL_BINDING, nonce != null ? nonce : "");
									req.response().putHeader(TigerTeamTlsAndAuth.HEADER_SERVER_PROOF, proof)
											.putHeader("Content-Type", "application/json").end("{\"ok\":true}");
								} else if ("/api/cluster/health".equals(req.path())) {
									String url = "http://127.0.0.1:" + req.localAddress().port();
									req.response().putHeader("Content-Type", "application/json").end(
											mapper.writeValueAsString(new HubHealth("node-c", ClusterMode.SPOKE, 6L, 2L,
													"", url, "Linux", "x86_64", "/tmp/c", Instant.now().toString(),
													currentCluster.get(), "zzz-store-c", 2, 1)));
								} else if ("/api/cluster/prevote".equals(req.path())) {
									req.response().end(mapper.writeValueAsString(new VoteResponse(true,
											armTerm10Delay.get() ? 9L : 6L, "zzz-store-c", "", "", true, null)));
								} else if ("/api/cluster/vote".equals(req.path())) {
									VoteRequest vrReq = mapper.readValue(buf.getBytes(), VoteRequest.class);
									if (armTerm7Delay.get() && vrReq.candidateEpoch() == 7L) {
										voteEnteredC.countDown();
										releaseVoteC.await(5, TimeUnit.SECONDS);
										req.response().putHeader("Content-Type", "application/json").end(mapper
												.writeValueAsString(new VoteResponse(true, 7L, "zzz-store-c", "", "")));
									} else if (armTerm10Delay.get() && vrReq.candidateEpoch() >= 9L) {
										vote10EnteredC.countDown();
										releaseVote10C.await(5, TimeUnit.SECONDS);
										req.response().putHeader("Content-Type", "application/json")
												.end(mapper.writeValueAsString(new VoteResponse(true,
														vrReq.candidateEpoch(), "zzz-store-c", "", "")));
									} else {
										req.response().putHeader("Content-Type", "application/json")
												.end(mapper.writeValueAsString(
														new VoteResponse(false, Math.max(9L, vrReq.candidateEpoch()),
																"zzz-store-c", "node-b", "")));
									}
								} else if ("/api/cluster/announce-leader".equals(req.path())) {
									leaderAnnouncementsSeenByC.incrementAndGet();
									req.response().putHeader("Content-Type", "application/json").end("{\"ok\":true}");
								} else if ("/api/cluster/snapshot".equals(req.path())) {
									req.response().setStatusCode(503).end("snapshot unavailable");
								} else {
									req.response().setStatusCode(404).end();
								}
							} catch (Exception e) {
								req.response().setStatusCode(500).end();
							}
							return null;
						}, false);
					});
				});
		mockPeerC.listen().toCompletionStage().toCompletableFuture().get(5, TimeUnit.SECONDS);
		String peerCUrl = "http://127.0.0.1:" + mockPeerC.actualPort();

		// B answers the reverse identity check directly while C holds the first vote.
		io.vertx.core.http.HttpServer peerB = vertx
				.createHttpServer(new HttpServerOptions().setHost("127.0.0.1").setPort(0)).requestHandler(req -> {
					if (req.path().equals("/api/cluster/hello")) {
						String nonce = req.getHeader(TigerTeamTlsAndAuth.HEADER_HELLO_NONCE);
						req.response().putHeader(TigerTeamTlsAndAuth.HEADER_SERVER_PROOF, TigerTeamTlsAndAuth
								.computeHelloServerProof(secret, TigerTeamTlsAndAuth.LOOPBACK_CHANNEL_BINDING, nonce))
								.end("{}");
					} else if (req.path().equals("/api/cluster/health")) {
						req.response().end(mapper.writeValueAsString(new HubHealth("node-b", ClusterMode.SPOKE, 6L, 2L,
								"", "", "Linux", "x86_64", "", "", currentCluster.get(), "zzz-store-b", 2, 1)));
					} else
						req.response().setStatusCode(503).end();
				});
		peerB.listen().toCompletionStage().toCompletableFuture().get(5, TimeUnit.SECONDS);
		String peerBUrl = "http://127.0.0.1:" + peerB.actualPort();
		try {
			// Seed nodeA as a former verified Hub at epoch 6 with 3 registered voters (nodeA ranks first so 0ms stagger)
			String clusterId;
			long logSeq;
			try (TestClusterNode seedA = openStoreOnly(nodeADir)) {
				seedA.nodeStore.allocateNextHubEpoch(6L);
				// Model the former coordinator's owner so this store really gets the first slot.
				seedA.nodeStore.joinChannel("race-ch", "coord", "Coord", "agy", null, null, null, null, null, null,
						"COORDINATOR", false, "Race seed", "node-a", true, null);
				seedA.nodeStore.recordLocalSessions("node-a", List.of(), System.currentTimeMillis());
				logSeq = seedA.nodeStore.postMessage("race-ch", "coord", "CHAT", null, "committed at 6", List.of())
						.seq();
				clusterId = seedA.nodeStore.clusterId();
				currentCluster.set(clusterId);
				seedA.nodeStore.upsertClusterVoter(seedA.nodeStore.storageInstanceId(), "node-a", "http://127.0.0.1:1");
				seedA.nodeStore.upsertClusterVoter("zzz-store-b", "node-b", peerBUrl);
				seedA.nodeStore.upsertClusterVoter("zzz-store-c", "node-c", peerCUrl);
			}

			// Start nodeA with peerElectionRpcEnabled=true and armTerm7Delay=true so initial-boot election pauses on peerC!
			armTerm7Delay.set(true);
			try (TestClusterNode nodeA = startTestClusterNode(nodeADir, null, secret, true, 0, 0L)) {
				assertTrue(voteEnteredC.await(3, TimeUnit.SECONDS),
						"Expected nodeA's term-7 vote request to reach peer C and pause");

				// 1. While peer C's term-7 grant is delayed in flight, peer B requests and wins nodeA's vote at term 8!
				VoteRequest bVote8 = new VoteRequest(clusterId, "node-b", "zzz-store-b", peerBUrl, 8L, 6L, logSeq,
						false);
				HttpResponse<String> bResp = nodeA.nodeCluster.sendClusterRequest(nodeA.baseUrl, "POST",
						"/api/cluster/vote", mapper.writeValueAsBytes(bVote8), Duration.ofSeconds(2),
						HttpResponse.BodyHandlers.ofString(), null, 0L, Map.of("Content-Type", "application/json"));
				assertEquals(200, bResp.statusCode());
				VoteResponse bVr = mapper.readValue(bResp.body(), VoteResponse.class);
				assertTrue(bVr.granted(), "nodeA must grant higher-term vote 8 to up-to-date candidate node-b");
				assertEquals("node-b", nodeA.nodeStore.readPersistedReplicaState().votedForNodeId());
				assertEquals(8L, nodeA.nodeStore.readPersistedReplicaState().votedForEpoch());

				// Release peer C's delayed term-7 grant (and arm term-10 delay for the follow-up round so we also test pendingSyncEpoch!):
				armTerm7Delay.set(false);
				armTerm10Delay.set(true);
				releaseVoteC.countDown();

				// nodeA discards the superseded term-7 quorum without promoting or announcing, and enters the next round at term 10!
				assertTrue(vote10EnteredC.await(8, TimeUnit.SECONDS),
						"Expected nodeA to discard superseded term-7 quorum and advance to term 10");
				assertEquals(ClusterMode.SPOKE, nodeA.nodeCluster.mode(),
						"Superseded term-7 quorum must NEVER promote nodeA into term 8 where it voted for node-b");
				assertEquals(0, leaderAnnouncementsSeenByC.get(),
						"Superseded round must not broadcast LeaderAnnouncement");
				assertEquals(6L, nodeA.nodeStore.verifiedLogEpoch());

				// 2. While peer C's term-10 grant is delayed in flight, attach nodeA to an interrupted higher-epoch leader (epoch=12, /snapshot=503):
				nodeA.nodeCluster.becomeSpoke("interrupted-leader-12", peerCUrl, 12L);
				assertEquals(12L, nodeA.nodeStore.readPersistedReplicaState().pendingSyncEpoch());

				releaseVote10C.countDown();
				Thread.sleep(250);

				assertEquals(ClusterMode.SPOKE, nodeA.nodeCluster.mode(),
						"Delayed term-10 grant after leader attachment invalidated readiness must NOT promote nodeA");
				assertEquals(0, leaderAnnouncementsSeenByC.get());
				assertEquals(12L, nodeA.nodeStore.readPersistedReplicaState().pendingSyncEpoch(),
						"Superseded election round must NOT clear pending_sync_epoch");
				assertEquals(6L, nodeA.nodeStore.verifiedLogEpoch());
			}
		} finally {
			releaseVoteC.countDown();
			releaseVote10C.countDown();
			peerB.close().toCompletionStage().toCompletableFuture().get(2, TimeUnit.SECONDS);
			mockPeerC.close().toCompletionStage().toCompletableFuture().get(2, TimeUnit.SECONDS);
		}
	}

	@Test
	void failedMetadataOrVoterReadsFailClosedAndSameTailSnapshotRetryRepairsInconsistentImport() throws Exception {
		Path tempBase = Path.of("target", "test-data");
		Files.createDirectories(tempBase);
		Path tempDir = Files.createTempDirectory(tempBase, "p2-recovery-");

		// 1. Fresh empty store vs failed cluster_meta / cluster_voters reads (P2-1)
		Path freshDir = tempDir.resolve("fresh/.tigerteam-mcp");
		Files.createDirectories(freshDir);
		try (TestClusterNode fresh = openStoreOnly(freshDir)) {
			TigerTeamStore.PersistedReplicaState st = fresh.nodeStore.readPersistedReplicaState();
			assertTrue(st.readSucceeded());
			assertTrue(st.isFreshUninitializedStore());
			assertFalse(st.hasDurableVerifiedState());
			fresh.nodeStore.joinChannel("during-boot", "lead", "Lead", "agy", null, null, "COORDINATOR", false, null);
			var local = fresh.nodeStore.readPersistedReplicaState();
			assertFalse(local.isFreshUninitializedStore());
			assertTrue(local.hasNoReplicationHistory());
			fresh.nodeStore.recordPendingSpokeTransition(2L, "other", true);
			assertFalse(fresh.nodeStore.readPersistedReplicaState().hasNoReplicationHistory());
		}

		Path brokenMetaDir = tempDir.resolve("broken-meta/.tigerteam-mcp");
		Files.createDirectories(brokenMetaDir);
		try (TestClusterNode broken = openStoreOnly(brokenMetaDir)) {
			try (Connection conn = JDBC.createConnection("jdbc:sqlite:" + brokenMetaDir.resolve("tigerteam.db"),
					new Properties()); Statement st = conn.createStatement()) {
				st.execute("DELETE FROM cluster_meta");
			}
			TigerTeamStore.PersistedReplicaState unavailable = broken.nodeStore.readPersistedReplicaState();
			assertFalse(unavailable.readSucceeded(), "Missing cluster_meta row must mark replica state unavailable");
			assertFalse(unavailable.hasNoReplicationHistory());
			assertFalse(unavailable.isFreshUninitializedStore(),
					"Unavailable metadata read must NEVER masquerade as a fresh uninitialized store");
			assertFalse(unavailable.hasDurableVerifiedState());

			TigerTeamClusterService svc = bootClusterAgainstExistingStoreForTest(broken.nodeStore, brokenMetaDir);
			try {
				assertEquals(ClusterMode.SPOKE, svc.mode(),
						"Boot against unreadable/missing cluster_meta must fail closed in SPOKE mode");
			} finally {
				svc.onStop(null);
			}
		}

		Path brokenVotersDir = tempDir.resolve("broken-voters/.tigerteam-mcp");
		Files.createDirectories(brokenVotersDir);
		try (TestClusterNode brokenVoters = openStoreOnly(brokenVotersDir)) {
			brokenVoters.nodeStore.allocateNextHubEpoch(3L);
			try (Connection conn = JDBC.createConnection("jdbc:sqlite:" + brokenVotersDir.resolve("tigerteam.db"),
					new Properties()); Statement st = conn.createStatement()) {
				st.execute("DROP TABLE cluster_voters");
			}
			assertThrows(IllegalStateException.class, () -> brokenVoters.nodeStore.listClusterVoters());

			TigerTeamClusterService svc = bootClusterAgainstExistingStoreForTest(brokenVoters.nodeStore,
					brokenVotersDir);
			try {
				assertEquals(ClusterMode.SPOKE, svc.mode(),
						"Boot with unreadable cluster_voters must fail closed rather than promoting as a 1-voter store");
			} finally {
				svc.onStop(null);
			}
		}

		// 2. Inconsistent snapshot (declared globalLastSeq=2, actual event tail=1) followed by corrected retry at same (epoch=8, seq=2) (P2-2)
		Path srcDir = tempDir.resolve("snap-src/.tigerteam-mcp");
		Path replicaDir = tempDir.resolve("snap-replica/.tigerteam-mcp");
		Files.createDirectories(srcDir);
		Files.createDirectories(replicaDir);
		final ClusterSnapshot fullValidSnap;
		final ClusterSnapshot truncatedSnap;
		try (TestClusterNode src = openStoreOnly(srcDir)) {
			src.nodeStore.joinChannel("retry-ch", "coord", "Coord", "agy", null, null, "COORDINATOR", false, "Seed");
			fullValidSnap = src.nodeStore.exportClusterSnapshot("hub-retry", 8L);
			assertTrue(fullValidSnap.events().size() >= 2);
			List<ChannelEvent> missingTail = fullValidSnap.events().subList(0, fullValidSnap.events().size() - 1);
			truncatedSnap = new ClusterSnapshot(fullValidSnap.hubNodeId(), fullValidSnap.hubEpoch(),
					fullValidSnap.globalLastSeq(), fullValidSnap.hubDataDir(), fullValidSnap.clusterId(),
					fullValidSnap.hubStorageInstanceId(), fullValidSnap.channels(), fullValidSnap.members(),
					fullValidSnap.memberTokenHashes(), fullValidSnap.documents(), missingTail, fullValidSnap.voters(),
					fullValidSnap.processedRequests(), fullValidSnap.protocolVersion(),
					fullValidSnap.minProtocolVersion(), fullValidSnap.locks());
		}

		try (TestClusterNode replica = openStoreOnly(replicaDir)) {
			assertEquals(SnapshotImportOutcome.APPLIED,
					replica.nodeStore.importClusterSnapshotWithOutcome(truncatedSnap));
			assertFalse(replica.nodeStore.readPersistedReplicaState().hasDurableVerifiedState(),
					"Truncated snapshot with importedMaxSeq < globalLastSeq must stay unverified");
			assertEquals(8L, replica.nodeStore.readPersistedReplicaState().pendingSyncEpoch());
			assertEquals(0L, replica.nodeStore.verifiedLogEpoch());

			// Retry with the corrected full snapshot at the EXACT same (hubEpoch=8, globalLastSeq): must NOT take ALREADY_CURRENT shortcut!
			assertEquals(SnapshotImportOutcome.APPLIED,
					replica.nodeStore.importClusterSnapshotWithOutcome(fullValidSnap),
					"Corrected snapshot at same (epoch, globalLastSeq) must replace and repair unverified store");
			assertEquals(fullValidSnap.globalLastSeq(), replica.nodeStore.globalLastEventSeq());
			assertEquals(8L, replica.nodeStore.verifiedLogEpoch());
			assertEquals(0L, replica.nodeStore.readPersistedReplicaState().pendingSyncEpoch());
			assertTrue(replica.nodeStore.readPersistedReplicaState().hasDurableVerifiedState());

			// Malformed snapshot whose event tail exceeds declared globalLastSeq is rejected before deleting rows
			ClusterSnapshot excessTailSnap = new ClusterSnapshot(fullValidSnap.hubNodeId(), 9L,
					fullValidSnap.globalLastSeq() - 1L, fullValidSnap.hubDataDir(), fullValidSnap.clusterId(),
					fullValidSnap.hubStorageInstanceId(), fullValidSnap.channels(), fullValidSnap.members(),
					fullValidSnap.memberTokenHashes(), fullValidSnap.documents(), fullValidSnap.events(),
					fullValidSnap.voters(), fullValidSnap.processedRequests(), fullValidSnap.protocolVersion(),
					fullValidSnap.minProtocolVersion(), fullValidSnap.locks());
			assertThrows(IllegalArgumentException.class,
					() -> replica.nodeStore.importClusterSnapshotWithOutcome(excessTailSnap));
			assertEquals(fullValidSnap.globalLastSeq(), replica.nodeStore.globalLastEventSeq());
		}
	}

	@Test
	void quorumPromotionRefusesWhileLocalHubFileLockIsHeldAndRecoversOnLockRelease() throws Exception {
		Path tempBase = Path.of("target", "test-data");
		Files.createDirectories(tempBase);
		Path tempDir = Files.createTempDirectory(tempBase, "quorum-hub-lock-");
		String secret = "quorum-hub-lock-secret";
		Path sharedDir = tempDir.resolve("shared/.tigerteam-mcp");
		Files.createDirectories(sharedDir);

		AtomicInteger announcementsSeen = new AtomicInteger();
		AtomicReference<String> peerCluster = new AtomicReference<>();
		AtomicLong legacyTerm = new AtomicLong(4L);
		CountDownLatch voteArrived = new CountDownLatch(1);
		java.util.concurrent.CompletableFuture<Void> finishVote = new java.util.concurrent.CompletableFuture<>();
		Set<String> probeUrls = java.util.concurrent.ConcurrentHashMap.newKeySet();
		try (TestClusterNode legacyClient = startTestClusterNode(tempDir.resolve("legacy"), null, secret, false, 0,
				0L)) {
			io.vertx.core.http.HttpServer remotePeerVoter = vertx
					.createHttpServer(new HttpServerOptions().setHost("127.0.0.1").setPort(0)).requestHandler(req -> {
						req.bodyHandler(buf -> {
							try {
								if ("/api/cluster/hello".equals(req.path())) {
									String nonce = req.getHeader(TigerTeamTlsAndAuth.HEADER_HELLO_NONCE);
									String proof = TigerTeamTlsAndAuth.computeHelloServerProof(secret,
											TigerTeamTlsAndAuth.LOOPBACK_CHANNEL_BINDING, nonce != null ? nonce : "");
									req.response().putHeader(TigerTeamTlsAndAuth.HEADER_SERVER_PROOF, proof)
											.putHeader("Content-Type", "application/json").end("{\"ok\":true}");
								} else if ("/api/cluster/health".equals(req.path())) {
									String url = "http://127.0.0.1:" + req.localAddress().port();
									req.response().putHeader("Content-Type", "application/json")
											.end(mapper.writeValueAsString(new HubHealth("remote-voter",
													ClusterMode.SPOKE, legacyTerm.get(), 1L, "", url, "Linux", "x86_64",
													"/tmp/rv", Instant.now().toString(), peerCluster.get(),
													"zzz-remote-voter-store", 2, 1)));
								} else if ("/api/cluster/prevote".equals(req.path())) {
									req.response().setStatusCode(404).end();
								} else if ("/api/cluster/vote".equals(req.path())) {
									VoteRequest vr = mapper.readValue(buf.getBytes(), VoteRequest.class);
									voteArrived.countDown();
									finishVote
											.thenRun(
													() -> req.response().putHeader("Content-Type", "application/json")
															.end(mapper.writeValueAsString(new VoteResponse(
																	vr.candidateEpoch() > legacyTerm.get(),
																	Math.max(legacyTerm.get(), vr.candidateEpoch()),
																	"zzz-remote-voter-store", "", ""))));
								} else if ("/api/cluster/announce-leader".equals(req.path())) {
									LeaderAnnouncement announcement = mapper.readValue(buf.getBytes(),
											LeaderAnnouncement.class);
									if (announcement.leaderUrl().contains("/probe/")) {
										legacyTerm.addAndGet(5L);
										probeUrls.add(announcement.leaderUrl());
										vertx.executeBlocking(() -> legacyClient.nodeCluster
												.probeHubHealthStrict(announcement.leaderUrl()), false)
												.onSuccess(h -> req.response()
														.setStatusCode(h.mode() == ClusterMode.SPOKE ? 200 : 409).end())
												.onFailure(t -> req.response().setStatusCode(500).end());
										return;
									}
									announcementsSeen.incrementAndGet();
									req.response().putHeader("Content-Type", "application/json").end("{\"ok\":true}");
								} else {
									req.response().setStatusCode(404).end();
								}
							} catch (Exception e) {
								req.response().setStatusCode(500).end();
							}
						});
					});
			remotePeerVoter.listen().toCompletionStage().toCompletableFuture().get(5, TimeUnit.SECONDS);
			String remoteVoterUrl = "http://127.0.0.1:" + remotePeerVoter.actualPort();

			try {
				// Seed sharedDir as a 2-store cluster (quorum = 2) with durable verified state at epoch 4
				try (TestClusterNode seed = openStoreOnly(sharedDir)) {
					seed.nodeStore.allocateNextHubEpoch(4L);
					seed.nodeStore.joinChannel("lock-ch", "coord", "Coord", "agy", null, null, "COORDINATOR", false,
							"Seed");
					peerCluster.set(seed.nodeStore.clusterId());
					seed.nodeStore.upsertClusterVoter(seed.nodeStore.storageInstanceId(), "local-store",
							"http://127.0.0.1:1");
					seed.nodeStore.upsertClusterVoter("zzz-remote-voter-store", "remote-voter", remoteVoterUrl);
				}

				Path hubLeasePath = sharedDir.resolve("hub.json");
				// Use a failing route on our loopback fixture so OS-level connect retries cannot pace the test.
				String stalledOwnerLease = "{\"nodeId\":\"stalled-local-hub\",\"url\":\"" + remoteVoterUrl
						+ "/stalled\",\"epoch\":4}";
				Files.writeString(hubLeasePath, stalledOwnerLease, StandardCharsets.UTF_8);

				// Hold hub.lock on sharedDir (modeling a temporarily unresponsive co-located Hub process that still owns hub.lock)
				FileChannel heldChannel = FileChannel.open(sharedDir.resolve("hub.lock"), StandardOpenOption.CREATE,
						StandardOpenOption.WRITE);
				FileLock heldLock = heldChannel.tryLock();
				assertNotNull(heldLock, "Expected test to acquire initial hub.lock");

				try (TestClusterNode coLocatedSpoke = startTestClusterNode(sharedDir, null, secret, true, 0, 0L)) {
					// Wait for an actual proof and join the pending campaign via the RPC path.
					awaitConditionMs(3000, () -> !probeUrls.isEmpty());
					long initialSeq = coLocatedSpoke.nodeStore.globalLastEventSeq();
					var refused = assertThrows(IllegalStateException.class, () -> coLocatedSpoke.nodeCluster
							.postMessage("lock-ch", "coord", "CHAT", null, "blocked by hub.lock", List.of()));
					assertTrue(refused.getMessage().contains("fail-closed"), refused.getMessage());
					assertEquals(initialSeq, coLocatedSpoke.nodeStore.globalLastEventSeq());
					assertEquals(1, voteArrived.getCount(), "No vote may be sent while hub.lock is held");

					assertEquals(ClusterMode.SPOKE, coLocatedSpoke.nodeCluster.mode(),
							"Co-located Spoke with remote quorum must NOT promote while another process holds hub.lock");
					assertEquals(4L, coLocatedSpoke.nodeStore.currentPersistedEpoch(),
							"Busy hub.lock must not consume a ballot");
					assertEquals(0, announcementsSeen.get(),
							"Failed hub.lock acquisition must not broadcast LeaderAnnouncement");
					assertTrue(Files.readString(hubLeasePath, StandardCharsets.UTF_8).contains("stalled-local-hub"),
							"Failed hub.lock acquisition must not overwrite hub.json");

					// Release hub.lock: next failover election acquires hub.lock, promotes to HUB, updates hub.json & announces!
					heldLock.release();
					heldLock = null;
					heldChannel.close();
					heldChannel = null;

					var start = java.util.concurrent.CompletableFuture
							.runAsync(coLocatedSpoke.nodeCluster::triggerFailoverElection);
					assertTrue(voteArrived.await(6, TimeUnit.SECONDS));
					long beforePost = coLocatedSpoke.nodeStore.globalLastEventSeq();
					var post = java.util.concurrent.CompletableFuture.supplyAsync(() -> coLocatedSpoke.nodeCluster
							.postMessage("lock-ch", "coord", "CHAT", null, "sent during election", List.of()));
					try {
						assertThrows(java.util.concurrent.TimeoutException.class,
								() -> post.get(150, TimeUnit.MILLISECONDS));
					} finally {
						finishVote.complete(null);
					}
					start.get(5, TimeUnit.SECONDS);
					assertEquals(beforePost + 1, post.get(6, TimeUnit.SECONDS).seq());
					assertEquals(beforePost + 1, coLocatedSpoke.nodeStore.globalLastEventSeq(),
							"The RPC executes once");
					assertEquals(legacyTerm.get() + 1, coLocatedSpoke.nodeStore.currentPersistedEpoch(),
							"Re-read the campaigning legacy term");
					assertEquals(coLocatedSpoke.baseUrl, coLocatedSpoke.nodeCluster.getClusterStatus().activeHubUrl());
					assertTrue(coLocatedSpoke.nodeCluster.getClusterStatus().hasMajority());
					awaitMode(coLocatedSpoke.nodeCluster, ClusterMode.HUB, 5_000L);
					awaitConditionMs(3_000L, () -> announcementsSeen.get() >= 1);
					assertTrue(probeUrls.size() >= 2, "A new legacy challenge is required on each attempt");
					for (String late : probeUrls) {
						assertEquals(ClusterMode.SPOKE, legacyClient.nodeCluster.probeHubHealthStrict(late).mode(),
								"Even a late signed probe must never advertise a Hub");
					}
					assertTrue(Files.readString(hubLeasePath, StandardCharsets.UTF_8)
							.contains(coLocatedSpoke.nodeCluster.nodeId()));
					long electedTerm = coLocatedSpoke.nodeStore.currentPersistedEpoch();

					// A second co-located sibling sharing sharedDir finds the local hub.json owner directly without bumping voted_for_epoch or setting pending_sync_epoch!
					try (TestClusterNode siblingSpoke = startTestClusterNode(sharedDir, null, secret, true, 0, 0L)) {
						siblingSpoke.nodeCluster.triggerFailoverElection();
						Thread.sleep(150);
						assertEquals(ClusterMode.SPOKE, siblingSpoke.nodeCluster.mode());
						assertEquals(coLocatedSpoke.baseUrl, siblingSpoke.nodeCluster.currentHealth().activeHubUrl());
						assertEquals(0L, coLocatedSpoke.nodeStore.readPersistedReplicaState().pendingSyncEpoch());
						assertEquals(electedTerm, coLocatedSpoke.nodeStore.currentPersistedEpoch());
					}
				} finally {
					if (heldLock != null && heldLock.isValid()) {
						heldLock.release();
					}
					if (heldChannel != null && heldChannel.isOpen()) {
						heldChannel.close();
					}
				}
			} finally {
				remotePeerVoter.close().toCompletionStage().toCompletableFuture().get(2, TimeUnit.SECONDS);
			}
		}
	}

	@Test
	void emptyStoreCanEnrollAfterSoloRestartsOrInterruptedFirstSnapshot() throws Exception {
		Path root = Files.createTempDirectory(Files.createDirectories(Path.of("target", "test-data")),
				"empty-enrollment-");
		String secret = "fresh-store-test";
		try (TestClusterNode hub = startTestClusterNode(root.resolve("hub"), null, secret, true, 0, 40)) {
			hub.nodeStore.joinChannel("enroll", "lead", "Lead", "agy", null, null, "COORDINATOR", false, "source");
			for (int starts : List.of(1, 2, 0)) {
				Path dir = root.resolve("standby-" + starts);
				if (starts == 0) {
					try (TestClusterNode seed = openStoreOnly(Files.createDirectories(dir))) {
						seed.nodeStore.recordPendingSpokeTransition(40, hub.nodeCluster.nodeId(), true);
						assertFalse(seed.nodeStore.readPersistedReplicaState().hasDurableVerifiedState());
					}
				} else {
					for (int i = 1; i <= starts; i++)
						try (TestClusterNode solo = startTestClusterNode(dir, null, secret, true, 0, 0)) {
							assertEquals(ClusterMode.HUB, solo.nodeCluster.mode());
							assertTrue(solo.nodeStore.currentPersistedEpoch() >= i);
						}
				}
				try (TestClusterNode joined = startTestClusterNode(dir, hub.baseUrl, secret, false, 0, 0)) {
					assertEquals(ClusterMode.SPOKE, joined.nodeCluster.mode());
					assertEquals(hub.nodeStore.clusterId(), joined.nodeStore.clusterId());
					assertTrue(joined.nodeStore.readPersistedReplicaState().hasDurableVerifiedState());
					assertFalse(joined.nodeStore.acceptsCluster("unrelated"));
				}
			}
		}
	}

	@Test
	void formerHubWithLocksWaitsOnlyForOtherVotersAndOnlyOnce() throws Exception {
		for (boolean multiple : List.of(false, true)) {
			var dir = voterTestRoot();
			try (var seed = openStoreOnly(dir)) {
				var store = seed.nodeStore;
				store.allocateNextHubEpoch(5);
				store.upsertClusterVoter(store.storageInstanceId(), "local", "http://127.0.0.1:1");
				if (multiple)
					store.upsertClusterVoter("missing", "peer", "http://127.0.0.1:2");
				store.joinChannel("lease", "alice", "Alice", "codex", null, null, "COORDINATOR", false, "seed");
				store.acquireLock("lease", "alice", "build", 600, "build", System.currentTimeMillis());
				assertTrue(store.replicaHead().stale());
			}
			try (var node = startTestClusterNode(dir, null, "former-hub", true, 0, 0)) {
				var deadline = TigerTeamClusterService.class.getDeclaredField("staleCampaignAt");
				deadline.setAccessible(true);
				if (!multiple) {
					assertEquals(ClusterMode.HUB, node.nodeCluster.mode());
					assertEquals(0, deadline.getLong(node.nodeCluster));
					continue;
				}
				awaitConditionMs(3000, () -> deadline.getLong(node.nodeCluster) > 0);
				var retry = TigerTeamClusterService.class.getDeclaredField("campaignRetry");
				retry.setAccessible(true);
				var timer = (java.util.concurrent.ScheduledFuture<?>) retry.get(node.nodeCluster);
				assertTrue(timer.cancel(false));
				long original = deadline.getLong(node.nodeCluster);
				var defer = TigerTeamClusterService.class.getDeclaredMethod("deferStaleCampaign");
				defer.setAccessible(true);
				assertEquals(true, defer.invoke(node.nodeCluster));
				assertEquals(original, deadline.getLong(node.nodeCluster));
				awaitConditionMs(3000, () -> deadline.getLong(node.nodeCluster) < 0);
				assertEquals(false, defer.invoke(node.nodeCluster));
				assertEquals(ClusterMode.SPOKE, node.nodeCluster.mode());
			}
		}
	}

	@Test
	void slowFirstCallbackRetriesAndOnlyRepeatedDecisiveFailuresPauseTheCandidate() throws Exception {
		Path root = Files.createTempDirectory(Files.createDirectories(Path.of("target", "test-data")), "pre-vote-");
		String secret = "reverse-proof-test";
		for (boolean persistent : List.of(false, true)) {
			Path dir = Files.createDirectories(root.resolve("store-" + persistent));
			AtomicInteger attempts = new AtomicInteger();
			AtomicInteger ballots = new AtomicInteger();
			AtomicInteger signedQueries = new AtomicInteger();
			AtomicReference<String> clusterId = new AtomicReference<>();
			var peer = vertx.createHttpServer(new HttpServerOptions().setHost("127.0.0.1").setPort(0))
					.requestHandler(req -> req.bodyHandler(buf -> {
						String path = req.path();
						if (path.equals("/api/cluster/hello")) {
							String nonce = req.getHeader(TigerTeamTlsAndAuth.HEADER_HELLO_NONCE);
							req.response()
									.putHeader(TigerTeamTlsAndAuth.HEADER_SERVER_PROOF,
											TigerTeamTlsAndAuth.computeHelloServerProof(secret,
													TigerTeamTlsAndAuth.LOOPBACK_CHANNEL_BINDING, nonce))
									.end("{}");
						} else if (path.equals("/api/cluster/health")) {
							req.response().end(mapper.writeValueAsString(new HubHealth("peer", ClusterMode.SPOKE, 4L,
									0L, "", "", "Linux", "x86_64", "", "", clusterId.get(), "zzz-peer")));
						} else if (path.equals("/api/cluster/prevote")) {
							// e907913 matches by path and verifies the raw path plus query with the original body.
							var headers = req.headers();
							String signature = TigerTeamTlsAndAuth.computeRequestSignature(secret,
									TigerTeamTlsAndAuth.LOOPBACK_CHANNEL_BINDING, "POST", req.uri(),
									req.getHeader(TigerTeamTlsAndAuth.HEADER_AUTH_TS),
									req.getHeader(TigerTeamTlsAndAuth.HEADER_AUTH_NONCE),
									TigerTeamTlsAndAuth.sha256Hex(buf.getBytes()));
							if (signature.equals(headers.get(TigerTeamTlsAndAuth.HEADER_AUTH_SIG))
									&& TigerTeamClusterService.parseDelayMicros(req.query()) >= 0
									&& !mapper.readTree(buf.getBytes()).has("delayMicros")
									&& mapper.readValue(buf.getBytes(), VoteRequest.class).candidateEpoch() == 5L)
								signedQueries.incrementAndGet();
							int n = attempts.incrementAndGet();
							boolean verified = n > 1 && !persistent;
							vertx.setTimer(n == 1 ? 500 : 1,
									t -> req.response().end(mapper.writeValueAsString(new VoteResponse(verified, 4L,
											"zzz-peer", "", "", verified, verified ? null : "CANDIDATE_UNREACHABLE"))));
						} else if (path.equals("/api/cluster/vote")) {
							ballots.incrementAndGet();
							VoteRequest vote = mapper.readValue(buf.getBytes(), VoteRequest.class);
							req.response().end(mapper.writeValueAsString(
									new VoteResponse(true, vote.candidateEpoch(), "zzz-peer", "", "", true, null)));
						} else
							req.response().setStatusCode(404).end();
					}));
			peer.listen().toCompletionStage().toCompletableFuture().get(4, TimeUnit.SECONDS);
			try {
				try (TestClusterNode seed = openStoreOnly(dir)) {
					seed.nodeStore.allocateNextHubEpoch(4L);
					clusterId.set(seed.nodeStore.clusterId());
					seed.nodeStore.upsertClusterVoter(seed.nodeStore.storageInstanceId(), "local",
							"http://127.0.0.1:1");
					seed.nodeStore.upsertClusterVoter("zzz-peer", "peer", "http://127.0.0.1:" + peer.actualPort());
				}
				java.util.concurrent.ScheduledFuture<?> outstanding = null;
				try (TestClusterNode candidate = startTestClusterNode(dir, null, secret, true, 0, 0)) {
					awaitConditionMs(3000, () -> attempts.get() == 1);
					var retry = TigerTeamClusterService.class.getDeclaredField("campaignRetry");
					retry.setAccessible(true);
					awaitConditionMs(3000, () -> retry.get(candidate.nodeCluster) != null);
					var firstRetry = (java.util.concurrent.ScheduledFuture<?>) retry.get(candidate.nodeCluster);
					// An ordinary health tick cannot pass this throttle. The jittered timer must.
					var throttle = TigerTeamClusterService.class.getDeclaredField("lastFailoverAttempt");
					throttle.setAccessible(true);
					((java.util.concurrent.atomic.AtomicLong) throttle.get(candidate.nodeCluster))
							.set(System.currentTimeMillis() + 30000L);
					assertEquals(4, candidate.nodeStore.currentPersistedEpoch());
					if (!persistent) {
						awaitMode(candidate.nodeCluster, ClusterMode.HUB, 8500);
						assertEquals(1, ballots.get());
						assertEquals(2, attempts.get());
						assertNull(retry.get(candidate.nodeCluster));
					} else {
						var pause = TigerTeamClusterService.class.getDeclaredField("unreachableUntilMs");
						pause.setAccessible(true);
						awaitConditionMs(8500,
								() -> pause.getLong(candidate.nodeCluster) > System.currentTimeMillis() + 50000L
										&& retry.get(candidate.nodeCluster) != null);
						assertEquals(2, attempts.get());
						assertEquals(0, ballots.get());
						assertEquals(4, candidate.nodeStore.currentPersistedEpoch());
						assertEquals(ClusterMode.SPOKE, candidate.nodeCluster.mode());
						var pausedRetry = (java.util.concurrent.ScheduledFuture<?>) retry.get(candidate.nodeCluster);
						assertTrue(pausedRetry.getDelay(TimeUnit.SECONDS) >= 49);
						outstanding = pausedRetry;
					}
					awaitConditionMs(2000, firstRetry::isDone);
					assertEquals(2, signedQueries.get());
				}
				if (persistent) {
					assertNotNull(outstanding);
					assertTrue(outstanding.isCancelled(), "Shutdown must invalidate the outstanding retry");
				}
			} finally {
				peer.close().toCompletionStage().toCompletableFuture().get(3, TimeUnit.SECONDS);
			}
		}
	}

	@Test
	void realVoteReusesOneMatchingPreVoteProofAndChecksChangedIdentity() throws Exception {
		Path dir = voterTestRoot();
		String secret = "one-shot-reverse-proof";
		String cluster;
		try (var seed = openStoreOnly(dir)) {
			seed.nodeStore.allocateNextHubEpoch(4L);
			cluster = seed.nodeStore.clusterId();
			seed.nodeStore.upsertClusterVoter(seed.nodeStore.storageInstanceId(), "local", "http://127.0.0.1:1");
			seed.nodeStore.upsertClusterVoter("zzz-peer", "peer", "http://127.0.0.1:2");
		}
		String health = mapper.writeValueAsString(new HubHealth("peer", ClusterMode.SPOKE, 4L, 0L, "", "", "Linux",
				"x86_64", "", "", cluster, "zzz-peer"));
		AtomicInteger calls = new AtomicInteger();
		var callback = vertx.createHttpServer(new HttpServerOptions().setHost("127.0.0.1").setPort(0))
				.requestHandler(req -> {
					if (req.path().equals("/api/cluster/hello")) {
						String nonce = req.getHeader(TigerTeamTlsAndAuth.HEADER_HELLO_NONCE);
						req.response().putHeader(TigerTeamTlsAndAuth.HEADER_SERVER_PROOF, TigerTeamTlsAndAuth
								.computeHelloServerProof(secret, TigerTeamTlsAndAuth.LOOPBACK_CHANNEL_BINDING, nonce))
								.end("{}");
					} else if (req.path().equals("/api/cluster/health")) {
						calls.incrementAndGet();
						req.response().end(health);
					} else
						req.response().setStatusCode(404).end();
				});
		callback.listen().toCompletionStage().toCompletableFuture().get(4, TimeUnit.SECONDS);
		try (var gate = FileChannel.open(dir.resolve("election.lock"), StandardOpenOption.CREATE,
				StandardOpenOption.WRITE);
				var hold = gate.lock();
				var voter = startTestClusterNode(dir, null, secret, true, 0, 0)) {
			String url = "http://127.0.0.1:" + callback.actualPort();
			var counter = TigerTeamClusterService.class.getDeclaredField("incomingVotes");
			counter.setAccessible(true);
			var pending = (AtomicInteger) counter.get(voter.nodeCluster);
			var malformed = voter.nodeCluster.sendClusterRequest(voter.baseUrl, "POST", "/api/cluster/vote",
					new byte[] {'{'}, Duration.ofSeconds(2), HttpResponse.BodyHandlers.ofString(), null, 0L,
					Map.of("Content-Type", "application/json"));
			assertTrue(malformed.statusCode() >= 400);
			assertEquals(0, pending.get());
			// A request signed for one delay cannot be replayed as a better-ranked one.
			String ts = Long.toString(Instant.now().getEpochSecond());
			String nonce = TigerTeamTlsAndAuth.randomHex(16);
			byte[] body = mapper
					.writeValueAsBytes(new VoteRequest(cluster, "peer", "zzz-peer", url, 5L, 4L, 0L, false));
			String signature = TigerTeamTlsAndAuth.computeRequestSignature(secret,
					TigerTeamTlsAndAuth.LOOPBACK_CHANNEL_BINDING, "POST", "/api/cluster/prevote?delayMicros=500000", ts,
					nonce, TigerTeamTlsAndAuth.sha256Hex(body));
			RestAssured.given().header("Content-Type", "application/json")
					.header(TigerTeamTlsAndAuth.HEADER_AUTH_TS, ts).header(TigerTeamTlsAndAuth.HEADER_AUTH_NONCE, nonce)
					.header(TigerTeamTlsAndAuth.HEADER_AUTH_SIG, signature).body(body)
					.post(voter.baseUrl + "/api/cluster/prevote?delayMicros=1").then().statusCode(401);
			assertEquals(0, calls.get());
			// Legacy no-query requests and malformed hints must still receive ordinary pre-votes.
			int expectedCalls = 0;
			for (String query : List.of("", "?delayMicros=-1", "?delayMicros=oops", "?delayMicros=5000001",
					"?delayMicros=999999999999999999999", "?delayMicros=0")) {
				VoteRequest ballot = new VoteRequest(cluster, "peer", "zzz-peer", url, 5L,
						voter.nodeStore.verifiedLogEpoch(), voter.nodeStore.globalLastEventSeq(), false);
				assertTrue(requestBallot(voter, "/api/cluster/prevote" + query, ballot).granted());
				assertEquals(++expectedCalls, calls.get());
				if (query.isEmpty()) {
					var other = new VoteRequest(cluster, "other", "zzz-peer", url, 5L, 4L, 0L, false);
					assertFalse(requestBallot(voter, "/api/cluster/vote", other).granted());
					assertEquals(++expectedCalls, calls.get());
					assertEquals(0, pending.get());
				}
			}
			VoteRequest ballot = new VoteRequest(cluster, "peer", "zzz-peer", url, 5L,
					voter.nodeStore.verifiedLogEpoch(), voter.nodeStore.globalLastEventSeq(), false);
			var lock = TigerTeamClusterService.class.getDeclaredField("electionLock");
			lock.setAccessible(true);
			// The preferred peer has sent a pre-vote, but no real vote follows. A fresh grant
			// during the wait must not extend the local deadline or change the persisted term.
			var service = voter.nodeCluster;
			var own = new VoteRequest(cluster, service.nodeId(), voter.nodeStore.storageInstanceId(),
					service.advertisedClusterUrl(), 5L, ballot.lastLogEpoch(), ballot.lastLogSeq(), false);
			var turn = TigerTeamClusterService.class.getDeclaredMethod("awaitBallotTurn", VoteRequest.class, long.class,
					String.class, long.class, long.class);
			turn.setAccessible(true);
			var leaderTerm = TigerTeamClusterService.class.getDeclaredField("activeHubEpoch");
			leaderTerm.setAccessible(true);
			var leader = service.getLocalClusterStatus().activeHubNodeId();
			long started = System.nanoTime();
			long deadline = started + TimeUnit.SECONDS.toNanos(1);
			var repeat = java.util.concurrent.CompletableFuture.supplyAsync(
					() -> requestBallot(voter, "/api/cluster/prevote?delayMicros=1", ballot),
					java.util.concurrent.CompletableFuture.delayedExecutor(400, TimeUnit.MILLISECONDS));
			synchronized (lock.get(service)) {
				assertEquals(true, turn.invoke(service, own, leaderTerm.getLong(service), leader, 500000L, deadline));
				assertTrue(System.nanoTime() >= deadline);
				long secondCheck = System.nanoTime();
				assertEquals(true, turn.invoke(service, own, leaderTerm.getLong(service), leader, 500000L, deadline));
				assertTrue(System.nanoTime() - secondCheck < TimeUnit.MILLISECONDS.toNanos(500), "No second yield");
			}
			assertTrue(repeat.get(2, TimeUnit.SECONDS).granted());
			assertEquals(++expectedCalls, calls.get());
			assertEquals(4L, voter.nodeStore.currentPersistedEpoch());
			java.util.concurrent.CompletableFuture<VoteResponse> voting;
			synchronized (lock.get(voter.nodeCluster)) {
				voting = java.util.concurrent.CompletableFuture
						.supplyAsync(() -> requestBallot(voter, "/api/cluster/vote", ballot));
				awaitConditionMs(1200, () -> pending.get() == 1);
				assertFalse(voter.nodeCluster.maySelfVote(), "Peer vote must count even while its worker is blocked");
				assertFalse(voting.isDone());
			}
			assertTrue(voting.get(2, TimeUnit.SECONDS).granted());
			assertEquals(0, pending.get());
			assertEquals(expectedCalls, calls.get(), "Reuse the last matching proof");
			assertEquals("peer", voter.nodeStore.readPersistedReplicaState().votedForNodeId());
		} finally {
			callback.close().toCompletionStage().toCompletableFuture().get(3, TimeUnit.SECONDS);
		}
	}

	private VoteResponse requestBallot(TestClusterNode voter, String path, VoteRequest ballot) {
		try {
			var response = voter.nodeCluster.sendClusterRequest(voter.baseUrl, "POST", path,
					mapper.writeValueAsBytes(ballot), Duration.ofSeconds(3), HttpResponse.BodyHandlers.ofString(), null,
					0L, Map.of("Content-Type", "application/json"));
			assertEquals(200, response.statusCode());
			return mapper.readValue(response.body(), VoteResponse.class);
		} catch (Exception failure) {
			throw new AssertionError(failure);
		}
	}

	@Test
	void reverseProofAllowsSeparateHelloAndHealthBudgets() throws Exception {
		Path root = Files.createTempDirectory(Files.createDirectories(Path.of("target", "test-data")), "slow-proof-");
		String secret = "slow-reverse-test";
		try (TestClusterNode hub = startTestClusterNode(root.resolve("hub"), null, secret, true, 0, 0L);
				TestClusterNode spoke = startTestClusterNode(root.resolve("spoke"), hub.baseUrl, secret, false, 0,
						0L)) {
			spoke.nodeCluster.sendOrRecordHeartbeat();
			spoke.nodeCluster.syncSnapshotFromActiveHub();
			String health = mapper.writeValueAsString(spoke.nodeCluster.currentHealth());
			// An uncached endpoint takes 500 ms total but neither request exceeds 400 ms.
			var callback = vertx.createHttpServer(new HttpServerOptions().setHost("127.0.0.1").setPort(0))
					.requestHandler(req -> vertx.setTimer(250, timer -> {
						if (req.path().equals("/api/cluster/hello")) {
							String nonce = req.getHeader(TigerTeamTlsAndAuth.HEADER_HELLO_NONCE);
							req.response()
									.putHeader(TigerTeamTlsAndAuth.HEADER_SERVER_PROOF,
											TigerTeamTlsAndAuth.computeHelloServerProof(secret,
													TigerTeamTlsAndAuth.LOOPBACK_CHANNEL_BINDING, nonce))
									.end("{}");
						} else if (req.path().equals("/api/cluster/health"))
							req.response().end(health);
						else
							req.response().setStatusCode(404).end();
					}));
			callback.listen().toCompletionStage().toCompletableFuture().get(4, TimeUnit.SECONDS);
			try {
				VoteRequest ballot = new VoteRequest(hub.nodeStore.clusterId(), spoke.nodeCluster.nodeId(),
						spoke.nodeStore.storageInstanceId(), "http://127.0.0.1:" + callback.actualPort(),
						hub.nodeStore.currentPersistedEpoch() + 1, hub.nodeStore.verifiedLogEpoch(),
						hub.nodeStore.globalLastEventSeq(), false);
				var response = spoke.nodeCluster.sendClusterRequest(hub.baseUrl, "POST", "/api/cluster/prevote",
						mapper.writeValueAsBytes(ballot), Duration.ofMillis(1500), HttpResponse.BodyHandlers.ofString(),
						null, 0L, Map.of("Content-Type", "application/json"));
				assertEquals(200, response.statusCode());
				var denial = mapper.readValue(response.body(), VoteResponse.class);
				assertEquals(Boolean.TRUE, denial.reverseVerified());
				assertEquals("LIVE_HUB", denial.denyReason());
			} finally {
				callback.close().toCompletionStage().toCompletableFuture().get(3, TimeUnit.SECONDS);
			}
		}
	}

	@Test
	void liveHubRejectsARealSpokeWithoutTermInflationAndChecksTheReverseIdentity() throws Exception {
		Path root = Files.createTempDirectory(Path.of("target", "test-data"), "live-hub-");
		String secret = "live-hub-test-secret";
		try (TestClusterNode hub = startTestClusterNode(root.resolve("hub"), null, secret, true, 0, 0L);
				TestClusterNode spoke = startTestClusterNode(root.resolve("spoke"), hub.baseUrl, secret, false, 0, 0L);
				TestClusterNode foreign = startTestClusterNode(root.resolve("foreign"), null, secret, false, 0, 0L)) {
			spoke.nodeCluster.sendOrRecordHeartbeat();
			spoke.nodeCluster.syncSnapshotFromActiveHub();
			awaitVoters(2, hub, spoke);
			var before = hub.nodeStore.readPersistedReplicaState();
			var voters = hub.nodeStore.listClusterVoters();
			assertEquals(Boolean.TRUE, hub.nodeCluster.getClusterStatus().hasMajority());
			for (String url : List.of(spoke.baseUrl, foreign.baseUrl, "http://127.0.0.1:1")) {
				VoteRequest ballot = new VoteRequest(hub.nodeStore.clusterId(), spoke.nodeCluster.nodeId(),
						spoke.nodeStore.storageInstanceId(), url, hub.nodeStore.currentPersistedEpoch() + 5,
						hub.nodeStore.verifiedLogEpoch(), hub.nodeStore.globalLastEventSeq(), false);
				for (String route : List.of("prevote", "vote")) {
					var response = spoke.nodeCluster.sendClusterRequest(hub.baseUrl, "POST", "/api/cluster/" + route,
							mapper.writeValueAsBytes(ballot), Duration.ofSeconds(2),
							HttpResponse.BodyHandlers.ofString(), null, 0L, Map.of("Content-Type", "application/json"));
					assertEquals(200, response.statusCode());
					VoteResponse denial = mapper.readValue(response.body(), VoteResponse.class);
					assertFalse(denial.granted());
					assertEquals(url.equals(spoke.baseUrl), denial.reverseVerified());
					assertEquals(url.equals(spoke.baseUrl) ? "LIVE_HUB" : "CANDIDATE_UNREACHABLE", denial.denyReason());
				}
			}
			assertEquals(before, hub.nodeStore.readPersistedReplicaState());
			assertEquals(voters.stream().map(v -> v.clusterUrl()).toList(),
					hub.nodeStore.listClusterVoters().stream().map(v -> v.clusterUrl()).toList());
			assertEquals(ClusterMode.HUB, hub.nodeCluster.mode());
		}
	}

	private long fullCopies(TestClusterNode ... nodes) {
		long count = 0;
		for (var node : nodes)
			count += node.nodeCluster.getLocalClusterStatus().replication().full();
		return count;
	}

	private long deltaCopies(TestClusterNode ... nodes) {
		long count = 0;
		for (var node : nodes)
			count += node.nodeCluster.getLocalClusterStatus().replication().delta();
		return count;
	}

	@Test
	void revisionConflictAndGapRecoverInTheSameHubTerm(
		@org.junit.jupiter.api.io.TempDir
		Path dir) throws Exception {
		String secret = "delta-repair-cluster";
		try (var hub = startTestClusterNode(dir.resolve("hub"), null, secret, false, 0, 6)) {
			hub.nodeStore.createChannel("repair", "", "operator", "plan");
			hub.nodeStore.writeDocument("repair", "doc.md", "operator", "initial", 0L, "seed", null, null, Map.of());
			var epoch = hub.nodeCluster.currentHealth().epoch();
			try (var spoke = startTestClusterNode(dir.resolve("spoke"), hub.baseUrl, secret, false, 0, 0)) {
				// Confirm the initial registration has finished and the service uses deltas.
				hub.nodeStore.postMessage("repair", "operator", "CHAT", null, "warmup", List.of());
				awaitConditionMs(8000,
						() -> deltaCopies(spoke) > 0 && spoke.nodeStore.stateVersion() == hub.nodeStore.stateVersion());
				long before = fullCopies(spoke);
				try (var db = spoke.nodeStore.openConnection(); var st = db.createStatement()) {
					assertEquals(1, st.executeUpdate(
							"""
									INSERT INTO document_revisions(channel,doc_name,version,content,size_bytes,sha256,updated_by,summary,updated_at)
									SELECT channel,doc_name,2,content,size_bytes,sha256,updated_by,summary,updated_at
									FROM document_revisions WHERE channel='repair' AND doc_name='doc.md' AND version=1
									"""));
				}
				hub.nodeStore.writeDocument("repair", "doc.md", "operator", "repaired", 1L, "next", null, null,
						Map.of());
				awaitConditionMs(8000, () -> fullCopies(spoke) > before
						&& spoke.nodeStore.stateVersion() == hub.nodeStore.stateVersion());
				var reason = spoke.nodeCluster.getLocalClusterStatus().replication().lastFallbackReason();
				assertTrue(reason.contains("SQLiteException"), reason);
				assertEquals("repaired", spoke.nodeStore.readDocument("repair", "doc.md", "operator", 2L).content());
				// A second inconsistent answer (this time a channel gap) must trip the circuit.
				try (var db = spoke.nodeStore.openConnection(); var st = db.createStatement()) {
					assertEquals(1, st.executeUpdate("""
							UPDATE channel_events SET channel_seq=channel_seq+10 WHERE seq=(
							SELECT MAX(seq) FROM channel_events WHERE channel='repair')
							"""));
				}
				hub.nodeStore.postMessage("repair", "operator", "CHAT", null, "gap", List.of());
				awaitConditionMs(8000, () -> fullCopies(spoke) >= before + 2
						&& spoke.nodeStore.stateVersion() == hub.nodeStore.stateVersion());
				hub.nodeStore.postMessage("repair", "operator", "CHAT", null, "after gap", List.of());
				awaitConditionMs(8000, () -> fullCopies(spoke) >= before + 3
						&& spoke.nodeStore.stateVersion() == hub.nodeStore.stateVersion());
				assertEquals("two inconsistent deltas",
						spoke.nodeCluster.getLocalClusterStatus().replication().lastFallbackReason());
				assertEquals(epoch, hub.nodeCluster.currentHealth().epoch());
				assertTrue(spoke.nodeStore.replicaHead().fresh(epoch));
			}
		}
	}

	@Test
	void anotherHubAtTheSamePositionNeedsItsOwnProof(
		@org.junit.jupiter.api.io.TempDir
		Path dir) throws Exception {
		String secret = "same-position-cluster";
		TigerTeamModel.ClusterSnapshot shared;
		try (var seed = openStoreOnly(dir.resolve("seed"))) {
			seed.nodeStore.recordLocalHubLeadership(seed.nodeStore.allocateNextHubEpoch(2));
			seed.nodeStore.createChannel("twins", "", "operator", "plan");
			shared = seed.nodeStore.exportClusterSnapshot("seed", 2);
		}
		for (String name : List.of("a", "b"))
			try (var copy = openStoreOnly(dir.resolve(name))) {
				assertTrue(copy.nodeStore.importClusterSnapshot(shared));
			}
		try (var a = startTestClusterNode(dir.resolve("a"), null, secret, false, 0, 6);
				var b = startTestClusterNode(dir.resolve("b"), null, secret, false, 0, 6);
				var spoke = startTestClusterNode(dir.resolve("spoke"), a.baseUrl, secret, false, 0, 0)) {
			assertEquals(6, a.nodeCluster.currentHealth().epoch());
			assertEquals(6, b.nodeCluster.currentHealth().epoch());
			for (var hub : List.of(a, b))
				hub.nodeStore.postMessage("twins", "operator", "CHAT", null, hub == a ? "from a" : "from b", List.of());
			awaitConditionMs(8000, () -> sameEvents(spoke, a));
			assertFalse(sameEvents(spoke, b));
			assertEquals(a.nodeStore.globalLastEventSeq(), b.nodeStore.globalLastEventSeq());
			// The Spoke's version covers that of the other Hub, so no number asks for a download.
			try (var c = b.nodeStore.openConnection(); var st = c.createStatement()) {
				st.executeUpdate("UPDATE cluster_meta SET state_version=1");
			}
			assertTrue(spoke.nodeStore.stateVersion() >= b.nodeStore.stateVersion());

			spoke.nodeCluster.becomeSpoke(b.nodeCluster.nodeId(), b.baseUrl, 6, b.nodeStore.storageInstanceId());
			awaitConditionMs(8000, () -> sameEvents(spoke, b));

			// A sibling that still follows the first Hub installs its rows again. The periodic check must notice.
			try (var c = a.nodeStore.openConnection(); var st = c.createStatement()) {
				st.executeUpdate("UPDATE cluster_meta SET state_version=1000");
			}
			// Once proven, a process replaces such rows at most every 30 seconds. Let this one be due.
			java.nio.file.Files.delete(dir.resolve("spoke").resolve("replica-sync.retry"));
			long full = fullCopies(spoke);
			var again = a.nodeStore.exportClusterSnapshot(a.nodeCluster.nodeId(), 6);
			try (var sibling = openStoreOnly(dir.resolve("spoke"))) {
				awaitConditionMs(8000, () -> {
					try {
						return sibling.nodeStore.importClusterSnapshot(again);
					} catch (IllegalStateException writeDuringBackup) {
						return false;
					}
				});
			}
			awaitConditionMs(12000, () -> fullCopies(spoke) > full && sameEvents(spoke, b));
		}
	}

	@Test
	void siblingsWithDifferentHubsDoNotReplaceTheRowsInALoop(
		@org.junit.jupiter.api.io.TempDir
		Path dir) throws Exception {
		String secret = "sibling-loop-cluster";
		TigerTeamModel.ClusterSnapshot shared;
		try (var seed = openStoreOnly(dir.resolve("seed"))) {
			seed.nodeStore.recordLocalHubLeadership(seed.nodeStore.allocateNextHubEpoch(2));
			seed.nodeStore.createChannel("twins", "", "operator", "plan");
			shared = seed.nodeStore.exportClusterSnapshot("seed", 2);
		}
		for (String name : List.of("a", "b"))
			try (var copy = openStoreOnly(dir.resolve(name))) {
				assertTrue(copy.nodeStore.importClusterSnapshot(shared));
			}
		try (var a = startTestClusterNode(dir.resolve("a"), null, secret, false, 0, 6);
				var b = startTestClusterNode(dir.resolve("b"), null, secret, false, 0, 6);
				var first = startTestClusterNode(dir.resolve("spoke"), a.baseUrl, secret, false, 0, 0);
				var second = startTestClusterNode(dir.resolve("spoke"), a.baseUrl, secret, false, 0, 0)) {
			for (var hub : List.of(a, b))
				hub.nodeStore.postMessage("twins", "operator", "CHAT", null, hub == a ? "from a" : "from b", List.of());
			awaitConditionMs(8000, () -> sameEvents(first, a));
			long before = fullCopies(first, second);
			second.nodeCluster.becomeSpoke(b.nodeCluster.nodeId(), b.baseUrl, 6, b.nodeStore.storageInstanceId());
			assertTrue(sameEvents(second, b));
			// This notice reaches the first process before its periodic check, which then waits for the next try.
			a.nodeStore.postMessage("twins", "operator", "CHAT", null, "while the rows are those of b", List.of());
			Thread.sleep(4000);
			assertTrue(sameEvents(first, b));
			assertEquals(before + 1, fullCopies(first, second));
			assertFalse(first.nodeCluster.getLocalClusterStatus().replication().replicaFresh());
			assertTrue(second.nodeCluster.getLocalClusterStatus().replication().replicaFresh());
		}
	}

	@Test
	void aServingHubKeepsItsRowsWhenASiblingFollowsAnotherHub(
		@org.junit.jupiter.api.io.TempDir
		Path dir) throws Exception {
		String secret = "serving-hub-cluster";
		TigerTeamModel.ClusterSnapshot shared;
		try (var seed = openStoreOnly(dir.resolve("seed"))) {
			seed.nodeStore.recordLocalHubLeadership(seed.nodeStore.allocateNextHubEpoch(2));
			seed.nodeStore.createChannel("twins", "", "operator", "plan");
			shared = seed.nodeStore.exportClusterSnapshot("seed", 2);
		}
		for (String name : List.of("a", "b"))
			try (var copy = openStoreOnly(dir.resolve(name))) {
				assertTrue(copy.nodeStore.importClusterSnapshot(shared));
			}
		try (var a = startTestClusterNode(dir.resolve("a"), null, secret, false, 0, 6);
				var b = startTestClusterNode(dir.resolve("b"), null, secret, false, 0, 6);
				var sibling = startTestClusterNode(dir.resolve("a"), a.baseUrl, secret, false, 0, 0)) {
			for (var hub : List.of(a, b))
				hub.nodeStore.postMessage("twins", "operator", "CHAT", null, hub == a ? "from a" : "from b", List.of());
			b.nodeStore.postMessage("twins", "operator", "CHAT", null, "b is ahead", List.of());
			awaitConditionMs(8000, () -> sibling.nodeCluster.getLocalClusterStatus().replication().replicaFresh());

			sibling.nodeCluster.becomeSpoke(b.nodeCluster.nodeId(), b.baseUrl, 6, b.nodeStore.storageInstanceId());
			b.nodeStore.postMessage("twins", "operator", "CHAT", null, "a notice for the sibling", List.of());
			Thread.sleep(3000);
			assertEquals(0, fullCopies(sibling));
			assertFalse(sibling.nodeCluster.getLocalClusterStatus().replication().replicaFresh());
			a.nodeStore.postMessage("twins", "operator", "CHAT", null, "a still serves", List.of());
			var own = a.nodeStore.exportClusterSnapshot("a", 6);
			assertEquals(a.nodeStore.storageInstanceId(), own.terms().getLast().hubStorageInstanceId());
			assertEquals(List.of("from a", "a still serves"), own.events().stream()
					.filter(e -> e.type() == EventType.MESSAGE_POSTED).map(e -> e.details().get("body")).toList());

			// Once the Hub follows too, its messages are in a copy and both processes have the other rows.
			a.nodeCluster.becomeSpoke(b.nodeCluster.nodeId(), b.baseUrl, 6, b.nodeStore.storageInstanceId());
			awaitConditionMs(20000,
					() -> sameEvents(a, b) && sibling.nodeCluster.getLocalClusterStatus().replication().replicaFresh());
			List<Path> copies;
			try (var files = java.nio.file.Files.list(dir.resolve("a").resolve("isolated-backups"))) {
				copies = files.toList();
			}
			assertEquals(1, copies.size());
			try (var db = java.sql.DriverManager.getConnection("jdbc:sqlite:" + copies.getFirst());
					var rs = db.createStatement().executeQuery(
							"SELECT count(*) FROM channel_events WHERE details_json LIKE '%from a%' OR details_json LIKE '%a still serves%'")) {
				assertTrue(rs.next());
				assertEquals(2, rs.getInt(1));
			}
		}
	}

	@Test
	void aHubRecordsAPromotionThatFailedToSave(
		@org.junit.jupiter.api.io.TempDir
		Path dir) throws Exception {
		try (var hub = startTestClusterNode(dir.resolve("hub"), null, "late-record", false, 0, 6)) {
			hub.nodeStore.createChannel("late", "", "operator", "plan");
			// The rows still carry the name of the Hub that this one followed.
			try (var c = hub.nodeStore.openConnection(); var st = c.createStatement()) {
				st.executeUpdate("DELETE FROM cluster_terms");
				st.executeUpdate("UPDATE cluster_meta SET replica_source='5:other'");
			}
			hub.nodeCluster.sendOrRecordHeartbeat();
			hub.nodeStore.postMessage("late", "operator", "CHAT", null, "hello", List.of());
			assertTrue(hub.nodeStore.replicaHead().from(hub.nodeStore.storageInstanceId(), 6));
			assertEquals(1, hub.nodeStore.exportClusterSnapshot("hub", 6).terms().size());
		}
	}

	@Test
	void aSpokeIsNotFreshWhileAHubServesFromItsDirectory(
		@org.junit.jupiter.api.io.TempDir
		Path dir) throws Exception {
		try (var hub = startTestClusterNode(dir.resolve("hub"), null, "refused-spoke", false, 0, 6);
				var spoke = startTestClusterNode(dir.resolve("spoke"), hub.baseUrl, "refused-spoke", false, 0, 0);
				var file = java.nio.channels.FileChannel.open(dir.resolve("spoke").resolve("hub.lock"),
						java.nio.file.StandardOpenOption.CREATE, java.nio.file.StandardOpenOption.WRITE)) {
			hub.nodeStore.createChannel("refused", "", "operator", "plan");
			awaitConditionMs(8000, () -> sameEvents(hub, spoke)
					&& spoke.nodeCluster.getLocalClusterStatus().replication().replicaFresh());
			try (var serving = file.lock()) {
				assertTrue(serving.isValid());
				hub.nodeStore.postMessage("refused", "operator", "CHAT", null, "hello", List.of());
				awaitConditionMs(8000, () -> !spoke.nodeCluster.getLocalClusterStatus().replication().replicaFresh());
				Thread.sleep(1500);
				assertFalse(spoke.nodeCluster.getLocalClusterStatus().replication().replicaFresh());
				assertFalse(sameEvents(hub, spoke));
			}
			awaitConditionMs(20000, () -> sameEvents(hub, spoke)
					&& spoke.nodeCluster.getLocalClusterStatus().replication().replicaFresh());
		}
	}

	@Test
	void aPromotionOutlastsAQuestionAboutTheHubLock(
		@org.junit.jupiter.api.io.TempDir
		Path dir) throws Exception {
		try (var hub = startTestClusterNode(dir.resolve("hub"), null, "hub-lock", false, 0, 6);
				var spoke = startTestClusterNode(dir.resolve("spoke"), hub.baseUrl, "hub-lock", false, 0, 0);
				var file = java.nio.channels.FileChannel.open(dir.resolve("spoke").resolve("hub.lock"),
						java.nio.file.StandardOpenOption.CREATE, java.nio.file.StandardOpenOption.READ,
						java.nio.file.StandardOpenOption.WRITE)) {
			var asking = file.lock(0, Long.MAX_VALUE, true);
			assertFalse(spoke.nodeCluster.tryAcquireLocalHubFileLock(), "It is held for too long to be a question");
			var release = java.util.concurrent.CompletableFuture.runAsync(() -> {
				try {
					Thread.sleep(15);
					asking.release();
				} catch (Exception e) {
					throw new AssertionError(e);
				}
			});
			assertTrue(spoke.nodeCluster.tryAcquireLocalHubFileLock());
			release.get(5, TimeUnit.SECONDS);
			assertTrue(spoke.nodeStore.hubServesFromHere());
		}
	}

	private static boolean sameEvents(TestClusterNode x, TestClusterNode y) {
		return x.nodeStore.exportClusterSnapshot("x", 6).events()
				.equals(y.nodeStore.exportClusterSnapshot("x", 6).events());
	}

	@Test
	void aLockedReplicaRetriesTheDeltaInsteadOfDistrustingTheHub(
		@org.junit.jupiter.api.io.TempDir
		Path dir) throws Exception {
		String secret = "delta-busy-cluster";
		try (var hub = startTestClusterNode(dir.resolve("hub"), null, secret, false, 0, 6)) {
			hub.nodeStore.createChannel("busy", "", "operator", "plan");
			try (var spoke = startTestClusterNode(dir.resolve("spoke"), hub.baseUrl, secret, false, 0, 0)) {
				hub.nodeStore.postMessage("busy", "operator", "CHAT", null, "warmup", List.of());
				awaitConditionMs(8000,
						() -> deltaCopies(spoke) > 0 && spoke.nodeStore.stateVersion() == hub.nodeStore.stateVersion());
				long full = fullCopies(spoke);
				// Two failures that count as inconsistent would switch deltas off for the rest of the epoch.
				for (int round = 0; round < 2; round++) {
					long deltas = deltaCopies(spoke);
					String earlier = spoke.nodeCluster.getLocalClusterStatus().replication().lastErrorAt();
					try (var rival = spoke.nodeStore.openWriteConnection()) {
						synchronized (spoke.nodeStore.writeLock) {
							try (var tx = spoke.nodeStore.beginWrite(); var st = tx.connection.createStatement()) {
								st.execute("PRAGMA busy_timeout=50");
								tx.finish();
							}
							rival.setAutoCommit(false);
						}
						try {
							hub.nodeStore.postMessage("busy", "operator", "CHAT", null, "round " + round, List.of());
							awaitConditionMs(20000, () -> !java.util.Objects.equals(earlier,
									spoke.nodeCluster.getLocalClusterStatus().replication().lastErrorAt()));
							assertEquals("SQLiteException",
									spoke.nodeCluster.getLocalClusterStatus().replication().lastError());
						} finally {
							rival.setAutoCommit(true);
						}
					}
					awaitConditionMs(12000, () -> deltaCopies(spoke) > deltas
							&& spoke.nodeStore.stateVersion() == hub.nodeStore.stateVersion());
				}
				assertEquals(full, fullCopies(spoke));
			}
		}
	}

	@Test
	void quietRepairAndSharedSpokes(
		@org.junit.jupiter.api.io.TempDir
		Path dir) throws Exception {
		String secret = "quiet-repair-cluster";
		var shared = dir.resolve("shared");
		var remote = dir.resolve("remote");
		try (var hub = startTestClusterNode(shared, null, secret, false, 0, 6)) {
			hub.nodeStore.joinChannel("repair", "alice", "Alice", "codex", null, null, "COORDINATOR", false, "seed");
			hub.nodeStore.acquireLock("repair", "alice", "build", 600, "build", System.currentTimeMillis());
			try (var local = startTestClusterNode(shared, hub.baseUrl, secret, false, 0, 0);
					var one = startTestClusterNode(remote, hub.baseUrl, secret, false, 0, 0);
					var two = startTestClusterNode(remote, hub.baseUrl, secret, false, 0, 0);
					var three = startTestClusterNode(remote, hub.baseUrl, secret, false, 0, 0)) {
				assertEquals(0, fullCopies(local));
				assertTrue(local.nodeCluster.getLocalClusterStatus().replication().shared() > 0);
				assertEquals("ESTABLISHED", local.nodeStore.replicaHead().tasks());
				awaitConditionMs(6000, () -> one.nodeStore.stateVersion() == hub.nodeStore.stateVersion());
				Thread.sleep(1500);
				long copies = fullCopies(one, two, three);
				long deltas = deltaCopies(one, two, three);
				hub.nodeStore.renewLock("repair", "alice", "build", 800, System.currentTimeMillis());
				awaitConditionMs(6000, () -> one.nodeStore.stateVersion() == hub.nodeStore.stateVersion());
				assertEquals(800L, one.nodeStore.listLocks("repair", null, null, System.currentTimeMillis()).getFirst()
						.ttlSeconds());
				awaitConditionMs(3000, () -> deltaCopies(one, two, three) == deltas + 1);
				assertEquals(copies, fullCopies(one, two, three));
				assertEquals(0, deltaCopies(local));
				// Alice's lease lapses about now. That changes the state without an event, so let it pass first.
				awaitConditionMs(9000,
						() -> hub.nodeStore.getChannelState("repair", null, 0).members().getFirst()
								.presence() == TigerTeamModel.AgentPresence.IDLE
								&& one.nodeStore.stateVersion() == hub.nodeStore.stateVersion());
				copies = fullCopies(one, two, three);
				long epoch = hub.nodeCluster.currentHealth().epoch();
				long version = hub.nodeStore.stateVersion();
				try (var c = two.nodeStore.openConnection(); var st = c.createStatement()) {
					st.executeUpdate("DELETE FROM channel_locks");
					st.executeUpdate("UPDATE cluster_meta SET local_hub_epoch=last_imported_epoch");
				}
				awaitConditionMs(7500, () -> one.nodeStore.replicaHead().fresh(epoch)
						&& !one.nodeStore.listLocks("repair", null, null, System.currentTimeMillis()).isEmpty());
				Thread.sleep(4200);
				assertEquals(version, one.nodeStore.stateVersion());
				assertEquals(copies + 1, fullCopies(one, two, three));
				assertEquals(0, fullCopies(local));
				for (var node : List.of(one, two, three)) {
					assertTrue(node.nodeCluster.getLocalClusterStatus().replication().replicaFresh());
					assertEquals("ESTABLISHED", node.nodeStore.replicaHead().tasks());
				}
			}
		}
	}

	@Test
	void sharedDatabaseAttachmentWithoutLeaseFileKeepsDurableReadinessAndPreservesNewerPendingEpoch() throws Exception {
		Path tempBase = Path.of("target", "test-data");
		Files.createDirectories(tempBase);
		Path tempDir = Files.createTempDirectory(tempBase, "shared-store-leaseless-");
		String secret = "shared-store-leaseless-secret";
		Path sharedDir = tempDir.resolve("shared/.tigerteam-mcp");
		Files.createDirectories(sharedDir);

		long hubEpoch;
		// 1. Start Hub on sharedDir, delete hub.json, and attach a co-located Spoke via explicit Hub URL!
		try (TestClusterNode localHub = startTestClusterNode(sharedDir, null, secret, true, 0, 6L)) {
			assertEquals(ClusterMode.HUB, localHub.nodeCluster.mode());
			hubEpoch = localHub.nodeCluster.currentHealth().epoch();
			localHub.nodeStore.joinChannel("shared-ch", "coord", "Coord", "agy", null, null, "COORDINATOR", false,
					"Shared seed");

			Files.deleteIfExists(sharedDir.resolve("hub.json"));

			try (TestClusterNode coLocatedSpoke = startTestClusterNode(sharedDir, localHub.baseUrl, secret, false, 0,
					0L)) {
				assertEquals(ClusterMode.SPOKE, coLocatedSpoke.nodeCluster.mode());
				assertEquals(0L, localHub.nodeStore.readPersistedReplicaState().pendingSyncEpoch(),
						"Confirmed same-storageInstanceId attachment must NOT write pending_sync_epoch even when hub.json is missing");

				// Also verify backstop cleanup: if an unconfirmed 3-arg transition wrote pending_sync_epoch <= hubEpoch,
				// a verified SHARED_STORAGE sync clears it without altering Hub metadata, whereas a newer pending_sync_epoch > hubEpoch is preserved!
				Files.deleteIfExists(sharedDir.resolve("hub.json"));
				coLocatedSpoke.nodeCluster.becomeSpoke(localHub.nodeCluster.nodeId(), localHub.baseUrl, hubEpoch + 1L);
				localHub.nodeStore.recordPendingSpokeTransition(hubEpoch, localHub.nodeCluster.nodeId(), true);
				// Re-align Hub to hubEpoch + 1L and run shared-storage sync -> clears pending_sync_epoch <= hubEpoch + 1L!
				localHub.nodeStore.recordLocalHubLeadership(hubEpoch + 1L);
				localHub.nodeStore.recordPendingSpokeTransition(hubEpoch + 1L, localHub.nodeCluster.nodeId(), true);
				assertEquals(0L, localHub.nodeStore.readPersistedReplicaState().pendingSyncEpoch(),
						"Late attachment must not undo existing proof");
// Simulate the prior binary's unconditional mark to exercise the cleanup independently.
				try (var c = localHub.nodeStore.openConnection(); var st = c.createStatement()) {
					st.executeUpdate("UPDATE cluster_meta SET pending_sync_epoch=verified_log_epoch WHERE id=1");
				}
				assertEquals(hubEpoch + 1L, localHub.nodeStore.readPersistedReplicaState().pendingSyncEpoch());
				ClusterSnapshot sharedSnap = localHub.nodeStore.exportClusterSnapshot(localHub.nodeCluster.nodeId(),
						hubEpoch + 1L);
				assertEquals(SnapshotImportOutcome.SHARED_STORAGE,
						coLocatedSpoke.nodeStore.importClusterSnapshotWithOutcome(sharedSnap));
				assertEquals(0L, localHub.nodeStore.readPersistedReplicaState().pendingSyncEpoch(),
						"Verified SHARED_STORAGE snapshot must clear matching/older pending_sync_epoch");

				// Newer pending epoch (e.g. from a newer remote Hub at hubEpoch + 5) MUST NOT be cleared by an older shared snapshot!
				localHub.nodeStore.recordPendingSpokeTransition(hubEpoch + 5L, "newer-remote-hub", true);
				assertEquals(SnapshotImportOutcome.SHARED_STORAGE,
						coLocatedSpoke.nodeStore.importClusterSnapshotWithOutcome(sharedSnap));
				assertEquals(hubEpoch + 5L, localHub.nodeStore.readPersistedReplicaState().pendingSyncEpoch(),
						"Older SHARED_STORAGE snapshot must preserve newer pending_sync_epoch");

				// Clear via verified shared snapshot at hubEpoch + 5L before stopping both processes
				localHub.nodeStore.recordLocalHubLeadership(hubEpoch + 5L);
				localHub.nodeStore.recordPendingSpokeTransition(hubEpoch + 5L, localHub.nodeCluster.nodeId(), true);
				ClusterSnapshot currentSharedSnap = localHub.nodeStore
						.exportClusterSnapshot(localHub.nodeCluster.nodeId(), hubEpoch + 5L);
				assertEquals(SnapshotImportOutcome.SHARED_STORAGE,
						coLocatedSpoke.nodeStore.importClusterSnapshotWithOutcome(currentSharedSnap));
				assertEquals(0L, localHub.nodeStore.readPersistedReplicaState().pendingSyncEpoch());
			}
		}

		// 2. Both processes stopped; delete hub.json and cold-start a single node on sharedDir -> must hold durable verified state and elect HUB!
		Files.deleteIfExists(sharedDir.resolve("hub.json"));
		try (TestClusterNode coldRestart = startTestClusterNode(sharedDir, null, secret, true, 0, 0L)) {
			assertTrue(coldRestart.nodeStore.readPersistedReplicaState().hasDurableVerifiedState());
			assertEquals(ClusterMode.HUB, coldRestart.nodeCluster.mode(),
					"Shared database after lease-less shared Spoke sync and full stop must restart cleanly as HUB");
			assertTrue(coldRestart.nodeCluster.currentHealth().epoch() > hubEpoch + 5L);
		}
	}

	@Test
	void spokeLeaveChannelForwardsCachedAgentTokenBeforeUnbindingAndPreservesBindingOnFailure() throws Exception {
		Path tempBase = Path.of("target", "test-data");
		Files.createDirectories(tempBase);
		Path tempDir = Files.createTempDirectory(tempBase, "spoke-leave-");
		String secret = "spoke-leave-token-secret";
		Path hubDir = tempDir.resolve("leave-hub/.tigerteam-mcp");
		Path spokeDir = tempDir.resolve("leave-spoke/.tigerteam-mcp");
		Files.createDirectories(hubDir);
		Files.createDirectories(spokeDir);

		AtomicReference<McpConnection.Status> connAStatus = new AtomicReference<>(McpConnection.Status.IN_OPERATION);
		McpConnection spokeConnA = stubMcpConnection("conn-spoke-leave-a", false, connAStatus);
		AtomicReference<McpConnection.Status> connBStatus = new AtomicReference<>(McpConnection.Status.IN_OPERATION);
		McpConnection spokeConnB = stubMcpConnection("conn-spoke-leave-b", false, connBStatus);

		TestClusterNode hub = startTestClusterNode(hubDir, null, secret, true, 0, 0L);
		try (TestClusterNode spoke = startTestClusterNode(spokeDir, hub.baseUrl, secret, false, 0, 0L)) {
			assertEquals(ClusterMode.HUB, hub.nodeCluster.mode());
			assertEquals(ClusterMode.SPOKE, spoke.nodeCluster.mode());

			assertTrue(
					spoke.nodeStore.listClusterVoters().stream()
							.anyMatch(v -> spoke.nodeStore.storageInstanceId().equals(v.storageInstanceId())),
					"The newly registered voter must be present before startup returns");

			// 1. Two agents join #leave-spoke-ch via the Spoke's TigerTeamTools (minting & caching session reconnectTokens)
			ToolResponse joinA = spoke.nodeTools.joinChannel("leave-spoke-ch", "collab-a", "Collab A", "agy",
					"Gemini Neon", "high", "/wt", "main", "COORDINATOR", false, null, null, null, null, null, 10,
					spokeConnA, null);
			assertFalse(joinA.isError());
			ToolResponse joinB = spoke.nodeTools.joinChannel("leave-spoke-ch", "collab-b", "Collab B", "codex", "GPT-6",
					null, "/wt", "main", "COLLABORATOR", false, null, null, null, null, null, 10, spokeConnB, null);
			assertFalse(joinB.isError());

			assertNotNull(spoke.nodeEventHub.knownReconnectToken("leave-spoke-ch", "collab-a"));
			assertNotNull(spoke.nodeEventHub.knownReconnectToken("leave-spoke-ch", "collab-b"));
			assertEquals(2, hub.nodeStore.listAgents("leave-spoke-ch", null, Set.of()).size());

			// 2. Happy path: collab-a calls leaveChannel on the Spoke -> forwards cached agentToken to Hub RPC BEFORE unbinding locally!
			String leaveJsonA = spoke.nodeTools.leaveChannel("leave-spoke-ch", null, "winding down shell", spokeConnA);
			assertEquals(1, mapper.readTree(leaveJsonA).path("memberCount").asInt());
			assertNull(spoke.nodeEventHub.knownReconnectToken("leave-spoke-ch", "collab-a"),
					"Local token cache must be unbound after leaveChannel RPC succeeds");

			// 3. Failure-retry path: take Hub offline -> leaveChannel for collab-b fails closed WITHOUT wiping local session/token, then succeeds once Hub returns!
			hub.close();
			hub = null;
			assertThrows(ToolCallException.class,
					() -> spoke.nodeTools.leaveChannel("leave-spoke-ch", null, "attempt during outage", spokeConnB));
			assertNotNull(spoke.nodeEventHub.knownReconnectToken("leave-spoke-ch", "collab-b"),
					"Failed leaveChannel RPC must NOT wipe local session/token state prematurely");

			hub = startTestClusterNode(hubDir, null, secret, true, 0, 0L);
			awaitMode(hub.nodeCluster, ClusterMode.HUB, 5_000L);
			spoke.nodeCluster.becomeSpoke(hub.nodeCluster.nodeId(), hub.baseUrl,
					hub.nodeCluster.currentHealth().epoch());

			String leaveJsonB = spoke.nodeTools.leaveChannel("leave-spoke-ch", null, "retry after hub recovery",
					spokeConnB);
			assertEquals(0, mapper.readTree(leaveJsonB).path("memberCount").asInt());
			assertNull(spoke.nodeEventHub.knownReconnectToken("leave-spoke-ch", "collab-b"));
			assertEquals(0, hub.nodeStore.listAgents("leave-spoke-ch", null, Set.of()).size());
		} finally {
			if (hub != null) {
				hub.close();
			}
		}
	}

	@Test
	void aSpokeKeepsAReclaimedSessionWhenTheRemovalArrivesLater(
		@org.junit.jupiter.api.io.TempDir
		Path dir) throws Exception {
		String secret = "spoke-reclaim-secret";
		String ch = "spoke-reclaim";
		var open = new AtomicReference<>(McpConnection.Status.IN_OPERATION);
		McpConnection before = stubMcpConnection("reclaim-before", false, open);
		McpConnection after = stubMcpConnection("reclaim-after", false, open);
		try (var hub = startTestClusterNode(dir.resolve("hub"), null, secret, true, 0, 0L);
				var spoke = startTestClusterNode(dir.resolve("spoke"), hub.baseUrl, secret, false, 0, 0L)) {
			hub.nodeStore.joinChannel(ch, "lead", "Lead", "agy", null, null, "COORDINATOR", false, null);
			var joined = spoke.nodeTools.joinChannel(ch, "worker", "Worker", "codex", null, null, null, null, null,
					false, null, null, null, null, null, 10, before, null);
			String token = mapper.readTree(((TextContent) joined.firstContent()).text()).path("reconnectToken")
					.asString();
			hub.nodeStore.markAgentOffline(ch, "worker", null, "stopped", System.currentTimeMillis());
			var removal = hub.nodeStore.removeOfflineAgent(ch, "worker", "operator", null, null, null);
			assertFalse(spoke.nodeTools.joinChannel(ch, "worker", "Worker", "codex", null, null, null, null, null,
					false, null, null, null, token, null, 10, after, null).isError());
			awaitConditionMs(6000, () -> spoke.nodeStore.latestEventSeq(ch) >= hub.nodeStore.latestEventSeq(ch));
			spoke.nodeEventHub.onReplicatedSnapshotApplied();
			// Whichever way the events came, this is the late one.
			spoke.nodeEventHub.unbindDepartedSession(removal);
			assertEquals(token, spoke.nodeEventHub.boundReconnectToken(after, ch, "worker"));
			assertTrue(spoke.nodeTools
					.updateStatus(ch, "BUSY", null, null, null, null, null, null, null, null, null, after, null)
					.contains("BUSY"));

			hub.nodeStore.markAgentOffline(ch, "worker", null, "stopped", System.currentTimeMillis());
			hub.nodeStore.removeOfflineAgent(ch, "worker", "operator", null, null, null);
			awaitConditionMs(6000, () -> spoke.nodeEventHub.knownReconnectToken(ch, "worker") == null);
			assertNull(spoke.nodeEventHub.boundReconnectToken(after, ch, "worker"));
		}
	}

	private static void awaitMode(TigerTeamClusterService svc, ClusterMode expected, long timeoutMs) throws Exception {
		long deadline = System.currentTimeMillis() + timeoutMs;
		while (System.currentTimeMillis() < deadline) {
			if (svc.mode() == expected) {
				return;
			}
			Thread.sleep(40);
		}
		assertEquals(expected, svc.mode(), "Mode did not converge; health=" + svc.currentHealth() + ", persisted="
				+ svc.store.readPersistedReplicaState() + ", voters=" + svc.store.listClusterVoters());
	}

	/** A new store votes only after it and enough others have confirmed the change. */
	private static void awaitVoters(int count, TestClusterNode ... nodes) throws Exception {
		awaitConditionMs(15000, () -> {
			for (var node : nodes) {
				var voters = node.nodeStore.listClusterVoters();
				if (voters.size() != count || voters.stream().anyMatch(v -> v.change() != null))
					return false;
			}
			return true;
		});
	}

	private static void awaitConditionMs(long timeoutMs, java.util.concurrent.Callable<Boolean> check)
			throws Exception {
		long deadline = System.currentTimeMillis() + timeoutMs;
		while (System.currentTimeMillis() < deadline) {
			if (Boolean.TRUE.equals(check.call())) {
				return;
			}
			Thread.sleep(40);
		}
		assertTrue(Boolean.TRUE.equals(check.call()), "Condition did not become true within " + timeoutMs + "ms");
	}

	private TestClusterNode openStoreOnly(Path dataDir) throws Exception {
		TigerTeamConfig cfg = buildNodeConfig(dataDir, null, null, false);
		TigerTeamStore s = new TigerTeamStore();
		s.mapper = mapper;
		s.config = cfg;
		s.applicationVersion = "0.7.0";
		s.init();
		return new TestClusterNode(s, null, null, null, null, -1, "");
	}

	private TigerTeamClusterService bootClusterAgainstExistingStoreForTest(TigerTeamStore existingStore, Path dataDir) {
		TigerTeamConfig cfg = buildNodeConfig(dataDir, null, "broken-store-secret", false);
		TigerTeamEventHub eh = new TigerTeamEventHub();
		eh.store = existingStore;
		eh.config = cfg;
		eh.mapper = mapper;
		eh.init();

		TigerTeamClusterService svc = new TigerTeamClusterService();
		svc.config = cfg;
		svc.store = existingStore;
		svc.eventHub = eh;
		svc.injectedMapper = mapper;
		svc.initWireMapper();
		svc.vertx = vertx;
		svc.applicationVersion = "0.7.0";
		svc.workerInstructions = "";
		svc.setTestBoundHttpPortOverride(59999);
		svc.onStart(null);
		return svc;
	}

	/** TT-12c §2.4.2: a Spoke forwards a signed request as it came, and answers as the Hub did. */
	@Test
	void aSpokeForwardsASignedRequestToTheHubAsItCame() throws Exception {
		Path root = Files.createTempDirectory(Files.createDirectories(Path.of("target", "test-data")), "signed-fwd-");
		String secret = "signed-forward-test";
		try (TestClusterNode hub = startTestClusterNode(root.resolve("hub"), null, secret, true, 0, 0L);
				TestClusterNode spoke = startTestClusterNode(root.resolve("spoke"), hub.baseUrl, secret, false, 0,
						0L)) {
			String cluster = hub.nodeStore.clusterId();
			hub.nodeStore.createChannel("fwd", "", "operator", "plan");
			long now = System.currentTimeMillis();
			var passkey = new OperatorTestKeys.Passkey("desk");
			var enroll = OperatorEnrollment.signed(OperatorEnrollmentTest.enrollRequest(passkey, cluster, 1, "", now),
					"request");
			var rootRow = OperatorEnrollment.verifiedRoot(enroll, cluster, 8089, now, 1, "");
			hub.nodeStore.enrollOperatorRoot(rootRow,
					OperatorEnrollment.operatorProof(rootRow.grantClaims(), enroll.proof()), conn -> {
					});
			spoke.nodeCluster.sendOrRecordHeartbeat();
			spoke.nodeCluster.syncSnapshotFromActiveHub();
			assertEquals(ClusterMode.SPOKE, spoke.nodeCluster.mode());

			ObjectNode c = OperatorTestKeys.common(passkey.keyId, "postMessage", System.currentTimeMillis());
			c.put("clusterId", cluster);
			c.put("channel", "fwd");
			c.put("kind", "DIRECTIVE");
			c.put("subject", "");
			c.put("bodySha256", OperatorProofs.sha256Hex("From the spoke".getBytes(StandardCharsets.UTF_8)));
			c.put("replyToSeq", 0);
			c.put("broadcast", false);
			c.putArray("mentions");
			ObjectNode request = OperatorEnrollmentTest.signed(passkey, c);
			request.putObject("payload").put("body", "From the spoke");
			String json = mapper.writeValueAsString(request);

			var answer = spoke.nodeCluster.operatorSignedAction(json, OperatorProofs.Origin.live(8089));
			assertEquals(Boolean.TRUE, answer.get("ok"), answer::toString);
			assertEquals(Boolean.FALSE, answer.get("replayed"));
			var stored = hub.nodeStore.pollEvents("fwd", 0, 100, null, null).getLast();
			assertEquals("From the spoke", stored.details().get("body"));
			assertNotNull(stored.details().get(OperatorEventMatcher.PROOF));
			// Only the signed receipt: the transport ID of the forwarded call writes none.
			try (var conn = java.sql.DriverManager
					.getConnection("jdbc:sqlite:" + root.resolve("hub").resolve("tigerteam.db"));
					var st = conn.createStatement();
					var rs = st.executeQuery("SELECT request_id FROM processed_requests WHERE op='postMessage'")) {
				List<String> ids = new ArrayList<>();
				while (rs.next())
					ids.add(rs.getString(1));
				assertEquals(List.of(c.get("requestId").asString()), ids);
			}

			// A lost answer: the same request again is answered from the receipt.
			var again = spoke.nodeCluster.operatorSignedAction(json, OperatorProofs.Origin.live(8089));
			assertEquals(Boolean.TRUE, again.get("replayed"), again::toString);
			assertEquals(1, hub.nodeStore.pollEvents("fwd", 0, 100, null, null).stream()
					.filter(e -> "From the spoke".equals(e.details().get("body"))).count());

			// The Hub's refusal comes back with its status and code. (A copy with the same claims is
			// answered from the receipt before its payload is looked at.)
			ObjectNode other = c.deepCopy();
			other.put("requestId", "req-" + UUID.randomUUID());
			ObjectNode changed = OperatorEnrollmentTest.signed(passkey, other);
			changed.putObject("payload").put("body", "Something else");
			var refused = spoke.nodeCluster.operatorSignedAction(mapper.writeValueAsString(changed),
					OperatorProofs.Origin.live(8089));
			assertEquals(Boolean.FALSE, refused.get("ok"));
			assertEquals(422, ((Number) refused.get("status")).intValue(), refused::toString);

			// What the Spoke can refuse itself never reaches the Hub.
			ObjectNode foreign = c.deepCopy();
			foreign.put("clusterId", UUID.randomUUID().toString());
			var local = spoke.nodeCluster.operatorSignedAction(
					mapper.writeValueAsString(OperatorEnrollmentTest.signed(passkey, foreign)),
					OperatorProofs.Origin.live(8089));
			assertEquals(400, ((Number) local.get("status")).intValue(), local::toString);
			assertEquals(413,
					((Number) spoke.nodeCluster.operatorSignedAction("{\"claims\":\"" + "a".repeat(17_000) + "\"}",
							OperatorProofs.Origin.live(8089)).get("status")).intValue());
		}
	}

	private TestClusterNode startTestClusterNode(
		Path dataDir, String optionalHubUrl, String authToken, boolean peerElectionRpcEnabled, int requestedPort,
		long initialFloorEpoch) throws Exception {
		return startNode(dataDir, optionalHubUrl, authToken, peerElectionRpcEnabled, requestedPort, initialFloorEpoch,
				false, Optional.of(0), null);
	}

	/** TIGERTEAM_OPERATOR_TLS of the nodes a test starts. */
	private static volatile String operatorTlsForTest = "auto";
	/** TIGERTEAM_LAN_BIND of the nodes a test starts. */
	private static volatile String lanBindForTest;

	private TestClusterNode startLanNode(Path dir, String hub, Optional<Integer> port) throws Exception {
		return startNode(dir, hub, "local-voter-test", true, 0, 0, true, port, "127.0.0.1");
	}

	private TestClusterNode startNode(
		Path dataDir, String optionalHubUrl, String authToken, boolean peerElectionRpcEnabled, int requestedPort,
		long initialFloorEpoch, boolean lan, Optional<Integer> lanPort, String advertisedHost) throws Exception {
		TigerTeamConfig cfg = buildNodeConfig(dataDir, optionalHubUrl, authToken, peerElectionRpcEnabled, lan, lanPort,
				advertisedHost);
		TigerTeamStore nodeStore = new TigerTeamStore();
		nodeStore.mapper = mapper;
		nodeStore.config = cfg;
		nodeStore.applicationVersion = "0.7.0";
		nodeStore.init();
		if (initialFloorEpoch > 1L) {
			nodeStore.allocateNextHubEpoch(initialFloorEpoch - 1L);
		}

		TigerTeamEventHub nodeEventHub = new TigerTeamEventHub();
		nodeEventHub.store = nodeStore;
		nodeEventHub.config = cfg;
		nodeEventHub.mapper = mapper;
		nodeEventHub.init();

		TigerTeamClusterService nodeCluster = new TigerTeamClusterService();
		nodeCluster.config = cfg;
		nodeCluster.store = nodeStore;
		nodeCluster.eventHub = nodeEventHub;
		nodeCluster.injectedMapper = mapper;
		nodeCluster.initWireMapper();
		nodeCluster.vertx = vertx;
		nodeCluster.applicationVersion = "0.7.0";
		nodeCluster.workerInstructions = "";

		Router router = Router.router(vertx);
		nodeCluster.registerClusterRoutes(router);
		io.vertx.core.http.HttpServer srv = vertx
				.createHttpServer(new HttpServerOptions().setHost("127.0.0.1").setPort(requestedPort))
				.requestHandler(router);
		srv.listen().toCompletionStage().toCompletableFuture().get(5, TimeUnit.SECONDS);
		int actualPort = srv.actualPort();
		nodeCluster.setTestBoundHttpPortOverride(actualPort);
		try {
			nodeCluster.onStart(null);
			nodeCluster.onHttpServerStart(null);
		} catch (RuntimeException startupFailure) {
			new TestClusterNode(nodeStore, nodeEventHub, nodeCluster, null, srv, actualPort, "").close();
			throw startupFailure;
		}

		TigerTeamTools nodeTools = new TigerTeamTools();
		nodeTools.cluster = nodeCluster;
		nodeTools.store = nodeStore;
		nodeTools.eventHub = nodeEventHub;
		nodeTools.mapper = mapper;
		nodeTools.applicationVersion = "0.7.0";

		return new TestClusterNode(nodeStore, nodeEventHub, nodeCluster, nodeTools, srv, actualPort,
				"http://127.0.0.1:" + actualPort);
	}

	private static TigerTeamConfig buildNodeConfig(
		Path dataDir, String optionalHubUrl, String authToken, boolean peerElectionRpcEnabled) {
		return buildNodeConfig(dataDir, optionalHubUrl, authToken, peerElectionRpcEnabled, false, Optional.of(0), null);
	}

	private static TigerTeamConfig buildNodeConfig(
		Path dataDir, String optionalHubUrl, String authToken, boolean peerElectionRpcEnabled, boolean lan,
		Optional<Integer> lanPort, String advertisedHost) {
		return new TigerTeamConfig() {
			@Override
			public String dataDir() {
				return dataDir.toAbsolutePath().toString();
			}

			@Override
			public boolean mirrorMarkdown() {
				return false;
			}

			@Override
			public boolean allowAgentCoordinatorClaim() {
				return true;
			}

			@Override
			public int maxWaitSeconds() {
				return 5;
			}

			@Override
			public Optional<String> hubUrl() {
				return Optional.ofNullable(optionalHubUrl);
			}

			@Override
			public Optional<String> authToken() {
				return Optional.ofNullable(authToken);
			}

			@Override
			public Optional<String> operatorToken() {
				return Optional.empty();
			}

			@Override
			public Optional<Boolean> lanEnabled() {
				return Optional.of(lan);
			}

			@Override
			public Optional<Integer> lanPort() {
				return lanPort;
			}

			@Override
			public Optional<String> lanAdvertiseHost() {
				return Optional.ofNullable(advertisedHost);
			}

			@Override
			public Optional<String> lanBind() {
				return Optional.ofNullable(lanBindForTest);
			}

			@Override
			public String operatorTls() {
				return operatorTlsForTest;
			}

			@Override
			public int aloneWaitSeconds() {
				return 0;
			}

			@Override
			public int aloneGoodbyeWaitSeconds() {
				return 0;
			}

			@Override
			public int aloneAdvertWaitSeconds() {
				return 0;
			}

			@Override
			public int aloneCallWaitSeconds() {
				return 0;
			}

			@Override
			public boolean clusterEnabled() {
				return true;
			}

			@Override
			public boolean peerElectionRpcEnabled() {
				return peerElectionRpcEnabled;
			}

			@Override
			public int discoveryTimeoutMs() {
				return 40;
			}

			@Override
			public int heartbeatIntervalSeconds() {
				return 1;
			}

			@Override
			public int leaseTimeoutSeconds() {
				return 4;
			}

			@Override
			public int offlineMemberTtlSeconds() {
				return 86400;
			}

			@Override
			public int reservedMemberTtlSeconds() {
				return 2592000;
			}

			@Override
			public int voterTtlDays() {
				return 30;
			}

			@Override
			public int offlineMemberStartupGraceSeconds() {
				return 900;
			}

			@Override
			public int lockDefaultTtlSeconds() {
				return 1800;
			}

			@Override
			public int lockMaxTtlSeconds() {
				return 86400;
			}

			@Override
			public int lockOfflineGraceSeconds() {
				return 30;
			}

			@Override
			public int approvalPendingSeconds() {
				return 1800;
			}

			@Override
			public int approvalGrantSeconds() {
				return 600;
			}

			@Override
			public int approvalDenyCooldownSeconds() {
				return 600;
			}

			@Override
			public int approvalCoordinatorTimeoutSeconds() {
				return 300;
			}

			@Override
			public int approvalMaxOpen() {
				return 8;
			}

			@Override
			public int approvalRetentionSeconds() {
				return 604800;
			}

			@Override
			public boolean approvalAllowRequiresOperatorToken() {
				return false;
			}

			@Override
			public Mdns mdns() {
				return new Mdns() {
					@Override
					public boolean enabled() {
						return false;
					}

					@Override
					public int port() {
						return 5353;
					}

					@Override
					public String group() {
						return "224.0.0.251";
					}

					@Override
					public int announceIntervalSeconds() {
						return 15;
					}
				};
			}
		};
	}

	private record TestClusterNode(TigerTeamStore nodeStore, TigerTeamEventHub nodeEventHub,
			TigerTeamClusterService nodeCluster, TigerTeamTools nodeTools, io.vertx.core.http.HttpServer httpServer,
			int port, String baseUrl) implements AutoCloseable {
		@Override
		public void close() {
			if (nodeCluster != null) {
				try {
					nodeCluster.onStop(null);
					nodeCluster.awaitStoppedForTest();
				} catch (Exception ignored) {
				}
			}
			if (nodeEventHub != null) {
				try {
					nodeEventHub.shutdown();
				} catch (Exception ignored) {
				}
			}
			if (httpServer != null) {
				try {
					httpServer.close().toCompletionStage().toCompletableFuture().get(2, TimeUnit.SECONDS);
				} catch (Exception ignored) {
				}
			}
			nodeStore.close();
			closed.add(nodeStore.dataDirPath());
		}
	}

	private static final java.util.Set<Path> closed = java.util.concurrent.ConcurrentHashMap.newKeySet();

	/** Two nodes can share a folder, so this runs when all are closed. */
	@org.junit.jupiter.api.AfterEach
	void deleteDatabases() throws Exception {
		for (Path dir : closed)
			ClusterTestNodes.deleteDatabase(dir);
		closed.clear();
	}

	private Response signedLoopbackClusterPost(String path, Object payload) {
		byte[] bodyBytes = mapper.writeValueAsBytes(payload);
		String secret = cluster.effectiveLoopbackClusterSecret();
		String ts = Long.toString(Instant.now().getEpochSecond());
		String nonce = TigerTeamTlsAndAuth.randomHex(16);
		String sig = TigerTeamTlsAndAuth.computeRequestSignature(secret, TigerTeamTlsAndAuth.LOOPBACK_CHANNEL_BINDING,
				"POST", path, ts, nonce, TigerTeamTlsAndAuth.sha256Hex(bodyBytes));
		return RestAssured.given().header("Content-Type", "application/json")
				.header(TigerTeamTlsAndAuth.HEADER_AUTH_TS, ts).header(TigerTeamTlsAndAuth.HEADER_AUTH_NONCE, nonce)
				.header(TigerTeamTlsAndAuth.HEADER_AUTH_SIG, sig).body(bodyBytes).post(path);
	}

	private AgentInfo findAgent(String channel, String agentId) {
		return store.listAgents(channel, null, eventHub.activeChannelAgentKeys()).stream()
				.filter(a -> agentId.equals(a.agentId())).findFirst().orElseThrow();
	}

	private static McpConnection stubMcpConnection(
		String id, boolean transientConn, AtomicReference<McpConnection.Status> statusRef) {
		return (McpConnection) Proxy.newProxyInstance(McpConnection.class.getClassLoader(),
				new Class<?>[] {McpConnection.class}, (proxy, method, args) -> switch (method.getName()) {
				case "id" -> id;
				case "status" -> statusRef.get();
				case "isTransient" -> transientConn;
				case "equals" -> proxy == args[0];
				case "hashCode" -> System.identityHashCode(proxy);
				case "toString" -> "StubMcpConnection[" + id + "]";
				default -> null;
				});
	}
}
