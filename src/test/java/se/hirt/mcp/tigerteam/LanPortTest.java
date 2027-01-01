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
import java.net.InetAddress;
import java.net.ServerSocket;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.file.Path;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.TimeUnit;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import io.vertx.core.http.HttpServer;
import se.hirt.mcp.tigerteam.LanPort.Holder;
import se.hirt.mcp.tigerteam.LanPort.Step;
import se.hirt.mcp.tigerteam.TigerTeamModel.ClusterMode;
import se.hirt.mcp.tigerteam.TigerTeamModel.HistorySide;
import se.hirt.mcp.tigerteam.TigerTeamModel.NodeHeartbeatRequest;
import se.hirt.mcp.tigerteam.TigerTeamModel.ReconcileReply;
import se.hirt.mcp.tigerteam.TigerTeamModel.ReconcileRequest;

import static org.junit.jupiter.api.Assertions.*;

/** One LAN port per machine. Nodes with the same directory are processes on one machine. */
class LanPortTest extends ClusterTestNodes {
	private int port;
	/** TIGERTEAM_LAN_PORT by node. Without an entry it is not set. */
	private final Map<Integer, Integer> fixed = new ConcurrentHashMap<>();
	private final Map<Integer, String> tokens = new ConcurrentHashMap<>();

	@BeforeEach
	void choosePort() throws Exception {
		// Never the real one: a server on this machine can have it.
		port = freePort();
		TigerTeamClusterService.defaultLanPort = port;
	}

	@AfterEach
	void restorePort() {
		TigerTeamClusterService.defaultLanPort = TigerTeamClusterService.DEFAULT_LAN_PORT;
	}

	private static int freePort() throws Exception {
		try (var socket = new ServerSocket(0, 1, InetAddress.getByName("127.0.0.1"))) {
			return socket.getLocalPort();
		}
	}

	@Override
	TigerTeamConfig configFor(int id, Path dir) {
		var usual = config(dir);
		return (TigerTeamConfig) Proxy.newProxyInstance(TigerTeamConfig.class.getClassLoader(),
				new Class<?>[] {TigerTeamConfig.class}, (proxy, method, args) -> switch (method.getName()) {
				case "lanEnabled" -> Optional.of(true);
				case "lanPort" -> Optional.ofNullable(fixed.get(id));
				case "authToken" -> Optional.of(tokens.getOrDefault(id, "merge-test"));
				default -> method.invoke(usual, args);
				});
	}

	private Node process(int id, int directory) throws Exception {
		var node = new Node(id, directory);
		nodes.add(node);
		return node;
	}

	private String url(int p) {
		return "https://127.0.0.1:" + p;
	}

	private static String voterUrl(Node on, Node of) {
		return on.store.listClusterVoters().stream()
				.filter(v -> v.storageInstanceId().equals(of.store.storageInstanceId())).findFirst()
				.map(TigerTeamModel.ClusterVoter::clusterUrl).orElse(null);
	}

	private static String notice(Node node) {
		return String.valueOf(node.cluster.getLocalClusterStatus().notice());
	}

	private static void set(Node node, String field, Object value) throws Exception {
		var f = TigerTeamClusterService.class.getDeclaredField(field);
		f.setAccessible(true);
		f.set(node.cluster, value);
	}

	private HttpServer otherProgram() throws Exception {
		var server = vertx.createHttpServer().requestHandler(request -> request.response().end("hello"));
		server.listen(port, "127.0.0.1").toCompletionStage().toCompletableFuture().get(5, TimeUnit.SECONDS);
		return server;
	}

	private static void close(HttpServer server) throws Exception {
		server.close().toCompletionStage().toCompletableFuture().get(5, TimeUnit.SECONDS);
	}

	/** Store 0 with a process that has the port, and another store on a port of its own. */
	private Node[] twoMachines() throws Exception {
		fixed.put(1, 0);
		return cluster(2);
	}

	// ── The decision ───────────────────────────────────────────────────────

	private static long s(long seconds) {
		return TimeUnit.SECONDS.toNanos(seconds);
	}

	@Test
	void aShortStandstillOpensNoRandomPort() {
		var rule = new LanPort();
		for (int at = 0; at <= 20; at += 5)
			assertEquals(Step.WAIT, rule.heard(Holder.SILENT, s(at)));
		assertEquals("", rule.notice(18089, "mac", 0));
		assertEquals(Step.NO_LISTENER, rule.heard(Holder.SIBLING, s(25)));
	}

	@Test
	void aSilentHolderCostsBothThirtySecondsAndSixFailures() {
		var slow = new LanPort();
		for (int i = 0; i < 5; i++)
			assertEquals(Step.WAIT, slow.heard(Holder.SILENT, s(10 * i)), "only " + (i + 1) + " failures");
		assertEquals(Step.RANDOM_PORT, slow.heard(Holder.SILENT, s(50)));
		var quick = new LanPort();
		for (int i = 0; i < 29; i++)
			assertEquals(Step.WAIT, quick.heard(Holder.SILENT, s(i)), "only " + i + " seconds");
		assertEquals(Step.RANDOM_PORT, quick.heard(Holder.SILENT, s(30)));
		assertEquals("Port 18089 on mac is used by another program. This server uses port 63479 instead. "
				+ "A firewall that allows only 18089 blocks it.", quick.notice(18089, "mac", 63479));
	}

	@Test
	void aSiblingThatAnsweredBeforeIsWaitedFor() {
		var rule = new LanPort();
		rule.heard(Holder.SIBLING, 0);
		for (int at = 5; at < 300; at += 5)
			assertEquals(Step.WAIT, rule.heard(Holder.SILENT, s(at)));
		assertEquals("Another TigerTeam process on mac holds port 18089, but has not answered for 30 seconds.",
				rule.notice(18089, "mac", 0));
		assertEquals(Step.RANDOM_PORT, rule.heard(Holder.OTHER, s(300)), "somebody else has the port now");
		rule.heard(Holder.SIBLING, s(305));
		rule.taken();
		assertEquals("", rule.notice(18089, "mac", 0));
	}

	// ── Who opens it ───────────────────────────────────────────────────────

	@Test
	void processesOfOneStoreOpenOnePort() throws Exception {
		var n = twoMachines();
		n[0].start();
		n[1].start();
		var sibling = process(2, 0);
		sibling.start();
		assertEquals(url(port), n[0].cluster.localLanTlsUrl());
		assertEquals("", sibling.cluster.localLanTlsUrl());
		assertTrue(sibling.cluster.withoutLanPort());
		await(() -> "no common Hub" + state(), 20, () -> (n[0].hub() || n[1].hub())
				&& url(port).equals(voterUrl(n[0], n[0])) && url(port).equals(voterUrl(n[1], n[0])));
		for (int i = 0; i < 3; i++) {
			sibling.cluster.sendOrRecordHeartbeat();
			assertEquals(url(port), voterUrl(n[0].hub() ? n[0] : n[1], n[0]));
		}
		assertFalse(sibling.hub());
		assertFalse(notice(sibling).contains("Port"), "this is the normal case");
	}

	@Test
	void theSuccessorOfAHubOnTheSameMachineHasItsAddress() throws Exception {
		var n = twoMachines();
		n[0].start();
		n[1].start();
		n[0].serve();
		var sibling = process(2, 0);
		sibling.start();
		joined(n[0], n[1]);
		n[0].halt();
		await(() -> "the port is not taken" + state(), 20,
				() -> url(port).equals(sibling.cluster.localLanTlsUrl()) && !sibling.cluster.withoutLanPort());
		await(() -> "no Hub" + state(), 25, () -> sibling.hub() || n[1].hub());
		await(() -> "not at its address" + state(), 15, () -> url(port).equals(voterUrl(n[1], sibling)));
		var h = n[1].cluster.probeHubHealthStrict(url(port));
		assertEquals(sibling.cluster.nodeId(), h.nodeId(), "the other store reaches the new process");
	}

	@Test
	void anotherProgramOnThePortCostsARandomPortAndSaysSo() throws Exception {
		var busy = otherProgram();
		try {
			var node = process(0, 0);
			node.start();
			assertFalse(node.cluster.withoutLanPort());
			String own = node.cluster.localLanTlsUrl();
			assertFalse(own.isEmpty() || own.endsWith(":" + port), own);
			assertTrue(
					notice(node).contains("Port " + port + " on ")
							&& notice(node).contains("is used by another program. This server uses port "),
					notice(node));
		} finally {
			close(busy);
		}
	}

	@Test
	void anotherStoreAndAnotherTokenAreSomebodyElse() throws Exception {
		tokens.put(2, "another-token");
		process(0, 0).start();
		for (var other : List.of(process(1, 1), process(2, 2))) {
			other.start();
			assertFalse(other.cluster.withoutLanPort());
			assertFalse(other.cluster.localLanTlsUrl().endsWith(":" + port));
			assertTrue(notice(other).contains("used by another program"), notice(other));
		}
	}

	@Test
	void aSilentHolderCostsNoRandomPortAtStart() throws Exception {
		try (var silent = new ServerSocket(port, 50, InetAddress.getByName("127.0.0.1"))) {
			var node = process(0, 0);
			node.start();
			assertTrue(node.cluster.withoutLanPort());
			assertFalse(node.hub(), "without a port it cannot be Hub");
			silent.close();
			await(() -> "the port is not taken" + state(), 15, () -> !node.cluster.withoutLanPort());
			assertEquals(url(port), node.cluster.localLanTlsUrl());
			await(() -> "no Hub" + state(), 15, node::hub);
		}
	}

	@Test
	void besideAnOlderProcessARandomPortIsUsedAsBefore() throws Exception {
		var older = process(0, 0);
		older.support = ClusterMerge.SINGLE_PORT - 1;
		older.start();
		var node = process(1, 0);
		node.start();
		assertFalse(node.cluster.withoutLanPort());
		assertFalse(node.cluster.localLanTlsUrl().endsWith(":" + port));
		assertFalse(notice(node).contains("another program"), notice(node));
	}

	@Test
	void aFixedPortIsSharedOnlyWithANewProcess() throws Exception {
		for (int i = 0; i < 4; i++)
			fixed.put(i, port);
		var first = process(0, 0);
		first.start();
		var second = process(1, 0);
		second.start();
		assertTrue(second.cluster.withoutLanPort());
		first.cluster.setReconcileSupportForTest(ClusterMerge.SINGLE_PORT - 1);
		assertThrows(IllegalStateException.class, () -> process(2, 0).start(), "beside an older process");
		assertThrows(IllegalStateException.class, () -> process(3, 3).start(), "beside another store");
	}

	@Test
	void aFixedPortWithoutAnAnswerFailsAtStart() throws Exception {
		fixed.put(0, port);
		try (var silent = new ServerSocket(port, 50, InetAddress.getByName("127.0.0.1"))) {
			assertThrows(IllegalStateException.class, () -> process(0, 0).start());
		}
	}

	@Test
	void theRandomPortClosesWhenASiblingHasTheRightOne() throws Exception {
		var n = twoMachines();
		n[1].start();
		n[1].serve();
		var busy = otherProgram();
		n[0].start();
		String random = n[0].cluster.localLanTlsUrl();
		assertFalse(random.endsWith(":" + port));
		joined(n[1], n[0]);
		close(busy);
		var holder = process(2, 0);
		holder.start();
		assertEquals(url(port), holder.cluster.localLanTlsUrl());
		n[0].cluster.checkLanPort();
		assertTrue(n[0].cluster.withoutLanPort());
		assertEquals("", n[0].cluster.localLanTlsUrl(), "not reported any more");
		assertEquals(n[0].cluster.nodeId(), n[1].cluster.probeHubHealthStrict(random).nodeId(), "still answers");
		await(() -> "the claim does not count" + state(), 10, () -> url(port).equals(voterUrl(n[1], holder)));
		await("the random port is still open", 15, () -> {
			try (var socket = new java.net.Socket()) {
				socket.connect(new java.net.InetSocketAddress("127.0.0.1", URI.create(random).getPort()), 200);
				return false;
			} catch (java.io.IOException closed) {
				return true;
			}
		});
	}

	@Test
	void aHubKeepsItsRandomPort() throws Exception {
		var busy = otherProgram();
		var hub = process(0, 0);
		hub.start();
		await("no Hub", 10, hub::hub);
		String random = hub.cluster.localLanTlsUrl();
		close(busy);
		var holder = process(1, 0);
		holder.start();
		assertEquals(url(port), holder.cluster.localLanTlsUrl());
		hub.cluster.checkLanPort();
		assertTrue(hub.hub());
		assertEquals(random, hub.cluster.localLanTlsUrl());
	}

	// ── Who can be Hub ─────────────────────────────────────────────────────

	/** The other machine is away, so a Hub starts only when somebody needs one. */
	private Node[] awayFromTheOtherMachine() throws Exception {
		limits = new WorkingAlone.Limits(1000, 1000, 1000, 20000);
		var n = twoMachines();
		n[0].start();
		var sibling = process(2, 0);
		sibling.start();
		assertTrue(sibling.cluster.withoutLanPort());
		return new Node[] {n[0], sibling};
	}

	@Test
	void aCallWithoutThePortStartsTheHubOnTheHolder() throws Exception {
		var n = awayFromTheOtherMachine();
		Thread.sleep(3500);
		assertFalse(n[0].hub() || n[1].hub(), "nobody needs one");
		n[1].write("from the process without the port");
		assertTrue(n[0].hub());
		assertFalse(n[1].hub());
		assertTrue(n[0].has("from the process without the port"));
	}

	@Test
	void withoutThePortNoEpochIsReservedOrStarted() throws Exception {
		var n = awayFromTheOtherMachine();
		long epoch = n[1].store.currentPersistedEpoch();
		assertFalse(n[1].cluster.reserveEpoch(epoch + 5));
		assertThrows(IllegalStateException.class, n[1].cluster::disableMdnsAndEnsureHubForTest);
		assertFalse(n[1].cluster.serveAlone());
		assertFalse(n[1].hub());
		assertEquals(epoch, n[1].store.currentPersistedEpoch(), "no epoch is used up");
	}

	@Test
	void theHolderReadsAgainWhetherTheCopyIsComplete() throws Exception {
		var n = awayFromTheOtherMachine();
		set(n[0], "verifiedReplicaReady", false);
		n[1].write("after the sibling completed the copy");
		assertTrue(n[0].hub());
	}

	@Test
	void anUnfinishedImportStillBlocksTheHolder() throws Exception {
		var n = awayFromTheOtherMachine();
		n[0].store.recordPendingSpokeTransition(n[0].store.currentPersistedEpoch() + 3, "somewhere", true);
		set(n[0], "verifiedReplicaReady", false);
		String reason = n[1].cluster.askPortHolder();
		assertTrue(reason.contains("This store has no complete copy of the channels yet."), reason);
		Thread.sleep(3000);
		assertFalse(n[0].hub() || n[1].hub());
	}

	private static ReconcileRequest needed(Node node, String storage) {
		return new ReconcileRequest(
				node.store.clusterId(), ClusterMerge.LOCAL_NEEDED, new HistorySide(storage, "someone",
						"http://127.0.0.1:1", null, null, null, null, null, null, null, null, null, null, null, null),
				null, null, null);
	}

	@Test
	void onlyASignedRequestOfThisStoreFromThisMachineCounts() throws Exception {
		var n = awayFromTheOtherMachine();
		String own = n[0].store.storageInstanceId();
		var merge = new ClusterMerge(n[0].cluster, n[0].store);
		assertEquals("BAD_REQUEST", merge.handle(needed(n[0], own), false).reason(), "another address");
		assertEquals("BAD_REQUEST", merge.handle(needed(n[0], "another-store"), true).reason());
		for (String step : List.of(ClusterMerge.EXCHANGE, ClusterMerge.NEEDED, ClusterMerge.CONTACT,
				ClusterMerge.PREPARE, ClusterMerge.YIELD, ClusterMerge.GRANT, ClusterMerge.LOOK)) {
			var request = new ReconcileRequest(n[0].store.clusterId(), step, needed(n[0], own).side(), null, null,
					null);
			assertEquals("BAD_REQUEST", merge.handle(request, true).reason(), step + " from the own store");
		}
		// Signed, but not over the LAN listener.
		ReconcileReply plain = n[1].cluster.reconcile(n[0].url, needed(n[0], own), 2000);
		assertEquals("BAD_REQUEST", plain.reason());
		try (var client = HttpClient.newBuilder().sslContext(TigerTeamTlsAndAuth.createClusterClientSslContext())
				.build()) {
			var unsigned = client.send(HttpRequest.newBuilder(URI.create(url(port) + ClusterMerge.PATH))
					.timeout(Duration.ofSeconds(5)).header("Content-Type", "application/json")
					.POST(HttpRequest.BodyPublishers.ofString(mapper.writeValueAsString(needed(n[0], own)))).build(),
					HttpResponse.BodyHandlers.ofString());
			assertEquals(401, unsigned.statusCode());
		}
		Thread.sleep(3000);
		assertFalse(n[0].hub(), "nobody asked");
		assertTrue(n[1].cluster.reconcile(url(port), needed(n[0], own), 3000).ok());
		await("the right request does count", 15, n[0]::hub);
	}

	// ── The address in the voter list ──────────────────────────────────────

	private static final long LEASE = 30_000;

	private static NodeHeartbeatRequest beat(String node, String url, Long claim, List<String> phone) {
		return new NodeHeartbeatRequest(node, ClusterMode.SPOKE, 1L, "http://127.0.0.1:1", "", "", List.of(), List.of(),
				"machine", url, "0.8.0", 2, "", null, ClusterMerge.SUPPORT, null, null, phone, claim);
	}

	private record Row(String node, String url, List<String> phone) {
	}

	private static Row row(TigerTeamStore store) {
		var v = store.listClusterVoters().stream().filter(x -> x.storageInstanceId().equals("machine")).findFirst()
				.orElseThrow();
		return new Row(v.nodeId(), v.clusterUrl(), v.operatorAddresses());
	}

	private static final String RIGHT = "https://192.168.1.9:18089", RANDOM = "https://192.168.1.9:63479";
	private static final List<String> PHONE = List.of("192.168.1.9:18089");

	private TigerTeamStore hubStore() throws Exception {
		var hub = process(0, 0);
		hub.store.upsertClusterVoter("machine", "earlier", "https://192.168.1.9:1");
		return hub.store;
	}

	@Test
	void anOlderSiblingDoesNotReplaceTheAddressOfTheOwner() throws Exception {
		var store = hubStore();
		long now = System.currentTimeMillis();
		// It came first and is alive.
		store.recordNodeHeartbeat(beat("older", RANDOM, null, List.of()), now, LEASE, true);
		assertEquals(RANDOM, row(store).url());
		store.recordNodeHeartbeat(beat("owner", RIGHT, 4L, PHONE), now + 1, LEASE, true);
		var right = new Row("owner", RIGHT, PHONE);
		assertEquals(right, row(store));
		store.recordNodeHeartbeat(beat("older", RANDOM, null, List.of()), now + 2, LEASE, true);
		store.recordNodeHeartbeat(beat("sibling", "http://127.0.0.1:8089", null, List.of()), now + 3, LEASE, true);
		assertEquals(right, row(store));
	}

	@Test
	void aLateHeartbeatOfThePreviousOwnerChangesNothing() throws Exception {
		var store = hubStore();
		long now = System.currentTimeMillis();
		store.recordNodeHeartbeat(beat("old", RANDOM, 4L, List.of("192.168.1.9:63479")), now, LEASE, true);
		store.recordNodeHeartbeat(beat("new", RIGHT, 5L, PHONE), now + 1000, LEASE, true);
		var right = new Row("new", RIGHT, PHONE);
		assertEquals(right, row(store), "although the lease of the previous owner is live");
		store.recordNodeHeartbeat(beat("old", RANDOM, 4L, List.of()), now + 20_000, LEASE, true);
		assertEquals(right, row(store));
		// If that had renewed the lease, a lower number would still be refused here.
		long after = now + 1000 + LEASE + 1;
		store.recordNodeHeartbeat(beat("restored", RANDOM, 1L, List.of()), after, LEASE, true);
		assertEquals(RANDOM, row(store).url(), "a restored database starts with a lower number");
		store.recordNodeHeartbeat(beat("new", RIGHT, 5L, PHONE), after + 1000, LEASE, true);
		assertEquals(right, row(store), "the real owner corrects it");
	}

	@Test
	void theNumberGrowsWithEachOwnerAndStaysOnThisMachine() throws Exception {
		var n = cluster(2);
		assertEquals(1, n[0].store.claimLanPort());
		assertEquals(2, n[0].store.claimLanPort());
		var snapshot = n[0].store.exportClusterSnapshot("earlier-0", 5);
		assertFalse(mapper.writeValueAsString(snapshot).toLowerCase().contains("lanowner"));
		n[1].store.importClusterSnapshotWithOutcome(snapshot);
		assertEquals(1, n[1].store.claimLanPort());
		assertEquals(3, n[0].store.claimLanPort());
	}
}
