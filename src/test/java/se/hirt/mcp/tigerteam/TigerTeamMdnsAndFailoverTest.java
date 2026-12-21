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
import io.quarkiverse.mcp.server.ToolResponse;
import io.quarkus.test.junit.QuarkusTest;
import io.restassured.RestAssured;
import io.restassured.response.Response;
import io.vertx.core.Vertx;
import io.vertx.core.buffer.Buffer;
import io.vertx.core.http.HttpServerOptions;
import io.vertx.core.net.PfxOptions;
import jakarta.inject.Inject;
import org.junit.jupiter.api.Test;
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
import se.hirt.mcp.tigerteam.TigerTeamModel.NodeHeartbeatRequest;
import se.hirt.mcp.tigerteam.TigerTeamModel.NodeLeaseInfo;
import se.hirt.mcp.tigerteam.TigerTeamModel.ReplicatedChannelDump;
import se.hirt.mcp.tigerteam.TigerTeamModel.ReplicatedDocumentDump;
import se.hirt.mcp.tigerteam.TigerTeamModel.ReplicatedRevisionDump;

import java.lang.reflect.Proxy;
import java.net.Inet4Address;
import java.net.InetAddress;
import java.net.InetSocketAddress;
import java.net.ServerSocket;
import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.Set;
import java.util.concurrent.atomic.AtomicReference;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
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
					req.response().putHeader("Content-Type", "application/json").end(
							mapper.writeValueAsString(new HubHealth(primaryNodeId, ClusterMode.HUB, 5L, 3L, primaryUrl,
									primaryUrl, "Linux", "x86_64", "/remote-linux-box/.tigerteam-mcp", now)));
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

		// 2. Public WAN and CGNAT IPv4 addresses are never eligible for LAN mDNS or preferred LAN URL
		assertEquals(-1, TigerTeamMdnsService.classifyLanOrLoopbackIpv4((Inet4Address) InetAddress.getByName("8.8.8.8"),
				false, false));
		assertEquals(-1, TigerTeamMdnsService
				.classifyLanOrLoopbackIpv4((Inet4Address) InetAddress.getByName("203.0.113.42"), false, false));
		assertEquals(-1, TigerTeamMdnsService
				.classifyLanOrLoopbackIpv4((Inet4Address) InetAddress.getByName("100.64.0.5"), false, true));

		// 3. RFC 1918 site-local ranks ahead of 169.254/16 link-local, and real NICs rank ahead of virtual NICs
		assertEquals(1, TigerTeamMdnsService
				.classifyLanOrLoopbackIpv4((Inet4Address) InetAddress.getByName("192.168.1.1"), false, false));
		assertEquals(1, TigerTeamMdnsService
				.classifyLanOrLoopbackIpv4((Inet4Address) InetAddress.getByName("10.0.0.12"), false, false));
		assertEquals(1, TigerTeamMdnsService
				.classifyLanOrLoopbackIpv4((Inet4Address) InetAddress.getByName("172.20.4.5"), false, false));
		assertEquals(2, TigerTeamMdnsService
				.classifyLanOrLoopbackIpv4((Inet4Address) InetAddress.getByName("169.254.10.20"), false, false));
		assertEquals(3, TigerTeamMdnsService
				.classifyLanOrLoopbackIpv4((Inet4Address) InetAddress.getByName("172.17.0.1"), false, true));
		assertEquals(4, TigerTeamMdnsService
				.classifyLanOrLoopbackIpv4((Inet4Address) InetAddress.getByName("169.254.10.20"), false, true));
		assertEquals(5, TigerTeamMdnsService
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
		assertEquals(5, loopA.priority());
		var loopB = TigerTeamMdnsService.selectBestIpv4ForInterface(
				List.of(InetAddress.getByName("127.0.0.1"), InetAddress.getByName("203.0.113.42")), true, false);
		assertNotNull(loopB);
		assertEquals("127.0.0.1", loopB.ipv4().getHostAddress());
		assertEquals(5, loopB.priority());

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
