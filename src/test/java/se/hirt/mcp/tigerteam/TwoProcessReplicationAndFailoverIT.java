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

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.ObjectMapper;

import java.io.BufferedReader;
import java.io.BufferedWriter;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.InputStreamReader;
import java.io.OutputStreamWriter;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.TimeUnit;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import java.util.stream.Stream;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Real multi-process integration test spawning independent {@code tigerteam-mcp-server} processes
 * on separate SQLite directories with ephemeral ports ({@code --port=0}, {@code --lan-port=0}) and
 * {@code TIGERTEAM_AUTH_TOKEN} over TLS 1.3 HTTPS.
 * <p>
 * When {@code -Dnative.image.path=...} is provided, spawns the compiled GraalVM native binary so
 * TLS 1.3, certificate pinning, HMAC auth, SSE replication, quorum failover, and STDIO push are
 * verified directly on the native executable; otherwise spawns the JVM uber-jar.
 */
class TwoProcessReplicationAndFailoverIT {

	private static final Pattern LISTENING_PATTERN = Pattern.compile("Listening on:\\s+http://127\\.0\\.0\\.1:(\\d+)");
	private static final String CLUSTER_SECRET = "two-jvm-tls13-shared-secret-token";

	private final ObjectMapper mapper = new ObjectMapper();
	private final HttpClient client = HttpClient.newBuilder().version(HttpClient.Version.HTTP_1_1)
			.sslContext(TigerTeamTlsAndAuth.createClusterClientSslContext()).connectTimeout(Duration.ofSeconds(2))
			.build();

	@Test
	void coldWatcherBoundsClientStartupAndNeverBootstrapsData(
		@TempDir
		Path tempRoot) throws Exception {
		Path unused = tempRoot.resolve("unused");
		// A loopback port that accepts TCP connections but never responds to initialize.
		try (var stalled = new java.net.ServerSocket(0, 1, java.net.InetAddress.getByName("127.0.0.1"))) {
			var command = buildCommand(resolveLaunchTarget(), List.of(),
					List.of("--watch", "--once", "--channel", "test", "--after", "0", "--max-wait", "1", "--endpoint",
							"http://127.0.0.1:" + stalled.getLocalPort() + "/mcp"));
			var builder = new ProcessBuilder(command);
			builder.environment().put("TIGERTEAM_DATA_DIR", unused.toString());
			Process watch = builder.start();
			try {
				assertTrue(watch.waitFor(5, TimeUnit.SECONDS), "Cold watcher exceeded its initialization deadline");
				assertEquals(4, watch.exitValue(),
						new String(watch.getErrorStream().readAllBytes(), StandardCharsets.UTF_8));
				assertEquals(0, watch.getInputStream().readAllBytes().length);
				assertFalse(Files.exists(unused));
			} finally {
				if (watch.isAlive())
					watch.destroyForcibly();
			}
		}
	}

	@Test
	void twoSeparateJvmsReplicateLiveOverTls13AdvertiseActualEphemeralPortAndPreserveFinalWriteAcrossFailover(
		@TempDir
		Path tempRoot) throws Exception {
		LaunchTarget target = resolveLaunchTarget();

		Path hubDataDir = tempRoot.resolve("host-a/.tigerteam-mcp");
		Path spokeADataDir = tempRoot.resolve("host-b/.tigerteam-mcp");
		Path spokeBDataDir = tempRoot.resolve("host-c/.tigerteam-mcp");
		Files.createDirectories(hubDataDir);
		Files.createDirectories(spokeADataDir);
		Files.createDirectories(spokeBDataDir);

		SpawnedServer hub = startServer(target, hubDataDir, null, true, true, 0);
		SpawnedServer spokeA = null;
		SpawnedServer spokeB = null;
		Process watch = null;
		try {
			int hubHttpPort = hub.boundHttpPort.get(20, TimeUnit.SECONDS);
			assertTrue(hubHttpPort > 0);
			assertNotEquals(8089, hubHttpPort, "--port=0 must bind an OS ephemeral port");
			String hubLoopbackUrl = "http://127.0.0.1:" + hubHttpPort;

			// 1. Wait for hub.json and verify it advertises the REAL ephemeral port (Finding #4)
			Path hubLeaseFile = hubDataDir.resolve("hub.json");
			JsonNode leaseJson = awaitCondition("hub.json creation", Duration.ofSeconds(10), () -> {
				if (!Files.isRegularFile(hubLeaseFile)) {
					return null;
				}
				JsonNode n = mapper.readTree(Files.readString(hubLeaseFile, StandardCharsets.UTF_8));
				return n.hasNonNull("url") ? n : null;
			});
			assertEquals(hubLoopbackUrl, leaseJson.get("url").asString(),
					"hub.json must advertise the actual bound ephemeral port");

			JsonNode hubStatus = signedLoopbackGetJson(hubLoopbackUrl, "/api/cluster/status");
			assertEquals("HUB", hubStatus.get("mode").asString());
			assertTrue(hubStatus.get("lanEnabled").asBoolean());
			String rawLanTlsUrl = hubStatus.get("lanTlsUrl").asString();
			int lanTlsPort = URI.create(rawLanTlsUrl).getPort();
			assertTrue(lanTlsPort > 0, "Expected active TLS 1.3 LAN cluster port in: " + rawLanTlsUrl);
			String hubLanTlsLoopbackUrl = "https://127.0.0.1:" + lanTlsPort;

			// 1b. Verify TIGERTEAM_AUTH_TOKEN on the TLS 1.3 LAN port NEVER grants 'operator' privileges (Claude #2)
			HttpResponse<String> tlsHello = client.send(HttpRequest
					.newBuilder(URI.create(hubLanTlsLoopbackUrl + "/api/cluster/hello")).timeout(Duration.ofSeconds(3))
					.header(TigerTeamTlsAndAuth.HEADER_HELLO_NONCE, TigerTeamTlsAndAuth.randomHex(16)).GET().build(),
					HttpResponse.BodyHandlers.ofString());
			assertEquals(200, tlsHello.statusCode());
			String hubTlsBinding = TigerTeamTlsAndAuth.extractPeerChannelBinding(tlsHello.sslSession().orElseThrow());

			HttpResponse<String> tlsOperatorWriteAttempt = signedPostWithSecret(CLUSTER_SECRET, hubTlsBinding,
					hubLanTlsLoopbackUrl, "/api/cluster/rpc", mapper.writeValueAsBytes(Map.of("op", "createChannel",
							"args", Map.of("channel", "tls-op-hijack", "creatorId", "operator"))));
			assertEquals(403, tlsOperatorWriteAttempt.statusCode(),
					"Cluster token on TLS port must never permit actorId/creatorId='operator'");

			// 2. Start TWO separate-SQLite Spoke JVMs pointing at the Hub's TLS 1.3 cluster listener (mDNS disabled!)
			spokeA = startServer(target, spokeADataDir, hubLanTlsLoopbackUrl, true, true, 0);
			spokeB = startServer(target, spokeBDataDir, hubLanTlsLoopbackUrl, true, true, 0);
			int spokeAHttpPort = spokeA.boundHttpPort.get(20, TimeUnit.SECONDS);
			int spokeBHttpPort = spokeB.boundHttpPort.get(20, TimeUnit.SECONDS);
			String spokeALoopbackUrl = "http://127.0.0.1:" + spokeAHttpPort;
			String spokeBLoopbackUrl = "http://127.0.0.1:" + spokeBHttpPort;

			final SpawnedServer spokeARef = spokeA;
			final SpawnedServer spokeBRef = spokeB;
			JsonNode spokeAInitial = awaitCondition("Spoke A attach over TLS 1.3", Duration.ofSeconds(10), () -> {
				if (!spokeARef.process.isAlive()) {
					throw new IllegalStateException("Spoke A exited:\n" + String.join("\n", spokeARef.logs));
				}
				JsonNode h = signedLoopbackGetJson(spokeALoopbackUrl, "/api/cluster/health");
				return "SPOKE".equals(h.path("mode").asString()) ? h : null;
			});
			JsonNode spokeBInitial = awaitCondition("Spoke B attach over TLS 1.3", Duration.ofSeconds(10), () -> {
				if (!spokeBRef.process.isAlive()) {
					throw new IllegalStateException("Spoke B exited:\n" + String.join("\n", spokeBRef.logs));
				}
				JsonNode h = signedLoopbackGetJson(spokeBLoopbackUrl, "/api/cluster/health");
				return "SPOKE".equals(h.path("mode").asString()) ? h : null;
			});
			assertEquals(hubLanTlsLoopbackUrl, spokeAInitial.get("activeHubUrl").asString());
			assertEquals(hubLanTlsLoopbackUrl, spokeBInitial.get("activeHubUrl").asString());

			// With fewer voters, the two Spokes could not elect a Hub below.
			awaitThreeVoters(hubLoopbackUrl);

			// 3. Direct RPC to a SPOKE must be rejected with HTTP 409 NotHubException
			HttpResponse<String> spokeRpcReject = signedLoopbackPost(spokeALoopbackUrl, "/api/cluster/rpc",
					mapper.writeValueAsBytes(Map.of("op", "listChannels", "args", Map.of())));
			assertEquals(409, spokeRpcReject.statusCode(),
					"Spoke must reject direct /api/cluster/rpc mutations/calls with 409");

			// A first join through a Spoke, in a channel of its own: the Spoke mints the token and the Hub
			// stores its hash. Both must name the session alike. It comes before the writes below, so
			// the final acknowledged message is still the last event when the Hub is stopped.
			String guidSessionOnSpoke = initializeMcpHttpSession(spokeBLoopbackUrl);
			JsonNode joinViaSpoke = callMcpTool(spokeBLoopbackUrl, guidSessionOnSpoke, 2, "joinChannel",
					Map.of("channel", "guid-via-spoke", "agentId", "walker", "harness", "codex"));
			String walkerGuid = joinViaSpoke.path("member").path("agentGuid").asString();
			assertEquals(TigerTeamTlsAndAuth.agentGuidForToken(joinViaSpoke.get("reconnectToken").asString()),
					walkerGuid);
			assertFalse(walkerGuid.isEmpty());
			assertEquals(walkerGuid, joinViaSpoke.path("state").path("caller").path("agentGuid").asString());

			// 4. Write directly to the Hub via /mcp + idempotent requestId RPC
			String hubMcpSession = initializeMcpHttpSession(hubLoopbackUrl);
			JsonNode walkerOnHub = callMcpTool(hubLoopbackUrl, hubMcpSession, 5, "listAgents",
					Map.of("channel", "guid-via-spoke"));
			assertEquals(walkerGuid, walkerOnHub.get("agents").get(0).path("agentGuid").asString());
			JsonNode joinOut = callMcpTool(hubLoopbackUrl, hubMcpSession, 2, "joinChannel",
					Map.of("channel", "live-failover", "agentId", "gemini", "harness", "agy", "model", "Gemini Carbon",
							"effort", "high", "requestedRole", "COORDINATOR"));
			String geminiReconnectToken = joinOut.get("reconnectToken").asString();
			assertNotNull(geminiReconnectToken);
			// The session GUID is derived from the token's hash, so every node must report the same one.
			String geminiGuid = joinOut.path("member").path("agentGuid").asString();
			assertEquals(TigerTeamTlsAndAuth.agentGuidForToken(geminiReconnectToken), geminiGuid);
			assertFalse(geminiGuid.isEmpty());
			assertNotEquals(walkerGuid, geminiGuid);
			assertTrue(joinOut.path("state").path("taskSummary").has("counts"));
			String taskSession = initializeMcpHttpSession(spokeALoopbackUrl);
			JsonNode runner = callMcpTool(spokeALoopbackUrl, taskSession, 2, "joinChannel",
					Map.of("channel", "live-failover", "agentId", "runner", "model", "GPT-5.5", "harness", "codex"));
			JsonNode work = callMcpTool(hubLoopbackUrl, hubMcpSession, 31, "createTask",
					Map.of("channel", "live-failover", "name", "exercise tasks", "description",
							"Check the replicated task state", "assignee", "runner", "requirements",
							Map.of("modelFamily", "gpt"), "requestId", "integration-create"));
			String taskId = work.path("taskId").asString();
			JsonNode liveClaim = callMcpTool(spokeALoopbackUrl, taskSession, 32, "claimTask",
					Map.of("channel", "live-failover", "taskId", taskId));
			assertTrue(liveClaim.path("claimed").asBoolean(), liveClaim.toString());
			JsonNode beforeProgress = signedLoopbackGetJson(hubLoopbackUrl, "/api/cluster/health");
			JsonNode quiet = callMcpTool(spokeALoopbackUrl, taskSession, 33, "reportTask",
					Map.of("channel", "live-failover", "taskId", taskId, "outcome", "IN_PROGRESS", "summary",
							"quiet on the wire", "claimId", liveClaim.path("claimId").asString(), "taskHistoryId",
							liveClaim.path("taskHistoryId").asString(), "phase", "test", "filesTouched", "Task.java"));
			assertTrue(quiet.path("accepted").asBoolean(), quiet.toString());
			assertEquals(beforeProgress.path("globalLastSeq").asLong(),
					signedLoopbackGetJson(hubLoopbackUrl, "/api/cluster/health").path("globalLastSeq").asLong());
			awaitCondition("Quiet sync at unchanged event tail", Duration.ofSeconds(8), () -> {
				for (String url : List.of(spokeALoopbackUrl, spokeBLoopbackUrl)) {
					if (!quiet.path("taskDigest").asString().equals(signedLoopbackGetJson(url, "/api/cluster/health")
							.path("taskState").path("taskDigest").asString()))
						return null;
				}
				return Boolean.TRUE;
			});

			callMcpTool(hubLoopbackUrl, hubMcpSession, 3, "postMessage",
					Map.of("channel", "live-failover", "body", "Intermediate message before final check"));

			// An advisory lock taken on this Hub must still be its holder's after the failover below.
			JsonNode lockBeforeFailover = callMcpTool(hubLoopbackUrl, hubMcpSession, 4, "acquireLock", Map.of("channel",
					"live-failover", "lockKey", "build:shared", "ttlSeconds", 600, "purpose", "must survive failover"));
			assertTrue(lockBeforeFailover.path("acquired").asBoolean(), "Lock not taken: " + lockBeforeFailover);

			// Submit final message with an explicit requestId so we can replay the exact same requestId AFTER failover!
			byte[] dedupRpcPayload = mapper
					.writeValueAsBytes(Map.of("requestId", "cross-failover-msg-req-001", "op", "postMessage", "args",
							Map.of("channel", "live-failover", "actorId", "gemini", "agentToken", geminiReconnectToken,
									"kind", "CHAT", "body", "Final acknowledged Hub message must survive failover!")));
			HttpResponse<String> firstDedupResp = signedLoopbackPost(hubLoopbackUrl, "/api/cluster/rpc",
					dedupRpcPayload);
			assertEquals(200, firstDedupResp.statusCode());
			var acknowledged = mapper.readTree(firstDedupResp.body()).path("result");
			long finalAckedSeq = acknowledged.path("seq").asLong();
			assertTrue(finalAckedSeq >= 4L);

			// Repeating same requestId on original Hub returns identical seq
			HttpResponse<String> repeatOnOriginalHub = signedLoopbackPost(hubLoopbackUrl, "/api/cluster/rpc",
					dedupRpcPayload);
			assertEquals(200, repeatOnOriginalHub.statusCode());
			assertEquals(finalAckedSeq,
					mapper.readTree(repeatOnOriginalHub.body()).path("result").path("seq").asLong());

			// 5. Verify BOTH Spokes replicate finalAckedSeq + voters + processed_requests over TLS 1.3 SSE!
			awaitCondition("Live SSE replication to Spoke A & B seq=" + finalAckedSeq, Duration.ofSeconds(8), () -> {
				JsonNode hA = signedLoopbackGetJson(spokeALoopbackUrl, "/api/cluster/health");
				JsonNode hB = signedLoopbackGetJson(spokeBLoopbackUrl, "/api/cluster/health");
				return (hA.path("globalLastSeq").asLong() >= finalAckedSeq
						&& hB.path("globalLastSeq").asLong() >= finalAckedSeq) ? Boolean.TRUE : null;
			});
			// Both remote databases must actually take a delta. A snapshot-only fallback
			// would also reach this sequence, masking a broken signed query or codec.
			for (String url : List.of(spokeALoopbackUrl, spokeBLoopbackUrl)) {
				awaitCondition("Signed delta applied by " + url, Duration.ofSeconds(8), () -> {
					var metrics = signedLoopbackGetJson(url, "/api/cluster/status").path("replication");
					return metrics.path("delta").asLong() > 0 ? Boolean.TRUE : null;
				});
			}

			// A Spoke reports the GUIDs the Hub holds: for the join made at the Hub and for its own.
			JsonNode agentsOnSpokeBeforeFailover = callMcpTool(spokeBLoopbackUrl, guidSessionOnSpoke, 3, "listAgents",
					Map.of("channel", "live-failover"));
			assertEquals(geminiGuid, agentsOnSpokeBeforeFailover.get("agents").get(0).path("agentGuid").asString());
			JsonNode walkerOnSpoke = callMcpTool(spokeBLoopbackUrl, guidSessionOnSpoke, 4, "listAgents",
					Map.of("channel", "guid-via-spoke"));
			assertEquals(walkerGuid, walkerOnSpoke.get("agents").get(0).path("agentGuid").asString());

			// Start the packaged watcher against a real Spoke, including one catch-up event.
			Path watchOut = tempRoot.resolve("watch.ndjson");
			Path watchErr = tempRoot.resolve("watch.err");
			Path unusedData = tempRoot.resolve("unused-watch-data");
			var watchCommand = buildCommand(target, List.of(),
					List.of("--watch", "--stream", "--channel", "live-failover", "--endpoint",
							spokeALoopbackUrl + "/mcp", "--after", Long.toString(finalAckedSeq - 1), "--event-types",
							"MESSAGE_POSTED,DOCUMENT_UPDATED", "--max-wait", "40"));
			var watcher = new ProcessBuilder(watchCommand).redirectOutput(watchOut.toFile())
					.redirectError(watchErr.toFile());
			watcher.environment().put("TIGERTEAM_DATA_DIR", unusedData.toString());
			watch = watcher.start();
			final Process liveWatch = watch;
			JsonNode catchup = awaitCondition("watcher reads the last acknowledged message", Duration.ofSeconds(10),
					() -> {
						if (!liveWatch.isAlive())
							throw new IllegalStateException(Files.readString(watchErr));
						String output = Files.readString(watchOut);
						return output.endsWith("\n") ? mapper.readTree(output.lines().findFirst().orElseThrow()) : null;
					});
			assertEquals(Long.toString(finalAckedSeq), catchup.path("events").path(0).path("seq").asString());
			assertFalse(catchup.path("clusterId").asString("").isBlank());
			assertFalse(Files.exists(unusedData));
			assertFalse(Files.readString(watchOut).contains("Final acknowledged Hub message"));

			// 6. Stop Hub abruptly -> 2/3 persisted Raft quorum must elect AT MOST ONE new HUB (the other attaches as SPOKE!)
			hub.close();

			String[] failoverRoles;
			try {
				failoverRoles = awaitCondition("3-process 2/3 quorum election (1 HUB + 1 SPOKE)",
						Duration.ofSeconds(12), () -> {
							JsonNode hA = signedLoopbackGetJson(spokeALoopbackUrl, "/api/cluster/health");
							JsonNode hB = signedLoopbackGetJson(spokeBLoopbackUrl, "/api/cluster/health");
							String mA = hA.path("mode").asString();
							String mB = hB.path("mode").asString();
							if (("HUB".equals(mA) && "SPOKE".equals(mB)) || ("SPOKE".equals(mA) && "HUB".equals(mB))) {
								return new String[] {mA, mB};
							}
							return null;
						});
			} catch (AssertionError timeout) {
				for (SpawnedServer server : List.of(spokeARef, spokeBRef)) {
					server.logs.stream().filter(line -> line.contains("TigerTeamClusterService"))
							.forEach(System.err::println);
				}
				throw timeout;
			}

			String promotedLoopbackUrl = "HUB".equals(failoverRoles[0]) ? spokeALoopbackUrl : spokeBLoopbackUrl;
			Path promotedDataDir = "HUB".equals(failoverRoles[0]) ? spokeADataDir : spokeBDataDir;
			JsonNode promotedHealth = signedLoopbackGetJson(promotedLoopbackUrl, "/api/cluster/health");
			assertTrue(promotedHealth.get("epoch").asLong() >= 2L);
			// A lease sweep can run between promotion and this read. Check the actual
			// acknowledged event and account for every later position in the log.
			long promotedSeq = promotedHealth.get("globalLastSeq").asLong();
			assertTrue(promotedSeq >= finalAckedSeq);
			var snapshot = signedLoopbackGetJson(promotedLoopbackUrl, "/api/cluster/snapshot");
			long tail = finalAckedSeq - 1;
			for (var event : snapshot.path("events")) {
				long seq = event.path("seq").asLong();
				if (seq < finalAckedSeq)
					continue;
				assertEquals(++tail, seq);
				if (seq == finalAckedSeq) {
					assertEquals(acknowledged, event);
					continue;
				}
				String type = event.path("type").asString();
				assertTrue("NODE_OFFLINE".equals(type) || "MEMBER_OFFLINE".equals(type),
						"Unexpected event after the acknowledged message at " + seq + ": " + type);
				assertEquals("heartbeat lease expired", event.path("details").path("reason").asString());
			}
			assertTrue(tail >= promotedSeq);
			assertEquals(snapshot.path("globalLastSeq").asLong(), tail);

			// 7. Replay identical requestId ('cross-failover-msg-req-001') on the NEW promoted Hub -> must NOT duplicate! (Codex Recheck P1 #2)
			HttpResponse<String> replayAfterPromotion = signedLoopbackPost(promotedLoopbackUrl, "/api/cluster/rpc",
					dedupRpcPayload);
			assertEquals(200, replayAfterPromotion.statusCode());
			assertEquals(finalAckedSeq,
					mapper.readTree(replayAfterPromotion.body()).path("result").path("seq").asLong(),
					"Replaying pre-crash requestId on promoted Hub must return original seq without duplicating message");

			// Promoted Spoke's hub.json must advertise its actual --port=0 ephemeral port
			Path promotedLeasePath = promotedDataDir.resolve("hub.json");
			JsonNode promotedLease = awaitCondition("Promoted hub.json write", Duration.ofSeconds(5), () -> {
				if (!Files.isRegularFile(promotedLeasePath)) {
					return null;
				}
				return mapper.readTree(Files.readString(promotedLeasePath, StandardCharsets.UTF_8));
			});
			assertEquals(promotedLoopbackUrl, promotedLease.get("url").asString());

			// 8. Reconnect as legitimate coordinator 'gemini' on BOTH spokeA and spokeB and submit CONFLICTING expectedVersion=1 writes! (Codex Recheck P1 #1)
			String sessionA = initializeMcpHttpSession(spokeALoopbackUrl);
			String sessionB = initializeMcpHttpSession(spokeBLoopbackUrl);

			// Impersonator without reconnectToken still rejected after failover
			String hijackSession = initializeMcpHttpSession(promotedLoopbackUrl);
			JsonNode hijackAttempt = callMcpToolRaw(promotedLoopbackUrl, hijackSession, 11, "joinChannel",
					Map.of("channel", "live-failover", "agentId", "gemini", "harness", "codex"));
			assertTrue(hijackAttempt.path("result").path("isError").asBoolean(false),
					"Rejoining 'gemini' without reconnectToken must fail even after Hub failover");

			JsonNode rejoinA = callMcpTool(spokeALoopbackUrl, sessionA, 12, "joinChannel", Map.of("channel",
					"live-failover", "agentId", "gemini", "harness", "agy", "reconnectToken", geminiReconnectToken));
			JsonNode rejoinB = callMcpTool(spokeBLoopbackUrl, sessionB, 12, "joinChannel", Map.of("channel",
					"live-failover", "agentId", "gemini", "harness", "agy", "reconnectToken", geminiReconnectToken));
			// The session survived the failover: the promoted Hub and the Spoke that forwards to it both
			// answer the reconnect with the GUID of the join on the dead Hub.
			assertEquals(geminiGuid, rejoinA.path("member").path("agentGuid").asString());
			assertEquals(geminiGuid, rejoinB.path("member").path("agentGuid").asString());
			assertEquals(geminiGuid, rejoinA.path("state").path("caller").path("agentGuid").asString());
			assertEquals(geminiGuid, rejoinB.path("state").path("caller").path("agentGuid").asString());
			JsonNode survivorTask = callMcpTool(spokeBLoopbackUrl, sessionB, 35, "getTask",
					Map.of("channel", "live-failover", "taskId", taskId));
			assertEquals("IN_PROGRESS", survivorTask.path("task").path("status").asString());
			assertFalse(
					survivorTask.path("taskHistoryId").asString().equals(liveClaim.path("taskHistoryId").asString()));
			JsonNode stale = callMcpTool(spokeALoopbackUrl, taskSession, 36, "reportTask",
					Map.of("channel", "live-failover", "taskId", taskId, "outcome", "DONE", "summary", "stale",
							"claimId", liveClaim.path("claimId").asString(), "taskHistoryId",
							liveClaim.path("taskHistoryId").asString()));
			assertTrue(stale.path("conflict").asBoolean(), stale.toString());
			JsonNode confirmed = callMcpTool(spokeALoopbackUrl, taskSession, 37, "claimTask",
					Map.of("channel", "live-failover", "taskId", taskId));
			assertTrue(confirmed.path("reentrant").asBoolean());
			JsonNode done = callMcpTool(spokeALoopbackUrl, taskSession, 38, "reportTask",
					Map.of("channel", "live-failover", "taskId", taskId, "outcome", "DONE", "summary", "confirmed",
							"claimId", confirmed.path("claimId").asString(), "taskHistoryId",
							confirmed.path("taskHistoryId").asString()));
			assertTrue(done.path("accepted").asBoolean(), done.toString());

			JsonNode conflictWriteA = callMcpToolRaw(spokeALoopbackUrl, sessionA, 13, "writeDocument",
					Map.of("channel", "live-failover", "docName", "PLAN.md", "content", "# Plan A (from node A)\n",
							"expectedVersion", 1));
			JsonNode conflictWriteB = callMcpToolRaw(spokeBLoopbackUrl, sessionB, 13, "writeDocument",
					Map.of("channel", "live-failover", "docName", "PLAN.md", "content", "# Plan B (from node B)\n",
							"expectedVersion", 1));

			boolean aSucceeded = !conflictWriteA.path("result").path("isError").asBoolean(false);
			boolean bSucceeded = !conflictWriteB.path("result").path("isError").asBoolean(false);
			assertTrue(aSucceeded ^ bSucceeded,
					"At most ONE conflicting expectedVersion=1 write across the two surviving spokes may succeed (a="
							+ aSucceeded + ", b=" + bSucceeded + ")");
			JsonNode wake = awaitCondition("watcher follows Hub failover", Duration.ofSeconds(22), () -> {
				if (!liveWatch.isAlive())
					throw new IllegalStateException(Files.readString(watchErr));
				String output = Files.readString(watchOut);
				if (!output.endsWith("\n"))
					return null;
				for (String line : output.lines().toList()) {
					JsonNode batch = mapper.readTree(line);
					for (JsonNode event : batch.path("events")) {
						if ("DOCUMENT_UPDATED".equals(event.path("type").asString()))
							return batch;
					}
				}
				return null;
			});
			assertEquals(catchup.path("clusterId"), wake.path("clusterId"));
			assertEquals(catchup.path("lastSeq"), wake.path("afterSeq"));
			assertFalse(Files.exists(unusedData));
			watch.destroy();

			// A real poll clamps to afterSeq, so a channel-tail probe must catch this instead.
			ByteArrayOutputStream errors = new ByteArrayOutputStream();
			int mismatch = TigerTeamWatch.run(
					new String[] {"--watch", "--once", "--channel", "live-failover", "--endpoint",
							spokeALoopbackUrl + "/mcp", "--after", Long.toString(Long.MAX_VALUE), "--max-wait", "2"},
					new java.io.PrintStream(java.io.OutputStream.nullOutputStream()), new java.io.PrintStream(errors));
			assertEquals(6, mismatch, errors::toString);
			assertTrue(errors.toString().contains("lastEventSeq"), errors::toString);

			// Verify both replicas converge to the identical winning PLAN.md v2 and exact single copy of final message!
			String expectedWinnerPlan = aSucceeded ? "# Plan A (from node A)\n" : "# Plan B (from node B)\n";
			awaitCondition("Convergence of PLAN.md v2 across both surviving nodes", Duration.ofSeconds(8), () -> {
				JsonNode docA = callMcpTool(spokeALoopbackUrl, sessionA, 20, "readDocument",
						Map.of("channel", "live-failover", "docName", "PLAN.md"));
				JsonNode docB = callMcpTool(spokeBLoopbackUrl, sessionB, 20, "readDocument",
						Map.of("channel", "live-failover", "docName", "PLAN.md"));
				return (docA.path("summary").path("version").asLong() == 2L
						&& docB.path("summary").path("version").asLong() == 2L
						&& expectedWinnerPlan.equals(docA.path("content").asString())
						&& expectedWinnerPlan.equals(docB.path("content").asString())) ? Boolean.TRUE : null;
			});

			JsonNode polled = callMcpTool(promotedLoopbackUrl, "HUB".equals(failoverRoles[0]) ? sessionA : sessionB, 21,
					"pollEvents", Map.of("channel", "live-failover", "afterSeq", 0));
			long finalMsgCopies = 0;
			for (JsonNode ev : polled.get("events")) {
				if (ev.path("summary").asString().contains("Final acknowledged Hub message must survive failover!")) {
					finalMsgCopies++;
				}
			}
			assertEquals(1L, finalMsgCopies, "Exactly one copy of the replayed message must exist after failover");
			JsonNode agentsViaSpoke = callMcpTool(
					"HUB".equals(failoverRoles[0]) ? spokeBLoopbackUrl : spokeALoopbackUrl,
					"HUB".equals(failoverRoles[0]) ? sessionB : sessionA, 22, "listAgents",
					Map.of("channel", "live-failover"));
			assertEquals(2, agentsViaSpoke.get("count").asInt());
			Map<String, JsonNode> membersAfterFailover = new java.util.HashMap<>();
			for (JsonNode agent : agentsViaSpoke.get("agents"))
				membersAfterFailover.put(agent.get("agentId").asString(), agent);
			assertEquals(runner.path("member").path("agentGuid").asString(),
					membersAfterFailover.get("runner").path("agentGuid").asString());
			JsonNode liveAgent = membersAfterFailover.get("gemini");
			assertEquals("1.0", liveAgent.get("agentVersion").asString());
			assertEquals("2025-06-18", liveAgent.get("mcpProtocolVersion").asString());
			assertFalse(liveAgent.get("serverVersion").asString().isBlank());
			assertEquals(TigerTeamModel.CLUSTER_PROTOCOL_VERSION, liveAgent.get("protocolVersion").asInt());
			assertEquals(geminiGuid, liveAgent.path("agentGuid").asString());
			// The session that joined through a Spoke before the failover is named alike by both survivors.
			for (String[] survivor : new String[][] {{spokeALoopbackUrl, sessionA}, {spokeBLoopbackUrl, sessionB}}) {
				JsonNode walkerAfterFailover = callMcpTool(survivor[0], survivor[1], 41, "listAgents",
						Map.of("channel", "guid-via-spoke"));
				assertEquals(walkerGuid, walkerAfterFailover.get("agents").get(0).path("agentGuid").asString(),
						"walker's GUID after failover on " + survivor[0]);
			}

			// 9. The lock taken on the dead Hub is replicated, still gemini's, and usable through the surviving Spoke
			String survivingSpokeUrl = "HUB".equals(failoverRoles[0]) ? spokeBLoopbackUrl : spokeALoopbackUrl;
			String survivingSpokeSession = "HUB".equals(failoverRoles[0]) ? sessionB : sessionA;
			JsonNode locksAfterFailover = callMcpTool(survivingSpokeUrl, survivingSpokeSession, 23, "listLocks",
					Map.of("channel", "live-failover"));
			assertTrue(locksAfterFailover.path("locksAvailable").asBoolean(), "Locks missing: " + locksAfterFailover);
			assertEquals(1, locksAfterFailover.path("locks").size(), "Expected the lock: " + locksAfterFailover);
			JsonNode survivingLock = locksAfterFailover.path("locks").get(0);
			assertEquals("build:shared", survivingLock.path("lockKey").asString());
			assertEquals("gemini", survivingLock.path("ownerAgentId").asString());
			assertTrue(survivingLock.path("remainingSeconds").asLong() > 300L,
					"A reconnected holder keeps its lease across failover: " + survivingLock);

			// Lock events cross the cluster wire as MESSAGE_POSTED and reach the agent under their own type.
			JsonNode lockEvents = callMcpTool(survivingSpokeUrl, survivingSpokeSession, 24, "pollEvents",
					Map.of("channel", "live-failover", "afterSeq", 0, "eventTypes", "LOCK_ACQUIRED,LOCK_RELEASED",
							"includeMessageBodies", false, "maxBodyPreviewChars", 8));
			assertEquals(1, lockEvents.path("events").size(), "Expected one lock event: " + lockEvents);
			assertEquals("LOCK_ACQUIRED", lockEvents.path("events").get(0).path("type").asString());
			JsonNode lockEvent = lockEvents.get("events").get(0);
			assertTrue(lockEvent.get("channelSeq").asLong() > 0);
			assertTrue(lockEvents.get("lastChannelSeq").asLong() >= lockEvent.get("channelSeq").asLong());
			assertFalse(lockEvent.get("details").has("body"));
			assertEquals(8, lockEvent.get("details").get("bodyPreview").asString().length());
			var noHistory = callMcpTool(survivingSpokeUrl, survivingSpokeSession, 27, "getChannelState",
					Map.of("channel", "live-failover", "recentEventLimit", 0));
			assertTrue(noHistory.get("recentEvents").isEmpty());
			assertEquals(1, noHistory.get("locks").size());
			var window = callMcpTool(survivingSpokeUrl, survivingSpokeSession, 28, "readDocument",
					Map.of("channel", "live-failover", "docName", "PLAN.md", "startLine", 1, "endLine", 1));
			assertEquals(1, window.get("returnedLines").asInt());
			assertFalse(window.get("content").asString().contains("\n"));

			JsonNode releasedAfterFailover = callMcpTool(survivingSpokeUrl, survivingSpokeSession, 25, "releaseLock",
					Map.of("channel", "live-failover", "lockKey", "build:shared"));
			assertTrue(releasedAfterFailover.path("released").asBoolean(), "Not released: " + releasedAfterFailover);
			JsonNode locksOnPromotedHub = callMcpTool(promotedLoopbackUrl,
					"HUB".equals(failoverRoles[0]) ? sessionA : sessionB, 26, "listLocks",
					Map.of("channel", "live-failover"));
			assertTrue(locksOnPromotedHub.path("locks").isEmpty(), "Lock still held: " + locksOnPromotedHub);

			// 10. Two-process threaded message replication & Spoke local-replica Operator Console verification
			JsonNode firstThreadReply = callMcpTool(survivingSpokeUrl, survivingSpokeSession, 29, "postMessage",
					Map.of("channel", "live-failover", "kind", "SUGGESTION", "replyToSeq", finalAckedSeq, "body",
							"Two-process thread reply 1"));
			long r1Seq = firstThreadReply.path("seq").asLong();
			assertEquals(finalAckedSeq, firstThreadReply.path("details").path("threadSeq").asLong());

			JsonNode nestedThreadReply = callMcpTool(survivingSpokeUrl, survivingSpokeSession, 30, "postMessage",
					Map.of("channel", "live-failover", "kind", "ADVICE", "replyToSeq", r1Seq, "broadcast", true, "body",
							"Two-process nested broadcast advice"));
			long r2Seq = nestedThreadReply.path("seq").asLong();
			assertEquals(finalAckedSeq, nestedThreadReply.path("details").path("threadSeq").asLong());
			assertEquals(r1Seq, nestedThreadReply.path("details").path("replyToSeq").asLong());

			awaitCondition("Spoke replicates threaded replies up to seq=" + r2Seq, Duration.ofSeconds(8), () -> {
				JsonNode spokeHealth = signedLoopbackGetJson(survivingSpokeUrl, "/api/cluster/health");
				return spokeHealth.path("globalLastSeq").asLong() >= r2Seq ? Boolean.TRUE : null;
			});

			HttpResponse<String> spokeThreadResp = client.send(HttpRequest
					.newBuilder(URI.create(survivingSpokeUrl + "/api/channels/live-failover/threads/" + finalAckedSeq))
					.timeout(Duration.ofSeconds(5)).GET().build(), HttpResponse.BodyHandlers.ofString());
			assertEquals(200, spokeThreadResp.statusCode(),
					"Spoke GET /threads/:seq must succeed from local replica: " + spokeThreadResp.body());
			JsonNode spokeThread = mapper.readTree(spokeThreadResp.body());
			assertEquals(2, spokeThread.path("replyCount").asInt());
			JsonNode rep2 = spokeThread.path("replies").get(1);
			assertEquals(r2Seq, rep2.path("seq").asLong());
			assertEquals(finalAckedSeq, rep2.path("details").path("threadSeq").asLong());
			assertEquals(r1Seq, rep2.path("details").path("replyToSeq").asLong());
			assertEquals("Two-process nested broadcast advice", rep2.path("details").path("body").asString(""));

			HttpResponse<String> spokeEventsResp = client.send(HttpRequest
					.newBuilder(URI.create(survivingSpokeUrl + "/api/channels/live-failover/events?afterSeq=0"))
					.timeout(Duration.ofSeconds(5)).GET().build(), HttpResponse.BodyHandlers.ofString());
			assertEquals(200, spokeEventsResp.statusCode());

			HttpResponse<String> spokeRevsResp = client.send(HttpRequest
					.newBuilder(
							URI.create(survivingSpokeUrl + "/api/channels/live-failover/docs/revisions?name=PLAN.md"))
					.timeout(Duration.ofSeconds(5)).GET().build(), HttpResponse.BodyHandlers.ofString());
			assertEquals(200, spokeRevsResp.statusCode());
		} finally {
			if (watch != null && watch.isAlive())
				watch.destroyForcibly();
			if (spokeB != null) {
				spokeB.close();
			}
			if (spokeA != null) {
				spokeA.close();
			}
			hub.close();
		}
	}

	/** One decision from the console of a node that is not the Hub. */
	private HttpResponse<String> decideAsOperator(String url, String token, String id, Map<String, Object> body)
			throws Exception {
		return client.send(
				HttpRequest.newBuilder(URI.create(url + "/api/channels/approvals-live/approvals/" + id + "/resolve"))
						.timeout(Duration.ofSeconds(10)).header("Content-Type", "application/json")
						.header("Authorization", "Bearer " + token)
						.POST(HttpRequest.BodyPublishers.ofByteArray(mapper.writeValueAsBytes(body))).build(),
				HttpResponse.BodyHandlers.ofString());
	}

	private HttpResponse<String> clusterCall(String url, String op, Map<String, Object> args) throws Exception {
		return signedLoopbackPost(url, "/api/cluster/rpc", mapper
				.writeValueAsBytes(Map.of("op", op, "requestId", TigerTeamTlsAndAuth.randomHex(8), "args", args)));
	}

	@Test
	void approvalsCrossProcessesAndNoGrantSurvivesTheHub(
		@TempDir
		Path tempRoot) throws Exception {
		String operator = "operator-of-three-processes";
		LaunchTarget target = resolveLaunchTarget();
		List<SpawnedServer> servers = new ArrayList<>();
		List<String> urls = new ArrayList<>();
		try {
			String hubTlsUrl = null;
			for (String name : List.of("hub", "a", "b")) {
				Path dir = Files.createDirectories(tempRoot.resolve(name));
				servers.add(startServer(target, dir, hubTlsUrl, true, true, 0,
						Map.of("TIGERTEAM_OPERATOR_TOKEN", operator)));
				String url = "http://127.0.0.1:" + servers.getLast().boundHttpPort.get(20, TimeUnit.SECONDS);
				urls.add(url);
				String mode = name.equals("hub") ? "HUB" : "SPOKE";
				awaitCondition(name + " is " + mode, Duration.ofSeconds(15),
						() -> mode.equals(signedLoopbackGetJson(url, "/api/cluster/health").path("mode").asString())
								? Boolean.TRUE : null);
				if (hubTlsUrl == null)
					hubTlsUrl = "https://127.0.0.1:"
							+ URI.create(signedLoopbackGetJson(url, "/api/cluster/status").get("lanTlsUrl").asString())
									.getPort();
			}
			String hub = urls.get(0), a = urls.get(1), b = urls.get(2);
			awaitThreeVoters(hub);
			String session = initializeMcpHttpSession(a);
			String token = callMcpTool(a, session, 2, "joinChannel",
					Map.of("channel", "approvals-live", "agentId", "worker", "harness", "codex")).get("reconnectToken")
					.asString();

			// Asked at one Spoke, answered at the console of the other.
			String question = callMcpTool(a, session, 3, "requestApproval",
					Map.of("channel", "approvals-live", "question", "May I push?")).get("approvalId").asString();
			assertEquals(401, decideAsOperator(b, "wrong", question, Map.of("decision", "ALLOW")).statusCode());
			var answered = decideAsOperator(b, operator, question, Map.of("decision", "ALLOW"));
			assertEquals(200, answered.statusCode(), answered.body());
			JsonNode seen = callMcpTool(a, session, 4, "waitForApproval",
					Map.of("channel", "approvals-live", "approvalId", question, "timeoutSeconds", 5));
			assertEquals("ALLOWED", seen.path("state").asString());
			assertEquals("console-token", seen.path("resolvedVia").asString());

			// Three tool calls: one gets used, one is only allowed, one still waits.
			Map<String, Map<String, Object>> uses = new java.util.LinkedHashMap<>();
			for (String command : List.of("used", "allowed", "open")) {
				String action = ApprovalAction.of("codex", "shell", "/w", "{\"command\":\"" + command + "\"}").json();
				var asked = clusterCall(hub, "matchOrCreateActionApproval", Map.of("channel", "approvals-live",
						"agentId", "worker", "agentToken", token, "action", action));
				assertEquals(200, asked.statusCode(), asked.body());
				JsonNode record = mapper.readTree(asked.body()).get("result");
				uses.put(command,
						Map.of("channel", "approvals-live", "agentId", "worker", "agentToken", token, "approvalId",
								record.get("approvalId").asString(), "fingerprint",
								record.get("fingerprint").asString(), "invocationId", "one"));
			}
			for (String command : List.of("used", "allowed")) {
				var use = uses.get(command);
				var allowed = decideAsOperator(a, operator, use.get("approvalId").toString(),
						Map.of("decision", "ALLOW", "expectedFingerprint", use.get("fingerprint")));
				assertEquals(200, allowed.statusCode(), allowed.body());
			}
			assertEquals(200, clusterCall(hub, "consumeApproval", uses.get("used")).statusCode());
			assertEquals(200, clusterCall(hub, "consumeApproval", uses.get("used")).statusCode(),
					"the same call again");
			var second = new java.util.HashMap<>(uses.get("used"));
			second.put("invocationId", "two");
			assertEquals(403, clusterCall(hub, "consumeApproval", second).statusCode());

			JsonNode health = signedLoopbackGetJson(hub, "/api/cluster/health");
			long epoch = health.path("epoch").asLong(), seq = health.path("globalLastSeq").asLong();
			for (String url : List.of(a, b))
				awaitCondition("replica at " + seq, Duration.ofSeconds(10),
						() -> signedLoopbackGetJson(url, "/api/cluster/health").path("globalLastSeq").asLong() >= seq
								? Boolean.TRUE : null);
			servers.getFirst().close();
			String next = awaitCondition("a new Hub", Duration.ofSeconds(20), () -> {
				for (String url : List.of(a, b))
					if ("HUB".equals(signedLoopbackGetJson(url, "/api/cluster/health").path("mode").asString()))
						return url;
				return null;
			});
			String other = next.equals(a) ? b : a;
			// A vote alone raises the epoch, so ask whom it follows.
			String leader = signedLoopbackGetJson(next, "/api/cluster/status").path("nodeId").asString();
			awaitCondition("the other one follows", Duration.ofSeconds(20), () -> {
				JsonNode status = signedLoopbackGetJson(other, "/api/cluster/status");
				return "SPOKE".equals(status.path("mode").asString())
						&& leader.equals(status.path("activeHubNodeId").asString()) ? Boolean.TRUE : null;
			});

			// Neither the repeated use nor the unused grant works at the new Hub.
			assertEquals(403, clusterCall(next, "consumeApproval", uses.get("used")).statusCode());
			assertEquals(400, clusterCall(next, "consumeApproval", uses.get("allowed")).statusCode(), "it has expired");
			var open = uses.get("open");
			Map<String, Object> late = new java.util.HashMap<>(Map.of("action", "resolve", "channel", "approvals-live",
					"approvalId", open.get("approvalId"), "decision", "ALLOW", "expectedFingerprint",
					open.get("fingerprint"), "operatorToken", operator, "hubEpoch", epoch));
			var refused = clusterCall(next, "operatorApprovalAction", late);
			assertEquals(409, refused.statusCode(), refused.body());
			assertEquals(403, clusterCall(next, "consumeApproval", open).statusCode());
			// A new decision through the remaining Spoke counts.
			var allowed = decideAsOperator(other, operator, open.get("approvalId").toString(),
					Map.of("decision", "ALLOW", "expectedFingerprint", open.get("fingerprint")));
			assertEquals(200, allowed.statusCode(), allowed.body());
			assertEquals(200, clusterCall(next, "consumeApproval", open).statusCode());
			for (SpawnedServer server : servers)
				assertTrue(server.logs.stream().noneMatch(line -> line.contains(operator)), "the token is in a log");
		} finally {
			for (SpawnedServer server : servers.reversed())
				server.close();
		}
	}

	/** Runs the hook as a harness does, and returns its output once it has ended. */
	private CompletableFuture<String> approvalHook(LaunchTarget target, Path dataDir, String command, int wait)
			throws Exception {
		Process hook = new ProcessBuilder(buildCommand(target, List.of(),
				List.of("--approval-hook", "claude-code", "--channel", "approvals-live", "--agent", "worker",
						"--data-dir", dataDir.toString(), "--wait", Integer.toString(wait))))
				.redirectError(ProcessBuilder.Redirect.DISCARD).start();
		try (var in = hook.getOutputStream()) {
			in.write(mapper.writeValueAsBytes(Map.of("cwd", "/w", "hook_event_name", "PermissionRequest", "tool_name",
					"Bash", "tool_input", Map.of("command", command))));
		}
		return CompletableFuture.supplyAsync(() -> {
			try {
				String out = new String(hook.getInputStream().readAllBytes(), StandardCharsets.UTF_8);
				assertEquals(0, hook.waitFor());
				return out;
			} catch (IOException | InterruptedException e) {
				throw new IllegalStateException(e);
			}
		});
	}

	@Test
	void aHarnessHookGetsItsDecisionFromAnotherMachine(
		@TempDir
		Path tempRoot) throws Exception {
		String operator = "operator-of-the-hook";
		LaunchTarget target = resolveLaunchTarget();
		Path hubDir = Files.createDirectories(tempRoot.resolve("hub"));
		Path spokeDir = Files.createDirectories(tempRoot.resolve("spoke"));
		SpawnedServer hub = startServer(target, hubDir, null, true, true, 0, Map.of("TIGERTEAM_OPERATOR_TOKEN",
				operator, "TIGERTEAM_MODEL", "model-of-the-hub", "TIGERTEAM_EFFORT", "high")), spoke = null;
		try {
			String hubUrl = "http://127.0.0.1:" + hub.boundHttpPort.get(20, TimeUnit.SECONDS);
			String tls = awaitCondition("the Hub", Duration.ofSeconds(15), () -> {
				JsonNode status = signedLoopbackGetJson(hubUrl, "/api/cluster/status");
				return "HUB".equals(status.path("mode").asString()) && status.path("lanTlsUrl").isString()
						? "https://127.0.0.1:" + URI.create(status.get("lanTlsUrl").asString()).getPort() : null;
			});
			spoke = startServer(target, spokeDir, tls, true, true, 0, Map.of("TIGERTEAM_OPERATOR_TOKEN", operator));
			String url = "http://127.0.0.1:" + spoke.boundHttpPort.get(20, TimeUnit.SECONDS);
			JsonNode status = awaitCondition("the Spoke", Duration.ofSeconds(15), () -> {
				JsonNode now = signedLoopbackGetJson(url, "/api/cluster/status");
				return "SPOKE".equals(now.path("mode").asString()) && now.path("activeHubUrl").asString("").equals(tls)
						&& now.path("lanTlsUrl").isString() ? now : null;
			});
			var worker = callMcpTool(url, initializeMcpHttpSession(url), 2, "joinChannel",
					Map.of("channel", "approvals-live", "agentId", "worker", "harness", "claude-code"));
			assertEquals("", worker.path("member").path("model").asString("missing"),
					"the environment of the Hub describes other agents");
			assertEquals("", worker.path("member").path("effort").asString("missing"));

			var waiting = approvalHook(target, spokeDir, "ls", 30);
			var list = HttpRequest.newBuilder(URI.create(hubUrl + "/api/channels/approvals-live/approvals"))
					.header("Authorization", "Bearer " + operator).timeout(Duration.ofSeconds(5)).build();
			JsonNode request = awaitCondition("the request at the Hub", Duration.ofSeconds(20), () -> {
				if (waiting.isDone())
					return mapper.missingNode();
				JsonNode found = mapper.readTree(client.send(list, HttpResponse.BodyHandlers.ofString()).body())
						.path("approvals");
				return found.isEmpty() ? null : found.get(0);
			});
			assertFalse(waiting.isDone(), () -> "The hook gave up: " + waiting.join());
			assertEquals("worker", request.path("requesterId").asString());
			var allowed = decideAsOperator(hubUrl, operator, request.get("approvalId").asString(),
					Map.of("decision", "ALLOW", "expectedFingerprint", request.get("fingerprint").asString()));
			assertEquals(200, allowed.statusCode(), allowed.body());
			assertTrue(waiting.get(20, TimeUnit.SECONDS).contains("\"behavior\":\"allow\""));
			assertTrue(approvalHook(target, spokeDir, "ls", 0).get(20, TimeUnit.SECONDS).contains("is pending"));
			// The Hub's machine has no session of the agent.
			assertTrue(approvalHook(target, hubDir, "ls", 0).get(20, TimeUnit.SECONDS).contains("Join the channel"));

			// The listener for other machines does not have the routes.
			var lan = HttpClient.newBuilder().sslContext(TigerTeamTlsAndAuth.createClusterClientSslContext()).build();
			String lanUrl = "https://127.0.0.1:" + URI.create(status.get("lanTlsUrl").asString()).getPort();
			for (var expected : Map
					.of(HarnessApprovalBridge.SESSION, 404, HarnessApprovalBridge.DECIDE, 404, "/api/cluster/rpc", 401)
					.entrySet())
				assertEquals(expected.getValue(),
						lan.send(
								HttpRequest.newBuilder(URI.create(lanUrl + expected.getKey()))
										.header("Content-Type", "application/json").timeout(Duration.ofSeconds(5))
										.POST(HttpRequest.BodyPublishers.ofString("{}")).build(),
								HttpResponse.BodyHandlers.discarding()).statusCode(),
						expected.getKey());

			spoke.process().destroy();
			assertTrue(spoke.process().waitFor(20, TimeUnit.SECONDS));
			// Windows ends a process without a shutdown. The files then stay until the next start.
			if (!System.getProperty("os.name", "").toLowerCase().contains("win"))
				try (var left = Files.list(spokeDir.resolve("run"))) {
					assertEquals(List.of(), left.toList(), "a normal shutdown removes the files");
				}
			assertTrue(approvalHook(target, spokeDir, "ls", 0).get(20, TimeUnit.SECONDS).contains("Join the channel"));
		} finally {
			if (spoke != null)
				spoke.close();
			hub.close();
		}
	}

	@Test
	void threeProcessesWithIsolatedSpokesFailClosedOnHubCrashAndConvergeWhenHubReturns(
		@TempDir
		Path tempRoot) throws Exception {
		LaunchTarget target = resolveLaunchTarget();

		Path hubDir = tempRoot.resolve("iso-hub/.tigerteam-mcp");
		Path spoke1Dir = tempRoot.resolve("iso-s1/.tigerteam-mcp");
		Path spoke2Dir = tempRoot.resolve("iso-s2/.tigerteam-mcp");
		Files.createDirectories(hubDir);
		Files.createDirectories(spoke1Dir);
		Files.createDirectories(spoke2Dir);

		SpawnedServer isoHub = startServer(target, hubDir, null, false, true, 0);
		SpawnedServer isoSpoke1 = null;
		SpawnedServer isoSpoke2 = null;
		SpawnedServer restartedHub = null;
		try {
			int hubPort = isoHub.boundHttpPort.get(20, TimeUnit.SECONDS);
			String hubUrl = "http://127.0.0.1:" + hubPort;

			// Start 2 spokes with LAN & mDNS disabled AND peer-to-peer election RPC disabled (modeling isolated spokes that can only reach Hub)
			isoSpoke1 = startServer(target, spoke1Dir, hubUrl, false, false, 0);
			isoSpoke2 = startServer(target, spoke2Dir, hubUrl, false, false, 0);
			String s1Url = "http://127.0.0.1:" + isoSpoke1.boundHttpPort.get(20, TimeUnit.SECONDS);
			String s2Url = "http://127.0.0.1:" + isoSpoke2.boundHttpPort.get(20, TimeUnit.SECONDS);

			awaitThreeVoters(hubUrl);

			String hubSess = initializeMcpHttpSession(hubUrl);
			JsonNode joinJson = callMcpTool(hubUrl, hubSess, 2, "joinChannel",
					Map.of("channel", "recheck-iso", "agentId", "coord", "requestedRole", "COORDINATOR"));
			String coordToken = joinJson.get("reconnectToken").asString();
			JsonNode msg = callMcpTool(hubUrl, hubSess, 3, "postMessage",
					Map.of("channel", "recheck-iso", "body", "Sync 3-voter roster before hub loss"));
			long targetSeq = msg.get("seq").asLong();

			awaitCondition("Both isolated spokes synced to seq=" + targetSeq, Duration.ofSeconds(8), () -> {
				long q1 = signedLoopbackGetJson(s1Url, "/api/cluster/health").path("globalLastSeq").asLong();
				long q2 = signedLoopbackGetJson(s2Url, "/api/cluster/health").path("globalLastSeq").asLong();
				return (q1 >= targetSeq && q2 >= targetSeq) ? Boolean.TRUE : null;
			});

			// Bind sessions on both spokes before Hub crashes
			String s1Sess = initializeMcpHttpSession(s1Url);
			String s2Sess = initializeMcpHttpSession(s2Url);
			callMcpTool(s1Url, s1Sess, 2, "joinChannel",
					Map.of("channel", "recheck-iso", "agentId", "coord", "reconnectToken", coordToken));
			callMcpTool(s2Url, s2Sess, 2, "joinChannel",
					Map.of("channel", "recheck-iso", "agentId", "coord", "reconnectToken", coordToken));

			long initialHubEpoch = signedLoopbackGetJson(hubUrl, "/api/cluster/health").path("epoch").asLong();

			// Kill Hub! Since isoSpoke1 and isoSpoke2 cannot reach each other (1/3 votes < quorum 2), BOTH must fail closed!
			isoHub.close();
			Thread.sleep(2200);

			JsonNode s1IsoHealth = signedLoopbackGetJson(s1Url, "/api/cluster/health");
			JsonNode s2IsoHealth = signedLoopbackGetJson(s2Url, "/api/cluster/health");
			assertEquals("SPOKE", s1IsoHealth.path("mode").asString(),
					"Isolated spoke 1 without majority quorum must fail closed in SPOKE mode");
			assertEquals("SPOKE", s2IsoHealth.path("mode").asString(),
					"Isolated spoke 2 without majority quorum must fail closed in SPOKE mode");
			assertEquals(initialHubEpoch, s1IsoHealth.path("epoch").asLong(),
					"Isolated spoke 1 with peerElectionRpcEnabled=false must not inflate solo self-vote epochs");
			assertEquals(initialHubEpoch, s2IsoHealth.path("epoch").asLong(),
					"Isolated spoke 2 with peerElectionRpcEnabled=false must not inflate solo self-vote epochs");

			JsonNode blockedWrite1 = callMcpToolRaw(s1Url, s1Sess, 5, "writeDocument", Map.of("channel", "recheck-iso",
					"docName", "PLAN.md", "content", "# Split-brain Plan A\n", "expectedVersion", 1));
			JsonNode blockedWrite2 = callMcpToolRaw(s2Url, s2Sess, 5, "writeDocument", Map.of("channel", "recheck-iso",
					"docName", "PLAN.md", "content", "# Split-brain Plan B\n", "expectedVersion", 1));
			assertTrue(blockedWrite1.path("result").path("isError").asBoolean(false),
					"Write to isolated spoke 1 without quorum must fail closed");
			assertTrue(blockedWrite2.path("result").path("isError").asBoolean(false),
					"Write to isolated spoke 2 without quorum must fail closed");

			// Communication resumes when Hub restarts on its persisted SQLite directory & original port (wins quorum at epoch >= 2)
			// Typical observed recovery is ~0.2-1.5s; 20s budget avoids multi-JVM cold-start flakiness under parallel CI CPU load.
			restartedHub = startServer(target, hubDir, null, false, true, hubPort);
			restartedHub.boundHttpPort.get(20, TimeUnit.SECONDS);

			JsonNode recoveredHealth = awaitCondition("Restarted Hub wins quorum at epoch >= 2", Duration.ofSeconds(20),
					() -> {
						JsonNode h = signedLoopbackGetJson(hubUrl, "/api/cluster/health");
						return ("HUB".equals(h.path("mode").asString()) && h.path("epoch").asLong() >= 2L) ? h : null;
					});
			assertTrue(recoveredHealth.get("epoch").asLong() >= 2L);

			// Submit authoritative PLAN.md v2 write and verify all 3 processes converge to identical v2!
			JsonNode authoritativeWrite = callMcpTool(s1Url, s1Sess, 9, "writeDocument",
					Map.of("channel", "recheck-iso", "docName", "PLAN.md", "content",
							"# Converged Plan v2 After Recovery\n", "expectedVersion", 1));
			assertEquals(2L, authoritativeWrite.get("version").asLong());

			awaitCondition("All 3 processes converge to PLAN.md v2", Duration.ofSeconds(8), () -> {
				JsonNode d1 = callMcpTool(s1Url, s1Sess, 12, "readDocument",
						Map.of("channel", "recheck-iso", "docName", "PLAN.md"));
				JsonNode d2 = callMcpTool(s2Url, s2Sess, 12, "readDocument",
						Map.of("channel", "recheck-iso", "docName", "PLAN.md"));
				return (d1.path("summary").path("version").asLong() == 2L
						&& d2.path("summary").path("version").asLong() == 2L
						&& "# Converged Plan v2 After Recovery\n".equals(d1.path("content").asString())
						&& "# Converged Plan v2 After Recovery\n".equals(d2.path("content").asString())) ? Boolean.TRUE
								: null;
			});
		} finally {
			if (restartedHub != null) {
				restartedHub.close();
			}
			if (isoSpoke2 != null) {
				isoSpoke2.close();
			}
			if (isoSpoke1 != null) {
				isoSpoke1.close();
			}
			isoHub.close();
		}
	}

	@Test
	void simultaneousZeroConfigStartElectsSingleHubDeliversIdleSpokePushAndFailsLoudlyOnBadHubConfig(
		@TempDir
		Path tempRoot) throws Exception {
		LaunchTarget target = resolveLaunchTarget();

		// ── Part A: Two zero-config nodes started at the exact same instant on a fresh shared dataDir ──
		Path sharedDataDir = tempRoot.resolve("same-machine-shared/.tigerteam-mcp");
		Files.createDirectories(sharedDataDir);

		SpawnedServer nodeA = startZeroConfigLocalServer(target, sharedDataDir);
		SpawnedServer nodeB = startZeroConfigLocalServer(target, sharedDataDir);
		StdioMcpProcess stdioSpoke = null;
		try {
			int portA = nodeA.boundHttpPort.get(20, TimeUnit.SECONDS);
			int portB = nodeB.boundHttpPort.get(20, TimeUnit.SECONDS);
			String urlA = "http://127.0.0.1:" + portA;
			String urlB = "http://127.0.0.1:" + portB;

			// Unsigned loopback /api/cluster/rpc in default zero-config mode must be rejected with 401 (Claude #1)
			HttpResponse<String> unsignedRpc = client.send(
					HttpRequest.newBuilder(URI.create(urlA + "/api/cluster/rpc")).timeout(Duration.ofSeconds(3))
							.header("Content-Type", "application/json")
							.POST(HttpRequest.BodyPublishers.ofString("{\"op\":\"listChannels\",\"args\":{}}")).build(),
					HttpResponse.BodyHandlers.ofString());
			assertEquals(401, unsignedRpc.statusCode(),
					"Zero-config loopback /api/cluster/rpc must reject unauthenticated callers");

			Path localKeyFile = sharedDataDir.resolve("local-cluster.key");
			String localSecret = awaitCondition("local-cluster.key creation", Duration.ofSeconds(5), () -> {
				if (!Files.isRegularFile(localKeyFile)) {
					return null;
				}
				String v = Files.readString(localKeyFile, StandardCharsets.UTF_8).trim();
				return v.length() >= 64 ? v : null;
			});

			// Wait for election to settle -> hub.lock must guarantee 1 HUB + 1 SPOKE (never dual-HUB!)
			String[] roles = awaitCondition("1 HUB + 1 SPOKE election", Duration.ofSeconds(10), () -> {
				JsonNode hA = signedGetJsonWithSecret(localSecret, urlA, "/api/cluster/health");
				JsonNode hB = signedGetJsonWithSecret(localSecret, urlB, "/api/cluster/health");
				String mA = hA.path("mode").asString();
				String mB = hB.path("mode").asString();
				if (("HUB".equals(mA) && "SPOKE".equals(mB)) || ("SPOKE".equals(mA) && "HUB".equals(mB))) {
					assertEquals(hA.path("activeHubUrl").asString(), hB.path("activeHubUrl").asString());
					return new String[] {mA, mB};
				}
				return null;
			});

			// Hold past maintenance window and re-verify neither node split-brained into a second HUB
			Thread.sleep(1200);
			JsonNode steadyA = signedGetJsonWithSecret(localSecret, urlA, "/api/cluster/health");
			JsonNode steadyB = signedGetJsonWithSecret(localSecret, urlB, "/api/cluster/health");
			assertEquals(roles[0], steadyA.path("mode").asString());
			assertEquals(roles[1], steadyB.path("mode").asString());

			String hubUrl = "HUB".equals(roles[0]) ? urlA : urlB;

			// ── Part B: Idle STDIO agent on a same-machine Spoke + idle HTTP session on Hub ──
			stdioSpoke = startStdioSpokeProcess(target, sharedDataDir);
			stdioSpoke.sendJsonRpc(Map.of("jsonrpc", "2.0", "id", 1, "method", "initialize", "params",
					Map.of("protocolVersion", "2025-06-18", "capabilities", Map.of(), "clientInfo",
							Map.of("name", "stdio-spoke-it", "version", "1.0"))));
			stdioSpoke.awaitResponseById(1, Duration.ofSeconds(10));
			stdioSpoke.sendJsonRpc(Map.of("jsonrpc", "2.0", "method", "notifications/initialized"));
			stdioSpoke.sendJsonRpc(
					Map.of("jsonrpc", "2.0", "id", 2, "method", "logging/setLevel", "params", Map.of("level", "info")));
			stdioSpoke.awaitResponseById(2, Duration.ofSeconds(5));

			stdioSpoke.sendJsonRpc(Map.of("jsonrpc", "2.0", "id", 3, "method", "tools/call", "params",
					Map.of("name", "getClusterStatus", "arguments", Map.of())));
			JsonNode stdioClusterStatusResp = stdioSpoke.awaitResponseById(3, Duration.ofSeconds(15));
			JsonNode stdioStatus = mapper
					.readTree(stdioClusterStatusResp.path("result").path("content").get(0).path("text").asString());
			assertEquals("SPOKE", stdioStatus.path("mode").asString(),
					"Third same-machine STDIO instance must attach cleanly as SPOKE");

			stdioSpoke.sendJsonRpc(Map.of("jsonrpc", "2.0", "id", 4, "method", "tools/call", "params",
					Map.of("name", "joinChannel", "arguments",
							Map.of("channel", "same-host-push", "agentId", "claude-stdio", "harness", "claude-code"))));
			stdioSpoke.awaitResponseById(4, Duration.ofSeconds(5));

			// Also join an HTTP client on Hub and leave its HTTP session completely idle
			String idleHttpSession = initializeMcpHttpSession(hubUrl);
			callMcpTool(hubUrl, idleHttpSession, 2, "joinChannel",
					Map.of("channel", "same-host-push", "agentId", "idle-http-agent", "harness", "codex"));

			// Coordinator on Hub writes a brand-new document AND posts a mention while stdioSpoke is 100% idle
			String coordSession = initializeMcpHttpSession(hubUrl);
			callMcpTool(hubUrl, coordSession, 2, "joinChannel", Map.of("channel", "same-host-push", "agentId", "gemini",
					"harness", "agy", "requestedRole", "COORDINATOR"));
			callMcpTool(hubUrl, coordSession, 3, "writeDocument", Map.of("channel", "same-host-push", "docName",
					"specs/new-design.md", "content", "# New Design Spec\n", "expectedVersion", 0));
			callMcpTool(hubUrl, coordSession, 4, "postMessage", Map.of("channel", "same-host-push", "body",
					"Hey @claude-stdio and @idle-http-agent please review specs/new-design.md"));

			final StdioMcpProcess spokeRef = stdioSpoke;
			awaitCondition("Idle same-machine STDIO Spoke push notifications", Duration.ofSeconds(6), () -> {
				boolean sawListChanged = spokeRef.notifications.stream()
						.anyMatch(n -> "notifications/resources/list_changed".equals(n.path("method").asString()));
				boolean sawMentionLog = spokeRef.notifications.stream()
						.anyMatch(n -> "notifications/message".equals(n.path("method").asString())
								&& n.toString().contains("@claude-stdio"));
				boolean sawDocLog = spokeRef.notifications.stream()
						.anyMatch(n -> "notifications/message".equals(n.path("method").asString())
								&& n.toString().contains("specs/new-design.md"));
				return (sawListChanged && sawMentionLog && sawDocLog) ? Boolean.TRUE : null;
			});

			// Neither Hub nor Spoke may log 'Response has already been written' for the idle HTTP session
			assertTrue(nodeA.logs.stream().noneMatch(l -> l.contains("Response has already been written")),
					"Hub/Spoke must never throw 'Response has already been written' on idle HTTP sessions");
			assertTrue(nodeB.logs.stream().noneMatch(l -> l.contains("Response has already been written")),
					"Hub/Spoke must never throw 'Response has already been written' on idle HTTP sessions");
		} finally {
			if (stdioSpoke != null) {
				stdioSpoke.close();
			}
			nodeB.close();
			nodeA.close();
		}

		// ── Part C: Misconfigured --hub URL must fail loudly with non-zero exit code (Claude #6) ──
		Path badHubDir = tempRoot.resolve("misconfigured-hub/.tigerteam-mcp");
		Files.createDirectories(badHubDir);
		ProcessBuilder badPb = new ProcessBuilder(
				buildCommand(target, List.of("-Dtigerteam.mdns.enabled=false"), List.of("--daemon", "--port=0",
						"--hub=http://192.168.254.254:8089", "--data-dir=" + badHubDir.toAbsolutePath())));
		badPb.redirectErrorStream(true);
		Process badProc = badPb.start();
		List<String> badLogs = new CopyOnWriteArrayList<>();
		Thread badReader = new Thread(() -> {
			try (BufferedReader br = new BufferedReader(
					new InputStreamReader(badProc.getInputStream(), StandardCharsets.UTF_8))) {
				String l;
				while ((l = br.readLine()) != null) {
					badLogs.add(l);
				}
			} catch (IOException ignored) {
			}
		}, "bad-hub-log-reader");
		badReader.setDaemon(true);
		badReader.start();
		try {
			assertTrue(badProc.waitFor(20, TimeUnit.SECONDS),
					"Misconfigured --hub process must terminate promptly instead of running as a split-brain HUB");
			badReader.join(2_000);
			assertNotEquals(0, badProc.exitValue(), "Misconfigured --hub process must exit with non-zero status");
			assertTrue(
					badLogs.stream().anyMatch(
							l -> l.contains("failed startup verification") || l.contains("Cluster bootstrap failed")),
					"Expected explicit error log for misconfigured --hub, got:\n" + String.join("\n", badLogs));
			assertTrue(badLogs.stream().noneMatch(l -> l.contains("elected as HUB")),
					"Misconfigured --hub must NEVER silently elect itself as HUB");
		} finally {
			if (badProc.isAlive()) {
				badProc.destroyForcibly();
			}
		}
	}

	private record LaunchTarget(Path nativeBinary, String javaBin, Path runnerJar) {
	}

	private LaunchTarget resolveLaunchTarget() throws IOException {
		String nativePath = System.getProperty("native.image.path");
		if (nativePath != null && !nativePath.isBlank()) {
			Path binary = Path.of(nativePath).toAbsolutePath();
			assertTrue(Files.exists(binary), "Native binary not found at: " + binary);
			return new LaunchTarget(binary, null, null);
		}
		String javaBin = Path
				.of(System.getProperty("java.home"), "bin",
						System.getProperty("os.name", "").toLowerCase().contains("win") ? "java.exe" : "java")
				.toString();
		return new LaunchTarget(null, javaBin, findRunnerJar());
	}

	private List<String> buildCommand(LaunchTarget target, List<String> sysProps, List<String> appArgs) {
		List<String> cmd = new ArrayList<>();
		if (target.nativeBinary() != null) {
			cmd.add(target.nativeBinary().toString());
			cmd.addAll(sysProps);
		} else {
			cmd.add(target.javaBin());
			cmd.add("--enable-native-access=ALL-UNNAMED");
			cmd.addAll(sysProps);
			cmd.add("-jar");
			cmd.add(target.runnerJar().toString());
		}
		cmd.addAll(appArgs);
		return cmd;
	}

	private Path findRunnerJar() throws IOException {
		Path targetDir = Path.of("target").toAbsolutePath();
		try (Stream<Path> files = Files.list(targetDir)) {
			return files.filter(p -> {
				String name = p.getFileName().toString();
				return name.startsWith("tigerteam-mcp-server-") && name.endsWith("-runner.jar");
			}).findFirst().orElseThrow(() -> new IllegalStateException("No *-runner.jar found in " + targetDir));
		}
	}

	private SpawnedServer startServer(
		LaunchTarget target, Path dataDir, String optionalHubUrl, boolean lanEnabled, boolean peerElectionRpcEnabled,
		int httpPort) throws IOException {
		return startServer(target, dataDir, optionalHubUrl, lanEnabled, peerElectionRpcEnabled, httpPort, Map.of());
	}

	private SpawnedServer startServer(
		LaunchTarget target, Path dataDir, String optionalHubUrl, boolean lanEnabled, boolean peerElectionRpcEnabled,
		int httpPort, Map<String, String> environment) throws IOException {
		List<String> sysProps = List.of("-Dtigerteam.mdns.enabled=false",
				"-Dtigerteam.peer-election-rpc-enabled=" + peerElectionRpcEnabled,
				"-Dtigerteam.heartbeat-interval-seconds=1", "-Dtigerteam.lease-timeout-seconds=4",
				"-Dtigerteam.discovery-timeout-ms=80");
		List<String> appArgs = new ArrayList<>(List.of("--daemon", "--port=" + httpPort,
				"--auth-token=" + CLUSTER_SECRET, "--data-dir=" + dataDir.toAbsolutePath()));
		if (lanEnabled) {
			appArgs.add("--lan-port=0");
		} else {
			appArgs.add("--no-lan");
		}
		if (optionalHubUrl != null) {
			appArgs.add("--hub=" + optionalHubUrl);
		}
		ProcessBuilder pb = new ProcessBuilder(buildCommand(target, sysProps, appArgs));
		pb.redirectErrorStream(true);
		for (String name : List.of("TIGERTEAM_MODEL", "AGY_MODEL", "ANTHROPIC_MODEL", "OPENAI_MODEL",
				"TIGERTEAM_EFFORT", "AGY_EFFORT", "CLAUDE_CODE_EFFORT_LEVEL"))
			pb.environment().remove(name);
		pb.environment().putAll(environment);
		Process proc = pb.start();

		CompletableFuture<Integer> portFuture = new CompletableFuture<>();
		List<String> capturedLogs = new CopyOnWriteArrayList<>();
		Thread logReader = new Thread(() -> {
			try (BufferedReader br = new BufferedReader(
					new InputStreamReader(proc.getInputStream(), StandardCharsets.UTF_8))) {
				String line;
				while ((line = br.readLine()) != null) {
					capturedLogs.add(line);
					if (!portFuture.isDone()) {
						Matcher m = LISTENING_PATTERN.matcher(line);
						if (m.find()) {
							portFuture.complete(Integer.parseInt(m.group(1)));
						}
					}
				}
			} catch (IOException ignored) {
			} finally {
				if (!portFuture.isDone()) {
					portFuture.completeExceptionally(new IllegalStateException(
							"Server exited before listening:\n" + String.join("\n", capturedLogs)));
				}
			}
		}, "it-server-log-reader");
		logReader.setDaemon(true);
		logReader.start();

		return new SpawnedServer(proc, portFuture, capturedLogs);
	}

	private SpawnedServer startZeroConfigLocalServer(LaunchTarget target, Path sharedDataDir) throws IOException {
		List<String> cmd = buildCommand(target,
				List.of("-Dtigerteam.mdns.enabled=false", "-Dtigerteam.heartbeat-interval-seconds=1",
						"-Dtigerteam.lease-timeout-seconds=4"),
				List.of("--daemon", "--port=0", "--data-dir=" + sharedDataDir.toAbsolutePath()));
		ProcessBuilder pb = new ProcessBuilder(cmd);
		pb.redirectErrorStream(true);
		Process proc = pb.start();

		CompletableFuture<Integer> portFuture = new CompletableFuture<>();
		List<String> capturedLogs = new CopyOnWriteArrayList<>();
		Thread logReader = new Thread(() -> {
			try (BufferedReader br = new BufferedReader(
					new InputStreamReader(proc.getInputStream(), StandardCharsets.UTF_8))) {
				String line;
				while ((line = br.readLine()) != null) {
					capturedLogs.add(line);
					if (!portFuture.isDone()) {
						Matcher m = LISTENING_PATTERN.matcher(line);
						if (m.find()) {
							portFuture.complete(Integer.parseInt(m.group(1)));
						}
					}
				}
			} catch (IOException ignored) {
			} finally {
				if (!portFuture.isDone()) {
					portFuture.completeExceptionally(new IllegalStateException(
							"Zero-config server exited before listening:\n" + String.join("\n", capturedLogs)));
				}
			}
		}, "it-zeroconfig-log-reader");
		logReader.setDaemon(true);
		logReader.start();

		return new SpawnedServer(proc, portFuture, capturedLogs);
	}

	private StdioMcpProcess startStdioSpokeProcess(LaunchTarget target, Path sharedDataDir) throws IOException {
		List<String> cmd = buildCommand(target,
				List.of("-Dtigerteam.mdns.enabled=false", "-Dtigerteam.heartbeat-interval-seconds=1"),
				List.of("--stdio", "--port=0", "--data-dir=" + sharedDataDir.toAbsolutePath()));
		ProcessBuilder pb = new ProcessBuilder(cmd);
		Process proc = pb.start();
		BufferedWriter stdin = new BufferedWriter(
				new OutputStreamWriter(proc.getOutputStream(), StandardCharsets.UTF_8));
		List<JsonNode> responses = new CopyOnWriteArrayList<>();
		List<JsonNode> notifications = new CopyOnWriteArrayList<>();

		Thread stdoutReader = new Thread(() -> {
			try (BufferedReader br = new BufferedReader(
					new InputStreamReader(proc.getInputStream(), StandardCharsets.UTF_8))) {
				String line;
				while ((line = br.readLine()) != null) {
					String trimmed = line.trim();
					if (!trimmed.startsWith("{")) {
						continue;
					}
					JsonNode msg = mapper.readTree(trimmed);
					if (msg.has("id") && !msg.get("id").isNull()) {
						responses.add(msg);
					} else if (msg.has("method")) {
						notifications.add(msg);
					}
				}
			} catch (Exception ignored) {
			}
		}, "it-stdio-stdout-reader");
		stdoutReader.setDaemon(true);
		stdoutReader.start();

		Thread stderrDrain = new Thread(() -> {
			try (BufferedReader br = new BufferedReader(
					new InputStreamReader(proc.getErrorStream(), StandardCharsets.UTF_8))) {
				while (br.readLine() != null) {
					// discard stderr
				}
			} catch (IOException ignored) {
			}
		}, "it-stdio-stderr-drain");
		stderrDrain.setDaemon(true);
		stderrDrain.start();

		return new StdioMcpProcess(proc, stdin, responses, notifications, mapper);
	}

	private JsonNode signedLoopbackGetJson(String baseUrl, String path) throws Exception {
		return signedGetJsonWithSecret(CLUSTER_SECRET, baseUrl, path);
	}

	private JsonNode signedGetJsonWithSecret(String secret, String baseUrl, String path) throws Exception {
		String ts = Long.toString(Instant.now().getEpochSecond());
		String nonce = TigerTeamTlsAndAuth.randomHex(16);
		String sig = TigerTeamTlsAndAuth.computeRequestSignature(secret, TigerTeamTlsAndAuth.LOOPBACK_CHANNEL_BINDING,
				"GET", path, ts, nonce, TigerTeamTlsAndAuth.sha256Hex(new byte[0]));
		HttpRequest req = HttpRequest.newBuilder(URI.create(baseUrl + path)).timeout(Duration.ofSeconds(3))
				.header(TigerTeamTlsAndAuth.HEADER_AUTH_TS, ts).header(TigerTeamTlsAndAuth.HEADER_AUTH_NONCE, nonce)
				.header(TigerTeamTlsAndAuth.HEADER_AUTH_SIG, sig).GET().build();
		HttpResponse<String> resp = client.send(req, HttpResponse.BodyHandlers.ofString());
		if (resp.statusCode() != 200) {
			throw new IllegalStateException(
					"HTTP " + resp.statusCode() + " from " + baseUrl + path + ": " + resp.body());
		}
		return mapper.readTree(resp.body());
	}

	private HttpResponse<String> signedLoopbackPost(String baseUrl, String path, byte[] body) throws Exception {
		return signedPostWithSecret(CLUSTER_SECRET, TigerTeamTlsAndAuth.LOOPBACK_CHANNEL_BINDING, baseUrl, path, body);
	}

	private HttpResponse<String> signedPostWithSecret(
		String secret, String channelBinding, String baseUrl, String path, byte[] body) throws Exception {
		String ts = Long.toString(Instant.now().getEpochSecond());
		String nonce = TigerTeamTlsAndAuth.randomHex(16);
		String sig = TigerTeamTlsAndAuth.computeRequestSignature(secret, channelBinding, "POST", path, ts, nonce,
				TigerTeamTlsAndAuth.sha256Hex(body));
		HttpRequest req = HttpRequest.newBuilder(URI.create(baseUrl + path)).timeout(Duration.ofSeconds(3))
				.header("Content-Type", "application/json").header(TigerTeamTlsAndAuth.HEADER_AUTH_TS, ts)
				.header(TigerTeamTlsAndAuth.HEADER_AUTH_NONCE, nonce).header(TigerTeamTlsAndAuth.HEADER_AUTH_SIG, sig)
				.POST(HttpRequest.BodyPublishers.ofByteArray(body)).build();
		return client.send(req, HttpResponse.BodyHandlers.ofString());
	}

	private String initializeMcpHttpSession(String baseUrl) throws Exception {
		byte[] initBody = mapper.writeValueAsBytes(Map.of("jsonrpc", "2.0", "id", 1, "method", "initialize", "params",
				Map.of("protocolVersion", "2025-06-18", "capabilities", Map.of(), "clientInfo",
						Map.of("name", "two-jvm-it", "version", "1.0"))));
		HttpResponse<String> initResp = client.send(
				HttpRequest.newBuilder(URI.create(baseUrl + "/mcp")).timeout(Duration.ofSeconds(5))
						.header("Content-Type", "application/json")
						.header("Accept", "application/json, text/event-stream")
						.POST(HttpRequest.BodyPublishers.ofByteArray(initBody)).build(),
				HttpResponse.BodyHandlers.ofString());
		assertEquals(200, initResp.statusCode());
		String sessionId = initResp.headers().firstValue("Mcp-Session-Id").orElseThrow();

		byte[] ackBody = mapper.writeValueAsBytes(Map.of("jsonrpc", "2.0", "method", "notifications/initialized"));
		client.send(HttpRequest.newBuilder(URI.create(baseUrl + "/mcp")).timeout(Duration.ofSeconds(5))
				.header("Content-Type", "application/json").header("Accept", "application/json, text/event-stream")
				.header("Mcp-Session-Id", sessionId).POST(HttpRequest.BodyPublishers.ofByteArray(ackBody)).build(),
				HttpResponse.BodyHandlers.ofString());
		return sessionId;
	}

	private JsonNode callMcpTool(String baseUrl, String sessionId, int id, String toolName, Map<String, Object> args)
			throws Exception {
		JsonNode envelope = callMcpToolRaw(baseUrl, sessionId, id, toolName, args);
		assertFalse(envelope.path("result").path("isError").asBoolean(false),
				"MCP tool " + toolName + " returned error: " + envelope);
		String text = envelope.path("result").path("content").get(0).path("text").asString();
		return mapper.readTree(text);
	}

	private JsonNode callMcpToolRaw(String baseUrl, String sessionId, int id, String toolName, Map<String, Object> args)
			throws Exception {
		byte[] reqBody = mapper.writeValueAsBytes(Map.of("jsonrpc", "2.0", "id", id, "method", "tools/call", "params",
				Map.of("name", toolName, "arguments", args)));
		HttpResponse<String> resp = client.send(
				HttpRequest.newBuilder(URI.create(baseUrl + "/mcp")).timeout(Duration.ofSeconds(25))
						.header("Content-Type", "application/json")
						.header("Accept", "application/json, text/event-stream").header("Mcp-Session-Id", sessionId)
						.POST(HttpRequest.BodyPublishers.ofByteArray(reqBody)).build(),
				HttpResponse.BodyHandlers.ofString());
		assertEquals(200, resp.statusCode());
		String raw = resp.body().trim();
		if (raw.startsWith("{")) {
			return mapper.readTree(raw);
		}
		for (String line : raw.lines().toList()) {
			if (line.startsWith("data:")) {
				String candidate = line.substring("data:".length()).trim();
				if (candidate.startsWith("{")) {
					return mapper.readTree(candidate);
				}
			}
		}
		throw new IllegalStateException("Could not parse JSON/SSE MCP response: " + raw);
	}

	@FunctionalInterface
	private interface PollSupplier<T> {
		T get() throws Exception;
	}

	/**
	 * A new store is listed at once, but it votes only after its import, and the stores join one
	 * after the other. A Spoke that has a later event also has these voters.
	 */
	private void awaitThreeVoters(String hubUrl) throws Exception {
		awaitCondition("3 voters without a pending change", Duration.ofSeconds(15), () -> {
			JsonNode voters = signedLoopbackGetJson(hubUrl, "/api/cluster/status").path("voters");
			if (voters.size() != 3)
				return null;
			for (JsonNode voter : voters)
				if (voter.hasNonNull("change"))
					return null;
			return voters;
		});
	}

	private static <T> T awaitCondition(String label, Duration timeout, PollSupplier<T> supplier) throws Exception {
		long deadline = System.currentTimeMillis() + timeout.toMillis();
		Throwable lastErr = null;
		while (System.currentTimeMillis() < deadline) {
			try {
				T val = supplier.get();
				if (val != null) {
					return val;
				}
				lastErr = null;
			} catch (Throwable t) {
				lastErr = t;
			}
			Thread.sleep(100);
		}
		throw new AssertionError("Timed out waiting for " + label
				+ (lastErr != null ? " (last error: " + lastErr.getMessage() + ")" : ""));
	}

	private record StdioMcpProcess(Process process, BufferedWriter stdin, List<JsonNode> responses,
			List<JsonNode> notifications, ObjectMapper mapper) implements AutoCloseable {
		void sendJsonRpc(Map<String, Object> msg) throws IOException {
			stdin.write(mapper.writeValueAsString(msg));
			stdin.write("\n");
			stdin.flush();
		}

		JsonNode awaitResponseById(int id, Duration timeout) throws Exception {
			return awaitCondition("STDIO response id=" + id, timeout, () -> {
				for (JsonNode r : responses) {
					if (r.path("id").asInt(-1) == id) {
						return r;
					}
				}
				if (!process.isAlive()) {
					throw new IllegalStateException("STDIO Spoke process exited prematurely");
				}
				return null;
			});
		}

		@Override
		public void close() {
			try {
				stdin.close();
			} catch (IOException ignored) {
			}
			if (process.isAlive()) {
				process.destroyForcibly();
				try {
					process.waitFor(5, TimeUnit.SECONDS);
				} catch (InterruptedException ie) {
					Thread.currentThread().interrupt();
				}
			}
		}
	}

	private record SpawnedServer(Process process, CompletableFuture<Integer> boundHttpPort,
			List<String> logs) implements AutoCloseable {
		@Override
		public void close() {
			if (process.isAlive()) {
				process.destroyForcibly();
				try {
					process.waitFor(5, TimeUnit.SECONDS);
				} catch (InterruptedException ie) {
					Thread.currentThread().interrupt();
				}
			}
		}
	}
}
