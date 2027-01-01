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

import java.io.IOException;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.nio.file.DirectoryStream;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.regex.Pattern;

import tools.jackson.core.JacksonException;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.node.ObjectNode;

/**
 * Finds the server on this machine that holds the session of an agent, and asks it for a decision
 * through the {@link HarnessApprovalBridge}. An empty channel, agent or cluster means any.
 */
final class HarnessApprovalClient {
	/** Common forms of credentials. A help against accidents, not a guarantee. */
	static final List<Pattern> CREDENTIALS = List.of(Pattern.compile("-----BEGIN [A-Z ]*PRIVATE KEY"),
			Pattern.compile("\\b(AKIA|ASIA)[0-9A-Z]{16}\\b"),
			Pattern.compile("\\b(gh[pousr]_[A-Za-z0-9]{30,}|github_pat_[A-Za-z0-9_]{20,}|glpat-[A-Za-z0-9_-]{20,})"),
			Pattern.compile("\\bsk-[A-Za-z0-9_-]{20,}"), Pattern.compile("\\bxox[abeoprs]-[A-Za-z0-9-]{10,}"),
			Pattern.compile("\\bAIza[0-9A-Za-z_-]{35}"),
			Pattern.compile("\\beyJ[A-Za-z0-9_-]{8,}\\.eyJ[A-Za-z0-9_-]{8,}\\."),
			Pattern.compile("(?i)\\bauthorization:\\s*(bearer|basic|token)\\s+[A-Za-z0-9._~+/=-]{8,}"),
			Pattern.compile("://[^/\\s:@\"']+:[^/\\s@$\"'{<]{3,}@"),
			// NAME=value as in a shell or an .env file, and options. A variable or command as value is fine.
			Pattern.compile("\\b[A-Z0-9_]*(PASSWORD|PASSWD|SECRET|TOKEN|API_?KEY)=[\"']?[^\\s\"'$`(<{]{8,}"),
			Pattern.compile("(?i)--(password|token|secret|api-?key)[= ][\"']?[^\\s\"'$`(<{-][^\\s\"'$`(<{]{7,}"),
			Pattern.compile("(?i)reconnect_?token\\W{1,6}[0-9a-f]{32,}"));
	static final Answer REFUSED = new Answer("DENY",
			"The call was refused here and not sent for approval, because it seems to contain a credential or matches a --never-route pattern. Every member of the channel could read it. Take the secret from a file or a variable");

	/** {@code NOT_APPLICABLE} leaves the call to the harness. */
	record Answer(String result, String reason) {
	}

	private record Server(String nodeId, String url, String key) {
	}

	record Owner(Server server, String channel, String agent) {
	}

	private final HttpClient http = HttpClient.newBuilder().proxy(HttpClient.Builder.NO_PROXY)
			.version(HttpClient.Version.HTTP_1_1).connectTimeout(Duration.ofSeconds(2))
			.followRedirects(HttpClient.Redirect.NEVER).build();
	private final Path dataDir;
	private final String channel, agent, endpoint, cluster;
	private final boolean team;

	HarnessApprovalClient(Path dataDir, String channel, String agent, boolean team, String endpoint, String cluster) {
		this.dataDir = dataDir;
		this.channel = channel;
		this.agent = agent;
		this.team = team;
		this.endpoint = endpoint;
		this.cluster = cluster;
	}

	/** The server's data directory, from the option or as the server itself finds it. */
	static Path dataDir(String option) {
		String dir = option != null ? option
				: System.getProperty("tigerteam.data-dir", System.getenv("TIGERTEAM_DATA_DIR"));
		if (!UserHome.canResolve(dir, System.getProperty("user.home")))
			throw new IllegalArgumentException(UserHome.MISSING);
		return TigerTeamStore.resolveDataDirPath(dir);
	}

	static boolean loopback(String url) {
		return url.matches("http://127\\.0\\.0\\.1:[0-9]{1,5}");
	}

	static Answer unavailable(String reason) {
		return new Answer("UNAVAILABLE", reason);
	}

	static boolean matches(List<Pattern> patterns, String tool, String cwd, JsonNode input) {
		List<String> texts = new ArrayList<>();
		texts.add(tool);
		texts.add(cwd);
		texts.add(ApprovalAction.EXACT.writeValueAsString(input));
		strings(input, texts);
		return patterns.stream().anyMatch(pattern -> texts.stream().anyMatch(text -> pattern.matcher(text).find()));
	}

	private static void strings(JsonNode node, List<String> into) {
		if (node.isString())
			into.add(node.stringValue());
		else
			node.forEach(child -> strings(child, into));
	}

	/** The Hub takes a note of 1 KiB. */
	private static String shortened(String note) {
		String text = note.substring(0, Math.min(note.length(), 1000));
		while (text.getBytes(StandardCharsets.UTF_8).length > 1000)
			text = text.substring(0, text.length() - 1);
		return text;
	}

	/**
	 * Sends the action once. An interrupt closes the connection, and then the server stops waiting.
	 */
	Answer decide(Owner owner, String harness, String tool, String cwd, JsonNode input, String note, int waitSeconds) {
		ApprovalAction action;
		try {
			action = ApprovalAction.of(harness, tool, cwd, ApprovalAction.EXACT.writeValueAsString(input));
		} catch (IllegalArgumentException e) {
			return new Answer("DENY", e.getMessage());
		}
		ObjectNode body = ApprovalAction.EXACT.createObjectNode().put("channel", owner.channel())
				.put("agentId", owner.agent()).put("harness", harness).put("tool", tool).put("cwd", cwd)
				.put("input", ApprovalAction.EXACT.readTree(action.json()).get("input").toString())
				.put("reason", shortened(note)).put("waitSeconds", waitSeconds);
		if (!cluster.isEmpty())
			body.put("clusterId", cluster);
		if (Thread.currentThread().isInterrupted())
			return unavailable("Interrupted");
		try {
			JsonNode reply = post(owner.server(), HarnessApprovalBridge.DECIDE, body, waitSeconds + 15);
			String result = reply.path("result").asString("");
			if (Set.of("ALLOW", "DENY", "PENDING", "UNAVAILABLE").contains(result))
				return new Answer(result, reply.path("reason").asString(""));
			return unavailable("The server gave an unknown answer");
		} catch (IOException e) {
			return unavailable("The server gave no decision: " + e.getMessage());
		} catch (InterruptedException e) {
			Thread.currentThread().interrupt();
			return unavailable("Interrupted");
		}
	}

	// ── The server ─────────────────────────────────────────────────────────

	/** Either the one session to act for, or the answer without one. */
	record Found(Owner owner, Answer answer) {
	}

	Found owner() throws IOException {
		List<String> errors = Collections.synchronizedList(new ArrayList<>());
		List<CompletableFuture<List<Owner>>> queries = new ArrayList<>();
		for (Server server : servers(errors))
			queries.add(CompletableFuture.supplyAsync(() -> sessions(server, errors),
					task -> Thread.ofVirtual().start(task)));
		List<Owner> owners = queries.stream().flatMap(query -> query.join().stream()).toList();
		String who = (agent.isEmpty() ? "an agent" : agent) + (channel.isEmpty() ? "" : " in #" + channel);
		if (owners.size() > 1)
			return new Found(null, unavailable("Several sessions of " + who + " are open. Name one with --channel and"
					+ " --agent, and close the others"));
		// A server that did not answer could hold another session of the same name.
		if (!errors.isEmpty())
			return new Found(null, unavailable(errors.getFirst()));
		if (owners.size() == 1)
			return new Found(owners.getFirst(), null);
		if (!team)
			return new Found(null, new Answer("NOT_APPLICABLE", ""));
		return new Found(null, unavailable("No TigerTeam server with " + dataDir + " holds a live session of " + who
				+ (cluster.isEmpty() ? "" : " in the watched cluster") + ". Join the channel first"));
	}

	private List<Server> servers(List<String> errors) {
		List<Server> servers = new ArrayList<>();
		Path dir = dataDir.resolve("run");
		if (!Files.exists(dir))
			return servers;
		try {
			CodexDeliveryState.privateDirectory(dir);
		} catch (IOException | RuntimeException e) {
			errors.add(dir + " is not usable. Other users must not be able to write to it");
			return servers;
		}
		try (DirectoryStream<Path> files = Files.newDirectoryStream(dir, "*.json")) {
			for (Path file : files) {
				try {
					JsonNode doc = ApprovalAction.EXACT.readTree(Files.readString(file));
					String node = doc.path("nodeId").asString(""), url = doc.path("url").asString("");
					boolean other = !endpoint.isEmpty() && !endpoint.equals(url);
					if (other || !HarnessApprovalBridge.running(doc.path("pid").asLong(-1),
							doc.path("startedAt").asLong(0)))
						continue;
					String name = file.getFileName().toString();
					String key = Files.readString(file.resolveSibling(name.substring(0, name.length() - 5) + ".key"));
					if (doc.path("v").asInt(0) != 1 || node.isBlank() || !loopback(url) || !key.matches("[0-9a-f]{64}"))
						throw new IOException("unknown content");
					servers.add(new Server(node, url, key));
				} catch (IOException | RuntimeException e) {
					// A server that stops meanwhile takes its files along.
					if (Files.exists(file))
						errors.add("Cannot read " + file + " or its key. Delete both if their server has ended");
				}
			}
		} catch (IOException e) {
			errors.add("Cannot read " + dir);
		}
		return servers;
	}

	private List<Owner> sessions(Server server, List<String> errors) {
		List<Owner> owners = new ArrayList<>();
		try {
			JsonNode reply = post(server, HarnessApprovalBridge.SESSION,
					ApprovalAction.EXACT.createObjectNode().put("channel", channel).put("agentId", agent), 4);
			String its = reply.path("clusterId").asString("");
			// Another cluster can have a channel and an agent of the same names.
			if (!cluster.isEmpty() && !its.isEmpty() && !its.equals(cluster))
				return owners;
			if (!cluster.isEmpty() && its.isEmpty() && !reply.path("sessions").isEmpty()) {
				errors.add("The TigerTeam server at " + server.url() + " does not name its cluster");
				return owners;
			}
			for (JsonNode session : reply.path("sessions"))
				owners.add(new Owner(server, session.path("channel").asString(), session.path("agentId").asString()));
		} catch (IOException | RuntimeException e) {
			errors.add("The TigerTeam server at " + server.url() + " does not answer: " + e.getMessage() + ". If it has"
					+ " ended, delete the files of " + server.nodeId() + " in " + dataDir.resolve("run")
					+ ", or name another one with --endpoint");
		} catch (InterruptedException e) {
			Thread.currentThread().interrupt();
			errors.add("Interrupted");
		}
		return owners;
	}

	/** Returns only what the owner of the key answered to this very request. */
	private JsonNode post(Server server, String path, ObjectNode content, int seconds)
			throws IOException, InterruptedException {
		byte[] body = content.toString().getBytes(StandardCharsets.UTF_8);
		String ts = Long.toString(Instant.now().getEpochSecond()), nonce = TigerTeamTlsAndAuth.randomHex(16);
		var reply = http.send(
				HttpRequest.newBuilder(URI.create(server.url() + path)).timeout(Duration.ofSeconds(seconds))
						.header("Content-Type", "application/json").header(TigerTeamTlsAndAuth.HEADER_AUTH_TS, ts)
						.header(TigerTeamTlsAndAuth.HEADER_AUTH_NONCE, nonce)
						.header(TigerTeamTlsAndAuth.HEADER_AUTH_SIG,
								HarnessApprovalBridge.requestSignature(server.key(), server.nodeId(), path, ts, nonce,
										body))
						.POST(HttpRequest.BodyPublishers.ofByteArray(body)).build(),
				HttpResponse.BodyHandlers.ofByteArray());
		if (reply.statusCode() != 200)
			throw new IOException("HTTP " + reply.statusCode());
		if (!TigerTeamTlsAndAuth.constantTimeEquals(
				HarnessApprovalBridge.responseSignature(server.key(), server.nodeId(), nonce, reply.body()),
				reply.headers().firstValue(HarnessApprovalBridge.HEADER_RESPONSE_SIG).orElse(null)))
			throw new IOException("the answer is not signed by it");
		try {
			return ApprovalAction.EXACT.readTree(reply.body());
		} catch (JacksonException e) {
			throw new IOException("the answer is not valid");
		}
	}
}
