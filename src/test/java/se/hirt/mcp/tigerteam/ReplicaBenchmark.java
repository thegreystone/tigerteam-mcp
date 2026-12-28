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

import java.io.BufferedReader;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpResponse;
import java.net.http.HttpRequest;
import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.ArrayList;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import java.util.regex.Pattern;

import jdk.jfr.consumer.RecordingFile;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.ObjectMapper;

/** Manual integration load test. Uses disposable stores, random credentials and loopback only. */
public final class ReplicaBenchmark {
	private final ObjectMapper mapper = new ObjectMapper();
	private final HttpClient client = HttpClient.newBuilder().version(HttpClient.Version.HTTP_1_1).build();
	private final String secret = UUID.randomUUID().toString();
	private final List<Process> children = new java.util.concurrent.CopyOnWriteArrayList<>();
	private final Path root;
	private String hub, session;
	private int id = 1;
	private final Path runner;

	private ReplicaBenchmark(Path runner) throws Exception {
		root = Files.createTempDirectory(Path.of("target").toAbsolutePath(), "replica-load-");
		this.runner = runner.toAbsolutePath();
		System.out.println(root);
	}

	private ReplicaBenchmark(ReplicaBenchmark parent, String name, String endpoint) throws Exception {
		runner = parent.runner;
		root = parent.root;
		hub = endpoint;
		join(name, "COLLABORATOR");
	}

	public static void main(String[] args) throws Exception {
		var bench = new ReplicaBenchmark(Path.of(args[0]));
		Runtime.getRuntime().addShutdownHook(new Thread(bench::stop));
		try {
			if (args.length > 1 && args[1].equals("legacy"))
				bench.legacy(Path.of(args[2]).toAbsolutePath());
			else if (args.length > 1 && args[1].equals("previous"))
				bench.previous(Path.of(args[2]).toAbsolutePath());
			else
				bench.run(args.length > 1 ? Integer.parseInt(args[1]) : 600,
						args.length > 2 ? Integer.parseInt(args[2]) : 8);
		} finally {
			bench.stop();
		}
	}

	private void stop() {
		for (var p : children.reversed())
			if (p.isAlive())
				p.destroyForcibly();
	}

	private String start(Path jar, int store) throws Exception {
		var dir = root.resolve("db" + store);
		Files.createDirectories(dir);
		int index = children.size();
		var cmd = new ArrayList<>(List.of(Path.of(System.getProperty("java.home"), "bin", "java").toString(), "-Xms24m",
				index == 0 ? "-Xmx512m" : "-Xmx336m", "-XX:ActiveProcessorCount=2", "-XX:+UseSerialGC",
				"-XX:TieredStopAtLevel=1", "-Dtigerteam.mdns.enabled=false",
				// Do not make a heartbeat wait for its own diagnostic line to reach disk.
				"-Dquarkus.log.file.async.enabled=true", "-Dquarkus.log.console.async.enabled=true",
				"-Dquarkus.log.category.heartbeat.level=DEBUG", "-Dquarkus.log.category.se.level=DEBUG",
				"-Dtigerteam.peer-election-rpc-enabled=false", "-Dtigerteam.heartbeat-interval-seconds=1",
				"-Dtigerteam.lease-timeout-seconds=6", "-Dtigerteam.discovery-timeout-ms=80", "-Duser.home=" + root,
				"-jar", jar.toString(), "--daemon", "--port=0", "--no-lan", "--data-dir=" + dir,
				"--auth-token=" + secret));
		if (hub != null)
			cmd.add("--hub=" + hub);
		var builder = new ProcessBuilder(cmd).directory(root.toFile()).redirectErrorStream(true);
		builder.environment().keySet().removeIf(k -> k.startsWith("TIGERTEAM_") || k.startsWith("QUARKUS_"));
		Process child = builder.start();
		children.add(child);
		var port = new CompletableFuture<String>();
		Thread.ofVirtual().start(() -> {
			try (BufferedReader in = child.inputReader();
					var out = Files.newBufferedWriter(root.resolve("node-" + index + ".log"))) {
				var pattern = Pattern.compile("Listening on:\\s+(http://127\\.0\\.0\\.1:\\d+)");
				for (String line; (line = in.readLine()) != null;) {
					var match = pattern.matcher(line);
					if (match.find())
						port.complete(match.group(1));
					out.write(line.replace(secret, "<test-token>"));
					out.newLine();
					out.flush();
				}
				port.completeExceptionally(new IllegalStateException("Child failed " + index));
			} catch (Exception error) {
				port.completeExceptionally(error);
			}
		});
		return port.get(60, TimeUnit.SECONDS);
	}

	private HttpRequest signed(String base, String path) {
		var ts = Long.toString(Instant.now().getEpochSecond());
		var nonce = TigerTeamTlsAndAuth.randomHex(16);
		var sig = TigerTeamTlsAndAuth.computeRequestSignature(secret, TigerTeamTlsAndAuth.LOOPBACK_CHANNEL_BINDING,
				"GET", path, ts, nonce, TigerTeamTlsAndAuth.sha256Hex(new byte[0]));
		return HttpRequest.newBuilder(URI.create(base + path)).timeout(Duration.ofSeconds(20))
				.header(TigerTeamTlsAndAuth.HEADER_AUTH_TS, ts).header(TigerTeamTlsAndAuth.HEADER_AUTH_NONCE, nonce)
				.header(TigerTeamTlsAndAuth.HEADER_AUTH_SIG, sig).GET().build();
	}

	private JsonNode status(String base) throws Exception {
		var response = client.send(signed(base, "/api/cluster/status"), HttpResponse.BodyHandlers.ofString());
		if (response.statusCode() != 200)
			throw new IOException("Status " + response.statusCode());
		return mapper.readTree(response.body());
	}

	private JsonNode mcp(String method, Map<String, ?> params) throws Exception {
		var request = HttpRequest.newBuilder(URI.create(hub + "/mcp")).timeout(Duration.ofSeconds(25))
				.header("Content-Type", "application/json").header("Accept", "application/json, text/event-stream");
		if (session != null)
			request.header("Mcp-Session-Id", session);
		var data = method.startsWith("notifications/") ? Map.of("jsonrpc", "2.0", "method", method)
				: Map.of("jsonrpc", "2.0", "method", method, "params", params, "id", id++);
		var result = client.send(
				request.POST(HttpRequest.BodyPublishers.ofByteArray(mapper.writeValueAsBytes(data))).build(),
				HttpResponse.BodyHandlers.ofString());
		if (session == null)
			session = result.headers().firstValue("Mcp-Session-Id").orElseThrow();
		if (!method.equals("tools/call"))
			return null;
		String line = result.body().lines().map(v -> v.startsWith("data:") ? v.substring(5).trim() : v)
				.filter(v -> v.startsWith("{")).findFirst().orElseThrow();
		JsonNode out = mapper.readTree(line).path("result");
		if (!out.has("content") || out.path("isError").asBoolean(false))
			throw new IllegalStateException(
					"Failed " + params.get("name") + " " + line.substring(0, Math.min(250, line.length())));
		return mapper.readTree(out.path("content").get(0).path("text").asString());
	}

	private JsonNode tool(String name, Map<String, ?> arguments) throws Exception {
		return mcp("tools/call", Map.of("name", name, "arguments", arguments));
	}

	private void initialize(Path jar) throws Exception {
		hub = start(jar, 0);
		join("tester", "COORDINATOR");
	}

	private void join(String name, String role) throws Exception {
		mcp("initialize", Map.of("protocolVersion", "2025-06-18", "capabilities", Map.of(), "clientInfo",
				Map.of("name", "replication-load", "version", "1")));
		mcp("notifications/initialized", Map.of());
		tool("joinChannel", Map.of("channel", "load", "agentId", name, "harness", "codex", "model", "load", "effort",
				"high", "requestedRole", role));
	}

	private CompletableFuture<Integer> listen(long cursor, int seconds) {
		return CompletableFuture.supplyAsync(() -> {
			int waits = 0;
			long after = cursor;
			long end = System.nanoTime() + TimeUnit.SECONDS.toNanos(seconds);
			try {
				do {
					var reply = tool("waitForEvents",
							Map.of("channel", "load", "afterSeq", after, "timeoutSeconds", 3));
					after = reply.get("lastSeq").asLong();
					waits++;
					Thread.sleep(1200);
				} while (System.nanoTime() < end);
				return waits;
			} catch (Exception e) {
				throw new IllegalStateException("Wait loop failed", e);
			}
		});
	}

	private record Counts(long remote, long shared, long maxHeartbeat, long errors, int behind) {
	}

	private Counts counts(List<String> urls, JsonNode expected) throws Exception {
		long remote = 0, shared = 0, max = 0, errors = 0;
		int behind = 0;
		for (int i = 0; i < urls.size(); i++) {
			var s = status(urls.get(i));
			var metrics = s.get("replication");
			max = Math.max(max, metrics.get("longestHeartbeatMs").asLong());
			errors += metrics.get("heartbeatErrors").asLong();
			if (s.get("globalLastSeq").asLong() != expected.get("globalLastSeq").asLong()
					|| metrics.get("stateVersion").asLong() != expected.get("replication").get("stateVersion").asLong())
				behind++;
			long downloads = metrics.path("full").asLong() + metrics.path("delta").asLong();
			if ((i + 1) % 3 == 0)
				shared += downloads;
			else
				remote += downloads;
		}
		return new Counts(remote, shared, max, errors, behind);
	}

	private Counts converge(List<String> urls, JsonNode expected) throws Exception {
		var until = System.nanoTime() + TimeUnit.SECONDS.toNanos(45);
		Counts c = counts(urls, expected);
		while (c.behind() > 0 && System.nanoTime() < until) {
			Thread.sleep(100);
			c = counts(urls, expected);
		}
		return c;
	}

	private JsonNode settled(List<String> urls) throws Exception {
		// Listening sockets come up before first sync and voter registration. Wait until
		// those writes and their imports finish before attributing changes to idle waits.
		long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(90);
		while (System.nanoTime() < deadline) {
			var first = status(hub);
			var initial = counts(urls, first);
			if (online(first) != urls.size() + 1 || initial.behind() != 0) {
				Thread.sleep(1000);
				continue;
			}
			Thread.sleep(5000);
			var last = status(hub);
			var check = counts(urls, last);
			if (online(last) == urls.size() + 1 && check.behind() == 0 && initial.remote() == check.remote()
					&& initial.shared() == check.shared()
					&& first.get("replication").get("stateVersion").equals(last.get("replication").get("stateVersion")))
				return last;
		}
		throw new IllegalStateException("Cluster did not settle after startup");
	}

	private long cpu() {
		return children.get(0).info().totalCpuDuration().orElseThrow().toMillis();
	}

	// Optional JDK measurement of all Hub socket writes, including heartbeats and SSE.
	// Only attach to this benchmark's disposable Hub. No request bodies are recorded.
	private void recordWrites(String ... options) throws Exception {
		var command = new ArrayList<>(List.of(Path.of(System.getProperty("java.home"), "bin", "jcmd").toString(),
				Long.toString(children.get(0).pid())));
		command.addAll(List.of(options));
		var process = new ProcessBuilder(command).directory(root.toFile()).inheritIO().start();
		if (!process.waitFor(30, TimeUnit.SECONDS)) {
			process.destroyForcibly();
			throw new IOException("Hub recording timed out");
		}
		if (process.exitValue() != 0)
			throw new IOException("Hub recording failed");
	}

	private double reportWrites(Instant from, Instant until, double elapsed) throws Exception {
		recordWrites("JFR.stop", "name=traffic", "filename=traffic.jfr");
		long bytes = 0;
		var writes = new java.util.TreeSet<Instant>();
		writes.add(until);
		try (var file = new RecordingFile(root.resolve("traffic.jfr"))) {
			while (file.hasMoreEvents()) {
				var event = file.readEvent();
				if (event.getEventType().getName().equals("jdk.SocketWrite") && !event.getEndTime().isBefore(from)
						&& event.getEndTime().isBefore(until) && event.getLong("bytesWritten") > 0) {
					bytes += event.getLong("bytesWritten");
					writes.add(event.getEndTime());
				}
			}
		}
		long silence = 0;
		if (writes.size() < 2 || writes.first().isAfter(from.plusSeconds(2)))
			throw new IOException("Missing beginning of Hub SocketWrite recording");
		var previous = from;
		for (var time : writes) {
			silence = Math.max(silence, java.time.Duration.between(previous, time).toMillis());
			previous = time;
		}
		System.out.printf("Hub socket bytes %d bytes/s %.1f longest write gap %d ms%n", bytes, bytes / elapsed,
				silence);
		return bytes / elapsed;
	}

	// Completion timestamps include timeouts. Lifetime high-water marks cannot be subtracted.
	private boolean reportHeartbeats(Instant from, Instant until, Counts before, Counts end) throws IOException {
		var pattern = Pattern.compile("Spoke heartbeat end=(\\d+) ms=(\\d+) status=(\\d+)");
		long peak = 0, errors = 0, samples = 0;
		int reporting = 0;
		for (int i = 1; i < children.size(); i++) {
			long prior = samples;
			try (var in = Files.newBufferedReader(root.resolve("node-" + i + ".log"))) {
				for (String line; (line = in.readLine()) != null;) {
					var match = pattern.matcher(line);
					if (!match.find())
						continue;
					long time = Long.parseLong(match.group(1));
					if (time < from.toEpochMilli() || time >= until.toEpochMilli())
						continue;
					samples++;
					peak = Math.max(peak, Long.parseLong(match.group(2)));
					if (!"200".equals(match.group(3)))
						errors++;
				}
			}
			if (samples > prior)
				reporting++;
		}
		System.out.printf(
				"Startup peak %d ms errors %d. Load peak %d ms errors %d samples %d Spokes %d/%d. Counter delta %d%n",
				before.maxHeartbeat(), before.errors(), peak, errors, samples, reporting, children.size() - 1,
				end.errors() - before.errors());
		return reporting == children.size() - 1 && peak < 500 && errors == 0 && end.errors() == before.errors();
	}

	private int online(JsonNode status) {
		int count = 0;
		for (var n : status.path("nodes"))
			if (n.path("online").asBoolean())
				count++;
		return count;
	}

	private void sampleWal(long[] peaks) throws IOException {
		for (int db = 0; db < peaks.length; db++) {
			var wal = root.resolve("db" + db).resolve("tigerteam.db-wal");
			peaks[db] = Math.max(peaks[db], Files.size(wal));
		}
	}

	private void run(int seconds, int copies) throws Exception {
		initialize(runner);
		String line = "The replica stores tasks and documents together. Updates are published once per second.\n";
		String payload = line.repeat(1200);
		for (int i = 0; i < 100; i++)
			tool("writeDocument", Map.of("channel", "load", "docName", "load/file-" + i + ".md", "content", payload + i,
					"expectedVersion", 0));
		System.out.println("Seeded " + Files.size(root.resolve("db0/tigerteam.db")) + " bytes");
		List<String> urls = new ArrayList<>();
		for (int i = 1; i < 3 * copies; i++) {
			urls.add(start(runner, i % 3));
			if (i % 3 == 2)
				System.out.println("Ready " + (i + 1));
		}
		for (int i = 0; i < 60 && online(status(hub)) != 3 * copies; i++)
			Thread.sleep(1000);
		var alice = new ReplicaBenchmark(this, "alice", hub);
		var bob = new ReplicaBenchmark(this, "bob", urls.getFirst());
		var idle = settled(urls);
		var initial = converge(urls, idle);
		var left = alice.listen(idle.get("globalLastSeq").asLong(), 7);
		var right = bob.listen(idle.get("globalLastSeq").asLong(), 7);
		int idleWaits = left.get() + right.get();
		Thread.sleep(2000);
		var quiet = status(hub);
		var baseline = converge(urls, quiet);
		long changes = quiet.get("replication").get("stateVersion").asLong()
				- idle.get("replication").get("stateVersion").asLong();
		System.out.printf("Quiet waits %d version changes %d downloads %d before %s after %s%n", idleWaits, changes,
				baseline.remote() + baseline.shared() - initial.remote() - initial.shared(), initial, baseline);
		boolean record = Boolean.getBoolean("tigerteam.benchmark.jfr");
		if (record) {
			Files.writeString(root.resolve("traffic.jfc"), """
					<configuration version="2.0" label="Hub writes">
					  <event name="jdk.SocketWrite">
					    <setting name="enabled">true</setting>
					    <setting name="stackTrace">false</setting>
					    <setting name="threshold">0 ms</setting>
					  </event>
					</configuration>
					""");
			// A disk-backed JFR flush can block the event loop inside SocketWrite.commit.
			// Retain the recording in memory and dump only after the timed interval.
			recordWrites("JFR.start", "name=traffic", "settings=traffic.jfc", "disk=false");
		}
		var os = (com.sun.management.OperatingSystemMXBean) java.lang.management.ManagementFactory
				.getOperatingSystemMXBean();
		var loads = new java.util.DoubleSummaryStatistics();
		os.getCpuLoad();
		var startup = counts(urls, quiet);
		var before = status(hub);
		if (online(before) != 3 * copies)
			throw new IllegalStateException("Only " + online(before) + " nodes ready");
		try (var probe = ReplicaStallProbe.start(root, seconds)) {
			var from = Instant.now();
			long cpu0 = cpu(), start = System.nanoTime();
			left = alice.listen(before.get("globalLastSeq").asLong(), seconds);
			right = bob.listen(before.get("globalLastSeq").asLong(), seconds);
			int min = 3 * copies;
			long[] peakWal = new long[3];
			sampleWal(peakWal);
			for (int i = 0; i < seconds; i++) {
				tool("postMessage", Map.of("channel", "load", "body", "Benchmark message " + i));
				min = Math.min(min, online(status(hub)));
				if ((i + 1) % 60 == 0)
					System.out.println("Messages " + (i + 1) + " minimum online " + min);
				// Sample during the existing pause without shifting the next message deadline.
				long deadline = start + TimeUnit.SECONDS.toNanos(i + 1);
				do {
					sampleWal(peakWal);
					TimeUnit.NANOSECONDS
							.sleep(Math.min(TimeUnit.MILLISECONDS.toNanos(100), deadline - System.nanoTime()));
				} while (System.nanoTime() < deadline);
				double load = os.getCpuLoad();
				if (load >= 0)
					loads.accept(100 * load);
			}
			var after = status(hub);
			var until = Instant.now();
			double elapsed = (System.nanoTime() - start) / 1e9;
			long diff = cpu() - cpu0;
			long traffic = replicaBytes(after) - replicaBytes(before);
			System.out.printf(
					"Seconds %.2f snapshot + delta bytes %d bytes/s %.1f CPU ms %d CPU cores %.3f min online %d%n",
					elapsed, traffic, traffic / elapsed, diff, diff / (1000 * elapsed), min);
			System.out.println("Hub " + after.path("replication"));
			System.out.printf("System CPU mean %.1f%% max %.1f%% samples %d%n", loads.getAverage(), loads.getMax(),
					loads.getCount());
			long stopped = System.nanoTime();
			var end = converge(urls, after);
			sampleWal(peakWal);
			for (int db = 0; db < peakWal.length; db++)
				System.out.printf("db%d sampled peak WAL %d bytes%n", db, peakWal[db]);
			System.out.printf("Convergence check %d ms seq %d version %d remote downloads %d shared downloads %d %s%n",
					TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - stopped), after.get("globalLastSeq").asLong(),
					after.get("replication").get("stateVersion").asLong(), end.remote() - baseline.remote(),
					end.shared() - baseline.shared(), end);
			System.out.println("Load waits " + (left.get() + right.get()));
			double rate = record ? reportWrites(from, until, elapsed) : traffic / elapsed;
			boolean bounded = java.util.Arrays.stream(peakWal).allMatch(size -> size <= 64L * 1024 * 1024);
			if (!reportHeartbeats(from, until, startup, end) || rate >= 200000 || !bounded || changes != 0
					|| initial.remote() != baseline.remote() || end.shared() != 0 || initial.behind() != 0
					|| baseline.behind() != 0 || end.behind() != 0 || min != 3 * copies)
				throw new IllegalStateException("Replication load targets missed, see measurements above");
		}
	}

	private long replicaBytes(JsonNode status) {
		var metrics = status.path("replication");
		return metrics.path("snapshotBytesSent").asLong() + metrics.path("deltaBytesSent").asLong();
	}

	private void previous(Path old) throws Exception {
		try {
			initialize(old);
			checkPrevious(start(runner, 1), true);
		} finally {
			stop();
			for (var child : children)
				child.waitFor(10, TimeUnit.SECONDS);
		}
		var reverse = new ReplicaBenchmark(runner);
		try {
			reverse.initialize(runner);
			reverse.checkPrevious(reverse.start(old, 1), false);
		} finally {
			reverse.stop();
		}
	}

	private void checkPrevious(String url, boolean newSpoke) throws Exception {
		settled(List.of(url));
		for (int i = 0; i < 2; i++) {
			tool("postMessage", Map.of("channel", "load", "body", "mixed message " + i));
			var expected = status(hub);
			var result = converge(List.of(url), expected);
			var metrics = status(url).path("replication");
			System.out.printf("Previous %s %s %s%n", newSpoke ? "Hub" : "Spoke", result, metrics);
			if (result.behind() != 0 || metrics.path("delta").asLong() != 0 || metrics.path("full").asLong() == 0
					|| newSpoke && !metrics.path("lastFallbackReason").asString("").contains("does not support delta"))
				throw new IllegalStateException("Mixed replication failed");
		}
	}

	private void legacy(Path old) throws Exception {
		initialize(runner);
		tool("acquireLock", Map.of("channel", "load", "lockKey", "build", "ttlSeconds", 600));
		String current = start(runner, 1);
		var db = root.resolve("db1");
		awaitReplica(db, 0, 1);
		// The Spoke may still hold the lock after committing its initial snapshot.
		// A missed tryLock must never skip the old writer and report a false pass.
		long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(35);
		while (ReplicaSync.withLock(db, retry -> {
			start(old, 1);
			tool("postMessage", Map.of("channel", "load", "body", "Trigger an older full import"));
			awaitReplica(db, 1, 0);
			return true;
		}) == null) {
			if (System.nanoTime() >= deadline)
				throw new IOException("Could not acquire replica lock for the legacy writer");
			Thread.sleep(100);
		}
		awaitReplica(db, 0, 1);
		System.out.println("Restored after legacy write " + status(current).path("replication"));
		stop();
		for (var child : children)
			child.waitFor(10, TimeUnit.SECONDS);
		var reverse = new ReplicaBenchmark(runner);
		try {
			reverse.initialize(old);
			var url = reverse.start(runner, 1);
			reverse.tool("postMessage", Map.of("channel", "load", "body", "Legacy Hub event"));
			Thread.sleep(5000);
			var s = reverse.status(url);
			if (s.path("globalLastSeq").asLong() != reverse.status(reverse.hub).path("globalLastSeq").asLong())
				throw new IllegalStateException("Legacy Hub did not replicate");
			System.out.println("Legacy Hub " + s.path("replication"));
		} finally {
			reverse.stop();
		}
	}

	private void awaitReplica(Path db, int mark, int locks) throws Exception {
		try (var c = java.sql.DriverManager.getConnection("jdbc:sqlite:" + db.resolve("tigerteam.db"));
				var st = c.createStatement()) {
			for (int tries = 0; tries < 200; tries++) {
				try (var r = st.executeQuery(
						"SELECT local_hub_epoch,last_imported_epoch,replica_stale,(SELECT COUNT(*) FROM channel_locks) FROM cluster_meta")) {
					if (r.next() && r.getInt(3) == mark && r.getInt(4) == locks) {
						System.out.printf("local epoch %d imported %d mark %d locks %d%n", r.getLong(1), r.getLong(2),
								mark, locks);
						if (mark == 1 && r.getLong(1) != r.getLong(2))
							throw new IllegalStateException("Expected matching epochs");
						return;
					}
				}
				Thread.sleep(100);
			}
			throw new IllegalStateException("Expected mark " + mark + " locks " + locks);
		}
	}
}
