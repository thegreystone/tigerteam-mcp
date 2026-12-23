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
import java.io.InputStream;
import java.io.InputStreamReader;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ScheduledThreadPoolExecutor;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;

import tools.jackson.core.JacksonException;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.ObjectMapper;
import tools.jackson.databind.json.JsonMapper;
import tools.jackson.databind.DeserializationFeature;

import static se.hirt.mcp.tigerteam.TigerTeamWatch.Failure;

/** A private unbound Streamable HTTP session. No cluster credentials or server-side services. */
final class WatchMcpClient implements AutoCloseable {
	static final ObjectMapper JSON = JsonMapper.builder().enable(DeserializationFeature.FAIL_ON_TRAILING_TOKENS)
			.build();
	private static final String VERSION = "2025-06-18";
	private static final int MAX_BYTES = 8 * 1024 * 1024;
	private final HttpClient http = HttpClient.newBuilder().proxy(HttpClient.Builder.NO_PROXY)
			.version(HttpClient.Version.HTTP_1_1).connectTimeout(Duration.ofSeconds(3))
			.followRedirects(HttpClient.Redirect.NEVER).build();
	private final ScheduledThreadPoolExecutor timers = new ScheduledThreadPoolExecutor(1,
			Thread.ofPlatform().daemon().name("watch-timeout").factory());
	private final URI endpoint;
	private final AtomicBoolean closed = new AtomicBoolean();
	private volatile String session;
	private volatile String protocol;
	private volatile int waiting;
	private volatile InputStream responseStream;
	private int nextId;

	WatchMcpClient(URI endpoint) {
		this.endpoint = endpoint;
		timers.setRemoveOnCancelPolicy(true);
	}

	void initialize(long deadline) throws IOException, InterruptedException {
		JsonNode result = rpc("initialize", Map.of("protocolVersion", VERSION, "capabilities", Map.of(), "clientInfo",
				Map.of("name", "tigerteam-watch", "version", "1")), deadline, 5000, false);
		String version = result.path("protocolVersion").asString("");
		if (!Set.of(VERSION, "2025-11-25", "2025-03-26").contains(version) || session == null || session.isBlank()) {
			throw new Failure(6, "Incompatible MCP version or missing session ID");
		}
		protocol = version;
		var request = post(Map.of("jsonrpc", "2.0", "method", "notifications/initialized"),
				Math.min(5000, remaining(deadline)));
		var response = http.send(request,
				HttpResponse.BodyHandlers.limiting(HttpResponse.BodyHandlers.discarding(), MAX_BYTES));
		checkStatus(response.statusCode());
	}

	JsonNode call(String name, Map<String, Object> arguments, long deadline) throws IOException, InterruptedException {
		boolean wait = "waitForEvents".equals(name);
		int timeout = wait ? ((Integer) arguments.get("timeoutSeconds")) * 1000 + 5000 : 5000;
		JsonNode result = rpc("tools/call", Map.of("name", name, "arguments", arguments), deadline, timeout, wait);
		if (result.path("isError").asBoolean(false)) {
			throw new IOException("Gateway tool failed");
		}
		JsonNode payload = result.path("content").path(0).path("text");
		if (!payload.isString())
			throw invalid();
		return parse(payload.asString());
	}

	// nanoTime has an arbitrary origin. Only differences between nearby instants are ordered.
	static long earlier(long a, long b) {
		return a - b <= 0 ? a : b;
	}

	static long remaining(long deadline) {
		long millis = TimeUnit.NANOSECONDS.toMillis(deadline - System.nanoTime());
		if (millis <= 0)
			throw new Failure(3, "Watch deadline reached");
		return millis;
	}

	private HttpRequest.Builder request(long timeoutMs) {
		HttpRequest.Builder b = HttpRequest.newBuilder(endpoint).timeout(Duration.ofMillis(timeoutMs)).header("Accept",
				"application/json, text/event-stream");
		if (session != null)
			b.header("Mcp-Session-Id", session);
		if (protocol != null)
			b.header("MCP-Protocol-Version", protocol);
		return b;
	}

	private HttpRequest post(Map<String, ?> body, long timeoutMs) {
		return request(timeoutMs).header("Content-Type", "application/json")
				.POST(HttpRequest.BodyPublishers.ofByteArray(JSON.writeValueAsBytes(body))).build();
	}

	private JsonNode rpc(String method, Map<String, ?> params, long deadline, int timeout, boolean wait)
			throws IOException, InterruptedException {
		int id = ++nextId;
		long until = earlier(deadline, System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(timeout));
		HttpRequest req = post(Map.of("jsonrpc", "2.0", "id", id, "method", method, "params", params),
				remaining(until));
		if (wait)
			waiting = id;
		var response = http.send(req,
				HttpResponse.BodyHandlers.limiting(HttpResponse.BodyHandlers.ofInputStream(), MAX_BYTES));
		try (InputStream input = response.body()) {
			responseStream = input;
			checkStatus(response.statusCode());
			if (method.equals("initialize"))
				session = response.headers().firstValue("Mcp-Session-Id").orElse(null);
			// HttpRequest.timeout alone cannot bound a streaming response after the headers arrive.
			var guard = timers.schedule(() -> {
				if (wait)
					cancelWait();
				closeStream(input);
			}, Math.max(0, until - System.nanoTime()), TimeUnit.NANOSECONDS);
			try {
				var reader = new BufferedReader(new InputStreamReader(input, StandardCharsets.UTF_8.newDecoder()));
				String mime = response.headers().firstValue("Content-Type").orElse("").split(";", 2)[0].strip();
				JsonNode msg;
				if ("text/event-stream".equalsIgnoreCase(mime)) {
					msg = readEventStream(reader, id);
				} else if ("application/json".equalsIgnoreCase(mime)) {
					msg = parse(new String(input.readAllBytes(), StandardCharsets.UTF_8));
				} else
					throw invalid();
				if (!matching(msg, id))
					throw invalid();
				if (wait)
					waiting = 0;
				if (msg.has("error")) {
					long code = msg.path("error").path("code").asLong();
					if (code == -32601 || code == -32602)
						throw new Failure(6, "Unsupported MCP method or parameters");
					throw new IOException("MCP request failed");
				}
				if (!msg.path("result").isObject())
					throw invalid();
				return msg.get("result");
			} finally {
				guard.cancel(false);
			}
		} finally {
			responseStream = null;
		}
	}

	private static void checkStatus(int code) throws IOException {
		if (code == 401 || code == 403)
			throw new Failure(5, "MCP authorization refused");
		if (code == 404 || code == 408 || code == 429 || code >= 500)
			throw new IOException("MCP session unavailable");
		if (code != 200 && code != 202)
			throw new Failure(6, "Unexpected MCP HTTP status " + code);
	}

	static JsonNode readEventStream(BufferedReader reader, int id) throws IOException {
		StringBuilder data = new StringBuilder();
		for (int lines = 0; lines < 16384; lines++) {
			String line = reader.readLine();
			if (line == null)
				throw new IOException("Incomplete MCP stream");
			if (line.isEmpty() && !data.isEmpty()) {
				JsonNode frame = parse(data.toString());
				if (matching(frame, id))
					return frame;
				data.setLength(0);
			} else if (line.startsWith("data:")) {
				data.append(line, line.startsWith("data: ") ? 6 : 5, line.length()).append('\n');
			}
		}
		throw invalid();
	}

	private static boolean matching(JsonNode frame, int id) {
		return frame.path("id").isIntegralNumber() && frame.path("id").asLong() == id
				&& "2.0".equals(frame.path("jsonrpc").asString("")) && !frame.has("method");
	}

	private static JsonNode parse(String text) {
		try {
			JsonNode result = JSON.readTree(text);
			if (result != null && result.isObject())
				return result;
		} catch (JacksonException ignored) {
			// Never echo a remote exception or JSON fragment to the terminal.
		}
		throw invalid();
	}

	private static Failure invalid() {
		return new Failure(6, "Invalid MCP response");
	}

	private static void closeStream(InputStream stream) {
		if (stream != null)
			try {
				stream.close();
			} catch (IOException ignored) {
			}
	}

	private synchronized void cancelWait() {
		if (waiting == 0 || session == null)
			return;
		int id = waiting;
		waiting = 0;
		try {
			http.send(
					post(Map.of("jsonrpc", "2.0", "method", "notifications/cancelled", "params",
							Map.of("requestId", id, "reason", "watch stopped")), 400),
					HttpResponse.BodyHandlers.discarding());
		} catch (Exception ignored) {
			// Cancellation and session cleanup are best effort.
		}
	}

	@Override
	public void close() {
		if (!closed.compareAndSet(false, true))
			return;
		cancelWait();
		closeStream(responseStream);
		if (session != null)
			try {
				http.send(request(400).DELETE().build(), HttpResponse.BodyHandlers.discarding());
			} catch (Exception ignored) {
				// A retired session may already be gone.
			}
		timers.shutdownNow();
		http.shutdownNow();
	}
}
