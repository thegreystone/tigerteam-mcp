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

import se.hirt.mcp.tigerteam.TigerTeamWatch.Failure;
import tools.jackson.core.JacksonException;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.node.ObjectNode;

import java.io.BufferedInputStream;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.nio.file.Path;
import java.util.List;
import java.util.Map;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.Consumer;

import static se.hirt.mcp.tigerteam.WatchMcpClient.JSON;

/**
 * One {@code codex app-server} child on private pipes, speaking JSON lines. A reader thread hands
 * out every message at once, so replies and approval requests are handled while a turn runs.
 * Nothing that the child says is repeated in a diagnostic.
 */
final class CodexAppServer implements AutoCloseable {
	private static final int MAX_LINE = 64 * 1024 * 1024;
	private final Process process;
	private final Consumer<JsonNode> messages;
	private final Runnable ended;
	private final Map<Long, CompletableFuture<JsonNode>> requests = new ConcurrentHashMap<>();
	private final BlockingQueue<ObjectNode> outgoing = new LinkedBlockingQueue<>();
	private final AtomicBoolean gone = new AtomicBoolean();
	private final Thread writer;
	private long nextId;

	/**
	 * Starts the child. Notifications and server requests go to messages, on the reader thread. The
	 * callback for the end runs once, when the child exits or breaks the protocol.
	 */
	CodexAppServer(List<String> command, Path workspace, Consumer<JsonNode> messages, Runnable ended) {
		this.messages = messages;
		this.ended = ended;
		try {
			process = new ProcessBuilder(command).directory(workspace.toFile())
					.redirectError(ProcessBuilder.Redirect.DISCARD).start();
		} catch (IOException ex) {
			throw new Failure(4, "Cannot start the Codex executable");
		}
		writer = Thread.ofPlatform().daemon().name("codex-writer").start(this::write);
		Thread.ofPlatform().daemon().name("codex-reader").start(this::read);
	}

	private void read() {
		try (InputStream in = new BufferedInputStream(process.getInputStream(), 64 * 1024)) {
			for (byte[] line = line(in); line != null; line = line(in)) {
				if (line.length == 0)
					continue;
				JsonNode message = JSON.readTree(line);
				if (!message.isObject())
					break;
				if (message.has("method")) {
					messages.accept(message);
				} else if (message.path("id").isIntegralNumber()) {
					CompletableFuture<JsonNode> reply = requests.remove(message.path("id").asLong());
					if (reply != null)
						reply.complete(message);
				}
			}
		} catch (IOException | RuntimeException ignored) {
			// A broken or unreadable stream ends this child.
		} finally {
			end();
		}
	}

	private static byte[] line(InputStream in) throws IOException {
		ByteArrayOutputStream line = new ByteArrayOutputStream();
		for (int b = in.read(); b != '\n'; b = in.read()) {
			if (b < 0)
				return null;
			if (line.size() >= MAX_LINE)
				throw new IOException("Line too long");
			line.write(b);
		}
		return line.toByteArray();
	}

	// A child that stops reading blocks this thread only. Its caller then runs into the reply timeout.
	private void write() {
		try (OutputStream out = process.getOutputStream()) {
			while (true) {
				byte[] line = JSON.writeValueAsBytes(outgoing.take());
				out.write(line);
				out.write('\n');
				out.flush();
			}
		} catch (IOException | JacksonException ignored) {
			end();
		} catch (InterruptedException stopped) {
			// Closing the stream tells the child to exit.
		}
	}

	private void end() {
		if (!gone.compareAndSet(false, true))
			return;
		for (CompletableFuture<JsonNode> reply : requests.values())
			reply.completeExceptionally(new IOException("Codex ended"));
		ended.run();
	}

	private void send(ObjectNode message) {
		outgoing.add(message);
	}

	void notify(String method) {
		send(JSON.createObjectNode().put("method", method));
	}

	/** Answers a request of the child. The ID keeps its JSON type. */
	void reply(JsonNode id, String field, ObjectNode content) {
		ObjectNode message = JSON.createObjectNode();
		message.set("id", id);
		message.set(field, content);
		send(message);
	}

	/** Returns the whole reply, with a result or an error, or null if none came. */
	JsonNode request(String method, ObjectNode params, long timeoutMillis) throws InterruptedException {
		long id = ++nextId;
		CompletableFuture<JsonNode> reply = new CompletableFuture<>();
		requests.put(id, reply);
		if (gone.get())
			return null;
		ObjectNode message = JSON.createObjectNode().put("id", id).put("method", method);
		message.set("params", params);
		send(message);
		try {
			return reply.get(timeoutMillis, TimeUnit.MILLISECONDS);
		} catch (ExecutionException | TimeoutException ex) {
			return null;
		} finally {
			requests.remove(id);
		}
	}

	@Override
	public void close() {
		writer.interrupt();
		try {
			if (process.waitFor(2, TimeUnit.SECONDS))
				return;
		} catch (InterruptedException ex) {
			Thread.currentThread().interrupt();
		}
		process.descendants().forEach(ProcessHandle::destroyForcibly);
		process.destroyForcibly();
	}
}
