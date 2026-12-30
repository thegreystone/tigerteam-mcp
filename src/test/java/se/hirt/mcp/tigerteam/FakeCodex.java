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
import tools.jackson.databind.node.ArrayNode;
import tools.jackson.databind.node.ObjectNode;

import java.io.BufferedReader;
import java.io.IOException;
import java.io.InputStreamReader;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;

/**
 * A scripted {@code codex app-server} for tests, run as a real child process. The directory in its
 * first argument holds its thread history, a log of what it was sent, and the script for the next
 * turn. Message shapes follow what codex-cli 0.180.0 sends.
 */
final class FakeCodex {
	private static final ObjectMapper JSON = new ObjectMapper();
	private static Path dir;
	private static ObjectNode store;
	private static BufferedReader in;

	private FakeCodex() {
	}

	public static void main(String[] args) throws Exception {
		dir = Path.of(args[0]);
		Path history = dir.resolve("history.json");
		store = Files.exists(history) ? (ObjectNode) JSON.readTree(Files.readAllBytes(history))
				: JSON.createObjectNode();
		in = new BufferedReader(new InputStreamReader(System.in, StandardCharsets.UTF_8));
		for (JsonNode m = read(); m != null; m = read()) {
			JsonNode params = m.path("params");
			switch (m.path("method").asString("")) {
			case "initialize" -> reply(m, JSON.createObjectNode().put("userAgent", "tigerteam-watch/0.0.1 (fake)"));
			case "thread/start" -> {
				ObjectNode thread = thread("thr-" + System.nanoTime(), params.path("cwd").asString());
				// As with the real one, a thread without a turn is not stored.
				store.set("unsaved", thread);
				reply(m, JSON.createObjectNode().set("thread", thread));
			}
			case "thread/resume" -> {
				JsonNode thread = store.path("thread");
				if (thread.path("id").asString("").equals(params.path("threadId").asString()))
					reply(m, JSON.createObjectNode().set("thread", thread));
				else if (script().equals("thread-in-use"))
					error(m, -32600);
				else
					error(m, -32600, "no rollout found for thread id " + params.path("threadId").asString());
			}
			case "thread/turns/list" -> list(m);
			case "thread/read" -> reply(m, JSON.createObjectNode());
			case "turn/start" -> turn(m, script());
			default -> {
			}
			}
		}
	}

	private static JsonNode read() throws IOException {
		String line = in.readLine();
		if (line == null)
			return null;
		Files.writeString(dir.resolve("log"), line + "\n", StandardOpenOption.CREATE, StandardOpenOption.APPEND);
		return JSON.readTree(line);
	}

	private static String script() throws IOException {
		Path script = dir.resolve("script");
		return Files.exists(script) ? Files.readString(script) : "ok";
	}

	private static ObjectNode thread(String id, String cwd) {
		ObjectNode thread = JSON.createObjectNode().put("id", id).put("cwd", cwd);
		thread.putObject("status").put("type", "idle");
		return thread;
	}

	private static void list(JsonNode m) throws IOException {
		ObjectNode result = JSON.createObjectNode();
		ArrayNode data = result.putArray("data");
		JsonNode turns = store.path("turns");
		int from = m.path("params").has("cursor") ? Integer.parseInt(m.path("params").path("cursor").asString()) : 0;
		int to = Math.min(turns.size(), from + m.path("params").path("limit").asInt());
		for (int i = from; i < to; i++)
			data.add(turns.get(turns.size() - 1 - i));
		if (to < turns.size())
			result.put("nextCursor", Integer.toString(to));
		reply(m, result);
	}

	private static void turn(JsonNode m, String script) throws Exception {
		if (Files.exists(dir.resolve("state-path"))) {
			Path state = Path.of(Files.readString(dir.resolve("state-path")));
			Files.writeString(dir.resolve("states"), Files.readString(state) + "\n", StandardOpenOption.CREATE,
					StandardOpenOption.APPEND);
		}
		if (script.equals("refuse")) {
			error(m, -32600);
			return;
		}
		if (script.equals("die-unseen"))
			System.exit(3);
		if (store.has("unsaved")) {
			store.set("thread", store.remove("unsaved"));
			store.putArray("turns");
		}
		String thread = m.path("params").path("threadId").asString();
		ArrayNode turns = (ArrayNode) store.path("turns");
		String id = "turn-" + (turns.size() + 1);
		ObjectNode turn = turns.addObject().put("id", id).put("status", "interrupted");
		JsonNode output = m.path("params").path("toolOutput");
		ObjectNode item = turn.putArray("items").addObject().put("type", "functionCallOutput").put("id", "fco-" + id)
				.put("name", output.path("name").asString()).put("output", output.path("output").asString());
		save();
		if (script.equals("die-before-reply"))
			System.exit(3);
		if (script.equals("early")) {
			item(thread, id, "item/started", item);
			complete(thread, turn, "completed");
			accept(m, id);
			return;
		}
		accept(m, id);
		status(thread, "active");
		// Neither of these belongs to the turn.
		item("another-thread", id, "item/started", item);
		complete("another-thread", turn.deepCopy(), "failed");
		if (script.equals("die-running"))
			System.exit(3);
		if (!script.equals("no-output"))
			item(thread, id, "item/started", item);
		if (script.equals("command") || script.equals("file"))
			approval(thread, id, script);
		while (script().equals("hold"))
			Thread.sleep(10);
		if (script.equals("die-completed")) {
			turn.put("status", "completed");
			save();
			System.exit(3);
		}
		status(thread, "idle");
		if (script.equals("busy"))
			status(thread, "active");
		complete(thread, turn, script.equals("fail") ? "failed" : "completed");
		// Something else keeps the thread busy after our turn.
		while (script().equals("busy"))
			Thread.sleep(10);
		if (script.equals("busy"))
			status(thread, "idle");
	}

	private static void approval(String thread, String turn, String kind) throws IOException {
		ObjectNode item = JSON.createObjectNode().put("id", "call-1");
		if (kind.equals("command"))
			item.put("type", "commandExecution").put("command", "echo hi").put("cwd", "/w");
		else
			item.put("type", "fileChange").putArray("changes").addObject().put("path", "/w/a").put("diff", "hello\n")
					.putObject("kind").put("type", "add");
		item(thread, turn, "item/started", item);
		ObjectNode ask = JSON.createObjectNode().put("id", 0);
		ObjectNode params = ask.putObject("params").put("threadId", thread).put("turnId", turn).put("itemId", "call-1");
		if (kind.equals("command"))
			params.put("command", "echo hi").put("cwd", "/w").putArray("availableDecisions").add("accept")
					.add("cancel");
		ask.put("method",
				kind.equals("command") ? "item/commandExecution/requestApproval" : "item/fileChange/requestApproval");
		send(ask);
		// The turn goes on only after the answer.
		for (JsonNode m = read(); m != null && m.has("method"); m = read()) {
		}
	}

	private static void save() throws IOException {
		Files.write(dir.resolve("history.json"), JSON.writeValueAsBytes(store));
	}

	private static void accept(JsonNode m, String id) {
		ObjectNode result = JSON.createObjectNode();
		result.putObject("turn").put("id", id).put("status", "inProgress");
		reply(m, result);
	}

	private static void item(String thread, String turn, String method, JsonNode item) {
		ObjectNode params = JSON.createObjectNode().put("threadId", thread).put("turnId", turn);
		params.set("item", item);
		notification(method, params);
	}

	private static void complete(String thread, ObjectNode turn, String status) throws IOException {
		turn.put("status", status);
		save();
		ObjectNode params = JSON.createObjectNode().put("threadId", thread);
		params.putObject("turn").put("id", turn.path("id").asString()).put("status", status);
		notification("turn/completed", params);
	}

	private static void status(String thread, String type) {
		ObjectNode params = JSON.createObjectNode().put("threadId", thread);
		params.putObject("status").put("type", type);
		notification("thread/status/changed", params);
	}

	private static void notification(String method, ObjectNode params) {
		ObjectNode message = JSON.createObjectNode().put("method", method);
		message.set("params", params);
		send(message);
	}

	private static void reply(JsonNode request, JsonNode result) {
		ObjectNode message = JSON.createObjectNode();
		message.set("id", request.get("id"));
		message.set("result", result);
		send(message);
	}

	private static void error(JsonNode request, int code) {
		error(request, code, "PRIVATE");
	}

	private static void error(JsonNode request, int code, String text) {
		ObjectNode message = JSON.createObjectNode();
		message.set("id", request.get("id"));
		message.putObject("error").put("code", code).put("message", text);
		send(message);
	}

	private static void send(JsonNode message) {
		byte[] line = (JSON.writeValueAsString(message) + "\n").getBytes(StandardCharsets.UTF_8);
		System.out.write(line, 0, line.length);
		System.out.flush();
	}
}
