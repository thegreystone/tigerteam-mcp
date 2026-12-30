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

import java.nio.charset.StandardCharsets;
import java.util.Map;
import java.util.TreeMap;

import tools.jackson.core.StreamReadFeature;
import tools.jackson.core.JacksonException;
import tools.jackson.databind.DeserializationFeature;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.json.JsonMapper;
import tools.jackson.databind.node.JsonNodeFactory;
import tools.jackson.databind.node.ObjectNode;

/**
 * One tool call of a harness in the exact form that somebody approves. Two calls share a
 * fingerprint only if every field is the same. So numbers keep all their digits, and a repeated key
 * is refused: the harness might run the value that nobody saw.
 */
record ApprovalAction(String harness, String tool, String cwd, String json, String fingerprint) {
	static final int MAX_BYTES = 64 * 1024;

	static final JsonMapper EXACT = JsonMapper.builder().enable(StreamReadFeature.STRICT_DUPLICATE_DETECTION)
			.enable(DeserializationFeature.USE_BIG_DECIMAL_FOR_FLOATS)
			.enable(DeserializationFeature.USE_BIG_INTEGER_FOR_INTS)
			.enable(DeserializationFeature.FAIL_ON_TRAILING_TOKENS).build();
	private static final JsonNodeFactory NODES = JsonNodeFactory.instance;

	/** From the parts that a harness hook supplies. {@code input} is the JSON of the tool input. */
	static ApprovalAction of(String harness, String tool, String cwd, String input) {
		JsonNode parsed = parse(input);
		if (!parsed.isObject())
			throw new IllegalArgumentException("The tool input must be a JSON object");
		ObjectNode fields = (ObjectNode) parsed;
		// Free text that a model words differently at each attempt. It has no effect on the command.
		// Only for these two tools: a tool of an MCP server can have a field of the same name that matters.
		if ("claude-code".equals(harness) && "Bash".equals(tool))
			fields.remove("description");
		if ("agy".equals(harness) && "run_command".equals(tool))
			fields.remove("toolSummary");
		ObjectNode action = NODES.objectNode();
		action.put("harness", harness);
		action.put("tool", tool);
		action.put("cwd", cwd);
		action.set("input", fields);
		return read(write(action));
	}

	/** Reads an action that another node sent, and calculates its fingerprint anew. */
	static ApprovalAction read(String json) {
		if (json == null || json.isBlank())
			throw new IllegalArgumentException("The action is missing");
		if (json.getBytes(StandardCharsets.UTF_8).length > MAX_BYTES)
			throw tooLarge();
		JsonNode action = parse(json);
		if (!action.isObject() || action.size() != 4 || !action.path("input").isObject())
			throw new IllegalArgumentException("An action consists of harness, tool, cwd and input");
		String canonical = write(action);
		byte[] bytes = canonical.getBytes(StandardCharsets.UTF_8);
		if (bytes.length > MAX_BYTES)
			throw tooLarge();
		return new ApprovalAction(text(action, "harness"), text(action, "tool"), text(action, "cwd"), canonical,
				TigerTeamTlsAndAuth.sha256Hex(bytes));
	}

	private static IllegalArgumentException tooLarge() {
		return new IllegalArgumentException("The action is larger than " + MAX_BYTES / 1024
				+ " KiB. It is not sent for approval, because nobody would see all of it");
	}

	private static String text(JsonNode action, String key) {
		JsonNode value = action.get(key);
		if (value == null || !value.isString() || value.stringValue().isBlank())
			throw new IllegalArgumentException("The action has no " + key);
		return value.stringValue();
	}

	private static JsonNode parse(String json) {
		try {
			return EXACT.readTree(json == null ? "" : json);
		} catch (JacksonException e) {
			throw new IllegalArgumentException("The action is not valid JSON: " + e.getOriginalMessage());
		}
	}

	private static String write(JsonNode node) {
		return EXACT.writeValueAsString(sorted(node));
	}

	private static JsonNode sorted(JsonNode node) {
		if (node.isObject()) {
			var fields = new TreeMap<String, JsonNode>();
			for (Map.Entry<String, JsonNode> field : node.properties())
				fields.put(field.getKey(), sorted(field.getValue()));
			var out = NODES.objectNode();
			fields.forEach(out::set);
			return out;
		}
		if (node.isArray()) {
			var out = NODES.arrayNode();
			node.forEach(item -> out.add(sorted(item)));
			return out;
		}
		return node;
	}
}
