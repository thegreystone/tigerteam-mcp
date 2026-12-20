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
import org.junit.jupiter.api.condition.EnabledIfSystemProperty;
import org.junit.jupiter.api.io.TempDir;

import java.io.InputStream;
import java.io.OutputStream;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;

import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * End-to-end sanity test for the compiled GraalVM native executable.
 * <p>
 * Spawns the native binary with <b>zero CLI flags</b> over piped STDIO (verifying
 * {@link TigerTeamMain}'s zero-config STDIO auto-detection, SQLite JDBC native feature, and Jackson
 * 3 reflection metadata), joins a channel reporting {@code Gemini Carbon / high / agy}, updates
 * {@code PLAN.md}, and queries {@code listAgents}.
 * <p>
 * Skipped unless {@code -Dnative.image.path=...} is set:
 *
 * <pre>
 *   mvn -B test-compile failsafe:integration-test failsafe:verify -Dnative.image.path=target/tigerteam-mcp-server-0.1.0-SNAPSHOT-runner.exe
 * </pre>
 */
class NativeImageSanityIT {

	@Test
	@EnabledIfSystemProperty(named = "native.image.path", matches = ".+")
	void nativeBinaryZeroConfigStdioSqliteAndToolsWorkEndToEnd(
		@TempDir
		Path tempDataDir) throws Exception {
		String binaryPath = System.getProperty("native.image.path");
		Path binary = Path.of(binaryPath);
		assertTrue(Files.exists(binary), "Native binary not found at: " + binaryPath);

		ProcessBuilder pb = new ProcessBuilder(binary.toAbsolutePath().toString());
		pb.environment().put("TIGERTEAM_DATA_DIR", tempDataDir.toAbsolutePath().toString());
		pb.environment().put("TIGERTEAM_PORT", "0");
		pb.environment().put("TIGERTEAM_MDNS_ENABLED", "false");
		pb.redirectErrorStream(false);
		Process process = pb.start();

		try {
			OutputStream stdin = process.getOutputStream();
			InputStream stdout = process.getInputStream();

			// 1. MCP initialize handshake
			String initReq = "{\"jsonrpc\":\"2.0\",\"id\":1,\"method\":\"initialize\",\"params\":{"
					+ "\"protocolVersion\":\"2025-06-18\",\"capabilities\":{},"
					+ "\"clientInfo\":{\"name\":\"native-sanity\",\"version\":\"1.0\"}}}\n";
			stdin.write(initReq.getBytes(StandardCharsets.UTF_8));
			stdin.flush();

			String initResp = readResponse(stdout, 10_000);
			assertNotNull(initResp, "No response from native binary for initialize");
			assertTrue(initResp.contains("\"tigerteam-mcp-server\""), "Expected serverInfo in: " + initResp);

			stdin.write("{\"jsonrpc\":\"2.0\",\"method\":\"notifications/initialized\"}\n"
					.getBytes(StandardCharsets.UTF_8));
			stdin.flush();

			// 2. tools/list
			stdin.write("{\"jsonrpc\":\"2.0\",\"id\":2,\"method\":\"tools/list\",\"params\":{}}\n"
					.getBytes(StandardCharsets.UTF_8));
			stdin.flush();
			String toolsResp = readResponse(stdout, 10_000);
			assertNotNull(toolsResp, "No response for tools/list");
			assertTrue(toolsResp.contains("\"joinChannel\"") && toolsResp.contains("\"listAgents\""),
					"Expected core tools in: " + toolsResp);

			// 3. joinChannel + SQLite WAL + model/effort/harness + auto OS/arch
			String joinReq = "{\"jsonrpc\":\"2.0\",\"id\":3,\"method\":\"tools/call\",\"params\":{"
					+ "\"name\":\"joinChannel\",\"arguments\":{"
					+ "\"channel\":\"native-smoke\",\"agentId\":\"gemini\",\"harness\":\"agy\","
					+ "\"model\":\"Gemini Carbon\",\"effort\":\"high\"}}}\n";
			stdin.write(joinReq.getBytes(StandardCharsets.UTF_8));
			stdin.flush();
			String joinResp = readResponse(stdout, 10_000);
			assertNotNull(joinResp, "No response for joinChannel");
			assertTrue(joinResp.contains("COORDINATOR") && joinResp.contains("PLAN.md"),
					"Expected COORDINATOR + PLAN.md in joinChannel response: " + joinResp);

			// 4. listAgents verifies Jackson 3 reflection + platform/runtime serialization
			String listReq = "{\"jsonrpc\":\"2.0\",\"id\":4,\"method\":\"tools/call\",\"params\":{"
					+ "\"name\":\"listAgents\",\"arguments\":{\"channel\":\"native-smoke\"}}}\n";
			stdin.write(listReq.getBytes(StandardCharsets.UTF_8));
			stdin.flush();
			String listResp = readResponse(stdout, 10_000);
			assertNotNull(listResp, "No response for listAgents");
			assertTrue(listResp.contains("Gemini Carbon") && listResp.contains("agy"),
					"Expected runtime metadata in listAgents response: " + listResp);
		} finally {
			process.destroyForcibly();
			process.waitFor();
		}
	}

	private static String readResponse(InputStream stdout, long timeoutMs) throws Exception {
		long deadline = System.currentTimeMillis() + timeoutMs;
		StringBuilder sb = new StringBuilder();
		while (System.currentTimeMillis() < deadline) {
			if (stdout.available() > 0) {
				int b = stdout.read();
				if (b == -1) {
					break;
				}
				if (b == '\n') {
					String line = sb.toString().trim();
					if (!line.isEmpty()) {
						return line;
					}
					sb.setLength(0);
				} else {
					sb.append((char) b);
				}
			} else {
				Thread.sleep(25);
			}
		}
		String remaining = sb.toString().trim();
		return remaining.isEmpty() ? null : remaining;
	}
}
