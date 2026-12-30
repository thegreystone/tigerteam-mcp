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
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;

import com.sun.net.httpserver.HttpServer;

/** Answers approval requests as told, with run files as a real server has them. */
final class FakeApprovalServer implements AutoCloseable {
	private static final String KEY = "ab".repeat(32);
	final List<String> asked = new CopyOnWriteArrayList<>();
	final CountDownLatch release = new CountDownLatch(1);
	final String url;
	volatile String result = "ALLOW", reason = "", cluster = "cluster";
	volatile boolean session = true, hold;
	private final HttpServer server;

	FakeApprovalServer(Path data, String node, String channel, String agent) throws IOException {
		server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
		server.setExecutor(task -> Thread.startVirtualThread(task));
		server.createContext("/", exchange -> {
			try (exchange) {
				String body = new String(exchange.getRequestBody().readAllBytes(), StandardCharsets.UTF_8), answer;
				if (exchange.getRequestURI().getPath().equals(HarnessApprovalBridge.SESSION)) {
					var found = ApprovalAction.EXACT.createObjectNode().put("clusterId", cluster);
					var sessions = found.putArray("sessions");
					if (session)
						sessions.addObject().put("channel", channel).put("agentId", agent);
					answer = found.toString();
				} else {
					asked.add(body);
					if (hold)
						release.await();
					answer = ApprovalAction.EXACT.createObjectNode().put("result", result).put("reason", reason)
							.toString();
				}
				byte[] bytes = answer.getBytes(StandardCharsets.UTF_8);
				exchange.getResponseHeaders().add(HarnessApprovalBridge.HEADER_RESPONSE_SIG,
						HarnessApprovalBridge.responseSignature(KEY, node,
								exchange.getRequestHeaders().getFirst(TigerTeamTlsAndAuth.HEADER_AUTH_NONCE), bytes));
				exchange.sendResponseHeaders(200, bytes.length);
				exchange.getResponseBody().write(bytes);
			} catch (InterruptedException e) {
				Thread.currentThread().interrupt();
			}
		});
		server.start();
		url = "http://127.0.0.1:" + server.getAddress().getPort();
		Path base = HarnessApprovalBridge.runFile(data, node);
		CodexDeliveryState.privateDirectory(base.getParent());
		Files.writeString(base.resolveSibling(node + ".key"), KEY);
		ProcessHandle me = ProcessHandle.current();
		Files.writeString(base.resolveSibling(node + ".json"), "{\"v\":1,\"nodeId\":\"" + node + "\",\"pid\":"
				+ me.pid() + ",\"startedAt\":" + HarnessApprovalBridge.startedAt(me) + ",\"url\":\"" + url + "\"}");
	}

	@Override
	public void close() {
		release.countDown();
		server.stop(0);
	}
}
