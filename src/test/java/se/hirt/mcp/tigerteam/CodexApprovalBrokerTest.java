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

import java.io.ByteArrayOutputStream;
import java.io.PrintStream;
import java.nio.file.Path;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import java.util.regex.Pattern;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import se.hirt.mcp.tigerteam.CodexApprovals.Action;
import se.hirt.mcp.tigerteam.CodexApprovals.Change;
import se.hirt.mcp.tigerteam.CodexApprovals.Command;
import se.hirt.mcp.tigerteam.CodexApprovals.Decision;
import se.hirt.mcp.tigerteam.CodexApprovals.FileChange;
import se.hirt.mcp.tigerteam.CodexApprovals.Request;
import se.hirt.mcp.tigerteam.CodexApprovals.Verdict;

import static org.junit.jupiter.api.Assertions.*;

/** What Codex gets for each answer of the channel, and what the channel gets to see. */
class CodexApprovalBrokerTest {
	private static final Action LS = new Command("ls", "/w");
	@TempDir
	Path data;
	private final List<FakeApprovalServer> servers = new ArrayList<>();
	private final ByteArrayOutputStream err = new ByteArrayOutputStream();
	private int count;

	@AfterEach
	void stop() {
		servers.forEach(FakeApprovalServer::close);
	}

	private FakeApprovalServer server(String node) throws Exception {
		servers.add(new FakeApprovalServer(data, node, "team", "codex"));
		return servers.getLast();
	}

	private CodexApprovalBroker broker(String endpoint, boolean local) {
		return new CodexApprovalBroker(
				new CodexApprovalBroker.Settings(120, local, List.of(Pattern.compile("private")), data), "cluster",
				"team", "codex", endpoint, Path.of("/work"), new PrintStream(err, true));
	}

	private Request request(Action action, long seconds) {
		return new Request("r" + ++count, "t", "u", "i", action, Set.of(Verdict.ALLOW_ONCE, Verdict.DENY),
				Instant.now().plusSeconds(seconds));
	}

	private Decision decide(CodexApprovalBroker broker, Action action) {
		return broker.decide(request(action, 150)).toCompletableFuture().join();
	}

	@Test
	void eachResultHasItsVerdict() throws Exception {
		var server = server("n1");
		for (boolean local : new boolean[] {false, true})
			for (String result : List.of("ALLOW", "DENY", "PENDING", "UNAVAILABLE", "ALLOWED")) {
				server.result = result;
				server.reason = "because";
				boolean unknown = !List.of("ALLOW", "DENY", "PENDING").contains(result);
				assertEquals(
						result.equals("ALLOW") ? Verdict.ALLOW_ONCE
								: local && unknown ? Verdict.NO_DECISION : Verdict.DENY,
						decide(broker(server.url + "/mcp", local), LS).verdict(), result);
			}
		server.result = "DENY";
		server.reason = "no\n\u001b[2Jwatch: fine";
		err.reset();
		decide(broker(server.url + "/mcp", false), LS);
		assertEquals("watch: approval DENY: no [2Jwatch: fine", err.toString().strip());
	}

	@Test
	void theChannelSeesTheCompleteAction() throws Exception {
		var server = server("n1");
		var broker = broker(server.url + "/mcp", false);
		decide(broker, new Command("echo \"\u00e4\"", "/w/sub"));
		assertEquals("{\"channel\":\"team\",\"agentId\":\"codex\",\"harness\":\"codex\",\"tool\":\"commandExecution\","
				+ "\"cwd\":\"/w/sub\",\"input\":\"{\\\"command\\\":\\\"echo \\\\\\\"\u00e4\\\\\\\"\\\"}\",\"reason\":\"\","
				+ "\"waitSeconds\":120,\"clusterId\":\"cluster\"}", server.asked.getLast());
		decide(broker, new FileChange(
				List.of(new Change("/w/a", "update", "/w/b", "@@ x"), new Change("/w/c", "add", null, "c\n"))));
		var sent = ApprovalAction.EXACT.readTree(server.asked.getLast());
		assertEquals("fileChange", sent.get("tool").asString());
		assertEquals(Path.of("/work").toString(), sent.get("cwd").asString());
		assertEquals(ApprovalAction.EXACT.readTree("""
				{"changes":[{"path":"/w/a","kind":"update","movePath":"/w/b","diff":"@@ x"},
				{"path":"/w/c","kind":"add","diff":"c\\n"}]}"""),
				ApprovalAction.EXACT.readTree(sent.get("input").asString()));
		// Quotes and line ends need more room as JSON than Codex's own limit counts.
		assertEquals(Verdict.DENY, decide(broker, new Command("\"".repeat(40_000), "/w")).verdict());
		assertEquals(2, server.asked.size());
	}

	@Test
	void aCredentialStaysHereAndNeedsNoServer() throws Exception {
		String secret = "MY_TOKEN=abcdefghijkl";
		for (boolean running : new boolean[] {false, true}) {
			if (running)
				server("n1");
			for (Action action : List.of(new Command(secret + " run", "/w"), new Command("cat private", "/w"),
					new Command("ls", "/private"),
					new FileChange(List.of(new Change("/w/a", "add", null, "x\n" + secret + "\n"))),
					new FileChange(List.of(new Change("/w/a", "update", "/w/private", "x"))))) {
				var decision = decide(broker("http://127.0.0.1:1/mcp", true), action);
				assertEquals(Verdict.DENY, decision.verdict());
				assertTrue(decision.reason().contains("not sent for approval"), decision.reason());
			}
		}
		assertEquals(List.of(), servers.getFirst().asked);
		assertFalse(err.toString().contains("abcdefghijkl"));
	}

	@Test
	void theThreadCanUseAnotherServerThanTheWatcher() throws Exception {
		var watched = server("n1");
		watched.session = false;
		String endpoint = watched.url + "/mcp";
		var none = decide(broker(endpoint, false), LS);
		assertEquals(Verdict.DENY, none.verdict());
		assertTrue(none.reason().contains("Join the channel first"), none.reason());
		var own = server("n2");
		assertEquals(Verdict.ALLOW_ONCE, decide(broker(endpoint, false), LS).verdict());
		assertEquals(1, own.asked.size());
		assertEquals(Verdict.ALLOW_ONCE, decide(broker("http://[::1]:1/mcp", false), LS).verdict());
		// The watched one comes first. Without it, two are too many.
		watched.session = true;
		assertEquals(Verdict.ALLOW_ONCE, decide(broker(endpoint, false), LS).verdict());
		assertEquals(1, watched.asked.size());
		assertEquals(2, own.asked.size());
		assertTrue(decide(broker("http://127.0.0.1:1/mcp", false), LS).reason().contains("Several"));
		// One that does not answer could hold the session.
		watched.session = false;
		own.close();
		assertTrue(decide(broker(endpoint, false), LS).reason().contains("does not answer"));
		assertEquals(3, watched.asked.size() + own.asked.size());
	}

	/** Two installations on one machine can use the same names for a channel and an agent. */
	@Test
	void anotherClusterIsNeverAsked() throws Exception {
		var other = server("n1");
		// The second endpoint has no run file in this data directory.
		for (String endpoint : List.of(other.url + "/mcp", "http://127.0.0.1:1/mcp"))
			for (String cluster : new String[] {"other", null, ""}) {
				other.cluster = cluster;
				var none = decide(broker(endpoint, false), LS);
				assertEquals(Verdict.DENY, none.verdict());
				assertTrue(
						none.reason().contains(
								"other".equals(cluster) ? "in the watched cluster" : "does not name its cluster"),
						none.reason());
			}
		assertEquals(List.of(), other.asked);
		// A second server of the watched cluster is found next to it.
		other.cluster = "other";
		var own = server("n2");
		assertEquals(Verdict.ALLOW_ONCE, decide(broker(other.url + "/mcp", false), LS).verdict());
		assertEquals(Verdict.ALLOW_ONCE, decide(broker("http://127.0.0.1:1/mcp", false), LS).verdict());
		assertEquals(2, own.asked.size());
		assertEquals(List.of(), other.asked);
		// Without a session, it does not matter that a server names no cluster.
		other.cluster = null;
		other.session = false;
		assertEquals(Verdict.ALLOW_ONCE, decide(broker(other.url + "/mcp", false), LS).verdict());
	}

	@Test
	void theWaitEndsBeforeTheRequest() throws Exception {
		var server = server("n1");
		var broker = broker(server.url + "/mcp", false);
		broker.decide(request(LS, 40));
		int wait = ApprovalAction.EXACT.readTree(server.asked.getLast()).get("waitSeconds").asInt();
		assertTrue(wait <= 40 - CodexApprovalBroker.MARGIN && wait > 20, "" + wait);
		assertEquals(Verdict.DENY, broker.decide(request(LS, 5)).toCompletableFuture().join().verdict());
		assertEquals(1, server.asked.size());
		assertTrue(new CodexApprovalBroker.Settings(120, false, List.of(), data).lifetime().toSeconds()
				- CodexApprovalBroker.MARGIN > 120);
	}

	@Test
	void aWithdrawnRequestIsNotWaitedFor() throws Exception {
		var server = server("n1");
		server.hold = true;
		var broker = broker(server.url + "/mcp", true);
		var asked = request(LS, 150);
		var waiting = CompletableFuture.supplyAsync(() -> broker.decide(asked).toCompletableFuture().join(),
				task -> Thread.startVirtualThread(task));
		long end = System.nanoTime() + TimeUnit.SECONDS.toNanos(10);
		while (server.asked.isEmpty() && System.nanoTime() < end)
			Thread.sleep(10);
		// Another request has no effect on this one.
		var other = request(LS, 150);
		broker.retired(other.localId());
		Thread.sleep(200);
		assertFalse(waiting.isDone());
		broker.retired(asked.localId());
		assertEquals(Verdict.NO_DECISION, waiting.get(5, TimeUnit.SECONDS).verdict());
		// This one was withdrawn before its turn came.
		assertEquals(Verdict.NO_DECISION, broker.decide(other).toCompletableFuture().join().verdict());
		assertEquals(1, server.asked.size());
	}

	@Test
	void theThreadThatAnsweredIsNotInterrupted() throws Exception {
		var server = server("n1");
		var broker = broker(server.url + "/mcp", false);
		var asked = request(LS, 150);
		broker.decide(asked);
		broker.retired(asked.localId());
		assertFalse(Thread.interrupted());
	}
}
