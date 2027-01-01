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

import static org.junit.jupiter.api.Assertions.*;

import java.nio.charset.StandardCharsets;
import java.sql.Connection;
import java.sql.DriverManager;

import se.hirt.mcp.tigerteam.OperatorTestKeys.Passkey;
import se.hirt.mcp.tigerteam.TigerTeamModel.ChannelEvent;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.node.ObjectNode;

/** A Hub and a Spoke in a cluster whose operator has keys. */
abstract class SignedClusterNodes extends ClusterTestNodes {
	static final String BODY = "Ship it, and then write the release notes for everyone";
	final Passkey desk = new Passkey("desk"), phone = new Passkey("phone"), stranger = new Passkey("stranger");

	interface Change {
		void in(Connection c) throws Exception;
	}

	static void change(Node node, Change change) throws Exception {
		// As another process on the machine does it: nothing tells the store.
		try (var c = DriverManager.getConnection("jdbc:sqlite:" + node.dir.resolve("tigerteam.db"))) {
			try (var st = c.createStatement()) {
				st.execute("PRAGMA busy_timeout=5000");
			}
			change.in(c);
		}
	}

	/** A Hub and a Spoke that both know the operator's keys. */
	Node[] pair() throws Exception {
		var n = cluster(2);
		for (Node node : n)
			change(node, c -> {
				try (var ps = c.prepareStatement("UPDATE cluster_meta SET cluster_id=? WHERE id=1")) {
					ps.setString(1, OperatorTestKeys.CLUSTER);
					ps.executeUpdate();
				}
			});
		long t = System.currentTimeMillis() - 60_000;
		var root = OperatorTestKeys.root(desk, 1, "", t);
		n[0].store.enrollOperatorRoot(root,
				OperatorEnrollment.operatorProof(root.grantClaims(), mapper.readTree(root.grantProof())), conn -> {
				});
		change(n[0],
				c -> OperatorKeys.insert(c, OperatorTestKeys.child(phone, OperatorKeys.LEVEL_SIGN, desk, 1, t + 1000)));
		n[1].store.importClusterSnapshotWithOutcome(n[0].store.exportClusterSnapshot("earlier-0", 5));
		assertEquals(n[0].store.operatorDigest(), n[1].store.operatorDigest());
		n[0].start();
		n[0].serve();
		n[1].start();
		joined(n[0], n[1]);
		return n;
	}

	ObjectNode request(Passkey key, String body) {
		return request(key, body, "");
	}

	ObjectNode request(Passkey key, String body, String nameId, String ... mentions) {
		ObjectNode c = OperatorTestKeys.common(key.keyId, "postMessage", System.currentTimeMillis());
		c.put("channel", CH);
		c.put("kind", "DIRECTIVE");
		c.put("subject", "Plan");
		c.put("bodySha256", OperatorProofs.sha256Hex(body.getBytes(StandardCharsets.UTF_8)));
		c.put("replyToSeq", 0);
		c.put("broadcast", false);
		c.put("nameId", nameId);
		var named = c.putArray("mentions");
		for (String mention : mentions)
			named.add(mention);
		byte[] bytes = OperatorTestKeys.bytes(c);
		ObjectNode r = mapper.createObjectNode();
		r.put("claims", OperatorProofs.b64u(bytes));
		r.set("proof", key.proveClaims(bytes));
		r.putObject("payload").put("body", body);
		return r;
	}

	long signed(Node hub) throws Exception {
		return ((ChannelEvent) new OperatorCommandDispatcher(hub.store, System::currentTimeMillis)
				.execute(request(phone, BODY), OperatorProofs.Origin.live(8089)).result()).seq();
	}

	TigerTeamTools tools(Node node) {
		var tools = new TigerTeamTools();
		tools.mapper = mapper;
		tools.store = node.store;
		tools.eventHub = node.events;
		tools.cluster = node.cluster;
		return tools;
	}

	static JsonNode event(JsonNode events, long seq) {
		for (JsonNode e : events)
			if (e.path("seq").asLong() == seq)
				return e;
		return fail("no event " + seq + " in " + events);
	}

	static void set(Connection c, long seq, String path, String json) throws Exception {
		try (var ps = c.prepareStatement(
				"UPDATE channel_events SET details_json=json_set(details_json, ?, json(?)) WHERE seq=?")) {
			ps.setString(1, path);
			ps.setString(2, json);
			ps.setLong(3, seq);
			assertEquals(1, ps.executeUpdate());
		}
	}
}
