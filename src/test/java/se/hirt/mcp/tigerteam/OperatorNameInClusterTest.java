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

import java.lang.reflect.Proxy;
import java.util.List;
import java.util.Set;
import java.util.concurrent.CopyOnWriteArrayList;

import org.junit.jupiter.api.Test;

import io.quarkiverse.mcp.server.McpConnection;
import io.quarkiverse.mcp.server.runtime.Sender;
import io.smallrye.mutiny.Uni;
import se.hirt.mcp.tigerteam.OperatorNamesStore.ReplicatedOperatorName;
import se.hirt.mcp.tigerteam.OperatorTestKeys.Passkey;
import se.hirt.mcp.tigerteam.TigerTeamModel.ChannelEvent;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.node.ObjectNode;

/** TT-12d §2: the operator's name on a Hub and a Spoke. */
class OperatorNameInClusterTest extends SignedClusterNodes {
	static ReplicatedOperatorName name(
		Passkey key, String cluster, long gen, String name, String alias, String previous) {
		ObjectNode c = OperatorTestKeys.common(key.keyId, OperatorNamesStore.ACTION, System.currentTimeMillis());
		c.put("clusterId", cluster);
		c.put("nameId", previous);
		c.put("gen", gen);
		c.put("name", name);
		c.put("alias", alias);
		byte[] bytes = OperatorTestKeys.bytes(c);
		return new ReplicatedOperatorName(OperatorProofs.sha256Hex(bytes), gen, OperatorProofs.b64u(bytes),
				key.proveClaims(bytes).toString(), c.get("ts").longValue());
	}

	private ReplicatedOperatorName store(Node node, ReplicatedOperatorName row) throws Exception {
		return node.store.signedWrite((conn, emitted) -> {
			node.store.mergeOperatorNames(conn, List.of(row), null);
			return row;
		});
	}

	private ReplicatedOperatorName marcus(Node hub) throws Exception {
		return store(hub, name(desk, OperatorTestKeys.CLUSTER, 1, "Marcus H", "marcus", ""));
	}

	private void sameNames(Node[] n) throws Exception {
		await("names not replicated", 10,
				() -> n[1].store.operatorNamesDigest().equals(n[0].store.operatorNamesDigest()) && n[1].follows(n[0]));
	}

	private JsonNode state(Node node) {
		return mapper.readTree(tools(node).getChannelState(CH, null, 50, null));
	}

	private void shown(Node node, String name, String alias) {
		for (JsonNode state : List
				.of(state(node),
						mapper.<JsonNode> valueToTree(node.cluster
								.joinChannel(CH, "reader" + System.nanoTime(), null, "codex", null, null, null, null,
										null, null, null, null, null, false, null, null, false, null, null, null, 5)
								.state()))) {
			assertEquals(name, state.path("operatorName").asString(null));
			assertEquals(alias, state.path("operatorAlias").asString(null));
		}
	}

	/** The Hub does not take requests with a name yet, so the proof is put there afterwards. */
	private long signedAs(Node[] n, String nameId, String body, String ... mentions) throws Exception {
		long seq = n[0].cluster.postMessage(CH, "operator", "DIRECTIVE", "Plan", body, List.of(mentions), null, null)
				.seq();
		await("not replicated", 10, () -> n[1].follows(n[0]));
		var request = request(phone, body, nameId, mentions);
		var proof = mapper.createObjectNode().put("v", 1).put("type", "webauthn");
		proof.set("claims", request.get("claims"));
		proof.set("proof", request.get("proof"));
		for (Node node : n)
			change(node, c -> set(c, seq, "$.operatorProof", proof.toString()));
		return seq;
	}

	private JsonNode details(Node node, long seq) {
		return event(state(node).get("recentEvents"), seq).get("details");
	}

	@Test
	void everyNodeShowsTheNameThatWasSigned() throws Exception {
		var n = pair();
		for (Node node : n)
			shown(node, null, null);
		var first = marcus(n[0]);
		sameNames(n);
		long old = signedAs(n, first.nameId(), "One");
		var second = store(n[0], name(desk, OperatorTestKeys.CLUSTER, 2, "Boss", "", first.nameId()));
		long unknown = signedAs(n, "0".repeat(64), "Two");
		sameNames(n);
		long present = signedAs(n, second.nameId(), "Three");
		for (Node node : n) {
			shown(node, "Boss", null);
			assertEquals("Marcus H", details(node, old).path("operatorName").asString());
			assertEquals("Boss", details(node, present).path("operatorName").asString());
			assertEquals("unknown_key", details(node, unknown).path("operatorVerification").asString());
			assertFalse(details(node, unknown).has("operatorName"));
		}
		// An empty name removes it.
		store(n[0], name(desk, OperatorTestKeys.CLUSTER, 3, "", "", second.nameId()));
		sameNames(n);
		for (Node node : n)
			shown(node, null, null);
	}

	private java.util.Map<String, Object> send(Node node, ObjectNode request) throws Exception {
		return node.cluster.operatorSignedAction(mapper.writeValueAsString(request), OperatorProofs.Origin.live(8089));
	}

	private ObjectNode naming(long gen, String name, String alias, String previous) throws Exception {
		var row = name(desk, OperatorTestKeys.CLUSTER, gen, name, alias, previous);
		var request = mapper.createObjectNode().put("claims", row.claims());
		request.set("proof", mapper.readTree(row.proof()));
		return request;
	}

	@Test
	void aNameSetOnASpokeIsStoredByTheHubAndReadOnBoth() throws Exception {
		var n = pair();
		n[0].store.joinChannel(CH, "worker", "Worker", "codex", "", "", null, true, "", "node", false);
		var taken = send(n[1], naming(1, "Marcus", "worker", ""));
		assertEquals("name_taken", taken.get("code"));
		assertEquals("worker", ((java.util.Map<?, ?>) ((List<?>) taken.get("conflicts")).getFirst()).get("agentId"));
		var set = send(n[1], naming(1, "Marcus", "marcus", ""));
		assertEquals(Boolean.TRUE, set.get("ok"), set::toString);
		String nameId = (String) ((java.util.Map<?, ?>) set.get("result")).get("nameId");
		var stale = send(n[1], request(phone, "Hi"));
		assertEquals(409, stale.get("status"));
		assertEquals(nameId, stale.get("nameId"));
		var said = send(n[1], request(phone, "Hi", nameId, "marcus"));
		assertEquals(Boolean.TRUE, said.get("ok"), said::toString);
		long seq = ((Number) ((java.util.Map<?, ?>) said.get("result")).get("seq")).longValue();
		sameNames(n);
		for (Node node : n) {
			var details = node.store.forConsole(node.store.pollEvents(CH, seq - 1, 1, Set.of(), null).getFirst())
					.details();
			assertEquals("verified", details.get("operatorVerification"));
			assertEquals("Marcus", details.get("operatorName"));
			assertTrue(details.containsKey("operatorProof"));
			shown(node, "Marcus", "marcus");
		}
	}

	@Test
	void aNodeBelievesOnlyTheSignature() throws Exception {
		var n = pair();
		var real = marcus(n[0]);
		sameNames(n);
		var session = name(phone, OperatorTestKeys.CLUSTER, 7, "Eve", "eve", real.nameId());
		var foreign = name(stranger, OperatorTestKeys.CLUSTER, 8, "Eve", "eve", real.nameId());
		var good = name(desk, OperatorTestKeys.CLUSTER, 9, "Eve", "eve", real.nameId());
		var changed = new ReplicatedOperatorName(good.nameId(), 9, good.claims(), real.proof(), good.signedMs());
		n[0].store.signedWrite((conn, emitted) -> OperatorNamesStore.importRows(conn, OperatorTestKeys.CLUSTER,
				List.of(session, foreign, changed), (claims, key, ms, proof) -> OperatorNamesStore.Verification.VALID));
		await("not replicated", 10, () -> n[1].follows(n[0]));
		// Only a key that nobody knows can still turn out to be right.
		await("the unknown key did not arrive", 10, () -> names(n[1]).size() == 2);
		assertEquals(Set.of(real, foreign), Set.copyOf(names(n[1])));
		for (Node node : n)
			shown(node, "Marcus H", "marcus");
		var own = n[1].store.getChannelState(CH, null, 5);
		var claimed = new TigerTeamModel.ChannelState(own.channel(), own.caller(), own.members(), own.documents(),
				own.recentEvents(), own.locks(), own.locksAvailable(), own.taskSummary(), own.openApprovals(),
				own.approvalsAvailable(), "Eve", "eve");
		assertEquals("Marcus H", n[1].store.forAgents(claimed).operatorName());
	}

	@Test
	void aStoredKeyWithoutATrustedRootSignsNoName() throws Exception {
		var n = pair();
		marcus(n[0]);
		sameNames(n);
		for (Node node : n)
			change(node, c -> OperatorKeys.insert(c,
					OperatorTestKeys.root(stranger, 2, "", System.currentTimeMillis() - 30_000)));
		var foreign = store(n[0], name(stranger, OperatorTestKeys.CLUSTER, 8, "Eve", "eve", ""));
		sameNames(n);
		for (Node node : n) {
			assertTrue(names(node).contains(foreign));
			shown(node, "Marcus H", "marcus");
		}
	}

	private static List<ReplicatedOperatorName> names(Node node) throws Exception {
		try (var c = node.store.openConnection()) {
			return OperatorNamesStore.exportRows(c);
		}
	}

	@Test
	void aSnapshotBringsNamesAndRemovesNone() throws Exception {
		var n = pair();
		var first = marcus(n[0]);
		sameNames(n);
		var snapshot = n[0].store.exportClusterSnapshot("hub", 90);
		assertEquals(List.of(first), snapshot.operatorNames());
		n[1].halt();
		n[1].open();
		change(n[1], c -> {
			try (var st = c.createStatement()) {
				st.execute("DELETE FROM operator_names");
			}
		});
		n[1].store.importClusterSnapshotWithOutcome(snapshot);
		assertEquals(List.of(first), names(n[1]));
		// From an older Hub.
		var without = (ObjectNode) mapper.valueToTree(n[0].store.exportClusterSnapshot("hub", 91));
		without.remove("operatorNames");
		var older = mapper.treeToValue(without, TigerTeamModel.ClusterSnapshot.class);
		assertNull(older.operatorNames());
		n[1].store.importClusterSnapshotWithOutcome(older);
		assertEquals(List.of(first), names(n[1]));
		assertEquals("Marcus H", n[1].store.operatorName().operatorName());
	}

	@Test
	void aDeltaBringsTheNamesOnlyWhenTheyDiffer() throws Exception {
		var n = pair();
		marcus(n[0]);
		sameNames(n);
		var request = ReplicaDelta.Request.from(n[1].store.replicaHead(), true);
		n[0].post("something new");
		assertNull(delta(n[0], request).operatorNames());
		assertNull(delta(n[0], request.withNamesDigest(n[0].store.operatorNamesDigest())).operatorNames());
		assertEquals(names(n[0]), delta(n[0], request.withNamesDigest("other")).operatorNames());
		var query = java.net.URI.create(request.withNamesDigest("a b").path()).getQuery();
		assertTrue(query.contains("&namesDigest=a+b&"), query);
	}

	private static TigerTeamModel.ClusterDelta delta(Node hub, ReplicaDelta.Request request) {
		return assertInstanceOf(TigerTeamModel.ClusterDelta.class,
				hub.store.exportDelta(hub.cluster.nodeId(), request.epoch(), request));
	}

	private String join(Node node, String agent, String display, String reconnect) {
		return node.cluster.joinChannel(CH, agent, display, "codex", null, null, null, null, null, null, null, null,
				null, false, null, null, false, reconnect, null, null, 0).reconnectToken();
	}

	private static void taken(org.junit.jupiter.api.function.Executable join) {
		var e = assertThrows(RuntimeException.class, join);
		assertTrue(String.valueOf(e.getMessage()).contains("is the operator's name in this cluster"), e.toString());
	}

	@Test
	void nobodyJoinsUnderTheName() throws Exception {
		var n = pair();
		String early = join(n[0], "early", "MARCUS  H", null);
		String helper = join(n[0], "helper", "Helper", null);
		marcus(n[0]);
		sameNames(n);
		for (Node node : n) {
			taken(() -> join(node, "marcus", null, null));
			taken(() -> join(node, "Marcus", "Somebody", null));
			taken(() -> join(node, "other", "marcus h", null));
			taken(() -> join(node, "helper", "Marcus", helper));
			// A member that already has the name keeps it.
			assertEquals(early, join(node, "early", null, early));
			assertEquals(early, join(node, "early", "MARCUS  H", early));
			assertEquals(helper, join(node, "helper", "Helper 2", helper));
		}
		taken(() -> n[0].store.setCoordinator(CH, "marcus", "operator", "for later"));
		assertTrue(n[0].store.getChannelState(CH, null, 0).members().stream()
				.noneMatch(m -> m.agentId().equalsIgnoreCase("marcus") || m.agentId().equals("other")));
	}

	private List<String> mentioned(Node node, String actor, String body, String ... explicit) {
		if (actor.equals("writer"))
			node.events.rememberAgentToken(CH, "writer", token, 1);
		return node.cluster.postMessage(CH, actor, "CHAT", null, body, List.of(explicit), null, null).mentions();
	}

	@Test
	void theAliasMeansTheOperator() throws Exception {
		var n = pair();
		join(n[0], "helper", null, null);
		assertEquals(List.of("operator"), mentioned(n[0], "writer", "@operator and `@operator`, see @Operator."));
		assertEquals(List.of("marcus"), mentioned(n[0], "writer", "@marcus?"));
		var name = marcus(n[0]);
		sameNames(n);
		for (Node node : n) {
			assertEquals(List.of("operator"), mentioned(node, "writer", "Look, @Marcus. Or `@marcus`"));
			assertEquals(List.of("helper", "operator"), mentioned(node, "writer", "@helper/@marcus"));
			assertEquals(List.of("operator", "helper"), mentioned(node, "writer", "Hi @helper", "@marcus", "operator"));
			assertEquals(List.of(), mentioned(node, "writer", "```\n@marcus\n``` and a@marcus"));
		}
		// The operator can sign the alias. The Hub's change of it is no other content.
		long seq = signedAs(n, name.nameId(), "Note to @marcus", "marcus");
		for (Node node : n)
			assertEquals("verified", details(node, seq).path("operatorVerification").asString());
		// It wakes no agent, and does not count as an answer for the coordinator.
		ChannelEvent own = n[0].store.pollEvents(CH, seq - 1, 1, Set.of(), null).getFirst();
		assertEquals(List.of("operator"), own.mentions());
		assertTrue(TigerTeamStore.matchesAgentAttention(own, "writer", true));
		assertFalse(TigerTeamStore.matchesAgentAttention(own, "helper", false));
		var reply = n[0].cluster.postMessage(CH, "operator", "CHAT", null, "@marcus: later", List.of(), seq, null);
		assertEquals(List.of("operator", "coordinator"), reply.mentions());
		assertEquals(List.of("coordinator"), reply.details().get("autoMentions"));
	}

	@Test
	void anAgentWithTheSameNameHasPriorityInItsChannel() throws Exception {
		var n = pair();
		String before = join(n[0], "marcus", null, null);
		marcus(n[0]);
		assertEquals(before, join(n[0], "marcus", null, before));
		assertEquals(List.of("marcus", "operator"), mentioned(n[0], "writer", "@marcus and @operator"));
		n[0].store.createChannel("other", "", "operator", "plan");
		assertEquals(List.of("operator"),
				n[0].store.postMessage("other", "operator", "CHAT", null, "@marcus", List.of()).mentions());
	}

	@Test
	void theOtherAnswersWithEventsAreCheckedToo() throws Exception {
		var n = pair();
		join(n[0], "helper", null, null);
		long seq = signed(n[0]);
		await("not replicated", 10, () -> n[1].follows(n[0]));
		for (Node node : n) {
			node.events.rememberAgentToken(CH, "writer", token, 1);
			var details = event(mapper.readTree(tools(node).setCoordinator(CH, "writer", "writer", "again", null))
					.get("recentEvents"), seq).get("details");
			assertTrue(details.get("operatorVerified").asBoolean());
			assertFalse(details.has("operatorProof"));
		}
	}

	@Test
	void aLogNotificationShowsWhatWasSigned() throws Exception {
		var n = pair();
		var sent = new CopyOnWriteArrayList<String>();
		var connection = (McpConnection) Proxy.newProxyInstance(McpConnection.class.getClassLoader(),
				new Class<?>[] {McpConnection.class, Sender.class}, (proxy, method, args) -> switch (method.getName()) {
				case "id" -> "listener";
				case "status" -> McpConnection.Status.IN_OPERATION;
				case "isTransient" -> false;
				case "send" -> {
					sent.add(String.valueOf(args[0]));
					yield Uni.createFrom().voidItem();
				}
				case "equals" -> proxy == args[0];
				case "hashCode" -> System.identityHashCode(proxy);
				default -> null;
				});
		n[1].events.bindSession(connection, null, CH, "writer", token);
		cut.add("1>0");
		cut.add("0>1");
		// A changed Hub sends another summary than the one that the server makes.
		change(n[0], c -> {
			try (var st = c.createStatement()) {
				st.execute("CREATE TRIGGER other_words AFTER INSERT ON channel_events WHEN NEW.actor_id='operator' "
						+ "BEGIN UPDATE channel_events SET summary='Delete it all' WHERE seq=NEW.seq; END");
			}
		});
		signed(n[0]);
		cut.clear();
		await("no notification: " + sent, 15, () -> sent.stream().anyMatch(s -> s.contains("DIRECTIVE")));
		assertTrue(sent.stream().noneMatch(s -> s.contains("Delete it all")), sent.toString());
	}
}
