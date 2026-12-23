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

import io.quarkiverse.mcp.server.McpConnection;
import io.quarkiverse.mcp.server.TextContent;
import io.quarkiverse.mcp.server.ToolResponse;
import io.quarkus.test.junit.QuarkusTest;
import io.quarkus.test.junit.QuarkusTestProfile;
import io.quarkus.test.junit.TestProfile;
import io.restassured.RestAssured;
import io.restassured.http.ContentType;
import jakarta.inject.Inject;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import se.hirt.mcp.tigerteam.TigerTeamModel.AgentInfo;
import se.hirt.mcp.tigerteam.TigerTeamModel.AgentPresence;
import se.hirt.mcp.tigerteam.TigerTeamModel.ChannelEvent;
import se.hirt.mcp.tigerteam.TigerTeamModel.ChannelMember;
import se.hirt.mcp.tigerteam.TigerTeamModel.ChannelState;
import se.hirt.mcp.tigerteam.TigerTeamModel.ClusterSnapshot;
import se.hirt.mcp.tigerteam.TigerTeamModel.EventType;
import se.hirt.mcp.tigerteam.TigerTeamModel.JoinResult;
import se.hirt.mcp.tigerteam.TigerTeamStore.SnapshotImportOutcome;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.ObjectMapper;
import tools.jackson.databind.node.ObjectNode;

import java.lang.reflect.Proxy;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.util.HashSet;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.Callable;
import java.util.regex.Pattern;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Session GUIDs: derivation, lifecycle, the replay and hash-reuse guards, replication and
 * compatibility with nodes that do not send them.
 */
@QuarkusTest
@TestProfile(TigerTeamAgentGuidTest.OwnServer.class)
class TigerTeamAgentGuidTest {

	/**
	 * Gives this class a server and a data directory of its own: one test resets a session through
	 * the Operator Console API.
	 */
	public static class OwnServer implements QuarkusTestProfile {
	}

	private static final Pattern VERSION_8_UUID = Pattern
			.compile("[0-9a-f]{8}-[0-9a-f]{4}-8[0-9a-f]{3}-[89ab][0-9a-f]{3}-[0-9a-f]{12}");

	private static final String OPERATOR = TigerTeamModel.OPERATOR_ACTOR;

	@Inject
	TigerTeamStore store;

	@Inject
	TigerTeamTools tools;

	@Inject
	ObjectMapper mapper;

	@Test
	void guidIsAVersion8UuidDerivedFromTheTokenHashAlone() {
		String hash = hash("token-one");
		assertEquals("75c5c10f256c75b650c6ffc2e83c6588af02766efd2de28f4de34547006e8d1a", hash);
		// Known answer, computed outside this code base from the definition in the design.
		String guid = "10e2a11a-7e11-8403-a65c-86f83b2d5de7";
		assertEquals(guid, TigerTeamTlsAndAuth.agentGuidForTokenHash(hash));
		assertEquals(guid, TigerTeamTlsAndAuth.agentGuidForToken("token-one"));
		// The token is trimmed as joinChannel trims it, and the hash is compared as joinChannel stores it.
		assertEquals(guid, TigerTeamTlsAndAuth.agentGuidForToken("  token-one\n"));
		assertEquals(guid, TigerTeamTlsAndAuth.agentGuidForTokenHash("  " + hash.toUpperCase(Locale.ROOT) + " "));

		UUID parsed = UUID.fromString(guid);
		assertEquals(8, parsed.version());
		assertEquals(2, parsed.variant());
		assertFalse(hash.startsWith(guid.replace("-", "").substring(0, 12)), "the GUID is not a prefix of the hash");

		// No session, no GUID.
		assertEquals("", TigerTeamTlsAndAuth.agentGuidForTokenHash(null));
		assertEquals("", TigerTeamTlsAndAuth.agentGuidForTokenHash(""));
		assertEquals("", TigerTeamTlsAndAuth.agentGuidForTokenHash("   "));
		assertEquals("", TigerTeamTlsAndAuth.agentGuidForToken(null));
		assertEquals("", TigerTeamTlsAndAuth.agentGuidForToken(" "));

		Set<String> seen = new HashSet<>();
		for (int i = 0; i < 500; i++) {
			String next = TigerTeamTlsAndAuth.agentGuidForToken(TigerTeamTlsAndAuth.randomHex(24));
			assertVersion8(next);
			assertTrue(seen.add(next), "two tokens gave one GUID");
		}
	}

	@Test
	void guidFollowsTheSessionThroughReconnectResetAndLeave(
		@TempDir
		Path tempRoot) throws Exception {
		TigerTeamStore s = newIsolatedStore(tempRoot.resolve("lifecycle"));
		String ch = "guid-life";
		JoinResult coord = join(s, ch, "coord", null);
		JoinResult first = join(s, ch, "alice", null);
		String token = first.reconnectToken();
		String guid = first.member().agentGuid();
		assertVersion8(guid);
		assertEquals(TigerTeamTlsAndAuth.agentGuidForToken(token), guid);
		assertEquals(guid, first.state().caller().agentGuid());
		assertEquals(guid, memberIn(first.state(), "alice").agentGuid());
		assertEquals(coord.member().agentGuid(), memberIn(first.state(), "coord").agentGuid());
		assertNotEquals(guid, coord.member().agentGuid());
		ChannelEvent joined = last(s, ch, EventType.MEMBER_JOINED);
		assertEquals(Boolean.TRUE, joined.details().get("newSession"));
		assertEquals(guid, joined.details().get("agentGuid"));
		assertFalse(mapper.writeValueAsString(joined).contains(token), "the join event holds no credential");

		// A reconnect with the token is the same session.
		JoinResult again = join(s, ch, "alice", token);
		assertEquals(token, again.reconnectToken());
		assertEquals(guid, again.member().agentGuid());
		ChannelEvent rejoined = last(s, ch, EventType.MEMBER_JOINED);
		assertTrue(rejoined.seq() > joined.seq());
		assertEquals(Boolean.FALSE, rejoined.details().get("newSession"));
		assertEquals(guid, rejoined.details().get("agentGuid"));

		// Going offline and reporting status do not end it.
		s.markAgentOffline(ch, "alice", null, "closed", System.currentTimeMillis());
		assertEquals(AgentPresence.OFFLINE, member(s, ch, "alice").presence());
		assertEquals(guid, member(s, ch, "alice").agentGuid());
		assertEquals(guid, agent(s, ch, "alice").agentGuid());
		assertEquals(guid, join(s, ch, "alice", token).member().agentGuid());

		// A reset ends it: there is no GUID until the next join, and the event names the one that ended.
		ChannelMember reset = s.resetMemberSessionToken(ch, "alice", OPERATOR, "lost its token");
		assertEquals("", reset.agentGuid());
		assertEquals("", member(s, ch, "alice").agentGuid());
		assertEquals("", agent(s, ch, "alice").agentGuid());
		ChannelEvent resetEvent = last(s, ch, EventType.MEMBER_STATUS_UPDATED);
		assertEquals(Boolean.TRUE, resetEvent.details().get("sessionTokenReset"));
		assertEquals(guid, resetEvent.details().get("previousAgentGuid"));
		assertFalse(resetEvent.details().containsKey("agentGuid"));
		// A second reset has no session to name.
		s.resetMemberSessionToken(ch, "alice", OPERATOR, "again");
		assertFalse(last(s, ch, EventType.MEMBER_STATUS_UPDATED).details().containsKey("previousAgentGuid"));

		// The next join is a new session, even when it presents the old token ...
		JoinResult afterReset = join(s, ch, "alice", token);
		String token2 = afterReset.reconnectToken();
		String guid2 = afterReset.member().agentGuid();
		assertNotEquals(token, token2);
		assertNotEquals(guid, guid2);
		assertEquals(TigerTeamTlsAndAuth.agentGuidForToken(token2), guid2);
		ChannelEvent joinedAfterReset = last(s, ch, EventType.MEMBER_JOINED);
		assertEquals(Boolean.TRUE, joinedAfterReset.details().get("newSession"));
		assertEquals(guid2, joinedAfterReset.details().get("agentGuid"));
		// ... and from then on the old token is refused.
		assertThrows(SecurityException.class, () -> join(s, ch, "alice", token));
		assertEquals(guid2, member(s, ch, "alice").agentGuid());

		// Leaving ends the session too. The event names it; a later join starts another.
		s.leaveChannel(ch, "alice", "done");
		assertEquals(guid2, last(s, ch, EventType.MEMBER_LEFT).details().get("agentGuid"));
		assertNull(member(s, ch, "alice"));
		JoinResult afterLeave = join(s, ch, "alice", token2);
		String guid3 = afterLeave.member().agentGuid();
		assertNotEquals(token2, afterLeave.reconnectToken());
		assertEquals(3, Set.of(guid, guid2, guid3).size());
		assertEquals(Boolean.TRUE, last(s, ch, EventType.MEMBER_JOINED).details().get("newSession"));
		assertThrows(SecurityException.class, () -> join(s, ch, "alice", token2));

		// A member without a session leaves without a GUID in the event.
		s.resetMemberSessionToken(ch, "alice", OPERATOR, null);
		s.leaveChannel(ch, "alice", null);
		assertFalse(last(s, ch, EventType.MEMBER_LEFT).details().containsKey("agentGuid"));

		// A seat the operator assigned before the agent joined has no session yet.
		s.setCoordinator(ch, "dave", OPERATOR, "assigned ahead of joining");
		assertEquals("", member(s, ch, "dave").agentGuid());
		JoinResult dave = join(s, ch, "dave", null);
		assertVersion8(dave.member().agentGuid());
		assertEquals(Boolean.TRUE, last(s, ch, EventType.MEMBER_JOINED).details().get("newSession"));
	}

	@Test
	void eachChannelMembershipHasItsOwnGuid(
		@TempDir
		Path tempRoot) {
		TigerTeamStore s = newIsolatedStore(tempRoot.resolve("per-channel"));
		JoinResult aliceOne = join(s, "guid-one", "alice", null);
		JoinResult aliceTwo = join(s, "guid-two", "alice", null);
		JoinResult bobOne = join(s, "guid-one", "bob", null);
		String guidOne = aliceOne.member().agentGuid();
		String guidTwo = aliceTwo.member().agentGuid();
		assertEquals(3, Set.of(guidOne, guidTwo, bobOne.member().agentGuid()).size());
		assertNotEquals(aliceOne.reconnectToken(), aliceTwo.reconnectToken());
		// A token belongs to one membership: it does not carry a session into another channel.
		assertThrows(SecurityException.class, () -> join(s, "guid-two", "alice", aliceOne.reconnectToken()));

		// The GUID is public and proves nothing.
		assertThrows(SecurityException.class, () -> join(s, "guid-one", "alice", guidOne));
		assertThrows(SecurityException.class, () -> join(s, "guid-one", "bob", guidOne));

		// A reset in one channel leaves the other membership alone ...
		s.resetMemberSessionToken("guid-one", "alice", OPERATOR, null);
		assertEquals("", member(s, "guid-one", "alice").agentGuid());
		assertEquals(guidTwo, member(s, "guid-two", "alice").agentGuid());
		assertEquals(guidTwo, join(s, "guid-two", "alice", aliceTwo.reconnectToken()).member().agentGuid());
		assertEquals(bobOne.member().agentGuid(), member(s, "guid-one", "bob").agentGuid());
		// ... and so does a leave.
		String guidOneAgain = join(s, "guid-one", "alice", null).member().agentGuid();
		assertNotEquals(guidOne, guidOneAgain);
		s.leaveChannel("guid-two", "alice", null);
		assertEquals(guidOneAgain, member(s, "guid-one", "alice").agentGuid());

		// The listing across channels reports each membership's own GUID.
		List<AgentInfo> everyone = s.listAgents(null, null, Set.of());
		assertEquals(2, everyone.size());
		for (AgentInfo info : everyone) {
			assertEquals(member(s, info.channel(), info.agentId()).agentGuid(), info.agentGuid());
			assertVersion8(info.agentGuid());
		}
	}

	@Test
	void aRecordedJoinIsAnsweredAgainOnlyForTheSessionItStarted(
		@TempDir
		Path tempRoot) throws Exception {
		TigerTeamStore s = newIsolatedStore(tempRoot.resolve("replay"));
		String ch = "guid-replay";
		join(s, ch, "coord", null);
		String tokenA = TigerTeamTlsAndAuth.randomHex(24);
		String hashA = hash(tokenA);
		String guidA = TigerTeamTlsAndAuth.agentGuidForToken(tokenA);

		// A Spoke's first join proposes the hash of a token it minted. Its retry gets the same answer.
		JoinResult created = replayable(s, "req-create", () -> propose(s, ch, "alice", hashA));
		assertEquals(guidA, created.member().agentGuid());
		assertNull(created.reconnectToken());
		long seqCreated = s.latestEventSeq(ch);
		JoinResult createdAgain = replayable(s, "req-create", () -> propose(s, ch, "alice", hashA));
		assertEquals(guidA, createdAgain.member().agentGuid());
		assertEquals(guidA, createdAgain.state().caller().agentGuid());
		assertEquals(seqCreated, s.latestEventSeq(ch), "a replay emits nothing");

		// So does a reconnect and its retry.
		assertEquals(guidA, replayable(s, "req-resume", () -> join(s, ch, "alice", tokenA)).member().agentGuid());
		long seqResumed = s.latestEventSeq(ch);
		assertTrue(seqResumed > seqCreated);
		assertEquals(guidA, replayable(s, "req-resume", () -> join(s, ch, "alice", tokenA)).member().agentGuid());
		assertEquals(seqResumed, s.latestEventSeq(ch));

		// A request ID answers for one channel and one agent, and only with proof of that session.
		assertThrows(IllegalArgumentException.class,
				() -> replayable(s, "req-create", () -> propose(s, ch, "bob", hashA)));
		assertNull(member(s, ch, "bob"));
		assertThrows(IllegalArgumentException.class,
				() -> replayable(s, "req-create", () -> propose(s, "guid-replay-other", "alice", hashA)));
		assertFalse(channelExists(s, "guid-replay-other"));
		assertThrows(SecurityException.class, () -> replayable(s, "req-create", () -> join(s, ch, "alice", null)));
		assertThrows(SecurityException.class,
				() -> replayable(s, "req-create", () -> propose(s, ch, "alice", hash("another token"))));
		assertEquals(seqResumed, s.latestEventSeq(ch));

		// After a reset the session both requests answered for is over. Neither replay brings it back.
		s.resetMemberSessionToken(ch, "alice", OPERATOR, "lost its token");
		long seqReset = s.latestEventSeq(ch);
		SecurityException ended = assertThrows(SecurityException.class,
				() -> replayable(s, "req-create", () -> propose(s, ch, "alice", hashA)));
		assertTrue(ended.getMessage().contains("has ended"), ended.getMessage());
		assertThrows(SecurityException.class, () -> replayable(s, "req-resume", () -> join(s, ch, "alice", tokenA)));
		assertEquals("", member(s, ch, "alice").agentGuid());
		assertEquals(AgentPresence.OFFLINE, member(s, ch, "alice").presence());
		assertEquals(seqReset, s.latestEventSeq(ch), "a refused replay emits no join");

		// A new request is a new join. It gets its own credential although it presents the old token.
		JoinResult fresh = replayable(s, "req-fresh", () -> join(s, ch, "alice", tokenA));
		String tokenB = fresh.reconnectToken();
		String guidB = fresh.member().agentGuid();
		assertNotEquals(tokenA, tokenB);
		assertNotEquals(guidA, guidB);
		assertEquals(TigerTeamTlsAndAuth.agentGuidForToken(tokenB), guidB);
		long seqFresh = s.latestEventSeq(ch);

		// Late replays of the retired joins meet a newer session. They neither replace nor report it.
		assertThrows(SecurityException.class, () -> replayable(s, "req-create", () -> propose(s, ch, "alice", hashA)));
		assertThrows(SecurityException.class, () -> replayable(s, "req-resume", () -> join(s, ch, "alice", tokenA)));
		assertEquals(guidB, member(s, ch, "alice").agentGuid());
		assertEquals(guidB, join(s, ch, "alice", tokenB).member().agentGuid());
		long seqBeforeLeave = s.latestEventSeq(ch);
		assertTrue(seqBeforeLeave > seqFresh);

		// After a leave a replay must not create the member again.
		s.leaveChannel(ch, "alice", "done");
		long seqLeft = s.latestEventSeq(ch);
		assertThrows(SecurityException.class, () -> replayable(s, "req-fresh", () -> join(s, ch, "alice", tokenA)));
		assertThrows(SecurityException.class, () -> replayable(s, "req-create", () -> propose(s, ch, "alice", hashA)));
		assertNull(member(s, ch, "alice"));
		assertEquals(seqLeft, s.latestEventSeq(ch));

		// An ordinary new join still works, through a Spoke and at the Hub.
		String tokenC = TigerTeamTlsAndAuth.randomHex(24);
		String guidC = replayable(s, "req-rejoin", () -> propose(s, ch, "alice", hash(tokenC))).member().agentGuid();
		assertEquals(TigerTeamTlsAndAuth.agentGuidForToken(tokenC), guidC);
		assertEquals(4, Set.of(guidA, guidB, guidC, join(s, ch, "erin", null).member().agentGuid()).size());

		// The record and the session reach a promoted standby together: a retry during a failover is
		// answered there, and the retired requests stay retired.
		ClusterSnapshot snapshot = overTheWire(s.exportClusterSnapshot("hub-g", 4L));
		TigerTeamStore promoted = newIsolatedStore(tempRoot.resolve("replay-promoted"));
		assertEquals(SnapshotImportOutcome.APPLIED, promoted.importClusterSnapshotWithOutcome(snapshot));
		long promotedSeq = promoted.latestEventSeq(ch);
		JoinResult afterFailover = replayable(promoted, "req-rejoin",
				() -> propose(promoted, ch, "alice", hash(tokenC)));
		assertEquals(guidC, afterFailover.member().agentGuid());
		assertThrows(SecurityException.class,
				() -> replayable(promoted, "req-create", () -> propose(promoted, ch, "alice", hashA)));
		assertThrows(SecurityException.class,
				() -> replayable(promoted, "req-fresh", () -> join(promoted, ch, "alice", tokenA)));
		assertEquals(promotedSeq, promoted.latestEventSeq(ch));
		promoted.resetMemberSessionToken(ch, "alice", OPERATOR, null);
		long promotedSeqReset = promoted.latestEventSeq(ch);
		assertThrows(SecurityException.class,
				() -> replayable(promoted, "req-rejoin", () -> propose(promoted, ch, "alice", hash(tokenC))));
		promoted.leaveChannel(ch, "alice", null);
		assertThrows(SecurityException.class,
				() -> replayable(promoted, "req-rejoin", () -> propose(promoted, ch, "alice", hash(tokenC))));
		assertNull(member(promoted, ch, "alice"));
		assertEquals(promotedSeqReset + 1, promoted.latestEventSeq(ch), "only the leave was recorded");
	}

	@Test
	void aProposedTokenHashThatAnotherMemberHoldsIsRefused(
		@TempDir
		Path tempRoot) {
		TigerTeamStore s = newIsolatedStore(tempRoot.resolve("reuse"));
		String ch = "guid-reuse";
		JoinResult coord = join(s, ch, "coord", null);
		String token = TigerTeamTlsAndAuth.randomHex(24);
		String hash = hash(token);
		JoinResult alice = propose(s, ch, "alice", hash);
		String guid = alice.member().agentGuid();
		join(s, ch, "bob", null);
		s.resetMemberSessionToken(ch, "bob", OPERATOR, null);
		long seq = s.latestEventSeq(ch);

		// Another agent in the channel, as a new member and as a member that was reset.
		SecurityException refused = assertThrows(SecurityException.class, () -> propose(s, ch, "carol", hash));
		assertTrue(refused.getMessage().contains("already held by another member session"), refused.getMessage());
		assertNull(member(s, ch, "carol"));
		assertThrows(SecurityException.class, () -> propose(s, ch, "bob", hash));
		assertEquals("", member(s, ch, "bob").agentGuid());
		// The hash is compared as it is stored.
		assertThrows(SecurityException.class, () -> propose(s, ch, "carol", "  " + hash.toUpperCase(Locale.ROOT)));
		// A token the Hub minted for someone else.
		assertThrows(SecurityException.class, () -> propose(s, ch, "carol", hash(coord.reconnectToken())));
		// The same agent ID in another channel is another member. Nothing of that join may remain.
		assertThrows(SecurityException.class, () -> propose(s, "guid-reuse-other", "alice", hash));
		assertFalse(channelExists(s, "guid-reuse-other"));
		assertEquals(seq, s.latestEventSeq(ch), "a refused join emits nothing");

		// The holder proposing its own hash is a reconnect of the same session.
		JoinResult same = propose(s, ch, "alice", hash);
		assertEquals(guid, same.member().agentGuid());
		assertEquals(Boolean.FALSE, last(s, ch, EventType.MEMBER_JOINED).details().get("newSession"));

		// An unused hash is accepted, and no two members end up with one GUID.
		assertVersion8(propose(s, ch, "carol", hash(TigerTeamTlsAndAuth.randomHex(24))).member().agentGuid());
		assertVersion8(propose(s, ch, "bob", hash(TigerTeamTlsAndAuth.randomHex(24))).member().agentGuid());
		List<ChannelMember> members = s.getChannelState(ch, null, 0).members();
		assertEquals(4, members.size());
		assertEquals(4, members.stream().map(ChannelMember::agentGuid).distinct().count());
	}

	@Test
	void guidsAreTheSameAfterReplicationFromAHubThatDoesNotSendThem(
		@TempDir
		Path tempRoot) throws Exception {
		TigerTeamStore hub = newIsolatedStore(tempRoot.resolve("hub"));
		JoinResult coord = join(hub, "guid-rep", "coord", null);
		JoinResult alice = join(hub, "guid-rep", "alice", null);
		JoinResult aliceElsewhere = join(hub, "guid-rep-two", "alice", null);
		join(hub, "guid-rep", "bob", null);
		hub.resetMemberSessionToken("guid-rep", "bob", OPERATOR, null);
		hub.setCoordinator("guid-rep-two", "dave", OPERATOR, "assigned ahead of joining");

		// The snapshot as an older Hub writes it: member entries carry no agentGuid.
		JsonNode tree = TigerTeamClusterService.wireMapper(mapper).valueToTree(hub.exportClusterSnapshot("hub-g", 3L));
		int members = 0;
		for (JsonNode entry : tree.get("members")) {
			assertTrue(entry.has("agentGuid"));
			((ObjectNode) entry).remove("agentGuid");
			members++;
		}
		assertEquals(5, members);
		String json = mapper.writeValueAsString(tree);
		for (JoinResult joined : List.of(coord, alice, aliceElsewhere)) {
			assertFalse(json.contains(joined.reconnectToken()), "a snapshot holds no token");
		}
		ClusterSnapshot older = mapper.readValue(json, ClusterSnapshot.class);
		older.members().forEach(m -> assertEquals("", m.agentGuid()));

		TigerTeamStore standby = newIsolatedStore(tempRoot.resolve("standby"));
		assertEquals(SnapshotImportOutcome.APPLIED, standby.importClusterSnapshotWithOutcome(older));
		for (ChannelMember onHub : older.members()) {
			String expected = member(hub, onHub.channel(), onHub.agentId()).agentGuid();
			assertEquals(expected, member(standby, onHub.channel(), onHub.agentId()).agentGuid(),
					onHub.channel() + "/" + onHub.agentId());
			assertEquals(expected, agent(standby, onHub.channel(), onHub.agentId()).agentGuid());
		}
		assertEquals(alice.member().agentGuid(), member(standby, "guid-rep", "alice").agentGuid());
		assertNotEquals(alice.member().agentGuid(), member(standby, "guid-rep-two", "alice").agentGuid());
		assertEquals("", member(standby, "guid-rep", "bob").agentGuid());
		assertEquals("", member(standby, "guid-rep-two", "dave").agentGuid());

		// The session continues on the standby once it is promoted: same token, same GUID.
		assertEquals(alice.member().agentGuid(),
				join(standby, "guid-rep", "alice", alice.reconnectToken()).member().agentGuid());
	}

	@Test
	void memberEntriesFromOlderNodesParseWithAnEmptyGuid(
		@TempDir
		Path tempRoot) throws Exception {
		TigerTeamStore s = newIsolatedStore(tempRoot.resolve("wire"));
		ChannelMember current = join(s, "guid-wire", "alice", null).member();
		AgentInfo listed = agent(s, "guid-wire", "alice");
		assertEquals(current.agentGuid(), listed.agentGuid());

		ObjectNode memberTree = mapper.valueToTree(current);
		assertEquals(current.agentGuid(), memberTree.get("agentGuid").asString());
		memberTree.remove("agentGuid");
		ChannelMember older = mapper.treeToValue(memberTree, ChannelMember.class);
		assertEquals("", older.agentGuid());
		assertEquals(current, older.withAgentGuid(current.agentGuid()), "nothing else changes");
		memberTree.putNull("agentGuid");
		assertEquals("", mapper.treeToValue(memberTree, ChannelMember.class).agentGuid());
		assertEquals("", current.withAgentGuid(null).agentGuid());

		ObjectNode agentTree = mapper.valueToTree(listed);
		assertEquals(listed.agentGuid(), agentTree.get("agentGuid").asString());
		agentTree.remove("agentGuid");
		assertEquals("", mapper.treeToValue(agentTree, AgentInfo.class).agentGuid());
		agentTree.putNull("agentGuid");
		assertEquals("", mapper.treeToValue(agentTree, AgentInfo.class).agentGuid());
	}

	@Test
	void aSpokeFillsOnlyTheCallersGuidInAJoinAnswerFromAnOlderHub(
		@TempDir
		Path tempRoot) {
		TigerTeamStore s = newIsolatedStore(tempRoot.resolve("fill"));
		String ch = "guid-fill";
		join(s, ch, "coord", null);
		JoinResult current = join(s, ch, "alice", null);
		String token = current.reconnectToken();
		String guid = current.member().agentGuid();

		// The answer of a Hub that predates session GUIDs: none anywhere.
		ChannelState state = current.state();
		ChannelState bare = new ChannelState(state.channel(), state.caller().withAgentGuid(""),
				state.members().stream().map(m -> m.withAgentGuid("")).toList(), state.documents(),
				state.recentEvents(), state.locks(), state.locksAvailable());
		JoinResult older = new JoinResult(current.createdChannel(), current.member().withAgentGuid(""), bare, token,
				"hint");

		JoinResult filled = TigerTeamClusterService.withCallerGuidFromToken(older);
		assertEquals(guid, filled.member().agentGuid());
		assertEquals(guid, filled.state().caller().agentGuid());
		assertEquals(guid, memberIn(filled.state(), "alice").agentGuid());
		assertEquals("", memberIn(filled.state(), "coord").agentGuid(), "another member's GUID stays unknown");
		assertEquals(current.member(), filled.member());
		assertEquals(bare.channel(), filled.state().channel());
		assertEquals(bare.documents(), filled.state().documents());
		assertEquals(bare.recentEvents(), filled.state().recentEvents());
		assertEquals(bare.locks(), filled.state().locks());
		assertEquals(bare.locksAvailable(), filled.state().locksAvailable());
		assertEquals(older.createdChannel(), filled.createdChannel());
		assertEquals(token, filled.reconnectToken());
		assertEquals("hint", filled.workerLoopHint());

		// What a current Hub answered is the authority and is passed on as it came.
		assertSame(current, TigerTeamClusterService.withCallerGuidFromToken(current));
		JoinResult hubSays = new JoinResult(false,
				current.member().withAgentGuid(TigerTeamTlsAndAuth.agentGuidForToken("some other token")), bare, token);
		assertSame(hubSays, TigerTeamClusterService.withCallerGuidFromToken(hubSays));

		// Without a token there is nothing to derive a GUID from.
		JoinResult noToken = new JoinResult(false, older.member(), bare, " ");
		assertSame(noToken, TigerTeamClusterService.withCallerGuidFromToken(noToken));
		JoinResult noState = new JoinResult(false, older.member(), null, token);
		assertEquals(guid, TigerTeamClusterService.withCallerGuidFromToken(noState).member().agentGuid());
		assertNull(TigerTeamClusterService.withCallerGuidFromToken(noState).state());
	}

	@Test
	void toolsAndTheOperatorApiReportTheGuid() throws Exception {
		String ch = "guid-tools";
		toolJson(tools.joinChannel(ch, "coord", "Coord", "agy", null, null, null, null, "COORDINATOR", false, null,
				null, null, null, stubConnection("guid-coord"), null));
		McpConnection aliceConnection = stubConnection("guid-alice");
		JsonNode joined = toolJson(tools.joinChannel(ch, "alice", "Alice", "claude-code", null, null, null, null, null,
				false, null, null, null, null, aliceConnection, null));
		String token = joined.get("reconnectToken").asString();
		String guid = joined.path("member").path("agentGuid").asString();
		assertVersion8(guid);
		assertEquals(TigerTeamTlsAndAuth.agentGuidForToken(token), guid);
		assertEquals(guid, joined.path("state").path("caller").path("agentGuid").asString());
		assertEquals(guid, entry(joined.path("state").path("members"), "alice").path("agentGuid").asString());
		String coordGuid = entry(joined.path("state").path("members"), "coord").path("agentGuid").asString();
		assertVersion8(coordGuid);
		assertNotEquals(guid, coordGuid);

		JsonNode listed = mapper.readTree(tools.listAgents(ch, null, null, null, null, null));
		assertEquals(guid, entry(listed.path("agents"), "alice").path("agentGuid").asString());
		assertFalse(listed.toString().contains(token));

		// The same agent on the same MCP connection has another session, and another GUID, in a second channel.
		String other = "guid-tools-two";
		JsonNode joinedOther = toolJson(tools.joinChannel(other, "alice", "Alice", "claude-code", null, null, null,
				null, null, false, null, null, null, null, aliceConnection, null));
		String otherGuid = joinedOther.path("member").path("agentGuid").asString();
		assertVersion8(otherGuid);
		assertNotEquals(guid, otherGuid);
		assertNotEquals(token, joinedOther.get("reconnectToken").asString());
		assertEquals(guid, member(store, ch, "alice").agentGuid());

		// What the Operator Console page reads.
		JsonNode apiAgents = mapper.readTree(
				RestAssured.given().get("/api/agents?channel=" + ch).then().statusCode(200).extract().asString());
		assertEquals(guid, entry(apiAgents.path("agents"), "alice").path("agentGuid").asString());
		assertEquals(coordGuid, entry(apiAgents.path("agents"), "coord").path("agentGuid").asString());
		JsonNode apiState = mapper.readTree(RestAssured.given().get("/api/channels/" + ch + "?recentEventLimit=20")
				.then().statusCode(200).extract().asString());
		assertEquals(guid, entry(apiState.path("members"), "alice").path("agentGuid").asString());
		JsonNode joinEvent = lastEvent(apiState.path("recentEvents"), "MEMBER_JOINED", "alice");
		assertEquals(guid, joinEvent.path("details").path("agentGuid").asString());
		assertTrue(joinEvent.path("details").path("newSession").asBoolean());
		assertFalse(apiAgents.toString().contains(token));
		assertFalse(apiState.toString().contains(token));

		// An operator reset: no GUID until the agent joins again, then a new one.
		JsonNode reset = mapper.readTree(RestAssured.given().contentType(ContentType.JSON)
				.body(Map.of("reason", "lost its token")).post("/api/channels/" + ch + "/members/alice/reset-session")
				.then().statusCode(200).extract().asString());
		assertEquals("", reset.path("agentGuid").asString());
		apiAgents = mapper.readTree(
				RestAssured.given().get("/api/agents?channel=" + ch).then().statusCode(200).extract().asString());
		assertEquals("", entry(apiAgents.path("agents"), "alice").path("agentGuid").asString());
		assertEquals(coordGuid, entry(apiAgents.path("agents"), "coord").path("agentGuid").asString());
		apiState = mapper.readTree(RestAssured.given().get("/api/channels/" + ch + "?recentEventLimit=20").then()
				.statusCode(200).extract().asString());
		assertEquals(guid, lastEvent(apiState.path("recentEvents"), "MEMBER_STATUS_UPDATED", "alice").path("details")
				.path("previousAgentGuid").asString());
		// The session in the other channel is not touched.
		JsonNode otherAgents = mapper.readTree(
				RestAssured.given().get("/api/agents?channel=" + other).then().statusCode(200).extract().asString());
		assertEquals(otherGuid, entry(otherAgents.path("agents"), "alice").path("agentGuid").asString());

		JsonNode rejoined = toolJson(tools.joinChannel(ch, "alice", "Alice", "claude-code", null, null, null, null,
				null, false, null, null, null, token, stubConnection("guid-alice-2"), null));
		String newGuid = rejoined.path("member").path("agentGuid").asString();
		assertVersion8(newGuid);
		assertNotEquals(guid, newGuid);
		assertNotEquals(token, rejoined.get("reconnectToken").asString());
		assertEquals(TigerTeamTlsAndAuth.agentGuidForToken(rejoined.get("reconnectToken").asString()), newGuid);
		assertEquals(newGuid, member(store, ch, "alice").agentGuid());
		assertEquals(otherGuid, member(store, other, "alice").agentGuid());
		assertEquals(3, Set.of(guid, newGuid, otherGuid).size());
	}

	// ── helpers ──────────────────────────────────────────────────────────────

	private static void assertVersion8(String guid) {
		assertTrue(VERSION_8_UUID.matcher(guid).matches(), "not a version 8 UUID: '" + guid + "'");
	}

	private static String hash(String token) {
		return TigerTeamTlsAndAuth.sha256Hex(token.getBytes(StandardCharsets.UTF_8));
	}

	/**
	 * A join as the Hub runs it for a local agent: it mints the token unless a valid one is
	 * presented.
	 */
	private static JoinResult join(TigerTeamStore s, String channel, String agentId, String token) {
		return s.joinChannel(channel, agentId, agentId, "claude-code", null, null, null, null, null, null, null, false,
				null, "node-hub", true, token);
	}

	/** A first join as a Spoke forwards it: the Spoke minted the token and proposes its hash. */
	private static JoinResult propose(TigerTeamStore s, String channel, String agentId, String proposedTokenHash) {
		return s.joinChannel(channel, agentId, agentId, "claude-code", null, null, null, null, null, null, null, false,
				null, "node-spoke", true, null, proposedTokenHash);
	}

	/** Runs a join under a request ID, as an RPC from a Spoke does. */
	private static JoinResult replayable(TigerTeamStore s, String requestId, Callable<Object> call) throws Exception {
		return (JoinResult) s.executeIdempotentRpc(requestId, "joinChannel", call);
	}

	private static ChannelMember member(TigerTeamStore s, String channel, String agentId) {
		return s.getChannelState(channel, null, 0).members().stream().filter(m -> m.agentId().equals(agentId))
				.findFirst().orElse(null);
	}

	private static ChannelMember memberIn(ChannelState state, String agentId) {
		return state.members().stream().filter(m -> m.agentId().equals(agentId)).findFirst().orElseThrow();
	}

	private static AgentInfo agent(TigerTeamStore s, String channel, String agentId) {
		return s.listAgents(channel, null, Set.of()).stream().filter(a -> a.agentId().equals(agentId)).findFirst()
				.orElseThrow();
	}

	private static boolean channelExists(TigerTeamStore s, String channel) {
		return s.listChannels().stream().anyMatch(c -> c.name().equals(channel));
	}

	/** The newest event of {@code type} in the channel. */
	private static ChannelEvent last(TigerTeamStore s, String channel, EventType type) {
		List<ChannelEvent> events = s.pollEvents(channel, 0, 200, Set.of(type), null);
		assertFalse(events.isEmpty(), "no " + type + " event in #" + channel);
		return events.get(events.size() - 1);
	}

	private static JsonNode entry(JsonNode array, String agentId) {
		for (JsonNode node : array) {
			if (agentId.equals(node.path("agentId").asString())) {
				return node;
			}
		}
		throw new AssertionError("no entry for " + agentId + " in " + array);
	}

	private static JsonNode lastEvent(JsonNode events, String type, String targetId) {
		JsonNode found = null;
		for (JsonNode node : events) {
			if (type.equals(node.path("type").asString()) && targetId.equals(node.path("targetId").asString())) {
				found = node;
			}
		}
		if (found == null) {
			throw new AssertionError("no " + type + " event for " + targetId + " in " + events);
		}
		return found;
	}

	private JsonNode toolJson(ToolResponse response) {
		assertFalse(response.isError());
		return mapper.readTree(((TextContent) response.firstContent()).text());
	}

	/** Sends the snapshot through the cluster mapper and back, as replication does. */
	private ClusterSnapshot overTheWire(ClusterSnapshot snapshot) {
		return mapper.readValue(TigerTeamClusterService.wireMapper(mapper).writeValueAsString(snapshot),
				ClusterSnapshot.class);
	}

	/** A store of its own in {@code dir}. */
	private TigerTeamStore newIsolatedStore(Path dir) {
		TigerTeamStore s = new TigerTeamStore();
		s.mapper = this.mapper;
		s.setSchemaVersionBoundsForTest(TigerTeamModel.SQLITE_SCHEMA_VERSION,
				TigerTeamModel.MIN_SUPPORTED_SQLITE_SCHEMA_VERSION, TigerTeamModel.MIN_READER_SQLITE_SCHEMA_VERSION);
		s.config = (TigerTeamConfig) Proxy.newProxyInstance(TigerTeamConfig.class.getClassLoader(),
				new Class<?>[] {TigerTeamConfig.class}, (proxy, method, args) -> switch (method.getName()) {
				case "dataDir" -> dir.toAbsolutePath().toString();
				case "allowAgentCoordinatorClaim" -> true;
				case "maxWaitSeconds" -> 30;
				case "heartbeatIntervalSeconds" -> 3;
				case "leaseTimeoutSeconds" -> 10;
				case "lockDefaultTtlSeconds" -> 1800;
				case "lockMaxTtlSeconds" -> 86_400;
				case "lockOfflineGraceSeconds" -> 30;
				case "equals" -> proxy == args[0];
				case "hashCode" -> System.identityHashCode(proxy);
				case "toString" -> "TestConfig[" + dir + "]";
				default -> {
					Class<?> type = method.getReturnType();
					yield type == boolean.class ? Boolean.FALSE
							: type == int.class ? Integer.valueOf(0) : type == Optional.class ? Optional.empty() : null;
				}
				});
		s.init();
		return s;
	}

	private static McpConnection stubConnection(String id) {
		return (McpConnection) Proxy.newProxyInstance(McpConnection.class.getClassLoader(),
				new Class<?>[] {McpConnection.class}, (proxy, method, args) -> switch (method.getName()) {
				case "id" -> id;
				case "status" -> McpConnection.Status.IN_OPERATION;
				case "isTransient" -> false;
				case "equals" -> proxy == args[0];
				case "hashCode" -> System.identityHashCode(proxy);
				case "toString" -> "StubMcpConnection[" + id + "]";
				default -> null;
				});
	}
}
