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

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import se.hirt.mcp.tigerteam.CodexDeliveryState.Binding;
import se.hirt.mcp.tigerteam.TigerTeamWatch.Failure;
import se.hirt.mcp.tigerteam.TigerTeamWatch.Progress;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.node.ObjectNode;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.attribute.AclEntry;
import java.nio.file.attribute.AclEntryFlag;
import java.nio.file.attribute.AclEntryPermission;
import java.nio.file.attribute.AclEntryType;
import java.nio.file.attribute.AclFileAttributeView;
import java.nio.file.attribute.PosixFileAttributeView;
import java.nio.file.attribute.UserPrincipal;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;

import static org.junit.jupiter.api.Assertions.*;
import static se.hirt.mcp.tigerteam.WatchMcpClient.JSON;

class CodexDeliveryStateTest {
	private static final Binding BINDING = new Binding("cluster", "team", "codex", "", "/work");
	@TempDir
	Path temp;
	private Path file;
	private CodexDeliveryState state;

	@BeforeEach
	void create() throws IOException {
		file = temp.toRealPath().resolve("private").resolve("state.json");
		state = CodexDeliveryState.open(file);
		assertFalse(state.exists());
		state.create(BINDING, "thr", true, at(100));
	}

	@AfterEach
	void close() {
		state.close();
	}

	private void reopen() {
		state.close();
		state = CodexDeliveryState.open(file);
	}

	private static Progress at(long seq) {
		return new Progress(seq, seq, null, "db", false, false);
	}

	private static ObjectNode batch(long after, long ... seqs) {
		ObjectNode batch = JSON.createObjectNode().put("v", 1).put("clusterId", "cluster").put("channel", "team")
				.put("afterSeq", Long.toString(after)).put("lastSeq", Long.toString(seqs[seqs.length - 1]));
		var events = batch.putArray("events");
		for (long seq : seqs)
			events.addObject().put("seq", Long.toString(seq)).put("type", "MESSAGE_POSTED");
		return batch;
	}

	private static List<String> seqs(String output) {
		return JSON.readTree(output).path("events").valueStream().map(e -> e.path("seq").asString()).toList();
	}

	@Test
	void everyStepSurvivesARestart() {
		assertTrue(state.commit(at(102), batch(100, 101, 102)));
		reopen();
		assertEquals(BINDING, state.binding());
		assertEquals(at(102), state.progress());
		String output = state.begin("d1");
		assertEquals(List.of("101", "102"), seqs(output));
		reopen();
		assertEquals("dispatching", state.inFlight().path("phase").asString());
		assertTrue(state.threadNeverUsed());
		state.accepted("turn");
		assertTrue(state.commit(at(103), batch(102, 103)));
		reopen();
		assertEquals("turn", state.inFlight().path("turnId").asString());
		assertFalse(state.threadNeverUsed());
		assertEquals("101,102", state.inFlightEvents());
		state.delivered();
		reopen();
		assertTrue(state.inFlight().isNull());
		assertEquals(List.of("103"), seqs(state.begin("d2")));
	}

	@Test
	void repeatedAndOlderPagesAddNothing() throws IOException {
		ObjectNode batch = batch(100, 101, 102);
		assertTrue(state.commit(at(102), batch));
		byte[] before = Files.readAllBytes(file);
		assertTrue(state.commit(at(102), batch));
		assertTrue(state.commit(at(101), batch(100, 101)));
		assertArrayEquals(before, Files.readAllBytes(file));
		// A page that overlaps adds only what is new.
		assertTrue(state.commit(at(103), batch(101, 102, 103)));
		assertEquals(List.of("101", "102", "103"), seqs(state.begin("d")));
	}

	@Test
	void replacedEventsWithLowerNumbersAreKeptAndGoSeparately() {
		assertTrue(state.commit(new Progress(110, 110, 1L, "db", false, false),
				batch(100, 109, 110).put("historyResets", "1")));
		// A quiet page after going back, then the first match of the new history.
		assertTrue(state.commit(new Progress(104, 103, 2L, "db", true, false), null));
		reopen();
		assertEquals(new Progress(104, 103, 2L, "db", true, false), state.progress());
		assertTrue(state.commit(new Progress(105, 105, 2L, "db", false, false),
				batch(103, 105).put("historyResets", "2").put("historyReset", true)));
		assertTrue(state.commit(new Progress(106, 106, 2L, "db", false, false),
				batch(105, 106).put("historyResets", "2")));
		assertEquals(List.of("109", "110"), seqs(state.begin("d1")));
		state.accepted("t");
		state.delivered();
		String second = state.begin("d2");
		assertEquals(List.of("105", "106"), seqs(second));
		assertTrue(JSON.readTree(second).path("historyReset").asBoolean());
	}

	@Test
	void aFullQueueStopsTheCursorUntilADeliveryMakesRoom() throws Exception {
		long seq = 100;
		for (int i = 0; i < CodexDeliveryState.MAX_HEADERS / 4; i++, seq += 4)
			assertTrue(state.commit(at(seq + 4), batch(seq, seq + 1, seq + 2, seq + 3, seq + 4)));
		assertFalse(state.commit(at(seq + 1), batch(seq, seq + 1)));
		assertEquals(seq, state.progress().scanned());
		// Pages without matches still count as read.
		assertTrue(state.commit(new Progress(seq + 1, seq, null, "db", false, false), null));
		var room = CompletableFuture.runAsync(() -> assertDoesNotThrow(() -> state.awaitRoom(4, 30_000)));
		assertEquals(32, seqs(state.begin("d")).size());
		state.accepted("t");
		assertFalse(room.isDone());
		state.delivered();
		room.get(5, TimeUnit.SECONDS);
		assertTrue(state.commit(at(seq + 2), batch(seq + 1, seq + 2)));
	}

	@Test
	void onlyThePausedDeliveryCanBeReconciledAndItsHeadersStayExact() {
		state.commit(at(102), batch(100, 101, 102));
		assertThrows(Failure.class, () -> state.reconcile("d1", true));
		String first = state.begin("d1");
		state.accepted("t1");
		assertThrows(Failure.class, () -> state.reconcile("d1", false));
		state.pause();
		state.close();
		state = CodexDeliveryState.open(file);
		assertThrows(Failure.class, () -> state.reconcile("d2", true));
		state.reconcile("d1", true);
		assertThrows(Failure.class, () -> state.reconcile("d1", true));
		JsonNode again = JSON.readTree(state.begin("d2"));
		assertEquals(JSON.readTree(first.replace("d1", "d2")), again);
	}

	@Test
	void aRetryHasExactlyTheOriginalEvents() {
		state.commit(at(101), batch(100, 101));
		state.begin("d1");
		state.accepted("t1");
		state.commit(at(102), batch(101, 102));
		state.pause();
		state.reconcile("d1", true);
		reopen();
		state.commit(at(103), batch(102, 103));
		assertEquals(List.of("101"), seqs(state.begin("d2")));
		// The same after a refused request.
		state.refused();
		reopen();
		String again = state.begin("d3");
		assertEquals(List.of("101"), seqs(again));
		assertEquals("101", JSON.readTree(again).path("lastSeq").asString());
		state.accepted("t2");
		state.delivered();
		assertEquals(List.of("102", "103"), seqs(state.begin("d4")));
		// A dropped group leaves no boundary behind.
		state.pause();
		state.reconcile("d4", false);
		state.commit(at(104), batch(103, 104));
		state.commit(at(105), batch(104, 105));
		assertEquals(List.of("104", "105"), seqs(state.begin("d5")));
	}

	@Test
	void anotherDatabaseStartsItsOwnGroupAndTheMoveIsRecorded() {
		var a = batch(100, 101).put("historyResets", "1").put("storageInstanceId", "db");
		state.commit(new Progress(101, 101, 1L, "db", false, false), a);
		var to = new Progress(99, 99, 1L, "other", false, false);
		state.begin("d0");
		assertThrows(IllegalStateException.class, () -> state.rebase(to));
		state.refused();
		state.rebase(to);
		reopen();
		assertEquals(to, state.progress());
		// Equal counts and a lower number. Only the database tells them apart.
		var b = batch(99, 100, 101).put("historyResets", "1").put("storageInstanceId", "other");
		assertTrue(state.commit(new Progress(101, 101, 1L, "other", false, false), b));
		assertEquals(List.of("101"), seqs(state.begin("d1")));
		state.accepted("t");
		state.delivered();
		String second = state.begin("d2");
		assertEquals(List.of("100", "101"), seqs(second));
		assertEquals("other", JSON.readTree(second).path("storageInstanceId").asString());
	}

	@Test
	void groupsOfTwoDatabasesAreNotMerged() {
		state.commit(at(101), batch(100, 101).put("historyResets", "1").put("storageInstanceId", "db"));
		state.rebase(new Progress(101, 101, 1L, "other", false, false));
		state.commit(new Progress(102, 102, 1L, "other", false, false),
				batch(101, 102).put("historyResets", "1").put("storageInstanceId", "other"));
		assertEquals(List.of("101"), seqs(state.begin("d1")));
	}

	@Test
	void filesOfOthersAreNeitherDeletedNorChanged() throws IOException {
		List<Path> others = List.of(file.resolveSibling(".state.json.owner"), file.resolveSibling(".state.json.tmp"));
		for (Path other : others)
			Files.writeString(other, "mine");
		reopen();
		state.commit(at(101), batch(100, 101));
		for (Path other : others)
			assertEquals("mine", Files.readString(other));
		state.close();
		try (var files = Files.list(file.getParent())) {
			assertEquals(4, files.count(), "state, lock and the two others");
		}
		// Named by mistake. It is refused as it is, whoever can read it.
		Path wrong = Files.writeString(file.resolveSibling("notes.txt"), "not a state");
		var acl = Files.getFileAttributeView(wrong, AclFileAttributeView.class);
		var posix = Files.getFileAttributeView(wrong, PosixFileAttributeView.class);
		Object before = posix != null ? posix.readAttributes().permissions() : acl.getAcl();
		assertEquals(7, assertThrows(Failure.class, () -> CodexDeliveryState.open(wrong)).code);
		assertEquals(before, posix != null ? posix.readAttributes().permissions() : acl.getAcl());
		assertEquals("not a state", Files.readString(wrong));
	}

	private static AclEntry entry(AclEntryType type, UserPrincipal who, AclEntryFlag flag, AclEntryPermission may) {
		var entry = AclEntry.newBuilder().setType(type).setPrincipal(who).setPermissions(may);
		return flag == null ? entry.build() : entry.setFlags(flag).build();
	}

	private record User(String getName) implements UserPrincipal {
		@Override
		public String getName() {
			return getName;
		}
	}

	@Test
	void accessListsThatLetOthersInAreRecognized() {
		User me = new User("PC\\me"), system = new User("NT AUTHORITY\\SYSTEM"), other = new User("BUILTIN\\Users");
		var read = AclEntryPermission.READ_DATA;
		var write = AclEntryPermission.WRITE_DATA;
		var allow = AclEntryType.ALLOW;
		var fine = List.of(entry(allow, me, null, write), entry(allow, system, null, write),
				entry(AclEntryType.DENY, other, null, write));
		assertFalse(CodexDeliveryState.othersMay(fine, me, false));
		assertFalse(CodexDeliveryState.othersMay(fine, me, true));
		// Others may look into the directory, but not at the state.
		var readable = List.of(entry(allow, other, null, read));
		assertTrue(CodexDeliveryState.othersMay(readable, me, false));
		assertFalse(CodexDeliveryState.othersMay(readable, me, true));
		assertTrue(CodexDeliveryState.othersMay(List.of(entry(allow, other, null, write)), me, true));
		assertFalse(
				CodexDeliveryState.othersMay(List.of(entry(allow, other, AclEntryFlag.INHERIT_ONLY, write)), me, true));
	}

	@Test
	void oneWriterAndNoSharedOrLinkedFiles() throws IOException {
		assertEquals(7, assertThrows(Failure.class, () -> CodexDeliveryState.open(file)).code);
		assertEquals(2, assertThrows(Failure.class, () -> CodexDeliveryState.open(Path.of("state.json"))).code);
		state.close();
		Path moved = file.resolveSibling("moved.json");
		Files.move(file, moved);
		try {
			Files.createSymbolicLink(file, moved);
		} catch (IOException | UnsupportedOperationException noLinksHere) {
			return;
		}
		assertEquals(7, assertThrows(Failure.class, () -> CodexDeliveryState.open(file)).code);
	}
}
