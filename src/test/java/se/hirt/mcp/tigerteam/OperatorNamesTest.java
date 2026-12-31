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
import se.hirt.mcp.tigerteam.OperatorNames.Conflict;
import se.hirt.mcp.tigerteam.OperatorNames.Entry;
import se.hirt.mcp.tigerteam.OperatorNames.Holder;
import se.hirt.mcp.tigerteam.OperatorNames.Name;
import se.hirt.mcp.tigerteam.OperatorNames.Source;
import se.hirt.mcp.tigerteam.TigerTeamModel.ReplicatedReservedMember;

import java.time.Instant;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Random;
import java.util.Set;

import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/** TT-12d §2.1, §2.2, §2.5 and §2.6. */
class OperatorNamesTest {
	private static final Name MARCUS = new Name("Marcus", "marcus");
	private static final String FULL_WIDTH = "\uFF2D\uFF41\uFF52\uFF43\uFF55\uFF53";
	private static final long NOW = Instant.parse("2027-01-31T12:00:00Z").getEpochSecond();
	private static final long DAYS_30 = 30L * 24 * 3600;

	/** All of them look like "Marcus". */
	private static final List<String> LOOK_ALIKES = List.of("Marcus", "MARCUS", "marcus", FULL_WIDTH, " Marcus ",
			"Mar\u200Bcus", "\uFEFFMarcus", "\u202EMarcus", "Marcus\u2060", "Marcus\u3164", "Marcus\uFE0F",
			"Mar\u034Fcus", "Marcus\u0007", "Marcus\uDB40\uDC41", "\u00A0Marcus\u3000");

	// ── Rules for the name (§2.1) ──

	@Test
	void acceptsNames() {
		for (String name : List.of("Marcus", "Marcus Hirt", "O'Brien", "Anna-Lena", "J. R. 2", "\u00C5sa",
				"\u5C71\u7530", FULL_WIDTH, "x".repeat(40), "\uD835\uDC00".repeat(40)))
			assertEquals(name, OperatorNames.validate(name, "").operatorName());
		assertEquals(new Name("", ""), OperatorNames.validate(null, null));
		assertEquals(new Name("", ""), OperatorNames.validate("", null));
	}

	@Test
	void refusesNames() {
		for (String name : List.of(" ", " Marcus", "Marcus ", "Marcus  Hirt", "x".repeat(41), "Marcus\n", "Mar\tcus",
				"Mar\u200Bcus", "Marcus\u202E", "Marcus\u3164", "\u3164", "Marcus\u00A0Hirt", "Marcus!", "<b>",
				"@marcus", "a/b", "a_b", "Marcus \uD83D\uDC2F", "\uD83D", "\u2026"))
			assertThrows(IllegalArgumentException.class, () -> OperatorNames.validate(name, ""), name);
	}

	@Test
	void theAliasComesFromTheNameIfItIsNotGiven() {
		assertEquals(MARCUS, OperatorNames.validate("Marcus", null));
		assertEquals("j.r.", OperatorNames.validate("J.R.", null).operatorAlias());
		for (String name : List.of("Marcus Hirt", "O'Brien", "\u00C5sa", FULL_WIDTH, "-x"))
			assertEquals("", OperatorNames.validate(name, null).operatorAlias(), name);
		assertEquals("", OperatorNames.validate("Marcus", "").operatorAlias(), "no alias was chosen");
		assertEquals(new Name("Marcus Hirt", "marcus_h"), OperatorNames.validate("Marcus Hirt", "marcus_h"));
		assertEquals(new Name("", "marcus"), OperatorNames.validate("", "marcus"));
	}

	@Test
	void refusesAliases() {
		assertEquals("x".repeat(64), OperatorNames.validate("", "x".repeat(64)).operatorAlias());
		for (String alias : List.of("Marcus", " ", "marcus ", "marcus\n", ".marcus", "-m", "_m", "@marcus", "marcus h",
				"\u00E5sa", "x".repeat(65)))
			assertThrows(IllegalArgumentException.class, () -> OperatorNames.validate("", alias), alias);
	}

	@Test
	void refusesReservedWords() {
		for (String word : List.of("operator", "system", "all", "coordinator", "collaborators")) {
			String upper = Character.toUpperCase(word.charAt(0)) + word.substring(1);
			for (String name : List.of(word, upper, word + ".", fullWidth(word)))
				assertThrows(IllegalArgumentException.class, () -> OperatorNames.validate(name, ""), name);
			assertThrows(IllegalArgumentException.class, () -> OperatorNames.validate("Marcus", word), word);
			assertThrows(IllegalArgumentException.class, () -> OperatorNames.validate("Marcus", word + ".."), word);
			assertDoesNotThrow(() -> OperatorNames.validate(upper + " 2", word + "2"));
		}
	}

	private static String fullWidth(String ascii) {
		var text = new StringBuilder();
		ascii.chars().forEach(c -> text.append((char) (c + 0xFEE0)));
		return text.toString();
	}

	// ── Collisions (§2.5) ──

	@Test
	void namesThatLookTheSameHaveTheSameKey() {
		for (String text : LOOK_ALIKES)
			assertEquals("marcus", OperatorNames.collisionKey(text), escaped(text));
		assertEquals("marcus hirt", OperatorNames.collisionKey("Marcus \t\u2003\u200B \u2028Hirt"));
		assertNotEquals("marcus", OperatorNames.collisionKey("Mar cus"));
		assertNotEquals("marcus", OperatorNames.collisionKey("M\u0430rcus"), "a known limit: Cyrillic a");
		assertEquals("", OperatorNames.collisionKey(null));
		assertEquals("", OperatorNames.collisionKey(" \u200B\uFEFF\t"));
	}

	@Test
	void anInvisibleCharacterDoesNotHideAnAccent() {
		String key = OperatorNames.collisionKey("Ren\u00E9");
		for (String text : List.of("REN\u00C9", "Rene\u0301", "RENE\u0301", "Rene\u200B\u0301"))
			assertEquals(key, OperatorNames.collisionKey(text), escaped(text));
	}

	private static String escaped(String text) {
		var out = new StringBuilder();
		text.chars().forEach(c -> out.append(c < 127 && c > 31 ? "" + (char) c : String.format("\\u%04X", c)));
		return out.toString();
	}

	private static Holder reserved(String agentId, String displayName, String removedAt, long ttlSeconds) {
		return Holder.reserved(
				new ReplicatedReservedMember("two", agentId, displayName, "hash", removedAt, "operator", ""),
				ttlSeconds);
	}

	@Test
	void listsEveryConflictInEveryChannel() {
		var holders = List.of(Holder.member("one", "MARCUS", "Reviewer"), Holder.member("one", "codex", "Codex"),
				Holder.member("two", "claude", FULL_WIDTH), Holder.member("two", "gemini", null),
				reserved("marcus", "", "2027-01-30T12:00:00Z", DAYS_30),
				reserved("old", "Mar\u200Bcus", "2027-01-30T12:00:00Z", DAYS_30));
		long end = Instant.parse("2027-03-01T12:00:00Z").getEpochSecond();
		var both = List.of("operatorName", "operatorAlias");
		assertEquals(
				List.of(new Conflict("one", "MARCUS", "Reviewer", Source.MEMBER, 0, both, List.of("agentId")),
						new Conflict("two", "claude", FULL_WIDTH, Source.MEMBER, 0, both, List.of("displayName")),
						new Conflict("two", "marcus", "", Source.RESERVED, end, both, List.of("agentId")),
						new Conflict("two", "old", "Mar\u200Bcus", Source.RESERVED, end, both, List.of("displayName"))),
				OperatorNames.conflicts(MARCUS, holders, NOW));
		assertEquals(List.of(), OperatorNames.conflicts(new Name("", ""), holders, NOW));
		assertEquals(List.of(), OperatorNames.conflicts(new Name("Anna", "anna"), holders, NOW));
	}

	@Test
	void saysWhetherTheNameOrTheAliasIsTaken() {
		var name = new Name("Marcus Hirt", "mh");
		var holders = List.of(Holder.member("one", "mh", "marcus  hirt"), Holder.member("one", "x", "MH"),
				Holder.member("one", "y", "Marcus Hirt"));
		var conflicts = OperatorNames.conflicts(name, holders, NOW);
		assertEquals(
				List.of(List.of("operatorName", "operatorAlias"), List.of("operatorAlias"), List.of("operatorName")),
				conflicts.stream().map(Conflict::operatorFields).toList());
		assertEquals(List.of(List.of("agentId", "displayName"), List.of("displayName"), List.of("displayName")),
				conflicts.stream().map(Conflict::agentFields).toList());
	}

	@Test
	void aReservationThatHasEndedIsNoConflict() {
		assertEquals(0, count(reserved("marcus", "", "2027-01-01T11:59:59.5Z", DAYS_30)));
		assertEquals(0, count(reserved("marcus", "", "2027-01-01T12:00:00Z", DAYS_30)));
		assertEquals(1, count(reserved("marcus", "", "2027-01-01T12:00:00.001Z", DAYS_30)));
		// Neither of these ever ends.
		assertEquals(1, count(reserved("marcus", "", "2020-01-01T00:00:00Z", 0)));
		assertEquals(1, count(reserved("marcus", "", "unreadable", DAYS_30)));
	}

	private static int count(Holder holder) {
		return OperatorNames.conflicts(MARCUS, List.of(holder), NOW).size();
	}

	@Test
	void anAgentCannotJoinWithTheNameOfTheOperator() {
		String expected = "'Marcus' is the operator's name in this cluster. Choose another agentId or displayName.";
		for (String text : LOOK_ALIKES) {
			assertEquals(expected, refusal("Marcus", "mh", "codex", text), escaped(text));
			assertEquals(expected, refusal("Marcus", "marcus", text, null), escaped(text));
		}
		assertEquals("'mh' is the operator's name in this cluster. Choose another agentId or displayName.",
				refusal("Marcus", "mh", "MH", "Codex"));
		assertDoesNotThrow(() -> OperatorNames.validateJoin("Marcus", "mh", "marcus2", "Marcus' agent"));
		assertDoesNotThrow(() -> OperatorNames.validateJoin("Marcus", "marcus", null, null));
		assertDoesNotThrow(() -> OperatorNames.validateJoin("", "", "codex", ""));
		assertDoesNotThrow(() -> OperatorNames.validateJoin(null, null, "codex", " "));
	}

	private static String refusal(String name, String alias, String agentId, String displayName) {
		return assertThrows(IllegalArgumentException.class,
				() -> OperatorNames.validateJoin(name, alias, agentId, displayName)).getMessage();
	}

	// ── The current name (§2.2) ──

	@Test
	void everyNodeChoosesTheSameName() {
		var ordered = List.of(new Entry("aa", 3, "", "", 10), new Entry("cc", 2, "C", "c", 90),
				new Entry("bb", 2, "B", "b", 90), new Entry("dd", 2, "D", "d", 80), new Entry("ff", 1, "F", "f", 99));
		var rows = new ArrayList<>(ordered);
		var random = new Random(1);
		// Each round takes the current row away, so the whole order is checked.
		for (Entry expected : ordered) {
			for (int i = 0; i < 20; i++) {
				Collections.shuffle(rows, random);
				assertEquals(expected, OperatorNames.current(rows));
			}
			rows.remove(expected);
		}
		assertNull(OperatorNames.current(rows));
	}

	@Test
	void anImportCanExceedTheLimitOfTheHub() {
		var rows = new ArrayList<Entry>();
		for (int gen = 1; gen <= OperatorNames.MAX_HUB_NAME_ROWS + 50; gen++)
			rows.add(new Entry("id" + gen, gen, "Name " + gen, "", 1000 - gen));
		assertEquals(OperatorNames.MAX_HUB_NAME_ROWS + 50, OperatorNames.current(rows).gen());
	}

	// ── @marcus (§2.6) ──

	@Test
	void aMentionOfTheAliasMeansTheOperator() {
		Set<String> members = OperatorNames.memberKeys(List.of(Holder.member("one", "codex", "Codex")));
		for (String token : List.of("operator", "OPERATOR", "marcus", "Marcus"))
			assertTrue(OperatorNames.meansOperator(token, "marcus", members), token);
		for (String token : List.of("codex", "all", "coordinator", "marcus2", "marcus.", ""))
			assertFalse(OperatorNames.meansOperator(token, "marcus", members), token);
		assertTrue(OperatorNames.meansOperator("operator", "", members));
		assertFalse(OperatorNames.meansOperator("marcus", "", members));
		assertFalse(OperatorNames.meansOperator("", "", members));
		assertFalse(OperatorNames.meansOperator("marcus", null, members));
	}

	@Test
	void aMemberWithTheSameNameTurnsTheAliasOffInItsChannel() {
		for (Holder member : List.of(Holder.member("one", "Marcus", ""), Holder.member("one", "codex", FULL_WIDTH))) {
			Set<String> members = OperatorNames.memberKeys(List.of(Holder.member("one", "gemini", null), member));
			assertFalse(OperatorNames.meansOperator("marcus", "marcus", members), member.toString());
			assertTrue(OperatorNames.meansOperator("operator", "marcus", members), member.toString());
		}
		// Nobody is there who could receive the mention.
		assertEquals(Set.of(),
				OperatorNames.memberKeys(List.of(reserved("marcus", "Marcus", "2027-01-30T12:00:00Z", DAYS_30))));
	}

	@Test
	void anAliasWithADotDoesNotTakeTheEndOfASentence() {
		Set<String> members = OperatorNames.memberKeys(List.of(Holder.member("one", "codex", "Codex")));
		assertFalse(OperatorNames.meansOperator("codex.", "codex.", members));
		assertTrue(OperatorNames.meansOperator("j.r.", "j.r.", members));
	}
}
