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

import io.quarkus.runtime.annotations.RegisterForReflection;
import se.hirt.mcp.tigerteam.TigerTeamModel.ReplicatedReservedMember;

import java.text.Normalizer;
import java.time.Instant;
import java.time.format.DateTimeParseException;
import java.util.ArrayList;
import java.util.Collection;
import java.util.Comparator;
import java.util.HashSet;
import java.util.List;
import java.util.Locale;
import java.util.Set;
import java.util.regex.Pattern;

/**
 * TT-12d: the rules for the operator's name and alias. Nothing is stored here, and a name is never
 * an identity: the actor of an event stays {@code operator}.
 */
final class OperatorNames {
	/**
	 * Only for a new name on the Hub. An import is never limited, so joining histories always
	 * works.
	 */
	static final int MAX_HUB_NAME_ROWS = 200;
	private static final int MAX_NAME_LENGTH = 40;
	private static final Pattern ALIAS = Pattern.compile("[a-z0-9][a-z0-9._-]{0,63}");
	private static final Set<String> RESERVED = Set.of("operator", "system", "all", "coordinator", "collaborators");
	/**
	 * Characters that nobody can see. Unicode puts only some of them into the category Format; the
	 * others are control characters, fillers that count as letters, and variation selectors.
	 */
	private static final Pattern INVISIBLE = Pattern.compile(
			"[\\p{Cf}\\p{Cc}\\u034F\\u115F\\u1160\\u17B4\\u17B5"
					+ "\\u180B-\\u180F\\u3164\\uFE00-\\uFE0F\\uFFA0\\x{E0000}-\\x{E0FFF}&&[^\\s]]",
			Pattern.UNICODE_CHARACTER_CLASS);
	private static final Pattern SPACES = Pattern.compile("\\s+", Pattern.UNICODE_CHARACTER_CLASS);
	private static final Pattern LAST_DOTS = Pattern.compile("\\.+$");

	private OperatorNames() {
	}

	/** Both can be empty. */
	record Name(String operatorName, String operatorAlias) {
	}

	/** A row of {@code operator_names}. */
	record Entry(String nameId, long gen, String operatorName, String operatorAlias, long signedMs) {
	}

	enum Source {
		MEMBER, RESERVED
	}

	/**
	 * An agent that already uses its names in a channel.
	 *
	 * @param reservedUntilEpochSec
	 *            0 for a member, and for a reservation that never ends
	 */
	record Holder(String channel, String agentId, String displayName, Source source, long reservedUntilEpochSec) {
		static Holder member(String channel, String agentId, String displayName) {
			return new Holder(channel, agentId, displayName, Source.MEMBER, 0);
		}

		/** Ends when the Hub's sweep ends it: never without a limit or with an unreadable time. */
		static Holder reserved(ReplicatedReservedMember row, long ttlSeconds) {
			long until = 0;
			try {
				if (ttlSeconds > 0)
					until = Instant.parse(row.removedAt()).plusNanos(999_999_999).getEpochSecond() + ttlSeconds;
			} catch (DateTimeParseException ignored) {
				// The sweep keeps it too.
			}
			return new Holder(row.channel(), row.agentId(), row.displayName(), Source.RESERVED, until);
		}

		boolean active(long nowEpochSec) {
			return reservedUntilEpochSec == 0 || reservedUntilEpochSec > nowEpochSec;
		}
	}

	/**
	 * One entry of the answer {@code 409}. The two lists say what is equal, so the operator can see
	 * whether another alias is enough.
	 */
	@RegisterForReflection
	record Conflict(String channel, String agentId, String displayName, Source source, long reservedUntilEpochSec,
			List<String> operatorFields, List<String> agentFields) {
	}

	/**
	 * Checks a new name. Nothing is corrected, because the device has signed exactly this text.
	 *
	 * @param alias
	 *            null if it was not given, then {@link #defaultAlias} applies. Empty for no alias.
	 */
	static Name validate(String name, String alias) {
		String newName = name == null ? "" : name;
		if (newName.codePointCount(0, newName.length()) > MAX_NAME_LENGTH || INVISIBLE.matcher(newName).find()
				|| !newName.codePoints().allMatch(c -> Character.isLetterOrDigit(c) || " '-.".indexOf(c) >= 0)
				|| newName.startsWith(" ") || newName.endsWith(" ") || newName.contains("  "))
			throw new IllegalArgumentException("The operator's name can have up to " + MAX_NAME_LENGTH
					+ " letters, digits, spaces and the characters ' - . without a space at the start or end "
					+ "and without double spaces.");
		String newAlias = alias == null ? defaultAlias(newName) : alias;
		if (!newAlias.isEmpty() && !ALIAS.matcher(newAlias).matches())
			throw new IllegalArgumentException("The operator's alias can have up to 64 characters: a-z, 0-9 and . _ - "
					+ "and it must start with a letter or digit.");
		for (String value : List.of(newName, newAlias)) {
			// "@all." at the end of a sentence still means everybody.
			if (RESERVED.contains(withoutLastDots(collisionKey(value))))
				throw new IllegalArgumentException("'" + value + "' is reserved. Choose another name or alias.");
		}
		return new Name(newName, newAlias);
	}

	/** The lower-case name, or empty if that cannot be an alias. */
	static String defaultAlias(String name) {
		String alias = name.toLowerCase(Locale.ROOT);
		return ALIAS.matcher(alias).matches() ? alias : "";
	}

	/**
	 * Two names with the same key look the same to a person. Similar letters of different alphabets
	 * are not recognized.
	 */
	static String collisionKey(String text) {
		if (text == null)
			return "";
		String visible = INVISIBLE.matcher(Normalizer.normalize(text, Normalizer.Form.NFKC)).replaceAll("");
		// Again, because an invisible character can keep a letter and its accent apart.
		String key = Normalizer.normalize(visible.toLowerCase(Locale.ROOT), Normalizer.Form.NFKC);
		return SPACES.matcher(key).replaceAll(" ").strip();
	}

	private static String withoutLastDots(String text) {
		return LAST_DOTS.matcher(text).replaceAll("");
	}

	/**
	 * Every agent in every channel that already uses this name or alias. If there is one, the Hub
	 * answers {@code 409} and changes nothing.
	 */
	static List<Conflict> conflicts(Name name, Collection<Holder> holders, long nowEpochSec) {
		String nameKey = collisionKey(name.operatorName()), aliasKey = collisionKey(name.operatorAlias());
		var conflicts = new ArrayList<Conflict>();
		for (Holder holder : holders) {
			String idKey = collisionKey(holder.agentId()), displayKey = collisionKey(holder.displayName());
			var operatorFields = new ArrayList<String>();
			var agentFields = new ArrayList<String>();
			if (!nameKey.isEmpty() && (nameKey.equals(idKey) || nameKey.equals(displayKey)))
				operatorFields.add("operatorName");
			if (!aliasKey.isEmpty() && (aliasKey.equals(idKey) || aliasKey.equals(displayKey)))
				operatorFields.add("operatorAlias");
			if (operatorFields.isEmpty() || !holder.active(nowEpochSec))
				continue;
			if (idKey.equals(nameKey) || idKey.equals(aliasKey))
				agentFields.add("agentId");
			if (!displayKey.isEmpty() && (displayKey.equals(nameKey) || displayKey.equals(aliasKey)))
				agentFields.add("displayName");
			conflicts.add(new Conflict(holder.channel(), holder.agentId(), holder.displayName(), holder.source(),
					holder.reservedUntilEpochSec(), List.copyOf(operatorFields), List.copyOf(agentFields)));
		}
		return conflicts;
	}

	/**
	 * Refuses an agent that wants to use the operator's name.
	 *
	 * @param agentId
	 *            null for a reconnect. A member that already has the name keeps it.
	 * @param displayName
	 *            null if a reconnect does not change it
	 */
	static void validateJoin(String operatorName, String operatorAlias, String agentId, String displayName) {
		for (String taken : new String[] {operatorName, operatorAlias}) {
			String key = collisionKey(taken);
			if (!key.isEmpty() && (key.equals(collisionKey(agentId)) || key.equals(collisionKey(displayName))))
				throw new IllegalArgumentException("'" + taken
						+ "' is the operator's name in this cluster. Choose another agentId or displayName.");
		}
	}

	/** The last two matter only if two separate histories used the same {@code gen}. */
	private static final Comparator<Entry> OLDEST_FIRST = Comparator.comparingLong(Entry::gen)
			.thenComparingLong(Entry::signedMs).thenComparing(Entry::nameId);

	/**
	 * The name that counts now, or null. Every node chooses the same one without asking the Hub.
	 *
	 * @param verified
	 *            only rows with a valid signature
	 */
	static Entry current(Collection<Entry> verified) {
		return verified.stream().max(OLDEST_FIRST).orElse(null);
	}

	/** The names that the members of one channel use, for {@link #meansOperator}. */
	static Set<String> memberKeys(Collection<Holder> membersOfChannel) {
		var keys = new HashSet<String>();
		for (Holder member : membersOfChannel) {
			if (member.source() != Source.MEMBER)
				continue;
			keys.add(collisionKey(member.agentId()));
			keys.add(collisionKey(member.displayName()));
		}
		keys.remove("");
		return keys;
	}

	/**
	 * True if a mention is stored as {@code operator}. Only for mentions that somebody wrote:
	 * automatic mentions never contain the operator.
	 *
	 * @param token
	 *            without the {@code @}
	 * @param memberKeys
	 *            a member with the same name has priority, so the alias is off in its channel
	 */
	static boolean meansOperator(String token, String operatorAlias, Set<String> memberKeys) {
		String key = collisionKey(token), alias = collisionKey(operatorAlias);
		if (key.equals(TigerTeamModel.OPERATOR_ACTOR))
			return true;
		// An alias can end with a dot. "@codex." at the end of a sentence still means the agent codex.
		return !alias.isEmpty() && key.equals(alias) && !memberKeys.contains(alias)
				&& !memberKeys.contains(withoutLastDots(alias));
	}
}
