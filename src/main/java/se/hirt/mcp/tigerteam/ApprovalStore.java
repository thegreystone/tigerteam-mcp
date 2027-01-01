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
import java.security.SecureRandom;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.time.Instant;
import java.time.format.DateTimeParseException;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.function.LongSupplier;

import se.hirt.mcp.tigerteam.TigerTeamModel.AgentPresence;
import se.hirt.mcp.tigerteam.TigerTeamModel.ApprovalExact;
import se.hirt.mcp.tigerteam.TigerTeamModel.ApprovalListing;
import se.hirt.mcp.tigerteam.TigerTeamModel.ApprovalPolicy;
import se.hirt.mcp.tigerteam.TigerTeamModel.ApprovalRecord;
import se.hirt.mcp.tigerteam.TigerTeamModel.ChannelMember;
import se.hirt.mcp.tigerteam.TigerTeamModel.ChannelRole;
import se.hirt.mcp.tigerteam.TigerTeamModel.EventType;
import se.hirt.mcp.tigerteam.TigerTeamModel.OpenApproval;
import se.hirt.mcp.tigerteam.TigerTeamStore.StoreMutation;

/**
 * Requests for permission, and who may decide them. The rows at the Hub are the only source of a
 * decision. No message is ever read as one.
 * <p>
 * A grant belongs to one approval, one session of the requester, one exact action and one Hub
 * epoch, and it works once. A new Hub cannot know whether an older grant was used, so it honours
 * none of them.
 */
final class ApprovalStore {
	static final String REQUESTS = "approval_requests";
	static final String POLICY = "approval_policy";
	static final String EXACT = "approval_policy_exact";

	static final String ACTION = "ACTION", QUESTION = "QUESTION";
	static final String PENDING = "PENDING", ALLOWED = "ALLOWED", DENIED = "DENIED", EXPIRED = "EXPIRED",
			CANCELLED = "CANCELLED";
	static final String COORDINATOR = "COORDINATOR", OPERATOR = "OPERATOR";
	static final String OPERATOR_ONLY = "OPERATOR_ONLY", EXACT_LIST = "EXACT_LIST", COORDINATOR_ANY = "COORDINATOR_ANY";

	static final int MAX_REASON_BYTES = 1024;
	static final int PREVIEW_CHARS = 2048;
	static final int MAX_CLOSED = 1000;
	static final int MAX_EXACT = 200;
	private static final String BASE32 = "abcdefghijklmnopqrstuvwxyz234567";

	private static final String OPEN = "(state='PENDING' OR state='ALLOWED' AND type='ACTION' AND consumed_ms=0)";
	private static final List<String> COLUMNS = List.of("approval_id", "channel", "requester_id",
			"requester_session_hash", "type", "harness", "tool", "cwd", "action", "fingerprint", "reason", "state",
			"tier", "request_seq", "created_ms", "expires_ms", "resolved_by", "resolved_via", "resolved_ms",
			"resolution_reason", "grant_epoch", "grant_expires_ms", "consumed_ms", "consumed_by");

	private final TigerTeamStore store;
	LongSupplier clock = System::currentTimeMillis;

	ApprovalStore(TigerTeamStore store) {
		this.store = store;
	}

	/** The record as others may see it, and the hash of the session that asked. */
	record Row(ApprovalRecord view, String session) {
		boolean action() {
			return ACTION.equals(view.type());
		}

		boolean pending() {
			return PENDING.equals(view.state());
		}

		boolean usable() {
			return action() && ALLOWED.equals(view.state()) && view.consumedAt().isEmpty();
		}
	}

	/**
	 * The grant was good, but an identical call was faster. Only then may a call ask again by
	 * itself.
	 */
	static final class GrantUsedException extends SecurityException {
		GrantUsedException(String message) {
			super(message);
		}
	}

	private interface Change<T> {
		T run(Connection conn, long now, List<StoreMutation> emitted) throws SQLException;
	}

	/**
	 * No foreign keys: an older process that shares the file replaces members and channels without
	 * knowing these tables.
	 */
	static void init(Connection conn) throws SQLException {
		try (Statement st = conn.createStatement()) {
			st.execute("""
					CREATE TABLE IF NOT EXISTS approval_requests (
						approval_id TEXT PRIMARY KEY,
						channel TEXT NOT NULL,
						requester_id TEXT NOT NULL,
						requester_session_hash TEXT NOT NULL,
						type TEXT NOT NULL,
						harness TEXT NOT NULL,
						tool TEXT NOT NULL,
						cwd TEXT NOT NULL,
						action TEXT NOT NULL,
						fingerprint TEXT NOT NULL,
						reason TEXT NOT NULL,
						state TEXT NOT NULL,
						tier TEXT NOT NULL,
						request_seq INTEGER NOT NULL,
						created_ms INTEGER NOT NULL,
						expires_ms INTEGER NOT NULL,
						resolved_by TEXT NOT NULL,
						resolved_via TEXT NOT NULL,
						resolved_ms INTEGER NOT NULL,
						resolution_reason TEXT NOT NULL,
						grant_epoch INTEGER NOT NULL,
						grant_expires_ms INTEGER NOT NULL,
						consumed_ms INTEGER NOT NULL,
						consumed_by TEXT NOT NULL,
						offline_ms INTEGER NOT NULL DEFAULT 0,
						changed_version INTEGER NOT NULL DEFAULT 0
					)
					""");
			st.execute("""
					CREATE TABLE IF NOT EXISTS approval_policy (
						channel TEXT PRIMARY KEY,
						mode TEXT NOT NULL,
						confirmed_epoch INTEGER NOT NULL,
						updated_at TEXT NOT NULL
					)
					""");
			st.execute("""
					CREATE TABLE IF NOT EXISTS approval_policy_exact (
						channel TEXT NOT NULL,
						fingerprint TEXT NOT NULL,
						tool TEXT NOT NULL,
						added_at TEXT NOT NULL,
						PRIMARY KEY (channel, fingerprint)
					)
					""");
		}
	}

	// ── Requests ───────────────────────────────────────────────────────────

	/** Asks a question in free text. The answer is advice, and nothing enforces it. */
	ApprovalRecord ask(
		String rawChannel, String rawAgent, String token, String question, String reason, Integer ttlSeconds) {
		String channel = TigerTeamStore.normalizeChannelName(rawChannel);
		String agent = TigerTeamStore.validateAgentId(rawAgent, false);
		if (question == null || question.isBlank())
			throw new IllegalArgumentException("The question is missing");
		String text = question.trim();
		if (bytes(text) > ApprovalAction.MAX_BYTES)
			throw new IllegalArgumentException("The question is larger than 64 KiB");
		String why = note(reason);
		return change("ask for approval", (conn, now, emitted) -> {
			String session = requireSession(conn, channel, agent, token, false);
			var dup = store.findProcessedRequestInTx(conn, TigerTeamStore.activeRequestId(), "requestApproval");
			if (dup != null) {
				Row before = dup.targetId().startsWith(agent + "|")
						? find(conn, channel, dup.targetId().substring(agent.length() + 1)) : null;
				if (before == null)
					throw new IllegalArgumentException("Request ID already used for another approval");
				return before.view();
			}
			settleDue(conn, now, emitted);
			Row row = create(conn, channel, agent, session, QUESTION, null, text, why, ttlSeconds, now, emitted);
			TigerTeamStore.recordProcessedRequestInTx(conn, "requestApproval", channel,
					agent + "|" + row.view().approvalId(), row.view().requestSeq(), now);
			return row.view();
		});
	}

	/**
	 * Finds what already applies to this exact action of this session: a usable grant, an open
	 * request, or a recent refusal. Otherwise it creates a request. So a retry never asks twice.
	 */
	ApprovalRecord matchOrCreate(String rawChannel, String rawAgent, String token, String actionJson, String reason) {
		String channel = TigerTeamStore.normalizeChannelName(rawChannel);
		String agent = TigerTeamStore.validateAgentId(rawAgent, false);
		ApprovalAction action = ApprovalAction.read(actionJson);
		String why = note(reason);
		return change("request approval", (conn, now, emitted) -> {
			settleDue(conn, now, emitted);
			String session = requireSession(conn, channel, agent, token, true);
			long cooldown = now - 1000L * Math.max(0, store.config.approvalDenyCooldownSeconds());
			Row match = null;
			for (Row row : rows(conn,
					"channel=? AND requester_id=? AND requester_session_hash=? AND fingerprint=? AND type='ACTION'"
							+ " AND (" + OPEN + " OR state='DENIED' AND resolved_ms>?)"
							+ " ORDER BY CASE state WHEN 'ALLOWED' THEN 0 WHEN 'PENDING' THEN 1 ELSE 2 END,"
							+ " request_seq DESC LIMIT 1",
					channel, agent, session, action.fingerprint(), cooldown))
				match = row;
			return (match != null ? match
					: create(conn, channel, agent, session, ACTION, action, action.json(), why, null, now, emitted))
					.view();
		});
	}

	/**
	 * Uses a grant. This is the only way to an "allow" for an action. The same invocation gets the
	 * same answer again, for a reply that was lost. Any other one is refused.
	 */
	ApprovalRecord consume(
		String rawChannel, String rawId, String rawAgent, String token, String fingerprint, String rawInvocation) {
		String channel = TigerTeamStore.normalizeChannelName(rawChannel);
		String approvalId = trimmed(rawId), invocationId = trimmed(rawInvocation);
		String agent = TigerTeamStore.validateAgentId(rawAgent, false);
		if (invocationId.isEmpty())
			throw new IllegalArgumentException("The invocation ID is missing");
		return change("use a grant", (conn, now, emitted) -> {
			settleDue(conn, now, emitted);
			String session = requireSession(conn, channel, agent, token, true);
			Row row = require(conn, channel, approvalId);
			ApprovalRecord view = row.view();
			boolean own = row.action() && view.requesterId().equals(agent)
					&& TigerTeamTlsAndAuth.constantTimeEquals(row.session(), session)
					&& view.fingerprint().equals(fingerprint);
			// The caller's own request has ended. That is an answer, unlike a wrong identity.
			if (own && Set.of(DENIED, EXPIRED, CANCELLED).contains(view.state()))
				throw new IllegalArgumentException("The request " + approvalId + " is " + describe(row)
						+ (view.resolutionReason().isEmpty() ? "" : ": " + view.resolutionReason()));
			boolean bound = own && ALLOWED.equals(view.state()) && view.grantEpoch() == epoch(conn);
			if (bound && view.consumedBy().equals(invocationId))
				return view;
			if (bound && !row.usable())
				throw new GrantUsedException("Another call has used this approval");
			if (!bound)
				throw new SecurityException("This approval does not allow the call: it is " + describe(row)
						+ ", or it belongs to another session, action or Hub");
			if (execute(conn,
					"UPDATE approval_requests SET consumed_ms=?, consumed_by=?, changed_version=?"
							+ " WHERE approval_id=? AND state='ALLOWED' AND consumed_ms=0",
					now, invocationId, nextVersion(conn), view.approvalId()) != 1)
				throw new IllegalStateException("The use of " + approvalId + " could not be recorded");
			Row used = require(conn, channel, approvalId);
			post(conn, used, "COMMENT", agent, "", "Approval used",
					"`" + agent + "` used this approval for one call. It cannot be used again.", List.of(), false,
					Map.of(), now, emitted);
			return used.view();
		});
	}

	// ── Decisions ──────────────────────────────────────────────────────────

	/**
	 * A decision by an agent: the coordinator, or the requester that takes its request back.
	 * {@code hubEpoch} is the Hub that the decision was sent to, see {@link #requireGeneration}.
	 */
	ApprovalRecord resolve(
		String rawChannel, String rawId, String rawActor, String token, String rawDecision, String reason,
		String expectedFingerprint, Long hubEpoch) {
		String channel = TigerTeamStore.normalizeChannelName(rawChannel);
		String approvalId = trimmed(rawId);
		String actor = TigerTeamStore.validateAgentId(rawActor, false);
		String decision = decision(rawDecision, Set.of("ALLOW", "DENY", "ESCALATE", "CANCEL"));
		String why = note(reason);
		return change("decide", (conn, now, emitted) -> {
			ChannelMember member = store.findMember(conn, channel, actor);
			if (member == null)
				throw new SecurityException("Agent '" + actor + "' is not a member of #" + channel);
			TigerTeamStore.requireAgentTokenInTx(conn, channel, actor, token);
			Row earlier = replay(conn, channel, approvalId, actor, decision);
			if (earlier != null)
				return earlier.view();
			requireGeneration(conn, decision, hubEpoch);
			settleDue(conn, now, emitted);
			Row row = require(conn, channel, approvalId);
			boolean own = row.view().requesterId().equals(actor);
			if (decision.equals("CANCEL")) {
				if (!own)
					throw new SecurityException("Only the requester can cancel a request");
				if (!row.pending() && !row.usable())
					throw new IllegalArgumentException("The request is already " + describe(row));
				close(conn, row, CANCELLED, actor, "mcp", why, "", now, emitted);
			} else {
				if (own)
					throw new SecurityException("Nobody can decide their own request. You can only CANCEL it");
				if (member.role() != ChannelRole.COORDINATOR)
					throw new SecurityException("Only the coordinator or the operator can decide");
				requirePending(row);
				if (decision.equals("ESCALATE"))
					escalate(conn, row, actor, why, "", now, emitted);
				else {
					if (decision.equals("ALLOW") && row.action()) {
						if (!coordinatorMayAllow(conn, channel, row.view().fingerprint()))
							throw new SecurityException("The policy of #" + channel
									+ " leaves this decision to the operator." + " You can DENY it, or ESCALATE it");
						requireFingerprint(row, expectedFingerprint);
					}
					decide(conn, row, decision, actor, "mcp", why, false, now, emitted);
				}
			}
			return recorded(conn, channel, approvalId, actor, decision, now);
		});
	}

	/** A decision by the operator. {@code via} says how the console authenticated the request. */
	ApprovalRecord operatorResolve(
		String rawChannel, String rawId, String rawDecision, String reason, String expectedFingerprint,
		boolean addToList, String via, Long hubEpoch) {
		String channel = TigerTeamStore.normalizeChannelName(rawChannel);
		String approvalId = trimmed(rawId);
		String decision = decision(rawDecision, Set.of("ALLOW", "DENY"));
		String why = note(reason);
		return change("decide", (conn, now, emitted) -> operatorResolveInTx(conn, now, emitted, channel, approvalId,
				decision, why, expectedFingerprint, addToList, via, hubEpoch));
	}

	/**
	 * The body of {@link #operatorResolve}, inside the caller's write transaction. A signed
	 * decision (§2.4.2) counts as much as one with the operator token.
	 */
	ApprovalRecord operatorResolveInTx(
		Connection conn, long now, List<StoreMutation> emitted, String channel, String approvalId, String decision,
		String why, String expectedFingerprint, boolean addToList, String via, Long hubEpoch) throws SQLException {
		String actor = TigerTeamModel.OPERATOR_ACTOR;
		Row earlier = replay(conn, channel, approvalId, actor, decision);
		if (earlier != null)
			return earlier.view();
		requireGeneration(conn, decision, hubEpoch);
		settleDue(conn, now, emitted);
		Row row = require(conn, channel, approvalId);
		requirePending(row);
		if (decision.equals("ALLOW") && row.action()) {
			requireFingerprint(row, expectedFingerprint);
			if (store.config.approvalAllowRequiresOperatorToken() && !"console-token".equals(via)
					&& !OperatorAuth.signing())
				throw new SecurityException(
						"This server allows a tool call only with the operator token (TIGERTEAM_OPERATOR_TOKEN)");
			if (addToList)
				addExact(conn, row, now);
		} else if (addToList)
			throw new IllegalArgumentException("Only an allowed tool call can be added to the coordinator's list");
		decide(conn, row, decision, actor, via, why, addToList, now, emitted);
		return recorded(conn, channel, approvalId, actor, decision, now);
	}

	/**
	 * A sender repeats a call whose reply was lost, also at the next Hub. That one may not know
	 * that the first call was carried out and the grant used, so there the same allow would count
	 * twice. Somebody has to look again and decide anew. A refusal can be repeated anywhere.
	 */
	private static void requireGeneration(Connection conn, String decision, Long hubEpoch) throws SQLException {
		if (decision.equals("ALLOW") && (hubEpoch == null || hubEpoch != epoch(conn)))
			throw new IllegalStateException(
					"The Hub has changed, so this decision does not count here. The previous Hub"
							+ " may have carried it out already. Look at the request again before you allow it");
	}

	private void decide(
		Connection conn, Row row, String decision, String actor, String via, String why, boolean addedToList, long now,
		List<StoreMutation> emitted) throws SQLException {
		boolean allow = decision.equals("ALLOW");
		if (allow && row.action())
			update(conn, row.view().approvalId(), "grant_epoch=?, grant_expires_ms=?", epoch(conn),
					now + 1000L * bounded(store.config.approvalGrantSeconds(), 1, 3600));
		settle(conn, row, allow ? ALLOWED : DENIED, actor, via, why, now);
		Row done = require(conn, row.view().channel(), row.view().approvalId());
		String who = actor.equals(TigerTeamModel.OPERATOR_ACTOR) ? "The operator" : "`" + actor + "`";
		String text = who + (allow ? " allowed" : " denied") + " this request.";
		if (allow && row.action())
			text += " The grant works once, for the identical call, until " + done.view().grantExpiresAt()
					+ ". Make the same call again.";
		else if (!allow)
			text += " Do not try the same thing in another way.";
		post(conn, done, "DECISION", actor, "", allow ? "Request allowed" : "Request denied",
				text + quoted("Reason", why), List.of(row.view().requesterId()), true,
				addedToList ? Map.of("addedToCoordinatorList", true) : Map.of(), now, emitted);
	}

	private void escalate(
		Connection conn, Row row, String actor, String why, String by, long now, List<StoreMutation> emitted)
			throws SQLException {
		if (row.view().tier().equals(OPERATOR))
			throw new IllegalArgumentException("The request already waits for the operator");
		update(conn, row.view().approvalId(), "tier=?", OPERATOR);
		post(conn, require(conn, row.view().channel(), row.view().approvalId()), "COMMENT", actor, by,
				"Request passed to the operator", "This request now waits for the operator." + quoted("Reason", why),
				List.of(), false, Map.of(), now, emitted);
	}

	/** Ends a request without a decision. */
	private void close(
		Connection conn, Row row, String state, String actor, String via, String why, String by, long now,
		List<StoreMutation> emitted) throws SQLException {
		settle(conn, row, state, actor, via, why, now);
		String what = state.equals(EXPIRED) ? "expired" : "was cancelled";
		// The record now names who ended it. The event also keeps who had allowed it, and how.
		Map<String, Object> grant = new LinkedHashMap<>();
		if (row.usable()) {
			grant.put("allowedBy", row.view().resolvedBy());
			grant.put("allowedVia", row.view().resolvedVia());
			grant.put("allowedAt", row.view().resolvedAt());
		}
		post(conn, require(conn, row.view().channel(), row.view().approvalId()), "COMMENT", actor, by,
				"Request " + what,
				(row.usable() ? "The unused grant " : "This request ") + what + "." + quoted("Reason", why),
				List.of(row.view().requesterId()), false, grant, now, emitted);
	}

	private void settle(Connection conn, Row row, String state, String actor, String via, String why, long now)
			throws SQLException {
		update(conn, row.view().approvalId(),
				"state=?, resolved_by=?, resolved_via=?, resolved_ms=?, resolution_reason=?", state, actor, via, now,
				why);
	}

	private Row replay(Connection conn, String channel, String approvalId, String actor, String decision)
			throws SQLException {
		var dup = store.findProcessedRequestInTx(conn, TigerTeamStore.activeRequestId(), "resolveApproval");
		if (dup == null)
			return null;
		if (!channel.equals(dup.channel()) || !(actor + "|" + decision + "|" + approvalId).equals(dup.targetId()))
			throw new IllegalArgumentException("Request ID already used for another decision");
		return require(conn, channel, approvalId);
	}

	private ApprovalRecord recorded(
		Connection conn, String channel, String approvalId, String actor, String decision, long now)
			throws SQLException {
		TigerTeamStore.recordProcessedRequestInTx(conn, "resolveApproval", channel,
				actor + "|" + decision + "|" + approvalId, 0, now);
		return require(conn, channel, approvalId).view();
	}

	private static void requirePending(Row row) {
		if (!row.pending())
			throw new IllegalArgumentException("The request is already " + describe(row));
	}

	/** An allow is for the complete action, so the caller has to name what it has read. */
	private static void requireFingerprint(Row row, String expected) {
		if (!row.view().fingerprint().equals(expected == null ? "" : expected.trim()))
			throw new IllegalArgumentException(
					"To allow a tool call, read the full record and pass its fingerprint as expectedFingerprint");
	}

	private static String describe(Row row) {
		return row.view().state() + (row.view().consumedAt().isEmpty() ? "" : " and used");
	}

	// ── Policy ─────────────────────────────────────────────────────────────

	ApprovalPolicy policy(String rawChannel) {
		String channel = TigerTeamStore.normalizeChannelName(rawChannel);
		return read(conn -> {
			store.requireChannelSummary(conn, channel);
			return policy(conn, channel);
		});
	}

	/**
	 * Only for the operator. Setting the same mode again confirms it for the current Hub. Whoever
	 * gives the coordinator rights has to name the revision of the policy they have seen. So
	 * neither an old page, nor a repeated call, nor another Hub brings back what was taken away.
	 * Taking all rights away needs no revision.
	 */
	ApprovalPolicy setPolicy(String rawChannel, String rawMode, List<String> remove, String revision, String via) {
		String channel = TigerTeamStore.normalizeChannelName(rawChannel);
		String mode = rawMode == null ? "" : rawMode.trim().toUpperCase(Locale.ROOT);
		if (!Set.of(OPERATOR_ONLY, EXACT_LIST, COORDINATOR_ANY).contains(mode))
			throw new IllegalArgumentException("mode must be OPERATOR_ONLY, EXACT_LIST or COORDINATOR_ANY");
		return change("set the approval policy",
				(conn, now, emitted) -> setPolicyInTx(conn, now, emitted, channel, mode, remove, revision, via));
	}

	/** The body of {@link #setPolicy}, inside the caller's write transaction. */
	ApprovalPolicy setPolicyInTx(
		Connection conn, long now, List<StoreMutation> emitted, String channel, String mode, List<String> remove,
		String revision, String via) throws SQLException {
		store.requireChannelSummary(conn, channel);
		String target = mode + "|" + (revision == null ? "" : revision.trim());
		var dup = store.findProcessedRequestInTx(conn, TigerTeamStore.activeRequestId(), "setApprovalPolicy");
		if (dup != null) {
			if (!channel.equals(dup.channel()) || !target.equals(dup.targetId()))
				throw new IllegalArgumentException("Request ID already used for another policy change");
			return policy(conn, channel);
		}
		if (!mode.equals(OPERATOR_ONLY)
				&& !policy(conn, channel).revision().equals(revision == null ? "" : revision.trim()))
			throw new IllegalStateException("The approval policy or the Hub has changed since you read the policy."
					+ " Read it again and then confirm the change");
		String at = iso(now);
		execute(conn, "INSERT OR REPLACE INTO approval_policy(channel,mode,confirmed_epoch,updated_at) VALUES(?,?,?,?)",
				channel, mode, epoch(conn), at);
		for (String fingerprint : remove == null ? List.<String> of() : remove)
			execute(conn, "DELETE FROM approval_policy_exact WHERE channel=? AND fingerprint=?", channel, fingerprint);
		String text = switch (mode) {
		case OPERATOR_ONLY -> "Only the operator can allow tool calls. The coordinator can deny them.";
		case EXACT_LIST -> "The coordinator can allow the exact tool calls on the operator's list.";
		default -> "The coordinator can allow any tool call of another agent.";
		};
		Map<String, Object> details = new LinkedHashMap<>();
		details.put("kind", "DECISION");
		details.put("subject", "Approval policy: " + mode);
		details.put("body", text);
		details.put("approvalPolicy", Map.of("mode", mode, "resolvedVia", via, "confirmedEpoch", epoch(conn), "removed",
				remove == null ? List.of() : List.copyOf(remove)));
		var event = store.insertEvent(conn, channel, EventType.MESSAGE_POSTED, TigerTeamModel.OPERATOR_ACTOR, null,
				"operator: [DECISION] Approval policy: " + mode, details, List.of("coordinator"), at);
		store.touchChannel(conn, channel, at);
		emitted.add(new StoreMutation(event, false, null));
		TigerTeamStore.recordProcessedRequestInTx(conn, "setApprovalPolicy", channel, target, event.seq(), now);
		return policy(conn, channel);
	}

	/** What a signed setApprovalPolicy answers again for a copy of it. */
	ApprovalPolicy policyInTx(Connection conn, String channel) throws SQLException {
		return policy(conn, channel);
	}

	/** What a signed resolveApproval answers again for a copy of it. */
	ApprovalRecord recordInTx(Connection conn, String channel, String approvalId) throws SQLException {
		return require(conn, channel, approvalId).view();
	}

	private ApprovalPolicy policy(Connection conn, String channel) throws SQLException {
		for (ApprovalPolicy policy : policies(conn))
			if (policy.channel().equals(channel))
				return policy;
		return policy(channel, OPERATOR_ONLY, 0, "", exact(conn, channel), epoch(conn));
	}

	private static ApprovalPolicy policy(
		String channel, String mode, long confirmed, String updatedAt, List<ApprovalExact> exact, long epoch) {
		boolean suspended = !mode.equals(OPERATOR_ONLY) && confirmed != epoch;
		var seen = new StringBuilder().append(epoch).append('|').append(mode).append('|').append(confirmed).append('|')
				.append(updatedAt);
		for (ApprovalExact entry : exact)
			seen.append('|').append(entry.fingerprint());
		return new ApprovalPolicy(channel, mode, suspended ? OPERATOR_ONLY : mode, suspended, confirmed, updatedAt,
				exact, TigerTeamTlsAndAuth.sha256Hex(seen.toString().getBytes(StandardCharsets.UTF_8)));
	}

	private boolean coordinatorMayAllow(Connection conn, String channel, String fingerprint) throws SQLException {
		ApprovalPolicy policy = policy(conn, channel);
		return switch (policy.effectiveMode()) {
		case COORDINATOR_ANY -> true;
		case EXACT_LIST -> policy.exact().stream().anyMatch(entry -> entry.fingerprint().equals(fingerprint));
		default -> false;
		};
	}

	private void addExact(Connection conn, Row row, long now) throws SQLException {
		String channel = row.view().channel();
		if (exact(conn, channel).size() >= MAX_EXACT)
			throw new IllegalArgumentException("The coordinator's list is full (" + MAX_EXACT + " entries)");
		execute(conn, "INSERT OR IGNORE INTO approval_policy_exact(channel,fingerprint,tool,added_at) VALUES(?,?,?,?)",
				channel, row.view().fingerprint(), row.view().tool(), iso(now));
	}

	private static List<ApprovalExact> exact(Connection conn, String channel) throws SQLException {
		List<ApprovalExact> out = new ArrayList<>();
		try (PreparedStatement ps = prepare(conn,
				"SELECT fingerprint,tool,added_at FROM approval_policy_exact WHERE channel=? ORDER BY fingerprint",
				channel); ResultSet rs = ps.executeQuery()) {
			while (rs.next())
				out.add(new ApprovalExact(rs.getString(1), rs.getString(2), rs.getString(3)));
		}
		return out;
	}

	// ── Reading ────────────────────────────────────────────────────────────

	ApprovalRecord get(String rawChannel, String approvalId) {
		String channel = TigerTeamStore.normalizeChannelName(rawChannel);
		return read(conn -> require(conn, channel, approvalId).view());
	}

	ApprovalListing list(String rawChannel, String rawState, String rawRequester) {
		String channel = TigerTeamStore.normalizeChannelName(rawChannel);
		String state = rawState == null || rawState.isBlank() ? null : rawState.trim().toUpperCase(Locale.ROOT);
		if (state != null && !Set.of(PENDING, ALLOWED, DENIED, EXPIRED, CANCELLED).contains(state))
			throw new IllegalArgumentException("state must be PENDING, ALLOWED, DENIED, EXPIRED or CANCELLED");
		String requester = rawRequester == null || rawRequester.isBlank() ? null
				: TigerTeamStore.validateAgentId(rawRequester, false);
		return read(conn -> {
			store.requireChannelSummary(conn, channel);
			List<ApprovalRecord> out = new ArrayList<>();
			for (Row row : rows(conn, "channel=? AND (? IS NULL OR state=?) AND (? IS NULL OR requester_id=?)"
					+ " ORDER BY request_seq DESC LIMIT 200", channel, state, state, requester, requester))
				out.add(row.view());
			return new ApprovalListing(out, open(conn, channel), true, iso(clock.getAsLong()), "");
		});
	}

	List<OpenApproval> open(Connection conn, String channel) throws SQLException {
		List<OpenApproval> out = new ArrayList<>();
		for (Row row : rows(conn, "channel=? AND state='PENDING' AND expires_ms>? ORDER BY request_seq", channel,
				clock.getAsLong())) {
			var v = row.view();
			out.add(new OpenApproval(v.approvalId(), v.requesterId(), v.type(), v.tool(), v.tier(), v.requestSeq(),
					v.createdAt(), v.expiresAt()));
		}
		return out;
	}

	// ── Time, sessions and Hub changes ─────────────────────────────────────

	/** Called with every sweep of the Hub. Returns the number of changes. */
	int sweep(Connection conn, long now, List<StoreMutation> emitted) throws SQLException {
		int changes = 0;
		for (String table : List.of(REQUESTS, POLICY, EXACT))
			changes += execute(conn, "DELETE FROM " + table + " WHERE channel NOT IN (SELECT name FROM channels)");
		changes += endOrphans(conn, null, now, emitted);
		changes += settleDue(conn, now, emitted);
		changes += execute(conn, "DELETE FROM approval_requests WHERE NOT " + OPEN + " AND resolved_ms<?",
				now - 1000L * Math.max(0, store.config.approvalRetentionSeconds()));
		changes += execute(conn,
				"DELETE FROM approval_requests WHERE approval_id IN (SELECT approval_id"
						+ " FROM approval_requests WHERE NOT " + OPEN + " ORDER BY resolved_ms DESC LIMIT -1 OFFSET ?)",
				MAX_CLOSED);
		return changes;
	}

	/**
	 * Ends requests and grants whose time is over, and grants of an earlier Hub. It also runs in
	 * front of each decision and each use, so nobody profits from a late sweep.
	 */
	private int settleDue(Connection conn, long now, List<StoreMutation> emitted) throws SQLException {
		int changes = 0;
		long epoch = epoch(conn);
		for (Row row : rows(conn, "state='PENDING' AND expires_ms<=?", now)) {
			close(conn, row, EXPIRED, TigerTeamModel.OPERATOR_ACTOR, "system", "nobody decided in time", "system", now,
					emitted);
			changes++;
		}
		for (Row row : rows(conn,
				"type='ACTION' AND state='ALLOWED' AND consumed_ms=0" + " AND (grant_expires_ms<=? OR grant_epoch<>?)",
				now, epoch)) {
			String why = row.view().grantEpoch() == epoch ? "it was not used in time"
					: "another Hub issued it. Ask again";
			close(conn, row, EXPIRED, TigerTeamModel.OPERATOR_ACTOR, "system", why, "system", now, emitted);
			changes++;
		}
		for (Row row : rows(conn, "state='PENDING' AND tier='COORDINATOR' AND created_ms<=?",
				now - 1000L * Math.max(0, store.config.approvalCoordinatorTimeoutSeconds()))) {
			escalate(conn, row, TigerTeamModel.OPERATOR_ACTOR, "the coordinator did not decide in time", "system", now,
					emitted);
			changes++;
		}
		return changes;
	}

	/**
	 * Cancels what belongs to a session that has ended: its agent left, was removed or reset, or
	 * somebody else holds the name now. An agent that is only offline keeps its requests for the
	 * grace period of the locks.
	 */
	int endOrphans(Connection conn, String channel, long now, List<StoreMutation> emitted) throws SQLException {
		int changes = 0;
		long grace = 1000L * Math.max(0, store.config.lockOfflineGraceSeconds());
		for (Row row : rows(conn, OPEN + " AND (? IS NULL OR channel=?)", channel, channel)) {
			var v = row.view();
			ChannelMember member = store.findMember(conn, v.channel(), v.requesterId());
			String why = null;
			if (member == null || !row.session().equals(session(conn, v.channel(), v.requesterId())))
				why = "the session that asked has ended";
			else if (member.presence() == AgentPresence.OFFLINE) {
				long since = offlineSince(conn, v.approvalId());
				if (since == 0)
					execute(conn, "UPDATE approval_requests SET offline_ms=? WHERE approval_id=?", now, v.approvalId());
				if (now - (since == 0 ? now : since) >= grace)
					why = "the agent that asked is offline";
			} else if (offlineSince(conn, v.approvalId()) != 0)
				execute(conn, "UPDATE approval_requests SET offline_ms=0 WHERE approval_id=?", v.approvalId());
			if (why != null) {
				close(conn, row, CANCELLED, TigerTeamModel.OPERATOR_ACTOR, "system", why, "system", now, emitted);
				changes++;
			}
		}
		return changes;
	}

	/**
	 * This store starts to serve as Hub. Its clock may differ from that of the previous one, so no
	 * copied request may wait for longer than its full lifetime from now. {@link #settleDue} ends
	 * the grants of the previous Hub, and the coordinator's rights wait for the operator.
	 */
	void promoted() {
		change("take over approvals", (conn, now, emitted) -> {
			for (Row row : rows(conn, "state='PENDING' AND created_ms>?", now)) {
				long life = millis(row.view().expiresAt()) - millis(row.view().createdAt());
				update(conn, row.view().approvalId(), "created_ms=?, expires_ms=?", now, now + life);
			}
			return settleDue(conn, now, emitted);
		});
	}

	// ── Replication ────────────────────────────────────────────────────────

	/** The rows of one export. {@code ids} names all of them if {@code records} is only a part. */
	record Copy(List<ApprovalRecord> records, Map<String, String> sessions, List<ApprovalPolicy> policies,
			List<String> ids) {
	}

	/** Actions can be large, so a delta carries only the rows changed after {@code since}. */
	static Copy export(Connection conn, Long since) throws SQLException {
		List<ApprovalRecord> records = new ArrayList<>();
		Map<String, String> sessions = new LinkedHashMap<>();
		for (Row row : rows(conn, "changed_version>? ORDER BY approval_id", since == null ? -1L : since)) {
			records.add(row.view());
			sessions.put(row.view().approvalId(), row.session());
		}
		List<String> ids = null;
		if (since != null) {
			ids = new ArrayList<>();
			try (Statement st = conn.createStatement();
					ResultSet rs = st.executeQuery("SELECT approval_id FROM approval_requests ORDER BY approval_id")) {
				while (rs.next())
					ids.add(rs.getString(1));
			}
		}
		return new Copy(records, sessions, policies(conn), ids);
	}

	/**
	 * Mirrors the Hub's rows. A Hub without approvals cannot honour any, so none may stay here.
	 * Returns false if a delta does not lead to the Hub's set of rows.
	 */
	static boolean install(Connection conn, Copy copy) throws SQLException {
		List<ApprovalRecord> records = copy.records() == null ? List.of() : copy.records();
		Map<String, String> sessions = copy.sessions() == null ? Map.of() : copy.sessions();
		List<ApprovalPolicy> policies = copy.policies() == null ? List.of() : copy.policies();
		Copy local = export(conn, null);
		if (copy.ids() == null) {
			if (!local.records().equals(records) || !local.sessions().equals(sessions)) {
				execute(conn, "DELETE FROM approval_requests");
				for (ApprovalRecord record : records)
					insert(conn, record, sessions.getOrDefault(record.approvalId(), ""), 0);
			}
		} else {
			Set<String> keep = new HashSet<>(copy.ids());
			for (ApprovalRecord record : local.records())
				if (!keep.contains(record.approvalId()))
					execute(conn, "DELETE FROM approval_requests WHERE approval_id=?", record.approvalId());
			for (ApprovalRecord record : records)
				insert(conn, record, sessions.getOrDefault(record.approvalId(), ""), 0);
			if (!new HashSet<>(export(conn, 0L).ids()).equals(keep))
				return false;
		}
		// Whether a policy is suspended follows from the epoch, so it is not compared.
		if (!stored(local.policies()).equals(stored(policies))) {
			execute(conn, "DELETE FROM approval_policy");
			execute(conn, "DELETE FROM approval_policy_exact");
			for (ApprovalPolicy p : policies) {
				if (!p.updatedAt().isEmpty())
					execute(conn,
							"INSERT INTO approval_policy(channel,mode,confirmed_epoch,updated_at) VALUES(?,?,?,?)",
							p.channel(), p.mode(), p.confirmedEpoch(), p.updatedAt());
				for (ApprovalExact e : p.exact())
					execute(conn,
							"INSERT INTO approval_policy_exact(channel,fingerprint,tool,added_at) VALUES(?,?,?,?)",
							p.channel(), e.fingerprint(), e.tool(), e.addedAt());
			}
		}
		return true;
	}

	private static List<List<Object>> stored(List<ApprovalPolicy> policies) {
		return policies.stream()
				.map(p -> List.<Object> of(p.channel(), p.mode(), p.confirmedEpoch(), p.updatedAt(), p.exact()))
				.toList();
	}

	private static List<ApprovalPolicy> policies(Connection conn) throws SQLException {
		long epoch = epoch(conn);
		List<ApprovalPolicy> out = new ArrayList<>();
		// A list can exist before the operator has ever set a mode.
		try (Statement st = conn.createStatement();
				ResultSet rs = st.executeQuery(
						"""
								SELECT n.channel, COALESCE(p.mode,'OPERATOR_ONLY'), COALESCE(p.confirmed_epoch,0), COALESCE(p.updated_at,'')
								FROM (SELECT channel FROM approval_policy UNION SELECT channel FROM approval_policy_exact) n
								LEFT JOIN approval_policy p ON p.channel=n.channel ORDER BY n.channel
								""")) {
			while (rs.next())
				out.add(policy(rs.getString(1), rs.getString(2), rs.getLong(3), rs.getString(4),
						exact(conn, rs.getString(1)), epoch));
		}
		return out;
	}

	// ── Rows and events ────────────────────────────────────────────────────

	private Row create(
		Connection conn, String channel, String agent, String session, String type, ApprovalAction action, String text,
		String why, Integer ttlSeconds, long now, List<StoreMutation> emitted) throws SQLException {
		int open = rows(conn, "channel=? AND requester_id=? AND state='PENDING'", channel, agent).size();
		if (open >= store.config.approvalMaxOpen())
			throw new IllegalArgumentException("You already have " + open + " open requests in #" + channel
					+ ". Wait for a decision, or cancel one");
		var summary = store.requireChannelSummary(conn, channel);
		String coordinator = summary.coordinatorId();
		ChannelMember seat = coordinator == null || coordinator.isBlank() ? null
				: store.findMember(conn, channel, coordinator);
		boolean toCoordinator = seat != null && seat.presence() != AgentPresence.OFFLINE && !coordinator.equals(agent)
				&& (action == null || coordinatorMayAllow(conn, channel, action.fingerprint()));
		long life = bounded(ttlSeconds != null ? ttlSeconds : store.config.approvalPendingSeconds(), 10, 86400);
		// Not in a static field: a native image would keep the seed of its build.
		var random = new SecureRandom();
		StringBuilder id = new StringBuilder("ap_");
		for (int i = 0; i < 26; i++)
			id.append(BASE32.charAt(random.nextInt(32)));
		var draft = new ApprovalRecord(id.toString(), channel, agent, type, action == null ? "" : action.harness(),
				action == null ? "" : action.tool(), action == null ? "" : action.cwd(), text,
				action == null ? "" : action.fingerprint(), why, PENDING, toCoordinator ? COORDINATOR : OPERATOR, 0,
				iso(now), iso(now + life * 1000), "", "", "", "", 0, "", "", "");
		StringBuilder body = new StringBuilder();
		if (action == null)
			body.append("`").append(agent).append("` asks for permission. Nothing enforces the answer.\n\n")
					.append(fenced(text));
		else
			body.append("`").append(agent).append("` asks to run one tool call.\n\n- Harness: ")
					.append(inline(action.harness())).append("\n- Tool: ").append(inline(action.tool()))
					.append("\n- Directory: ").append(inline(action.cwd())).append("\n\n").append(fenced(text));
		body.append(quoted("The requester's own reason", why)).append("\n\nDecides: ")
				.append(toCoordinator ? "coordinator or operator" : "operator").append(". ID: `").append(id)
				.append("`");
		var event = event(conn, draft, "PERMISSION_REQUEST", agent, "",
				action == null ? "Question: " + firstLine(text) : "Tool call: " + firstLine(action.tool()),
				body.toString(), toCoordinator ? List.of("coordinator") : List.of(), 0, false, Map.of(), now, emitted);
		insert(conn,
				new ApprovalRecord(draft.approvalId(), channel, agent, type, draft.harness(), draft.tool(), draft.cwd(),
						text, draft.fingerprint(), why, PENDING, draft.tier(), event.seq(), draft.createdAt(),
						draft.expiresAt(), "", "", "", "", 0, "", "", ""),
				session, nextVersion(conn));
		return require(conn, channel, draft.approvalId());
	}

	private void post(
		Connection conn, Row row, String kind, String actor, String by, String subject, String body,
		List<String> mentions, boolean broadcast, Map<String, Object> audit, long now, List<StoreMutation> emitted)
			throws SQLException {
		event(conn, row.view(), kind, actor, by, subject, body, mentions, row.view().requestSeq(), broadcast, audit,
				now, emitted);
	}

	private TigerTeamModel.ChannelEvent event(
		Connection conn, ApprovalRecord v, String kind, String actor, String by, String subject, String body,
		List<String> mentions, long thread, boolean broadcast, Map<String, Object> audit, long now,
		List<StoreMutation> emitted) throws SQLException {
		Map<String, Object> approval = new LinkedHashMap<>();
		approval.put("approvalId", v.approvalId());
		approval.put("requesterId", v.requesterId());
		approval.put("type", v.type());
		approval.put("state", v.state());
		approval.put("tier", v.tier());
		approval.put("tool", v.tool());
		approval.put("fingerprint", v.fingerprint());
		approval.put("expiresAt", v.expiresAt());
		if (!by.isEmpty())
			approval.put("by", by);
		// Records are deleted after a while and change their state. The events stay as they are.
		if (!v.resolvedVia().isEmpty()) {
			approval.put("resolvedBy", v.resolvedBy());
			approval.put("resolvedVia", v.resolvedVia());
			// What a signed decision is compared with (OperatorEventMatcher): the reason as given.
			if (!v.resolutionReason().isEmpty())
				approval.put("reason", v.resolutionReason());
		}
		if (v.grantEpoch() > 0) {
			approval.put("grantEpoch", v.grantEpoch());
			approval.put("grantExpiresAt", v.grantExpiresAt());
		}
		if (!v.consumedBy().isEmpty()) {
			approval.put("consumedBy", v.consumedBy());
			approval.put("consumedAt", v.consumedAt());
		}
		approval.putAll(audit);
		Map<String, Object> details = new LinkedHashMap<>();
		details.put("kind", kind);
		details.put("subject", subject);
		details.put("body", body);
		if (thread > 0) {
			details.put("threadSeq", thread);
			if (broadcast)
				details.put("broadcast", true);
		}
		details.put("approval", approval);
		String at = iso(now);
		var event = store.insertEvent(conn, v.channel(), EventType.MESSAGE_POSTED, actor, null,
				actor + ": [" + kind + "] " + subject, details, mentions, at, by.equals("system"));
		store.touchChannel(conn, v.channel(), at);
		emitted.add(new StoreMutation(event, false, null));
		return event;
	}

	/** Whether the server wrote this reply by itself. It is stored under the operator's name. */
	static boolean bySystem(TigerTeamModel.ChannelEvent event) {
		return event.details() != null && event.details().get("approval") instanceof Map<?, ?> approval
				&& "system".equals(approval.get("by"));
	}

	/**
	 * The hash of the current session of the agent, after the caller has proved that it is its own.
	 */
	private String requireSession(Connection conn, String channel, String agent, String token, boolean registered)
			throws SQLException {
		if (store.findMember(conn, channel, agent) == null)
			throw new SecurityException("Agent '" + agent + "' must join #" + channel + " first");
		TigerTeamStore.requireAgentTokenInTx(conn, channel, agent, token);
		String session = session(conn, channel, agent);
		if (registered && session.isEmpty())
			throw new SecurityException("Agent '" + agent + "' has no registered session in #" + channel
					+ ", so a grant could not be bound to it. Join again");
		return session;
	}

	private static String session(Connection conn, String channel, String agent) throws SQLException {
		return Objects.toString(TigerTeamStore.findMemberSessionTokenHash(conn, channel, agent), "");
	}

	/** The epoch of the Hub that these rows belong to. */
	static long epoch(Connection conn) throws SQLException {
		return number(conn, "SELECT MAX(local_hub_epoch,last_imported_epoch) FROM cluster_meta WHERE id=1");
	}

	/** The version that the running transaction gets when it commits. */
	private static long nextVersion(Connection conn) throws SQLException {
		return number(conn, "SELECT state_version+1 FROM cluster_meta WHERE id=1");
	}

	private static long offlineSince(Connection conn, String approvalId) throws SQLException {
		return number(conn, "SELECT offline_ms FROM approval_requests WHERE approval_id=?", approvalId);
	}

	private static Row require(Connection conn, String channel, String approvalId) throws SQLException {
		Row row = find(conn, channel, approvalId);
		if (row == null)
			throw new IllegalArgumentException("#" + channel + " has no approval '" + approvalId + "'");
		return row;
	}

	private static Row find(Connection conn, String channel, String approvalId) throws SQLException {
		var found = rows(conn, "channel=? AND approval_id=?", channel, trimmed(approvalId));
		return found.isEmpty() ? null : found.getFirst();
	}

	private static List<Row> rows(Connection conn, String where, Object ... values) throws SQLException {
		List<Row> out = new ArrayList<>();
		try (PreparedStatement ps = prepare(conn,
				"SELECT " + String.join(",", COLUMNS) + " FROM approval_requests WHERE " + where, values);
				ResultSet rs = ps.executeQuery()) {
			while (rs.next())
				out.add(new Row(new ApprovalRecord(rs.getString("approval_id"), rs.getString("channel"),
						rs.getString("requester_id"), rs.getString("type"), rs.getString("harness"),
						rs.getString("tool"), rs.getString("cwd"), rs.getString("action"), rs.getString("fingerprint"),
						rs.getString("reason"), rs.getString("state"), rs.getString("tier"), rs.getLong("request_seq"),
						iso(rs.getLong("created_ms")), iso(rs.getLong("expires_ms")), rs.getString("resolved_by"),
						rs.getString("resolved_via"), iso(rs.getLong("resolved_ms")), rs.getString("resolution_reason"),
						rs.getLong("grant_epoch"), iso(rs.getLong("grant_expires_ms")), iso(rs.getLong("consumed_ms")),
						rs.getString("consumed_by")), rs.getString("requester_session_hash")));
		}
		return out;
	}

	private static void insert(Connection conn, ApprovalRecord r, String session, long version) throws SQLException {
		execute(conn,
				"INSERT OR REPLACE INTO approval_requests(" + String.join(",", COLUMNS) + ",changed_version) VALUES("
						+ "?,".repeat(COLUMNS.size()) + "?)",
				r.approvalId(), r.channel(), r.requesterId(), session, r.type(), r.harness(), r.tool(), r.cwd(),
				r.action(), r.fingerprint(), r.reason(), r.state(), r.tier(), r.requestSeq(), millis(r.createdAt()),
				millis(r.expiresAt()), r.resolvedBy(), r.resolvedVia(), millis(r.resolvedAt()), r.resolutionReason(),
				r.grantEpoch(), millis(r.grantExpiresAt()), millis(r.consumedAt()), r.consumedBy(), version);
	}

	private static void update(Connection conn, String approvalId, String set, Object ... values) throws SQLException {
		Object[] all = java.util.Arrays.copyOf(values, values.length + 2);
		all[values.length] = nextVersion(conn);
		all[values.length + 1] = approvalId;
		if (execute(conn, "UPDATE approval_requests SET " + set + ", changed_version=? WHERE approval_id=?", all) != 1)
			throw new IllegalStateException("The change of " + approvalId + " could not be recorded");
	}

	private static String trimmed(String id) {
		return id == null ? "" : id.trim();
	}

	private <T> T change(String what, Change<T> change) {
		List<StoreMutation> emitted = new ArrayList<>();
		T result;
		synchronized (store.writeLock) {
			try (var tx = store.beginWrite()) {
				result = change.run(tx.connection, clock.getAsLong(), emitted);
				tx.commitHubChange();
			} catch (SQLException e) {
				throw new IllegalStateException("Failed to " + what + ": " + e.getMessage(), e);
			}
		}
		store.fireMutations(emitted);
		return result;
	}

	private interface Query<T> {
		T run(Connection conn) throws SQLException;
	}

	private <T> T read(Query<T> query) {
		try (Connection conn = store.openConnection()) {
			return query.run(conn);
		} catch (SQLException e) {
			throw new IllegalStateException("Failed to read approvals", e);
		}
	}

	private static PreparedStatement prepare(Connection conn, String sql, Object ... values) throws SQLException {
		PreparedStatement ps = conn.prepareStatement(sql);
		for (int i = 0; i < values.length; i++)
			ps.setObject(i + 1, values[i]);
		return ps;
	}

	private static int execute(Connection conn, String sql, Object ... values) throws SQLException {
		try (PreparedStatement ps = prepare(conn, sql, values)) {
			return ps.executeUpdate();
		}
	}

	private static long number(Connection conn, String sql, Object ... values) throws SQLException {
		try (PreparedStatement ps = prepare(conn, sql, values); ResultSet rs = ps.executeQuery()) {
			return rs.next() ? rs.getLong(1) : 0;
		}
	}

	// ── Text ───────────────────────────────────────────────────────────────

	private static String decision(String raw, Set<String> known) {
		String decision = raw == null ? "" : raw.trim().toUpperCase(Locale.ROOT);
		if (!known.contains(decision))
			throw new IllegalArgumentException("decision must be one of " + known.stream().sorted().toList());
		return decision;
	}

	private static String note(String raw) {
		String note = raw == null ? "" : raw.trim();
		if (bytes(note) > MAX_REASON_BYTES)
			throw new IllegalArgumentException("The reason is limited to 1 KiB");
		return note;
	}

	private static int bytes(String text) {
		return text.getBytes(StandardCharsets.UTF_8).length;
	}

	private static long bounded(long value, long min, long max) {
		return Math.max(min, Math.min(max, value));
	}

	private static String iso(long millis) {
		return millis == 0 ? "" : Instant.ofEpochMilli(millis).toString();
	}

	private static long millis(String iso) {
		try {
			return iso == null || iso.isEmpty() ? 0 : Instant.parse(iso).toEpochMilli();
		} catch (DateTimeParseException e) {
			return 0;
		}
	}

	private static String firstLine(String text) {
		String line = text.strip().lines().findFirst().orElse("");
		return line.length() > 110 ? line.substring(0, 109) + "…" : line;
	}

	private static String inline(String text) {
		return "`" + text.replaceAll("[`\\p{Cntrl}]", "?") + "`";
	}

	private static String quoted(String label, String text) {
		return text.isEmpty() ? "" : "\n\n" + label + ":\n\n" + fenced(text);
	}

	/** A block that its content cannot close. A long text is cut, and the block says so. */
	private static String fenced(String text) {
		String shown = text;
		if (shown.length() > PREVIEW_CHARS) {
			int end = Character.isHighSurrogate(shown.charAt(PREVIEW_CHARS - 1)) ? PREVIEW_CHARS - 1 : PREVIEW_CHARS;
			shown = shown.substring(0, end);
		}
		int run = 0, longest = 2;
		for (int i = 0; i < shown.length(); i++) {
			run = shown.charAt(i) == '`' ? run + 1 : 0;
			longest = Math.max(longest, run);
		}
		String fence = "`".repeat(longest + 1);
		String rest = shown.length() == text.length() ? "" : "\n\n**" + (text.length() - shown.length())
				+ " more characters are not shown.** Read the full record.";
		return fence + "text\n" + shown + "\n" + fence + rest;
	}
}
