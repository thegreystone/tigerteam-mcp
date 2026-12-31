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

import se.hirt.mcp.tigerteam.TigerTeamModel.ChannelEvent;
import se.hirt.mcp.tigerteam.TigerTeamModel.EventType;
import tools.jackson.databind.JsonNode;

import java.nio.ByteBuffer;
import java.nio.CharBuffer;
import java.nio.charset.CharacterCodingException;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.time.DateTimeException;
import java.time.Instant;
import java.util.HexFormat;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Objects;
import java.util.Set;

/**
 * Compares an event with the claims that the operator signed for it, and writes the texts of the
 * server again from these claims. Whoever calls this has checked the signature, the key, its level
 * and the {@code clusterId} before. The app has the same rules in Swift, and both run the cases in
 * {@code operator-event-match-vectors.json}.
 */
final class OperatorEventMatcher {
	static final String VERIFIED = "verified", UNSIGNED = "unsigned", CARRIED = "carried",
			CONTENT_MISMATCH = "content_mismatch";
	static final String PROOF = "operatorProof";
	static final long MAX_TIME_DIFFERENCE_MS = 600_000;

	/** The values of {@code details.action} that each action can cause. An update names its own. */
	static final Map<String, Set<String>> TASK_ACTIONS = Map.of("task.create", Set.of("CREATED"), "task.update",
			Set.of("APPROVE", "REJECT", "CANCEL", "REOPEN", "EDIT"), "task.transfer", Set.of("TRANSFERRED"),
			"task.reorder", Set.of("REORDERED"), "task.useHub", Set.of("USE_HUB_TASKS"));

	/** These appear in every channel, and so their claims name none. */
	static final Map<String, String> CLUSTER_ACTIONS = Map.of("enrollRoot", "OPERATOR_ENROLLED", "pairDevice",
			"OPERATOR_DEVICE_PAIRED", "revokeDevice", "OPERATOR_DEVICE_REVOKED", "setOperatorName",
			"OPERATOR_NAME_UPDATED", "resetOperator", "OPERATOR_RESET");

	private static final Set<String> STORED_METHODS = Set.of("loopback", "token", "carried", "none");
	/** Readers show an event with one of these as more than a message. */
	private static final Set<String> SPECIAL = Set.of("approval", "approvalPolicy", "taskId", "operator", "eventType");
	private static final int LINE_LENGTH = 110;

	/**
	 * The result of the checks that come before the comparison. With a {@code failure}, only that
	 * counts. {@code alias} is the one in the name row that the claims refer to.
	 */
	record Proof(String failure, JsonNode claims, String method, String level, String name, String alias,
			String device) {
		static Proof failed(String reason) {
			return new Proof(Objects.requireNonNull(reason), null, null, null, null, null, null);
		}
	}

	private OperatorEventMatcher() {
	}

	// ── Comparison ─────────────────────────────────────────────────────────

	/** {@link #VERIFIED}, {@link #CARRIED} or {@link #CONTENT_MISMATCH}. */
	static String check(ChannelEvent event, JsonNode claims, String alias) {
		if (CarriedItems.carried(event))
			return CARRIED;
		return claims != null && claims.isObject() && TigerTeamModel.OPERATOR_ACTOR.equals(event.actorId())
				&& !Boolean.TRUE.equals(event.housekeeping()) && event.type() != null && event.details() != null
				&& timely(event, claims) && inChannel(event, claims) && matches(event, claims, alias) ? VERIFIED
						: CONTENT_MISMATCH;
	}

	private static boolean timely(ChannelEvent event, JsonNode claims) {
		Long signed = number(claims, "ts");
		if (signed == null || event.createdAt() == null)
			return false;
		try {
			long created = Instant.parse(event.createdAt()).toEpochMilli();
			return Math.absExact(Math.subtractExact(created, signed)) <= MAX_TIME_DIFFERENCE_MS;
		} catch (DateTimeException | ArithmeticException e) {
			return false;
		}
	}

	private static boolean inChannel(ChannelEvent event, JsonNode claims) {
		String channel = text(claims, "channel");
		return CLUSTER_ACTIONS.containsKey(action(claims)) ? "".equals(channel) : named(channel, event.channel());
	}

	private static boolean matches(ChannelEvent event, JsonNode claims, String alias) {
		String action = action(claims);
		var details = event.details();
		return switch (action) {
		case "postMessage" ->
			message(event, text(claims, "kind")) && plain(details, "") && postMessage(event, claims, alias);
		case "writeDocument" ->
			(event.type() == EventType.DOCUMENT_CREATED || event.type() == EventType.DOCUMENT_UPDATED)
					&& document(event, text(claims, "docName"), text(claims, "contentSha256"))
					&& same(claims, "summary", details, "summary");
		case "createChannel" -> switch (event.type()) {
		case CHANNEL_CREATED ->
			named(event.channel(), event.targetId()) && same(claims, "description", details, "description");
		case DOCUMENT_CREATED -> document(event, TigerTeamModel.PLAN_DOC, text(claims, "initialPlanSha256"));
		default -> false;
		};
		case "setCoordinator" -> event.type() == EventType.COORDINATOR_CHANGED && target(event, claims)
				&& named(text(claims, "agentId"), details.get("newCoordinator"))
				&& same(claims, "reason", details, "reason");
		case "removeMember" -> event.type() == EventType.MEMBER_LEFT && target(event, claims)
				&& same(claims, "expectedAgentGuid", details, "agentGuid") && same(claims, "reason", details, "reason");
		case "resetSession" -> identityEnded(event, claims, "reset") || event.type() == EventType.MEMBER_STATUS_UPDATED
				&& target(event, claims) && Boolean.TRUE.equals(details.get("sessionTokenReset"))
				&& same(claims, "reason", details, "reason");
		case "releaseName" ->
			identityEnded(event, claims, "released") || event.type() == EventType.MEMBER_STATUS_UPDATED
					&& target(event, claims) && Boolean.TRUE.equals(details.get("reservationReleased"))
					&& same(claims, "expectedAgentGuid", details, "previousAgentGuid")
					&& same(claims, "reason", details, "reason");
		case "forceReleaseLock" ->
			event.type() == EventType.LOCK_RELEASED && named(text(claims, "lockKey"), event.targetId())
					&& named(text(claims, "lockKey"), details.get("lockKey"))
					&& Boolean.TRUE.equals(details.get("forced")) && same(claims, "reason", details, "forceReason");
		case "resolveApproval" -> message(event, "DECISION") && plain(details, "approval")
				&& details.get("approval") instanceof Map<?, ?> approval && resolveApproval(approval, claims);
		case "setApprovalPolicy" -> message(event, "DECISION") && plain(details, "approvalPolicy")
				&& details.get("approvalPolicy") instanceof Map<?, ?> policy && policyText(text(claims, "mode")) != null
				&& same(claims, "mode", policy, "mode") && policy.get("removed") instanceof List<?> removed
				&& removed.equals(texts(claims, "remove"));
		default -> action.startsWith("task.") ? message(event, "TASK") && task(event, claims, action)
				: CLUSTER_ACTIONS.containsKey(action) && message(event, "OPERATOR")
						&& plain(details, "operator", "eventType")
						&& CLUSTER_ACTIONS.get(action).equals(details.get("eventType"))
						&& details.get("operator") instanceof Map<?, ?> stored && cluster(stored, claims, action);
		};
	}

	private static boolean postMessage(ChannelEvent event, JsonNode claims, String alias) {
		var details = event.details();
		if (!(details.get("body") instanceof String body) || !named(text(claims, "bodySha256"), sha256(body))
				|| !same(claims, "subject", details, "subject"))
			return false;
		// A direct reply to the first message of a thread has only threadSeq.
		Object parent = details.get("replyToSeq") != null ? details.get("replyToSeq") : details.get("threadSeq");
		Long replyTo = number(claims, "replyToSeq");
		return replyTo != null && replyTo.equals(parent == null ? Long.valueOf(0) : number(parent))
				&& (parent == null || number(details.get("threadSeq")) != null) && flag(claims, "broadcast", details)
				&& mentioned(texts(claims, "mentions"), event.mentions(), alias);
	}

	/** The event can have more mentions, which the server found in the text or added. */
	private static boolean mentioned(List<String> signed, List<String> stored, String alias) {
		if (signed == null)
			return false;
		var present = stored == null ? List.<String> of()
				: stored.stream().filter(Objects::nonNull).map(OperatorEventMatcher::lower).toList();
		return signed.stream().map(m -> lower(m.startsWith("@") ? m.substring(1) : m))
				// In a channel with a member of that name, the alias means the member.
				.allMatch(m -> present.contains(m) || !m.isEmpty() && alias != null && m.equals(lower(alias))
						&& present.contains(TigerTeamModel.OPERATOR_ACTOR));
	}

	private static boolean document(ChannelEvent event, String name, String sha256) {
		return named(name, event.targetId()) && named(name, event.details().get("document"))
				&& named(sha256, event.details().get("sha256"));
	}

	private static boolean target(ChannelEvent event, JsonNode claims) {
		return named(text(claims, "agentId"), event.targetId());
	}

	/** One event for each document that the agent had its own access to. */
	private static boolean identityEnded(ChannelEvent event, JsonNode claims, String cause) {
		return event.type() == EventType.PERMISSIONS_UPDATED && cause.equals(event.details().get("cause"))
				&& named(text(claims, "agentId"), event.details().get("identityEnded"));
	}

	private static boolean resolveApproval(Map<?, ?> approval, JsonNode claims) {
		String decision = text(claims, "decision");
		boolean allow = "ALLOW".equals(decision);
		if (!allow && !"DENY".equals(decision) || !named(text(claims, "approvalId"), approval.get("approvalId"))
				|| !same(claims, "expectedFingerprint", approval, "fingerprint")
				|| !(allow ? ApprovalStore.ALLOWED : ApprovalStore.DENIED).equals(approval.get("state"))
				|| !same(claims, "reason", approval, "reason")
				|| !same(claims, "addToCoordinatorList", approval, "addedToCoordinatorList", false))
			return false;
		// Only the grant for a tool call has an epoch, not the answer to a question.
		Long epoch = number(claims, "hubEpoch");
		return !allow && approval.get("grantEpoch") == null || allow && epoch != null
				&& (approval.get("grantEpoch") == null || epoch.equals(number(approval.get("grantEpoch"))));
	}

	private static boolean task(ChannelEvent event, JsonNode claims, String action) {
		var details = event.details();
		if (!TASK_ACTIONS.containsKey(action) || !plain(details, "taskId", "eventType")
				|| !"TASK_UPDATED".equals(details.get("eventType")) || !(details.get("action") instanceof String done)
				|| !TASK_ACTIONS.get(action).contains(done) || !(details.get("taskId") instanceof String id)
				|| !id.equals(Objects.requireNonNullElse(event.targetId(), "")))
			return false;
		return switch (action) {
		// The client cannot know the ID of a new task.
		case "task.create" -> !id.isEmpty() && text(claims, "name") != null;
		case "task.update" -> done.equals(text(claims, "operation")) && named(text(claims, "taskId"), id)
				&& text(claims, "reason") != null;
		case "task.transfer" ->
			named(text(claims, "taskId"), id) && text(claims, "assignee") != null && text(claims, "reason") != null;
		case "task.reorder" -> {
			var wanted = texts(claims, "wanted");
			yield wanted != null && id.equals(wanted.isEmpty() ? "" : wanted.getFirst());
		}
		default -> id.isEmpty();
		};
	}

	private static boolean cluster(Map<?, ?> stored, JsonNode claims, String action) {
		return switch (action) {
		case "enrollRoot" ->
			named(text(claims, "deviceId"), stored.get("deviceId")) && same(claims, "deviceName", stored, "deviceName")
					&& named(text(claims.path("key"), "keyId"), stored.get("keyId"))
					&& sameNumber(claims, "rootGeneration", stored)
					&& same(claims, "previousRootKeyId", stored, "previousRootKeyId");
		case "pairDevice" -> named(text(claims, "deviceId"), stored.get("deviceId"))
				&& same(claims, "deviceName", stored, "deviceName") && keys(claims.path("keys"), stored.get("keys"));
		case "revokeDevice" ->
			named(text(claims, "deviceId"), stored.get("deviceId")) && same(claims, "reason", stored, "reason");
		case "setOperatorName" -> sameNumber(claims, "gen", stored) && same(claims, "name", stored, "name")
				&& same(claims, "alias", stored, "alias");
		default -> sameNumber(claims, "generation", stored)
				&& named(text(claims, "nextRootKeyId"), stored.get("nextRootKeyId"))
				&& same(claims, "reason", stored, "reason");
		};
	}

	private static boolean keys(JsonNode signed, Object stored) {
		if (!signed.isArray() || signed.isEmpty() || !(stored instanceof List<?> list) || list.size() != signed.size())
			return false;
		for (int i = 0; i < list.size(); i++)
			if (!(list.get(i) instanceof Map<?, ?> key) || !named(text(signed.get(i), "keyId"), key.get("keyId"))
					|| !named(text(signed.get(i), "level"), key.get("level")))
				return false;
		return true;
	}

	private static boolean message(ChannelEvent event, String kind) {
		return event.type() == EventType.MESSAGE_POSTED && named(kind, event.details().get("kind"));
	}

	/** Nothing but the allowed parts makes this event look like one of another action. */
	private static boolean plain(Map<String, Object> details, String ... allowed) {
		return SPECIAL.stream().noneMatch(key -> details.containsKey(key) && !List.of(allowed).contains(key));
	}

	// ── Values. A claim that is missing or has another type never matches. ─

	private static String action(JsonNode claims) {
		return Objects.requireNonNullElse(text(claims, "action"), "");
	}

	private static String text(JsonNode claims, String name) {
		JsonNode value = claims.get(name);
		return value != null && value.isString() ? value.stringValue() : null;
	}

	private static List<String> texts(JsonNode claims, String name) {
		JsonNode value = claims.get(name);
		if (value == null || !value.isArray() || !value.valueStream().allMatch(JsonNode::isString))
			return null;
		return value.valueStream().map(JsonNode::stringValue).toList();
	}

	private static Long number(JsonNode claims, String name) {
		JsonNode value = claims.get(name);
		return value != null && value.isIntegralNumber() && value.canConvertToLong() ? value.longValue() : null;
	}

	private static Long number(Object value) {
		return value instanceof Long || value instanceof Integer ? ((Number) value).longValue() : null;
	}

	private static boolean named(String signed, Object stored) {
		return signed != null && !signed.isEmpty() && signed.equals(stored);
	}

	/** A text that the event does not have counts as empty. */
	private static boolean same(JsonNode claims, String name, Map<?, ?> stored, String storedName) {
		String signed = text(claims, name);
		Object value = stored.get(storedName);
		return signed != null && signed.equals(value == null ? "" : value);
	}

	private static boolean sameNumber(JsonNode claims, String name, Map<?, ?> stored) {
		Long signed = number(claims, name);
		return signed != null && signed.equals(number(stored.get(name)));
	}

	private static boolean flag(JsonNode claims, String name, Map<?, ?> stored) {
		return same(claims, name, stored, name, false);
	}

	private static boolean same(JsonNode claims, String name, Map<?, ?> stored, String storedName, boolean missing) {
		JsonNode signed = claims.get(name);
		Object value = stored.get(storedName);
		return signed != null && signed.isBoolean()
				&& Boolean.valueOf(signed.booleanValue()).equals(value == null ? missing : value);
	}

	private static String lower(String text) {
		return text.toLowerCase(Locale.ROOT);
	}

	/** Null for a text that has no UTF-8 form. It would otherwise get the hash of another text. */
	private static String sha256(String text) {
		try {
			ByteBuffer utf8 = StandardCharsets.UTF_8.newEncoder().encode(CharBuffer.wrap(text));
			MessageDigest digest = MessageDigest.getInstance("SHA-256");
			digest.update(utf8);
			return HexFormat.of().formatHex(digest.digest());
		} catch (CharacterCodingException e) {
			return null;
		} catch (NoSuchAlgorithmException e) {
			throw new IllegalStateException(e);
		}
	}

	// ── Texts of the server ────────────────────────────────────────────────

	/** Only for an event that {@link #check} found to be verified. */
	static ChannelEvent rebuild(ChannelEvent event, JsonNode claims) {
		String action = action(claims);
		String agent = text(claims, "agentId"), where = " in #" + event.channel();
		var details = new LinkedHashMap<>(event.details());
		String reason = text(claims, "reason") == null || line(text(claims, "reason")).isEmpty() ? ""
				: " (" + line(text(claims, "reason")) + ")";
		String summary = switch (action) {
		case "postMessage" -> "operator: [" + text(claims, "kind") + "] "
				+ line(text(claims, "subject").isBlank() ? (String) details.get("body") : text(claims, "subject"));
		case "writeDocument" -> "operator wrote " + text(claims, "docName") + ": " + line(text(claims, "summary"));
		case "createChannel" -> event.type() == EventType.CHANNEL_CREATED ? "operator created #" + event.channel()
				: "operator created " + TigerTeamModel.PLAN_DOC + where;
		case "setCoordinator" -> "operator made " + agent + " the coordinator" + where + reason;
		case "removeMember" -> "operator removed " + agent + " from #" + event.channel() + reason;
		case "resetSession", "releaseName" ->
			event.type() == EventType.PERMISSIONS_UPDATED ? "operator ended the document access of " + agent + where
					: (action.equals("resetSession") ? "operator reset the session of " : "operator released the name ")
							+ agent + where + reason;
		case "forceReleaseLock" -> {
			String text = "operator released the lock '" + text(claims, "lockKey") + "'" + where + " by force" + reason;
			details.put("subject", "Lock released: " + text(claims, "lockKey"));
			details.put("body", text);
			yield text;
		}
		case "resolveApproval" -> {
			boolean allow = "ALLOW".equals(text(claims, "decision"));
			String why = text(claims, "reason");
			details.put("subject", allow ? "Request allowed" : "Request denied");
			details.put("body", "The operator " + (allow ? "allowed" : "denied") + " this request."
					+ (why.isEmpty() ? "" : "\n\nReason: " + why));
			yield "operator: [DECISION] " + details.get("subject");
		}
		case "setApprovalPolicy" -> {
			details.put("subject", "Approval policy: " + text(claims, "mode"));
			details.put("body", policyText(text(claims, "mode")));
			yield "operator: [DECISION] " + details.get("subject");
		}
		default -> {
			String text = action.startsWith("task.") ? taskText(claims, action, reason)
					: clusterText(claims, action, reason);
			details.put("subject", text);
			details.put("body", text);
			yield text;
		}
		};
		// The operator signed no summary for the first PLAN.md.
		if (action.equals("createChannel") && event.type() == EventType.DOCUMENT_CREATED)
			details.put("summary", "First version of " + TigerTeamModel.PLAN_DOC);
		return with(event, summary, details);
	}

	private static String policyText(String mode) {
		return switch (mode == null ? "" : mode) {
		case "OPERATOR_ONLY" -> "Only the operator can allow tool calls. The coordinator can deny them.";
		case "EXACT_LIST" -> "The coordinator can allow the exact tool calls on the operator's list.";
		case "COORDINATOR_ANY" -> "The coordinator can allow any tool call of another agent.";
		default -> null;
		};
	}

	private static String taskText(JsonNode claims, String action, String reason) {
		return switch (action) {
		case "task.create" -> "Task created: " + line(text(claims, "name"));
		case "task.update" -> switch (text(claims, "operation")) {
		case "APPROVE" -> "Task approved";
		case "REJECT" -> "Task rejected";
		case "CANCEL" -> "Task cancelled";
		case "REOPEN" -> "Task reopened";
		default -> "Task edited";
		} + reason;
		case "task.transfer" -> "Task transferred to "
				+ (text(claims, "assignee").isEmpty() ? "the backlog" : text(claims, "assignee")) + reason;
		case "task.reorder" -> "Task queue reordered";
		default -> "The operator chose this Hub's tasks";
		};
	}

	private static String clusterText(JsonNode claims, String action, String reason) {
		return switch (action) {
		case "enrollRoot" -> "Operator enrolled on " + line(text(claims, "deviceName"));
		case "pairDevice" -> "Device paired: " + line(text(claims, "deviceName"));
		case "revokeDevice" -> "Device revoked" + reason;
		case "setOperatorName" ->
			text(claims, "name").isEmpty() ? "Operator name removed" : "Operator name: " + line(text(claims, "name"));
		default -> "Operator keys reset" + reason;
		};
	}

	/** The first line that has text, with at most 110 code points. */
	private static String line(String text) {
		String line = text.lines().map(String::trim).filter(s -> !s.isEmpty()).findFirst().orElse("");
		return line.codePointCount(0, line.length()) <= LINE_LENGTH ? line
				: line.substring(0, line.offsetByCodePoints(0, LINE_LENGTH - 1)) + "…";
	}

	// ── What a reader gets ─────────────────────────────────────────────────

	/**
	 * The event with the result of the check in its details. Values that were stored or received
	 * under these names never get through. {@code proof} is null for an event without one.
	 */
	static ChannelEvent project(ChannelEvent event, Proof proof, boolean keepProof) {
		if (event.details() == null)
			return event;
		var stored = event.details();
		boolean operator = TigerTeamModel.OPERATOR_ACTOR.equals(event.actorId())
				&& !Boolean.TRUE.equals(event.housekeeping());
		String result = !operator ? null : CarriedItems.carried(event) ? CARRIED : proof == null ? UNSIGNED
				: proof.failure() != null ? proof.failure() : check(event, proof.claims(), proof.alias());
		boolean verified = VERIFIED.equals(result);
		ChannelEvent shown = verified ? rebuild(event, proof.claims()) : event;
		var details = new LinkedHashMap<>(shown.details());
		// "operator" itself has the content of a cluster event.
		details.keySet().removeIf(key -> key.startsWith("operator") && !key.equals("operator")
				&& !(key.equals(PROOF) && operator && keepProof));
		if (operator) {
			details.put(OperatorAuth.VERIFIED_FIELD, verified);
			details.put("operatorVerification", result);
			Object method = stored.get(OperatorAuth.METHOD_FIELD);
			details.put(OperatorAuth.METHOD_FIELD, verified ? proof.method() : result.equals(CARRIED) ? CARRIED
					: method instanceof String s && STORED_METHODS.contains(s) ? s : "none");
		}
		if (verified) {
			details.put("operatorLevel", proof.level());
			details.put("operatorKeyId", text(proof.claims(), "keyId"));
			if (proof.name() != null && !proof.name().isEmpty())
				details.put("operatorName", proof.name());
			if (proof.device() != null && !proof.device().isEmpty())
				details.put("operatorDevice", proof.device());
		}
		return with(event, shown.summary(), details);
	}

	private static ChannelEvent with(ChannelEvent event, String summary, Map<String, Object> details) {
		return new ChannelEvent(event.seq(), event.channel(), event.type(), event.actorId(), event.targetId(), summary,
				details, event.mentions(), event.createdAt(), event.channelSeq(), event.housekeeping());
	}
}
