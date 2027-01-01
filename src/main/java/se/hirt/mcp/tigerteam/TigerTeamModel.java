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

import com.fasterxml.jackson.annotation.JsonIgnore;
import com.fasterxml.jackson.annotation.JsonInclude;
import com.fasterxml.jackson.annotation.JsonPropertyOrder;
import io.quarkus.runtime.annotations.RegisterForReflection;

import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;

/**
 * Immutable domain types for channels, roles, agents, document ACLs, revisions, events, and hub
 * clustering.
 */
public final class TigerTeamModel {

	public static final String PLAN_DOC = "PLAN.md";
	public static final String OPERATOR_ACTOR = "operator";

	/** Current inter-node cluster wire &amp; snapshot protocol version. */
	public static final int CLUSTER_PROTOCOL_VERSION = 2;
	/**
	 * Minimum peer cluster protocol version accepted by this binary (raise when dropping older
	 * versions).
	 */
	public static final int MIN_SUPPORTED_CLUSTER_PROTOCOL = 1;

	/**
	 * Current SQLite schema format version recorded in {@code PRAGMA user_version} and
	 * {@code cluster_meta}.
	 */
	public static final int SQLITE_SCHEMA_VERSION = 3;
	/**
	 * Minimum SQLite schema version this binary can open/migrate (raise when retiring legacy DB
	 * schemas).
	 */
	public static final int MIN_SUPPORTED_SQLITE_SCHEMA_VERSION = 1;
	/**
	 * Minimum binary SQLite schema version required to safely read a database written by this
	 * binary.
	 */
	public static final int MIN_READER_SQLITE_SCHEMA_VERSION = 1;

	public static int normalizeProtocolVersion(int raw) {
		return raw > 0 ? raw : 1;
	}

	public static boolean isClusterProtocolCompatible(
		int localProto, int localMinProto, int peerProto, int peerMinProto) {
		int lp = normalizeProtocolVersion(localProto);
		int lmin = normalizeProtocolVersion(localMinProto);
		int pp = normalizeProtocolVersion(peerProto);
		int pmin = normalizeProtocolVersion(peerMinProto);
		return pp >= lmin && lp >= pmin;
	}

	public static boolean isPeerProtocolCompatible(int peerProto, int peerMinProto) {
		return isClusterProtocolCompatible(CLUSTER_PROTOCOL_VERSION, MIN_SUPPORTED_CLUSTER_PROTOCOL, peerProto,
				peerMinProto);
	}

	public static String formatProtocolRange(int proto, int minProto) {
		int p = normalizeProtocolVersion(proto);
		int min = normalizeProtocolVersion(minProto);
		return (p == min) ? ("v" + p) : ("v" + p + " (min v" + min + ")");
	}

	private TigerTeamModel() {
	}

	@RegisterForReflection
	public enum ChannelRole {
		COORDINATOR, COLLABORATOR;

		public static ChannelRole parse(String raw, ChannelRole fallback) {
			if (raw == null || raw.isBlank()) {
				return fallback;
			}
			String norm = raw.trim().toUpperCase(Locale.ROOT);
			return switch (norm) {
			case "COORDINATOR", "LEAD", "OWNER" -> COORDINATOR;
			case "COLLABORATOR", "WORKER", "MEMBER" -> COLLABORATOR;
			default ->
				throw new IllegalArgumentException("Invalid role '" + raw + "' (expected COORDINATOR or COLLABORATOR)");
			};
		}
	}

	@RegisterForReflection
	public enum AccessLevel {
		NONE, READ, READ_WRITE;

		public boolean canRead() {
			return this == READ || this == READ_WRITE;
		}

		public boolean canWrite() {
			return this == READ_WRITE;
		}

		public static AccessLevel parse(String raw) {
			if (raw == null || raw.isBlank()) {
				throw new IllegalArgumentException("Access level cannot be blank (expected NONE, READ, or READ_WRITE)");
			}
			String norm = raw.trim().toUpperCase(Locale.ROOT).replace('-', '_');
			return switch (norm) {
			case "NONE", "NO_ACCESS" -> NONE;
			case "READ", "RO", "READ_ONLY" -> READ;
			case "READ_WRITE", "RW", "WRITE" -> READ_WRITE;
			default -> throw new IllegalArgumentException(
					"Invalid access level '" + raw + "' (expected NONE, READ, or READ_WRITE)");
			};
		}
	}

	@RegisterForReflection
	public enum AgentPresence {
		ONLINE, IDLE, OFFLINE
	}

	@RegisterForReflection
	public enum ClusterMode {
		HUB, SPOKE
	}

	@RegisterForReflection
	public enum EventType {
		CHANNEL_CREATED,
		MEMBER_JOINED,
		MEMBER_LEFT,
		MEMBER_OFFLINE,
		NODE_OFFLINE,
		MEMBER_STATUS_UPDATED,
		COORDINATOR_CHANGED,
		DOCUMENT_CREATED,
		DOCUMENT_UPDATED,
		DOCUMENT_DELETED,
		PERMISSIONS_UPDATED,
		MESSAGE_POSTED,
		LOCK_ACQUIRED,
		LOCK_RELEASED;

		public static EventType parse(String raw) {
			return EventType.valueOf(raw.trim().toUpperCase(Locale.ROOT).replace('-', '_'));
		}

		/** True for the event types that protocol 1 nodes do not know. */
		public boolean isLockEvent() {
			return this == LOCK_ACQUIRED || this == LOCK_RELEASED;
		}

		/**
		 * The name written to SQLite and to every cluster payload. A protocol 1 node fails on an
		 * unknown name, so lock events leave this process as {@code MESSAGE_POSTED} and are
		 * recognised again by {@link ChannelEvent}.
		 */
		public String storageName() {
			return isLockEvent() ? MESSAGE_POSTED.name() : name();
		}
	}

	/**
	 * {@code details.kind} of a lock event. Never a {@link MessageKind}, so no message can claim
	 * it.
	 */
	public static final String LOCK_EVENT_KIND = "LOCK";
	/** {@code status} of the member entry that answers the release of a reserved name. */
	public static final String RESERVATION_RELEASED = "RESERVATION_RELEASED";
	/** {@code details} key that names the real type of a lock event. */
	public static final String LOCK_EVENT_TYPE_KEY = "eventType";

	@RegisterForReflection
	public enum MessageKind {
		CHAT,
		PROPOSAL,
		REVIEW_REQUEST,
		REVIEW_VERDICT,
		BLOCKER,
		DECISION,
		DIRECTIVE,
		COMMENT,
		SUGGESTION,
		ADVICE,
		PERMISSION_REQUEST;

		public boolean isV2Only() {
			return this == COMMENT || this == SUGGESTION || this == ADVICE || this == PERMISSION_REQUEST;
		}

		public static boolean isV2Only(String raw) {
			if (raw == null || raw.isBlank()) {
				return false;
			}
			try {
				return parse(raw).isV2Only();
			} catch (IllegalArgumentException ignored) {
				return false;
			}
		}

		public static MessageKind parse(String raw) {
			if (raw == null || raw.isBlank()) {
				return CHAT;
			}
			return MessageKind.valueOf(raw.trim().toUpperCase(Locale.ROOT).replace('-', '_'));
		}
	}

	@RegisterForReflection
	public record ChannelSummary(String name, String description, String coordinatorId, int memberCount,
			int documentCount, long lastEventSeq, String createdAt, String updatedAt, Long lastChannelSeq) {
		public ChannelSummary {
			lastChannelSeq = lastChannelSeq == null ? 0L : Math.max(0L, lastChannelSeq);
		}

		public ChannelSummary(String name, String description, String coordinatorId, int memberCount, int documentCount,
				long lastEventSeq, String createdAt, String updatedAt) {
			this(name, description, coordinatorId, memberCount, documentCount, lastEventSeq, createdAt, updatedAt, 0L);
		}
	}

	@RegisterForReflection
	public record ChannelMember(String channel, String agentId, String displayName, ChannelRole role,
			AgentPresence presence, String ownerNodeId, String harness, String model, String effort, String os,
			String arch, String worktree, String branch, String status, String activeMilestone, String filesTouched,
			String joinedAt, String lastSeenAt, String agentVersion, String mcpProtocolVersion, String serverVersion,
			int protocolVersion, Boolean waitingForEvents, String lastToolCallAt, String agentGuid,
			Boolean supportsTasks) {
		public ChannelMember(String channel, String agentId, String displayName, ChannelRole role,
				AgentPresence presence, String ownerNodeId, String harness, String model, String effort, String os,
				String arch, String worktree, String branch, String status, String activeMilestone, String filesTouched,
				String joinedAt, String lastSeenAt, String agentVersion, String mcpProtocolVersion,
				String serverVersion, int protocolVersion, Boolean waitingForEvents, String lastToolCallAt,
				String agentGuid) {
			this(channel, agentId, displayName, role, presence, ownerNodeId, harness, model, effort, os, arch, worktree,
					branch, status, activeMilestone, filesTouched, joinedAt, lastSeenAt, agentVersion,
					mcpProtocolVersion, serverVersion, protocolVersion, waitingForEvents, lastToolCallAt, agentGuid,
					false);
		}

		public ChannelMember(String channel, String agentId, String displayName, ChannelRole role,
				AgentPresence presence, String ownerNodeId, String harness, String model, String effort, String os,
				String arch, String worktree, String branch, String status, String activeMilestone, String filesTouched,
				String joinedAt, String lastSeenAt, String agentVersion, String mcpProtocolVersion,
				String serverVersion, int protocolVersion, Boolean waitingForEvents, String lastToolCallAt) {
			this(channel, agentId, displayName, role, presence, ownerNodeId, harness, model, effort, os, arch, worktree,
					branch, status, activeMilestone, filesTouched, joinedAt, lastSeenAt, agentVersion,
					mcpProtocolVersion, serverVersion, protocolVersion, waitingForEvents, lastToolCallAt, "");
		}

		public ChannelMember(String channel, String agentId, String displayName, ChannelRole role,
				AgentPresence presence, String ownerNodeId, String harness, String model, String effort, String os,
				String arch, String worktree, String branch, String status, String activeMilestone, String filesTouched,
				String joinedAt, String lastSeenAt, String agentVersion, String mcpProtocolVersion,
				String serverVersion, int protocolVersion) {
			this(channel, agentId, displayName, role, presence, ownerNodeId, harness, model, effort, os, arch, worktree,
					branch, status, activeMilestone, filesTouched, joinedAt, lastSeenAt, agentVersion,
					mcpProtocolVersion, serverVersion, protocolVersion, false, "");
		}

		public ChannelMember {
			supportsTasks = Boolean.TRUE.equals(supportsTasks);
			waitingForEvents = Boolean.TRUE.equals(waitingForEvents);
			lastToolCallAt = lastToolCallAt == null ? "" : lastToolCallAt;
			// Absent when an older node built the member: the session GUID is then unknown, not missing.
			agentGuid = agentGuid == null ? "" : agentGuid;
			agentVersion = agentVersion != null ? agentVersion : "";
			mcpProtocolVersion = mcpProtocolVersion != null ? mcpProtocolVersion : "";
			serverVersion = serverVersion != null ? serverVersion : "";
			protocolVersion = normalizeProtocolVersion(protocolVersion);
		}

		public ChannelMember(String channel, String agentId, String displayName, ChannelRole role,
				AgentPresence presence, String ownerNodeId, String harness, String model, String effort, String os,
				String arch, String worktree, String branch, String status, String activeMilestone, String filesTouched,
				String joinedAt, String lastSeenAt) {
			this(channel, agentId, displayName, role, presence, ownerNodeId, harness, model, effort, os, arch, worktree,
					branch, status, activeMilestone, filesTouched, joinedAt, lastSeenAt, "", "", "",
					CLUSTER_PROTOCOL_VERSION);
		}

		/** This member with the given session GUID; every other component is kept. */
		public ChannelMember withAgentGuid(String guid) {
			return new ChannelMember(channel, agentId, displayName, role, presence, ownerNodeId, harness, model, effort,
					os, arch, worktree, branch, status, activeMilestone, filesTouched, joinedAt, lastSeenAt,
					agentVersion, mcpProtocolVersion, serverVersion, protocolVersion, waitingForEvents, lastToolCallAt,
					guid, supportsTasks);
		}
	}

	@RegisterForReflection
	public record AgentInfo(String channel, String agentId, String displayName, ChannelRole role,
			AgentPresence presence, String ownerNodeId, String harness, String model, String effort, String os,
			String arch, String worktree, String branch, String status, String activeMilestone, String filesTouched,
			String joinedAt, String lastSeenAt, String agentVersion, String mcpProtocolVersion, String serverVersion,
			int protocolVersion, Boolean waitingForEvents, String lastToolCallAt, String agentGuid,
			Boolean supportsTasks) {
		public AgentInfo(String channel, String agentId, String displayName, ChannelRole role, AgentPresence presence,
				String ownerNodeId, String harness, String model, String effort, String os, String arch,
				String worktree, String branch, String status, String activeMilestone, String filesTouched,
				String joinedAt, String lastSeenAt, String agentVersion, String mcpProtocolVersion,
				String serverVersion, int protocolVersion, Boolean waitingForEvents, String lastToolCallAt,
				String agentGuid) {
			this(channel, agentId, displayName, role, presence, ownerNodeId, harness, model, effort, os, arch, worktree,
					branch, status, activeMilestone, filesTouched, joinedAt, lastSeenAt, agentVersion,
					mcpProtocolVersion, serverVersion, protocolVersion, waitingForEvents, lastToolCallAt, agentGuid,
					false);
		}

		public AgentInfo(String channel, String agentId, String displayName, ChannelRole role, AgentPresence presence,
				String ownerNodeId, String harness, String model, String effort, String os, String arch,
				String worktree, String branch, String status, String activeMilestone, String filesTouched,
				String joinedAt, String lastSeenAt, String agentVersion, String mcpProtocolVersion,
				String serverVersion, int protocolVersion, Boolean waitingForEvents, String lastToolCallAt) {
			this(channel, agentId, displayName, role, presence, ownerNodeId, harness, model, effort, os, arch, worktree,
					branch, status, activeMilestone, filesTouched, joinedAt, lastSeenAt, agentVersion,
					mcpProtocolVersion, serverVersion, protocolVersion, waitingForEvents, lastToolCallAt, "");
		}

		public AgentInfo(String channel, String agentId, String displayName, ChannelRole role, AgentPresence presence,
				String ownerNodeId, String harness, String model, String effort, String os, String arch,
				String worktree, String branch, String status, String activeMilestone, String filesTouched,
				String joinedAt, String lastSeenAt, String agentVersion, String mcpProtocolVersion,
				String serverVersion, int protocolVersion) {
			this(channel, agentId, displayName, role, presence, ownerNodeId, harness, model, effort, os, arch, worktree,
					branch, status, activeMilestone, filesTouched, joinedAt, lastSeenAt, agentVersion,
					mcpProtocolVersion, serverVersion, protocolVersion, false, "");
		}

		public AgentInfo {
			supportsTasks = Boolean.TRUE.equals(supportsTasks);
			waitingForEvents = Boolean.TRUE.equals(waitingForEvents);
			lastToolCallAt = lastToolCallAt == null ? "" : lastToolCallAt;
			// Absent when an older node built the entry: the session GUID is then unknown, not missing.
			agentGuid = agentGuid == null ? "" : agentGuid;
			agentVersion = agentVersion != null ? agentVersion : "";
			mcpProtocolVersion = mcpProtocolVersion != null ? mcpProtocolVersion : "";
			serverVersion = serverVersion != null ? serverVersion : "";
			protocolVersion = normalizeProtocolVersion(protocolVersion);
		}

		public AgentInfo(String channel, String agentId, String displayName, ChannelRole role, AgentPresence presence,
				String ownerNodeId, String harness, String model, String effort, String os, String arch,
				String worktree, String branch, String status, String activeMilestone, String filesTouched,
				String joinedAt, String lastSeenAt) {
			this(channel, agentId, displayName, role, presence, ownerNodeId, harness, model, effort, os, arch, worktree,
					branch, status, activeMilestone, filesTouched, joinedAt, lastSeenAt, "", "", "",
					CLUSTER_PROTOCOL_VERSION);
		}
	}

	@RegisterForReflection
	public record ChannelAgentRef(String channel, String agentId, boolean persistentSession, Boolean waitingForEvents,
			String lastToolCallAt) {
		public ChannelAgentRef {
			waitingForEvents = Boolean.TRUE.equals(waitingForEvents);
			lastToolCallAt = lastToolCallAt == null ? "" : lastToolCallAt;
		}

		public ChannelAgentRef(String channel, String agentId, boolean persistentSession) {
			this(channel, agentId, persistentSession, false, "");
		}
	}

	@RegisterForReflection
	public record NodeLeaseInfo(String nodeId, ClusterMode mode, String baseUrl, String os, String arch,
			int activeAgentCount, String lastHeartbeatAt, String leaseExpiresAt, boolean online, String serverVersion,
			int protocolVersion) {

		public NodeLeaseInfo {
			serverVersion = serverVersion != null ? serverVersion : "";
			protocolVersion = normalizeProtocolVersion(protocolVersion);
		}

		public NodeLeaseInfo(String nodeId, ClusterMode mode, String baseUrl, String os, String arch,
				int activeAgentCount, String lastHeartbeatAt, String leaseExpiresAt, boolean online) {
			this(nodeId, mode, baseUrl, os, arch, activeAgentCount, lastHeartbeatAt, leaseExpiresAt, online, "",
					CLUSTER_PROTOCOL_VERSION);
		}
	}

	/**
	 * @param stateVersion
	 *            the version of the Hub's rows that this store holds completely, in {@code epoch}.
	 *            Null while an import is missing, and for a version without it.
	 */
	@RegisterForReflection
	public record NodeHeartbeatRequest(String nodeId, ClusterMode mode, long epoch, String baseUrl, String os,
			String arch, List<ChannelAgentRef> activeAgents, List<ChannelAgentRef> disconnectedAgents,
			String storageInstanceId, String clusterUrl, String serverVersion, int protocolVersion, String clusterId,
			TaskStamp taskState, @JsonInclude(JsonInclude.Include.NON_NULL) Integer reconcile,
			@JsonInclude(JsonInclude.Include.NON_NULL) Long stateVersion,
			@JsonInclude(JsonInclude.Include.NON_NULL) String machinePublicKey,
			@JsonInclude(JsonInclude.Include.NON_NULL) List<String> operatorAddresses,
			@JsonInclude(JsonInclude.Include.NON_NULL) Long lanOwner) {
		/** From a process that does not have the LAN port of its machine. */
		public NodeHeartbeatRequest(String nodeId, ClusterMode mode, long epoch, String baseUrl, String os, String arch,
				List<ChannelAgentRef> activeAgents, List<ChannelAgentRef> disconnectedAgents, String storageInstanceId,
				String clusterUrl, String serverVersion, int protocolVersion, String clusterId, TaskStamp taskState,
				Integer reconcile, Long stateVersion, String machinePublicKey, List<String> operatorAddresses) {
			this(nodeId, mode, epoch, baseUrl, os, arch, activeAgents, disconnectedAgents, storageInstanceId,
					clusterUrl, serverVersion, protocolVersion, clusterId, taskState, reconcile, stateVersion,
					machinePublicKey, operatorAddresses, null);
		}

		/** Without the machine key, as before 0.8.0. */
		public NodeHeartbeatRequest(String nodeId, ClusterMode mode, long epoch, String baseUrl, String os, String arch,
				List<ChannelAgentRef> activeAgents, List<ChannelAgentRef> disconnectedAgents, String storageInstanceId,
				String clusterUrl, String serverVersion, int protocolVersion, String clusterId, TaskStamp taskState,
				Integer reconcile, Long stateVersion) {
			this(nodeId, mode, epoch, baseUrl, os, arch, activeAgents, disconnectedAgents, storageInstanceId,
					clusterUrl, serverVersion, protocolVersion, clusterId, taskState, reconcile, stateVersion, null,
					null);
		}

		public NodeHeartbeatRequest(String nodeId, ClusterMode mode, long epoch, String baseUrl, String os, String arch,
				List<ChannelAgentRef> activeAgents, List<ChannelAgentRef> disconnectedAgents, String storageInstanceId,
				String clusterUrl, String serverVersion, int protocolVersion, String clusterId, TaskStamp taskState,
				Integer reconcile) {
			this(nodeId, mode, epoch, baseUrl, os, arch, activeAgents, disconnectedAgents, storageInstanceId,
					clusterUrl, serverVersion, protocolVersion, clusterId, taskState, reconcile, null);
		}

		public NodeHeartbeatRequest(String nodeId, ClusterMode mode, long epoch, String baseUrl, String os, String arch,
				List<ChannelAgentRef> activeAgents, List<ChannelAgentRef> disconnectedAgents, String storageInstanceId,
				String clusterUrl, String serverVersion, int protocolVersion, String clusterId, TaskStamp taskState) {
			this(nodeId, mode, epoch, baseUrl, os, arch, activeAgents, disconnectedAgents, storageInstanceId,
					clusterUrl, serverVersion, protocolVersion, clusterId, taskState, null);
		}

		public NodeHeartbeatRequest(String nodeId, ClusterMode mode, long epoch, String baseUrl, String os, String arch,
				List<ChannelAgentRef> activeAgents, List<ChannelAgentRef> disconnectedAgents, String storageInstanceId,
				String clusterUrl, String serverVersion, int protocolVersion, String clusterId) {
			this(nodeId, mode, epoch, baseUrl, os, arch, activeAgents, disconnectedAgents, storageInstanceId,
					clusterUrl, serverVersion, protocolVersion, clusterId, null);
		}

		public NodeHeartbeatRequest(String nodeId, ClusterMode mode, long epoch, String baseUrl, String os, String arch,
				List<ChannelAgentRef> activeAgents, List<ChannelAgentRef> disconnectedAgents, String storageInstanceId,
				String clusterUrl, String serverVersion, int protocolVersion) {
			this(nodeId, mode, epoch, baseUrl, os, arch, activeAgents, disconnectedAgents, storageInstanceId,
					clusterUrl, serverVersion, protocolVersion, null);
		}

		public NodeHeartbeatRequest {
			clusterId = clusterId == null ? "" : clusterId.trim();
			operatorAddresses = operatorAddresses == null ? null : List.copyOf(operatorAddresses);
			serverVersion = serverVersion != null ? serverVersion : "";
			protocolVersion = normalizeProtocolVersion(protocolVersion);
		}

		public NodeHeartbeatRequest(String nodeId, ClusterMode mode, long epoch, String baseUrl, String os, String arch,
				List<ChannelAgentRef> activeAgents, List<ChannelAgentRef> disconnectedAgents, String storageInstanceId,
				String clusterUrl) {
			this(nodeId, mode, epoch, baseUrl, os, arch, activeAgents, disconnectedAgents, storageInstanceId,
					clusterUrl, "", CLUSTER_PROTOCOL_VERSION);
		}

		public NodeHeartbeatRequest(String nodeId, ClusterMode mode, long epoch, String baseUrl, String os, String arch,
				List<ChannelAgentRef> activeAgents, List<ChannelAgentRef> disconnectedAgents) {
			this(nodeId, mode, epoch, baseUrl, os, arch, activeAgents, disconnectedAgents, "", baseUrl, "",
					CLUSTER_PROTOCOL_VERSION);
		}
	}

	/**
	 * @param reconcile
	 *            what this store last reported, see {@link ClusterMerge#SUPPORT}. Null for a
	 *            version without it.
	 * @param change
	 *            {@link ClusterVoters#ADD} or {@link ClusterVoters#REMOVE} while a change is
	 *            pending. Null for a voter.
	 * @param lastContactMs
	 *            when a Hub last heard from this store, to the hour. Null if no Hub kept the time.
	 * @param machinePublicKey
	 *            {@code base64url} SPKI of the store's machine key, see {@link MachineIdentityKey}.
	 *            Null or empty while unknown.
	 * @param operatorAddresses
	 *            {@code host:port} where phones can reach this machine's operator routes, best
	 *            first. Null or empty while unknown.
	 */
	@RegisterForReflection
	public record ClusterVoter(String storageInstanceId, String nodeId, String clusterUrl, String updatedAt,
			@JsonInclude(JsonInclude.Include.NON_NULL) Integer reconcile,
			@JsonInclude(JsonInclude.Include.NON_NULL) String change,
			@JsonInclude(JsonInclude.Include.NON_NULL) Long lastContactMs,
			@JsonInclude(JsonInclude.Include.NON_NULL) String machinePublicKey,
			@JsonInclude(JsonInclude.Include.NON_NULL) List<String> operatorAddresses) {
		public ClusterVoter {
			operatorAddresses = operatorAddresses == null ? null : List.copyOf(operatorAddresses);
		}

		public ClusterVoter(String storageInstanceId, String nodeId, String clusterUrl, String updatedAt,
				Integer reconcile, String change, Long lastContactMs) {
			this(storageInstanceId, nodeId, clusterUrl, updatedAt, reconcile, change, lastContactMs, null, null);
		}

		public ClusterVoter(String storageInstanceId, String nodeId, String clusterUrl, String updatedAt,
				Integer reconcile) {
			this(storageInstanceId, nodeId, clusterUrl, updatedAt, reconcile, null, null);
		}

		public ClusterVoter(String storageInstanceId, String nodeId, String clusterUrl, String updatedAt) {
			this(storageInstanceId, nodeId, clusterUrl, updatedAt, null);
		}
	}

	/**
	 * What one store says about its history. Two of these decide which history continues.
	 *
	 * @param epoch
	 *            the epoch of the rows
	 * @param floor
	 *            the highest epoch that this store or one it can reach has served, imported, voted
	 *            for or marked as pending
	 * @param canLead
	 *            false if an interrupted import left this store without a proven copy
	 * @param liveVoters
	 *            the voters that count for the majority now, including this store
	 * @param reachable
	 *            the other stores that this one can call now
	 * @param changes
	 *            agent events and quiet progress after the split from the other side. Null before
	 *            the split is known.
	 */
	@RegisterForReflection
	public record HistorySide(String storageId, String nodeId, String url, ClusterMode mode, Long epoch, Long floor,
			List<ClusterTerm> terms, Long seq, Long progress, Long taskRevision, Boolean canLead, Boolean majority,
			Integer liveVoters, List<ClusterVoter> reachable, Long changes) {
		public HistorySide {
			epoch = epoch == null ? 0L : epoch;
			floor = floor == null ? 0L : floor;
			terms = terms == null ? List.of() : terms;
			seq = seq == null ? 0L : seq;
			progress = progress == null ? 0L : progress;
			taskRevision = taskRevision == null ? 0L : taskRevision;
			canLead = Boolean.TRUE.equals(canLead);
			majority = Boolean.TRUE.equals(majority);
			liveVoters = liveVoters == null ? 0 : liveVoters;
			reachable = reachable == null ? List.of() : reachable;
		}
	}

	/**
	 * One step between two stores that compare or join their histories, see {@link ClusterMerge}.
	 *
	 * @param vote
	 *            whether the round needs the vote of the side that gives way
	 */
	@RegisterForReflection
	public record ReconcileRequest(String clusterId, String step, HistorySide side, MergePermission round, Boolean vote,
			String hubUrl, SplitReport report) {
		public ReconcileRequest(String clusterId, String step, HistorySide side, MergePermission round, Boolean vote,
				String hubUrl) {
			this(clusterId, step, side, round, vote, hubUrl, null);
		}
	}

	/**
	 * How many changes per channel a machine had to replace, and where it saved them.
	 *
	 * @param atLeast
	 *            the channels that can have more changes than their number says
	 * @param carryOver
	 *            whether the machine is going to carry them over
	 */
	@RegisterForReflection
	public record SplitReport(String node, String file, String savedAt, Map<String, Integer> changes,
			Set<String> atLeast, @JsonInclude(JsonInclude.Include.NON_NULL) Boolean carryOver) {
		public SplitReport(String node, String file, String savedAt, Map<String, Integer> changes,
				Set<String> atLeast) {
			this(node, file, savedAt, changes, atLeast, null);
		}
	}

	@RegisterForReflection
	public record ReconcileReply(boolean ok, String reason, HistorySide side, MergePermission round) {
	}

	/** The one round in which a store may take the place of a Hub that still serves. */
	@RegisterForReflection
	public record MergePermission(String roundId, String winnerStorageId, long targetEpoch) {
	}

	/**
	 * Part of a health answer.
	 *
	 * @param permission
	 *            on a Hub that is about to yield
	 * @param roundId
	 *            the round that started the current term of this Hub, if one did
	 * @param majority
	 *            whether most voters are in contact with this Hub, null for a Spoke
	 */
	@RegisterForReflection
	@JsonInclude(JsonInclude.Include.NON_NULL)
	public record ReconcileState(int version, long floor, String termId, String roundId, MergePermission permission,
			Boolean majority, Integer live) {
	}

	/**
	 * @param electorate
	 *            the storage IDs that must all agree. Null if the candidate has a live majority of
	 *            its own voters, which then decides as usual.
	 */
	@RegisterForReflection
	public record MergeBallot(MergePermission round, List<String> electorate) {
	}

	@RegisterForReflection
	public record ProcessedRequestRecord(String requestId, String op, String channel, String targetId,
			long resultVersion, long createdAtMs, @JsonInclude(JsonInclude.Include.NON_EMPTY) String claimsSha256) {
		/**
		 * A receipt of a signed operator request carries the hash of its claims (TT-12c §2.1.3). An
		 * older store sends none, which reads as empty.
		 */
		public ProcessedRequestRecord {
			if (claimsSha256 == null)
				claimsSha256 = "";
		}

		/** An unsigned request, as before TT-12c. */
		public ProcessedRequestRecord(String requestId, String op, String channel, String targetId, long resultVersion,
				long createdAtMs) {
			this(requestId, op, channel, targetId, resultVersion, createdAtMs, "");
		}
	}

	@RegisterForReflection
	public record VoteRequest(String clusterId, String candidateNodeId, String candidateStorageId, String candidateUrl,
			long candidateEpoch, long lastLogEpoch, long lastLogSeq, boolean abdicationHandoff,
			@JsonInclude(JsonInclude.Include.NON_NULL) Integer reconcile,
			@JsonInclude(JsonInclude.Include.NON_NULL) MergeBallot merge) {
		public VoteRequest(String clusterId, String candidateNodeId, String candidateStorageId, String candidateUrl,
				long candidateEpoch, long lastLogEpoch, long lastLogSeq, boolean abdicationHandoff) {
			this(clusterId, candidateNodeId, candidateStorageId, candidateUrl, candidateEpoch, lastLogEpoch, lastLogSeq,
					abdicationHandoff, null, null);
		}

		VoteRequest at(long epoch) {
			return new VoteRequest(clusterId, candidateNodeId, candidateStorageId, candidateUrl, epoch, lastLogEpoch,
					lastLogSeq, abdicationHandoff, reconcile, merge);
		}
	}

	@RegisterForReflection
	public record VoteResponse(boolean granted, long term, String voterStorageId, String activeHubNodeId,
			String activeHubUrl, Boolean reverseVerified, String denyReason, TaskStamp taskState) {
		public VoteResponse(boolean granted, long term, String voterStorageId, String activeHubNodeId,
				String activeHubUrl, Boolean reverseVerified, String denyReason) {
			this(granted, term, voterStorageId, activeHubNodeId, activeHubUrl, reverseVerified, denyReason, null);
		}

		public VoteResponse {
			denyReason = denyReason == null ? "" : denyReason;
		}

		public VoteResponse(boolean granted, long term, String voterStorageId, String activeHubNodeId,
				String activeHubUrl) {
			this(granted, term, voterStorageId, activeHubNodeId, activeHubUrl, null, null);
		}
	}

	@RegisterForReflection
	public record LeaderAnnouncement(String clusterId, String leaderNodeId, String leaderStorageId, String leaderUrl,
			long leaderEpoch) {
	}

	/**
	 * A question of the Hub to a store that it cannot call, see {@link ReverseVotes}.
	 *
	 * @param lookId
	 *            names the look before a round, which has no epoch yet
	 * @param storageId
	 *            the only store that may answer
	 */
	@RegisterForReflection
	@JsonInclude(JsonInclude.Include.NON_NULL)
	public record BallotWork(String phase, String lookId, MergePermission round, String storageId, String challenge,
			VoteRequest ballot) {
	}

	/** A Spoke asks for open questions, or answers one. */
	@RegisterForReflection
	@JsonInclude(JsonInclude.Include.NON_NULL)
	public record BallotRequest(String step, String storageId, String nodeId, String phase, String lookId,
			MergePermission round, String challenge, HubHealth health, VoteResponse vote) {
	}

	/**
	 * @param ok
	 *            for an answer, whether it counts
	 * @param announcement
	 *            of the current epoch, if a round started it
	 */
	@RegisterForReflection
	@JsonInclude(JsonInclude.Include.NON_NULL)
	public record BallotReply(boolean ok, List<BallotWork> work, LeaderAnnouncement announcement) {
	}

	@RegisterForReflection
	public record DocumentAcl(AccessLevel coordinatorAccess, AccessLevel collaboratorAccess,
			Map<String, AccessLevel> agentOverrides) {
	}

	@RegisterForReflection
	public record DocumentSummary(String channel, String name, String mimeType, long version, int sizeBytes,
			String sha256, String createdBy, String updatedBy, String updatedAt, AccessLevel callerAccess,
			DocumentAcl acl) {

		public String resourceUri() {
			return "tigerteam://channels/" + channel + "/docs/" + name;
		}
	}

	@RegisterForReflection
	public record DocumentSnapshot(DocumentSummary summary, String content, Integer totalLines, Integer returnedLines,
			Integer startLine, Integer endLine, Boolean truncated, Boolean hasMoreLines) {
		public DocumentSnapshot {
			content = content == null ? "" : content;
			// A missing totalLines identifies an unsliced response from an older Hub.
			truncated = Boolean.TRUE.equals(truncated);
			hasMoreLines = Boolean.TRUE.equals(hasMoreLines);
		}

		public DocumentSnapshot(DocumentSummary summary, String content) {
			this(summary, content, null, null, null, null, false, false);
		}
	}

	@RegisterForReflection
	public record DocumentRevision(long version, String sha256, int sizeBytes, String updatedBy, String summary,
			String updatedAt) {
	}

	@RegisterForReflection
	public record ChannelEvent(long seq, String channel, EventType type, String actorId, String targetId,
			String summary, Map<String, Object> details, List<String> mentions, String createdAt, Long channelSeq,
			@JsonInclude(JsonInclude.Include.NON_NULL) Boolean housekeeping) {

		public ChannelEvent(long seq, String channel, EventType type, String actorId, String targetId, String summary,
				Map<String, Object> details, List<String> mentions, String createdAt, Long channelSeq) {
			this(seq, channel, type, actorId, targetId, summary, details, mentions, createdAt, channelSeq, null);
		}

		public ChannelEvent(long seq, String channel, EventType type, String actorId, String targetId, String summary,
				Map<String, Object> details, List<String> mentions, String createdAt) {
			this(seq, channel, type, actorId, targetId, summary, details, mentions, createdAt, 0L);
		}

		public ChannelEvent {
			// A lock event is stored and sent as MESSAGE_POSTED. Restore its type wherever one is built: SQLite
			// rows, snapshots and RPC results all pass through here. Compare against the two literals only.
			if (type == EventType.MESSAGE_POSTED && details != null && LOCK_EVENT_KIND.equals(details.get("kind"))) {
				Object marker = details.get(LOCK_EVENT_TYPE_KEY);
				if ("LOCK_ACQUIRED".equals(marker)) {
					type = EventType.LOCK_ACQUIRED;
				} else if ("LOCK_RELEASED".equals(marker)) {
					type = EventType.LOCK_RELEASED;
				}
			}
			channelSeq = channelSeq == null ? 0L : Math.max(0L, channelSeq);
		}

		@JsonIgnore
		public long threadSeq() {
			if (type != EventType.MESSAGE_POSTED || details == null) {
				return 0L;
			}
			return detailPositiveLong(details.get("threadSeq"));
		}

		@JsonIgnore
		public long replyToSeq() {
			long root = threadSeq();
			if (root <= 0L) {
				return 0L;
			}
			long direct = detailPositiveLong(details.get("replyToSeq"));
			return direct > 0L ? direct : root;
		}

		@JsonIgnore
		public boolean threadBroadcast() {
			return threadSeq() > 0L && details != null && Boolean.TRUE.equals(details.get("broadcast"));
		}

		private static long detailPositiveLong(Object raw) {
			if (raw instanceof Number n) {
				return Math.max(0L, n.longValue());
			}
			if (raw instanceof String s && !s.isBlank()) {
				try {
					return Math.max(0L, Long.parseLong(s.trim()));
				} catch (NumberFormatException ignored) {
				}
			}
			return 0L;
		}
	}

	@RegisterForReflection
	public record ThreadSummary(long threadSeq, long threadChannelSeq, int replyCount, List<String> participants,
			boolean hasOperatorAdvice, long lastReplySeq, String lastReplyAt) {

		public ThreadSummary {
			participants = participants == null ? List.of() : List.copyOf(participants);
			lastReplyAt = lastReplyAt == null ? "" : lastReplyAt;
		}
	}

	@RegisterForReflection
	public record ThreadView(String channel, long threadSeq, long threadChannelSeq, ChannelEvent root, int replyCount,
			List<String> participants, List<String> notifyOnOperatorReply, boolean hasOperatorAdvice, long lastReplySeq,
			String lastReplyAt, boolean hasMoreReplies, List<ChannelEvent> replies) {

		public ThreadView {
			participants = participants == null ? List.of() : List.copyOf(participants);
			notifyOnOperatorReply = notifyOnOperatorReply == null ? List.of() : List.copyOf(notifyOnOperatorReply);
			lastReplyAt = lastReplyAt == null ? "" : lastReplyAt;
			replies = replies == null ? List.of() : List.copyOf(replies);
		}
	}

	/**
	 * An advisory lock as seen at {@code serverTime} of the answer that carries it.
	 * {@code acquiredSeq} is the sequence number of the acquisition event and identifies this
	 * generation of the lock: a later holder of the same key has a higher one.
	 */
	@RegisterForReflection
	public record ChannelLock(String channel, String lockKey, String ownerAgentId, String ownerNodeId, String purpose,
			long acquiredSeq, String acquiredAt, String renewedAt, long ttlSeconds, String expiresAt,
			long remainingSeconds, List<String> waiters) {

		public ChannelLock {
			ownerNodeId = ownerNodeId == null ? "" : ownerNodeId;
			purpose = purpose == null ? "" : purpose;
			waiters = waiters == null ? List.of() : List.copyOf(waiters);
		}
	}

	/**
	 * Outcome of a lock call. {@code lock} is the lock the call ended on: the caller's own after a
	 * successful acquire or renew, the current holder's after a refused acquire, the released lock
	 * after a release, or null if there is none. {@code replayed} marks the recorded outcome of an
	 * earlier identical request: the other flags then say what that request did, not what is true
	 * now. {@code held} is always current: whether the caller holds the lock as of
	 * {@code serverTime}.
	 */
	@RegisterForReflection
	public record LockResult(boolean acquired, boolean reentrant, boolean renewed, boolean released, boolean replayed,
			boolean held, ChannelLock lock, String serverTime, String hint) {

		public LockResult {
			serverTime = serverTime == null ? "" : serverTime;
			hint = hint == null ? "" : hint;
		}
	}

	/**
	 * Answer to {@code listLocks}. {@code locksAvailable} is false when the active Hub runs cluster
	 * protocol 1 and therefore has no locks at all, which is not the same as an empty list.
	 */
	@RegisterForReflection
	public record LockListing(List<ChannelLock> locks, boolean locksAvailable, String serverTime, String note) {

		public LockListing {
			locks = locks == null ? List.of() : List.copyOf(locks);
			serverTime = serverTime == null ? "" : serverTime;
			note = note == null ? "" : note;
		}
	}

	/**
	 * A request for permission. {@code type} is {@code ACTION} for one exact tool call of a
	 * harness, or {@code QUESTION} for free text that nothing enforces. An allowed action can be
	 * used once, by the session that asked, and only at the Hub of {@code grantEpoch}.
	 */
	@RegisterForReflection
	public record ApprovalRecord(String approvalId, String channel, String requesterId, String type, String harness,
			String tool, String cwd, String action, String fingerprint, String reason, String state, String tier,
			long requestSeq, String createdAt, String expiresAt, String resolvedBy, String resolvedVia,
			String resolvedAt, String resolutionReason, long grantEpoch, String grantExpiresAt, String consumedAt,
			String consumedBy) {
	}

	/**
	 * What the coordinator of a channel may allow. The operator confirms {@code mode} for one Hub
	 * epoch. At any other epoch {@code effectiveMode} is {@code OPERATOR_ONLY}.
	 */
	@RegisterForReflection
	public record ApprovalPolicy(String channel, String mode, String effectiveMode, boolean suspended,
			long confirmedEpoch, String updatedAt, List<ApprovalExact> exact, String revision) {
		public ApprovalPolicy {
			exact = exact == null ? List.of() : List.copyOf(exact);
		}
	}

	/** One action that the coordinator may allow under {@code EXACT_LIST}. */
	@RegisterForReflection
	public record ApprovalExact(String fingerprint, String tool, String addedAt) {
	}

	/**
	 * The newest matching records, and in {@code open} every request of the channel that waits,
	 * without its action. {@code approvalsAvailable} is false if the Hub is too old to have
	 * approvals.
	 */
	@RegisterForReflection
	public record ApprovalListing(List<ApprovalRecord> approvals, List<OpenApproval> open, Boolean approvalsAvailable,
			String serverTime, String note) {
		public ApprovalListing {
			approvals = approvals == null ? List.of() : List.copyOf(approvals);
			open = open == null ? List.of() : List.copyOf(open);
			approvalsAvailable = Boolean.TRUE.equals(approvalsAvailable);
			serverTime = serverTime == null ? "" : serverTime;
			note = note == null ? "" : note;
		}
	}

	/** An open request in the channel state. The full action is left out. */
	@RegisterForReflection
	public record OpenApproval(String approvalId, String requesterId, String type, String tool, String tier,
			long requestSeq, String createdAt, String expiresAt) {
	}

	/** The answer to a harness. Only {@code ALLOW} lets the call run. */
	@RegisterForReflection
	public record ApprovalDecision(String result, String approvalId, String reason) {
	}

	@RegisterForReflection
	public record ChannelState(ChannelSummary channel, ChannelMember caller, List<ChannelMember> members,
			List<DocumentSummary> documents, List<ChannelEvent> recentEvents, List<ChannelLock> locks,
			Boolean locksAvailable, Map<String, Object> taskSummary, List<OpenApproval> openApprovals,
			Boolean approvalsAvailable, @JsonInclude(JsonInclude.Include.NON_NULL) String operatorName,
			@JsonInclude(JsonInclude.Include.NON_NULL) String operatorAlias) {
		/** Without the operator's name. Only the node of the reader can check it. */
		public ChannelState(ChannelSummary channel, ChannelMember caller, List<ChannelMember> members,
				List<DocumentSummary> documents, List<ChannelEvent> recentEvents, List<ChannelLock> locks,
				Boolean locksAvailable, Map<String, Object> taskSummary, List<OpenApproval> openApprovals,
				Boolean approvalsAvailable) {
			this(channel, caller, members, documents, recentEvents, locks, locksAvailable, taskSummary, openApprovals,
					approvalsAvailable, null, null);
		}

		public ChannelState(ChannelSummary channel, ChannelMember caller, List<ChannelMember> members,
				List<DocumentSummary> documents, List<ChannelEvent> recentEvents, List<ChannelLock> locks,
				Boolean locksAvailable, Map<String, Object> taskSummary) {
			this(channel, caller, members, documents, recentEvents, locks, locksAvailable, taskSummary, null, null);
		}

		public ChannelState(ChannelSummary channel, ChannelMember caller, List<ChannelMember> members,
				List<DocumentSummary> documents, List<ChannelEvent> recentEvents, List<ChannelLock> locks,
				Boolean locksAvailable) {
			this(channel, caller, members, documents, recentEvents, locks, locksAvailable, Map.of());
		}

		public ChannelState {
			taskSummary = taskSummary == null ? Map.of() : taskSummary;
			locks = locks == null ? List.of() : List.copyOf(locks);
			// Absent when a protocol 1 Hub built the state: that Hub has no locks, so say so.
			locksAvailable = Boolean.TRUE.equals(locksAvailable);
			// Absent when an older Hub built the state. It has no approvals.
			openApprovals = openApprovals == null ? List.of() : List.copyOf(openApprovals);
			approvalsAvailable = Boolean.TRUE.equals(approvalsAvailable);
		}

		public ChannelState(ChannelSummary channel, ChannelMember caller, List<ChannelMember> members,
				List<DocumentSummary> documents, List<ChannelEvent> recentEvents) {
			this(channel, caller, members, documents, recentEvents, List.of(), false);
		}
	}

	@RegisterForReflection
	// The small, important fields first: a client that cuts a long answer short still sees them.
	@JsonPropertyOrder({"createdChannel", "member", "reconnectToken", "watchCommand", "codexQueueWatchCommand",
			"codexWatchCommand", "workerLoopHint", "state"})
	public record JoinResult(boolean createdChannel, ChannelMember member, ChannelState state, String reconnectToken,
			String workerLoopHint, String watchCommand, String codexWatchCommand, String codexQueueWatchCommand) {
		public JoinResult {
			workerLoopHint = workerLoopHint == null ? "" : workerLoopHint;
			watchCommand = watchCommand == null ? "" : watchCommand;
			codexWatchCommand = codexWatchCommand == null ? "" : codexWatchCommand;
			codexQueueWatchCommand = codexQueueWatchCommand == null ? "" : codexQueueWatchCommand;
		}

		public JoinResult(boolean createdChannel, ChannelMember member, ChannelState state, String reconnectToken,
				String workerLoopHint) {
			this(createdChannel, member, state, reconnectToken, workerLoopHint, "", "", "");
		}

		public JoinResult(boolean createdChannel, ChannelMember member, ChannelState state, String reconnectToken) {
			this(createdChannel, member, state, reconnectToken, "");
		}

		public JoinResult(boolean createdChannel, ChannelMember member, ChannelState state) {
			this(createdChannel, member, state, null);
		}
	}

	@RegisterForReflection
	public record PollResult(List<ChannelEvent> events, long scannedThroughSeq, Long scannedThroughChannelSeq) {
		public PollResult {
			scannedThroughChannelSeq = scannedThroughChannelSeq == null ? 0L : Math.max(0L, scannedThroughChannelSeq);
		}

		public PollResult(List<ChannelEvent> events, long scannedThroughSeq) {
			this(events, scannedThroughSeq, 0L);
		}
	}

	@RegisterForReflection
	public record HubHealth(String nodeId, ClusterMode mode, long epoch, long globalLastSeq, String localUrl,
			String activeHubUrl, String os, String arch, String dataDir, String startedAt, String clusterId,
			String storageInstanceId, int protocolVersion, int minProtocolVersion, TaskStamp taskState,
			Long stateVersion, @JsonInclude(JsonInclude.Include.NON_NULL) ReconcileState reconcile) {
		public HubHealth(String nodeId, ClusterMode mode, long epoch, long globalLastSeq, String localUrl,
				String activeHubUrl, String os, String arch, String dataDir, String startedAt, String clusterId,
				String storageInstanceId, int protocolVersion, int minProtocolVersion, TaskStamp taskState,
				Long stateVersion) {
			this(nodeId, mode, epoch, globalLastSeq, localUrl, activeHubUrl, os, arch, dataDir, startedAt, clusterId,
					storageInstanceId, protocolVersion, minProtocolVersion, taskState, stateVersion, null);
		}

		public HubHealth(String nodeId, ClusterMode mode, long epoch, long globalLastSeq, String localUrl,
				String activeHubUrl, String os, String arch, String dataDir, String startedAt, String clusterId,
				String storageInstanceId, int protocolVersion, int minProtocolVersion, TaskStamp taskState) {
			this(nodeId, mode, epoch, globalLastSeq, localUrl, activeHubUrl, os, arch, dataDir, startedAt, clusterId,
					storageInstanceId, protocolVersion, minProtocolVersion, taskState, null);
		}

		public HubHealth(String nodeId, ClusterMode mode, long epoch, long globalLastSeq, String localUrl,
				String activeHubUrl, String os, String arch, String dataDir, String startedAt, String clusterId,
				String storageInstanceId, int protocolVersion, int minProtocolVersion) {
			this(nodeId, mode, epoch, globalLastSeq, localUrl, activeHubUrl, os, arch, dataDir, startedAt, clusterId,
					storageInstanceId, protocolVersion, minProtocolVersion, null);
		}

		public HubHealth {
			protocolVersion = normalizeProtocolVersion(protocolVersion);
			minProtocolVersion = normalizeProtocolVersion(minProtocolVersion);
		}

		public HubHealth(String nodeId, ClusterMode mode, long epoch, long globalLastSeq, String localUrl,
				String activeHubUrl, String os, String arch, String dataDir, String startedAt, String clusterId,
				String storageInstanceId) {
			this(nodeId, mode, epoch, globalLastSeq, localUrl, activeHubUrl, os, arch, dataDir, startedAt, clusterId,
					storageInstanceId, CLUSTER_PROTOCOL_VERSION, MIN_SUPPORTED_CLUSTER_PROTOCOL);
		}

		public HubHealth(String nodeId, ClusterMode mode, long epoch, long globalLastSeq, String localUrl,
				String activeHubUrl, String os, String arch, String dataDir, String startedAt) {
			this(nodeId, mode, epoch, globalLastSeq, localUrl, activeHubUrl, os, arch, dataDir, startedAt, "", "",
					CLUSTER_PROTOCOL_VERSION, MIN_SUPPORTED_CLUSTER_PROTOCOL);
		}
	}

	@RegisterForReflection
	public record ReplicationMetrics(long stateVersion, boolean replicaFresh, long full, long unchanged, long delta,
			long shared, long sibling, long bytesReceived, String lastFallbackReason, String lastSyncAt,
			long snapshotExports, long snapshotBytesSent, long deltaBytesSent, long longestHeartbeatMs,
			long heartbeatErrors, String lastError, String lastErrorAt) {
	}

	/** A saved history on this machine that no longer continues. */
	@RegisterForReflection
	public record HistoryCopy(String file, long sizeBytes, String savedAt,
			@JsonInclude(JsonInclude.Include.NON_NULL) String carryOver,
			@JsonInclude(JsonInclude.Include.NON_NULL) String carryOverReason) {
		public HistoryCopy(String file, long sizeBytes, String savedAt) {
			this(file, sizeBytes, savedAt, null, null);
		}
	}

	// ── Carrying work over after a split, see CarryOver ────────────────────

	/** An event number in the history that gave way, and the name that its item keeps for ever. */
	@RegisterForReflection
	public record CarryRef(Long seq, String key) {
	}

	/**
	 * @param guid
	 *            the session of the author, only if the saved history proves it
	 * @param earlier
	 *            the origin of a message that was carried over once before
	 */
	@RegisterForReflection
	@JsonInclude(JsonInclude.Include.NON_NULL)
	public record CarryMessage(String author, String guid, String kind, String subject, String body,
			List<String> mentions, String createdAt, CarryRef root, CarryRef parent, Boolean broadcast,
			String requestId, Map<String, Object> earlier) {
	}

	/**
	 * The last state of a document on the side that gave way.
	 *
	 * @param change
	 *            {@code CONTENT}, {@code NEW}, {@code DELETED} or {@code ACCESS}
	 * @param baseVersion
	 *            its version at the split, or null if that is not certain
	 * @param guids
	 *            the proven sessions of the agents there
	 * @param earlier
	 *            the origin of a version that was carried over once before
	 */
	@RegisterForReflection
	@JsonInclude(JsonInclude.Include.NON_NULL)
	public record CarryDocument(String name, String change, String content, String mimeType, String sha256,
			Integer versions, Long baseVersion, String baseSha256, String author, String summary, String changedAt,
			String creator, AccessLevel coordinatorAccess, AccessLevel collaboratorAccess,
			Map<String, AccessLevel> exceptions, Map<String, String> guids, Map<String, Object> earlier) {
	}

	/**
	 * @param machine
	 *            whose numbers the item uses
	 * @param sameAs
	 *            for an item that this history had already taken over: the item that holds it now
	 * @param problem
	 *            why its content is missing
	 */
	@RegisterForReflection
	@JsonInclude(JsonInclude.Include.NON_NULL)
	public record CarryItem(CarryRef at, String channel, String machine, CarryMessage message, CarryDocument document,
			String sameAs, String problem) {
	}

	/**
	 * A changed task, or the order of a queue.
	 *
	 * @param existed
	 *            whether the task was there before the split
	 * @param source
	 *            the message that {@code sourceEventSeq} names
	 * @param guid
	 *            the session that has the name of the assignee there
	 * @param reviewed
	 *            the SHA-256 of the document under review, if the task does not fix its version
	 * @param order
	 *            the open tasks of {@code queue}
	 */
	@RegisterForReflection
	@JsonInclude(JsonInclude.Include.NON_NULL)
	public record CarryTask(String key, TigerTeamTasks.Task task, Boolean existed, CarryRef source, String guid,
			String reviewed, String queue, List<String> order) {
	}

	/**
	 * All changed tasks of a channel. They need several calls if there are many, and the Hub
	 * applies them together. Every call describes all parts and brings one at most.
	 *
	 * @param taskRevision
	 *            the end of the saved history
	 * @param earlier
	 *            keys of tasks that this history took over from others
	 * @param parts
	 *            the SHA-256 of each part
	 * @param bytes
	 *            the size of all parts
	 * @param content
	 *            the JSON of the part with the number {@code part}, a list of {@link CarryTask}
	 */
	@RegisterForReflection
	@JsonInclude(JsonInclude.Include.NON_NULL)
	public record CarryTasks(String channel, Long taskRevision, List<String> keys, List<String> earlier,
			List<String> parts, Long bytes, Integer part, String content, String file) {
	}

	/**
	 * What the summary of a channel says beside the results of its {@code items}.
	 *
	 * @param queues
	 *            how many queues have another order. Null if the sender does not send tasks
	 */
	@RegisterForReflection
	@JsonInclude(JsonInclude.Include.NON_NULL)
	public record CarrySummary(String channel, String from, String to, Integer items, Integer locks, Integer tasks,
			String file, Integer queues) {
		public CarrySummary(String channel, String from, String to, Integer items, Integer locks, Integer tasks,
				String file) {
			this(channel, from, to, items, locks, tasks, file, null);
		}
	}

	/**
	 * One batch. {@code terms} and {@code seq} describe the saved history, so that the Hub finds
	 * the split itself. {@code operatorNames} are all names of the operator in the saved history.
	 */
	@RegisterForReflection
	@JsonInclude(JsonInclude.Include.NON_NULL)
	public record CarryRequest(String clusterId, String storageId, String carryId, String node, String machine,
			List<ClusterTerm> terms, Long seq, Map<String, String> channels, List<String> ask, List<CarryItem> items,
			CarrySummary summary, CarryTasks tasks, List<OperatorNamesStore.ReplicatedOperatorName> operatorNames) {
		public CarryRequest(String clusterId, String storageId, String carryId, String node, String machine,
				List<ClusterTerm> terms, Long seq, Map<String, String> channels, List<String> ask,
				List<CarryItem> items, CarrySummary summary, CarryTasks tasks) {
			this(clusterId, storageId, carryId, node, machine, terms, seq, channels, ask, items, summary, tasks, null);
		}

		public CarryRequest(String clusterId, String storageId, String carryId, String node, String machine,
				List<ClusterTerm> terms, Long seq, Map<String, String> channels, List<String> ask,
				List<CarryItem> items, CarrySummary summary) {
			this(clusterId, storageId, carryId, node, machine, terms, seq, channels, ask, items, summary, null);
		}
	}

	/**
	 * @param missing
	 *            the parts of {@link CarryTasks} that the Hub still needs
	 */
	@RegisterForReflection
	@JsonInclude(JsonInclude.Include.NON_NULL)
	public record CarryReply(boolean ok, String reason, List<CarriedItem> results, List<Integer> missing) {
		public CarryReply(boolean ok, String reason, List<CarriedItem> results) {
			this(ok, reason, results, null);
		}
	}

	/**
	 * The result for one item. It counts only in a history that has the anchor event.
	 *
	 * @param outcome
	 *            {@code CARRIED}, {@code DUPLICATE}, {@code BESIDE} or {@code NOT_CARRIED}
	 * @param target
	 *            JSON that describes the document or the task
	 */
	@RegisterForReflection
	public record CarriedItem(String key, String channel, String carryId, String outcome, String target, String reason,
			long anchorSeq, String anchorHash) {
	}

	/**
	 * A machine that takes part in elections, as the Hub sees it. Only the Hub makes this list.
	 *
	 * @param change
	 *            {@code ADD} or {@code REMOVE} while the other machines have not confirmed it yet
	 * @param hub
	 *            whether this is the store of the Hub
	 * @param older
	 *            whether it runs a version that cannot confirm changes of this list
	 * @param inboundFromHub
	 *            whether this Hub can connect to it, see {@link Reachability}. Null from an older
	 *            Hub
	 * @param reverseVote
	 *            whether it can vote over its stream when two Hubs join, see {@link ReverseVotes}.
	 *            Null for the Hub itself
	 */
	@RegisterForReflection
	public record VoterInfo(String storageInstanceId, String nodeId, String clusterUrl, boolean online,
			@JsonInclude(JsonInclude.Include.NON_NULL) String lastContactAt,
			@JsonInclude(JsonInclude.Include.NON_NULL) String change, boolean hub, boolean older,
			@JsonInclude(JsonInclude.Include.NON_EMPTY) String machineKeySha256,
			@JsonInclude(JsonInclude.Include.NON_EMPTY) List<String> operatorAddresses,
			@JsonInclude(JsonInclude.Include.NON_NULL) String inboundFromHub,
			@JsonInclude(JsonInclude.Include.NON_NULL) Boolean reverseVote) {
		public VoterInfo(String storageInstanceId, String nodeId, String clusterUrl, boolean online,
				String lastContactAt, String change, boolean hub, boolean older, String machineKeySha256,
				List<String> operatorAddresses) {
			this(storageInstanceId, nodeId, clusterUrl, online, lastContactAt, change, hub, older, machineKeySha256,
					operatorAddresses, null, null);
		}

		VoterInfo reachable(String inboundFromHub, Boolean reverseVote) {
			return new VoterInfo(storageInstanceId, nodeId, clusterUrl, online, lastContactAt, change, hub, older,
					machineKeySha256, operatorAddresses, inboundFromHub, reverseVote);
		}

		public VoterInfo(String storageInstanceId, String nodeId, String clusterUrl, boolean online,
				String lastContactAt, String change, boolean hub, boolean older) {
			this(storageInstanceId, nodeId, clusterUrl, online, lastContactAt, change, hub, older, null, null);
		}
	}

	@RegisterForReflection
	public record ClusterStatus(String nodeId, ClusterMode mode, long epoch, long globalLastSeq, String localUrl,
			String lanTlsUrl, boolean lanEnabled, String activeHubNodeId, String activeHubUrl,
			int heartbeatIntervalSeconds, int leaseTimeoutSeconds, List<NodeLeaseInfo> nodes, boolean mdnsEnabled,
			List<TigerTeamMdnsService.DiscoveredPeer> mdnsPeers, int protocolVersion, int minProtocolVersion,
			Boolean hasMajority, String backupError, String nodesSource, ReplicationMetrics replication,
			@JsonInclude(JsonInclude.Include.NON_NULL) String notice,
			@JsonInclude(JsonInclude.Include.NON_EMPTY) List<HistoryCopy> historyCopies,
			@JsonInclude(JsonInclude.Include.NON_EMPTY) List<VoterInfo> voters) {
		public ClusterStatus(String nodeId, ClusterMode mode, long epoch, long globalLastSeq, String localUrl,
				String lanTlsUrl, boolean lanEnabled, String activeHubNodeId, String activeHubUrl,
				int heartbeatIntervalSeconds, int leaseTimeoutSeconds, List<NodeLeaseInfo> nodes, boolean mdnsEnabled,
				List<TigerTeamMdnsService.DiscoveredPeer> mdnsPeers, int protocolVersion, int minProtocolVersion,
				Boolean hasMajority, String backupError, String nodesSource, ReplicationMetrics replication,
				String notice, List<HistoryCopy> historyCopies) {
			this(nodeId, mode, epoch, globalLastSeq, localUrl, lanTlsUrl, lanEnabled, activeHubNodeId, activeHubUrl,
					heartbeatIntervalSeconds, leaseTimeoutSeconds, nodes, mdnsEnabled, mdnsPeers, protocolVersion,
					minProtocolVersion, hasMajority, backupError, nodesSource, replication, notice, historyCopies,
					null);
		}

		public ClusterStatus(String nodeId, ClusterMode mode, long epoch, long globalLastSeq, String localUrl,
				String lanTlsUrl, boolean lanEnabled, String activeHubNodeId, String activeHubUrl,
				int heartbeatIntervalSeconds, int leaseTimeoutSeconds, List<NodeLeaseInfo> nodes, boolean mdnsEnabled,
				List<TigerTeamMdnsService.DiscoveredPeer> mdnsPeers, int protocolVersion, int minProtocolVersion,
				Boolean hasMajority, String backupError, String nodesSource, ReplicationMetrics replication) {
			this(nodeId, mode, epoch, globalLastSeq, localUrl, lanTlsUrl, lanEnabled, activeHubNodeId, activeHubUrl,
					heartbeatIntervalSeconds, leaseTimeoutSeconds, nodes, mdnsEnabled, mdnsPeers, protocolVersion,
					minProtocolVersion, hasMajority, backupError, nodesSource, replication, null, null);
		}

		public ClusterStatus(String nodeId, ClusterMode mode, long epoch, long globalLastSeq, String localUrl,
				String lanTlsUrl, boolean lanEnabled, String activeHubNodeId, String activeHubUrl,
				int heartbeatIntervalSeconds, int leaseTimeoutSeconds, List<NodeLeaseInfo> nodes, boolean mdnsEnabled,
				List<TigerTeamMdnsService.DiscoveredPeer> mdnsPeers, int protocolVersion, int minProtocolVersion,
				Boolean hasMajority, String backupError, String nodesSource) {
			this(nodeId, mode, epoch, globalLastSeq, localUrl, lanTlsUrl, lanEnabled, activeHubNodeId, activeHubUrl,
					heartbeatIntervalSeconds, leaseTimeoutSeconds, nodes, mdnsEnabled, mdnsPeers, protocolVersion,
					minProtocolVersion, hasMajority, backupError, nodesSource, null);
		}

		public ClusterStatus(String nodeId, ClusterMode mode, long epoch, long globalLastSeq, String localUrl,
				String lanTlsUrl, boolean lanEnabled, String activeHubNodeId, String activeHubUrl,
				int heartbeatIntervalSeconds, int leaseTimeoutSeconds, List<NodeLeaseInfo> nodes, boolean mdnsEnabled,
				List<TigerTeamMdnsService.DiscoveredPeer> mdnsPeers, int protocolVersion, int minProtocolVersion) {
			this(nodeId, mode, epoch, globalLastSeq, localUrl, lanTlsUrl, lanEnabled, activeHubNodeId, activeHubUrl,
					heartbeatIntervalSeconds, leaseTimeoutSeconds, nodes, mdnsEnabled, mdnsPeers, protocolVersion,
					minProtocolVersion, null, null, null);
		}

		public ClusterStatus {
			backupError = backupError == null ? "" : backupError;
			protocolVersion = normalizeProtocolVersion(protocolVersion);
			minProtocolVersion = normalizeProtocolVersion(minProtocolVersion);
		}

		public ClusterStatus(String nodeId, ClusterMode mode, long epoch, long globalLastSeq, String localUrl,
				String lanTlsUrl, boolean lanEnabled, String activeHubNodeId, String activeHubUrl,
				int heartbeatIntervalSeconds, int leaseTimeoutSeconds, List<NodeLeaseInfo> nodes, boolean mdnsEnabled,
				List<TigerTeamMdnsService.DiscoveredPeer> mdnsPeers) {
			this(nodeId, mode, epoch, globalLastSeq, localUrl, lanTlsUrl, lanEnabled, activeHubNodeId, activeHubUrl,
					heartbeatIntervalSeconds, leaseTimeoutSeconds, nodes, mdnsEnabled, mdnsPeers,
					CLUSTER_PROTOCOL_VERSION, MIN_SUPPORTED_CLUSTER_PROTOCOL);
		}
	}

	@RegisterForReflection
	public record ReplicatedRevisionDump(long version, String content, int sizeBytes, String sha256, String updatedBy,
			String summary, String updatedAt) {
	}

	@RegisterForReflection
	public record ReplicatedDocumentDump(String channel, String name, String mimeType, String content, long version,
			int sizeBytes, String sha256, AccessLevel coordinatorAccess, AccessLevel collaboratorAccess,
			String createdBy, String updatedBy, String createdAt, String updatedAt,
			Map<String, AccessLevel> agentOverrides, List<ReplicatedRevisionDump> revisions) {
	}

	/**
	 * The name of a removed member. The token hash travels only on the cluster wire, never in
	 * events.
	 */
	@RegisterForReflection
	public record ReplicatedReservedMember(String channel, String agentId, String displayName, String sessionTokenHash,
			String removedAt, String removedBy, String reason) {
		public ReplicatedReservedMember {
			displayName = displayName == null ? "" : displayName;
			sessionTokenHash = sessionTokenHash == null ? "" : sessionTokenHash.trim();
			removedAt = removedAt == null ? "" : removedAt;
			removedBy = removedBy == null ? "" : removedBy;
			reason = reason == null ? "" : reason;
		}
	}

	/**
	 * A reservation as the Operator Console shows it. {@code expiresAt} is empty when it never
	 * expires.
	 */
	@RegisterForReflection
	public record ReservedMember(String channel, String agentId, String displayName, String agentGuid, String removedAt,
			String removedBy, String reason, String expiresAt) {
	}

	@RegisterForReflection
	public record ReplicatedChannelDump(String name, String description, String coordinatorId, String createdAt,
			String updatedAt) {
	}

	@RegisterForReflection
	public record TaskRow(String channel, String key, String payload) {
	}

	@RegisterForReflection
	public record TaskAncestor(String taskHistoryId, Long taskRevision, String taskDigest) {
	}

	@RegisterForReflection
	public record TaskStamp(Long taskEpoch, Long taskRevision, String taskDigest) {
		public TaskStamp {
			taskEpoch = taskEpoch == null ? 0L : taskEpoch;
			taskRevision = taskRevision == null ? 0L : taskRevision;
			taskDigest = taskDigest == null ? "" : taskDigest;
		}
	}

	/**
	 * One Hub's turn as the only writer. The start values are the ends of the term before it.
	 */
	@RegisterForReflection
	public record ClusterTerm(String termId, Long epoch, String hubStorageInstanceId, Long startAfterSeq,
			Long startAfterProgressSeq, Long startAfterTaskRevision) {
		public ClusterTerm {
			termId = termId == null ? "" : termId;
			epoch = epoch == null ? 0L : epoch;
			hubStorageInstanceId = hubStorageInstanceId == null ? "" : hubStorageInstanceId;
			startAfterSeq = startAfterSeq == null ? 0L : startAfterSeq;
			startAfterProgressSeq = startAfterProgressSeq == null ? 0L : startAfterProgressSeq;
			startAfterTaskRevision = startAfterTaskRevision == null ? 0L : startAfterTaskRevision;
		}
	}

	/** Where someone last changed a task or reordered its queue. */
	@RegisterForReflection
	public record TaskChange(String termId, Long taskRevision) {
	}

	@RegisterForReflection
	public record DeletedDocument(String channel, String name) {
	}

	/**
	 * A delta carries complete small tables but only a suffix of events and affected document
	 * histories.
	 */
	@RegisterForReflection
	public record ClusterDelta(String hubNodeId, long hubEpoch, long globalLastSeq, String clusterId,
			String hubStorageInstanceId, List<ReplicatedChannelDump> channels, List<ChannelMember> members,
			Map<String, String> memberTokenHashes, List<ReplicatedDocumentDump> documents, List<ChannelEvent> events,
			List<ClusterVoter> voters, List<ProcessedRequestRecord> processedRequests, int protocolVersion,
			int minProtocolVersion, List<ChannelLock> locks, List<TaskRow> tasks, List<TaskRow> taskCounters,
			List<TaskRow> taskRequests, String tasksState, Long taskEpoch, Long taskRevision, String taskDigest,
			String taskHistoryId, List<TaskAncestor> taskAncestors, long stateVersion, String taskError,
			List<ReplicatedReservedMember> reservedMembers, long sinceVersion, long sinceSeq, boolean tasksUnchanged,
			List<DeletedDocument> deletedDocuments, String replicaDigest, List<ClusterTerm> terms, Long quietProgress,
			List<ApprovalRecord> approvals, Map<String, String> approvalSessionHashes,
			List<ApprovalPolicy> approvalPolicies, List<String> approvalIds, List<CarriedItem> carriedItems,
			List<OperatorKeys.PairedOperatorKey> operatorKeys, String operatorDigest,
			List<OperatorNamesStore.ReplicatedOperatorName> operatorNames) {
		/**
		 * Without operator keys and names (TT-12c §2.1.5), as before they existed. A Hub sends the
		 * rows only when the replica reported another {@code operatorDigest}, but always its own
		 * digest.
		 */
		public ClusterDelta(String hubNodeId, long hubEpoch, long globalLastSeq, String clusterId,
				String hubStorageInstanceId, List<ReplicatedChannelDump> channels, List<ChannelMember> members,
				Map<String, String> memberTokenHashes, List<ReplicatedDocumentDump> documents,
				List<ChannelEvent> events, List<ClusterVoter> voters, List<ProcessedRequestRecord> processedRequests,
				int protocolVersion, int minProtocolVersion, List<ChannelLock> locks, List<TaskRow> tasks,
				List<TaskRow> taskCounters, List<TaskRow> taskRequests, String tasksState, Long taskEpoch,
				Long taskRevision, String taskDigest, String taskHistoryId, List<TaskAncestor> taskAncestors,
				long stateVersion, String taskError, List<ReplicatedReservedMember> reservedMembers, long sinceVersion,
				long sinceSeq, boolean tasksUnchanged, List<DeletedDocument> deletedDocuments, String replicaDigest,
				List<ClusterTerm> terms, Long quietProgress, List<ApprovalRecord> approvals,
				Map<String, String> approvalSessionHashes, List<ApprovalPolicy> approvalPolicies,
				List<String> approvalIds, List<CarriedItem> carriedItems) {
			this(hubNodeId, hubEpoch, globalLastSeq, clusterId, hubStorageInstanceId, channels, members,
					memberTokenHashes, documents, events, voters, processedRequests, protocolVersion,
					minProtocolVersion, locks, tasks, taskCounters, taskRequests, tasksState, taskEpoch, taskRevision,
					taskDigest, taskHistoryId, taskAncestors, stateVersion, taskError, reservedMembers, sinceVersion,
					sinceSeq, tasksUnchanged, deletedDocuments, replicaDigest, terms, quietProgress, approvals,
					approvalSessionHashes, approvalPolicies, approvalIds, carriedItems, null, null, null);
		}

		/** Without carried items, as before they existed. */
		public ClusterDelta(String hubNodeId, long hubEpoch, long globalLastSeq, String clusterId,
				String hubStorageInstanceId, List<ReplicatedChannelDump> channels, List<ChannelMember> members,
				Map<String, String> memberTokenHashes, List<ReplicatedDocumentDump> documents,
				List<ChannelEvent> events, List<ClusterVoter> voters, List<ProcessedRequestRecord> processedRequests,
				int protocolVersion, int minProtocolVersion, List<ChannelLock> locks, List<TaskRow> tasks,
				List<TaskRow> taskCounters, List<TaskRow> taskRequests, String tasksState, Long taskEpoch,
				Long taskRevision, String taskDigest, String taskHistoryId, List<TaskAncestor> taskAncestors,
				long stateVersion, String taskError, List<ReplicatedReservedMember> reservedMembers, long sinceVersion,
				long sinceSeq, boolean tasksUnchanged, List<DeletedDocument> deletedDocuments, String replicaDigest,
				List<ClusterTerm> terms, Long quietProgress, List<ApprovalRecord> approvals,
				Map<String, String> approvalSessionHashes, List<ApprovalPolicy> approvalPolicies,
				List<String> approvalIds) {
			this(hubNodeId, hubEpoch, globalLastSeq, clusterId, hubStorageInstanceId, channels, members,
					memberTokenHashes, documents, events, voters, processedRequests, protocolVersion,
					minProtocolVersion, locks, tasks, taskCounters, taskRequests, tasksState, taskEpoch, taskRevision,
					taskDigest, taskHistoryId, taskAncestors, stateVersion, taskError, reservedMembers, sinceVersion,
					sinceSeq, tasksUnchanged, deletedDocuments, replicaDigest, terms, quietProgress, approvals,
					approvalSessionHashes, approvalPolicies, approvalIds, null);
		}

		/** Without approvals, as before they existed. */
		public ClusterDelta(String hubNodeId, long hubEpoch, long globalLastSeq, String clusterId,
				String hubStorageInstanceId, List<ReplicatedChannelDump> channels, List<ChannelMember> members,
				Map<String, String> memberTokenHashes, List<ReplicatedDocumentDump> documents,
				List<ChannelEvent> events, List<ClusterVoter> voters, List<ProcessedRequestRecord> processedRequests,
				int protocolVersion, int minProtocolVersion, List<ChannelLock> locks, List<TaskRow> tasks,
				List<TaskRow> taskCounters, List<TaskRow> taskRequests, String tasksState, Long taskEpoch,
				Long taskRevision, String taskDigest, String taskHistoryId, List<TaskAncestor> taskAncestors,
				long stateVersion, String taskError, List<ReplicatedReservedMember> reservedMembers, long sinceVersion,
				long sinceSeq, boolean tasksUnchanged, List<DeletedDocument> deletedDocuments, String replicaDigest,
				List<ClusterTerm> terms, Long quietProgress) {
			this(hubNodeId, hubEpoch, globalLastSeq, clusterId, hubStorageInstanceId, channels, members,
					memberTokenHashes, documents, events, voters, processedRequests, protocolVersion,
					minProtocolVersion, locks, tasks, taskCounters, taskRequests, tasksState, taskEpoch, taskRevision,
					taskDigest, taskHistoryId, taskAncestors, stateVersion, taskError, reservedMembers, sinceVersion,
					sinceSeq, tasksUnchanged, deletedDocuments, replicaDigest, terms, quietProgress, null, null, null,
					null);
		}

		/** Only the changed approvals, and the IDs of all. An older Hub sends none of it. */
		ApprovalStore.Copy approvalRows() {
			return new ApprovalStore.Copy(approvals, approvalSessionHashes, approvalPolicies, approvalIds);
		}

		// Reuse the snapshot row installers and task policy. This is never a full snapshot.
		ClusterSnapshot rows() {
			return new ClusterSnapshot(hubNodeId, hubEpoch, globalLastSeq, "", clusterId, hubStorageInstanceId,
					channels, members, memberTokenHashes, documents, events, voters, processedRequests, protocolVersion,
					minProtocolVersion, locks, tasks, taskCounters, taskRequests, tasksState, taskEpoch, taskRevision,
					taskDigest, taskHistoryId, taskAncestors, stateVersion, taskError, reservedMembers, terms,
					quietProgress, null, null, null);
		}
	}

	@RegisterForReflection
	public record ClusterSnapshot(String hubNodeId, long hubEpoch, long globalLastSeq, String hubDataDir,
			String clusterId, String hubStorageInstanceId, List<ReplicatedChannelDump> channels,
			List<ChannelMember> members, Map<String, String> memberTokenHashes, List<ReplicatedDocumentDump> documents,
			List<ChannelEvent> events, List<ClusterVoter> voters, List<ProcessedRequestRecord> processedRequests,
			int protocolVersion, int minProtocolVersion, List<ChannelLock> locks, List<TaskRow> tasks,
			List<TaskRow> taskCounters, List<TaskRow> taskRequests, String tasksState, Long taskEpoch,
			Long taskRevision, String taskDigest, String taskHistoryId, List<TaskAncestor> taskAncestors,
			Long stateVersion, String taskError, List<ReplicatedReservedMember> reservedMembers,
			List<ClusterTerm> terms, Long quietProgress, List<ApprovalRecord> approvals,
			Map<String, String> approvalSessionHashes, List<ApprovalPolicy> approvalPolicies,
			List<CarriedItem> carriedItems, List<OperatorKeys.PairedOperatorKey> operatorKeys,
			List<OperatorNamesStore.ReplicatedOperatorName> operatorNames) {
		/** Without operator keys and names (TT-12c §2.1.5), as before they existed. */
		public ClusterSnapshot(String hubNodeId, long hubEpoch, long globalLastSeq, String hubDataDir, String clusterId,
				String hubStorageInstanceId, List<ReplicatedChannelDump> channels, List<ChannelMember> members,
				Map<String, String> memberTokenHashes, List<ReplicatedDocumentDump> documents,
				List<ChannelEvent> events, List<ClusterVoter> voters, List<ProcessedRequestRecord> processedRequests,
				int protocolVersion, int minProtocolVersion, List<ChannelLock> locks, List<TaskRow> tasks,
				List<TaskRow> taskCounters, List<TaskRow> taskRequests, String tasksState, Long taskEpoch,
				Long taskRevision, String taskDigest, String taskHistoryId, List<TaskAncestor> taskAncestors,
				Long stateVersion, String taskError, List<ReplicatedReservedMember> reservedMembers,
				List<ClusterTerm> terms, Long quietProgress, List<ApprovalRecord> approvals,
				Map<String, String> approvalSessionHashes, List<ApprovalPolicy> approvalPolicies,
				List<CarriedItem> carriedItems) {
			this(hubNodeId, hubEpoch, globalLastSeq, hubDataDir, clusterId, hubStorageInstanceId, channels, members,
					memberTokenHashes, documents, events, voters, processedRequests, protocolVersion,
					minProtocolVersion, locks, tasks, taskCounters, taskRequests, tasksState, taskEpoch, taskRevision,
					taskDigest, taskHistoryId, taskAncestors, stateVersion, taskError, reservedMembers, terms,
					quietProgress, approvals, approvalSessionHashes, approvalPolicies, carriedItems, null, null);
		}

		/** Without carried items, as before they existed. */
		public ClusterSnapshot(String hubNodeId, long hubEpoch, long globalLastSeq, String hubDataDir, String clusterId,
				String hubStorageInstanceId, List<ReplicatedChannelDump> channels, List<ChannelMember> members,
				Map<String, String> memberTokenHashes, List<ReplicatedDocumentDump> documents,
				List<ChannelEvent> events, List<ClusterVoter> voters, List<ProcessedRequestRecord> processedRequests,
				int protocolVersion, int minProtocolVersion, List<ChannelLock> locks, List<TaskRow> tasks,
				List<TaskRow> taskCounters, List<TaskRow> taskRequests, String tasksState, Long taskEpoch,
				Long taskRevision, String taskDigest, String taskHistoryId, List<TaskAncestor> taskAncestors,
				Long stateVersion, String taskError, List<ReplicatedReservedMember> reservedMembers,
				List<ClusterTerm> terms, Long quietProgress, List<ApprovalRecord> approvals,
				Map<String, String> approvalSessionHashes, List<ApprovalPolicy> approvalPolicies) {
			this(hubNodeId, hubEpoch, globalLastSeq, hubDataDir, clusterId, hubStorageInstanceId, channels, members,
					memberTokenHashes, documents, events, voters, processedRequests, protocolVersion,
					minProtocolVersion, locks, tasks, taskCounters, taskRequests, tasksState, taskEpoch, taskRevision,
					taskDigest, taskHistoryId, taskAncestors, stateVersion, taskError, reservedMembers, terms,
					quietProgress, approvals, approvalSessionHashes, approvalPolicies, null);
		}

		ApprovalStore.Copy approvalRows() {
			return new ApprovalStore.Copy(approvals, approvalSessionHashes, approvalPolicies, null);
		}

		/** Without approvals, as before they existed. */
		public ClusterSnapshot(String hubNodeId, long hubEpoch, long globalLastSeq, String hubDataDir, String clusterId,
				String hubStorageInstanceId, List<ReplicatedChannelDump> channels, List<ChannelMember> members,
				Map<String, String> memberTokenHashes, List<ReplicatedDocumentDump> documents,
				List<ChannelEvent> events, List<ClusterVoter> voters, List<ProcessedRequestRecord> processedRequests,
				int protocolVersion, int minProtocolVersion, List<ChannelLock> locks, List<TaskRow> tasks,
				List<TaskRow> taskCounters, List<TaskRow> taskRequests, String tasksState, Long taskEpoch,
				Long taskRevision, String taskDigest, String taskHistoryId, List<TaskAncestor> taskAncestors,
				Long stateVersion, String taskError, List<ReplicatedReservedMember> reservedMembers,
				List<ClusterTerm> terms, Long quietProgress) {
			this(hubNodeId, hubEpoch, globalLastSeq, hubDataDir, clusterId, hubStorageInstanceId, channels, members,
					memberTokenHashes, documents, events, voters, processedRequests, protocolVersion,
					minProtocolVersion, locks, tasks, taskCounters, taskRequests, tasksState, taskEpoch, taskRevision,
					taskDigest, taskHistoryId, taskAncestors, stateVersion, taskError, reservedMembers, terms,
					quietProgress, null, null, null);
		}

		public ClusterSnapshot(String hubNodeId, long hubEpoch, long globalLastSeq, String hubDataDir, String clusterId,
				String hubStorageInstanceId, List<ReplicatedChannelDump> channels, List<ChannelMember> members,
				Map<String, String> memberTokenHashes, List<ReplicatedDocumentDump> documents,
				List<ChannelEvent> events, List<ClusterVoter> voters, List<ProcessedRequestRecord> processedRequests,
				int protocolVersion, int minProtocolVersion, List<ChannelLock> locks, List<TaskRow> tasks,
				List<TaskRow> taskCounters, List<TaskRow> taskRequests, String tasksState, Long taskEpoch,
				Long taskRevision, String taskDigest, String taskHistoryId, List<TaskAncestor> taskAncestors,
				Long stateVersion, String taskError, List<ReplicatedReservedMember> reservedMembers) {
			this(hubNodeId, hubEpoch, globalLastSeq, hubDataDir, clusterId, hubStorageInstanceId, channels, members,
					memberTokenHashes, documents, events, voters, processedRequests, protocolVersion,
					minProtocolVersion, locks, tasks, taskCounters, taskRequests, tasksState, taskEpoch, taskRevision,
					taskDigest, taskHistoryId, taskAncestors, stateVersion, taskError, reservedMembers, null, null,
					null, null, null);
		}

		public ClusterSnapshot(String hubNodeId, long hubEpoch, long globalLastSeq, String hubDataDir, String clusterId,
				String hubStorageInstanceId, List<ReplicatedChannelDump> channels, List<ChannelMember> members,
				Map<String, String> memberTokenHashes, List<ReplicatedDocumentDump> documents,
				List<ChannelEvent> events, List<ClusterVoter> voters, List<ProcessedRequestRecord> processedRequests,
				int protocolVersion, int minProtocolVersion, List<ChannelLock> locks, List<TaskRow> tasks,
				List<TaskRow> taskCounters, List<TaskRow> taskRequests, String tasksState, Long taskEpoch,
				Long taskRevision, String taskDigest, String taskHistoryId, List<TaskAncestor> taskAncestors) {
			this(hubNodeId, hubEpoch, globalLastSeq, hubDataDir, clusterId, hubStorageInstanceId, channels, members,
					memberTokenHashes, documents, events, voters, processedRequests, protocolVersion,
					minProtocolVersion, locks, tasks, taskCounters, taskRequests, tasksState, taskEpoch, taskRevision,
					taskDigest, taskHistoryId, taskAncestors, null, null, null);
		}

		public ClusterSnapshot(String hubNodeId, long hubEpoch, long globalLastSeq, String hubDataDir, String clusterId,
				String hubStorageInstanceId, List<ReplicatedChannelDump> channels, List<ChannelMember> members,
				Map<String, String> memberTokenHashes, List<ReplicatedDocumentDump> documents,
				List<ChannelEvent> events, List<ClusterVoter> voters, List<ProcessedRequestRecord> processedRequests,
				int protocolVersion, int minProtocolVersion, List<ChannelLock> locks) {
			this(hubNodeId, hubEpoch, globalLastSeq, hubDataDir, clusterId, hubStorageInstanceId, channels, members,
					memberTokenHashes, documents, events, voters, processedRequests, protocolVersion,
					minProtocolVersion, locks, null, null, null, null, null, null, null, null, null);
		}

		public ClusterSnapshot {
			tasksState = tasksState == null ? "UNSUPPORTED" : tasksState;
			taskAncestors = taskAncestors == null ? List.of() : List.copyOf(taskAncestors);
			protocolVersion = normalizeProtocolVersion(protocolVersion);
			minProtocolVersion = normalizeProtocolVersion(minProtocolVersion);
			// Absent in a protocol 1 snapshot: that Hub has no locks.
			locks = locks == null ? List.of() : List.copyOf(locks);
		}

		public ClusterSnapshot(String hubNodeId, long hubEpoch, long globalLastSeq, String hubDataDir, String clusterId,
				String hubStorageInstanceId, List<ReplicatedChannelDump> channels, List<ChannelMember> members,
				Map<String, String> memberTokenHashes, List<ReplicatedDocumentDump> documents,
				List<ChannelEvent> events, List<ClusterVoter> voters, List<ProcessedRequestRecord> processedRequests,
				int protocolVersion, int minProtocolVersion) {
			this(hubNodeId, hubEpoch, globalLastSeq, hubDataDir, clusterId, hubStorageInstanceId, channels, members,
					memberTokenHashes, documents, events, voters, processedRequests, protocolVersion,
					minProtocolVersion, List.of());
		}

		public ClusterSnapshot(String hubNodeId, long hubEpoch, long globalLastSeq, String hubDataDir, String clusterId,
				String hubStorageInstanceId, List<ReplicatedChannelDump> channels, List<ChannelMember> members,
				Map<String, String> memberTokenHashes, List<ReplicatedDocumentDump> documents,
				List<ChannelEvent> events, List<ClusterVoter> voters, List<ProcessedRequestRecord> processedRequests) {
			this(hubNodeId, hubEpoch, globalLastSeq, hubDataDir, clusterId, hubStorageInstanceId, channels, members,
					memberTokenHashes, documents, events, voters, processedRequests, CLUSTER_PROTOCOL_VERSION,
					MIN_SUPPORTED_CLUSTER_PROTOCOL);
		}

		public ClusterSnapshot(String hubNodeId, long hubEpoch, long globalLastSeq, String hubDataDir, String clusterId,
				String hubStorageInstanceId, List<ReplicatedChannelDump> channels, List<ChannelMember> members,
				Map<String, String> memberTokenHashes, List<ReplicatedDocumentDump> documents,
				List<ChannelEvent> events) {
			this(hubNodeId, hubEpoch, globalLastSeq, hubDataDir, clusterId, hubStorageInstanceId, channels, members,
					memberTokenHashes, documents, events, List.of(), List.of(), CLUSTER_PROTOCOL_VERSION,
					MIN_SUPPORTED_CLUSTER_PROTOCOL);
		}

		public ClusterSnapshot(String hubNodeId, long hubEpoch, long globalLastSeq, String hubDataDir,
				List<ReplicatedChannelDump> channels, List<ChannelMember> members,
				List<ReplicatedDocumentDump> documents, List<ChannelEvent> events) {
			this(hubNodeId, hubEpoch, globalLastSeq, hubDataDir, "", "", channels, members, Map.of(), documents, events,
					List.of(), List.of(), CLUSTER_PROTOCOL_VERSION, MIN_SUPPORTED_CLUSTER_PROTOCOL);
		}
	}
}
