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

import java.util.List;
import java.util.Locale;
import java.util.Map;

/**
 * Immutable domain types for channels, roles, agents, document ACLs, revisions, events, and hub
 * clustering.
 */
public final class TigerTeamModel {

	public static final String PLAN_DOC = "PLAN.md";
	public static final String OPERATOR_ACTOR = "operator";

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
		MESSAGE_POSTED;

		public static EventType parse(String raw) {
			return EventType.valueOf(raw.trim().toUpperCase(Locale.ROOT).replace('-', '_'));
		}
	}

	@RegisterForReflection
	public enum MessageKind {
		CHAT, PROPOSAL, REVIEW_REQUEST, REVIEW_VERDICT, BLOCKER, DECISION, DIRECTIVE;

		public static MessageKind parse(String raw) {
			if (raw == null || raw.isBlank()) {
				return CHAT;
			}
			return MessageKind.valueOf(raw.trim().toUpperCase(Locale.ROOT).replace('-', '_'));
		}
	}

	@RegisterForReflection
	public record ChannelSummary(String name, String description, String coordinatorId, int memberCount,
			int documentCount, long lastEventSeq, String createdAt, String updatedAt) {
	}

	@RegisterForReflection
	public record ChannelMember(String channel, String agentId, String displayName, ChannelRole role,
			AgentPresence presence, String ownerNodeId, String harness, String model, String effort, String os,
			String arch, String worktree, String branch, String status, String activeMilestone, String filesTouched,
			String joinedAt, String lastSeenAt) {
	}

	@RegisterForReflection
	public record AgentInfo(String channel, String agentId, String displayName, ChannelRole role,
			AgentPresence presence, String ownerNodeId, String harness, String model, String effort, String os,
			String arch, String worktree, String branch, String status, String activeMilestone, String filesTouched,
			String joinedAt, String lastSeenAt) {
	}

	@RegisterForReflection
	public record ChannelAgentRef(String channel, String agentId, boolean persistentSession) {
	}

	@RegisterForReflection
	public record NodeLeaseInfo(String nodeId, ClusterMode mode, String baseUrl, String os, String arch,
			int activeAgentCount, String lastHeartbeatAt, String leaseExpiresAt, boolean online) {
	}

	@RegisterForReflection
	public record NodeHeartbeatRequest(String nodeId, ClusterMode mode, long epoch, String baseUrl, String os,
			String arch, List<ChannelAgentRef> activeAgents, List<ChannelAgentRef> disconnectedAgents,
			String storageInstanceId, String clusterUrl) {

		public NodeHeartbeatRequest(String nodeId, ClusterMode mode, long epoch, String baseUrl, String os, String arch,
				List<ChannelAgentRef> activeAgents, List<ChannelAgentRef> disconnectedAgents) {
			this(nodeId, mode, epoch, baseUrl, os, arch, activeAgents, disconnectedAgents, "", baseUrl);
		}
	}

	@RegisterForReflection
	public record ClusterVoter(String storageInstanceId, String nodeId, String clusterUrl, String updatedAt) {
	}

	@RegisterForReflection
	public record ProcessedRequestRecord(String requestId, String op, String channel, String targetId,
			long resultVersion, long createdAtMs) {
	}

	@RegisterForReflection
	public record VoteRequest(String clusterId, String candidateNodeId, String candidateStorageId, String candidateUrl,
			long candidateEpoch, long lastLogEpoch, long lastLogSeq, boolean abdicationHandoff) {
	}

	@RegisterForReflection
	public record VoteResponse(boolean granted, long term, String voterStorageId, String activeHubNodeId,
			String activeHubUrl) {
	}

	@RegisterForReflection
	public record LeaderAnnouncement(String clusterId, String leaderNodeId, String leaderStorageId, String leaderUrl,
			long leaderEpoch) {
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
	public record DocumentSnapshot(DocumentSummary summary, String content) {
	}

	@RegisterForReflection
	public record DocumentRevision(long version, String sha256, int sizeBytes, String updatedBy, String summary,
			String updatedAt) {
	}

	@RegisterForReflection
	public record ChannelEvent(long seq, String channel, EventType type, String actorId, String targetId,
			String summary, Map<String, Object> details, List<String> mentions, String createdAt) {
	}

	@RegisterForReflection
	public record ChannelState(ChannelSummary channel, ChannelMember caller, List<ChannelMember> members,
			List<DocumentSummary> documents, List<ChannelEvent> recentEvents) {
	}

	@RegisterForReflection
	public record JoinResult(boolean createdChannel, ChannelMember member, ChannelState state, String reconnectToken) {

		public JoinResult(boolean createdChannel, ChannelMember member, ChannelState state) {
			this(createdChannel, member, state, null);
		}
	}

	@RegisterForReflection
	public record PollResult(List<ChannelEvent> events, long scannedThroughSeq) {
	}

	@RegisterForReflection
	public record HubHealth(String nodeId, ClusterMode mode, long epoch, long globalLastSeq, String localUrl,
			String activeHubUrl, String os, String arch, String dataDir, String startedAt, String clusterId,
			String storageInstanceId) {

		public HubHealth(String nodeId, ClusterMode mode, long epoch, long globalLastSeq, String localUrl,
				String activeHubUrl, String os, String arch, String dataDir, String startedAt) {
			this(nodeId, mode, epoch, globalLastSeq, localUrl, activeHubUrl, os, arch, dataDir, startedAt, "", "");
		}
	}

	@RegisterForReflection
	public record ClusterStatus(String nodeId, ClusterMode mode, long epoch, long globalLastSeq, String localUrl,
			String lanTlsUrl, boolean lanEnabled, String activeHubNodeId, String activeHubUrl,
			int heartbeatIntervalSeconds, int leaseTimeoutSeconds, List<NodeLeaseInfo> nodes, boolean mdnsEnabled,
			List<TigerTeamMdnsService.DiscoveredPeer> mdnsPeers) {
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

	@RegisterForReflection
	public record ReplicatedChannelDump(String name, String description, String coordinatorId, String createdAt,
			String updatedAt) {
	}

	@RegisterForReflection
	public record ClusterSnapshot(String hubNodeId, long hubEpoch, long globalLastSeq, String hubDataDir,
			String clusterId, String hubStorageInstanceId, List<ReplicatedChannelDump> channels,
			List<ChannelMember> members, Map<String, String> memberTokenHashes, List<ReplicatedDocumentDump> documents,
			List<ChannelEvent> events, List<ClusterVoter> voters, List<ProcessedRequestRecord> processedRequests) {

		public ClusterSnapshot(String hubNodeId, long hubEpoch, long globalLastSeq, String hubDataDir, String clusterId,
				String hubStorageInstanceId, List<ReplicatedChannelDump> channels, List<ChannelMember> members,
				Map<String, String> memberTokenHashes, List<ReplicatedDocumentDump> documents,
				List<ChannelEvent> events) {
			this(hubNodeId, hubEpoch, globalLastSeq, hubDataDir, clusterId, hubStorageInstanceId, channels, members,
					memberTokenHashes, documents, events, List.of(), List.of());
		}

		public ClusterSnapshot(String hubNodeId, long hubEpoch, long globalLastSeq, String hubDataDir,
				List<ReplicatedChannelDump> channels, List<ChannelMember> members,
				List<ReplicatedDocumentDump> documents, List<ChannelEvent> events) {
			this(hubNodeId, hubEpoch, globalLastSeq, hubDataDir, "", "", channels, members, Map.of(), documents, events,
					List.of(), List.of());
		}
	}
}
