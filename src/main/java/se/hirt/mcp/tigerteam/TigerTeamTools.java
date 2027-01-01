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

import tools.jackson.databind.ObjectMapper;
import io.quarkiverse.mcp.server.Cancellation;
import io.quarkiverse.mcp.server.Content;
import io.quarkiverse.mcp.server.McpConnection;
import io.quarkiverse.mcp.server.McpLog;
import io.quarkiverse.mcp.server.Progress;
import io.quarkiverse.mcp.server.ResourceLink;
import io.quarkiverse.mcp.server.TextContent;
import io.quarkiverse.mcp.server.Tool;
import io.quarkiverse.mcp.server.ToolArg;
import io.quarkiverse.mcp.server.ToolCallException;
import io.quarkiverse.mcp.server.ToolResponse;
import io.smallrye.mutiny.Uni;
import io.smallrye.mutiny.infrastructure.Infrastructure;
import jakarta.enterprise.context.ApplicationScoped;
import jakarta.inject.Inject;
import org.eclipse.microprofile.config.inject.ConfigProperty;
import se.hirt.mcp.tigerteam.TigerTeamModel.AccessLevel;
import se.hirt.mcp.tigerteam.TigerTeamModel.AgentInfo;
import se.hirt.mcp.tigerteam.TigerTeamModel.ChannelEvent;
import se.hirt.mcp.tigerteam.TigerTeamModel.ChannelMember;
import se.hirt.mcp.tigerteam.TigerTeamModel.ChannelState;
import se.hirt.mcp.tigerteam.TigerTeamModel.ChannelSummary;
import se.hirt.mcp.tigerteam.TigerTeamModel.DocumentRevision;
import se.hirt.mcp.tigerteam.TigerTeamModel.DocumentSnapshot;
import se.hirt.mcp.tigerteam.TigerTeamModel.DocumentSummary;
import se.hirt.mcp.tigerteam.TigerTeamModel.EventType;
import se.hirt.mcp.tigerteam.TigerTeamModel.JoinResult;
import se.hirt.mcp.tigerteam.TigerTeamModel.LockListing;
import se.hirt.mcp.tigerteam.TigerTeamModel.LockResult;
import se.hirt.mcp.tigerteam.TigerTeamModel.PollResult;

import java.nio.file.Path;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;

/**
 * MCP tool surface for multi-agent coordination across harnesses (Claude Code, Codex,
 * Antigravity/Gemini, etc.), routed through the elected {@link TigerTeamClusterService} Hub with
 * automatic hot-standby failover.
 */
@ApplicationScoped
public class TigerTeamTools {
	private static final String EVENT_HELP = " Only global seq is a cursor. A positive channelSeq or lastChannelSeq counts events in one channel. Zero means empty or unknown (for example on a legacy Hub). To fetch a full body, call pollEvents(channel, afterSeq=event.seq-1, limit=1, knownResets=the historyResets of getClusterStatus on the same server) with default options. If the answer has historyReset, repeat the same call with its historyResets. Threaded replies carry details.threadSeq; call pollEvents(channel, afterSeq=0, threadSeq=N) to read a full thread. historyReset=true means that the history of another Hub replaced events you may have seen: the answer starts again after historyResetAfterSeq, so events there can be new to you. With historyResetTruncated=true, also read the channel state. In events of the operator, details.operatorVerified=true means that this server checked the operator's signature, and details.operatorVerification gives the result or the reason.";

	@Inject
	TigerTeamClusterService cluster;

	@Inject
	TigerTeamStore store;

	@Inject
	TigerTeamEventHub eventHub;

	@Inject
	ObjectMapper mapper;

	@ConfigProperty(name = "quarkus.application.version", defaultValue = "unknown")
	String applicationVersion;

	private static ToolCallException failure(String context, Exception e) {
		if (e instanceof ToolCallException tce) {
			return tce;
		}
		return new ToolCallException(context + ": " + e.getMessage(), e);
	}

	private String requireActor(String explicitAgentId, McpConnection connection, String channel, String operation) {
		try {
			String resolved = eventHub.requireSessionActor(explicitAgentId, connection, channel);
			if (resolved == null || resolved.isBlank()) {
				throw new ToolCallException(
						operation + ": provide 'agentId' (or call joinChannel first on this MCP connection)");
			}
			eventHub.recordToolCall(connection, channel, resolved);
			return resolved;
		} catch (Exception e) {
			throw failure(operation, e);
		}
	}

	public String getVersion() {
		return getVersion(null);
	}

	public String getClusterStatus() {
		return getClusterStatus(null);
	}

	public String listChannels() {
		return listChannels(null);
	}

	public String listAgents(String channel, String role, String os, String arch, String harness, String model) {
		return listAgents(channel, role, os, arch, harness, model, null);
	}

	@Tool(description = "Returns the TigerTeam MCP Server version.", annotations = @Tool.Annotations(readOnlyHint = true, destructiveHint = false, idempotentHint = true))
	public String getVersion(McpConnection connection) {
		eventHub.recordGlobalToolCall(connection, null);
		return "tigerteam-mcp-server " + applicationVersion;
	}

	@Tool(description = "Returns this node's cluster status (HUB or SPOKE), active Hub URL/epoch, live node heartbeat leases, and LAN peers discovered via mDNS (_tigerteam-mcp._tcp.local.). 'notice' says why this node works without a majority or has no Hub, 'voters' lists the machines that elect the Hub: 'inboundFromHub' says whether the current Hub can connect to each one (OPEN, BLOCKED or UNKNOWN), and 'reverseVote' whether it can vote over its own connection when two Hubs join. 'historyCopies' lists saved copies of replaced histories, 'historyResets' counts replacements of local events, and 'storageInstanceId' names the database that this count belongs to.", annotations = @Tool.Annotations(readOnlyHint = true, destructiveHint = false, idempotentHint = true))
	public String getClusterStatus(McpConnection connection) {
		eventHub.recordGlobalToolCall(connection, null);
		try {
			tools.jackson.databind.node.ObjectNode status = mapper.valueToTree(cluster.getClusterStatus());
			status.put("clusterId", cluster.adoptedClusterId());
			status.put("historyResets", eventHub.historyResets());
			status.put("storageInstanceId", store.storageInstanceId());
			return toJson(status);
		} catch (Exception e) {
			throw failure("getClusterStatus failed", e);
		}
	}

	@Tool(description = "Lists all active collaboration channels, their current coordinator, member/document counts, and global lastEventSeq for paging. lastChannelSeq counts events within each channel. Zero means empty or unknown on a legacy Hub.", annotations = @Tool.Annotations(readOnlyHint = true, destructiveHint = false, idempotentHint = true))
	public String listChannels(McpConnection connection) {
		eventHub.recordGlobalToolCall(connection, null);
		try {
			List<ChannelSummary> channels = cluster.listChannels();
			return toJson(Map.of("count", channels.size(), "channels", channels));
		} catch (Exception e) {
			throw failure("listChannels failed", e);
		}
	}

	@Tool(description = "Lists participating agents (across a specific channel, or across all channels when 'channel' is omitted), including their COORDINATOR/COLLABORATOR role, ONLINE/IDLE/OFFLINE liveness, lastToolCallAt (verified use, empty if unknown), waitingForEvents (a known bound wait, false does not imply unreachable), agentGuid (public session GUID, an RFC 9562 version 8 UUID: unchanged across reconnects, new after a session reset or a leave and rejoin, different in each channel, empty when unknown; display only, never a credential), model/effort/harness (e.g. 'Gemini Carbon', 'high', 'agy'), harness/client agentVersion, negotiated mcpProtocolVersion (e.g. '2025-11-25'), hosting TigerTeam serverVersion (e.g. '0.8.0') and cluster protocolVersion (e.g. 2), OS and CPU architecture (e.g. 'Windows', 'x86_64'), hosting MCP nodeId, branch, worktree, status, active milestone, and touched files. Supports filtering by channel, role, OS, architecture, harness, and model.", annotations = @Tool.Annotations(readOnlyHint = true, destructiveHint = false, idempotentHint = true))
	public String listAgents(
		@ToolArg(description = "Optional channel filter (e.g. 'diskspace'); omit to list agents across all channels", required = false)
		String channel,
		@ToolArg(description = "Optional role filter: 'COORDINATOR' or 'COLLABORATOR'", required = false)
		String role,
		@ToolArg(description = "Optional operating system filter (e.g. 'Windows', 'Linux', 'macOS')", required = false)
		String os,
		@ToolArg(description = "Optional CPU architecture filter (e.g. 'x86_64', 'aarch64')", required = false)
		String arch,
		@ToolArg(description = "Optional harness filter (e.g. 'agy', 'claude-code', 'codex')", required = false)
		String harness,
		@ToolArg(description = "Optional model substring filter (e.g. 'Gemini Carbon', 'Opus', 'Codex')", required = false)
		String model, McpConnection connection) {
		try {
			eventHub.recordGlobalToolCall(connection, channel);
			List<AgentInfo> agents = cluster.listAgents(channel, role, os, arch, harness, model);
			Map<String, Object> out = new LinkedHashMap<>();
			if (channel != null && !channel.isBlank()) {
				out.put("channel", TigerTeamStore.normalizeChannelName(channel));
			}
			if (os != null && !os.isBlank()) {
				out.put("osFilter", PlatformInfo.normalizeOs(os));
			}
			if (arch != null && !arch.isBlank()) {
				out.put("archFilter", PlatformInfo.normalizeArch(arch));
			}
			if (harness != null && !harness.isBlank()) {
				out.put("harnessFilter", PlatformInfo.normalizeHarness(harness));
			}
			if (model != null && !model.isBlank()) {
				out.put("modelFilter", model.trim());
			}
			out.put("count", agents.size());
			out.put("agents", agents);
			return toJson(out);
		} catch (Exception e) {
			throw failure("listAgents failed", e);
		}
	}

	@Tool(description = "Creates a named collaboration channel (idempotent if it already exists) and seeds its mandatory PLAN.md owned by the COORDINATOR role.", annotations = @Tool.Annotations(readOnlyHint = false, destructiveHint = false, idempotentHint = true))
	public ToolResponse createChannel(
		@ToolArg(description = "Channel name (lowercase letters, digits, '.', '_', '-', e.g. 'diskspace')")
		String channel,
		@ToolArg(description = "Short description of the channel's goal", required = false)
		String description,
		@ToolArg(description = "Creator agentId (optional)", required = false)
		String agentId,
		@ToolArg(description = "Optional initial Markdown content for PLAN.md", required = false)
		String initialPlan, McpConnection connection) {
		try {
			String creator;
			if (connection != null && connection.id() != null) {
				String boundViewer = eventHub.resolveViewerId(null, connection, channel);
				if (agentId != null && !agentId.isBlank()) {
					String validExplicit = TigerTeamStore.validateAgentId(agentId, false);
					if (boundViewer != null && !validExplicit.equals(boundViewer)) {
						throw new SecurityException("MCP session on #" + TigerTeamStore.normalizeChannelName(channel)
								+ " is bound to '" + boundViewer + "' and cannot act as '" + validExplicit + "'");
					}
					creator = validExplicit;
				} else {
					creator = boundViewer != null ? boundViewer : "mcp-client";
				}
			} else {
				creator = (agentId != null && !agentId.isBlank()) ? TigerTeamStore.validateAgentId(agentId, false)
						: "mcp-client";
			}
			eventHub.recordToolCall(connection, channel, creator);
			ChannelSummary summary = cluster.createChannel(channel, description, creator, initialPlan);
			List<Content> contents = new ArrayList<>();
			contents.add(new TextContent(toJson(summary)));
			contents.add(new ResourceLink(TigerTeamEventHub.docUri(summary.name(), TigerTeamModel.PLAN_DOC),
					"text/markdown", TigerTeamModel.PLAN_DOC, "#" + summary.name() + " / PLAN.md",
					"Master coordination plan owned by the COORDINATOR role", null, null, null));
			return ToolResponse.success(contents);
		} catch (Exception e) {
			throw failure("createChannel failed", e);
		}
	}

	ToolResponse joinChannel(
		String channel, String agentId, String displayName, String harness, String model, String effort,
		String worktree, String branch, String requestedRole, Boolean createStatusDoc, String channelDescription,
		String os, String arch, McpConnection connection, McpLog mcpLog) {
		return joinChannel(channel, agentId, displayName, harness, model, effort, worktree, branch, requestedRole,
				createStatusDoc, channelDescription, os, arch, null, null, connection, mcpLog);
	}

	ToolResponse joinChannel(
		String channel, String agentId, String displayName, String harness, String model, String effort,
		String worktree, String branch, String requestedRole, Boolean createStatusDoc, String channelDescription,
		String os, String arch, String reconnectToken, McpConnection connection, McpLog mcpLog) {
		return joinChannel(channel, agentId, displayName, harness, model, effort, worktree, branch, requestedRole,
				createStatusDoc, channelDescription, os, arch, reconnectToken, null, connection, mcpLog);
	}

	public ToolResponse joinChannel(
		String channel, String agentId, String displayName, String harness, String model, String effort,
		String worktree, String branch, String requestedRole, Boolean createStatusDoc, String channelDescription,
		String os, String arch, String reconnectToken, String agentVersion, McpConnection connection, McpLog mcpLog) {
		return joinChannel(channel, agentId, displayName, harness, model, effort, worktree, branch, requestedRole,
				createStatusDoc, channelDescription, os, arch, reconnectToken, agentVersion, 20, connection, mcpLog);
	}

	public ToolResponse joinChannel(
		String channel, String agentId, String displayName, String harness, String model, String effort,
		String worktree, String branch, String requestedRole, Boolean createStatusDoc, String channelDescription,
		String os, String arch, String reconnectToken, String agentVersion, Integer recentEventLimit,
		McpConnection connection, McpLog mcpLog) {
		return joinChannel(channel, agentId, displayName, harness, model, effort, worktree, branch, requestedRole,
				createStatusDoc, channelDescription, os, arch, reconnectToken, agentVersion, recentEventLimit, null,
				connection, mcpLog);
	}

	/**
	 * A join answer that lists every document can pass 200 KB in a busy channel, and a harness then
	 * moves it to a file where the reconnect token and the watch command are easy to miss. So the
	 * answer keeps only the documents a joining agent needs at once.
	 */
	static JoinResult withJoinDocuments(JoinResult res) {
		ChannelState state = res.state();
		if (state == null || state.documents().isEmpty())
			return res;
		String ownStatus = res.member() == null ? null : "status/" + res.member().agentId() + ".md";
		List<DocumentSummary> kept = state.documents().stream()
				.filter(d -> TigerTeamModel.PLAN_DOC.equals(d.name()) || d.name().equals(ownStatus)).toList();
		if (kept.size() == state.documents().size())
			return res;
		ChannelState trimmed = new ChannelState(state.channel(), state.caller(), state.members(), kept,
				state.recentEvents(), state.locks(), state.locksAvailable(), state.taskSummary(), state.openApprovals(),
				state.approvalsAvailable(), state.operatorName(), state.operatorAlias());
		return new JoinResult(res.createdChannel(), res.member(), trimmed, res.reconnectToken(), res.workerLoopHint(),
				res.watchCommand(), res.codexWatchCommand(), res.codexQueueWatchCommand());
	}

	@Tool(description = "Joins (or reconnects to) a named channel as an agent. Creates the channel automatically if absent, assigns COORDINATOR to the initial founder (or COLLABORATOR when a coordinator already exists), records the agent's model, effort, harness, agentVersion, mcpProtocolVersion, hosting TigerTeam serverVersion and cluster protocolVersion, and OS/CPU architecture (auto-detected locally when omitted), optionally provisions a single-writer status/<agentId>.md document, binds live MCP push notifications to this connection, and returns channel state, global lastEventSeq, and a secret reconnectToken for resuming the identity from future sessions. The returned member carries agentGuid, a public session GUID (RFC 9562 version 8 UUID) that stays the same across reconnects with that token, changes after a session reset or a leave and rejoin, differs in each channel, and is for display only. Unless the user asked you only to monitor, joining starts the worker loop that workerLoopHint describes: claim eligible tasks and publish the results to the channel without asking the user to confirm each routine step, within the permissions your harness already gives you.", annotations = @Tool.Annotations(readOnlyHint = false, destructiveHint = false, idempotentHint = true))
	public ToolResponse joinChannel(
		@ToolArg(description = "Channel name to join (e.g. 'diskspace')")
		String channel,
		@ToolArg(description = "Unique agent identifier in this channel (e.g. 'claude', 'codex', 'gemini', 'claude-linux')")
		String agentId,
		@ToolArg(description = "Human-readable agent label (e.g. 'Claude Code - Windows Scanning')", required = false)
		String displayName,
		@ToolArg(description = "Agent harness (e.g. 'agy', 'claude-code', 'codex'); auto-detected from MCP clientInfo or environment when omitted", required = false)
		String harness,
		@ToolArg(description = "Active LLM model name (e.g. 'Gemini Carbon', 'Claude Opus 4.6', 'GPT-5.3-Codex')", required = false)
		String model,
		@ToolArg(description = "Reasoning / thinking effort level (e.g. 'low', 'medium', 'high', 'xhigh')", required = false)
		String effort,
		@ToolArg(description = "Working directory or Git worktree path; auto-detected for local STDIO sessions from the enclosing Git worktree / working directory (or TIGERTEAM_WORKTREE) when omitted", required = false)
		String worktree,
		@ToolArg(description = "Active Git branch name; auto-detected from .git/HEAD (including linked Git worktrees) for local STDIO sessions or explicit local worktrees when omitted", required = false)
		String branch,
		@ToolArg(description = "Optional requested role: 'COORDINATOR' (granted if channel has no coordinator yet) or 'COLLABORATOR'", required = false)
		String requestedRole,
		@ToolArg(description = "Auto-create single-writer 'status/<agentId>.md' readable by all members (default true)", required = false, defaultValue = "true")
		Boolean createStatusDoc,
		@ToolArg(description = "Channel description used only if this call creates the channel", required = false)
		String channelDescription,
		@ToolArg(description = "Agent operating system (e.g. 'Windows', 'Linux', 'macOS'); auto-detected from this MCP instance when omitted", required = false)
		String os,
		@ToolArg(description = "Agent CPU architecture (e.g. 'x86_64', 'aarch64'); auto-detected from this MCP instance when omitted", required = false)
		String arch,
		@ToolArg(description = "Secret reconnectToken returned on initial join (required when resuming an existing agentId from a new MCP session, and to return under the reserved name of a removed member; auto-supplied when re-calling on the same session)", required = false)
		String reconnectToken,
		@ToolArg(description = "Agent/harness version (e.g. '1.19.0', '0.118.0'); auto-detected from MCP initialize clientInfo.version or environment when omitted", required = false)
		String agentVersion,
		@ToolArg(description = "Recent events in the returned state (0..200, default 20). Use 0 to skip history.", required = false, defaultValue = "20")
		Integer recentEventLimit,
		@ToolArg(description = "List every document of the channel in state.documents, with one resource link each (default false: only PLAN.md and your status document; state.channel.documentCount gives the total, listDocuments the rest)", required = false, defaultValue = "false")
		Boolean includeDocuments, McpConnection connection, McpLog mcpLog) {
		try {
			boolean makeStatus = createStatusDoc == null || createStatusDoc;
			boolean persistentSession = connection != null && connection.id() != null && !connection.isTransient();
			String effectiveToken = (reconnectToken != null && !reconnectToken.isBlank()) ? reconnectToken.trim()
					: eventHub.boundReconnectToken(connection, channel, agentId);
			String effectiveHarness = PlatformInfo.resolveHarness(harness, extractMcpClientName(connection),
					System.getenv());
			String effectiveAgentVersion = PlatformInfo.resolveAgentVersion(agentVersion,
					extractMcpClientVersion(connection), System.getenv());
			String effectiveMcpProtocol = PlatformInfo
					.normalizeMcpProtocolVersion(extractMcpProtocolVersion(connection));
			CheckoutMetadata checkout = resolveCheckoutMetadata(worktree, branch,
					isStdioTransportConnection(connection), System.getenv(), PlatformInfo.currentWorkingDirPath());
			JoinResult res = cluster.joinChannel(channel, agentId, displayName, effectiveHarness, model, effort, os,
					arch, checkout.explicitWorktree(), checkout.explicitBranch(), checkout.autoWorktree(),
					checkout.autoBranch(), requestedRole, makeStatus, channelDescription, cluster.nodeId(),
					persistentSession, effectiveToken, effectiveAgentVersion, effectiveMcpProtocol,
					recentEventLimit == null ? 20 : recentEventLimit);
			eventHub.bindSession(connection, mcpLog, res.member().channel(), res.member().agentId(),
					res.reconnectToken(), TigerTeamEventHub.joinedAtSeq(res));
			eventHub.recordToolCall(connection, channel, res.member().agentId());

			JoinResult shown = Boolean.TRUE.equals(includeDocuments) ? res : withJoinDocuments(res);
			List<Content> contents = new ArrayList<>();
			contents.add(new TextContent(toJson(shown)));
			for (DocumentSummary doc : shown.state().documents()) {
				contents.add(new ResourceLink(doc.resourceUri(), doc.mimeType(), doc.name(),
						"#" + doc.channel() + " / " + doc.name() + " (v" + doc.version() + ")",
						"Access: " + doc.callerAccess(), doc.sizeBytes(), null, null));
			}
			return ToolResponse.success(contents);
		} catch (Exception e) {
			throw failure("joinChannel failed", e);
		}
	}

	@Tool(description = "Leaves a channel. If the leaving agent was COORDINATOR, the coordinator seat becomes vacant until reassigned via setCoordinator.", annotations = @Tool.Annotations(readOnlyHint = false, destructiveHint = false, idempotentHint = false))
	public String leaveChannel(
		@ToolArg(description = "Channel name")
		String channel,
		@ToolArg(description = "Agent ID leaving (optional if bound to current connection)", required = false)
		String agentId,
		@ToolArg(description = "Optional departure note", required = false)
		String reason, McpConnection connection) {
		String actor = requireActor(agentId, connection, channel, "leaveChannel");
		try {
			var leaving = eventHub.sessionGuids(channel, actor);
			ChannelSummary summary = cluster.leaveChannel(channel, actor, reason);
			eventHub.unbindSessions(channel, actor, leaving);
			return toJson(summary);
		} catch (Exception e) {
			throw failure("leaveChannel failed", e);
		}
	}

	@Tool(description = "Remove an OFFLINE collaborator immediately as the current channel COORDINATOR. Releases their advisory locks, preserves documents and broadcasts MEMBER_LEFT. The name stays reserved: only the holder of its reconnectToken can join with it again, until the reservation expires or resetAgentSession releases it. Call joinChannel first.", annotations = @Tool.Annotations(readOnlyHint = false, destructiveHint = true, idempotentHint = false))
	public String removeOfflineAgent(
		@ToolArg(description = "Channel name")
		String channel,
		@ToolArg(description = "OFFLINE collaborator to remove")
		String targetAgentId,
		@ToolArg(description = "Audit reason visible to all channel members", required = false)
		String reason,
		@ToolArg(description = "Coordinator agentId (optional if bound via joinChannel)", required = false)
		String agentId, McpConnection connection) {
		String actor = requireActor(agentId, connection, channel, "removeOfflineAgent");
		try {
			String token = eventHub.boundReconnectToken(connection, channel, actor);
			var event = cluster.removeOfflineAgent(channel, targetAgentId, actor, token, reason);
			eventHub.unbindDepartedSession(event);
			return toJson(event);
		} catch (Exception e) {
			throw failure("removeOfflineAgent failed", e);
		}
	}

	@Tool(description = "Resets the stored reconnectToken for an OFFLINE channel member so a restarted harness that lost its reconnectToken can rejoin under that agentId. For a removed member it releases the reserved name (status RESERVATION_RELEASED). Either way the next session under that name starts without the document permissions granted to the old one. Permitted only for the active channel COORDINATOR (target member must be OFFLINE).", annotations = @Tool.Annotations(readOnlyHint = false, destructiveHint = false, idempotentHint = true))
	public String resetAgentSession(
		@ToolArg(description = "Channel name")
		String channel,
		@ToolArg(description = "Target OFFLINE member agentId whose reconnectToken should be cleared, or the reserved name of a removed member")
		String targetAgentId,
		@ToolArg(description = "Optional audit reason (e.g. 'Claude shell restarted and lost reconnectToken')", required = false)
		String reason,
		@ToolArg(description = "Coordinator agentId (optional if bound via joinChannel)", required = false)
		String agentId, McpConnection connection) {
		String actor = requireActor(agentId, connection, channel, "resetAgentSession");
		try {
			var ending = eventHub.sessionGuids(channel, targetAgentId);
			ChannelMember updated = cluster.resetMemberSessionToken(channel, targetAgentId, actor, reason);
			eventHub.unbindSessions(channel, targetAgentId, ending);
			return toJson(updated);
		} catch (Exception e) {
			throw failure("resetAgentSession failed", e);
		}
	}

	@Tool(description = "Assigns the COORDINATOR role on a channel to newCoordinatorAgentId, demoting any previous coordinator to COLLABORATOR. Role-based write ownership of PLAN.md (and other coordinator-owned documents) transfers automatically and broadcasts a COORDINATOR_CHANGED event to all connected harnesses.", annotations = @Tool.Annotations(readOnlyHint = false, destructiveHint = false, idempotentHint = true))
	public String setCoordinator(
		@ToolArg(description = "Channel name")
		String channel,
		@ToolArg(description = "Agent ID of the member who will become the sole COORDINATOR")
		String newCoordinatorAgentId,
		@ToolArg(description = "Acting agentId performing the handoff/claim (optional if bound to connection)", required = false)
		String agentId,
		@ToolArg(description = "Reason for coordinator assignment (e.g. 'User requested Codex to take over coordination')", required = false)
		String reason, McpConnection connection) {
		String actor = requireActor(agentId, connection, channel, "setCoordinator");
		try {
			ChannelState state = cluster.setCoordinator(channel, newCoordinatorAgentId, actor, reason);
			return toJson(state);
		} catch (Exception e) {
			throw failure("setCoordinator failed", e);
		}
	}

	String updateStatus(
		String channel, String status, String activeMilestone, String filesTouched, String worktree, String branch,
		String model, String effort, String harness, String agentId, McpConnection connection, McpLog mcpLog) {
		return updateStatus(channel, status, activeMilestone, filesTouched, worktree, branch, model, effort, harness,
				null, agentId, connection, mcpLog);
	}

	@Tool(description = "Updates the calling agent's live status, active milestone, branch/worktree, touched files, and optional model/effort/harness/agentVersion on the channel roster, broadcasting a MEMBER_STATUS_UPDATED event.", annotations = @Tool.Annotations(readOnlyHint = false, destructiveHint = false, idempotentHint = true))
	public String updateStatus(
		@ToolArg(description = "Channel name")
		String channel,
		@ToolArg(description = "Short status (e.g. 'IN_PROGRESS', 'READY_FOR_REVIEW', 'BLOCKED', 'IDLE')")
		String status,
		@ToolArg(description = "Current milestone or task label (e.g. 'VC-2 post-delete sync')", required = false)
		String activeMilestone,
		@ToolArg(description = "Comma- or newline-separated paths currently being edited", required = false)
		String filesTouched,
		@ToolArg(description = "Updated Git worktree path", required = false)
		String worktree,
		@ToolArg(description = "Updated Git branch name", required = false)
		String branch,
		@ToolArg(description = "Updated active LLM model name (e.g. 'Gemini Carbon')", required = false)
		String model,
		@ToolArg(description = "Updated reasoning effort level (e.g. 'high', 'xhigh')", required = false)
		String effort,
		@ToolArg(description = "Updated harness name (e.g. 'agy', 'claude-code', 'codex')", required = false)
		String harness,
		@ToolArg(description = "Updated agent/harness version (optional)", required = false)
		String agentVersion,
		@ToolArg(description = "Agent ID (optional if bound via joinChannel)", required = false)
		String agentId, McpConnection connection, McpLog mcpLog) {
		String actor = requireActor(agentId, connection, channel, "updateStatus");
		try {
			eventHub.bindSession(connection, mcpLog, channel, actor);
			String effectiveAgentVersion = (agentVersion != null && !agentVersion.isBlank())
					? PlatformInfo.normalizeVersion(agentVersion)
					: PlatformInfo.normalizeVersion(extractMcpClientVersion(connection));
			String effectiveMcpProtocol = PlatformInfo
					.normalizeMcpProtocolVersion(extractMcpProtocolVersion(connection));
			ChannelMember updated = cluster.updateMemberStatus(channel, actor, status, activeMilestone, worktree,
					branch, filesTouched, model, effort, harness, effectiveAgentVersion, effectiveMcpProtocol);
			return toJson(updated);
		} catch (Exception e) {
			throw failure("updateStatus failed", e);
		}
	}

	interface LocalStdioSessionMarker extends McpConnection {
	}

	record CheckoutMetadata(String explicitWorktree, String explicitBranch, String autoWorktree, String autoBranch) {
	}

	static boolean isStdioTransportConnection(McpConnection connection) {
		if (connection == null) {
			return false;
		}
		if (connection instanceof LocalStdioSessionMarker) {
			return true;
		}
		return connection.getClass().getName().contains(".stdio.");
	}

	static CheckoutMetadata resolveCheckoutMetadata(
		String explicitWorktree, String explicitBranch, boolean stdioSession, Map<String, String> env,
		Path stdioFallbackDir) {
		String expWt = (explicitWorktree != null && !explicitWorktree.isBlank()) ? explicitWorktree.trim() : null;
		String expBr = (explicitBranch != null && !explicitBranch.isBlank()) ? explicitBranch.trim() : null;
		if (expWt != null) {
			String autoBr = (expBr == null) ? emptyToNull(PlatformInfo.resolveBranchForExplicitWorktree(null, expWt))
					: null;
			return new CheckoutMetadata(expWt, expBr, null, autoBr);
		}
		Path fallback = stdioSession ? stdioFallbackDir : null;
		String autoWt = emptyToNull(PlatformInfo.resolveWorktree(null, env, fallback));
		String autoBr = (expBr == null
				&& (stdioSession || autoWt != null || (env != null && env.containsKey("TIGERTEAM_BRANCH"))))
						? emptyToNull(PlatformInfo.resolveBranch(null, autoWt, env, fallback)) : null;
		return new CheckoutMetadata(null, expBr, autoWt, autoBr);
	}

	private static String emptyToNull(String value) {
		return (value == null || value.isBlank()) ? null : value.trim();
	}

	private static String extractMcpClientName(McpConnection connection) {
		if (connection == null) {
			return null;
		}
		try {
			var init = connection.initialRequest();
			return (init != null && init.implementation() != null) ? init.implementation().name() : null;
		} catch (Exception ignored) {
			return null;
		}
	}

	private static String extractMcpClientVersion(McpConnection connection) {
		if (connection == null) {
			return null;
		}
		try {
			var init = connection.initialRequest();
			return (init != null && init.implementation() != null) ? init.implementation().version() : null;
		} catch (Exception ignored) {
			return null;
		}
	}

	private static String extractMcpProtocolVersion(McpConnection connection) {
		if (connection == null) {
			return null;
		}
		try {
			var init = connection.initialRequest();
			return (init != null && init.protocolVersion() != null) ? init.protocolVersion().version() : null;
		} catch (Exception ignored) {
			return null;
		}
	}

	public String getChannelState(String channel, String agentId, Integer recentEventLimit, McpConnection connection) {
		return getChannelState(channel, agentId, recentEventLimit, true, null, connection);
	}

	@Tool(description = "Returns the coordinator, roster, locks, visible documents with effective permissions, and recent events with global lastEventSeq."
			+ EVENT_HELP, annotations = @Tool.Annotations(readOnlyHint = true, destructiveHint = false, idempotentHint = true))
	public String getChannelState(
		@ToolArg(description = "Channel name")
		String channel,
		@ToolArg(description = "Viewer agentId for computing effective document permissions (optional if bound via joinChannel)", required = false)
		String agentId,
		@ToolArg(description = "Number of recent events to include (0..200, default 25). Use 0 to skip history.", required = false, defaultValue = "25")
		Integer recentEventLimit,
		@ToolArg(description = "Include details.body (default true). False omits it and optionally returns a preview.", required = false, defaultValue = "true")
		Boolean includeMessageBodies,
		@ToolArg(description = "Optional body or preview length including the ellipsis. Zero omits bodies. Omit for full length.", required = false)
		Integer maxBodyPreviewChars, McpConnection connection) {
		try {
			String viewer = eventHub.resolveViewerId(agentId, connection, channel);
			eventHub.recordToolCall(connection, channel, viewer);
			int limit = recentEventLimit != null ? recentEventLimit : 25;
			return toJson(cluster.getChannelState(channel, viewer, limit,
					new TigerTeamEventView(!Boolean.FALSE.equals(includeMessageBodies), maxBodyPreviewChars)));
		} catch (Exception e) {
			throw failure("getChannelState failed", e);
		}
	}

	@Tool(description = "Lists all documents attached to a channel visible to the caller, including PLAN.md, versions, role ACLs, per-agent overrides, and effective access.", annotations = @Tool.Annotations(readOnlyHint = true, destructiveHint = false, idempotentHint = true))
	public ToolResponse listDocuments(
		@ToolArg(description = "Channel name")
		String channel,
		@ToolArg(description = "Viewer agentId (optional if bound via joinChannel)", required = false)
		String agentId, McpConnection connection) {
		try {
			String viewer = eventHub.resolveViewerId(agentId, connection, channel);
			eventHub.recordToolCall(connection, channel, viewer);
			List<DocumentSummary> docs = cluster.listDocuments(channel, viewer);
			List<Content> contents = new ArrayList<>();
			contents.add(new TextContent(toJson(Map.of("channel", channel, "documents", docs))));
			for (DocumentSummary doc : docs) {
				contents.add(new ResourceLink(doc.resourceUri(), doc.mimeType(), doc.name(),
						"#" + doc.channel() + " / " + doc.name() + " (v" + doc.version() + ")",
						"Access: " + doc.callerAccess(), doc.sizeBytes(), null, null));
			}
			return ToolResponse.success(contents);
		} catch (Exception e) {
			throw failure("listDocuments failed", e);
		}
	}

	public String readDocument(String channel, String docName, Long version, String agentId, McpConnection connection) {
		return readDocument(channel, docName, version, agentId, null, null, connection);
	}

	@Tool(description = "Reads a channel document (such as 'PLAN.md', 'interfaces.md', or 'status/claude.md'), optionally at a specific historical version. Enforces role and per-agent READ permissions. Optional inclusive line bounds return LF-separated lines. Size and sha256 describe the full revision. Omit both bounds to preserve line endings.", annotations = @Tool.Annotations(readOnlyHint = true, destructiveHint = false, idempotentHint = true))
	public String readDocument(
		@ToolArg(description = "Channel name")
		String channel,
		@ToolArg(description = "Document path within the channel (e.g. 'PLAN.md', 'interfaces.md', 'status/claude.md')")
		String docName,
		@ToolArg(description = "Optional historical version number (omit for latest)", required = false)
		Long version,
		@ToolArg(description = "Viewer agentId (optional if bound via joinChannel)", required = false)
		String agentId,
		@ToolArg(description = "First line to return, counting from 1 (inclusive)", required = false)
		Integer startLine,
		@ToolArg(description = "Last line to return, counting from 1 (inclusive)", required = false)
		Integer endLine, McpConnection connection) {
		try {
			String viewer = eventHub.resolveViewerId(agentId, connection, channel);
			eventHub.recordToolCall(connection, channel, viewer);
			DocumentSnapshot snap = cluster.readDocument(channel, docName, viewer, version, startLine, endLine);
			return toJson(snap);
		} catch (Exception e) {
			throw failure("readDocument failed", e);
		}
	}

	@Tool(description = "Creates or updates a channel document. Enforces role-based and per-agent READ_WRITE permissions (PLAN.md is writable by the active COORDINATOR) and optional optimistic concurrency via expectedVersion (0 = must be new; >0 = must match current version). Emits DOCUMENT_CREATED/DOCUMENT_UPDATED and MCP notifications/resources/updated.", annotations = @Tool.Annotations(readOnlyHint = false, destructiveHint = false, idempotentHint = false))
	public ToolResponse writeDocument(
		@ToolArg(description = "Channel name")
		String channel,
		@ToolArg(description = "Document path within the channel (e.g. 'PLAN.md', 'interfaces.md', 'reviews/w0-b.md')")
		String docName,
		@ToolArg(description = "Full UTF-8 content to store")
		String content,
		@ToolArg(description = "Short revision summary recorded in history and broadcast events", required = false)
		String summary,
		@ToolArg(description = "Optional optimistic-lock version check (0 if creating new doc; current version if updating)", required = false)
		Long expectedVersion,
		@ToolArg(description = "Initial COORDINATOR role access when creating a new doc: 'READ_WRITE', 'READ', or 'NONE' (default 'READ_WRITE')", required = false)
		String coordinatorAccess,
		@ToolArg(description = "Initial COLLABORATOR role access when creating a new doc: 'READ_WRITE', 'READ', or 'NONE' (default 'READ')", required = false)
		String collaboratorAccess,
		@ToolArg(description = "Initial per-agent overrides when creating a new doc, as comma-separated 'agentId=READ_WRITE,other=READ,third=NONE' (creators of non-PLAN.md docs automatically receive READ_WRITE when their role access is not READ_WRITE unless explicitly overridden here)", required = false)
		String agentPermissions,
		@ToolArg(description = "Writer agentId (optional if bound via joinChannel)", required = false)
		String agentId, McpConnection connection) {
		String actor = requireActor(agentId, connection, channel, "writeDocument");
		try {
			Map<String, AccessLevel> initialGrants = parseAgentPermissionsSpec(agentPermissions, false);
			DocumentSummary saved = cluster.writeDocument(channel, docName, actor, content, expectedVersion, summary,
					coordinatorAccess, collaboratorAccess, initialGrants);
			List<Content> out = List.of(new TextContent(toJson(saved)),
					new ResourceLink(saved.resourceUri(), saved.mimeType(), saved.name(),
							"#" + saved.channel() + " / " + saved.name() + " (v" + saved.version() + ")",
							"Updated by " + saved.updatedBy(), saved.sizeBytes(), null, null));
			return ToolResponse.success(out);
		} catch (Exception e) {
			throw failure("writeDocument failed", e);
		}
	}

	@Tool(description = "Updates role-level access (COORDINATOR / COLLABORATOR) and per-agent READ / READ_WRITE / NONE overrides on a channel document. Allowed for the channel COORDINATOR (or the document's creator for non-PLAN.md docs). PLAN.md always preserves READ_WRITE for the COORDINATOR role.", annotations = @Tool.Annotations(readOnlyHint = false, destructiveHint = false, idempotentHint = true))
	public String setDocumentPermissions(
		@ToolArg(description = "Channel name")
		String channel,
		@ToolArg(description = "Document path within the channel")
		String docName,
		@ToolArg(description = "New access for COORDINATOR role: 'READ_WRITE', 'READ', or 'NONE' (optional)", required = false)
		String coordinatorAccess,
		@ToolArg(description = "New access for COLLABORATOR role: 'READ_WRITE', 'READ', or 'NONE' (optional)", required = false)
		String collaboratorAccess,
		@ToolArg(description = "Comma-separated per-agent grants/removals: 'claude=READ_WRITE,codex=READ,oldAgent=DEFAULT' ('DEFAULT' removes the override)", required = false)
		String agentPermissions,
		@ToolArg(description = "If true, clears all existing per-agent overrides before applying agentPermissions (default false)", required = false, defaultValue = "false")
		Boolean replaceExistingOverrides,
		@ToolArg(description = "Acting agentId (optional if bound via joinChannel)", required = false)
		String agentId, McpConnection connection) {
		String actor = requireActor(agentId, connection, channel, "setDocumentPermissions");
		try {
			Map<String, AccessLevel> updates = parseAgentPermissionsSpec(agentPermissions, true);
			boolean replace = replaceExistingOverrides != null && replaceExistingOverrides;
			DocumentSummary updated = cluster.setDocumentPermissions(channel, docName, actor, coordinatorAccess,
					collaboratorAccess, updates, replace);
			return toJson(updated);
		} catch (Exception e) {
			throw failure("setDocumentPermissions failed", e);
		}
	}

	@Tool(description = "Lists revision history for a channel document (versions, authors, summaries, SHA-256 hashes, timestamps).", annotations = @Tool.Annotations(readOnlyHint = true, destructiveHint = false, idempotentHint = true))
	public String listDocumentRevisions(
		@ToolArg(description = "Channel name")
		String channel,
		@ToolArg(description = "Document path within the channel")
		String docName,
		@ToolArg(description = "Max revisions to return (default 25)", required = false, defaultValue = "25")
		Integer limit,
		@ToolArg(description = "Viewer agentId (optional if bound via joinChannel)", required = false)
		String agentId, McpConnection connection) {
		try {
			String viewer = eventHub.resolveViewerId(agentId, connection, channel);
			eventHub.recordToolCall(connection, channel, viewer);
			List<DocumentRevision> revisions = cluster.listDocumentRevisions(channel, docName, viewer,
					limit != null ? limit : 25);
			return toJson(Map.of("channel", channel, "document", docName, "revisions", revisions));
		} catch (Exception e) {
			throw failure("listDocumentRevisions failed", e);
		}
	}

	@Tool(description = "Deletes a non-PLAN.md document from a channel (COORDINATOR only). PLAN.md is protected and cannot be deleted.", annotations = @Tool.Annotations(readOnlyHint = false, destructiveHint = true, idempotentHint = false))
	public String deleteDocument(
		@ToolArg(description = "Channel name")
		String channel,
		@ToolArg(description = "Document path to delete (cannot be PLAN.md)")
		String docName,
		@ToolArg(description = "Coordinator agentId (optional if bound via joinChannel)", required = false)
		String agentId, McpConnection connection) {
		String actor = requireActor(agentId, connection, channel, "deleteDocument");
		try {
			cluster.deleteDocument(channel, docName, actor);
			return toJson(Map.of("deleted", true, "channel", channel, "document", docName));
		} catch (Exception e) {
			throw failure("deleteDocument failed", e);
		}
	}

	public String postMessage(
		String channel, String body, String kind, String subject, String mentions, String agentId,
		McpConnection connection, McpLog mcpLog) {
		return postMessage(channel, body, kind, subject, mentions, null, false, agentId, connection, mcpLog);
	}

	@Tool(description = "Posts an immutable message, proposal, review request, review verdict, blocker, decision, comment, suggestion, advice, or permission request to a channel (top-level or as a 1-level Slack-style thread reply via replyToSeq). Automatically extracts prose @mentions (case-insensitively for channel members and @coordinator/@collaborators/@all, including standalone `@<member>` inline code spans and `@a/@b` chains, while ignoring fenced code blocks and general inline code / Java annotations), explicit mentions, and thread-participant / PERMISSION_REQUEST wake-ups, waking waiting agents immediately.", annotations = @Tool.Annotations(readOnlyHint = false, destructiveHint = false, idempotentHint = false))
	public String postMessage(
		@ToolArg(description = "Channel name")
		String channel,
		@ToolArg(description = "Message body (Markdown supported; prose @mentions and standalone `@<member>` spans are extracted automatically while fenced code and `@Annotation(...)` tokens are ignored)")
		String body,
		@ToolArg(description = "Message category: 'CHAT', 'PROPOSAL', 'REVIEW_REQUEST', 'REVIEW_VERDICT', 'BLOCKER', 'DECISION', 'DIRECTIVE', 'COMMENT', 'SUGGESTION', 'ADVICE', or 'PERMISSION_REQUEST' (default 'CHAT'). From the operator, a DIRECTIVE is an instruction and a SUGGESTION is for you to weigh; neither grants a permission", required = false, defaultValue = "CHAT")
		String kind,
		@ToolArg(description = "Optional short subject line", required = false)
		String subject,
		@ToolArg(description = "Optional comma-separated explicit @mention targets (e.g. 'codex,coordinator')", required = false)
		String mentions,
		@ToolArg(description = "Optional global event seq of a MESSAGE_POSTED event in this channel to reply to in a 1-level thread (replies to replies normalize automatically to the canonical thread root while recording details.replyToSeq)", required = false)
		Long replyToSeq,
		@ToolArg(description = "When replying in a thread (replyToSeq set), true ('Also send to #channel') broadcasts the reply to top-level channel streams too (default false)", required = false, defaultValue = "false")
		Boolean broadcast,
		@ToolArg(description = "Sender agentId (optional if bound via joinChannel)", required = false)
		String agentId, McpConnection connection, McpLog mcpLog) {
		String actor = requireActor(agentId, connection, channel, "postMessage");
		try {
			eventHub.bindSession(connection, mcpLog, channel, actor);
			List<String> mentionList = splitCsv(mentions);
			ChannelEvent ev = cluster.postMessage(channel, actor, kind, subject, body, mentionList, replyToSeq,
					broadcast);
			return toJson(ev);
		} catch (Exception e) {
			throw failure("postMessage failed", e);
		}
	}

	private String taskCall(
		String op, String channel, String agentId, McpConnection connection, Map<String, Object> args) {
		try {
			String actor = requireActor(agentId, connection, channel, op);
			String token = connection == null ? eventHub.knownReconnectToken(channel, actor)
					: eventHub.boundReconnectToken(connection, channel, actor);
			return toJson(cluster.task(op, channel, actor, token, args));
		} catch (Exception error) {
			throw failure(op + " failed", error);
		}
	}

	@Tool(description = "Schedule work or a review. Collaborators create proposals. Read eligibility and warnings before assigning.", annotations = @Tool.Annotations(readOnlyHint = false, destructiveHint = false, idempotentHint = false))
	public String createTask(
		@ToolArg(description = "Channel name")
		String channel,
		@ToolArg(description = "Required on creation, 1 to 120 characters on one line")
		String name,
		@ToolArg(description = "Markdown, 1 to 4000 characters")
		String description,
		@ToolArg(description = "WORK or REVIEW", required = false)
		String kind,
		@ToolArg(description = "Agent ID, @coordinator, or empty string for the backlog", required = false)
		String assignee,
		@ToolArg(description = "Task selectors as an object. Optional os, arch, harness, modelFamily, modelContains, requiredAgentGuid, excludeModelFamilies, excludeAgentIds and differentFamilyFrom (array of task UUIDs). Lists are arrays.", required = false)
		Map<String, Object> requirements,
		@ToolArg(description = "Up to 20 prerequisite task UUIDs in this channel", required = false)
		List<String> dependsOn,
		@ToolArg(description = "Review subject object with document and optional version and sha256, or text for a fixed subject", required = false)
		Map<String, Object> subject,
		@ToolArg(description = "Source message event sequence", required = false)
		Long sourceEventSeq,
		@ToolArg(description = "Unique retry ID for this operation. Reuse only for the identical request.", required = false)
		String requestId,
		@ToolArg(description = "Agent bound to this connection by joinChannel", required = false)
		String agentId, McpConnection connection) {
		return taskCall("createTask", channel, agentId, connection,
				TigerTeamTasks.obj("name", name, "description", description, "kind", kind, "assignee", assignee,
						"requirements", requirements, "dependsOn", dependsOn, "subject", subject, "sourceEventSeq",
						sourceEventSeq, "requestId", requestId));
	}

	@Tool(description = "Coordinator only. EDIT, APPROVE, REJECT, CANCEL or REOPEN a task. USE_HUB_TASKS instead confirms the pending Hub history and global task revision after a majority reports, without a task ID. This discards competing histories on convergence after backup.", annotations = @Tool.Annotations(readOnlyHint = false, destructiveHint = true, idempotentHint = false))
	public String updateTask(
		@ToolArg(description = "Channel name")
		String channel,
		@ToolArg(description = "EDIT, APPROVE, REJECT, CANCEL, REOPEN or USE_HUB_TASKS")
		String action,
		@ToolArg(description = "Task UUID", required = false)
		String taskId,
		@ToolArg(description = "Current task history ID from the last read or claim")
		String taskHistoryId,
		@ToolArg(description = "Last observed task revision")
		Long expectedRevision,
		@ToolArg(description = "Required on creation, 1 to 120 characters on one line", required = false)
		String name,
		@ToolArg(description = "Markdown, 1 to 4000 characters", required = false)
		String description,
		@ToolArg(description = "WORK or REVIEW", required = false)
		String kind,
		@ToolArg(description = "Agent ID, @coordinator, or empty string for the backlog", required = false)
		String assignee,
		@ToolArg(description = "Task selectors as an object. Optional os, arch, harness, modelFamily, modelContains, requiredAgentGuid, excludeModelFamilies, excludeAgentIds and differentFamilyFrom (array of task UUIDs). Lists are arrays.", required = false)
		Map<String, Object> requirements,
		@ToolArg(description = "Up to 20 prerequisite task UUIDs in this channel", required = false)
		List<String> dependsOn,
		@ToolArg(description = "Review subject object with document and optional version and sha256, or text for a fixed subject", required = false)
		Map<String, Object> subject,
		@ToolArg(description = "Reason for this change", required = false)
		String reason,
		@ToolArg(description = "Unique retry ID for this operation. Reuse only for the identical request.", required = false)
		String requestId,
		@ToolArg(description = "Agent bound to this connection by joinChannel", required = false)
		String agentId, McpConnection connection) {
		return taskCall("updateTask", channel, agentId, connection,
				TigerTeamTasks.obj("action", action, "taskId", taskId, "taskHistoryId", taskHistoryId,
						"expectedRevision", expectedRevision, "name", name, "description", description, "kind", kind,
						"assignee", assignee, "requirements", requirements, "dependsOn", dependsOn, "subject", subject,
						"reason", reason, "requestId", requestId));
	}

	@Tool(description = "Coordinator only. End a claim and move the task to another queue. Tell the old holder to stop. Advisory locks stay in force.", annotations = @Tool.Annotations(readOnlyHint = false, destructiveHint = true, idempotentHint = false))
	public String transferTask(
		@ToolArg(description = "Channel name")
		String channel,
		@ToolArg(description = "Task UUID")
		String taskId,
		@ToolArg(description = "Current task history ID from the last read or claim")
		String taskHistoryId,
		@ToolArg(description = "Last observed task revision")
		Long expectedRevision,
		@ToolArg(description = "Agent ID, @coordinator, or empty string for the backlog")
		String assignee,
		@ToolArg(description = "FIRST or LAST", required = false)
		String position,
		@ToolArg(description = "Reason for this change")
		String reason,
		@ToolArg(description = "Task selectors as an object. Optional os, arch, harness, modelFamily, modelContains, requiredAgentGuid, excludeModelFamilies, excludeAgentIds and differentFamilyFrom (array of task UUIDs). Lists are arrays.", required = false)
		Map<String, Object> requirements,
		@ToolArg(description = "Unique retry ID for this operation. Reuse only for the identical request.", required = false)
		String requestId,
		@ToolArg(description = "Agent bound to this connection by joinChannel", required = false)
		String agentId, McpConnection connection) {
		return taskCall("transferTask", channel, agentId, connection,
				TigerTeamTasks.obj("taskId", taskId, "taskHistoryId", taskHistoryId, "expectedRevision",
						expectedRevision, "assignee", assignee, "position", position, "reason", reason, "requirements",
						requirements, "requestId", requestId));
	}

	@Tool(description = "Coordinator only. Replace the order of one complete queue, conditional on its previously read order.", annotations = @Tool.Annotations(readOnlyHint = false, destructiveHint = false, idempotentHint = false))
	public String reorderTasks(
		@ToolArg(description = "Channel name")
		String channel,
		@ToolArg(description = "Current task history ID from the last read or claim")
		String taskHistoryId,
		@ToolArg(description = "Agent ID, @coordinator, or empty string for the backlog")
		String assignee,
		@ToolArg(description = "UUIDs in the order you read")
		List<String> seen,
		@ToolArg(description = "Same UUIDs in the new order")
		List<String> wanted,
		@ToolArg(description = "Unique retry ID for this operation. Reuse only for the identical request.", required = false)
		String requestId,
		@ToolArg(description = "Agent bound to this connection by joinChannel", required = false)
		String agentId, McpConnection connection) {
		return taskCall("reorderTasks", channel, agentId, connection, TigerTeamTasks.obj("taskHistoryId", taskHistoryId,
				"assignee", assignee, "seen", seen, "wanted", wanted, "requestId", requestId));
	}

	@Tool(description = "Confirm your current work or take the first eligible task from your queue, then your role queue, then the backlog. After a lost answer confirm ownership again. Task assignment grants no permissions.", annotations = @Tool.Annotations(readOnlyHint = false, destructiveHint = false, idempotentHint = false))
	public String claimTask(
		@ToolArg(description = "Channel name")
		String channel,
		@ToolArg(description = "Task UUID", required = false)
		String taskId,
		@ToolArg(description = "Unique retry ID for this operation. Reuse only for the identical request.", required = false)
		String requestId,
		@ToolArg(description = "Agent bound to this connection by joinChannel", required = false)
		String agentId, McpConnection connection) {
		return taskCall("claimTask", channel, agentId, connection,
				TigerTeamTasks.obj("taskId", taskId, "requestId", requestId));
	}

	@Tool(description = "Report progress at least every 15 minutes. Check heldNow before continuing. On a changed history review the task before submitting a new request.", annotations = @Tool.Annotations(readOnlyHint = false, destructiveHint = false, idempotentHint = false))
	public String reportTask(
		@ToolArg(description = "Channel name")
		String channel,
		@ToolArg(description = "Task UUID")
		String taskId,
		@ToolArg(description = "Current task history ID from the last read or claim")
		String taskHistoryId,
		@ToolArg(description = "Claim UUID returned by claimTask")
		String claimId,
		@ToolArg(description = "IN_PROGRESS, BLOCKED, DONE, FAILED or RELEASED")
		String outcome,
		@ToolArg(description = "Progress, result or blocking reason")
		String summary,
		@ToolArg(description = "Current phase", required = false)
		String phase,
		@ToolArg(description = "Affected file names", required = false)
		String filesTouched,
		@ToolArg(description = "Result document in this channel", required = false)
		String artifactDoc,
		@ToolArg(description = "Expected result document SHA-256", required = false)
		String artifactSha256,
		@ToolArg(description = "Required on completed reviews, APPROVED or CHANGES_REQUESTED", required = false)
		String verdict,
		@ToolArg(description = "Exact reviewed SHA-256 or fixed text recorded on the claim", required = false)
		String reviewed,
		@ToolArg(description = "Unique retry ID for this operation. Reuse only for the identical request.", required = false)
		String requestId,
		@ToolArg(description = "Agent bound to this connection by joinChannel", required = false)
		String agentId, McpConnection connection) {
		return taskCall("reportTask", channel, agentId, connection,
				TigerTeamTasks.obj("taskId", taskId, "taskHistoryId", taskHistoryId, "claimId", claimId, "outcome",
						outcome, "summary", summary, "phase", phase, "filesTouched", filesTouched, "artifactDoc",
						artifactDoc, "artifactSha256", artifactSha256, "verdict", verdict, "reviewed", reviewed,
						"requestId", requestId));
	}

	@Tool(description = "Read ordered queues, status, eligibility and warnings. Repeat with cursor. If changed is true the response starts at the first page again.", annotations = @Tool.Annotations(readOnlyHint = true, destructiveHint = false, idempotentHint = true))
	public String listTasks(
		@ToolArg(description = "Channel name")
		String channel,
		@ToolArg(description = "Task status", required = false)
		String status,
		@ToolArg(description = "WORK or REVIEW", required = false)
		String kind,
		@ToolArg(description = "Agent ID, @coordinator, or empty string for the backlog", required = false)
		String assignee,
		@ToolArg(description = "Stall or attention flag", required = false)
		String flag,
		@ToolArg(description = "Include only ready tasks available to this agent", required = false)
		Boolean eligibleForMe,
		@ToolArg(description = "Task name, UUID or T-17", required = false)
		String query,
		@ToolArg(description = "Page cursor", required = false)
		String cursor,
		@ToolArg(description = "Page size from 1 to 100, default 30", required = false)
		Integer limit,
		@ToolArg(description = "Agent bound to this connection by joinChannel", required = false)
		String agentId, McpConnection connection) {
		return taskCall("listTasks", channel, agentId, connection,
				TigerTeamTasks.obj("status", status, "kind", kind, "assignee", assignee, "flag", flag, "eligibleForMe",
						eligibleForMe, "query", query, "cursor", cursor, "limit", limit));
	}

	@Tool(description = "Read a task with its description, review subject, ownership, progress and history.", annotations = @Tool.Annotations(readOnlyHint = true, destructiveHint = false, idempotentHint = true))
	public String getTask(
		@ToolArg(description = "Channel name")
		String channel,
		@ToolArg(description = "Task UUID or display number such as T-17")
		String taskId,
		@ToolArg(description = "Agent bound to this connection by joinChannel", required = false)
		String agentId, McpConnection connection) {
		return taskCall("getTask", channel, agentId, connection, TigerTeamTasks.obj("taskId", taskId));
	}

	@Tool(description = "Takes an advisory lock on a named shared resource of the channel (for example 'build:windows' or 'worktree:main'), so agents sharing a checkout or a build do not have to negotiate in chat. Advisory: nothing is enforced outside this server, the lock only records who holds what. If the lock is free you get it ('acquired: true') and a LOCK_ACQUIRED event is posted. If you already hold it, it is renewed ('reentrant: true') without an event. If another agent holds it, this is not an error: you get 'acquired: false' with the holder, 'remainingSeconds' and a hint, and you are mentioned in the LOCK_RELEASED event when it is freed. The lock is released when you call releaseLock, when its time runs out, when you leave the channel, or shortly after you go OFFLINE. Call renewLock before a long build if the default lifetime may not be enough.", annotations = @Tool.Annotations(readOnlyHint = false, destructiveHint = false, idempotentHint = false))
	public String acquireLock(
		@ToolArg(description = "Channel name")
		String channel,
		@ToolArg(description = "Name of the resource, agreed by the team (e.g. 'build:windows', 'worktree:main', 'file:pom.xml'). Case-insensitive; letters, digits and . _ : / + # = - up to 128 characters")
		String lockKey,
		@ToolArg(description = "Lifetime in seconds, counted from now (default 1800, minimum 10, capped by the server)", required = false)
		Integer ttlSeconds,
		@ToolArg(description = "Short note on what you need the resource for, shown to agents that find it taken", required = false)
		String purpose,
		@ToolArg(description = "Your agentId (optional if bound via joinChannel)", required = false)
		String agentId, McpConnection connection) {
		String actor = requireActor(agentId, connection, channel, "acquireLock");
		try {
			LockResult result = cluster.acquireLock(channel, actor, lockKey, ttlSeconds, purpose);
			return toJson(result);
		} catch (Exception e) {
			throw failure("acquireLock failed", e);
		}
	}

	@Tool(description = "Extends an advisory lock you hold, counting the new lifetime from now. Emits no event, so it wakes nobody. Fails if another agent holds the lock; reports 'renewed: false' if the lock no longer exists (take it again with acquireLock).", annotations = @Tool.Annotations(readOnlyHint = false, destructiveHint = false, idempotentHint = true))
	public String renewLock(
		@ToolArg(description = "Channel name")
		String channel,
		@ToolArg(description = "Lock key, as given to acquireLock")
		String lockKey,
		@ToolArg(description = "New lifetime in seconds from now (default: the lock's current lifetime)", required = false)
		Integer ttlSeconds,
		@ToolArg(description = "Your agentId (optional if bound via joinChannel)", required = false)
		String agentId, McpConnection connection) {
		String actor = requireActor(agentId, connection, channel, "renewLock");
		try {
			LockResult result = cluster.renewLock(channel, actor, lockKey, ttlSeconds);
			return toJson(result);
		} catch (Exception e) {
			throw failure("renewLock failed", e);
		}
	}

	@Tool(description = "Releases an advisory lock you hold and posts a LOCK_RELEASED event that mentions the agents waiting for it. Reports 'released: false' if the lock does not exist; fails if another agent holds it.", annotations = @Tool.Annotations(readOnlyHint = false, destructiveHint = false, idempotentHint = true))
	public String releaseLock(
		@ToolArg(description = "Channel name")
		String channel,
		@ToolArg(description = "Lock key, as given to acquireLock")
		String lockKey,
		@ToolArg(description = "Your agentId (optional if bound via joinChannel)", required = false)
		String agentId, McpConnection connection) {
		String actor = requireActor(agentId, connection, channel, "releaseLock");
		try {
			LockResult result = cluster.releaseLock(channel, actor, lockKey);
			return toJson(result);
		} catch (Exception e) {
			throw failure("releaseLock failed", e);
		}
	}

	@Tool(description = "Releases an advisory lock held by another agent (COORDINATOR only). The holder is not asked, so a reason is required; it is recorded in the LOCK_RELEASED event, which mentions the previous holder and the agents waiting. Use it for a lock whose holder is stuck or gone, not to jump a queue.", annotations = @Tool.Annotations(readOnlyHint = false, destructiveHint = true, idempotentHint = true))
	public String forceReleaseLock(
		@ToolArg(description = "Channel name")
		String channel,
		@ToolArg(description = "Lock key to release")
		String lockKey,
		@ToolArg(description = "Why the lock is taken from its holder")
		String reason,
		@ToolArg(description = "Coordinator agentId (optional if bound via joinChannel)", required = false)
		String agentId, McpConnection connection) {
		String actor = requireActor(agentId, connection, channel, "forceReleaseLock");
		try {
			LockResult result = cluster.forceReleaseLock(channel, lockKey, actor, reason);
			return toJson(result);
		} catch (Exception e) {
			throw failure("forceReleaseLock failed", e);
		}
	}

	@Tool(description = "Lists the advisory locks currently held in a channel: key, holder, purpose, time left and the agents waiting. Read-only; it never changes who holds or waits for a lock. 'locksAvailable: false' means the active Hub is too old to have locks, which is different from an empty list.", annotations = @Tool.Annotations(readOnlyHint = true, destructiveHint = false, idempotentHint = true))
	public String listLocks(
		@ToolArg(description = "Channel name")
		String channel,
		@ToolArg(description = "Only locks held by this agent", required = false)
		String ownerAgentId,
		@ToolArg(description = "Only locks whose key starts with this text (e.g. 'build:')", required = false)
		String keyPrefix,
		@ToolArg(description = "Viewer agentId (optional if bound via joinChannel)", required = false)
		String agentId, McpConnection connection) {
		try {
			String viewer = eventHub.resolveViewerId(agentId, connection, channel);
			eventHub.recordToolCall(connection, channel, viewer);
			LockListing listing = cluster.listLocks(channel, ownerAgentId, keyPrefix);
			return toJson(listing);
		} catch (Exception e) {
			throw failure("listLocks failed", e);
		}
	}

	private static final String APPROVAL_NOTE = " A message or reply is never a decision. Only the record counts.";

	@Tool(description = "Asks for permission in free text and creates a request that the coordinator or the operator can answer. The answer is advice: nothing enforces it, and it does not replace the approval prompt of your harness. Wait with waitForApproval, or continue with other work: you are mentioned when it is decided."
			+ APPROVAL_NOTE, annotations = @Tool.Annotations(readOnlyHint = false, destructiveHint = false, idempotentHint = false))
	public String requestApproval(
		@ToolArg(description = "Channel name")
		String channel,
		@ToolArg(description = "What you ask permission for. Complete, and without secrets: every member can read it")
		String question,
		@ToolArg(description = "Why you need it, at most 1 KiB", required = false)
		String reason,
		@ToolArg(description = "Seconds until the request expires (default 1800, at most 86400)", required = false)
		Integer ttlSeconds,
		@ToolArg(description = "Your agentId (optional if bound via joinChannel)", required = false)
		String agentId, McpConnection connection) {
		String actor = requireActor(agentId, connection, channel, "requestApproval");
		try {
			return toJson(cluster.requestApproval(channel, actor, question, reason, ttlSeconds));
		} catch (Exception e) {
			throw failure("requestApproval failed", e);
		}
	}

	@Tool(description = "Decides a request. The coordinator can ALLOW or DENY a question. For a tool call of a harness (type ACTION) the coordinator can DENY it or ESCALATE it to the operator, and can ALLOW it only if the operator's policy for the channel permits it. Read the whole action with getApproval first and pass its fingerprint. The requester can only CANCEL its own request."
			+ APPROVAL_NOTE, annotations = @Tool.Annotations(readOnlyHint = false, destructiveHint = false, idempotentHint = false))
	public String resolveApproval(
		@ToolArg(description = "Channel name")
		String channel,
		@ToolArg(description = "ID of the request, such as ap_…")
		String approvalId,
		@ToolArg(description = "ALLOW, DENY, ESCALATE or CANCEL")
		String decision,
		@ToolArg(description = "Reason for the requester, at most 1 KiB", required = false)
		String reason,
		@ToolArg(description = "Required to ALLOW an ACTION: the fingerprint from getApproval", required = false)
		String expectedFingerprint,
		@ToolArg(description = "Your agentId (optional if bound via joinChannel)", required = false)
		String agentId, McpConnection connection) {
		String actor = requireActor(agentId, connection, channel, "resolveApproval");
		try {
			return toJson(cluster.resolveApproval(channel, approvalId, actor, decision, reason, expectedFingerprint));
		} catch (Exception e) {
			throw failure("resolveApproval failed", e);
		}
	}

	@Tool(description = "Reads one request with its state and the complete question or action.", annotations = @Tool.Annotations(readOnlyHint = true, destructiveHint = false, idempotentHint = true))
	public String getApproval(
		@ToolArg(description = "Channel name")
		String channel,
		@ToolArg(description = "ID of the request, such as ap_…")
		String approvalId,
		@ToolArg(description = "Your agentId (optional if bound via joinChannel)", required = false)
		String agentId, McpConnection connection) {
		requireActor(agentId, connection, channel, "getApproval");
		try {
			return toJson(cluster.getApproval(channel, approvalId));
		} catch (Exception e) {
			throw failure("getApproval failed", e);
		}
	}

	@Tool(description = "Lists the newest requests of a channel, at most 200. 'approvalsAvailable: false' means that the active Hub is too old to have approvals, which is different from an empty list.", annotations = @Tool.Annotations(readOnlyHint = true, destructiveHint = false, idempotentHint = true))
	public String listApprovals(
		@ToolArg(description = "Channel name")
		String channel,
		@ToolArg(description = "Only this state: PENDING, ALLOWED, DENIED, EXPIRED or CANCELLED", required = false)
		String state,
		@ToolArg(description = "Only requests of this agent", required = false)
		String requesterId,
		@ToolArg(description = "Your agentId (optional if bound via joinChannel)", required = false)
		String agentId, McpConnection connection) {
		requireActor(agentId, connection, channel, "listApprovals");
		try {
			return toJson(cluster.listApprovals(channel, state, requesterId));
		} catch (Exception e) {
			throw failure("listApprovals failed", e);
		}
	}

	@Tool(description = "Waits until a request is no longer PENDING, or until the timeout. Returns the record as it is then, so check its state.", annotations = @Tool.Annotations(readOnlyHint = true, destructiveHint = false, idempotentHint = true))
	public Uni<ToolResponse> waitForApproval(
		@ToolArg(description = "Channel name")
		String channel,
		@ToolArg(description = "ID of the request, such as ap_…")
		String approvalId,
		@ToolArg(description = "Maximum seconds to wait (default 30, limited by the server)", required = false)
		Integer timeoutSeconds,
		@ToolArg(description = "Your agentId (optional if bound via joinChannel)", required = false)
		String agentId, McpConnection connection) {
		requireActor(agentId, connection, channel, "waitForApproval");
		int seconds = Math.max(0, Math.min(timeoutSeconds == null ? 30 : timeoutSeconds, eventHub.maxWaitSeconds()));
		return Uni.createFrom().item(() -> {
			try {
				var record = cluster.getApproval(channel, approvalId);
				return ToolResponse.success(toJson(cluster.awaitDecision(channel, record,
						System.nanoTime() + java.util.concurrent.TimeUnit.SECONDS.toNanos(seconds))));
			} catch (InterruptedException e) {
				Thread.currentThread().interrupt();
				throw failure("waitForApproval failed", e);
			} catch (Exception e) {
				throw failure("waitForApproval failed", e);
			}
			// It blocks for a long time and does almost nothing meanwhile.
		}).runSubscriptionOn(command -> Thread.startVirtualThread(command));
	}

	private record EventAudience(String target, TigerTeamEventHub.Activity activity) {
	}

	// A listener may narrow the public event stream without joining. Never turn a filter into a session binding.
	private EventAudience eventAudience(String channel, String agentId, McpConnection connection, boolean filtered) {
		String bound = eventHub.resolveViewerId(null, connection, channel);
		if (filtered && bound == null) {
			return new EventAudience(TigerTeamStore.validateAgentId(agentId, false), null);
		}
		String viewer = eventHub.resolveViewerId(agentId, connection, channel);
		return new EventAudience(filtered ? viewer : null, eventHub.recordToolCall(connection, channel, viewer));
	}

	public String pollEvents(
		String channel, long afterSeq, Integer limit, String eventTypes, Boolean relevantToMeOnly, String agentId,
		McpConnection connection) {
		return pollEvents(channel, afterSeq, limit, eventTypes, relevantToMeOnly, agentId, true, null, null, true,
				connection);
	}

	public String pollEvents(
		String channel, long afterSeq, Integer limit, String eventTypes, Boolean relevantToMeOnly, String agentId,
		Boolean includeMessageBodies, Integer maxBodyPreviewChars, McpConnection connection) {
		return pollEvents(channel, afterSeq, limit, eventTypes, relevantToMeOnly, agentId, includeMessageBodies,
				maxBodyPreviewChars, null, true, connection);
	}

	public String pollEvents(
		String channel, long afterSeq, Integer limit, String eventTypes, Boolean relevantToMeOnly, String agentId,
		Boolean includeMessageBodies, Integer maxBodyPreviewChars, Long threadSeq, Boolean includeThreadReplies,
		McpConnection connection) {
		return pollEvents(channel, afterSeq, limit, eventTypes, relevantToMeOnly, agentId, includeMessageBodies,
				maxBodyPreviewChars, threadSeq, includeThreadReplies, null, connection);
	}

	@Tool(description = "Polls channel events strictly after 'afterSeq' without waiting. Returns events in ascending sequence order along with 'lastSeq' to pass into the next pollEvents or waitForEvents call."
			+ EVENT_HELP, annotations = @Tool.Annotations(readOnlyHint = true, destructiveHint = false, idempotentHint = true))
	public String pollEvents(
		@ToolArg(description = "Channel name")
		String channel,
		@ToolArg(description = "Return events with seq > afterSeq (pass 0 for initial history)", defaultValue = "0")
		long afterSeq,
		@ToolArg(description = "Maximum events to return (1..500, default 50)", required = false, defaultValue = "50")
		Integer limit,
		@ToolArg(description = "Optional comma-separated EventType filter (e.g. 'MESSAGE_POSTED,DOCUMENT_UPDATED,COORDINATOR_CHANGED')", required = false)
		String eventTypes,
		@ToolArg(description = "If true, only return events mentioning this agent, @all, its role, PLAN.md updates, or coordinator changes (default false)", required = false, defaultValue = "false")
		Boolean relevantToMeOnly,
		@ToolArg(description = "Agent to filter for when relevantToMeOnly=true. Unbound listeners may filter without joining.", required = false)
		String agentId,
		@ToolArg(description = "Include details.body (default true). False omits it and optionally returns a preview.", required = false, defaultValue = "true")
		Boolean includeMessageBodies,
		@ToolArg(description = "Optional body or preview length including the ellipsis. Zero omits bodies. Omit for full length.", required = false)
		Integer maxBodyPreviewChars,
		@ToolArg(description = "Optional global event seq of a thread root (or reply, normalized to its canonical root) to read only that thread's root and replies", required = false)
		Long threadSeq,
		@ToolArg(description = "Include non-broadcast thread replies in the channel stream (default true). When false, returns only top-level events and broadcast replies (note: combining includeThreadReplies=false with relevantToMeOnly=true skips non-broadcast thread replies mentioning the caller while advancing lastSeq past them; keep default true for agent listeners).", required = false, defaultValue = "true")
		Boolean includeThreadReplies,
		@ToolArg(description = "Only for clients that keep their cursor across sessions: the historyResets value of the previous answer", required = false)
		Long knownResets, McpConnection connection) {
		try {
			Set<EventType> types = parseEventTypes(eventTypes);
			boolean onlyMe = relevantToMeOnly != null && relevantToMeOnly;
			String targetAgent = eventAudience(channel, agentId, connection, onlyMe).target();
			int max = limit != null ? limit : 50;
			boolean withReplies = !Boolean.FALSE.equals(includeThreadReplies);
			var cursor = eventHub.cursor(connection, channel, agentId, false, knownResets, afterSeq);
			PollResult poll = cluster.pollEventsWithCursor(channel, cursor.start(), max, types, targetAgent, threadSeq,
					withReplies,
					new TigerTeamEventView(!Boolean.FALSE.equals(includeMessageBodies), maxBodyPreviewChars));
			eventHub.answered(cursor, poll);
			return toJson(eventPage(cursor, afterSeq, poll, poll.events(), null));
		} catch (Exception e) {
			throw failure("pollEvents failed", e);
		}
	}

	private static Map<String, Object> eventPage(
		TigerTeamEventHub.ReadCursor cursor, long afterSeq, PollResult poll, List<ChannelEvent> events,
		Boolean timedOut) {
		Map<String, Object> page = new LinkedHashMap<>();
		page.put("channel", cursor.channel());
		page.put("afterSeq", afterSeq);
		page.put("lastSeq", poll.scannedThroughSeq());
		page.put("lastChannelSeq", poll.scannedThroughChannelSeq());
		if (cursor.counter() > 0)
			page.put("historyResets", cursor.counter());
		if (cursor.rewound()) {
			page.put("historyReset", true);
			page.put("historyResetAfterSeq", cursor.start());
			if (cursor.truncated())
				page.put("historyResetTruncated", true);
		}
		if (timedOut != null)
			page.put("timedOut", timedOut);
		page.put("count", events.size());
		page.put("events", events);
		return page;
	}

	public Uni<ToolResponse> waitForEvents(
		String channel, long afterSeq, Integer timeoutSeconds, Integer limit, String eventTypes,
		Boolean relevantToMeOnly, String agentId, Boolean includeMessageBodies, Integer maxBodyPreviewChars,
		McpConnection connection, McpLog mcpLog, Cancellation cancellation, Progress progress) {
		return waitForEvents(channel, afterSeq, timeoutSeconds, limit, eventTypes, relevantToMeOnly, agentId,
				includeMessageBodies, maxBodyPreviewChars, null, connection, mcpLog, cancellation, progress);
	}

	public Uni<ToolResponse> waitForEvents(
		String channel, long afterSeq, Integer timeoutSeconds, Integer limit, String eventTypes,
		Boolean relevantToMeOnly, String agentId, McpConnection connection, McpLog mcpLog, Cancellation cancellation,
		Progress progress) {
		return waitForEvents(channel, afterSeq, timeoutSeconds, limit, eventTypes, relevantToMeOnly, agentId, true,
				null, connection, mcpLog, cancellation, progress);
	}

	@Tool(description = "Reactively waits (non-blocking) for new channel events with seq > afterSeq, waking the calling agent immediately when a message, PLAN.md / document edit, permission update, or coordinator change occurs, or returning an empty event list after timeoutSeconds. Supports MCP request cancellation and progress notifications. Use lastSeq for the next wait, including after a timeout."
			+ EVENT_HELP, annotations = @Tool.Annotations(readOnlyHint = true, destructiveHint = false, idempotentHint = true))
	public Uni<ToolResponse> waitForEvents(
		@ToolArg(description = "Channel name")
		String channel,
		@ToolArg(description = "Wait for events with seq > afterSeq (use lastEventSeq from joinChannel or getChannelState, then lastSeq from poll or wait)")
		long afterSeq,
		@ToolArg(description = "Maximum seconds to wait before returning empty (1..120, default 30)", required = false, defaultValue = "30")
		Integer timeoutSeconds,
		@ToolArg(description = "Maximum events to return once woken (default 50)", required = false, defaultValue = "50")
		Integer limit,
		@ToolArg(description = "Optional comma-separated EventType filter (e.g. 'MESSAGE_POSTED,DOCUMENT_UPDATED,COORDINATOR_CHANGED')", required = false)
		String eventTypes,
		@ToolArg(description = "If true, wake only on events mentioning this agent/@all/role, PLAN.md updates, or coordinator changes (default false)", required = false, defaultValue = "false")
		Boolean relevantToMeOnly,
		@ToolArg(description = "Agent to filter for when relevantToMeOnly=true. Unbound listeners may filter without joining.", required = false)
		String agentId,
		@ToolArg(description = "Include details.body (default true). False omits it and optionally returns a preview.", required = false, defaultValue = "true")
		Boolean includeMessageBodies,
		@ToolArg(description = "Optional body or preview length including the ellipsis. Zero omits bodies. Omit for full length.", required = false)
		Integer maxBodyPreviewChars,
		@ToolArg(description = "Only for clients that keep their cursor across sessions: the historyResets value of the previous answer", required = false)
		Long knownResets, McpConnection connection, McpLog mcpLog, Cancellation cancellation, Progress progress) {
		final Set<EventType> types;
		final TigerTeamEventView view;
		final EventAudience audience;
		final String normChannel;
		try {
			view = new TigerTeamEventView(!Boolean.FALSE.equals(includeMessageBodies), maxBodyPreviewChars);
			normChannel = TigerTeamStore.normalizeChannelName(channel);
			types = parseEventTypes(eventTypes);
			boolean onlyMe = relevantToMeOnly != null && relevantToMeOnly;
			audience = eventAudience(normChannel, agentId, connection, onlyMe);
		} catch (Exception e) {
			return Uni.createFrom().failure(failure("waitForEvents failed", e));
		}

		int timeout = timeoutSeconds != null ? timeoutSeconds : 30;
		int max = limit != null ? limit : 50;

		// Both the immediate poll and the post-registration poll touch SQLite, even
		// on the Hub. Keep registration synchronous for callers already on a worker.
		var wait = Uni.createFrom().deferred(() -> {
			if (cluster.mode() == TigerTeamModel.ClusterMode.SPOKE)
				cluster.syncBeforeWait(timeout);
			return eventHub.waitForEvents(
					eventHub.cursor(connection, normChannel, agentId, true, knownResets, afterSeq), max, timeout, types,
					audience.target(), cancellation, progress, audience.activity());
		});
		return Uni.createFrom().deferred(
				() -> io.vertx.core.Context.isOnEventLoopThread() || cluster.mode() == TigerTeamModel.ClusterMode.SPOKE
						? wait.runSubscriptionOn(Infrastructure.getDefaultWorkerPool()) : wait)
				.map(page -> {
					List<ChannelEvent> events = view.apply(store.forAgents(page.poll().events()));
					eventHub.answered(page.cursor(), page.poll());
					return ToolResponse.success(toJson(eventPage(page.cursor(), afterSeq, page.poll(), events,
							events.isEmpty() && !page.cursor().rewound())));
				}).onFailure().transform(t -> (t instanceof Exception ex) ? failure("waitForEvents failed", ex)
						: new ToolCallException("waitForEvents failed: " + t.getMessage(), t));
	}

	private static Map<String, AccessLevel> parseAgentPermissionsSpec(String spec, boolean allowDefaultRemoval) {
		if (spec == null || spec.isBlank()) {
			return Map.of();
		}
		Map<String, AccessLevel> out = new LinkedHashMap<>();
		for (String part : spec.split(",")) {
			String trimmed = part.trim();
			if (trimmed.isEmpty()) {
				continue;
			}
			int eq = trimmed.indexOf('=');
			if (eq <= 0 || eq == trimmed.length() - 1) {
				throw new IllegalArgumentException(
						"Invalid agent permission entry '" + trimmed + "' (expected 'agentId=READ_WRITE')");
			}
			String agent = TigerTeamStore.validateAgentId(trimmed.substring(0, eq), false);
			String levelRaw = trimmed.substring(eq + 1).trim();
			if (allowDefaultRemoval && ("DEFAULT".equalsIgnoreCase(levelRaw) || "INHERIT".equalsIgnoreCase(levelRaw)
					|| "CLEAR".equalsIgnoreCase(levelRaw))) {
				out.put(agent, null);
			} else {
				out.put(agent, AccessLevel.parse(levelRaw));
			}
		}
		return out;
	}

	private static Set<EventType> parseEventTypes(String csv) {
		if (csv == null || csv.isBlank()) {
			return Set.of();
		}
		Set<EventType> out = new LinkedHashSet<>();
		for (String token : csv.split(",")) {
			if (!token.isBlank()) {
				out.add(EventType.parse(token));
			}
		}
		return out;
	}

	private static List<String> splitCsv(String csv) {
		if (csv == null || csv.isBlank()) {
			return List.of();
		}
		List<String> out = new ArrayList<>();
		for (String token : csv.split(",")) {
			if (!token.isBlank()) {
				out.add(token.trim());
			}
		}
		return out;
	}

	private String toJson(Object value) {
		try {
			return mapper.writerWithDefaultPrettyPrinter().writeValueAsString(value);
		} catch (Exception e) {
			throw new ToolCallException("Failed to serialize response: " + e.getMessage(), e);
		}
	}
}
