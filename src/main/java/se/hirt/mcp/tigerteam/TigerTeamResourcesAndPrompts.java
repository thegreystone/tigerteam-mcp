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
import io.quarkiverse.mcp.server.McpConnection;
import io.quarkiverse.mcp.server.Prompt;
import io.quarkiverse.mcp.server.PromptArg;
import io.quarkiverse.mcp.server.PromptMessage;
import io.quarkiverse.mcp.server.PromptResponse;
import io.quarkiverse.mcp.server.RequestUri;
import io.quarkiverse.mcp.server.ResourceTemplate;
import io.quarkiverse.mcp.server.ResourceTemplateArg;
import io.quarkiverse.mcp.server.TextResourceContents;
import jakarta.enterprise.context.ApplicationScoped;
import jakarta.inject.Inject;
import se.hirt.mcp.tigerteam.TigerTeamModel.DocumentSnapshot;

import java.net.URLDecoder;
import java.nio.charset.StandardCharsets;
import java.util.Set;

/**
 * Declarative MCP {@link ResourceTemplate}s and onboarding {@link Prompt}s complementing the
 * dynamic per-channel resources registered by {@link TigerTeamEventHub}.
 */
@ApplicationScoped
public class TigerTeamResourcesAndPrompts {

	@Inject
	TigerTeamStore store;

	@Inject
	TigerTeamEventHub eventHub;

	@Inject
	ObjectMapper mapper;

	@ResourceTemplate(uriTemplate = "tigerteam://channels/{channel}/state", mimeType = "application/json", description = "Live roster, active coordinator, visible documents, and recent events for a channel.")
	public TextResourceContents readChannelStateTemplate(
		@ResourceTemplateArg(name = "channel")
		String channel, RequestUri uri, McpConnection connection) throws Exception {
		String viewer = eventHub.resolveViewerId(null, connection, channel);
		String json = mapper.writerWithDefaultPrettyPrinter()
				.writeValueAsString(store.forAgents(store.getChannelState(channel, viewer, 30)));
		return TextResourceContents.create(uri.value(), json);
	}

	@ResourceTemplate(uriTemplate = "tigerteam://channels/{channel}/events", mimeType = "application/json", description = "Recent event log for a collaboration channel.")
	public TextResourceContents readChannelEventsTemplate(
		@ResourceTemplateArg(name = "channel")
		String channel, RequestUri uri) throws Exception {
		String json = mapper.writerWithDefaultPrettyPrinter()
				.writeValueAsString(store.forAgents(store.pollEvents(channel, 0L, 100, Set.of(), null)));
		return TextResourceContents.create(uri.value(), json);
	}

	@ResourceTemplate(uriTemplate = "tigerteam://channels/{channel}/docs/{docName}", mimeType = "text/markdown", description = "Reads a channel document (URL-encode '/' as '%2F' for nested paths like 'status%2Fclaude.md').")
	public TextResourceContents readChannelDocumentTemplate(
		@ResourceTemplateArg(name = "channel")
		String channel,
		@ResourceTemplateArg(name = "docName")
		String docName, RequestUri uri, McpConnection connection) {
		String decodedDoc = URLDecoder.decode(docName, StandardCharsets.UTF_8);
		String viewer = eventHub.resolveViewerId(null, connection, channel);
		DocumentSnapshot snap = store.readDocument(channel, decodedDoc, viewer, null);
		return new TextResourceContents(uri.value(), snap.content(), snap.summary().mimeType());
	}

	@Prompt(name = "join-tigerteam-channel", description = "Onboards this agent into a named collaboration channel as a collaborator or coordinator.")
	public PromptResponse joinTigerTeamChannelPrompt(
		@PromptArg(name = "channel", description = "Channel name to join (e.g. 'diskspace')", required = true)
		String channel,
		@PromptArg(name = "agentId", description = "Your unique agent ID (e.g. 'claude', 'codex', 'gemini')", required = true)
		String agentId,
		@PromptArg(name = "role", description = "Optional requested role: 'COLLABORATOR' or 'COORDINATOR'", required = false, defaultValue = "COLLABORATOR")
		String role) {
		String instructions = """
				Join and coordinate on collaboration channel `%s` as `%s` (requested role: `%s`):
				1. Call `joinChannel(channel="%s", agentId="%s", requestedRole="%s", ...)` including your `model` (e.g. `Gemini Carbon`, `Claude Opus 4.6`, `GPT-5.3-Codex`), `effort` (e.g. `high`, `xhigh`, `medium`), `harness` (e.g. `agy`, `claude-code`, `codex`), git `branch`, `worktree`, and `os`/`arch` (auto-detected locally, e.g. `Windows`/`x86_64`).
				2. Call `readDocument(channel="%s", docName="PLAN.md")` to inspect the master plan, file ownership, and active milestones.
				3. Maintain your status with `updateStatus(...)` and your personal `status/%s.md` document (single-writer READ_WRITE for you, READ for all others).
				4. Post questions, proposals, review requests, and verdicts via `postMessage(...)` (using `@coordinator` or `@<agentId>` mentions, and `listAgents(channel="%s", os=..., harness=...)` when routing platform- or model-specific tasks).
				5. Use `waitForEvents(channel="%s", afterSeq=<lastSeq>)` when waiting on coordinator decisions, reviews, or sibling tracks, and re-check `COORDINATOR_CHANGED` events since coordinator ownership of `PLAN.md` can shift dynamically at the user's direction.
				"""
				.formatted(channel, agentId, role, channel, agentId, role, channel, agentId, channel, channel);
		return PromptResponse.withMessages(PromptMessage.withUserRole(instructions));
	}

	@Prompt(name = "take-over-coordinator", description = "Instructs this agent to take over the COORDINATOR role and PLAN.md ownership on a channel.")
	public PromptResponse takeOverCoordinatorPrompt(
		@PromptArg(name = "channel", description = "Channel name", required = true)
		String channel,
		@PromptArg(name = "agentId", description = "Your agent ID", required = true)
		String agentId) {
		String instructions = """
				Take over coordination of channel `%s` as `%s`:
				1. Ensure you have joined `%s` via `joinChannel`.
				2. Call `setCoordinator(channel="%s", newCoordinatorAgentId="%s", reason="User assigned %s as coordinator")`.
				3. Read the current `PLAN.md` (`readDocument`) and every member's status (`getChannelState`), reconcile open items, update `PLAN.md` via `writeDocument` using `expectedVersion`, and notify the team with `postMessage(..., mentions="all")`.
				"""
				.formatted(channel, agentId, channel, channel, agentId, agentId);
		return PromptResponse.withMessages(PromptMessage.withUserRole(instructions));
	}
}
