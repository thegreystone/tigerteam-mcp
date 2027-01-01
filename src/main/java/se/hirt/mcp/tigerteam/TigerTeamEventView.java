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

import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

import se.hirt.mcp.tigerteam.TigerTeamModel.ChannelEvent;
import se.hirt.mcp.tigerteam.TigerTeamModel.ChannelState;
import se.hirt.mcp.tigerteam.TigerTeamModel.PollResult;

/**
 * Shapes event responses after filtering. The node of the agent does this last, because the check
 * of the operator's signature needs the whole event. A Hub still does it for an older Spoke that
 * asks for it.
 */
record TigerTeamEventView(boolean includeMessageBodies, Integer maxBodyPreviewChars) {
	static final TigerTeamEventView FULL = new TigerTeamEventView(true, null);

	TigerTeamEventView {
		if (maxBodyPreviewChars != null && maxBodyPreviewChars < 0) {
			throw new IllegalArgumentException("maxBodyPreviewChars must be at least 0");
		}
	}

	PollResult apply(PollResult result) {
		List<ChannelEvent> events = apply(result.events());
		return events == result.events() ? result
				: new PollResult(events, result.scannedThroughSeq(), result.scannedThroughChannelSeq());
	}

	ChannelState apply(ChannelState state, int recentEventLimit) {
		int limit = Math.clamp(recentEventLimit, 0, 200);
		List<ChannelEvent> events = state.recentEvents();
		if (events.size() > limit) {
			events = limit == 0 ? List.of() : List.copyOf(events.subList(events.size() - limit, events.size()));
		}
		events = apply(events);
		return events == state.recentEvents() ? state : withEvents(state, events);
	}

	static ChannelState withEvents(ChannelState state, List<ChannelEvent> events) {
		return new ChannelState(state.channel(), state.caller(), state.members(), state.documents(), events,
				state.locks(), state.locksAvailable(), state.taskSummary(), state.openApprovals(),
				state.approvalsAvailable(), state.operatorName(), state.operatorAlias());
	}

	List<ChannelEvent> apply(List<ChannelEvent> events) {
		if (events.isEmpty() || (includeMessageBodies && maxBodyPreviewChars == null)) {
			return events;
		}
		return events.stream().map(this::compact).toList();
	}

	private ChannelEvent compact(ChannelEvent event) {
		Map<String, Object> details = event.details();
		if (details == null || !(details.get("body") instanceof String body)
				|| Boolean.TRUE.equals(details.get("bodyTruncated"))
				|| Boolean.TRUE.equals(details.get("bodyOmitted"))) {
			return event;
		}
		int limit = maxBodyPreviewChars == null ? 0 : maxBodyPreviewChars;
		if (includeMessageBodies && limit > 0 && body.length() <= limit) {
			return event;
		}
		Map<String, Object> copy = new LinkedHashMap<>(details);
		copy.put("bodyChars", body.length());
		if (!includeMessageBodies || limit == 0) {
			copy.remove("body");
			copy.put("bodyOmitted", true);
		}
		if (limit > 0) {
			copy.put("bodyTruncated", body.length() > limit);
			copy.put(includeMessageBodies ? "body" : "bodyPreview", preview(body, limit));
		}
		return new ChannelEvent(event.seq(), event.channel(), event.type(), event.actorId(), event.targetId(),
				event.summary(), copy, event.mentions(), event.createdAt(), event.channelSeq(), event.housekeeping());
	}

	private static String preview(String body, int limit) {
		if (body.length() <= limit) {
			return body;
		}
		int cut = limit - 1;
		if (cut > 0 && Character.isHighSurrogate(body.charAt(cut - 1))) {
			cut--;
		}
		return body.substring(0, cut) + '\u2026';
	}
}
