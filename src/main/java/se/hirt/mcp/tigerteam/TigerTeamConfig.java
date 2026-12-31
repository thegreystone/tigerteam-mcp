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

import io.smallrye.config.ConfigMapping;
import io.smallrye.config.WithDefault;

import java.util.Optional;

@ConfigMapping(prefix = "tigerteam")
public interface TigerTeamConfig {

	/**
	 * Directory storing {@code tigerteam.db}, {@code hub.json}, and mirrored Markdown channel
	 * documents.
	 */
	@WithDefault("${user.home}/.tigerteam-mcp")
	String dataDir();

	/**
	 * Mirror channel documents as plain files under {@code <data-dir>/channels/<channel>/docs/}.
	 */
	@WithDefault("true")
	boolean mirrorMarkdown();

	/**
	 * Allow any channel member to invoke {@code setCoordinator} when instructed by the user in its
	 * shell. When {@code false}, only the current {@code COORDINATOR} or the localhost Operator UI
	 * / API can reassign the coordinator role.
	 */
	@WithDefault("true")
	boolean allowAgentCoordinatorClaim();

	/**
	 * Maximum seconds a single {@code waitForEvents} call may hold open before returning an empty
	 * poll.
	 */
	@WithDefault("120")
	int maxWaitSeconds();

	/**
	 * Optional explicit hub URL (e.g. {@code https://192.168.1.10:54321}) overriding mDNS/local
	 * discovery.
	 */
	Optional<String> hubUrl();

	/**
	 * Shared secret enabling cross-machine LAN coordination over auto-generated TLS 1.3 + mutual
	 * certificate-bound HMAC-SHA256. When unset, the server operates in strictly local loopback
	 * mode ({@code 127.0.0.1}) without LAN listeners or mDNS traffic.
	 */
	Optional<String> authToken();

	/**
	 * Optional bearer/basic password required to access the localhost Operator Web Console and
	 * {@code /api/channels*} operator routes.
	 */
	Optional<String> operatorToken();

	/**
	 * Optional explicit override for LAN cluster listener &amp; mDNS activation. By default, LAN
	 * mode activates automatically when {@link #authToken()} is non-blank, and remains off when
	 * {@link #authToken()} is unset.
	 */
	Optional<Boolean> lanEnabled();

	/**
	 * TCP port for the dedicated TLS 1.3 LAN cluster listener ({@code 0.0.0.0}) when LAN mode is
	 * enabled (unset tries 18089 then ephemeral, explicit zero always uses an ephemeral port).
	 */
	Optional<Integer> lanPort();

	/**
	 * Optional explicit host or IPv4 address advertised in the LAN TLS cluster URL and voter table
	 * (for example a Tailscale or overlay address when no RFC 1918 / link-local LAN interface is
	 * present).
	 */
	Optional<String> lanAdvertiseHost();

	/**
	 * Addresses for the TLS listener, as IP literals separated by commas, or {@code 0.0.0.0},
	 * {@code ::} or {@code *} for every address. Unset binds loopback, RFC 1918, Tailscale
	 * {@code 100.64.0.0/10} and IPv6 unique local addresses, never a public one.
	 */
	Optional<String> lanBind();

	/**
	 * The TLS listener for phones when {@code TIGERTEAM_AUTH_TOKEN} is unset: {@code auto} starts
	 * it once an operator has enrolled (TT-12c), {@code on} always, {@code off} never. It serves
	 * only {@code /api/operator/*}. With a token, the cluster listener serves these routes anyway.
	 */
	@WithDefault("auto")
	String operatorTls();

	/** Enable automatic Hub election, Spoke replication, and automatic failover. */
	@WithDefault("true")
	boolean clusterEnabled();

	/**
	 * Enable outbound peer-to-peer {@code /api/cluster/vote} and
	 * {@code /api/cluster/announce-leader} quorum election RPCs across replicated
	 * {@code cluster_voters}.
	 */
	@WithDefault("true")
	boolean peerElectionRpcEnabled();

	/** Milliseconds to listen for an existing Hub on startup before self-promoting to Hub. */
	@WithDefault("350")
	int discoveryTimeoutMs();

	/**
	 * Seconds without a Hub after which this store may serve without a majority, if somebody needs
	 * it. Zero turns this off.
	 */
	@WithDefault("15")
	int aloneWaitSeconds();

	/** The same time after a Hub said goodbye that saw no other store than this one. */
	@WithDefault("3")
	int aloneGoodbyeWaitSeconds();

	/** The same time if an advert on the network shows a known store that does not answer. */
	@WithDefault("60")
	int aloneAdvertWaitSeconds();

	/** Seconds that a call waits for a Hub before it fails. */
	@WithDefault("20")
	int aloneCallWaitSeconds();

	/** Interval in seconds between automatic Spoke-to-Hub / local session lease heartbeats. */
	@WithDefault("3")
	int heartbeatIntervalSeconds();

	/**
	 * Seconds without a lease renewal after which a crashed MCP instance and its agents are marked
	 * OFFLINE.
	 */
	@WithDefault("10")
	int leaseTimeoutSeconds();

	/**
	 * Seconds a collaborator may stay OFFLINE before removal. Non-positive disables automatic
	 * removal.
	 */
	@WithDefault("86400")
	int offlineMemberTtlSeconds();

	/**
	 * Seconds the name of a removed member stays reserved for the holder of its reconnect token.
	 * Non-positive keeps it until somebody releases it.
	 */
	@WithDefault("2592000")
	int reservedMemberTtlSeconds();

	/**
	 * Days without contact after which a machine loses its vote. Non-positive keeps it until
	 * somebody forgets the machine.
	 */
	@WithDefault("30")
	int voterTtlDays();

	/** Time to allow reconnects after each Hub startup or promotion, in seconds. */
	@WithDefault("900")
	int offlineMemberStartupGraceSeconds();

	/**
	 * Lifetime in seconds of an advisory lock when {@code acquireLock} or {@code renewLock} names
	 * none. Long on purpose: an agent in a long build makes no tool calls and cannot renew.
	 */
	@WithDefault("1800")
	int lockDefaultTtlSeconds();

	/** Longest lifetime in seconds an agent may ask for. Requests above it are clamped. */
	@WithDefault("86400")
	int lockMaxTtlSeconds();

	/**
	 * Seconds an advisory lock survives after its owner goes {@code OFFLINE}. The owner keeps the
	 * lock if it rejoins within this time. {@code 0} releases at once.
	 */
	@WithDefault("30")
	int lockOfflineGraceSeconds();

	/** Seconds that a request for permission waits for a decision. At most a day. */
	@WithDefault("1800")
	int approvalPendingSeconds();

	/** Seconds that an unused permission for a tool call stays valid. At most an hour. */
	@WithDefault("600")
	int approvalGrantSeconds();

	/** Seconds in which an identical request gets the recorded refusal instead of a new request. */
	@WithDefault("600")
	int approvalDenyCooldownSeconds();

	/** Seconds after which a request that waits for the coordinator goes to the operator. */
	@WithDefault("300")
	int approvalCoordinatorTimeoutSeconds();

	/** Requests that one agent may have open in one channel. */
	@WithDefault("8")
	int approvalMaxOpen();

	/** Seconds that a closed request is kept. Its events stay. */
	@WithDefault("604800")
	int approvalRetentionSeconds();

	/** Whether the operator can allow a tool call only with the operator token. */
	@WithDefault("false")
	boolean approvalAllowRequiresOperatorToken();

	Mdns mdns();

	interface Mdns {
		/**
		 * Enable RFC 6762 / DNS-SD mDNS ({@code _tigerteam-mcp._tcp.local.}) discovery and
		 * advertisement.
		 */
		@WithDefault("true")
		boolean enabled();

		/**
		 * UDP multicast port for mDNS (standard RFC 6762 port is 5353; overridable for isolated
		 * tests).
		 */
		@WithDefault("5353")
		int port();

		/** Multicast IPv4 group address for mDNS (RFC 6762 standard is {@code 224.0.0.251}). */
		@WithDefault("224.0.0.251")
		String group();

		/** Periodic announcement interval in seconds while acting as the elected Hub. */
		@WithDefault("15")
		int announceIntervalSeconds();
	}
}
