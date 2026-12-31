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
import org.jboss.logging.Logger;

import java.io.ByteArrayOutputStream;
import java.io.DataOutputStream;
import java.io.IOException;
import java.net.Inet4Address;
import java.net.InetAddress;
import java.net.InetSocketAddress;
import java.net.NetworkInterface;
import java.net.SocketAddress;
import java.net.StandardProtocolFamily;
import java.net.StandardSocketOptions;
import java.net.URI;
import java.nio.ByteBuffer;
import java.nio.channels.ClosedChannelException;
import java.nio.channels.DatagramChannel;
import java.nio.channels.MembershipKey;
import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Collection;
import java.util.Collections;
import java.util.Enumeration;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Objects;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.function.Consumer;

/**
 * Zero-dependency RFC 6762 Multicast DNS + RFC 6763 DNS-SD advertiser and browser for
 * {@code _tigerteam-mcp._tcp.local.}.
 * <p>
 * Speaks standard DNS wire format ({@code PTR}, {@code SRV}, {@code TXT}, and {@code A} records,
 * plus {@code TTL=0} goodbye announcements) across all multicast-capable IPv4 network interfaces so
 * participants on the same machine or across machines on a LAN (Windows, Linux, macOS) discover the
 * active {@code tigerteam-mcp} Hub automatically — and {@code dns-sd -B _tigerteam-mcp._tcp} /
 * {@code avahi-browse -r _tigerteam-mcp._tcp} see it natively.
 */
public final class TigerTeamMdnsService implements AutoCloseable {

	private static final Logger LOG = Logger.getLogger(TigerTeamMdnsService.class);

	public static final String SERVICE_TYPE = "_tigerteam-mcp._tcp.local.";
	public static final String VOTER_TYPE = "_tigerteam-voter._tcp.local.";

	// Keep untrusted voter hints out of the Hub cache and its election listeners.
	record VoterHint(String nodeId, String storageInstanceId, String baseUrl, int protocolVersion,
			int minProtocolVersion, Instant expiresAt) {
	}

	record AdvertisedVoter(String nodeId, String storageInstanceId, String hostLabel, int port, int protocolVersion,
			int minProtocolVersion) {
	}

	static final int TYPE_A = 1;
	static final int TYPE_PTR = 12;
	static final int TYPE_TXT = 16;
	static final int TYPE_SRV = 33;
	static final int TYPE_ANY = 255;

	static final int CLASS_IN = 1;
	static final int CLASS_IN_CACHE_FLUSH = 0x8001;
	static final int FLAGS_QUERY = 0x0000;
	static final int FLAGS_RESPONSE_AA = 0x8400;
	static final int DEFAULT_TTL_SECONDS = 120;

	@RegisterForReflection
	public record DiscoveredPeer(String nodeId, String role, long epoch, long lastSeq, String host, int port,
			String baseUrl, String os, String arch, int ttlSeconds, boolean goodbye, Instant seenAt,
			int protocolVersion, int minProtocolVersion) {

		public DiscoveredPeer {
			protocolVersion = TigerTeamModel.normalizeProtocolVersion(protocolVersion);
			minProtocolVersion = TigerTeamModel.normalizeProtocolVersion(minProtocolVersion);
		}

		public DiscoveredPeer(String nodeId, String role, long epoch, long lastSeq, String host, int port,
				String baseUrl, String os, String arch, int ttlSeconds, boolean goodbye, Instant seenAt) {
			this(nodeId, role, epoch, lastSeq, host, port, baseUrl, os, arch, ttlSeconds, goodbye, seenAt,
					TigerTeamModel.CLUSTER_PROTOCOL_VERSION, TigerTeamModel.MIN_SUPPORTED_CLUSTER_PROTOCOL);
		}

		public boolean isExpired(Instant now) {
			return goodbye || now.isAfter(seenAt.plusSeconds(Math.max(5, ttlSeconds)));
		}
	}

	@RegisterForReflection
	public record AdvertisedHub(String nodeId, String hostLabel, String scheme, int httpPort, long epoch, long lastSeq,
			String os, String arch, boolean authRequired, int protocolVersion, int minProtocolVersion) {

		public AdvertisedHub {
			protocolVersion = TigerTeamModel.normalizeProtocolVersion(protocolVersion);
			minProtocolVersion = TigerTeamModel.normalizeProtocolVersion(minProtocolVersion);
		}

		public AdvertisedHub(String nodeId, String hostLabel, String scheme, int httpPort, long epoch, long lastSeq,
				String os, String arch, boolean authRequired) {
			this(nodeId, hostLabel, scheme, httpPort, epoch, lastSeq, os, arch, authRequired,
					TigerTeamModel.CLUSTER_PROTOCOL_VERSION, TigerTeamModel.MIN_SUPPORTED_CLUSTER_PROTOCOL);
		}

		public AdvertisedHub(String nodeId, String hostLabel, int httpPort, long epoch, long lastSeq, String os,
				String arch, boolean authRequired) {
			this(nodeId, hostLabel, "http", httpPort, epoch, lastSeq, os, arch, authRequired,
					TigerTeamModel.CLUSTER_PROTOCOL_VERSION, TigerTeamModel.MIN_SUPPORTED_CLUSTER_PROTOCOL);
		}
	}

	private final InetAddress multicastGroup;
	private final int port;
	private final boolean includeLoopback;
	private final boolean loopbackOnly;
	// The preferred interface comes first. Senders read this while a refresh replaces entries.
	private volatile List<BoundInterface> sockets = List.of();
	private final Map<String, DiscoveredPeer> peersByNodeId = new ConcurrentHashMap<>();
	private final Map<String, Integer> peerInterfacePriority = new ConcurrentHashMap<>();
	private final Map<String, CopyOnWriteArrayList<String>> candidateUrlsByNodeId = new ConcurrentHashMap<>();
	private final List<Consumer<DiscoveredPeer>> peerListeners = new CopyOnWriteArrayList<>();

	private volatile boolean running;
	private volatile AdvertisedHub advertisedHub;
	private volatile AdvertisedVoter advertisedVoter;
	private final Map<String, VoterHint> voterHints = new ConcurrentHashMap<>();

	public TigerTeamMdnsService(String groupAddress, int port, boolean includeLoopback) throws IOException {
		this(groupAddress, port, includeLoopback, false);
	}

	TigerTeamMdnsService(String groupAddress, int port, boolean includeLoopback, boolean loopbackOnly)
			throws IOException {
		this.multicastGroup = InetAddress.getByName(groupAddress);
		this.port = port;
		this.includeLoopback = includeLoopback || loopbackOnly;
		this.loopbackOnly = loopbackOnly;
	}

	interface Interfaces {
		List<NicAddress> get() throws IOException;
	}

	private volatile Interfaces interfaces = this::eligibleInterfaces;

	private List<NicAddress> eligibleInterfaces() throws IOException {
		return discoverEligibleInterfaces(includeLoopback, loopbackOnly);
	}

	void setInterfacesForTest(Interfaces source) {
		interfaces = source;
	}

	List<String> boundAddresses() {
		return sockets.stream().map(BoundInterface::address).toList();
	}

	public void addPeerListener(Consumer<DiscoveredPeer> listener) {
		peerListeners.add(Objects.requireNonNull(listener, "listener"));
	}

	public synchronized void start() throws IOException {
		if (running) {
			return;
		}
		List<NicAddress> nics = interfaces.get();
		if (nics.isEmpty()) {
			LOG.warn("No multicast-capable IPv4 network interfaces found for mDNS yet");
			// One can appear later, see refreshInterfaces.
			running = true;
			return;
		}
		var bound = new ArrayList<BoundInterface>();
		for (NicAddress nic : nics) {
			var socket = bind(nic);
			if (socket != null)
				bound.add(socket);
		}
		if (bound.isEmpty()) {
			throw new IOException("Could not bind mDNS DatagramChannel on port " + port + " across any interface");
		}
		sockets = List.copyOf(bound);
		running = true;
		bound.forEach(this::receive);
	}

	private void receive(BoundInterface bound) {
		Thread t = new Thread(() -> receiveLoop(bound), "tigerteam-mdns-rx-" + bound.networkInterface().getName());
		t.setDaemon(true);
		t.start();
	}

	/**
	 * Follows a change of the network: a cable, another Wi-Fi, or an interface that was off at the
	 * start.
	 *
	 * @return whether the address of a real interface changed. Those of containers come and go.
	 */
	synchronized boolean refreshInterfaces() {
		if (!running)
			return false;
		List<NicAddress> nics;
		try {
			nics = interfaces.get();
		} catch (IOException e) {
			LOG.debug("Cannot list the network interfaces", e);
			return false;
		}
		var old = new ArrayList<>(sockets);
		if (nics.stream().map(NicAddress::address).toList().equals(old.stream().map(BoundInterface::address).toList()))
			return false;
		var next = new ArrayList<BoundInterface>();
		var added = new ArrayList<BoundInterface>();
		for (NicAddress nic : nics) {
			var kept = old.stream().filter(b -> b.address().equals(nic.address())).findFirst().orElse(null);
			var socket = kept != null ? kept : bind(nic);
			if (socket == null)
				continue;
			next.add(socket);
			if (kept == null)
				added.add(socket);
		}
		boolean changed = !real(next).equals(real(old));
		sockets = List.copyOf(next);
		old.removeAll(next);
		old.forEach(TigerTeamMdnsService::release);
		added.forEach(this::receive);
		return changed;
	}

	private static List<BoundInterface> real(List<BoundInterface> all) {
		return all.stream().filter(b -> b.priority() <= 2).toList();
	}

	private BoundInterface bind(NicAddress nic) {
		DatagramChannel ch = null;
		try {
			// Use an explicit IPv4 AF_INET DatagramChannel rather than dual-stack MulticastSocket so loopback
			// multicast (e.g. macOS lo0 with default java.net.preferIPv4Stack=false) delivers IPv4 224.0.0.251.
			ch = DatagramChannel.open(StandardProtocolFamily.INET);
			ch.setOption(StandardSocketOptions.SO_REUSEADDR, true);
			if (ch.supportedOptions().contains(StandardSocketOptions.SO_REUSEPORT)) {
				try {
					ch.setOption(StandardSocketOptions.SO_REUSEPORT, true);
				} catch (UnsupportedOperationException | IOException ignored) {
				}
			}
			ch.bind(new InetSocketAddress(port));
			ch.setOption(StandardSocketOptions.IP_MULTICAST_TTL, 255);
			ch.setOption(StandardSocketOptions.IP_MULTICAST_LOOP, true);
			ch.setOption(StandardSocketOptions.IP_MULTICAST_IF, nic.networkInterface());
			MembershipKey key = ch.join(multicastGroup, nic.networkInterface());
			return new BoundInterface(nic.networkInterface(), nic.ipv4(), ch, key, nic.priority());
		} catch (IOException | RuntimeException e) {
			if (ch != null) {
				try {
					ch.close();
				} catch (IOException ignored) {
				}
			}
			LOG.debugf("Skipping mDNS bind on interface %s (%s): %s", nic.networkInterface().getName(),
					nic.ipv4().getHostAddress(), e.getMessage());
			return null;
		}
	}

	private static void release(BoundInterface bound) {
		try {
			if (bound.membershipKey().isValid()) {
				bound.membershipKey().drop();
			}
		} catch (Exception ignored) {
		}
		try {
			// This also ends the thread that receives here.
			bound.channel().close();
		} catch (IOException ignored) {
		}
	}

	public void setAdvertisedHub(AdvertisedHub hub) {
		this.advertisedHub = hub;
		if (hub != null && running) {
			announceNow();
		}
	}

	public void clearAdvertisedHubAndSendGoodbye() {
		AdvertisedHub prev = this.advertisedHub;
		this.advertisedHub = null;
		if (prev != null && running) {
			sendAnnouncementPackets(prev, 0);
		}
	}

	public void announceNow() {
		AdvertisedHub hub = this.advertisedHub;
		if (hub != null && running) {
			sendAnnouncementPackets(hub, DEFAULT_TTL_SECONDS);
		}
	}

	void setAdvertisedVoter(AdvertisedVoter voter) {
		AdvertisedVoter prev = advertisedVoter;
		advertisedVoter = voter;
		if (!running)
			return;
		for (BoundInterface bound : sockets) {
			if (prev != null && !prev.equals(voter))
				sendVoter(bound, prev, 0);
			if (voter != null)
				sendVoter(bound, voter, DEFAULT_TTL_SECONDS);
		}
	}

	private void sendVoter(BoundInterface bound, AdvertisedVoter voter, int ttl) {
		try {
			sendToMulticastGroup(bound, encodeVoterPacket(voter, bound.ipv4(), ttl));
		} catch (IOException e) {
			LOG.debugf("mDNS voter announce failed on %s: %s", bound.networkInterface().getName(), e.getMessage());
		}
	}

	List<VoterHint> discoveredVoters() {
		Instant now = Instant.now();
		voterHints.values().removeIf(v -> !v.expiresAt().isAfter(now));
		return List.copyOf(voterHints.values());
	}

	public void sendDiscoveryQuery() {
		sendQuery(SERVICE_TYPE);
		sendQuery(VOTER_TYPE);
	}

	private void sendQuery(String type) {
		if (!running)
			return;
		byte[] packet = encodePtrQueryPacket(type);
		for (BoundInterface bound : sockets) {
			try {
				sendToMulticastGroup(bound, packet);
			} catch (IOException e) {
				LOG.debugf("mDNS query send failed on %s: %s", bound.networkInterface().getName(), e.getMessage());
			}
		}
	}

	public Collection<DiscoveredPeer> discoveredPeers() {
		Instant now = Instant.now();
		peersByNodeId.entrySet().removeIf(e -> {
			boolean expired = e.getValue().isExpired(now);
			if (expired) {
				peerInterfacePriority.remove(e.getKey());
				candidateUrlsByNodeId.remove(e.getKey());
			}
			return expired;
		});
		return List.copyOf(peersByNodeId.values());
	}

	public List<String> candidateUrlsFor(DiscoveredPeer peer) {
		if (peer == null) {
			return List.of();
		}
		CopyOnWriteArrayList<String> urls = candidateUrlsByNodeId.get(peer.nodeId());
		if (urls == null || urls.isEmpty()) {
			return List.of(peer.baseUrl());
		}
		List<String> ordered = new ArrayList<>(urls.size() + 1);
		ordered.add(peer.baseUrl());
		for (String u : urls) {
			if (!ordered.contains(u)) {
				ordered.add(u);
			}
		}
		return ordered;
	}

	public String preferredLanHostAddress() {
		for (BoundInterface b : sockets) {
			if (!b.ipv4().isLoopbackAddress()) {
				return b.ipv4().getHostAddress();
			}
		}
		return "127.0.0.1";
	}

	@Override
	public synchronized void close() {
		if (!running) {
			return;
		}
		clearAdvertisedHubAndSendGoodbye();
		setAdvertisedVoter(null);
		voterHints.clear();
		running = false;
		var old = sockets;
		sockets = List.of();
		old.forEach(TigerTeamMdnsService::release);
	}

	private void sendToMulticastGroup(BoundInterface bound, byte[] packet) throws IOException {
		bound.channel().send(ByteBuffer.wrap(packet), new InetSocketAddress(multicastGroup, port));
	}

	private void sendAnnouncementPackets(AdvertisedHub hub, int ttlSeconds) {
		for (BoundInterface bound : sockets) {
			try {
				byte[] pkt = encodeAnnouncementPacket(hub, bound.ipv4(), ttlSeconds);
				sendToMulticastGroup(bound, pkt);
			} catch (IOException e) {
				LOG.debugf("mDNS announce send failed on %s: %s", bound.networkInterface().getName(), e.getMessage());
			}
		}
	}

	private void receiveLoop(BoundInterface bound) {
		byte[] array = new byte[4096];
		ByteBuffer buf = ByteBuffer.wrap(array);
		while (running && bound.channel().isOpen()) {
			try {
				buf.clear();
				SocketAddress sender = bound.channel().receive(buf);
				if (sender == null) {
					continue;
				}
				InetAddress senderAddr = (sender instanceof InetSocketAddress isa) ? isa.getAddress() : null;
				int len = buf.position();
				if (len > 0) {
					handleIncomingPacket(bound, array, 0, len, senderAddr);
				}
			} catch (ClosedChannelException closed) {
				break;
			} catch (IOException e) {
				if (running && bound.channel().isOpen()) {
					LOG.debugf("mDNS receive error on %s: %s", bound.networkInterface().getName(), e.getMessage());
				}
			} catch (Exception e) {
				LOG.debug("Ignoring malformed mDNS packet", e);
			}
		}
	}

	private void handleIncomingPacket(
		BoundInterface bound, byte[] data, int offset, int length, InetAddress senderAddress) {
		DecodedMdnsPacket parsed = decodePacket(data, offset, length, senderAddress);
		if (parsed == null) {
			return;
		}
		AdvertisedVoter voter = advertisedVoter;
		if (parsed.queriesVoters() && voter != null && running
				&& !(bound.ipv4().isLoopbackAddress() && isRemoteNonLoopbackSender(senderAddress))) {
			sendVoter(bound, voter, DEFAULT_TTL_SECONDS);
		}
		for (VoterHint hint : parsed.voters()) {
			if (voter != null && voter.nodeId().equals(hint.nodeId()))
				continue;
			String key = hint.storageInstanceId() + "/" + hint.nodeId() + "/" + hint.baseUrl();
			if (!hint.expiresAt().isAfter(Instant.now())) {
				voterHints.remove(key);
			} else {
				if (voterHints.size() >= 512)
					discoveredVoters();
				if (voterHints.size() < 512 || voterHints.containsKey(key))
					voterHints.put(key, hint);
			}
		}
		if (parsed.queriesTigerTeamService()) {
			AdvertisedHub hub = this.advertisedHub;
			if (hub != null && running
					&& !(bound.ipv4().isLoopbackAddress() && isRemoteNonLoopbackSender(senderAddress))) {
				try {
					byte[] resp = encodeAnnouncementPacket(hub, bound.ipv4(), DEFAULT_TTL_SECONDS);
					sendToMulticastGroup(bound, resp);
				} catch (IOException ignored) {
				}
			}
		}
		for (DiscoveredPeer peer : parsed.discoveredPeers()) {
			AdvertisedHub self = this.advertisedHub;
			if (self != null && self.nodeId().equals(peer.nodeId())) {
				continue;
			}
			if (peer.goodbye()) {
				peersByNodeId.remove(peer.nodeId());
				peerInterfacePriority.remove(peer.nodeId());
				candidateUrlsByNodeId.remove(peer.nodeId());
			} else {
				candidateUrlsByNodeId.computeIfAbsent(peer.nodeId(), k -> new CopyOnWriteArrayList<>())
						.addIfAbsent(peer.baseUrl());
				DiscoveredPeer prev = peersByNodeId.get(peer.nodeId());
				int prevPrio = peerInterfacePriority.getOrDefault(peer.nodeId(), Integer.MAX_VALUE);
				boolean shouldReplace = prev == null || prev.isExpired(Instant.now()) || peer.epoch() > prev.epoch()
						|| (peer.epoch() == prev.epoch() && bound.priority() <= prevPrio);
				if (shouldReplace) {
					peersByNodeId.put(peer.nodeId(), peer);
					peerInterfacePriority.put(peer.nodeId(), bound.priority());
				}
			}
			for (Consumer<DiscoveredPeer> listener : peerListeners) {
				try {
					listener.accept(peer);
				} catch (Exception e) {
					LOG.debug("mDNS peer listener threw", e);
				}
			}
		}
	}

	// ── Pure RFC 1035 / 6762 / 6763 DNS Wire Codec (package-private for deterministic unit tests) ──

	static byte[] encodePtrQueryPacket(String serviceType) {
		try {
			ByteArrayOutputStream baos = new ByteArrayOutputStream(128);
			DataOutputStream out = new DataOutputStream(baos);
			out.writeShort(0); // ID = 0 per RFC 6762
			out.writeShort(FLAGS_QUERY); // Standard mDNS query
			out.writeShort(1); // QDCOUNT = 1
			out.writeShort(0); // ANCOUNT
			out.writeShort(0); // NSCOUNT
			out.writeShort(0); // ARCOUNT

			writeDomainName(out, serviceType);
			out.writeShort(TYPE_PTR);
			out.writeShort(CLASS_IN);
			out.flush();
			return baos.toByteArray();
		} catch (IOException e) {
			throw new IllegalStateException(e);
		}
	}

	static byte[] encodeVoterPacket(AdvertisedVoter voter, Inet4Address ip, int ttl) {
		var endpoint = new AdvertisedHub(voter.nodeId(), voter.hostLabel(), "https", voter.port(), 0, 0, "", "", true,
				voter.protocolVersion(), voter.minProtocolVersion());
		return encodeEndpoint(endpoint, ip, ttl, VOTER_TYPE, voter.storageInstanceId());
	}

	static byte[] encodeAnnouncementPacket(AdvertisedHub hub, Inet4Address interfaceIp, int ttlSeconds) {
		return encodeEndpoint(hub, interfaceIp, ttlSeconds, SERVICE_TYPE, null);
	}

	private static byte[] encodeEndpoint(
		AdvertisedHub hub, Inet4Address interfaceIp, int ttlSeconds, String type, String storageId) {
		try {
			String instanceName = "tigerteam-" + sanitizeDnsLabel(hub.nodeId()) + "." + type;
			String hostFqdn = sanitizeDnsLabel(hub.hostLabel()) + ".local.";
			String ipStr = interfaceIp.getHostAddress();
			String scheme = (hub.scheme() != null && !hub.scheme().isBlank())
					? hub.scheme().trim().toLowerCase(Locale.ROOT) : "http";
			String baseUrl = scheme + "://" + ipStr + ":" + hub.httpPort();

			ByteArrayOutputStream baos = new ByteArrayOutputStream(512);
			DataOutputStream out = new DataOutputStream(baos);
			out.writeShort(0); // ID = 0
			out.writeShort(FLAGS_RESPONSE_AA); // QR=1, AA=1
			out.writeShort(0); // QDCOUNT = 0
			out.writeShort(4); // ANCOUNT = 4 (PTR, SRV, TXT, A)
			out.writeShort(0); // NSCOUNT = 0
			out.writeShort(0); // ARCOUNT = 0

			// 1. PTR: _tigerteam-mcp._tcp.local. -> tigerteam-<nodeId>._tigerteam-mcp._tcp.local.
			byte[] ptrRdata = encodeDomainNameBytes(instanceName);
			writeResourceRecord(out, type, TYPE_PTR, CLASS_IN, ttlSeconds, ptrRdata);

			// 2. SRV: instanceName -> priority=0, weight=0, port, target=hostFqdn
			ByteArrayOutputStream srvBaos = new ByteArrayOutputStream(64);
			DataOutputStream srvOut = new DataOutputStream(srvBaos);
			srvOut.writeShort(0);
			srvOut.writeShort(0);
			srvOut.writeShort(hub.httpPort());
			writeDomainName(srvOut, hostFqdn);
			srvOut.flush();
			writeResourceRecord(out, instanceName, TYPE_SRV, CLASS_IN_CACHE_FLUSH, ttlSeconds, srvBaos.toByteArray());

			// 3. TXT: key=value metadata
			List<String> txtPairs = storageId != null
					? List.of("nodeId=" + hub.nodeId(), "storageInstanceId=" + storageId, "port=" + hub.httpPort(),
							"pv=" + hub.protocolVersion(), "minpv=" + hub.minProtocolVersion())
					: List.of("nodeId=" + hub.nodeId(), "role=HUB", "epoch=" + hub.epoch(), "seq=" + hub.lastSeq(),
							"port=" + hub.httpPort(), "url=" + baseUrl, "tls=" + "https".equalsIgnoreCase(scheme),
							"os=" + PlatformInfo.resolveOs(hub.os()), "arch=" + PlatformInfo.resolveArch(hub.arch()),
							"mcp=/mcp", "auth=" + hub.authRequired(), "pv=" + hub.protocolVersion(),
							"minpv=" + hub.minProtocolVersion());
			ByteArrayOutputStream txtBaos = new ByteArrayOutputStream(256);
			for (String kv : txtPairs) {
				byte[] utf8 = kv.getBytes(StandardCharsets.UTF_8);
				if (utf8.length <= 255) {
					txtBaos.write(utf8.length);
					txtBaos.write(utf8);
				}
			}
			writeResourceRecord(out, instanceName, TYPE_TXT, CLASS_IN_CACHE_FLUSH, ttlSeconds, txtBaos.toByteArray());

			// 4. A: hostFqdn -> 4-byte IPv4 address
			writeResourceRecord(out, hostFqdn, TYPE_A, CLASS_IN_CACHE_FLUSH, ttlSeconds, interfaceIp.getAddress());

			out.flush();
			return baos.toByteArray();
		} catch (IOException e) {
			throw new IllegalStateException(e);
		}
	}

	record DecodedMdnsPacket(boolean queriesTigerTeamService, List<DiscoveredPeer> discoveredPeers,
			boolean queriesVoters, List<VoterHint> voters) {
	}

	static DecodedMdnsPacket decodePacket(byte[] buf, int offset, int length, InetAddress senderAddress) {
		int end = offset + length;
		if (length < 12 || end > buf.length) {
			return null;
		}
		int flags = readU16(buf, offset + 2);
		boolean isResponse = (flags & 0x8000) != 0;
		int qdCount = readU16(buf, offset + 4);
		int anCount = readU16(buf, offset + 6);
		int nsCount = readU16(buf, offset + 8);
		int arCount = readU16(buf, offset + 10);

		int pos = offset + 12;
		boolean queriesTigerTeam = false;
		boolean queriesVoters = false;

		for (int i = 0; i < qdCount; i++) {
			NameRead qName = readDomainName(buf, offset, end, pos);
			if (qName == null || qName.nextOffset() + 4 > end) {
				return null;
			}
			int qType = readU16(buf, qName.nextOffset());
			pos = qName.nextOffset() + 4;
			if (!isResponse && SERVICE_TYPE.equalsIgnoreCase(qName.name())
					&& (qType == TYPE_PTR || qType == TYPE_ANY)) {
				queriesTigerTeam = true;
			} else if (!isResponse && VOTER_TYPE.equalsIgnoreCase(qName.name())
					&& (qType == TYPE_PTR || qType == TYPE_ANY)) {
				queriesVoters = true;
			}
		}

		int totalRecords = anCount + nsCount + arCount;
		if (totalRecords == 0) {
			return new DecodedMdnsPacket(queriesTigerTeam, List.of(), queriesVoters, List.of());
		}

		Map<String, SrvData> srvByInstance = new LinkedHashMap<>();
		Map<String, Map<String, String>> txtByInstance = new LinkedHashMap<>();
		Map<String, Integer> minTtlByInstance = new HashMap<>();
		Map<String, String> ipv4ByHost = new HashMap<>();

		for (int i = 0; i < totalRecords; i++) {
			NameRead rrName = readDomainName(buf, offset, end, pos);
			if (rrName == null || rrName.nextOffset() + 10 > end) {
				break;
			}
			int p = rrName.nextOffset();
			int type = readU16(buf, p);
			long ttl = Integer.toUnsignedLong(readS32(buf, p + 4));
			int rdLen = readU16(buf, p + 8);
			int rdataStart = p + 10;
			int rdataEnd = rdataStart + rdLen;
			if (rdataEnd > end) {
				break;
			}
			pos = rdataEnd;

			String nameLower = rrName.name().toLowerCase(Locale.ROOT);
			boolean endpoint = nameLower.endsWith("." + SERVICE_TYPE) || nameLower.endsWith("." + VOTER_TYPE);
			if (type == TYPE_PTR
					&& (SERVICE_TYPE.equalsIgnoreCase(nameLower) || VOTER_TYPE.equalsIgnoreCase(nameLower))) {
				NameRead target = readDomainName(buf, offset, rdataEnd, rdataStart);
				if (target != null) {
					String inst = target.name().toLowerCase(Locale.ROOT);
					minTtlByInstance.merge(inst, (int) Math.min(Integer.MAX_VALUE, ttl), Math::min);
				}
			} else if (type == TYPE_SRV && endpoint) {
				if (rdLen >= 7) {
					int srvPort = readU16(buf, rdataStart + 4);
					NameRead targetHost = readDomainName(buf, offset, rdataEnd, rdataStart + 6);
					if (targetHost != null) {
						srvByInstance.put(nameLower, new SrvData(srvPort, targetHost.name().toLowerCase(Locale.ROOT)));
						minTtlByInstance.merge(nameLower, (int) Math.min(Integer.MAX_VALUE, ttl), Math::min);
					}
				}
			} else if (type == TYPE_TXT && endpoint) {
				Map<String, String> kvs = parseTxtRecords(buf, rdataStart, rdataEnd);
				txtByInstance.put(nameLower, kvs);
				minTtlByInstance.merge(nameLower, (int) Math.min(Integer.MAX_VALUE, ttl), Math::min);
			} else if (type == TYPE_A && rdLen == 4) {
				String ip = Byte.toUnsignedInt(buf[rdataStart]) + "." + Byte.toUnsignedInt(buf[rdataStart + 1]) + "."
						+ Byte.toUnsignedInt(buf[rdataStart + 2]) + "." + Byte.toUnsignedInt(buf[rdataStart + 3]);
				ipv4ByHost.put(nameLower, ip);
			}
		}

		List<DiscoveredPeer> peers = new ArrayList<>();
		List<VoterHint> voters = new ArrayList<>();
		Instant now = Instant.now();
		for (Map.Entry<String, Map<String, String>> entry : txtByInstance.entrySet()) {
			String inst = entry.getKey();
			Map<String, String> txt = entry.getValue();
			String nodeId = txt.get("nodeId");
			if (nodeId == null || nodeId.isBlank()) {
				continue;
			}
			SrvData srv = srvByInstance.get(inst);
			int httpPort = srv != null ? srv.port() : parseIntOrDefault(txt.get("port"), 0);
			String rawHostIp = (srv != null && ipv4ByHost.containsKey(srv.targetHost()))
					? ipv4ByHost.get(srv.targetHost())
					: (senderAddress != null ? senderAddress.getHostAddress() : "127.0.0.1");
			String rawUrl = txt.get("url");
			boolean remoteSender = (TigerTeamTlsAndAuth.isLoopbackHost(rawHostIp) || urlHasLoopbackHost(rawUrl))
					&& isRemoteNonLoopbackSender(senderAddress);
			String hostIp = (remoteSender && TigerTeamTlsAndAuth.isLoopbackHost(rawHostIp))
					? senderAddress.getHostAddress() : rawHostIp;
			String scheme = "true".equalsIgnoreCase(txt.get("tls")) ? "https" : "http";
			String url = rawUrl;
			if (url == null || url.isBlank() || (remoteSender && urlHasLoopbackHost(url))) {
				url = scheme + "://" + hostIp + ":" + httpPort;
			}
			long epoch = parseLongOrDefault(txt.get("epoch"), 0L);
			long seq = parseLongOrDefault(txt.get("seq"), 0L);
			String role = txt.getOrDefault("role", "HUB");
			String os = PlatformInfo.normalizeOs(txt.get("os"));
			String arch = PlatformInfo.normalizeArch(txt.get("arch"));
			int effectiveTtl = minTtlByInstance.getOrDefault(inst, DEFAULT_TTL_SECONDS);
			boolean goodbye = effectiveTtl == 0;
			int protocolVersion = TigerTeamModel.normalizeProtocolVersion(parseIntOrDefault(txt.get("pv"), 1));
			int minProtocolVersion = TigerTeamModel.normalizeProtocolVersion(parseIntOrDefault(txt.get("minpv"), 1));
			if (inst.endsWith("." + VOTER_TYPE)) {
				String storage = txt.get("storageInstanceId");
				// Use the address and port from the DNS records, never a supplied URL.
				if (!remoteSender && storage != null && !storage.isBlank() && srv != null && httpPort > 0) {
					voters.add(new VoterHint(nodeId, storage, "https://" + rawHostIp + ":" + httpPort, protocolVersion,
							minProtocolVersion, now.plusSeconds(Math.min(DEFAULT_TTL_SECONDS, effectiveTtl))));
				}
				continue;
			}
			if (httpPort > 0 || goodbye) {
				peers.add(new DiscoveredPeer(nodeId, role, epoch, seq, hostIp, httpPort, url, os, arch, effectiveTtl,
						goodbye, now, protocolVersion, minProtocolVersion));
			}
		}
		return new DecodedMdnsPacket(queriesTigerTeam, peers, queriesVoters, voters);
	}

	private static Map<String, String> parseTxtRecords(byte[] buf, int start, int end) {
		Map<String, String> out = new LinkedHashMap<>();
		int p = start;
		while (p < end) {
			int len = Byte.toUnsignedInt(buf[p++]);
			if (p + len > end) {
				break;
			}
			if (len > 0) {
				String s = new String(buf, p, len, StandardCharsets.UTF_8);
				int eq = s.indexOf('=');
				if (eq > 0) {
					out.put(s.substring(0, eq), s.substring(eq + 1));
				}
			}
			p += len;
		}
		return out;
	}

	private static void writeResourceRecord(
		DataOutputStream out, String name, int type, int rrClass, int ttlSeconds, byte[] rdata) throws IOException {
		writeDomainName(out, name);
		out.writeShort(type);
		out.writeShort(rrClass);
		out.writeInt(ttlSeconds);
		out.writeShort(rdata.length);
		out.write(rdata);
	}

	private static byte[] encodeDomainNameBytes(String fqdn) throws IOException {
		ByteArrayOutputStream baos = new ByteArrayOutputStream(64);
		DataOutputStream out = new DataOutputStream(baos);
		writeDomainName(out, fqdn);
		out.flush();
		return baos.toByteArray();
	}

	private static void writeDomainName(DataOutputStream out, String fqdn) throws IOException {
		String trimmed = fqdn.endsWith(".") ? fqdn.substring(0, fqdn.length() - 1) : fqdn;
		if (!trimmed.isEmpty()) {
			for (String label : trimmed.split("\\.")) {
				byte[] utf8 = label.getBytes(StandardCharsets.UTF_8);
				if (utf8.length == 0 || utf8.length > 63) {
					throw new IllegalArgumentException("Invalid DNS label '" + label + "' in " + fqdn);
				}
				out.writeByte(utf8.length);
				out.write(utf8);
			}
		}
		out.writeByte(0);
	}

	private record NameRead(String name, int nextOffset) {
	}

	private static NameRead readDomainName(byte[] buf, int msgStart, int msgEnd, int startPos) {
		StringBuilder sb = new StringBuilder(64);
		int pos = startPos;
		int nextOffsetAfterFirstPointer = -1;
		int jumps = 0;

		while (pos < msgEnd && jumps <= 16) {
			int len = Byte.toUnsignedInt(buf[pos]);
			if (len == 0) {
				int finalNext = (nextOffsetAfterFirstPointer >= 0) ? nextOffsetAfterFirstPointer : (pos + 1);
				return new NameRead(sb.toString(), finalNext);
			}
			if ((len & 0xC0) == 0xC0) {
				if (pos + 1 >= msgEnd) {
					return null;
				}
				int ptrOffset = ((len & 0x3F) << 8) | Byte.toUnsignedInt(buf[pos + 1]);
				if (nextOffsetAfterFirstPointer < 0) {
					nextOffsetAfterFirstPointer = pos + 2;
				}
				int target = msgStart + ptrOffset;
				if (target < msgStart || target >= msgEnd) {
					return null;
				}
				pos = target;
				jumps++;
				continue;
			}
			if ((len & 0xC0) != 0) {
				return null;
			}
			pos++;
			if (pos + len > msgEnd) {
				return null;
			}
			sb.append(new String(buf, pos, len, StandardCharsets.UTF_8)).append('.');
			pos += len;
		}
		return null;
	}

	private static int readU16(byte[] buf, int off) {
		return ((buf[off] & 0xFF) << 8) | (buf[off + 1] & 0xFF);
	}

	private static int readS32(byte[] buf, int off) {
		return ((buf[off] & 0xFF) << 24) | ((buf[off + 1] & 0xFF) << 16) | ((buf[off + 2] & 0xFF) << 8)
				| (buf[off + 3] & 0xFF);
	}

	private static String sanitizeDnsLabel(String raw) {
		if (raw == null || raw.isBlank()) {
			return "node";
		}
		StringBuilder sb = new StringBuilder();
		for (int i = 0; i < raw.length() && sb.length() < 48; i++) {
			char c = raw.charAt(i);
			if ((c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z') || (c >= '0' && c <= '9') || c == '-') {
				sb.append(Character.toLowerCase(c));
			} else {
				sb.append('-');
			}
		}
		String s = sb.toString();
		return s.isEmpty() ? "node" : s;
	}

	private static int parseIntOrDefault(String s, int fallback) {
		if (s == null) {
			return fallback;
		}
		try {
			return Integer.parseInt(s.trim());
		} catch (NumberFormatException e) {
			return fallback;
		}
	}

	private static long parseLongOrDefault(String s, long fallback) {
		if (s == null) {
			return fallback;
		}
		try {
			return Long.parseLong(s.trim());
		} catch (NumberFormatException e) {
			return fallback;
		}
	}

	record ClassifiedIpv4(Inet4Address ipv4, int priority) {
	}

	static boolean isEligibleInterface(
		boolean isUp, boolean supportsMulticast, boolean isLoopback, boolean includeLoopback, boolean loopbackOnly) {
		if (!isUp) {
			return false;
		}
		if (loopbackOnly) {
			return isLoopback;
		}
		if (isLoopback && !includeLoopback) {
			return false;
		}
		return supportsMulticast || (isLoopback && includeLoopback);
	}

	static boolean isVirtualInterfaceName(String ifaceName, String displayName) {
		String n = ifaceName == null ? "" : ifaceName.trim().toLowerCase(Locale.ROOT);
		String combined = (n + " " + (displayName == null ? "" : displayName)).toLowerCase(Locale.ROOT);
		if (combined.contains("vethernet") || combined.contains("wsl") || combined.contains("docker")
				|| combined.contains("hyper-v") || combined.contains("vbox") || combined.contains("vmware")
				|| combined.contains("podman") || combined.contains("flannel") || combined.contains("tailscale")
				|| combined.contains("virbr") || combined.contains("lxcbr") || combined.contains("lxdbr")) {
			return true;
		}
		return n.startsWith("br-") || n.startsWith("veth") || n.startsWith("virbr") || n.startsWith("podman")
				|| n.startsWith("cni") || n.startsWith("flannel") || n.startsWith("cali") || n.startsWith("lxcbr")
				|| n.startsWith("lxdbr") || n.startsWith("tailscale") || n.startsWith("wg") || n.startsWith("vmnet")
				|| n.startsWith("utun") || n.startsWith("bridge") || n.startsWith("vmenet");
	}

	/** The rank of loopback, after every LAN address. */
	static final int LOOPBACK_PRIORITY = 6;

	/**
	 * Lower is better: RFC 1918 on a real interface, then link-local on one, then Tailscale
	 * ({@code 100.64.0.0/10}, on any interface), then RFC 1918 and link-local on virtual interfaces
	 * such as Hyper-V, WSL or Docker, then loopback.
	 */
	static int classifyLanOrLoopbackIpv4(Inet4Address ipv4, boolean isLoopbackInterface, boolean looksVirtual) {
		if (ipv4 == null || ipv4.isAnyLocalAddress() || ipv4.isMulticastAddress()) {
			return -1;
		}
		if (isLoopbackInterface || ipv4.isLoopbackAddress()) {
			return (isLoopbackInterface && ipv4.isLoopbackAddress()) ? LOOPBACK_PRIORITY : -1;
		}
		if (ipv4.isSiteLocalAddress()) {
			return looksVirtual ? 4 : 1;
		}
		if (NetworkAddressFilter.classify(ipv4) == NetworkAddressFilter.Kind.TAILSCALE) {
			return 3;
		}
		if (ipv4.isLinkLocalAddress()) {
			return looksVirtual ? 5 : 2;
		}
		// Exclude public WAN and non-LAN addresses from mDNS and LAN URL advertisement.
		return -1;
	}

	static boolean isWirelessInterfaceName(String ifaceName, String displayName) {
		String n = ifaceName == null ? "" : ifaceName.trim().toLowerCase(Locale.ROOT);
		String d = displayName == null ? "" : displayName.toLowerCase(Locale.ROOT);
		return n.startsWith("wl") || n.startsWith("wireless") || n.startsWith("ath") || d.contains("wi-fi")
				|| d.contains("wifi") || d.contains("wireless") || d.contains("wlan") || d.contains("802.11");
	}

	/**
	 * Orders interfaces for the advertised address: by the kind of address, wired before Wi-Fi,
	 * then by name. macOS does not tell the kinds apart, there en0 comes before en1. The system's
	 * own order is no help, because it differs between systems.
	 */
	static final java.util.Comparator<NicName> NIC_ORDER = java.util.Comparator.comparingInt(NicName::priority)
			.thenComparing(n -> isWirelessInterfaceName(n.name(), n.displayName()))
			.thenComparingInt(n -> n.name().length()).thenComparing(NicName::name);

	record NicName(int priority, String name, String displayName) {
	}

	private static NicName nicName(NetworkInterface nic, int priority) {
		return new NicName(priority, String.valueOf(nic.getName()), nic.getDisplayName());
	}

	static ClassifiedIpv4 selectBestIpv4ForInterface(
		Iterable<InetAddress> addresses, boolean isLoopbackInterface, boolean looksVirtual) {
		ClassifiedIpv4 best = null;
		for (InetAddress addr : addresses) {
			if (addr instanceof Inet4Address ipv4) {
				int priority = classifyLanOrLoopbackIpv4(ipv4, isLoopbackInterface, looksVirtual);
				if (priority > 0 && (best == null || priority < best.priority())) {
					best = new ClassifiedIpv4(ipv4, priority);
					if (priority == 1) {
						break;
					}
				}
			}
		}
		return best;
	}

	static String selectPreferredLanIpv4() {
		try {
			ClassifiedIpv4 best = null;
			NicName bestName = null;
			Enumeration<NetworkInterface> ifaces = NetworkInterface.getNetworkInterfaces();
			if (ifaces == null) {
				return "127.0.0.1";
			}
			for (NetworkInterface nif : Collections.list(ifaces)) {
				try {
					if (!nif.isUp() || nif.isLoopback()) {
						continue;
					}
					boolean looksVirtual = isVirtualInterfaceName(nif.getName(), nif.getDisplayName());
					ClassifiedIpv4 cand = selectBestIpv4ForInterface(Collections.list(nif.getInetAddresses()), false,
							looksVirtual);
					if (cand == null || cand.priority() >= LOOPBACK_PRIORITY)
						continue;
					var name = nicName(nif, cand.priority());
					if (best == null || NIC_ORDER.compare(name, bestName) < 0) {
						best = cand;
						bestName = name;
					}
				} catch (IOException ignored) {
				}
			}
			if (best != null) {
				return best.ipv4().getHostAddress();
			}
		} catch (Exception ignored) {
		}
		return "127.0.0.1";
	}

	private static List<NicAddress> discoverEligibleInterfaces(boolean includeLoopback, boolean loopbackOnly)
			throws IOException {
		List<NicAddress> lanCandidates = new ArrayList<>();
		List<NicAddress> loopback = new ArrayList<>();

		Enumeration<NetworkInterface> ifaces = NetworkInterface.getNetworkInterfaces();
		if (ifaces == null) {
			return List.of();
		}
		for (NetworkInterface nif : Collections.list(ifaces)) {
			try {
				boolean isLoop = nif.isLoopback();
				if (!nif.isUp()) {
					continue;
				}
				boolean looksVirtual = isVirtualInterfaceName(nif.getName(), nif.getDisplayName());
				ClassifiedIpv4 chosen = selectBestIpv4ForInterface(Collections.list(nif.getInetAddresses()), isLoop,
						looksVirtual);
				if (chosen == null) {
					continue;
				}
				if (chosen.priority() == LOOPBACK_PRIORITY) {
					loopback.add(new NicAddress(nif, chosen.ipv4(), LOOPBACK_PRIORITY));
				} else if (isEligibleInterface(nif.isUp(), nif.supportsMulticast(), isLoop, includeLoopback,
						loopbackOnly)) {
					lanCandidates.add(new NicAddress(nif, chosen.ipv4(), chosen.priority()));
				}
			} catch (IOException ignored) {
			}
		}

		if (loopbackOnly) {
			return List.copyOf(loopback);
		}
		lanCandidates.sort(
				java.util.Comparator.comparing(nic -> nicName(nic.networkInterface(), nic.priority()), NIC_ORDER));
		List<NicAddress> ordered = new ArrayList<>(lanCandidates.size() + loopback.size());
		ordered.addAll(lanCandidates);
		if (isEligibleInterface(true, false, true, includeLoopback, false) || ordered.isEmpty()) {
			ordered.addAll(loopback);
		}
		return ordered;
	}

	private static boolean urlHasLoopbackHost(String rawUrl) {
		if (rawUrl == null || rawUrl.isBlank()) {
			return false;
		}
		try {
			return TigerTeamTlsAndAuth.isLoopbackHost(URI.create(rawUrl.trim()).getHost());
		} catch (Exception e) {
			return false;
		}
	}

	private static boolean isRemoteNonLoopbackSender(InetAddress senderAddress) {
		if (senderAddress == null || senderAddress.isLoopbackAddress() || senderAddress.isAnyLocalAddress()) {
			return false;
		}
		try {
			return NetworkInterface.getByInetAddress(senderAddress) == null;
		} catch (IOException e) {
			return true;
		}
	}

	record NicAddress(NetworkInterface networkInterface, Inet4Address ipv4, int priority) {
		String address() {
			return networkInterface.getName() + "=" + ipv4.getHostAddress();
		}
	}

	private record BoundInterface(NetworkInterface networkInterface, Inet4Address ipv4, DatagramChannel channel,
			MembershipKey membershipKey, int priority) {
		String address() {
			return networkInterface.getName() + "=" + ipv4.getHostAddress();
		}
	}

	private record SrvData(int port, String targetHost) {
	}
}
