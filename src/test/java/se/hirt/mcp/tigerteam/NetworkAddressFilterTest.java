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

import org.junit.jupiter.api.Test;
import se.hirt.mcp.tigerteam.NetworkAddressFilter.Kind;

import java.net.InetAddress;
import java.net.ServerSocket;
import java.util.List;
import java.util.Set;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/** TT-12b: the TLS listener stays off public addresses. */
class NetworkAddressFilterTest {

	private static InetAddress ip(String literal) {
		return NetworkAddressFilter.parseLiteral(literal);
	}

	@Test
	void classifiesTheRanges() {
		assertEquals(Kind.LOOPBACK, NetworkAddressFilter.classify(ip("127.0.0.1")));
		assertEquals(Kind.LOOPBACK, NetworkAddressFilter.classify(ip("::1")));
		for (String p : List.of("10.1.2.3", "172.16.0.1", "172.31.255.254", "192.168.1.1"))
			assertEquals(Kind.PRIVATE, NetworkAddressFilter.classify(ip(p)), p);
		assertEquals(Kind.TAILSCALE, NetworkAddressFilter.classify(ip("100.64.0.1")));
		assertEquals(Kind.TAILSCALE, NetworkAddressFilter.classify(ip("100.127.255.255")));
		assertEquals(Kind.PUBLIC, NetworkAddressFilter.classify(ip("100.128.0.1")));
		assertEquals(Kind.PUBLIC, NetworkAddressFilter.classify(ip("100.63.255.255")));
		assertEquals(Kind.UNIQUE_LOCAL, NetworkAddressFilter.classify(ip("fd7a:115c:a1e0::1")));
		assertEquals(Kind.UNIQUE_LOCAL, NetworkAddressFilter.classify(ip("fc00::1")));
		assertEquals(Kind.LINK_LOCAL, NetworkAddressFilter.classify(ip("169.254.1.1")));
		assertEquals(Kind.LINK_LOCAL, NetworkAddressFilter.classify(ip("fe80::1")));
		assertEquals(Kind.PUBLIC, NetworkAddressFilter.classify(ip("85.195.231.125")));
		assertEquals(Kind.PUBLIC, NetworkAddressFilter.classify(ip("172.32.0.1")));
		assertEquals(Kind.PUBLIC, NetworkAddressFilter.classify(ip("2001:db8::1")));
		assertEquals(Kind.OTHER, NetworkAddressFilter.classify(ip("0.0.0.0")));
		assertEquals(Kind.OTHER, NetworkAddressFilter.classify(ip("224.0.0.251")));
	}

	@Test
	void anIpv4MappedAddressIsJudgedAsIpv4() throws Exception {
		// Built from bytes, because Java turns the text form into an Inet4Address by itself.
		byte[] mapped = new byte[16];
		mapped[10] = (byte) 0xff;
		mapped[11] = (byte) 0xff;
		System.arraycopy(new byte[] {85, (byte) 195, (byte) 231, 125}, 0, mapped, 12, 4);
		InetAddress v6 = java.net.Inet6Address.getByAddress(null, mapped, -1);
		assertEquals(ip("85.195.231.125"), NetworkAddressFilter.unwrap(v6));
		assertEquals(Kind.PUBLIC, NetworkAddressFilter.classify(v6));
		assertFalse(NetworkAddressFilter.isAllowedOperatorSource(v6, List.of()));
		assertFalse(NetworkAddressFilter.isAllowedOperatorSource("::ffff:85.195.231.125", List.of()));
		assertTrue(NetworkAddressFilter.isAllowedOperatorSource("::ffff:192.168.1.6", List.of()));
	}

	@Test
	void operatorSourcesAreLocalOrNamed() {
		for (String p : List.of("127.0.0.1", "::1", "192.168.1.6", "100.100.1.2", "fd7a:115c:a1e0::5", "169.254.3.4",
				"fe80::1%1"))
			assertTrue(NetworkAddressFilter.isAllowedOperatorSource(p, List.of()), p);
		assertFalse(NetworkAddressFilter.isAllowedOperatorSource("85.195.231.125", List.of()));
		assertFalse(NetworkAddressFilter.isAllowedOperatorSource("2001:db8::1", List.of()));
		assertTrue(NetworkAddressFilter.isAllowedOperatorSource("85.195.231.125", List.of(ip("85.195.231.125"))));
		assertFalse(NetworkAddressFilter.isAllowedOperatorSource("not-an-ip", List.of()));
		assertFalse(NetworkAddressFilter.isAllowedOperatorSource((String) null, List.of()));
	}

	@Test
	void theDefaultPlanSkipsPublicAndLinkLocalAddresses() {
		// The addresses of a host like server: a LAN card, a public card and Tailscale.
		List<InetAddress> local = List.of(ip("127.0.0.1"), ip("127.0.1.1"), ip("::1"), ip("192.168.1.1"),
				ip("85.195.231.125"), ip("100.101.102.103"), ip("fd7a:115c:a1e0::9"), ip("fe80::1%1"),
				ip("169.254.9.9"), ip("2001:db8::7"), ip("172.21.224.1"));
		var plan = NetworkAddressFilter.plan("", "", local);
		assertFalse(plan.wildcard());
		assertEquals(Set.of(ip("::1"), ip("192.168.1.1"), ip("100.101.102.103"), ip("fd7a:115c:a1e0::9"),
				ip("172.21.224.1")), Set.copyOf(plan.secondaries()));
		assertFalse(plan.secondaries().contains(NetworkAddressFilter.anchor()), "the anchor is bound separately");
	}

	@Test
	void theUserCanNameAddressesOrBindEverything() {
		List<InetAddress> local = List.of(ip("192.168.1.1"), ip("85.195.231.125"));
		for (String all : List.of("0.0.0.0", "::", "*", "[::]"))
			assertTrue(NetworkAddressFilter.plan(all, null, local).wildcard(), all);
		assertEquals("0.0.0.0", NetworkAddressFilter.plan("0.0.0.0", null, local).wildcardHost(), "binds without IPv6");
		for (String both : List.of("::", "*", "[::]"))
			assertEquals("::", NetworkAddressFilter.plan(both, null, local).wildcardHost(), both);
		var named = NetworkAddressFilter.plan(" 85.195.231.125 , fe80::1%1,", null, local);
		assertFalse(named.wildcard());
		assertEquals(List.of(ip("85.195.231.125"), ip("fe80::1%1")), named.secondaries());
		assertThrows(IllegalArgumentException.class, () -> NetworkAddressFilter.plan("server.local", null, local));
	}

	@Test
	void theAdvertisedHostIsBoundWhenItIsLocal() {
		List<InetAddress> local = List.of(ip("192.168.1.1"), ip("85.195.231.125"));
		var plan = NetworkAddressFilter.plan("", "85.195.231.125", local);
		assertEquals(Set.of(ip("192.168.1.1"), ip("85.195.231.125")), Set.copyOf(plan.secondaries()));
		// A host name or a foreign address binds nothing new, and causes no DNS lookup.
		assertEquals(List.of(ip("192.168.1.1")), NetworkAddressFilter.plan("", "hub.example", local).secondaries());
		assertEquals(List.of(ip("192.168.1.1")), NetworkAddressFilter.plan("", "8.8.8.8", local).secondaries());
	}

	@Test
	void literalsOnly() {
		assertNull(NetworkAddressFilter.parseLiteral("localhost"));
		assertNull(NetworkAddressFilter.parseLiteral(""));
		assertNull(NetworkAddressFilter.parseLiteral("deadbeef"));
		assertEquals(ip("::1"), NetworkAddressFilter.parseLiteral("[::1]"));
	}

	@Test
	void theProbeFindsAListenerOnLoopback() throws Exception {
		try (var server = new ServerSocket(0, 1, NetworkAddressFilter.anchor())) {
			assertTrue(TigerTeamClusterService.answersOnLoopback(server.getLocalPort()));
		}
		int free;
		try (var probe = new ServerSocket(0, 1, NetworkAddressFilter.anchor())) {
			free = probe.getLocalPort();
		}
		assertFalse(TigerTeamClusterService.answersOnLoopback(free));
	}

	@Test
	void anIPv6HostGoesIntoAUrlInBracketsAndWithoutItsScope() {
		for (String host : List.of("fd7a:115c:a1e0::1%1", "fd7a:115c:a1e0::1", "[fd7a:115c:a1e0::1]")) {
			String url = "https://" + NetworkAddressFilter.urlHost(host) + ":18089";
			assertEquals("https://[fd7a:115c:a1e0:0:0:0:0:1]:18089", url, host);
			assertEquals(18089, java.net.URI.create(url + "/api/cluster/hello").getPort(), host);
		}
		assertEquals("192.168.1.1", NetworkAddressFilter.urlHost("192.168.1.1"));
		assertEquals("hub.example", NetworkAddressFilter.urlHost(" hub.example "));
	}
}
