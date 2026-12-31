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

import java.net.Inet6Address;
import java.net.InetAddress;
import java.net.NetworkInterface;
import java.net.SocketException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.Comparator;
import java.util.List;
import java.util.function.Predicate;

/**
 * The addresses a machine offers to phones for its operator routes, as {@code host:port}. At most
 * two, best first: RFC 1918 on a real adapter, then Tailscale, then IPv6 unique local addresses.
 * Stored comma-separated in {@code cluster_voters.operator_addresses}.
 */
final class OperatorAddresses {
	static final int MAX = 2;

	private OperatorAddresses() {
	}

	static List<String> select(Collection<InetAddress> bound, int port, Predicate<InetAddress> virtual) {
		List<InetAddress> candidates = new ArrayList<>();
		for (InetAddress a : bound) {
			if (rank(a) < 3
					&& !(NetworkAddressFilter.classify(a) == NetworkAddressFilter.Kind.PRIVATE && virtual.test(a)))
				candidates.add(a);
		}
		candidates.sort(Comparator.comparingInt(OperatorAddresses::rank).thenComparing(a -> a.getHostAddress()));
		List<String> out = new ArrayList<>();
		for (InetAddress a : candidates) {
			if (out.size() == MAX)
				break;
			out.add(hostPort(a, port));
		}
		return out;
	}

	private static int rank(InetAddress a) {
		return switch (NetworkAddressFilter.classify(a)) {
		case PRIVATE -> 0;
		case TAILSCALE -> 1;
		case UNIQUE_LOCAL -> 2;
		default -> 3;
		};
	}

	static String hostPort(InetAddress a, int port) {
		if (a instanceof Inet6Address v6) {
			String host = v6.getHostAddress();
			int scope = host.indexOf('%');
			// A scope names an adapter of this machine, which means nothing to the phone.
			return "[" + (scope < 0 ? host : host.substring(0, scope)) + "]:" + port;
		}
		return a.getHostAddress() + ":" + port;
	}

	static boolean virtualInterface(InetAddress a) {
		try {
			NetworkInterface nic = NetworkInterface.getByInetAddress(a);
			return nic != null && TigerTeamMdnsService.isVirtualInterfaceName(nic.getName(), nic.getDisplayName());
		} catch (SocketException e) {
			return true;
		}
	}

	static String format(List<String> addresses) {
		List<String> clean = new ArrayList<>();
		for (String a : addresses) {
			if (a == null)
				continue;
			String t = a.trim();
			// Never more than a phone needs, and nothing that could break the comma list.
			if (!t.isEmpty() && t.length() <= 64 && !t.contains(",") && clean.size() < MAX)
				clean.add(t);
		}
		return String.join(",", clean);
	}

	static List<String> parse(String text) {
		if (text == null || text.isBlank())
			return List.of();
		return Arrays.stream(text.split(",")).map(String::trim).filter(s -> !s.isEmpty()).limit(MAX).toList();
	}
}
