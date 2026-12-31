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

import java.net.Inet4Address;
import java.net.Inet6Address;
import java.net.InetAddress;
import java.net.NetworkInterface;
import java.net.SocketException;
import java.net.UnknownHostException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.Collections;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Locale;
import java.util.Set;

/**
 * Decides which local addresses the TLS listener binds and which peers may call the operator
 * routes. A machine with a public interface must not offer the listener there: only loopback, RFC
 * 1918, Tailscale ({@code 100.64.0.0/10}) and IPv6 unique local addresses are bound unless the user
 * names other addresses in {@code TIGERTEAM_LAN_BIND}.
 */
final class NetworkAddressFilter {
	/**
	 * {@code 127.0.0.1}, which the listener binds first. A method and not a constant: a native
	 * image must not carry an address object created at build time.
	 */
	static InetAddress anchor() {
		return literal("127.0.0.1");
	}

	enum Kind {
		LOOPBACK, PRIVATE, TAILSCALE, UNIQUE_LOCAL, LINK_LOCAL, PUBLIC, OTHER;

		boolean boundByDefault() {
			return this == LOOPBACK || this == PRIVATE || this == TAILSCALE || this == UNIQUE_LOCAL;
		}
	}

	/**
	 * What the listener binds besides the {@link #anchor()}, or the one wildcard socket on
	 * {@code wildcardHost}. Java binds {@code ::} for both wildcards when IPv6 is available, so
	 * either serves IPv6 as well as IPv4: only a list of addresses keeps the listener off some of
	 * them.
	 */
	record BindPlan(boolean wildcard, List<InetAddress> secondaries, String wildcardHost) {
		static final BindPlan ANCHOR_ONLY = new BindPlan(false, List.of(), null);

		static BindPlan all(String host) {
			return new BindPlan(true, List.of(), host);
		}
	}

	private NetworkAddressFilter() {
	}

	/** {@code ::ffff:a.b.c.d} is the IPv4 address {@code a.b.c.d}. */
	static InetAddress unwrap(InetAddress address) {
		if (address instanceof Inet6Address v6) {
			byte[] b = v6.getAddress();
			for (int i = 0; i < 10; i++) {
				if (b[i] != 0)
					return address;
			}
			if ((b[10] & 0xff) == 0xff && (b[11] & 0xff) == 0xff) {
				try {
					return InetAddress.getByAddress(Arrays.copyOfRange(b, 12, 16));
				} catch (UnknownHostException impossible) {
					return address;
				}
			}
		}
		return address;
	}

	static Kind classify(InetAddress address) {
		if (address == null)
			return Kind.OTHER;
		InetAddress a = unwrap(address);
		if (a.isAnyLocalAddress() || a.isMulticastAddress())
			return Kind.OTHER;
		if (a.isLoopbackAddress())
			return Kind.LOOPBACK;
		byte[] b = a.getAddress();
		if (a instanceof Inet4Address) {
			int b0 = b[0] & 0xff, b1 = b[1] & 0xff;
			if (a.isSiteLocalAddress())
				return Kind.PRIVATE;
			if (b0 == 100 && (b1 & 0xc0) == 64)
				return Kind.TAILSCALE;
			if (a.isLinkLocalAddress())
				return Kind.LINK_LOCAL;
			return Kind.PUBLIC;
		}
		if (a.isLinkLocalAddress())
			return Kind.LINK_LOCAL;
		if ((b[0] & 0xfe) == 0xfc)
			return Kind.UNIQUE_LOCAL;
		// fec0::/10 is deprecated and has no agreed meaning, so it is not bound.
		if (a.isSiteLocalAddress())
			return Kind.OTHER;
		return Kind.PUBLIC;
	}

	/**
	 * Peers that may call {@code /api/operator/*}, also when the user binds everything: never a
	 * public address, unless the user named it.
	 */
	static boolean isAllowedOperatorSource(InetAddress peer, Collection<InetAddress> named) {
		if (peer == null)
			return false;
		InetAddress p = withoutScope(unwrap(peer));
		Kind kind = classify(p);
		if (kind != Kind.PUBLIC && kind != Kind.OTHER)
			return true;
		for (InetAddress n : named) {
			if (withoutScope(unwrap(n)).equals(p))
				return true;
		}
		return false;
	}

	static boolean isAllowedOperatorSource(String peer, Collection<InetAddress> named) {
		InetAddress parsed = parseLiteral(peer);
		return parsed != null && isAllowedOperatorSource(parsed, named);
	}

	/**
	 * The plan for the listener. {@code lanBind} is {@code TIGERTEAM_LAN_BIND}: unset binds the
	 * allowed local addresses, a wildcard binds everything, a list binds exactly those addresses.
	 * The advertise host is bound too when it is one of this machine's addresses.
	 */
	static BindPlan plan(String lanBind, String advertiseHost, Collection<InetAddress> local) {
		Set<InetAddress> secondaries = new LinkedHashSet<>();
		String bind = lanBind == null ? "" : lanBind.trim();
		if (!bind.isEmpty()) {
			for (String part : bind.split(",")) {
				String p = part.trim();
				if (p.isEmpty())
					continue;
				// :: and * need IPv6 on the system. 0.0.0.0 binds without it, and serves IPv6 too where it is on.
				if (p.equals("0.0.0.0"))
					return BindPlan.all("0.0.0.0");
				if (p.equals("*") || p.equals("::") || p.equals("[::]"))
					return BindPlan.all("::");
				InetAddress a = parseLiteral(p);
				if (a == null)
					throw new IllegalArgumentException("TIGERTEAM_LAN_BIND must list IP addresses: " + p);
				secondaries.add(a);
			}
		} else {
			for (InetAddress a : local) {
				if (classify(a).boundByDefault())
					secondaries.add(a);
			}
		}
		InetAddress advertised = advertiseHost == null ? null : parseLiteral(advertiseHost.trim());
		if (advertised != null) {
			for (InetAddress a : local) {
				if (withoutScope(unwrap(a)).equals(withoutScope(unwrap(advertised))))
					secondaries.add(a);
			}
		}
		List<InetAddress> out = new ArrayList<>();
		for (InetAddress a : secondaries) {
			InetAddress u = unwrap(a);
			if (u.equals(anchor()))
				continue;
			// Other 127/8 addresses only answer on loopback, which the anchor serves already.
			if (u instanceof Inet4Address && u.isLoopbackAddress())
				continue;
			out.add(u);
		}
		return new BindPlan(false, List.copyOf(out), null);
	}

	/** The addresses of the interfaces that are up. */
	static List<InetAddress> localAddresses() {
		List<InetAddress> out = new ArrayList<>();
		try {
			var nics = NetworkInterface.getNetworkInterfaces();
			if (nics == null)
				return out;
			for (NetworkInterface nic : Collections.list(nics)) {
				try {
					if (nic.isUp())
						out.addAll(Collections.list(nic.getInetAddresses()));
				} catch (SocketException gone) {
					// The interface went away while we looked at it.
				}
			}
		} catch (SocketException e) {
			// No interface list: the anchor still works.
		}
		return out;
	}

	/**
	 * A host as it goes into a URL: an IPv6 literal in brackets and without its scope, which names
	 * an adapter of this machine and is not valid in a URI; anything else as it is.
	 */
	static String urlHost(String host) {
		InetAddress a = parseLiteral(host);
		if (!(a instanceof Inet6Address))
			return host == null ? "" : host.trim();
		String text = a.getHostAddress();
		int scope = text.indexOf('%');
		return "[" + (scope < 0 ? text : text.substring(0, scope)) + "]";
	}

	/** Only IP literals: a host name must never cause a DNS lookup here. */
	static InetAddress parseLiteral(String text) {
		if (text == null)
			return null;
		String t = text.trim();
		if (t.startsWith("[") && t.endsWith("]"))
			t = t.substring(1, t.length() - 1);
		if (t.isEmpty())
			return null;
		String noScope = t.contains("%") ? t.substring(0, t.indexOf('%')) : t;
		boolean v4 = noScope.matches("\\d{1,3}(\\.\\d{1,3}){3}");
		boolean v6 = noScope.contains(":") && noScope.toLowerCase(Locale.ROOT).matches("[0-9a-f:.]+");
		if (!v4 && !v6)
			return null;
		try {
			return InetAddress.getByName(t);
		} catch (UnknownHostException e) {
			return null;
		}
	}

	private static InetAddress withoutScope(InetAddress a) {
		if (a instanceof Inet6Address v6 && v6.getScopeId() != 0) {
			try {
				return InetAddress.getByAddress(v6.getAddress());
			} catch (UnknownHostException impossible) {
				return a;
			}
		}
		return a;
	}

	private static InetAddress literal(String ip) {
		try {
			return InetAddress.getByName(ip);
		} catch (UnknownHostException e) {
			throw new IllegalStateException(e);
		}
	}
}
