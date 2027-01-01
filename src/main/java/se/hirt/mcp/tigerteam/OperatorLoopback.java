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
import java.net.NetworkInterface;
import java.net.SocketException;
import java.util.Collections;
import java.util.Locale;

import io.quarkus.runtime.ShutdownEvent;
import io.quarkus.vertx.http.HttpServer;
import io.quarkus.vertx.http.HttpServerStart;
import io.vertx.core.Future;
import io.vertx.core.Vertx;
import io.vertx.ext.web.Router;
import jakarta.enterprise.context.ApplicationScoped;
import jakarta.enterprise.event.Observes;
import jakarta.enterprise.event.ObservesAsync;
import jakarta.enterprise.inject.Instance;
import jakarta.inject.Inject;
import org.eclipse.microprofile.config.inject.ConfigProperty;
import org.jboss.logging.Logger;

/**
 * Both loopback addresses for the console (TT-12c §2.3.1): Quarkus listens on {@code 127.0.0.1},
 * and this class adds {@code [::1]} on the same port with the same router. A passkey is bound to
 * {@code localhost}, which a browser may resolve to either address. If another program holds
 * {@code [::1]:<port>}, it would receive the passkey ceremonies, so enrollment, signing and the
 * redirect to {@code localhost} stay off until this process owns both addresses.
 */
@ApplicationScoped
public class OperatorLoopback {
	private static final Logger LOG = Logger.getLogger(OperatorLoopback.class);

	/** Only {@link #OWNED} and {@link #NO_IPV6} let passkeys be used on {@code localhost}. */
	enum State {
		/** The {@code [::1]} listener has not answered yet. */
		PENDING,
		/** This process listens on both addresses. */
		OWNED,
		/** The host has no IPv6 loopback, so {@code localhost} can only be {@code 127.0.0.1}. */
		NO_IPV6,
		/** Another program holds {@code [::1]:<port>}, or the bind failed for another reason. */
		OCCUPIED,
		/** The console does not listen on {@code 127.0.0.1}, for instance on a LAN address. */
		NOT_LOOPBACK
	}

	@Inject
	Vertx vertx;

	@Inject
	Instance<HttpServer> httpServer;

	@ConfigProperty(name = "quarkus.http.host", defaultValue = "127.0.0.1")
	String host;

	private volatile Router router;
	private volatile io.vertx.core.http.HttpServer ipv6;
	private volatile State state = State.PENDING;
	private volatile int port;
	private volatile String problem = "";

	void captureRouter(
		@Observes
		Router router) {
		this.router = router;
	}

	void onHttpServerStart(
		@ObservesAsync
		HttpServerStart start) {
		start(httpServer.get().getPort());
	}

	void onStop(
		@Observes
		ShutdownEvent event) {
		var server = ipv6;
		ipv6 = null;
		if (server != null)
			server.close();
	}

	/** Binds {@code [::1]:port} once. Returns when the bind has an answer. */
	synchronized void start(int port) {
		if (port <= 0 || state != State.PENDING || router == null)
			return;
		this.port = port;
		String h = host == null ? "" : host.trim().toLowerCase(Locale.ROOT);
		if (h.equals("::") || h.equals("[::]")) {
			// A dual-stack wildcard listener already holds [::1].
			state = State.OWNED;
			return;
		}
		if (!h.equals("127.0.0.1") && !h.equals("0.0.0.0") && !h.equals("localhost")) {
			state = State.NOT_LOOPBACK;
			problem = "The console listens on " + host + ", not on 127.0.0.1.";
			return;
		}
		if (!hasIpv6Loopback()) {
			state = State.NO_IPV6;
			return;
		}
		Future<io.vertx.core.http.HttpServer> bound = vertx.createHttpServer().requestHandler(router).listen(port,
				"::1");
		try {
			ipv6 = bound.toCompletionStage().toCompletableFuture().get();
			state = State.OWNED;
		} catch (Exception e) {
			state = State.OCCUPIED;
			Throwable cause = e.getCause() != null ? e.getCause() : e;
			problem = "Another program uses [::1]:" + port + " (" + cause.getMessage()
					+ "). Passkeys stay off on this machine until it is stopped.";
			LOG.warn(problem);
		}
	}

	State state() {
		return state;
	}

	/** Whether a passkey ceremony on {@code localhost} reaches only this process. */
	boolean passkeysAllowed() {
		return allowed(state);
	}

	static boolean allowed(State s) {
		return s == State.OWNED || s == State.NO_IPV6;
	}

	/** For the console banner and {@code ipv6LoopbackOccupied}: anything but a known good state. */
	boolean occupied() {
		return !passkeysAllowed();
	}

	String problem() {
		return state == State.PENDING ? "The console has not finished starting." : problem;
	}

	int port() {
		return port;
	}

	/**
	 * Whether {@code redirect} is needed: a page asked for by address, not by {@code localhost}.
	 */
	static boolean byAddress(String hostPart) {
		if (hostPart == null)
			return false;
		String h = hostPart.trim().toLowerCase(Locale.ROOT);
		return h.equals("127.0.0.1") || h.equals("::1") || h.equals("[::1]");
	}

	private static boolean hasIpv6Loopback() {
		try {
			for (NetworkInterface ni : Collections.list(NetworkInterface.getNetworkInterfaces())) {
				if (!ni.isLoopback() || !ni.isUp())
					continue;
				for (var a : Collections.list(ni.getInetAddresses()))
					if (a instanceof Inet6Address && a.isLoopbackAddress())
						return true;
			}
		} catch (SocketException e) {
			// Unknown: assume IPv6 exists, so a failed bind counts as occupied.
			return true;
		}
		return false;
	}
}
