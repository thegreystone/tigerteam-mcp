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

import java.util.concurrent.TimeUnit;

/**
 * What a process does while another one has the LAN port of this machine. All processes of one
 * store share one port, so that a firewall needs a single opening: whoever binds it has it, and the
 * others open no LAN listener. A random port is only for a port that somebody else has.
 */
final class LanPort {
	/** Who has the port. */
	enum Holder {
		/** A process of this store that knows this rule. */
		SIBLING,
		/** A process of this store with an older version. */
		OLDER_SIBLING,
		/** Another store or another program. */
		OTHER,
		/** The port is in use, but nobody answers. This can be a machine that stands still. */
		SILENT
	}

	enum Step {
		/** Nothing changes, and the port is asked for again. */
		WAIT,
		/** No LAN listener, also not on the random port it may have. */
		NO_LISTENER,
		RANDOM_PORT
	}

	private enum Problem {
		NONE, OTHER, SILENT_SIBLING
	}

	/** Longer than the 20 seconds that a busy Windows machine once stood still. */
	static final long PATIENCE_NANOS = TimeUnit.SECONDS.toNanos(30);
	static final int FAILURES = 6;

	private boolean sibling;
	private int failures;
	private long silentSince;
	private Problem problem = Problem.NONE;

	synchronized Step heard(Holder holder, long nowNanos) {
		if (holder != Holder.SILENT) {
			failures = 0;
			sibling = holder == Holder.SIBLING;
			problem = holder == Holder.OTHER ? Problem.OTHER : Problem.NONE;
			return sibling ? Step.NO_LISTENER : Step.RANDOM_PORT;
		}
		if (failures++ == 0)
			silentSince = nowNanos;
		if (failures < FAILURES || nowNanos - silentSince < PATIENCE_NANOS)
			return Step.WAIT;
		problem = sibling ? Problem.SILENT_SIBLING : Problem.OTHER;
		return sibling ? Step.WAIT : Step.RANDOM_PORT;
	}

	/** This process has the port now. */
	synchronized void taken() {
		failures = 0;
		sibling = false;
		problem = Problem.NONE;
	}

	/**
	 * @param own
	 *            the port this process uses instead, or 0
	 * @return what a person should know, or an empty string
	 */
	synchronized String notice(int port, String machine, int own) {
		return switch (problem) {
		case NONE -> "";
		case OTHER -> "Port " + port + " on " + machine + " is used by another program. " + (own > 0
				? "This server uses port " + own + " instead. A firewall that allows only " + port + " blocks it."
				: "Other machines cannot reach this server.");
		case SILENT_SIBLING -> "Another TigerTeam process on " + machine + " holds port " + port
				+ ", but has not answered for 30 seconds.";
		};
	}
}
