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

/**
 * The operating system's own check that the person at this machine wants a Creator key enrolled or
 * recovered (TT-12c §2.3.2 step 3, §2.3.3). {@link #system()} asks through
 * {@link OperatorOsEnrollmentGate}; {@link #REFUSE} answers {@code 412} for every request and is
 * meant for tests. It always runs on a worker thread, never on the event loop.
 */
@FunctionalInterface
interface OperatorOsGate {
	/** What the person is asked to confirm. */
	enum Purpose {
		/**
		 * {@code POST /api/operator/enroll}: "Enroll TigerTeam MCP Creator Key <fingerprint16>".
		 */
		ENROLL,
		/** {@code --reset-operator}: no key is named. */
		RESET_CLI,
		/** {@code --trust-operator-root}: "Trust TigerTeam MCP Creator Key <fingerprint16>". */
		TRUST_CLI
	}

	/** As {@code OperatorOsEnrollmentGate.Result}: only {@code verified} counts as a yes. */
	record Result(boolean verified, int httpStatus, String errorCode, String message) {
	}

	/**
	 * @param fingerprint16
	 *            the first 16 hex digits of the key, or null for {@link Purpose#RESET_CLI}
	 */
	Result verify(Purpose purpose, String fingerprint16);

	/** Never asks and never agrees: for tests, so no prompt opens on the machine that runs them. */
	OperatorOsGate REFUSE = (purpose, fingerprint16) -> new Result(false, 412, "os_gate_unavailable",
			"This server does not ask the operating system to confirm a Creator key.");

	/**
	 * The operating system's own prompt: polkit on Linux for an enrollment and sudo for the command
	 * line, Touch ID or the password on macOS, Windows Hello or the password on Windows.
	 */
	static OperatorOsGate system() {
		var gate = new OperatorOsEnrollmentGate();
		return (purpose, fingerprint16) -> of(switch (purpose) {
		case ENROLL -> gate.verifyEnrollment(fingerprint16, WatchCommands.program());
		case RESET_CLI -> gate.verifyCliRecovery();
		case TRUST_CLI -> gate.verifyCliRecovery(fingerprint16);
		});
	}

	private static Result of(OperatorOsEnrollmentGate.Result r) {
		return new Result(r.verified(), r.httpStatus(), r.errorCode(), r.message());
	}
}
