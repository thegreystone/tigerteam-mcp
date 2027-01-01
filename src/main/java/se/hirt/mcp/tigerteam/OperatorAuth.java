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

import java.util.Map;
import java.util.concurrent.Callable;

/**
 * Records on each event of the operator how the server let the request in. An agent on this machine
 * can reach the console too, so none of these methods proves who acted.
 */
final class OperatorAuth {
	static final String METHOD_FIELD = "operatorAuthMethod", VERIFIED_FIELD = "operatorVerified";
	/** The console accepted a direct loopback request. */
	static final String LOOPBACK = "loopback";
	/** The request carried the operator token. */
	static final String TOKEN = "token";
	/**
	 * A copy of a message or document from another history. How that one was sent is not known
	 * here.
	 */
	static final String CARRIED = "carried";
	/** No access check was made, for example in a direct call inside this process. */
	static final String NONE = "none";

	private static final ScopedValue<String> METHOD = ScopedValue.newInstance();
	/** {@code details.operatorProof} of a signed request (§2.4.2 step 5). */
	private static final ScopedValue<Map<String, Object>> PROOF = ScopedValue.newInstance();

	private OperatorAuth() {
	}

	/** Runs an action of the operator. The events it writes in this thread name the method. */
	static <T> T with(String method, Callable<T> action) throws Exception {
		return ScopedValue.where(METHOD, method == null ? NONE : method).call(action::call);
	}

	/**
	 * Runs a signed action of the operator. Every operator event that it writes in this thread
	 * carries {@code operatorProof}, which readers check again (TT-12de §1.3).
	 */
	static <T> T signed(String method, Map<String, Object> operatorProof, Callable<T> action) throws Exception {
		return ScopedValue.where(METHOD, method).where(PROOF, Map.copyOf(operatorProof)).call(action::call);
	}

	/** Whether this thread runs a signed action. */
	static boolean signing() {
		return PROOF.isBound();
	}

	/**
	 * Whether these marked details are of an operator write that the console or the token
	 * authorized without a signature.
	 */
	static boolean unsigned(Map<String, Object> details) {
		return unsigned(details.get(METHOD_FIELD));
	}

	/**
	 * Whether this thread runs an operator write that the console or the token authorized without a
	 * signature, for a write that has no event to check.
	 */
	static boolean unsignedRequest() {
		return unsigned(METHOD.orElse(NONE));
	}

	private static boolean unsigned(Object method) {
		return !PROOF.isBound() && (LOOPBACK.equals(method) || TOKEN.equals(method));
	}

	/**
	 * Adds the two fields to the details of an operator event. A method that is there stays. In a
	 * signed action the event also gets its proof, unless it has one.
	 */
	static void mark(Map<String, Object> details) {
		details.putIfAbsent(METHOD_FIELD, METHOD.orElse(details.containsKey(CarriedItems.ORIGIN) ? CARRIED : NONE));
		details.put(VERIFIED_FIELD, false);
		if (PROOF.isBound() && !details.containsKey(CarriedItems.ORIGIN))
			details.putIfAbsent(OperatorEventMatcher.PROOF, PROOF.get());
	}
}
