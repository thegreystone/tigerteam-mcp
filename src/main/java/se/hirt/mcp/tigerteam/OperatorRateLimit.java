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

import java.util.Iterator;
import java.util.LinkedHashMap;
import java.util.Map;

/**
 * A token bucket for each peer address: {@code perMinute} requests on average, up to {@code burst}
 * at once. The table is bounded, so many addresses cannot fill the memory; when it is full the
 * oldest entry goes, which at worst gives that peer a fresh bucket.
 */
final class OperatorRateLimit {
	private static final int MAX_PEERS = 4096;
	private final double perNano;
	private final int burst;
	private final Map<String, Bucket> buckets = new LinkedHashMap<>(64, 0.75f, true);

	OperatorRateLimit(int perMinute, int burst) {
		this.perNano = perMinute / 60e9;
		this.burst = burst;
	}

	synchronized boolean tryAcquire(String peer, long nowNanos) {
		String key = peer == null ? "" : peer;
		Bucket b = buckets.get(key);
		if (b == null) {
			if (buckets.size() >= MAX_PEERS) {
				Iterator<String> eldest = buckets.keySet().iterator();
				eldest.next();
				eldest.remove();
			}
			b = new Bucket(burst, nowNanos);
			buckets.put(key, b);
		} else {
			b.tokens = Math.min(burst, b.tokens + (nowNanos - b.refilled) * perNano);
			b.refilled = nowNanos;
		}
		if (b.tokens < 1)
			return false;
		b.tokens -= 1;
		return true;
	}

	private static final class Bucket {
		double tokens;
		long refilled;

		Bucket(double tokens, long refilled) {
			this.tokens = tokens;
			this.refilled = refilled;
		}
	}
}
