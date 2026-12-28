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

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.FilterInputStream;
import java.io.IOException;
import java.io.InputStream;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.Supplier;
import java.util.zip.Deflater;
import java.util.zip.GZIPInputStream;
import java.util.zip.GZIPOutputStream;

import se.hirt.mcp.tigerteam.TigerTeamModel.ClusterSnapshot;
import tools.jackson.databind.ObjectMapper;

/** One exporter per process. Each caller supplies the version observed on arrival. */
final class SnapshotPublisher implements AutoCloseable {
	private final java.util.concurrent.ScheduledExecutorService executor = Executors
			.newSingleThreadScheduledExecutor(r -> {
				var t = new Thread(r, "tigerteam-snapshot");
				t.setDaemon(true);
				return t;
			});
	final AtomicLong exports = new AtomicLong(), bytesSent = new AtomicLong();
	private final java.util.concurrent.ExecutorService deltas = Executors
			.newSingleThreadExecutor(Thread.ofPlatform().name("tigerteam-delta").daemon().factory());
	final AtomicLong deltaBytesSent = new AtomicLong();
	private Cached current;

	record Payload(long version, byte[] bytes, boolean gzip) {
	}

	private static final class SnapshotGzip extends GZIPOutputStream {
		long plainSize;

		SnapshotGzip(ByteArrayOutputStream output) throws IOException {
			super(output, 32768);
			def.setLevel(Deflater.BEST_SPEED);
		}

		@Override
		public void write(byte[] bytes, int offset, int length) throws IOException {
			super.write(bytes, offset, length);
			plainSize += length;
		}
	}

	private static final class Cached {
		final String hub;
		final long epoch, version, created;
		final long plainSize;
		final byte[] compressed;

		Cached(ClusterSnapshot snapshot, ObjectMapper mapper) {
			hub = snapshot.hubNodeId();
			epoch = snapshot.hubEpoch();
			version = snapshot.stateVersion();
			var output = new ByteArrayOutputStream();
			try (var zip = new SnapshotGzip(output)) {
				mapper.writeValue(zip, snapshot);
				plainSize = zip.plainSize;
			} catch (IOException e) {
				throw new java.io.UncheckedIOException(e);
			}
			compressed = output.toByteArray();
			created = System.nanoTime();
		}

		Payload body(boolean acceptGzip) throws IOException {
			if (acceptGzip && plainSize > 1024)
				return new Payload(version, compressed, true);
			try (var input = new GZIPInputStream(new ByteArrayInputStream(compressed))) {
				return new Payload(version, input.readAllBytes(), false);
			}
		}
	}

	CompletableFuture<Payload> request(
		String hub, long epoch, long floor, boolean gzip, ObjectMapper mapper, Supplier<ClusterSnapshot> source) {
		return CompletableFuture.supplyAsync(() -> {
			if (current == null || !current.hub.equals(hub) || epoch != current.epoch || current.version < floor
					|| System.nanoTime() - current.created >= TimeUnit.SECONDS.toNanos(2)) {
				current = null;
				var snapshot = source.get();
				if (snapshot.stateVersion() == null || snapshot.stateVersion() < floor
						|| !hub.equals(snapshot.hubNodeId()) || epoch != snapshot.hubEpoch())
					throw new IllegalStateException("Leadership or snapshot version changed during export");
				current = new Cached(snapshot, mapper);
				exports.incrementAndGet();
				// Never retain a series of large snapshots in delayed cleanup closures.
				long created = current.created;
				executor.schedule(() -> {
					if (current != null && current.created == created)
						current = null;
				}, 2, TimeUnit.SECONDS);
			}
			try {
				return current.body(gzip);
			} catch (IOException e) {
				throw new java.io.UncheckedIOException(e);
			}
		}, executor);
	}

	CompletableFuture<Payload> delta(boolean gzip, ObjectMapper mapper, Supplier<Object> source) {
		return CompletableFuture.supplyAsync(() -> {
			Object answer = source.get();
			byte[] bytes = mapper.writeValueAsBytes(answer);
			long version = answer instanceof TigerTeamModel.ClusterDelta d ? d.stateVersion() : -1;
			if (bytes.length > ReplicaDelta.MAX_BYTES) {
				bytes = mapper.writeValueAsBytes(java.util.Map.of("full", true, "reason", "content limit"));
				version = -1;
			}
			try {
				if (gzip && bytes.length > 1024)
					return new Payload(version, compress(bytes), true);
				return new Payload(version, bytes, false);
			} catch (IOException e) {
				throw new java.io.UncheckedIOException(e);
			}
		}, deltas);
	}

	static byte[] compress(byte[] bytes) throws IOException {
		var result = new ByteArrayOutputStream();
		try (var zip = new SnapshotGzip(result)) {
			zip.write(bytes);
		}
		return result.toByteArray();
	}

	/** Count bytes before decompression, including responses without Content-Length. */
	static final class WireInput extends FilterInputStream {
		private long count;

		WireInput(InputStream source) {
			super(source);
		}

		long bytes() {
			return count;
		}

		@Override
		public int read() throws IOException {
			int value = super.read();
			if (value >= 0)
				count++;
			return value;
		}

		@Override
		public int read(byte[] b, int off, int len) throws IOException {
			int n = super.read(b, off, len);
			if (n > 0)
				count += n;
			return n;
		}
	}

	static InputStream decoded(InputStream wire, boolean gzip, long limit) throws IOException {
		return new FilterInputStream(gzip ? new GZIPInputStream(wire, 32768) : wire) {
			long remaining = limit;

			private void count(long n) throws IOException {
				if (n > 0 && (remaining -= n) < 0)
					throw new IOException("Snapshot exceeds decompressed size limit");
			}

			@Override
			public int read() throws IOException {
				int b = super.read();
				if (b != -1)
					count(1);
				return b;
			}

			@Override
			public int read(byte[] buffer, int offset, int length) throws IOException {
				int n = super.read(buffer, offset, (int) Math.min(length, remaining + 1));
				count(n);
				return n;
			}

			@Override
			public long skip(long n) throws IOException {
				long skipped = super.skip(Math.min(n, remaining + 1));
				count(skipped);
				return skipped;
			}
		};
	}

	@Override
	public void close() {
		executor.shutdownNow();
		deltas.shutdownNow();
	}
}
