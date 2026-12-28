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

import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.channels.FileChannel;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.util.List;
import java.util.ArrayList;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;

/**
 * A separate JVM with two independent clocks. Keep samples in memory until the run ends, so the
 * sleeper never waits for a slow filesystem. EOF also stops it if the parent dies.
 */
public final class ReplicaStallProbe {
	private ReplicaStallProbe() {
	}

	public static void main(String[] args) throws Exception {
		Path root = Path.of(args[0]);
		var done = new AtomicBoolean();
		List<String> sleeps = new ArrayList<>(), flushes = new ArrayList<>();
		var sleeper = Thread.ofPlatform().daemon().start(() -> {
			while (!done.get()) {
				long start = System.nanoTime();
				try {
					Thread.sleep(100);
				} catch (InterruptedException e) {
					return;
				}
				sleeps.add(sample(start));
			}
		});
		var writer = Thread.ofPlatform().daemon().start(() -> {
			try (var data = FileChannel.open(root.resolve("stall-probe.bin"), StandardOpenOption.WRITE,
					StandardOpenOption.CREATE_NEW)) {
				var buffer = ByteBuffer.allocate(4096);
				while (!done.get()) {
					long start = System.nanoTime();
					buffer.clear().putLong(start).rewind();
					data.position(0);
					while (buffer.hasRemaining())
						data.write(buffer);
					data.force(true);
					flushes.add(sample(start));
					Thread.sleep(1000);
				}
			} catch (IOException | InterruptedException e) {
				throw new IllegalStateException(e);
			}
		});
		Process counters = null;
		try {
			if (System.getProperty("os.name").startsWith("Windows")) {
				counters = new ProcessBuilder("typeperf.exe", "\\PhysicalDisk(_Total)\\Avg. Disk sec/Transfer",
						"\\PhysicalDisk(_Total)\\Current Disk Queue Length", "\\PhysicalDisk(_Total)\\Disk Bytes/sec",
						"\\System\\Processor Queue Length", "-si", "1", "-sc", args[1]).redirectErrorStream(true)
						.redirectOutput(root.resolve("disk.csv").toFile()).start();
			}
			System.in.read();
		} finally {
			done.set(true);
			if (counters != null && counters.isAlive()) {
				counters.destroy();
				if (!counters.waitFor(3, TimeUnit.SECONDS))
					counters.destroyForcibly();
			}
			sleeper.join();
			writer.join();
			Files.write(root.resolve("sleep.csv"), sleeps);
			Files.write(root.resolve("flush.csv"), flushes);
			report("sleep(100)", sleeps);
			report("4 KiB write + force", flushes);
		}
	}

	private static String sample(long start) {
		return System.currentTimeMillis() + "," + TimeUnit.NANOSECONDS.toMicros(System.nanoTime() - start);
	}

	private static void report(String label, List<String> samples) {
		long peak = samples.stream().mapToLong(s -> Long.parseLong(s.substring(s.indexOf(',') + 1))).max()
				.orElseThrow();
		System.out.printf("Probe %s peak %.1f ms in %d samples%n", label, peak / 1000d, samples.size());
	}

	static AutoCloseable start(Path root, int seconds) throws IOException {
		var probe = new ProcessBuilder(Path.of(System.getProperty("java.home"), "bin", "java").toString(), "-Xmx32m",
				"-XX:ActiveProcessorCount=1", "-cp", System.getProperty("java.class.path"),
				ReplicaStallProbe.class.getName(), root.toString(), Integer.toString(seconds + 30))
				.redirectOutput(ProcessBuilder.Redirect.INHERIT).redirectError(ProcessBuilder.Redirect.INHERIT).start();
		return () -> {
			probe.getOutputStream().close();
			if (!probe.waitFor(15, TimeUnit.SECONDS)) {
				probe.destroyForcibly();
				throw new IOException("Stall probe timed out");
			}
			if (probe.exitValue() != 0)
				throw new IOException("Stall probe failed");
		};
	}
}
