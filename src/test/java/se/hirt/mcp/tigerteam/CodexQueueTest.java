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
import org.junit.jupiter.api.condition.OS;
import org.junit.jupiter.api.io.TempDir;

import java.io.ByteArrayOutputStream;
import java.io.File;
import java.io.InputStream;
import java.io.OutputStream;
import java.io.PrintStream;
import java.lang.reflect.Proxy;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Supplier;
import java.util.stream.Stream;

import static org.junit.jupiter.api.Assertions.*;
import static org.junit.jupiter.api.Assumptions.assumeTrue;

class CodexQueueTest {
	@TempDir
	Path dir;
	private final ByteArrayOutputStream stderr = new ByteArrayOutputStream();

	static Path script(Path file, String body) throws Exception {
		Files.createDirectories(file.getParent());
		Files.writeString(file, "#!/bin/sh\n" + body + "\n");
		assertTrue(file.toFile().setExecutable(true));
		return file;
	}

	/** A program that this system can start: a shell script, or a cmd script as npm installs it. */
	private Path program(String name, String unix, String windows) throws Exception {
		if (!OS.WINDOWS.isCurrentOs())
			return script(dir.resolve(name), unix);
		return Files.writeString(dir.resolve(name + ".cmd"), "@echo off\r\n" + windows + "\r\n");
	}

	private Path hangs() throws Exception {
		return program("hang", "sleep 30", "ping -n 30 127.0.0.1 >nul");
	}

	private CodexQueue queue(Path codex) {
		return new CodexQueue(codex, "t", "cluster-1", "team", "codex", new PrintStream(stderr));
	}

	private int failure(Path codex, Duration timeout) {
		return assertThrows(TigerTeamWatch.Failure.class, () -> queue(codex).send("notice", timeout)).code;
	}

	@Test
	void theSearchSkipsEntriesThatDependOnTheWorkingDirectory() throws Exception {
		assumeTrue(dir.getRoot().equals(Path.of("").toAbsolutePath().getRoot()), "no relative path to another drive");
		Path codex = script(dir.resolve("bin/codex"), "exit 0");
		String relative = Path.of("").toAbsolutePath().relativize(codex.getParent().toAbsolutePath()).toString();
		assertTrue(Files.isExecutable(Path.of(relative, "codex")));
		String s = File.pathSeparator;
		assertEquals(codex, CodexQueue.find(null, "." + s + s + relative + s + codex.getParent(), false));
		for (String none : new String[] {null, "", ".", relative, dir.toString()})
			assertEquals(2, assertThrows(TigerTeamWatch.Failure.class, () -> CodexQueue.find(null, none, false)).code);
		assertEquals(codex, CodexQueue.find(codex.toString(), null, false));
		for (String bad : List.of("codex", relative + "/codex", dir.toString(), dir.resolve("gone").toString()))
			assertEquals(2, assertThrows(TigerTeamWatch.Failure.class,
					() -> CodexQueue.find(bad, codex.getParent().toString(), false)).code);
	}

	@Test
	void windowsPrefersTheNativeProgramInEachDirectory() throws Exception {
		Path script = script(dir.resolve("a/codex.cmd"), ""), exe = script(dir.resolve("b/codex.exe"), "");
		script(dir.resolve("b/codex.cmd"), "");
		String a = script.getParent().toString(), b = exe.getParent().toString();
		assertEquals(script, CodexQueue.find(null, a + File.pathSeparator + b, true));
		assertEquals(exe, CodexQueue.find(null, b + File.pathSeparator + a, true));
	}

	@Test
	void theNativeProgramBehindTheNpmScriptIsUsed() throws Exception {
		Path script = script(dir.resolve("npm/codex.cmd"), "");
		String path = script.getParent().toString();
		for (String exe : List.of("codex-win32-arm64/vendor/aarch64-pc-windows-msvc/bin/codex.exe",
				"codex/node_modules/@openai/codex-win32-x64/vendor/x86_64-pc-windows-msvc/bin/codex.exe")) {
			Path file = script(dir.resolve("npm/node_modules/@openai").resolve(exe), "");
			assertEquals(file, CodexQueue.find(null, path, true));
			assertEquals(script, CodexQueue.find(script.toString(), path, true), "a named file is used as it is");
		}
	}

	@Test
	void theConversationIsTheOneOfTheShell() throws Exception {
		String path = script(dir.resolve("bin/codex"), "").getParent().toString();
		List<String> args = new ArrayList<>(List.of("--watch", "--once", "--channel", "team", "--after", "0", "--agent",
				"codex", "--cluster-id", "c", "--wake-codex"));
		var opts = TigerTeamWatch.Options.parse(args.toArray(String[]::new));
		assertEquals("mine",
				CodexQueue.open(opts, Map.of("PATH", path, "CODEX_THREAD_ID", "mine")::get, false, null).thread());
		for (var env : List.of(Map.of("PATH", path), Map.of("PATH", path, "CODEX_THREAD_ID", ""),
				Map.of("PATH", path, "CODEX_THREAD_ID", "a b")))
			assertEquals(2, assertThrows(TigerTeamWatch.Failure.class,
					() -> CodexQueue.open(opts, env::get, false, null)).code);
		args.addAll(List.of("--codex-thread", "other"));
		var named = TigerTeamWatch.Options.parse(args.toArray(String[]::new));
		assertEquals("other",
				CodexQueue.open(named, Map.of("PATH", path, "CODEX_THREAD_ID", "mine")::get, false, null).thread());
	}

	@Test
	void theNoticeIsSafeForACmdScript() {
		String notice = queue(null).matchedNotice(100, 106);
		for (String text : List.of(notice, queue(null).stoppedNotice(4)))
			assertTrue(text.matches("[A-Za-z0-9 .:_-]+"), text);
		assertTrue(notice.contains("afterSeq 100 ") && notice.contains("seq 106."), notice);
	}

	@Test
	void aFailureOrATimeoutIsReported() throws Exception {
		assertEquals(9,
				failure(program("fail", "echo no such thread >&2; exit 3", "echo no such thread>&2\r\nexit /b 3"),
						CodexQueue.TIMEOUT));
		assertTrue(stderr.toString().contains("codex: no such thread"), stderr::toString);
		assertEquals(9, failure(dir.resolve("gone"), CodexQueue.TIMEOUT));
		long start = System.nanoTime();
		assertEquals(9, failure(hangs(), Duration.ofMillis(300)));
		assertTrue(System.nanoTime() - start < Duration.ofSeconds(10).toNanos());
	}

	@Test
	void theWarningOfAFailedResumeIsPassedOn() throws Exception {
		queue(program("warn", "echo warning: not resumed >&2", "echo warning: not resumed>&2")).send("notice",
				CodexQueue.TIMEOUT);
		assertTrue(stderr.toString().contains("codex: warning: not resumed"), stderr::toString);
	}

	@Test
	void eachArgumentArrivesAsItIs() throws Exception {
		Files.createDirectories(dir.resolve("a folder"));
		Path codex = program("a folder/codex", "for a in \"$@\"; do printf '[%s]' \"$a\"; done",
				"echo [%~1][%~2][%~3][%~4][%~5][%~6]%~7");
		String notice = queue(null).matchedNotice(100, 106);
		queue(codex).send(notice, CodexQueue.TIMEOUT);
		assertEquals("codex: [queue][--thread][t][--resume][--message][" + notice + "]", stderr.toString().strip());
	}

	@Test
	void aTimeoutIsReportedAlsoIfProcessesCannotBeListed() throws Exception {
		RuntimeException denied = new RuntimeException("Operation not permitted (sysctl failed)");
		for (boolean list : new boolean[] {false, true}) {
			var killed = new AtomicInteger();
			Process real = new ProcessBuilder(hangs().toString()).start();
			try {
				// The list itself is refused, or only the end of a process in it.
				var process = new Wrapped(real, () -> {
					if (list)
						return Stream.of(handle(denied, killed), handle(null, killed));
					throw denied;
				});
				assertEquals(9, assertThrows(TigerTeamWatch.Failure.class,
						() -> queue(null).await(process, Duration.ofMillis(100))).code);
				assertTrue(real.waitFor(10, TimeUnit.SECONDS), "the process itself is killed");
				assertEquals(list ? 2 : 0, killed.get(), "one refusal does not save the others");
			} finally {
				cleanUp(real);
			}
		}
	}

	@Test
	void anInterruptedWaitKillsTheProcessAndStaysInterrupted() throws Exception {
		Process real = new ProcessBuilder(hangs().toString()).start();
		var process = new Wrapped(real, () -> {
			throw new RuntimeException("denied");
		});
		try {
			Thread.currentThread().interrupt();
			assertThrows(InterruptedException.class, () -> queue(null).await(process, CodexQueue.TIMEOUT));
			assertTrue(real.waitFor(10, TimeUnit.SECONDS), "the process itself is killed");
		} finally {
			cleanUp(real);
		}
	}

	/** This test can run in the sandbox of Codex too, where processes cannot be listed. */
	private static void cleanUp(Process real) {
		try {
			real.descendants().forEach(ProcessHandle::destroyForcibly);
		} catch (RuntimeException ignored) {
		} finally {
			real.destroyForcibly();
		}
	}

	private static ProcessHandle handle(RuntimeException denied, AtomicInteger killed) {
		return (ProcessHandle) Proxy.newProxyInstance(CodexQueueTest.class.getClassLoader(),
				new Class<?>[] {ProcessHandle.class}, (proxy, method, args) -> {
					assertEquals("destroyForcibly", method.getName());
					killed.incrementAndGet();
					if (denied != null)
						throw denied;
					return true;
				});
	}

	/** A real process with another answer for its descendants. */
	private static final class Wrapped extends Process {
		private final Process real;
		private final Supplier<Stream<ProcessHandle>> descendants;

		Wrapped(Process real, Supplier<Stream<ProcessHandle>> descendants) {
			this.real = real;
			this.descendants = descendants;
		}

		@Override
		public Stream<ProcessHandle> descendants() {
			return descendants.get();
		}

		@Override
		public OutputStream getOutputStream() {
			return real.getOutputStream();
		}

		@Override
		public InputStream getInputStream() {
			return real.getInputStream();
		}

		@Override
		public InputStream getErrorStream() {
			return real.getErrorStream();
		}

		@Override
		public int waitFor() throws InterruptedException {
			return real.waitFor();
		}

		@Override
		public boolean waitFor(long timeout, TimeUnit unit) throws InterruptedException {
			return real.waitFor(timeout, unit);
		}

		@Override
		public int exitValue() {
			return real.exitValue();
		}

		@Override
		public void destroy() {
			real.destroy();
		}

		@Override
		public Process destroyForcibly() {
			return real.destroyForcibly();
		}
	}
}
