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
import org.junit.jupiter.api.condition.EnabledOnOs;
import org.junit.jupiter.api.condition.OS;
import se.hirt.mcp.tigerteam.OperatorOsEnrollmentGate.Account;
import se.hirt.mcp.tigerteam.OperatorOsEnrollmentGate.Answer;
import se.hirt.mcp.tigerteam.OperatorOsEnrollmentGate.Callback;
import se.hirt.mcp.tigerteam.OperatorOsEnrollmentGate.Caller;
import se.hirt.mcp.tigerteam.OperatorOsEnrollmentGate.Cocoa;
import se.hirt.mcp.tigerteam.OperatorOsEnrollmentGate.Com;
import se.hirt.mcp.tigerteam.OperatorOsEnrollmentGate.LocalAuthentication;
import se.hirt.mcp.tigerteam.OperatorOsEnrollmentGate.LocalAuthentication.Reply;
import se.hirt.mcp.tigerteam.OperatorOsEnrollmentGate.LocalLinux;
import se.hirt.mcp.tigerteam.OperatorOsEnrollmentGate.ObjectiveC;
import se.hirt.mcp.tigerteam.OperatorOsEnrollmentGate.Result;
import se.hirt.mcp.tigerteam.OperatorOsEnrollmentGate.Win32;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.ObjectMapper;

import java.lang.foreign.Arena;
import java.lang.foreign.FunctionDescriptor;
import java.lang.foreign.Linker;
import java.lang.foreign.MemoryLayout;
import java.lang.foreign.MemorySegment;
import java.lang.foreign.SymbolLookup;
import java.lang.foreign.ValueLayout;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeSet;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;

import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assumptions.assumeFalse;

/** TT-12c §2.3.2 step 3 and §2.3.3. No test here opens a prompt. */
class OperatorOsEnrollmentGateTest {
	private static final String KEY = "a1b2c3d4e5f60718";
	private static final List<String> SELF = List.of("/home/me/.local/bin/tigerteam-mcp-server");
	private static final Duration LIMIT = Duration.ofSeconds(20);

	// ── Windows ──

	/** Notes every call, so that a test can see which prompt was opened. */
	private static class FakeWindows implements OperatorOsEnrollmentGate.WindowsPrompts {
		final List<String> calls = new ArrayList<>();
		boolean visible = true;
		boolean available = true;
		Answer answer = Answer.VERIFIED;
		Throwable failure;

		@Override
		public boolean desktopVisible() {
			calls.add("desktop");
			return visible;
		}

		@Override
		public boolean helloAvailable() {
			calls.add("available");
			return available;
		}

		@Override
		public Answer hello(String text, long deadline) throws Throwable {
			return prompt("hello: " + text);
		}

		@Override
		public Answer password(String text, long deadline) throws Throwable {
			return prompt("password: " + text);
		}

		private Answer prompt(String call) throws Throwable {
			calls.add(call);
			if (failure != null)
				throw failure;
			return answer;
		}

		@Override
		public void close() {
			calls.add("close");
		}

		OperatorOsEnrollmentGate gate() {
			return new OperatorOsEnrollmentGate("Windows", () -> this, null, null, LIMIT);
		}
	}

	@Test
	void helloConfirmsAnEnrollmentAndShowsTheWholeFingerprint() {
		var windows = new FakeWindows();
		assertEquals(new Result(true, 200, "", ""), windows.gate().verifyEnrollment(KEY, List.of()));
		assertEquals(List.of("desktop", "available", "hello: Enroll TigerTeam MCP Creator Key " + KEY, "close"),
				windows.calls);
	}

	@Test
	void aHelloPromptThatIsNotConfirmedNeverLeadsToThePassword() {
		for (Answer answer : List.of(Answer.DENIED, Answer.TIMEOUT, Answer.UNAVAILABLE)) {
			var windows = new FakeWindows();
			windows.answer = answer;
			assertRefused("OS_PROMPT_" + answer, windows.gate().verifyEnrollment(KEY, List.of()));
			assertFalse(windows.calls.toString().contains("password"), windows.calls.toString());
		}
		// Error too: a class that is missing in the native image must not end the server either.
		for (Throwable failure : List.of(new IllegalStateException("x"), new NoClassDefFoundError("x"))) {
			var windows = new FakeWindows();
			windows.failure = failure;
			assertRefused("OS_PROMPT_FAILED", windows.gate().verifyEnrollment(KEY, List.of()));
			assertEquals(List.of("desktop", "available", "hello: Enroll TigerTeam MCP Creator Key " + KEY, "close"),
					windows.calls);
		}
	}

	@Test
	void thePasswordIsAskedOnlyWithoutHello() {
		var windows = new FakeWindows();
		windows.available = false;
		assertTrue(windows.gate().verifyEnrollment(KEY, List.of()).verified());
		assertEquals(List.of("desktop", "available", "password: Enroll TigerTeam MCP Creator Key " + KEY, "close"),
				windows.calls);
		windows.answer = Answer.DENIED;
		assertRefused("OS_PROMPT_DENIED", windows.gate().verifyEnrollment(KEY, List.of()));
	}

	@Test
	void nothingIsAskedOnADesktopThatNobodySees() {
		var windows = new FakeWindows();
		windows.visible = false;
		assertRefused("OS_PROMPT_UNAVAILABLE", windows.gate().verifyEnrollment(KEY, List.of()));
		assertRefused("OS_PROMPT_UNAVAILABLE", windows.gate().verifyCliRecovery());
		assertEquals(List.of("desktop", "close", "desktop", "close"), windows.calls);
	}

	@Test
	void theRecoveryPromptSaysWhatItIsFor() {
		var windows = new FakeWindows();
		assertTrue(windows.gate().verifyCliRecovery().verified());
		assertTrue(windows.gate().verifyCliRecovery(KEY).verified());
		assertEquals(List.of("hello: Reset TigerTeam MCP Creator Key", "hello: Trust TigerTeam MCP Creator Key " + KEY),
				windows.calls.stream().filter(c -> c.startsWith("hello")).toList());
	}

	@Test
	void onlyOnePromptIsOpenAtATimeAndALateYesDoesNotCount() throws Exception {
		var opened = new CountDownLatch(1);
		var closed = new CountDownLatch(1);
		var windows = new FakeWindows() {
			@Override
			public Answer hello(String text, long deadline) throws Throwable {
				opened.countDown();
				closed.await();
				return Answer.VERIFIED;
			}
		};
		var gate = new OperatorOsEnrollmentGate("Windows", () -> windows, null, null, Duration.ofMillis(100));
		var first = CompletableFuture.supplyAsync(() -> gate.verifyEnrollment(KEY, List.of()));
		assertTrue(opened.await(10, TimeUnit.SECONDS));
		Result second = gate.verifyEnrollment(KEY, List.of());
		assertEquals(409, second.httpStatus());
		assertEquals("OS_PROMPT_BUSY", second.errorCode());
		assertRefused("OS_PROMPT_TIMEOUT", first.get(20, TimeUnit.SECONDS));
		// The prompt is still open.
		assertEquals("OS_PROMPT_BUSY", gate.verifyEnrollment(KEY, List.of()).errorCode());
		closed.countDown();
		long end = System.nanoTime() + TimeUnit.SECONDS.toNanos(10);
		while (!gate.verifyEnrollment(KEY, List.of()).verified() && System.nanoTime() < end)
			Thread.sleep(10);
		assertTrue(gate.verifyEnrollment(KEY, List.of()).verified(), "free again");
	}

	@Test
	void splitsTheNameOfAWindowsAccount() {
		assertEquals(new Account("me", "PC"), Account.of("PC\\me", ""));
		assertEquals(new Account("me@example.org", "MicrosoftAccount"),
				Account.of("MicrosoftAccount\\me@example.org", ""));
		assertEquals(new Account("me", "PC"), Account.of("me", "PC"));
		assertEquals(new Account("me", "."), Account.of("me", ""));
		assertEquals(new Account("me@example.org", null), Account.of("me@example.org", ""));
		assertEquals(null, Account.of("", ""));
		assertEquals(null, Account.of("PC\\", ""));
	}

	@Test
	@EnabledOnOs(OS.WINDOWS)
	void windowsHasEveryFunctionInUse() {
		String system32 = Path.of(System.getenv("SystemRoot"), "System32").toString();
		for (Win32 f : Win32.values()) {
			var address = SymbolLookup.libraryLookup(Path.of(system32, f.dll), Arena.global()).find(f.function);
			assertTrue(address.isPresent(), f.function);
			assertDoesNotThrow(() -> Linker.nativeLinker().downcallHandle(address.get(), f.shape,
					Linker.Option.captureCallState("GetLastError")), f.function);
		}
	}

	// ── macOS ──

	private static final String LA_ERROR = "com.apple.LocalAuthentication", COCOA_ERROR = "NSCocoaErrorDomain";

	private static Result macOs(Reply reply) {
		return new OperatorOsEnrollmentGate("macOS", null, (text, deadline) -> {
			assertEquals("Enroll TigerTeam MCP Creator Key " + KEY, text);
			return reply;
		}, null, LIMIT).verifyEnrollment(KEY, List.of());
	}

	@Test
	void onlyAYesFromMacOsCounts() {
		assertEquals(new Result(true, 200, "", ""), macOs(new Reply(true, "", 0)));
		assertRefused("OS_PROMPT_TIMEOUT", macOs(null));
		for (long code : new long[] {-1, -2, -4, -9})
			assertRefused("OS_PROMPT_DENIED", macOs(new Reply(false, LA_ERROR, code)));
	}

	/** Without this, a service that does not answer would look like a person who said no. */
	@Test
	void aMissingServiceIsNoDenial() {
		var passcode = macOs(new Reply(false, LA_ERROR, -5));
		assertRefused("OS_PROMPT_UNAVAILABLE", passcode);
		assertTrue(passcode.message().contains("Set up a password"), passcode.message());
		for (Reply reply : new Reply[] {new Reply(false, LA_ERROR, -1004), new Reply(false, LA_ERROR, -8),
				new Reply(false, LA_ERROR, -10), new Reply(false, LA_ERROR, 0), new Reply(false, COCOA_ERROR, 4097),
				new Reply(false, COCOA_ERROR, 4099), new Reply(false, COCOA_ERROR, -2),
				new Reply(false, "NSOSStatusErrorDomain", -1), new Reply(false, "", 0), new Reply(false, "", -2)}) {
			var result = macOs(reply);
			assertRefused("OS_PROMPT_UNAVAILABLE", result);
			var reason = reply.domain().isEmpty() ? "(unknown error)"
					: "(" + reply.domain() + " " + reply.error() + ")";
			assertTrue(result.message().contains(reason), result.message());
			assertTrue(result.message().contains("Sign in at this Mac"), result.message());
		}
	}

	/** Shows nothing. It also needs the service of macOS, which a sandbox can block. */
	@Test
	@EnabledOnOs(OS.MAC)
	void macOsAnswersThatItMayNotAsk() throws Throwable {
		var reply = new LocalAuthentication().evaluate("test TigerTeam MCP", System.nanoTime() + LIMIT.toNanos(), true);
		assertNotNull(reply, "macOS did not answer in time");
		assertRefused("OS_PROMPT_UNAVAILABLE", OperatorOsEnrollmentGate.result(reply));
		assumeFalse(COCOA_ERROR.equals(reply.domain()) && (reply.error() == 4097 || reply.error() == 4099),
				"The service of macOS is blocked here. Run this test on a desktop: " + reply);
		assertEquals(new Reply(false, LA_ERROR, -1004), reply);
	}

	/** Also works where the service is blocked. */
	@Test
	@EnabledOnOs(OS.MAC)
	void readsTheDomainAndTheCodeOfARealError() throws Throwable {
		ObjectiveC.load("/System/Library/Frameworks/Foundation.framework/Foundation");
		var runtime = new ObjectiveC();
		var pool = runtime.call(Cocoa.POOL_PUSH);
		try (Arena arena = Arena.ofConfined()) {
			var domain = runtime.send(Cocoa.SEND_TEXT, runtime.type("NSString"), "stringWithUTF8String:",
					arena.allocateFrom(COCOA_ERROR));
			var pointer = ValueLayout.ADDRESS;
			var error = (MemorySegment) Linker.nativeLinker()
					.downcallHandle(ObjectiveC.load("/usr/lib/libobjc.A.dylib").findOrThrow("objc_msgSend"),
							FunctionDescriptor.of(pointer, pointer, pointer, pointer, ValueLayout.JAVA_LONG, pointer))
					.invokeWithArguments(runtime.type("NSError"),
							runtime.call(Cocoa.SELECTOR, arena.allocateFrom("errorWithDomain:code:userInfo:")), domain,
							4099L, MemorySegment.NULL);
			var reply = new CompletableFuture<Reply>();
			new Callback(runtime, reply).done(MemorySegment.NULL, false, error);
			assertEquals(new Reply(false, COCOA_ERROR, 4099), reply.getNow(null));
			var noError = new CompletableFuture<Reply>();
			new Callback(runtime, noError).done(MemorySegment.NULL, false, MemorySegment.NULL);
			assertEquals(new Reply(false, "", 0), noError.getNow(null));
		} finally {
			runtime.call(Cocoa.POOL_POP, pool);
		}
	}

	// ── Linux ──

	/** Gives the prepared exit codes one after the other. */
	private static class FakeLinux implements OperatorOsEnrollmentGate.LinuxSystem {
		final List<List<String>> commands = new ArrayList<>();
		final ArrayDeque<Integer> codes = new ArrayDeque<>();
		final Map<String, String> problems;
		Caller caller = new Caller(4711, 123456, 1000, "me");

		FakeLinux(Map<String, String> problems, Integer ... codes) {
			this.problems = problems;
			this.codes.addAll(Arrays.asList(codes));
		}

		FakeLinux(Integer ... codes) {
			this(Map.of(), codes);
		}

		@Override
		public Caller caller() {
			return caller;
		}

		@Override
		public String problem(String program, boolean setuid) {
			assertEquals(!program.equals(OperatorOsEnrollmentGate.PKCHECK), setuid, program);
			return problems.getOrDefault(program, "");
		}

		@Override
		public int run(List<String> command, Duration limit, boolean terminal) {
			commands.add(command);
			return codes.remove();
		}

		OperatorOsEnrollmentGate gate() {
			return new OperatorOsEnrollmentGate("Linux", null, null, this, LIMIT);
		}
	}

	@Test
	void polkitConfirmsAnEnrollment() {
		var linux = new FakeLinux(2, 0);
		assertTrue(linux.gate().verifyEnrollment(KEY, SELF).verified());
		assertEquals(List.of(
				List.of("/usr/bin/pkcheck", "--action-id", "org.freedesktop.policykit.exec", "--process",
						"4711,123456,1000"),
				List.of("/usr/bin/pkexec", "--disable-internal-agent", "--user", "me", SELF.getFirst(),
						"--internal-verify-enroll", "--key=" + KEY)),
				linux.commands);
	}

	@Test
	void continuesOnlyIfPolkitWouldAsk() {
		for (int code : new int[] {0, 1, 3, 126, 127, OperatorOsEnrollmentGate.TIMED_OUT}) {
			var linux = new FakeLinux(code);
			assertRefused("OS_PROMPT_UNAVAILABLE", linux.gate().verifyEnrollment(KEY, SELF));
			assertEquals(1, linux.commands.size(), "pkexec after pkcheck " + code);
		}
	}

	@Test
	void onlyExitCodeZeroOfPkexecCounts() {
		var expected = Map.of(1, "OS_PROMPT_FAILED", 126, "OS_PROMPT_DENIED", 127, "OS_PROMPT_UNAVAILABLE",
				OperatorOsEnrollmentGate.TIMED_OUT, "OS_PROMPT_TIMEOUT");
		expected.forEach(
				(code, error) -> assertRefused(error, new FakeLinux(2, code).gate().verifyEnrollment(KEY, SELF)));
	}

	@Test
	void linuxStartsNothingWithoutTheRightConditions() {
		var changed = new FakeLinux(Map.of(OperatorOsEnrollmentGate.PKEXEC, "mounted with nosuid"));
		Result refused = changed.gate().verifyEnrollment(KEY, SELF);
		assertRefused("OS_PROMPT_UNAVAILABLE", refused);
		assertEquals("mounted with nosuid", refused.message());
		var root = new FakeLinux();
		root.caller = new Caller(1, 1, 0, "root");
		assertRefused("OS_PROMPT_UNAVAILABLE", root.gate().verifyEnrollment(KEY, SELF));
		assertRefused("OS_PROMPT_UNAVAILABLE", root.gate().verifyCliRecovery());
		var sandbox = new FakeLinux();
		sandbox.caller = new Caller(1, 1, 1000, "?");
		assertRefused("OS_PROMPT_UNAVAILABLE", sandbox.gate().verifyEnrollment(KEY, SELF));
		var unknown = new FakeLinux();
		assertRefused("OS_PROMPT_UNAVAILABLE", unknown.gate().verifyEnrollment(KEY, List.of()));
		assertRefused("OS_PROMPT_UNAVAILABLE", unknown.gate().verifyEnrollment(KEY, List.of("tigerteam-mcp-server")));
		for (var linux : List.of(changed, root, sandbox, unknown))
			assertEquals(List.of(), linux.commands);
	}

	/** pkexec.c of polkit 124: the first 38 bytes, a mark, the last 37 bytes. */
	private static String shownByPolkit(List<String> pkexec) {
		byte[] line = String.join(" ", pkexec.subList(4, pkexec.size())).getBytes(StandardCharsets.UTF_8);
		if (line.length <= 80)
			return new String(line, StandardCharsets.UTF_8);
		return new String(line, 0, 38, StandardCharsets.UTF_8) + " ... "
				+ new String(line, line.length - 37, 37, StandardCharsets.UTF_8);
	}

	@Test
	void polkitAlwaysShowsTheWholeFingerprint() {
		for (int length = 10; length <= 200; length++) {
			String path = "/" + "p".repeat(length - 1);
			for (var self : List.of(List.of(path), List.of("/usr/bin/java", "-jar", path))) {
				String shown = shownByPolkit(OperatorOsEnrollmentGate.pkexecCommand("me", self, KEY));
				assertTrue(shown.endsWith(" --key=" + KEY), length + ": " + shown);
				assertTrue(shown.length() <= 80, shown);
			}
		}
	}

	@Test
	void sudoConfirmsARecovery() {
		var linux = new FakeLinux(1, 0, 0);
		assertTrue(linux.gate().verifyCliRecovery().verified());
		assertEquals(List.of(List.of("/usr/bin/sudo", "-k", "-n", "/usr/bin/true"), List.of("/usr/bin/test", "-t", "0"),
				List.of("/usr/bin/sudo", "-k", "/usr/bin/true")), linux.commands);
	}

	@Test
	void sudoMustReallyAsk() {
		int timedOut = OperatorOsEnrollmentGate.TIMED_OUT;
		assertRecovery("OS_PROMPT_UNAVAILABLE", 1, 0);
		assertRecovery("OS_PROMPT_UNAVAILABLE", 1, timedOut);
		assertRecovery("OS_PROMPT_UNAVAILABLE", 2, 1, 1);
		assertRecovery("OS_PROMPT_DENIED", 3, 1, 0, 1);
		assertRecovery("OS_PROMPT_TIMEOUT", 3, 1, 0, timedOut);
		var missing = new FakeLinux(Map.of(OperatorOsEnrollmentGate.SUDO, "missing"));
		assertRefused("OS_PROMPT_UNAVAILABLE", missing.gate().verifyCliRecovery(KEY));
		assertEquals(List.of(), missing.commands);
	}

	private static void assertRecovery(String error, int commands, Integer ... codes) {
		var linux = new FakeLinux(codes);
		assertRefused(error, linux.gate().verifyCliRecovery());
		assertEquals(commands, linux.commands.size());
	}

	@Test
	void readsTheProcessFromProc() {
		String stat = "4711 (a) b (c) S 1 4711 4711 0 -1 4194304 1 2 3 4 5 6 7 8 20 0 9 0 987654 1 2 3";
		String status = "Name:\ta) b (c\nPid:\t4711\nUid:\t1000\t1001\t1002\t1003\nGid:\t5\t5\t5\t5\n";
		assertEquals(new Caller(4711, 987654, 1000, "me"), Caller.parse(stat, status, "me"));
	}

	@Test
	void findsNosuidOnTheRightMount() {
		var mounts = List.of("22 1 8:1 / / rw,relatime shared:1 - ext4 /dev/sda1 rw",
				"23 22 8:2 / /usr rw,nosuid,nodev shared:2 - ext4 /dev/sda2 rw",
				"24 22 8:3 / /usr/bin ro,relatime - ext4 /dev/sda3 rw",
				"25 22 8:4 / /my\\040disk rw,nosuid - ext4 /dev/sda4 rw");
		assertFalse(OperatorOsEnrollmentGate.nosuid(mounts, "/opt/pkexec"));
		assertTrue(OperatorOsEnrollmentGate.nosuid(mounts, "/usr/lib/pkexec"));
		assertFalse(OperatorOsEnrollmentGate.nosuid(mounts, "/usr/bin/pkexec"));
		assertFalse(OperatorOsEnrollmentGate.nosuid(mounts, "/usrlocal/pkexec"));
		assertTrue(OperatorOsEnrollmentGate.nosuid(mounts, "/my disk/pkexec"));
		var hidden = new ArrayList<>(mounts);
		hidden.add("26 24 8:5 / /usr/bin rw,nosuid - ext4 /dev/sda5 rw");
		assertTrue(OperatorOsEnrollmentGate.nosuid(hidden, "/usr/bin/pkexec"));
	}

	@Test
	@EnabledOnOs(OS.LINUX)
	void linuxAnswersTheSilentQuestions() throws Exception {
		var linux = new LocalLinux();
		Caller me = linux.caller();
		assertEquals(ProcessHandle.current().pid(), me.pid());
		assertTrue(me.startTime() > 0, me.toString());
		assertEquals("", linux.problem(OperatorOsEnrollmentGate.TRUE, false));
		assertFalse(linux.problem(OperatorOsEnrollmentGate.TRUE, true).isEmpty(), "it has no setuid bit");
		assertFalse(linux.problem("/usr/bin/tigerteam-does-not-exist", false).isEmpty());
		assertEquals(0, linux.run(List.of(OperatorOsEnrollmentGate.TRUE), LIMIT, false));
		assertEquals(1, linux.run(List.of(OperatorOsEnrollmentGate.TEST, "-t", "0"), LIMIT, false));
		assertEquals(OperatorOsEnrollmentGate.TIMED_OUT,
				linux.run(List.of("/usr/bin/sleep", "30"), Duration.ofMillis(200), false));
	}

	// ── all ──

	/** The answer depends on the computer. */
	@Test
	@EnabledOnOs({OS.WINDOWS, OS.MAC, OS.LINUX})
	void theSilentCheckRuns() throws Throwable {
		String answer = OperatorOsEnrollmentGate.silentCheck();
		System.out.println("silent check: " + answer);
	}

	/**
	 * An exception that leaves a callback ends the whole process, so this test must simply survive.
	 */
	@Test
	void theCallbackKeepsItsExceptionsInside() throws Throwable {
		var call = Linker.nativeLinker().downcallHandle(OperatorOsEnrollmentGate.MAC_REPLY);
		var yes = new CompletableFuture<Reply>();
		call.invokeWithArguments(new Callback(null, yes).stub(Arena.global()), MemorySegment.NULL, true,
				MemorySegment.NULL);
		assertEquals(new Reply(true, "", 0), yes.getNow(null));
		// Without a runtime, reading the error fails.
		var failed = new CompletableFuture<Reply>();
		call.invokeWithArguments(new Callback(null, failed).stub(Arena.global()), MemorySegment.NULL, false,
				MemorySegment.ofAddress(8));
		assertEquals(new Reply(false, "", 0), failed.getNow(null));
	}

	@Test
	void refusesAnythingThatIsNoFingerprint() {
		var windows = new FakeWindows();
		for (String bad : new String[] {null, "", "A1B2C3D4E5F60718", KEY + "0", KEY.substring(1), KEY + "\n",
				"a1b2c3d4 e5f6071"}) {
			assertThrows(IllegalArgumentException.class, () -> windows.gate().verifyEnrollment(bad, SELF));
			assertThrows(IllegalArgumentException.class, () -> windows.gate().verifyCliRecovery(bad));
		}
		assertEquals(List.of(), windows.calls);
	}

	@Test
	void anUnknownSystemIsRefused() {
		var gate = new OperatorOsEnrollmentGate("FreeBSD", null, null, null, LIMIT);
		assertRefused("OS_PROMPT_UNAVAILABLE", gate.verifyEnrollment(KEY, SELF));
		assertRefused("OS_PROMPT_UNAVAILABLE", gate.verifyCliRecovery());
	}

	@Test
	void recognizesTheStartByPolkit() {
		List<String> command = OperatorOsEnrollmentGate.pkexecCommand("me", SELF, KEY);
		assertTrue(OperatorOsEnrollmentGate.startedByPolkit(command.subList(5, 7).toArray(String[]::new)));
		assertFalse(OperatorOsEnrollmentGate.startedByPolkit(new String[] {}));
		assertFalse(OperatorOsEnrollmentGate.startedByPolkit(new String[] {"--internal-verify-enroll"}));
		assertFalse(OperatorOsEnrollmentGate.startedByPolkit(new String[] {"--internal-verify-enroll", "--key=1"}));
		assertFalse(OperatorOsEnrollmentGate
				.startedByPolkit(new String[] {"--internal-verify-enroll", "--key=" + KEY, "--stdio"}));
	}

	/**
	 * The native build does not notice a missing shape. The call would fail on the computer of the
	 * user.
	 */
	@Test
	void theNativeImageKnowsEveryShape() throws Exception {
		var needed = new HashSet<String>();
		for (Win32 f : Win32.values())
			needed.add(name(f.shape, true));
		for (Com method : Com.values())
			needed.add(name(method.shape, false));
		for (Cocoa f : Cocoa.values())
			needed.add(name(f.shape, false));
		JsonNode metadata;
		try (var in = getClass().getResourceAsStream(
				"/META-INF/native-image/se.hirt/tigerteam-mcp-server/reachability-metadata.json")) {
			metadata = new ObjectMapper().readTree(in);
		}
		JsonNode foreign = metadata.path("foreign");
		assertEquals(new TreeSet<>(needed), new TreeSet<>(names(foreign.path("downcalls"))));
		assertEquals(Set.of(name(OperatorOsEnrollmentGate.MAC_REPLY, false)), names(foreign.path("upcalls")));
		// The method behind the only upcall is looked up by its name.
		JsonNode callback = metadata.path("reflection").path(0), done = callback.path("methods").path(0);
		assertEquals(Callback.class.getName(), callback.path("type").asString());
		assertEquals("done", done.path("name").asString());
		var method = Callback.class.getDeclaredMethod("done", MemorySegment.class, boolean.class, MemorySegment.class);
		assertEquals(Arrays.stream(method.getParameterTypes()).map(Class::getName).toList(),
				done.path("parameterTypes").valueStream().map(JsonNode::asString).toList());
	}

	private static Set<String> names(JsonNode entries) {
		var names = new HashSet<String>();
		for (JsonNode e : entries) {
			var arguments = new ArrayList<String>();
			e.path("parameterTypes").forEach(p -> arguments.add(p.asString()));
			names.add(e.path("returnType").asString() + arguments
					+ (e.path("options").path("captureCallState").asBoolean(false) ? " with error" : ""));
		}
		assertEquals(entries.size(), names.size(), "an entry is there twice");
		return names;
	}

	private static String name(FunctionDescriptor shape, boolean error) {
		return shape.returnLayout().map(OperatorOsEnrollmentGateTest::name).orElse("void")
				+ shape.argumentLayouts().stream().map(OperatorOsEnrollmentGateTest::name).toList()
				+ (error ? " with error" : "");
	}

	private static String name(MemoryLayout layout) {
		return Map.<MemoryLayout, String> of(ValueLayout.ADDRESS, "void*", ValueLayout.JAVA_INT, "jint",
				ValueLayout.JAVA_LONG, "jlong", ValueLayout.JAVA_BOOLEAN, "jboolean").get(layout);
	}

	private static void assertRefused(String error, Result result) {
		assertFalse(result.verified());
		assertEquals(412, result.httpStatus());
		assertEquals(error, result.errorCode(), result.message());
		assertFalse(result.message().isBlank());
	}
}
