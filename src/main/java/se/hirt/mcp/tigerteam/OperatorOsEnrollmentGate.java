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

import static java.lang.foreign.ValueLayout.ADDRESS;
import static java.lang.foreign.ValueLayout.JAVA_BOOLEAN;
import static java.lang.foreign.ValueLayout.JAVA_BYTE;
import static java.lang.foreign.ValueLayout.JAVA_INT;
import static java.lang.foreign.ValueLayout.JAVA_LONG;
import static java.lang.foreign.ValueLayout.JAVA_SHORT;

import java.io.File;
import java.io.IOException;
import java.lang.foreign.Arena;
import java.lang.foreign.FunctionDescriptor;
import java.lang.foreign.Linker;
import java.lang.foreign.MemoryLayout;
import java.lang.foreign.MemorySegment;
import java.lang.foreign.SymbolLookup;
import java.lang.invoke.MethodHandles;
import java.lang.invoke.MethodType;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.regex.Pattern;

import org.jboss.logging.Logger;

/**
 * Lets the operating system ask the person at this computer before a Creator key is trusted or
 * reset: Windows Hello or the Windows password, Touch ID or the Mac password, polkit or sudo on
 * Linux. Everything except a clear yes is a refusal, and nothing is changed here.
 * <p>
 * The calls block for up to a minute, so they must not run on the event loop. No address of a
 * native function is kept in a static field, because a native image may initialize classes while it
 * is built.
 */
final class OperatorOsEnrollmentGate {
	private static final Logger LOG = Logger.getLogger(OperatorOsEnrollmentGate.class);
	static final Duration PROMPT_LIMIT = Duration.ofSeconds(60);
	/** sudo has its own time limit, which is five minutes by default. */
	private static final Duration TERMINAL_LIMIT = Duration.ofMinutes(6);
	private static final Duration CHECK_LIMIT = Duration.ofSeconds(10);
	/** For closing a prompt after its time is up. */
	private static final Duration GRACE = Duration.ofSeconds(5);
	private static final Pattern FINGERPRINT = Pattern.compile("[0-9a-f]{16}");
	private static final String VERIFY_OPTION = "--internal-verify-enroll";
	private static final String KEY_OPTION = "--key=";

	static final String PKCHECK = "/usr/bin/pkcheck";
	static final String PKEXEC = "/usr/bin/pkexec";
	static final String SUDO = "/usr/bin/sudo";
	static final String TRUE = "/usr/bin/true";
	static final String TEST = "/usr/bin/test";
	static final int TIMED_OUT = -1;

	/** The status, code and text are meant for the HTTP answer. */
	record Result(boolean verified, int httpStatus, String errorCode, String message) {
	}

	/** Only {@code VERIFIED} counts as a yes. */
	enum Answer {
		VERIFIED, DENIED, TIMEOUT, UNAVAILABLE
	}

	/** Used by one thread and closed by it. */
	interface WindowsPrompts extends AutoCloseable {
		/** Hello reports that it is available even if nobody can see its prompt. */
		boolean desktopVisible() throws Throwable;

		boolean helloAvailable() throws Throwable;

		Answer hello(String text, long deadline) throws Throwable;

		Answer password(String text, long deadline) throws Throwable;

		@Override
		void close();
	}

	interface WindowsSession {
		WindowsPrompts open() throws Throwable;
	}

	interface MacPrompt {
		/** @return null after the time limit */
		LocalAuthentication.Reply ask(String text, long deadline) throws Throwable;
	}

	interface LinuxSystem {
		Caller caller() throws IOException;

		/** Why this program must not be used, or an empty text. */
		String problem(String program, boolean setuid);

		/** The exit code, or {@link #TIMED_OUT}. */
		int run(List<String> command, Duration limit, boolean terminal) throws IOException, InterruptedException;
	}

	private interface Prompt {
		Result ask(long deadline) throws Throwable;
	}

	private final String os;
	private final WindowsSession windows;
	private final MacPrompt mac;
	private final LinuxSystem linux;
	private final Duration limit;
	/** The password prompt of Windows cannot be closed from here, so it can outlive its request. */
	private final AtomicBoolean busy = new AtomicBoolean();

	OperatorOsEnrollmentGate() {
		this(PlatformInfo.localOs(), WindowsDesktop::new, new LocalAuthentication(), new LocalLinux(), PROMPT_LIMIT);
	}

	OperatorOsEnrollmentGate(String os, WindowsSession windows, MacPrompt mac, LinuxSystem linux, Duration limit) {
		this.os = os;
		this.windows = windows;
		this.mac = mac;
		this.linux = linux;
		this.limit = limit;
	}

	/**
	 * Before the first Creator key is stored.
	 *
	 * @param fingerprint16
	 *            the first 16 hex digits of the key ID, which the browser shows as well
	 * @param self
	 *            how to start this program, see {@link WatchCommands#program()}. Only used on
	 *            Linux.
	 */
	Result verifyEnrollment(String fingerprint16, List<String> self) {
		String text = "Enroll TigerTeam MCP Creator Key " + checked(fingerprint16);
		return confirm(limit,
				deadline -> "Linux".equals(os) ? polkit(fingerprint16, self, deadline) : desktop(text, deadline));
	}

	/** Before {@code --reset-operator}. */
	Result verifyCliRecovery() {
		return recovery("Reset TigerTeam MCP Creator Key");
	}

	/** Before {@code --trust-operator-root}. */
	Result verifyCliRecovery(String fingerprint16) {
		return recovery("Trust TigerTeam MCP Creator Key " + checked(fingerprint16));
	}

	private Result recovery(String text) {
		boolean terminal = "Linux".equals(os);
		return confirm(terminal ? TERMINAL_LIMIT : limit,
				deadline -> terminal ? sudo(deadline) : desktop(text, deadline));
	}

	/**
	 * If true, {@code main} must end with exit code 0 at once, before it opens the data directory:
	 * polkit has started this program only to have something to ask for.
	 */
	static boolean startedByPolkit(String[] args) {
		return args.length == 2 && args[0].equals(VERIFY_OPTION) && args[1].startsWith(KEY_OPTION)
				&& FINGERPRINT.matcher(args[1].substring(KEY_OPTION.length())).matches();
	}

	private static String checked(String fingerprint16) {
		if (fingerprint16 == null || !FINGERPRINT.matcher(fingerprint16).matches())
			throw new IllegalArgumentException("A key fingerprint has 16 lower-case hex digits");
		return fingerprint16;
	}

	private Result confirm(Duration time, Prompt prompt) {
		if (!busy.compareAndSet(false, true))
			return new Result(false, 409, "OS_PROMPT_BUSY",
					"A confirmation prompt is already open on this computer. Answer or close it first.");
		long deadline = System.nanoTime() + time.toNanos();
		var answer = new CompletableFuture<Result>();
		// COM and the window belong to one thread, and a prompt can outlive the request.
		Thread.ofPlatform().daemon().name("tigerteam-os-gate").start(() -> {
			Result result;
			try {
				result = prompt.ask(deadline);
			} catch (Throwable t) {
				LOG.warnf(t, "The operating system could not ask for a confirmation");
				result = refused("OS_PROMPT_FAILED",
						"The operating system could not ask for a confirmation. The server log has the reason.");
			}
			busy.set(false);
			answer.complete(result);
		});
		try {
			return answer.get(time.plus(GRACE).toMillis(), TimeUnit.MILLISECONDS);
		} catch (TimeoutException e) {
			return result(Answer.TIMEOUT);
		} catch (InterruptedException e) {
			Thread.currentThread().interrupt();
			return refused("OS_PROMPT_FAILED", "The server stopped before the request was confirmed.");
		} catch (ExecutionException e) {
			throw new IllegalStateException(e);
		}
	}

	private static Result refused(String code, String message) {
		return new Result(false, 412, code, message);
	}

	private static Result unavailable(String message) {
		return refused("OS_PROMPT_UNAVAILABLE", message);
	}

	private static Result result(Answer answer) {
		return switch (answer) {
		case VERIFIED -> new Result(true, 200, "", "");
		case DENIED -> refused("OS_PROMPT_DENIED", "The request was cancelled or not confirmed.");
		case TIMEOUT -> refused("OS_PROMPT_TIMEOUT", "Nobody confirmed the request in time.");
		case UNAVAILABLE -> unavailable("The operating system cannot verify the user of this computer. "
				+ "Set up a password, Windows Hello or Touch ID first.");
		};
	}

	/** A program or a service that is missing must not look like a person who said no. */
	static Result result(LocalAuthentication.Reply reply) {
		if (reply == null)
			return result(Answer.TIMEOUT);
		if (reply.confirmed())
			return result(Answer.VERIFIED);
		LOG.infof("macOS did not confirm the request (%s %d)", reply.domain(), reply.error());
		if (LocalAuthentication.DOMAIN.equals(reply.domain())) {
			if (LocalAuthentication.CANCELLED.contains(reply.error()))
				return result(Answer.DENIED);
			if (reply.error() == LocalAuthentication.PASSCODE_NOT_SET)
				return result(Answer.UNAVAILABLE);
		}
		return unavailable("macOS cannot ask the user of this computer ("
				+ (reply.domain().isEmpty() ? "unknown error" : reply.domain() + " " + reply.error())
				+ "). Sign in at this Mac, unlock the screen and start TigerTeam there.");
	}

	private static Duration left(long deadline) {
		return Duration.ofNanos(deadline - System.nanoTime());
	}

	/**
	 * For the test of the native program: goes as far as possible without showing anything. A shape
	 * or a callback that is not registered fails here, and not later on the computer of a user.
	 */
	static String silentCheck() throws Throwable {
		Linker linker = Linker.nativeLinker();
		// GetLastError exists only on Windows. Elsewhere the linker knows only errno.
		if ("Windows".equals(PlatformInfo.localOs()))
			for (Win32 f : Win32.values())
				linker.downcallHandle(f.shape, Linker.Option.captureCallState("GetLastError"));
		for (Com method : Com.values())
			linker.downcallHandle(method.shape);
		for (Cocoa f : Cocoa.values())
			linker.downcallHandle(f.shape);
		switch (PlatformInfo.localOs()) {
		case "Windows":
			try (var windows = new WindowsDesktop()) {
				return "desktopVisible=" + windows.desktopVisible() + " helloAvailable=" + windows.helloAvailable();
			}
		case "macOS":
			return "reply=" + new LocalAuthentication().evaluate("test TigerTeam MCP",
					System.nanoTime() + CHECK_LIMIT.toNanos(), true);
		default:
			var linux = new LocalLinux();
			return "caller=" + linux.caller() + " pkexec=" + linux.problem(PKEXEC, true);
		}
	}

	private Result desktop(String text, long deadline) throws Throwable {
		return switch (os) {
		case "Windows" -> windows(text, deadline);
		case "macOS" -> result(mac.ask(text, deadline));
		default -> unavailable("This operating system is not supported: " + os);
		};
	}

	private Result windows(String text, long deadline) throws Throwable {
		try (WindowsPrompts prompts = windows.open()) {
			if (!prompts.desktopVisible())
				return unavailable("Windows cannot show a prompt here. Sign in at this computer, unlock the screen "
						+ "and start TigerTeam there.");
			// One prompt for each request: a Hello prompt that was not confirmed never leads to the password.
			return result(prompts.helloAvailable() ? prompts.hello(text, deadline) : prompts.password(text, deadline));
		}
	}

	private Result polkit(String fingerprint16, List<String> self, long deadline) throws Exception {
		if (self.isEmpty() || !self.getFirst().startsWith("/"))
			return unavailable("TigerTeam does not know which program it was started from. "
					+ "Start the native program or the runner jar directly.");
		for (String program : List.of(PKCHECK, PKEXEC)) {
			String problem = linux.problem(program, program.equals(PKEXEC));
			if (!problem.isEmpty())
				return unavailable(problem);
		}
		Caller me = linux.caller();
		if (me.uid() == 0)
			return unavailable("TigerTeam runs as root here. Start it as a normal user.");
		// Java says "?" if it cannot find the user, for example in a sandbox.
		if (me.user() == null || me.user().isBlank() || me.user().equals("?"))
			return unavailable("TigerTeam cannot find out the name of its user.");
		int check = linux.run(List.of(PKCHECK, "--action-id", "org.freedesktop.policykit.exec", "--process",
				me.pid() + "," + me.startTime() + "," + me.uid()), CHECK_LIMIT, false);
		// 2 means that polkit would ask. 0 would let this through without a question.
		if (check != 2)
			return unavailable(
					check == 0 ? "polkit allows this user everything without a password, so it cannot verify anybody."
							: "polkit cannot ask for a password in this session (pkcheck: " + check + ").");
		int code = linux.run(pkexecCommand(me.user(), self, fingerprint16), left(deadline), false);
		return switch (code) {
		case 0 -> result(Answer.VERIFIED);
		case TIMED_OUT -> result(Answer.TIMEOUT);
		case 126 -> result(Answer.DENIED);
		case 127 -> unavailable("polkit did not confirm the request. Either it was refused, or no password prompt of a "
				+ "desktop is running in this session.");
		default -> refused("OS_PROMPT_FAILED", "The check through polkit failed (pkexec: " + code + ").");
		};
	}

	/**
	 * polkit cuts a command of more than 80 bytes in the middle and keeps the last 37 bytes. The
	 * fingerprint is therefore the last argument, so the person always sees all of it.
	 */
	static List<String> pkexecCommand(String user, List<String> self, String fingerprint16) {
		var command = new ArrayList<>(List.of(PKEXEC, "--disable-internal-agent", "--user", user));
		command.addAll(self);
		command.add(VERIFY_OPTION);
		command.add(KEY_OPTION + fingerprint16);
		return command;
	}

	private Result sudo(long deadline) throws Exception {
		if (linux.caller().uid() == 0)
			return unavailable("Run this command as the normal user, not as root.");
		String problem = linux.problem(SUDO, true);
		if (!problem.isEmpty())
			return unavailable(problem);
		int silent = linux.run(List.of(SUDO, "-k", "-n", TRUE), CHECK_LIMIT, false);
		if (silent == 0)
			return unavailable("sudo needs no password for this user, so it cannot verify anybody.");
		if (silent == TIMED_OUT)
			return unavailable("sudo does not answer.");
		if (linux.run(List.of(TEST, "-t", "0"), CHECK_LIMIT, true) != 0)
			return unavailable("Run this command in a terminal.");
		int code = linux.run(List.of(SUDO, "-k", TRUE), left(deadline), true);
		return result(code == 0 ? Answer.VERIFIED : code == TIMED_OUT ? Answer.TIMEOUT : Answer.DENIED);
	}

	/** This process, as polkit wants to have it named. */
	record Caller(long pid, long startTime, long uid, String user) {
		/** From {@code /proc/self/stat} and {@code /proc/self/status}. */
		static Caller parse(String stat, String status, String user) {
			// The second field is the program name. It can contain spaces and brackets.
			String[] rest = stat.substring(stat.lastIndexOf(')') + 2).split(" ");
			String uid = status.lines().filter(l -> l.startsWith("Uid:")).findFirst().orElseThrow().split("\\s+")[1];
			return new Caller(Long.parseLong(stat.substring(0, stat.indexOf(' '))), Long.parseLong(rest[19]),
					Long.parseLong(uid), user);
		}
	}

	/** True if the file system that holds this path ignores the setuid bit. */
	static boolean nosuid(List<String> mountinfo, String path) {
		String best = "";
		boolean nosuid = false;
		for (String line : mountinfo) {
			String[] fields = line.split(" ");
			String at = fields[4].replace("\\040", " ").replace("\\011", "\t").replace("\\012", "\n").replace("\\134",
					"\\");
			boolean holds = at.equals("/") || path.equals(at) || path.startsWith(at + "/");
			// A later mount on the same place hides the earlier one.
			if (holds && at.length() >= best.length()) {
				best = at;
				nosuid = Arrays.asList(fields[5].split(",")).contains("nosuid");
			}
		}
		return nosuid;
	}

	static final class LocalLinux implements LinuxSystem {
		@Override
		public Caller caller() throws IOException {
			return Caller.parse(Files.readString(Path.of("/proc/self/stat"), StandardCharsets.ISO_8859_1),
					Files.readString(Path.of("/proc/self/status"), StandardCharsets.ISO_8859_1),
					System.getProperty("user.name"));
		}

		@Override
		public String problem(String program, boolean setuid) {
			try {
				Path real = Path.of(program).toRealPath();
				var file = Files.readAttributes(real, "unix:uid,mode");
				int mode = (int) file.get("mode");
				if ((int) file.get("uid") != 0 || (mode & 0022) != 0)
					return program + " can be changed by others than root.";
				if (setuid && (mode & 04000) == 0)
					return program + " is not installed correctly: its setuid bit is missing.";
				if (setuid && nosuid(Files.readAllLines(Path.of("/proc/self/mountinfo"), StandardCharsets.ISO_8859_1),
						real.toString()))
					return program + " is on a file system that is mounted with nosuid.";
				return "";
			} catch (IOException e) {
				LOG.debugf("Cannot check %s: %s", program, e);
				return program + " is missing or cannot be checked.";
			}
		}

		@Override
		public int run(List<String> command, Duration limit, boolean terminal)
				throws IOException, InterruptedException {
			var builder = new ProcessBuilder(command);
			// pkexec refuses to start if SHELL has a value it does not know. Nothing else is needed either.
			builder.environment().keySet().retainAll(Set.of("LANG", "LC_ALL", "LC_MESSAGES", "TERM"));
			if (terminal)
				builder.inheritIO();
			else
				builder.redirectInput(new File("/dev/null")).redirectOutput(ProcessBuilder.Redirect.DISCARD)
						.redirectError(ProcessBuilder.Redirect.DISCARD);
			Process process = builder.start();
			try {
				return process.waitFor(limit.toMillis(), TimeUnit.MILLISECONDS) ? process.exitValue() : TIMED_OUT;
			} finally {
				process.destroyForcibly();
			}
		}
	}

	/**
	 * The functions of Windows in use. A native image can only call shapes that are listed in
	 * {@code reachability-metadata.json}; a test compares the two.
	 */
	enum Win32 {
		GET_SYSTEM_DIRECTORY("kernel32.dll", "GetSystemDirectoryW", JAVA_INT, ADDRESS, JAVA_INT),
		GET_CURRENT_PROCESS("kernel32.dll", "GetCurrentProcess", ADDRESS),
		CLOSE_HANDLE("kernel32.dll", "CloseHandle", JAVA_INT, ADDRESS),
		GET_PROCESS_WINDOW_STATION("user32.dll", "GetProcessWindowStation", ADDRESS),
		GET_USER_OBJECT_INFORMATION("user32.dll", "GetUserObjectInformationW", JAVA_INT, ADDRESS, JAVA_INT, ADDRESS, JAVA_INT, ADDRESS),
		OPEN_INPUT_DESKTOP("user32.dll", "OpenInputDesktop", ADDRESS, JAVA_INT, JAVA_INT, JAVA_INT),
		CLOSE_DESKTOP("user32.dll", "CloseDesktop", JAVA_INT, ADDRESS),
		CREATE_WINDOW("user32.dll", "CreateWindowExW", ADDRESS, JAVA_INT, ADDRESS, ADDRESS, JAVA_INT, JAVA_INT, JAVA_INT, JAVA_INT, JAVA_INT, ADDRESS, ADDRESS, ADDRESS, ADDRESS),
		SET_FOREGROUND_WINDOW("user32.dll", "SetForegroundWindow", JAVA_INT, ADDRESS),
		PEEK_MESSAGE("user32.dll", "PeekMessageW", JAVA_INT, ADDRESS, ADDRESS, JAVA_INT, JAVA_INT, JAVA_INT),
		DISPATCH_MESSAGE("user32.dll", "DispatchMessageW", JAVA_LONG, ADDRESS),
		DESTROY_WINDOW("user32.dll", "DestroyWindow", JAVA_INT, ADDRESS),
		RO_INITIALIZE("combase.dll", "RoInitialize", JAVA_INT, JAVA_INT),
		RO_UNINITIALIZE("combase.dll", "RoUninitialize", null),
		RO_GET_ACTIVATION_FACTORY("combase.dll", "RoGetActivationFactory", JAVA_INT, ADDRESS, ADDRESS, ADDRESS),
		CREATE_STRING("combase.dll", "WindowsCreateString", JAVA_INT, ADDRESS, JAVA_INT, ADDRESS),
		DELETE_STRING("combase.dll", "WindowsDeleteString", JAVA_INT, ADDRESS),
		CO_TASK_MEM_FREE("combase.dll", "CoTaskMemFree", null, ADDRESS),
		PROMPT_FOR_CREDENTIALS("credui.dll", "CredUIPromptForWindowsCredentialsW", JAVA_INT, ADDRESS, JAVA_INT, ADDRESS, ADDRESS, JAVA_INT, ADDRESS, ADDRESS, ADDRESS, JAVA_INT),
		UNPACK_CREDENTIALS("credui.dll", "CredUnPackAuthenticationBufferW", JAVA_INT, JAVA_INT, ADDRESS, JAVA_INT, ADDRESS, ADDRESS, ADDRESS, ADDRESS, ADDRESS, ADDRESS),
		LOGON_USER("advapi32.dll", "LogonUserW", JAVA_INT, ADDRESS, ADDRESS, ADDRESS, JAVA_INT, JAVA_INT, ADDRESS),
		OPEN_PROCESS_TOKEN("advapi32.dll", "OpenProcessToken", JAVA_INT, ADDRESS, JAVA_INT, ADDRESS),
		GET_TOKEN_INFORMATION("advapi32.dll", "GetTokenInformation", JAVA_INT, ADDRESS, JAVA_INT, ADDRESS, JAVA_INT, ADDRESS),
		EQUAL_SID("advapi32.dll", "EqualSid", JAVA_INT, ADDRESS, ADDRESS);

		final String dll;
		final String function;
		final FunctionDescriptor shape;

		Win32(String dll, String function, MemoryLayout result, MemoryLayout ... arguments) {
			this.dll = dll;
			this.function = function;
			this.shape = shape(result, arguments);
		}
	}

	/** Methods of COM objects, by their place in the table of the interface. */
	enum Com {
		QUERY_INTERFACE(0, ADDRESS, ADDRESS),
		RELEASE(2),
		/** IUserConsentVerifierStatics */
		CHECK_AVAILABILITY(6, ADDRESS),
		/** IUserConsentVerifierInterop */
		REQUEST_VERIFICATION(6, ADDRESS, ADDRESS, ADDRESS, ADDRESS),
		/** IAsyncInfo */
		GET_STATUS(7, ADDRESS),
		CANCEL(9),
		CLOSE(10),
		/** IAsyncOperation */
		GET_RESULTS(8, ADDRESS);

		final int slot;
		final FunctionDescriptor shape;

		Com(int slot, MemoryLayout ... arguments) {
			this.slot = slot;
			this.shape = shape(JAVA_INT, arguments).insertArgumentLayouts(0, ADDRESS);
		}
	}

	/** Functions of the Objective-C runtime. Each kind of message needs its own shape. */
	enum Cocoa {
		POOL_PUSH("objc_autoreleasePoolPush", ADDRESS),
		POOL_POP("objc_autoreleasePoolPop", null, ADDRESS),
		GET_CLASS("objc_getClass", ADDRESS, ADDRESS),
		SELECTOR("sel_registerName", ADDRESS, ADDRESS),
		SEND("objc_msgSend", null, ADDRESS, ADDRESS),
		SEND_FOR_OBJECT("objc_msgSend", ADDRESS, ADDRESS, ADDRESS),
		SEND_FOR_LONG("objc_msgSend", JAVA_LONG, ADDRESS, ADDRESS),
		SEND_TEXT("objc_msgSend", ADDRESS, ADDRESS, ADDRESS, ADDRESS),
		SEND_FLAG("objc_msgSend", null, ADDRESS, ADDRESS, JAVA_BOOLEAN),
		SEND_EVALUATE("objc_msgSend", null, ADDRESS, ADDRESS, JAVA_LONG, ADDRESS, ADDRESS);

		final String function;
		final FunctionDescriptor shape;

		Cocoa(String function, MemoryLayout result, MemoryLayout ... arguments) {
			this.function = function;
			this.shape = shape(result, arguments);
		}
	}

	/** The only function that the operating system calls back. */
	static final FunctionDescriptor MAC_REPLY = FunctionDescriptor.ofVoid(ADDRESS, JAVA_BOOLEAN, ADDRESS);

	private static FunctionDescriptor shape(MemoryLayout result, MemoryLayout ... arguments) {
		return result == null ? FunctionDescriptor.ofVoid(arguments) : FunctionDescriptor.of(result, arguments);
	}

	static final class WindowsDesktop implements WindowsPrompts {
		private static final String VERIFIER = "Windows.Security.Credentials.UI.UserConsentVerifier";
		private static final String VERIFIER_STATICS = "af4f3f91-564c-4ddc-b8b5-973447627c65";
		private static final String VERIFIER_INTEROP = "39e050c3-4e74-441a-8dc0-b81104df949c";
		private static final String VERIFICATION_OPERATION = "fd596ffd-2318-558f-9dbe-d21df43764a5";
		private static final String ASYNC_INFO = "00000036-0000-0000-c000-000000000046";
		private static final int CLASS_NOT_REGISTERED = 0x80040154;
		private static final int CANCELLED = 1223;
		private static final int CREDUIWIN_SECURE_PROMPT = 0x1000;
		/** Without it, a protected password is unpacked "successfully", but still encrypted. */
		private static final int CRED_PACK_PROTECTED_CREDENTIALS = 1;
		private static final int TEXT_CHARS = 512;

		private final Linker linker = Linker.nativeLinker();
		private final Arena arena = Arena.ofConfined();
		private final MemorySegment lastError = arena.allocate(Linker.Option.captureStateLayout());
		private String system32;

		WindowsDesktop() throws Throwable {
			int result = number(Win32.RO_INITIALIZE, 1);
			if (result < 0) {
				arena.close();
				throw failure("RoInitialize", result);
			}
		}

		@Override
		public void close() {
			try {
				call(Win32.RO_UNINITIALIZE);
			} catch (Throwable t) {
				LOG.debugf("RoUninitialize failed: %s", t);
			} finally {
				arena.close();
			}
		}

		/**
		 * Every DLL is loaded from System32, so a file in the working directory cannot replace it.
		 */
		private MemorySegment address(Win32 f) throws Throwable {
			// Windows itself has already loaded kernel32 in every process.
			if (f == Win32.GET_SYSTEM_DIRECTORY)
				return SymbolLookup.libraryLookup("kernel32.dll", Arena.global()).findOrThrow(f.function);
			if (system32 == null) {
				MemorySegment path = arena.allocate(2L * TEXT_CHARS, 2);
				int length = number(Win32.GET_SYSTEM_DIRECTORY, path, TEXT_CHARS);
				if (length <= 0 || length >= TEXT_CHARS)
					throw failure("GetSystemDirectoryW", error());
				system32 = path.getString(0, StandardCharsets.UTF_16LE);
			}
			return SymbolLookup.libraryLookup(Path.of(system32, f.dll), Arena.global()).findOrThrow(f.function);
		}

		private Object call(Win32 f, Object ... arguments) throws Throwable {
			var all = new ArrayList<Object>(List.of(address(f), lastError));
			all.addAll(Arrays.asList(arguments));
			return linker.downcallHandle(f.shape, Linker.Option.captureCallState("GetLastError"))
					.invokeWithArguments(all);
		}

		private int number(Win32 f, Object ... arguments) throws Throwable {
			return (int) call(f, arguments);
		}

		private int error() {
			return lastError.get(JAVA_INT, Linker.Option.captureStateLayout()
					.byteOffset(MemoryLayout.PathElement.groupElement("GetLastError")));
		}

		private int com(MemorySegment object, Com method, Object ... arguments) throws Throwable {
			MemorySegment table = object.reinterpret(ADDRESS.byteSize()).get(ADDRESS, 0)
					.reinterpret(ADDRESS.byteSize() * (method.slot + 1));
			var all = new ArrayList<Object>(List.of(table.getAtIndex(ADDRESS, method.slot), object));
			all.addAll(Arrays.asList(arguments));
			return (int) linker.downcallHandle(method.shape).invokeWithArguments(all);
		}

		private static IllegalStateException failure(String what, int code) {
			return new IllegalStateException(String.format("%s failed: 0x%08X", what, code));
		}

		private static void check(String what, int result) {
			if (result < 0)
				throw failure(what, result);
		}

		private MemorySegment wide(String text) {
			return arena.allocateFrom(text, StandardCharsets.UTF_16LE);
		}

		private MemorySegment guid(String text) {
			UUID id = UUID.fromString(text);
			long high = id.getMostSignificantBits();
			MemorySegment guid = arena.allocate(16, 4);
			guid.set(JAVA_INT, 0, (int) (high >>> 32));
			guid.set(JAVA_SHORT, 4, (short) (high >>> 16));
			guid.set(JAVA_SHORT, 6, (short) high);
			for (int i = 0; i < 8; i++)
				guid.set(JAVA_BYTE, 8 + i, (byte) (id.getLeastSignificantBits() >>> (56 - 8 * i)));
			return guid;
		}

		private MemorySegment string(String text) throws Throwable {
			MemorySegment out = arena.allocate(ADDRESS);
			check("WindowsCreateString", number(Win32.CREATE_STRING, wide(text), text.length(), out));
			return out.get(ADDRESS, 0);
		}

		/** Null if this Windows has no Hello at all. */
		private MemorySegment verifier(String interfaceId) throws Throwable {
			MemorySegment name = string(VERIFIER), out = arena.allocate(ADDRESS);
			try {
				int result = number(Win32.RO_GET_ACTIVATION_FACTORY, name, guid(interfaceId), out);
				if (result == CLASS_NOT_REGISTERED)
					return null;
				check("RoGetActivationFactory", result);
				return out.get(ADDRESS, 0);
			} finally {
				call(Win32.DELETE_STRING, name);
			}
		}

		@Override
		public boolean desktopVisible() throws Throwable {
			MemorySegment flags = arena.allocate(12, 4);
			int known = number(Win32.GET_USER_OBJECT_INFORMATION, call(Win32.GET_PROCESS_WINDOW_STATION),
					1 /* UOI_FLAGS */, flags, 12, arena.allocate(JAVA_INT));
			boolean visible = known != 0 && (flags.get(JAVA_INT, 8) & 1 /* WSF_VISIBLE */) != 0;
			// Fails while the screen is locked.
			var input = (MemorySegment) call(Win32.OPEN_INPUT_DESKTOP, 0, 0,
					1 /* DESKTOP_READOBJECTS */);
			if (input.address() == 0)
				return false;
			call(Win32.CLOSE_DESKTOP, input);
			return visible;
		}

		@Override
		public boolean helloAvailable() throws Throwable {
			MemorySegment statics = verifier(VERIFIER_STATICS);
			if (statics == null)
				return false;
			try {
				MemorySegment out = arena.allocate(ADDRESS);
				check("CheckAvailabilityAsync", com(statics, Com.CHECK_AVAILABILITY, out));
				int availability = await(out.get(ADDRESS, 0), System.nanoTime() + CHECK_LIMIT.toNanos());
				if (availability == TIMED_OUT)
					throw new IllegalStateException("Windows did not say whether Hello is available");
				return availability == 0;
			} finally {
				com(statics, Com.RELEASE);
			}
		}

		@Override
		public Answer hello(String text, long deadline) throws Throwable {
			MemorySegment window = window(text);
			try {
				MemorySegment interop = verifier(VERIFIER_INTEROP);
				if (interop == null)
					return Answer.UNAVAILABLE;
				MemorySegment message = string(text), out = arena.allocate(ADDRESS);
				try {
					check("RequestVerificationForWindowAsync",
							com(interop, Com.REQUEST_VERIFICATION, window, message, guid(VERIFICATION_OPERATION), out));
					return switch (await(out.get(ADDRESS, 0), deadline)) {
					case 0 -> Answer.VERIFIED;
					case TIMED_OUT -> Answer.TIMEOUT;
					// No device, not set up, switched off by a policy, or in use.
					case 1, 2, 3, 4 -> Answer.UNAVAILABLE;
					default -> Answer.DENIED;
					};
				} finally {
					call(Win32.DELETE_STRING, message);
					com(interop, Com.RELEASE);
				}
			} finally {
				call(Win32.DESTROY_WINDOW, window);
			}
		}

		/** The result, or {@link #TIMED_OUT}. Releases the operation. */
		private int await(MemorySegment operation, long deadline) throws Throwable {
			MemorySegment out = arena.allocate(ADDRESS), value = arena.allocate(JAVA_INT);
			MemorySegment message = arena.allocate(48, 8);
			try {
				check("IAsyncInfo", com(operation, Com.QUERY_INTERFACE, guid(ASYNC_INFO), out));
				MemorySegment info = out.get(ADDRESS, 0);
				try {
					boolean cancelled = false;
					while (true) {
						// The dialog belongs to a window of this thread, which has to answer its messages.
						while (number(Win32.PEEK_MESSAGE, message, MemorySegment.NULL, 0, 0,
								1 /* PM_REMOVE */) != 0)
							call(Win32.DISPATCH_MESSAGE, message);
						check("get_Status", com(info, Com.GET_STATUS, value));
						int status = value.get(JAVA_INT, 0);
						if (status != 0) {
							int result = status == 1 ? com(operation, Com.GET_RESULTS, value) : 0;
							com(info, Com.CLOSE);
							// A yes that comes after the time limit does not count.
							if (cancelled)
								return TIMED_OUT;
							if (status != 1)
								throw new IllegalStateException("The request to Windows ended with status " + status);
							check("GetResults", result);
							return value.get(JAVA_INT, 0);
						}
						long over = System.nanoTime() - deadline;
						if (over > 0 && !cancelled) {
							cancelled = true;
							com(info, Com.CANCEL);
						}
						if (over > GRACE.toNanos() / 2)
							return TIMED_OUT;
						Thread.sleep(20);
					}
				} finally {
					com(info, Com.RELEASE);
				}
			} finally {
				com(operation, Com.RELEASE);
			}
		}

		/** A dialog without a visible owner can open behind other windows. */
		private MemorySegment window(String text) throws Throwable {
			// STATIC is a class of Windows itself, so no callback into Java is needed.
			var window = (MemorySegment) call(Win32.CREATE_WINDOW, 0x8 /* WS_EX_TOPMOST */, wide("STATIC"), wide(text),
					0x10C00000 /* WS_VISIBLE | WS_CAPTION */, 200, 200, 420, 90, MemorySegment.NULL, MemorySegment.NULL,
					MemorySegment.NULL, MemorySegment.NULL);
			if (window.address() == 0)
				throw failure("CreateWindowExW", error());
			call(Win32.SET_FOREGROUND_WINDOW, window);
			return window;
		}

		@Override
		public Answer password(String text, long deadline) throws Throwable {
			MemorySegment out = arena.allocate(ADDRESS), size = arena.allocate(JAVA_INT), info = arena.allocate(40, 8);
			MemorySegment window = window(text);
			int result;
			try {
				info.set(JAVA_INT, 0, 40);
				info.set(ADDRESS, 8, window);
				info.set(ADDRESS, 16, wide(text));
				info.set(ADDRESS, 24, wide("TigerTeam MCP"));
				result = number(Win32.PROMPT_FOR_CREDENTIALS, info, 0, arena.allocate(JAVA_INT), MemorySegment.NULL, 0,
						out, size, MemorySegment.NULL, CREDUIWIN_SECURE_PROMPT);
			} finally {
				call(Win32.DESTROY_WINDOW, window);
			}
			if (result == CANCELLED)
				return Answer.DENIED;
			if (result != 0)
				throw failure("CredUIPromptForWindowsCredentialsW", result);
			MemorySegment packed = out.get(ADDRESS, 0).reinterpret(size.get(JAVA_INT, 0));
			try {
				// Windows has no time limit for this prompt, and the request may be long gone.
				return System.nanoTime() - deadline > 0 ? Answer.TIMEOUT : logon(packed);
			} finally {
				packed.fill((byte) 0);
				call(Win32.CO_TASK_MEM_FREE, packed);
			}
		}

		private Answer logon(MemorySegment packed) throws Throwable {
			MemorySegment user = text(), domain = text(), password = text(), token = arena.allocate(ADDRESS);
			try {
				if (number(Win32.UNPACK_CREDENTIALS, CRED_PACK_PROTECTED_CREDENTIALS, packed, (int) packed.byteSize(),
						user, arena.allocateFrom(JAVA_INT, TEXT_CHARS), domain,
						arena.allocateFrom(JAVA_INT, TEXT_CHARS), password,
						arena.allocateFrom(JAVA_INT, TEXT_CHARS)) == 0)
					throw failure("CredUnPackAuthenticationBufferW", error());
				Account account = Account.of(user.getString(0, StandardCharsets.UTF_16LE),
						domain.getString(0, StandardCharsets.UTF_16LE));
				// An empty buffer also unpacks "successfully".
				if (account == null || password.get(JAVA_SHORT, 0) == 0)
					return Answer.DENIED;
				if (number(Win32.LOGON_USER, wide(account.user()),
						account.domain() == null ? MemorySegment.NULL : wide(account.domain()), password,
						3 /* LOGON32_LOGON_NETWORK */, 0, token) == 0) {
					LOG.infof("Windows did not accept the password (error %d)", error());
					return Answer.DENIED;
				}
				MemorySegment theirs = token.get(ADDRESS, 0);
				try {
					// The password of another account on this computer is not enough.
					return ownUser(theirs) ? Answer.VERIFIED : Answer.DENIED;
				} finally {
					call(Win32.CLOSE_HANDLE, theirs);
				}
			} finally {
				password.fill((byte) 0);
				user.fill((byte) 0);
			}
		}

		private MemorySegment text() {
			return arena.allocate(2L * TEXT_CHARS, 2);
		}

		private boolean ownUser(MemorySegment token) throws Throwable {
			MemorySegment out = arena.allocate(ADDRESS);
			if (number(Win32.OPEN_PROCESS_TOKEN, call(Win32.GET_CURRENT_PROCESS),
					8 /* TOKEN_QUERY */, out) == 0)
				throw failure("OpenProcessToken", error());
			MemorySegment own = out.get(ADDRESS, 0);
			try {
				return number(Win32.EQUAL_SID, sid(token), sid(own)) != 0;
			} finally {
				call(Win32.CLOSE_HANDLE, own);
			}
		}

		private MemorySegment sid(MemorySegment token) throws Throwable {
			MemorySegment user = arena.allocate(256, 8);
			if (number(Win32.GET_TOKEN_INFORMATION, token, 1 /* TokenUser */, user, 256, arena.allocate(JAVA_INT)) == 0)
				throw failure("GetTokenInformation", error());
			return user.get(ADDRESS, 0);
		}
	}

	/** A name as {@code LogonUserW} wants it. The domain is null for a name like user@domain. */
	record Account(String user, String domain) {
		/** Null if there is no user name. */
		static Account of(String user, String domain) {
			int slash = user.indexOf('\\');
			if (slash >= 0) {
				domain = user.substring(0, slash);
				user = user.substring(slash + 1);
			}
			if (user.isEmpty())
				return null;
			return new Account(user, !domain.isEmpty() ? domain : user.contains("@") ? null : ".");
		}
	}

	static final class LocalAuthentication implements MacPrompt {
		/**
		 * Touch ID, Apple Watch or the password. The policy for Touch ID alone would lock out many
		 * Macs.
		 */
		private static final long DEVICE_OWNER = 2;
		/** {@code LAErrorDomain}. The same number means something else in another domain. */
		static final String DOMAIN = "com.apple.LocalAuthentication";
		/** A wrong password, or cancelled by the user, by macOS or by this program. */
		static final Set<Long> CANCELLED = Set.of(-1L, -2L, -4L, -9L);
		static final long PASSCODE_NOT_SET = -5;

		/** The domain is empty if macOS gave no error, or if it could not be read. */
		record Reply(boolean confirmed, String domain, long error) {
		}

		@Override
		public Reply ask(String text, long deadline) throws Throwable {
			return evaluate(text, deadline, false);
		}

		/**
		 * @param silent
		 *            for tests: macOS then answers -1004 (not interactive) through the same
		 *            callback and shows nothing
		 * @return null after the time limit
		 */
		Reply evaluate(String text, long deadline, boolean silent) throws Throwable {
			var runtime = new ObjectiveC();
			// Without it, the class LAContext does not exist.
			ObjectiveC.load("/System/Library/Frameworks/LocalAuthentication.framework/LocalAuthentication");
			var pool = (MemorySegment) runtime.call(Cocoa.POOL_PUSH);
			try (Arena arena = Arena.ofConfined()) {
				var reason = (MemorySegment) runtime.send(Cocoa.SEND_TEXT, runtime.type("NSString"),
						"stringWithUTF8String:", arena.allocateFrom(text));
				var context = (MemorySegment) runtime.send(Cocoa.SEND_FOR_OBJECT, runtime.type("LAContext"), "new");
				if (context.address() == 0)
					throw new IllegalStateException("macOS did not create an LAContext");
				try {
					if (silent)
						runtime.send(Cocoa.SEND_FLAG, context, "setInteractionNotAllowed:", true);
					var reply = new CompletableFuture<Reply>();
					runtime.send(Cocoa.SEND_EVALUATE, context, "evaluatePolicy:localizedReason:reply:", DEVICE_OWNER,
							reason, block(new Callback(runtime, reply)));
					try {
						return reply.get(Math.max(0, deadline - System.nanoTime()), TimeUnit.NANOSECONDS);
					} catch (TimeoutException e) {
						runtime.send(Cocoa.SEND, context, "invalidate");
						return null;
					}
				} finally {
					runtime.send(Cocoa.SEND, context, "release");
				}
			} finally {
				runtime.call(Cocoa.POOL_POP, pool);
			}
		}

		/**
		 * An Objective-C block. Each request gets its own and it is never freed, so a late answer
		 * to an earlier request reaches only that request.
		 */
		private static MemorySegment block(Callback callback) throws ReflectiveOperationException {
			Arena forever = Arena.global();
			MemorySegment descriptor = forever.allocate(24, 8), block = forever.allocate(32, 8);
			descriptor.set(JAVA_LONG, 8, block.byteSize());
			descriptor.set(ADDRESS, 16, forever.allocateFrom("v20@?0B8@\"NSError\"12"));
			block.set(ADDRESS, 0, ObjectiveC.load("/usr/lib/libSystem.B.dylib").findOrThrow("_NSConcreteGlobalBlock"));
			block.set(JAVA_INT, 8, 1 << 28 /* BLOCK_IS_GLOBAL */ | 1 << 30 /* BLOCK_HAS_SIGNATURE */);
			block.set(ADDRESS, 16, callback.stub(forever));
			block.set(ADDRESS, 24, descriptor);
			return block;
		}
	}

	/** Called by macOS on one of its own threads. */
	static final class Callback {
		private final ObjectiveC runtime;
		private final CompletableFuture<LocalAuthentication.Reply> reply;

		Callback(ObjectiveC runtime, CompletableFuture<LocalAuthentication.Reply> reply) {
			this.runtime = runtime;
			this.reply = reply;
		}

		MemorySegment stub(Arena arena) throws ReflectiveOperationException {
			var type = MethodType.methodType(void.class, MemorySegment.class, boolean.class, MemorySegment.class);
			return Linker.nativeLinker().upcallStub(MethodHandles.lookup().bind(this, "done", type), MAC_REPLY, arena);
		}

		/** An exception that leaves this method would end the whole process. */
		void done(MemorySegment block, boolean confirmed, MemorySegment error) {
			try {
				// The error exists only during this call. If it is nil, its values are empty and 0.
				reply.complete(confirmed ? new LocalAuthentication.Reply(true, "", 0) : new LocalAuthentication.Reply(
						false, runtime.text(error, "domain"), (long) runtime.send(Cocoa.SEND_FOR_LONG, error, "code")));
			} catch (Throwable t) {
				reply.complete(new LocalAuthentication.Reply(false, "", 0));
			}
		}
	}

	static final class ObjectiveC {
		private final Linker linker = Linker.nativeLinker();
		private final SymbolLookup library = load("/usr/lib/libobjc.A.dylib");

		/**
		 * The path has to stay a string. macOS keeps its libraries in a cache and not as files, so
		 * Java does not find them through a {@link Path}.
		 */
		static SymbolLookup load(String path) {
			return SymbolLookup.libraryLookup(path, Arena.global());
		}

		Object call(Cocoa f, Object ... arguments) throws Throwable {
			return linker.downcallHandle(library.findOrThrow(f.function), f.shape).invokeWithArguments(arguments);
		}

		Object send(Cocoa shape, MemorySegment receiver, String selector, Object ... arguments) throws Throwable {
			var all = new ArrayList<Object>(List.of(receiver, named(Cocoa.SELECTOR, selector)));
			all.addAll(Arrays.asList(arguments));
			return call(shape, all.toArray());
		}

		/** The value of a property that is an NSString. */
		String text(MemorySegment object, String property) throws Throwable {
			var string = (MemorySegment) send(Cocoa.SEND_FOR_OBJECT, object, property);
			// A message to nil is allowed and answers with nil.
			var utf8 = (MemorySegment) send(Cocoa.SEND_FOR_OBJECT, string, "UTF8String");
			return utf8.address() == 0 ? "" : utf8.reinterpret(Long.MAX_VALUE).getString(0);
		}

		MemorySegment type(String name) throws Throwable {
			MemorySegment type = named(Cocoa.GET_CLASS, name);
			if (type.address() == 0)
				throw new IllegalStateException("macOS has no class " + name);
			return type;
		}

		private MemorySegment named(Cocoa f, String name) throws Throwable {
			try (Arena arena = Arena.ofConfined()) {
				return (MemorySegment) call(f, arena.allocateFrom(name));
			}
		}
	}
}
