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

import io.quarkus.runtime.Quarkus;
import io.quarkus.runtime.annotations.QuarkusMain;

import java.io.IOException;
import java.net.InetSocketAddress;
import java.net.ServerSocket;
import java.nio.charset.StandardCharsets;
import java.util.Map;
import java.util.Properties;
import java.util.function.IntPredicate;

/**
 * Zero-configuration entrypoint for {@code tigerteam-mcp-server}.
 * <p>
 * Allows the exact same binary or uber-jar to run with <b>zero flags or environment variables</b>
 * in every deployment topology while honoring any explicit user overrides:
 * <ul>
 * <li><b>Interactive terminal ({@code System.console() != null}):</b> runs as an HTTP Hub +
 * Operator Web Console with console logging enabled and STDIO disabled.</li>
 * <li><b>Harness-spawned pipe ({@code System.console() == null}):</b> automatically enables MCP
 * STDIO transport and disables stdout console logging so stdout remains pure JSON-RPC.</li>
 * <li><b>Multi-instance same-machine launch:</b> the first node claims default port {@code 8089};
 * subsequent zero-config instances detect {@code 8089} is busy and automatically bind ephemeral
 * port {@code 0}, attaching to the Hub as hot-standby Spokes without {@code BindException}.</li>
 * </ul>
 */
@QuarkusMain
public final class TigerTeamMain {

	public static final int DEFAULT_HTTP_PORT = 8089;

	TigerTeamMain() {
	}

	public static void main(String[] args) {
		// Before anything reads it, also the default in application.properties.
		UserHome.repair(System.getProperties(), System.getenv(), UserHome.windows());
		if (java.util.Arrays.asList(args).contains("--watch")) {
			// As below: with --approvals, the watcher uses classes that log.
			System.setProperty("java.util.logging.manager", "org.jboss.logmanager.LogManager");
			System.exit(TigerTeamWatch.run(args, System.out, System.err));
			return;
		}
		if (java.util.Arrays.stream(args).anyMatch(arg -> arg.split("=", 2)[0].equals("--approval-hook"))) {
			// Otherwise the first logger warns on stderr, where a harness can show it.
			System.setProperty("java.util.logging.manager", "org.jboss.logmanager.LogManager");
			System.exit(TigerTeamApprovalHook.run(args, System.in, System.out, System.err));
			return;
		}
		// TT-12c §2.3.2: polkit runs this as the same user to show the fingerprint; it touches nothing.
		if (java.util.Arrays.asList(args).contains(VERIFY_ENROLL)) {
			System.exit(verifyEnrollExitCode(args));
			return;
		}
		if (args.length == 1 && args[0].equals(CHECK_OS_PROMPT)) {
			System.setProperty("java.util.logging.manager", "org.jboss.logmanager.LogManager");
			System.exit(checkOsPrompt(System.out, System.err));
			return;
		}
		// TT-12c §2.3.3: opens only the database and the trust file, never a server.
		if (OperatorRecoveryCli.handles(args)) {
			System.exit(OperatorRecoveryCli.run(args, System.getenv(), System.out, System.err));
			return;
		}
		// Before anything opens the data directory. A question must not start a server.
		String answer = answerOnly(args);
		if (answer != null) {
			System.out.print(answer);
			System.out.flush();
			System.exit(0);
			return;
		}
		applyZeroConfigBootstrap(args, System.console() != null, System.getenv(), System.getProperties(),
				TigerTeamMain::isTcpPortAvailable);
		if (!UserHome.canResolve(System.getProperty("tigerteam.data-dir", System.getenv("TIGERTEAM_DATA_DIR")),
				System.getProperty("user.home"))) {
			System.err.println("tigerteam-mcp-server: " + UserHome.MISSING);
			System.exit(2);
			return;
		}
		Quarkus.run(args);
	}

	static final String HELP = """
			Usage: tigerteam-mcp-server [OPTION]...
			Without options, it serves MCP over stdin and stdout if a harness starts it, and HTTP with the web
			console at http://127.0.0.1:8089 if you start it in a terminal.

			  --stdio                 always serve MCP over stdin and stdout
			  --daemon, --http-only   never serve MCP over stdin and stdout
			  --port=PORT             port of the web console and of /mcp (default 8089, or a free one)
			  --host=ADDRESS          address for that port (default 127.0.0.1)
			  --data-dir=DIR          data directory (default ~/.tigerteam-mcp)
			  --hub=URL               address of the Hub
			  --auth-token=TOKEN      shared secret of the cluster, turns on the encrypted LAN listener
			  --operator-token=TOKEN  password for the web console
			  --lan-port=PORT         port of the LAN listener (default 18089)
			  --no-lan                no LAN listener

			Other modes, each with its own --help:
			  --watch                 wait for events of a running server
			  --watch --codex         start turns in a Codex thread
			  --approval-hook         ask the channel to approve a tool call

			If every passkey of the Creator key is lost:
			  --reset-operator        on the Hub: revoke every operator key, so a new one can be enrolled
			  --trust-operator-root=KEY_ID
			                          on any machine: trust this Creator key from now on

			  -h, --help              show this text
			  -V, --version           show the version

			Other local users can see the arguments of a process. TIGERTEAM_AUTH_TOKEN and
			TIGERTEAM_OPERATOR_TOKEN set the two secrets without that.
			""";

	/**
	 * For NativeImageSanityIT: only the release binary itself has its registrations and, on macOS,
	 * its signature and entitlements. It shows no prompt.
	 */
	static final String CHECK_OS_PROMPT = "--internal-check-os-prompt";

	static int checkOsPrompt(java.io.PrintStream out, java.io.PrintStream err) {
		try {
			out.println(OperatorOsEnrollmentGate.silentCheck());
			out.flush();
			return 0;
		} catch (Throwable t) {
			t.printStackTrace(err);
			return 1;
		}
	}

	static final String VERIFY_ENROLL = "--internal-verify-enroll";

	/**
	 * 0 for exactly {@code --internal-verify-enroll --key=<16 hex digits>}, else 2. The command
	 * line is what pkexec shows, so the key comes last (R-2) and nothing else is accepted.
	 */
	static int verifyEnrollExitCode(String[] args) {
		return OperatorOsEnrollmentGate.startedByPolkit(args) ? 0 : 2;
	}

	/** The text for --help or --version, or null if the server has to start. */
	static String answerOnly(String[] args) {
		var given = java.util.Arrays.asList(args);
		if (given.contains("--help") || given.contains("-h"))
			return HELP;
		return given.contains("--version") || given.contains("-V") ? "tigerteam-mcp-server " + version() + "\n" : null;
	}

	/** From the build, because the configuration is not there before the server starts. */
	static String version() {
		try (var in = TigerTeamMain.class.getResourceAsStream("/tigerteam-version.txt")) {
			return in == null ? "unknown" : new String(in.readAllBytes(), StandardCharsets.UTF_8).trim();
		} catch (IOException e) {
			return "unknown";
		}
	}

	static void applyZeroConfigBootstrap(
		String[] args, boolean hasConsole, Map<String, String> env, Properties sysProps,
		IntPredicate portAvailability) {
		if (args != null) {
			for (String arg : args) {
				if (arg == null) {
					continue;
				}
				if ("--stdio".equals(arg)) {
					sysProps.setProperty("quarkus.mcp.server.stdio.enabled", "true");
					if (!hasExplicitConsoleLogSetting(env, sysProps)) {
						sysProps.setProperty("quarkus.log.console.enabled", "false");
					}
				} else if ("--http-only".equals(arg) || "--daemon".equals(arg)) {
					sysProps.setProperty("quarkus.mcp.server.stdio.enabled", "false");
					if (!hasExplicitConsoleLogSetting(env, sysProps)) {
						sysProps.setProperty("quarkus.log.console.enabled", "true");
					}
				} else if (arg.startsWith("--port=")) {
					sysProps.setProperty("quarkus.http.port", arg.substring("--port=".length()).trim());
				} else if (arg.startsWith("--host=")) {
					sysProps.setProperty("quarkus.http.host", arg.substring("--host=".length()).trim());
				} else if (arg.startsWith("--hub=")) {
					sysProps.setProperty("tigerteam.hub-url", arg.substring("--hub=".length()).trim());
				} else if (arg.startsWith("--data-dir=")) {
					sysProps.setProperty("tigerteam.data-dir", arg.substring("--data-dir=".length()).trim());
				} else if (arg.startsWith("--auth-token=")) {
					sysProps.setProperty("tigerteam.auth-token", arg.substring("--auth-token=".length()).trim());
				} else if (arg.startsWith("--operator-token=")) {
					sysProps.setProperty("tigerteam.operator-token",
							arg.substring("--operator-token=".length()).trim());
				} else if (arg.startsWith("--lan-port=")) {
					sysProps.setProperty("tigerteam.lan-port", arg.substring("--lan-port=".length()).trim());
				} else if ("--no-lan".equals(arg)) {
					sysProps.setProperty("tigerteam.lan-enabled", "false");
				}
			}
		}

		// 1. Auto-detect STDIO vs standalone HTTP daemon if user didn't explicitly configure STDIO
		if (!hasExplicitStdioSetting(env, sysProps)) {
			boolean enableStdio = !hasConsole;
			sysProps.setProperty("quarkus.mcp.server.stdio.enabled", Boolean.toString(enableStdio));
			if (!hasExplicitConsoleLogSetting(env, sysProps)) {
				sysProps.setProperty("quarkus.log.console.enabled", Boolean.toString(!enableStdio));
			}
		} else if ("true".equalsIgnoreCase(resolveStdioSetting(env, sysProps))
				&& !hasExplicitConsoleLogSetting(env, sysProps)) {
			// Whenever STDIO is enabled without an explicit console-log override, keep stdout clean for JSON-RPC.
			sysProps.setProperty("quarkus.log.console.enabled", "false");
		}

		// 2. Auto-select HTTP port: bind 8089 if free; fall back to ephemeral port 0 if 8089 is already bound
		if (!hasExplicitHttpPortSetting(env, sysProps)) {
			int port = portAvailability.test(DEFAULT_HTTP_PORT) ? DEFAULT_HTTP_PORT : 0;
			sysProps.setProperty("quarkus.http.port", Integer.toString(port));
		}
	}

	static boolean isTcpPortAvailable(int port) {
		try (ServerSocket socket = new ServerSocket()) {
			socket.setReuseAddress(false);
			socket.bind(new InetSocketAddress("127.0.0.1", port));
			return true;
		} catch (IOException e) {
			return false;
		}
	}

	private static boolean hasExplicitStdioSetting(Map<String, String> env, Properties sysProps) {
		return nonBlank(sysProps.getProperty("quarkus.mcp.server.stdio.enabled"))
				|| nonBlank(env.get("TIGERTEAM_STDIO_ENABLED"))
				|| nonBlank(env.get("QUARKUS_MCP_SERVER_STDIO_ENABLED"));
	}

	private static String resolveStdioSetting(Map<String, String> env, Properties sysProps) {
		String sys = sysProps.getProperty("quarkus.mcp.server.stdio.enabled");
		if (nonBlank(sys)) {
			return sys.trim();
		}
		String tigerTeamEnv = env.get("TIGERTEAM_STDIO_ENABLED");
		if (nonBlank(tigerTeamEnv)) {
			return tigerTeamEnv.trim();
		}
		String qEnv = env.get("QUARKUS_MCP_SERVER_STDIO_ENABLED");
		return nonBlank(qEnv) ? qEnv.trim() : "false";
	}

	private static boolean hasExplicitConsoleLogSetting(Map<String, String> env, Properties sysProps) {
		return nonBlank(sysProps.getProperty("quarkus.log.console.enabled"))
				|| nonBlank(env.get("TIGERTEAM_LOG_CONSOLE_ENABLED"))
				|| nonBlank(env.get("QUARKUS_LOG_CONSOLE_ENABLED"));
	}

	private static boolean hasExplicitHttpPortSetting(Map<String, String> env, Properties sysProps) {
		return nonBlank(sysProps.getProperty("quarkus.http.port")) || nonBlank(env.get("TIGERTEAM_PORT"))
				|| nonBlank(env.get("QUARKUS_HTTP_PORT"));
	}

	private static boolean nonBlank(String s) {
		return s != null && !s.isBlank();
	}
}
