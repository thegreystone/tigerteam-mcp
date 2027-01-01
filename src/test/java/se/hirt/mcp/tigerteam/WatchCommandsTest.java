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
import org.junit.jupiter.api.condition.DisabledOnOs;
import org.junit.jupiter.api.condition.OS;
import org.junit.jupiter.api.io.TempDir;

import java.io.File;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;

import static org.junit.jupiter.api.Assertions.*;

class WatchCommandsTest {
	private static final WatchCommands.Target TARGET = new WatchCommands.Target("http://127.0.0.1:8089", "cluster-1",
			"team", "reviewer", 42, 3, "store-1");

	/** What a real shell makes of the command, without the program. */
	private static String[] shellArguments(String command, int program) throws Exception {
		Process p = new ProcessBuilder("sh", "-c", "for a in " + command + "; do printf '%s\\n' \"$a\"; done").start();
		List<String> words = new String(p.getInputStream().readAllBytes(), StandardCharsets.UTF_8).lines().toList();
		assertEquals(0, p.waitFor());
		return words.subList(program, words.size()).toArray(String[]::new);
	}

	@Test
	@DisabledOnOs(OS.WINDOWS)
	void theWatcherAcceptsTheCommandAfterAShellHasReadIt() throws Exception {
		String program = "/opt/it's $HOME/tiger team";
		String command = WatchCommands.claude(List.of(program), TARGET, false);
		Process p = new ProcessBuilder("sh", "-c", "for a in " + command + "; do printf '%s\\n' \"$a\"; break; done")
				.start();
		assertEquals(program, new String(p.getInputStream().readAllBytes(), StandardCharsets.UTF_8).trim());
		var opts = TigerTeamWatch.Options.parse(shellArguments(command, 1));
		assertEquals("http://127.0.0.1:8089/mcp", opts.endpoint().toString());
		assertTrue(opts.once() && opts.relevant() && opts.ignoreSelf());
		assertEquals("cluster-1", opts.clusterId());
		assertEquals("team", opts.channel());
		assertEquals("reviewer", opts.agent());
		assertEquals(42, opts.after());
		assertEquals(3L, opts.resets());
		assertEquals("store-1", opts.storage());
	}

	@Test
	@DisabledOnOs(OS.WINDOWS)
	void theCodexAdapterAcceptsTheTemplateOnceItIsFilledIn() throws Exception {
		String command = WatchCommands.codex(List.of("/opt/tt"), TARGET, "/work/my team", false);
		assertTrue(command.contains("'/work/my team'"), command);
		String filled = command.replace(WatchCommands.CODEX_BIN, "/opt/codex").replace(WatchCommands.STATE,
				"/state/a.json");
		var opts = TigerTeamCodexWatch.Options.parse(shellArguments(filled, 1));
		assertTrue(opts.create());
		assertFalse(opts.resume());
		assertEquals(Path.of("/work/my team"), opts.workspace());
		assertEquals(42, opts.watch().after());
		for (String unknown : new String[] {null, "", "relative/dir", "/work/a\nb"})
			assertTrue(WatchCommands.codex(List.of("/opt/tt"), TARGET, unknown, false)
					.contains("--workspace " + WatchCommands.WORKSPACE));
	}

	@Test
	@DisabledOnOs(OS.WINDOWS)
	void theCodexConversationWakesItself() throws Exception {
		var opts = TigerTeamWatch.Options
				.parse(shellArguments(WatchCommands.codexQueue(List.of("/opt/tt"), TARGET, false), 1));
		assertTrue(opts.wakeCodex() && opts.once());
		assertNull(opts.codexThread(), "the watcher takes it from its own environment");
		assertEquals(42, opts.after());
	}

	@Test
	void theWakeCommandNeedsNoVariableOfAShell() {
		List<String> program = List.of("C:\\Program Files\\tt\\tt.exe");
		String command = WatchCommands.codexQueue(program, TARGET, true);
		assertEquals(WatchCommands.claude(program, TARGET, true) + " --wake-codex", command);
		assertFalse(command.contains("$") || command.contains("%"), command);
		assertEquals("", WatchCommands.codexQueue(List.of(), TARGET, true));
	}

	@Test
	void windowsPathsWorkInGitBashAndCmd() {
		String command = WatchCommands.claude(List.of("C:\\Program Files\\tt\\tt.exe"), TARGET, true);
		assertTrue(command.startsWith("\"C:/Program Files/tt/tt.exe\" --watch --once --endpoint "), command);
		// cmd /c drops the outer quotes of a line that starts and ends with one.
		String codex = WatchCommands.codex(List.of("C:\\Program Files\\tt\\tt.exe"), TARGET, "C:\\my work", true);
		assertTrue(codex.endsWith(" --workspace \"C:/my work\" --create-thread"), codex);
		assertEquals("", WatchCommands.claude(List.of("C:\\%TEMP%\\tt.exe"), TARGET, true));
		assertEquals("", WatchCommands.claude(List.of("C:\\a$b\\tt.exe"), TARGET, true));
	}

	@Test
	void withoutAProgramAnEndpointOrAnIdentityThereIsNoCommand() {
		assertEquals("", WatchCommands.claude(List.of(), TARGET, false));
		assertEquals("", WatchCommands.codex(List.of(), TARGET, "/work", false));
		for (String url : new String[] {null, "http://127.0.0.1:0", "http://192.0.2.1:8089"})
			assertEquals("", WatchCommands.claude(List.of("/opt/tt"),
					new WatchCommands.Target(url, "c", "team", "a", 1, 0, "s"), false));
		assertEquals("", WatchCommands.claude(List.of("/opt/tt"),
				new WatchCommands.Target("http://127.0.0.1:8089", "", "team", "a", 1, 0, "s"), false));
	}

	@Test
	void theProgramIsTheImageOrTheJar(
		@TempDir
		Path dir) throws Exception {
		String java = ProcessHandle.current().info().command().orElseThrow();
		Path jar = Files.createFile(dir.resolve("server runner.jar"));
		assertEquals(List.of(java), WatchCommands.program(java, true, ""));
		assertEquals(List.of(java, "-jar", jar.toString()), WatchCommands.program(java, false, jar.toString()));
		assertEquals(List.of(), WatchCommands.program(java, false, jar + File.pathSeparator + "other.jar"));
		assertEquals(List.of(), WatchCommands.program(java, false, dir.resolve("gone.jar").toString()));
		assertEquals(List.of(), WatchCommands.program(dir.resolve("gone").toString(), true, ""));
		assertEquals(List.of(), WatchCommands.program("", true, ""));
	}

	@Test
	void helpAndVersionAnswerWithoutAServer() {
		assertNull(TigerTeamMain.answerOnly(new String[0]));
		assertNull(TigerTeamMain.answerOnly(new String[] {"--stdio", "--port=1"}));
		for (String flag : List.of("--version", "-V")) {
			String text = TigerTeamMain.answerOnly(new String[] {"--stdio", flag});
			assertTrue(text.matches("tigerteam-mcp-server \\d+\\.\\d+\\.\\d+\\S*\\n"), text);
		}
		for (String flag : List.of("--help", "-h"))
			assertEquals(TigerTeamMain.HELP, TigerTeamMain.answerOnly(new String[] {flag, "--version"}));
		for (String option : List.of("--stdio", "--daemon", "--http-only", "--port=", "--host=", "--hub=",
				"--data-dir=", "--auth-token=", "--operator-token=", "--lan-port=", "--no-lan", "--watch",
				"--approval-hook"))
			assertTrue(TigerTeamMain.HELP.contains(option), option);
	}
}
