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

import java.io.File;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.Locale;

/**
 * Builds the commands in the answer to joinChannel that listen for events in the background. A
 * command is empty if this process cannot name its own program or has no loopback endpoint.
 */
final class WatchCommands {
	/**
	 * What an agent has to fill in. Codex runs on the agent's side, so the server cannot know it.
	 */
	static final String CODEX_BIN = "ABSOLUTE_PATH_OF_CODEX", STATE = "ABSOLUTE_PATH_OF_NEW_STATE_FILE",
			WORKSPACE = "ABSOLUTE_PATH_OF_WORKSPACE";

	/** Where a watcher listens, and from which event on. */
	record Target(String localUrl, String clusterId, String channel, String agent, long after, long resets,
			String storage) {
		boolean usable() {
			return localUrl != null && localUrl.matches("http://127\\.0\\.0\\.1:[1-9][0-9]{0,4}") && clusterId != null
					&& !clusterId.isBlank() && storage != null && !storage.isBlank();
		}
	}

	private WatchCommands() {
	}

	static String claude(List<String> program, Target t, boolean windows) {
		return program.isEmpty() || !t.usable() ? "" : join(program, common(t, "--once"), windows);
	}

	static String codex(List<String> program, Target t, String worktree, boolean windows) {
		if (program.isEmpty() || !t.usable())
			return "";
		boolean known = worktree != null
				&& (windows ? worktree.matches("[A-Za-z]:[\\\\/].*") : worktree.startsWith("/"))
				&& quotable(worktree, windows);
		List<String> args = common(t, "--codex");
		// The flag is last because cmd /c drops the outer quotes of a line that starts and ends with one.
		args.addAll(List.of("--codex-bin", CODEX_BIN, "--state", STATE, "--workspace", known ? worktree : WORKSPACE,
				"--create-thread"));
		return join(program, args, windows);
	}

	/**
	 * The watcher itself reads the ID of the conversation, so the command is the same in every
	 * shell.
	 */
	static String codexQueue(List<String> program, Target t, boolean windows) {
		String command = claude(program, t, windows);
		return command.isEmpty() ? "" : command + " --wake-codex";
	}

	private static List<String> common(Target t, String mode) {
		return new ArrayList<>(List.of("--watch", mode, "--endpoint", t.localUrl() + "/mcp", "--cluster-id",
				t.clusterId(), "--channel", t.channel(), "--agent", t.agent(), "--after", Long.toString(t.after()),
				"--history-resets", Long.toString(t.resets()), "--storage-id", t.storage(), "--relevant-only",
				"--ignore-self"));
	}

	private static String join(List<String> program, List<String> args, boolean windows) {
		List<String> all = new ArrayList<>(program);
		all.addAll(args);
		if (!all.stream().allMatch(arg -> quotable(arg, windows)))
			return "";
		return String.join(" ", all.stream().map(arg -> quote(arg, windows)).toList());
	}

	/** On Windows, the shells disagree about these characters inside double quotes. */
	private static boolean quotable(String arg, boolean windows) {
		return arg.chars().noneMatch(c -> c < ' ' || c == 0x7f || windows && "\"$`%!".indexOf(c) >= 0);
	}

	/**
	 * Quotes only where it is needed. A path on Windows gets forward slashes and double quotes,
	 * which Git Bash and cmd both accept. PowerShell needs {@code &} in front of a quoted program.
	 */
	static String quote(String arg, boolean windows) {
		if (windows) {
			boolean path = arg.matches("[A-Za-z]:[\\\\/].*") || arg.startsWith("\\\\");
			String text = path ? arg.replace('\\', '/') : arg;
			return !path && text.matches("[A-Za-z0-9_./:=-]+") ? text : '"' + text + '"';
		}
		return arg.matches("[A-Za-z0-9_./:=-]+") ? arg : "'" + arg.replace("'", "'\\''") + "'";
	}

	/** The program of this process, or nothing if it was not started from one file. */
	static List<String> program() {
		String executable = ProcessHandle.current().info().command().orElse("");
		boolean image = "runtime".equals(System.getProperty("org.graalvm.nativeimage.imagecode"));
		return program(executable, image, System.getProperty("java.class.path", ""));
	}

	static List<String> program(String executable, boolean nativeImage, String classPath) {
		if (executable.isBlank() || !Files.isExecutable(Path.of(executable)))
			return List.of();
		if (nativeImage)
			return List.of(executable);
		if (classPath.contains(File.pathSeparator) || !classPath.toLowerCase(Locale.ROOT).endsWith(".jar"))
			return List.of();
		Path jar = Path.of(classPath).toAbsolutePath().normalize();
		return Files.isRegularFile(jar) ? List.of(executable, "-jar", jar.toString()) : List.of();
	}
}
