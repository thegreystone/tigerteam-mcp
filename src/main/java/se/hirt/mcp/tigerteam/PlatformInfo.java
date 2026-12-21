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

import java.io.BufferedReader;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.InvalidPathException;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.Locale;
import java.util.Map;

/**
 * Normalizes and auto-detects operating system ({@code Windows}, {@code Linux}, {@code macOS}), CPU
 * architecture ({@code x86_64}, {@code aarch64}, {@code x86}), harness ({@code agy},
 * {@code claude-code}, {@code codex}), model ({@code Gemini Carbon}, {@code Claude Opus 4.6}, ...),
 * and reasoning effort ({@code low}, {@code medium}, {@code high}, {@code xhigh}).
 */
public final class PlatformInfo {

	private static final String LOCAL_OS = normalizeOs(System.getProperty("os.name", "unknown"));
	private static final String LOCAL_ARCH = normalizeArch(System.getProperty("os.arch", "unknown"));

	private PlatformInfo() {
	}

	public static String localOs() {
		return LOCAL_OS;
	}

	public static String localArch() {
		return LOCAL_ARCH;
	}

	public static String resolveOs(String explicitOrNull) {
		String norm = normalizeOs(explicitOrNull);
		return norm.isEmpty() ? LOCAL_OS : norm;
	}

	public static String resolveArch(String explicitOrNull) {
		String norm = normalizeArch(explicitOrNull);
		return norm.isEmpty() ? LOCAL_ARCH : norm;
	}

	public static String normalizeOs(String raw) {
		if (raw == null || raw.isBlank()) {
			return "";
		}
		String trimmed = raw.trim();
		String lower = trimmed.toLowerCase(Locale.ROOT);
		if (lower.startsWith("win")) {
			return "Windows";
		}
		if (lower.contains("linux")) {
			return "Linux";
		}
		if (lower.startsWith("mac") || lower.contains("darwin") || lower.equals("osx")) {
			return "macOS";
		}
		if (lower.contains("freebsd")) {
			return "FreeBSD";
		}
		return trimmed;
	}

	public static String normalizeArch(String raw) {
		if (raw == null || raw.isBlank()) {
			return "";
		}
		String trimmed = raw.trim();
		String lower = trimmed.toLowerCase(Locale.ROOT);
		return switch (lower) {
		case "amd64", "x86_64", "x86-64", "x64", "em64t" -> "x86_64";
		case "aarch64", "arm64" -> "aarch64";
		case "x86", "i386", "i486", "i586", "i686", "ia32" -> "x86";
		case "riscv64" -> "riscv64";
		default -> trimmed;
		};
	}

	public static boolean matchesFilter(String actualValue, String filterValue, boolean isOs) {
		if (filterValue == null || filterValue.isBlank()) {
			return true;
		}
		String normFilter = isOs ? normalizeOs(filterValue) : normalizeArch(filterValue);
		String normActual = isOs ? normalizeOs(actualValue) : normalizeArch(actualValue);
		return normFilter.equalsIgnoreCase(normActual);
	}

	public static String formatLabel(String os, String arch) {
		String o = os != null ? os.trim() : "";
		String a = arch != null ? arch.trim() : "";
		if (!o.isEmpty() && !a.isEmpty()) {
			return o + ", " + a;
		}
		return !o.isEmpty() ? o : a;
	}

	public static String resolveHarness(String explicitOrNull) {
		return resolveHarness(explicitOrNull, null, System.getenv());
	}

	public static String resolveHarness(String explicitOrNull, Map<String, String> env) {
		return resolveHarness(explicitOrNull, null, env);
	}

	public static String resolveHarness(String explicitOrNull, String mcpClientName, Map<String, String> env) {
		String norm = normalizeHarness(explicitOrNull);
		if (!norm.isEmpty()) {
			return norm;
		}
		String fromClient = normalizeHarnessFromClientName(mcpClientName);
		if (!fromClient.isEmpty()) {
			return fromClient;
		}
		if (env != null) {
			String configured = normalizeHarness(env.get("TIGERTEAM_HARNESS"));
			if (!configured.isEmpty()) {
				return configured;
			}
			if (hasAnyEnv(env, "ANTIGRAVITY_CLI", "ANTIGRAVITY_AGENT", "AGY_VERSION")) {
				return "agy";
			}
			if (hasAnyEnv(env, "CLAUDECODE", "CLAUDE_CODE_ENTRYPOINT")) {
				return "claude-code";
			}
			if (hasAnyEnv(env, "CODEX_SANDBOX", "CODEX_HOME")) {
				return "codex";
			}
		}
		return "unknown";
	}

	private static String normalizeHarnessFromClientName(String mcpClientName) {
		if (mcpClientName == null || mcpClientName.isBlank()) {
			return "";
		}
		String trimmed = mcpClientName.trim();
		if ("unknown".equalsIgnoreCase(trimmed)) {
			return "";
		}
		String lower = trimmed.toLowerCase(Locale.ROOT);
		if (lower.contains("antigravity") || lower.equals("agy")) {
			return "agy";
		}
		if (lower.contains("claude") && lower.contains("desktop")) {
			return "claude-desktop";
		}
		if (lower.contains("claude")) {
			return "claude-code";
		}
		if (lower.contains("codex")) {
			return "codex";
		}
		return normalizeHarness(trimmed);
	}

	public static String normalizeHarness(String raw) {
		if (raw == null || raw.isBlank()) {
			return "";
		}
		String trimmed = raw.trim();
		String lower = trimmed.toLowerCase(Locale.ROOT);
		return switch (lower) {
		case "agy", "antigravity", "antigravity-cli", "antigravity-client" -> "agy";
		case "claude-code", "claudecode", "claude code", "claude-cli" -> "claude-code";
		case "codex", "codex-cli", "openai-codex" -> "codex";
		case "claude-desktop", "claude desktop" -> "claude-desktop";
		default -> trimmed;
		};
	}

	public static String resolveAgentVersion(String explicitOrNull) {
		return resolveAgentVersion(explicitOrNull, null, System.getenv());
	}

	public static String resolveAgentVersion(String explicitOrNull, String mcpClientVersion, Map<String, String> env) {
		String normExplicit = normalizeVersion(explicitOrNull);
		if (!normExplicit.isEmpty()) {
			return normExplicit;
		}
		String normClient = normalizeVersion(mcpClientVersion);
		if (!normClient.isEmpty()) {
			return normClient;
		}
		if (env != null) {
			for (String key : List.of("TIGERTEAM_AGENT_VERSION", "AGY_VERSION", "CLAUDE_CODE_VERSION",
					"CODEX_VERSION")) {
				String v = normalizeVersion(env.get(key));
				if (!v.isEmpty()) {
					return v;
				}
			}
		}
		return "";
	}

	public static String normalizeVersion(String raw) {
		if (raw == null || raw.isBlank()) {
			return "";
		}
		String trimmed = raw.trim();
		return "unknown".equalsIgnoreCase(trimmed) ? "" : trimmed;
	}

	public static String normalizeMcpProtocolVersion(String raw) {
		return normalizeVersion(raw);
	}

	public static String resolveModel(String explicitOrNull) {
		return resolveModel(explicitOrNull, System.getenv());
	}

	public static String resolveModel(String explicitOrNull, Map<String, String> env) {
		String norm = normalizeModel(explicitOrNull);
		if (!norm.isEmpty()) {
			return norm;
		}
		if (env != null) {
			for (String key : List.of("TIGERTEAM_MODEL", "AGY_MODEL", "ANTHROPIC_MODEL", "OPENAI_MODEL")) {
				String v = normalizeModel(env.get(key));
				if (!v.isEmpty()) {
					return v;
				}
			}
		}
		return "";
	}

	public static String normalizeModel(String raw) {
		return raw == null ? "" : raw.trim();
	}

	public static String resolveEffort(String explicitOrNull) {
		return resolveEffort(explicitOrNull, System.getenv());
	}

	public static String resolveEffort(String explicitOrNull, Map<String, String> env) {
		String norm = normalizeEffort(explicitOrNull);
		if (!norm.isEmpty()) {
			return norm;
		}
		if (env != null) {
			for (String key : List.of("TIGERTEAM_EFFORT", "AGY_EFFORT", "CLAUDE_CODE_EFFORT_LEVEL")) {
				String v = normalizeEffort(env.get(key));
				if (!v.isEmpty()) {
					return v;
				}
			}
		}
		return "";
	}

	public static String normalizeEffort(String raw) {
		if (raw == null || raw.isBlank()) {
			return "";
		}
		String trimmed = raw.trim();
		String lower = trimmed.toLowerCase(Locale.ROOT);
		return switch (lower) {
		case "minimal", "min" -> "minimal";
		case "low" -> "low";
		case "medium", "med" -> "medium";
		case "high" -> "high";
		case "xhigh", "x-high", "extra-high", "max" -> "xhigh";
		default -> trimmed;
		};
	}

	public static boolean matchesHarnessFilter(String actualHarness, String filterHarness) {
		if (filterHarness == null || filterHarness.isBlank()) {
			return true;
		}
		return normalizeHarness(filterHarness).equalsIgnoreCase(normalizeHarness(actualHarness));
	}

	public static boolean matchesModelFilter(String actualModel, String filterModel) {
		if (filterModel == null || filterModel.isBlank()) {
			return true;
		}
		if (actualModel == null || actualModel.isBlank()) {
			return false;
		}
		return actualModel.toLowerCase(Locale.ROOT).contains(filterModel.trim().toLowerCase(Locale.ROOT));
	}

	public static String formatRuntimeLabel(String model, String effort, String harness) {
		List<String> parts = new ArrayList<>(3);
		if (model != null && !model.isBlank()) {
			parts.add(model.trim());
		}
		if (effort != null && !effort.isBlank()) {
			parts.add(effort.trim());
		}
		if (harness != null && !harness.isBlank() && !"unknown".equalsIgnoreCase(harness.trim())) {
			parts.add(harness.trim());
		}
		return String.join(", ", parts);
	}

	private static final int MAX_GIT_CONTROL_LINE_CHARS = 512;

	public static Path currentWorkingDirPath() {
		String userDir = System.getProperty("user.dir");
		if (userDir == null || userDir.isBlank() || isNetworkOrUncPath(userDir)) {
			return null;
		}
		try {
			return Path.of(userDir.trim()).toAbsolutePath().normalize();
		} catch (InvalidPathException e) {
			return null;
		}
	}

	public static String resolveWorktree(String explicitOrNull) {
		return resolveWorktree(explicitOrNull, System.getenv(), currentWorkingDirPath());
	}

	public static String resolveWorktree(String explicitOrNull, Map<String, String> env, Path fallbackDir) {
		if (explicitOrNull != null && !explicitOrNull.isBlank()) {
			return explicitOrNull.trim();
		}
		if (env != null) {
			String configured = env.get("TIGERTEAM_WORKTREE");
			if (configured != null && !configured.isBlank()) {
				return configured.trim();
			}
		}
		if (fallbackDir != null && !isNetworkOrUncPath(fallbackDir.toString())) {
			Path normalized = fallbackDir.toAbsolutePath().normalize();
			Path gitRoot = findEnclosingGitWorktreeRoot(normalized);
			return (gitRoot != null ? gitRoot : normalized).toString();
		}
		return "";
	}

	public static String resolveBranch(String explicitOrNull, String worktreeOrDir) {
		return resolveBranch(explicitOrNull, worktreeOrDir, System.getenv(), currentWorkingDirPath());
	}

	public static String resolveBranchForExplicitWorktree(String explicitBranchOrNull, String explicitWorktree) {
		if (explicitBranchOrNull != null && !explicitBranchOrNull.isBlank()) {
			return explicitBranchOrNull.trim();
		}
		if (explicitWorktree == null || explicitWorktree.isBlank() || isNetworkOrUncPath(explicitWorktree)) {
			return "";
		}
		return detectGitBranchAtPathSpec(explicitWorktree.trim());
	}

	public static String resolveBranch(
		String explicitOrNull, String worktreeOrDir, Map<String, String> env, Path fallbackDir) {
		if (explicitOrNull != null && !explicitOrNull.isBlank()) {
			return explicitOrNull.trim();
		}
		if (env != null) {
			String configured = env.get("TIGERTEAM_BRANCH");
			if (configured != null && !configured.isBlank()) {
				return configured.trim();
			}
		}
		if (worktreeOrDir != null && !worktreeOrDir.isBlank()) {
			if (isNetworkOrUncPath(worktreeOrDir)) {
				return "";
			}
			return detectGitBranchAtPathSpec(worktreeOrDir.trim());
		}
		if (fallbackDir == null || isNetworkOrUncPath(fallbackDir.toString())) {
			return "";
		}
		return detectGitBranchAtPath(fallbackDir);
	}

	private static String detectGitBranchAtPathSpec(String pathSpec) {
		try {
			return detectGitBranchAtPath(Path.of(pathSpec));
		} catch (InvalidPathException ignored) {
			return "";
		}
	}

	private static String detectGitBranchAtPath(Path candidate) {
		if (candidate == null || isNetworkOrUncPath(candidate.toString())) {
			return "";
		}
		Path headFile = findGitHeadFile(candidate);
		if (headFile == null || !Files.isRegularFile(headFile)) {
			return "";
		}
		String firstLine = readFirstNonBlankBoundedLine(headFile, MAX_GIT_CONTROL_LINE_CHARS);
		return parseGitHeadContent(firstLine);
	}

	static boolean isNetworkOrUncPath(String raw) {
		if (raw == null || raw.isBlank()) {
			return false;
		}
		String trimmed = raw.trim();
		return trimmed.startsWith("\\\\") || trimmed.startsWith("//")
				|| trimmed.regionMatches(true, 0, "\\\\?\\UNC\\", 0, 8);
	}

	static Path findEnclosingGitWorktreeRoot(Path startDir) {
		if (startDir == null || isNetworkOrUncPath(startDir.toString())) {
			return null;
		}
		Path cur;
		try {
			cur = startDir.toAbsolutePath().normalize();
		} catch (Exception e) {
			return null;
		}
		if (isNetworkOrUncPath(cur.toString())) {
			return null;
		}
		while (cur != null) {
			Path dotGit = cur.resolve(".git");
			if (Files.isDirectory(dotGit) || Files.isRegularFile(dotGit)) {
				return cur;
			}
			cur = cur.getParent();
		}
		return null;
	}

	static Path findGitHeadFile(Path startDir) {
		Path root = findEnclosingGitWorktreeRoot(startDir);
		if (root == null) {
			return null;
		}
		Path dotGit = root.resolve(".git");
		if (Files.isDirectory(dotGit)) {
			return dotGit.resolve("HEAD");
		}
		if (Files.isRegularFile(dotGit)) {
			String line = readFirstNonBlankBoundedLine(dotGit, MAX_GIT_CONTROL_LINE_CHARS);
			if (line != null && line.regionMatches(true, 0, "gitdir:", 0, "gitdir:".length())) {
				String gitDirSpec = line.substring("gitdir:".length()).trim();
				if (!gitDirSpec.isEmpty() && !isNetworkOrUncPath(gitDirSpec)) {
					try {
						Path gitDirPath = Path.of(gitDirSpec);
						Path resolvedGitDir = gitDirPath.isAbsolute() ? gitDirPath.normalize()
								: root.resolve(gitDirPath).normalize();
						if (!isNetworkOrUncPath(resolvedGitDir.toString())) {
							return resolvedGitDir.resolve("HEAD");
						}
					} catch (InvalidPathException ignored) {
						return null;
					}
				}
			}
		}
		return null;
	}

	private static String readFirstNonBlankBoundedLine(Path file, int maxChars) {
		try (BufferedReader reader = Files.newBufferedReader(file, StandardCharsets.UTF_8)) {
			char[] buf = new char[maxChars];
			StringBuilder sb = new StringBuilder(Math.min(128, maxChars));
			int totalRead = 0;
			int n;
			while (totalRead < maxChars && (n = reader.read(buf, 0, Math.min(buf.length, maxChars - totalRead))) > 0) {
				totalRead += n;
				for (int i = 0; i < n; i++) {
					char c = buf[i];
					if (c == '\n' || c == '\r') {
						String candidate = sb.toString().trim();
						if (!candidate.isEmpty()) {
							return candidate;
						}
						sb.setLength(0);
					} else {
						sb.append(c);
					}
				}
			}
			String trailing = sb.toString().trim();
			return trailing.isEmpty() ? null : trailing;
		} catch (IOException e) {
			return null;
		}
	}

	static String parseGitHeadContent(String headContent) {
		if (headContent == null || headContent.isBlank()) {
			return "";
		}
		int nl = headContent.indexOf('\n');
		String firstLine = (nl >= 0 ? headContent.substring(0, nl) : headContent).trim();
		if (firstLine.isEmpty()) {
			return "";
		}
		if (firstLine.regionMatches(true, 0, "ref:", 0, 4)) {
			String ref = firstLine.substring(4).trim();
			if (ref.startsWith("refs/heads/")) {
				return ref.substring("refs/heads/".length());
			}
			if (ref.startsWith("refs/tags/")) {
				return ref.substring("refs/tags/".length());
			}
			return ref;
		}
		if (isHexCommitHash(firstLine)) {
			return "detached@" + firstLine.substring(0, Math.min(7, firstLine.length())).toLowerCase(Locale.ROOT);
		}
		return "";
	}

	private static boolean isHexCommitHash(String s) {
		if (s.length() < 7 || s.length() > 64) {
			return false;
		}
		for (int i = 0; i < s.length(); i++) {
			char c = s.charAt(i);
			boolean hex = (c >= '0' && c <= '9') || (c >= 'a' && c <= 'f') || (c >= 'A' && c <= 'F');
			if (!hex) {
				return false;
			}
		}
		return true;
	}

	private static boolean hasAnyEnv(Map<String, String> env, String ... keys) {
		for (String k : keys) {
			String v = env.get(k);
			if (v != null && !v.isBlank()) {
				return true;
			}
		}
		return false;
	}
}
