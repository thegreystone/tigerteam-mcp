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

import java.nio.file.InvalidPathException;
import java.nio.file.Path;
import java.util.Locale;
import java.util.Map;
import java.util.Properties;

/**
 * Java sets {@code user.home} to "?" if it cannot look up the user. The default data directory
 * would then be created below the working directory, and the server in it joins the cluster as
 * another node.
 */
final class UserHome {
	static final String MISSING = "Cannot find the home directory of this user. Set HOME (USERPROFILE on Windows) or TIGERTEAM_DATA_DIR to an absolute path";

	private UserHome() {
	}

	/** Puts the home directory of the environment in place of an unusable one, if there is one. */
	static void repair(Properties properties, Map<String, String> env, boolean windows) {
		String fallback = env.get(windows ? "USERPROFILE" : "HOME");
		if (!usable(properties.getProperty("user.home")) && usable(fallback))
			properties.setProperty("user.home", fallback);
	}

	/** False if this data directory is below the home directory, and that is unknown. */
	static boolean canResolve(String dataDir, String home) {
		boolean needed = dataDir == null || dataDir.isBlank() || dataDir.trim().equals("~")
				|| dataDir.trim().startsWith("~/") || dataDir.trim().startsWith("~\\");
		return !needed || usable(home);
	}

	static Path require() {
		String home = System.getProperty("user.home");
		if (!usable(home))
			throw new TigerTeamWatch.Failure(2, MISSING);
		return Path.of(home).normalize();
	}

	static boolean windows() {
		return System.getProperty("os.name", "").toLowerCase(Locale.ROOT).startsWith("windows");
	}

	private static boolean usable(String home) {
		try {
			return home != null && !home.isBlank() && Path.of(home).isAbsolute();
		} catch (InvalidPathException e) {
			return false;
		}
	}
}
