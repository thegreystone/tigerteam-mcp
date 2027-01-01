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

import java.nio.file.Path;
import java.util.HashMap;
import java.util.Map;
import java.util.Properties;

import static org.junit.jupiter.api.Assertions.*;

class UserHomeTest {
	@TempDir
	Path dir;

	private String repaired(String home, Map<String, String> env, boolean windows) {
		Properties properties = new Properties();
		if (home != null)
			properties.setProperty("user.home", home);
		UserHome.repair(properties, env, windows);
		return properties.getProperty("user.home");
	}

	@Test
	void theEnvironmentReplacesOnlyAnUnusableHome() {
		String real = dir.toString(), other = dir.resolve("other").toString();
		for (String bad : new String[] {null, "", " ", "?", "relative/home"}) {
			assertEquals(real, repaired(bad, Map.of("HOME", real, "USERPROFILE", other), false));
			assertEquals(real, repaired(bad, Map.of("HOME", other, "USERPROFILE", real), true));
			for (String useless : new String[] {"", "?", "home"})
				assertEquals(bad, repaired(bad, Map.of("HOME", useless), false));
			assertEquals(bad, repaired(bad, new HashMap<>(), false));
		}
		assertEquals(real, repaired(real, Map.of("HOME", other), false));
	}

	@Test
	void onlyADataDirectoryBelowTheHomeNeedsIt() {
		for (String below : new String[] {null, "", "~", "~/tt", "~\\tt", " ~/tt"}) {
			assertFalse(UserHome.canResolve(below, "?"), below);
			assertTrue(UserHome.canResolve(below, dir.toString()), below);
		}
		assertTrue(UserHome.canResolve(dir.toString(), "?"));
	}

	/** The real entry point in a process of its own, as main ends the VM. */
	@Test
	@DisabledOnOs(OS.WINDOWS)
	void theServerRefusesToStartWithoutAHome() throws Exception {
		var builder = new ProcessBuilder(Path.of(System.getProperty("java.home"), "bin", "java").toString(),
				"-Duser.home=?", "-cp", System.getProperty("java.class.path"), TigerTeamMain.class.getName(),
				"--http-only").directory(dir.toFile()).redirectErrorStream(true);
		builder.environment().put("HOME", "?");
		builder.environment().remove("TIGERTEAM_DATA_DIR");
		Process process = builder.start();
		String output = new String(process.getInputStream().readAllBytes());
		assertEquals(2, process.waitFor(), output);
		assertTrue(output.contains(UserHome.MISSING), output);
		assertEquals(0, dir.toFile().list().length, "nothing is created in the working directory");
	}
}
