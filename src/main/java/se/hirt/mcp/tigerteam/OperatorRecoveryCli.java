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
import java.io.PrintStream;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.sql.Connection;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.function.LongSupplier;

import org.sqlite.JDBC;

import se.hirt.mcp.tigerteam.OperatorKeys.PairedOperatorKey;
import se.hirt.mcp.tigerteam.OperatorTrustAnchor.Ended;
import se.hirt.mcp.tigerteam.OperatorTrustAnchor.Root;
import se.hirt.mcp.tigerteam.OperatorTrustAnchor.State;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.ObjectMapper;

/**
 * The two commands for an operator who lost every passkey (TT-12c §2.3.3, decided in #4969). Both
 * run before Quarkus starts and only open the database and the trust file of the data directory, so
 * no server starts. Each asks the operating system first.
 * <ul>
 * <li>{@code --reset-operator}, on the Hub only (N-5): revokes every active key as
 * {@code os-recovery} and ends the trusted root, so the console can enroll a new one. The Hub then
 * tells every channel.
 * <li>{@code --trust-operator-root=<key id>}, on any machine: trusts that root from now on, for
 * example the one that the Hub enrolled after a reset.
 * </ul>
 */
final class OperatorRecoveryCli {
	static final String RESET = "--reset-operator";
	static final String TRUST = "--trust-operator-root";
	static final int OK = 0, REFUSED = 1, USAGE = 2;
	/**
	 * The keys are revoked but the trust file is not written: running the command again finishes
	 * it.
	 */
	static final int INCOMPLETE = 3;
	/** How far an {@code os-recovery} revocation may be ahead of this machine's clock. */
	static final long MAX_AHEAD_MS = 5 * 60_000L;
	private static final ObjectMapper JSON = new ObjectMapper();

	private OperatorRecoveryCli() {
	}

	/** {@code GET /api/operator/status} of the server at {@code base}. */
	@FunctionalInterface
	interface StatusReader {
		JsonNode read(URI base) throws IOException;
	}

	/** Writes the trust file, under its lock. */
	@FunctionalInterface
	interface TrustWriter {
		void write(Path dataDir, State state);
	}

	record Env(Path dataDir, OperatorOsGate gate, StatusReader status, LongSupplier clock, PrintStream out,
			PrintStream err, TrustWriter trustWriter) {
		Env(Path dataDir, OperatorOsGate gate, StatusReader status, LongSupplier clock, PrintStream out,
				PrintStream err) {
			this(dataDir, gate, status, clock, out, err, OperatorTrustAnchor::write);
		}
	}

	/** Whether {@code args} ask for one of the two commands. */
	static boolean handles(String[] args) {
		for (String a : args)
			if (RESET.equals(a) || TRUST.equals(a) || a.startsWith(TRUST + "="))
				return true;
		return false;
	}

	/** For {@code main}: the real data directory, OS prompt, server and clock. */
	static int run(String[] args, Map<String, String> environment, PrintStream out, PrintStream err) {
		var env = new Env(dataDir(args, environment), OperatorOsGate.system(),
				base -> readStatus(base, environment.get("TIGERTEAM_OPERATOR_TOKEN")), System::currentTimeMillis, out,
				err);
		return run(args, env);
	}

	static int run(String[] args, Env env) {
		boolean reset = false;
		String trust = null;
		for (String a : args) {
			if (RESET.equals(a))
				reset = true;
			else if (a.startsWith(TRUST + "="))
				trust = a.substring(TRUST.length() + 1).trim();
			else if (TRUST.equals(a))
				trust = "";
			else if (!a.startsWith("--data-dir=")) {
				env.err().println("Unknown option " + a + ". Usage: " + RESET + " [--data-dir=DIR], or " + TRUST
						+ "=<64 hex digits> [--data-dir=DIR]");
				return USAGE;
			}
		}
		if (reset == (trust != null)) {
			env.err().println("Give either " + RESET + " or " + TRUST + "=<key id>.");
			return USAGE;
		}
		try {
			return reset ? reset(env) : trust(env, trust);
		} catch (RuntimeException | SQLException e) {
			env.err().println("Nothing was changed: " + e.getMessage());
			return REFUSED;
		}
	}

	static Path dataDir(String[] args, Map<String, String> environment) {
		String dir = environment.get("TIGERTEAM_DATA_DIR");
		for (String a : args)
			if (a.startsWith("--data-dir="))
				dir = a.substring("--data-dir=".length());
		return TigerTeamStore.resolveDataDirPath(dir);
	}

	// ── --reset-operator ────────────────────────────────────────────────

	private static int reset(Env env) throws SQLException {
		Path dir = env.dataDir();
		Meta meta = meta(dir);
		URI base = localServer(dir);
		if (!isHub(env, base, meta))
			return REFUSED;
		State trust = OperatorTrustAnchor.read(dir);
		if (trust.current() == null && trust.pending() == null && activeKeys(dir) == 0) {
			env.out().println(
					"No Creator key is enrolled here, so there is nothing to reset. Open " + base + " to enroll one.");
			return OK;
		}
		var answer = env.gate().verify(OperatorOsGate.Purpose.RESET_CLI, null);
		if (!answer.verified()) {
			env.err().println("Nothing was changed: " + answer.message());
			return REFUSED;
		}
		// The prompt can take minutes. In that time this machine may have stopped being the Hub.
		if (!isHub(env, base, meta))
			return REFUSED;
		Ended ended;
		int revoked;
		long endedMs = env.clock().getAsLong();
		try (var held = OperatorTrustAnchor.lock(dir)) {
			State before = OperatorTrustAnchor.read(dir);
			List<PairedOperatorKey> rows;
			try (Connection c = open(dir)) {
				requireReadable(c);
				rows = OperatorKeys.all(c);
				revoked = 0;
				for (PairedOperatorKey k : rows)
					if (k.active() && OperatorKeys.revoke(c, k.keyId(), endedMs, OperatorKeys.OS_RECOVERY, "", ""))
						revoked++;
				// #4964: also without channels, so that Spokes fetch the rows.
				TigerTeamStore.bumpState(c);
				c.commit();
			}
			ended = endOf(before, rows, endedMs, true);
			State after = new State(before.clusterId().isEmpty() ? meta.clusterId() : before.clusterId(), null, null,
					before.previous());
			if (ended != null)
				after = after.ended(ended);
			try {
				env.trustWriter().write(dir, after);
			} catch (RuntimeException e) {
				// T-106: the revocations are committed by now, so "Nothing was changed" would be false.
				env.err().println("The keys are revoked (" + revoked + " now), but the trust file could not be "
						+ "written: " + e.getMessage() + ". Run " + RESET + " again to finish the reset.");
				return INCOMPLETE;
			}
		}
		env.out().println(
				"The Creator key is reset. " + revoked + (revoked == 1 ? " key was" : " keys were") + " revoked.");
		env.out().println("Open " + base + " and enroll a new passkey. Then run " + TRUST
				+ "=<its key id> on every other machine of the cluster.");
		try {
			// So the Hub tells the channels now, not on the next status read.
			env.status().read(base);
		} catch (IOException e) {
			env.err().println("The Hub did not answer afterwards. It tells the channels the next time it shows "
					+ "the operator status.");
		}
		return OK;
	}

	/**
	 * The end of the trusted root, by the generation of its stored row (V-2) if there is one. On
	 * the Hub ({@code finishingReset}), an earlier {@code --reset-operator} that revoked that row
	 * but did not write the trust file (T-106) ended the root then: the Hub announces a reset only
	 * for the time its row carries. {@code --trust-operator-root} keeps its own end, no earlier
	 * than now.
	 */
	private static Ended endOf(State before, List<PairedOperatorKey> rows, long endedMs, boolean finishingReset) {
		Root cur = before.current();
		if (cur == null)
			return null;
		long generation = cur.rootGeneration();
		long ended = endedMs;
		for (PairedOperatorKey k : rows)
			if (k.keyId().equals(cur.rootKeyId())) {
				generation = k.rootGeneration();
				if (finishingReset && OperatorKeys.OS_RECOVERY.equals(k.revokedByKeyId()) && k.revokedMs() != null)
					ended = k.revokedMs();
			}
		return new Ended(cur.rootKeyId(), generation, ended, OperatorTrustAnchor.OS_RECOVERY);
	}

	/** N-5: only the Hub of this data directory resets. */
	private static boolean isHub(Env env, URI base, Meta meta) {
		JsonNode s;
		try {
			s = env.status().read(base);
		} catch (IOException e) {
			env.err()
					.println("No TigerTeam server answers at " + base + " (" + e.getMessage() + "). Start the Hub "
							+ "of this machine, for example with tigerteam-mcp-server --daemon, and run " + RESET
							+ " again. Nothing was changed.");
			return false;
		}
		if (!meta.storageInstanceId().equals(s.path("storageInstanceId").asString(""))) {
			env.err().println("The server at " + base + " uses another data directory than " + env.dataDir()
					+ ". Pass the data directory of the Hub with --data-dir. Nothing was changed.");
			return false;
		}
		if (!s.path("hub").asBoolean(false)) {
			String hub = s.path("activeHubNodeId").asString("");
			String url = s.path("activeHubUrl").asString("");
			env.err()
					.println("This machine is not the Hub" + (hub.isEmpty() ? "" : "; the Hub is " + hub)
							+ (url.isEmpty() ? "" : " (" + url + ")") + ". Run " + RESET + " there, then " + TRUST
							+ "=<new key id> here. Nothing was changed.");
			return false;
		}
		return true;
	}

	/** {@code hub.json} names the local Hub; without it, the default port. */
	static URI localServer(Path dir) {
		try {
			JsonNode lease = JSON.readTree(Files.readString(dir.resolve("hub.json"), StandardCharsets.UTF_8));
			String url = lease.path("url").asString("");
			URI uri = URI.create(url);
			if ("http".equals(uri.getScheme()) && uri.getPort() > 0 && ("127.0.0.1".equals(uri.getHost())
					|| "localhost".equals(uri.getHost()) || "[::1]".equals(uri.getHost())))
				return URI.create("http://127.0.0.1:" + uri.getPort());
		} catch (IOException | RuntimeException e) {
			// No Hub lease here: try the default port.
		}
		return URI.create("http://127.0.0.1:" + TigerTeamMain.DEFAULT_HTTP_PORT);
	}

	static JsonNode readStatus(URI base, String operatorToken) throws IOException {
		HttpClient client = HttpClient.newBuilder().connectTimeout(Duration.ofSeconds(3)).build();
		var request = HttpRequest.newBuilder(base.resolve(OperatorRoutes.STATUS)).timeout(Duration.ofSeconds(10)).GET();
		if (operatorToken != null && !operatorToken.isBlank())
			request.header("X-TigerTeam-Operator-Token", operatorToken.trim());
		HttpResponse<String> response;
		try {
			response = client.send(request.build(), HttpResponse.BodyHandlers.ofString());
		} catch (InterruptedException e) {
			Thread.currentThread().interrupt();
			throw new IOException("interrupted", e);
		}
		if (response.statusCode() == 401 || response.statusCode() == 403)
			throw new IOException("it refused the request with " + response.statusCode()
					+ "; set TIGERTEAM_OPERATOR_TOKEN if the console has a password");
		if (response.statusCode() != 200)
			throw new IOException("it answered " + response.statusCode());
		try {
			return JSON.readTree(response.body());
		} catch (RuntimeException e) {
			throw new IOException("its answer is not JSON", e);
		}
	}

	// ── --trust-operator-root ───────────────────────────────────────────

	private static int trust(Env env, String keyId) throws SQLException {
		if (!OperatorProofs.isKeyId(keyId)) {
			env.err().println(TRUST + " needs the key ID of the root: 64 lowercase hex digits.");
			return USAGE;
		}
		Path dir = env.dataDir();
		Meta meta = meta(dir);
		String fingerprint = OperatorEnrollment.fingerprint16(keyId);
		var answer = env.gate().verify(OperatorOsGate.Purpose.TRUST_CLI, fingerprint);
		if (!answer.verified()) {
			env.err().println("Nothing was changed: " + answer.message());
			return REFUSED;
		}
		try (var held = OperatorTrustAnchor.lock(dir)) {
			State before;
			try {
				before = OperatorTrustAnchor.read(dir);
			} catch (IllegalStateException e) {
				// The one way out of a damaged file (see OperatorTrustAnchor.read): its history is lost.
				env.err().println(e.getMessage() + " It is replaced.");
				before = State.EMPTY;
			}
			long now = env.clock().getAsLong();
			List<PairedOperatorKey> rows;
			try (Connection c = open(dir)) {
				requireReadable(c);
				rows = OperatorKeys.all(c);
				long newest = 0;
				for (PairedOperatorKey k : rows)
					if (OperatorKeys.OS_RECOVERY.equals(k.revokedByKeyId()) && k.revokedMs() != null)
						newest = Math.max(newest, k.revokedMs());
				// The old root ends no earlier than the recovery that this machine already has, so those
				// revocations count here (OperatorKeyChain). A recovery from the future means a wrong clock.
				if (newest > now + MAX_AHEAD_MS) {
					c.rollback();
					env.err()
							.println("A key was revoked by a recovery at " + Instant.ofEpochMilli(newest)
									+ ", more than 5 minutes after this machine's clock (" + Instant.ofEpochMilli(now)
									+ "). Check the clocks of this machine and the Hub. Nothing was changed.");
					return REFUSED;
				}
				now = Math.max(now, newest);
				// R-5: a 0.7.0 binary must no longer open this data directory.
				TigerTeamStore.requireReaderSchemaInTx(c, TigerTeamStore.OPERATOR_READER_SCHEMA_VERSION);
				c.commit();
			}
			if (before.current() != null && before.current().rootKeyId().equals(keyId) && before.pending() == null) {
				env.out().println("Creator key " + fingerprint + " is already trusted here.");
				return OK;
			}
			State after = new State(before.clusterId().isEmpty() ? meta.clusterId() : before.clusterId(), null, null,
					before.previous());
			if (before.current() != null) {
				Ended ended = endOf(before, rows, now, false);
				after = after.ended(ended);
			}
			long generation = 0;
			for (PairedOperatorKey k : rows)
				if (k.keyId().equals(keyId))
					generation = k.rootGeneration();
			after = after.withCurrent(
					new Root(keyId, generation, Instant.ofEpochMilli(now).toString(), OperatorTrustAnchor.OS_RECOVERY));
			OperatorTrustAnchor.write(dir, after);
		}
		env.out().println("This machine now trusts Creator key " + fingerprint + " (" + keyId + ").");
		return OK;
	}

	// ── The database ────────────────────────────────────────────────────

	record Meta(String clusterId, String storageInstanceId) {
	}

	private static Meta meta(Path dir) throws SQLException {
		try (Connection c = open(dir)) {
			requireReadable(c);
			try (Statement st = c.createStatement();
					ResultSet rs = st
							.executeQuery("SELECT cluster_id, storage_instance_id FROM cluster_meta WHERE id=1")) {
				if (!rs.next())
					throw new IllegalStateException("The database in " + dir + " has no cluster yet");
				var m = new Meta(rs.getString(1), rs.getString(2));
				c.commit();
				return m;
			}
		}
	}

	private static long activeKeys(Path dir) throws SQLException {
		try (Connection c = open(dir)) {
			long n = OperatorKeys.all(c).stream().filter(PairedOperatorKey::active).count();
			c.commit();
			return n;
		}
	}

	/** As the server opens it, in one write transaction. */
	private static Connection open(Path dir) throws SQLException {
		Path db = dir.resolve("tigerteam.db");
		if (!Files.isRegularFile(db))
			throw new IllegalStateException(
					"There is no TigerTeam database in " + dir + ". Pass the data directory with --data-dir");
		var properties = new Properties();
		properties.setProperty("transaction_mode", "IMMEDIATE");
		Connection c = JDBC.createConnection("jdbc:sqlite:" + db, properties);
		try (Statement st = c.createStatement()) {
			st.execute("PRAGMA busy_timeout = 8000");
			st.execute("PRAGMA foreign_keys = ON");
			c.setAutoCommit(false);
		} catch (SQLException e) {
			c.close();
			throw e;
		}
		return c;
	}

	/** A database that this binary cannot read, or that has no key table yet, stays as it is. */
	private static void requireReadable(Connection c) throws SQLException {
		try (Statement st = c.createStatement();
				ResultSet rs = st.executeQuery("SELECT min_reader_schema_version FROM cluster_meta WHERE id=1")) {
			if (rs.next() && rs.getInt(1) > TigerTeamModel.SQLITE_SCHEMA_VERSION)
				throw new IllegalStateException("This database needs a newer TigerTeam (schema " + rs.getInt(1) + ")");
		}
		try (Statement st = c.createStatement();
				ResultSet rs = st.executeQuery(
						"SELECT 1 FROM sqlite_master WHERE type='table' AND name='paired_operator_keys'")) {
			if (!rs.next())
				throw new IllegalStateException(
						"This database has no operator keys yet. Start this version of " + "TigerTeam once");
		}
	}
}
