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

import se.hirt.mcp.tigerteam.TigerTeamWatch.Failure;
import se.hirt.mcp.tigerteam.TigerTeamWatch.Progress;
import tools.jackson.core.JacksonException;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.node.ArrayNode;
import tools.jackson.databind.node.ObjectNode;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.channels.FileChannel;
import java.nio.channels.FileLock;
import java.nio.channels.OverlappingFileLockException;
import java.nio.file.AccessDeniedException;
import java.nio.file.FileAlreadyExistsException;
import java.nio.file.Files;
import java.nio.file.LinkOption;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.nio.file.StandardOpenOption;
import java.nio.file.attribute.AclEntry;
import java.nio.file.attribute.AclEntryFlag;
import java.nio.file.attribute.AclEntryPermission;
import java.nio.file.attribute.AclEntryType;
import java.nio.file.attribute.AclFileAttributeView;
import java.nio.file.attribute.PosixFileAttributeView;
import java.nio.file.attribute.PosixFilePermission;
import java.nio.file.attribute.PosixFilePermissions;
import java.nio.file.attribute.UserPrincipal;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Collections;
import java.util.EnumSet;
import java.util.List;
import java.util.Locale;
import java.util.Set;
import java.util.concurrent.TimeUnit;
import java.util.function.Consumer;

import static se.hirt.mcp.tigerteam.WatchMcpClient.JSON;

/**
 * The private state file of one Codex adapter: the cursor, the batches that wait for a turn, and
 * the delivery that is under way. Every change is written in full to a new file that then replaces
 * the old one, so a crash leaves either the old state or the new one. It holds event headers only,
 * never message bodies or credentials.
 */
final class CodexDeliveryState implements AutoCloseable {
	/** Phases of a delivery. Only an operator's decision ends PAUSED. */
	static final String DISPATCHING = "dispatching", ACCEPTED = "accepted", PAUSED = "paused";
	static final int MAX_HEADERS = 256;
	private static final int MAX_HEADERS_PER_TURN = 32, MAX_AUDIT = 100, MAX_BYTES = 4 * 1024 * 1024;
	private static final Set<PosixFilePermission> OWNER_ONLY = Set.of(PosixFilePermission.OWNER_READ,
			PosixFilePermission.OWNER_WRITE);
	private static final Set<String> SYSTEM = Set.of("NT AUTHORITY\\SYSTEM", "BUILTIN\\ADMINISTRATORS");
	private static final Set<AclEntryPermission> CHANGES = EnumSet.of(AclEntryPermission.WRITE_DATA,
			AclEntryPermission.APPEND_DATA, AclEntryPermission.DELETE, AclEntryPermission.DELETE_CHILD,
			AclEntryPermission.WRITE_ACL, AclEntryPermission.WRITE_OWNER);

	/** What the state belongs to. A later start with other values is refused. */
	record Binding(String clusterId, String channel, String agentId, String eventTypes, String workspace) {
	}

	private final Path file;
	private final FileChannel lockFile;
	private ObjectNode doc;

	private CodexDeliveryState(Path file, FileChannel lockFile) {
		this.file = file;
		this.lockFile = lockFile;
	}

	/** Locks the state for this process and reads it, if it exists. */
	static CodexDeliveryState open(Path file) {
		FileChannel lock = null;
		try {
			Path dir = file.getParent();
			if (!file.isAbsolute() || dir == null || !file.equals(file.normalize()))
				throw new Failure(2, "--state needs an absolute path without . or ..");
			privateDirectory(dir);
			lock = lock(file.resolveSibling(file.getFileName() + ".lock"));
			if (lock == null)
				throw new Failure(7, "Another adapter uses this state file");
			CodexDeliveryState state = new CodexDeliveryState(file, lock);
			if (Files.exists(file, LinkOption.NOFOLLOW_LINKS))
				state.doc = read(file);
			return state;
		} catch (IOException ex) {
			release(lock);
			throw new Failure(7, "Cannot open the state file or its directory");
		} catch (RuntimeException ex) {
			release(lock);
			throw ex;
		}
	}

	/** Creates the directory for its owner only. One that others can write to is refused. */
	static void privateDirectory(Path dir) throws IOException {
		if (!Files.exists(dir)) {
			Files.createDirectories(dir);
			if (posix(dir))
				Files.setPosixFilePermissions(dir, PosixFilePermissions.fromString("rwx------"));
			else
				ownerOnlyAcl(dir);
		}
		if (!Files.isDirectory(dir))
			throw new Failure(7, "The state directory is not a directory");
		if (posix(dir)) {
			Set<PosixFilePermission> perms = Files.getPosixFilePermissions(dir);
			if (perms.contains(PosixFilePermission.GROUP_WRITE) || perms.contains(PosixFilePermission.OTHERS_WRITE))
				throw new Failure(7, "Other users can write to the state directory");
		} else if (othersMay(acl(dir), Files.getOwner(dir), true)) {
			throw new Failure(7, "Other users can write to the state directory");
		}
	}

	/** Returns null if another process, or another adapter in this one, has the lock. */
	static FileChannel lock(Path path) throws IOException {
		if (Files.isSymbolicLink(path))
			throw new Failure(7, "A lock file must not be a symbolic link");
		try {
			createPrivate(path);
		} catch (FileAlreadyExistsException ignored) {
			// Lock files stay. Deleting one could let two processes lock different files.
		}
		FileChannel channel = FileChannel.open(path, StandardOpenOption.WRITE, LinkOption.NOFOLLOW_LINKS);
		try {
			FileLock lock = channel.tryLock();
			if (lock != null)
				return channel;
		} catch (OverlappingFileLockException ignored) {
		} catch (IOException ex) {
			release(channel);
			throw ex;
		}
		release(channel);
		return null;
	}

	static void release(FileChannel lock) {
		if (lock != null)
			try {
				lock.close();
			} catch (IOException ignored) {
			}
	}

	private static boolean posix(Path path) {
		return Files.getFileAttributeView(path, PosixFileAttributeView.class) != null;
	}

	private static List<AclEntry> acl(Path path) throws IOException {
		AclFileAttributeView view = Files.getFileAttributeView(path, AclFileAttributeView.class,
				LinkOption.NOFOLLOW_LINKS);
		if (view == null)
			throw new IOException("No access control on this file system");
		return view.getAcl();
	}

	/**
	 * Tells whether an access list lets someone else in: any access to a file, or changes in a
	 * directory. The system and its administrators do not count, as root does not count elsewhere.
	 * Under other names, in a translated Windows, they do.
	 */
	static boolean othersMay(List<AclEntry> acl, UserPrincipal owner, boolean directory) {
		for (AclEntry entry : acl) {
			if (entry.type() != AclEntryType.ALLOW || entry.principal().equals(owner)
					|| SYSTEM.contains(entry.principal().getName().toUpperCase(Locale.ROOT)))
				continue;
			// Applies to later files only. The files made here get their own list.
			if (directory && (entry.flags().contains(AclEntryFlag.INHERIT_ONLY)
					|| Collections.disjoint(entry.permissions(), CHANGES)))
				continue;
			return true;
		}
		return false;
	}

	/** A new file with a name of its own. Existing files are never opened or deleted for this. */
	private static Path scratch(Path file) throws IOException {
		String prefix = "." + file.getFileName() + ".";
		if (posix(file.getParent()))
			return Files.createTempFile(file.getParent(), prefix, ".tmp",
					PosixFilePermissions.asFileAttribute(OWNER_ONLY));
		Path path = Files.createTempFile(file.getParent(), prefix, ".tmp");
		try {
			ownerOnlyAcl(path);
			return path;
		} catch (IOException ex) {
			Files.deleteIfExists(path);
			throw ex;
		}
	}

	private static void createPrivate(Path path) throws IOException {
		if (posix(path.getParent())) {
			Files.createFile(path, PosixFilePermissions.asFileAttribute(OWNER_ONLY));
		} else {
			Files.createFile(path);
			ownerOnlyAcl(path);
		}
	}

	private static void ownerOnlyAcl(Path path) throws IOException {
		AclFileAttributeView view = Files.getFileAttributeView(path, AclFileAttributeView.class);
		if (view == null)
			throw new IOException("No access control on this file system");
		view.setAcl(List.of(AclEntry.newBuilder().setType(AclEntryType.ALLOW).setPrincipal(view.getOwner())
				.setPermissions(EnumSet.allOf(AclEntryPermission.class)).build()));
	}

	private static ObjectNode read(Path file) throws IOException {
		if (!Files.isRegularFile(file, LinkOption.NOFOLLOW_LINKS) || Files.size(file) > MAX_BYTES)
			throw new Failure(7, "The state file is not a regular file of the expected size");
		// A file that this process creates has the owner that the state must have.
		Path probe = scratch(file);
		UserPrincipal me;
		try {
			me = Files.getOwner(probe);
		} finally {
			Files.delete(probe);
		}
		if (!me.equals(Files.getOwner(file, LinkOption.NOFOLLOW_LINKS)))
			throw new Failure(7, "The state file belongs to another user");
		// Only looked at. This can be some other file, named by mistake.
		if (posix(file) ? !OWNER_ONLY.containsAll(Files.getPosixFilePermissions(file))
				: othersMay(acl(file), me, false))
			throw new Failure(7, "Other users can open the state file");
		try {
			JsonNode node = JSON.readTree(Files.readAllBytes(file));
			if (node instanceof ObjectNode object && valid(object))
				return object;
		} catch (JacksonException ignored) {
			// The content is never repeated in a message.
		}
		throw new Failure(7, "The state file is damaged. It was not changed");
	}

	private static boolean valid(ObjectNode doc) {
		if (doc.path("v").asInt(0) != 1 || !text(doc.path("binding"), "clusterId", "channel", "agentId", "workspace")
				|| !doc.path("binding").path("eventTypes").isString() || !text(doc.path("thread"), "id")
				|| !doc.path("thread").path("created").isBoolean() || !doc.path("thread").path("used").isBoolean()
				|| !sequence(doc.path("scannedSeq")) || !sequence(doc.path("emittedThrough"))
				|| !(doc.path("historyResets").isNull() || sequence(doc.path("historyResets")))
				|| !(doc.path("storageInstanceId").isNull() || text(doc, "storageInstanceId"))
				|| !doc.path("reset").isBoolean() || !doc.path("resetTruncated").isBoolean()
				|| !doc.path("pending").isArray() || !doc.path("audit").isArray() || !doc.path("pinned").isInt()
				|| doc.path("pinned").asInt() < 0 || doc.path("pinned").asInt() > doc.path("pending").size())
			return false;
		String cluster = doc.path("binding").path("clusterId").asString();
		String channel = doc.path("binding").path("channel").asString();
		for (JsonNode batch : doc.path("pending")) {
			if (!cluster.equals(batch.path("clusterId").asString("")) || !sequence(batch.path("afterSeq"))
					|| !channel.equals(batch.path("channel").asString("")) || !sequence(batch.path("lastSeq"))
					|| !batch.path("events").isArray() || batch.path("events").isEmpty())
				return false;
			for (JsonNode event : batch.path("events"))
				if (!sequence(event.path("seq")) || !text(event, "type"))
					return false;
		}
		JsonNode flight = doc.path("inFlight");
		if (flight.isNull())
			return true;
		return text(flight, "deliveryId", "phase") && flight.path("batches").isInt()
				&& flight.path("batches").asInt() > 0 && flight.path("batches").asInt() <= doc.path("pending").size()
				&& Set.of(DISPATCHING, ACCEPTED, PAUSED).contains(flight.path("phase").asString())
				&& (flight.path("turnId").isNull() || text(flight, "turnId"));
	}

	private static boolean text(JsonNode node, String ... fields) {
		for (String field : fields)
			if (!node.path(field).isString() || node.path(field).asString().isBlank())
				return false;
		return true;
	}

	private static boolean sequence(JsonNode node) {
		if (!node.isString() || !node.asString().matches("[0-9]{1,19}"))
			return false;
		try {
			return Long.parseLong(node.asString()) >= 0;
		} catch (NumberFormatException ex) {
			return false;
		}
	}

	synchronized boolean exists() {
		return doc != null;
	}

	synchronized void create(Binding binding, String threadId, boolean created, Progress from) {
		if (doc != null)
			throw new Failure(2, "The state file exists. Use --resume");
		ObjectNode next = JSON.createObjectNode().put("v", 1);
		next.putObject("binding").put("clusterId", binding.clusterId()).put("channel", binding.channel())
				.put("agentId", binding.agentId()).put("eventTypes", binding.eventTypes()).put("relevantToMeOnly", true)
				.put("ignoreSelf", true).put("workspace", binding.workspace());
		next.putObject("thread").put("id", threadId).put("created", created).put("used", false);
		progress(next, from);
		next.putArray("pending");
		next.put("pinned", 0);
		next.putNull("inFlight");
		next.putArray("audit");
		write(next);
	}

	synchronized Binding binding() {
		JsonNode b = doc.path("binding");
		return new Binding(b.path("clusterId").asString(), b.path("channel").asString(), b.path("agentId").asString(),
				b.path("eventTypes").asString(), b.path("workspace").asString());
	}

	synchronized String threadId() {
		return doc.path("thread").path("id").asString();
	}

	/** True if this adapter created the thread and Codex has not accepted a turn on it yet. */
	synchronized boolean threadNeverUsed() {
		return doc.path("thread").path("created").asBoolean() && !doc.path("thread").path("used").asBoolean();
	}

	/**
	 * Codex does not store a thread before its first turn. Such a thread is gone after a restart.
	 */
	synchronized void replaceUnusedThread(String threadId) {
		if (!threadNeverUsed() || !doc.path("inFlight").isNull())
			throw new IllegalStateException();
		change(next -> ((ObjectNode) next.path("thread")).put("id", threadId));
	}

	synchronized Progress progress() {
		return new Progress(number(doc, "scannedSeq"), number(doc, "emittedThrough"),
				doc.path("historyResets").isNull() ? null : number(doc, "historyResets"),
				doc.path("storageInstanceId").isNull() ? null : doc.path("storageInstanceId").asString(),
				doc.path("reset").asBoolean(), doc.path("resetTruncated").asBoolean());
	}

	private static void progress(ObjectNode target, Progress p) {
		target.put("scannedSeq", Long.toString(p.scanned())).put("emittedThrough", Long.toString(p.emittedThrough()));
		if (p.resets() == null)
			target.putNull("historyResets");
		else
			target.put("historyResets", Long.toString(p.resets()));
		target.put("storageInstanceId", p.storage());
		target.put("reset", p.reset()).put("resetTruncated", p.resetTruncated());
	}

	private static long number(JsonNode node, String field) {
		return Long.parseLong(node.path(field).asString());
	}

	/**
	 * Saves a page: its matching events and the new cursor together. The batch is null for a page
	 * without matches. Returns false, and changes nothing, if the queue has no room for it.
	 */
	synchronized boolean commit(Progress now, ObjectNode batch) {
		Progress saved = progress();
		boolean replaced = now.reset() || (batch != null && batch.path("historyReset").asBoolean(false));
		// Sequence numbers only go back when another history replaced events.
		if (!replaced && now.scanned() < saved.scanned())
			return true;
		ObjectNode fresh = batch == null ? null : batch.deepCopy();
		if (fresh != null && !replaced) {
			ArrayNode events = (ArrayNode) fresh.path("events");
			for (int i = events.size() - 1; i >= 0; i--)
				if (number(events.get(i), "seq") <= saved.scanned())
					events.remove(i);
			if (events.isEmpty())
				fresh = null;
		}
		if (fresh == null && now.equals(saved))
			return true;
		if (fresh != null && headers() + fresh.path("events").size() > MAX_HEADERS)
			return false;
		ObjectNode add = fresh;
		change(next -> {
			progress(next, now);
			if (add != null)
				((ArrayNode) next.path("pending")).add(add);
		});
		return true;
	}

	private int headers() {
		int n = 0;
		for (JsonNode batch : doc.path("pending"))
			n += batch.path("events").size();
		return n;
	}

	/** Waits until a full page fits, but not longer than the given time. */
	synchronized void awaitRoom(int page, long millis) throws InterruptedException {
		long end = System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(millis);
		while (headers() + page > MAX_HEADERS) {
			long left = TimeUnit.NANOSECONDS.toMillis(end - System.nanoTime());
			if (left <= 0)
				return;
			wait(left);
		}
	}

	synchronized boolean hasPending() {
		return !doc.path("pending").isEmpty();
	}

	synchronized JsonNode inFlight() {
		return doc.path("inFlight");
	}

	/** The event numbers of the delivery under way, for messages to the operator. */
	synchronized String inFlightEvents() {
		return String.join(",", sequences(doc));
	}

	private static List<String> sequences(JsonNode doc) {
		List<String> seqs = new ArrayList<>();
		for (int i = 0; i < doc.path("inFlight").path("batches").asInt(0); i++)
			for (JsonNode event : doc.path("pending").path(i).path("events"))
				seqs.add(event.path("seq").asString());
		return seqs;
	}

	/**
	 * Records a delivery before anything is sent, and returns the tool output for it. Waiting
	 * batches become one output, up to a limit. A batch from another history or database starts its
	 * own. Batches that were sent before go again as the same group, without later ones.
	 */
	synchronized String begin(String deliveryId) {
		if (!doc.path("inFlight").isNull() || !hasPending())
			throw new IllegalStateException();
		JsonNode pending = doc.path("pending"), first = pending.get(0);
		ObjectNode output = JSON.createObjectNode().put("deliveryId", deliveryId);
		output.setAll((ObjectNode) first.deepCopy());
		ArrayNode events = (ArrayNode) output.path("events");
		int pinned = doc.path("pinned").asInt(), batches = 1;
		for (; batches < (pinned > 0 ? pinned : pending.size()); batches++) {
			JsonNode more = pending.get(batches);
			if (pinned == 0 && (!more.path("historyResets").equals(first.path("historyResets"))
					|| !more.path("storageInstanceId").equals(first.path("storageInstanceId"))
					|| events.size() + more.path("events").size() > MAX_HEADERS_PER_TURN))
				break;
			for (JsonNode event : more.path("events"))
				events.add(event.deepCopy());
			output.set("lastSeq", more.path("lastSeq"));
		}
		int count = batches;
		change(next -> next.put("pinned", 0).putObject("inFlight").put("deliveryId", deliveryId)
				.put("phase", DISPATCHING).put("batches", count).putNull("turnId"));
		return JSON.writeValueAsString(output);
	}

	synchronized void accepted(String turnId) {
		change(next -> {
			((ObjectNode) next.path("inFlight")).put("phase", ACCEPTED).put("turnId", turnId);
			((ObjectNode) next.path("thread")).put("used", true);
		});
	}

	/** The turn is over and had the output. Later arrivals stay. */
	synchronized void delivered() {
		change(next -> {
			removeInFlight(next);
			((ObjectNode) next.path("thread")).put("used", true);
		});
		notifyAll();
	}

	/** Codex refused the request itself, so nothing was delivered. The batches wait again. */
	synchronized void refused() {
		change(CodexDeliveryState::requeue);
	}

	private static void requeue(ObjectNode next) {
		next.put("pinned", next.path("inFlight").path("batches").asInt()).putNull("inFlight");
	}

	synchronized void pause() {
		change(next -> ((ObjectNode) next.path("inFlight")).put("phase", PAUSED));
	}

	/** Carries out the operator's decision about a paused delivery. */
	synchronized void reconcile(String deliveryId, boolean retry) {
		JsonNode flight = doc.path("inFlight");
		if (!PAUSED.equals(flight.path("phase").asString(""))
				|| !deliveryId.equals(flight.path("deliveryId").asString("")))
			throw new Failure(6, "No paused delivery with this ID. Nothing was changed");
		change(next -> {
			ObjectNode entry = audit(next, retry ? "retry" : "drop").put("deliveryId", deliveryId);
			entry.set("turnId", next.path("inFlight").path("turnId"));
			ArrayNode seqs = entry.putArray("events");
			sequences(next).forEach(seqs::add);
			if (retry)
				requeue(next);
			else
				removeInFlight(next);
		});
	}

	/**
	 * Continues from a position that the operator chose, maybe in another database. Waiting batches
	 * stay as they are.
	 */
	synchronized void rebase(Progress to) {
		if (!doc.path("inFlight").isNull())
			throw new IllegalStateException();
		change(next -> {
			ObjectNode entry = audit(next, "rebase");
			for (String field : List.of("scannedSeq", "historyResets", "storageInstanceId"))
				entry.set(field, next.path(field));
			progress(next, to);
			ObjectNode target = entry.putObject("to");
			for (String field : List.of("scannedSeq", "historyResets", "storageInstanceId"))
				target.set(field, next.path(field));
		});
	}

	private static ObjectNode audit(ObjectNode next, String decision) {
		ArrayNode audit = (ArrayNode) next.path("audit");
		while (audit.size() >= MAX_AUDIT)
			audit.remove(0);
		return audit.addObject().put("decision", decision).put("at", Instant.now().toString());
	}

	private static void removeInFlight(ObjectNode next) {
		for (int i = next.path("inFlight").path("batches").asInt(); i > 0; i--)
			((ArrayNode) next.path("pending")).remove(0);
		next.putNull("inFlight");
	}

	private void change(Consumer<ObjectNode> edit) {
		ObjectNode next = doc.deepCopy();
		edit.accept(next);
		write(next);
	}

	/** Memory follows the file: if the write fails, both keep the previous state. */
	private void write(ObjectNode next) {
		Path tmp = null;
		try {
			tmp = scratch(file);
			try (FileChannel out = FileChannel.open(tmp, StandardOpenOption.WRITE)) {
				ByteBuffer bytes = ByteBuffer.wrap(JSON.writeValueAsBytes(next));
				while (bytes.hasRemaining())
					out.write(bytes);
				out.force(true);
			}
			replace(tmp);
			doc = next;
		} catch (IOException ex) {
			try {
				if (tmp != null)
					Files.deleteIfExists(tmp);
			} catch (IOException ignored) {
			}
			throw new Failure(7, "Cannot save the state. The previous state is kept");
		}
		try (FileChannel dir = FileChannel.open(file.getParent(), StandardOpenOption.READ)) {
			dir.force(true);
		} catch (IOException ignored) {
			// Windows cannot open a directory like this.
		}
	}

	private void replace(Path tmp) throws IOException {
		for (int attempt = 0;; attempt++) {
			try {
				Files.move(tmp, file, StandardCopyOption.ATOMIC_MOVE, StandardCopyOption.REPLACE_EXISTING);
				return;
			} catch (AccessDeniedException ex) {
				// On Windows a scanner that has the file open blocks the move for a moment.
				if (attempt >= 20)
					throw ex;
				try {
					Thread.sleep(25);
				} catch (InterruptedException interrupted) {
					Thread.currentThread().interrupt();
					throw ex;
				}
			}
		}
	}

	@Override
	public void close() {
		release(lockFile);
	}
}
