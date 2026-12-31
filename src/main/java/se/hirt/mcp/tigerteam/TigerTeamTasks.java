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

import com.fasterxml.jackson.annotation.JsonInclude;
import io.quarkus.runtime.annotations.RegisterForReflection;
import se.hirt.mcp.tigerteam.TigerTeamModel.AgentPresence;
import se.hirt.mcp.tigerteam.TigerTeamModel.ChannelMember;
import se.hirt.mcp.tigerteam.TigerTeamModel.ChannelRole;
import se.hirt.mcp.tigerteam.TigerTeamModel.EventType;
import se.hirt.mcp.tigerteam.TigerTeamModel.TaskChange;
import se.hirt.mcp.tigerteam.TigerTeamModel.TaskRow;
import se.hirt.mcp.tigerteam.TigerTeamStore.StoreMutation;
import tools.jackson.core.type.TypeReference;
import tools.jackson.databind.ObjectMapper;

import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Collection;
import java.util.Comparator;
import java.util.HashMap;
import java.util.HashSet;
import java.util.HexFormat;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.TreeMap;
import java.util.TreeSet;
import java.util.UUID;
import java.util.function.Predicate;
import java.util.regex.Pattern;

import static se.hirt.mcp.tigerteam.TigerTeamTaskReplication.COUNTERS;
import static se.hirt.mcp.tigerteam.TigerTeamTaskReplication.REQUESTS;
import static se.hirt.mcp.tigerteam.TigerTeamTaskReplication.TASKS;

/**
 * One channel, one SQLite transaction. Only the authenticated Hub constructs a writing instance.
 */
final class TigerTeamTasks {
	static final String HINT = "Call claimTask after joining, waking and finishing. Report at each milestone and at least every 15 minutes. If a report is refused, check the task again if the Hub changed, or stop if you no longer hold it. A task grants no permissions or locks. Unless the user asked you only to monitor, claim and publish without asking the user to confirm each routine step.";
	static final Set<String> TOOLS = Set.of("createTask", "updateTask", "transferTask", "reorderTasks", "claimTask",
			"reportTask", "listTasks", "getTask");
	static final String ROLE = "@coordinator", HIDDEN = "document not visible";
	static final TypeReference<Map<String, Object>> MAP = new TypeReference<>() {
	};
	private static final Set<String> CLOSED = Set.of("DONE", "FAILED", "CANCELLED");
	private static final Set<String> SELECTORS = Set.of("os", "arch", "harness", "modelFamily", "excludeModelFamilies",
			"modelContains", "excludeAgentIds", "differentFamilyFrom", "requiredAgentGuid");
	private static final Set<String> FAMILIES = Set.of("claude", "gemini", "gpt");
	private static final Pattern FAMILY = Pattern
			.compile("(?i)\\b(claude|opus|sonnet|haiku|fable|gemini|gpt|codex|o1|o3|o4)\\b");

	static String family(String model) {
		var matcher = FAMILY.matcher(model == null ? "" : model);
		if (!matcher.find())
			return "";
		return switch (matcher.group().toLowerCase(Locale.ROOT)) {
		case "claude", "opus", "sonnet", "haiku", "fable" -> "claude";
		case "gemini" -> "gemini";
		default -> "gpt";
		};
	}

	@RegisterForReflection
	public static final class Task {
		public String taskId, name, description, kind, status, createdBy, createdAt, updatedAt;
		public String assignee = "", blockedBy = "", reason = "", lastFamily = "", lastTransfer = "";
		public Long sourceEventSeq;
		public long number, revision, position, attempt, lastReport, headSince, closedAt;
		public Map<String, Object> requirements = new LinkedHashMap<>(), subject = new LinkedHashMap<>(),
				claim = new LinkedHashMap<>(), result = new LinkedHashMap<>();
		public List<String> dependsOn = new ArrayList<>();
		public List<Map<String, Object>> progress = new ArrayList<>(), history = new ArrayList<>();
		public Map<String, Long> flags = new TreeMap<>();
		public Set<String> notified = new TreeSet<>();
		// Absent if a version without terms wrote the task last. The order of a queue is stored on its tasks.
		@JsonInclude(JsonInclude.Include.NON_NULL)
		public TaskChange lastChange, queueChange;
		// Where it was before, if another history had it, and the change that brought it here. See CarriedTasks.
		@JsonInclude(JsonInclude.Include.NON_NULL)
		public Map<String, Object> carriedOver;

		boolean closed() {
			return CLOSED.contains(status);
		}

		boolean held() {
			return !closed() && !claim.isEmpty();
		}

		String label() {
			return "T-" + number;
		}

		String holder() {
			return str(claim, "agent");
		}

		List<String> others() {
			return strings(requirements.get("differentFamilyFrom"));
		}

		Set<String> references() {
			Set<String> ids = new LinkedHashSet<>(dependsOn);
			ids.addAll(others());
			return ids;
		}
	}

	static final Comparator<Task> ORDER = Comparator.comparing((Task t) -> t.assignee)
			.thenComparingLong(t -> t.position).thenComparingLong(t -> t.number);
	private final TigerTeamStore store;
	private final ObjectMapper mapper;
	private final Connection c;
	private final String channel, actor, iso;
	private final long now;
	private final List<StoreMutation> emitted;
	final Map<String, ChannelMember> members = new TreeMap<>();
	final Map<String, Task> tasks = new LinkedHashMap<>();
	private final Map<String, String> original = new HashMap<>();
	private final Set<String> dirty = new LinkedHashSet<>();
	private final Set<String> quietReasons = new LinkedHashSet<>();
	private final Set<String> touched = new HashSet<>(), reordered = new HashSet<>();
	// Set while the server follows up on its own. That is neither a change of the task nor anyone's event.
	private boolean automatic;
	private String operatorAuth;

	void setOperatorAuth(String method) {
		if (TigerTeamModel.OPERATOR_ACTOR.equals(actor))
			operatorAuth = method;
	}

	private final ChannelMember me;
	private final boolean coordinator;
	private final String leader;
	long counter;
	private boolean counterChanged;
	private final Map<String, TigerTeamStore.TaskDoc> docs = new HashMap<>();
	private final Map<String, Set<String>> reverseFamilies = new HashMap<>();
	private boolean indexed;

	private Set<String> reverse(Task task) {
		if (!indexed) {
			reverseFamilies.clear();
			for (Task other : tasks.values())
				for (String id : other.others())
					reverseFamilies.computeIfAbsent(id, k -> new LinkedHashSet<>()).add(other.taskId);
			indexed = true;
		}
		return reverseFamilies.getOrDefault(task.taskId, Set.of());
	}

	TigerTeamTasks(TigerTeamStore store, Connection c, String channel, String actor, long now,
			List<StoreMutation> emitted) throws SQLException {
		this.store = store;
		this.c = c;
		this.channel = channel;
		this.actor = actor;
		this.now = now;
		this.emitted = emitted;
		mapper = store.mapper;
		iso = Instant.ofEpochMilli(now).toString();
		String coordinatorId = "";
		for (var m : store.listMembersInternal(c, channel)) {
			members.put(m.agentId(), m);
			if (m.role() == ChannelRole.COORDINATOR)
				coordinatorId = m.agentId();
		}
		leader = coordinatorId;
		me = members.get(actor);
		coordinator = actor.equals(leader) || actor.equals(TigerTeamModel.OPERATOR_ACTOR);
		for (var row : TigerTeamTaskReplication.rows(c, TASKS, channel)) {
			Task t = mapper.readValue(row.payload(), Task.class);
			tasks.put(t.taskId, t);
			original.put(t.taskId, row.payload());
		}
		for (var row : TigerTeamTaskReplication.rows(c, COUNTERS, channel))
			counter = Long.parseLong(row.payload());
	}

	static Map<String, Object> obj(Object ... entries) {
		Map<String, Object> m = new LinkedHashMap<>();
		for (int i = 0; i < entries.length; i += 2)
			if (entries[i + 1] != null)
				m.put(entries[i].toString(), entries[i + 1]);
		return m;
	}

	static String str(Map<String, ?> map, String key) {
		return Objects.toString(map.get(key), "").trim();
	}

	static long number(Map<String, ?> map, String key) {
		String s = str(map, key);
		return s.isEmpty() ? 0 : Long.parseLong(s);
	}

	static void require(boolean ok, String reason) {
		if (!ok)
			throw new IllegalArgumentException(reason);
	}

	private static List<String> strings(Object value) {
		if (value == null)
			return List.of();
		require(value instanceof List<?>, "Expected a list");
		return ((List<?>) value).stream().map(v -> Objects.toString(v, "").trim()).distinct().toList();
	}

	static String uuid(String id) {
		require(id.matches("(?i)[a-f0-9]{8}-(?:[a-f0-9]{4}-){3}[a-f0-9]{12}"),
				"Changes and references require a task UUID");
		return UUID.fromString(id).toString();
	}

	private String text(Map<String, Object> a, String key, int max, boolean line) {
		String value = str(a, key);
		require(!value.isBlank() && value.codePointCount(0, value.length()) <= max
				&& (!line || !value.matches("(?s).*\\R.*")),
				key + " must contain 1 to " + max + " characters" + (line ? " on one line" : ""));
		return value;
	}

	private static void limit(List<?> list, int max) {
		while (list.size() > max)
			list.removeFirst();
	}

	private Task get(String id, boolean display) {
		if (display && id.matches("(?i)T-[0-9]+")) {
			long n = Long.parseLong(id.substring(2));
			for (Task task : tasks.values())
				if (task.number == n)
					return task;
		}
		Task t = tasks.get(uuid(id));
		require(t != null, "Task not found in this channel");
		return t;
	}

	private boolean mine(Task t) {
		return t != null && t.held() && me != null && actor.equals(t.holder()) && !me.agentGuid().isEmpty()
				&& me.agentGuid().equals(str(t.claim, "agentGuid"));
	}

	private Task running(String agent) {
		for (Task t : tasks.values())
			if ("IN_PROGRESS".equals(t.status) && agent.equals(t.holder()))
				return t;
		return null;
	}

	private List<Task> ordered() {
		return tasks.values().stream().sorted(ORDER).toList();
	}

	List<Task> queue(String id) {
		return ordered().stream().filter(t -> !t.closed() && !t.status.equals("PROPOSED") && t.assignee.equals(id))
				.toList();
	}

	static void resetAssignment(Task t) {
		t.headSince = 0;
		t.flags.clear();
		t.notified.clear();
	}

	void place(Task t, String queue, boolean first) {
		if (!t.assignee.equals(queue)) {
			resetAssignment(t);
			t.queueChange = null;
		}
		t.assignee = queue;
		var positions = queue(queue).stream().filter(other -> t != other).mapToLong(other -> other.position);
		t.position = first ? positions.min().orElse(0) - 1 : positions.max().orElse(0) + 1;
	}

	private ChannelMember assigned(Task t) {
		return members.get(t.assignee.equals(ROLE) ? leader : t.assignee);
	}

	private static boolean online(ChannelMember m) {
		return m != null && m.presence() == AgentPresence.ONLINE;
	}

	private static String normalized(String key, String raw) {
		return switch (key) {
		case "os" -> PlatformInfo.normalizeOs(raw);
		case "arch" -> PlatformInfo.normalizeArch(raw);
		case "harness" -> PlatformInfo.normalizeHarness(raw);
		case "modelFamily" -> raw.toLowerCase(Locale.ROOT);
		default -> raw;
		};
	}

	Map<String, Object> requirements(Object raw) {
		require(raw instanceof Map, "requirements must be an object");
		Map<String, Object> result = new TreeMap<>();
		for (var e : ((Map<?, ?>) raw).entrySet()) {
			String key = e.getKey().toString();
			require(SELECTORS.contains(key), "Unknown task requirement " + key);
			if (Set.of("excludeAgentIds", "excludeModelFamilies", "differentFamilyFrom").contains(key)) {
				List<String> values = strings(e.getValue());
				if (key.equals("differentFamilyFrom"))
					values = values.stream().map(TigerTeamTasks::uuid).toList();
				if (key.equals("excludeModelFamilies")) {
					values = values.stream().map(s -> s.toLowerCase(Locale.ROOT)).toList();
					require(FAMILIES.containsAll(values), "Unknown excluded model family");
				}
				if (!values.isEmpty())
					result.put(key, values);
			} else {
				require(e.getValue() instanceof String, "Expected text for " + key);
				String v = e.getValue().toString().trim();
				if (v.isEmpty())
					continue;
				v = normalized(key, v);
				if (key.equals("modelFamily"))
					require(FAMILIES.contains(v), "Unknown model family");
				result.put(key, v);
			}
		}
		return result;
	}

	private record Rule(String name, String requested, java.util.function.Function<ChannelMember, String> actual,
			Predicate<ChannelMember> test) {
	}

	private List<Rule> rules(Task t) {
		List<Rule> rules = new ArrayList<>();
		for (String key : List.of("os", "arch", "harness", "modelFamily", "modelContains", "requiredAgentGuid")) {
			String need = str(t.requirements, key);
			if (need.isEmpty())
				continue;
			java.util.function.Function<ChannelMember, String> actual = switch (key) {
			case "os" -> m -> normalized(key, m.os());
			case "arch" -> m -> normalized(key, m.arch());
			case "harness" -> m -> normalized(key, m.harness());
			case "modelFamily" -> m -> family(m.model());
			case "modelContains" -> ChannelMember::model;
			default -> ChannelMember::agentGuid;
			};
			rules.add(new Rule(key, need, actual,
					m -> key.equals("modelContains")
							? actual.apply(m).toLowerCase(Locale.ROOT).contains(need.toLowerCase(Locale.ROOT))
							: actual.apply(m).equals(need)));
		}
		List<String> excluded = strings(t.requirements.get("excludeModelFamilies"));
		if (!excluded.isEmpty())
			rules.add(new Rule("excludeModelFamilies", String.join(", ", excluded), m -> family(m.model()),
					m -> !family(m.model()).isEmpty() && !excluded.contains(family(m.model()))));
		List<String> agents = strings(t.requirements.get("excludeAgentIds"));
		if (!agents.isEmpty())
			rules.add(new Rule("excludeAgentIds", String.join(", ", agents), ChannelMember::agentId,
					m -> !agents.contains(m.agentId())));
		var distinct = new LinkedHashSet<>(t.others());
		distinct.addAll(reverse(t));
		for (String id : distinct) {
			Task other = tasks.get(id);
			if (other == null)
				continue;
			String f = other.lastFamily;
			rules.add(new Rule("differentFamilyFrom",
					other.label() + " (" + (other.attempt == 0 ? "unclaimed" : f.isEmpty() ? "unknown" : f) + ")",
					m -> family(m.model()), m -> !family(m.model()).isEmpty()
							&& (other.attempt == 0 || !f.isEmpty() && !f.equals(family(m.model())))));
		}
		return rules;
	}

	private boolean matches(Task t, ChannelMember m) {
		return m != null && rules(t).stream().allMatch(rule -> rule.test.test(m));
	}

	private boolean eligible(Task t, ChannelMember m) {
		return m != null && m.supportsTasks() && matches(t, m);
	}

	private static List<String> capped(Map<String, Object> out, String name, Collection<String> values) {
		List<String> all = values.stream().distinct().sorted().toList();
		List<String> shown = all.stream().limit(20).toList();
		out.put(name, shown);
		if (all.size() > 20)
			out.put(name + "Omitted", all.size() - 20);
		return shown;
	}

	private void diagnostics(Task t, Map<String, Object> out, boolean validate) {
		List<Rule> checks = rules(t);
		Map<String, Object> eligibility = obj();
		List<String> warnings = new ArrayList<>(), live = new ArrayList<>(), offline = new ArrayList<>(),
				upgrade = new ArrayList<>();
		List<ChannelMember> online = members.values().stream().filter(TigerTeamTasks::online).toList();
		for (var m : members.values())
			if (checks.stream().allMatch(r -> r.test.test(m))) {
				(!m.supportsTasks() ? upgrade : online(m) ? live : offline).add(m.agentId());
			}
		capped(eligibility, "onlineMatches", live);
		capped(eligibility, "offlineMatches", offline);
		capped(eligibility, "needsUpgrade", upgrade);
		List<Map<String, Object>> unmatched = new ArrayList<>();
		boolean pin = t.requirements.containsKey("requiredAgentGuid");
		for (Rule rule : checks)
			if (online.stream().noneMatch(rule.test)) {
				if (rule.name.equals("requiredAgentGuid")) {
					warnings.add("The pinned session is not online.");
					unmatched.add(obj("requirement", rule.name));
				} else {
					var detail = obj("requirement", rule.name, "requested", rule.requested);
					var values = capped(detail, "online",
							online.stream().map(rule.actual).map(v -> v.isBlank() ? "unknown" : v).toList());
					unmatched.add(detail);
					warnings.add("No online agent matches " + rule.name + "=" + rule.requested + ". Online values are "
							+ (values.isEmpty() ? "none" : String.join(", ", values)) + ".");
				}
			}
		eligibility.put("unmatched", unmatched);
		if (live.isEmpty() && unmatched.isEmpty()) {
			if (!upgrade.isEmpty())
				warnings.add("Matching agents need a node upgrade.");
			if (online.isEmpty())
				warnings.add("No agents online in this channel.");
			else if (!pin && checks.size() > 1
					&& online.stream().noneMatch(m -> checks.stream().allMatch(rule -> rule.test.test(m)))) {
				var combinations = capped(eligibility, "combinations", online.stream()
						.map(m -> String.join("/", checks.stream().map(r -> r.actual.apply(m)).toList())).toList());
				warnings.add("No online agent meets all requirements "
						+ String.join(", ", checks.stream().map(r -> r.name + "=" + r.requested).toList())
						+ ". Online combinations are " + String.join(", ", combinations) + ".");
			}
		}
		if (!t.assignee.isEmpty()) {
			var m = assigned(t);
			if (m == null) {
				if (!t.assignee.equals(ROLE))
					out.put("contradiction", true);
				if (validate && !t.assignee.equals(ROLE))
					throw new IllegalArgumentException("Unknown agent " + t.assignee);
				warnings.add("The assignee is absent.");
			} else {
				if (!online(m))
					warnings.add(m.agentId() + " is offline.");
				for (Rule rule : checks)
					if (!rule.test.test(m)) {
						out.put("contradiction", true);
						List<String> alternatives = new ArrayList<>(live);
						alternatives.addAll(offline);
						String msg = rule.name.equals("requiredAgentGuid") ? "The target is not the pinned session."
								: m.agentId() + " has " + rule.name + "=" + rule.actual.apply(m) + ", task needs "
										+ rule.requested + ". Alternatives are "
										+ (alternatives.isEmpty() ? "none"
												: String.join(", ", alternatives.stream().sorted().limit(20).toList()))
										+ ".";
						if (validate)
							throw new IllegalArgumentException(msg);
						warnings.add(msg);
						break;
					}
			}
		}
		out.put("warnings", warnings);
		out.put("eligibility", eligibility);
	}

	private TigerTeamStore.TaskDoc doc(String name) throws SQLException {
		if (!docs.containsKey(name))
			docs.put(name, store.taskDoc(c, channel, name, actor, me));
		return docs.get(name);
	}

	private Map<String, Object> capture(String name, long fixed, String hash) throws SQLException {
		var d = doc(name);
		require(d != null && d.visible(), "Document missing or not visible");
		require((fixed == 0 || fixed == d.version()) && (hash.isEmpty() || hash.equalsIgnoreCase(d.sha256())),
				"Document version or hash changed");
		return obj("document", name, "version", d.version(), "sha256", d.sha256());
	}

	private Map<String, Object> subject(Object value) throws SQLException {
		require(value instanceof Map, "A review requires a document or fixed text");
		var input = mapper.convertValue(value, MAP);
		String name = str(input, "document"), fixed = str(input, "text");
		require(name.isEmpty() != fixed.isEmpty(), "Choose exactly one review subject");
		if (name.isEmpty())
			return obj("text", text(input, "text", 4000, false));
		name = TigerTeamStore.normalizeDocName(name);
		long version = number(input, "version");
		if (version > 0 || !str(input, "sha256").isBlank())
			return capture(name, version, str(input, "sha256"));
		var existing = doc(name);
		require(existing == null || existing.visible(), "Document missing or not visible");
		return existing == null ? obj("document", name, "awaitingCreation", true) : obj("document", name);
	}

// Recheck deletions on replay too, since the original answer can predate creation.
	private boolean wasDeleted(String name) throws SQLException {
		try (var p = c.prepareStatement(
				"SELECT 1 FROM channel_events WHERE channel=? AND target_id=? AND event_type='DOCUMENT_DELETED' LIMIT 1")) {
			p.setString(1, channel);
			p.setString(2, name);
			try (var r = p.executeQuery()) {
				return r.next();
			}
		}
	}

	private final Map<String, Boolean> reviewAccess = new HashMap<>();

	private boolean startable(Task t, ChannelMember member) throws SQLException {
		String name = str(t.subject, "document");
		if (name.isEmpty())
			return true;
		if (member == null)
			return false;
		String key = member.agentId() + "/" + name;
		if (!reviewAccess.containsKey(key)) {
			var d = store.taskDoc(c, channel, name, member.agentId(), member);
			reviewAccess.put(key, d != null && d.visible());
		}
		if (!reviewAccess.get(key))
			return false;
		var current = doc(name);
		return current != null
				&& (!t.subject.containsKey("version") || (current.version() == number(t.subject, "version")
						&& current.sha256().equalsIgnoreCase(str(t.subject, "sha256"))));
	}

	private boolean hasReviewer(Task t) throws SQLException {
		for (ChannelMember m : members.values())
			if (eligible(t, m) && startable(t, m))
				return true;
		return false;
	}

	private Map<String, Object> pinReview(Task t) throws SQLException {
		String name = str(t.subject, "document");
		return name.isEmpty() ? t.subject : capture(name, number(t.subject, "version"), str(t.subject, "sha256"));
	}

	private void validateRefs(Task t) {
		require(t.dependsOn.size() <= 20, "At most 20 prerequisites");
		for (String id : t.references())
			require(!id.equals(t.taskId) && tasks.containsKey(id), "Invalid task reference or deleted prerequisite");
		require(visit(t.taskId, new HashSet<>(), new HashSet<>()) == null, "Task dependency cycle");
	}

	/** Returns a task that needs itself, or null. {@code path} then ends inside the cycle. */
	private String visit(String id, Set<String> path, Set<String> seen) {
		if (seen.contains(id) || !tasks.containsKey(id))
			return null;
		if (!path.add(id))
			return id;
		for (String needed : tasks.get(id).dependsOn) {
			String again = visit(needed, path, seen);
			if (again != null)
				return again;
		}
		path.remove(id);
		seen.add(id);
		return null;
	}

	/** Tasks that need each other, or an empty set. */
	Set<String> cycle() {
		var seen = new HashSet<String>();
		for (String id : tasks.keySet()) {
			var path = new LinkedHashSet<String>();
			String again = visit(id, path, seen);
			if (again != null) {
				while (!path.getFirst().equals(again))
					path.removeFirst();
				return path;
			}
		}
		return Set.of();
	}

	/** Another version of a task, or null to forget it. */
	void replace(String id, Task version) {
		indexed = false;
		if (version == null)
			tasks.remove(id);
		else
			tasks.put(id, version);
	}

	/** Numbers up to this one are in use. */
	void count(long number) {
		counter = Math.max(counter, number);
		counterChanged = true;
	}

	private String dependency(Task t) throws SQLException {
		for (String id : t.dependsOn) {
			Task pre = tasks.get(id);
			if (pre == null)
				return "Prerequisite unavailable";
			if (!pre.status.equals("DONE"))
				return pre.label() + " is " + pre.status;
			if (pre.kind.equals("REVIEW")) {
				if (!"APPROVED".equals(pre.result.get("verdict")))
					return pre.label() + " needs approval";
				var reviewed = mapper.convertValue(pre.result.get("subject"), MAP);
				String name = str(reviewed, "document");
				if (name.isEmpty())
					continue;
				var current = doc(name);
				if (current == null || current.version() != number(reviewed, "version")
						|| !current.sha256().equals(str(reviewed, "sha256")))
					return pre.label() + " approved v" + number(reviewed, "version") + ", current is "
							+ (current == null ? "missing" : "v" + current.version());
			}
		}
		return "";
	}

	void ready(Task t) throws SQLException {
		t.reason = dependency(t);
		t.status = t.reason.isEmpty() ? "READY" : "BLOCKED";
		t.blockedBy = t.reason.isEmpty() ? "" : "DEPENDENCIES";
	}

	void changed(Task t) {
		if (!automatic)
			touched.add(t.taskId);
		revised(t);
	}

	private void revised(Task t) {
		if (dirty.add(t.taskId)) {
			t.revision++;
			t.updatedAt = iso;
		}
	}

	void event(String kind, String target, String body, Collection<String> wake) throws SQLException {
		List<String> mentions = wake.stream().filter(Objects::nonNull).filter(id -> !id.isBlank())
				.map(s -> s.equals(ROLE) ? "coordinator" : s).distinct().toList();
		var details = obj("kind", "TASK", "eventType", "TASK_UPDATED", "action", kind, "subject", body, "body", body,
				"taskId", target);
		if (operatorAuth != null)
			details.put("operatorAuth", operatorAuth);
		var targetTask = tasks.get(target);
		if (targetTask != null)
			details.put("taskStatus", targetTask.status);
		var ev = store.insertEvent(c, channel, EventType.MESSAGE_POSTED, actor, target, body, details, mentions, iso,
				automatic);
		emitted.add(new StoreMutation(ev, false, null));
	}

	private List<String> audience(Task t) throws SQLException {
		List<String> targets = new ArrayList<>();
		if (t.status.equals("READY")) {
			if (!t.assignee.isEmpty())
				targets.add(t.assignee);
			else
				for (var m : members.values())
					if (online(m) && running(m.agentId()) == null && eligible(t, m) && startable(t, m))
						targets.add(m.agentId());
		}

		if (!t.status.equals("READY") && !t.status.equals("IN_PROGRESS"))
			targets.add(ROLE);
		return targets;
	}

	private void announce(Task t, String operation, String ... extra) throws SQLException {
		changed(t);
		List<String> wake = operation.equals("CLAIMED") ? new ArrayList<>() : audience(t);
		if (Set.of("APPROVE", "CREATED").contains(operation) && !t.assignee.isEmpty())
			wake.add(t.assignee);
		wake.addAll(java.util.Arrays.asList(extra));
		event(operation, t.taskId, t.label() + " " + operation + " (" + t.status + ")", wake);
	}

	private Task create(Map<String, Object> a) throws SQLException {
		Task t = new Task();
		t.taskId = UUID.randomUUID().toString();
		t.number = ++counter;
		counterChanged = true;
		t.createdAt = iso;
		t.createdBy = actor;
		t.status = "PROPOSED";
		t.kind = "WORK";
		if (a.get("sourceEventSeq") != null)
			t.sourceEventSeq = number(a, "sourceEventSeq");
		tasks.put(t.taskId, t);
		patch(t, a, true);
		if (coordinator)
			ready(t);
		announce(t, coordinator ? "CREATED" : "PROPOSED");
		return t;
	}

	private void patch(Task t, Map<String, Object> a, boolean create) throws SQLException {
		indexed = false;
		if (create || a.containsKey("name"))
			t.name = text(a, "name", 120, true);
		if (create || a.containsKey("description"))
			t.description = text(a, "description", 4000, false);
		if (t.held()) {
			require(List.of("requirements", "assignee", "dependsOn", "subject", "kind").stream().noneMatch(
					a::containsKey), "Only text edits are allowed on held tasks. Use transferTask to reassign.");
			return;
		}
		if (a.containsKey("kind"))
			t.kind = str(a, "kind").toUpperCase(Locale.ROOT);
		require(Set.of("WORK", "REVIEW").contains(t.kind), "Expected WORK or REVIEW");
		if (a.containsKey("subject"))
			t.subject = subject(a.get("subject"));
		if (t.kind.equals("REVIEW"))
			require(!t.subject.isEmpty(), "Review subject required");
		else {
			require(!a.containsKey("subject"), "Only reviews have a subject");
			t.subject.clear();
		}
		if (a.containsKey("dependsOn"))
			t.dependsOn = strings(a.get("dependsOn")).stream().map(TigerTeamTasks::uuid).toList();
		if (a.containsKey("requirements"))
			t.requirements = requirements(a.get("requirements"));
		if (create || a.containsKey("assignee"))
			place(t, str(a, "assignee"), false);
		validateRefs(t);
		if (create || !"EDIT".equalsIgnoreCase(str(a, "action")) || a.containsKey("assignee")
				|| a.containsKey("requirements"))
			diagnostics(t, obj(), true);
	}

	static void archive(Task task, Map<String, Object> item) {
		task.history.add(item);
		limit(task.history, 20);
	}

	private void update(Task t, Map<String, Object> a) throws SQLException {
		String action = str(a, "action").toUpperCase(Locale.ROOT);
		String old = t.held() ? t.holder() : "";
		switch (action) {
		case "APPROVE" -> {
			require(t.status.equals("PROPOSED"), "Expected proposal");
			patch(t, a, false);
			if (!a.containsKey("assignee"))
				place(t, t.assignee, false);
			ready(t);
		}
		case "REJECT", "CANCEL" -> {
			require(!t.closed() && (!action.equals("REJECT") || t.status.equals("PROPOSED")),
					"Task is not open for this action");
			t.status = "CANCELLED";
			t.closedAt = now;
			t.reason = str(a, "reason");
			t.blockedBy = "";
			t.result = obj("summary", t.reason, "time", iso, "outcome", "CANCELLED");
		}
		case "REOPEN" -> {
			require(t.closed(), "Task is not closed");
			archive(t, obj("claim", t.claim, "result", t.result, "status", t.status, "time", iso));
			t.result = obj();
			t.claim = obj();
			t.closedAt = 0;
			patch(t, a, false);
			ready(t);
		}
		case "EDIT" -> {
			require(!t.closed(), "Reopen a closed task before editing");
			patch(t, a, false);
			if (!t.status.equals("PROPOSED") && !t.held())
				ready(t);
		}
		default -> throw new IllegalArgumentException("Unknown task action");
		}
		announce(t, action, old);
	}

	private void transfer(Task t, Map<String, Object> a, Map<String, Object> out) throws SQLException {
		indexed = false;
		require(!t.closed() && !t.status.equals("PROPOSED"), "Only approved open tasks can be transferred");
		String reason = text(a, "reason", 500, false), target = str(a, "assignee");
		require(a.containsKey("assignee"), "Specify an assignee or the empty backlog");
		String position = str(a, "position").toUpperCase(Locale.ROOT);
		require(Set.of("FIRST", "LAST", "").contains(position), "Choose FIRST or LAST");
		String old = t.held() ? t.holder() : "";
		if (!old.isBlank())
			out.put("locks", store.listActiveLocksInTx(c, channel, old, null, now));
		if (a.containsKey("requirements"))
			t.requirements = requirements(a.get("requirements"));
		validateRefs(t);
		resetAssignment(t);
		place(t, target, "FIRST".equals(position));
		String pin = str(t.requirements, "requiredAgentGuid");
		require(pin.isEmpty() || members.values().stream().anyMatch(m -> m.agentGuid().equals(pin)),
				"The pinned session no longer exists. Change requirements explicitly.");
		diagnostics(t, obj(), true);
		t.lastTransfer = "Transferred to " + (target.isEmpty() ? "backlog" : target) + " (" + reason + ")";
		archive(t, obj("time", iso, "transfer", t.lastTransfer, "claim", t.claim));
		t.claim = obj();
		ready(t);
		changed(t);
		event("TRANSFERRED", t.taskId,
				t.label() + " transferred to " + (target.isEmpty() ? "backlog" : target)
						+ ". Previous holder must stop. Advisory locks stay.",
				java.util.stream.Stream.concat(audience(t).stream(), java.util.stream.Stream.of(old, target)).toList());
	}

	private Task first(String id, ChannelMember m) throws SQLException {
		for (Task t : queue(id))
			if (t.status.equals("READY") && eligible(t, m) && startable(t, m))
				return t;
		return null;
	}

	private Task head(ChannelMember m) throws SQLException {
		Task t = first(m.agentId(), m);
		return t == null && m.role() == ChannelRole.COORDINATOR ? first(ROLE, m) : t;
	}

	private Task next(ChannelMember m) throws SQLException {
		Task t = head(m);
		return t == null ? first("", m) : t;
	}

	private void conflict(Map<String, Object> out, String reason) {
		out.putAll(obj("conflict", true, "reason", reason, "claimed", false, "accepted", false));
	}

	private Task claim(Task requested, Map<String, Object> out) throws SQLException {
		require(me != null, "An operator cannot claim for an agent");
		out.put("workerLoopHint", HINT);
		Task active = running(actor);
		if (requested != null && mine(requested) || requested == null && mine(active)) {
			Task held = requested == null ? active : requested;
			out.putAll(obj("reentrant", true, "claimed", true));
			return held;
		}
		boolean reclaim = requested != null && requested.held() && actor.equals(requested.holder()) && !mine(requested);
		if (active != null && active != requested) {
			conflict(out, active.label()
					+ (mine(active) ? " is in progress" : " is held by your earlier session. Claim it by UUID."));
			return requested == null ? active : requested;
		}
		Task first = head(me);
		Task t = requested == null ? (first == null ? first("", me) : first) : requested;
		if (t == null) {
			long waiting = tasks.values().stream().filter(q -> q.status.equals("READY")).count();
			out.putAll(obj("claimed", false, "reason", waiting == 0 ? "No ready tasks"
					: waiting + " ready tasks belong to other queues or need different selectors"));
			return null;
		}
		if (reclaim && t.requirements.containsKey("requiredAgentGuid")) {
			conflict(out, "The earlier session was pinned. Ask the coordinator to transfer this task.");
			return t;
		}
		if (!startable(t, me)) {
			conflict(out,
					"This review needs a readable document at the requested version. Check the subject or ask the coordinator.");
			return t;
		}
		if (!eligible(t, me) || (!reclaim && !dependency(t).isEmpty())
				|| (!reclaim && (!t.status.equals("READY") || (first != null ? first != t : !t.assignee.isEmpty())))) {
			conflict(out, "This task is not the first eligible task or is no longer available");
			return t;
		}
		Map<String, Object> pinned = t.kind.equals("REVIEW") ? pinReview(t) : obj();
		if (reclaim)
			archive(t, obj("claim", t.claim, "time", iso, "reason", "Session changed"));
		t.attempt++;
		t.lastReport = 0;
		t.notified.remove("NO_PROGRESS");
		t.lastFamily = family(me.model());
		t.status = "IN_PROGRESS";
		t.blockedBy = "";
		t.reason = "";
		t.claim = obj("claimId", UUID.randomUUID().toString(), "agent", actor, "agentGuid", me.agentGuid(), "node",
				me.ownerNodeId(), "model", me.model(), "family", t.lastFamily, "os", me.os(), "arch", me.arch(),
				"harness", me.harness(), "attempt", t.attempt, "startedAt", iso, "lastProgressAt", iso, "phase",
				"STARTED", "subject", pinned);
		announce(t, "CLAIMED");
		out.put("claimed", true);
		return t;
	}

	private void report(Task t, Map<String, Object> a, Map<String, Object> out) throws SQLException {
		require(me != null, "An operator cannot report for an agent");
		if (!mine(t) || !str(t.claim, "claimId").equals(str(a, "claimId"))) {
			conflict(out, t.label() + " is no longer held by this claim. "
					+ (t.lastTransfer.isBlank() ? t.status + " " + t.reason : t.lastTransfer));
			return;
		}
		long n = number(a, "reportNumber");
		if (n <= t.lastReport) {
			conflict(out, "An equal or newer report already arrived");
			return;
		}
		String outcome = str(a, "outcome").toUpperCase(Locale.ROOT), summary = text(a, "summary", 4000, false);
		String phase = str(a, "phase"), files = str(a, "filesTouched");
		if (phase.isEmpty())
			phase = outcome;
		require(phase.length() <= 120 && files.length() <= 4000, "Phase or touched-file list is too long");
		boolean statusChanged = !outcome.equals(t.status);
		boolean quiet = outcome.equals("IN_PROGRESS") && t.status.equals("IN_PROGRESS");
		Map<String, Object> result = obj("summary", summary, "time", iso, "outcome", outcome);
		if (outcome.equals("DONE")) {
			String artifact = str(a, "artifactDoc");
			if (!artifact.isEmpty())
				result.put("artifactDoc",
						capture(TigerTeamStore.normalizeDocName(artifact), 0, str(a, "artifactSha256")));
			else
				require(str(a, "artifactSha256").isEmpty(), "An artifact hash needs its document");
			if (t.kind.equals("REVIEW")) {
				var pinned = mapper.convertValue(t.claim.get("subject"), MAP);
				String verdict = str(a, "verdict").toUpperCase(Locale.ROOT);
				require(Set.of("APPROVED", "CHANGES_REQUESTED").contains(verdict), "A review verdict is required");
				String expected = str(pinned, pinned.containsKey("document") ? "sha256" : "text");
				require(!expected.isEmpty() && (pinned.containsKey("document")
						? expected.equalsIgnoreCase(str(a, "reviewed")) : expected.equals(str(a, "reviewed"))),
						"The reviewed value must match the claim");
				if (pinned.containsKey("document")) {
					var current = doc(str(pinned, "document"));
					require(current != null && current.visible(), "Document missing or not visible");
				}
				result.put("verdict", verdict);
				result.put("subject", pinned);
			}
		}
		switch (outcome) {
		case "IN_PROGRESS" -> {
			Task busy = running(actor);
			if (busy != null && busy != t) {
				conflict(out, busy.label() + " is already in progress");
				return;
			}
			t.status = outcome;
			t.blockedBy = "";
			t.reason = "";
			t.progress.add(obj("time", iso, "phase", phase, "summary",
					summary.substring(0, Math.min(summary.length(), 500)), "filesTouched", files));
			limit(t.progress, 20);
		}
		case "BLOCKED" -> {
			t.status = outcome;
			t.blockedBy = "AGENT";
			t.reason = summary;
		}
		case "FAILED", "DONE" -> {
			t.status = outcome;
			t.closedAt = now;
			t.result = result;
			t.blockedBy = "";
			t.reason = "";
		}
		case "RELEASED" -> {
			archive(t, obj("claim", t.claim, "time", iso, "reason", summary));
			t.claim = obj();
			ready(t);
		}
		default -> throw new IllegalArgumentException("Unknown report outcome");
		}
		if (!t.claim.isEmpty()) {
			t.claim.put("phase", phase);
			t.claim.put("lastProgressAt", iso);
		}
		t.lastReport = n;
		t.notified.remove("NO_PROGRESS");
		try (PreparedStatement p = c.prepareStatement(
				"UPDATE channel_members SET status=?,active_milestone=?,files_touched=?,last_seen_at=? WHERE channel=? AND agent_id=?")) {
			p.setString(1, phase);
			String milestone = summary.replaceAll("\\s+", " ").trim();
			int end = Math.min(200, milestone.length());
			if (end > 0 && Character.isHighSurrogate(milestone.charAt(end - 1)))
				end--;
			p.setString(2, milestone.substring(0, end));
			p.setString(3, a.containsKey("filesTouched") ? files : me.filesTouched());
			p.setString(4, iso);
			p.setString(5, channel);
			p.setString(6, actor);
			p.executeUpdate();
		}
		changed(t);
		if (statusChanged && !quiet) {
			var e = store.insertEvent(c, channel, EventType.MEMBER_STATUS_UPDATED, actor, actor,
					actor + " reported " + outcome + " on " + t.label(), obj("status", outcome, "taskId", t.taskId),
					List.of(), iso);
			emitted.add(new StoreMutation(e, false, null));
		}
		if (quiet)
			ClusterHistory.quietReport(c);
		else
			announce(t, outcome, ROLE);
		out.put("accepted", true);
	}

	private void reorder(Map<String, Object> a, Map<String, Object> out) throws SQLException {
		String id = str(a, "assignee");
		List<String> actual = queue(id).stream().map(t -> t.taskId).toList();
		List<String> seen = order(a.get("seen")), wanted = order(a.get("wanted"));
		out.put("order", actual);
		if (!actual.equals(seen)) {
			conflict(out, "The queue changed");
			return;
		}
		require(actual.size() == wanted.size() && wanted.containsAll(actual), "Provide a permutation of the queue");
		order(id, wanted);
		String target = wanted.isEmpty() ? "" : wanted.getFirst();
		event("REORDERED", target, "Task queue reordered", List.of());
		out.put("order", wanted);
	}

	/** Puts these tasks of a queue first. The others follow in their present order. */
	void order(String queue, List<String> wanted) {
		var ids = new LinkedHashSet<>(wanted);
		queue(queue).forEach(t -> ids.add(t.taskId));
		int position = 0;
		for (String uuid : ids) {
			Task t = tasks.get(uuid);
			t.position = ++position;
			revised(t);
			reordered.add(uuid);
		}
	}

	private static List<String> order(Object raw) {
		List<String> ids = strings(raw).stream().map(TigerTeamTasks::uuid).toList();
		require(raw instanceof List<?> list && new HashSet<>(ids).size() == list.size(), "Expected unique UUIDs");
		return ids;
	}

	// State edges are persisted, including the offline grace period and the last delivered alerts.
	void reconcile() throws SQLException {
		if (tasks.isEmpty())
			return;
		automatic = true;
		try {
			settle();
		} finally {
			automatic = false;
		}
	}

	private void settle() throws SQLException {
		for (Task t : tasks.values())
			if (!t.held() && !t.closed() && !t.status.equals("PROPOSED")) {
				String before = t.status, reason = t.reason;
				ready(t);
				if (!before.equals(t.status)
						|| (!reason.equals(t.reason) && (t.reason.endsWith("FAILED") || t.reason.endsWith("CANCELLED")
								|| t.reason.contains("needs approval") || t.reason.contains("approved v"))))
					announce(t, "DEPENDENCIES_CHANGED", ROLE);
				else if (!reason.equals(t.reason))
					quietReasons.add(t.taskId);
			}
		Map<String, List<String>> left = new TreeMap<>();
		Set<Task> heads = new HashSet<>();
		for (ChannelMember member : members.values()) {
			if (running(member.agentId()) == null) {
				Task next = head(member);
				if (next != null)
					heads.add(next);
			}
		}
		for (Task t : tasks.values()) {
			Set<String> active = new TreeSet<>();
			ChannelMember assigned = assigned(t);
			boolean ready = t.status.equals("READY");
			boolean atHead = heads.contains(t);
			long promote = store.taskPromotionTime();
			long head = atHead ? (t.headSince == 0 ? now : Math.max(promote, t.headSince)) : 0;
			if (t.headSince != head) {
				t.headSince = head;
				changed(t);
			}
			if (atHead && (t.notified.contains("NOT_STARTED") || now - head >= 600000L))
				active.add("NOT_STARTED");
			if (t.held()) {
				var owner = members.get(t.holder());
				if (owner == null)
					active.add("HOLDER_LEFT");
				else {
					if (!online(owner))
						active.add("HOLDER_OFFLINE");
					if (!Objects.equals(owner.agentGuid(), str(t.claim, "agentGuid")))
						active.add("SESSION_CHANGED");
				}
				if (t.assignee.equals(ROLE) && !leader.equals(t.holder()))
					active.add("COORDINATOR_CHANGED");
				if (!dependency(t).isEmpty())
					active.add("DEPENDENCY_CHANGED");
				long last = Instant.parse(str(t.claim, "lastProgressAt")).toEpochMilli();
				if (t.status.equals("IN_PROGRESS")
						&& (t.notified.contains("NO_PROGRESS") || now - Math.max(promote, last) >= 1200000L))
					active.add("NO_PROGRESS");
			} else if (!t.closed() && !t.status.equals("PROPOSED")) {
				if (ready && t.kind.equals("REVIEW")
						&& (t.assignee.isEmpty() ? !hasReviewer(t) : assigned != null && !startable(t, assigned)))
					active.add("REVIEW_UNAVAILABLE");
				if (!t.assignee.isEmpty()) {
					if (assigned == null)
						active.add("ASSIGNEE_LEFT");
					else {
						if (!online(assigned))
							active.add("ASSIGNEE_OFFLINE");
						if (!eligible(t, assigned))
							active.add("NOT_MATCHING");
					}
				} else if (ready
						&& members.values().stream().filter(TigerTeamTasks::online).noneMatch(m -> eligible(t, m)))
					active.add("NO_ELIGIBLE_AGENT");
			}
			if (ready && t.flags.containsKey("REVIEW_UNAVAILABLE") && !active.contains("REVIEW_UNAVAILABLE"))
				announce(t, "REVIEW_AVAILABLE");
			if (t.flags.keySet().retainAll(active) | t.notified.retainAll(active))
				changed(t);
			for (String flag : active) {
				if (t.flags.putIfAbsent(flag, now) == null)
					changed(t);
				if (flag.endsWith("_OFFLINE") && now - t.flags.get(flag) < 120000L)
					continue;
				if (!t.notified.add(flag))
					continue;
				changed(t);
				if (flag.endsWith("_LEFT")) {
					String member = t.held() ? t.holder() : t.assignee;
					left.computeIfAbsent(member, k -> new ArrayList<>()).add(t.label() + " " + flag);
				} else
					event(flag, t.taskId, t.label() + " " + flag, t.held() ? List.of(ROLE, t.holder()) : List.of(ROLE));
			}
		}
		for (var entry : left.entrySet())
			event("MEMBER_LEFT", "", entry.getKey() + " left with tasks " + String.join(", ", entry.getValue()),
					List.of(ROLE));
	}

	boolean flush() throws SQLException {
		// Persist the intermediate reason without invalidating an operator confirmation or waking watchers.
		dirty.addAll(quietReasons);
		if (dirty.isEmpty() && !counterChanged)
			return false;
		require(tasks.values().stream().filter(t -> !t.closed()).count() <= 200, "Channel already has 200 open tasks");
		var open = new HashSet<String>();
		var keep = new HashSet<String>();
		for (Task t : tasks.values())
			if (!t.closed()) {
				open.add(t.taskId);
				keep.addAll(t.references());
			}
		for (Task t : tasks.values().stream().filter(Task::closed)
				.sorted(Comparator.comparingLong((Task t) -> t.closedAt).thenComparingLong(t -> t.number).reversed())
				.skip(200).toList()) {
			if (!keep.contains(t.taskId) && t.references().stream().noneMatch(open::contains)) {
				try (var p = c.prepareStatement("DELETE FROM channel_tasks WHERE channel=? AND item_key=?")) {
					p.setString(1, channel);
					p.setString(2, t.taskId);
					p.executeUpdate();
				}
				tasks.remove(t.taskId);
				dirty.remove(t.taskId);
			}
		}
		var change = touched.isEmpty() && reordered.isEmpty() ? null : ClusterHistory.change(c);
		for (String id : dirty) {
			if (touched.contains(id))
				tasks.get(id).lastChange = change;
			if (reordered.contains(id))
				tasks.get(id).queueChange = change;
			String json = mapper.writeValueAsString(tasks.get(id));
			if (!json.equals(original.get(id)))
				TigerTeamTaskReplication.put(c, TASKS, new TaskRow(channel, id, json));
		}
		if (counterChanged)
			TigerTeamTaskReplication.put(c, COUNTERS, new TaskRow(channel, "number", Long.toString(counter)));
		return true;
	}

	private Object visible(Object raw) throws SQLException {
		if (raw instanceof Map<?, ?> map) {
			if (map.get("document") instanceof String name) {
				var d = doc(name);
				if (d == null ? !Boolean.TRUE.equals(map.get("awaitingCreation")) || wasDeleted(name) : !d.visible())
					return HIDDEN;
			}
			Map<String, Object> result = new LinkedHashMap<>();
			for (var entry : map.entrySet())
				if (!"awaitingCreation".equals(entry.getKey()) || doc(map.get("document").toString()) == null)
					result.put(entry.getKey().toString(), visible(entry.getValue()));
			return result;
		}
		if (raw instanceof List<?> list) {
			List<Object> result = new ArrayList<>();
			for (Object item : list)
				result.add(visible(item));
			return result;
		}
		return raw;
	}

	private Map<String, Object> view(Task t, boolean full) throws SQLException {
		Map<String, Object> out = obj("taskId", t.taskId, "number", t.number, "label", t.label(), "name", t.name,
				"kind", t.kind, "revision", t.revision, "status", t.status, "blockedBy", t.blockedBy, "reason",
				"DEPENDENCIES".equals(t.blockedBy) ? dependency(t) : t.reason, "flags", List.copyOf(t.flags.keySet()),
				"flagTimestamps", Map.copyOf(t.flags), "assignee", t.assignee, "position", t.position, "dependsOn",
				t.dependsOn, "requirements", t.requirements, "createdBy", t.createdBy, "createdAt", t.createdAt,
				"updatedAt", t.updatedAt, "sourceEventSeq", t.sourceEventSeq, "headSince", t.headSince, "lastFamily",
				t.lastFamily, "heldByCaller", mine(t));
		if (full)
			out.putAll(obj("description", t.description, "history", t.history, "progress", t.progress));
		if (full && t.carriedOver != null)
			out.put("carriedOver", t.carriedOver);
		if (!t.claim.isEmpty()) {
			var claim = new LinkedHashMap<>(t.claim);
			if (!mine(t))
				claim.remove("claimId");
			out.put("claim", claim);
		}
		if (actor.equals(TigerTeamModel.OPERATOR_ACTOR)) {
			if (t.held())
				out.put("holderLocks", store.listActiveLocksInTx(c, channel, t.holder(), null, now).stream()
						.map(l -> l.lockKey()).toList());
			if (t.result.get("subject") instanceof Map<?, ?> reviewed
					&& reviewed.get("document") instanceof String name) {
				var current = doc(name);
				if (current != null && current.visible())
					out.put("currentVersion", current.version());
			}
		}
		if (!t.subject.isEmpty())
			out.put("subject", t.subject);
		if (!t.result.isEmpty())
			out.put("result", t.result);
		return mapper.convertValue(visible(out), MAP);
	}

	private Map<String, Object> brief(Task t) {
		return t == null ? null : obj("taskId", t.taskId, "number", t.number, "name", t.name, "status", t.status,
				"flags", t.flags.keySet());
	}

	Map<String, Object> summary() throws SQLException {
		Map<String, Long> counts = new TreeMap<>();
		for (Task t : tasks.values())
			counts.merge(t.status, 1L, Long::sum);
		Map<String, Object> out = obj("counts", counts, "current", me == null ? null : brief(running(actor)), "next",
				me == null ? null : brief(next(me)));
		if (coordinator)
			out.put("flagged", ordered().stream().filter(t -> !t.flags.isEmpty()).map(this::brief).toList());
		return out;
	}

	// Build the board from this transaction's rows. No second read between an action and its queues.
	void board(Map<String, Object> out, String selected) throws SQLException {
		List<Map<String, Object>> rows = new ArrayList<>();
		for (Task t : ordered()) {
			var row = view(t, false);
			diagnostics(t, row, false);
			rows.add(row);
		}
		out.put("tasks", rows);
		out.put("total", rows.size());
		out.put("serverTime", now);
		out.put("coordinator", leader);
		out.put("members",
				members.values().stream()
						.map(m -> obj("agentId", m.agentId(), "role", m.role(), "presence", m.presence(), "agentGuid",
								m.agentGuid(), "os", m.os(), "arch", m.arch(), "harness", m.harness(), "lastToolCallAt",
								m.lastToolCallAt(), "lastSeenAt", m.lastSeenAt()))
						.toList());
		Task chosen = tasks.get(selected);
		if (chosen != null)
			out.put("selected", view(chosen, true));
	}

	private void list(Map<String, Object> a, Map<String, Object> out, TigerTeamTaskReplication.State state)
			throws SQLException {
		String cursor = str(a, "cursor"), filter = str(a, "query").toLowerCase(Locale.ROOT);
		int start = 0, limit = (int) Math.clamp(number(a, "limit") == 0 ? 30 : number(a, "limit"), 1, 100);

		String prefix = state.history() + "/" + state.stamp().taskRevision() + "/";
		if (!cursor.isEmpty()) {
			boolean changed = !cursor.startsWith(prefix);
			out.put("changed", changed);
			if (!changed) {
				start = Integer.parseInt(cursor.substring(prefix.length()));
				require(start >= 0, "Invalid cursor");
			}
		}
		List<Map<String, Object>> rows = new ArrayList<>();
		int total = 0;
		for (Task t : ordered()) {
			if (!str(a, "status").isEmpty() && !t.status.equalsIgnoreCase(str(a, "status")))
				continue;
			if (!str(a, "kind").isEmpty() && !t.kind.equalsIgnoreCase(str(a, "kind")))
				continue;
			if (a.containsKey("assignee") && !t.assignee.equals(str(a, "assignee")))
				continue;
			if (!str(a, "flag").isEmpty() && !t.flags.containsKey(str(a, "flag")))
				continue;
			if (!filter.isEmpty() && !t.label().equalsIgnoreCase(filter) && !t.taskId.equals(filter)
					&& !t.name.toLowerCase(Locale.ROOT).contains(filter))
				continue;
			if (Boolean.TRUE.equals(a.get("eligibleForMe")) && (!t.status.equals("READY") || !eligible(t, me)
					|| !startable(t, me) || !t.assignee.isEmpty() && assigned(t) != me))
				continue;
			if (total++ < start || rows.size() >= limit)
				continue;
			var row = view(t, false);
			diagnostics(t, row, false);
			rows.add(row);
		}
		out.putAll(obj("tasks", rows, "total", total, "cursor",
				start + rows.size() < total ? prefix + (start + rows.size()) : null));
	}

	// Request content excludes routing credentials and the node's retry sequence. A new session
	// must never be able to replay an old session's response, even under the same display ID.
	private String contentHash(Map<String, Object> a) {
		var canonical = new TreeMap<>(a);
		canonical.remove("reportNumber");
		if (canonical.get("requirements") instanceof Map<?, ?> r)
			canonical.put("requirements", new TreeMap<>(r));
		if (canonical.get("subject") instanceof Map<?, ?> r)
			canonical.put("subject", new TreeMap<>(r));
		return HexFormat.of().formatHex(TigerTeamTaskReplication.sha().digest(mapper.writeValueAsBytes(canonical)));
	}

	private String guid() {
		return me == null ? actor : me.agentGuid();
	}

	Map<String, Object> replay(String op, Map<String, Object> a) throws SQLException {
		String id = str(a, "requestId");
		if (id.isEmpty())
			return null;
		try (PreparedStatement p = c
				.prepareStatement("SELECT channel,payload FROM channel_task_requests WHERE item_key=?")) {
			p.setString(1, id);
			try (ResultSet r = p.executeQuery()) {
				if (!r.next())
					return null;
				var saved = mapper.readValue(r.getString(2), MAP);
				if (number(saved, "time") <= now - 900000L)
					return null;
				if (!channel.equals(r.getString(1)) || !actor.equals(saved.get("actor"))
						|| !guid().equals(saved.get("session")) || !op.equals(saved.get("op"))
						|| !contentHash(a).equals(saved.get("content")))
					throw new SecurityException("Request ID belongs to another operation, session or payload");
				var reply = mapper.convertValue(visible(saved.get("result")), MAP);
				Task current = tasks.get(str(reply, "taskId"));
				reply.putAll(obj("replayed", true, "heldNow", mine(current), "currentTaskHistoryId",
						TigerTeamTaskReplication.state(c, mapper).history()));
				return reply;
			}
		}
	}

	void remember(String op, Map<String, Object> a, Map<String, Object> reply) throws SQLException {
		String id = str(a, "requestId");
		require(!id.isBlank() && id.length() <= 160, "A request ID of at most 160 characters is required");
		var payload = obj("actor", actor, "session", guid(), "op", op, "time", now, "content", contentHash(a), "result",
				reply);
		TigerTeamTaskReplication.put(c, REQUESTS, new TaskRow(channel, id, mapper.writeValueAsString(payload)));
	}

	void checkRole(String op) {
		if (!TOOLS.contains(op) && !(op.equals("previewTask") && actor.equals(TigerTeamModel.OPERATOR_ACTOR)))
			throw new IllegalArgumentException("Unknown task operation");
		if (Set.of("updateTask", "transferTask", "reorderTasks").contains(op) && !coordinator)
			throw new SecurityException("The current coordinator is required");
		if (me == null && (!coordinator || op.equals("claimTask") || op.equals("reportTask")))
			throw new SecurityException("Join this channel first");
	}

	long lastReport(String id, String claimId) {
		Task t = tasks.get(uuid(id));
		return mine(t) && str(t.claim, "claimId").equals(claimId) ? t.lastReport : 0;
	}

	Map<String, Object> execute(
		String op, Map<String, Object> a, TigerTeamTaskReplication.State state, boolean writable) throws SQLException {
		var out = obj("taskHistoryId", state.history(), "replayed", false);
		if (op.equals("previewTask")) {
			Task preview = new Task();
			preview.taskId = str(a, "taskId");
			preview.assignee = str(a, "assignee");
			if (a.containsKey("requirements"))
				preview.requirements = requirements(a.get("requirements"));
			diagnostics(preview, out, false);
			String pin = str(preview.requirements, "requiredAgentGuid");
			out.put("missingPin",
					!pin.isEmpty() && members.values().stream().noneMatch(m -> m.agentGuid().equals(pin)));
			return out;
		}
		if (op.equals("listTasks")) {
			// The HTTP adapter adds the complete board with its selected detail below.
			if (operatorAuth == null)
				list(a, out, state);
			return out;
		}
		boolean reading = op.equals("getTask");
		String id = str(a, "taskId");
		boolean guarded = !reading
				&& (!Set.of("createTask", "claimTask").contains(op) || (actor.equals(TigerTeamModel.OPERATOR_ACTOR)
						&& op.equals("createTask") && a.containsKey("taskHistoryId")));
		boolean stale = guarded && !state.history().equals(str(a, "taskHistoryId"));
		Task t = id.isEmpty() ? null : (stale || guarded && actor.equals(TigerTeamModel.OPERATOR_ACTOR))
				? tasks.get(uuid(id)) : get(id, reading);
		if (guarded && actor.equals(TigerTeamModel.OPERATOR_ACTOR) && !id.isEmpty() && t == null) {
			conflict(out, "Task no longer exists. Reload the board.");
			return out;
		}
		if (!stale && !Set.of("createTask", "reorderTasks", "claimTask").contains(op))
			require(t != null, "Task ID required");
		if (stale && t == null)
			out.put("heldNow", false);
		if (op.equals("claimTask"))
			out.put("workerLoopHint", HINT);
		if (reading) {
			/* Read the current snapshot without mutation. */} else if (!writable)
			conflict(out, "Task data is read-only while a majority and task history are being established");
		else if (stale)
			conflict(out, "Task history changed. Read the task and check ownership before retrying.");
		else if (Set.of("updateTask", "transferTask").contains(op) && number(a, "expectedRevision") != t.revision)
			conflict(out, "Task revision changed");
		else {
			switch (op) {
			case "createTask" -> t = create(a);
			case "updateTask" -> update(t, a);
			case "transferTask" -> transfer(t, a, out);
			case "reorderTasks" -> reorder(a, out);
			case "claimTask" -> {
				reconcile();
				t = claim(t, out);
			}
			case "reportTask" -> report(t, a, out);
			default -> throw new IllegalArgumentException("Unsupported task operation");
			}
			if (!out.containsKey("conflict"))
				reconcile();
		}
		if (t != null) {
			out.putAll(obj("taskId", t.taskId, "task", view(t, true), "heldNow", mine(t)));
			if (mine(t)) {
				out.put("claimId", t.claim.get("claimId"));
				out.put("nextReportDue", Instant.parse(str(t.claim, "lastProgressAt")).plusSeconds(900).toString());
			}
			diagnostics(t, out, false);
		}
		return out;
	}
}
