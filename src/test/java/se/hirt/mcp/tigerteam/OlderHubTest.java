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

import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Instant;
import java.util.List;
import java.util.concurrent.TimeUnit;

import org.junit.jupiter.api.Test;

import se.hirt.mcp.tigerteam.TigerTeamModel.ClusterSnapshot;
import se.hirt.mcp.tigerteam.TigerTeamMdnsService.DiscoveredPeer;

import static org.junit.jupiter.api.Assertions.*;

/** A Hub of this version meets one that knows neither terms nor rounds. */
class OlderHubTest extends ClusterTestNodes {
	/** Node 1 runs an older version and served alone. Its epoch is the higher one. */
	private Node[] apart(int size) throws Exception {
		var n = cluster(size);
		n[1].support = null;
		var rest = nodes.stream().filter(node -> node != n[1]).toList();
		separate(rest, List.of(n[1]));
		n[0].start();
		n[0].serve();
		n[1].start();
		n[1].store.allocateNextHubEpoch(40);
		n[1].serve();
		n[1].post("only there");
		assertTrue(n[1].epoch() > n[0].epoch());
		return n;
	}

	private static List<Path> saved(Node node) throws Exception {
		Path folder = node.dir.resolve("isolated-backups");
		if (!Files.isDirectory(folder))
			return List.of();
		try (var files = Files.list(folder)) {
			return files.filter(p -> p.getFileName().toString().startsWith("peer-")).toList();
		}
	}

	@Test
	void itFollowsAfterItsDataIsSavedHere() throws Exception {
		var n = apart(3);
		n[2].start();
		joined(n[0], n[2]);
		await("majority", 8, () -> n[0].store.hasLiveVoterMajority(System.currentTimeMillis()));
		n[0].post("from the majority");
		String older = n[1].cluster.nodeId();
		long epoch = n[1].epoch();
		cut.clear();
		joined(n[0], n[1], n[2]);
		assertTrue(n[0].epoch() > epoch);
		assertFalse(n[1].has("only there"));
		var files = saved(n[0]);
		assertEquals(1, files.size());
		assertTrue(files.getFirst().getFileName().toString().startsWith("peer-" + older + "-"));
		var snapshot = mapper.readValue(files.getFirst().toFile(), ClusterSnapshot.class);
		assertEquals(older, snapshot.hubNodeId());
		assertTrue(Files.readString(files.getFirst()).contains("only there"));
		assertEquals(files.getFirst().toString(),
				n[0].cluster.getLocalClusterStatus().historyCopies().getFirst().file());
	}

	@Test
	void nothingChangesUntilItsDataIsSaved() throws Exception {
		var n = apart(3);
		n[2].start();
		joined(n[0], n[2]);
		await("majority", 8, () -> n[0].store.hasLiveVoterMajority(System.currentTimeMillis()));
		long epoch = n[0].epoch();
		cut.clear();
		cut.add("0>1/api/cluster/snapshot");
		await("no reason shown", 10, () -> n[0].cluster.mergeNotice().contains("cannot save its data first"));
		assertEquals(epoch, n[0].epoch());
		assertTrue(n[0].hub() && n[1].hub());
		assertTrue(saved(n[0]).isEmpty());
		cut.clear();
		joined(n[0], n[1], n[2]);
		assertEquals(1, saved(n[0]).size());
	}

	@Test
	void aLoneHubFollowsAnOlderOneWithTheLongerHistory() throws Exception {
		var n = apart(2);
		n[1].post("and more");
		long epoch = n[1].epoch();
		cut.clear();
		joined(n[1], n[0]);
		assertEquals(epoch, n[1].epoch());
		assertTrue(n[0].has("only there"));
		assertTrue(saved(n[0]).isEmpty() && n[0].copies() == 0);
	}

	@Test
	void anOlderSpokeKeepsVotingForThisHub() throws Exception {
		var n = cluster(3);
		n[2].support = null;
		n[0].start();
		n[0].serve();
		n[1].start();
		n[2].start();
		joined(n[0], n[1], n[2]);
		n[0].halt();
		// The third store has no vote round support, but it still counts for a majority.
		await("no new Hub: " + state(), 20, () -> n[1].hub() || n[2].hub());
		var next = n[1].hub() ? n[1] : n[2];
		joined(next, next == n[1] ? n[2] : n[1]);
	}

	private static DiscoveredPeer advert(String node, long epoch, int protocol) {
		return new DiscoveredPeer(node, "HUB", epoch, 1, "", 9, "http://127.0.0.1:9", "", "", 120, false, Instant.now(),
				protocol, 1);
	}

	@Test
	void anAdvertAloneRaisesTheEpochOnlyWithinItsLimits() throws Exception {
		var n = cluster(3);
		n[0].start();
		n[0].serve();
		long lone = n[0].epoch();
		n[0].cluster.onMdnsPeerEvent(advert("earlier-2", lone + 20, 1));
		Thread.sleep(1200);
		assertEquals(lone, n[0].epoch(), "a Hub without a majority stays as it is");
		n[1].start();
		joined(n[0], n[1]);
		await("majority", 8, () -> n[0].store.hasLiveVoterMajority(System.currentTimeMillis()));

		long epoch = n[0].epoch();
		n[0].cluster.onMdnsPeerEvent(advert("a-stranger", epoch + 20, 1));
		n[0].cluster.onMdnsPeerEvent(advert("earlier-2", epoch + 500, 1));
		n[0].cluster.onMdnsPeerEvent(advert("earlier-2", epoch + 20, 2));
		Thread.sleep(1500);
		assertEquals(epoch, n[0].epoch(), "unknown, too far and newer Hubs do not count");

		n[0].cluster.onMdnsPeerEvent(advert("earlier-2", epoch + 20, 1));
		await("not above it: " + n[0].cluster.mergeNotice(), 10, () -> n[0].epoch() == epoch + 21);
		joined(n[0], n[1]);
		n[0].cluster.onMdnsPeerEvent(advert("earlier-2", epoch + 40, 1));
		TimeUnit.MILLISECONDS.sleep(1500);
		assertEquals(epoch + 21, n[0].epoch(), "only once in ten minutes");
	}
}
