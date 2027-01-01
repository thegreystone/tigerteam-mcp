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

import static org.junit.jupiter.api.Assertions.*;

import org.junit.jupiter.api.Test;

import se.hirt.mcp.tigerteam.TigerTeamModel.ClusterVoter;
import se.hirt.mcp.tigerteam.TigerTeamModel.NodeHeartbeatRequest;

/** Which process of a machine adds its store to the voters of a Hub before 0.8.0. */
class LanPortRegistrationTest extends ClusterTestNodes {
	private static String address(Node hub, Node of) {
		return hub.store.listClusterVoters().stream()
				.filter(v -> v.storageInstanceId().equals(of.store.storageInstanceId())).findFirst()
				.map(ClusterVoter::clusterUrl).orElse(null);
	}

	/** The last heartbeat of the machine, if it came from this process. */
	private static NodeHeartbeatRequest beat(Node hub, Node by) {
		by.cluster.sendOrRecordHeartbeat();
		var beat = hub.beats.get(by.store.storageInstanceId());
		return beat.nodeId().equals(by.cluster.nodeId()) ? beat : null;
	}

	@Test
	void aProcessWithoutThePortLeavesTheFirstRegistrationToItsSibling() throws Exception {
		var n = cluster(2);
		Node hub = n[0], owner = n[1];
		hub.support = CarryOver.CARRIES_TASKS;
		try (var c = hub.store.openConnection();
				var ps = c.prepareStatement("DELETE FROM cluster_voters WHERE storage_instance_id=?")) {
			ps.setString(1, owner.store.storageInstanceId());
			assertEquals(1, ps.executeUpdate());
		}
		hub.start();
		hub.serve();
		var sibling = new Node(2, 1);
		nodes.add(sibling);
		// The owner of the port cannot report yet.
		cut.add("1>0");
		cut.add("2>0");
		sibling.start();
		var without = TigerTeamClusterService.class.getDeclaredField("withoutLanPort");
		without.setAccessible(true);
		without.set(sibling.cluster, true);
		cut.remove("2>0");
		hub.post("one");
		joined(hub, sibling);
		for (int i = 0; i < 5; i++) {
			assertNull(beat(hub, sibling).stateVersion());
			assertNull(address(hub, owner));
		}
		sibling.write("it works as a Spoke");
		assertTrue(hub.has("it works as a Spoke"));

		cut.clear();
		owner.start();
		await("the owner was not added", 20, () -> owner.url.equals(address(hub, owner)));
		// Only the first registration is left to it. Later changes of the voters can wait for this report.
		await("nothing reported", 10, () -> {
			// The owner reports too, so this may need another try.
			var beat = beat(hub, sibling);
			return beat != null && beat.stateVersion() != null;
		});
		assertEquals(owner.url, address(hub, owner));
	}
}
