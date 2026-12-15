import test from 'node:test';
import assert from 'node:assert/strict';
import { RaftCluster } from './cluster.js';
import { Role } from './raft.js';

test('5-node cluster elects a leader and replicates KV state across all nodes', () => {
  const cluster = new RaftCluster(['n1', 'n2', 'n3', 'n4', 'n5'], { seed: 42 });
  const leader = cluster.waitForLeader();
  assert.ok(leader);

  assert.equal(cluster.propose({ op: 'SET', key: 'region', value: 'ke-nairobi' }).ok, true);
  assert.equal(cluster.propose({ op: 'SET', key: 'temp', value: 'x' }).ok, true);
  assert.equal(cluster.propose({ op: 'DEL', key: 'temp' }).ok, true);

  // Advance one heartbeat interval so non-quorum followers receive updated leaderCommit
  cluster.step(3);

  for (const id of cluster.nodeIds) {
    const sm = cluster.stateMachines.get(id);
    assert.equal(sm.get('region'), 'ke-nairobi');
    assert.equal(sm.get('temp'), undefined);
  }
});

test('Isolating the leader triggers failover and prevents split-brain commits', () => {
  const cluster = new RaftCluster(['n1', 'n2', 'n3', 'n4', 'n5'], { seed: 99 });
  const oldLeader = cluster.waitForLeader();

  assert.equal(cluster.propose({ op: 'SET', key: 'k1', value: 'v1' }).ok, true);

  // Isolate oldLeader from the other 4 nodes
  cluster.isolate(oldLeader.id);

  // Old leader cannot commit new writes without a quorum
  const staleWrite = oldLeader.propose({ op: 'SET', key: 'ghost', value: 'uncommitted' });
  assert.equal(staleWrite.ok, true);
  cluster.step(5);
  assert.equal(oldLeader.commitIndex, 1, 'Isolated leader must not advance commitIndex');

  // Majority partition elects a new leader in a higher term
  cluster.step(30);
  const activeLeaders = cluster.getLeaders().filter((n) => n.id !== oldLeader.id);
  assert.equal(activeLeaders.length, 1);
  const newLeader = activeLeaders[0];
  assert.ok(newLeader.currentTerm > oldLeader.currentTerm);

  // Commit a new entry on the new leader
  const res = newLeader.propose({ op: 'SET', key: 'k2', value: 'v2' });
  assert.equal(res.ok, true);
  cluster.step(10);
  assert.equal(newLeader.commitIndex, 2);

  // Heal network: oldLeader steps down, truncates uncommitted 'ghost', and converges
  cluster.heal();
  cluster.step(15);

  assert.equal(oldLeader.role, Role.FOLLOWER);
  assert.equal(oldLeader.currentTerm, newLeader.currentTerm);

  for (const id of cluster.nodeIds) {
    const sm = cluster.stateMachines.get(id);
    assert.equal(sm.get('k1'), 'v1');
    assert.equal(sm.get('k2'), 'v2');
    assert.equal(sm.get('ghost'), undefined);
  }
});
