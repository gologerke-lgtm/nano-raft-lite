import test from 'node:test';
import assert from 'node:assert/strict';
import { RaftNode, Role } from './raft.js';

function deliverAll(nodes) {
  const byId = new Map(nodes.map((n) => [n.id, n]));
  let delivered = 0;
  let progress = true;
  while (progress) {
    progress = false;
    for (const node of nodes) {
      while (node.outbox.length > 0) {
        const msg = node.outbox.shift();
        const target = byId.get(msg.to);
        if (target) {
          target.receive(msg);
          delivered += 1;
          progress = true;
        }
      }
    }
  }
  return delivered;
}

test('3-node election elects a single leader and replicates commands to quorum', () => {
  const ids = ['n1', 'n2', 'n3'];
  const n1 = new RaftNode('n1', ids, { minElectionTimeout: 5, maxElectionTimeout: 5 });
  const n2 = new RaftNode('n2', ids, { minElectionTimeout: 15, maxElectionTimeout: 15 });
  const n3 = new RaftNode('n3', ids, { minElectionTimeout: 20, maxElectionTimeout: 20 });
  const nodes = [n1, n2, n3];

  for (let i = 0; i < 5; i++) {
    for (const n of nodes) n.tick();
  }
  deliverAll(nodes);

  assert.equal(n1.role, Role.LEADER);
  assert.equal(n2.role, Role.FOLLOWER);
  assert.equal(n3.role, Role.FOLLOWER);

  const res = n1.propose({ op: 'SET', key: 'x', value: 42 });
  assert.equal(res.ok, true);
  assert.equal(res.index, 1);

  // Replicate entry + follow-up heartbeat carrying updated leaderCommit
  deliverAll(nodes);
  for (let i = 0; i < 3; i++) n1.tick();
  deliverAll(nodes);

  for (const n of nodes) {
    assert.equal(n.commitIndex, 1);
    assert.deepEqual(n.appliedEntries, [{ index: 1, term: 1, command: { op: 'SET', key: 'x', value: 42 } }]);
  }
});

test('Election safety rejects candidates with stale logs', () => {
  const ids = ['n1', 'n2', 'n3'];
  const voter = new RaftNode('n1', ids);
  voter.currentTerm = 2;
  voter.log.push({ term: 2, command: 'latest' });

  // Candidate has higher term (3) but older lastLogTerm (1)
  voter.receive({
    type: 'RequestVote',
    from: 'n2',
    to: 'n1',
    term: 3,
    candidateId: 'n2',
    lastLogIndex: 5,
    lastLogTerm: 1,
  });

  const reply = voter.outbox.shift();
  assert.equal(reply.type, 'RequestVoteReply');
  assert.equal(reply.voteGranted, false);
  assert.equal(voter.currentTerm, 3);
});
