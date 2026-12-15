import { RaftCluster } from './index.js';

const cluster = new RaftCluster(['n1', 'n2', 'n3', 'n4', 'n5'], { seed: 2026 });

console.log('1. Booting 5-node Raft cluster...');
const leader1 = cluster.waitForLeader();
console.log(`   Elected leader: ${leader1.id} (term ${leader1.currentTerm}) at tick ${cluster.ticks}`);

console.log('2. Replicating committed KV entries...');
cluster.propose({ op: 'SET', key: 'service', value: 'nano-raft-lite' });
cluster.propose({ op: 'SET', key: 'status', value: 'healthy' });
cluster.step(3);

console.log(`3. Isolating leader ${leader1.id} and injecting stale write...`);
cluster.isolate(leader1.id);
leader1.propose({ op: 'SET', key: 'split_brain', value: 'should_rollback' });
cluster.step(30);

const leader2 = cluster.getLeaders().find((n) => n.id !== leader1.id);
console.log(`   Failover complete -> New leader: ${leader2.id} (term ${leader2.currentTerm})`);

leader2.propose({ op: 'SET', key: 'failover', value: 'verified' });
cluster.step(10);

console.log('4. Healing network partition and verifying log convergence...');
cluster.heal();
cluster.step(15);

for (const id of cluster.nodeIds) {
  const node = cluster.nodes.get(id);
  const sm = cluster.stateMachines.get(id);
  console.log(
    `   [${id}] role=${node.role.padEnd(9)} term=${node.currentTerm} commit=${node.commitIndex} data=${JSON.stringify(Object.fromEntries(sm.data))}`
  );
}
console.log(`Total RPCs delivered: ${cluster.deliveredMessages}, dropped during partition: ${cluster.droppedMessages}`);
