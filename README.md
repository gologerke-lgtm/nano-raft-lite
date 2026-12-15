# nano-raft-lite

Zero-dependency Raft consensus state machine and deterministic network partition simulator for Node.js.

## Features

- **Leader Election & Term Safety:** Randomized election timeouts, monotonic `currentTerm`, single-vote-per-term enforcement, and up-to-date log checks (`RequestVote`).
- **Log Replication & Conflict Truncation:** `AppendEntries` consistency checks (`prevLogIndex`, `prevLogTerm`), automatic suffix truncation on divergence, and Figure 8 current-term majority commit advancement.
- **Deterministic Fault Simulator (`RaftCluster`):** Seeded PRNG tick runner supporting node isolation, asymmetric/symmetric partitions, split-brain rollback verification, and `KVStateMachine` convergence.

## Quick Start

    npm test
    npm run demo

## Example

    import { RaftCluster } from './index.js';

    const cluster = new RaftCluster(['n1', 'n2', 'n3', 'n4', 'n5'], { seed: 42 });
    const leader = cluster.waitForLeader();

    cluster.propose({ op: 'SET', key: 'hello', value: 'raft' });
    cluster.step(3);
    console.log(cluster.stateMachines.get('n5').get('hello')); // 'raft'
