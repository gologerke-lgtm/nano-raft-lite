import { RaftNode, Role } from './raft.js';

export class KVStateMachine {
  constructor() {
    this.data = new Map();
    this.appliedIndex = 0;
  }

  apply(entry) {
    if (entry.index <= this.appliedIndex) return;
    const cmd = entry.command;
    if (cmd && cmd.op === 'SET') {
      this.data.set(cmd.key, cmd.value);
    } else if (cmd && cmd.op === 'DEL') {
      this.data.delete(cmd.key);
    }
    this.appliedIndex = entry.index;
  }

  get(key) {
    return this.data.get(key);
  }
}

export class RaftCluster {
  constructor(nodeIds, options = {}) {
    this.nodeIds = [...nodeIds];
    this.nodes = new Map();
    this.stateMachines = new Map();
    this.blockedLinks = new Set(); // "from->to"
    this.ticks = 0;
    this.droppedMessages = 0;
    this.deliveredMessages = 0;

    // Seeded deterministic PRNG (Mulberry32) if seed is provided
    let seed = options.seed ?? 1337;
    const rng = options.rng ?? (() => {
      seed |= 0;
      seed = (seed + 0x6d2b79f5) | 0;
      let t = Math.imul(seed ^ (seed >>> 15), 1 | seed);
      t = (t + Math.imul(t ^ (t >>> 7), 61 | t)) ^ t;
      return ((t ^ (t >>> 14)) >>> 0) / 4294967296;
    });

    for (const id of this.nodeIds) {
      this.nodes.set(id, new RaftNode(id, this.nodeIds, { ...options, rng }));
      this.stateMachines.set(id, new KVStateMachine());
    }
  }

  #linkKey(from, to) {
    return `${from}->${to}`;
  }

  isolate(nodeId) {
    for (const other of this.nodeIds) {
      if (other !== nodeId) {
        this.blockedLinks.add(this.#linkKey(nodeId, other));
        this.blockedLinks.add(this.#linkKey(other, nodeId));
      }
    }
  }

  partition(groupA, groupB) {
    for (const a of groupA) {
      for (const b of groupB) {
        this.blockedLinks.add(this.#linkKey(a, b));
        this.blockedLinks.add(this.#linkKey(b, a));
      }
    }
  }

  heal() {
    this.blockedLinks.clear();
  }

  getLeader() {
    const leaders = [];
    for (const node of this.nodes.values()) {
      if (node.role === Role.LEADER) leaders.push(node);
    }
    if (leaders.length === 0) return null;
    // If a stale partitioned leader still thinks it's leader, pick highest term
    leaders.sort((a, b) => b.currentTerm - a.currentTerm);
    return leaders[0];
  }

  getLeaders() {
    return Array.from(this.nodes.values()).filter((n) => n.role === Role.LEADER);
  }

  drainOutboxes() {
    let progress = true;
    while (progress) {
      progress = false;
      for (const node of this.nodes.values()) {
        while (node.outbox.length > 0) {
          const msg = node.outbox.shift();
          if (this.blockedLinks.has(this.#linkKey(msg.from, msg.to))) {
            this.droppedMessages += 1;
            continue;
          }
          const target = this.nodes.get(msg.to);
          if (target) {
            target.receive(msg);
            this.deliveredMessages += 1;
            progress = true;
          }
        }
      }
    }

    // Sync any newly committed log entries into each node's KVStateMachine
    for (const [id, node] of this.nodes.entries()) {
      const sm = this.stateMachines.get(id);
      for (const entry of node.appliedEntries) {
        sm.apply(entry);
      }
    }
  }

  step(ticks = 1) {
    for (let i = 0; i < ticks; i++) {
      this.ticks += 1;
      for (const node of this.nodes.values()) {
        node.tick();
      }
      this.drainOutboxes();
    }
  }

  waitForLeader(maxTicks = 200) {
    for (let i = 0; i < maxTicks; i++) {
      this.step(1);
      const leader = this.getLeader();
      if (leader) return leader;
    }
    throw new Error(`No leader elected within ${maxTicks} ticks`);
  }

  propose(command, maxTicks = 50) {
    const leader = this.getLeader();
    if (!leader) return { ok: false, error: 'NO_LEADER' };

    const res = leader.propose(command);
    if (!res.ok) return res;

    for (let i = 0; i < maxTicks; i++) {
      this.step(1);
      if (leader.commitIndex >= res.index) {
        return { ok: true, index: res.index, term: res.term, leaderId: leader.id };
      }
    }
    return { ok: false, error: 'COMMIT_TIMEOUT', index: res.index };
  }
}
