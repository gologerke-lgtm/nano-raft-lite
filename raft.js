export const Role = Object.freeze({
  FOLLOWER: 'FOLLOWER',
  CANDIDATE: 'CANDIDATE',
  LEADER: 'LEADER',
});

export class RaftNode {
  constructor(id, peers, options = {}) {
    this.id = id;
    this.peers = peers.filter((p) => p !== id);
    this.clusterSize = this.peers.length + 1;
    this.quorum = Math.floor(this.clusterSize / 2) + 1;

    // Persistent state
    this.currentTerm = 0;
    this.votedFor = null;
    // 1-indexed log with dummy entry at index 0
    this.log = [{ term: 0, command: null }];

    // Volatile state
    this.role = Role.FOLLOWER;
    this.leaderId = null;
    this.commitIndex = 0;
    this.lastApplied = 0;
    this.appliedEntries = [];

    // Leader volatile state
    this.nextIndex = new Map();
    this.matchIndex = new Map();

    // Deterministic tick timers
    this.heartbeatInterval = options.heartbeatInterval ?? 3;
    this.minElectionTimeout = options.minElectionTimeout ?? 10;
    this.maxElectionTimeout = options.maxElectionTimeout ?? 20;
    this.rng = options.rng ?? Math.random;

    this.electionElapsed = 0;
    this.heartbeatElapsed = 0;
    this.electionTimeout = this.#nextElectionTimeout();
    this.votesReceived = new Set();

    // Outbound RPC messages queued for transport
    this.outbox = [];
  }

  #nextElectionTimeout() {
    const span = this.maxElectionTimeout - this.minElectionTimeout + 1;
    return this.minElectionTimeout + Math.floor(this.rng() * span);
  }

  get lastLogIndex() {
    return this.log.length - 1;
  }

  get lastLogTerm() {
    return this.log[this.lastLogIndex].term;
  }

  #stepDown(term, leaderId = null) {
    if (term > this.currentTerm) {
      this.currentTerm = term;
      this.votedFor = null;
    }
    this.role = Role.FOLLOWER;
    this.leaderId = leaderId;
    this.votesReceived.clear();
    this.electionElapsed = 0;
    this.electionTimeout = this.#nextElectionTimeout();
  }

  #applyCommitted() {
    while (this.lastApplied < this.commitIndex) {
      this.lastApplied += 1;
      const entry = this.log[this.lastApplied];
      this.appliedEntries.push({ index: this.lastApplied, term: entry.term, command: entry.command });
    }
  }

  tick() {
    if (this.role === Role.LEADER) {
      this.heartbeatElapsed += 1;
      if (this.heartbeatElapsed >= this.heartbeatInterval) {
        this.heartbeatElapsed = 0;
        this.#broadcastAppendEntries();
      }
      return;
    }

    this.electionElapsed += 1;
    if (this.electionElapsed >= this.electionTimeout) {
      this.startElection();
    }
  }

  startElection() {
    this.currentTerm += 1;
    this.role = Role.CANDIDATE;
    this.leaderId = null;
    this.votedFor = this.id;
    this.votesReceived = new Set([this.id]);
    this.electionElapsed = 0;
    this.electionTimeout = this.#nextElectionTimeout();

    if (this.votesReceived.size >= this.quorum) {
      this.#becomeLeader();
      return;
    }

    for (const peer of this.peers) {
      this.outbox.push({
        type: 'RequestVote',
        from: this.id,
        to: peer,
        term: this.currentTerm,
        candidateId: this.id,
        lastLogIndex: this.lastLogIndex,
        lastLogTerm: this.lastLogTerm,
      });
    }
  }

  #becomeLeader() {
    this.role = Role.LEADER;
    this.leaderId = this.id;
    this.heartbeatElapsed = 0;
    const nextIdx = this.lastLogIndex + 1;
    for (const peer of this.peers) {
      this.nextIndex.set(peer, nextIdx);
      this.matchIndex.set(peer, 0);
    }
    this.#broadcastAppendEntries();
  }

  propose(command) {
    if (this.role !== Role.LEADER) {
      return { ok: false, error: 'NOT_LEADER', leaderId: this.leaderId };
    }
    const index = this.lastLogIndex + 1;
    this.log.push({ term: this.currentTerm, command });
    if (this.quorum === 1) {
      this.commitIndex = index;
      this.#applyCommitted();
    } else {
      this.#broadcastAppendEntries();
    }
    return { ok: true, index, term: this.currentTerm };
  }

  #broadcastAppendEntries() {
    for (const peer of this.peers) {
      const nextIdx = this.nextIndex.get(peer) ?? this.lastLogIndex + 1;
      const prevLogIndex = nextIdx - 1;
      const prevLogTerm = this.log[prevLogIndex]?.term ?? 0;
      const entries = this.log.slice(nextIdx).map((e) => ({ ...e }));

      this.outbox.push({
        type: 'AppendEntries',
        from: this.id,
        to: peer,
        term: this.currentTerm,
        leaderId: this.id,
        prevLogIndex,
        prevLogTerm,
        entries,
        leaderCommit: this.commitIndex,
      });
    }
  }

  #advanceCommitIndex() {
    for (let n = this.lastLogIndex; n > this.commitIndex; n--) {
      if (this.log[n].term !== this.currentTerm) continue;
      let replicated = 1; // self
      for (const peer of this.peers) {
        if ((this.matchIndex.get(peer) ?? 0) >= n) replicated += 1;
      }
      if (replicated >= this.quorum) {
        this.commitIndex = n;
        this.#applyCommitted();
        break;
      }
    }
  }

  receive(msg) {
    if (msg.term > this.currentTerm) {
      this.#stepDown(msg.term, msg.type === 'AppendEntries' ? msg.leaderId : null);
    }

    switch (msg.type) {
      case 'RequestVote':
        return this.#handleRequestVote(msg);
      case 'RequestVoteReply':
        return this.#handleRequestVoteReply(msg);
      case 'AppendEntries':
        return this.#handleAppendEntries(msg);
      case 'AppendEntriesReply':
        return this.#handleAppendEntriesReply(msg);
      default:
        throw new Error(`Unknown RPC type: ${msg.type}`);
    }
  }

  #handleRequestVote(msg) {
    let voteGranted = false;
    const logUpToDate =
      msg.lastLogTerm > this.lastLogTerm ||
      (msg.lastLogTerm === this.lastLogTerm && msg.lastLogIndex >= this.lastLogIndex);

    if (
      msg.term === this.currentTerm &&
      (this.votedFor === null || this.votedFor === msg.candidateId) &&
      logUpToDate
    ) {
      this.votedFor = msg.candidateId;
      this.electionElapsed = 0;
      voteGranted = true;
    }

    this.outbox.push({
      type: 'RequestVoteReply',
      from: this.id,
      to: msg.from,
      term: this.currentTerm,
      voteGranted,
    });
  }

  #handleRequestVoteReply(msg) {
    if (this.role !== Role.CANDIDATE || msg.term !== this.currentTerm) return;
    if (msg.voteGranted) {
      this.votesReceived.add(msg.from);
      if (this.votesReceived.size >= this.quorum) {
        this.#becomeLeader();
      }
    }
  }

  #handleAppendEntries(msg) {
    if (msg.term < this.currentTerm) {
      this.outbox.push({
        type: 'AppendEntriesReply',
        from: this.id,
        to: msg.from,
        term: this.currentTerm,
        success: false,
        matchIndex: 0,
      });
      return;
    }

    // Valid leader in currentTerm: reset election timer and step down if Candidate
    if (this.role !== Role.FOLLOWER || this.leaderId !== msg.leaderId) {
      this.#stepDown(msg.term, msg.leaderId);
    } else {
      this.electionElapsed = 0;
    }

    // Consistency check at prevLogIndex
    if (
      msg.prevLogIndex > this.lastLogIndex ||
      this.log[msg.prevLogIndex].term !== msg.prevLogTerm
    ) {
      this.outbox.push({
        type: 'AppendEntriesReply',
        from: this.id,
        to: msg.from,
        term: this.currentTerm,
        success: false,
        matchIndex: 0,
      });
      return;
    }

    // Append new entries, truncating conflicting suffix if needed
    let idx = msg.prevLogIndex + 1;
    for (const entry of msg.entries) {
      if (idx <= this.lastLogIndex && this.log[idx].term !== entry.term) {
        this.log.length = idx;
      }
      if (idx > this.lastLogIndex) {
        this.log.push({ term: entry.term, command: entry.command });
      }
      idx += 1;
    }

    const lastNewIndex = msg.prevLogIndex + msg.entries.length;
    if (msg.leaderCommit > this.commitIndex) {
      this.commitIndex = Math.min(msg.leaderCommit, this.lastLogIndex);
      this.#applyCommitted();
    }

    this.outbox.push({
      type: 'AppendEntriesReply',
      from: this.id,
      to: msg.from,
      term: this.currentTerm,
      success: true,
      matchIndex: lastNewIndex,
    });
  }

  #handleAppendEntriesReply(msg) {
    if (this.role !== Role.LEADER || msg.term !== this.currentTerm) return;

    if (msg.success) {
      const prevMatch = this.matchIndex.get(msg.from) ?? 0;
      const newMatch = Math.max(prevMatch, msg.matchIndex);
      this.matchIndex.set(msg.from, newMatch);
      this.nextIndex.set(msg.from, newMatch + 1);
      this.#advanceCommitIndex();
    } else {
      const currentNext = this.nextIndex.get(msg.from) ?? 1;
      this.nextIndex.set(msg.from, Math.max(1, currentNext - 1));
    }
  }
}
