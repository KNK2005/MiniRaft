const express = require('express');
const axios = require('axios');
const fs = require('fs');
const path = require('path');

axios.defaults.headers.common['ngrok-skip-browser-warning'] = 'true';

const app = express();
app.use(express.json({ limit: '2mb' }));

function loadRootEnv() {
  const envPath = path.resolve(__dirname, '../.env');
  if (!fs.existsSync(envPath)) {
    return;
  }

  const lines = fs.readFileSync(envPath, 'utf8').split(/\r?\n/);
  for (const rawLine of lines) {
    const line = rawLine.trim();
    if (!line || line.startsWith('#')) {
      continue;
    }

    const eqIndex = line.indexOf('=');
    if (eqIndex <= 0) {
      continue;
    }

    const key = line.slice(0, eqIndex).trim();
    if (!/^[A-Z0-9_]+$/.test(key) || Object.prototype.hasOwnProperty.call(process.env, key)) {
      continue;
    }

    let value = line.slice(eqIndex + 1).trim();
    if (
      (value.startsWith('"') && value.endsWith('"')) ||
      (value.startsWith("'") && value.endsWith("'"))
    ) {
      value = value.slice(1, -1);
    }

    process.env[key] = value;
  }
}

function inferReplicaIdFromPath() {
  const folder = String(path.basename(__dirname || '')).toLowerCase();
  return /^replica\d+$/.test(folder) ? folder : null;
}

function defaultPortForNode(nodeId) {
  const match = String(nodeId || '').toLowerCase().match(/^replica(\d+)$/);
  if (!match) {
    return 5001;
  }
  return 5000 + Number(match[1]);
}

loadRootEnv();

function normalizeHttpUrl(value) {
  if (!value) {
    return null;
  }
  const cleaned = String(value).trim();
  if (!cleaned) {
    return null;
  }
  if (/^https?:\/\//i.test(cleaned)) {
    return cleaned.replace(/\/$/, '');
  }
  return `http://${cleaned.replace(/\/$/, '')}`;
}

function parsePeerEndpoints(raw) {
  const seen = new Set();
  return String(raw || '')
    .split(',')
    .map((item) => item.trim())
    .filter(Boolean)
    .map((item) => {
      const eqIndex = item.indexOf('=');
      if (eqIndex > 0) {
        const nodeId = item.slice(0, eqIndex).trim();
        const url = normalizeHttpUrl(item.slice(eqIndex + 1));
        if (nodeId && url) {
          return { nodeId, url };
        }
      }

      const atIndex = item.indexOf('@');
      if (atIndex > 0) {
        const nodeId = item.slice(0, atIndex).trim();
        const url = normalizeHttpUrl(item.slice(atIndex + 1));
        if (nodeId && url) {
          return { nodeId, url };
        }
      }

      const url = normalizeHttpUrl(item);
      if (!url) {
        return null;
      }
      return { nodeId: null, url };
    })
    .filter((entry) => {
      if (!entry || seen.has(entry.url)) {
        return false;
      }
      seen.add(entry.url);
      return true;
    });
}

const inferredReplicaId = inferReplicaIdFromPath();
const NODE_ID = process.env.REPLICA_ID || process.env.NODE_ID || inferredReplicaId || 'replica1';
const NODE_ID_ENV_PREFIX = String(NODE_ID).toUpperCase();

const PORT = Number(process.env.PORT || defaultPortForNode(NODE_ID));
const SELF_URL = normalizeHttpUrl(
  process.env.REPLICA_URL || process.env.SELF_URL || process.env[`${NODE_ID_ENV_PREFIX}_URL`] || ''
);
const GATEWAY_URL = normalizeHttpUrl(process.env.GATEWAY_URL || '');

const HEARTBEAT_INTERVAL_MS = Number(process.env.HEARTBEAT_INTERVAL_MS || 150);
const ELECTION_TIMEOUT_MIN_MS = Number(process.env.ELECTION_TIMEOUT_MIN_MS || 500);
const ELECTION_TIMEOUT_MAX_MS = Number(process.env.ELECTION_TIMEOUT_MAX_MS || 800);
const QUORUM_LOSS_TOLERANCE = Number(process.env.QUORUM_LOSS_TOLERANCE || 4);

const RPC_TIMEOUT_MS = Number(process.env.RPC_TIMEOUT_MS || 600);
const RPC_RETRIES = Number(process.env.RPC_RETRIES || 2);

const parsedPeers = parsePeerEndpoints(
  process.env.PEER_URLS ||
    process.env.PEERS ||
    process.env[`${NODE_ID_ENV_PREFIX}_PEER_URLS`] ||
    ''
);
const PEERS = parsedPeers.filter((peer) => {
  if (peer.nodeId && peer.nodeId === NODE_ID) {
    return false;
  }
  if (SELF_URL && peer.url === SELF_URL) {
    return false;
  }
  return true;
});
const CLUSTER_SIZE = Number(process.env.CLUSTER_SIZE || PEERS.length + 1);

let role = 'follower';
let currentTerm = 0;
let votedFor = null;
let leaderId = null;

let logEntries = [];
let commitIndex = -1;

let electionTimer = null;
let heartbeatTimer = null;
let consecutiveQuorumLosses = 0;

const partitionState = {
  isolated: false,
  blockedPeers: new Set()
};

function majority() {
  return Math.floor(CLUSTER_SIZE / 2) + 1;
}

function sleep(ms) {
  return new Promise((resolve) => setTimeout(resolve, ms));
}

function logEvent(eventType, detail, extra = {}) {
  const payload = {
    ts: new Date().toISOString(),
    nodeId: NODE_ID,
    role,
    term: currentTerm,
    eventType,
    detail,
    ...extra
  };
  console.log(JSON.stringify(payload));
}

function getElectionTimeout() {
  const span = ELECTION_TIMEOUT_MAX_MS - ELECTION_TIMEOUT_MIN_MS;
  return ELECTION_TIMEOUT_MIN_MS + Math.floor(Math.random() * (span + 1));
}

function clearHeartbeatLoop() {
  if (heartbeatTimer) {
    clearInterval(heartbeatTimer);
    heartbeatTimer = null;
  }
}

function resetElectionTimer() {
  if (electionTimer) {
    clearTimeout(electionTimer);
  }

  electionTimer = setTimeout(() => {
    if (role !== 'leader') {
      startElection().catch((err) => {
        logEvent('ELECTION_ERROR', err.message || 'election failed');
      });
    }
  }, getElectionTimeout());
}

function becomeFollower(term, nextLeaderId = null) {
  const previousTerm = currentTerm;
  const previousRole = role;

  if (term > currentTerm) {
    currentTerm = term;
    votedFor = null;
  }

  role = 'follower';
  leaderId = nextLeaderId || leaderId;
  consecutiveQuorumLosses = 0;
  clearHeartbeatLoop();
  resetElectionTimer();

  if (previousRole !== 'follower' || previousTerm !== currentTerm) {
    logEvent('STATE_CHANGE', 'transitioned to follower', {
      previousRole,
      previousTerm,
      leaderId
    });
  }
}

function lastLogTerm() {
  if (logEntries.length === 0) {
    return 0;
  }
  return logEntries[logEntries.length - 1].term;
}

function candidateLogIsUpToDate(candidateLastIndex, candidateLastTerm) {
  const myLastIndex = logEntries.length - 1;
  const myLastTerm = lastLogTerm();

  if (candidateLastTerm !== myLastTerm) {
    return candidateLastTerm > myLastTerm;
  }

  return candidateLastIndex >= myLastIndex;
}

function peerNodeId(peer) {
  if (peer.nodeId) {
    return peer.nodeId;
  }
  const cleaned = peer.url.replace(/^https?:\/\//, '');
  return cleaned.split('/')[0].split(':')[0];
}

function peerLabel(peer) {
  return peerNodeId(peer) || peer.url;
}

function inferSenderNodeId(reqBody, headers) {
  return (
    headers['x-node-id'] ||
    reqBody?.candidateId ||
    reqBody?.leaderId ||
    reqBody?.requesterId ||
    null
  );
}

function isSenderBlocked(senderId) {
  return Boolean(senderId) && partitionState.blockedPeers.has(String(senderId));
}

function isOutboundBlocked(peer) {
  if (partitionState.isolated) {
    return true;
  }
  return partitionState.blockedPeers.has(peerNodeId(peer));
}

function setPartition(isolated, blockedPeers) {
  partitionState.isolated = Boolean(isolated);
  partitionState.blockedPeers = new Set(
    Array.isArray(blockedPeers) ? blockedPeers.map((x) => String(x).trim()).filter(Boolean) : []
  );
}

function rpcRejectedByPartition(req, res) {
  const senderId = inferSenderNodeId(req.body, req.headers);
  if (partitionState.isolated || isSenderBlocked(senderId)) {
    return res.status(503).json({
      success: false,
      error: 'partitioned',
      nodeId: NODE_ID,
      isolated: partitionState.isolated,
      blockedPeers: Array.from(partitionState.blockedPeers)
    });
  }
  return null;
}

function shouldRetryAxiosError(err) {
  if (!err) {
    return false;
  }
  if (!err.response) {
    return true;
  }
  return err.response.status >= 500;
}

async function rpcPost(url, payload, timeout = RPC_TIMEOUT_MS, retries = RPC_RETRIES, headers = {}) {
  let lastErr = null;

  for (let attempt = 0; attempt <= retries; attempt += 1) {
    try {
      return await axios.post(url, payload, {
        timeout,
        headers: {
          'x-node-id': NODE_ID,
          ...headers
        }
      });
    } catch (err) {
      lastErr = err;
      if (attempt === retries || !shouldRetryAxiosError(err)) {
        throw err;
      }
      await sleep(70 * (attempt + 1));
    }
  }

  throw lastErr || new Error('rpc-post-failed');
}

async function rpcGet(url, timeout = RPC_TIMEOUT_MS, retries = RPC_RETRIES, headers = {}) {
  let lastErr = null;

  for (let attempt = 0; attempt <= retries; attempt += 1) {
    try {
      return await axios.get(url, {
        timeout,
        headers: {
          'x-node-id': NODE_ID,
          ...headers
        }
      });
    } catch (err) {
      lastErr = err;
      if (attempt === retries || !shouldRetryAxiosError(err)) {
        throw err;
      }
      await sleep(70 * (attempt + 1));
    }
  }

  throw lastErr || new Error('rpc-get-failed');
}

async function sendRequestVote(peer, payload) {
  if (isOutboundBlocked(peer)) {
    return { voteGranted: false, unreachable: true, term: currentTerm };
  }

  try {
    const res = await rpcPost(`${peer.url}/request-vote`, payload, 450, 1);
    return res.data;
  } catch (_err) {
    return { voteGranted: false, unreachable: true, term: currentTerm };
  }
}

async function becomeLeader() {
  role = 'leader';
  leaderId = NODE_ID;
  consecutiveQuorumLosses = 0;

  if (electionTimer) {
    clearTimeout(electionTimer);
    electionTimer = null;
  }

  logEvent('LEADER_ELECTED', 'became leader', {
    quorum: majority(),
    peers: PEERS.length
  });

  clearHeartbeatLoop();
  heartbeatTimer = setInterval(() => {
    sendHeartbeats().catch((err) => {
      logEvent('HEARTBEAT_ERROR', err.message || 'heartbeat loop failed');
    });
  }, HEARTBEAT_INTERVAL_MS);

  await sendHeartbeats();
}

async function startElection() {
  role = 'candidate';
  currentTerm += 1;
  votedFor = NODE_ID;
  leaderId = null;

  const electionTerm = currentTerm;
  let votes = 1;

  logEvent('ELECTION_STARTED', 'starting election', {
    electionTerm,
    lastLogIndex: logEntries.length - 1,
    lastLogTerm: lastLogTerm()
  });

  resetElectionTimer();

  const payload = {
    term: electionTerm,
    candidateId: NODE_ID,
    lastLogIndex: logEntries.length - 1,
    lastLogTerm: lastLogTerm()
  };

  const results = await Promise.all(PEERS.map((peer) => sendRequestVote(peer, payload)));

  for (const result of results) {
    if (result.term > currentTerm) {
      logEvent('TERM_UPDATED', 'higher term discovered during election', {
        discoveredTerm: result.term
      });
      becomeFollower(result.term);
      return;
    }

    if (result.voteGranted && role === 'candidate' && currentTerm === electionTerm) {
      votes += 1;
    }
  }

  if (role === 'candidate' && currentTerm === electionTerm && votes >= majority()) {
    await becomeLeader();
    return;
  }

  if (role === 'candidate') {
    logEvent('ELECTION_SPLIT', 'split vote or no quorum, retrying', {
      electionTerm,
      votes,
      required: majority()
    });
  }
}

async function sendHeartbeats() {
  if (role !== 'leader') {
    return;
  }

  let acks = 1;

  await Promise.all(
    PEERS.map(async (peer) => {
      if (isOutboundBlocked(peer)) {
        return;
      }

      try {
        const res = await rpcPost(
          `${peer.url}/heartbeat`,
          {
            term: currentTerm,
            leaderId: NODE_ID,
            leaderCommit: commitIndex
          },
          450,
          1
        );

        if (res.data.term > currentTerm) {
          logEvent('TERM_UPDATED', 'higher term observed during heartbeat', {
            discoveredTerm: res.data.term,
            from: peerLabel(peer)
          });
          becomeFollower(res.data.term, res.data.leaderId || null);
          return;
        }

        acks += 1;

        const followerCommitIndex = Number(res.data.commitIndex ?? -1);
        if (Number.isFinite(followerCommitIndex) && followerCommitIndex < commitIndex) {
          await pushSyncToFollower(peer, followerCommitIndex + 1);
        }
      } catch (_err) {
        logEvent('HEARTBEAT_MISSED', 'heartbeat failed to peer', {
          peer: peerLabel(peer)
        });
      }
    })
  );

  if (role !== 'leader') {
    return;
  }

  if (acks >= majority()) {
    consecutiveQuorumLosses = 0;
    return;
  }

  consecutiveQuorumLosses += 1;
  logEvent('QUORUM_WARNING', 'insufficient heartbeat acknowledgements', {
    acks,
    required: majority(),
    missedCycles: consecutiveQuorumLosses,
    tolerance: QUORUM_LOSS_TOLERANCE
  });

  if (consecutiveQuorumLosses >= QUORUM_LOSS_TOLERANCE) {
    logEvent('QUORUM_LOST', 'lost quorum across consecutive heartbeat cycles', {
      acks,
      required: majority(),
      missedCycles: consecutiveQuorumLosses
    });
    becomeFollower(currentTerm, null);
  }
}

async function pushSyncToFollower(peer, fromIndex) {
  if (role !== 'leader' || isOutboundBlocked(peer)) {
    return;
  }

  const boundedFrom = Math.max(0, Number(fromIndex));
  const entries = logEntries.slice(boundedFrom, commitIndex + 1);

  if (entries.length === 0) {
    return;
  }

  try {
    await rpcPost(
      `${peer.url}/sync-log`,
      {
        apply: true,
        term: currentTerm,
        leaderId: NODE_ID,
        fromIndex: boundedFrom,
        leaderCommit: commitIndex,
        entries
      },
      800,
      1
    );

    logEvent('LOG_SYNC_PUSH', 'synced entries to follower', {
      peer: peerLabel(peer),
      fromIndex: boundedFrom,
      count: entries.length
    });
  } catch (_err) {
    logEvent('LOG_SYNC_ERROR', 'sync push failed', {
      peer: peerLabel(peer),
      fromIndex: boundedFrom
    });
  }
}

async function notifyGatewayCommitted(entry) {
  if (!GATEWAY_URL) {
    return;
  }

  try {
    await rpcPost(
      `${GATEWAY_URL}/committed-entry`,
      {
        entry,
        term: currentTerm,
        leaderId: NODE_ID
      },
      700,
      2,
      { 'x-node-id': NODE_ID }
    );
  } catch (_err) {
    logEvent('GATEWAY_NOTIFY_ERROR', 'failed to notify gateway of committed entry', {
      index: entry.index
    });
  }
}

app.get('/status', (_req, res) => {
  res.json({
    nodeId: NODE_ID,
    role,
    currentTerm,
    votedFor,
    leaderId,
    logLength: logEntries.length,
    commitIndex,
    majority: majority(),
    peers: PEERS,
    partition: {
      isolated: partitionState.isolated,
      blockedPeers: Array.from(partitionState.blockedPeers)
    }
  });
});

app.get('/config', (_req, res) => {
  res.json({
    nodeId: NODE_ID,
    selfUrl: SELF_URL,
    gatewayUrl: GATEWAY_URL,
    peers: PEERS,
    clusterSize: CLUSTER_SIZE,
    heartbeatIntervalMs: HEARTBEAT_INTERVAL_MS,
    quorumLossTolerance: QUORUM_LOSS_TOLERANCE,
    electionTimeoutMinMs: ELECTION_TIMEOUT_MIN_MS,
    electionTimeoutMaxMs: ELECTION_TIMEOUT_MAX_MS
  });
});

app.get('/partition', (_req, res) => {
  res.json({
    nodeId: NODE_ID,
    isolated: partitionState.isolated,
    blockedPeers: Array.from(partitionState.blockedPeers)
  });
});

app.post('/admin/partition', (req, res) => {
  const { isolated = false, blockedPeers = [] } = req.body || {};
  setPartition(isolated, blockedPeers);

  logEvent('PARTITION_UPDATED', 'partition state updated', {
    isolated: partitionState.isolated,
    blockedPeers: Array.from(partitionState.blockedPeers)
  });

  res.json({
    success: true,
    nodeId: NODE_ID,
    isolated: partitionState.isolated,
    blockedPeers: Array.from(partitionState.blockedPeers)
  });
});

app.post('/request-vote', (req, res) => {
  const blocked = rpcRejectedByPartition(req, res);
  if (blocked) {
    return;
  }

  const { term, candidateId, lastLogIndex = -1, lastLogTerm = 0 } = req.body || {};

  if (term < currentTerm) {
    return res.json({ term: currentTerm, voteGranted: false });
  }

  if (term > currentTerm) {
    logEvent('TERM_UPDATED', 'observed higher term in vote request', {
      discoveredTerm: term,
      candidateId
    });
    becomeFollower(term);
  }

  const canVote = votedFor === null || votedFor === candidateId;
  const upToDate = candidateLogIsUpToDate(lastLogIndex, lastLogTerm);

  if (canVote && upToDate) {
    votedFor = candidateId;
    leaderId = null;
    resetElectionTimer();

    logEvent('VOTE_GRANTED', 'granted vote to candidate', {
      candidateId,
      voteTerm: term
    });

    return res.json({ term: currentTerm, voteGranted: true });
  }

  return res.json({ term: currentTerm, voteGranted: false });
});

app.post('/heartbeat', (req, res) => {
  const blocked = rpcRejectedByPartition(req, res);
  if (blocked) {
    return;
  }

  const { term, leaderId: incomingLeaderId, leaderCommit = -1 } = req.body || {};

  if (term < currentTerm) {
    return res.json({ success: false, term: currentTerm, commitIndex });
  }

  if (term > currentTerm || role !== 'follower') {
    becomeFollower(term, incomingLeaderId);
  } else {
    leaderId = incomingLeaderId;
    resetElectionTimer();
  }

  if (leaderCommit > commitIndex) {
    commitIndex = Math.min(Number(leaderCommit), logEntries.length - 1);
  }

  return res.json({ success: true, term: currentTerm, commitIndex });
});

app.post('/append-entries', (req, res) => {
  const blocked = rpcRejectedByPartition(req, res);
  if (blocked) {
    return;
  }

  const {
    term,
    leaderId: incomingLeaderId,
    prevLogIndex = -1,
    prevLogTerm = 0,
    entry,
    leaderCommit = -1
  } = req.body || {};

  if (term < currentTerm) {
    return res.json({ success: false, term: currentTerm, needSyncFrom: logEntries.length });
  }

  if (term > currentTerm || role !== 'follower') {
    becomeFollower(term, incomingLeaderId);
  } else {
    leaderId = incomingLeaderId;
    resetElectionTimer();
  }

  if (prevLogIndex >= 0) {
    const localPrev = logEntries[prevLogIndex];
    if (!localPrev) {
      return res.json({ success: false, term: currentTerm, needSyncFrom: logEntries.length });
    }

    if (localPrev.term !== prevLogTerm) {
      if (prevLogIndex <= commitIndex) {
        return res.json({
          success: false,
          term: currentTerm,
          error: 'committed-conflict',
          needSyncFrom: commitIndex + 1
        });
      }

      let conflictFrom = prevLogIndex;
      while (conflictFrom > commitIndex + 1 && logEntries[conflictFrom - 1]?.term === localPrev.term) {
        conflictFrom -= 1;
      }
      return res.json({ success: false, term: currentTerm, needSyncFrom: conflictFrom });
    }
  }

  if (entry) {
    const incomingIndex = Number(entry.index);
    if (!Number.isInteger(incomingIndex) || incomingIndex < 0) {
      return res.status(400).json({ success: false, error: 'invalid-entry-index', term: currentTerm });
    }

    if (incomingIndex > logEntries.length) {
      return res.json({ success: false, term: currentTerm, needSyncFrom: logEntries.length });
    }

    const existing = logEntries[incomingIndex];
    if (existing && existing.term !== entry.term) {
      if (incomingIndex <= commitIndex) {
        return res.json({
          success: false,
          term: currentTerm,
          error: 'committed-conflict',
          needSyncFrom: commitIndex + 1
        });
      }
      logEntries = logEntries.slice(0, incomingIndex);
    }

    if (!logEntries[incomingIndex]) {
      logEntries.push(entry);
    }
  }

  if (leaderCommit > commitIndex) {
    commitIndex = Math.min(Number(leaderCommit), logEntries.length - 1);
  }

  return res.json({
    success: true,
    term: currentTerm,
    matchIndex: entry ? entry.index : logEntries.length - 1,
    commitIndex
  });
});

app.post('/sync-log', (req, res) => {
  const blocked = rpcRejectedByPartition(req, res);
  if (blocked) {
    return;
  }

  const {
    apply = false,
    term,
    requesterId,
    fromIndex = 0,
    entries = [],
    leaderId: incomingLeaderId,
    leaderCommit = -1
  } = req.body || {};

  if (apply) {
    if (term < currentTerm) {
      return res.json({ success: false, term: currentTerm });
    }

    if (term > currentTerm || role !== 'follower') {
      becomeFollower(term, incomingLeaderId);
    } else {
      leaderId = incomingLeaderId;
      resetElectionTimer();
    }

    if (!Array.isArray(entries)) {
      return res.status(400).json({ success: false, error: 'invalid-entries', term: currentTerm });
    }

    const boundedFrom = Math.max(0, Number(fromIndex) || 0);
    if (boundedFrom <= commitIndex) {
      const overlapEnd = Math.min(commitIndex, boundedFrom + entries.length - 1);
      for (let i = boundedFrom; i <= overlapEnd; i += 1) {
        const local = logEntries[i];
        const incoming = entries[i - boundedFrom];
        if (!local || !incoming || local.term !== incoming.term) {
          return res.json({
            success: false,
            term: currentTerm,
            error: 'committed-conflict',
            needSyncFrom: commitIndex + 1
          });
        }
      }
    }

    const truncateAt = Math.max(commitIndex + 1, boundedFrom);
    const incomingSuffixOffset = Math.max(0, truncateAt - boundedFrom);
    const preservedPrefix = logEntries.slice(0, truncateAt);
    const incomingSuffix = entries.slice(incomingSuffixOffset);

    logEntries = preservedPrefix.concat(incomingSuffix);
    if (leaderCommit > commitIndex) {
      commitIndex = Math.min(Number(leaderCommit), logEntries.length - 1);
    }

    logEvent('LOG_SYNC_APPLIED', 'applied sync payload', {
      fromIndex: boundedFrom,
      appliedCount: incomingSuffix.length,
      commitIndex
    });

    return res.json({ success: true, term: currentTerm, logLength: logEntries.length, commitIndex });
  }

  if (role !== 'leader') {
    return res.status(409).json({ success: false, error: 'not-leader', term: currentTerm, leaderId });
  }

  const boundedFrom = Math.max(0, Number(fromIndex) || 0);
  const committedEntries = logEntries.slice(boundedFrom, commitIndex + 1);

  logEvent('LOG_SYNC_SERVED', 'served sync request', {
    requesterId: requesterId || 'unknown',
    fromIndex: boundedFrom,
    count: committedEntries.length
  });

  return res.json({
    success: true,
    term: currentTerm,
    leaderId: NODE_ID,
    fromIndex: boundedFrom,
    entries: committedEntries,
    leaderCommit: commitIndex
  });
});

app.post('/client-entry', async (req, res) => {
  if (role !== 'leader') {
    return res.status(409).json({
      success: false,
      error: 'not-leader',
      leaderId,
      term: currentTerm
    });
  }

  const { stroke, command } = req.body || {};
  const normalizedCommand = command || (stroke ? { action: 'draw', stroke } : null);
  const leaderTermAtStart = currentTerm;

  if (!normalizedCommand || !normalizedCommand.action) {
    return res.status(400).json({ success: false, error: 'missing-command' });
  }

  const entry = {
    index: logEntries.length,
    term: leaderTermAtStart,
    command: normalizedCommand,
    timestamp: Date.now()
  };
  logEntries.push(entry);

  let acks = 1;

  await Promise.all(
    PEERS.map(async (peer) => {
      if (isOutboundBlocked(peer)) {
        return;
      }

      try {
        const result = await rpcPost(
          `${peer.url}/append-entries`,
          {
            term: leaderTermAtStart,
            leaderId: NODE_ID,
            prevLogIndex: entry.index - 1,
            prevLogTerm: entry.index - 1 >= 0 ? logEntries[entry.index - 1].term : 0,
            entry,
            leaderCommit: commitIndex
          },
          800,
          1
        );

        if (result.data.term > currentTerm) {
          logEvent('TERM_UPDATED', 'higher term observed during append', {
            discoveredTerm: result.data.term,
            from: peerLabel(peer)
          });
          becomeFollower(result.data.term, result.data.leaderId || null);
          return;
        }

        if (result.data.success) {
          acks += 1;
          return;
        }

        if (Number.isFinite(result.data.needSyncFrom)) {
          await pushSyncToFollower(peer, result.data.needSyncFrom);
        }
      } catch (_err) {
        logEvent('APPEND_ERROR', 'append failed to follower', {
          peer: peerLabel(peer),
          entryIndex: entry.index
        });
      }
    })
  );

  if (role !== 'leader' || currentTerm !== leaderTermAtStart) {
    return res.status(409).json({ success: false, error: 'leadership-lost' });
  }

  if (acks >= majority()) {
    commitIndex = entry.index;

    logEvent('ENTRY_COMMITTED', 'committed log entry', {
      index: entry.index,
      acks,
      required: majority()
    });

    await notifyGatewayCommitted(entry);
    await sendHeartbeats();

    return res.json({ success: true, committed: true, index: entry.index, term: currentTerm });
  }

  logEvent('ENTRY_UNCOMMITTED', 'no quorum for entry', {
    index: entry.index,
    acks,
    required: majority()
  });

  return res.status(503).json({
    success: false,
    committed: false,
    error: 'no-quorum',
    retryable: true,
    index: entry.index,
    term: currentTerm
  });
});

async function catchUpOnStartup() {
  try {
    const statuses = await Promise.all(
      PEERS.map(async (peer) => {
        if (isOutboundBlocked(peer)) {
          return { peer, ok: false };
        }

        try {
          const res = await rpcGet(`${peer.url}/status`, 500, 1);
          return { peer, ok: true, status: res.data };
        } catch (_err) {
          return { peer, ok: false };
        }
      })
    );

    const leaderPeer = statuses.find((item) => item.ok && item.status.role === 'leader');
    if (!leaderPeer) {
      logEvent('CATCHUP_SKIPPED', 'no leader available during startup catch-up');
      return;
    }

    const fromIndex = Math.max(0, commitIndex + 1);
    const res = await rpcPost(
      `${leaderPeer.peer.url}/sync-log`,
      {
        requesterId: NODE_ID,
        term: currentTerm,
        fromIndex
      },
      900,
      2
    );

    const payload = res.data;
    if (!payload.success || !Array.isArray(payload.entries) || payload.entries.length === 0) {
      return;
    }

    const boundedFrom = Math.max(0, Number(payload.fromIndex) || 0);
    const truncateAt = Math.max(commitIndex + 1, boundedFrom);
    const incomingSuffixOffset = Math.max(0, truncateAt - boundedFrom);
    const preservedPrefix = logEntries.slice(0, truncateAt);
    const incomingSuffix = payload.entries.slice(incomingSuffixOffset);

    logEntries = preservedPrefix.concat(incomingSuffix);
    commitIndex = Math.min(
      logEntries.length - 1,
      Math.max(commitIndex, Number(payload.leaderCommit ?? commitIndex))
    );
    leaderId = payload.leaderId || leaderId;

    logEvent('CATCHUP_APPLIED', 'startup catch-up completed', {
      fromIndex: boundedFrom,
      received: payload.entries.length,
      leaderId
    });
  } catch (_err) {
    logEvent('CATCHUP_SKIPPED', 'startup catch-up failed');
  }
}

app.get('/log', (_req, res) => {
  res.json({
    nodeId: NODE_ID,
    currentTerm,
    role,
    commitIndex,
    entries: logEntries
  });
});

app.listen(PORT, async () => {
  logEvent('NODE_START', 'replica started', {
    port: PORT,
    selfUrl: SELF_URL,
    peerCount: PEERS.length,
    clusterSize: CLUSTER_SIZE,
    gatewayUrl: GATEWAY_URL
  });

  resetElectionTimer();
  await catchUpOnStartup();
});