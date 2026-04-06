const http = require('http');
const express = require('express');
const cors = require('cors');
const axios = require('axios');
const fs = require('fs');
const path = require('path');
axios.defaults.headers.common['ngrok-skip-browser-warning'] = 'true';
const WebSocket = require('ws');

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

loadRootEnv();

const app = express();
app.use(cors());
app.use(express.json({ limit: '2mb' }));

const PORT = Number(process.env.PORT || 4000);
const GATEWAY_URL = process.env.GATEWAY_URL || '';
const AUTO_HEAL_PARTITIONS = process.env.AUTO_HEAL_PARTITIONS !== 'false';
const RPC_TIMEOUT_MS = Number(process.env.RPC_TIMEOUT_MS || 700);
const RPC_RETRIES = Number(process.env.RPC_RETRIES || 2);
const DISCOVERY_TIMEOUT_MS = Number(process.env.DISCOVERY_TIMEOUT_MS || 450);
const DISCOVERY_INTERVAL_MS = Number(process.env.DISCOVERY_INTERVAL_MS || 800);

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

function parseReplicaEndpoints(rawList) {
  const seenUrls = new Set();
  return String(rawList || '')
    .split(',')
    .map((item) => item.trim())
    .filter(Boolean)
    .map((item) => {
      const eqIndex = item.indexOf('=');
      if (eqIndex > 0) {
        const possibleNodeId = item.slice(0, eqIndex).trim();
        const possibleUrl = normalizeHttpUrl(item.slice(eqIndex + 1));
        if (possibleNodeId && possibleUrl) {
          return { nodeId: possibleNodeId, url: possibleUrl };
        }
      }

      const atIndex = item.indexOf('@');
      if (atIndex > 0) {
        const possibleNodeId = item.slice(0, atIndex).trim();
        const possibleUrl = normalizeHttpUrl(item.slice(atIndex + 1));
        if (possibleNodeId && possibleUrl) {
          return { nodeId: possibleNodeId, url: possibleUrl };
        }
      }

      const plainUrl = normalizeHttpUrl(item);
      if (!plainUrl) {
        return null;
      }
      return { nodeId: null, url: plainUrl };
    })
    .filter((entry) => {
      if (!entry || !entry.url || seenUrls.has(entry.url)) {
        return false;
      }
      seenUrls.add(entry.url);
      return true;
    });
}

const REPLICA_ENDPOINTS = parseReplicaEndpoints(
  process.env.REPLICA_URLS || process.env.PEER_URLS || ''
);
const REPLICAS = REPLICA_ENDPOINTS.map((entry) => entry.url);

const server = http.createServer(app);
const wss = new WebSocket.Server({ server });

const nodeIdUrlCache = new Map();
for (const endpoint of REPLICA_ENDPOINTS) {
  if (endpoint.nodeId && endpoint.url) {
    nodeIdUrlCache.set(endpoint.nodeId, endpoint.url);
  }
}

let leader = {
  url: null,
  nodeId: null,
  term: 0
};

const committedLog = [];
const committedIndexSet = new Set();
let wsHeartbeatTimer = null;

const eventFeed = [];
const MAX_EVENTS = 200;

function addEvent(nodeId, eventType, detail) {
  const evt = {
    ts: new Date().toISOString(),
    nodeId,
    eventType,
    detail
  };
  eventFeed.push(evt);
  if (eventFeed.length > MAX_EVENTS) {
    eventFeed.splice(0, eventFeed.length - MAX_EVENTS);
  }
  broadcast({ type: 'event-feed', event: evt });
}

function log(msg) {
  console.log(`[gateway] ${new Date().toISOString()} ${msg}`);
}

function sleep(ms) {
  return new Promise((resolve) => setTimeout(resolve, ms));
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

async function rpcGet(url, timeout = RPC_TIMEOUT_MS, retries = RPC_RETRIES) {
  let lastErr = null;
  for (let attempt = 0; attempt <= retries; attempt += 1) {
    try {
      return await axios.get(url, { timeout });
    } catch (err) {
      lastErr = err;
      if (attempt === retries || !shouldRetryAxiosError(err)) {
        throw err;
      }
      await sleep(90 * (attempt + 1));
    }
  }
  throw lastErr || new Error('rpc-get-failed');
}

async function rpcPost(url, body, timeout = RPC_TIMEOUT_MS, retries = RPC_RETRIES, headers = {}) {
  let lastErr = null;
  for (let attempt = 0; attempt <= retries; attempt += 1) {
    try {
      return await axios.post(url, body, {
        timeout,
        headers
      });
    } catch (err) {
      lastErr = err;
      if (attempt === retries || !shouldRetryAxiosError(err)) {
        throw err;
      }
      await sleep(90 * (attempt + 1));
    }
  }
  throw lastErr || new Error('rpc-post-failed');
}

function broadcast(payload) {
  const data = JSON.stringify(payload);
  for (const client of wss.clients) {
    if (client.readyState === WebSocket.OPEN) {
      client.send(data);
    }
  }
}

function entryKey(entry) {
  return `${entry.term}:${entry.index}`;
}

function recordCommit(entry) {
  const key = entryKey(entry);
  if (committedIndexSet.has(key)) {
    return false;
  }
  committedIndexSet.add(key);
  committedLog.push(entry);
  return true;
}

async function queryStatus(replicaUrl) {
  try {
    const res = await rpcGet(`${replicaUrl}/status`, DISCOVERY_TIMEOUT_MS, 1);
    return { ok: true, url: replicaUrl, status: res.data };
  } catch (_err) {
    return { ok: false, url: replicaUrl };
  }
}

async function discoverLeader() {
  if (REPLICAS.length === 0) {
    return null;
  }

  const statuses = await Promise.all(REPLICAS.map((url) => queryStatus(url)));

  for (const statusItem of statuses) {
    if (statusItem.ok && statusItem.status?.nodeId) {
      nodeIdUrlCache.set(statusItem.status.nodeId, statusItem.url);
    }
  }

  const leaderCandidates = statuses
    .filter((x) => x.ok && x.status.role === 'leader')
    .sort((a, b) => Number(b.status.currentTerm || 0) - Number(a.status.currentTerm || 0));
  const leaderStatus = leaderCandidates[0] || null;

  if (leaderStatus) {
    const nextTerm = Number(leaderStatus.status.currentTerm || 0);
    const currentTerm = Number(leader.term || 0);

    // Keep gateway leader cache monotonic by term to avoid stale leader regressions.
    if (leader.url && nextTerm < currentTerm) {
      return leader.url;
    }

    const changed =
      leader.url !== leaderStatus.url ||
      leader.nodeId !== leaderStatus.status.nodeId ||
      currentTerm !== nextTerm;
    leader = {
      url: leaderStatus.url,
      nodeId: leaderStatus.status.nodeId,
      term: nextTerm
    };
    if (changed) {
      log(`leader updated to ${leader.nodeId} at ${leader.url} (term ${leader.term})`);
      addEvent(leader.nodeId, 'LEADER_ELECTED', `Became leader | Term: ${leader.term}`);
    }
    return leader.url;
  }

  return null;
}

function maybeReplicaUrlByNodeId(nodeId) {
  if (!nodeId) {
    return null;
  }
  const cached = nodeIdUrlCache.get(String(nodeId));
  if (cached) {
    return cached;
  }
  const configured = REPLICA_ENDPOINTS.find((entry) => entry.nodeId === String(nodeId));
  return configured ? configured.url : null;
}

async function resolveReplicaUrlByNodeId(nodeId) {
  const direct = maybeReplicaUrlByNodeId(nodeId);
  if (direct) {
    return direct;
  }

  await discoverLeader();
  return maybeReplicaUrlByNodeId(nodeId);
}

async function forwardCommand(command) {
  const attemptedTargets = new Set();
  let lastErr = null;

  for (let attempt = 0; attempt < 3; attempt += 1) {
    let target = leader.url;
    if (!target || attemptedTargets.has(target)) {
      target = await discoverLeader();
    }

    if (!target) {
      throw new Error('no leader available');
    }

    attemptedTargets.add(target);

    try {
      const res = await rpcPost(`${target}/client-entry`, { command }, 1100, 1);
      if (res.data && (res.data.committed === false || res.data.success === false)) {
        throw new Error(res.data.error || 'not-committed');
      }
      return res.data;
    } catch (err) {
      lastErr = err;
      const response = err.response;
      if (response && response.status === 409 && response.data?.leaderId) {
        const hintedLeaderId = String(response.data.leaderId);
        const hintedTerm = Number(response.data.term || 0);
        const currentTerm = Number(leader.term || 0);
        if (hintedTerm > currentTerm) {
          leader.term = hintedTerm;
        }

        if (leader.url && hintedTerm > 0 && hintedTerm < currentTerm) {
          await discoverLeader();
          continue;
        }

        const hintedUrl = await resolveReplicaUrlByNodeId(hintedLeaderId);
        if (hintedUrl) {
          leader = {
            url: hintedUrl,
            nodeId: hintedLeaderId,
            term: hintedTerm > 0 ? hintedTerm : leader.term
          };
          continue;
        }
      }

      await discoverLeader();
    }
  }

  throw lastErr || new Error('leader-forward-failed');
}

async function clusterStatusSnapshot() {
  const statuses = await Promise.all(REPLICAS.map((url) => queryStatus(url)));
  return {
    leader,
    replicas: statuses.map((item) => ({
      url: item.url,
      ok: item.ok,
      status: item.ok ? item.status : null
    }))
  };
}

async function postPartition(nodeId, isolated, blockedPeers) {
  const targetUrl = await resolveReplicaUrlByNodeId(nodeId);
  if (!targetUrl) {
    throw new Error(`replica ${nodeId} not found`);
  }
  const res = await rpcPost(
    `${targetUrl}/admin/partition`,
    {
      isolated,
      blockedPeers
    },
    900,
    1
  );
  return res.data;
}

async function healAllPartitions() {
  await discoverLeader();

  const knownNodeIds = new Set();
  for (const endpoint of REPLICA_ENDPOINTS) {
    if (endpoint.nodeId) {
      knownNodeIds.add(endpoint.nodeId);
    }
  }
  for (const nodeId of nodeIdUrlCache.keys()) {
    knownNodeIds.add(nodeId);
  }

  const updates = [];
  for (const nodeId of knownNodeIds) {
    try {
      const result = await postPartition(nodeId, false, []);
      updates.push(result);
    } catch (_err) {
      // Best-effort during startup healing.
    }
  }

  if (updates.length > 0) {
    return updates;
  }

  // Fallback when IDs are unknown in plain URL-only configs.
  const fallbackUpdates = await Promise.all(
    REPLICAS.map(async (url) => {
      const res = await rpcPost(
        `${url}/admin/partition`,
        {
          isolated: false,
          blockedPeers: []
        },
        900,
        1
      );
      return res.data;
    })
  );
  return fallbackUpdates;
}

app.get('/health', (_req, res) => {
  res.json({ ok: true });
});

app.get('/leader', (_req, res) => {
  res.json({
    leader,
    replicas: REPLICAS,
    configuredReplicas: REPLICA_ENDPOINTS,
    knownReplicaNodes: Object.fromEntries(nodeIdUrlCache.entries())
  });
});

app.get('/config', (_req, res) => {
  res.json({
    gatewayUrl: GATEWAY_URL,
    autoHealPartitions: AUTO_HEAL_PARTITIONS,
    replicas: REPLICA_ENDPOINTS,
    timeouts: {
      rpcTimeoutMs: RPC_TIMEOUT_MS,
      discoveryTimeoutMs: DISCOVERY_TIMEOUT_MS,
      discoveryIntervalMs: DISCOVERY_INTERVAL_MS
    }
  });
});

app.get('/committed-log', (_req, res) => {
  res.json({
    count: committedLog.length,
    entries: committedLog
  });
});

app.get('/cluster-status', async (_req, res) => {
  const snapshot = await clusterStatusSnapshot();
  snapshot.gateway = {
    nodeId: 'gateway',
    role: 'gateway',
    currentTerm: leader.term,
    logLength: committedLog.length,
    commitIndex: committedLog.length - 1,
    leaderId: leader.nodeId,
    url: GATEWAY_URL || `http://gateway:${PORT}`,
    wsClients: wss.clients.size
  };
  res.json(snapshot);
});

app.get('/event-feed', (_req, res) => {
  const limit = Math.min(Number(_req.query?.limit) || 50, MAX_EVENTS);
  res.json({ events: eventFeed.slice(-limit) });
});

app.post('/submit-command', async (req, res) => {
  const { command, stroke } = req.body || {};
  const effectiveCommand = command || (stroke ? { action: 'draw', stroke } : null);

  if (!effectiveCommand) {
    return res.status(400).json({ success: false, error: 'missing-command' });
  }

  try {
    const result = await forwardCommand(effectiveCommand);
    return res.json({ success: true, result });
  } catch (err) {
    return res.status(502).json({ success: false, error: err.message || 'submit-failed' });
  }
});

app.post('/admin/partition', async (req, res) => {
  const { nodeId, isolated = false, blockedPeers = [] } = req.body || {};
  if (!nodeId) {
    return res.status(400).json({ success: false, error: 'missing-nodeId' });
  }

  try {
    const result = await postPartition(nodeId, isolated, blockedPeers);
    return res.json({ success: true, result });
  } catch (err) {
    return res.status(502).json({ success: false, error: err.message });
  }
});

app.post('/admin/partition/heal-all', async (_req, res) => {
  try {
    const updates = await healAllPartitions();
    return res.json({ success: true, updates });
  } catch (err) {
    return res.status(502).json({ success: false, error: err.message });
  }
});

app.post('/committed-entry', (req, res) => {
  const { entry, leaderId, term } = req.body || {};
  if (!entry) {
    return res.status(400).json({ success: false, error: 'missing-entry' });
  }

  const inserted = recordCommit(entry);
  if (inserted) {
    broadcast({ type: 'entry-committed', entry, leaderId, term });
    addEvent(leaderId || 'unknown', 'ENTRY_COMMITTED', `Committed index ${entry.index} | Term: ${term}`);
  }

  return res.json({ success: true, inserted });
});

wss.on('connection', (ws) => {
  log('client connected');
  ws.isAlive = true;

  ws.on('pong', () => {
    ws.isAlive = true;
  });

  ws.send(
    JSON.stringify({
      type: 'snapshot',
      entries: committedLog
    })
  );

  ws.on('message', async (raw) => {
    try {
      const payload = JSON.parse(raw.toString());
      if (payload.type === 'stroke' && payload.stroke) {
        await forwardCommand({ action: 'draw', ...payload.strokeMeta, stroke: payload.stroke });
        return;
      }
      if (payload.type === 'undo') {
        await forwardCommand({ action: 'undo', ...payload.data });
        return;
      }
      if (payload.type === 'redo') {
        await forwardCommand({ action: 'redo', ...payload.data });
        return;
      }
      if (payload.type === 'ping') {
        ws.send(JSON.stringify({ type: 'pong', ts: Date.now() }));
        return;
      }
    } catch (err) {
      ws.send(
        JSON.stringify({
          type: 'error',
          message: err.message || 'failed to forward event'
        })
      );
    }
  });

  ws.on('close', () => {
    log('client disconnected');
  });
});

function startWsHeartbeatLoop() {
  if (wsHeartbeatTimer) {
    clearInterval(wsHeartbeatTimer);
  }

  wsHeartbeatTimer = setInterval(() => {
    for (const client of wss.clients) {
      if (client.readyState !== WebSocket.OPEN) {
        continue;
      }

      if (client.isAlive === false) {
        client.terminate();
        continue;
      }

      client.isAlive = false;
      client.ping();
    }
  }, 15000);
}

setInterval(() => {
  discoverLeader().catch(() => {
    // Ignore periodic discovery errors; failover can still recover on demand.
  });
}, DISCOVERY_INTERVAL_MS);

server.listen(PORT, () => {
  log(`gateway listening on port ${PORT}`);
  discoverLeader().catch(() => {
    log('no leader available at startup');
  });

  if (AUTO_HEAL_PARTITIONS) {
    healAllPartitions()
      .then(() => {
        log('startup partition auto-heal completed');
      })
      .catch(() => {
        log('startup partition auto-heal skipped');
      });
  }

  startWsHeartbeatLoop();
});
