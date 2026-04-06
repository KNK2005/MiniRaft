# MiniRAFT Distributed Run Guide (3 Replicas + Gateway)

This guide runs the system across 4 systems:
- System A: replica1
- System B: replica2
- System C: replica3
- System D: gateway (and optionally frontend/dashboard)

All replica-to-replica traffic uses public ngrok URLs.
Gateway is exposed with localtunnel.

## 1. Services and APIs

Replica RPC endpoints:
- POST `/request-vote`
- POST `/append-entries`
- POST `/heartbeat`
- POST `/sync-log`

Gateway endpoints:
- POST `/submit-command`
- POST `/committed-entry`
- GET `/leader`
- GET `/cluster-status`
- GET `/committed-log`

## 2. Start Replicas On 3 Different Systems

On each replica system:
1. Install dependencies in that replica folder:
```bash
cd replica1   # or replica2 / replica3
npm install
```
2. Set env from the root `.env` file (copy/edit values per system).
3. Start the replica:
```bash
npm run start
```
4. Expose it with ngrok:
```bash
ngrok http 5001   # replica1
ngrok http 5002   # replica2
ngrok http 5003   # replica3
```

Use each ngrok HTTPS URL in all `PEER_URLS` and `REPLICA_URL` values.

## 3. Start Gateway On Gateway System

1. Install dependencies:
```bash
cd gateway
npm install
```
2. Set env from the root `.env` file (gateway values section).
3. Start gateway:
```bash
npm run start
```
4. Expose gateway with localtunnel:
```bash
npx localtunnel --port 4000 --subdomain your-gateway-subdomain
```

Use that localtunnel URL as `GATEWAY_URL` in all replica env files.

## 4. Frontend and Dashboard

Frontend can point to gateway using query parameters:
- API: `?api=https://your-gateway-subdomain.loca.lt`
- WS: `&ws=wss://your-gateway-subdomain.loca.lt/ws`

Example frontend URL:
```text
http://localhost:8080/?api=https://your-gateway-subdomain.loca.lt&ws=wss://your-gateway-subdomain.loca.lt/ws
```

Dashboard can point to gateway API using:
```text
http://localhost:8090/?api=https://your-gateway-subdomain.loca.lt
```

## 5. Notes on Reliability

Implemented behavior:
- follower/candidate/leader states
- random election timeout (500-800ms)
- heartbeat interval (150ms)
- majority commit
- higher term preemption
- split vote retries
- catch-up via `/sync-log`
- committed entries are never overwritten
- gateway leader rediscovery and client connection continuity
- retry/timeout for HTTP RPC calls

## 6. Local Docker Mode (Single Machine)

For local simulation only:
```bash
docker compose up --build
```

This starts gateway + 3 replicas + frontend + dashboard in one network.
