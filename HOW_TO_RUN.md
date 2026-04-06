# How to Run MiniRAFT

This repository supports two modes:

1. Local Docker mode (single machine): quick validation.
2. Distributed public-URL mode (different systems with ngrok/localtunnel): assignment mode.

## Local Docker Mode

```bash
docker compose up --build
```

Services:
- Gateway: use GATEWAY_URL from your environment
- Frontend: http://localhost:8080
- Dashboard: http://localhost:8090
- Replicas: 5001, 5002, 5003

## Distributed Mode (Required Architecture)

Use the full guide in:
- `DISTRIBUTED_RUN_GUIDE.md`

That guide includes:
- How to run replica1/replica2/replica3 on different systems
- Root `.env` variables for gateway and replicas
- ngrok commands for replicas
- localtunnel command for gateway
- Frontend and dashboard URL examples pointing to gateway public URL

## Monitoring Scripts

All scripts now support configurable gateway/replica URLs:

```bash
GATEWAY_URL=https://your-gateway-subdomain.loca.lt ./scripts/verify.sh
GATEWAY_URL=https://your-gateway-subdomain.loca.lt REPLICA_URLS=https://r1.ngrok.app,https://r2.ngrok.app,https://r3.ngrok.app ./scripts/monitor.sh
GATEWAY_URL=https://your-gateway-subdomain.loca.lt ./scripts/simulate_load.sh 15 120
```