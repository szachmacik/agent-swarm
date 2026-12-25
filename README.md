# agent-swarm

Cloudflare Worker that acts as an edge load balancer over a pool of agents (HOLON Mesh).

## Routes

- `POST /task`: submit a task and route it to the best agent
- `GET /agents`: agent pool status
- `GET /health`: swarm health
- `POST /agent/heartbeat`: agent check-in
- `GET /metrics`: metrics

## How to run

Configured by `wrangler.toml` (entry `src/worker.js`). Deploy with `npx wrangler deploy`; run locally with `npx wrangler dev`.

## Bindings

- `DB`: D1 database (declared in `wrangler.toml`)
