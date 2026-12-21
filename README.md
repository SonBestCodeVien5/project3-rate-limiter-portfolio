# Distributed Rate Limiting for Multi-Instance APIs

## This is a public version of Project 3, not a real repo !

Go research prototype exploring how API services can protect a shared backend from bursty or abusive traffic while preserving capacity for legitimate clients.

## Architecture

```text
Clients → Nginx load balancer → API instances → Simulated backend
                                  ↕
                             Redis shared state
```

Compares **Fixed Window** and **Token Bucket**, with local or shared Redis state. Redis Lua scripts make quota updates atomic across API instances; policies are statically configured.

- [Go API and backend](internal/server/)
- [Limiter implementations](internal/limiter/): [local](internal/limiter/local.go), [Fixed Window Lua](internal/limiter/fixed_window.lua), [Token Bucket Lua](internal/limiter/token_bucket.lua)
- [Controlled workload generator](cmd/loadgen/)

## Evaluation

Baseline: **138 accepted runs across 46 configurations**, three repetitions each, covering normal, burst and mixed traffic, scaling topologies and a bounded Redis outage.

In the simulated mixed workload, median backend overload fell from **1,575** without a limiter to **12** with Redis Token Bucket (**99.2% lower**). Legitimate-client goodput rose from **7.822** to **19.924 requests/s**. Excess requests received HTTP 429. These results apply to the simulated workload. The baseline traces provided insufficient coverage to establish Fixed Window correctness.

## Run and test

Requirements: Docker Compose v2, `curl`, and Go 1.26.1 or later for tests.

```bash
docker compose up -d --build --wait
curl -i -X POST -H 'X-Client-ID: buyer-1' http://localhost:8080/work
curl http://localhost:18083/metrics
docker compose down
```

Defaults: two API instances, Redis Fixed Window, quota 20 per 1 s, backend capacity 10, 50 ms service time. `X-Client-ID` identifies a workload client, not authentication. Try `ALGORITHM=token-bucket MODE=local docker compose up -d --build --wait` for local Token Bucket.

```bash
go test ./...
```

## Optional monitoring

See [Compose observability overlay](compose.observability.yaml) and [monitoring files](deploy/monitoring/). Requires `openssl`, a local Grafana password file referenced by `GRAFANA_ADMIN_PASSWORD_FILE`, and a trusted Docker host; Alloy mounts `/var/run/docker.sock` for container log collection. Stop the core stack first because the stacks share ports.
