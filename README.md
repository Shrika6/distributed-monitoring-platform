# Distributed Monitoring Platform

Production-style backend monitoring system built with Python 3.11, FastAPI, Redis, Kafka (KRaft), Kubernetes Python client, and Docker Compose.

## What It Monitors

- Kubernetes pod health (phase, restart counts)
- Kubernetes node health (ready state, schedulable state)
- Kubernetes deployment health (desired vs available replicas)
- Kafka consumer groups and lag per partition
- System health for Redis + workers

## Architecture

- `API Layer`: FastAPI routes (`app/routes`)
- `Service Layer`: business logic + external integrations (`app/services`)
- `Data Layer`: Redis cache (`app/cache`)
- `Worker Layer`: periodic schedulers (`app/workers`)

Data flow:

1. Background workers fetch from Kubernetes + Kafka
2. Workers write normalized snapshots to Redis with TTL
3. API endpoints read from Redis only

## Project Structure

```text
app/
  main.py
  core/
    config.py
    logging.py
    retry.py
  routes/
    dependencies.py
    health_routes.py
    k8s_routes.py
    kafka_routes.py
    metrics_routes.py
  services/
    kubernetes_service.py
    kafka_service.py
    metrics_service.py
  cache/
    redis_client.py
  workers/
    scheduler.py
  models/
    health.py
    kafka.py
    kubernetes.py
    metrics.py
Dockerfile
docker-compose.yml
requirements.txt
.env.example
README.md
```

## API Endpoints

- `GET /health`
- `GET /k8s/pods`
- `GET /k8s/pods/{name}`
- `GET /k8s/nodes`
- `GET /k8s/deployments`
- `GET /kafka/groups`
- `GET /kafka/lag/{group}`
- `GET /metrics`

## Run Locally

1. Ensure a local Kubernetes cluster is running (`kind` or `minikube`).
2. Ensure your kubeconfig exists at `${HOME}/.kube/config`.
3. Optional: copy env config.

```bash
cp .env.example .env
```

4. Build and start everything.

```bash
docker compose up --build
```

5. Open API docs:

- `http://localhost:8000/docs`

## Notes About Kubernetes Access From Docker

If your kubeconfig points to `127.0.0.1` for the API server, the container may not reach it directly.
Use a server reachable from inside Docker (commonly `host.docker.internal`) in your kubeconfig for local setups.

## Operational Behavior

- Redis TTL for cache entries defaults to `20s` (configurable from `10-30s`)
- Workers refresh Kubernetes and Kafka metrics on independent intervals
- APIs do not call Kubernetes or Kafka directly
- External fetches include timeout + retry (exponential backoff)
