# Log Monitor

Real-time log aggregation, search, and alerting dashboard. Ingest logs from any source via REST API, search and filter with a live-tail UI, and trigger webhook alerts on pattern matches.

## Features

- **Live Tail** — WebSocket-powered real-time log streaming
- **Pattern Alerts** — Regex-based alert rules with webhook notifications and cooldowns
- **Multi-Source** — Aggregate logs from any app, service, or script
- **Search & Filter** — By source, level, keyword, and time range
- **Statistics** — Error rates, per-source counts, and trend data
- **REST + WebSocket API** — Full programmatic access
- **SQLite Backend** — Zero-config with WAL mode

## Quick Start

```bash
pip install fastapi uvicorn requests
python monitor.py
```

Dashboard at `http://localhost:8090`

## Ingest Logs

```bash
# Single entry
curl -X POST http://localhost:8090/api/ingest \
  -H "Content-Type: application/json" \
  -d '{"source": "myapp", "level": "error", "message": "Connection timeout to DB"}'

# Batch
curl -X POST http://localhost:8090/api/ingest \
  -H "Content-Type: application/json" \
  -d '[{"source":"api","level":"info","message":"Request OK"},{"source":"api","level":"warn","message":"Slow query 2.3s"}]'
```

## Create Alert Rules

```bash
curl -X POST http://localhost:8090/api/alerts/rules \
  -H "Content-Type: application/json" \
  -d '{"name": "DB Errors", "pattern": "database|connection.*timeout", "level": "error", "webhook_url": "https://hooks.slack.com/your/webhook"}'
```

## API

| Method | Endpoint | Description |
|--------|----------|-------------|
| POST | `/api/ingest` | Ingest log entry/batch |
| GET | `/api/logs` | Query logs (filters: source, level, search, since) |
| GET | `/api/stats` | Aggregated statistics |
| GET | `/api/alerts/rules` | List alert rules |
| POST | `/api/alerts/rules` | Create alert rule |
| GET | `/api/alerts/history` | Alert trigger history |
| WS | `/ws/tail` | Live log stream |
