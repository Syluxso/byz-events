# byz-events

Go Kafka **control plane** for Byzantine Admin — drop-in replacement for the Java `events-service`.

Same HTTP contracts Admin already uses (`events.byzantineapp.dev`):

| Method | Path | Purpose |
|--------|------|---------|
| GET | `/api/v1/topics` | List topics + end-offset sums |
| POST | `/api/v1/topics` | Create topic |
| GET | `/api/v1/topics/{name}` | Topic detail + configs |
| GET | `/api/v1/topics/{name}/messages` | Peek recent records |
| POST | `/api/v1/topics/bootstrap` | Ensure platform topics exist |
| GET | `/api/v1/consumer-groups` | List group ids |
| GET | `/api/v1/consumer-groups/{id}/lag` | Per-partition lag |
| GET | `/api/v1/admin/logs` | In-memory log tail (Admin Logs UI) |
| GET | `/actuator/health` | Health (`{"status":"UP"}`) |

Auth: Bearer IAM RS256 JWT (JWKS) via `byz-platform/iam`. CORS reflects the request origin, any header.

Also on the platform: `GET /readyz` (broker metadata check), `GET /metrics` (Prometheus), JSON logs on stderr, and error bodies with a `code` field (`events.not_found`, `events.conflict`, ...).

Event contracts (producers/consumers): keep using [`../events-service/docs/EVENTS.md`](../events-service/docs/EVENTS.md).

## Config

| Env | Default |
|-----|---------|
| `PORT` | `8088` |
| `BIND` | `0.0.0.0` |
| `KAFKA_BOOTSTRAP` | `127.0.0.1:9092` |
| `IAM_JWKS_URL` | `https://iam.byzantineapp.dev/.well-known/jwks.json` |

## Run locally

```bash
# Kafka up (e.g. projects/db compose)
export KAFKA_BOOTSTRAP=127.0.0.1:9092
export IAM_JWKS_URL=http://127.0.0.1:8082/.well-known/jwks.json
go run .
```

## Build

```bash
CGO_ENABLED=0 go build -o byz-events .
```

## Deploy

See [DEPLOY-LINODE.md](DEPLOY-LINODE.md). Stop the Java events-service JVM, run this binary on the same port (`8088`), leave nginx/`events.byzantineapp.dev` unchanged.
