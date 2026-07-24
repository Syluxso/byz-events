# Deploy byz-events (Go) on Linode

Replaces the Java `events-service` JVM on port **8088**. Admin keeps calling `https://events.byzantineapp.dev` — no Admin SPA changes.

## App config

```bash
export PORT=8088
export BIND=127.0.0.1
export KAFKA_BOOTSTRAP=127.0.0.1:9092
export IAM_JWKS_URL=https://iam.byzantineapp.dev/.well-known/jwks.json
```

Suggested paths (mirror `admin-gateway-sse`):

| Item | Value |
|------|--------|
| Deploy dir | `/opt/services/byz-events` |
| Binary | `byz-events` |
| Supervisor program | `byz-events` (or reuse `events-service` name if you prefer) |

## Cutover

1. Build/deploy Go binary (Jenkinsfile or manual `go build`).
2. `supervisorctl stop` the Java events-service.
3. Start Go on `127.0.0.1:8088` (same nginx `proxy_pass`).
4. Verify:

```bash
curl -s https://events.byzantineapp.dev/actuator/health
# Expect: {"status":"UP"}

# With Admin JWT:
# GET  https://events.byzantineapp.dev/api/v1/topics
# POST https://events.byzantineapp.dev/api/v1/topics/bootstrap
```

5. In Admin → Events: topics list, bootstrap, browser peek, consumer groups/lag, Logs → Events.

## Nginx

Unchanged from Java deploy — still proxy `events.byzantineapp.dev` → `http://127.0.0.1:8088`.

Do **not** publish Kafka `9092` publicly.
