#!/bin/bash
set -euo pipefail
export PORT="${PORT:-8088}"
export BIND="${BIND:-127.0.0.1}"
export KAFKA_BOOTSTRAP="${KAFKA_BOOTSTRAP:-127.0.0.1:9092}"
export IAM_JWKS_URL="${IAM_JWKS_URL:-https://iam.byzantineapp.dev/.well-known/jwks.json}"

exec /opt/services/byz-events/byz-events
