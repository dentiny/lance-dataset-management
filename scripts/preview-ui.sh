#!/usr/bin/env bash
set -euo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
DATABASE="${TMPDIR:-/tmp}/lance-dataset-management-ui-preview.db"
DATABASE_URL="sqlite://${DATABASE}"
UI_URL="http://127.0.0.1:8080/revisions"

cleanup() {
  if [[ -n "${SERVER_PID:-}" ]]; then
    kill "${SERVER_PID}" 2>/dev/null || true
  fi
  rm -f "${DATABASE}" "${DATABASE}-shm" "${DATABASE}-wal"
}
trap cleanup EXIT

rm -f "${DATABASE}" "${DATABASE}-shm" "${DATABASE}-wal"

cd "${ROOT}"
cargo run -p dataset-manager --example seed_ui -- "${DATABASE_URL}"
cargo run -p dataset-manager -- \
  --database-url "${DATABASE_URL}" \
  --http-address 127.0.0.1:8080 &
SERVER_PID=$!

for _ in {1..60}; do
  if curl --fail --silent "${UI_URL}" >/dev/null; then
    echo "Management UI ready at ${UI_URL}"
    if command -v open >/dev/null 2>&1; then
      open "${UI_URL}"
    fi
    wait "${SERVER_PID}"
    exit $?
  fi
  sleep 1
done

echo "Management UI did not become ready within 60 seconds." >&2
exit 1
