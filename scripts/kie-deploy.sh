#!/usr/bin/env sh
# Развернуть контейнер правил "setpoint" на KIE Server (после docker compose up).
set -e
U="${MAIF_KIE_URL:-http://localhost:8080/kie-server}"
curl -fsS -u "${MAIF_KIE_USER:-kieserver}:${MAIF_KIE_PASSWORD:-kieserver1!}" -X PUT \
  -H 'Content-Type: application/json' -H 'Accept: application/json' \
  "$U/services/rest/server/containers/setpoint" \
  -d '{"container-id":"setpoint","release-id":{"group-id":"com.ciriycpro.maif","artifact-id":"maif-rules","version":"1.0.0"}}'
echo
