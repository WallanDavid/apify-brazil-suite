#!/usr/bin/env bash
# Uso: APIFY_TOKEN=... examples/curl.sh
set -euo pipefail
: "${APIFY_TOKEN:?defina APIFY_TOKEN}"
curl -fsS -X POST "https://api.apify.com/v2/acts/wallandavid~brazil-cnpj-pj-lookup/run-sync-get-dataset-items" \
  -H "Authorization: Bearer $APIFY_TOKEN" \
  -H "Content-Type: application/json" \
  -d '{"cnpjs": ["00.000.000/0001-91"]}'
