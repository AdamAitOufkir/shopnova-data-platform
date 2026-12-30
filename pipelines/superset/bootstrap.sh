#!/usr/bin/env bash
set -euo pipefail

superset db upgrade

if ! superset fab list-users | grep -q "^${SUPERSET_ADMIN_USERNAME}[[:space:]]"; then
  superset fab create-admin \
    --username "$SUPERSET_ADMIN_USERNAME" \
    --firstname ShopNova \
    --lastname Admin \
    --email "$SUPERSET_ADMIN_EMAIL" \
    --password "$SUPERSET_ADMIN_PASSWORD"
fi

superset init
