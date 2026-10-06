#!/usr/bin/env bash
# Inserts a few demo rows (replace with the real dataset generator later).
set -euo pipefail
docker compose -f "$(dirname "$0")/../docker/docker-compose.yml" exec -T postgres \
  psql -U app -d appdb <<'SQL'
INSERT INTO documents (tenant_id, title, body, acl_principals) VALUES
 ('acme',   'Q3 pricing sheet', 'Enterprise plan costs 40 USD per seat. Error code E-4021 means billing sync failed.', '{alice,group:sales}'),
 ('acme',   'HR policy',        'Employees accrue 1.5 vacation days per month.',                                     '{group:hr}'),
 ('globex', 'Q3 pricing sheet', 'Globex negotiated a flat 25000 USD annual rate.',                                    '{bob,group:sales}');
SQL
