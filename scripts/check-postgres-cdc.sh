#!/usr/bin/env bash
set -euo pipefail

PG_CONTAINER="${PG_CONTAINER:-university-reports-system-postgres-1}"

echo "=== 1. Check PostgreSQL CDC configuration (${PG_CONTAINER}) ==="
docker exec -i "${PG_CONTAINER}" psql -U postgres -d university_db -c "
SHOW wal_level;
SHOW max_wal_senders;
SHOW max_replication_slots;
SHOW max_slot_wal_keep_size;
"

echo
echo "=== 2. Check schema tables and row counts ==="
docker exec -i "${PG_CONTAINER}" psql -U postgres -d university_db -c "
SELECT table_name,
       (xpath('/row/cnt/text()', query_to_xml(format('SELECT count(*) AS cnt FROM %I.%I', table_schema, table_name), false, true, '')))[1]::text::int AS row_count
FROM information_schema.tables
WHERE table_schema = 'public'
  AND table_type = 'BASE TABLE'
  AND table_name NOT LIKE 'attendance_w_%'
  AND table_name <> 'alembic_version'
ORDER BY table_name;
"

echo
echo "=== 3. Check PUBLICATION pub FOR ALL TABLES ==="
docker exec -i "${PG_CONTAINER}" psql -U postgres -d university_db -c "
SELECT pubname, puballtables, pubinsert, pubupdate, pubdelete, pubtruncate, pubviaroot
FROM pg_publication;
SELECT pubname, schemaname, tablename
FROM pg_publication_tables
WHERE tablename <> 'alembic_version'
ORDER BY tablename;
"
