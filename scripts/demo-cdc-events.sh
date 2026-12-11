#!/usr/bin/env bash
set -euo pipefail

cd "$(dirname "$0")/.."

DEMO_ID="99999999-9999-9999-9999-999999999999"

echo "=== Executing INSERT -> UPDATE -> DELETE in public.students ==="
docker compose exec -T postgres psql -U postgres -d university_db -v ON_ERROR_STOP=1 <<SQL
DELETE FROM public.students WHERE id = '${DEMO_ID}';

-- 1. INSERT (op = 'c')
INSERT INTO public.students (
    id, group_id, first_name, last_name, patronymic,
    email, phone, student_card_number, enrollment_date, status
) VALUES (
    '${DEMO_ID}',
    '88888888-8888-8888-8888-888888888801',
    'Кирилл', 'Тестов', 'Андреевич',
    'cdc.demo@mgtud.example.edu', '+79009990001', 'CDC-DEMO-1',
    '2024-09-01', 'active'
);

-- 2. UPDATE (op = 'u', transfers student to group ИД-24-02 and updates status)
UPDATE public.students
SET group_id = '88888888-8888-8888-8888-888888888802',
    status = 'academic_leave',
    updated_at = now()
WHERE id = '${DEMO_ID}';

-- 3. DELETE (op = 'd' + tombstone)
DELETE FROM public.students WHERE id = '${DEMO_ID}';
SQL

echo
echo "=== Reading events from university.public.students (via Schema Registry Avro consumer) ==="
sleep 2
docker compose exec -T schema-registry kafka-avro-console-consumer \
  --bootstrap-server broker:29092 \
  --property schema.registry.url=http://schema-registry:8081 \
  --group cdc-demo-console \
  --topic university.public.students \
  --from-beginning \
  --timeout-ms 5000 2>/dev/null \
  | python3 -c '
import json, sys
for idx, line in enumerate(sys.stdin, 1):
    line = line.strip()
    if not line:
        continue
    if line == "null":
        print(f"[{idx}] <tombstone null>")
        continue
    if not line.startswith("{"):
        continue
    ev = json.loads(line)
    op = ev.get("op")
    key = "university.public.students.Value"
    before = (ev.get("before") or {}).get(key) if isinstance(ev.get("before"), dict) else None
    after = (ev.get("after") or {}).get(key) if isinstance(ev.get("after"), dict) else None
    b_txt = (str(before.get("last_name")) + " (" + str(before.get("status")) + ")") if before else "None"
    a_txt = (str(after.get("last_name")) + " (" + str(after.get("status")) + ")") if after else "None"
    print(f"[{idx}] op={op!r} | before={b_txt} -> after={a_txt}")
'
